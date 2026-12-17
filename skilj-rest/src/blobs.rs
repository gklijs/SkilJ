//! `POST /v1/blobs/{boundedContext}` and `GET /v1/blobs/{boundedContext}/{id}`
//! (issue #132, docs/architecture.md §239, §274).
//!
//! Who may upload: a Role whose grant in the bounded context holds the
//! `blob-upload` capability (when at least one registered event or command type
//! declares a matching `BlobField`), or an active, opted-in external event,
//! direct creation, or command token whose type declares a matching `BlobField`
//! (both obeying owner scope when configured). Who may download is decided
//! record by record: `db::blob_access_for_mapping` (requiring `Admin` for
//! command-only blobs) and `db::blob_access_for_token`. A refusal is answered
//! as a 404, the same as a blob that doesn't exist, so a blob id says nothing
//! to someone who can't read it.

use crate::error::RestError;
use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{StreamExt, TryStreamExt};
use serde::Deserialize;
use skilj_core::access_control::{IdpConfig, JwksCache, Role, TokenStatus};
use skilj_core::blob::{BlobField, BlobStore};
use skilj_core::db::{self, Pool};
use skilj_core::encryption::KeyService;
use skilj_core::event_store::{self, BoundedContextStatus};
use skilj_core::shared::{hash_secret, secret_matches, TagMapping};
use std::sync::Arc;

/// The capability a Role's grant needs to upload a blob.
pub const BLOB_UPLOAD_CAPABILITY: &str = "blob-upload";

/// The longest media type accepted.
const MAX_MEDIA_TYPE_LEN: usize = 255;

/// The longest subject key accepted in `POST /v1/blobs` query parameters.
const MAX_SUBJECT_KEY_LEN: usize = 256;

/// The longest subject value accepted in `POST /v1/blobs` query parameters.
const MAX_SUBJECT_VALUE_LEN: usize = 1024;

/// What the blob routes need; see [`router`].
#[derive(Clone)]
pub struct BlobRoutes {
    /// The database.
    pub pool: Pool,
    /// Where the bytes are kept.
    pub store: Arc<dyn BlobStore>,
    /// The most bytes one blob may hold.
    pub max_blob_bytes: u64,
    /// For a blob with a subject; `None` refuses those.
    pub key_service: Option<KeyService>,
    /// Verifies a Role's bearer JWT; `None` allows tokens only.
    pub identity: Option<(IdpConfig, Arc<JwksCache>)>,
}

/// The blob routes, separate from [`crate::router`] so a deployment that
/// doesn't want them needn't mount them.
pub fn router(routes: BlobRoutes) -> Router {
    Router::new()
        .route("/v1/blobs/{bounded_context}", post(upload))
        .route("/v1/blobs/{bounded_context}/{id}", get(download))
        .layer(axum::middleware::from_fn(crate::routes::trace_request))
        .with_state(routes)
}

/// Who a blob route's `Authorization: Bearer` header says is calling: a
/// JWT has three dot-separated parts, a token (`<id>.<secret>`) two.
enum Caller {
    Role(Role),
    Token { id: String, hashed_secret: String },
}

async fn caller(routes: &BlobRoutes, headers: &HeaderMap) -> Result<Caller, RestError> {
    let header = headers
        .get(header::AUTHORIZATION)
        .ok_or(RestError::MissingCredential)?
        .to_str()
        .map_err(|_| RestError::MalformedCredential)?;
    let credential = header
        .strip_prefix("Bearer ")
        .ok_or(RestError::MalformedCredential)?;
    if credential.matches('.').count() == 2 {
        let (config, cache) = routes
            .identity
            .as_ref()
            .ok_or(RestError::UnrecognisedCredential)?;
        let verified = skilj_core::access_control::verify_jwt(credential, config, cache)
            .await
            .map_err(|_| RestError::UnrecognisedCredential)?;
        let roles = db::active_roles_by_external_subject(&routes.pool, &verified.subject).await?;
        let role =
            skilj_core::access_control::resolve_role_by_external_subject(&verified.subject, &roles)
                .map_err(|_| RestError::UnrecognisedCredential)?
                .clone();
        return Ok(Caller::Role(role));
    }
    let (id, secret) = credential
        .split_once('.')
        .filter(|(id, secret)| !id.is_empty() && !secret.is_empty())
        .ok_or(RestError::MalformedCredential)?;
    Ok(Caller::Token {
        id: id.to_string(),
        hashed_secret: hash_secret(secret),
    })
}

/// Upload scope and type metadata extracted from an authenticated writing token.
struct TokenUploadPolicy {
    scope: Option<String>,
    owner_tag_key: Option<String>,
    tag_mappings: Vec<TagMapping>,
    blob_fields: Vec<BlobField>,
}

/// Authorized upload caller: either a Role holding `blob-upload` or a writing token.
enum UploadAuth {
    Role { scope: Option<String> },
    Token(TokenUploadPolicy),
}

/// Borrowed type metadata used to check Role blob declarations and owner-scope ties.
struct TypeBlobMeta<'a> {
    owner_tag_key: Option<&'a str>,
    tag_mappings: &'a [TagMapping],
    blob_fields: &'a [BlobField],
}

/// The upload policy of a writing token's event or command type: verifies
/// secret, bounded-context match, active status, type opt-in flag, and
/// active bounded context. Unknown IDs, wrong secrets, `EventReadToken`, and
/// tokens of another bounded context answer `UnrecognisedCredential` (`401`).
async fn upload_token_policy(
    routes: &BlobRoutes,
    bounded_context: &str,
    id: &str,
    hashed_secret: &str,
) -> Result<TokenUploadPolicy, RestError> {
    if let Some(token) = db::get_external_event_token(&routes.pool, id).await? {
        if !secret_matches(hashed_secret, &token.secret)
            || token.event_type.bounded_context.name != bounded_context
        {
            return Err(RestError::UnrecognisedCredential);
        }
        event_store::check_external_event_token_access(&token)?;
        return Ok(TokenUploadPolicy {
            scope: token.scope,
            owner_tag_key: token.event_type.owner_tag_key,
            tag_mappings: token.event_type.tag_mappings,
            blob_fields: token.event_type.blob_fields,
        });
    } else if let Some(token) = db::get_direct_creation_token(&routes.pool, id).await? {
        if !secret_matches(hashed_secret, &token.secret)
            || token.event_type.bounded_context.name != bounded_context
        {
            return Err(RestError::UnrecognisedCredential);
        }
        event_store::check_direct_creation_token_access(&token)?;
        return Ok(TokenUploadPolicy {
            scope: token.scope,
            owner_tag_key: token.event_type.owner_tag_key,
            tag_mappings: token.event_type.tag_mappings,
            blob_fields: token.event_type.blob_fields,
        });
    } else if let Some(token) = db::get_command_token(&routes.pool, id).await? {
        if !secret_matches(hashed_secret, &token.secret)
            || token.command_type.bounded_context.name != bounded_context
        {
            return Err(RestError::UnrecognisedCredential);
        }
        event_store::check_command_token_access(&token)?;
        return Ok(TokenUploadPolicy {
            scope: token.scope,
            owner_tag_key: token.command_type.owner_tag_key,
            tag_mappings: token.command_type.tag_mappings,
            blob_fields: token.command_type.blob_fields,
        });
    }
    Err(RestError::UnrecognisedCredential)
}

/// Returns whether `value` is a non-empty string of at most `max_chars` non-control chars.
fn valid_subject_component(value: &str, max_chars: usize) -> bool {
    let mut count = 0usize;
    for ch in value.chars() {
        if ch.is_control() {
            return false;
        }
        count += 1;
        if count > max_chars {
            return false;
        }
    }
    count > 0
}

/// Validates the paired `?subjectKey` / `?subjectValue` upload query parameters
/// and rejects the reserved secrets namespace.
fn validate_upload_subject(query: &UploadQuery) -> Result<Option<(&str, &str)>, RestError> {
    match (&query.subject_key, &query.subject_value) {
        (None, None) => Ok(None),
        (Some(subject_key), Some(subject_value)) => {
            if !valid_subject_component(subject_key, MAX_SUBJECT_KEY_LEN) {
                return Err(RestError::InvalidRequest(
                    "subjectKey must be 1..=256 non-control characters".to_string(),
                ));
            }
            if !valid_subject_component(subject_value, MAX_SUBJECT_VALUE_LEN) {
                return Err(RestError::InvalidRequest(
                    "subjectValue must be 1..=1024 non-control characters".to_string(),
                ));
            }
            if skilj_core::secrets::is_reserved_subject_key(subject_key) {
                return Err(skilj_core::error::Error::from(
                    skilj_core::secrets::Error::ReservedSubjectKey,
                )
                .into());
            }
            Ok(Some((subject_key.as_str(), subject_value.as_str())))
        }
        _ => Err(RestError::InvalidRequest(
            "subjectKey and subjectValue go together".to_string(),
        )),
    }
}

/// Returns whether a type binds `subject_key` to `owner_tag_key`, either directly
/// or through a plain tag mapping for every matching `BlobField`.
fn type_ties_subject_to_owner(
    subject_key: &str,
    owner_tag_key: Option<&str>,
    tag_mappings: &[TagMapping],
    blob_fields: &[BlobField],
) -> bool {
    let Some(owner_key) = owner_tag_key else {
        return false;
    };
    if owner_key == subject_key {
        return true;
    }
    let mut matching = blob_fields
        .iter()
        .filter(|bf| bf.subject_key.as_deref() == Some(subject_key))
        .peekable();
    if matching.peek().is_none() {
        return false;
    }
    matching.all(|bf| match bf.subject_field.as_deref() {
        // Half-formed declarations fail closed.
        None => true,
        Some(sf) => tag_mappings
            .iter()
            .any(|m| !m.blind && m.key == owner_key && m.field == sf),
    })
}

/// Returns whether any type in the context binds `subject_key` directly to its
/// `owner_tag_key`, or every declaring type does so via plain tag mappings.
fn role_ties_subject_to_owner(subject_key: &str, types: &[TypeBlobMeta<'_>]) -> bool {
    if types
        .iter()
        .any(|meta| meta.owner_tag_key == Some(subject_key))
    {
        return true;
    }
    let mut declaring = types
        .iter()
        .filter(|meta| {
            meta.blob_fields
                .iter()
                .any(|bf| bf.subject_key.as_deref() == Some(subject_key))
        })
        .peekable();
    if declaring.peek().is_none() {
        return false;
    }
    declaring.all(|meta| {
        type_ties_subject_to_owner(
            subject_key,
            meta.owner_tag_key,
            meta.tag_mappings,
            meta.blob_fields,
        )
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadQuery {
    subject_key: Option<String>,
    subject_value: Option<String>,
}

async fn upload(
    State(routes): State<BlobRoutes>,
    Path(bounded_context): Path<String>,
    Query(query): Query<UploadQuery>,
    headers: HeaderMap,
    request: Request,
) -> Result<Response, RestError> {
    let caller = caller(&routes, &headers).await?;
    let context = db::get_bounded_context(&routes.pool, &bounded_context)
        .await?
        .ok_or(RestError::UnrecognisedCredential)?;
    let auth = match &caller {
        Caller::Role(role) => {
            let mapping =
                db::get_active_role_access_mapping(&routes.pool, &role.id, &bounded_context)
                    .await?
                    .filter(|mapping| {
                        skilj_core::access_control::mapping_holds_capability(
                            mapping,
                            Some(BLOB_UPLOAD_CAPABILITY),
                        )
                    })
                    .ok_or(RestError::UploadNotAllowed)?;
            UploadAuth::Role {
                scope: mapping.scope,
            }
        }
        Caller::Token { id, hashed_secret } => UploadAuth::Token(
            upload_token_policy(&routes, &bounded_context, id, hashed_secret).await?,
        ),
    };
    if context.status != BoundedContextStatus::Active {
        return Err(
            skilj_core::error::Error::from(event_store::Error::BoundedContextArchived).into(),
        );
    }
    // Validate subject parameters ahead of both Token and Role BlobField
    // declaration checks so reserved or malformed subjects fail
    // deterministically before type matching, Content-Type, or key lookup.
    let validated_subject = validate_upload_subject(&query)?;
    let subject_key_opt = validated_subject.map(|(k, _)| k);
    match &auth {
        UploadAuth::Role { scope } => {
            let event_types =
                db::list_event_types_for_bounded_context(&routes.pool, &bounded_context).await?;
            let command_types =
                db::list_command_types_for_bounded_context(&routes.pool, &bounded_context).await?;
            let types: Vec<TypeBlobMeta<'_>> = event_types
                .iter()
                .map(|et| TypeBlobMeta {
                    owner_tag_key: et.owner_tag_key.as_deref(),
                    tag_mappings: &et.tag_mappings,
                    blob_fields: &et.blob_fields,
                })
                .chain(command_types.iter().map(|ct| TypeBlobMeta {
                    owner_tag_key: ct.owner_tag_key.as_deref(),
                    tag_mappings: &ct.tag_mappings,
                    blob_fields: &ct.blob_fields,
                }))
                .collect();
            let declared = types.iter().any(|meta| {
                meta.blob_fields
                    .iter()
                    .any(|field| field.subject_key.as_deref() == subject_key_opt)
            });
            if !declared {
                return Err(RestError::InvalidRequest(
                    "no registered event or command type in this bounded context declares a blob field for this subject".to_string(),
                ));
            }
            if let (Some((subject_key, subject_value)), Some(scope)) =
                (validated_subject, scope.as_deref())
            {
                if role_ties_subject_to_owner(subject_key, &types) && subject_value != scope {
                    return Err(skilj_core::error::Error::from(
                        skilj_core::access_control::Error::GrantScopeMismatch,
                    )
                    .into());
                }
            }
        }
        UploadAuth::Token(policy) => {
            let declared = policy
                .blob_fields
                .iter()
                .any(|field| field.subject_key.as_deref() == subject_key_opt);
            if !declared {
                return Err(RestError::InvalidRequest(
                    "this token's type declares no blob field for this subject".to_string(),
                ));
            }
            if let (Some((subject_key, subject_value)), Some(scope)) =
                (validated_subject, policy.scope.as_deref())
            {
                if type_ties_subject_to_owner(
                    subject_key,
                    policy.owner_tag_key.as_deref(),
                    &policy.tag_mappings,
                    &policy.blob_fields,
                ) && subject_value != scope
                {
                    return Err(skilj_core::error::Error::from(
                        skilj_core::access_control::Error::GrantScopeMismatch,
                    )
                    .into());
                }
            }
        }
    }
    let media_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && value.len() <= MAX_MEDIA_TYPE_LEN)
        .ok_or_else(|| RestError::InvalidRequest("a blob upload needs a Content-Type".to_string()))?
        .to_string();
    let subject = match validated_subject {
        None => None,
        Some((subject_key, subject_value)) => {
            let key_service = routes
                .key_service
                .as_ref()
                .ok_or(skilj_core::error::Error::from(
                    skilj_core::encryption::Error::MasterKeyNotConfigured,
                ))?;
            Some(db::BlobSubject {
                subject_key,
                subject_value,
                key_service,
            })
        }
    };
    let bytes = request
        .into_body()
        .into_data_stream()
        .map_ok(|chunk| chunk.to_vec())
        .map_err(std::io::Error::other)
        .boxed();
    let reference = db::upload_blob(
        &routes.pool,
        routes.store.as_ref(),
        &bounded_context,
        &media_type,
        bytes,
        routes.max_blob_bytes,
        subject,
        jiff::Timestamp::now(),
    )
    .await?;
    Ok((StatusCode::CREATED, Json(reference)).into_response())
}

async fn download(
    State(routes): State<BlobRoutes>,
    Path((bounded_context, id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, RestError> {
    let caller = caller(&routes, &headers).await?;
    if db::get_bounded_context(&routes.pool, &bounded_context)
        .await?
        .is_none()
    {
        return Err(RestError::BlobNotFound);
    }
    let allowed = match &caller {
        Caller::Role(role) => {
            match db::get_active_role_access_mapping(&routes.pool, &role.id, &bounded_context)
                .await?
            {
                Some(mapping) => {
                    db::blob_access_for_mapping(&routes.pool, &bounded_context, &id, &mapping)
                        .await?
                }
                None => false,
            }
        }
        Caller::Token {
            id: token_id,
            hashed_secret,
        } => {
            let token = db::get_event_read_token(&routes.pool, token_id)
                .await?
                .filter(|token| secret_matches(hashed_secret, &token.secret))
                .ok_or(RestError::UnrecognisedCredential)?;
            token.status == TokenStatus::Active
                && token.event_type.bounded_context.name == bounded_context
                && db::blob_access_for_token(&routes.pool, &bounded_context, &id, &token).await?
        }
    };
    if !allowed {
        return Err(RestError::BlobNotFound);
    }
    let Some((reference, stream)) = db::read_blob(
        &routes.pool,
        routes.store.as_ref(),
        &bounded_context,
        &id,
        routes.key_service.as_ref(),
    )
    .await?
    else {
        return Err(RestError::BlobNotFound);
    };
    let mut response = axum::body::Body::from_stream(stream).into_response();
    let out = response.headers_mut();
    // Never rendered in place: what was uploaded is not this site's content.
    out.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment"),
    );
    out.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    out.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&reference.media_type)
            .unwrap_or(HeaderValue::from_static("application/octet-stream")),
    );
    out.insert(header::CONTENT_LENGTH, HeaderValue::from(reference.size));
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(subject_key: Option<&str>, subject_value: Option<&str>) -> UploadQuery {
        UploadQuery {
            subject_key: subject_key.map(str::to_string),
            subject_value: subject_value.map(str::to_string),
        }
    }

    fn err_status_and_code(err: RestError) -> (u16, String) {
        let item = err.into_item_error();
        (item.status, item.code)
    }

    #[test]
    fn validate_upload_subject_accepts_absent_and_valid_bounds_including_multibyte() {
        assert_eq!(validate_upload_subject(&query(None, None)).unwrap(), None);

        let key_256 = "é".repeat(256);
        assert!(key_256.len() > 256);
        let value_1024 = "é".repeat(1024);
        assert!(value_1024.len() > 1024);
        assert_eq!(
            validate_upload_subject(&query(Some(&key_256), Some(&value_1024))).unwrap(),
            Some((key_256.as_str(), value_1024.as_str()))
        );
    }

    #[test]
    fn validate_upload_subject_rejects_half_empty_oversized_control_and_reserved() {
        for bad in [
            query(Some("customer"), None),
            query(None, Some("c1")),
            query(Some(""), Some("c1")),
            query(Some("customer"), Some("")),
            query(Some(&"k".repeat(257)), Some("c1")),
            query(Some("customer"), Some(&"v".repeat(1025))),
            query(Some("cust\nomer"), Some("c1")),
            query(Some("customer"), Some("c1\0")),
            query(Some("customer\t"), Some("c1")),
            query(Some("customer"), Some("c1\u{0085}")),
            query(Some("customer\x7f"), Some("c1")),
        ] {
            assert_eq!(
                err_status_and_code(validate_upload_subject(&bad).unwrap_err()),
                (400, "invalid_request".to_string())
            );
        }

        assert_eq!(
            err_status_and_code(
                validate_upload_subject(&query(Some("secret"), Some("x"))).unwrap_err()
            ),
            (400, "subject_key_reserved".to_string())
        );
    }

    #[test]
    fn type_ties_subject_to_owner_covers_direct_mapped_mixed_and_half_formed_fields() {
        assert!(!type_ties_subject_to_owner(
            "customer",
            None,
            &[TagMapping::new("tenant", "tenant_id")],
            &[BlobField::with_subject("doc", "customer", "tenant_id")],
        ));

        // Direct owner_tag_key match always ties to owner.
        assert!(type_ties_subject_to_owner(
            "customer",
            Some("customer"),
            &[],
            &[]
        ));

        // No BlobField for the subject_key does not tie when owner_tag_key differs.
        assert!(!type_ties_subject_to_owner(
            "customer",
            Some("tenant"),
            &[TagMapping::new("tenant", "tenant_id")],
            &[BlobField::new("doc")],
        ));

        // Multiple TagMappings sharing owner_tag_key: matching any plain one counts.
        let mappings = vec![
            TagMapping::new("tenant", "primary_tenant"),
            TagMapping::new("tenant", "secondary_tenant"),
        ];
        assert!(type_ties_subject_to_owner(
            "customer",
            Some("tenant"),
            &mappings,
            &[BlobField::with_subject(
                "doc",
                "customer",
                "secondary_tenant"
            )],
        ));

        // Blind TagMapping does not satisfy plain owner mapping.
        let blind_only = vec![TagMapping {
            key: "tenant".to_string(),
            field: "tenant_id".to_string(),
            blind: true,
        }];
        assert!(!type_ties_subject_to_owner(
            "customer",
            Some("tenant"),
            &blind_only,
            &[BlobField::with_subject("doc", "customer", "tenant_id")],
        ));

        // Mixed BlobFields for the same subject_key: one mapped, one unmapped -> false.
        assert!(!type_ties_subject_to_owner(
            "customer",
            Some("tenant"),
            &[TagMapping::new("tenant", "tenant_id")],
            &[
                BlobField::with_subject("owner_doc", "customer", "tenant_id"),
                BlobField::with_subject("other_doc", "customer", "other_customer"),
            ],
        ));

        // Half-formed BlobField (subject_field: None) fails closed.
        let mut half_formed = BlobField::with_subject("doc", "customer", "tenant_id");
        half_formed.subject_field = None;
        assert!(type_ties_subject_to_owner(
            "customer",
            Some("tenant"),
            &[TagMapping::new("tenant", "tenant_id")],
            &[half_formed],
        ));
    }

    #[test]
    fn role_ties_subject_to_owner_enforces_owner_tag_and_all_declaring_types() {
        let tenant_tag = vec![TagMapping::new("tenant", "tenant_id")];
        let declaring_tied = vec![BlobField::with_subject("doc", "customer", "tenant_id")];
        let declaring_untied = vec![BlobField::with_subject("doc", "customer", "other_id")];
        let unrelated_plain = vec![BlobField::new("doc")];

        // Any type with owner_tag_key == subject_key ties the subject to owner.
        assert!(role_ties_subject_to_owner(
            "customer",
            &[
                TypeBlobMeta {
                    owner_tag_key: None,
                    tag_mappings: &[],
                    blob_fields: &declaring_untied,
                },
                TypeBlobMeta {
                    owner_tag_key: Some("customer"),
                    tag_mappings: &[],
                    blob_fields: &unrelated_plain,
                },
            ],
        ));

        // Unrelated type without a BlobField for subject_key does not loosen enforcement.
        assert!(role_ties_subject_to_owner(
            "customer",
            &[
                TypeBlobMeta {
                    owner_tag_key: Some("tenant"),
                    tag_mappings: &tenant_tag,
                    blob_fields: &declaring_tied,
                },
                TypeBlobMeta {
                    owner_tag_key: None,
                    tag_mappings: &[],
                    blob_fields: &unrelated_plain,
                },
            ],
        ));

        // If another declaring type does not tie subject_key to its owner, Role is not blocked.
        assert!(!role_ties_subject_to_owner(
            "customer",
            &[
                TypeBlobMeta {
                    owner_tag_key: Some("tenant"),
                    tag_mappings: &tenant_tag,
                    blob_fields: &declaring_tied,
                },
                TypeBlobMeta {
                    owner_tag_key: Some("tenant"),
                    tag_mappings: &tenant_tag,
                    blob_fields: &declaring_untied,
                },
            ],
        ));
    }
}
