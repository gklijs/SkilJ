//! End-to-end tests for `SubjectErasure` (`forgetSubject`) and the real,
//! non-empty `protect_sensitive_fields` path it depends on - see the plan
//! at `/home/gklijs/.claude/plans/serene-puzzling-pinwheel.md` and
//! `docs/architecture.md`'s own write-up of this pass. Direct event
//! creation over REST provisions the real `EncryptionKey`/ciphertext (no
//! command/`decide()` machinery needed to exercise `protect_sensitive_fields`
//! itself), `forgetSubject` is then exercised over GraphQL - same
//! real-Postgres + real-local-JWKS-server harness as every other
//! `skilj/tests/graphql_*.rs`, see `graphql_business_surfaces.rs`'s own
//! doc comment for the details, duplicated here rather than extracted
//! into shared test-support (the same call every prior pass in this
//! project already made).
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jiff_sqlx::ToSqlx;
use jsonwebtoken::{EncodingKey, Header};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use skilj::{EventType, IdpConfig, SigningAlgorithm, Skilj};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
use skilj_core::shared::{generate_token_id, generate_token_secret, SensitiveField};
use tower::ServiceExt;

const TEST_PRIVATE_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDPHVFsUHiWXSbG
/TCig1cTQHNT6FnoYoZtMEjvDiQArsOL/dFoM9pmGRM9CfEtQGNum4TsimPtgJec
awfdPnW0uJCRlIF9wGmYdh2mYNBKw8jqxwp664Gd5uqH5L6A4pN8bfGO7+2niD6p
8t0cNeyYOd0PusbAEDcpzCUZmr6KQyM5i8/wk5oO98gntp+ZpMjUZabAD6R8DyhM
IZmV645jo5NPJG7zuSz+3dmKkNY0/GXz8YwvZ2swqmmOANRZHHfN1vgP2ycK02WZ
4yihx6EiuQCDseddBw+xit9KSvSq6GwmwnV1qVpMVNlSGGOeVX7v7JQ3z/BNbQ85
5p6s/FjhAgMBAAECggEAFu8fKghLIhNUjOpSbVxv0vDrFFqBQitOyV50ZQxCzlSL
0L+dZZWAVJfoOnUUYLdli0TrVioI4K7Bmw97AnO9IvLhB03TfPJGfxxtMhQ8XFsL
r3u03GGhq7N7OusIcUslm7ys5/AHd+qtTbJX65zJAx49LVW4VmI1SYqSfSBWgway
8uGYaXyCfwuxQ+xB4fQd6llm/+9dqS+U36LVSMWgEmVjceorYFhPVLfuX4A1wHjF
mDl40AwPBqzVbOIzFDMDikk4heFi6wlt6N3LGDtyBUUuzEg5TBhyiirvNvTjW+4V
Z4MZs3tez+IqM0+F4EsgAEQUU12YQxa4lobm8/zgZQKBgQD81FMzymNR6xWhUSwY
4RtkVntfMBOMp1rVGcVyBxOLKxEXF6ctk2rV38krfUI50h/lWzrbpl+zJvEe8D1H
vZjYj28sL3wf0CSnPYUeGANTxrW1dTiz1HVzzChfbAEWj3fsVrlghNcnHBkDDhqz
L/rPEfp//fB0SyLAEAJt87cgFwKBgQDRtjtH1gIkGn5GCS3u0FAbxV+qrUlTvu4t
Di1GcEw32jootQQSMZN1PxEvLuehaBlaASEL2OZzZlQ4q60LV1Jisvd7wqv5EYnG
o+sKtrCS5iXKfkxqTmg+JS7OZazggyvgBnv4GXT0US6/G4nw7C9JaS2jyOvPGIPS
K8dsWDIxxwKBgQCgr4FBxTticPqKUECqf0cdeilm0fNazXJZRcvLMNwm8vQlrQ6/
VJXt4BDG5xEUFovXBShfOVpRTkqo0x7fXYyq9l49wuAsh+kDsYHNIo3azMvny9yB
zmHnerWeD9KROBWLy4J96W+kl6L94hTuFWxd9psyhX4xKx+m2YXxw5d7eQKBgFB2
I86PHOkvRQ2oDfiX8nSFSQxaSk0Yb5fX3aUuBwBS+YeO1E4KuXH9zaEV1QeHwlpX
Ho/GG71hIKVRsSYtzc1Sr0PL0GHSydLuJ4tHxv3F0fAcf0M2bCaT656DQk4t5dKh
ikUJt2baEx59+XH3nLkE4t75gwhFdqZX5775I+EXAoGAfnpHlLZdGW48rl9Cl887
hRDjXDm/gP/ljCrvxxiWselEgaLj2o4NiT28QAfq7KgtOIpAeLAGzIBP6vkE7KFp
nAF+t4gRpooXXSI5oXCBcGI9a26q68UV3iDEmQGiP8kVHOsdzcOKY0qk1ulNAIV4
fU919gnTKorSq3FdV6zGZ8s=
-----END PRIVATE KEY-----
";

const TEST_MODULUS_N: &str = "zx1RbFB4ll0mxv0wooNXE0BzU-hZ6GKGbTBI7w4kAK7Di_3RaDPaZhkTPQnxLUBjbpuE7Ipj7YCXnGsH3T51tLiQkZSBfcBpmHYdpmDQSsPI6scKeuuBnebqh-S-gOKTfG3xju_tp4g-qfLdHDXsmDndD7rGwBA3KcwlGZq-ikMjOYvP8JOaDvfIJ7afmaTI1GWmwA-kfA8oTCGZleuOY6OTTyRu87ks_t3ZipDWNPxl8_GML2drMKppjgDUWRx3zdb4D9snCtNlmeMoocehIrkAg7HnXQcPsYrfSkr0quhsJsJ1dalaTFTZUhhjnlV-7-yUN8_wTW0POeaerPxY4Q";
const TEST_EXPONENT_E: &str = "AQAB";
const TEST_KID: &str = "test-key-1";
const TEST_ISSUER: &str = "https://idp.example.test/";
/// The `aud` this deployment's tokens carry - `IdpConfig` requires one.
const TEST_AUDIENCE: &str = "skilj-test-client";

// --- fixtures ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct AccountOpenedPayload {
    email: String,
    user_id: String,
}

struct AccountOpened;

impl EventType for AccountOpened {
    type Payload = AccountOpenedPayload;
    const NAME: &'static str = "AccountOpened";
    fn direct_creation_allowed() -> bool {
        true
    }
    // For the parked-delivery half of forgetSubject (§91): an
    // ExternalEvent-kind parked row carries this kind of token.
    fn external_creation_allowed() -> bool {
        true
    }
    fn sensitive_fields() -> Vec<SensitiveField> {
        vec![SensitiveField {
            field: "email".to_string(),
            subject_key: "user".to_string(),
            subject_field: "user_id".to_string(),
        }]
    }
}

/// For the deadline half of forgetSubject (docs/architecture.md §132): a
/// deadline's target command, with the same sensitive field.
struct EmailUser;

enum NoEvent {}

impl skilj_core::plugin::BoundedContextEvent for NoEvent {
    fn try_from_event(
        _event: &skilj_core::event_store::Event,
    ) -> Option<Result<Self, serde_json::Error>> {
        None
    }
}

impl skilj::CommandType for EmailUser {
    type Payload = AccountOpenedPayload;
    type Event = NoEvent;
    const NAME: &'static str = "EmailUser";
    fn sensitive_fields() -> Vec<SensitiveField> {
        AccountOpened::sensitive_fields()
    }
    fn decide(
        _payload: &Self::Payload,
        _matching_events: &[Self::Event],
    ) -> skilj_core::shared::CommandDecision {
        skilj_core::shared::CommandDecision::Accepted { events: vec![] }
    }
}

/// For the proposal half of forgetSubject (docs/architecture.md §221): an
/// approval-required command with the same sensitive field. Self-approval
/// is on so the one admin can approve its own proposals.
struct ProposeEmail;

impl skilj::CommandType for ProposeEmail {
    type Payload = AccountOpenedPayload;
    type Event = NoEvent;
    const NAME: &'static str = "ProposeEmail";
    fn sensitive_fields() -> Vec<SensitiveField> {
        AccountOpened::sensitive_fields()
    }
    fn requires_approval() -> bool {
        true
    }
    fn approval_allows_self_approval() -> bool {
        true
    }
    fn decide(
        _payload: &Self::Payload,
        _matching_events: &[Self::Event],
    ) -> skilj_core::shared::CommandDecision {
        skilj_core::shared::CommandDecision::Accepted { events: vec![] }
    }
}

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

struct TestDb {
    database_url: String,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for subject_erasure tests")
    })
}

async fn test_database_url() -> Option<String> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| db.database_url.clone())
}

async fn check_reachable(database_url: &str, label: &str) -> bool {
    match skilj_core::db::connect(database_url).await {
        Ok(pool) => {
            skilj_core::db::migrate(&pool)
                .await
                .unwrap_or_else(|e| panic!("migrating {label}: {e} (a migration failing is the code under test failing, never a skip)"));
            true
        }
        Err(e) => {
            eprintln!("skipping: connecting to {label} failed: {e}");
            false
        }
    }
}

async fn provision() -> Option<TestDb> {
    let url = skilj_test_support::database_url("skilj_subject_erasure_test").await?;
    if !check_reachable(&url, "the test database").await {
        return None;
    }
    Some(TestDb { database_url: url })
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

fn test_now() -> jiff::Timestamp {
    jiff::Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

// --- JWKS test server + JWT signing ---

async fn serve_jwks() -> String {
    let jwks = json!({
        "keys": [{
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": TEST_KID,
            "n": TEST_MODULUS_N,
            "e": TEST_EXPONENT_E,
        }]
    });
    let app = axum::Router::new().route(
        "/jwks.json",
        axum::routing::get(move || {
            let jwks = jwks.clone();
            async move { axum::Json(jwks) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind an ephemeral port for the JWKS test server");
    let addr = listener
        .local_addr()
        .expect("a bound listener always has a local address");
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("the JWKS test server stopped unexpectedly");
    });
    format!("http://{addr}/jwks.json")
}

fn sign_jwt(subject: &str) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(TEST_KID.to_string());
    let claims = json!({
        "sub": subject,
        "iss": TEST_ISSUER,
        "aud": TEST_AUDIENCE,
        "exp": (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second(),
    });
    let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes())
        .expect("the test private key PEM is well-formed");
    jsonwebtoken::encode(&header, &claims, &key).expect("signing a well-formed JWT never fails")
}

/// A field outside the caller's tier is not in its schema
/// (docs/architecture.md §265): validation refuses it as an unknown field,
/// with no data and no error code, before any resolver runs.
fn assert_unknown_field(response: &serde_json::Value, field: &str) {
    assert!(response["data"].is_null(), "{response}");
    let error = &response["errors"][0];
    assert!(error["extensions"]["code"].is_null(), "{response}");
    assert!(
        error["message"]
            .as_str()
            .unwrap_or_default()
            .contains(&format!("Unknown field \"{field}\"")),
        "{response}"
    );
}

async fn graphql_request(
    router: &axum::Router,
    jwt: &str,
    query: &str,
    variables: serde_json::Value,
) -> serde_json::Value {
    let request = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header("authorization", format!("Bearer {jwt}"))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({ "query": query, "variables": variables }).to_string(),
        ))
        .unwrap();

    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

const FORGET_SUBJECT_MUTATION: &str = "\
    mutation($bc: String!, $subjectKey: String!, $subjectValue: String!) { \
        forgetSubject(boundedContext: $bc, subjectKey: $subjectKey, subjectValue: $subjectValue) { \
            status subjectKey subjectValue \
        } \
    }";

#[test]
fn subject_erasure_end_to_end() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();

        let bc_name = unique_name("banking");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();

        let admin_mapping = RoleAccessMapping {
            role: admin_role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &admin_mapping)
            .await
            .unwrap();

        let (skilj, report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<AccountOpened>()
            .command_type::<EmailUser>()
            .reconciliation_role(admin_subject)
            .key_provider(skilj_core::encryption::InMemoryKeyProvider::from_bytes(
                [42u8; 32],
            ))
            .build()
            .await
            .unwrap();
        assert_eq!(report.skipped_no_access, Vec::<String>::new());

        // A real direct-creation token, minted the same way the admin
        // console already would (via GraphQL) - constructed directly here
        // since minting one isn't itself under test.
        let event_type = skilj_core::db::get_event_type(&pool, &bc_name, "AccountOpened")
            .await
            .unwrap()
            .unwrap();
        let token = skilj_core::access_control::create_direct_creation_token(
            &admin_mapping,
            &event_type,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        skilj_core::db::insert_direct_creation_token(&pool, &token)
            .await
            .unwrap();
        let credential = format!("{}.{}", token.id, token.secret);

        let rest_router = skilj.rest_router();
        let request = Request::builder()
            .method("POST")
            .uri("/v1/events/direct")
            .header("authorization", format!("Bearer {credential}"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({ "payload": { "email": "person@example.com", "user_id": "42" } })
                    .to_string(),
            ))
            .unwrap();
        let response = rest_router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);

        // The stored payload is genuinely encrypted, not plaintext - a
        // real assertion against the raw stored row, not just "the API
        // accepted it".
        let events = skilj_core::db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        let stored: serde_json::Value = serde_json::from_str(&events[0].payload).unwrap();
        assert_eq!(stored["user_id"], "42"); // subject_field itself is read, never encrypted
        let ciphertext = stored["email"].as_str().unwrap();
        assert_ne!(ciphertext, "person@example.com");

        // A real, active EncryptionKey now exists for this subject.
        let key = skilj_core::db::get_active_encryption_key(&pool, &bc_name, "user", "42")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            key.status,
            skilj_core::event_store::EncryptionKeyStatus::Active
        );

        // docs/architecture.md §91: parked deliveries hold the plaintext
        // request. Three, parked by a bridge: one naming subject 42 through
        // the event type's own sensitive field, one naming 43, and one whose
        // token is gone (so its type can't be resolved) but whose request
        // mentions 42.
        let external_token = skilj_core::access_control::create_external_event_token(
            &admin_mapping,
            &event_type,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        skilj_core::db::insert_external_event_token(&pool, &external_token)
            .await
            .unwrap();
        let park = |identifier: &'static str, token_id: String, user_id: &'static str| {
            let pool = pool.clone();
            let bc_name = bc_name.clone();
            async move {
                skilj_core::db::insert_parked_delivery(
                    &pool,
                    &bc_name,
                    "kafka-inbound",
                    skilj_core::db::ParkedDeliveryKind::ExternalEvent,
                    identifier,
                    Some(&token_id),
                    None,
                    None,
                    &json!({ "payload": { "email": "person@example.com", "user_id": user_id } }),
                    "connection refused",
                    1,
                    test_now(),
                    test_now(),
                )
                .await
                .unwrap()
                .id
            }
        };
        park("users:0:1", external_token.id.clone(), "42").await;
        let kept = park("users:0:2", external_token.id.clone(), "43").await;
        park(
            "users:0:3",
            "a-token-that-no-longer-exists".to_string(),
            "42",
        )
        .await;

        // docs/architecture.md §132: pending deadlines hold their target
        // command's plaintext payload. A deadline lives with its schedule's
        // source context, so some are held by another one.
        let holder = BoundedContext {
            name: unique_name("scheduling"),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &holder)
            .await
            .unwrap();
        let deadline =
            |held_by: String, target: String, command: &'static str, user_id: &'static str| {
                let pool = pool.clone();
                async move {
                    let id = unique_name("deadline");
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "INSERT INTO \"bc_{held_by}\".deadlines \
                     (id, schedule_name, fire_at, tags, target_bounded_context, \
                      target_command_type, payload, status, created_at) \
                     VALUES ($1, 'EmailLater', $2, '[]'::jsonb, $3, $4, $5, 'pending', $6)"
                    )))
                    .bind(&id)
                    .bind((test_now() + jiff::SignedDuration::from_hours(1)).to_sqlx())
                    .bind(&target)
                    .bind(command)
                    .bind(json!({ "email": "person@example.com", "user_id": user_id }).to_string())
                    .bind(test_now().to_sqlx())
                    .execute(&pool)
                    .await
                    .unwrap();
                    (held_by, id)
                }
            };
        let naming_42_here = deadline(bc_name.clone(), bc_name.clone(), "EmailUser", "42").await;
        let naming_42_elsewhere =
            deadline(holder.name.clone(), bc_name.clone(), "EmailUser", "42").await;
        let naming_43 = deadline(bc_name.clone(), bc_name.clone(), "EmailUser", "43").await;
        let unresolvable_42 = deadline(bc_name.clone(), bc_name.clone(), "Gone", "42").await;
        let other_target = deadline(bc_name.clone(), holder.name.clone(), "EmailUser", "42").await;
        // docs/architecture.md §162: fired before resolving cleared a
        // deadline's payload, so it still holds it.
        let fired = |row: (String, String)| {
            let pool = pool.clone();
            async move {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE \"bc_{}\".deadlines SET status = 'fired', resolved_at = now() \
                     WHERE id = $1",
                    row.0
                )))
                .bind(&row.1)
                .execute(&pool)
                .await
                .unwrap();
                row
            }
        };
        let fired_naming_42 =
            fired(deadline(bc_name.clone(), bc_name.clone(), "EmailUser", "42").await).await;
        let fired_naming_43 =
            fired(deadline(bc_name.clone(), bc_name.clone(), "EmailUser", "43").await).await;
        let deadline_row = |(held_by, id): (String, String)| {
            let pool = pool.clone();
            async move {
                let (status, payload): (String, String) = sqlx::query_as(sqlx::AssertSqlSafe(
                    format!("SELECT status, payload FROM \"bc_{held_by}\".deadlines WHERE id = $1"),
                ))
                .bind(&id)
                .fetch_one(&pool)
                .await
                .unwrap();
                (status, payload)
            }
        };

        let graphql_router = skilj.graphql_router().await.unwrap();
        let admin_jwt = sign_jwt(&admin_role.external_subject);

        // forgetSubject destroys it for real.
        let response = graphql_request(
            &graphql_router,
            &admin_jwt,
            FORGET_SUBJECT_MUTATION,
            json!({ "bc": bc_name, "subjectKey": "user", "subjectValue": "42" }),
        )
        .await;
        assert!(
            response.get("errors").is_none(),
            "unexpected errors: {response:?}"
        );
        assert_eq!(response["data"]["forgetSubject"]["status"], "DESTROYED");
        assert_eq!(
            skilj_core::db::get_active_encryption_key(&pool, &bc_name, "user", "42")
                .await
                .unwrap(),
            None
        );
        // ...and takes the parked plaintext naming subject 42 with it, both
        // the resolvable row and the unresolvable one; 43's row stays.
        let parked: Vec<String> = skilj_core::db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .into_iter()
            .map(|d| d.id)
            .collect();
        assert_eq!(parked, vec![kept]);
        // ...and resolves the pending deadlines naming 42 that target this
        // context, wherever they're held, clearing their payload - the
        // unresolvable one too. 43's stays, as does one targeting another
        // context.
        for forgotten in [naming_42_here, naming_42_elsewhere, unresolvable_42] {
            assert_eq!(
                deadline_row(forgotten).await,
                ("forgotten".to_string(), "{}".to_string())
            );
        }
        for kept in [naming_43, other_target] {
            assert_eq!(deadline_row(kept).await.0, "pending");
        }
        // ...and clears an already-fired one's payload naming 42, keeping its
        // status; 43's keeps its payload.
        assert_eq!(
            deadline_row(fired_naming_42).await,
            ("fired".to_string(), "{}".to_string())
        );
        assert_ne!(deadline_row(fired_naming_43).await.1, "{}");

        // A second forgetSubject on the same, now-destroyed subject is
        // rejected - there is nothing active left to find.
        let response = graphql_request(
            &graphql_router,
            &admin_jwt,
            FORGET_SUBJECT_MUTATION,
            json!({ "bc": bc_name, "subjectKey": "user", "subjectValue": "42" }),
        )
        .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "EncryptionKey_not_found"
        );

        // A caller with no grant on this bounded context at all is
        // rejected before ever reaching the lookup: with no admin grant
        // anywhere, forgetSubject isn't even in its schema.
        let stranger_subject = unique_name("stranger");
        let stranger_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: stranger_subject.clone(),
            name: "Stranger".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &stranger_role)
            .await
            .unwrap();
        let stranger_jwt = sign_jwt(&stranger_subject);
        let response = graphql_request(
            &graphql_router,
            &stranger_jwt,
            FORGET_SUBJECT_MUTATION,
            json!({ "bc": bc_name, "subjectKey": "user", "subjectValue": "42" }),
        )
        .await;
        assert_unknown_field(&response, "forgetSubject");
    });
}

const PROPOSE_MUTATION: &str = "\
    mutation($bc: String!, $payload: String!) { \
        submitCommand(boundedContext: $bc, commandTypeName: \"ProposeEmail\", payload: $payload) { \
            pendingApproval proposalId \
        } \
    }";

const APPROVE_MUTATION: &str = "mutation($bc: String!, $id: ID!) { \
    approveCommand(boundedContext: $bc, proposalId: $id) { accepted proposal { status } } }";

/// docs/architecture.md §221: once a subject is forgotten, a proposal
/// whose sensitive fields are encrypted for it can never be approved.
/// forgetSubject finishes the pending ones as `forgotten`, leaving other
/// subjects' proposals and an in-flight `approving` claim alone. A subject
/// forgotten some other way - here `destroy_encryption_key` directly - is
/// caught when approving instead: the proposal becomes `forgotten` rather
/// than going back to `pending` to fail again, even when a later submission
/// has provisioned the subject a fresh key.
#[test]
fn forgetting_a_subject_forgets_its_pending_proposals() {
    runtime().block_on(async {
        // A database of its own: the renamed `encryption_keys` table below
        // would otherwise fail any other test's `build()` meanwhile, which
        // patches every bounded context.
        let Some(database_url) =
            skilj_test_support::database_url("skilj_subject_erasure_forgotten_proposals").await
        else {
            return;
        };
        if !check_reachable(&database_url, "the exclusive test database").await {
            return;
        }
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();
        let bc_name = unique_name("crm");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();
        skilj_core::db::insert_role_access_mapping(
            &pool,
            &RoleAccessMapping {
                role: admin_role.clone(),
                bounded_context: bc,
                level: AccessLevel::Admin,
                can_read_sensitive: false,
                scope: None,
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
        )
        .await
        .unwrap();

        let (skilj, _report) = Skilj::builder(database_url.clone())
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<AccountOpened>()
            .command_type::<ProposeEmail>()
            .reconciliation_role(admin_subject)
            .key_provider(skilj_core::encryption::InMemoryKeyProvider::from_bytes([42u8; 32]))
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();
        let jwt = sign_jwt(&admin_role.external_subject);

        let propose = |user_id: &'static str| {
            let router = router.clone();
            let jwt = jwt.clone();
            let bc_name = bc_name.clone();
            async move {
                let payload = json!({ "email": "person@example.com", "user_id": user_id });
                let response = graphql_request(
                    &router,
                    &jwt,
                    PROPOSE_MUTATION,
                    json!({ "bc": bc_name, "payload": payload.to_string() }),
                )
                .await;
                assert_eq!(
                    response["data"]["submitCommand"]["pendingApproval"],
                    true,
                    "{response}"
                );
                response["data"]["submitCommand"]["proposalId"]
                    .as_str()
                    .unwrap()
                    .to_string()
            }
        };
        let status = |id: String| {
            let pool = pool.clone();
            let bc_name = bc_name.clone();
            async move {
                skilj_core::db::get_command_proposal(&pool, &bc_name, &id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status
                    .as_str()
            }
        };
        let approve = |id: String| {
            let router = router.clone();
            let jwt = jwt.clone();
            let bc_name = bc_name.clone();
            async move {
                graphql_request(
                    &router,
                    &jwt,
                    APPROVE_MUTATION,
                    json!({ "bc": bc_name, "id": id }),
                )
                .await
            }
        };

        let naming_42 = propose("42").await;
        let naming_43 = propose("43").await;
        // An approval already under way when the subject is forgotten.
        let claimed_42 = propose("42").await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{bc_name}\".command_proposals \
             SET status = 'approving', decided_at = now() WHERE id = $1"
        )))
        .bind(&claimed_42)
        .execute(&pool)
        .await
        .unwrap();

        let response = graphql_request(
            &router,
            &jwt,
            FORGET_SUBJECT_MUTATION,
            json!({ "bc": bc_name, "subjectKey": "user", "subjectValue": "42" }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response}");
        assert_eq!(status(naming_42.clone()).await, "forgotten");
        assert_eq!(status(naming_43.clone()).await, "pending");
        assert_eq!(status(claimed_42).await, "approving");

        let listed = graphql_request(
            &router,
            &jwt,
            "query($bc: String!) { commandProposals(boundedContext: $bc, status: FORGOTTEN) { id status } }",
            json!({ "bc": bc_name }),
        )
        .await;
        assert_eq!(
            listed["data"]["commandProposals"],
            json!([{ "id": naming_42, "status": "FORGOTTEN" }]),
            "{listed}"
        );
        let response = approve(naming_42).await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "command_proposal_not_pending",
            "{response}"
        );
        let response = approve(naming_43).await;
        assert_eq!(response["data"]["approveCommand"]["accepted"], true, "{response}");

        // Forgotten without forgetSubject: caught when approving.
        let naming_44 = propose("44").await;
        skilj_core::db::destroy_encryption_key(&pool, &bc_name, "user", "44", jiff::Timestamp::now())
            .await
            .unwrap();
        // ...even after a later submission provisioned 44 a fresh key.
        let after_fresh_key = propose("44").await;
        let response = approve(naming_44.clone()).await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "command_proposal_subject_forgotten",
            "{response}"
        );
        assert_eq!(status(naming_44).await, "forgotten");
        let response = approve(after_fresh_key).await;
        assert_eq!(response["data"]["approveCommand"]["accepted"], true, "{response}");

        // A failure that is no forgotten subject - here the keys table is
        // unreadable, so both the reveal and the forgotten check fail -
        // releases the claim, and the approval succeeds once it's back.
        let naming_46 = propose("46").await;
        let rename = |from: &'static str, to: &'static str| {
            let pool = pool.clone();
            let bc_name = bc_name.clone();
            async move {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "ALTER TABLE \"bc_{bc_name}\".{from} RENAME TO {to}"
                )))
                .execute(&pool)
                .await
                .unwrap();
            }
        };
        rename("encryption_keys", "encryption_keys_away").await;
        let response = approve(naming_46.clone()).await;
        rename("encryption_keys_away", "encryption_keys").await;
        assert!(response.get("errors").is_some(), "{response}");
        assert_eq!(status(naming_46.clone()).await, "pending");
        let response = approve(naming_46).await;
        assert_eq!(response["data"]["approveCommand"]["accepted"], true, "{response}");
    });
}

struct CustomerDocument;

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct CustomerDocumentPayload {
    user_id: String,
    doc: skilj_core::blob::BlobRef,
}

impl EventType for CustomerDocument {
    type Payload = CustomerDocumentPayload;
    const NAME: &'static str = "CustomerDocument";
    fn external_creation_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<skilj_core::blob::BlobField> {
        vec![skilj_core::blob::BlobField::with_subject(
            "doc", "user", "user_id",
        )]
    }
}

struct UnprotectedInbound;

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct UnprotectedInboundPayload {
    note: String,
}

impl EventType for UnprotectedInbound {
    type Payload = UnprotectedInboundPayload;
    const NAME: &'static str = "UnprotectedInbound";
    fn external_creation_allowed() -> bool {
        true
    }
}

/// AC3 + OP-7: `forgetSubject` erases legacy `ExternalEvent` parked rows
/// with unredacted PII in `sourceContent` (serialized JSON string or direct
/// object) even when the payload resolves to another subject, non-object or
/// subject-less poison payloads on protected types via `json_mentions`, and
/// parked rows naming the subject through subject-encrypted `blob_fields`
/// while preserving other subjects' rows.
#[test]
fn forgetting_a_subject_erases_legacy_source_content_non_object_and_blob_subject_parked_rows() {
    runtime().block_on(async {
        if test_database_url().await.is_none() {
            return;
        }
        let database_url = test_database_url().await.unwrap();
        let jwks_url = serve_jwks().await;
        let pool = skilj_core::db::connect(&database_url).await.unwrap();

        let admin_subject = unique_name("admin");
        let admin_role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: admin_subject.clone(),
            name: "Admin".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role(&pool, &admin_role)
            .await
            .unwrap();
        let bc_name = unique_name("erasure_parked");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: test_now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        skilj_core::db::insert_bounded_context(&pool, &bc)
            .await
            .unwrap();
        let admin_mapping = RoleAccessMapping {
            role: admin_role.clone(),
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        skilj_core::db::insert_role_access_mapping(&pool, &admin_mapping)
            .await
            .unwrap();

        let key_provider = skilj_core::encryption::InMemoryKeyProvider::from_bytes([42u8; 32]);
        let key_service = skilj_core::encryption::KeyService::new(key_provider);
        let (skilj, _) = Skilj::builder(database_url)
            .pool_options(skilj_core::db::PgPoolOptions::new().max_connections(4))
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(bc_name.clone())
            .event_type::<AccountOpened>()
            .event_type::<CustomerDocument>()
            .event_type::<UnprotectedInbound>()
            .reconciliation_role(admin_subject.clone())
            .key_provider(skilj_core::encryption::InMemoryKeyProvider::from_bytes(
                [42u8; 32],
            ))
            .build()
            .await
            .unwrap();

        skilj_core::db::get_or_create_encryption_key(&pool, &bc_name, "user", "42", &key_service)
            .await
            .unwrap();

        let account_et = skilj_core::db::get_event_type(&pool, &bc_name, "AccountOpened")
            .await
            .unwrap()
            .unwrap();
        let doc_et = skilj_core::db::get_event_type(&pool, &bc_name, "CustomerDocument")
            .await
            .unwrap()
            .unwrap();
        let unprotected_et = skilj_core::db::get_event_type(&pool, &bc_name, "UnprotectedInbound")
            .await
            .unwrap()
            .unwrap();
        let account_token = skilj_core::access_control::create_external_event_token(
            &admin_mapping,
            &account_et,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        let doc_token = skilj_core::access_control::create_external_event_token(
            &admin_mapping,
            &doc_et,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        let unprotected_token = skilj_core::access_control::create_external_event_token(
            &admin_mapping,
            &unprotected_et,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        skilj_core::db::insert_external_event_token(&pool, &account_token)
            .await
            .unwrap();
        skilj_core::db::insert_external_event_token(&pool, &doc_token)
            .await
            .unwrap();
        skilj_core::db::insert_external_event_token(&pool, &unprotected_token)
            .await
            .unwrap();

        let seed = |identifier: &'static str, token_id: &str, request_json: serde_json::Value| {
            let pool = pool.clone();
            let bc_name = bc_name.clone();
            let token_id = token_id.to_string();
            async move {
                skilj_core::db::insert_parked_delivery(
                    &pool,
                    &bc_name,
                    "kafka-inbound",
                    skilj_core::db::ParkedDeliveryKind::ExternalEvent,
                    identifier,
                    Some(&token_id),
                    None,
                    None,
                    &request_json,
                    "timed out",
                    1,
                    test_now(),
                    test_now(),
                )
                .await
                .unwrap()
                .id
            }
        };

        // Legacy unredacted sourceContent (serialized JSON string & direct object),
        // even though payload names user 43.
        seed(
            "legacy-str",
            &account_token.id,
            json!({
                "payload": { "email": "other@example.com", "user_id": "43" },
                "sourceContent": r#"{"email":"p@x","user_id":"42"}"#,
            }),
        )
        .await;
        seed(
            "legacy-obj",
            &account_token.id,
            json!({
                "payload": { "email": "other@example.com", "user_id": "43" },
                "sourceContent": { "user_id": "42" },
            }),
        )
        .await;
        // Redacted sourceContent with payload resolving to another subject (even if
        // email field happens to equal "42"): must be kept.
        let kept_redacted = seed(
            "kept-redacted",
            &account_token.id,
            json!({
                "payload": { "email": "42", "user_id": "43" },
                "sourceContent": "[redacted]",
            }),
        )
        .await;
        // OP-7: non-object payload (from parked_payload) & object missing subject_field.
        seed(
            "non-object",
            &account_token.id,
            json!({
                "payload": "42",
                "sourceContent": "[redacted]",
            }),
        )
        .await;
        seed(
            "missing-subject",
            &account_token.id,
            json!({
                "payload": { "wrong_field": "42" },
                "sourceContent": "[redacted]",
            }),
        )
        .await;
        // Subject-encrypted blob_fields only (no sensitive_fields).
        seed(
            "blob-42",
            &doc_token.id,
            json!({
                "payload": {
                    "user_id": "42",
                    "doc": { "$blob": "b1", "sha256": "aa", "size": 1, "media_type": "text/plain" }
                },
                "sourceContent": "[redacted]",
            }),
        )
        .await;
        let kept_blob = seed(
            "blob-43",
            &doc_token.id,
            json!({
                "payload": {
                    "user_id": "43",
                    "doc": { "$blob": "b2", "sha256": "bb", "size": 1, "media_type": "text/plain" }
                },
                "sourceContent": "[redacted]",
            }),
        )
        .await;
        // CODE-1: unprotected ExternalEvent rows legitimately store raw sourceContent
        // and must survive forgetSubject for unrelated subjects even when sourceContent
        // or payload happens to contain that string.
        let kept_unprotected = seed(
            "unprotected-raw-source",
            &unprotected_token.id,
            json!({
                "payload": { "note": "42" },
                "sourceContent": r#"{"note":"42"}"#,
            }),
        )
        .await;

        let graphql_router = skilj.graphql_router().await.unwrap();
        let jwt = sign_jwt(&admin_subject);
        let response = graphql_request(
            &graphql_router,
            &jwt,
            FORGET_SUBJECT_MUTATION,
            json!({ "bc": bc_name, "subjectKey": "user", "subjectValue": "42" }),
        )
        .await;
        assert!(response.get("errors").is_none(), "{response:?}");

        let mut remaining: Vec<String> = skilj_core::db::list_parked_deliveries(&pool, &bc_name)
            .await
            .unwrap()
            .into_iter()
            .map(|d| d.id)
            .collect();
        remaining.sort();
        let mut expected = vec![kept_redacted, kept_blob, kept_unprotected];
        expected.sort();
        assert_eq!(remaining, expected);
    });
}
