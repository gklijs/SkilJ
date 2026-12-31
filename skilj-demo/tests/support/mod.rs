//! Shared integration-test harness for `tests/banking.rs`/`tests/
//! courses.rs` - not its own test binary (it lives under `tests/support/`,
//! not directly under `tests/`, so cargo doesn't compile it as one; each
//! of the two real test files pulls it in via `mod support;`). Same
//! `DATABASE_URL`-then-embedded-Postgres-then-skip provisioning and
//! direct-`db::`-seeding bootstrap every end-to-end test elsewhere in
//! this repo already uses (see e.g. `skilj/tests/command_trigger.rs`'s
//! own doc comment) - factored into one place here since this crate,
//! unlike the rest of the workspace, doesn't need to keep each test file
//! independently copy-pasteable.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]
#![allow(
    dead_code,
    reason = "each test binary that includes this module uses a different part of it"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jiff::Timestamp;
use jsonwebtoken::{EncodingKey, Header};
use serde::de::DeserializeOwned;
use serde_json::json;
use skilj::Skilj;
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
use skilj_core::shared::{generate_token_id, generate_token_secret};
use tower::ServiceExt;

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

pub struct TestDb {
    pub database_url: String,
    pub pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for skilj-demo tests")
    })
}

pub async fn test_db() -> Option<(String, Pool)> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| (db.database_url.clone(), db.pool.clone()))
}

async fn connect_and_migrate(database_url: &str, label: &str) -> Option<Pool> {
    let pool = match db::connect(database_url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to {label} failed: {e}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    Some(pool)
}

async fn provision() -> Option<TestDb> {
    let database_url = skilj_test_support::database_url("skilj_demo_test").await?;

    let pool = connect_and_migrate(&database_url, "the test database").await?;
    Some(TestDb { database_url, pool })
}

pub fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

pub fn test_now() -> Timestamp {
    Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

// --- bootstrap: seed an admin Role with access to both bounded contexts ---

/// `skilj_demo::register()` always registers under the fixed names
/// `skilj_demo::banking::BOUNDED_CONTEXT`/`courses::BOUNDED_CONTEXT`, so
/// (unlike every other test file in this workspace) this harness can't
/// uniquify the bounded context itself per test - only the entity ids
/// inside it (`unique_name("account")` etc). Creating each bounded
/// context row is therefore done at most once per test binary, guarded
/// by its own `OnceCell` so two `#[test]`s racing to seed it can't
/// double-insert.
static BOUNDED_CONTEXTS_READY: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();

async fn ensure_bounded_contexts(pool: &Pool) {
    BOUNDED_CONTEXTS_READY
        .get_or_init(|| async {
            for name in [
                skilj_demo::banking::BOUNDED_CONTEXT,
                skilj_demo::courses::BOUNDED_CONTEXT,
            ] {
                if db::get_bounded_context(pool, name).await.unwrap().is_none() {
                    db::insert_bounded_context(
                        pool,
                        &BoundedContext {
                            name: name.to_string(),
                            status: BoundedContextStatus::Active,
                            created_at: test_now(),
                            created_by: ContextCreator::SystemCreator,
                            template: None,
                        },
                    )
                    .await
                    .unwrap();
                }
            }
        })
        .await;
}

/// A fresh admin `Role`, granted `Admin` access to both bounded contexts.
/// Safe to call once per `#[test]` (each gets its own `Role`, so unlike
/// `ensure_bounded_contexts` there's nothing to deduplicate).
pub async fn seed_admin(pool: &Pool) -> Vec<RoleAccessMapping> {
    ensure_bounded_contexts(pool).await;

    let external_subject = unique_name("subject");
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject,
        name: "Test Admin".into(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();

    let mut mappings = Vec::new();
    for name in [
        skilj_demo::banking::BOUNDED_CONTEXT,
        skilj_demo::courses::BOUNDED_CONTEXT,
    ] {
        let bounded_context = db::get_bounded_context(pool, name)
            .await
            .unwrap()
            .expect("ensure_bounded_contexts just made sure this exists");
        let mapping = RoleAccessMapping {
            role: role.clone(),
            bounded_context,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(pool, &mapping)
            .await
            .unwrap();
        mappings.push(mapping);
    }
    mappings
}

/// A fully-built `Skilj` with both `skilj_demo` bounded contexts
/// reconciled, plus the `RoleAccessMapping`s reconciliation used - a
/// `#[test]` mints its own `CommandToken`s from the mapping matching
/// whichever bounded context it needs (see `mint_command_token`).
pub async fn setup() -> (Skilj, Pool, Vec<RoleAccessMapping>) {
    let (database_url, pool) = test_db()
        .await
        .expect("test_db() must be Some - caller already checked");
    let mappings = seed_admin(&pool).await;
    let external_subject = mappings[0].role.external_subject.clone();

    let (skilj, report) = skilj_demo::register(Skilj::builder(database_url))
        .reconciliation_role(external_subject)
        .build()
        .await
        .unwrap();
    assert_eq!(report.skipped_no_access, Vec::<String>::new());

    (skilj, pool, mappings)
}

pub fn mapping_for<'a>(
    mappings: &'a [RoleAccessMapping],
    bounded_context: &str,
) -> &'a RoleAccessMapping {
    mappings
        .iter()
        .find(|m| m.bounded_context.name == bounded_context)
        .expect("setup() seeds a mapping for every skilj_demo bounded context")
}

pub async fn mint_command_token(
    pool: &Pool,
    mapping: &RoleAccessMapping,
    bounded_context: &str,
    command_type_name: &str,
) -> String {
    let command_type = db::get_command_type(pool, bounded_context, command_type_name)
        .await
        .unwrap()
        .unwrap_or_else(|| {
            panic!("{bounded_context}/{command_type_name} must already be registered")
        });
    let token = access_control::create_command_token(
        mapping,
        &command_type,
        generate_token_id(),
        generate_token_secret(),
        None,
        test_now(),
    )
    .unwrap();
    db::insert_command_token(pool, &token).await.unwrap();
    format!("{}.{}", token.id, token.secret)
}

// --- HTTP: POST /v1/commands/trigger ---

/// Triggers `payload` against `/v1/commands/trigger` with `credential`
/// and returns the decoded JSON response - always `200`, since a business
/// rejection is a legitimate outcome carried in the body
/// (`{"accepted": false, ...}`), not an HTTP error (docs/architecture.md
/// §5.4/§7.3). Clones `router` internally so a `#[test]` can call this
/// more than once against the same `Skilj::rest_router()`.
pub async fn trigger(
    router: &axum::Router,
    credential: &str,
    payload: serde_json::Value,
) -> serde_json::Value {
    let request = Request::builder()
        .method("POST")
        .uri("/v1/commands/trigger")
        .header("authorization", format!("Bearer {credential}"))
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&serde_json::json!({ "payload": payload })).unwrap(),
        ))
        .unwrap();

    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a well-formed CommandTrigger request always renders 200, accepted or not"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

pub fn accepted(response: &serde_json::Value) -> bool {
    response["accepted"]
        .as_bool()
        .expect("CommandTriggerResponse.accepted is always present")
}

pub fn rejection_kind(response: &serde_json::Value) -> &str {
    response["rejectionKind"]
        .as_str()
        .expect("a rejected response always carries rejectionKind")
}

// --- projection reads ---

pub async fn projection_state<T: DeserializeOwned + Default>(
    pool: &Pool,
    bounded_context: &str,
    projection_name: &str,
    key: &str,
) -> T {
    match db::get_projection_state(pool, bounded_context, projection_name, key)
        .await
        .unwrap()
    {
        Some(json) => serde_json::from_str(&json).unwrap(),
        None => T::default(),
    }
}

// --- JWT: a local JWKS server and tokens signed for it ---
//
// The fixed, publicly-known test RSA keypair `skilj/tests/graphql_admin_console.rs`
// uses (that file's own doc comment explains why reusing it is fine) -
// shared by `graphql_auth.rs` and `agent_tools.rs`.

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
pub const TEST_ISSUER: &str = "https://idp.example.test/";
/// The `aud` this deployment's tokens carry - `IdpConfig` requires one.
pub const TEST_AUDIENCE: &str = "skilj-test-client";

pub async fn serve_jwks() -> String {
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
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}/jwks.json")
}

/// A JWT for `subject` signed with the test key, carrying `audiences` as
/// its `aud`: a single string for one, an array for several (a token is
/// accepted wherever any of them is configured).
pub fn sign_jwt(subject: &str, audiences: &[&str]) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(TEST_KID.to_string());
    let aud = match audiences {
        [one] => json!(one),
        several => json!(several),
    };
    let claims = json!({
        "sub": subject,
        "iss": TEST_ISSUER,
        "aud": aud,
        "exp": (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).as_second(),
    });
    let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes()).unwrap();
    jsonwebtoken::encode(&header, &claims, &key).unwrap()
}
