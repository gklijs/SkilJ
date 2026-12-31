//! Blobs through their whole life (issue #132, docs/architecture.md §239):
//! the REST upload and download routes and who they let through; bytes
//! encrypted under a subject's key and erased with it; orphan collection,
//! and what holds a blob back from it; and a deleted bounded context's
//! bytes. Same `DATABASE_URL`-then-embedded-Postgres-then-skip harness as
//! `blob_references.rs`.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures_util::StreamExt;
use http_body_util::BodyExt;
use jiff::Timestamp;
use jsonwebtoken::{EncodingKey, Header};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use skilj::{CommandType, EventType, IdpConfig, SigningAlgorithm, Skilj};
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::blob::{BlobField, BlobRef};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool, PostgresBlobStore};
use skilj_core::encryption::{InMemoryKeyProvider, KeyService};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{generate_token_id, generate_token_secret, CommandDecision, PrivateField};
use tower::ServiceExt;

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct FiledPayload {
    customer_id: String,
    document: BlobRef,
}

struct Filed;
impl EventType for Filed {
    type Payload = FiledPayload;
    const NAME: &'static str = "Filed";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
}

struct FiledPrivately;
impl EventType for FiledPrivately {
    type Payload = FiledPayload;
    const NAME: &'static str = "FiledPrivately";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
    fn private_fields() -> Vec<PrivateField> {
        vec![PrivateField {
            field: "document".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
}

struct FiledForCustomer;
impl EventType for FiledForCustomer {
    type Payload = FiledPayload;
    const NAME: &'static str = "FiledForCustomer";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject(
            "document",
            "customer",
            "customer_id",
        )]
    }
}

/// What a bridge's messages become: `body` always a reference, `note` free.
#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct InboundPayload {
    customer_id: String,
    body: BlobRef,
    #[serde(default)]
    note: Option<String>,
}

struct Inbound;
impl EventType for Inbound {
    type Payload = InboundPayload;
    const NAME: &'static str = "Inbound";
    fn external_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("body")]
    }
}

enum NoEvents {}

impl BoundedContextEvent for NoEvents {
    fn try_from_event(_event: &Event) -> Option<Result<Self, serde_json::Error>> {
        None
    }
}

/// Needs an approval, so its payload is stored as a proposal first.
struct ApprovedFiling;
impl CommandType for ApprovedFiling {
    type Payload = FiledPayload;
    type Event = NoEvents;
    const NAME: &'static str = "ApprovedFiling";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn requires_approval() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: Vec::new() }
    }
}

struct InboundForCustomer;
impl EventType for InboundForCustomer {
    type Payload = FiledPayload;
    const NAME: &'static str = "InboundForCustomer";
    fn external_creation_allowed() -> bool {
        true
    }
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject(
            "document",
            "customer",
            "customer_id",
        )]
    }
}

struct Scoped;
impl EventType for Scoped {
    type Payload = FiledPayload;
    const NAME: &'static str = "Scoped";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping::new(
            "customer",
            "customer_id",
        )]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("customer")
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
}

struct DirectCommand;
impl CommandType for DirectCommand {
    type Payload = FiledPayload;
    type Event = NoEvents;
    const NAME: &'static str = "DirectCommand";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: Vec::new() }
    }
}

struct RejectedCommand;
impl CommandType for RejectedCommand {
    type Payload = FiledPayload;
    type Event = NoEvents;
    const NAME: &'static str = "RejectedCommand";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Rejected {
            kind: "rejected".to_string(),
            reason: "denied".to_string(),
        }
    }
}

struct ScopedSecretCommand;
impl CommandType for ScopedSecretCommand {
    type Payload = FiledPayload;
    type Event = NoEvents;
    const NAME: &'static str = "ScopedSecretCommand";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping::new(
            "customer",
            "customer_id",
        )]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("customer")
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject(
            "document",
            "customer",
            "customer_id",
        )]
    }
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: Vec::new() }
    }
}

struct DisabledExternal;
impl EventType for DisabledExternal {
    type Payload = FiledPayload;
    const NAME: &'static str = "DisabledExternal";
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
}

struct DisabledDirect;
impl EventType for DisabledDirect {
    type Payload = FiledPayload;
    const NAME: &'static str = "DisabledDirect";
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
}

struct DisabledCommand;
impl CommandType for DisabledCommand {
    type Payload = FiledPayload;
    type Event = NoEvents;
    const NAME: &'static str = "DisabledCommand";
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: Vec::new() }
    }
}

struct ScopedCustomerEncrypted;
impl EventType for ScopedCustomerEncrypted {
    type Payload = FiledPayload;
    const NAME: &'static str = "ScopedCustomerEncrypted";
    fn external_creation_allowed() -> bool {
        true
    }
    fn direct_creation_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping::new(
            "customer",
            "customer_id",
        )]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("customer")
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject(
            "document",
            "customer",
            "customer_id",
        )]
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct TenantMappedPayload {
    tenant_id: String,
    secondary_tenant: String,
    document: BlobRef,
}

struct TenantMappedEncrypted;
impl EventType for TenantMappedEncrypted {
    type Payload = TenantMappedPayload;
    const NAME: &'static str = "TenantMappedEncrypted";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![
            skilj_core::shared::TagMapping::new("tenant", "tenant_id"),
            skilj_core::shared::TagMapping::new("tenant", "secondary_tenant"),
        ]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("tenant")
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject(
            "document",
            "customer",
            "secondary_tenant",
        )]
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct TenantUntiedPayload {
    tenant_id: String,
    customer_id: String,
    document: BlobRef,
}

struct TenantUntiedSubject;
impl EventType for TenantUntiedSubject {
    type Payload = TenantUntiedPayload;
    const NAME: &'static str = "TenantUntiedSubject";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![skilj_core::shared::TagMapping::new("tenant", "tenant_id")]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("tenant")
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::with_subject(
            "document",
            "customer",
            "customer_id",
        )]
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct UnrelatedPayload {
    note: String,
}

struct UnrelatedEvent;
impl EventType for UnrelatedEvent {
    type Payload = UnrelatedPayload;
    const NAME: &'static str = "UnrelatedEvent";
    fn direct_creation_allowed() -> bool {
        true
    }
}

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

static TEST_DB: tokio::sync::OnceCell<Option<(String, Pool)>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| tokio::runtime::Runtime::new().expect("a tokio runtime"))
}

async fn test_db() -> Option<(String, Pool)> {
    TEST_DB
        .get_or_init(|| async {
            let url = skilj_test_support::database_url("skilj_blob_lifecycle_test").await?;
            let pool =
                match db::connect_with(&url, db::PgPoolOptions::new().max_connections(4)).await {
                    Ok(pool) => pool,
                    Err(e) => {
                        eprintln!("skipping: connecting to the test database failed: {e}");
                        return None;
                    }
                };
            db::migrate(&pool)
                .await
                .expect("a migration failing is the code under test failing, never a skip");
            Some((url, pool))
        })
        .await
        .clone()
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

fn now() -> jiff::Timestamp {
    Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

struct Served(tokio::task::JoinHandle<()>);

impl Served {
    async fn stop(mut self) {
        self.0.abort();
        let _ = (&mut self.0).await;
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Setup {
    skilj: Skilj,
    pool: Pool,
    bc: String,
    mapping: RoleAccessMapping,
}

impl Setup {
    async fn shutdown(self) {
        self.skilj
            .shutdown(std::time::Duration::from_secs(10))
            .await;
    }
    async fn writer(&self, event_type: &str) -> String {
        self.scoped_direct_token(event_type, None).await
    }

    async fn scoped_direct_token(&self, event_type: &str, scope: Option<&str>) -> String {
        let event_type = db::get_event_type(&self.pool, &self.bc, event_type)
            .await
            .unwrap()
            .unwrap();
        let token = access_control::create_direct_creation_token(
            &self.mapping,
            &event_type,
            generate_token_id(),
            generate_token_secret(),
            scope.map(str::to_string),
            now(),
        )
        .unwrap();
        db::insert_direct_creation_token(&self.pool, &token)
            .await
            .unwrap();
        format!("{}.{}", token.id, token.secret)
    }

    async fn reader(&self, event_type: &str, scope: Option<&str>) -> String {
        let event_type = db::get_event_type(&self.pool, &self.bc, event_type)
            .await
            .unwrap()
            .unwrap();
        let token = access_control::create_event_read_token(
            &self.mapping,
            &event_type,
            generate_token_id(),
            generate_token_secret(),
            scope.map(str::to_string),
            None,
            None,
            None,
            now(),
        )
        .unwrap();
        db::insert_event_read_token(&self.pool, &token)
            .await
            .unwrap();
        format!("{}.{}", token.id, token.secret)
    }

    async fn upload(&self, credential: &str, query: &str, bytes: Vec<u8>) -> (StatusCode, Vec<u8>) {
        let request = Request::builder()
            .method("POST")
            .uri(format!("/v1/blobs/{}{query}", self.bc))
            .header("authorization", format!("Bearer {credential}"))
            .header("content-type", "application/pdf")
            .body(Body::from(bytes))
            .unwrap();
        self.send(request).await
    }

    async fn download(&self, credential: &str, id: &str) -> (StatusCode, Vec<u8>) {
        let request = Request::builder()
            .uri(format!("/v1/blobs/{}/{id}", self.bc))
            .header("authorization", format!("Bearer {credential}"))
            .body(Body::empty())
            .unwrap();
        self.send(request).await
    }

    async fn file(&self, credential: &str, customer: &str, reference: &BlobRef) -> StatusCode {
        let body = serde_json::json!({
            "payload": {"customer_id": customer, "document": reference},
        });
        let request = Request::builder()
            .method("POST")
            .uri("/v1/events/direct")
            .header("authorization", format!("Bearer {credential}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        self.send(request).await.0
    }

    async fn send(&self, request: Request<Body>) -> (StatusCode, Vec<u8>) {
        let response = self.skilj.rest_router().oneshot(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, body.to_vec())
    }

    async fn graphql(
        &self,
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
        let router = self.skilj.graphql_router().await.unwrap();
        let response = router.oneshot(request).await.unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&body).unwrap()
    }

    /// The real REST surface on a real port, for a bridge's own HTTP client.
    async fn serve(&self) -> (String, Served) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let router = self.skilj.rest_router();
        let handle = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (url, Served(handle))
    }

    async fn external_token(&self, event_type: &str) -> String {
        self.scoped_external_token(event_type, None).await
    }

    async fn scoped_external_token(&self, event_type: &str, scope: Option<&str>) -> String {
        let event_type = db::get_event_type(&self.pool, &self.bc, event_type)
            .await
            .unwrap()
            .unwrap();
        let token = access_control::create_external_event_token(
            &self.mapping,
            &event_type,
            generate_token_id(),
            generate_token_secret(),
            scope.map(str::to_string),
            now(),
        )
        .unwrap();
        db::insert_external_event_token(&self.pool, &token)
            .await
            .unwrap();
        format!("{}.{}", token.id, token.secret)
    }

    async fn command_token(&self, command_type: &str) -> String {
        self.scoped_command_token(command_type, None).await
    }

    async fn scoped_command_token(&self, command_type: &str, scope: Option<&str>) -> String {
        let command_type = db::get_command_type(&self.pool, &self.bc, command_type)
            .await
            .unwrap()
            .unwrap();
        let token = access_control::create_command_token(
            &self.mapping,
            &command_type,
            generate_token_id(),
            generate_token_secret(),
            scope.map(str::to_string),
            now(),
        )
        .unwrap();
        db::insert_command_token(&self.pool, &token).await.unwrap();
        format!("{}.{}", token.id, token.secret)
    }

    async fn grant_role(
        &self,
        prefix: &str,
        level: AccessLevel,
        scope: Option<&str>,
        can_read_sensitive: bool,
        capabilities: &[&str],
    ) -> (RoleAccessMapping, String) {
        let subject = unique_name(prefix);
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: subject.clone(),
            name: prefix.to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role(&self.pool, &role).await.unwrap();
        let mapping = RoleAccessMapping {
            role,
            bounded_context: self.mapping.bounded_context.clone(),
            level,
            can_read_sensitive,
            scope: scope.map(str::to_string),
            capabilities: capabilities.iter().map(|c| (*c).to_string()).collect(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(&self.pool, &mapping)
            .await
            .unwrap();
        (mapping, sign_jwt(&subject))
    }

    async fn encryption_key_count(&self, subject_key: &str, subject_value: &str) -> i64 {
        let (count,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM \"bc_{}\".encryption_keys \
             WHERE subject_key = $1 AND subject_value = $2",
            self.bc
        )))
        .bind(subject_key)
        .bind(subject_value)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        count
    }

    async fn trigger(&self, credential: &str, payload: serde_json::Value) -> (StatusCode, Vec<u8>) {
        let request = Request::builder()
            .method("POST")
            .uri("/v1/commands/trigger")
            .header("authorization", format!("Bearer {credential}"))
            .header("content-type", "application/json")
            .body(Body::from(json!({ "payload": payload }).to_string()))
            .unwrap();
        self.send(request).await
    }

    async fn state(&self, id: &str) -> &'static str {
        db::get_blob(&self.pool, &self.bc, id)
            .await
            .unwrap()
            .unwrap()
            .state
            .unwrap()
            .as_str()
    }

    async fn collect_at(&self, at: jiff::Timestamp) -> db::CollectedBlobs {
        db::collect_blobs(
            &self.pool,
            &store(self),
            &self.bc,
            at - jiff::SignedDuration::from_hours(24),
            at,
            100,
        )
        .await
        .unwrap()
    }

    async fn stored_bytes(&self, storage_key: &str) -> Option<Vec<u8>> {
        let row: Option<(Vec<u8>,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT bytes FROM \"bc_{}\".blob_bytes WHERE storage_key = $1",
            self.bc
        )))
        .bind(storage_key)
        .fetch_optional(&self.pool)
        .await
        .unwrap();
        row.map(|(bytes,)| bytes)
    }
}

async fn setup() -> Setup {
    setup_with(None).await
}

async fn setup_with(idp: Option<IdpConfig>) -> Setup {
    setup_custom(idp, None, |builder| {
        builder
            .event_type::<Filed>()
            .event_type::<FiledPrivately>()
            .event_type::<FiledForCustomer>()
            .event_type::<InboundForCustomer>()
            .event_type::<Scoped>()
            .event_type::<Inbound>()
            .command_type::<ApprovedFiling>()
    })
    .await
}

async fn setup_custom(
    idp: Option<IdpConfig>,
    max_blob_bytes: Option<u64>,
    configure: impl FnOnce(skilj::SkiljBuilder) -> skilj::SkiljBuilder,
) -> Setup {
    let (url, pool) = test_db().await.expect("caller already checked");
    let external_subject = unique_name("subject");
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: external_subject.clone(),
        name: "Reconciliation Role".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    db::insert_role(&pool, &role).await.unwrap();
    let bc_name = unique_name("files");
    let bc = BoundedContext {
        name: bc_name.clone(),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(&pool, &bc).await.unwrap();
    let mapping = RoleAccessMapping {
        role,
        bounded_context: bc,
        level: AccessLevel::Admin,
        can_read_sensitive: false,
        scope: None,
        capabilities: Default::default(),
        delegable: Default::default(),
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    db::insert_role_access_mapping(&pool, &mapping)
        .await
        .unwrap();
    let mut builder = match idp {
        Some(idp) => Skilj::builder(url).identity_provider(idp),
        None => Skilj::builder(url),
    }
    .pool_options(db::PgPoolOptions::new().max_connections(3))
    .key_service(key_service())
    .bounded_context(bc_name.clone());
    if let Some(max_blob_bytes) = max_blob_bytes {
        builder = builder.max_blob_bytes(max_blob_bytes);
    }
    let (skilj, _) = configure(builder)
        .reconciliation_role(external_subject)
        .build()
        .await
        .unwrap();
    Setup {
        skilj,
        pool,
        bc: bc_name,
        mapping,
    }
}

fn error_code(body: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(body).unwrap()["code"]
        .as_str()
        .unwrap()
        .to_string()
}

fn key_service() -> KeyService {
    KeyService::new(InMemoryKeyProvider::from_bytes([9; 32]))
}

fn reference(body: &[u8]) -> BlobRef {
    serde_json::from_slice(body).unwrap()
}

fn store(setup: &Setup) -> PostgresBlobStore {
    PostgresBlobStore::new(setup.pool.clone())
}

#[test]
fn a_blob_goes_up_and_comes_down_for_a_reader_of_a_referencing_event() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("Filed").await;
        // Over a megabyte, so it can't be taking a shortcut through a limit.
        let bytes = vec![7u8; 3 * 1024 * 1024 + 11];
        let (status, body) = setup.upload(&writer, "", bytes.clone()).await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let reference = reference(&body);
        assert_eq!(reference.size, bytes.len() as u64);

        // Nothing references it yet, so it's nobody's to read.
        let reader = setup.reader("Filed", None).await;
        assert_eq!(
            setup.download(&reader, &reference.id).await.0,
            StatusCode::NOT_FOUND
        );

        assert_eq!(
            setup.file(&writer, "c1", &reference).await,
            StatusCode::CREATED
        );
        let (status, served) = setup.download(&reader, &reference.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(served, bytes);

        // A reader of another type gets what a missing blob gets.
        let other = setup.reader("FiledPrivately", None).await;
        assert_eq!(
            setup.download(&other, &reference.id).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            setup.download(&other, "no-such-blob").await.0,
            StatusCode::NOT_FOUND
        );
        setup.shutdown().await;
    });
}

#[test]
fn upload_needs_a_token_whose_type_declares_a_blob_field() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        // A reader's token doesn't write.
        let reader = setup.reader("Filed", None).await;
        assert_eq!(
            setup.upload(&reader, "", vec![1]).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            setup.upload("nope.nope", "", vec![1]).await.0,
            StatusCode::UNAUTHORIZED
        );
        // A subject its type doesn't declare.
        let writer = setup.writer("Filed").await;
        let (status, _) = setup
            .upload(&writer, "?subjectKey=customer&subjectValue=c1", vec![1])
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        setup.shutdown().await;
    });
}

#[test]
fn a_private_blob_field_is_refused_to_a_token() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("FiledPrivately").await;
        let (status, body) = setup.upload(&writer, "", vec![1, 2, 3]).await;
        assert_eq!(status, StatusCode::CREATED);
        let reference = reference(&body);
        assert_eq!(
            setup.file(&writer, "c1", &reference).await,
            StatusCode::CREATED
        );
        let reader = setup.reader("FiledPrivately", None).await;
        assert_eq!(
            setup.download(&reader, &reference.id).await.0,
            StatusCode::NOT_FOUND
        );
        // The event's creator is the default private reader of an `own` field.
        let creator =
            db::blob_access_for_mapping(&setup.pool, &setup.bc, &reference.id, &setup.mapping)
                .await
                .unwrap();
        assert!(!creator, "the Role didn't create it; the token did");
        setup.shutdown().await;
    });
}

#[test]
fn a_blob_with_a_subject_is_stored_sealed_and_erased_with_the_subject() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("FiledForCustomer").await;
        // More than one frame, and exactly the kind of bytes one could spot.
        let bytes: Vec<u8> = b"personal document "
            .iter()
            .copied()
            .cycle()
            .take(200_000)
            .collect();
        let (status, body) = setup
            .upload(
                &writer,
                "?subjectKey=customer&subjectValue=c1",
                bytes.clone(),
            )
            .await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let reference = reference(&body);
        assert_eq!(reference.size, bytes.len() as u64);

        let record = db::get_blob(&setup.pool, &setup.bc, &reference.id)
            .await
            .unwrap()
            .unwrap();
        let stored = setup.stored_bytes(&record.storage_key).await.unwrap();
        assert!(
            !stored.windows(17).any(|w| w == b"personal document"),
            "the store holds plaintext"
        );

        // Another subject's event can't take this subject's blob.
        assert_eq!(
            setup.file(&writer, "c2", &reference).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            setup.file(&writer, "c1", &reference).await,
            StatusCode::CREATED
        );

        // No token decrypts: REST reads never do.
        let reader = setup.reader("FiledForCustomer", None).await;
        assert_eq!(
            setup.download(&reader, &reference.id).await.0,
            StatusCode::NOT_FOUND
        );

        let key_service = key_service();
        let (_, mut stream) = db::read_blob(
            &setup.pool,
            &store(&setup),
            &setup.bc,
            &reference.id,
            Some(&key_service),
        )
        .await
        .unwrap()
        .unwrap();
        let mut served = Vec::new();
        while let Some(chunk) = stream.next().await {
            served.extend(chunk.unwrap());
        }
        assert_eq!(served, bytes);

        // Forgotten: not served at once, and the next pass removes the bytes.
        db::forget_subject_in_blobs(&setup.pool, &setup.bc, "customer", "c1", now())
            .await
            .unwrap();
        db::destroy_encryption_key(&setup.pool, &setup.bc, "customer", "c1", now())
            .await
            .unwrap();
        assert!(db::read_blob(
            &setup.pool,
            &store(&setup),
            &setup.bc,
            &reference.id,
            Some(&key_service),
        )
        .await
        .unwrap()
        .is_none());
        let collected = db::collect_blobs(
            &setup.pool,
            &store(&setup),
            &setup.bc,
            now() - jiff::SignedDuration::from_hours(24),
            now(),
            100,
        )
        .await
        .unwrap();
        assert_eq!(collected.bytes_removed, 1);
        assert!(setup.stored_bytes(&record.storage_key).await.is_none());
        setup.shutdown().await;
    });
}

#[test]
fn a_role_reads_what_it_can_read_a_reference_to() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let access = |id: String, mapping: RoleAccessMapping| {
            let pool = setup.pool.clone();
            let bc = setup.bc.clone();
            async move {
                db::blob_access_for_mapping(&pool, &bc, &id, &mapping)
                    .await
                    .unwrap()
            }
        };
        // An ordinary field: any grant in the bounded context reads it.
        let writer = setup.writer("Filed").await;
        let (_, body) = setup.upload(&writer, "", vec![1]).await;
        let plain = reference(&body);
        assert!(
            !access(plain.id.clone(), setup.mapping.clone()).await,
            "nothing references it"
        );
        assert_eq!(setup.file(&writer, "c1", &plain).await, StatusCode::CREATED);
        assert!(access(plain.id.clone(), setup.mapping.clone()).await);

        // A private one: refused to a Role with no claim on it.
        let writer = setup.writer("FiledPrivately").await;
        let (_, body) = setup.upload(&writer, "", vec![2]).await;
        let private = reference(&body);
        assert_eq!(
            setup.file(&writer, "c1", &private).await,
            StatusCode::CREATED
        );
        assert!(!access(private.id.clone(), setup.mapping.clone()).await);

        // A subject's: needs `can_read_sensitive`, or to be the subject.
        let writer = setup.writer("FiledForCustomer").await;
        let (_, body) = setup
            .upload(&writer, "?subjectKey=customer&subjectValue=c1", vec![3])
            .await;
        let sealed = reference(&body);
        assert_eq!(
            setup.file(&writer, "c1", &sealed).await,
            StatusCode::CREATED
        );
        assert!(!access(sealed.id.clone(), setup.mapping.clone()).await);
        let mut reader = setup.mapping.clone();
        reader.can_read_sensitive = true;
        assert!(access(sealed.id.clone(), reader).await);
        let mut subject = setup.mapping.clone();
        subject.role.external_subject = "c1".to_string();
        assert!(access(sealed.id.clone(), subject).await);
        setup.shutdown().await;
    });
}

#[test]
fn a_roles_jwt_uploads_with_the_capability_and_downloads_what_it_can_read() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let jwks_url = serve_jwks().await;
        let setup = setup_with(Some(IdpConfig::new(
            jwks_url.parse().unwrap(),
            TEST_ISSUER,
            TEST_AUDIENCE,
            SigningAlgorithm::Rs256,
        )))
        .await;
        let jwt = sign_jwt(&setup.mapping.role.external_subject);

        // The grant has no `blob-upload` yet.
        assert_eq!(
            setup.upload(&jwt, "", vec![1]).await.0,
            StatusCode::FORBIDDEN
        );
        sqlx::query(
            "UPDATE role_access_mappings SET capabilities = array_append(capabilities, $1) \
             WHERE role_id = $2",
        )
        .bind(skilj_rest::blobs::BLOB_UPLOAD_CAPABILITY)
        .bind(&setup.mapping.role.id)
        .execute(&setup.pool)
        .await
        .unwrap();
        let (status, body) = setup.upload(&jwt, "", vec![1, 2]).await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let reference = reference(&body);

        // Nothing references it yet, so not even its uploader reads it.
        assert_eq!(
            setup.download(&jwt, &reference.id).await.0,
            StatusCode::NOT_FOUND
        );
        let writer = setup.writer("Filed").await;
        assert_eq!(
            setup.file(&writer, "c1", &reference).await,
            StatusCode::CREATED
        );
        let (status, served) = setup.download(&jwt, &reference.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(served, vec![1, 2]);

        // Someone else's JWT, with no Role behind it.
        let stranger = sign_jwt("nobody");
        assert_eq!(
            setup.download(&stranger, &reference.id).await.0,
            StatusCode::UNAUTHORIZED
        );
        setup.shutdown().await;
    });
}

#[test]
fn a_token_scoped_to_one_owner_reads_only_that_owners_blobs() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("Scoped").await;
        let (_, body) = setup.upload(&writer, "", vec![4]).await;
        let reference = reference(&body);
        assert_eq!(
            setup.file(&writer, "c1", &reference).await,
            StatusCode::CREATED
        );
        let owner = setup.reader("Scoped", Some("c1")).await;
        assert_eq!(
            setup.download(&owner, &reference.id).await.0,
            StatusCode::OK
        );
        let other = setup.reader("Scoped", Some("c2")).await;
        assert_eq!(
            setup.download(&other, &reference.id).await.0,
            StatusCode::NOT_FOUND
        );
        setup.shutdown().await;
    });
}

#[test]
fn tampered_stored_bytes_end_the_stream_in_an_error() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("FiledForCustomer").await;
        let (_, body) = setup
            .upload(
                &writer,
                "?subjectKey=customer&subjectValue=c9",
                vec![5; 100_000],
            )
            .await;
        let reference = reference(&body);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".blob_bytes SET bytes = substring(bytes FROM 1 FOR 65564)",
            setup.bc
        )))
        .execute(&setup.pool)
        .await
        .unwrap();
        let key_service = key_service();
        let (_, mut stream) = db::read_blob(
            &setup.pool,
            &store(&setup),
            &setup.bc,
            &reference.id,
            Some(&key_service),
        )
        .await
        .unwrap()
        .unwrap();
        let mut failed = false;
        while let Some(chunk) = stream.next().await {
            failed |= chunk.is_err();
        }
        assert!(failed, "a cut-off blob must not read as complete");
        setup.shutdown().await;
    });
}

#[test]
fn collection_takes_orphans_and_spares_what_is_referenced_or_pinned() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("Filed").await;
        let mut references = Vec::new();
        for byte in 0..3u8 {
            let (_, body) = setup.upload(&writer, "", vec![byte]).await;
            references.push(reference(&body));
        }
        let (orphan, referenced, pinned) = (&references[0], &references[1], &references[2]);
        assert_eq!(
            setup.file(&writer, "c1", referenced).await,
            StatusCode::CREATED
        );
        let parked = db::insert_parked_delivery_holding_blobs(
            &setup.pool,
            &setup.bc,
            "kafka:test",
            db::ParkedDeliveryKind::ExternalEvent,
            "t:0:1",
            Some("token"),
            &[],
            &[BlobField::new("document")],
            &json!({"payload": {"document": pinned}}),
            "refused",
            1,
            now(),
            now(),
        )
        .await
        .unwrap()
        .unwrap();

        // All three are past the grace period.
        let later = now() + jiff::SignedDuration::from_hours(25);
        let cutoff = later - jiff::SignedDuration::from_hours(24);
        let collected =
            db::collect_blobs(&setup.pool, &store(&setup), &setup.bc, cutoff, later, 100)
                .await
                .unwrap();
        assert_eq!(collected.orphans, 1);
        assert_eq!(collected.bytes_removed, 1);
        let state = |id: String| {
            let pool = setup.pool.clone();
            let bc = setup.bc.clone();
            async move {
                db::get_blob(&pool, &bc, &id)
                    .await
                    .unwrap()
                    .unwrap()
                    .state
                    .unwrap()
                    .as_str()
            }
        };
        assert_eq!(state(orphan.id.clone()).await, "deleted");
        assert_eq!(state(referenced.id.clone()).await, "referenced");
        assert_eq!(state(pinned.id.clone()).await, "pending");
        // A reference to a collected blob is refused.
        assert_eq!(
            setup.file(&writer, "c1", orphan).await,
            StatusCode::BAD_REQUEST
        );

        // The parked delivery goes: a fresh grace period, not instant loss.
        db::delete_parked_delivery(&setup.pool, &setup.bc, &parked.id)
            .await
            .unwrap();
        let collected =
            db::collect_blobs(&setup.pool, &store(&setup), &setup.bc, cutoff, later, 100)
                .await
                .unwrap();
        assert_eq!(collected.orphans, 0);
        assert_eq!(state(pinned.id.clone()).await, "pending");
        let much_later = later + jiff::SignedDuration::from_hours(25);
        let collected = db::collect_blobs(
            &setup.pool,
            &store(&setup),
            &setup.bc,
            much_later - jiff::SignedDuration::from_hours(24),
            much_later,
            100,
        )
        .await
        .unwrap();
        assert_eq!(collected.orphans, 1);
        assert_eq!(state(pinned.id.clone()).await, "deleted");
        setup.shutdown().await;
    });
}

#[test]
fn a_deleted_bounded_context_leaves_its_blobs_queued_for_the_store() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("Filed").await;
        let (_, body) = setup.upload(&writer, "", vec![1, 2, 3]).await;
        let reference = reference(&body);
        let record = db::get_blob(&setup.pool, &setup.bc, &reference.id)
            .await
            .unwrap()
            .unwrap();
        db::hard_delete_bounded_context(&setup.pool, &setup.bc)
            .await
            .unwrap();
        let queued: Vec<(String,)> =
            sqlx::query_as("SELECT storage_key FROM blob_deletions WHERE bounded_context = $1")
                .bind(&setup.bc)
                .fetch_all(&setup.pool)
                .await
                .unwrap();
        assert_eq!(queued, vec![(record.storage_key,)]);
        // The Postgres store's bytes went with the schema: nothing left to do.
        db::collect_deleted_contexts(&setup.pool, &store(&setup), 100_000)
            .await
            .unwrap();
        let queued: Vec<(String,)> =
            sqlx::query_as("SELECT storage_key FROM blob_deletions WHERE bounded_context = $1")
                .bind(&setup.bc)
                .fetch_all(&setup.pool)
                .await
                .unwrap();
        assert_eq!(queued, Vec::new());
        setup.shutdown().await;
    });
}

fn idp(jwks_url: &str) -> IdpConfig {
    IdpConfig::new(
        jwks_url.parse().unwrap(),
        TEST_ISSUER,
        TEST_AUDIENCE,
        SigningAlgorithm::Rs256,
    )
}

#[test]
fn blob_fields_registered_over_graphql_declare_and_read_back() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup_with(Some(idp(&serve_jwks().await))).await;
        let jwt = sign_jwt(&setup.mapping.role.external_subject);
        const REGISTER: &str = "\
            mutation($bc: String!, $blobFields: [BlobFieldInput!]) { \
                registerEventType(boundedContext: $bc, name: \"Scanned\", \
                    schema: \"{\\\"properties\\\":{\\\"id\\\":{\\\"type\\\":\\\"string\\\"},\\\"scan\\\":{\\\"type\\\":\\\"object\\\"}}}\", \
                    tagMappings: [], sensitiveFields: [], privateFields: [], blobFields: $blobFields, \
                    externalCreationAllowed: false, directCreationAllowed: true, \
                    systemTriggeredAllowed: false, eventReadAllowed: true) { \
                    blobFields { field subjectKey subjectField } \
                } \
            }";
        let scan = json!({"field": "scan", "subjectKey": "customer", "subjectField": "id"});
        let response = setup
            .graphql(&jwt, REGISTER, json!({"bc": setup.bc, "blobFields": [scan]}))
            .await;
        assert!(response.get("errors").is_none(), "{response}");
        assert_eq!(
            response["data"]["registerEventType"]["blobFields"][0],
            json!({"field": "scan", "subjectKey": "customer", "subjectField": "id"})
        );
        let stored = db::get_event_type(&setup.pool, &setup.bc, "Scanned")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.blob_fields,
            vec![BlobField::with_subject("scan", "customer", "id")]
        );

        // Dropping the subject would store new bytes in plaintext.
        let response = setup
            .graphql(&jwt, REGISTER, json!({"bc": setup.bc, "blobFields": [{"field": "scan"}]}))
            .await;
        assert_eq!(
            response["errors"][0]["extensions"]["code"],
            "invalid_blob_field",
            "{response}"
        );
        // A field the schema doesn't have, and half a subject.
        for bad in [
            json!({"field": "missing"}),
            json!({"field": "scan", "subjectKey": "customer"}),
        ] {
            let response = setup
                .graphql(&jwt, REGISTER, json!({"bc": setup.bc, "blobFields": [bad]}))
                .await;
            assert_eq!(
                response["errors"][0]["extensions"]["code"],
                "invalid_blob_field",
                "{response}"
            );
        }
        setup.shutdown().await;
    });
}

#[test]
fn the_blobs_of_a_read_are_listed_unless_redacted() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup_with(Some(idp(&serve_jwks().await))).await;
        let jwt = sign_jwt(&setup.mapping.role.external_subject);
        const QUERY: &str = "query($bc: String!, $types: [String!]!) { \
            queryEvents(boundedContext: $bc, eventTypes: $types) { \
                blobs { field id sha256 size mediaType } \
            } }";
        let writer = setup.writer("Filed").await;
        let (_, body) = setup.upload(&writer, "", vec![1, 2, 3]).await;
        let plain = reference(&body);
        assert_eq!(setup.file(&writer, "c1", &plain).await, StatusCode::CREATED);
        let response = setup
            .graphql(&jwt, QUERY, json!({"bc": setup.bc, "types": ["Filed"]}))
            .await;
        assert_eq!(
            response["data"]["queryEvents"][0]["blobs"][0],
            json!({
                "field": "document",
                "id": plain.id,
                "sha256": plain.sha256,
                "size": "3",
                "mediaType": "application/pdf",
            }),
            "{response}"
        );

        let writer = setup.writer("FiledPrivately").await;
        let (_, body) = setup.upload(&writer, "", vec![4]).await;
        let private = reference(&body);
        assert_eq!(
            setup.file(&writer, "c1", &private).await,
            StatusCode::CREATED
        );
        let response = setup
            .graphql(
                &jwt,
                QUERY,
                json!({"bc": setup.bc, "types": ["FiledPrivately"]}),
            )
            .await;
        assert_eq!(
            response["data"]["queryEvents"][0]["blobs"],
            json!([]),
            "{response}"
        );
        setup.shutdown().await;
    });
}

#[test]
fn forget_subject_over_graphql_reaches_the_subjects_blobs_only() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup_with(Some(idp(&serve_jwks().await))).await;
        let writer = setup.writer("FiledForCustomer").await;
        let mut references = Vec::new();
        for customer in ["c1", "c2"] {
            let (status, body) = setup
                .upload(
                    &writer,
                    &format!("?subjectKey=customer&subjectValue={customer}"),
                    vec![6; 100],
                )
                .await;
            assert_eq!(status, StatusCode::CREATED);
            let reference = reference(&body);
            assert_eq!(setup.file(&writer, customer, &reference).await, StatusCode::CREATED);
            references.push(reference);
        }
        let record = db::get_blob(&setup.pool, &setup.bc, &references[0].id)
            .await
            .unwrap()
            .unwrap();
        // The subject itself may read its blob, up to the moment it's forgotten.
        let subject_jwt = {
            sqlx::query("UPDATE roles SET external_subject = 'c1' WHERE id = $1")
                .bind(&setup.mapping.role.id)
                .execute(&setup.pool)
                .await
                .unwrap();
            sign_jwt("c1")
        };
        let (status, served) = setup.download(&subject_jwt, &references[0].id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(served, vec![6; 100]);

        let response = setup
            .graphql(
                &subject_jwt,
                "mutation($bc: String!) { \
                    forgetSubject(boundedContext: $bc, subjectKey: \"customer\", subjectValue: \"c1\") { status } \
                }",
                json!({"bc": setup.bc}),
            )
            .await;
        assert!(response.get("errors").is_none(), "{response}");

        assert_eq!(setup.state(&references[0].id).await, "deleted");
        assert_eq!(setup.state(&references[1].id).await, "referenced");
        assert_eq!(
            setup.download(&subject_jwt, &references[0].id).await.0,
            StatusCode::NOT_FOUND
        );
        assert!(setup.stored_bytes(&record.storage_key).await.is_some());
        assert_eq!(setup.collect_at(now()).await.bytes_removed, 1);
        assert!(setup.stored_bytes(&record.storage_key).await.is_none());
        setup.shutdown().await;
    });
}

#[test]
fn a_proposal_is_refused_when_too_large_or_undeclared_and_pins_its_blob() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let proposals = || {
            let (pool, bc) = (setup.pool.clone(), setup.bc.clone());
            async move {
                let (count,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT count(*) FROM \"bc_{bc}\".command_proposals"
                )))
                .fetch_one(&pool)
                .await
                .unwrap();
                count
            }
        };
        let writer = setup.writer("Filed").await;
        let (_, body) = setup.upload(&writer, "", vec![1]).await;
        let held = reference(&body);
        let token = setup.command_token("ApprovedFiling").await;

        // A reference to nothing this bounded context has.
        let mut unknown = held.clone();
        unknown.id = "no-such-blob".to_string();
        let (status, body) = setup
            .trigger(&token, json!({"customer_id": "c1", "document": unknown}))
            .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(proposals().await, 0);

        // Past the limit.
        db::set_payload_limits(
            &setup.pool,
            &setup.bc,
            db::PayloadLimitsOverride {
                max_payload_bytes: Some(32),
                warn_payload_bytes: None,
            },
        )
        .await
        .unwrap();
        let (status, _) = setup
            .trigger(&token, json!({"customer_id": "c1", "document": held}))
            .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(proposals().await, 0);
        db::set_payload_limits(&setup.pool, &setup.bc, db::PayloadLimitsOverride::default())
            .await
            .unwrap();

        // Stored as a proposal: held past the grace period while it waits.
        let (status, body) = setup
            .trigger(&token, json!({"customer_id": "c1", "document": held}))
            .await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        assert_eq!(proposals().await, 1);
        let later = now() + jiff::SignedDuration::from_hours(25);
        assert_eq!(setup.collect_at(later).await.orphans, 0);
        assert_eq!(setup.state(&held.id).await, "pending");

        // Decided: a fresh grace period, then collected.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".command_proposals SET status = 'rejected'",
            setup.bc
        )))
        .execute(&setup.pool)
        .await
        .unwrap();
        assert_eq!(setup.collect_at(later).await.orphans, 0);
        let much_later = later + jiff::SignedDuration::from_hours(25);
        assert_eq!(setup.collect_at(much_later).await.orphans, 1);
        assert_eq!(setup.state(&held.id).await, "deleted");
        setup.shutdown().await;
    });
}

/// Puts a proposal back into `approving` with a claim made `age` ago -
/// what a crash mid-approval leaves behind, and what the stale-claim
/// takeover in `claim_command_proposal` exists to recover from.
async fn leave_claim_behind(pool: &Pool, bc: &str, id: &str, age: jiff::SignedDuration) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"bc_{bc}\".command_proposals \
         SET status = 'approving', decided_at = $2, command_external_id = NULL WHERE id = $1"
    )))
    .bind(id)
    .bind(jiff_sqlx::ToSqlx::to_sqlx(jiff::Timestamp::now() - age))
    .execute(pool)
    .await
    .unwrap();
}

/// An in-flight (`approving`) approval is a live holder: its stored request
/// has not been replayed yet. `collect_blobs` must keep its blob pin until the
/// proposal is resolved, so the approval can still replay its request and
/// reference the blob — however long it waits (docs/architecture.md §239,
/// the `ReleaseBlobPin` rule in specs/skilj.allium, and the invariant comment
/// in `write_proposal`: "a proposal that exists can always be approved as far
/// as its blobs go"). A crash between claim and submit leaves the proposal
/// `approving` indefinitely; one collection pass during that window must not
/// drop the pin, or the blob dies one grace period later and the approval
/// fails permanently with "the blob was deleted".
#[test]
fn an_approving_proposal_keeps_its_blob_pin_so_the_approval_succeeds() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup_with(Some(idp(&serve_jwks().await))).await;
        let writer = setup.writer("Filed").await;
        let (_, body) = setup.upload(&writer, "", vec![1]).await;
        let held = reference(&body);
        let token = setup.command_token("ApprovedFiling").await;

        // Triggering creates a proposal, which pins the blob.
        let (status, body) = setup
            .trigger(&token, json!({"customer_id": "c1", "document": held}))
            .await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["pendingApproval"], json!(true), "{body}");
        let proposal_id = body["proposalId"]
            .as_str()
            .expect("a pending submission returns its proposal id")
            .to_string();
        assert_eq!(count_rows(&setup, "blob_pins").await, 1);
        assert_eq!(setup.state(&held.id).await, "pending");

        // Simulate a crash mid-approval: the proposal is claimed (`approving`)
        // with a claim old enough for another approver to take over.
        leave_claim_behind(
            &setup.pool,
            &setup.bc,
            &proposal_id,
            jiff::SignedDuration::from_mins(11),
        )
        .await;

        // A collection pass must NOT drop the pin while the proposal is still
        // alive in `approving` — the stored request has not been replayed yet.
        let later = now() + jiff::SignedDuration::from_hours(25);
        assert_eq!(setup.collect_at(later).await.orphans, 0);
        assert_eq!(
            count_rows(&setup, "blob_pins").await,
            1,
            "the pin was dropped while the proposal was still `approving`"
        );
        assert_eq!(setup.state(&held.id).await, "pending");

        // A second pass, one full grace period later, must still find the blob
        // pinned and pending — not deleted, its bytes intact.
        let much_later = later + jiff::SignedDuration::from_hours(25);
        assert_eq!(setup.collect_at(much_later).await.orphans, 0);
        assert_eq!(setup.state(&held.id).await, "pending");
        let record = db::get_blob(&setup.pool, &setup.bc, &held.id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            setup.stored_bytes(&record.storage_key).await.is_some(),
            "the blob's bytes were removed while its proposal was still open"
        );

        // The approval succeeds end to end: the blob's bytes are still there,
        // so `check_blob_claims` does not refuse it as deleted. The stale claim
        // is taken over, the stored request is replayed, and the command commits.
        let jwt = sign_jwt(&setup.mapping.role.external_subject);
        let response = setup
            .graphql(
                &jwt,
                "mutation($bc: String!, $id: ID!) { \
                    approveCommand(boundedContext: $bc, proposalId: $id) { \
                        accepted proposal { status } \
                    } \
                }",
                json!({"bc": setup.bc, "id": proposal_id}),
            )
            .await;
        assert_eq!(response["errors"], serde_json::Value::Null, "{response}");
        assert_eq!(response["data"]["approveCommand"]["accepted"], json!(true));
        assert_eq!(
            response["data"]["approveCommand"]["proposal"]["status"],
            json!("APPROVED")
        );
        // The command referenced the blob, so it is now `referenced`.
        assert_eq!(setup.state(&held.id).await, "referenced");
        setup.shutdown().await;
    });
}

fn inbound_mapping(credential: &str, bc: &str, field: &str) -> skilj_bridge::InboundMapping {
    skilj_bridge::InboundMapping {
        blobs: Some(skilj_bridge::InboundBlobs {
            bounded_context: bc.to_string(),
            fields: vec![skilj_bridge::InboundBlobField {
                field: field.to_string(),
                media_type: "text/plain".to_string(),
                subject: None,
            }],
        }),
        credential: credential.to_string(),
        action: skilj_bridge::InboundAction::Record {
            event_type: "Inbound".to_string(),
        },
    }
}

#[test]
fn a_bridge_against_a_real_skilj_uploads_marked_fields_and_only_those_are_spared_the_limit() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let (url, server) = setup.serve().await;
        let credential = setup.external_token("Inbound").await;
        let mapping = inbound_mapping(&credential, &setup.bc, "body");
        let http = reqwest::Client::new();
        let post = |payload: serde_json::Value, sequence: i64| {
            let (http, url, mapping) = (http.clone(), url.clone(), &mapping);
            async move {
                skilj_bridge::post_inbound(
                    &http,
                    &url,
                    mapping,
                    &json!({
                        "payload": payload,
                        "sourceContent": "test",
                        "dedupe": {"partitionKey": "t:0", "sequence": sequence},
                    }),
                    None,
                )
                .await
            }
        };

        // A value far over the payload limit fits, once it is a blob.
        let large = "x".repeat(1024 * 1024);
        let message = json!({"customer_id": "c1", "body": large}).to_string();
        let offloaded =
            skilj_bridge::offload_blob_fields(&http, &url, &mapping, message.as_bytes())
                .await
                .unwrap()
                .expect("the marked field was replaced");
        let payload: serde_json::Value = serde_json::from_slice(&offloaded).unwrap();
        post(payload.clone(), 1).await.unwrap();
        let id = payload["body"]["$blob"].as_str().unwrap();
        assert_eq!(setup.state(id).await, "referenced");
        let reader = setup.reader("Inbound", None).await;
        let (status, served) = setup.download(&reader, id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(served, large.as_bytes());

        // Over the limit in a field that isn't marked: refused as too large.
        let message = json!({"customer_id": "c1", "body": "y", "note": large}).to_string();
        let offloaded =
            skilj_bridge::offload_blob_fields(&http, &url, &mapping, message.as_bytes())
                .await
                .unwrap()
                .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&offloaded).unwrap();
        match post(payload, 2).await {
            Err(skilj_bridge::SkiljError::SkiljStatus { status, body }) => {
                assert_eq!(status, reqwest::StatusCode::PAYLOAD_TOO_LARGE);
                assert!(skilj_bridge::too_large_refusal(&body), "{body}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }

        // A marked field the type doesn't declare: not a size problem, so it parks.
        let wrong = inbound_mapping(&credential, &setup.bc, "note");
        let message = json!({"customer_id": "c1", "body": null, "note": "z"}).to_string();
        let offloaded = skilj_bridge::offload_blob_fields(&http, &url, &wrong, message.as_bytes())
            .await
            .unwrap()
            .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&offloaded).unwrap();
        match post(payload, 3).await {
            Err(skilj_bridge::SkiljError::SkiljStatus { body, .. }) => {
                assert!(!skilj_bridge::too_large_refusal(&body), "{body}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        server.stop().await;
        setup.shutdown().await;
    });
}

#[test]
fn a_parked_message_keeps_its_blob_past_the_grace_period_and_its_retry_succeeds() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup_with(Some(idp(&serve_jwks().await))).await;
        let (url, server) = setup.serve().await;
        let credential = setup.external_token("Inbound").await;
        let mapping = inbound_mapping(&credential, &setup.bc, "body");
        let http = reqwest::Client::new();

        let offloaded = skilj_bridge::offload_blob_fields(
            &http,
            &url,
            &mapping,
            json!({"customer_id": "c1", "body": "the bytes"})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap()
        .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&offloaded).unwrap();
        let id = payload["body"]["$blob"].as_str().unwrap().to_string();
        skilj_bridge::report_parked_delivery(
            &http,
            &url,
            &mapping,
            "kafka-inbound",
            "t:0:1",
            &json!({"payload": payload, "sourceContent": "test"}),
            None,
            "refused",
            3,
            now(),
        )
        .await
        .unwrap();

        // Long past its grace period, the parked row still holds it.
        let later = now() + jiff::SignedDuration::from_hours(720);
        assert_eq!(setup.collect_at(later).await.orphans, 0);
        assert_eq!(setup.state(&id).await, "pending");

        // So the retry, which replays inside skilj, finds it.
        let parked = db::list_parked_deliveries(&setup.pool, &setup.bc)
            .await
            .unwrap();
        assert_eq!(parked.len(), 1);
        let jwt = sign_jwt(&setup.mapping.role.external_subject);
        let response = setup
            .graphql(
                &jwt,
                "mutation($bc: String!, $id: String!) { \
                    retryParkedDelivery(boundedContext: $bc, id: $id) { id } \
                }",
                json!({"bc": setup.bc, "id": parked[0].id}),
            )
            .await;
        assert!(response.get("errors").is_none(), "{response}");
        assert_eq!(setup.state(&id).await, "referenced");
        assert_eq!(setup.collect_at(later).await.orphans, 0);
        server.stop().await;
        setup.shutdown().await;
    });
}

/// Uploads a blob with a subject that fills its frames exactly, so reading
/// the last frame doesn't happen to run into the end of the stream.
async fn sealed_exact_frames(setup: &Setup) -> BlobRef {
    let writer = setup.writer("FiledForCustomer").await;
    let (status, body) = setup
        .upload(
            &writer,
            "?subjectKey=customer&subjectValue=c7",
            vec![8; 2 * skilj_core::encryption::BLOB_FRAME_PLAINTEXT],
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    reference(&body)
}

/// Every chunk of a blob's download, and whether any was an error.
async fn read_to_the_end(setup: &Setup, id: &str) -> (usize, bool) {
    let (_, mut stream) = db::read_blob(
        &setup.pool,
        &store(setup),
        &setup.bc,
        id,
        Some(&key_service()),
    )
    .await
    .unwrap()
    .unwrap();
    let (mut bytes, mut failed) = (0, false);
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(chunk) => bytes += chunk.len(),
            Err(_) => failed = true,
        }
    }
    (bytes, failed)
}

#[test]
fn an_encrypted_download_checks_the_hash_even_when_frames_end_exactly() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let reference = sealed_exact_frames(&setup).await;
        assert_eq!(
            read_to_the_end(&setup, &reference.id).await,
            (2 * skilj_core::encryption::BLOB_FRAME_PLAINTEXT, false)
        );
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".blobs SET sha256 = 'not-the-hash'",
            setup.bc
        )))
        .execute(&setup.pool)
        .await
        .unwrap();
        assert!(read_to_the_end(&setup, &reference.id).await.1);
        setup.shutdown().await;
    });
}

#[test]
fn an_encrypted_download_refuses_bytes_after_its_last_frame() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let reference = sealed_exact_frames(&setup).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".blob_bytes SET bytes = bytes || '\\x00'::bytea",
            setup.bc
        )))
        .execute(&setup.pool)
        .await
        .unwrap();
        assert!(read_to_the_end(&setup, &reference.id).await.1);
        setup.shutdown().await;
    });
}

/// A failure writing the pin: what is left must be nothing, and a retry
/// must end up with both the holder and its pin.
async fn fail_pins(setup: &Setup) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION \"bc_{bc}\".refuse_pin() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'no pins'; END $$; \
         CREATE TRIGGER refuse_pin BEFORE INSERT ON \"bc_{bc}\".blob_pins \
         FOR EACH ROW EXECUTE FUNCTION \"bc_{bc}\".refuse_pin()",
        bc = setup.bc
    )))
    .execute(&setup.pool)
    .await
    .unwrap();
}

async fn allow_pins(setup: &Setup) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER refuse_pin ON \"bc_{}\".blob_pins",
        setup.bc
    )))
    .execute(&setup.pool)
    .await
    .unwrap();
}

async fn count_rows(setup: &Setup, table: &str) -> i64 {
    let (count,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"bc_{}\".{table}",
        setup.bc
    )))
    .fetch_one(&setup.pool)
    .await
    .unwrap();
    count
}

#[test]
fn a_proposal_that_cannot_pin_its_blob_is_not_stored() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("Filed").await;
        let (_, body) = setup.upload(&writer, "", vec![1]).await;
        let held = reference(&body);
        let token = setup.command_token("ApprovedFiling").await;
        let payload = json!({"customer_id": "c1", "document": held});

        fail_pins(&setup).await;
        let (status, _) = setup.trigger(&token, payload.clone()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(count_rows(&setup, "command_proposals").await, 0);

        allow_pins(&setup).await;
        let (status, _) = setup.trigger(&token, payload).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(count_rows(&setup, "command_proposals").await, 1);
        assert_eq!(count_rows(&setup, "blob_pins").await, 1);
        setup.shutdown().await;
    });
}

#[test]
fn a_parked_delivery_that_cannot_pin_its_blob_is_not_stored() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let (url, server) = setup.serve().await;
        let credential = setup.external_token("Inbound").await;
        let mapping = inbound_mapping(&credential, &setup.bc, "body");
        let http = reqwest::Client::new();
        let offloaded = skilj_bridge::offload_blob_fields(
            &http,
            &url,
            &mapping,
            json!({"customer_id": "c1", "body": "x"})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap()
        .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&offloaded).unwrap();
        let report = || {
            let (http, url, mapping, payload) = (&http, &url, &mapping, &payload);
            async move {
                skilj_bridge::report_parked_delivery(
                    http,
                    url,
                    mapping,
                    "kafka-inbound",
                    "t:0:1",
                    &json!({"payload": payload, "sourceContent": "test"}),
                    None,
                    "refused",
                    3,
                    now(),
                )
                .await
            }
        };

        fail_pins(&setup).await;
        assert!(report().await.is_err());
        assert_eq!(count_rows(&setup, "parked_deliveries").await, 0);

        allow_pins(&setup).await;
        report().await.unwrap();
        assert_eq!(count_rows(&setup, "parked_deliveries").await, 1);
        assert_eq!(count_rows(&setup, "blob_pins").await, 1);
        server.stop().await;
        setup.shutdown().await;
    });
}

#[test]
fn post_parked_deliveries_only_pins_valid_declared_subject_matching_blobs() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let setup = setup().await;
        let writer = setup.writer("InboundForCustomer").await;
        let token = setup.external_token("InboundForCustomer").await;

        let upload = |customer: &str, bytes: Vec<u8>| {
            let setup = &setup;
            let writer = &writer;
            let query = format!("?subjectKey=customer&subjectValue={customer}");
            async move {
                let (status, body) = setup.upload(writer, &query, bytes).await;
                assert_eq!(status, StatusCode::CREATED);
                reference(&body)
            }
        };

        let valid_declared = upload("c1", b"valid".to_vec()).await;
        let in_source_content = upload("c2", b"source-smuggle".to_vec()).await;
        let in_undeclared = upload("c2", b"undeclared-smuggle".to_vec()).await;
        let wrong_subject = upload("c2", b"wrong-subject".to_vec()).await;
        let wrong_metadata = upload("c1", b"wrong-meta".to_vec()).await;
        let mut tampered_meta = wrong_metadata.clone();
        tampered_meta.sha256 = "0000".to_string();

        // Age every uploaded blob past the 24h orphan cutoff.
        let old = now() - jiff::SignedDuration::from_hours(25);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".blobs SET grace_from = $1",
            setup.bc
        )))
        .bind(jiff_sqlx::ToSqlx::to_sqlx(old))
        .execute(&setup.pool)
        .await
        .unwrap();

        let park_report =
            |identifier: &str, payload: serde_json::Value, source_content: serde_json::Value| {
                let body = json!({
                    "source": "kafka-inbound",
                    "kind": "external_event",
                    "identifier": identifier,
                    "error": "refused",
                    "attemptCount": 3,
                    "firstFailedAt": now(),
                    "request": {
                        "payload": payload,
                        "sourceContent": source_content.to_string(),
                    },
                });
                Request::builder()
                    .method("POST")
                    .uri("/v1/parked-deliveries")
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap()
            };

        // 1. Poison payload carrying valid declared blob, wrong_subject,
        //    undeclared field, tampered metadata, and sourceContent ref.
        let (status, body) = setup
            .send(park_report(
                "t:0:1",
                json!({
                    "customer_id": "c1",
                    "document": valid_declared,
                    "extra": in_undeclared,
                    "list_attempt": [wrong_subject, tampered_meta],
                }),
                json!({ "smuggled": in_source_content }),
            ))
            .await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "{}",
            String::from_utf8_lossy(&body)
        );

        // 2. Declared field carrying wrong_subject + tampered_meta directly
        //    still parks (poison message) without pinning either.
        let (status, body) = setup
            .send(park_report(
                "t:0:2",
                json!({
                    "customer_id": "c1",
                    "document": [wrong_subject, tampered_meta],
                }),
                json!("raw"),
            ))
            .await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "{}",
            String::from_utf8_lossy(&body)
        );

        // 3. Declared subject-encrypted field without subject_field in payload
        //    still parks without pinning.
        let missing_subject = upload("c1", b"no-subject".to_vec()).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".blobs SET grace_from = $1 WHERE id = $2",
            setup.bc
        )))
        .bind(jiff_sqlx::ToSqlx::to_sqlx(old))
        .bind(&missing_subject.id)
        .execute(&setup.pool)
        .await
        .unwrap();
        let (status, _) = setup
            .send(park_report(
                "t:0:3",
                json!({ "document": missing_subject }),
                json!("raw"),
            ))
            .await;
        assert_eq!(status, StatusCode::CREATED);

        // Only `valid_declared` has a pin; none of the others were pinned or
        // had their grace_from refreshed, so collect_blobs removes all 5!
        let pinned_ids: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT blob_id FROM \"bc_{}\".blob_pins",
            setup.bc
        )))
        .fetch_all(&setup.pool)
        .await
        .unwrap();
        assert_eq!(pinned_ids, vec![(valid_declared.id.clone(),)]);

        for untouched in [
            &in_source_content.id,
            &in_undeclared.id,
            &wrong_subject.id,
            &wrong_metadata.id,
            &missing_subject.id,
        ] {
            let (grace,): (jiff_sqlx::Timestamp,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT grace_from FROM \"bc_{}\".blobs WHERE id = $1",
                setup.bc
            )))
            .bind(untouched)
            .fetch_one(&setup.pool)
            .await
            .unwrap();
            assert_eq!(
                grace.to_jiff(),
                old,
                "grace_from must stay untouched for {untouched}"
            );
        }

        let collected = setup.collect_at(now()).await;
        assert_eq!(collected.orphans, 5);
        assert_eq!(setup.state(&valid_declared.id).await, "pending");
        for deleted in [
            &in_source_content.id,
            &in_undeclared.id,
            &wrong_subject.id,
            &wrong_metadata.id,
            &missing_subject.id,
        ] {
            assert_eq!(setup.state(deleted).await, "deleted");
        }

        // 4. Forgotten subject at park time: valid uploaded blob is neither pinned
        //    nor refreshed in grace_from, and no parked row is stored (204).
        let forgotten_blob = upload("c3", b"forgotten".to_vec()).await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"bc_{}\".blobs SET grace_from = $1 WHERE id = $2",
            setup.bc
        )))
        .bind(jiff_sqlx::ToSqlx::to_sqlx(old))
        .bind(&forgotten_blob.id)
        .execute(&setup.pool)
        .await
        .unwrap();
        let before_count = count_rows(&setup, "parked_deliveries").await;
        let destroyed_at = now();
        db::destroy_encryption_key(&setup.pool, &setup.bc, "customer", "c3", destroyed_at)
            .await
            .unwrap();
        let park_forgotten = Request::builder()
            .method("POST")
            .uri("/v1/parked-deliveries")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "source": "kafka-inbound",
                    "kind": "external_event",
                    "identifier": "t:0:4",
                    "error": "refused",
                    "attemptCount": 3,
                    "firstFailedAt": old,
                    "request": {
                        "payload": { "customer_id": "c3", "document": forgotten_blob },
                        "sourceContent": "raw",
                    },
                })
                .to_string(),
            ))
            .unwrap();
        let (status, _) = setup.send(park_forgotten).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(count_rows(&setup, "parked_deliveries").await, before_count);
        let (pins_for_forgotten,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM \"bc_{}\".blob_pins WHERE blob_id = $1",
            setup.bc
        )))
        .bind(&forgotten_blob.id)
        .fetch_one(&setup.pool)
        .await
        .unwrap();
        assert_eq!(pins_for_forgotten, 0);
        let (grace,): (jiff_sqlx::Timestamp,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT grace_from FROM \"bc_{}\".blobs WHERE id = $1",
            setup.bc
        )))
        .bind(&forgotten_blob.id)
        .fetch_one(&setup.pool)
        .await
        .unwrap();
        assert_eq!(grace.to_jiff(), old);
        setup.shutdown().await;
    });
}

#[test]
fn command_only_blob_downloads_require_admin_and_respect_scope_and_sensitive_grant() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let jwks_url = serve_jwks().await;
        let setup = setup_custom(Some(idp(&jwks_url)), None, |builder| {
            builder
                .event_type::<Filed>()
                .command_type::<DirectCommand>()
                .command_type::<RejectedCommand>()
                .command_type::<ScopedSecretCommand>()
        })
        .await;

        let direct_tok = setup.command_token("DirectCommand").await;
        let rejected_tok = setup.command_token("RejectedCommand").await;
        let secret_cmd_tok = setup.command_token("ScopedSecretCommand").await;
        let event_tok = setup.writer("Filed").await;

        let (_, direct_body) = setup.upload(&direct_tok, "", b"direct-cmd".to_vec()).await;
        let direct_ref = reference(&direct_body);
        let (status, trigger_body) = setup
            .trigger(
                &direct_tok,
                json!({ "customer_id": "c1", "document": direct_ref }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        let trigger_json: serde_json::Value = serde_json::from_slice(&trigger_body).unwrap();
        assert_eq!(trigger_json["accepted"], true);

        let (_, rejected_body) = setup
            .upload(&rejected_tok, "", b"rejected-cmd".to_vec())
            .await;
        let rejected_ref = reference(&rejected_body);
        let (status, trigger_body) = setup
            .trigger(
                &rejected_tok,
                json!({ "customer_id": "c1", "document": rejected_ref }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        let trigger_json: serde_json::Value = serde_json::from_slice(&trigger_body).unwrap();
        assert_eq!(trigger_json["accepted"], false);

        let (_, secret_body) = setup
            .upload(
                &secret_cmd_tok,
                "?subjectKey=customer&subjectValue=c1",
                b"secret-cmd".to_vec(),
            )
            .await;
        let secret_ref = reference(&secret_body);
        let (status, trigger_body) = setup
            .trigger(
                &secret_cmd_tok,
                json!({ "customer_id": "c1", "document": secret_ref }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        let trigger_json: serde_json::Value = serde_json::from_slice(&trigger_body).unwrap();
        assert_eq!(trigger_json["accepted"], true);

        let (_, event_body) = setup.upload(&event_tok, "", b"event-blob".to_vec()).await;
        let event_ref = reference(&event_body);
        assert_eq!(
            setup.file(&event_tok, "c1", &event_ref).await,
            StatusCode::CREATED
        );

        let (read_mapping, read_jwt) = setup
            .grant_role("reader", AccessLevel::Read, None, false, &[])
            .await;
        let (write_mapping, write_jwt) = setup
            .grant_role("writer", AccessLevel::Write, None, false, &[])
            .await;
        let (admin_mapping, admin_jwt) = setup
            .grant_role("admin", AccessLevel::Admin, None, false, &[])
            .await;
        let (_other_scope_admin, other_scope_jwt) = setup
            .grant_role("admin_c2", AccessLevel::Admin, Some("c2"), true, &[])
            .await;
        let (_same_scope_no_sens, same_scope_no_sens_jwt) = setup
            .grant_role(
                "admin_c1_nosens",
                AccessLevel::Admin,
                Some("c1"),
                false,
                &[],
            )
            .await;
        let (_same_scope_sens, same_scope_sens_jwt) = setup
            .grant_role("admin_c1_sens", AccessLevel::Admin, Some("c1"), true, &[])
            .await;

        // Read and Write roles cannot download command-only blobs (404), but still download event blobs.
        for jwt in [&read_jwt, &write_jwt] {
            for blob_id in [&direct_ref.id, &rejected_ref.id, &secret_ref.id] {
                let (status, body) = setup.download(jwt, blob_id).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "cmd blob {blob_id}");
                assert_eq!(error_code(&body), "blob_not_found");
            }
            let (status, body) = setup.download(jwt, &event_ref.id).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body, b"event-blob");
        }

        // Unscoped Admin (without can_read_sensitive) reads plain accepted-command blobs,
        // while rejected commands are side-effect-free (no blob_references row) so
        // their uploaded blobs stay unreferenced and return 404 even for Admin.
        let (status, body) = setup.download(&admin_jwt, &direct_ref.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"direct-cmd");
        let (status, body) = setup.download(&admin_jwt, &rejected_ref.id).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error_code(&body), "blob_not_found");
        assert_eq!(
            setup.download(&admin_jwt, &secret_ref.id).await.0,
            StatusCode::NOT_FOUND
        );

        // Scoped Admin respects owner scope and sensitive-field grant on command blobs.
        assert_eq!(
            setup.download(&other_scope_jwt, &secret_ref.id).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            setup
                .download(&same_scope_no_sens_jwt, &secret_ref.id)
                .await
                .0,
            StatusCode::NOT_FOUND
        );
        let (status, body) = setup.download(&same_scope_sens_jwt, &secret_ref.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"secret-cmd");

        // Defense-in-depth checks on db::blob_access_for_mapping.
        assert!(!db::blob_access_for_mapping(
            &setup.pool,
            &setup.bc,
            &direct_ref.id,
            &read_mapping
        )
        .await
        .unwrap());
        assert!(!db::blob_access_for_mapping(
            &setup.pool,
            &setup.bc,
            &direct_ref.id,
            &write_mapping
        )
        .await
        .unwrap());
        assert!(db::blob_access_for_mapping(
            &setup.pool,
            &setup.bc,
            &direct_ref.id,
            &admin_mapping
        )
        .await
        .unwrap());

        let mut revoked_mapping = admin_mapping.clone();
        revoked_mapping.status = RoleStatus::Revoked;
        assert!(!db::blob_access_for_mapping(
            &setup.pool,
            &setup.bc,
            &direct_ref.id,
            &revoked_mapping
        )
        .await
        .unwrap());
        assert!(!db::blob_access_for_mapping(
            &setup.pool,
            &setup.bc,
            &event_ref.id,
            &revoked_mapping
        )
        .await
        .unwrap());

        let mut revoked_role = admin_mapping.clone();
        revoked_role.role.status = RoleStatus::Revoked;
        assert!(!db::blob_access_for_mapping(
            &setup.pool,
            &setup.bc,
            &direct_ref.id,
            &revoked_role
        )
        .await
        .unwrap());

        let mut wrong_bc = admin_mapping.clone();
        wrong_bc.bounded_context.name = "other_context".to_string();
        assert!(
            !db::blob_access_for_mapping(&setup.pool, &setup.bc, &direct_ref.id, &wrong_bc)
                .await
                .unwrap()
        );
        setup.shutdown().await;
    });
}

#[test]
fn upload_rejects_revoked_and_disabled_writing_tokens_with_403_and_read_or_foreign_tokens_with_401()
{
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let jwks_url = serve_jwks().await;
        let setup = setup_custom(Some(idp(&jwks_url)), Some(8), |builder| {
            builder
                .event_type::<Filed>()
                .event_type::<Inbound>()
                .event_type::<DisabledExternal>()
                .event_type::<DisabledDirect>()
                .command_type::<DirectCommand>()
                .command_type::<DisabledCommand>()
        })
        .await;
        let other_setup =
            setup_custom(None, Some(8), |builder| builder.event_type::<Filed>()).await;
        let foreign_dir = other_setup.writer("Filed").await;
        other_setup.shutdown().await;

        let disabled_ext = setup.external_token("DisabledExternal").await;
        let disabled_dir = setup.writer("DisabledDirect").await;
        let disabled_cmd = setup.command_token("DisabledCommand").await;

        // Oversized body (> max_blob_bytes=8) still gets 403 before 413.
        let oversized = vec![b'x'; 64];
        for (cred, expected_code) in [
            (&disabled_ext, "external_creation_not_allowed"),
            (&disabled_dir, "direct_creation_not_allowed"),
            (&disabled_cmd, "rest_trigger_not_allowed"),
        ] {
            let (status, body) = setup.upload(cred, "", oversized.clone()).await;
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert_eq!(error_code(&body), expected_code);
        }

        // Revoked writing tokens of each kind -> 403 token_not_active (before 413).
        let active_ext = setup.external_token("Inbound").await;
        let active_dir = setup.writer("Filed").await;
        let active_cmd = setup.command_token("DirectCommand").await;
        for cred in [&active_ext, &active_dir, &active_cmd] {
            let id = cred.split('.').next().unwrap();
            db::revoke_access_token(&setup.pool, id, now())
                .await
                .unwrap();
            let (status, body) = setup.upload(cred, "", oversized.clone()).await;
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert_eq!(error_code(&body), "token_not_active");
        }

        // EventReadToken, unknown id, wrong secret, and other-context token -> 401 unrecognised_credential.
        let read_tok = setup.reader("Filed", None).await;
        let valid_dir = setup.writer("Filed").await;
        let valid_dir_id = valid_dir.split('.').next().unwrap();
        let wrong_secret = format!("{valid_dir_id}.wrong_secret_value");
        for cred in [&read_tok, "missing.secret", &wrong_secret, &foreign_dir] {
            let (status, body) = setup.upload(cred, "", vec![1]).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "cred={cred}");
            assert_eq!(error_code(&body), "unrecognised_credential");
        }

        // Archived bounded context -> 409 bounded_context_archived for both Token and Role.
        let (_m, uploader_jwt) = setup
            .grant_role(
                "uploader",
                AccessLevel::Write,
                None,
                false,
                &[skilj_rest::blobs::BLOB_UPLOAD_CAPABILITY],
            )
            .await;
        db::update_bounded_context_status(&setup.pool, &setup.bc, BoundedContextStatus::Archived)
            .await
            .unwrap();
        for cred in [&valid_dir, &uploader_jwt] {
            let (status, body) = setup.upload(cred, "", vec![1]).await;
            assert_eq!(status, StatusCode::CONFLICT);
            assert_eq!(error_code(&body), "bounded_context_archived");
        }
        setup.shutdown().await;
    });
}

#[test]
fn upload_validates_subject_params_before_type_field_and_key_provisioning() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let jwks_url = serve_jwks().await;
        let setup = setup_with(Some(idp(&jwks_url))).await;

        let plain_tok = setup.writer("Filed").await;
        let subject_tok = setup.writer("FiledForCustomer").await;
        let (_m, role_jwt) = setup
            .grant_role(
                "uploader",
                AccessLevel::Write,
                None,
                false,
                &[skilj_rest::blobs::BLOB_UPLOAD_CAPABILITY],
            )
            .await;

        // OP-8: ?subjectKey=secret&subjectValue=x deterministically returns 400 subject_key_reserved
        // for writing tokens (even types declaring no subject) AND for Roles with blob-upload.
        for cred in [&plain_tok, &subject_tok, &role_jwt] {
            let (status, body) = setup
                .upload(cred, "?subjectKey=secret&subjectValue=x", b"bytes".to_vec())
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{cred}");
            assert_eq!(error_code(&body), "subject_key_reserved");
        }
        assert_eq!(setup.encryption_key_count("secret", "x").await, 0);

        let too_long_key = "k".repeat(257);
        let too_long_val = "v".repeat(1025);
        for query in [
            "?subjectKey=customer".to_string(),
            "?subjectValue=c1".to_string(),
            "?subjectKey=&subjectValue=c1".to_string(),
            "?subjectKey=customer&subjectValue=".to_string(),
            "?subjectKey=cust%0Aomer&subjectValue=c1".to_string(),
            "?subjectKey=customer&subjectValue=c1%00".to_string(),
            format!("?subjectKey={too_long_key}&subjectValue=c1"),
            format!("?subjectKey=customer&subjectValue={too_long_val}"),
        ] {
            let (status, body) = setup.upload(&subject_tok, &query, b"bytes".to_vec()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "query={query}");
            assert_eq!(error_code(&body), "invalid_request");
        }
        assert_eq!(setup.encryption_key_count(&too_long_key, "c1").await, 0);
        assert_eq!(
            setup.encryption_key_count("customer", &too_long_val).await,
            0
        );

        // Exact 1024-char value succeeds for an authorized declared subject.
        let max_val = "v".repeat(1024);
        let (status, _) = setup
            .upload(
                &subject_tok,
                &format!("?subjectKey=customer&subjectValue={max_val}"),
                b"bytes".to_vec(),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        setup.shutdown().await;
    });
}

#[test]
fn role_upload_requires_declared_blob_field_in_context() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let jwks_url = serve_jwks().await;
        let idp_cfg = idp(&jwks_url);

        // Context with only subject-encrypted FiledForCustomer (no unencrypted BlobField).
        let subject_only = setup_custom(Some(idp_cfg.clone()), None, |builder| {
            builder.event_type::<FiledForCustomer>()
        })
        .await;
        let (_m, role_jwt) = subject_only
            .grant_role(
                "uploader",
                AccessLevel::Write,
                None,
                false,
                &[skilj_rest::blobs::BLOB_UPLOAD_CAPABILITY],
            )
            .await;

        let (status, body) = subject_only.upload(&role_jwt, "", b"plain".to_vec()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error_code(&body), "invalid_request");

        let (status, body) = subject_only
            .upload(&role_jwt, "?subjectKey=other&subjectValue=x", b"x".to_vec())
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error_code(&body), "invalid_request");

        let (status, _) = subject_only
            .upload(
                &role_jwt,
                "?subjectKey=customer&subjectValue=c1",
                b"ok".to_vec(),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        subject_only.shutdown().await;

        // Context where only a CommandType declares an unencrypted BlobField.
        let cmd_only = setup_custom(Some(idp_cfg), None, |builder| {
            builder.command_type::<DirectCommand>()
        })
        .await;
        let (_m, cmd_role_jwt) = cmd_only
            .grant_role(
                "uploader",
                AccessLevel::Write,
                None,
                false,
                &[skilj_rest::blobs::BLOB_UPLOAD_CAPABILITY],
            )
            .await;
        let (status, _) = cmd_only.upload(&cmd_role_jwt, "", b"cmd-ok".to_vec()).await;
        assert_eq!(status, StatusCode::CREATED);
        cmd_only.shutdown().await;
    });
}

#[test]
fn scoped_token_and_scoped_role_enforce_owner_scope_on_upload() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let jwks_url = serve_jwks().await;
        let idp_cfg = idp(&jwks_url);

        // 1. Direct owner_tag_key == subject_key ("customer") for Token & Role.
        let direct_setup = setup_custom(Some(idp_cfg.clone()), None, |builder| {
            builder
                .event_type::<ScopedCustomerEncrypted>()
                .command_type::<ScopedSecretCommand>()
        })
        .await;

        let dir_tok = direct_setup
            .scoped_direct_token("ScopedCustomerEncrypted", Some("c1"))
            .await;
        let ext_tok = direct_setup
            .scoped_external_token("ScopedCustomerEncrypted", Some("c1"))
            .await;
        let cmd_tok = direct_setup
            .scoped_command_token("ScopedSecretCommand", Some("c1"))
            .await;
        let (_m, scoped_role_jwt) = direct_setup
            .grant_role(
                "scoped_role",
                AccessLevel::Write,
                Some("c1"),
                false,
                &[skilj_rest::blobs::BLOB_UPLOAD_CAPABILITY],
            )
            .await;

        for cred in [&dir_tok, &ext_tok, &cmd_tok, &scoped_role_jwt] {
            let (status, body) = direct_setup
                .upload(cred, "?subjectKey=customer&subjectValue=c2", b"x".to_vec())
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "cred={cred}");
            assert_eq!(error_code(&body), "grant_scope_mismatch");

            let (status, _) = direct_setup
                .upload(cred, "?subjectKey=customer&subjectValue=c1", b"x".to_vec())
                .await;
            assert_eq!(status, StatusCode::CREATED, "cred={cred}");
        }
        assert_eq!(direct_setup.encryption_key_count("customer", "c2").await, 0);
        direct_setup.shutdown().await;

        // 2. Mapped subject_field (with multiple TagMappings for owner_tag_key="tenant")
        //    plus an unrelated type without BlobField.
        let mapped_setup = setup_custom(Some(idp_cfg.clone()), None, |builder| {
            builder
                .event_type::<TenantMappedEncrypted>()
                .event_type::<UnrelatedEvent>()
        })
        .await;
        let mapped_tok = mapped_setup
            .scoped_direct_token("TenantMappedEncrypted", Some("t1"))
            .await;
        let (_m, mapped_role_jwt) = mapped_setup
            .grant_role(
                "scoped_mapped_role",
                AccessLevel::Write,
                Some("t1"),
                false,
                &[skilj_rest::blobs::BLOB_UPLOAD_CAPABILITY],
            )
            .await;
        for cred in [&mapped_tok, &mapped_role_jwt] {
            let (status, body) = mapped_setup
                .upload(cred, "?subjectKey=customer&subjectValue=t2", b"x".to_vec())
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "cred={cred}");
            assert_eq!(error_code(&body), "grant_scope_mismatch");

            let (status, _) = mapped_setup
                .upload(cred, "?subjectKey=customer&subjectValue=t1", b"x".to_vec())
                .await;
            assert_eq!(status, StatusCode::CREATED, "cred={cred}");
        }
        assert_eq!(mapped_setup.encryption_key_count("customer", "t2").await, 0);
        mapped_setup.shutdown().await;

        // 3. Non-owner subject (subject_field not mapped to owner_tag_key) is allowed for both
        //    scoped Token and scoped Role (when a declaring type in the context does not tie it).
        let untied_setup = setup_custom(Some(idp_cfg), None, |builder| {
            builder
                .event_type::<TenantMappedEncrypted>()
                .event_type::<TenantUntiedSubject>()
        })
        .await;
        let untied_tok = untied_setup
            .scoped_direct_token("TenantUntiedSubject", Some("t1"))
            .await;
        let (_m, untied_role_jwt) = untied_setup
            .grant_role(
                "scoped_untied_role",
                AccessLevel::Write,
                Some("t1"),
                false,
                &[skilj_rest::blobs::BLOB_UPLOAD_CAPABILITY],
            )
            .await;
        for cred in [&untied_tok, &untied_role_jwt] {
            let (status, _) = untied_setup
                .upload(cred, "?subjectKey=customer&subjectValue=c99", b"x".to_vec())
                .await;
            assert_eq!(status, StatusCode::CREATED, "cred={cred}");
        }
        untied_setup.shutdown().await;
    });
}

#[test]
fn post_erasure_authorized_upload_mints_fresh_key_while_erased_blobs_stay_unserved() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let jwks_url = serve_jwks().await;
        let setup = setup_with(Some(idp(&jwks_url))).await;
        let writer = setup.writer("FiledForCustomer").await;
        let admin_jwt = sign_jwt(&setup.mapping.role.external_subject);
        let (_m, reader_jwt) = setup
            .grant_role("sens_reader", AccessLevel::Read, None, true, &[])
            .await;

        let (status, body) = setup
            .upload(
                &writer,
                "?subjectKey=customer&subjectValue=c1",
                b"before-erasure".to_vec(),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        let first_ref = reference(&body);
        assert_eq!(
            setup.file(&writer, "c1", &first_ref).await,
            StatusCode::CREATED
        );
        let (status, bytes) = setup.download(&reader_jwt, &first_ref.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bytes, b"before-erasure");

        let response = setup
            .graphql(
                &admin_jwt,
                "mutation($bc: String!) { \
                    forgetSubject(boundedContext: $bc, subjectKey: \"customer\", subjectValue: \"c1\") { status } \
                }",
                json!({ "bc": setup.bc }),
            )
            .await;
        assert!(response.get("errors").is_none(), "{response}");
        assert_eq!(setup.state(&first_ref.id).await, "deleted");
        assert_eq!(
            setup.download(&reader_jwt, &first_ref.id).await.0,
            StatusCode::NOT_FOUND
        );

        // Authorized upload after erasure provisions a fresh active EncryptionKey.
        let (status, body) = setup
            .upload(
                &writer,
                "?subjectKey=customer&subjectValue=c1",
                b"after-erasure".to_vec(),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        let second_ref = reference(&body);
        assert_eq!(
            setup.file(&writer, "c1", &second_ref).await,
            StatusCode::CREATED
        );

        let (status, bytes) = setup.download(&reader_jwt, &second_ref.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bytes, b"after-erasure");
        assert_eq!(
            setup.download(&reader_jwt, &first_ref.id).await.0,
            StatusCode::NOT_FOUND
        );
        setup.shutdown().await;
    });
}

/// Captures `sqlx::query` statements executed on the current thread.
#[derive(Clone, Default)]
struct QueryLog(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl QueryLog {
    fn reset(&self) {
        self.0.lock().unwrap().clear();
        tracing::callsite::rebuild_interest_cache();
    }

    fn snapshot(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Default)]
struct SqlFields {
    summary: String,
    statement: String,
}

impl tracing::field::Visit for SqlFields {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        match field.name() {
            "summary" => self.summary = value.to_string(),
            "db.statement" => self.statement = value.trim().to_string(),
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.record_str(field, &format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for QueryLog {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() != "sqlx::query" {
            return;
        }
        let mut fields = SqlFields::default();
        event.record(&mut fields);
        let sql = if fields.statement.is_empty() {
            fields.summary
        } else {
            fields.statement
        };
        self.0.lock().unwrap().push(sql.replace('\n', " "));
    }
}

struct OtherFiled;
impl EventType for OtherFiled {
    type Payload = FiledPayload;
    const NAME: &'static str = "OtherFiled";
    fn direct_creation_allowed() -> bool {
        true
    }
    fn event_read_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
}

struct PrivateCommand;
impl CommandType for PrivateCommand {
    type Payload = FiledPayload;
    type Event = NoEvents;
    const NAME: &'static str = "PrivateCommand";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
    fn private_fields() -> Vec<PrivateField> {
        vec![PrivateField {
            field: "document".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Addressed,
            capability: None,
            addressee_field: Some("customer_id".to_string()),
        }]
    }
    fn decide(_payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted { events: Vec::new() }
    }
}

struct EmittingPrivateCommand;
impl CommandType for EmittingPrivateCommand {
    type Payload = FiledPayload;
    type Event = NoEvents;
    const NAME: &'static str = "EmittingPrivateCommand";
    fn rest_trigger_allowed() -> bool {
        true
    }
    fn blob_fields() -> Vec<BlobField> {
        vec![BlobField::new("document")]
    }
    fn private_fields() -> Vec<PrivateField> {
        vec![PrivateField {
            field: "document".to_string(),
            kind: skilj_core::shared::PrivateFieldKind::Own,
            capability: None,
            addressee_field: None,
        }]
    }
    fn decide(payload: &Self::Payload, _matching_events: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![skilj_core::shared::EventSpec {
                event_type: FiledPrivately::NAME.to_string(),
                payload: serde_json::to_value(payload).unwrap(),
            }],
        }
    }
}

/// Issue #276 (AC2): `blob_access_for_mapping` and `blob_access_for_token`
/// batch referenced event and command lookups per `ACCESS_PAGE` (100 rows)
/// instead of querying one row at a time, staying within 10 SQL queries on a
/// 100-reference page while preserving ascending `blob_references.id` order,
/// owner-scope checks, Admin-only command visibility, private-field grants,
/// sensitive-subject checks, forgotten-subject handling, and REST 200/404
/// parity.
#[test]
fn blob_access_batches_page_lookups() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Layer as _;

    let log = QueryLog::default();
    let subscriber = tracing_subscriber::registry().with(
        log.clone()
            .with_filter(tracing_subscriber::filter::LevelFilter::DEBUG),
    );
    let dispatch = tracing::Dispatch::new(subscriber);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let Some(url) = skilj_test_support::database_url("skilj_blob_access_batch_test").await
        else {
            return;
        };
        let pool = match db::connect(&url).await {
            Ok(pool) => pool,
            Err(e) => {
                eprintln!("skipping: connecting to PostgreSQL failed: {e}");
                return;
            }
        };
        db::migrate(&pool)
            .await
            .expect("a migration failing is the code under test failing, never a skip");

        let jwks_url = serve_jwks().await;
        let external_subject = unique_name("batch_reconcile");
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: external_subject.clone(),
            name: "Reconciliation Role".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role(&pool, &role).await.unwrap();
        let bc_name = unique_name("batchfiles");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();
        let mapping = RoleAccessMapping {
            role,
            bounded_context: bc,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(&pool, &mapping)
            .await
            .unwrap();
        let (skilj, _) = Skilj::builder(url.clone())
            .identity_provider(idp(&jwks_url))
            .pool_options(db::PgPoolOptions::new().max_connections(3))
            .concurrent_index_interval(None)
            .key_service(key_service())
            .bounded_context(bc_name.clone())
            .event_type::<Filed>()
            .event_type::<OtherFiled>()
            .event_type::<FiledPrivately>()
            .event_type::<FiledForCustomer>()
            .event_type::<Scoped>()
            .command_type::<DirectCommand>()
            .command_type::<PrivateCommand>()
            .command_type::<EmittingPrivateCommand>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();
        let setup = Setup {
            skilj,
            pool,
            bc: bc_name,
            mapping,
        };
        let schema = format!("\"bc_{}\"", setup.bc);

        let filed_tok = setup.writer("Filed").await;
        let other_filed_tok = setup.writer("OtherFiled").await;
        let filed_priv_tok = setup.writer("FiledPrivately").await;
        let filed_cust_tok = setup.writer("FiledForCustomer").await;
        let scoped_tok = setup.writer("Scoped").await;
        let direct_cmd_tok = setup.command_token("DirectCommand").await;
        let priv_cmd_tok = setup.command_token("PrivateCommand").await;
        let emit_priv_cmd_tok = setup.command_token("EmittingPrivateCommand").await;
        let scoped_read_secret = setup.reader("Scoped", Some("c1")).await;
        let scoped_read_id = scoped_read_secret.split('.').next().unwrap();
        let scoped_read_token = db::get_event_read_token(&setup.pool, scoped_read_id)
            .await
            .unwrap()
            .unwrap();
        let sens_read_secret = setup.reader("FiledForCustomer", None).await;
        let sens_read_id = sens_read_secret.split('.').next().unwrap();
        let sens_read_token = db::get_event_read_token(&setup.pool, sens_read_id)
            .await
            .unwrap()
            .unwrap();

        let (read_mapping, read_jwt) = setup
            .grant_role("batch_read", AccessLevel::Read, None, false, &[])
            .await;
        let (write_mapping, write_jwt) = setup
            .grant_role("batch_write", AccessLevel::Write, None, false, &[])
            .await;
        let (admin_mapping, admin_jwt) = setup
            .grant_role("batch_admin", AccessLevel::Admin, None, false, &[])
            .await;
        let (sens_admin_mapping, sens_admin_jwt) = setup
            .grant_role("batch_sens_admin", AccessLevel::Admin, None, true, &[])
            .await;

        let upload_plain = |label: &[u8]| {
            let setup_ref = &setup;
            let tok = &filed_tok;
            let data = label.to_vec();
            async move {
                let (status, body) = setup_ref.upload(tok, "", data).await;
                assert_eq!(status, StatusCode::CREATED);
                reference(&body)
            }
        };
        let ref_count = |blob_id: &str| {
            let pool = setup.pool.clone();
            let schema = schema.clone();
            let id = blob_id.to_string();
            async move {
                let (n,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT count(*) FROM {schema}.blob_references WHERE blob_id = $1"
                )))
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
                n
            }
        };
        let trigger_ok = |tok: &str, customer: &str, blob: &BlobRef| {
            let setup_ref = &setup;
            let payload = json!({ "customer_id": customer, "document": blob });
            let tok = tok.to_string();
            let schema = schema.clone();
            async move {
                let (status, body) = setup_ref.trigger(&tok, payload).await;
                assert_eq!(status, StatusCode::OK);
                let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(json["accepted"], true, "{json}");
                let (ext_id,): (String,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT external_id FROM {schema}.commands ORDER BY id DESC LIMIT 1"
                )))
                .fetch_one(&setup_ref.pool)
                .await
                .unwrap();
                ext_id
            }
        };

        // Case 1: Admin 100-ref mixed page (command_triggered events + command_id refs)
        // with an active command-scoped private-field grant.
        let (grantor_mapping, _) = setup
            .grant_role("batch_grantor", AccessLevel::Read, None, false, &[])
            .await;
        let admin_match_ref = upload_plain(b"admin-match").await;
        for _ in 0..49 {
            trigger_ok(&emit_priv_cmd_tok, "c1", &admin_match_ref).await;
        }
        trigger_ok(&priv_cmd_tok, "c1", &admin_match_ref).await;
        let granted_cmd_id = trigger_ok(
            &priv_cmd_tok,
            &grantor_mapping.role.external_subject,
            &admin_match_ref,
        )
        .await;
        assert_eq!(ref_count(&admin_match_ref.id).await, 100);
        let grant = access_control::PrivateFieldGrant {
            id: generate_token_id(),
            bounded_context: setup.mapping.bounded_context.clone(),
            grantor: grantor_mapping.role.clone(),
            grantee: admin_mapping.role.clone(),
            event_sequence: None,
            command_id: Some(granted_cmd_id),
            field: Some("document".to_string()),
            status: access_control::TokenStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_private_field_grant(&setup.pool, &grant)
            .await
            .unwrap();

        let admin_deny_ref = upload_plain(b"admin-deny").await;
        for _ in 0..49 {
            trigger_ok(&emit_priv_cmd_tok, "c1", &admin_deny_ref).await;
        }
        trigger_ok(&priv_cmd_tok, "c1", &admin_deny_ref).await;
        trigger_ok(&priv_cmd_tok, "c1", &admin_deny_ref).await;
        assert_eq!(ref_count(&admin_deny_ref.id).await, 100);

        // Case 2: Read/Write 100-ref command-only and mixed (direct event at row 100) pages.
        let cmd_only_ref = upload_plain(b"cmd-only").await;
        for _ in 0..100 {
            trigger_ok(&direct_cmd_tok, "c1", &cmd_only_ref).await;
        }
        assert_eq!(ref_count(&cmd_only_ref.id).await, 100);

        let rw_mixed_ref = upload_plain(b"rw-mixed").await;
        for _ in 0..99 {
            trigger_ok(&direct_cmd_tok, "c1", &rw_mixed_ref).await;
        }
        assert_eq!(
            setup.file(&filed_tok, "c1", &rw_mixed_ref).await,
            StatusCode::CREATED
        );
        assert_eq!(ref_count(&rw_mixed_ref.id).await, 100);

        // Case 3: EventReadToken 100-ref pages (wrong type, wrong scope, command ref, redacted private field).
        let tok_match_ref = upload_plain(b"tok-match").await;
        for i in 0..99 {
            match i % 4 {
                0 => assert_eq!(
                    setup.file(&other_filed_tok, "c1", &tok_match_ref).await,
                    StatusCode::CREATED
                ),
                1 => assert_eq!(
                    setup.file(&scoped_tok, "c2", &tok_match_ref).await,
                    StatusCode::CREATED
                ),
                2 => {
                    trigger_ok(&direct_cmd_tok, "c1", &tok_match_ref).await;
                }
                _ => assert_eq!(
                    setup.file(&filed_priv_tok, "c1", &tok_match_ref).await,
                    StatusCode::CREATED
                ),
            }
        }
        assert_eq!(
            setup.file(&scoped_tok, "c1", &tok_match_ref).await,
            StatusCode::CREATED
        );
        assert_eq!(ref_count(&tok_match_ref.id).await, 100);

        let tok_deny_ref = upload_plain(b"tok-deny").await;
        for i in 0..100 {
            match i % 4 {
                0 => assert_eq!(
                    setup.file(&other_filed_tok, "c1", &tok_deny_ref).await,
                    StatusCode::CREATED
                ),
                1 => assert_eq!(
                    setup.file(&scoped_tok, "c2", &tok_deny_ref).await,
                    StatusCode::CREATED
                ),
                2 => {
                    trigger_ok(&direct_cmd_tok, "c1", &tok_deny_ref).await;
                }
                _ => assert_eq!(
                    setup.file(&filed_priv_tok, "c1", &tok_deny_ref).await,
                    StatusCode::CREATED
                ),
            }
        }
        assert_eq!(ref_count(&tok_deny_ref.id).await, 100);

        // Case 4: 101-row page-2 match, ascending blob_references.id short-circuit, and duplicate refs.
        let page2_ref = upload_plain(b"page2-match").await;
        for _ in 0..100 {
            assert_eq!(
                setup.file(&filed_priv_tok, "c1", &page2_ref).await,
                StatusCode::CREATED
            );
        }
        assert_eq!(
            setup.file(&filed_tok, "c1", &page2_ref).await,
            StatusCode::CREATED
        );
        assert_eq!(ref_count(&page2_ref.id).await, 101);

        let first_row_ref = upload_plain(b"first-row-match").await;
        assert_eq!(
            setup.file(&filed_tok, "c1", &first_row_ref).await,
            StatusCode::CREATED
        );
        for _ in 0..100 {
            assert_eq!(
                setup.file(&filed_priv_tok, "c1", &first_row_ref).await,
                StatusCode::CREATED
            );
        }
        assert_eq!(ref_count(&first_row_ref.id).await, 101);

        let dup_ref = upload_plain(b"dup-refs").await;
        trigger_ok(&emit_priv_cmd_tok, "c1", &dup_ref).await;
        let dup_seed: Vec<(Option<i64>, Option<i64>, String)> =
            db::blob_references(&setup.pool, &setup.bc, &dup_ref.id)
                .await
                .unwrap();
        assert_eq!(dup_seed.len(), 2);
        for i in 0..98 {
            let (ev_seq, cmd_id, field) = &dup_seed[i % 2];
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {schema}.blob_references (blob_id, event_sequence, command_id, field) \
                 VALUES ($1, $2, $3, $4)"
            )))
            .bind(&dup_ref.id)
            .bind(ev_seq)
            .bind(cmd_id)
            .bind(field)
            .execute(&setup.pool)
            .await
            .unwrap();
        }
        assert_eq!(ref_count(&dup_ref.id).await, 100);

        // Case 5: Sensitive-subject and forgotten-subject denial.
        let (status, sens_body) = setup
            .upload(
                &filed_cust_tok,
                "?subjectKey=customer&subjectValue=c1",
                b"sensitive-blob".to_vec(),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        let sens_ref = reference(&sens_body);
        assert_eq!(
            setup.file(&filed_cust_tok, "c1", &sens_ref).await,
            StatusCode::CREATED
        );

        let measure_url = url.clone();
        let admin_match_id = admin_match_ref.id.clone();
        let admin_deny_id = admin_deny_ref.id.clone();
        let cmd_only_id = cmd_only_ref.id.clone();
        let rw_mixed_id = rw_mixed_ref.id.clone();
        let tok_match_id = tok_match_ref.id.clone();
        let tok_deny_id = tok_deny_ref.id.clone();
        let page2_id = page2_ref.id.clone();
        let first_row_id = first_row_ref.id.clone();
        let dup_id = dup_ref.id.clone();
        let bc_for_measure = setup.bc.clone();
        let admin_map_m = admin_mapping.clone();
        let read_map_m = read_mapping.clone();
        let write_map_m = write_mapping.clone();
        let scoped_tok_m = scoped_read_token.clone();

        // Measure on an isolated thread and current_thread runtime with its own pool
        // so Skilj's background tasks (e.g. post-COMMIT pg_notify) cannot emit
        // unrelated sqlx::query events into the thread-local QueryLog.
        std::thread::spawn(move || {
            let measure_rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            measure_rt.block_on(async move {
                let mpool = db::connect(&measure_url).await.unwrap();
                let _guard = tracing::dispatcher::set_default(&dispatch);

                let measure_mapping = |id: &str, map: &RoleAccessMapping| {
                    let log = log.clone();
                    let mpool = mpool.clone();
                    let bc = bc_for_measure.clone();
                    let id = id.to_string();
                    let map = map.clone();
                    async move {
                        log.reset();
                        let allowed = db::blob_access_for_mapping(&mpool, &bc, &id, &map)
                            .await
                            .unwrap();
                        (allowed, log.snapshot())
                    }
                };
                let measure_token = |id: &str, tok: &access_control::EventReadToken| {
                    let log = log.clone();
                    let mpool = mpool.clone();
                    let bc = bc_for_measure.clone();
                    let id = id.to_string();
                    let tok = tok.clone();
                    async move {
                        log.reset();
                        let allowed = db::blob_access_for_token(&mpool, &bc, &id, &tok)
                            .await
                            .unwrap();
                        (allowed, log.snapshot())
                    }
                };

                // Measure Case 1: Admin match at row 100 & full-page denial.
                let (allowed, queries) = measure_mapping(&admin_match_id, &admin_map_m).await;
                assert!(allowed, "admin should read row-100 granted command ref");
                assert!(
                    queries.len() <= 10,
                    "admin 100-ref match used {} queries (expected <= 10): {queries:#?}",
                    queries.len()
                );
                assert!(
                    queries
                        .iter()
                        .any(|q| q.contains(".events") && q.contains("sequence = ANY($1)")),
                    "expected batched event query: {queries:#?}"
                );
                assert!(
                    queries
                        .iter()
                        .any(|q| q.contains(".commands") && q.contains("id = ANY($1)")),
                    "expected batched command query: {queries:#?}"
                );

                let (allowed, queries) = measure_mapping(&admin_deny_id, &admin_map_m).await;
                assert!(!allowed, "admin must not read ungranted 100-ref page");
                assert!(
                    queries.len() <= 10,
                    "admin 100-ref denial used {} queries (expected <= 10): {queries:#?}",
                    queries.len()
                );
                assert!(
                    queries
                        .iter()
                        .any(|q| q.contains(".events") && q.contains("sequence = ANY($1)")),
                    "expected batched event query: {queries:#?}"
                );
                assert!(
                    queries
                        .iter()
                        .any(|q| q.contains(".commands") && q.contains("id = ANY($1)")),
                    "expected batched command query: {queries:#?}"
                );

                // Measure Case 2: Read and Write 100-ref command-only and mixed pages.
                for (label, role_map) in [("read", &read_map_m), ("write", &write_map_m)] {
                    let (allowed, queries) = measure_mapping(&cmd_only_id, role_map).await;
                    assert!(!allowed, "{label} must not read command-only blob");
                    assert!(
                        queries.len() <= 10,
                        "{label} cmd-only 100-ref page used {} queries (expected <= 10): {queries:#?}",
                        queries.len()
                    );
                    assert!(
                        !queries.iter().any(|q| q.contains(".commands")),
                        "{label} must issue zero commands queries for command_id refs: {queries:#?}"
                    );

                    let (allowed, queries) = measure_mapping(&rw_mixed_id, role_map).await;
                    assert!(allowed, "{label} should read row-100 direct event ref");
                    assert!(
                        queries.len() <= 10,
                        "{label} mixed 100-ref page used {} queries (expected <= 10): {queries:#?}",
                        queries.len()
                    );
                    assert!(
                        queries
                            .iter()
                            .any(|q| q.contains(".events") && q.contains("sequence = ANY($1)")),
                        "{label} expected batched event query: {queries:#?}"
                    );
                    assert!(
                        !queries.iter().any(|q| q.contains(".commands")),
                        "{label} must issue zero commands queries for command_id refs: {queries:#?}"
                    );
                }

                // Measure Case 3: EventReadToken 100-ref pages.
                let (allowed, queries) = measure_token(&tok_match_id, &scoped_tok_m).await;
                assert!(allowed, "scoped token should read row-100 matching event");
                assert!(
                    queries.len() <= 10,
                    "token 100-ref match used {} queries (expected <= 10): {queries:#?}",
                    queries.len()
                );
                assert!(
                    queries
                        .iter()
                        .any(|q| q.contains(".events") && q.contains("sequence = ANY($1)")),
                    "token expected batched event query: {queries:#?}"
                );
                assert!(
                    !queries.iter().any(|q| q.contains(".commands")),
                    "token must issue zero commands queries: {queries:#?}"
                );

                let (allowed, queries) = measure_token(&tok_deny_id, &scoped_tok_m).await;
                assert!(!allowed, "scoped token must not read non-matching 100-ref page");
                assert!(
                    queries.len() <= 10,
                    "token 100-ref denial used {} queries (expected <= 10): {queries:#?}",
                    queries.len()
                );
                assert!(
                    queries
                        .iter()
                        .any(|q| q.contains(".events") && q.contains("sequence = ANY($1)")),
                    "token expected batched event query: {queries:#?}"
                );
                assert!(
                    !queries.iter().any(|q| q.contains(".commands")),
                    "token must issue zero commands queries: {queries:#?}"
                );

                // Measure Case 4: 101-row page-2 match, ascending id short-circuit, and duplicate refs.
                let (allowed, queries) = measure_mapping(&page2_id, &admin_map_m).await;
                assert!(allowed, "row 101 match on page 2 must be found");
                let ref_page_queries = queries
                    .iter()
                    .filter(|q| q.contains(".blob_references") && q.contains("ORDER BY id"))
                    .count();
                assert_eq!(
                    ref_page_queries, 2,
                    "expected exactly 2 ascending blob_references page queries: {queries:#?}"
                );
                assert!(
                    queries.len() <= 20,
                    "101-row page-2 match used {} queries: {queries:#?}",
                    queries.len()
                );

                let (allowed, queries) = measure_mapping(&first_row_id, &admin_map_m).await;
                assert!(allowed, "row 1 match on page 1 must be found");
                let ref_page_queries = queries
                    .iter()
                    .filter(|q| q.contains(".blob_references") && q.contains("ORDER BY id"))
                    .count();
                assert_eq!(
                    ref_page_queries, 1,
                    "ascending id order must short-circuit on page 1 without fetching page 2: {queries:#?}"
                );

                let (allowed, queries) = measure_mapping(&dup_id, &admin_map_m).await;
                assert!(!allowed, "duplicate ungranted refs must remain denied");
                assert!(
                    queries.len() <= 10,
                    "duplicate 100-ref page used {} queries: {queries:#?}",
                    queries.len()
                );
            });
        })
        .join()
        .unwrap();

        // REST parity for Cases 1-3.
        let (status, body) = setup.download(&admin_jwt, &admin_match_ref.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"admin-match");
        let (status, body) = setup.download(&admin_jwt, &admin_deny_ref.id).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error_code(&body), "blob_not_found");

        for jwt in [&read_jwt, &write_jwt] {
            assert_eq!(
                setup.download(jwt, &cmd_only_ref.id).await.0,
                StatusCode::NOT_FOUND
            );
            let (status, body) = setup.download(jwt, &rw_mixed_ref.id).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body, b"rw-mixed");
        }

        let (status, body) = setup.download(&scoped_read_secret, &tok_match_ref.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"tok-match");
        let (status, body) = setup.download(&scoped_read_secret, &tok_deny_ref.id).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error_code(&body), "blob_not_found");

        // Case 5: Sensitive-subject and forgotten-subject denial parity.
        assert!(!db::blob_access_for_mapping(
            &setup.pool,
            &setup.bc,
            &sens_ref.id,
            &admin_mapping
        )
        .await
        .unwrap());
        assert_eq!(setup.download(&admin_jwt, &sens_ref.id).await.0, StatusCode::NOT_FOUND);
        assert!(!db::blob_access_for_token(
            &setup.pool,
            &setup.bc,
            &sens_ref.id,
            &sens_read_token
        )
        .await
        .unwrap());
        assert_eq!(
            setup.download(&sens_read_secret, &sens_ref.id).await.0,
            StatusCode::NOT_FOUND
        );
        assert!(db::blob_access_for_mapping(
            &setup.pool,
            &setup.bc,
            &sens_ref.id,
            &sens_admin_mapping
        )
        .await
        .unwrap());
        let (status, body) = setup.download(&sens_admin_jwt, &sens_ref.id).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"sensitive-blob");

        let erased = db::forget_subject_in_blobs(&setup.pool, &setup.bc, "customer", "c1", now())
            .await
            .unwrap();
        assert_eq!(erased, 1);
        assert!(db::read_blob(
            &setup.pool,
            &store(&setup),
            &setup.bc,
            &sens_ref.id,
            Some(&key_service()),
        )
        .await
        .unwrap()
        .is_none());
        let (status, body) = setup.download(&sens_admin_jwt, &sens_ref.id).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error_code(&body), "blob_not_found");

        setup.shutdown().await;
    });
}

/// Issue #276 (CONC-1): `blob_access_for_mapping` and `blob_access_for_token`
/// release their pooled connection between pages and before rendering, so a
/// multi-page scan (201 references, match on page 3) completes cleanly on a
/// `max_connections(1)` pool alongside concurrent callers.
#[test]
fn blob_access_releases_connection_between_pages() {
    runtime().block_on(async {
        let Some(url) = skilj_test_support::database_url("skilj_blob_access_multipage_test").await
        else {
            return;
        };
        let pool = match db::connect(&url).await {
            Ok(pool) => pool,
            Err(e) => {
                eprintln!("skipping: connecting to PostgreSQL failed: {e}");
                return;
            }
        };
        db::migrate(&pool)
            .await
            .expect("a migration failing is the code under test failing, never a skip");

        let jwks_url = serve_jwks().await;
        let external_subject = unique_name("multipage_reconcile");
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: external_subject.clone(),
            name: "Reconciliation Role".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role(&pool, &role).await.unwrap();
        let bc_name = unique_name("multipagefiles");
        let bc = BoundedContext {
            name: bc_name.clone(),
            status: BoundedContextStatus::Active,
            created_at: now(),
            created_by: ContextCreator::SystemCreator,
            template: None,
        };
        db::insert_bounded_context(&pool, &bc).await.unwrap();
        let mapping = RoleAccessMapping {
            role,
            bounded_context: bc,
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(&pool, &mapping)
            .await
            .unwrap();
        let (skilj, _) = Skilj::builder(url.clone())
            .identity_provider(idp(&jwks_url))
            .pool_options(db::PgPoolOptions::new().max_connections(2))
            .concurrent_index_interval(None)
            .key_service(key_service())
            .bounded_context(bc_name.clone())
            .event_type::<Filed>()
            .event_type::<FiledPrivately>()
            .reconciliation_role(external_subject)
            .build()
            .await
            .unwrap();
        let setup = Setup {
            skilj,
            pool,
            bc: bc_name,
            mapping,
        };
        let schema = format!("\"bc_{}\"", setup.bc);
        let filed_tok = setup.writer("Filed").await;
        let filed_priv_tok = setup.writer("FiledPrivately").await;
        let read_secret = setup.reader("Filed", None).await;
        let read_id = read_secret.split('.').next().unwrap();
        let read_token = db::get_event_read_token(&setup.pool, read_id)
            .await
            .unwrap()
            .unwrap();
        let (read_mapping, _) = setup
            .grant_role("multipage_read", AccessLevel::Read, None, false, &[])
            .await;

        let (status, body) = setup.upload(&filed_tok, "", b"page3-blob".to_vec()).await;
        assert_eq!(status, StatusCode::CREATED);
        let blob_ref = reference(&body);
        assert_eq!(
            setup.file(&filed_priv_tok, "c1", &blob_ref).await,
            StatusCode::CREATED
        );
        let seed_refs = db::blob_references(&setup.pool, &setup.bc, &blob_ref.id)
            .await
            .unwrap();
        let (priv_seq, _, priv_field) = &seed_refs[0];
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.blob_references (blob_id, event_sequence, command_id, field) \
             SELECT $1, $2, NULL, $3 FROM generate_series(1, 199)"
        )))
        .bind(&blob_ref.id)
        .bind(priv_seq)
        .bind(priv_field)
        .execute(&setup.pool)
        .await
        .unwrap();
        assert_eq!(
            setup.file(&filed_tok, "c1", &blob_ref).await,
            StatusCode::CREATED
        );
        assert_eq!(
            db::blob_references(&setup.pool, &setup.bc, &blob_ref.id)
                .await
                .unwrap()
                .len(),
            201
        );

        let single_pool = db::connect_with(
            &url,
            db::PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(std::time::Duration::from_secs(5)),
        )
        .await
        .unwrap();
        let (map_res, tok_res, ping_res) = tokio::join!(
            db::blob_access_for_mapping(&single_pool, &setup.bc, &blob_ref.id, &read_mapping),
            db::blob_access_for_token(&single_pool, &setup.bc, &blob_ref.id, &read_token),
            sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&single_pool),
        );
        assert!(map_res.unwrap(), "mapping should match on page 3");
        assert!(tok_res.unwrap(), "token should match on page 3");
        assert_eq!(ping_res.unwrap(), 1);
        single_pool.close().await;

        setup.shutdown().await;
    });
}
