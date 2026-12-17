//! End-to-end verification for SQL-indexed scoping tags on
//! `command_proposals` and `parked_deliveries` (docs/architecture.md §275):
//!
//! 1. Differential parity between Postgres `{schema}.extract_plain_tags` and
//!    Rust `derive_plain_tags`, plus numeric serde_json formatting parity (`1e2` -> `"100.0"`,
//!    `1.0e-7` -> `"1e-7"`, `12345678901234567890123` -> `"1.2345678901234568e+22"`) consistency across all listing and
//!    acting surfaces (`commandProposals`, `list_command_proposals`,
//!    `approveCommand`, `rejectCommand`, `parkedDeliveries`,
//!    `retryParkedDelivery`, `discardParkedDelivery`), and differential
//!    visibility parity against the legacy in-memory helpers (`proposal_owner_scope_satisfied`,
//!    `parked_delivery_visible_to`).
//! 2. `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` query-plan assertions on large
//!    skewed datasets proving zero sequential scans on traffic-growing
//!    tables, bounded `Actual Rows`, and rule-discriminated index scans
//!    (including backward scans for `DESC` parked ordering and zero cross-type
//!    leakage across overlapping tags).
//! 3. Pre-0.5 upgrade preflight (`inspect` `Rewrite` reporting under
//!    `SHARE ROW EXCLUSIVE`), backfill including absent/null mapped fields,
//!    and concurrent `MANAGED_INDEXES` convergence to `IndexState::Valid`.
//! 4. Disjoint owner keys, fail-closed parking, live `owner_tag_key` and
//!    `tag_mappings` re-registration, same-key parked conflict target changes,
//!    and concurrent `upsert_*` vs `propose_command`/`insert_parked_delivery`.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jiff_sqlx::ToSqlx as _;
use jsonwebtoken::{EncodingKey, Header};
use serde_json::{json, Value};
use skilj::{CommandType as _, IdpConfig, SigningAlgorithm, Skilj};
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::approvals::{CommandApprovalPolicy, CommandProposalStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, ConcurrentIndexOutcome, ParkedDeliveryKind, Pool};
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, CommandAuthorised, CommandType, EventType,
};
use skilj_core::shared::{generate_token_id, generate_token_secret, Tag, TagMapping};
use std::collections::HashSet;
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
const TEST_AUDIENCE: &str = "skilj-test-client";

static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().expect("tokio runtime builds")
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

static TEST_DB_URL: tokio::sync::OnceCell<Option<String>> = tokio::sync::OnceCell::const_new();

async fn connect_test_db() -> Option<(String, Pool)> {
    let url = TEST_DB_URL
        .get_or_init(|| async {
            let url = skilj_test_support::database_url("skilj_scoping_tags_plans_test").await?;
            let pool =
                match db::connect_with(&url, db::PgPoolOptions::new().max_connections(4)).await {
                    Ok(pool) => pool,
                    Err(e) => {
                        eprintln!("skipping: connecting to test database failed: {e}");
                        return None;
                    }
                };
            db::migrate(&pool)
                .await
                .expect("a migration failing is the code under test failing, never a skip");
            Some(url)
        })
        .await
        .clone()?;
    let pool = db::connect_with(&url, db::PgPoolOptions::new().max_connections(8))
        .await
        .unwrap();
    Some((url, pool))
}

async fn seed_context(pool: &Pool, prefix: &str) -> BoundedContext {
    let bc = BoundedContext {
        name: unique_name(prefix),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    bc
}

async fn insert_admin_role(
    pool: &Pool,
    bc: &BoundedContext,
    prefix: &str,
    scope: Option<&str>,
) -> String {
    let subject = unique_name(prefix);
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.clone(),
        name: "Admin".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    db::insert_role_access_mapping(
        pool,
        &RoleAccessMapping {
            role,
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: scope.map(str::to_string),
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        },
    )
    .await
    .unwrap();
    subject
}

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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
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
    let key = EncodingKey::from_rsa_pem(TEST_PRIVATE_KEY_PEM.as_bytes()).unwrap();
    jsonwebtoken::encode(&header, &claims, &key).unwrap()
}

async fn graphql_request(router: &axum::Router, jwt: &str, query: &str, variables: Value) -> Value {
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

fn mapping(key: &str, field: &str, blind: bool) -> TagMapping {
    TagMapping {
        key: key.to_string(),
        field: field.to_string(),
        blind,
    }
}

fn make_command_type(
    bc: &BoundedContext,
    name: &str,
    schema: &str,
    mappings: Vec<TagMapping>,
    owner_tag_key: Option<&str>,
) -> CommandType {
    CommandType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: schema.to_string(),
        schema_version: 1,
        tag_mappings: mappings,
        owner_tag_key: owner_tag_key.map(str::to_string),
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        rest_trigger_allowed: true,
    }
}

fn make_event_type(
    bc: &BoundedContext,
    name: &str,
    schema: &str,
    mappings: Vec<TagMapping>,
    owner_tag_key: Option<&str>,
) -> EventType {
    EventType {
        bounded_context: bc.clone(),
        name: name.to_string(),
        schema: schema.to_string(),
        schema_version: 1,
        tag_mappings: mappings,
        owner_tag_key: owner_tag_key.map(str::to_string),
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: true,
        direct_creation_allowed: false,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    }
}

// --- Real Skilj CommandType + EventType for approveCommand / retryParkedDelivery ---

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct NumericAmountPayload {
    amount: serde_json::Value,
}

impl schemars::JsonSchema for NumericAmountPayload {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "NumericAmountPayload".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "properties": {
                "amount": { "type": "number" }
            },
            "required": ["amount"]
        })
    }
}

struct NumericRecorded;
impl skilj::EventType for NumericRecorded {
    type Payload = NumericAmountPayload;
    const NAME: &'static str = "NumericRecorded";
}

enum NumericEvent {
    #[allow(dead_code, reason = "shape required by CommandType::Event")]
    Recorded(NumericAmountPayload),
}

impl skilj_core::plugin::BoundedContextEvent for NumericEvent {
    fn try_from_event(
        event: &skilj_core::event_store::Event,
    ) -> Option<Result<Self, serde_json::Error>> {
        (event.event_type.name == "NumericRecorded")
            .then(|| serde_json::from_str(&event.payload).map(NumericEvent::Recorded))
    }
}

struct RecordNumeric;
impl skilj::CommandType for RecordNumeric {
    type Payload = NumericAmountPayload;
    type Event = NumericEvent;
    const NAME: &'static str = "RecordNumeric";
    fn tag_mappings() -> Vec<TagMapping> {
        vec![mapping("amt", "amount", false)]
    }
    fn owner_tag_key() -> Option<&'static str> {
        Some("amt")
    }
    fn decide(
        _payload: &Self::Payload,
        _matching_events: &[Self::Event],
    ) -> skilj_core::shared::CommandDecision {
        skilj_core::shared::CommandDecision::Accepted { events: vec![] }
    }
}

#[derive(Debug, Clone)]
struct PlanNodeInfo {
    node_type: String,
    relation: Option<String>,
    index_name: Option<String>,
    scan_direction: Option<String>,
    actual_rows: f64,
    actual_loops: f64,
}

fn collect_plan_nodes(node: &Value, out: &mut Vec<PlanNodeInfo>) {
    if let Some(node_type) = node["Node Type"].as_str() {
        out.push(PlanNodeInfo {
            node_type: node_type.to_string(),
            relation: node["Relation Name"].as_str().map(str::to_string),
            index_name: node["Index Name"].as_str().map(str::to_string),
            scan_direction: node["Scan Direction"].as_str().map(str::to_string),
            actual_rows: node["Actual Rows"].as_f64().unwrap_or(0.0),
            actual_loops: node["Actual Loops"].as_f64().unwrap_or(1.0),
        });
    }
    if let Some(children) = node["Plans"].as_array() {
        for child in children {
            collect_plan_nodes(child, out);
        }
    }
}

fn assert_no_traffic_seq_scan(nodes: &[PlanNodeInfo], full_plan: &Value) {
    let traffic_tables = [
        "command_proposals",
        "command_proposal_tags",
        "parked_deliveries",
        "parked_delivery_tags",
    ];
    for node in nodes {
        if node.node_type == "Seq Scan"
            && node
                .relation
                .as_deref()
                .is_some_and(|rel| traffic_tables.contains(&rel))
        {
            panic!(
                "forbidden Seq Scan on traffic table {:?}: {full_plan}",
                node.relation
            );
        }
    }
}

fn assert_has_index(
    nodes: &[PlanNodeInfo],
    index: &str,
    scan_dir: Option<&str>,
    full_plan: &Value,
) {
    let found = nodes.iter().any(|n| {
        n.index_name.as_deref() == Some(index)
            && scan_dir.is_none_or(|dir| n.scan_direction.as_deref() == Some(dir))
    });
    assert!(
        found,
        "expected Index Name `{index}` (scan_direction={scan_dir:?}) in plan: {full_plan}"
    );
}

#[test]
fn extract_plain_tags_matches_rust_and_numeric_jsonb_canonical_parity() {
    runtime().block_on(async {
        let Some((database_url, pool)) = connect_test_db().await else {
            return;
        };
        let _guard = DB_LOCK.lock().await;
        let bc = seed_context(&pool, "diff").await;
        let schema = format!("\"bc_{}\"", bc.name);

        let mappings = vec![
            mapping("tenant", "tenantId", false),
            mapping("nested", "meta.dept", false),
            mapping("items", "tags", false),
            mapping("flag", "active", false),
            mapping("num", "count", false),
            mapping("secret", "ssn", true),
            // Duplicate key from a second mapping tests key/value deduplication.
            mapping("tenant", "fallbackTenant", false),
        ];
        let mappings_json = serde_json::to_value(&mappings).unwrap();

        let valid_payloads = [
            r#"{}"#,
            r#"{"tenantId":"acme","meta":{"dept":"sales"},"tags":["x","y","x"],"active":true,"count":42,"ssn":"123","fallbackTenant":"acme"}"#,
            r#"{"tenantId":"acme","meta":"not-an-object","tags":[1,-7,false,null,{"nested":1},[2]],"active":false,"count":-7}"#,
            r#"{"tenantId":null,"meta":{"dept":null},"tags":[],"active":{"obj":1},"count":[1,2]}"#,
            r#"{"tags":[null,{"a":1}]}"#,
            r#"[1, 2, 3]"#,
            r#""scalar-string""#,
            // Numeric serde_json/ryu boundary parity + duplicate-key parity (`CODE-2`):
            r#"{"count":0}"#,
            r#"{"count":-0}"#,
            r#"{"count":0.0}"#,
            r#"{"count":-0.0}"#,
            r#"{"count":1}"#,
            r#"{"count":1.0}"#,
            r#"{"count":1e2}"#,
            r#"{"count":1.5}"#,
            r#"{"count":1000000000000000}"#,
            r#"{"count":1e15}"#,
            r#"{"count":1e16}"#,
            r#"{"count":1e-4}"#,
            r#"{"count":1e-5}"#,
            r#"{"count":1e-6}"#,
            r#"{"count":1.0e-7}"#,
            r#"{"count":12345678901234567890123}"#,
            r#"{"count":9223372036854775807}"#,
            r#"{"count":-9223372036854775808}"#,
            r#"{"count":-9223372036854775809}"#,
            r#"{"count":18446744073709551615}"#,
            r#"{"count":18446744073709551616}"#,
            r#"{"count":5e-324}"#,
            r#"{"count":1.7976931348623157e308}"#,
            r#"{"count":1e-400}"#,
            r#"{"count":-1e-400}"#,
            r#"{"count":0e500}"#,
            r#"{"count":-0e-500}"#,
            r#"{"tags":[1e2,-0,1.0e-7,12345678901234567890123]}"#,
            r#"{"count":1,"count":1e2}"#,
        ];
        for payload in valid_payloads {
            let expected: Vec<Tag> =
                skilj_core::event_store::derive_plain_tags(&mappings, payload);
            let actual: sqlx::types::Json<Vec<Tag>> = sqlx::query_scalar(sqlx::AssertSqlSafe(
                format!("SELECT {schema}.extract_plain_tags($1::jsonb, $2::text)"),
            ))
            .bind(&mappings_json)
            .bind(payload)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                actual.0, expected,
                "extract_plain_tags vs derive_plain_tags mismatch on payload {payload}"
            );
        }

        // Invalid JSON (SQLSTATE 22P02), `\u0000` (SQLSTATE 22P05), and overflowing floats (`1e400`) fail closed cleanly with `[]`.
        for bad_payload in ["{not valid json", r#"{"tenantId":"a\u0000b"}"#, r#"{"count":1e400}"#] {
            let actual: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT {schema}.extract_plain_tags($1::jsonb, $2::text)"
            )))
            .bind(&mappings_json)
            .bind(bad_payload)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(actual, json!([]), "bad payload {bad_payload:?} must return []");
        }

        // End-to-end numeric serde_json parity (`1e2` -> `"100.0"`,
        // `1.0e-7` -> `"1e-7"`, `12345678901234567890123` -> `"1.2345678901234568e+22"`)
        // across write gate (`check_plain_owner_scope`), GraphQL & DB listing/acting, and `parked_delivery_visible_to`!
        let jwks_url = serve_jwks().await;
        let num_bc = seed_context(&pool, "numeric").await;
        let num_schema = format!("\"bc_{}\"", num_bc.name);
        let super_sub = insert_admin_role(&pool, &num_bc, "super", None).await;

        let admin_100 = insert_admin_role(&pool, &num_bc, "a100", Some("100.0")).await;
        let admin_tiny = insert_admin_role(&pool, &num_bc, "atiny", Some("1e-7")).await;
        let admin_big =
            insert_admin_role(&pool, &num_bc, "abig", Some("1.2345678901234568e+22")).await;
        let admin_wrong_100 = insert_admin_role(&pool, &num_bc, "aw100", Some("100")).await;
        let admin_wrong_tiny =
            insert_admin_role(&pool, &num_bc, "awtiny", Some("0.00000010")).await;
        let admin_wrong_big =
            insert_admin_role(&pool, &num_bc, "awbig", Some("12345678901234567890123")).await;
        let admin_raw_1e2 = insert_admin_role(&pool, &num_bc, "araw", Some("1e2")).await;
        let proposer = insert_admin_role(&pool, &num_bc, "prop", None).await;

        let (skilj, _) = Skilj::builder(database_url.clone())
            .pool_options(db::PgPoolOptions::new().max_connections(4))
            .identity_provider(IdpConfig::new(
                jwks_url.parse().unwrap(),
                TEST_ISSUER,
                TEST_AUDIENCE,
                SigningAlgorithm::Rs256,
            ))
            .bounded_context(num_bc.name.clone())
            .event_type::<NumericRecorded>()
            .command_type::<RecordNumeric>()
            .reconciliation_role(super_sub)
            .build()
            .await
            .unwrap();
        let router = skilj.graphql_router().await.unwrap();

        let ct = db::get_command_type(&pool, &num_bc.name, RecordNumeric::NAME)
            .await
            .unwrap()
            .unwrap();
        db::set_command_approval_policy(
            &pool,
            &num_bc.name,
            &ct.name,
            Some(&CommandApprovalPolicy::new(Some("Admin".to_string()), Some(3600))),
        )
        .await
        .unwrap();

        let cases = [
            ("100.0", "100", r#"{"amount": 1e2}"#, &admin_100, &admin_wrong_100),
            ("1e-7", "0.00000010", r#"{"amount": 1.0e-7}"#, &admin_tiny, &admin_wrong_tiny),
            (
                "1.2345678901234568e+22",
                "12345678901234567890123",
                r#"{"amount": 12345678901234567890123}"#,
                &admin_big,
                &admin_wrong_big,
            ),
        ];

        let mut proposal_ids = Vec::new();
        let mut approve_ids = Vec::new();
        let mut parked_retry_ids = Vec::new();
        let mut parked_discard_ids = Vec::new();

        for (canonical, wrong_scope, payload, _, _) in &cases {
            assert!(skilj_core::event_store::check_plain_owner_scope(
                &ct.tag_mappings,
                ct.owner_tag_key.as_deref(),
                Some(canonical),
                payload,
            )
            .is_ok());
            assert!(skilj_core::event_store::check_plain_owner_scope(
                &ct.tag_mappings,
                ct.owner_tag_key.as_deref(),
                Some(wrong_scope),
                payload,
            )
            .is_err());

            let prop_reject = db::propose_command(
                &pool,
                &ct,
                &CommandAuthorised {
                    command_type: ct.clone(),
                    payload: (*payload).to_string(),
                    client_id: proposer.clone(),
                    correlation_id: None,
                    causation_id: None,
                },
                &CommandApprovalPolicy::new(Some("Admin".to_string()), Some(3600)),
                None,
                None,
                Default::default(),
                test_now(),
            )
            .await
            .unwrap();
            proposal_ids.push((*canonical, prop_reject.id.clone()));

            let prop_approve = db::propose_command(
                &pool,
                &ct,
                &CommandAuthorised {
                    command_type: ct.clone(),
                    payload: (*payload).to_string(),
                    client_id: proposer.clone(),
                    correlation_id: None,
                    causation_id: None,
                },
                &CommandApprovalPolicy::new(Some("Admin".to_string()), Some(3600)),
                None,
                None,
                Default::default(),
                test_now(),
            )
            .await
            .unwrap();
            approve_ids.push((*canonical, prop_approve.id.clone()));

            // Insert parked deliveries via real db::insert_parked_delivery (matching REST/bridge ingress!).
            let req_val: Value = serde_json::from_str(payload).unwrap();
            for (kind_tag, bucket) in [("retry", &mut parked_retry_ids), ("discard", &mut parked_discard_ids)] {
                let inserted = db::insert_parked_delivery(
                    &pool,
                    &num_bc.name,
                    "route",
                    ParkedDeliveryKind::CrossContextRoute,
                    &format!("{canonical}-{kind_tag}"),
                    None,
                    Some(&num_bc.name),
                    Some(RecordNumeric::NAME),
                    &req_val,
                    "err",
                    1,
                    test_now(),
                    test_now(),
                )
                .await
                .unwrap();
                bucket.push((*canonical, inserted));
            }
        }

        // Verify stored canonical tags in Postgres match serde_json/ryu formatting.
        for (canonical, id) in &proposal_ids {
            let stored: Vec<Tag> = sqlx::query_scalar::<_, sqlx::types::Json<Vec<Tag>>>(
                sqlx::AssertSqlSafe(format!("SELECT tags FROM {num_schema}.command_proposals WHERE id = $1")),
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap()
            .0;
            assert_eq!(
                stored,
                vec![Tag {
                    key: "amt".to_string(),
                    value: Some((*canonical).to_string()),
                }]
            );
        }

        // Uncanonicalized/JSONB-only scopes ("1e2", "100", "0.00000010", "12345678901234567890123")
        // MUST fail closed with 0 proposals and 0 parked deliveries (`CODE-2`)!
        assert!(db::list_command_proposals(&pool, &num_bc.name, None, None, Some("1e2"), test_now())
            .await
            .unwrap()
            .is_empty());
        let raw_pd = graphql_request(
            &router,
            &sign_jwt(&admin_raw_1e2),
            "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
            json!({ "bc": num_bc.name }),
        )
        .await;
        assert_eq!(raw_pd["data"]["parkedDeliveries"], json!([]));
        for (_, wrong_scope, _, _, wrong_sub) in &cases {
            assert!(db::list_command_proposals(&pool, &num_bc.name, None, None, Some(wrong_scope), test_now())
                .await
                .unwrap()
                .is_empty());
            let wrong_gql = graphql_request(
                &router,
                &sign_jwt(wrong_sub),
                "query($bc: String!) { commandProposals(boundedContext: $bc) { id } parkedDeliveries(boundedContext: $bc) { id } }",
                json!({ "bc": num_bc.name }),
            )
            .await;
            assert_eq!(wrong_gql["data"]["commandProposals"], json!([]));
            assert_eq!(wrong_gql["data"]["parkedDeliveries"], json!([]));
        }

        for idx in 0..cases.len() {
            let (canonical, _, _, admin_sub, _) = cases[idx];
            let jwt = sign_jwt(admin_sub);

            // Differential check against in-memory helper `parked_delivery_visible_to`!
            let matching_mapping = RoleAccessMapping {
                role: Role {
                    identity_subject_key: None,
                    id: generate_token_id(),
                    external_subject: "diff_num".to_string(),
                    name: "Admin".to_string(),
                    superadmin: false,
                    status: RoleStatus::Active,
                    created_at: test_now(),
                    revoked_at: None,
                },
                bounded_context: num_bc.clone(),
                level: AccessLevel::Admin,
                can_read_sensitive: false,
                scope: Some(canonical.to_string()),
                capabilities: Default::default(),
                delegable: Default::default(),
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            };
            let pd_rules = db::parked_delivery_payload_rules(&pool, &parked_retry_ids[idx].1)
                .await
                .unwrap();
            assert!(db::parked_delivery_visible_to(
                &parked_retry_ids[idx].1,
                pd_rules.as_ref(),
                &matching_mapping,
            ));

            // 1. db::list_command_proposals
            let listed_db = db::list_command_proposals(
                &pool,
                &num_bc.name,
                Some(CommandProposalStatus::Pending),
                None,
                Some(canonical),
                test_now(),
            )
            .await
            .unwrap();
            assert_eq!(listed_db.len(), 2, "db list for {canonical}");

            // 2. GraphQL commandProposals
            let listed_gql = graphql_request(
                &router,
                &jwt,
                "query($bc: String!) { commandProposals(boundedContext: $bc) { id } }",
                json!({ "bc": num_bc.name }),
            )
            .await;
            assert_eq!(
                listed_gql["data"]["commandProposals"].as_array().unwrap().len(),
                2,
                "{listed_gql}"
            );

            // 3. GraphQL parkedDeliveries
            let pd_gql = graphql_request(
                &router,
                &jwt,
                "query($bc: String!) { parkedDeliveries(boundedContext: $bc) { id } }",
                json!({ "bc": num_bc.name }),
            )
            .await;
            assert_eq!(
                pd_gql["data"]["parkedDeliveries"].as_array().unwrap().len(),
                2,
                "{pd_gql}"
            );

            // 4. rejectCommand & approveCommand
            let rejected = graphql_request(
                &router,
                &jwt,
                "mutation($bc: String!, $id: ID!) { rejectCommand(boundedContext: $bc, proposalId: $id, reason: \"no\") { accepted proposal { status } } }",
                json!({ "bc": num_bc.name, "id": proposal_ids[idx].1 }),
            )
            .await;
            assert!(rejected.get("errors").is_none(), "{rejected}");

            let approved = graphql_request(
                &router,
                &jwt,
                "mutation($bc: String!, $id: ID!) { approveCommand(boundedContext: $bc, proposalId: $id) { accepted proposal { status } } }",
                json!({ "bc": num_bc.name, "id": approve_ids[idx].1 }),
            )
            .await;
            assert_eq!(approved["data"]["approveCommand"]["accepted"], json!(true), "{approved}");

            // 5. retryParkedDelivery & discardParkedDelivery
            let retried = graphql_request(
                &router,
                &jwt,
                "mutation($bc: String!, $id: String!) { retryParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({ "bc": num_bc.name, "id": parked_retry_ids[idx].1.id }),
            )
            .await;
            assert!(retried.get("errors").is_none(), "{retried}");

            let discarded = graphql_request(
                &router,
                &jwt,
                "mutation($bc: String!, $id: String!) { discardParkedDelivery(boundedContext: $bc, id: $id) { id } }",
                json!({ "bc": num_bc.name, "id": parked_discard_ids[idx].1.id }),
            )
            .await;
            assert!(discarded.get("errors").is_none(), "{discarded}");
        }
    });
}

#[test]
fn skewed_command_proposals_and_parked_deliveries_explain_plans() {
    runtime().block_on(async {
        let Some((_url, pool)) = connect_test_db().await else {
            return;
        };
        let _guard = DB_LOCK.lock().await;
        let bc = seed_context(&pool, "skew").await;
        let schema = format!("\"bc_{}\"", bc.name);

        // Set up CmdAlpha (dept-owned, ALSO carries tenant='acme'), CmdBeta (tenant-owned),
        // CmdUntenanted (owner_tag_key=None), EvExt (tenant-owned external event),
        // and CmdTrig (tenant-owned command trigger).
        let ct_alpha = make_command_type(
            &bc,
            "CmdAlpha",
            "{}",
            vec![
                mapping("dept", "dept", false),
                mapping("tenant", "tenant", false),
            ],
            Some("dept"),
        );
        let ct_beta = make_command_type(
            &bc,
            "CmdBeta",
            "{}",
            vec![mapping("tenant", "tenant", false)],
            Some("tenant"),
        );
        let ct_untenanted = make_command_type(
            &bc,
            "CmdUntenanted",
            "{}",
            vec![mapping("tenant", "tenant", false)],
            None,
        );
        let ev_ext = make_event_type(
            &bc,
            "EvExt",
            "{}",
            vec![mapping("tenant", "tenant", false)],
            Some("tenant"),
        );
        for ct in [&ct_alpha, &ct_beta, &ct_untenanted] {
            db::upsert_command_type(&pool, ct).await.unwrap();
        }
        db::upsert_event_type(&pool, &ev_ext).await.unwrap();

        let admin_role = RoleAccessMapping {
            role: Role {
                identity_subject_key: None,
                id: generate_token_id(),
                external_subject: "ext_admin".to_string(),
                name: "Admin".to_string(),
                superadmin: false,
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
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
        let ext_tok = access_control::create_external_event_token(
            &admin_role,
            &ev_ext,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_external_event_token(&pool, &ext_tok).await.unwrap();
        let cmd_tok = access_control::create_command_token(
            &admin_role,
            &ct_beta,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_command_token(&pool, &cmd_tok).await.unwrap();

        // Bulk seed skewed datasets directly (keeping triggers active or inserting child rows in bulk).
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "
             -- 50k out-of-scope Globex pending CmdBeta proposals before 5 acme pending CmdBeta proposals
             INSERT INTO {schema}.command_proposals
                 (id, command_type_name, payload, metadata_version, metadata_client_id,
                  metadata_created_at, status, created_at, tags)
             SELECT 'g_' || g, 'CmdBeta', '{{\"tenant\":\"globex\"}}', 1, 'c1',
                    '2025-01-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    'pending',
                    '2025-01-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    '[{{\"key\":\"tenant\",\"value\":\"globex\"}}]'::jsonb
               FROM generate_series(1, 50000) g;

             -- 50k acme historical approved CmdBeta proposals before the 5 pending ones
             INSERT INTO {schema}.command_proposals
                 (id, command_type_name, payload, metadata_version, metadata_client_id,
                  metadata_created_at, status, created_at, tags)
             SELECT 'h_' || g, 'CmdBeta', '{{\"tenant\":\"acme\"}}', 1, 'c1',
                    '2025-02-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    'approved',
                    '2025-02-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    '[{{\"key\":\"tenant\",\"value\":\"acme\"}}]'::jsonb
               FROM generate_series(1, 50000) g;

             -- 40k dept-owned CmdAlpha rows ALSO carrying tenant='acme' (skew trap!)
             INSERT INTO {schema}.command_proposals
                 (id, command_type_name, payload, metadata_version, metadata_client_id,
                  metadata_created_at, status, created_at, tags)
             SELECT 'a_' || g, 'CmdAlpha', '{{\"dept\":\"finance\",\"tenant\":\"acme\"}}', 1, 'c1',
                    '2025-01-15T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    'pending',
                    '2025-01-15T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    '[{{\"key\":\"dept\",\"value\":\"finance\"}},{{\"key\":\"tenant\",\"value\":\"acme\"}}]'::jsonb
               FROM generate_series(1, 40000) g;

             -- 3 target acme pending CmdBeta rows + 2 newer acme pending CmdBeta rows
             INSERT INTO {schema}.command_proposals
                 (id, command_type_name, payload, metadata_version, metadata_client_id,
                  metadata_created_at, status, created_at, tags)
             SELECT 't_' || g, 'CmdBeta', '{{\"tenant\":\"acme\"}}', 1, 'c1',
                    '2026-01-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    'pending',
                    '2026-01-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    '[{{\"key\":\"tenant\",\"value\":\"acme\"}}]'::jsonb
               FROM generate_series(1, 5) g;

             -- Parked deliveries:
             -- 50k out-of-scope globex target rows, 50k acme token rows,
             -- 40k CmdAlpha dept-owned rows ALSO carrying tenant='acme',
             -- and 3 target acme CmdBeta rows.
             INSERT INTO {schema}.parked_deliveries
                 (id, source, kind, identifier, access_token_id, target_bounded_context,
                  target_command_type, request_json, error, attempt_count, first_failed_at,
                  last_failed_at, tags)
             SELECT 'pg_' || g, 'route', 'cross_context_route', 'pg_' || g, NULL, '{bc}', 'CmdBeta',
                    '{{\"tenant\":\"globex\"}}'::jsonb, 'err', 1,
                    '2025-01-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    now(), '[{{\"key\":\"tenant\",\"value\":\"globex\"}}]'::jsonb
               FROM generate_series(1, 50000) g;

             INSERT INTO {schema}.parked_deliveries
                 (id, source, kind, identifier, access_token_id, target_bounded_context,
                  target_command_type, request_json, error, attempt_count, first_failed_at,
                  last_failed_at, tags)
             SELECT 'pa_' || g, 'route', 'cross_context_route', 'pa_' || g, NULL, '{bc}', 'CmdAlpha',
                    '{{\"dept\":\"finance\",\"tenant\":\"acme\"}}'::jsonb, 'err', 1,
                    '2026-01-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    now(), '[{{\"key\":\"dept\",\"value\":\"finance\"}},{{\"key\":\"tenant\",\"value\":\"acme\"}}]'::jsonb
               FROM generate_series(1, 40000) g;

             INSERT INTO {schema}.parked_deliveries
                 (id, source, kind, identifier, access_token_id, target_bounded_context,
                  target_command_type, request_json, error, attempt_count, first_failed_at,
                  last_failed_at, tags)
             SELECT 'pe_' || g, 'kafka', 'external_event', 'pe_' || g, '{ext_id}', NULL, NULL,
                    '{{\"payload\":{{\"tenant\":\"acme\"}}}}'::jsonb, 'err', 1,
                    '2025-06-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    now(), '[{{\"key\":\"tenant\",\"value\":\"acme\"}}]'::jsonb
               FROM generate_series(1, 50000) g;

             INSERT INTO {schema}.parked_deliveries
                 (id, source, kind, identifier, access_token_id, target_bounded_context,
                  target_command_type, request_json, error, attempt_count, first_failed_at,
                  last_failed_at, tags)
             SELECT 'pc_' || g, 'rest', 'command_trigger', 'pc_' || g, '{cmd_id}', NULL, NULL,
                    '{{\"payload\":{{\"tenant\":\"acme\"}}}}'::jsonb, 'err', 1,
                    '2025-04-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    now(), '[{{\"key\":\"tenant\",\"value\":\"acme\"}}]'::jsonb
               FROM generate_series(1, 2) g;

             INSERT INTO {schema}.parked_deliveries
                 (id, source, kind, identifier, access_token_id, target_bounded_context,
                  target_command_type, request_json, error, attempt_count, first_failed_at,
                  last_failed_at, tags)
             SELECT 'pb_' || g, 'route', 'cross_context_route', 'pb_' || g, NULL, '{bc}', 'CmdBeta',
                    '{{\"tenant\":\"acme\"}}'::jsonb, 'err', 1,
                    '2025-03-01T00:00:00Z'::timestamptz + (g || ' seconds')::interval,
                    now(), '[{{\"key\":\"tenant\",\"value\":\"acme\"}}]'::jsonb
               FROM generate_series(1, 3) g;

             ANALYZE {schema}.command_proposals;
             ANALYZE {schema}.command_proposal_tags;
             ANALYZE {schema}.parked_deliveries;
             ANALYZE {schema}.parked_delivery_tags;
             ANALYZE {schema}.command_types;
             ANALYZE {schema}.event_types;
             ANALYZE {schema}.access_tokens;
            ",
            bc = bc.name,
            ext_id = ext_tok.id,
            cmd_id = cmd_tok.id,
        )))
        .execute(&pool)
        .await
        .unwrap();

        // Real query correctness check on pending CmdBeta proposals for acme:
        let pending_acme = db::list_command_proposals_page(
            &pool,
            &bc.name,
            Some(CommandProposalStatus::Pending),
            None,
            Some("acme"),
            None,
            5,
            test_now(),
        )
        .await
        .unwrap();
        assert_eq!(pending_acme.len(), 5);
        assert!(pending_acme.iter().all(|p| p.command_type_name == "CmdBeta"));

        // Seed 1 un-tenanted proposal so un-tenanted arm has work too when verifying EXPLAIN.
        db::propose_command(
            &pool,
            &ct_untenanted,
            &CommandAuthorised {
                command_type: ct_untenanted.clone(),
                payload: r#"{"tenant":"other"}"#.to_string(),
                client_id: "c1".to_string(),
                correlation_id: None,
                causation_id: None,
            },
            &CommandApprovalPolicy::new(None, None),
            None,
            None,
            Default::default(),
            test_now(),
        )
        .await
        .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "ANALYZE {schema}.command_proposals; ANALYZE {schema}.command_proposal_tags;"
        )))
        .execute(&pool)
        .await
        .unwrap();

        // 1. EXPLAIN commandProposals (status filtered): asserts *_by_type_status_order and zero Seq Scan
        let sql_cp_status = db::command_proposals_scoped_sql(&schema, false, true, false);
        let explain_cp_status: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql_cp_status}"
        )))
        .bind("acme")
        .bind(5_i64)
        .bind("pending")
        .fetch_one(&pool)
        .await
        .unwrap();
        let mut nodes = Vec::new();
        collect_plan_nodes(&explain_cp_status[0]["Plan"], &mut nodes);
        assert_no_traffic_seq_scan(&nodes, &explain_cp_status);
        assert_has_index(&nodes, "command_proposal_tags_by_type_status_order", None, &explain_cp_status);
        assert_has_index(&nodes, "command_proposals_by_type_status_order", None, &explain_cp_status);
        let max_scan_rows: f64 = nodes
            .iter()
            .filter(|n| n.relation.as_deref().is_some_and(|r| r.starts_with("command_proposal")))
            .map(|n| n.actual_rows * n.actual_loops)
            .fold(0.0, f64::max);
        assert!(max_scan_rows <= 50.0, "scanned too many rows ({max_scan_rows}): {explain_cp_status}");

        // 2. EXPLAIN commandProposals (unfiltered): asserts *_by_type_order and zero Seq Scan
        let sql_cp_all = db::command_proposals_scoped_sql(&schema, false, false, false);
        let explain_cp_all: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql_cp_all}"
        )))
        .bind("acme")
        .bind(5_i64)
        .fetch_one(&pool)
        .await
        .unwrap();
        nodes.clear();
        collect_plan_nodes(&explain_cp_all[0]["Plan"], &mut nodes);
        assert_no_traffic_seq_scan(&nodes, &explain_cp_all);
        assert_has_index(&nodes, "command_proposal_tags_by_type_order", None, &explain_cp_all);
        let max_all_rows: f64 = nodes
            .iter()
            .filter(|n| n.relation.as_deref().is_some_and(|r| r.starts_with("command_proposal")))
            .map(|n| n.actual_rows * n.actual_loops)
            .fold(0.0, f64::max);
        assert!(max_all_rows <= 50.0, "scanned too many rows ({max_all_rows}): {explain_cp_all}");

        // 3. Real parkedDeliveries paging (20 at a time) + cross-type Alpha/Beta verification:
        // Newer 50k external_event acme rows come first; paging past all external events eventually
        // sees the 3 CmdBeta rows and NEVER sees any of the 40k CmdAlpha rows!
        let pd_page1 = db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("acme"), None, 20)
            .await
            .unwrap();
        assert_eq!(pd_page1.len(), 20);
        let cursor1 = db::ParkedDeliveryCursor::of(pd_page1.last().unwrap());
        let pd_page2 =
            db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("acme"), Some(&cursor1), 20)
                .await
                .unwrap();
        assert_eq!(pd_page2.len(), 20);
        assert!(pd_page2.iter().all(|d| d.id.starts_with("pe_")));

        // Verify rule-discriminated lookup with cursor before CmdBeta routes & command_triggers excludes all 40k CmdAlpha rows!
        let after_pe = db::ParkedDeliveryCursor {
            first_failed_at: "2025-05-01T00:00:00Z".parse().unwrap(),
            id: "zzzz".to_string(),
        };
        let beta_only =
            db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("acme"), Some(&after_pe), 10)
                .await
                .unwrap();
        assert_eq!(beta_only.len(), 5, "expected 2 command_trigger + 3 CmdBeta rows, got {beta_only:?}");
        assert_eq!(
            beta_only.iter().filter(|d| d.kind == ParkedDeliveryKind::CommandTrigger).count(),
            2
        );
        assert_eq!(
            beta_only.iter().filter(|d| d.target_command_type.as_deref() == Some("CmdBeta")).count(),
            3
        );

        // 4. EXPLAIN parkedDeliveries (both page 1 and cursor page 2):
        for has_after in [false, true] {
            let sql_pd = db::parked_deliveries_scoped_sql(&schema, has_after);
            let mut q = sqlx::query_scalar::<_, Value>(sqlx::AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql_pd}"
            )))
            .bind(&bc.name)
            .bind("acme")
            .bind(20_i64);
            if has_after {
                q = q.bind(cursor1.first_failed_at.to_sqlx()).bind(&cursor1.id);
            }
            let explain_pd = q.fetch_one(&pool).await.unwrap();
            nodes.clear();
            collect_plan_nodes(&explain_pd[0]["Plan"], &mut nodes);
            assert_no_traffic_seq_scan(&nodes, &explain_pd);
            assert_has_index(
                &nodes,
                "parked_delivery_tags_by_target_order",
                Some("Backward"),
                &explain_pd,
            );
            assert_has_index(
                &nodes,
                "parked_delivery_tags_by_token_order",
                Some("Backward"),
                &explain_pd,
            );
            assert_has_index(
                &nodes,
                "parked_deliveries_by_target_order",
                Some("Backward"),
                &explain_pd,
            );
            let max_pd_rows: f64 = nodes
                .iter()
                .filter(|n| n.relation.as_deref().is_some_and(|r| r.starts_with("parked_deliver")))
                .map(|n| n.actual_rows * n.actual_loops)
                .fold(0.0, f64::max);
            assert!(
                max_pd_rows <= 100.0,
                "scanned too many parked rows ({max_pd_rows}, likely Alpha trap): {explain_pd}"
            );
        }
    });
}

#[test]
fn pre_0_5_preflight_rewrite_backfill_and_concurrent_indexes() {
    runtime().block_on(async {
        let Some((_database_url, pool)) = connect_test_db().await else {
            return;
        };
        let _guard = DB_LOCK.lock().await;
        let bc = seed_context(&pool, "pre05").await;
        let raw_schema = format!("bc_{}", bc.name);
        let schema = format!("\"{raw_schema}\"");

        let ct = make_command_type(
            &bc,
            "Transfer",
            "{}",
            vec![mapping("tenant", "tenant", false)],
            Some("tenant"),
        );
        let ev = make_event_type(
            &bc,
            "Incoming",
            "{}",
            vec![mapping("tenant", "tenant", false)],
            Some("tenant"),
        );
        db::upsert_command_type(&pool, &ct).await.unwrap();
        db::upsert_event_type(&pool, &ev).await.unwrap();
        let pre_admin = RoleAccessMapping {
            role: Role {
                identity_subject_key: None,
                id: generate_token_id(),
                external_subject: "t_sub".to_string(),
                name: "Admin".to_string(),
                superadmin: false,
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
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
        let tok = access_control::create_external_event_token(
            &pre_admin,
            &ev,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_external_event_token(&pool, &tok).await.unwrap();
        let pre_cmd_tok = access_control::create_command_token(
            &pre_admin,
            &ct,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_command_token(&pool, &pre_cmd_tok).await.unwrap();

        // Roll schema back to pre-0.5 layout: drop scoping-tag tables, columns,
        // triggers, functions, and the 10 MANAGED_INDEXES.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP TRIGGER IF EXISTS command_proposals_sync_tags ON {schema}.command_proposals;
             DROP TRIGGER IF EXISTS parked_deliveries_sync_tags ON {schema}.parked_deliveries;
             DROP TABLE IF EXISTS {schema}.command_proposal_tags;
             DROP TABLE IF EXISTS {schema}.parked_delivery_tags;
             DROP FUNCTION IF EXISTS {schema}.sync_command_proposal_tags();
             DROP FUNCTION IF EXISTS {schema}.sync_parked_delivery_tags();
             DROP FUNCTION IF EXISTS {schema}.extract_plain_tags(JSONB, TEXT);
             ALTER TABLE {schema}.command_proposals DROP COLUMN IF EXISTS tags;
             ALTER TABLE {schema}.parked_deliveries DROP COLUMN IF EXISTS tags;
             DROP INDEX IF EXISTS {schema}.command_proposals_by_type_status_order;
             DROP INDEX IF EXISTS {schema}.command_proposals_by_type_order;
             DROP INDEX IF EXISTS {schema}.parked_deliveries_by_target_order;
             DROP INDEX IF EXISTS {schema}.parked_deliveries_by_token_order;"
        )))
        .execute(&pool)
        .await
        .unwrap();

        // Seed pre-0.5 proposals and parked deliveries (including absent/null mapped fields & unresolved targets).
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.command_proposals
                 (id, command_type_name, payload, metadata_version, metadata_client_id,
                  metadata_created_at, status, created_at)
             VALUES
                 ('p_acme', 'Transfer', '{{\"tenant\":\"acme\"}}', 1, 'c', now(), 'pending', now()),
                 ('p_null', 'Transfer', '{{\"tenant\":null}}', 1, 'c', now(), 'pending', now()),
                 ('p_absent', 'Transfer', '{{}}', 1, 'c', now(), 'pending', now());
             INSERT INTO {schema}.parked_deliveries
                 (id, source, kind, identifier, access_token_id, target_bounded_context,
                  target_command_type, request_json, error, attempt_count, first_failed_at, last_failed_at)
             VALUES
                 ('d_route', 'route', 'cross_context_route', 'd1', NULL, '{bc}', 'Transfer',
                  '{{\"tenant\":\"acme\"}}'::jsonb, 'err', 1, now(), now()),
                 ('d_null', 'route', 'deadline', 'd2', NULL, '{bc}', 'Transfer',
                  '{{\"tenant\":null}}'::jsonb, 'err', 1, now(), now()),
                 ('d_ext', 'kafka', 'external_event', 'd3', '{tok_id}', NULL, NULL,
                  '{{\"payload\":{{\"tenant\":\"acme\"}}}}'::jsonb, 'err', 1, now(), now()),
                 ('d_cmd_trig', 'rest', 'command_trigger', 'd5', '{cmd_tok_id}', NULL, NULL,
                  '{{\"payload\":{{\"tenant\":\"acme\"}}}}'::jsonb, 'err', 1, now(), now()),
                 ('d_missing', 'route', 'cross_context_route', 'd4', NULL, '{bc}', 'DeletedCmd',
                  '{{\"tenant\":\"acme\"}}'::jsonb, 'err', 1, now(), now());",
            bc = bc.name,
            tok_id = tok.id,
            cmd_tok_id = pre_cmd_tok.id,
        )))
        .execute(&pool)
        .await
        .unwrap();

        // Preflight inspect (both estimated and exact_counts(true)) reports both Rewrites.
        let est = skilj::preflight::inspect(&pool, &skilj::preflight::InspectOptions::new())
            .await
            .unwrap();
        let exact = skilj::preflight::inspect(
            &pool,
            &skilj::preflight::InspectOptions::new().exact_counts(true),
        )
        .await
        .unwrap();
        for (rep, is_exact, exp_cp, exp_pd) in [(&est, false, None, None), (&exact, true, Some(3), Some(5))] {
            let bc_rep = rep
                .bounded_contexts
                .iter()
                .find(|r| r.name == bc.name)
                .expect("bc in preflight report");
            let cp_rw = bc_rep
                .rewrites
                .iter()
                .find(|r| r.name == "command_proposal_scoping_tags")
                .expect("command_proposal_scoping_tags rewrite");
            let pd_rw = bc_rep
                .rewrites
                .iter()
                .find(|r| r.name == "parked_delivery_scoping_tags")
                .expect("parked_delivery_scoping_tags rewrite");
            assert_eq!(cp_rw.lock, "SHARE ROW EXCLUSIVE");
            assert_eq!(pd_rw.lock, "SHARE ROW EXCLUSIVE");
            assert_eq!(cp_rw.rows.exact, is_exact);
            assert_eq!(pd_rw.rows.exact, is_exact);
            if let Some(exp) = exp_cp {
                assert_eq!(cp_rw.rows.value, Some(exp));
            }
            if let Some(exp) = exp_pd {
                assert_eq!(pd_rw.rows.value, Some(exp));
            }
        }

        // Upgrade via skilj::preflight::migrate (or ensure_bounded_context_current + build_concurrent_indexes).
        db::ensure_bounded_context_current(&pool, &bc).await.unwrap();
        let outcome = db::build_concurrent_indexes(&pool, &bc.name).await.unwrap();
        assert_ne!(outcome, ConcurrentIndexOutcome::Skipped);
        assert_eq!(outcome, ConcurrentIndexOutcome::Changed);

        // Verify all 10 new MANAGED_INDEXES are Valid!
        let new_index_names = [
            "command_proposals_by_type_status_order",
            "command_proposals_by_type_order",
            "command_proposal_tags_by_type_status_order",
            "command_proposal_tags_by_type_order",
            "command_proposal_tags_by_proposal",
            "parked_deliveries_by_target_order",
            "parked_deliveries_by_token_order",
            "parked_delivery_tags_by_target_order",
            "parked_delivery_tags_by_token_order",
            "parked_delivery_tags_by_delivery",
        ];
        let states: Vec<(String, bool, bool)> = sqlx::query_as(
            "SELECT c.relname::text, i.indisvalid, i.indisready
               FROM pg_index i
               JOIN pg_class c ON c.oid = i.indexrelid
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = $1 AND c.relname = ANY($2)",
        )
        .bind(&raw_schema)
        .bind(&new_index_names[..])
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(states.len(), 10, "expected all 10 scoping-tag indexes, got {states:?}");
        assert!(states.iter().all(|(_, valid, ready)| *valid && *ready), "{states:?}");

        // Re-inspect reports zero scoping-tag Rewrites!
        let after = skilj::preflight::inspect(&pool, &skilj::preflight::InspectOptions::new())
            .await
            .unwrap();
        let after_bc = after.bounded_contexts.iter().find(|r| r.name == bc.name).unwrap();
        assert!(after_bc.rewrites.iter().all(|r| !r.name.contains("scoping_tags")), "{after}");

        // Backfilled queries see ONLY matching non-null resolvable rows!
        let cp_acme = db::list_command_proposals(&pool, &bc.name, None, None, Some("acme"), test_now())
            .await
            .unwrap();
        assert_eq!(
            cp_acme.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
            ["p_acme"]
        );
        let pd_acme = db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("acme"), None, 50)
            .await
            .unwrap();
        let pd_ids: HashSet<_> = pd_acme.iter().map(|d| d.id.as_str()).collect();
        assert_eq!(pd_ids, HashSet::from(["d_route", "d_ext", "d_cmd_trig"]));
    });
}

#[test]
fn disjoint_owner_keys_fail_closed_parking_live_reregistration_conflicts_and_concurrency() {
    runtime().block_on(async {
        let Some((_url, pool)) = connect_test_db().await else {
            return;
        };
        let _guard = DB_LOCK.lock().await;
        let bc = seed_context(&pool, "rules").await;
        let schema = format!("\"bc_{}\"", bc.name);

        // (i) Disjoint owner keys with overlapping tag values (`tenant = acme` + `dept = finance`).
        let ct_dept = make_command_type(
            &bc,
            "DeptCmd",
            "{}",
            vec![
                mapping("dept", "dept", false),
                mapping("tenant", "tenant", false),
            ],
            Some("dept"),
        );
        let mut ct_tenant = make_command_type(
            &bc,
            "TenantCmd",
            "{}",
            vec![
                mapping("dept", "dept", false),
                mapping("tenant", "tenant", false),
            ],
            Some("tenant"),
        );
        let ct_untenanted = make_command_type(
            &bc,
            "OpenCmd",
            "{}",
            vec![mapping("tenant", "tenant", false)],
            None,
        );
        let ev_payloadless = make_event_type(
            &bc,
            "ExtOpen",
            "{}",
            vec![mapping("tenant", "tenant", false)],
            None,
        );
        for ct in [&ct_dept, &ct_tenant, &ct_untenanted] {
            db::upsert_command_type(&pool, ct).await.unwrap();
        }
        db::upsert_event_type(&pool, &ev_payloadless).await.unwrap();

        let acme_admin = RoleAccessMapping {
            role: Role {
                identity_subject_key: None,
                id: generate_token_id(),
                external_subject: unique_name("acme_admin"),
                name: "Admin".to_string(),
                superadmin: false,
                status: RoleStatus::Active,
                created_at: test_now(),
                revoked_at: None,
            },
            bounded_context: bc.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: Some("acme".to_string()),
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role(&pool, &acme_admin.role).await.unwrap();
        db::insert_role_access_mapping(&pool, &acme_admin)
            .await
            .unwrap();

        let ext_tok = access_control::create_external_event_token(
            &acme_admin,
            &ev_payloadless,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_external_event_token(&pool, &ext_tok)
            .await
            .unwrap();
        let open_cmd_tok = access_control::create_command_token(
            &acme_admin,
            &ct_untenanted,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_command_token(&pool, &open_cmd_tok)
            .await
            .unwrap();
        let tenant_cmd_tok = access_control::create_command_token(
            &acme_admin,
            &ct_tenant,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_command_token(&pool, &tenant_cmd_tok)
            .await
            .unwrap();

        let prop_payload = r#"{"dept":"finance","tenant":"acme"}"#;
        let auth = |ct: &CommandType| CommandAuthorised {
            command_type: ct.clone(),
            payload: prop_payload.to_string(),
            client_id: "c1".to_string(),
            correlation_id: None,
            causation_id: None,
        };
        let p_dept = db::propose_command(
            &pool,
            &ct_dept,
            &auth(&ct_dept),
            &CommandApprovalPolicy::new(None, None),
            None,
            None,
            Default::default(),
            test_now(),
        )
        .await
        .unwrap();
        let p_tenant = db::propose_command(
            &pool,
            &ct_tenant,
            &auth(&ct_tenant),
            &CommandApprovalPolicy::new(None, None),
            None,
            None,
            Default::default(),
            test_now(),
        )
        .await
        .unwrap();
        let p_open = db::propose_command(
            &pool,
            &ct_untenanted,
            &auth(&ct_untenanted),
            &CommandApprovalPolicy::new(None, None),
            None,
            None,
            Default::default(),
            test_now(),
        )
        .await
        .unwrap();

        let seen_props: HashSet<_> =
            db::list_command_proposals(&pool, &bc.name, None, None, Some("acme"), test_now())
                .await
                .unwrap()
                .into_iter()
                .map(|p| p.id)
                .collect();
        assert_eq!(
            seen_props,
            HashSet::from([p_tenant.id.clone(), p_open.id.clone()])
        );
        assert!(!seen_props.contains(&p_dept.id));

        // Park routes for all three + (ii) fail-closed unresolvable & payloadless deliveries:
        let payload_json = json!({ "dept": "finance", "tenant": "acme" });
        let pd_dept = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "r",
            ParkedDeliveryKind::CrossContextRoute,
            "k_dept",
            None,
            Some(&bc.name),
            Some("DeptCmd"),
            &payload_json,
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_tenant = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "r",
            ParkedDeliveryKind::Deadline,
            "k_ten",
            None,
            Some(&bc.name),
            Some("TenantCmd"),
            &payload_json,
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_open = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "r",
            ParkedDeliveryKind::CrossContextRoute,
            "k_open",
            None,
            Some(&bc.name),
            Some("OpenCmd"),
            &payload_json,
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_missing_cmd = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "r",
            ParkedDeliveryKind::CrossContextRoute,
            "k_absent",
            None,
            Some(&bc.name),
            Some("DoesNotExist"),
            &payload_json,
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_foreign = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "r",
            ParkedDeliveryKind::Deadline,
            "k_foreign",
            None,
            Some("other_bc"),
            Some("TenantCmd"),
            &payload_json,
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_no_payload = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "kafka",
            ParkedDeliveryKind::ExternalEvent,
            "k_nopayload",
            Some(&ext_tok.id),
            None,
            None,
            &json!({"meta": 1}),
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        // Also park CommandTrigger rows (un-tenanted OpenCmd, tenanted TenantCmd match & mismatch,
        // missing command token, and payloadless CommandTrigger -> exercises CODE-1 and CODE-3)!
        let pd_cmd_trig_open = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "rest",
            ParkedDeliveryKind::CommandTrigger,
            "k_ct_open",
            Some(&open_cmd_tok.id),
            None,
            None,
            &json!({ "payload": { "tenant": "other" } }),
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_cmd_trig_tenant = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "rest",
            ParkedDeliveryKind::CommandTrigger,
            "k_ct_acme",
            Some(&tenant_cmd_tok.id),
            None,
            None,
            &json!({ "payload": payload_json }),
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_cmd_trig_globex = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "rest",
            ParkedDeliveryKind::CommandTrigger,
            "k_ct_globex",
            Some(&tenant_cmd_tok.id),
            None,
            None,
            &json!({ "payload": { "dept": "finance", "tenant": "globex" } }),
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_cmd_trig_missing_tok = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "rest",
            ParkedDeliveryKind::CommandTrigger,
            "k_ct_missing",
            Some("missing_cmd_tok"),
            None,
            None,
            &json!({ "payload": payload_json }),
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        let pd_cmd_trig_no_payload = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "rest",
            ParkedDeliveryKind::CommandTrigger,
            "k_ct_nopayload",
            Some(&tenant_cmd_tok.id),
            None,
            None,
            &json!({ "meta": 1 }),
            "e",
            1,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();

        let seen_pd: HashSet<_> =
            db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("acme"), None, 50)
                .await
                .unwrap()
                .into_iter()
                .map(|d| d.id)
                .collect();
        assert_eq!(
            seen_pd,
            HashSet::from([
                pd_tenant.id.clone(),
                pd_open.id.clone(),
                pd_cmd_trig_open.id.clone(),
                pd_cmd_trig_tenant.id.clone(),
            ])
        );
        assert!(
            db::parked_delivery_in_scope(&pool, &bc.name, &pd_cmd_trig_open, &acme_admin)
                .await
                .unwrap()
        );
        assert!(
            db::parked_delivery_in_scope(&pool, &bc.name, &pd_cmd_trig_tenant, &acme_admin)
                .await
                .unwrap()
        );
        for blocked in [
            &pd_dept,
            &pd_missing_cmd,
            &pd_foreign,
            &pd_no_payload,
            &pd_cmd_trig_globex,
            &pd_cmd_trig_missing_tok,
            &pd_cmd_trig_no_payload,
        ] {
            assert!(
                !db::parked_delivery_in_scope(&pool, &bc.name, blocked, &acme_admin)
                    .await
                    .unwrap(),
                "expected blocked delivery {:?} to be out of scope",
                blocked.id
            );
        }

        // Differential visibility check (`CODE-4`): in-memory semver helpers
        // (`proposal_owner_scope_satisfied` and `parked_delivery_visible_to`)
        // agree 1:1 with authoritative SQL listing/acting verdicts across all rows!
        for (proposal, ct_for_prop) in [
            (&p_dept, &ct_dept),
            (&p_tenant, &ct_tenant),
            (&p_open, &ct_untenanted),
        ] {
            assert_eq!(
                skilj_core::approvals::proposal_owner_scope_satisfied(
                    ct_for_prop,
                    proposal,
                    acme_admin.scope.as_deref(),
                ),
                seen_props.contains(&proposal.id),
                "proposal_owner_scope_satisfied diverged from SQL on {}",
                proposal.id
            );
        }
        for delivery in [
            &pd_dept,
            &pd_tenant,
            &pd_open,
            &pd_missing_cmd,
            &pd_foreign,
            &pd_no_payload,
            &pd_cmd_trig_open,
            &pd_cmd_trig_tenant,
            &pd_cmd_trig_globex,
            &pd_cmd_trig_missing_tok,
            &pd_cmd_trig_no_payload,
        ] {
            let rules = db::parked_delivery_payload_rules(&pool, delivery)
                .await
                .unwrap();
            let in_memory = db::parked_delivery_visible_to(delivery, rules.as_ref(), &acme_admin);
            let sql_act = db::parked_delivery_in_scope(&pool, &bc.name, delivery, &acme_admin)
                .await
                .unwrap();
            assert_eq!(
                in_memory,
                seen_pd.contains(&delivery.id),
                "parked_delivery_visible_to diverged from list SQL on {}",
                delivery.id
            );
            assert_eq!(
                in_memory, sql_act,
                "parked_delivery_visible_to diverged from in_scope SQL on {}",
                delivery.id
            );
        }

        // (iii) Live owner_tag_key re-registration in all directions with UNCHANGED tag_mappings:
        ct_tenant.owner_tag_key = None; // Some("tenant") -> None
        db::upsert_command_type(&pool, &ct_tenant).await.unwrap();
        assert!(db::list_command_proposals(
            &pool,
            &bc.name,
            None,
            None,
            Some("globex"),
            test_now()
        )
        .await
        .unwrap()
        .iter()
        .any(|p| p.id == p_tenant.id));
        assert!(
            db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("globex"), None, 50)
                .await
                .unwrap()
                .iter()
                .any(|d| d.id == pd_tenant.id)
        );
        assert!(db::parked_delivery_in_scope(
            &pool,
            &bc.name,
            &pd_tenant,
            &RoleAccessMapping {
                scope: Some("globex".to_string()),
                ..acme_admin.clone()
            }
        )
        .await
        .unwrap());

        ct_tenant.owner_tag_key = Some("dept".to_string()); // None -> Some("dept")
        db::upsert_command_type(&pool, &ct_tenant).await.unwrap();
        assert!(
            !db::list_command_proposals(&pool, &bc.name, None, None, Some("acme"), test_now())
                .await
                .unwrap()
                .iter()
                .any(|p| p.id == p_tenant.id)
        );
        assert!(db::list_command_proposals(
            &pool,
            &bc.name,
            None,
            None,
            Some("finance"),
            test_now()
        )
        .await
        .unwrap()
        .iter()
        .any(|p| p.id == p_tenant.id));
        assert!(
            db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("finance"), None, 50)
                .await
                .unwrap()
                .iter()
                .any(|d| d.id == pd_tenant.id)
        );
        // Also verify `CommandTrigger` rows re-derive under live `upsert_command_type` (`CODE-1`)!
        assert!(
            db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("finance"), None, 50)
                .await
                .unwrap()
                .iter()
                .any(|d| d.id == pd_cmd_trig_tenant.id)
        );
        assert!(db::parked_delivery_in_scope(
            &pool,
            &bc.name,
            &pd_cmd_trig_tenant,
            &RoleAccessMapping {
                scope: Some("finance".to_string()),
                ..acme_admin.clone()
            }
        )
        .await
        .unwrap());

        ct_tenant.owner_tag_key = Some("unpopulated".to_string()); // Some("dept") -> unpopulated key fails closed
        db::upsert_command_type(&pool, &ct_tenant).await.unwrap();
        assert!(!db::list_command_proposals(
            &pool,
            &bc.name,
            None,
            None,
            Some("finance"),
            test_now()
        )
        .await
        .unwrap()
        .iter()
        .any(|p| p.id == p_tenant.id));
        assert!(
            !db::parked_delivery_in_scope(&pool, &bc.name, &pd_tenant, &acme_admin)
                .await
                .unwrap()
        );

        // Restore tenant owner_tag_key for next checks.
        ct_tenant.owner_tag_key = Some("tenant".to_string());
        db::upsert_command_type(&pool, &ct_tenant).await.unwrap();

        // (iv) Live tag_mappings change prunes stale child rows!
        ct_tenant.tag_mappings = vec![mapping("tenant", "dept", false)];
        db::upsert_command_type(&pool, &ct_tenant).await.unwrap();
        let stale_cp_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {schema}.command_proposal_tags \
             WHERE proposal_id = $1 AND tag_key = 'tenant' AND tag_value = 'acme'"
        )))
        .bind(&p_tenant.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stale_cp_count, 0, "stale child tag rows must be pruned");
        let stale_pd_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {schema}.parked_delivery_tags \
             WHERE delivery_id = $1 AND tag_key = 'tenant' AND tag_value = 'acme'"
        )))
        .bind(&pd_tenant.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            stale_pd_count, 0,
            "stale parked child tag rows must be pruned"
        );
        let stale_pd_cmd_trig_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {schema}.parked_delivery_tags \
             WHERE delivery_id = $1 AND tag_key = 'tenant' AND tag_value = 'acme'"
        )))
        .bind(&pd_cmd_trig_tenant.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            stale_pd_cmd_trig_count, 0,
            "stale CommandTrigger parked child tag rows must be pruned"
        );
        assert!(
            db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("finance"), None, 50)
                .await
                .unwrap()
                .iter()
                .any(|d| d.id == pd_cmd_trig_tenant.id)
        );
        assert!(db::list_command_proposals(
            &pool,
            &bc.name,
            None,
            None,
            Some("finance"),
            test_now()
        )
        .await
        .unwrap()
        .iter()
        .any(|p| p.id == p_tenant.id));

        // Restore original mapping.
        ct_tenant.tag_mappings = vec![
            mapping("dept", "dept", false),
            mapping("tenant", "tenant", false),
        ];
        db::upsert_command_type(&pool, &ct_tenant).await.unwrap();

        // (v) Same-key parked conflict updating target_command_type even when tags stay identical:
        let conflict_updated = db::insert_parked_delivery(
            &pool,
            &bc.name,
            "r",
            ParkedDeliveryKind::CrossContextRoute,
            "k_dept", // same occurrence key as pd_dept!
            None,
            Some(&bc.name),
            Some("TenantCmd"), // switched from DeptCmd to TenantCmd, same payload {"dept":"finance","tenant":"acme"}!
            &payload_json,
            "err2",
            2,
            test_now(),
            test_now(),
        )
        .await
        .unwrap();
        assert_eq!(conflict_updated.id, pd_dept.id);
        assert!(
            db::list_parked_deliveries_page_scoped(&pool, &bc.name, Some("acme"), None, 50)
                .await
                .unwrap()
                .iter()
                .any(|d| d.id == pd_dept.id)
        );
        assert!(!db::list_parked_deliveries_page_scoped(
            &pool,
            &bc.name,
            Some("finance"),
            None,
            50
        )
        .await
        .unwrap()
        .iter()
        .any(|d| d.id == pd_dept.id));

        // (vi) Concurrent upsert_command_type/upsert_event_type vs write_proposal/insert_parked_delivery:
        let ev_conc = make_event_type(
            &bc,
            "ExtConc",
            "{}",
            vec![mapping("tenant", "tenant", false)],
            Some("tenant"),
        );
        db::upsert_event_type(&pool, &ev_conc).await.unwrap();
        let ext_conc_tok = access_control::create_external_event_token(
            &acme_admin,
            &ev_conc,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_external_event_token(&pool, &ext_conc_tok)
            .await
            .unwrap();

        let mut handles = Vec::new();
        for i in 0..10 {
            let p_pool = pool.clone();
            let ct_clone = ct_tenant.clone();
            let ev_clone = ev_conc.clone();
            let field_choice = if i % 2 == 0 { "tenant" } else { "dept" };
            handles.push(tokio::spawn(async move {
                let mut updated = ct_clone;
                updated.tag_mappings = vec![mapping("tenant", field_choice, false)];
                db::upsert_command_type(&p_pool, &updated).await.unwrap();
                let mut ev_updated = ev_clone;
                ev_updated.tag_mappings = vec![mapping("tenant", field_choice, false)];
                db::upsert_event_type(&p_pool, &ev_updated).await.unwrap();
            }));
            let w_pool = pool.clone();
            let ct_write = ct_tenant.clone();
            let bc_name = bc.name.clone();
            let tok_id = ext_conc_tok.id.clone();
            handles.push(tokio::spawn(async move {
                let _ = db::propose_command(
                    &w_pool,
                    &ct_write,
                    &CommandAuthorised {
                        command_type: ct_write.clone(),
                        payload: prop_payload.to_string(),
                        client_id: format!("conc_{i}"),
                        correlation_id: None,
                        causation_id: None,
                    },
                    &CommandApprovalPolicy::new(None, None),
                    None,
                    None,
                    Default::default(),
                    test_now(),
                )
                .await
                .unwrap();
                db::insert_parked_delivery(
                    &w_pool,
                    &bc_name,
                    "conc",
                    ParkedDeliveryKind::CrossContextRoute,
                    &format!("conc_k_{i}"),
                    None,
                    Some(&bc_name),
                    Some("TenantCmd"),
                    &json!({ "dept": "finance", "tenant": "acme" }),
                    "err",
                    1,
                    test_now(),
                    test_now(),
                )
                .await
                .unwrap();
                db::insert_parked_delivery(
                    &w_pool,
                    &bc_name,
                    "conc",
                    ParkedDeliveryKind::ExternalEvent,
                    &format!("conc_ev_{i}"),
                    Some(&tok_id),
                    None,
                    None,
                    &json!({ "payload": { "dept": "finance", "tenant": "acme" } }),
                    "err",
                    1,
                    test_now(),
                    test_now(),
                )
                .await
                .unwrap();
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        // After all concurrent upserts & writes settle, every in-schema TenantCmd and ExtConc row
        // must have tags matching the committed final mappings! (Foreign `pd_foreign` stays empty.)
        let final_ct = db::get_command_type(&pool, &bc.name, "TenantCmd")
            .await
            .unwrap()
            .unwrap();
        let expected_final_tags =
            skilj_core::event_store::derive_plain_tags(&final_ct.tag_mappings, prop_payload);
        let cp_tags: Vec<sqlx::types::Json<Vec<Tag>>> =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT tags FROM {schema}.command_proposals WHERE command_type_name = 'TenantCmd'"
            )))
            .fetch_all(&pool)
            .await
            .unwrap();
        assert!(
            cp_tags.iter().all(|t| t.0 == expected_final_tags),
            "final ct={:?}, cp_tags={cp_tags:?}",
            final_ct.tag_mappings
        );
        let pd_tags: Vec<sqlx::types::Json<Vec<Tag>>> =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT tags FROM {schema}.parked_deliveries \
             WHERE target_command_type = 'TenantCmd' AND target_bounded_context = $1"
            )))
            .bind(&bc.name)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert!(
            pd_tags.iter().all(|t| t.0 == expected_final_tags),
            "final ct={:?}, pd_tags={pd_tags:?}",
            final_ct.tag_mappings
        );
        let foreign_tags: sqlx::types::Json<Vec<Tag>> = sqlx::query_scalar(sqlx::AssertSqlSafe(
            format!("SELECT tags FROM {schema}.parked_deliveries WHERE id = $1"),
        ))
        .bind(&pd_foreign.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            foreign_tags.0.is_empty(),
            "foreign row must remain empty: {foreign_tags:?}"
        );
        let final_ev = db::get_event_type(&pool, &bc.name, "ExtConc")
            .await
            .unwrap()
            .unwrap();
        let expected_ev_tags =
            skilj_core::event_store::derive_plain_tags(&final_ev.tag_mappings, prop_payload);
        let pd_ev_tags: Vec<sqlx::types::Json<Vec<Tag>>> = sqlx::query_scalar(sqlx::AssertSqlSafe(
            format!("SELECT tags FROM {schema}.parked_deliveries WHERE access_token_id = $1"),
        ))
        .bind(&ext_conc_tok.id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(pd_ev_tags.len(), 10);
        assert!(
            pd_ev_tags.iter().all(|t| t.0 == expected_ev_tags),
            "final ev={:?}, pd_ev_tags={pd_ev_tags:?}",
            final_ev.tag_mappings
        );
    });
}
