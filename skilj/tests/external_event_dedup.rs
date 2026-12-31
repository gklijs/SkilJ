//! End-to-end tests for `POST /v1/events/external`'s own `dedupe` field
//! ([docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event), specs/skilj.allium's own `rule
//! CreateExternalEvent`) - a real HTTP request, through
//! `Skilj::rest_router()`, into `db::create_and_insert_external_event`,
//! and back out through the real response body. `skilj-core/tests/external_event_dedup.rs`
//! already covers the mechanism itself against `db::create_and_insert_external_event`
//! directly; this file is the wire-level counterpart, proving the
//! `dedupe: { partitionKey, sequence }` JSON shape and the
//! `sequence`/`redelivered` response fields actually work over the real
//! REST surface, the same "layer in isolation, then the real wire" split
//! `skilj/tests/command_trigger.rs` already uses for `CommandTrigger`.
//! Same `DATABASE_URL`-then-embedded-Postgres-then-skip harness as that
//! file - see its own doc comment for the details, not repeated a third
//! time here.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use jiff::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use skilj::{EventType, Skilj};
use skilj_core::access_control::{self, AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{BoundedContext, BoundedContextStatus};
use skilj_core::shared::{generate_token_id, generate_token_secret};
use tower::ServiceExt;

// --- fixtures ---

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct OrderPlacedPayload {
    order_id: String,
}

struct OrderPlaced;

impl EventType for OrderPlaced {
    type Payload = OrderPlacedPayload;
    const NAME: &'static str = "OrderPlaced";
    fn external_creation_allowed() -> bool {
        true
    }
}

// --- provisioning: DATABASE_URL, else embedded Postgres, else skip ---

struct TestDb {
    database_url: String,
    pool: Pool,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for external_event_dedup tests")
    })
}

async fn test_db() -> Option<(String, Pool)> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| (db.database_url.clone(), db.pool.clone()))
}

async fn connect_and_migrate(database_url: &str, label: &str) -> Option<Pool> {
    let pool =
        match db::connect_with(database_url, db::PgPoolOptions::new().max_connections(4)).await {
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
    let database_url =
        skilj_test_support::database_url("skilj_external_event_dedup_rest_test").await?;

    let pool = connect_and_migrate(&database_url, "the test database").await?;
    Some(TestDb { database_url, pool })
}

fn unique_name(prefix: &str) -> String {
    format!("{prefix}_{}", generate_token_id())
}

fn test_now() -> jiff::Timestamp {
    Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

async fn setup() -> (Skilj, String, Pool, String) {
    let (database_url, pool) = test_db()
        .await
        .expect("test_db() must be Some - caller already checked");

    let external_subject = unique_name("subject");
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: external_subject.clone(),
        name: "Reconciliation Role".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(&pool, &role).await.unwrap();

    let bc_name = unique_name("orders");
    let bc = BoundedContext {
        name: bc_name.clone(),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(&pool, &bc).await.unwrap();

    let mapping = RoleAccessMapping {
        role: role.clone(),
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
    db::insert_role_access_mapping(&pool, &mapping)
        .await
        .unwrap();

    let (skilj, report) = Skilj::builder(database_url)
        .pool_options(db::PgPoolOptions::new().max_connections(3))
        .bounded_context(bc_name.clone())
        .event_type::<OrderPlaced>()
        .reconciliation_role(external_subject)
        .build()
        .await
        .unwrap();
    assert_eq!(report.skipped_no_access, Vec::<String>::new());

    let event_type = db::get_event_type(&pool, &bc_name, "OrderPlaced")
        .await
        .unwrap()
        .unwrap();
    let token = access_control::create_external_event_token(
        &mapping,
        &event_type,
        generate_token_id(),
        generate_token_secret(),
        None,
        test_now(),
    )
    .unwrap();
    db::insert_external_event_token(&pool, &token)
        .await
        .unwrap();

    let credential = format!("{}.{}", token.id, token.secret);
    (skilj, credential, pool, bc_name)
}

async fn submit(
    router: &axum::Router,
    credential: &str,
    order_id: &str,
    dedupe: Option<(&str, i64)>,
) -> (StatusCode, serde_json::Value) {
    let body = match dedupe {
        Some((partition_key, sequence)) => serde_json::json!({
            "payload": { "order_id": order_id },
            "sourceContent": "kafka",
            "dedupe": { "partitionKey": partition_key, "sequence": sequence },
        }),
        None => serde_json::json!({
            "payload": { "order_id": order_id },
            "sourceContent": "kafka",
        }),
    };
    let request = Request::builder()
        .method("POST")
        .uri("/v1/events/external")
        .header("authorization", format!("Bearer {credential}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

/// [docs/architecture.md §39](../../docs/architecture.md#external-message-dedup-create-external-event): omitting `dedupe` entirely creates an event
/// every time, unchanged from before this feature existed -
/// `response.sequence` present, `response.redelivered` false.
#[test]
fn omitting_dedupe_creates_an_event_and_reports_no_redelivery() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let (skilj, credential, ..) = setup().await;
        let router = skilj.rest_router();

        let (status, body) = submit(&router, &credential, "A", None).await;
        assert_eq!(status, StatusCode::CREATED);
        assert!(body["sequence"].is_i64());
        assert_eq!(body["redelivered"], false);
        drop(router);
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

/// The central case, over the real wire: a redelivered message (the
/// exact same `dedupe.partitionKey`/`dedupe.sequence` pair as an earlier,
/// already-created submission) still returns 201 - it's accepted, not an
/// error - but `sequence` is `null` and `redelivered` is `true`, and no
/// second event exists.
#[test]
fn a_redelivered_message_is_accepted_but_creates_nothing() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let (skilj, credential, pool, bc_name) = setup().await;
        let router = skilj.rest_router();

        let (first_status, first_body) =
            submit(&router, &credential, "A", Some(("orders-topic:0", 10))).await;
        assert_eq!(first_status, StatusCode::CREATED);
        assert!(first_body["sequence"].is_i64());
        assert_eq!(first_body["redelivered"], false);

        let (redelivered_status, redelivered_body) =
            submit(&router, &credential, "A", Some(("orders-topic:0", 10))).await;
        assert_eq!(
            redelivered_status,
            StatusCode::CREATED,
            "a redelivery is accepted, not an error"
        );
        assert!(redelivered_body["sequence"].is_null());
        assert_eq!(redelivered_body["redelivered"], true);

        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        assert_eq!(
            events.len(),
            1,
            "the redelivery must not have created a second event"
        );
        drop(router);
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

/// `POST /v1/events/external/batch` with `events`, answered as JSON.
async fn submit_batch(
    router: &axum::Router,
    credential: &str,
    events: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let request = Request::builder()
        .method("POST")
        .uri("/v1/events/external/batch")
        .header("authorization", format!("Bearer {credential}"))
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({ "events": events }).to_string(),
        ))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// docs/architecture.md §227: a batch creates its events in the order
/// given, each answered as a single request would be. A message repeated
/// within the batch - by its cursor or by its key - is a redelivery, as
/// it would be sent twice; a payload off the schema is refused on its own
/// with a single request's status, and the events after it are created.
#[test]
fn an_external_event_batch_answers_each_event_in_order() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let (skilj, credential, pool, bc_name) = setup().await;
        let router = skilj.rest_router();

        let event = |order: &str| {
            serde_json::json!({ "payload": { "order_id": order }, "sourceContent": "kafka" })
        };
        let with_cursor = |order: &str, sequence: i64| {
            serde_json::json!({
                "payload": { "order_id": order },
                "sourceContent": "kafka",
                "dedupe": { "partitionKey": "orders-topic:0", "sequence": sequence },
            })
        };
        let with_key = |order: &str, key: &str| {
            serde_json::json!({
                "payload": { "order_id": order },
                "sourceContent": "nats",
                "idempotencyKey": key,
            })
        };
        let (status, json) = submit_batch(
            &router,
            &credential,
            serde_json::json!([
                with_cursor("A", 1),
                with_cursor("A", 1),
                serde_json::json!({ "payload": { "order_id": 7 }, "sourceContent": "kafka" }),
                with_key("B", "stream:5"),
                with_key("B", "stream:5"),
                event("C"),
            ]),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let outcomes = json["outcomes"].as_array().unwrap();
        assert_eq!(outcomes.len(), 6, "{json}");
        assert_eq!(outcomes[0]["redelivered"], false);
        assert_eq!(outcomes[1]["redelivered"], true);
        assert!(outcomes[1]["sequence"].is_null());
        assert_eq!(outcomes[2]["error"]["status"], 400, "{json}");
        assert_eq!(outcomes[3]["redelivered"], false);
        assert_eq!(outcomes[4]["redelivered"], true);
        assert_eq!(outcomes[4]["sequence"], outcomes[3]["sequence"]);
        assert_eq!(outcomes[5]["redelivered"], false);

        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        let orders: Vec<String> = events
            .iter()
            .map(|e| {
                serde_json::from_str::<serde_json::Value>(&e.payload).unwrap()["order_id"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(orders, vec!["A", "B", "C"]);
        // Gapless: the refused event took no sequence number.
        let sequences: Vec<i64> = events.iter().map(|e| e.sequence).collect();
        assert_eq!(sequences, vec![sequences[0], sequences[0] + 1, sequences[0] + 2]);
        assert_eq!(outcomes[0]["sequence"], sequences[0]);
        assert_eq!(outcomes[5]["sequence"], sequences[2]);

        // The cursor recorded by the batch dedupes a later single request.
        let (status, body) = submit(&router, &credential, "A", Some(("orders-topic:0", 1))).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(body["redelivered"], true);
        drop(router);
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

/// Over `max_items_per_batch` (100 by default) the batch is refused whole;
/// an empty one is answered with no outcomes.
#[test]
fn an_external_event_batch_over_the_limit_is_refused_whole() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let (skilj, credential, pool, bc_name) = setup().await;
        let router = skilj.rest_router();

        let events: Vec<_> = (0..101)
            .map(|i| {
                serde_json::json!({ "payload": { "order_id": format!("o-{i}") }, "sourceContent": "kafka" })
            })
            .collect();
        let (status, json) = submit_batch(&router, &credential, serde_json::json!(events)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(json["code"], "batch_too_large");

        let (status, json) = submit_batch(&router, &credential, serde_json::json!([])).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["outcomes"], serde_json::json!([]));

        assert!(db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap()
            .is_empty());
        drop(router);
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

/// docs/architecture.md §227: with `stopAtFirstFailure`, nothing after a
/// failed event is recorded, so the partition's watermark stays below the
/// events answered `not_processed`, and sending them again creates them.
#[test]
fn an_external_event_batch_can_stop_at_its_first_failure() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let (skilj, credential, pool, bc_name) = setup().await;
        let router = skilj.rest_router();
        let with_cursor = |order: serde_json::Value, sequence: i64| {
            serde_json::json!({
                "payload": { "order_id": order },
                "sourceContent": "kafka",
                "dedupe": { "partitionKey": "orders-topic:0", "sequence": sequence },
            })
        };

        let request = |events: serde_json::Value| {
            Request::builder()
                .method("POST")
                .uri("/v1/events/external/batch")
                .header("authorization", format!("Bearer {credential}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({ "stopAtFirstFailure": true, "events": events }).to_string(),
                ))
                .unwrap()
        };
        let response = router
            .clone()
            .oneshot(request(serde_json::json!([
                with_cursor(serde_json::json!("A"), 1),
                with_cursor(serde_json::json!(7), 2),
                with_cursor(serde_json::json!("C"), 3),
            ])))
            .await
            .unwrap();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let outcomes = json["outcomes"].as_array().unwrap();
        assert_eq!(outcomes[0]["redelivered"], false, "{json}");
        assert_eq!(outcomes[1]["error"]["status"], 400, "{json}");
        assert_eq!(outcomes[2]["error"]["code"], "not_processed", "{json}");

        // C again, on its own: below the watermark it would be dropped.
        let (status, body) = submit(&router, &credential, "C", Some(("orders-topic:0", 3))).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(body["redelivered"], false, "{body}");
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            2
        );
        drop(router);
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

/// docs/architecture.md §227: the bridges' batch client against the real
/// route - a redelivery is done, the first refused event stops the count,
/// and the partition's watermark stays below the events after it.
#[test]
fn the_bridges_batch_client_counts_what_the_external_route_got_done() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let (skilj, credential, pool, bc_name) = setup().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let router = skilj.rest_router();
        let serve_handle =
            tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let mapping = skilj_bridge::InboundMapping {
            blobs: None,
            credential,
            action: skilj_bridge::InboundAction::Record {
                event_type: "OrderPlaced".to_string(),
            },
        };
        let with_cursor = |order: serde_json::Value, sequence: i64| {
            serde_json::json!({
                "payload": { "order_id": order },
                "sourceContent": "kafka",
                "dedupe": { "partitionKey": "orders-topic:0", "sequence": sequence },
            })
        };
        let bodies = [
            with_cursor(serde_json::json!("A"), 1),
            with_cursor(serde_json::json!("A"), 1),
            with_cursor(serde_json::json!(7), 2),
            with_cursor(serde_json::json!("C"), 3),
        ];
        let items: Vec<_> = bodies
            .iter()
            .map(|body| skilj_bridge::InboundItem {
                body,
                idempotency_key: None,
            })
            .collect();
        let batcher = skilj_bridge::InboundBatcher::new(skilj_bridge::InboundBatching::default());
        let done = skilj_bridge::post_inbound_batch(
            &reqwest::Client::new(),
            &url,
            &mapping,
            &batcher,
            &items,
        )
        .await;
        assert_eq!(done, 2);
        assert_eq!(
            db::list_events_for_bounded_context(&pool, &bc_name)
                .await
                .unwrap()
                .len(),
            1
        );
        serve_handle.abort();
        let _ = serve_handle.await;
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

// --- skilj-274: optimistic set-write path for external event batches ---

struct ExternalEmail;

impl skilj::BlindTag for ExternalEmail {
    const TAG_KEY: &'static str = "email";
    const ERASURE: skilj::BlindErasure = skilj::BlindErasure::Keep;
    fn normalize(value: &str) -> String {
        skilj::normalize::email(value)
    }
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct RichExternalPayload {
    customer_id: String,
    email: String,
    secret_note: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    document: Option<skilj_core::blob::BlobRef>,
}

struct RichExternalEvent;

impl EventType for RichExternalEvent {
    type Payload = RichExternalPayload;
    const NAME: &'static str = "RichExternalEvent";
    fn external_creation_allowed() -> bool {
        true
    }
    fn tag_mappings() -> Vec<skilj_core::shared::TagMapping> {
        vec![
            skilj_core::shared::TagMapping::new("customer", "customer_id"),
            skilj_core::shared::TagMapping::blind::<ExternalEmail>("email"),
        ]
    }
    fn sensitive_fields() -> Vec<skilj_core::shared::SensitiveField> {
        vec![skilj_core::shared::SensitiveField::new(
            "secret_note",
            "customer",
            "customer_id",
        )]
    }
    fn blob_fields() -> Vec<skilj_core::blob::BlobField> {
        vec![skilj_core::blob::BlobField::new("document")]
    }
}

async fn setup_rich() -> (
    Skilj,
    skilj_core::access_control::ExternalEventToken,
    String,
    Pool,
    String,
    skilj_core::encryption::KeyService,
    skilj_core::blind::BlindIndex,
) {
    let (database_url, pool) = test_db()
        .await
        .expect("test_db() must be Some - caller already checked");

    let external_subject = unique_name("subject");
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: external_subject.clone(),
        name: "Reconciliation Role".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: test_now(),
        revoked_at: None,
    };
    db::insert_role(&pool, &role).await.unwrap();

    let bc_name = unique_name("rich_orders");
    let bc = BoundedContext {
        name: bc_name.clone(),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(&pool, &bc).await.unwrap();

    let mapping = RoleAccessMapping {
        role: role.clone(),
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
    db::insert_role_access_mapping(&pool, &mapping)
        .await
        .unwrap();

    let key_service = skilj_core::encryption::KeyService::new(
        skilj_core::encryption::InMemoryKeyProvider::from_bytes([7; 32]),
    );
    let blind_key = skilj::BlindIndexKey::from_bytes([11; 32]);
    let blind_index = skilj_core::blind::BlindIndex::new(
        blind_key.clone(),
        [(
            bc_name.clone(),
            "email".to_string(),
            skilj::normalize::email as skilj_core::blind::Normalizer,
        )],
    );

    let (skilj, report) = Skilj::builder(database_url)
        .pool_options(db::PgPoolOptions::new().max_connections(3))
        .bounded_context(bc_name.clone())
        .event_type::<RichExternalEvent>()
        .blind_tag::<ExternalEmail>()
        .blind_index_key(blind_key)
        .key_service(key_service.clone())
        .reconciliation_role(external_subject)
        .build()
        .await
        .unwrap();
    assert_eq!(report.skipped_no_access, Vec::<String>::new());

    let event_type = db::get_event_type(&pool, &bc_name, "RichExternalEvent")
        .await
        .unwrap()
        .unwrap();
    let token = access_control::create_external_event_token(
        &mapping,
        &event_type,
        generate_token_id(),
        generate_token_secret(),
        None,
        test_now(),
    )
    .unwrap();
    db::insert_external_event_token(&pool, &token)
        .await
        .unwrap();

    let credential = format!("{}.{}", token.id, token.secret);
    (
        skilj,
        token,
        credential,
        pool,
        bc_name,
        key_service,
        blind_index,
    )
}

async fn submit_batch_with_options(
    router: &axum::Router,
    credential: &str,
    events: serde_json::Value,
    stop_at_first_failure: bool,
) -> (StatusCode, serde_json::Value) {
    let request = Request::builder()
        .method("POST")
        .uri("/v1/events/external/batch")
        .header("authorization", format!("Bearer {credential}"))
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({
                "stopAtFirstFailure": stop_at_first_failure,
                "events": events,
            })
            .to_string(),
        ))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn upload_test_blob(pool: &Pool, bc_name: &str, bytes: &[u8]) -> skilj_core::blob::BlobRef {
    use futures_util::StreamExt;
    let store = db::PostgresBlobStore::new(pool.clone());
    db::upload_blob(
        pool,
        &store,
        bc_name,
        "application/pdf",
        futures_util::stream::iter(vec![Ok(bytes.to_vec())]).boxed(),
        skilj_core::blob::DEFAULT_MAX_BLOB_BYTES,
        None,
        test_now(),
    )
    .await
    .unwrap()
}

async fn table_tuple_stats(pool: &Pool, bc_name: &str, table: &str) -> (i64, i64) {
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("SELECT pg_stat_clear_snapshot()")
        .execute(pool)
        .await
        .unwrap();
    let row: Option<(i64, i64)> = sqlx::query_as(
        "SELECT COALESCE(n_tup_ins, 0)::bigint, COALESCE(n_tup_upd, 0)::bigint \
         FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = $2",
    )
    .bind(format!("bc_{bc_name}"))
    .bind(table)
    .fetch_optional(pool)
    .await
    .unwrap();
    row.unwrap_or((0, 0))
}

struct FailingExternalSyncDispatcher;

impl skilj_core::plugin::ProjectionDispatcher for FailingExternalSyncDispatcher {
    fn keys(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        event: &skilj_core::event_store::Event,
    ) -> Option<Vec<String>> {
        (projection_name == "OrderCount" && event.event_type.name == "OrderPlaced")
            .then(|| vec![String::new()])
    }

    fn project(
        &self,
        _bounded_context: &str,
        projection_name: &str,
        state_json: &str,
        event: &skilj_core::event_store::Event,
        _key: &str,
    ) -> Option<skilj_core::error::Result<String>> {
        if projection_name != "OrderCount" {
            return None;
        }
        if event.payload.contains("proj_fail") {
            return Some(Err(skilj_core::event_store::Error::UnregisteredEventType(
                "deliberate sync projection failure".to_string(),
            )
            .into()));
        }
        let n: i64 = state_json.parse().unwrap();
        Some(Ok((n + 1).to_string()))
    }

    fn default_state(&self, _bounded_context: &str, projection_name: &str) -> Option<String> {
        (projection_name == "OrderCount").then(|| "0".to_string())
    }

    fn owner_tag_key(
        &self,
        _bounded_context: &str,
        projection_name: &str,
    ) -> Option<Option<&'static str>> {
        (projection_name == "OrderCount").then_some(None)
    }
}

/// skilj-274: optimistic set-write aggregates intra-batch watermarks on the
/// same `partition_key` (`[1, 3, 2, 5]` -> single row upsert with watermark 5,
/// no PG 21000 duplicate conflict key error, out-of-order seq 2 redelivered),
/// checks pre-existing DB cursors and keys, and deduplicates intra-batch keys
/// returning the first event's sequence.
#[test]
fn external_batch_set_write_aggregates_watermarks_and_dedupes_keys() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let (skilj, credential, pool, bc_name) = setup().await;
        let router = skilj.rest_router();
        let schema = format!("\"bc_{bc_name}\"");

        // Dedicated batch on an empty cursor table: [1, 3, 2, 5] must insert 1
        // row and perform 0 updates (proving intra-batch watermark aggregation
        // rather than 3 sequential UPSERT statements; PLAN-1).
        let with_cursor = |order: &str, partition: &str, sequence: i64| {
            serde_json::json!({
                "payload": { "order_id": order },
                "sourceContent": "kafka",
                "dedupe": { "partitionKey": partition, "sequence": sequence },
            })
        };
        let with_key = |order: &str, key: &str| {
            serde_json::json!({
                "payload": { "order_id": order },
                "sourceContent": "nats",
                "idempotencyKey": key,
            })
        };

        // Dedicated Skilj/bounded context for the PLAN-1 pg_stat_user_tables
        // assertion: Skilj owns its own PgPool separate from `pool`, and
        // pg_stat_force_next_flush() only flags the caller's backend, so
        // shutting down `stat_skilj` flushes its backend stats cleanly on exit.
        let (stat_skilj, stat_credential, _stat_pool, stat_bc_name) = setup().await;
        let stat_router = stat_skilj.rest_router();
        let stat_schema = format!("\"bc_{stat_bc_name}\"");
        let before = table_tuple_stats(&pool, &stat_bc_name, "external_message_cursors").await;
        let (status, json) = submit_batch_with_options(
            &stat_router,
            &stat_credential,
            serde_json::json!([
                with_cursor("w1", "p_batch", 1),
                with_cursor("w3", "p_batch", 3),
                with_cursor("w2", "p_batch", 2),
                with_cursor("w5", "p_batch", 5),
            ]),
            false,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let outcomes = json["outcomes"].as_array().unwrap();
        assert_eq!(outcomes.len(), 4, "{json}");
        assert_eq!(outcomes[0]["redelivered"], false, "{json}");
        assert_eq!(outcomes[1]["redelivered"], false, "{json}");
        assert_eq!(outcomes[2]["redelivered"], true, "{json}");
        assert!(outcomes[2]["sequence"].is_null(), "{json}");
        assert_eq!(outcomes[3]["redelivered"], false, "{json}");
        let stat_wm: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT last_sequence FROM {stat_schema}.external_message_cursors WHERE partition_key = 'p_batch'"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stat_wm, 5);
        drop(stat_router);
        stat_skilj.shutdown(std::time::Duration::from_secs(5)).await;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        let after = loop {
            let cur = table_tuple_stats(&pool, &stat_bc_name, "external_message_cursors").await;
            if cur.0 - before.0 > 0
                || cur.1 - before.1 > 0
                || tokio::time::Instant::now() >= deadline
            {
                break cur;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        assert_eq!(
            (after.0 - before.0, after.1 - before.1),
            (1, 0),
            "aggregating [1, 3, 2, 5] for one partition must insert once with 0 updates"
        );

        let (status, json) = submit_batch_with_options(
            &router,
            &credential,
            serde_json::json!([
                with_cursor("w1", "p_batch", 1),
                with_cursor("w3", "p_batch", 3),
                with_cursor("w2", "p_batch", 2),
                with_cursor("w5", "p_batch", 5),
            ]),
            false,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let outcomes = json["outcomes"].as_array().unwrap();
        assert_eq!(outcomes.len(), 4, "{json}");
        assert_eq!(outcomes[0]["redelivered"], false, "{json}");
        assert_eq!(outcomes[1]["redelivered"], false, "{json}");
        assert_eq!(outcomes[2]["redelivered"], true, "{json}");
        assert!(outcomes[2]["sequence"].is_null(), "{json}");
        assert_eq!(outcomes[3]["redelivered"], false, "{json}");

        let wm: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT last_sequence FROM {schema}.external_message_cursors WHERE partition_key = 'p_batch'"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(wm, 5);

        // Pre-seed an existing DB cursor and an existing DB key.
        let (s, body) = submit(&router, &credential, "pre_wm", Some(("p_existing", 10))).await;
        assert_eq!(s, StatusCode::CREATED, "{body}");
        let (s, key_json) = submit_batch_with_options(
            &router,
            &credential,
            serde_json::json!([with_key("pre_key", "k_existing")]),
            false,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{key_json}");
        let pre_key_seq = key_json["outcomes"][0]["sequence"].as_i64().unwrap();

        let (status, json) = submit_batch_with_options(
            &router,
            &credential,
            serde_json::json!([
                with_cursor("below_pre", "p_existing", 9),
                with_cursor("at_pre", "p_existing", 10),
                with_cursor("above_pre", "p_existing", 11),
                with_cursor("other_1", "p_other", 100),
                with_cursor("other_dup", "p_other", 100),
                with_key("retry_pre_key", "k_existing"),
                with_key("dup_first", "k_dup"),
                with_key("dup_second_different_payload", "k_dup"),
                serde_json::json!({ "payload": { "order_id": "no_dedupe" }, "sourceContent": "http" }),
            ]),
            false,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let o = json["outcomes"].as_array().unwrap();
        assert_eq!(o[0]["redelivered"], true, "{json}");
        assert!(o[0]["sequence"].is_null(), "{json}");
        assert_eq!(o[1]["redelivered"], true, "{json}");
        assert!(o[1]["sequence"].is_null(), "{json}");
        assert_eq!(o[2]["redelivered"], false, "{json}");
        assert_eq!(o[3]["redelivered"], false, "{json}");
        assert_eq!(o[4]["redelivered"], true, "{json}");
        assert_eq!(o[5]["redelivered"], true, "{json}");
        assert_eq!(o[5]["sequence"], pre_key_seq, "{json}");
        assert_eq!(o[6]["redelivered"], false, "{json}");
        let dup_seq = o[6]["sequence"].as_i64().unwrap();
        assert_eq!(o[7]["redelivered"], true, "{json}");
        assert_eq!(o[7]["sequence"], dup_seq, "{json}");
        assert_eq!(o[8]["redelivered"], false, "{json}");

        let events = db::list_events_for_bounded_context(&pool, &bc_name)
            .await
            .unwrap();
        let sequences: Vec<i64> = events.iter().map(|e| e.sequence).collect();
        let expected: Vec<i64> = (0..events.len() as i64).map(|i| sequences[0] + i).collect();
        assert_eq!(sequences, expected, "sequences must remain gapless");
        assert_eq!(events.len(), 9);
        drop(router);
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

/// skilj-274 (incl. OP-2, OP-4, OP-5): verifies bulk blob validation, per-item
/// `blobs.referenced_at == event.metadata_created_at`, encryption keys and
/// redacted `source_content`, blind-tag parity with single submission,
/// intra-batch retry semantics around failed blobs and oversized payloads,
/// `stop_at_first_failure` ordering before dedupe, and that redelivered or
/// `NotProcessed` items do NOT lock blobs `FOR SHARE`.
#[test]
fn external_batch_set_write_validates_blobs_encryption_blind_tags_and_stop_on_failure() {
    runtime().block_on(async {
        if test_db().await.is_none() {
            return;
        }
        let (skilj, _token, credential, pool, bc_name, ..) = setup_rich().await;
        let router = skilj.rest_router();
        let schema = format!("\"bc_{bc_name}\"");

        db::set_payload_limits(
            &pool,
            &bc_name,
            db::PayloadLimitsOverride {
                max_payload_bytes: Some(2048),
                warn_payload_bytes: None,
            },
        )
        .await
        .unwrap();

        let blob_ok_1 = upload_test_blob(&pool, &bc_name, b"contract-one").await;
        let blob_ok_2 = upload_test_blob(&pool, &bc_name, b"contract-two").await;
        let blob_deleted = upload_test_blob(&pool, &bc_name, b"deleted-bytes").await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.blobs SET state = 'deleted', deleted_at = now() WHERE id = $1"
        )))
        .bind(&blob_deleted.id)
        .execute(&pool)
        .await
        .unwrap();
        let blob_op4 = upload_test_blob(&pool, &bc_name, b"op4-lock-probe").await;
        let mut blob_missing = blob_ok_1.clone();
        blob_missing.id = "nonexistent-blob-id".to_string();
        let mut blob_mismatched = blob_ok_2.clone();
        blob_mismatched.sha256 = "0".repeat(64);

        let item = |cust: &str,
                    email: &str,
                    secret: &str,
                    doc: Option<&skilj_core::blob::BlobRef>,
                    key: Option<&str>,
                    cursor: Option<(&str, i64)>| {
            let mut payload = serde_json::json!({
                "customer_id": cust,
                "email": email,
                "secret_note": secret,
            });
            if let Some(doc) = doc {
                payload["document"] = serde_json::to_value(doc).unwrap();
            }
            let mut obj = serde_json::json!({
                "payload": payload,
                "sourceContent": format!("raw-secret-message-{secret}"),
            });
            if let Some(k) = key {
                obj["idempotencyKey"] = serde_json::json!(k);
            }
            if let Some((pk, seq)) = cursor {
                obj["dedupe"] = serde_json::json!({ "partitionKey": pk, "sequence": seq });
            }
            obj
        };

        // Single-event reference for blind-tag parity.
        let single_req = Request::builder()
            .method("POST")
            .uri("/v1/events/external")
            .header("authorization", format!("Bearer {credential}"))
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "payload": {
                        "customer_id": "c-ref",
                        "email": "ALICE@Example.com",
                        "secret_note": "ref-secret",
                    },
                    "sourceContent": "raw-ref",
                })
                .to_string(),
            ))
            .unwrap();
        let single_resp = router.clone().oneshot(single_req).await.unwrap();
        assert_eq!(single_resp.status(), StatusCode::CREATED);
        let single_json: serde_json::Value =
            serde_json::from_slice(&single_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        let single_seq = single_json["sequence"].as_i64().unwrap();
        let single_event = db::get_event_by_sequence(&pool, &bc_name, single_seq)
            .await
            .unwrap()
            .unwrap();
        let single_email_tag = single_event
            .tags
            .iter()
            .find(|t| t.key == "email")
            .and_then(|t| t.value.clone())
            .expect("single event must carry blind email tag");
        assert_ne!(single_email_tag, "ALICE@Example.com");
        assert_ne!(single_email_tag, "alice@example.com");

        // (a) stop_at_first_failure = false: mix valid, invalid blobs, retry of
        // failed-blob key, and key repeat with bad blob / oversized payload.
        let big_secret = "x".repeat(3000);
        let (status, json) = submit_batch_with_options(
            &router,
            &credential,
            serde_json::json!([
                item("c1", "alice@example.com", "secret-1", Some(&blob_ok_1), Some("k_valid_1"), None),
                item("c2", "b@example.com", "secret-2", Some(&blob_missing), None, None),
                item("c3", "c@example.com", "secret-3", Some(&blob_deleted), None, None),
                item("c4", "d@example.com", "secret-4", Some(&blob_mismatched), Some("k_fail_then_ok"), None),
                item("c5", "e@example.com", "secret-5", Some(&blob_ok_2), Some("k_fail_then_ok"), None),
                item("c1", "alice@example.com", "secret-dup-bad-blob", Some(&blob_missing), Some("k_valid_1"), None),
                item("c1", "alice@example.com", &big_secret, None, Some("k_valid_1"), None),
            ]),
            false,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let o = json["outcomes"].as_array().unwrap();
        assert_eq!(o.len(), 7, "{json}");
        let seq_0 = o[0]["sequence"].as_i64().unwrap();
        assert_eq!(o[0]["redelivered"], false, "{json}");
        assert_eq!(o[1]["error"]["code"], "blob_reference_invalid", "{json}");
        assert_eq!(o[2]["error"]["code"], "blob_reference_invalid", "{json}");
        assert_eq!(o[3]["error"]["code"], "blob_reference_invalid", "{json}");
        // Failed item 3 must not have claimed `k_fail_then_ok`.
        assert_eq!(o[4]["redelivered"], false, "{json}");
        let seq_4 = o[4]["sequence"].as_i64().unwrap();
        assert_eq!(seq_4, seq_0 + 1, "sequences must stay gapless: {json}");
        // Repeat of valid key wins before blob validation and payload limit check.
        assert_eq!(o[5]["redelivered"], true, "{json}");
        assert_eq!(o[5]["sequence"], seq_0, "{json}");
        assert_eq!(o[6]["redelivered"], true, "{json}");
        assert_eq!(o[6]["sequence"], seq_0, "{json}");

        // OP-2: each blob's `referenced_at` must match its creating event's own
        // `metadata_created_at`, not a single batch-wide timestamp.
        for (blob, seq, expected_secret) in [
            (&blob_ok_1, seq_0, "secret-1"),
            (&blob_ok_2, seq_4, "secret-5"),
        ] {
            let (state, referenced_at): (String, Option<jiff_sqlx::Timestamp>) = sqlx::query_as(
                sqlx::AssertSqlSafe(format!(
                    "SELECT state, referenced_at FROM {schema}.blobs WHERE id = $1"
                )),
            )
            .bind(&blob.id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(state, "referenced");
            let event_created_at: jiff_sqlx::Timestamp = sqlx::query_scalar(sqlx::AssertSqlSafe(
                format!("SELECT metadata_created_at FROM {schema}.events WHERE sequence = $1"),
            ))
            .bind(seq)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                referenced_at.expect("referenced blob must carry referenced_at"),
                event_created_at,
                "OP-2: blob {} referenced_at must match creating event {seq}'s metadata_created_at",
                blob.id
            );

            let stored_event = db::get_event_by_sequence(&pool, &bc_name, seq)
                .await
                .unwrap()
                .unwrap();
            assert!(
                !stored_event.payload.contains(expected_secret),
                "sensitive field must be encrypted at rest"
            );
            match &stored_event.origin {
                skilj_core::event_store::EventOrigin::ExternalTriggered {
                    source_content, ..
                } => assert_eq!(source_content, "[redacted]"),
                other => panic!("expected ExternalTriggered, got {other:?}"),
            }
            let key_links: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT count(*) FROM {schema}.event_encryption_keys WHERE event_sequence = $1"
            )))
            .bind(seq)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(key_links, 1, "created event {seq} must link its encryption key");
        }

        // Blind-tag parity with single-event submission.
        let batch_ev0 = db::get_event_by_sequence(&pool, &bc_name, seq_0)
            .await
            .unwrap()
            .unwrap();
        let batch_email_tag = batch_ev0
            .tags
            .iter()
            .find(|t| t.key == "email")
            .and_then(|t| t.value.clone())
            .expect("batch event must carry blind email tag");
        assert_eq!(batch_email_tag, single_email_tag);

        // `blob_references` contains only the two created references.
        let ref_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {schema}.blob_references"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(ref_count, 2);

        // (b) OP-5: `stop_at_first_failure = true` stops BEFORE dedupe on later
        // items: `[bad_blob, redelivery_of_earlier_key, valid]` answers
        // `not_processed` (not `redelivered`) for item 2, leaving cursor at 1.
        let (s, seed_json) = submit_batch_with_options(
            &router,
            &credential,
            serde_json::json!([
                item("c-wm", "wm@example.com", "wm-1", None, None, Some(("p_stop", 1))),
                item("c-wm-key", "wm@example.com", "wm-key-1", None, Some("k_already_recorded"), None),
            ]),
            false,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{seed_json}");

        let (s, stop_json) = submit_batch_with_options(
            &router,
            &credential,
            serde_json::json!([
                item("c-bad", "bad@example.com", "s-bad", Some(&blob_missing), None, Some(("p_stop", 2))),
                item("c-wm", "wm@example.com", "s-dup", None, Some("k_already_recorded"), None),
                item("c-ok", "ok@example.com", "s-ok", None, None, Some(("p_stop", 3))),
            ]),
            true,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{stop_json}");
        let so = stop_json["outcomes"].as_array().unwrap();
        assert_eq!(so[0]["error"]["code"], "blob_reference_invalid", "{stop_json}");
        assert_eq!(
            so[1]["error"]["code"], "not_processed",
            "OP-5: redelivery after a failure under stopAtFirstFailure must answer not_processed, got {stop_json}"
        );
        assert_eq!(so[2]["error"]["code"], "not_processed", "{stop_json}");

        let wm: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT last_sequence FROM {schema}.external_message_cursors WHERE partition_key = 'p_stop'"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(wm, 1, "watermark must not advance past the failed item");

        // (c) OP-4: redelivered and `NotProcessed` items must NOT lock blobs
        // `FOR SHARE`. Hold `FOR UPDATE` on `blob_op4` in another transaction
        // and verify both batches finish without blocking.
        let mut holder_tx = pool.begin().await.unwrap();
        let locked: Option<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {schema}.blobs WHERE id = $1 FOR UPDATE"
        )))
        .bind(&blob_op4.id)
        .fetch_optional(&mut *holder_tx)
        .await
        .unwrap();
        assert!(locked.is_some());

        let (s, redeliv_json) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            submit_batch_with_options(
                &router,
                &credential,
                serde_json::json!([
                    item("c-wm", "wm@example.com", "op4-key", Some(&blob_op4), Some("k_already_recorded"), None),
                    item("c-wm", "wm@example.com", "op4-wm", Some(&blob_op4), None, Some(("p_stop", 1))),
                ]),
                false,
            ),
        )
        .await
        .expect("OP-4: redelivered items must not block on FOR UPDATE blob lock")
        ;
        assert_eq!(s, StatusCode::OK, "{redeliv_json}");
        assert_eq!(redeliv_json["outcomes"][0]["redelivered"], true, "{redeliv_json}");
        assert_eq!(redeliv_json["outcomes"][1]["redelivered"], true, "{redeliv_json}");

        let (s, not_proc_json) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            submit_batch_with_options(
                &router,
                &credential,
                serde_json::json!([
                    item("c-bad", "bad@example.com", "op4-fail", Some(&blob_missing), None, None),
                    item("c-ok", "ok@example.com", "op4-skip", Some(&blob_op4), None, None),
                ]),
                true,
            ),
        )
        .await
        .expect("OP-4: NotProcessed items must not block on FOR UPDATE blob lock")
        ;
        assert_eq!(s, StatusCode::OK, "{not_proc_json}");
        assert_eq!(not_proc_json["outcomes"][0]["error"]["code"], "blob_reference_invalid");
        assert_eq!(not_proc_json["outcomes"][1]["error"]["code"], "not_processed");

        holder_tx.rollback().await.unwrap();
        let op4_state: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT state FROM {schema}.blobs WHERE id = $1"
        )))
        .bind(&blob_op4.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(op4_state, "pending");
        drop(router);
        skilj.shutdown(std::time::Duration::from_secs(5)).await;
    });
}

/// skilj-274: when the optimistic set-write savepoint fails on either a
/// database trigger error or a failing sync projection, the batch rolls back
/// that savepoint and falls back to per-item savepoints: isolates item #2,
/// commits valid items with gapless sequences, honors `stop_at_first_failure`,
/// and emits `broadcaster`, `event_cache`, and `NOTIFY skilj_events` only for
/// committed events.
#[test]
fn external_batch_set_write_falls_back_on_db_or_sync_projection_error() {
    use skilj_core::db::{
        create_and_insert_external_events, CreateExternalEventOutcome, ExternalEventBatchDedupe,
        ExternalEventBatchItem,
    };
    use skilj_core::error::SkiljRejection;
    use skilj_core::event_cache::EventCache;
    use skilj_core::event_store::EventBroadcaster;

    runtime().block_on(async {
        let Some((database_url, pool)) = test_db().await else {
            return;
        };
        let (skilj_setup, _credential, pool_setup, bc_name) = setup().await;
        skilj_setup.shutdown(std::time::Duration::from_secs(5)).await;
        let schema = format!("\"bc_{bc_name}\"");
        let et = db::get_event_type(&pool_setup, &bc_name, "OrderPlaced")
            .await
            .unwrap()
            .unwrap();
        let role = Role {
            identity_subject_key: None,
            id: generate_token_id(),
            external_subject: unique_name("fallback_sub"),
            name: "Fallback Role".to_string(),
            superadmin: false,
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role(&pool, &role).await.unwrap();
        let mapping = RoleAccessMapping {
            role,
            bounded_context: et.bounded_context.clone(),
            level: AccessLevel::Admin,
            can_read_sensitive: false,
            scope: None,
            capabilities: Default::default(),
            delegable: Default::default(),
            status: RoleStatus::Active,
            created_at: test_now(),
            revoked_at: None,
        };
        db::insert_role_access_mapping(&pool, &mapping).await.unwrap();
        let token = access_control::create_external_event_token(
            &mapping,
            &et,
            generate_token_id(),
            generate_token_secret(),
            None,
            test_now(),
        )
        .unwrap();
        db::insert_external_event_token(&pool, &token).await.unwrap();

        let make_item = |order: &str, cursor: Option<(&str, i64)>| ExternalEventBatchItem {
            payload: serde_json::json!({ "order_id": order }).to_string(),
            source_content: "kafka".to_string(),
            source_context: None,
            correlation_id: None,
            causation_id: None,
            dedupe: cursor.map(|(pk, seq)| ExternalEventBatchDedupe::Watermark {
                partition_key: pk.to_string(),
                sequence: seq,
            }),
        };

        let mut listener = sqlx::postgres::PgListener::connect(&database_url)
            .await
            .unwrap();
        listener.listen("skilj_events").await.unwrap();

        async fn drain_notifications_for_bc(
            listener: &mut sqlx::postgres::PgListener,
            bc_name: &str,
            expected: usize,
        ) -> Vec<i64> {
            let mut seqs = Vec::new();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
            while tokio::time::Instant::now() < deadline {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                let wait = if seqs.len() >= expected {
                    std::time::Duration::from_millis(100)
                } else {
                    remaining
                };
                match tokio::time::timeout(wait, listener.recv()).await {
                    Ok(Ok(notif)) => {
                        let v: serde_json::Value = serde_json::from_str(notif.payload()).unwrap();
                        if v["bounded_context"] == bc_name {
                            seqs.push(v["sequence"].as_i64().unwrap());
                        }
                    }
                    _ => break,
                }
            }
            seqs
        }

        // Scenario A: PostgreSQL BEFORE INSERT trigger raises on item #2.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE FUNCTION {schema}.fail_trigger_fn() RETURNS trigger AS $$ \
             BEGIN \
                 IF NEW.payload LIKE '%trigger_fail%' THEN \
                     RAISE EXCEPTION 'simulated trigger failure'; \
                 END IF; \
                 RETURN NEW; \
             END; $$ LANGUAGE plpgsql"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER fail_trigger BEFORE INSERT ON {schema}.events \
             FOR EACH ROW EXECUTE FUNCTION {schema}.fail_trigger_fn()"
        )))
        .execute(&pool)
        .await
        .unwrap();

        let broadcaster = EventBroadcaster::new(32);
        let mut rx = broadcaster.subscribe();
        let event_cache = EventCache::new(100);
        event_cache.warm(&pool, &bc_name).await.unwrap();
        let blind = skilj_core::blind::BlindIndex::default();

        // A1: stop_at_first_failure = false
        let outcomes = create_and_insert_external_events(
            &pool,
            &FailingExternalSyncDispatcher,
            &broadcaster,
            &event_cache,
            &token,
            vec![
                make_item("ok_1", None),
                make_item("trigger_fail_2", None),
                make_item("ok_3", None),
            ],
            None,
            &blind,
            false,
        )
        .await;
        let s0 = match &outcomes[0] {
            Ok(CreateExternalEventOutcome::Created(e)) => e.sequence,
            other => panic!("expected Created for ok_1, got {other:?}"),
        };
        assert!(outcomes[1].is_err(), "trigger item must fail: {:?}", outcomes[1]);
        let s1 = match &outcomes[2] {
            Ok(CreateExternalEventOutcome::Created(e)) => e.sequence,
            other => panic!("expected Created for ok_3, got {other:?}"),
        };
        assert_eq!(s1, s0 + 1, "sequences must stay gapless across fallback");

        let mut bcast_seqs = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            bcast_seqs.push(ev.sequence);
        }
        assert_eq!(bcast_seqs, vec![s0, s1]);
        assert_eq!(
            drain_notifications_for_bc(&mut listener, &bc_name, 2).await,
            vec![s0, s1]
        );
        let cached = event_cache
            .try_events_after(&pool, &bc_name, -1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cached.iter().map(|e| e.sequence).collect::<Vec<_>>(), vec![s0, s1]);

        // A2: stop_at_first_failure = true
        let outcomes = create_and_insert_external_events(
            &pool,
            &FailingExternalSyncDispatcher,
            &broadcaster,
            &event_cache,
            &token,
            vec![
                make_item("ok_4", Some(("p_trig", 1))),
                make_item("trigger_fail_5", Some(("p_trig", 2))),
                make_item("ok_6", Some(("p_trig", 3))),
            ],
            None,
            &blind,
            true,
        )
        .await;
        let s2 = match &outcomes[0] {
            Ok(CreateExternalEventOutcome::Created(e)) => e.sequence,
            other => panic!("expected Created for ok_4, got {other:?}"),
        };
        assert_eq!(s2, s1 + 1);
        assert!(outcomes[1].is_err());
        assert_eq!(outcomes[2].as_ref().unwrap_err().code(), "not_processed");
        let mut bcast_seqs = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            bcast_seqs.push(ev.sequence);
        }
        assert_eq!(bcast_seqs, vec![s2]);
        assert_eq!(
            drain_notifications_for_bc(&mut listener, &bc_name, 1).await,
            vec![s2]
        );
        let wm: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT last_sequence FROM {schema}.external_message_cursors WHERE partition_key = 'p_trig'"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(wm, 1);

        // Scenario B: drop trigger and register a failing sync projection.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TRIGGER fail_trigger ON {schema}.events"
        )))
        .execute(&pool)
        .await
        .unwrap();
        db::upsert_projection(
            &pool,
            &skilj_core::projections::Projection {
                bounded_context: et.bounded_context.clone(),
                name: "OrderCount".to_string(),
                schema: r#"{"properties":{}}"#.to_string(),
                schema_version: 1,
                consumed_event_types: vec![et.clone()],
                sync: true,
                caught_up_to: None,
                owner_tag_key: None,
                requires_capability: None,
            },
        )
        .await
        .unwrap();

        let outcomes = create_and_insert_external_events(
            &pool,
            &FailingExternalSyncDispatcher,
            &broadcaster,
            &event_cache,
            &token,
            vec![
                make_item("ok_a", None),
                make_item("proj_fail_b", None),
                make_item("ok_c", None),
            ],
            None,
            &blind,
            false,
        )
        .await;
        let sa = match &outcomes[0] {
            Ok(CreateExternalEventOutcome::Created(e)) => e.sequence,
            other => panic!("expected Created for ok_a, got {other:?}"),
        };
        assert!(outcomes[1].is_err());
        let sc = match &outcomes[2] {
            Ok(CreateExternalEventOutcome::Created(e)) => e.sequence,
            other => panic!("expected Created for ok_c, got {other:?}"),
        };
        assert_eq!(sc, sa + 1);
        assert_eq!(
            db::get_projection_state(&pool, &bc_name, "OrderCount", "")
                .await
                .unwrap(),
            Some("2".to_string())
        );
        let proj = db::get_projection(&pool, &bc_name, "OrderCount")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(proj.caught_up_to, Some(sc));
        let mut bcast_seqs = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            bcast_seqs.push(ev.sequence);
        }
        assert_eq!(bcast_seqs, vec![sa, sc]);
        assert_eq!(
            drain_notifications_for_bc(&mut listener, &bc_name, 2).await,
            vec![sa, sc]
        );

        let outcomes = create_and_insert_external_events(
            &pool,
            &FailingExternalSyncDispatcher,
            &broadcaster,
            &event_cache,
            &token,
            vec![
                make_item("ok_d", None),
                make_item("proj_fail_e", None),
                make_item("ok_f", None),
            ],
            None,
            &blind,
            true,
        )
        .await;
        let sd = match &outcomes[0] {
            Ok(CreateExternalEventOutcome::Created(e)) => e.sequence,
            other => panic!("expected Created for ok_d, got {other:?}"),
        };
        assert!(outcomes[1].is_err());
        assert_eq!(outcomes[2].as_ref().unwrap_err().code(), "not_processed");
        let proj = db::get_projection(&pool, &bc_name, "OrderCount")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(proj.caught_up_to, Some(sd));
        let mut bcast_seqs = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            bcast_seqs.push(ev.sequence);
        }
        assert_eq!(bcast_seqs, vec![sd]);
        assert_eq!(
            drain_notifications_for_bc(&mut listener, &bc_name, 1).await,
            vec![sd]
        );
    });
}
