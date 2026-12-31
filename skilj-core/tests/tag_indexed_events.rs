//! Tests for `db::list_events_for_bounded_context_matching_tags` -
//! [docs/architecture.md §19](../../docs/architecture.md#optional-snapshotting-matching-events)'s "Problem 1" fix: a GIN-indexed,
//! `tags @> ...`-based query replacing the "fetch the whole bounded
//! context, filter in memory" shape `list_events_for_bounded_context`/
//! `consistency_boundary` used to be the only way to
//! get a tag-scoped `matching_events` set. Same "test the layer in
//! isolation" shape `skilj-core/tests/submit_command.rs` already uses
//! for `db::submit_command` - see that file's own doc comment for the
//! harness details, not repeated a third time here.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use jiff::Timestamp;
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_store::{
    BoundedContext, BoundedContextStatus, Event, EventOrigin, EventType,
};
use skilj_core::shared::{generate_token_id, Metadata, Tag, TagMapping};

struct TestDb {
    pool: Pool,
    /// Where `pool` connects, for the tests that hold connections of their
    /// own across a wait.
    url: String,
}

static TEST_DB: tokio::sync::OnceCell<Option<TestDb>> = tokio::sync::OnceCell::const_new();

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Runtime::new()
            .expect("failed to build a tokio runtime for tag_indexed_events tests")
    })
}

async fn test_pool() -> Option<Pool> {
    test_db().await.map(|(pool, _)| pool)
}

async fn test_db() -> Option<(Pool, String)> {
    TEST_DB
        .get_or_init(provision)
        .await
        .as_ref()
        .map(|db| (db.pool.clone(), db.url.clone()))
}

async fn provision() -> Option<TestDb> {
    let url = skilj_test_support::database_url("skilj_tag_indexed_events_test").await?;
    let pool = match db::connect(&url).await {
        Ok(pool) => pool,
        Err(e) => {
            eprintln!("skipping: connecting to the test database failed: {e}");
            return None;
        }
    };
    db::migrate(&pool)
        .await
        .expect("a migration failing is the code under test failing, never a skip");
    Some(TestDb { pool, url })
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

async fn seed_bounded_context(pool: &Pool) -> BoundedContext {
    let bc = BoundedContext {
        name: unique_name("bc"),
        status: BoundedContextStatus::Active,
        created_at: test_now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    bc
}

/// Two independent tag keys - `order`/`customer` - deliberately, the
/// same shape `courses.rs`'s real `EnrollStudentInCourse` uses
/// (`student`/`course`) to prove union-of-tags matching, not just a
/// single tag key.
async fn seed_event_type(pool: &Pool, bc: &BoundedContext) -> EventType {
    let et = EventType {
        bounded_context: bc.clone(),
        name: "SomethingHappened".to_string(),
        schema: r#"{"properties":{"order_id":{"type":"string"},"customer_id":{"type":"string"}}}"#
            .to_string(),
        schema_version: 1,
        tag_mappings: vec![
            TagMapping {
                key: "order".to_string(),
                field: "order_id".to_string(),
                blind: false,
            },
            TagMapping {
                key: "customer".to_string(),
                field: "customer_id".to_string(),
                blind: false,
            },
        ],
        owner_tag_key: None,
        sensitive_fields: Vec::new(),
        private_fields: Vec::new(),
        blob_fields: Vec::new(),
        external_creation_allowed: true,
        direct_creation_allowed: true,
        system_triggered_allowed: false,
        system_triggered_schedule: None,
        missed_occurrence_policy: None,
        schedule_position: None,
        last_fired_at: None,
        event_read_allowed: true,
    };
    db::upsert_event_type(pool, &et).await.unwrap();
    et
}

/// Inserted directly (bypassing `submit_command`), tagged with whichever
/// `tags` the caller supplies - lets each test build exactly the tag
/// combination it needs without a payload/tag_mappings round trip.
async fn insert_tagged_event(
    pool: &Pool,
    bc: &BoundedContext,
    et: &EventType,
    tags: Vec<Tag>,
) -> i64 {
    let seq = db::next_sequence(pool, &bc.name).await.unwrap();
    let e = Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: "{}".to_string(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "test".to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence: seq,
        tags,
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    };
    db::insert_event(pool, &e, None).await.unwrap();
    seq
}

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.to_string(),
        value: Some(value.to_string()),
    }
}

#[test]
fn returns_only_events_sharing_a_wanted_tag() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;

        let wanted_seq = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "A")]).await;
        insert_tagged_event(&pool, &bc, &et, vec![tag("order", "B")]).await;
        insert_tagged_event(&pool, &bc, &et, vec![tag("customer", "X")]).await;

        let events = db::list_events_for_bounded_context_matching_tags(
            &pool,
            &bc.name,
            &[tag("order", "A")],
            None,
        )
        .await
        .unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].sequence, wanted_seq);
    });
}

/// The DCB-defining case: a command tagging on *two* keys (`courses.rs`'s
/// real `EnrollStudentInCourse` unions `student` and `course`) must get
/// back the union of both, not their intersection.
#[test]
fn unions_multiple_wanted_tags_rather_than_intersecting_them() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;

        let order_only = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "A")]).await;
        let customer_only = insert_tagged_event(&pool, &bc, &et, vec![tag("customer", "X")]).await;
        insert_tagged_event(&pool, &bc, &et, vec![tag("order", "B")]).await;

        let mut events = db::list_events_for_bounded_context_matching_tags(
            &pool,
            &bc.name,
            &[tag("order", "A"), tag("customer", "X")],
            None,
        )
        .await
        .unwrap();
        events.sort_by_key(|e| e.sequence);

        assert_eq!(
            events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            vec![order_only, customer_only]
        );
    });
}

/// An event tagged with *both* wanted keys (a real event genuinely
/// belonging to both entities) must appear exactly once, not twice -
/// each `tags @> $N::jsonb` clause is `OR`'d, and Postgres itself
/// dedups matching rows for a single `WHERE`, but worth proving
/// directly since the whole point of a union is "no duplicates."
#[test]
fn an_event_matching_both_wanted_tags_is_returned_exactly_once() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;

        let both = insert_tagged_event(
            &pool,
            &bc,
            &et,
            vec![tag("order", "A"), tag("customer", "X")],
        )
        .await;

        let events = db::list_events_for_bounded_context_matching_tags(
            &pool,
            &bc.name,
            &[tag("order", "A"), tag("customer", "X")],
            None,
        )
        .await
        .unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].sequence, both);
    });
}

#[test]
fn respects_after_sequence() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;

        let first = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "A")]).await;
        let second = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "A")]).await;

        let events = db::list_events_for_bounded_context_matching_tags(
            &pool,
            &bc.name,
            &[tag("order", "A")],
            Some(first),
        )
        .await
        .unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].sequence, second);
    });
}

#[test]
fn results_are_ordered_by_sequence() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;

        // Inserted in an order that would come back wrong if the query
        // relied on insertion order instead of an explicit ORDER BY.
        let third = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "A")]).await;
        insert_tagged_event(&pool, &bc, &et, vec![tag("customer", "irrelevant")]).await;
        let second = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "A")]).await;

        let events = db::list_events_for_bounded_context_matching_tags(
            &pool,
            &bc.name,
            &[tag("order", "A")],
            None,
        )
        .await
        .unwrap();

        assert_eq!(
            events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            vec![third, second]
        );
    });
}

/// Mirrors `consistency_boundary`'s own "no
/// `tag_mappings` declared" case exactly - see this function's own doc
/// comment for why this must never touch Postgres at all, not just
/// return an empty result.
#[test]
fn an_empty_tags_slice_returns_nothing_without_a_bounded_context_row() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        // Deliberately not seeded - `get_bounded_context` would panic
        // (its own `.expect`) if this function tried to look it up, so
        // reaching `Ok(vec![])` here is itself proof the empty-tags case
        // short-circuits before any query.
        let events = db::list_events_for_bounded_context_matching_tags(
            &pool,
            "no-such-bounded-context",
            &[],
            None,
        )
        .await
        .unwrap();

        assert_eq!(events, Vec::<Event>::new());
    });
}

/// docs/architecture.md §108: a tag-filtered read walks the tag index a
/// chunk at a time - never more than `chunk_size` events in hand, other
/// tags' events never included, every match visited exactly once in
/// sequence order, and an empty result still calls back once.
#[test]
fn a_tagged_read_walks_matches_in_bounded_chunks() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let mut expected = Vec::new();
        for i in 0..7 {
            expected.push(insert_tagged_event(&pool, &bc, &et, vec![tag("customer", "c1")]).await);
            if i % 2 == 0 {
                insert_tagged_event(&pool, &bc, &et, vec![tag("customer", "c2")]).await;
            }
        }

        let mut chunk_sizes = Vec::new();
        let mut seen = Vec::new();
        db::for_each_tagged_event_chunk(
            &pool,
            &bc.name,
            &[tag("customer", "c1")],
            -1,
            3,
            |chunk| {
                chunk_sizes.push(chunk.len());
                seen.extend(chunk.iter().map(|e| e.sequence));
                Ok(true)
            },
        )
        .await
        .unwrap();
        assert_eq!(chunk_sizes, vec![3, 3, 1]);
        assert_eq!(seen, expected);

        let mut calls = 0;
        db::for_each_tagged_event_chunk(
            &pool,
            &bc.name,
            &[tag("customer", "nobody")],
            -1,
            3,
            |chunk| {
                calls += 1;
                assert!(chunk.is_empty());
                Ok(true)
            },
        )
        .await
        .unwrap();
        assert_eq!(calls, 1);

        // `collect_tagged_event_page` stops as soon as the page is full.
        let page = db::collect_tagged_event_page(
            &pool,
            &bc.name,
            &[tag("customer", "c1")],
            expected[1],
            None,
            3,
            |chunk, room| Ok(chunk.iter().take(room).cloned().collect()),
        )
        .await
        .unwrap();
        assert_eq!(
            page.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            expected[2..5].to_vec()
        );

        // An as-of read (docs/architecture.md §237) serves nothing past its
        // bound, and doesn't ask for another chunk once it's passed it.
        let mut selects = 0;
        let page = db::collect_tagged_event_page(
            &pool,
            &bc.name,
            &[tag("customer", "c1")],
            -1,
            Some(expected[1]),
            2,
            |chunk, room| {
                selects += 1;
                Ok(chunk.iter().take(room).cloned().collect())
            },
        )
        .await
        .unwrap();
        assert_eq!(
            page.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            expected[..2].to_vec()
        );
        assert_eq!(selects, 1);
    });
}

/// One event of `et` on `bc`, not yet inserted.
fn event(bc: &BoundedContext, et: &EventType, sequence: i64, tags: Vec<Tag>) -> Event {
    Event {
        bounded_context: bc.clone(),
        event_type: et.clone(),
        payload: "{}".to_string(),
        metadata: Metadata {
            r#type: et.name.clone(),
            version: et.schema_version,
            client_id: "test".to_string(),
            created_at: test_now(),
            correlation_id: None,
            causation_id: None,
        },
        sequence,
        tags,
        encryption_keys: Vec::new(),
        origin: EventOrigin::DirectlyCreated,
    }
}

/// How often `event_tag_values` of `schema` has been read front to back by
/// the current transaction of `conn`, and by nothing else.
///
/// `pg_stat_user_tables` would count every session, and other sessions
/// report their counts late: a backend flushes its statistics at most once a
/// second, and an idle one after up to ten seconds, while
/// `pg_stat_force_next_flush()` flushes only the session calling it. The
/// seeding statements, run on other connections of the pool, then land
/// between two readings at random and read as scans by the trigger.
/// `pg_stat_xact_user_tables` has only the counts of the calling
/// transaction, which are never flushed before it ends.
async fn dictionary_scans(conn: &mut sqlx::PgConnection, schema_name: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT seq_scan FROM pg_stat_xact_user_tables \
         WHERE schemaname = $1 AND relname = 'event_tag_values'",
    )
    .bind(schema_name)
    .fetch_one(&mut *conn)
    .await
    .unwrap()
}

/// The `(tag_key, tag_value, sequence)` rows `event_tags` has for `sequences`.
async fn indexed_tags(
    pool: &Pool,
    schema: &str,
    sequences: &[i64],
) -> Vec<(String, Option<String>, i64)> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT tag_key, tag_value, sequence FROM {schema}.event_tags \
         WHERE sequence = ANY($1) ORDER BY sequence, tag_key"
    )))
    .bind(sequences)
    .fetch_all(pool)
    .await
    .unwrap()
}

/// Appending an event looks its tags up in the dictionary through the
/// dictionary's index, however many tags the bounded context has used
/// (docs/architecture.md §245). The trigger before this one read the whole
/// dictionary for every event; with 20,000 tags in it, PostgreSQL's
/// statistics count that as a sequential scan per insert.
#[test]
fn appending_an_event_does_not_scan_the_tag_dictionary() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema_name = format!("bc_{}", bc.name);
        let schema = format!("\"{schema_name}\"");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.event_tag_values (tag_key, tag_value) \
             SELECT 'order', 'filler-' || g FROM generate_series(1, 20000) g; \
             ANALYZE {schema}.event_tag_values"
        )))
        .execute(&pool)
        .await
        .unwrap();

        // One transaction throughout, so that the counts read are its own.
        let mut conn = pool.begin().await.unwrap();
        let before = dictionary_scans(&mut conn, &schema_name).await;
        let mut sequences = Vec::new();
        for n in 0..20 {
            let sequence = db::next_sequence(&pool, &bc.name).await.unwrap();
            let tags = vec![
                // In the dictionary already, new to it, and an explicit null.
                tag("order", &format!("filler-{}", n + 1)),
                tag("customer", &format!("c{n}")),
                Tag {
                    key: "region".to_string(),
                    value: None,
                },
            ];
            db::insert_event(&mut *conn, &event(&bc, &et, sequence, tags), None)
                .await
                .unwrap();
            sequences.push(sequence);
        }
        let after = dictionary_scans(&mut conn, &schema_name).await;
        skilj_core::db::commit(conn).await.unwrap();
        assert_eq!(
            after, before,
            "appending 20 events read the whole tag dictionary"
        );

        let indexed = indexed_tags(&pool, &schema, &sequences).await;
        let expected: Vec<(String, Option<String>, i64)> = sequences
            .iter()
            .enumerate()
            .flat_map(|(n, &sequence)| {
                [
                    ("customer".to_string(), Some(format!("c{n}")), sequence),
                    (
                        "order".to_string(),
                        Some(format!("filler-{}", n + 1)),
                        sequence,
                    ),
                    ("region".to_string(), None, sequence),
                ]
            })
            .collect();
        assert_eq!(indexed, expected);
        let (tags, distinct): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*), count(DISTINCT (tag_key, tag_value)) FROM {schema}.event_tag_values"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(tags, 20_000 + 20 + 1, "each new tag is added once");
        assert_eq!(distinct, tags);
    });
}

/// A bounded context whose tag index was built by skilj 0.3.0 has the
/// trigger function that scans the dictionary. Bringing it up to date
/// replaces that function, once, and leaves the index as it was
/// (docs/architecture.md §245).
#[test]
fn a_bounded_context_with_the_scanning_tag_trigger_gets_the_probing_one() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);
        let first = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "o1")]).await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(
            include_str!("fixtures/index_event_tags_0_3_0.sql").replace("@SCHEMA@", &schema),
        ))
        .execute(&pool)
        .await
        .unwrap();
        // The function's source, and the transaction that last wrote it.
        let function = || async {
            sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
                "SELECT prosrc, xmin::text FROM pg_proc \
                 WHERE oid = to_regprocedure('{schema}.index_event_tags()')"
            )))
            .fetch_one(&pool)
            .await
            .unwrap()
        };
        assert!(function().await.0.contains("NOT EXISTS"));

        db::ensure_event_tags_index(&pool, &bc.name).await.unwrap();
        let (source, written_by) = function().await;
        assert!(
            !source.contains("NOT EXISTS"),
            "still the scanning function"
        );
        assert_this_servers_variant(&pool, &source).await;

        // Nothing is rewritten for a bounded context that is up to date.
        db::ensure_event_tags_index(&pool, &bc.name).await.unwrap();
        assert_eq!(function().await.1, written_by);

        let second = insert_tagged_event(
            &pool,
            &bc,
            &et,
            vec![tag("order", "o1"), tag("customer", "c1")],
        )
        .await;
        assert_eq!(
            indexed_tags(&pool, &schema, &[first, second]).await,
            vec![
                ("order".to_string(), Some("o1".to_string()), first),
                ("customer".to_string(), Some("c1".to_string()), second),
                ("order".to_string(), Some("o1".to_string()), second),
            ]
        );
    });
}

/// `db::list_recent_events_matching` (docs/architecture.md §262, the MCP
/// servers' `read_events`): newest first, narrowed by event types, by
/// every given tag, and by both, cut to the limit; an unknown bounded
/// context answers no events.
#[test]
fn recent_events_are_narrowed_by_type_and_every_tag_newest_first() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let other = EventType {
            name: "SomethingElse".to_string(),
            ..et.clone()
        };
        db::upsert_event_type(&pool, &other).await.unwrap();

        let a_x = insert_tagged_event(
            &pool,
            &bc,
            &et,
            vec![tag("order", "A"), tag("customer", "X")],
        )
        .await;
        let a = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "A")]).await;
        let other_a_x = insert_tagged_event(
            &pool,
            &bc,
            &other,
            vec![tag("order", "A"), tag("customer", "X")],
        )
        .await;
        let b = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "B")]).await;

        let sequences = |events: Vec<Event>| events.iter().map(|e| e.sequence).collect::<Vec<_>>();
        let read = |types: Vec<&'static str>, tags: Vec<Tag>, limit: i64| {
            let pool = pool.clone();
            let bc = bc.name.clone();
            let types: Vec<String> = types.into_iter().map(String::from).collect();
            async move {
                db::list_recent_events_matching(&pool, &bc, &types, &tags, limit)
                    .await
                    .unwrap()
            }
        };

        // Everything, newest first, and cut to the limit.
        assert_eq!(
            sequences(read(vec![], vec![], 10).await),
            [b, other_a_x, a, a_x]
        );
        assert_eq!(sequences(read(vec![], vec![], 2).await), [b, other_a_x]);
        // Types only.
        assert_eq!(
            sequences(read(vec!["SomethingElse"], vec![], 10).await),
            [other_a_x]
        );
        // Tags only: every tag, not any.
        assert_eq!(
            sequences(read(vec![], vec![tag("order", "A")], 10).await),
            [other_a_x, a, a_x]
        );
        assert_eq!(
            sequences(read(vec![], vec![tag("order", "A"), tag("customer", "X")], 10).await),
            [other_a_x, a_x]
        );
        assert_eq!(
            sequences(read(vec![], vec![tag("order", "A")], 1).await),
            [other_a_x]
        );
        // Both.
        assert_eq!(
            sequences(
                read(
                    vec!["SomethingHappened"],
                    vec![tag("order", "A"), tag("customer", "X")],
                    10
                )
                .await
            ),
            [a_x]
        );
        // A tag no event carries.
        assert!(read(vec![], vec![tag("order", "Z")], 10).await.is_empty());

        let unknown = db::list_recent_events_matching(&pool, "no_such_context_xyz", &[], &[], 10)
            .await
            .unwrap();
        assert!(unknown.is_empty());
    });
}

// --- docs/architecture.md §268: the tag trigger per PostgreSQL major ---

/// The tag trigger function from PostgreSQL 19 on (`db::DO_SELECT_MAJOR`):
/// one `INSERT ... ON CONFLICT DO SELECT` resolves every tag id.
const DO_SELECT_TRIGGER: &str = include_str!("../src/db/sql/index_event_tags_pg19.sql");
/// The tag trigger function on PostgreSQL 15-18 (docs/architecture.md §245).
const PROBING_TRIGGER: &str = include_str!("../src/db/sql/index_event_tags.sql");
/// The patch that installs and reconciles either.
const TAG_INDEX_PATCH: &str = include_str!("../src/db/sql/event_tag_dictionary.sql");
/// What both current variants carry and the ones before them don't: they
/// expand a statement's tags once (docs/architecture.md §270).
const EXPANDED_ONCE: &str = "tags expanded once (#258)";

/// The server's major, read here rather than through `db::server_major`.
async fn server_major(pool: &Pool) -> u32 {
    let num: String = sqlx::query_scalar("SHOW server_version_num")
        .fetch_one(pool)
        .await
        .unwrap();
    num.parse::<u32>().unwrap() / 10_000
}

/// The trigger function's source and the transaction that last wrote it.
async fn tag_trigger(pool: &Pool, schema: &str) -> (String, String) {
    sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
        "SELECT prosrc, xmin::text FROM pg_proc \
         WHERE oid = to_regprocedure('{schema}.index_event_tags()')"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

/// `source` is the variant this server's major gets.
async fn assert_this_servers_variant(pool: &Pool, source: &str) {
    let major = server_major(pool).await;
    assert!(!source.contains("NOT EXISTS"), "the scanning function");
    assert!(
        source.contains(EXPANDED_ONCE),
        "a variant joining the tags per event"
    );
    if major >= db::DO_SELECT_MAJOR {
        assert!(
            source.contains("DO SELECT"),
            "not the DO SELECT variant on {major}"
        );
    } else {
        assert!(
            !source.contains("DO SELECT"),
            "the DO SELECT variant on {major}"
        );
    }
}

/// Installs the variant this server's major does not get, on a connection
/// and in a transaction of its own; below 19 with `check_function_bodies`
/// off, as a dump restored from 19 would (PostgreSQL can't parse `DO
/// SELECT` there).
async fn install_the_other_variant(pool: &Pool, url: &str, schema: &str) {
    let other = if server_major(pool).await >= db::DO_SELECT_MAJOR {
        PROBING_TRIGGER
    } else {
        DO_SELECT_TRIGGER
    };
    let mut conn = <sqlx::PgConnection as sqlx::Connection>::connect(url)
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "BEGIN; SET LOCAL check_function_bodies = off;\n{}\nCOMMIT;",
        other.replace("@SCHEMA@", schema)
    )))
    .execute(&mut conn)
    .await
    .unwrap();
    let (source, _) = tag_trigger(pool, schema).await;
    assert_eq!(source.contains("DO SELECT"), other == DO_SELECT_TRIGGER);
}

/// The variants are told apart by markers - `DO SELECT` in the one from
/// PostgreSQL 19 on, neither that nor `NOT EXISTS` (what released binaries
/// look for) in the one below, and in both the #258 marker the patch checks
/// for (docs/architecture.md §270) - and the patch picks between them by
/// `@DO_SELECT_MAJOR@`, not a number of its own. Both expand the tags into a
/// MATERIALIZED `incoming`: inlined, the planner joins them per event again,
/// which no correctness test can see.
#[test]
fn the_tag_trigger_sources_carry_their_markers() {
    assert!(DO_SELECT_TRIGGER.contains("DO SELECT"));
    assert!(!DO_SELECT_TRIGGER.contains("NOT EXISTS"));
    assert!(!PROBING_TRIGGER.contains("DO SELECT"));
    assert!(!PROBING_TRIGGER.contains("NOT EXISTS"));
    for source in [DO_SELECT_TRIGGER, PROBING_TRIGGER] {
        let body = source
            .find("$index$")
            .and_then(|i| source.get(i..))
            .unwrap();
        assert!(body.contains(EXPANDED_ONCE), "{source}");
        assert!(body.contains("incoming AS MATERIALIZED"), "{source}");
        assert_eq!(
            source
                .matches("CREATE OR REPLACE FUNCTION @SCHEMA@.index_event_tags()")
                .count(),
            1,
            "{source}"
        );
        assert_eq!(source.matches("$index$").count(), 2, "{source}");
        let body = source
            .find("$index$")
            .and_then(|i| source.get(i..))
            .unwrap();
        assert!(body.trim_end().ends_with("END $index$;"), "{source}");
    }
    let code: String = TAG_INDEX_PATCH
        .replace("@INDEX_EVENT_TAGS_PG19@", "@INDEX_EVENT_TAGS@")
        .lines()
        .map(|l| l.split("--").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(
        code.matches("@SERVER_MAJOR@ >= @DO_SELECT_MAJOR@").count(),
        2,
        "the check and the choice"
    );
    assert!(
        code.contains(&format!("p.prosrc LIKE '%{EXPANDED_ONCE}%'")),
        "the check for the #258 marker"
    );
    assert!(!code.contains("19"), "a literal major in the patch");
    assert!(
        !code.contains("server_version"),
        "a version read of its own"
    );
}

/// A bounded context with the other major's variant - provisioned on 18
/// and `pg_upgrade`d to 19, or the reverse - gets this server's variant,
/// and swapping it takes no lock on `events` or the tag tables and waits
/// for none, while a writer holds `events` (docs/architecture.md §158,
/// §268). A bounded context that has its variant is left as it is.
#[test]
fn the_tag_trigger_swap_neither_takes_nor_waits_for_a_lock_on_events() {
    runtime().block_on(async {
        let Some((pool, url)) = test_db().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);
        insert_tagged_event(&pool, &bc, &et, vec![tag("order", "o1")]).await;

        // A writer in the middle of an append, holding `events` and the
        // tag tables in ROW EXCLUSIVE mode.
        let mut writer = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
            .await
            .unwrap();
        let mut writing = sqlx::Connection::begin(&mut writer).await.unwrap();
        let sequence = db::next_sequence(&pool, &bc.name).await.unwrap();
        db::insert_event(
            &mut *writing,
            &event(&bc, &et, sequence, vec![tag("order", "held")]),
            None,
        )
        .await
        .unwrap();

        install_the_other_variant(&pool, &url, &schema).await;

        let mut ensurer = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
            .await
            .unwrap();
        sqlx::query("SET lock_timeout = '5s'")
            .execute(&mut ensurer)
            .await
            .unwrap();
        let checked: String = sqlx::query_scalar("SHOW check_function_bodies")
            .fetch_one(&mut ensurer)
            .await
            .unwrap();
        assert_eq!(checked, "on");
        let mut ensuring = sqlx::Connection::begin(&mut ensurer).await.unwrap();
        db::ensure_event_tags_index(&mut *ensuring, &bc.name)
            .await
            .unwrap();
        let held: Vec<String> = sqlx::query_scalar(
            "SELECT relation::regclass::text || ' ' || mode FROM pg_locks \
             WHERE pid = pg_backend_pid() AND relation = ANY(ARRAY[\
                 to_regclass($1), to_regclass($2), to_regclass($3)]::oid[])",
        )
        .bind(format!("{schema}.events"))
        .bind(format!("{schema}.event_tag_refs"))
        .bind(format!("{schema}.event_tag_values"))
        .fetch_all(&mut *ensuring)
        .await
        .unwrap();
        assert!(held.is_empty(), "the swap holds {held:?}");
        skilj_core::db::commit(ensuring).await.unwrap();

        let (source, written_by) = tag_trigger(&pool, &schema).await;
        assert_this_servers_variant(&pool, &source).await;
        writing.rollback().await.unwrap();

        db::ensure_event_tags_index(&pool, &bc.name).await.unwrap();
        assert_eq!(
            tag_trigger(&pool, &schema).await.1,
            written_by,
            "an up-to-date function was rewritten"
        );
    });
}

/// What startup runs on every bounded context swaps the other major's
/// variant for this server's before the next append, which then indexes an
/// existing, a null-valued and a new tag (docs/architecture.md §268).
#[test]
fn startup_swaps_the_other_majors_tag_trigger() {
    runtime().block_on(async {
        let Some((pool, url)) = test_db().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);
        let first = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "o1")]).await;

        install_the_other_variant(&pool, &url, &schema).await;
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            db::make_bounded_context_current(&pool, &bc),
        )
        .await
        .expect("bringing the bounded context up to date hung")
        .unwrap();
        assert_this_servers_variant(&pool, &tag_trigger(&pool, &schema).await.0).await;

        let second = insert_tagged_event(
            &pool,
            &bc,
            &et,
            vec![
                tag("order", "o1"),
                Tag {
                    key: "region".to_string(),
                    value: None,
                },
                tag("customer", "c-new"),
            ],
        )
        .await;
        assert_eq!(
            indexed_tags(&pool, &schema, &[first, second]).await,
            vec![
                ("order".to_string(), Some("o1".to_string()), first),
                ("customer".to_string(), Some("c-new".to_string()), second),
                ("order".to_string(), Some("o1".to_string()), second),
                ("region".to_string(), None, second),
            ]
        );
    });
}

/// A bounded context whose trigger function joins the statement's tags per
/// event - skilj 0.4.0's on every major and later skilj's below 19, or the
/// DO SELECT one skilj had on 19 before - gets this major's current variant
/// at startup, once, and appends after it are indexed as before
/// (docs/architecture.md §270).
#[test]
fn a_bounded_context_with_the_previous_tag_trigger_gets_the_current_one() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);
        let first = insert_tagged_event(&pool, &bc, &et, vec![tag("order", "o1")]).await;
        let previous = if server_major(&pool).await >= db::DO_SELECT_MAJOR {
            include_str!("fixtures/index_event_tags_pg19_pre_258.sql")
        } else {
            include_str!("fixtures/index_event_tags_0_4_0.sql")
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(previous.replace("@SCHEMA@", &schema)))
            .execute(&pool)
            .await
            .unwrap();
        let (source, _) = tag_trigger(&pool, &schema).await;
        assert!(!source.contains(EXPANDED_ONCE), "not the previous function");
        assert!(!source.contains("NOT EXISTS"));

        db::ensure_event_tags_index(&pool, &bc.name).await.unwrap();
        let (source, written_by) = tag_trigger(&pool, &schema).await;
        assert_this_servers_variant(&pool, &source).await;

        // Nothing is rewritten for a bounded context that is up to date.
        db::ensure_event_tags_index(&pool, &bc.name).await.unwrap();
        assert_eq!(
            tag_trigger(&pool, &schema).await.1,
            written_by,
            "an up-to-date function was rewritten"
        );

        let second = insert_tagged_event(
            &pool,
            &bc,
            &et,
            vec![
                tag("order", "o1"),
                Tag {
                    key: "region".to_string(),
                    value: None,
                },
                tag("customer", "c-new"),
            ],
        )
        .await;
        assert_eq!(
            indexed_tags(&pool, &schema, &[first, second]).await,
            vec![
                ("order".to_string(), Some("o1".to_string()), first),
                ("customer".to_string(), Some("c-new".to_string()), second),
                ("order".to_string(), Some("o1".to_string()), second),
                ("region".to_string(), None, second),
            ]
        );
    });
}

/// One INSERT of thousands of events, as a large command batch or the tag
/// read benchmark's history writes, indexes every tag of every event under
/// its own event's type and sequence: tags shared across events, a tag
/// repeated within one event, a null and an empty value, some of them in
/// the dictionary already (docs/architecture.md §270). The refs are
/// compared with the events' tags as multisets of whole rows.
#[test]
fn one_statement_of_many_events_indexes_every_tag() {
    runtime().block_on(async {
        let Some(pool) = test_pool().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        for name in ["SomethingElse", "SomethingMore"] {
            let other = EventType {
                name: name.to_string(),
                ..et.clone()
            };
            db::upsert_event_type(&pool, &other).await.unwrap();
        }
        let schema = format!("\"bc_{}\"", bc.name);
        // In the dictionary before the statement: an account, an empty and
        // a null region.
        insert_tagged_event(
            &pool,
            &bc,
            &et,
            vec![
                tag("account", "acc-1"),
                tag("region", ""),
                Tag {
                    key: "region".to_string(),
                    value: None,
                },
            ],
        )
        .await;

        let inserted = sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH g AS (SELECT s, 'acc-' || (s / 10) AS account, 'cust-' || (s % 7) AS customer \
                FROM generate_series(1, 3000) s) \
             INSERT INTO {schema}.events (sequence, event_type_name, payload, metadata_type, \
                metadata_version, metadata_client_id, metadata_created_at, tags, origin_kind) \
             SELECT 1000 + s, \
                (ARRAY['SomethingHappened', 'SomethingElse', 'SomethingMore'])[1 + s % 3], \
                '{{}}', 'event', 1, 'test', now(), \
                jsonb_build_array(jsonb_build_object('key', 'account', 'value', account), \
                    jsonb_build_object('key', 'customer', 'value', customer)) \
                || CASE WHEN s % 5 = 0 THEN jsonb_build_array( \
                    jsonb_build_object('key', 'account', 'value', account)) ELSE '[]' END \
                || CASE WHEN s % 11 = 0 THEN jsonb_build_array( \
                    jsonb_build_object('key', 'region', 'value', NULL)) ELSE '[]' END \
                || CASE WHEN s % 13 = 0 THEN jsonb_build_array( \
                    jsonb_build_object('key', 'region', 'value', '')) ELSE '[]' END \
                || CASE WHEN s % 17 = 0 THEN jsonb_build_array( \
                    jsonb_build_object('key', 'region', 'value', 'r-' || (s % 3))) ELSE '[]' END, \
                'directly_created' \
             FROM g"
        )))
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(inserted.rows_affected(), 3000);

        let refs = format!(
            "SELECT v.tag_key, v.tag_value, r.event_type_name, r.sequence \
             FROM {schema}.event_tag_refs r JOIN {schema}.event_tag_values v ON v.id = r.tag_id"
        );
        let tags = format!(
            "SELECT t->>'key', t->>'value', e.event_type_name, e.sequence \
             FROM {schema}.events e, jsonb_array_elements(e.tags) t"
        );
        let count = |sql: String| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                    .fetch_one(&pool)
                    .await
                    .unwrap()
            }
        };
        // EXCEPT ALL treats two nulls as equal and an empty string as
        // neither, so a null and an empty value stay apart.
        assert_eq!(
            count(format!("SELECT count(*) FROM ({refs} EXCEPT ALL {tags}) x")).await,
            0,
            "refs no event has"
        );
        assert_eq!(
            count(format!("SELECT count(*) FROM ({tags} EXCEPT ALL {refs}) x")).await,
            0,
            "tags not indexed"
        );
        // 3,000 events of two tags, one more for every fifth, eleventh,
        // thirteenth and seventeenth, and the three of the first event.
        let expected = 3 + 2 * 3000 + 3000 / 5 + 3000 / 11 + 3000 / 13 + 3000 / 17;
        assert_eq!(
            count(format!("SELECT count(*) FROM ({refs}) x")).await,
            expected
        );
        let (values, distinct): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT count(*), count(DISTINCT (tag_key, tag_value)) FROM {schema}.event_tag_values"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        // acc-0..acc-300, cust-0..cust-6, the null, empty and three r- regions.
        assert_eq!(values, 301 + 7 + 2 + 3, "each tag is added once");
        assert_eq!(distinct, values);
    });
}

/// Two transactions appending events with the same new tags, one waiting
/// for the other's dictionary rows, end with one dictionary row per tag
/// that both events' references point at - a null tag value included
/// (docs/architecture.md §245, §268). The sequence numbers are taken up
/// front, so the dictionary is all the second can wait on, and the wait is
/// observed before the first commits.
#[test]
fn concurrent_inserts_of_one_new_tag_share_one_dictionary_id() {
    runtime().block_on(async {
        let Some((pool, url)) = test_db().await else {
            return;
        };
        let bc = seed_bounded_context(&pool).await;
        let et = seed_event_type(&pool, &bc).await;
        let schema = format!("\"bc_{}\"", bc.name);
        let tags = vec![
            tag("race", "x"),
            Tag {
                key: "racenull".to_string(),
                value: None,
            },
        ];
        let first = db::next_sequence(&pool, &bc.name).await.unwrap();
        let second = db::next_sequence(&pool, &bc.name).await.unwrap();

        let mut a = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
            .await
            .unwrap();
        let mut a_tx = sqlx::Connection::begin(&mut a).await.unwrap();
        let a_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *a_tx)
            .await
            .unwrap();
        db::insert_event(&mut *a_tx, &event(&bc, &et, first, tags.clone()), None)
            .await
            .unwrap();

        let b_name = unique_name("tag_race_b");
        let b_options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
        let b_options = b_options.application_name(&b_name);
        let b_event = event(&bc, &et, second, tags.clone());
        let b = tokio::spawn(async move {
            let mut b = sqlx::ConnectOptions::connect(&b_options).await.unwrap();
            db::insert_event(&mut b, &b_event, None).await
        });

        let mut poller = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE application_name = $1 AND wait_event_type = 'Lock' \
                 AND $2 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(&b_name)
            .bind(a_pid)
            .fetch_one(&mut poller)
            .await
            .unwrap();
            if waiting {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the second append never waited for the first one's dictionary rows"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        skilj_core::db::commit(a_tx).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), b)
            .await
            .expect("the second append didn't finish after the first committed")
            .unwrap()
            .unwrap();

        let rows: Vec<(String, Option<String>, i64)> =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT tag_key, tag_value, count(*) FROM {schema}.event_tag_values \
             WHERE tag_key IN ('race', 'racenull') GROUP BY 1, 2 ORDER BY 1"
            )))
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                ("race".to_string(), Some("x".to_string()), 1),
                ("racenull".to_string(), None, 1),
            ]
        );
        let refs: Vec<(String, Vec<i64>, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT tag_key, array_agg(sequence ORDER BY sequence), count(DISTINCT tag_id) \
             FROM {schema}.event_tags WHERE sequence = ANY($1) GROUP BY 1 ORDER BY 1"
        )))
        .bind([first, second])
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            refs,
            vec![
                ("race".to_string(), vec![first, second], 1),
                ("racenull".to_string(), vec![first, second], 1),
            ]
        );
    });
}
