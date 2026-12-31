//! Tag-read benchmark: the reads that find a bounded context's events by
//! tag, on a large history - not a test, so `#[ignore]`d. Run with:
//!
//! ```sh
//! cargo test --release -p skilj --test tag_read_bench -- --ignored --nocapture
//! ```
//!
//! (`DATABASE_URL` to run against a server of your own, otherwise the
//! embedded one; `SKILJ_BENCH_EVENTS` for another history size.) The
//! history is written with one `INSERT ... SELECT`, not through commands:
//! what is measured is reading it. The write prints its time per phase (the
//! events with their tag trigger, the stored commands, the vacuum) and in
//! total. Every event carries an `account` and a `customer` tag and is one
//! of three types. One account is long-lived, with a tenth of the history;
//! every other account has ten events.
//!
//! Each row is the median of several runs of one read, through the public
//! function a command or `queryEvents` reaches it by, with an empty event
//! cache so it goes to Postgres:
//!
//! - **tags**: `list_events_for_bounded_context_matching_tags` - the OR of
//!   the tags, what a command without a consistency query reads, and its
//!   re-check under the lock (the `after` rows);
//! - **items**: `list_events_matching_query_cached` - a consistency query
//!   item with and without event types, whole or latest only.
//!
//! The last rows time the blind-tag rewrites, which find their events by
//! tag too: erasure (median of five accounts) with the stored commands - one
//! per event - scanned, and again with a GIN index on their tags, then one
//! rotation. See docs/architecture.md §210 for the numbers.
//!
//! `SKILJ_BENCH_RECORD` records each `tags` and `items` row as a scenario
//! (`tags/short`, `items/hot-latest`, ...: one operation per run, each
//! run's time a sample), `SKILJ_BENCH_ROUNDS` (default 1) repeats those
//! rows on the one history, and `SKILJ_BENCH_SERVER_STATS` adds the
//! server's statistics per row (`skilj_test_support::bench`,
//! docs/performance.md, "Comparing two Postgres servers"). The rows read
//! on a pool of one connection of their own, which flushes its statistics
//! after each row, so only one idle settle is needed, after the history is
//! written. The erasure and rotation rows change the history and are not
//! recorded. The history is vacuumed before the reads, so its heap fetches
//! measure the vacuumed case.
#![expect(
    clippy::unwrap_used,
    reason = "integration test helpers; allow-unwrap-in-tests skips only #[test] fns and #[cfg(test)] modules"
)]

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use skilj::{CommandType, EventType, Skilj};
use skilj_core::access_control::{AccessLevel, Role, RoleAccessMapping, RoleStatus};
use skilj_core::bootstrap::ContextCreator;
use skilj_core::db::{self, Pool};
use skilj_core::event_cache::EventCache;
use skilj_core::event_store::{BoundedContext, BoundedContextStatus, Event};
use skilj_core::plugin::BoundedContextEvent;
use skilj_core::shared::{
    generate_token_id, CommandDecision, EventSpec, QueryItem, Tag, TagMapping,
};
use skilj_test_support::bench;
use std::time::{Duration, Instant};

/// Raised when what a row measures changes, so `scripts/bench/compare.mjs`
/// stops comparing it with an older commit's.
const BENCH_VERSION: u32 = 1;

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
struct AccountPayload {
    account_id: String,
    customer_id: String,
    amount: i64,
}

fn tag_mappings() -> Vec<TagMapping> {
    vec![
        TagMapping::new("account", "account_id"),
        TagMapping::new("customer", "customer_id"),
    ]
}

/// The command every stored command row is of. Its history isn't read.
struct Deposit;
enum NoHistory {}
impl BoundedContextEvent for NoHistory {
    fn try_from_event(_: &Event) -> Option<Result<Self, serde_json::Error>> {
        None
    }
}
impl CommandType for Deposit {
    type Payload = AccountPayload;
    type Event = NoHistory;
    const NAME: &'static str = "Deposit";
    fn tag_mappings() -> Vec<TagMapping> {
        tag_mappings()
    }
    fn decide(payload: &Self::Payload, _: &[Self::Event]) -> CommandDecision {
        CommandDecision::Accepted {
            events: vec![EventSpec {
                event_type: "Deposited".to_string(),
                payload: serde_json::to_value(payload).unwrap(),
            }],
        }
    }
}

struct Opened;
impl EventType for Opened {
    type Payload = AccountPayload;
    const NAME: &'static str = "Opened";
    fn tag_mappings() -> Vec<TagMapping> {
        tag_mappings()
    }
}

struct Deposited;
impl EventType for Deposited {
    type Payload = AccountPayload;
    const NAME: &'static str = "Deposited";
    fn tag_mappings() -> Vec<TagMapping> {
        tag_mappings()
    }
}

struct Withdrawn;
impl EventType for Withdrawn {
    type Payload = AccountPayload;
    const NAME: &'static str = "Withdrawn";
    fn tag_mappings() -> Vec<TagMapping> {
        tag_mappings()
    }
}

/// The long-lived account.
const HOT: &str = "acc-hot";

fn now() -> jiff::Timestamp {
    jiff::Timestamp::now()
        .round(
            jiff::TimestampRound::new()
                .smallest(jiff::Unit::Microsecond)
                .mode(jiff::RoundMode::Trunc),
        )
        .unwrap()
}

/// A bounded context with the three types registered, and its name.
async fn bounded_context(database_url: &str, pool: &Pool) -> (Skilj, String) {
    let subject = format!("subject_{}", generate_token_id());
    let role = Role {
        identity_subject_key: None,
        id: generate_token_id(),
        external_subject: subject.clone(),
        name: "Reconciliation Role".to_string(),
        superadmin: false,
        status: RoleStatus::Active,
        created_at: now(),
        revoked_at: None,
    };
    db::insert_role(pool, &role).await.unwrap();
    let name = format!("tags_{}", generate_token_id());
    let bc = BoundedContext {
        name: name.clone(),
        status: BoundedContextStatus::Active,
        created_at: now(),
        created_by: ContextCreator::SystemCreator,
        template: None,
    };
    db::insert_bounded_context(pool, &bc).await.unwrap();
    db::insert_role_access_mapping(
        pool,
        &RoleAccessMapping {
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
        },
    )
    .await
    .unwrap();
    let (skilj, _) = Skilj::builder(database_url)
        .bounded_context(name.clone())
        .event_type::<Opened>()
        .event_type::<Deposited>()
        .event_type::<Withdrawn>()
        .command_type::<Deposit>()
        .reconciliation_role(subject)
        .build()
        .await
        .unwrap();
    (skilj, name)
}

/// `events` events: every tenth of the hot account, the rest ten per
/// account; the types cycle; `customer` is `cust-` the account number
/// modulo 20,000. Sequences 1..=events. And a stored `Deposit` command per
/// event with the same tags, as a bounded context accumulates. Prints the
/// time of each phase: the events (with the tag trigger), the commands, and
/// the sequence update and vacuum.
async fn write_history(pool: &Pool, bc: &str, events: i64) {
    let schema = format!("\"bc_{bc}\"");
    let phase = |name: &str, started: Instant| {
        println!("  {name}: {:.1} s", started.elapsed().as_secs_f64());
    };
    let started = Instant::now();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "WITH g AS (SELECT s, \
            CASE WHEN s % 10 = 0 THEN '{HOT}' ELSE 'acc-' || (s / 10) END AS account, \
            'cust-' || ((s / 10) % 20000) AS customer FROM generate_series(1, $1) s) \
         INSERT INTO {schema}.events (sequence, event_type_name, payload, metadata_type, \
            metadata_version, metadata_client_id, metadata_created_at, tags, origin_kind) \
         SELECT s, (ARRAY['Opened', 'Deposited', 'Withdrawn'])[1 + s % 3], \
            json_build_object('account_id', account, 'customer_id', customer, 'amount', s)::text, \
            'event', 1, 'bench', now(), \
            jsonb_build_array(jsonb_build_object('key', 'account', 'value', account), \
                jsonb_build_object('key', 'customer', 'value', customer)), \
            'directly_created' \
         FROM g"
    )))
    .bind(events)
    .execute(pool)
    .await
    .unwrap();
    phase("events", started);
    let started = Instant::now();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {schema}.commands (external_id, command_type_name, payload, \
            metadata_type, metadata_version, metadata_client_id, metadata_created_at, \
            consistency_tags) \
         SELECT 'cmd-' || e.sequence, 'Deposit', e.payload, 'command', 1, 'bench', now(), e.tags \
         FROM {schema}.events e"
    )))
    .execute(pool)
    .await
    .unwrap();
    phase("commands", started);
    let started = Instant::now();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.sequence SET next_value = $1"
    )))
    .bind(events)
    .execute(pool)
    .await
    .unwrap();
    for table in ["events", "event_tag_refs", "event_tag_values", "commands"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "VACUUM ANALYZE {schema}.{table}"
        )))
        .execute(pool)
        .await
        .unwrap();
    }
    phase("vacuum", started);
}

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.to_string(),
        value: Some(value.to_string()),
    }
}

fn item(types: &[&str], tags: Vec<Tag>, latest: bool) -> QueryItem {
    QueryItem {
        event_types: types.iter().map(|t| t.to_string()).collect(),
        tags,
        latest: latest.then_some(1),
        snapshot: None,
    }
}

/// `runs` timings of `read`, and the events it returned.
async fn timings<F, Fut>(runs: usize, mut read: F) -> (Vec<Duration>, usize)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = usize>,
{
    let mut timings = Vec::with_capacity(runs);
    let mut found = 0;
    for _ in 0..runs {
        let started = Instant::now();
        found = read().await;
        timings.push(started.elapsed());
    }
    (timings, found)
}

/// The median of `runs` timings of `read`, and the events it returned.
async fn median<F, Fut>(runs: usize, read: F) -> (Duration, usize)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = usize>,
{
    let (mut timings, found) = timings(runs, read).await;
    timings.sort();
    (timings[runs / 2], found)
}

/// Where a recorded read row goes, and what it is measured on.
struct Reads<'a> {
    recorder: &'a bench::Recorder,
    round: usize,
    server: Option<&'a bench::ServerStats>,
    /// The one-connection pool the rows read on.
    pool: &'a Pool,
    schema: String,
}

impl Reads<'_> {
    /// Runs `read` `runs` times as the scenario `scenario`, prints its row
    /// as `name` and records it.
    async fn row<F, Fut>(&self, scenario: &str, name: &str, runs: usize, read: F)
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = usize>,
    {
        let begin = match self.server {
            Some(server) => Some(server.begin(vec![self.schema.clone()]).await),
            None => None,
        };
        let (samples, found) = timings(runs, read).await;
        let server = match (self.server, begin) {
            (Some(server), Some(begin)) => {
                let stats = server.end_flushing(begin, runs, self.pool).await;
                let parsed: serde_json::Value = serde_json::from_str(&stats).unwrap();
                assert_eq!(
                    parsed["appended_events"], 0,
                    "{scenario}: a read appended events: {stats}"
                );
                Some(stats)
            }
            _ => None,
        };
        let mut sorted = samples.clone();
        sorted.sort();
        row(name, (sorted[runs / 2], found));
        self.recorder.scenario(bench::Scenario {
            name: scenario.to_string(),
            round: self.round,
            unit: "read",
            operations: samples.len(),
            expected_operations: runs,
            elapsed: samples.iter().sum(),
            samples: &samples,
            settings: serde_json::json!({ "runs": runs, "found": found }).to_string(),
            extra: server
                .map(|server| ("server", server))
                .into_iter()
                .collect(),
        });
    }
}

fn row(name: &str, (took, found): (Duration, usize)) {
    println!(
        "{name:<44} {:>10.3} ms {found:>8} events",
        took.as_secs_f64() * 1000.0
    );
}

#[test]
#[ignore = "benchmark - run explicitly, see the module docs"]
fn tag_read_bench() {
    let recorder = bench::Recorder::from_env("tag_read_bench", BENCH_VERSION);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let database_url = skilj_test_support::database_url("skilj_tag_read_bench")
            .await
            .expect("a database: DATABASE_URL or the embedded one");
        let pool = db::connect(&database_url).await.unwrap();
        // The measured reads' own connection: its statistics can be
        // flushed at once after each row (`ServerStats::end_flushing`).
        let reads = db::connect_with(&database_url, db::PgPoolOptions::new().max_connections(1))
            .await
            .unwrap();
        db::migrate(&pool).await.unwrap();
        let events: i64 = std::env::var("SKILJ_BENCH_EVENTS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1_000_000);
        let (skilj, bc) = bounded_context(&database_url, &pool).await;
        let started = Instant::now();
        write_history(&pool, &bc, events).await;
        println!(
            "{events} events written in {:.1} s",
            started.elapsed().as_secs_f64()
        );
        let head = events;
        let server = bench::ServerStats::from_env(&pool).await;
        // The history's insert and VACUUM flushed before the first row's
        // window opens.
        if let Some(server) = &server {
            server.settle().await;
        }

        let tags = |tags: Vec<Tag>, after: Option<i64>| {
            let pool = reads.clone();
            let bc = bc.clone();
            move || {
                let pool = pool.clone();
                let bc = bc.clone();
                let tags = tags.clone();
                async move {
                    db::list_events_for_bounded_context_matching_tags(&pool, &bc, &tags, after)
                        .await
                        .unwrap()
                        .len()
                }
            }
        };
        let items = |query: Vec<QueryItem>, after: Option<i64>| {
            let pool = reads.clone();
            let bc = bc.clone();
            move || {
                let pool = pool.clone();
                let bc = bc.clone();
                let query = query.clone();
                async move {
                    db::list_events_matching_query_cached(
                        &pool,
                        &EventCache::new(0),
                        &bc,
                        &query,
                        after,
                    )
                    .await
                    .unwrap()
                    .0
                    .len()
                }
            }
        };
        let short = format!("acc-{}", events / 20);
        let all = ["Opened", "Deposited", "Withdrawn"];

        let rounds = bench::rounds(1);
        for round in 1..=rounds {
            if rounds > 1 {
                println!("--- round {round} ---");
            }
            let r = Reads {
                recorder: &recorder,
                round,
                server: server.as_ref(),
                pool: &reads,
                schema: format!("bc_{bc}"),
            };
            println!("{:<44} {:>13} {:>15}", "read", "median", "found");
            r.row("tags/short", "tags: short account", 21, tags(vec![tag("account", &short)], None))
                .await;
            r.row(
                "tags/short-2-customers",
                "tags: short account + 2 customers",
                21,
                tags(
                    vec![
                        tag("account", &short),
                        tag("customer", "cust-7"),
                        tag("customer", "cust-8"),
                    ],
                    None,
                ),
            )
            .await;
            r.row("tags/hot", "tags: hot account, whole history", 5, tags(vec![tag("account", HOT)], None))
                .await;
            r.row(
                "tags/hot-after",
                "tags: hot account, after head - 100",
                21,
                tags(vec![tag("account", HOT)], Some(head - 100)),
            )
            .await;
            r.row(
                "tags/short-after",
                "tags: short account, after head - 100",
                21,
                tags(vec![tag("account", &short)], Some(head - 100)),
            )
            .await;
            r.row(
                "items/short",
                "items: short account, no types",
                21,
                items(vec![item(&[], vec![tag("account", &short)], false)], None),
            )
            .await;
            r.row(
                "items/hot-latest",
                "items: hot account, no types, latest",
                21,
                items(vec![item(&[], vec![tag("account", HOT)], true)], None),
            )
            .await;
            r.row(
                "items/hot-latest-all",
                "items: hot account, all types, latest",
                21,
                items(vec![item(&all, vec![tag("account", HOT)], true)], None),
            )
            .await;
            r.row(
                "items/hot-after",
                "items: hot account, no types, after head - 100",
                21,
                items(vec![item(&[], vec![tag("account", HOT)], false)], Some(head - 100)),
            )
            .await;
        }

        // The blind-tag rewrites, once each: a blind `customer` constraint
        // erased with its account.
        let schema = format!("\"bc_{bc}\"");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {schema}.blind_tags (tag_key, normalizer_version, key_generation, \
             erasure, registered_at) VALUES ('customer', 1, 0, \
             '{{\"kind\": \"with_subject\", \"subject_key\": \"account\", \"subject_tag\": \"account\"}}', \
             now())"
        )))
        .execute(&pool)
        .await
        .unwrap();
        // Five accounts each, a different five per row.
        let erase = |first: i64| {
            let pool = pool.clone();
            let bc = bc.clone();
            let mut next = first;
            move || {
                let pool = pool.clone();
                let bc = bc.clone();
                let account = format!("acc-{next}");
                next += 1;
                async move {
                    db::forget_subject_in_blind_tags(&pool, &bc, "account", &account)
                        .await
                        .unwrap() as usize
                }
            }
        };
        row(
            "erasure: one account's blind tag",
            median(5, erase(events / 20)).await,
        );
        // Whether an index on the commands' tags would pay: the same, with one.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE INDEX commands_by_tags ON {schema}.commands \
             USING GIN (consistency_tags jsonb_path_ops)"
        )))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("ANALYZE {schema}.commands")))
            .execute(&pool)
            .await
            .unwrap();
        row(
            "erasure: the same, commands GIN-indexed",
            median(5, erase(events / 20 + 100)).await,
        );
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP INDEX {schema}.commands_by_tags"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let started = Instant::now();
        let wrap = |t: &str| -> skilj_core::error::Result<String> { Ok(format!("{t}'")) };
        assert!(db::rotate_blind_tag(&pool, &bc, "customer", 0, &wrap, "fingerprint")
            .await
            .unwrap());
        row(
            "rotation: every customer tag",
            (started.elapsed(), events as usize),
        );

        recorder.complete(
            serde_json::json!({
                "postgres": serde_json::from_str::<serde_json::Value>(&bench::postgres_settings(&pool).await).unwrap(),
                "rounds": rounds,
                "events": events,
                "warmup": "none: each row's runs read the same vacuumed history; the first run is not discarded",
                "boundary": "db::list_events_for_bounded_context_matching_tags and db::list_events_matching_query_cached with an empty event cache, on a one-connection pool",
            })
            .to_string(),
        );
        skilj.shutdown(Duration::from_secs(10)).await;
    });
}
