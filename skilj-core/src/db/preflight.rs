//! The database side of [`crate::preflight`]: the read-only checks behind
//! `inspect`, the schema compatibility guard and record, and the shape of
//! a bounded context's schema (docs/architecture.md §249).

use super::routes::PARKED_DELIVERIES_OCCURRENCE_INDEX;
use super::{schema_ident, Pool};
use crate::access_trail::{access_event_type, fold_access_events, AccessEventKind};
use crate::bootstrap::{ContextCreator, ADMIN_BOUNDED_CONTEXT_NAME};
use crate::encryption::trail::{master_key_event_type, MasterKeyEventKind};
use crate::event_store::{BoundedContext, BoundedContextStatus};
use crate::preflight::{
    AdminContext, BoundedContextReport, Compatibility, EpochState, GlobalMigrations,
    InspectOptions, PendingMigration, PreflightReport, RecordedLevel, Refusal, Rewrite, RowCount,
    TableLock, Unknown, Verdict, MIN_COMPATIBLE_SCHEMA_LEVEL, REPORT_FORMAT, SCHEMA_LEVEL,
};
use jiff::Timestamp;
use sqlx::migrate::Migrator;
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet};

/// The embedded global migrations. `ignore_missing`: a migration this
/// binary doesn't know - one a newer release applied - is no longer
/// refused by sqlx itself; [`check_schema_compatibility`] decides instead,
/// from what that newer release recorded (docs/architecture.md §249).
pub(super) fn migrator() -> Migrator {
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.set_ignore_missing(true);
    migrator
}

/// The shape a bounded context's schema has once startup has patched it,
/// as [`bounded_context_shape`] describes it, recorded from a freshly
/// provisioned one. `skilj/tests/startup_bounded_contexts.rs` checks it
/// against a new bounded context, and re-records it with
/// `SKILJ_RECORD_SHAPE=1`.
///
/// A function whose body differs between PostgreSQL majors has its hash
/// for each: the line ends in one or more ` N:<hash>` tokens, each meaning
/// "from major N on, the hash is `<hash>`" (`function index_event_tags()
/// fa539b837bd6 19:aefe4c37f131`, docs/architecture.md §249, §268).
/// [`expected_bounded_context_shape`] resolves them for one major.
pub const EXPECTED_BOUNDED_CONTEXT_SHAPE: &str = include_str!("sql/bounded_context_shape.txt");

/// The lines of [`EXPECTED_BOUNDED_CONTEXT_SHAPE`] for a server of `major`,
/// with each function's hash for that major and the per-major tokens
/// taken out: what [`bounded_context_shape`] gives for an up-to-date
/// bounded context on that server. `crate::preflight::inspect` compares
/// against it for the major it runs on.
///
/// # Panics
///
/// When the recorded shape has a malformed per-major token, which its unit
/// test rules out for the shape this crate is built with.
pub fn expected_bounded_context_shape(major: u32) -> Vec<String> {
    match shape_for_major(EXPECTED_BOUNDED_CONTEXT_SHAPE, major) {
        Ok(lines) => lines,
        Err(err) => panic!("sql/bounded_context_shape.txt: {err}"),
    }
}

/// A shape line's per-major hashes, `(N, hash)`.
type MajorTokens<'l> = Vec<(u32, &'l str)>;

/// One line of a recorded shape split into the line without its per-major
/// tokens and the tokens, `(N, hash)`, in the order they appear. Tokens are
/// read from the end of the line, and only a function line may have them;
/// ` <digits>:<12 lowercase hex digits>` is their only form, and a word with
/// a `:` in it that isn't one is an error.
fn split_major_tokens(line: &str) -> Result<(&str, MajorTokens<'_>), String> {
    let is_hash =
        |h: &str| h.len() == 12 && h.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let mut base = line;
    let mut tokens = Vec::new();
    while let Some((rest, word)) = base.rsplit_once(' ') {
        let Some((major, hash)) = word.split_once(':') else {
            break;
        };
        if !line.starts_with("function ") {
            return Err(format!(
                "a per-major hash on a line that isn't a function's: {line}"
            ));
        }
        let major = match major.parse::<u32>() {
            Ok(n) if major.bytes().all(|b| b.is_ascii_digit()) && is_hash(hash) => n,
            _ => return Err(format!("a malformed per-major hash `{word}`: {line}")),
        };
        if tokens.iter().any(|(n, _)| *n == major) {
            return Err(format!("two hashes for major {major}: {line}"));
        }
        tokens.push((major, hash));
        base = rest;
    }
    tokens.reverse();
    if !tokens.is_empty() && !base.rsplit_once(' ').is_some_and(|(_, h)| is_hash(h)) {
        return Err(format!("per-major hashes without a base hash: {line}"));
    }
    Ok((base, tokens))
}

/// The base hash of a function line split by [`split_major_tokens`],
/// and the line without it.
fn split_hash(base: &str) -> (&str, &str) {
    base.rsplit_once(' ').unwrap_or((base, ""))
}

/// The lines of a recorded shape (comments and blank lines left out) as
/// they are on a server of `major`: on each function line, the hash of the
/// highest token `N <= major`, or the base hash when there is none, and no
/// tokens.
fn shape_for_major(recorded: &str, major: u32) -> Result<Vec<String>, String> {
    let mut lines = Vec::new();
    for line in recorded
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let (base, tokens) = split_major_tokens(line)?;
        let resolved = tokens
            .iter()
            .filter(|(n, _)| *n <= major)
            .max_by_key(|(n, _)| *n);
        lines.push(match resolved {
            Some((_, hash)) => format!("{} {hash}", split_hash(base).0),
            None => base.to_string(),
        });
    }
    Ok(lines)
}

/// What `SKILJ_RECORD_SHAPE=1` writes, without the comment header: the
/// recorded shape `recorded` updated with `fresh`, a freshly provisioned
/// bounded context's [`bounded_context_shape`] on a server of `major`.
///
/// Below [`DO_SELECT_MAJOR`](super::DO_SELECT_MAJOR) it is `fresh`, with
/// each function line's per-major tokens carried over from `recorded`. On
/// that major or later only those tokens change: for each function, a
/// fresh hash equal to the base hash drops the ` 19:` token, and any other
/// sets it to the fresh hash. Anything else that differs is an error that
/// says to record on PostgreSQL 15-18 first. For
/// `skilj/tests/startup_bounded_contexts.rs` (docs/architecture.md §249).
pub fn record_bounded_context_shape(
    recorded: &str,
    fresh: &[String],
    major: u32,
) -> Result<Vec<String>, String> {
    let token_major = super::DO_SELECT_MAJOR;
    let mut old: BTreeMap<String, (String, Vec<(u32, String)>)> = BTreeMap::new();
    for line in recorded
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let (base, tokens) = split_major_tokens(line)?;
        let tokens = tokens
            .into_iter()
            .map(|(n, h)| (n, h.to_string()))
            .collect();
        old.insert(shape_key(base).to_string(), (base.to_string(), tokens));
    }
    let with_tokens = |base: &str, tokens: &[(u32, String)]| {
        let mut line = base.to_string();
        for (n, hash) in tokens {
            line.push_str(&format!(" {n}:{hash}"));
        }
        line
    };
    if major < token_major {
        let mut lines: Vec<String> = fresh
            .iter()
            .map(|line| match old.get(shape_key(line)) {
                Some((_, tokens)) if line.starts_with("function ") => with_tokens(line, tokens),
                _ => line.clone(),
            })
            .collect();
        lines.sort();
        return Ok(lines);
    }
    let resolved = shape_for_major(recorded, major)?;
    let fresh_keys: BTreeMap<&str, &str> =
        fresh.iter().map(|l| (shape_key(l), l.as_str())).collect();
    let mut differ: Vec<String> = Vec::new();
    for line in &resolved {
        match fresh_keys.get(shape_key(line)) {
            None => differ.push(format!("recorded, not provisioned: {line}")),
            Some(f) if !line.starts_with("function ") && f != line => {
                differ.push(format!("recorded {line}, provisioned {f}"));
            }
            Some(_) => {}
        }
    }
    for line in fresh {
        if !old.contains_key(shape_key(line)) {
            differ.push(format!("not recorded: {line}"));
        }
    }
    if !differ.is_empty() {
        return Err(format!(
            "on PostgreSQL {major} only a function's hash for {token_major} on is recorded, \
             and these lines differ; record on PostgreSQL 15-18 first:\n{}",
            differ.join("\n")
        ));
    }
    let mut lines = Vec::new();
    for (key, (base, mut tokens)) in old {
        if let Some(fresh_hash) = fresh_keys
            .get(key.as_str())
            .filter(|_| base.starts_with("function "))
            .map(|f| split_hash(f).1)
        {
            tokens.retain(|(n, _)| *n != token_major);
            if fresh_hash != split_hash(&base).1 {
                tokens.push((token_major, fresh_hash.to_string()));
                tokens.sort();
            }
        }
        lines.push(with_tokens(&base, &tokens));
    }
    lines.sort();
    Ok(lines)
}

/// Columns startup leaves to their first use: `registered_by_version` is
/// added by the first registration from a versioned instance (§104).
fn is_lazy(line: &str) -> bool {
    [
        "column event_types.registered_by_version ",
        "column command_types.registered_by_version ",
        "column projections.registered_by_version ",
    ]
    .iter()
    .any(|prefix| line.starts_with(prefix))
}

/// One line per table, view, column, index, constraint, trigger and
/// function in the bounded context's schema, sorted, with nothing in them
/// that differs between two bounded contexts or between the supported
/// Postgres majors: names, column types and nullability, constraint kinds
/// (`NOT NULL` constraints, catalogued from Postgres 18, left out), and a
/// function's body and sorted non-null configuration settings (`proconfig`)
/// as a hash with the schema's name taken out. Empty when
/// the schema doesn't exist. A function whose body is chosen by the
/// server's major (`index_event_tags()`, docs/architecture.md §268) hashes
/// differently per major; [`EXPECTED_BOUNDED_CONTEXT_SHAPE`] records a hash
/// for each.
pub async fn bounded_context_shape(
    conn: &mut PgConnection,
    bounded_context: &str,
) -> crate::error::Result<Vec<String>> {
    let raw = format!("bc_{bounded_context}");
    let quoted = schema_ident(bounded_context);
    let lines: Vec<(String,)> = sqlx::query_as(
        "WITH ns AS (SELECT oid FROM pg_namespace WHERE nspname = $1) \
         SELECT CASE c.relkind WHEN 'v' THEN 'view ' ELSE 'table ' END || c.relname \
           FROM pg_class c WHERE c.relnamespace = (SELECT oid FROM ns) \
           AND c.relkind IN ('r', 'p', 'v') \
         UNION ALL \
         SELECT 'replica identity full on event_tag_refs' FROM pg_class c
           WHERE c.relnamespace = (SELECT oid FROM ns) AND c.relname = 'event_tag_refs'
           AND c.relreplident = 'f' \
         UNION ALL \
         SELECT 'column ' || c.relname || '.' || a.attname || ' ' \
             || format_type(a.atttypid, a.atttypmod) \
             || CASE WHEN a.attnotnull THEN ' not null' ELSE ' null' END \
             || CASE WHEN a.attstorage = t.typstorage THEN '' \
                     WHEN a.attstorage = 'p' THEN ' storage plain' \
                     WHEN a.attstorage = 'e' THEN ' storage external' \
                     WHEN a.attstorage = 'm' THEN ' storage main' \
                     WHEN a.attstorage = 'x' THEN ' storage extended' \
                     ELSE '' END \
           FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
           JOIN pg_type t ON t.oid = a.atttypid \
           WHERE c.relnamespace = (SELECT oid FROM ns) AND c.relkind IN ('r', 'p', 'v') \
           AND a.attnum > 0 AND NOT a.attisdropped \
         UNION ALL \
         SELECT 'index ' || i.relname || ' on ' || t.relname \
           FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid \
           JOIN pg_class t ON t.oid = x.indrelid \
           WHERE t.relnamespace = (SELECT oid FROM ns) \
         UNION ALL \
         SELECT 'constraint ' || con.conname || ' on ' || c.relname || ' (' || con.contype::text || ')'
             || CASE WHEN NOT con.convalidated AND con.contype = 'c'
                         AND (con.conname = ANY($3)
                              OR (c.relname = 'sequence' AND con.conname = 'sequence_id_check'))
                     THEN ' unvalidated' ELSE '' END \
           FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid \
           WHERE c.relnamespace = (SELECT oid FROM ns) AND con.contype <> 'n' \
         UNION ALL \
         SELECT 'trigger ' || t.tgname || ' on ' || c.relname \
           FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid \
           WHERE c.relnamespace = (SELECT oid FROM ns) AND NOT t.tgisinternal \
         UNION ALL \
         SELECT 'function ' || p.proname || '(' || pg_get_function_identity_arguments(p.oid) \
             || ') ' || left(md5(replace(replace(p.prosrc, $2, '@SCHEMA@'), $1, '@SCHEMA@') \
                 || COALESCE(chr(10) || 'proconfig:' || (SELECT string_agg(c, ',' ORDER BY c) FROM unnest(p.proconfig) AS c), '')), 12) \
           FROM pg_proc p WHERE p.pronamespace = (SELECT oid FROM ns)",
    )
    .bind(&raw)
    .bind(&quoted)
    .bind(super::STATUS_CHECKS.map(|(_, name, _)| name).as_slice())
    .fetch_all(&mut *conn)
    .await?;
    let mut lines: Vec<String> = lines.into_iter().map(|(line,)| line).collect();
    // docs/architecture.md §256: an index built concurrently is marked by
    // its catalog state - ` invalid` when an interrupted build left it so,
    // ` foreign` when what sits under the name isn't the index this
    // release creates - so the diff can tell work startup does from an
    // operator's object it leaves alone. Columns only: no deparsing, so no
    // table lock.
    if lines.iter().any(|l| concurrent_index_name(l).is_some()) {
        let states = super::IndexStates::for_schema(conn, &raw).await?;
        for line in &mut lines {
            if let Some(spec) = concurrent_index_name(line) {
                match states.get(&raw, &spec) {
                    super::IndexState::Invalid => line.push_str(" invalid"),
                    super::IndexState::Foreign => line.push_str(" foreign"),
                    super::IndexState::Valid | super::IndexState::Absent => {}
                }
            }
        }
    }
    lines.sort();
    Ok(lines)
}

/// The managed or replaced index a shape line `index <name> on <table>`
/// names, whatever the table.
fn concurrent_index_name(line: &str) -> Option<super::concurrent_indexes::IndexSpec> {
    let name = line.strip_prefix("index ")?.split(' ').next()?;
    super::MANAGED_INDEXES
        .iter()
        .flat_map(|(managed, replaced)| std::iter::once(*managed).chain(*replaced))
        .find(|spec| spec.name == name)
}

/// The shape line of a valid `spec` on its table.
fn index_line(spec: &super::concurrent_indexes::IndexSpec) -> String {
    format!("index {} on {}", spec.name, spec.table)
}

/// The key of a shape line: a function's line without its body hash, a
/// check constraint without its unvalidated suffix, or a column without a
/// non-default storage suffix, so a changed body, validation state, or
/// storage strategy is told apart from a missing object.
fn shape_key(line: &str) -> &str {
    if let Some(key) = line.strip_suffix(" unvalidated") {
        return key;
    }
    if line.starts_with("column ") {
        for suffix in [
            " storage plain",
            " storage external",
            " storage main",
            " storage extended",
        ] {
            if let Some(key) = line.strip_suffix(suffix) {
                return key;
            }
        }
        return line;
    }
    if line.starts_with("function ") {
        line.rsplit_once(' ').map_or(line, |(key, _)| key)
    } else {
        line
    }
}

/// What a bounded context's actual shape lacks, has in addition, or has
/// differently, against the expected one.
pub(crate) struct ShapeDiff {
    pub missing: Vec<String>,
    pub outdated: Vec<String>,
    pub unexpected: Vec<String>,
    pub drops: Vec<String>,
    pub lazy: Vec<String>,
}

/// Objects of older releases a patch removes: the GIN index tag reads
/// went through before `event_tags` (§210, dropped concurrently), the
/// narrower parked-delivery index (§64), and the `event_tags` table the
/// tag dictionary's view replaces (§245).
fn is_known_drop(key: &str) -> bool {
    key == "index events_by_tags on events"
        || key
            == format!(
                "index {} on parked_deliveries",
                super::routes::PARKED_DELIVERIES_LEGACY_DEDUP_INDEX
            )
        || key == "table event_tags"
}

pub(crate) fn diff_shape(expected: &[&str], actual: &[String]) -> ShapeDiff {
    let expected_keys: BTreeMap<&str, &str> = expected.iter().map(|l| (shape_key(l), *l)).collect();
    let actual_keys: BTreeMap<&str, &str> =
        actual.iter().map(|l| (shape_key(l), l.as_str())).collect();
    let mut diff = ShapeDiff {
        missing: Vec::new(),
        outdated: Vec::new(),
        unexpected: Vec::new(),
        drops: Vec::new(),
        lazy: Vec::new(),
    };
    // docs/architecture.md §256: concurrent index work - a managed index
    // to build or rebuild, a replaced one to drop once it is - is `lazy`:
    // reported, with its lock, but no reason to refuse, because startup in
    // default mode and the background task in either mode do it without
    // blocking writes. A foreign object under either name is `unexpected`.
    let foreign = |spec: &super::concurrent_indexes::IndexSpec| {
        actual_keys
            .keys()
            .any(|k| k.starts_with(&format!("index {} on ", spec.name)) && k.ends_with(" foreign"))
    };
    let mut handled: BTreeSet<String> = BTreeSet::new();
    for (managed, replaced) in super::MANAGED_INDEXES {
        let line = index_line(managed);
        if !expected_keys.contains_key(line.as_str()) {
            continue;
        }
        handled.insert(line.clone());
        let work = if *managed == super::concurrent_indexes::OPEN_PROPOSAL_INDEX {
            &mut diff.missing
        } else {
            &mut diff.lazy
        };
        let invalid = format!("{line} invalid");
        if actual_keys.contains_key(line.as_str()) {
            // Valid: only the replaced index may be left to drop.
        } else if actual_keys.contains_key(invalid.as_str()) {
            work.push(invalid.clone());
            handled.insert(invalid);
        } else if !foreign(managed) {
            work.push(line.clone());
        }
        if let Some(replaced) = replaced {
            let old = index_line(replaced);
            for key in [old.clone(), format!("{old} invalid")] {
                if actual_keys.contains_key(key.as_str()) && !foreign(managed) {
                    diff.lazy.push(key.clone());
                    handled.insert(key);
                }
            }
        }
    }
    for (key, line) in &expected_keys {
        if handled.contains(*key) {
            continue;
        }
        match actual_keys.get(key) {
            None if is_lazy(line) => diff.lazy.push(key.to_string()),
            None => diff.missing.push(key.to_string()),
            // Startup only patches storage on columns named by
            // `storage_shape_line` (currently `blob_bytes.bytes`). Manual
            // storage drift on any other column stays in `unexpected` so it
            // does not strand the bounded context in permanent UpgradeNeeded.
            Some(actual)
                if actual != line
                    && line.starts_with("column ")
                    && crate::preflight::storage_shape_line(key).is_none() =>
            {
                diff.unexpected.push((*actual).to_string());
            }
            Some(actual) if actual != line => diff.outdated.push(key.to_string()),
            Some(_) => {}
        }
    }
    for key in actual_keys.keys() {
        if expected_keys.contains_key(key) || handled.contains(*key) {
            continue;
        }
        if is_known_drop(key) {
            diff.drops.push(key.to_string());
        } else {
            diff.unexpected.push(key.to_string());
        }
    }
    diff
}

async fn relation_exists(conn: &mut PgConnection, name: &str) -> crate::error::Result<bool> {
    Ok(
        sqlx::query_scalar::<_, bool>("SELECT to_regclass($1) IS NOT NULL")
            .bind(name)
            .fetch_one(&mut *conn)
            .await?,
    )
}

/// The recorded compatibility row, when the table and the row exist.
async fn recorded_level(conn: &mut PgConnection) -> crate::error::Result<Option<RecordedLevel>> {
    if !relation_exists(conn, "skilj_schema_compatibility").await? {
        return Ok(None);
    }
    let row: Option<(i64, i64, String, jiff_sqlx::Timestamp)> = sqlx::query_as(
        "SELECT level, min_compatible_level, upgraded_by, upgraded_at \
         FROM skilj_schema_compatibility WHERE id = 1",
    )
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(
        |(level, min_compatible_level, upgraded_by, upgraded_at)| RecordedLevel {
            level,
            min_compatible_level,
            upgraded_by,
            upgraded_at: upgraded_at.to_jiff(),
        },
    ))
}

/// Versions of migrations recorded as applied that this binary doesn't
/// embed.
async fn applied_migrations(
    conn: &mut PgConnection,
) -> crate::error::Result<Vec<(i64, bool, Vec<u8>)>> {
    if !relation_exists(conn, "_sqlx_migrations").await? {
        return Ok(Vec::new());
    }
    Ok(
        sqlx::query_as("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&mut *conn)
            .await?,
    )
}

/// Why this binary must not run against the database, if it mustn't: a
/// newer release recorded a level this one is too old for, or applied
/// migrations this one doesn't know without recording that it may
/// (docs/architecture.md §249).
fn compatibility_refusal(
    recorded: Option<&RecordedLevel>,
    unknown_migrations: &[i64],
) -> Option<crate::error::Error> {
    match recorded {
        Some(r) if r.min_compatible_level > SCHEMA_LEVEL => {
            Some(crate::error::Error::SchemaTooNew {
                level: SCHEMA_LEVEL,
                min_compatible_level: r.min_compatible_level,
                upgraded_by: r.upgraded_by.clone(),
            })
        }
        Some(_) => None,
        None => unknown_migrations
            .first()
            .map(|first| crate::error::Error::SchemaTooNew {
                level: SCHEMA_LEVEL,
                min_compatible_level: i64::MAX,
                upgraded_by: format!(
                    "a release that applied migration {first} and recorded no compatibility level"
                ),
            }),
    }
}

/// Refuses with `schema_too_new` when the database was upgraded by a
/// release that doesn't declare this one compatible. Runs before the
/// migrations (docs/architecture.md §249).
pub(crate) async fn check_schema_compatibility(pool: &Pool) -> crate::error::Result<()> {
    let mut conn = pool.acquire().await?;
    let recorded = recorded_level(&mut conn).await?;
    let known: BTreeSet<i64> = migrator().iter().map(|m| m.version).collect();
    let unknown: Vec<i64> = applied_migrations(&mut conn)
        .await?
        .into_iter()
        .map(|(version, _, _)| version)
        .filter(|v| !known.contains(v))
        .collect();
    match compatibility_refusal(recorded.as_ref(), &unknown) {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Records this binary's schema level once every bounded context has been
/// patched to it. Never lowers a recorded level: an older (compatible)
/// binary leaves a newer one's record as it is.
pub async fn record_schema_level(pool: &Pool) -> crate::error::Result<()> {
    sqlx::query(
        "INSERT INTO skilj_schema_compatibility \
             (id, level, min_compatible_level, upgraded_by, upgraded_at) \
         VALUES (1, $1, $2, $3, now()) \
         ON CONFLICT (id) DO UPDATE SET level = EXCLUDED.level, \
             min_compatible_level = EXCLUDED.min_compatible_level, \
             upgraded_by = EXCLUDED.upgraded_by, upgraded_at = EXCLUDED.upgraded_at \
         WHERE skilj_schema_compatibility.level < EXCLUDED.level
            OR (skilj_schema_compatibility.level = EXCLUDED.level
                AND skilj_schema_compatibility.min_compatible_level < EXCLUDED.min_compatible_level)",
    )
    .bind(SCHEMA_LEVEL)
    .bind(MIN_COMPATIBLE_SCHEMA_LEVEL)
    .bind(env!("CARGO_PKG_VERSION"))
    .execute(pool)
    .await?;
    Ok(())
}

async fn row_count(
    conn: &mut PgConnection,
    bounded_context: &str,
    table: &str,
    exact: bool,
) -> crate::error::Result<RowCount> {
    if exact {
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.\"{}\"",
            schema_ident(bounded_context),
            table.replace('"', "\"\"")
        )))
        .fetch_one(&mut *conn)
        .await?;
        return Ok(RowCount {
            value: Some(count),
            exact: true,
        });
    }
    // -1 until the table was first vacuumed or analyzed.
    let estimate: Option<f32> = sqlx::query_scalar(
        "SELECT c.reltuples FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1 AND c.relname = $2",
    )
    .bind(format!("bc_{bounded_context}"))
    .bind(table)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(RowCount {
        value: estimate.filter(|e| *e >= 0.0).map(|e| e as i64),
        exact: false,
    })
}

fn shape_has_issue(diff: &ShapeDiff, key: &str) -> bool {
    diff.missing.iter().any(|l| l == key) || diff.outdated.iter().any(|l| l == key)
}

/// The patches that rewrite or delete rows, or hold a lock that blocks
/// writes while they work through a table, and whether each still has
/// work to do here.
async fn rewrites(
    conn: &mut PgConnection,
    bounded_context: &str,
    tables: &BTreeSet<String>,
    diff: &ShapeDiff,
    exact: bool,
) -> crate::error::Result<Vec<Rewrite>> {
    let raw = format!("bc_{bounded_context}");
    let mut rewrites = Vec::new();

    if tables.contains("events") {
        let event_tags_kind: Option<String> = sqlx::query_scalar(
            "SELECT c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = 'event_tags'",
        )
        .bind(&raw)
        .fetch_optional(&mut *conn)
        .await?;
        if event_tags_kind.as_deref() != Some("v") {
            rewrites.push(Rewrite {
                name: "tag_dictionary".into(),
                table: "events".into(),
                lock: "SHARE ROW EXCLUSIVE".into(),
                blocks: "event writes, while every event's tags are indexed".into(),
                rows: row_count(conn, bounded_context, "events", exact).await?,
            });
        }
        let guards: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND NOT t.tgisinternal AND \
             ((c.relname = 'events' AND t.tgname = 'protect_external_source') OR \
              (c.relname = 'event_types' AND t.tgname = 'protect_existing_external_sources'))",
        )
        .bind(&raw)
        .fetch_one(&mut *conn)
        .await?;
        if guards != 2 {
            rewrites.push(Rewrite {
                name: "source_content_scrub".into(),
                table: "events".into(),
                lock: "SHARE ROW EXCLUSIVE".into(),
                blocks: "event writes and type registration, while protected external \
                         source content is replaced by [redacted]"
                    .into(),
                rows: row_count(conn, bounded_context, "events", exact).await?,
            });
        }
    }

    if tables.contains("parked_deliveries") {
        let has_current: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = $1 AND indexname = $2)",
        )
        .bind(&raw)
        .bind(PARKED_DELIVERIES_OCCURRENCE_INDEX)
        .fetch_one(&mut *conn)
        .await?;
        if !has_current {
            rewrites.push(Rewrite {
                name: "parked_delivery_dedupe".into(),
                table: "parked_deliveries".into(),
                lock: "SHARE".into(),
                blocks: format!(
                    "parked-delivery writes, while duplicates are deleted (all but the newest) \
                     and {PARKED_DELIVERIES_OCCURRENCE_INDEX} is built"
                ),
                rows: row_count(conn, bounded_context, "parked_deliveries", exact).await?,
            });
        }
        // Dropping the legacy index alone, once the current one exists, is
        // an index drop like any other: listed under `unexpected`.
        if !tables.contains("parked_delivery_tags")
            || shape_has_issue(diff, "column parked_deliveries.tags jsonb not null")
            || shape_has_issue(
                diff,
                "trigger parked_deliveries_sync_tags on parked_deliveries",
            )
            || shape_has_issue(
                diff,
                "function extract_plain_tags(tag_mappings jsonb, payload_text text)",
            )
            || shape_has_issue(diff, "function sync_parked_delivery_tags()")
        {
            rewrites.push(Rewrite {
                name: "parked_delivery_scoping_tags".into(),
                table: "parked_deliveries".into(),
                lock: "SHARE ROW EXCLUSIVE".into(),
                blocks: "parked-delivery writes, while existing parked deliveries' scoping tags are backfilled and indexed".into(),
                rows: row_count(conn, bounded_context, "parked_deliveries", exact).await?,
            });
        }
    }

    if tables.contains("command_proposals")
        && (!tables.contains("command_proposal_tags")
            || shape_has_issue(diff, "column command_proposals.tags jsonb not null")
            || shape_has_issue(
                diff,
                "trigger command_proposals_sync_tags on command_proposals",
            )
            || shape_has_issue(
                diff,
                "function extract_plain_tags(tag_mappings jsonb, payload_text text)",
            ))
    {
        rewrites.push(Rewrite {
            name: "command_proposal_scoping_tags".into(),
            table: "command_proposals".into(),
            lock: "SHARE ROW EXCLUSIVE".into(),
            blocks:
                "proposal writes, while existing proposals' scoping tags are backfilled and indexed"
                    .into(),
            rows: row_count(conn, bounded_context, "command_proposals", exact).await?,
        });
    }

    if tables.contains("idempotency_keys") {
        let scoped: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.key_column_usage \
             WHERE table_schema = $1 AND table_name = 'idempotency_keys' \
             AND constraint_name = 'idempotency_keys_pkey' AND column_name = 'client_id')",
        )
        .bind(&raw)
        .fetch_one(&mut *conn)
        .await?;
        if !scoped {
            rewrites.push(Rewrite {
                name: "idempotency_key_rescope".into(),
                table: "idempotency_keys".into(),
                lock: "ACCESS EXCLUSIVE".into(),
                blocks: "commands with an idempotency key, while the primary key is rebuilt".into(),
                rows: row_count(conn, bounded_context, "idempotency_keys", exact).await?,
            });
        }
    }
    Ok(rewrites)
}

/// The table, and what is done, for a `lazy` line that is concurrent
/// index work (docs/architecture.md §256): a managed index to build or
/// rebuild, a replaced one to drop. `None` for any other line.
pub(crate) fn concurrent_index_work(line: &str) -> Option<(&'static str, String)> {
    let (line, invalid) = match line.strip_suffix(" invalid") {
        Some(base) => (base, true),
        None => (line, false),
    };
    for (managed, replaced) in super::MANAGED_INDEXES {
        if line == index_line(managed) {
            let what = if invalid {
                format!(
                    "rebuilds index {} concurrently (a build was interrupted)",
                    managed.name
                )
            } else {
                format!("builds index {} concurrently", managed.name)
            };
            return Some((managed.table, what));
        }
        if let Some(replaced) = replaced {
            if line == index_line(replaced) {
                return Some((
                    replaced.table,
                    format!("drops index {} concurrently", replaced.name),
                ));
            }
        }
    }
    None
}

/// How strongly a lock mode blocks: the strongest one taken on a table is
/// the one reported.
fn lock_rank(mode: &str) -> u8 {
    match mode {
        "ACCESS EXCLUSIVE" => 3,
        "SHARE" => 2,
        _ => 1,
    }
}

/// The table locks the missing columns, indexes and constraints take, and
/// the concurrent index work among the `lazy` lines (`SHARE UPDATE
/// EXCLUSIVE`, which lets writes go on), one entry per table, the
/// strongest lock first named.
async fn ddl_locks(
    conn: &mut PgConnection,
    bounded_context: &str,
    diff: &ShapeDiff,
    tables: &BTreeSet<String>,
    exact: bool,
) -> crate::error::Result<Vec<TableLock>> {
    // table -> (strongest mode, what is added, concurrent work)
    let mut by_table: BTreeMap<String, (&'static str, Vec<String>, Vec<String>)> = BTreeMap::new();
    let mut note = |table: &str, mode: &'static str, add: Option<String>, work: Option<String>| {
        // A table that is itself missing is created with all of it.
        if !tables.contains(table) {
            return;
        }
        let entry = by_table
            .entry(table.to_string())
            .or_insert((mode, Vec::new(), Vec::new()));
        if lock_rank(mode) > lock_rank(entry.0) {
            entry.0 = mode;
        }
        entry.1.extend(add);
        entry.2.extend(work);
    };
    for line in &diff.missing {
        if line == "replica identity full on event_tag_refs" {
            note(
                "event_tag_refs",
                "ACCESS EXCLUSIVE",
                None,
                Some("sets replica identity FULL".into()),
            );
        } else if let Some((table, what)) = concurrent_index_work(line) {
            note(table, "SHARE UPDATE EXCLUSIVE", None, Some(what));
        } else if let Some(rest) = line.strip_prefix("column ") {
            let column = rest.split(' ').next().unwrap_or(rest);
            let Some((table, name)) = column.split_once('.') else {
                continue;
            };
            note(
                table,
                "ACCESS EXCLUSIVE",
                Some(format!("column {name}")),
                None,
            );
        } else if let Some(rest) = line.strip_prefix("index ") {
            let Some((name, table)) = rest.split_once(" on ") else {
                continue;
            };
            note(table, "SHARE", Some(format!("index {name}")), None);
        } else if let Some(rest) = line.strip_prefix("constraint ") {
            let Some((name, rest)) = rest.split_once(" on ") else {
                continue;
            };
            let table = rest.split(' ').next().unwrap_or(rest);
            note(
                table,
                "ACCESS EXCLUSIVE",
                Some(format!("constraint {name}")),
                super::STATUS_CHECKS
                    .iter()
                    .any(|(managed_table, managed_name, _)| {
                        table == *managed_table && name == *managed_name
                    })
                    .then(|| format!("validates constraint {name} under SHARE UPDATE EXCLUSIVE")),
            );
        }
    }
    for line in &diff.outdated {
        if let Some((name, table)) = crate::preflight::check_shape_line(line) {
            let mode = if table == "sequence" {
                "ACCESS EXCLUSIVE"
            } else {
                "SHARE UPDATE EXCLUSIVE"
            };
            note(
                table,
                mode,
                None,
                Some(format!("validates constraint {name}")),
            );
        } else if let Some((table, column)) = crate::preflight::storage_shape_line(line) {
            // PostgreSQL acquires AccessExclusiveLock for ALTER COLUMN ... SET
            // STORAGE (confirmed live on PostgreSQL 19.0 via pg_locks), though
            // the change is metadata-only and does not rewrite existing rows.
            note(
                table,
                "ACCESS EXCLUSIVE",
                None,
                Some(format!("sets storage external on column {column}")),
            );
        }
    }
    for line in &diff.lazy {
        if let Some((table, what)) = concurrent_index_work(line) {
            note(table, "SHARE UPDATE EXCLUSIVE", None, Some(what));
        }
    }
    let mut locks = Vec::new();
    for (table, (mode, adds, work)) in by_table {
        let rows = row_count(conn, bounded_context, &table, exact).await?;
        let mut reason: Vec<String> = Vec::new();
        if !adds.is_empty() {
            reason.push(format!("adds {}", adds.join(", ")));
        }
        reason.extend(work);
        let mut reason = reason.join("; ");
        if mode == "SHARE UPDATE EXCLUSIVE" {
            reason.push_str("; writes go on");
        }
        locks.push(TableLock {
            table,
            mode: mode.into(),
            reason,
            rows,
        });
    }
    Ok(locks)
}

async fn inspect_bounded_context(
    conn: &mut PgConnection,
    name: &str,
    expected: &[&str],
    exact: bool,
) -> crate::error::Result<BoundedContextReport> {
    let actual = bounded_context_shape(conn, name).await?;
    let tables: BTreeSet<String> = actual
        .iter()
        .filter_map(|l| l.strip_prefix("table "))
        .map(str::to_string)
        .collect();
    let diff = diff_shape(expected, &actual);
    let schema_missing = actual.is_empty();
    let (rewrites, locks) = if schema_missing {
        (Vec::new(), Vec::new())
    } else {
        (
            rewrites(conn, name, &tables, &diff, exact).await?,
            ddl_locks(conn, name, &diff, &tables, exact).await?,
        )
    };
    Ok(BoundedContextReport {
        name: name.to_string(),
        schema_missing,
        missing: diff.missing,
        outdated: diff.outdated,
        unexpected: diff.unexpected,
        drops: diff.drops,
        lazy: diff.lazy,
        rewrites,
        locks,
    })
}

fn admin_placeholder() -> BoundedContext {
    BoundedContext {
        name: ADMIN_BOUNDED_CONTEXT_NAME.to_string(),
        status: BoundedContextStatus::Active,
        created_at: Timestamp::UNIX_EPOCH,
        created_by: ContextCreator::SystemCreator,
        template: None,
    }
}

async fn inspect_admin(
    conn: &mut PgConnection,
    admin_report: Option<&BoundedContextReport>,
    unknown: &mut Vec<Unknown>,
) -> crate::error::Result<AdminContext> {
    let Some(admin_report) = admin_report.filter(|r| !r.schema_missing) else {
        return Ok(AdminContext {
            exists: false,
            origin_kind_widened: false,
            event_types_to_register: Vec::new(),
            grants_to_baseline: None,
        });
    };
    let schema = schema_ident(ADMIN_BOUNDED_CONTEXT_NAME);
    let checks: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint \
         WHERE conrelid = to_regclass('{}.events') AND contype = 'c'",
        schema.replace('\'', "''")
    )))
    .fetch_all(&mut *conn)
    .await?;
    let origin_kind_widened = checks
        .iter()
        .any(|(def,)| def.contains("origin_kind") && def.contains("skilj_recorded"));

    let admin = admin_placeholder();
    let wanted = AccessEventKind::ALL
        .iter()
        .map(|kind| access_event_type(&admin, *kind))
        .chain(
            MasterKeyEventKind::ALL
                .iter()
                .map(|kind| master_key_event_type(&admin, *kind)),
        );
    let mut event_types_to_register = Vec::new();
    let mut access_types_registered = 0;
    for wanted in wanted {
        let stored: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT schema FROM {schema}.event_types WHERE name = $1"
        )))
        .bind(&wanted.name)
        .fetch_optional(&mut *conn)
        .await?;
        let parse = |s: &str| serde_json::from_str::<serde_json::Value>(s).ok();
        let up_to_date = stored
            .as_deref()
            .is_some_and(|s| parse(s).is_some() && parse(s) == parse(&wanted.schema));
        if stored.is_some() && AccessEventKind::from_name(&wanted.name).is_some() {
            access_types_registered += 1;
        }
        if !up_to_date {
            event_types_to_register.push(wanted.name.clone());
        }
    }

    let active: Vec<(String, String)> = sqlx::query_as(
        "SELECT role_id, bounded_context FROM role_access_mappings WHERE status = 'active' \
         ORDER BY role_id, bounded_context",
    )
    .fetch_all(&mut *conn)
    .await?;
    let grants_to_baseline = if access_types_registered == 0 {
        Some(active.len() as u64)
    } else if admin_report.missing.iter().any(|l| l.contains("event_tag"))
        || admin_report
            .rewrites
            .iter()
            .any(|r| r.name == "tag_dictionary")
    {
        unknown.push(Unknown {
            check: "access_trail_baseline".into(),
            reason: "the admin context's tag index is patched first; the grants to baseline \
                     can't be read until then"
                .into(),
        });
        None
    } else {
        let mut count = 0;
        for (role_id, bounded_context) in &active {
            let records =
                super::access::access_event_records(&mut *conn, role_id, bounded_context).await?;
            if !fold_access_events(&records, Timestamp::MAX).held {
                count += 1;
            }
        }
        Some(count)
    };
    Ok(AdminContext {
        exists: true,
        origin_kind_widened,
        event_types_to_register,
        grants_to_baseline,
    })
}

/// How many times [`inspect`] runs the inspection before it gives up on a
/// database where bounded contexts keep being deleted under it.
const INSPECT_ATTEMPTS: usize = 5;

/// [`crate::preflight::inspect`]: every read of one attempt in one
/// read-only, repeatable-read transaction, so in one snapshot.
///
/// A bounded context another instance hard-deletes after an attempt's
/// snapshot is still listed in it, with its catalog rows, but the reads
/// that resolve against the current catalog fail on it: `pg_get_expr` and
/// `pg_get_function_identity_arguments` answer NULL, and a read of one of
/// its tables finds no relation. Such an attempt is redone on a fresh
/// snapshot, as the walks over every bounded context skip one deleted
/// since their listing (docs/architecture.md §157, §249, §256).
///
/// The registry row's `xmin` tells a deleted or replaced bounded context
/// from the one the attempt listed: both hard deletes remove the row in
/// the transaction that drops the schema, and one created again under the
/// same name is a new row. Any UPDATE of the row gives it a new `xmin`
/// too, which costs one more attempt and hides no error: that attempt
/// succeeds, or fails on the row as it then is. A context whose row is
/// unchanged - one whose schema went while it stays registered - returns
/// the error, as does a failure outside the per-context reads.
///
/// At most [`INSPECT_ATTEMPTS`] (5) attempts: each retry needs another
/// hard delete during the attempt before it, and a database where contexts
/// are deleted that often gets the error a single attempt gave, not a loop.
pub(crate) async fn inspect(
    pool: &Pool,
    options: &InspectOptions,
) -> crate::error::Result<PreflightReport> {
    let mut attempt = 1;
    loop {
        let failure = match inspect_once(pool, options).await {
            Ok(report) => return Ok(report),
            Err(failure) => failure,
        };
        // The failed attempt's transaction was dropped, so rolled back:
        // this reads the current row, outside its snapshot.
        let Some((name, snapshot_xmin)) = &failure.context else {
            return Err(failure.error);
        };
        if attempt >= INSPECT_ATTEMPTS {
            return Err(failure.error);
        }
        let current_xmin: Option<String> =
            sqlx::query_scalar("SELECT xmin::text FROM bounded_contexts WHERE name = $1")
                .bind(name)
                .fetch_optional(pool)
                .await?;
        if !replaced_since(snapshot_xmin, current_xmin.as_deref()) {
            return Err(failure.error);
        }
        tracing::debug!(
            bounded_context = %name,
            attempt,
            error = %failure.error,
            "a bounded context was deleted or replaced during the inspection; \
             inspecting again on a fresh snapshot"
        );
        attempt += 1;
    }
}

/// Whether the registry row of a bounded context an inspection's snapshot
/// listed with `snapshot_xmin` is gone or replaced in the current state,
/// where `current_xmin` is the row's `xmin` now (`None`: no row).
fn replaced_since(snapshot_xmin: &str, current_xmin: Option<&str>) -> bool {
    current_xmin != Some(snapshot_xmin)
}

/// Why one attempt of [`inspect`] failed: the error, and when one bounded
/// context's reads failed, its name and its registry row's `xmin` as the
/// attempt's snapshot listed it.
struct InspectFailure {
    error: crate::error::Error,
    context: Option<(String, String)>,
}

impl From<crate::error::Error> for InspectFailure {
    fn from(error: crate::error::Error) -> Self {
        Self {
            error,
            context: None,
        }
    }
}

impl From<sqlx::Error> for InspectFailure {
    fn from(error: sqlx::Error) -> Self {
        crate::error::Error::from(error).into()
    }
}

/// One attempt of [`inspect`], in one snapshot.
async fn inspect_once(
    pool: &Pool,
    options: &InspectOptions,
) -> Result<PreflightReport, InspectFailure> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let conn: &mut PgConnection = &mut tx;
    let exact = options.exact_counts;

    let server_major = super::server_major(&mut *conn).await?;

    let mut refusals = Vec::new();
    let mut unknown = Vec::new();

    // Global migrations.
    let applied = applied_migrations(conn).await?;
    let migrator = migrator();
    let embedded: BTreeMap<i64, _> = migrator
        .iter()
        .filter(|m| !m.migration_type.is_down_migration())
        .map(|m| (m.version, m))
        .collect();
    let mut global = GlobalMigrations::default();
    for (version, success, checksum) in &applied {
        match embedded.get(version) {
            None => global.unknown.push(*version),
            Some(_) if !success => global.failed.push(*version),
            Some(m) if m.checksum.as_ref() != checksum.as_slice() => {
                global.checksum_mismatch.push(*version)
            }
            Some(_) => global.applied.push(*version),
        }
    }
    let applied_versions: BTreeSet<i64> = applied.iter().map(|(v, _, _)| *v).collect();
    for (version, m) in &embedded {
        if !applied_versions.contains(version) {
            global.pending.push(PendingMigration {
                version: *version,
                description: m.description.to_string(),
            });
        }
    }
    for version in &global.failed {
        refusals.push(Refusal {
            code: "migration_failed".into(),
            detail: format!(
                "global migration {version} is recorded as failed; inspect it before rerunning"
            ),
        });
    }
    for version in &global.checksum_mismatch {
        refusals.push(Refusal {
            code: "migration_checksum_mismatch".into(),
            detail: format!("global migration {version} differs from the one that was applied"),
        });
    }

    // Compatibility.
    let recorded = recorded_level(conn).await?;
    if let Some(err) = compatibility_refusal(recorded.as_ref(), &global.unknown) {
        refusals.push(Refusal {
            code: "schema_too_new".into(),
            detail: err.to_string(),
        });
    }
    let compatibility = Compatibility {
        binary_level: SCHEMA_LEVEL,
        binary_min_compatible_level: MIN_COMPATIBLE_SCHEMA_LEVEL,
        recorded,
    };

    // Epoch.
    let epoch = if relation_exists(conn, "skilj_epoch").await? {
        let stored: Option<String> =
            sqlx::query_scalar("SELECT epoch FROM skilj_epoch WHERE id = 1")
                .fetch_optional(&mut *conn)
                .await?;
        let current = super::current_epoch(&mut *conn).await?;
        EpochState {
            recorded: stored.is_some(),
            changed: stored.is_some_and(|s| s != current.as_str()),
        }
    } else {
        EpochState::default()
    };

    // Bounded contexts.
    // With each row's `xmin`, which tells [`inspect`] whether a context that
    // failed was deleted or replaced since.
    let names: Vec<(String, String)> = if relation_exists(conn, "bounded_contexts").await? {
        sqlx::query_as("SELECT name, xmin::text FROM bounded_contexts ORDER BY name")
            .fetch_all(&mut *conn)
            .await?
    } else {
        Vec::new()
    };
    // The recorded shape for this server's major: a function whose body
    // differs between majors has a hash for each (docs/architecture.md §268).
    let expected_lines = expected_bounded_context_shape(server_major);
    let expected: Vec<&str> = expected_lines.iter().map(String::as_str).collect();
    let mut bounded_contexts = Vec::new();
    for (name, xmin) in &names {
        let tagged = |error| InspectFailure {
            error,
            context: Some((name.clone(), xmin.clone())),
        };
        let report = inspect_bounded_context(conn, name, &expected, exact)
            .await
            .map_err(tagged)?;
        if report.schema_missing {
            refusals.push(Refusal {
                code: "bounded_context_schema_missing".into(),
                detail: format!("bounded context {name} is registered but its schema is gone"),
            });
        }
        let (approval_state, approval_issue) =
            super::concurrent_indexes::approval_index_status(conn, name)
                .await
                .map_err(tagged)?;
        if let Some(detail) = approval_issue {
            refusals.push(if approval_state == super::IndexState::Foreign {
                Refusal {
                    code: "approval_index_foreign".into(),
                    detail,
                }
            } else {
                Refusal {
                    code: "duplicate_open_proposals".into(),
                    detail,
                }
            });
        }
        bounded_contexts.push(report);
    }
    let admin_report = bounded_contexts
        .iter()
        .find(|r| r.name == ADMIN_BOUNDED_CONTEXT_NAME);
    let admin_context = inspect_admin(conn, admin_report, &mut unknown).await?;
    // Not changed by an upgrade: told, for an operator to check
    // (docs/architecture.md §230).
    let key_assignments_to_check = if relation_exists(conn, "encryption_key_assignments").await? {
        super::encryption_key_assignments_predating_context(&mut *conn).await?
    } else {
        Vec::new()
    };

    tx.rollback().await?;

    let upgrade_needed = !global.pending.is_empty()
        || compatibility.recorded.as_ref().is_none_or(|r| {
            r.level < SCHEMA_LEVEL
                || (r.level == SCHEMA_LEVEL && r.min_compatible_level < MIN_COMPATIBLE_SCHEMA_LEVEL)
        })
        || !admin_context.exists
        || !admin_context.origin_kind_widened
        || !admin_context.event_types_to_register.is_empty()
        || bounded_contexts
            .iter()
            .any(BoundedContextReport::needs_upgrade);
    let verdict = if !refusals.is_empty() {
        Verdict::Refused
    } else if upgrade_needed {
        Verdict::UpgradeNeeded
    } else {
        Verdict::UpToDate
    };
    Ok(PreflightReport {
        format: REPORT_FORMAT,
        skilj_version: env!("CARGO_PKG_VERSION").to_string(),
        server_major,
        verdict,
        refusals,
        compatibility,
        global,
        epoch,
        admin_context,
        bounded_contexts,
        registrations: Vec::new(),
        unknown,
        key_assignments_to_check,
    })
}

/// Every patch startup runs on a bounded context's schema, in order, to
/// bring one provisioned by an older release up to the current shape
/// ([`EXPECTED_BOUNDED_CONTEXT_SHAPE`]). Each patch checks the catalog
/// first and changes only what is missing (docs/architecture.md §158), so
/// on an up-to-date schema this is a series of catalog reads. Shared by
/// `Skilj::build()` and [`crate::preflight::migrate`]
/// (docs/architecture.md §249).
///
/// Two processes upgrading the same bounded context at once - replicas
/// starting together, or [`crate::preflight::migrate`] next to one - can
/// both find an object missing and both create it: `CREATE TABLE IF NOT
/// EXISTS`, `ADD COLUMN` after a catalog check and `CREATE OR REPLACE
/// FUNCTION` are not safe against a concurrent creator, and the loser
/// fails with a duplicate-object error. Every patch is idempotent, so the
/// loser runs the sequence again - but on a schema missing many objects it
/// caught up with the winner and lost again on the next one, until it ran
/// out of attempts. So a loser runs it again under a session-level
/// advisory lock keyed by the bounded context, on a connection of its own
/// outside the pool (the patches may need every pooled one): a second
/// loser waits for it, then finds its objects. The first pass takes no
/// lock, so an up-to-date bounded context still costs only catalog reads
/// (docs/architecture.md §158). `lock_timeout` applies to waiting for it.
pub async fn upgrade_bounded_context(pool: &Pool, bc: &BoundedContext) -> crate::error::Result<()> {
    match upgrade_bounded_context_once(pool, bc).await {
        // Lost to another process patching the same object: again under
        // the lock, below.
        Err(err) if lost_a_concurrent_creation(&err) => {}
        other => return other,
    }
    // Dropped - closed - when this returns or is cancelled, which releases
    // the lock.
    let mut lock =
        <sqlx::postgres::PgConnection as sqlx::Connection>::connect_with(&pool.connect_options())
            .await?;
    sqlx::query("SELECT pg_advisory_lock(hashtext('skilj_upgrade_bounded_context:' || $1))")
        .bind(&bc.name)
        .execute(&mut lock)
        .await?;
    let outcome = upgrade_bounded_context_retrying(pool, bc).await;
    // Errors closing are not the upgrade's: the server releases the lock
    // with the session either way.
    let _ = sqlx::Connection::close(lock).await;
    outcome
}

/// The sequence, again while it loses to a process that holds no lock -
/// one still on its first pass - which can happen only so often before
/// that process loses too and waits for the lock.
async fn upgrade_bounded_context_retrying(
    pool: &Pool,
    bc: &BoundedContext,
) -> crate::error::Result<()> {
    const ATTEMPTS: usize = 10;
    let mut attempt = 1;
    loop {
        match upgrade_bounded_context_once(pool, bc).await {
            Err(err) if attempt < ATTEMPTS && lost_a_concurrent_creation(&err) => {
                tracing::debug!(
                    bounded_context = %bc.name,
                    error = %err,
                    "another process patched the same object at the same time; patching again"
                );
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// Whether `err` is what creating an object another session created
/// concurrently fails with.
fn lost_a_concurrent_creation(err: &crate::error::Error) -> bool {
    let crate::error::Error::Database(sqlx::Error::Database(db)) = err else {
        return false;
    };
    match db.code().as_deref() {
        // duplicate_table, duplicate_object, duplicate_column,
        // duplicate_function.
        Some("42P07" | "42710" | "42701" | "42723") => true,
        // unique_violation on the catalog itself: a type or relation name
        // taken between the check and the insert.
        Some("23505") => db
            .constraint()
            .is_some_and(|c| c.starts_with("pg_type_") || c.starts_with("pg_class_")),
        // "tuple concurrently updated": two CREATE OR REPLACE of one
        // function or trigger.
        Some("XX000") => db.message().contains("concurrently"),
        _ => false,
    }
}

async fn upgrade_bounded_context_once(
    pool: &Pool,
    bc: &BoundedContext,
) -> crate::error::Result<()> {
    // issue #12: `idempotency_keys` patched into
    // every bounded context, every startup - including
    // ones provisioned before this feature existed, since
    // `provision_bounded_context_schema` itself only ever
    // runs once, at creation, and there's no general
    // per-bounded-context migration mechanism in this
    // codebase. `CREATE TABLE IF NOT EXISTS` makes this
    // free once the table already exists - see
    // `ensure_idempotency_keys_table`'s own doc comment.
    super::ensure_idempotency_keys_table(pool, &bc.name).await?;
    // docs/architecture.md §37: patches an already-
    // provisioned bounded context's `idempotency_keys`
    // (a real table since 0.0.2) onto the `client_id`-
    // scoped shape `ensure_idempotency_keys_table` above
    // already gives a brand-new one directly - a no-op
    // for one that already has it, migrated or fresh.
    // See `migrate_idempotency_keys_client_id_scoping`'s
    // own doc comment.
    super::migrate_idempotency_keys_client_id_scoping(pool, &bc.name).await?;
    // Cross-tenant projection read fix
    // (docs/architecture.md's own write-up of this pass):
    // same "patched into every bounded context, every
    // startup" treatment, for `projection_state.owner`/
    // `projection_rebuild_state.owner` instead - see
    // `ensure_projection_state_owner_columns`'s own doc
    // comment.
    super::ensure_projection_state_owner_columns(pool, &bc.name).await?;
    // issue #25: `projection_state.as_of_sequence`/
    // `projection_rebuild_state.as_of_sequence`, the real
    // fix for a genuine cross-instance double-fold race
    // found while investigating that issue - see
    // `ensure_projection_state_as_of_sequence_columns`'s
    // own doc comment.
    super::ensure_projection_state_as_of_sequence_columns(pool, &bc.name).await?;
    // Same pass's own raw-event half - `event_types.owner_tag_key`/
    // `access_tokens.scope` - see
    // `ensure_event_scoping_columns`'s own doc comment.
    super::ensure_event_scoping_columns(pool, &bc.name).await?;
    // Private-field mechanism (docs/architecture.md's own
    // write-up of this pass) - `event_types.private_fields`/
    // `command_types.private_fields` columns, and the new
    // `private_field_grants` table - same "patched into
    // every bounded context, every startup" treatment. See
    // `ensure_private_field_columns`/
    // `ensure_private_field_grants_table`'s own doc
    // comments.
    super::ensure_private_field_columns(pool, &bc.name).await?;
    super::ensure_projection_owner_tag_key_column(pool, &bc.name).await?;
    super::ensure_projection_requires_capability_column(pool, &bc.name).await?;
    super::ensure_private_field_grants_table(pool, &bc.name).await?;
    // issue #98: the approval policy and
    // proposal tables, same "patched into every bounded
    // context, every startup" treatment.
    super::ensure_command_approval_tables(pool, &bc.name).await?;
    // Secrets (docs/architecture.md's own write-up of
    // this pass) - the new `secret_versions`/
    // `secret_grants` tables, same "patched into every
    // bounded context, every startup" treatment. See
    // `ensure_secret_tables`'s own doc comment.
    super::ensure_secret_tables(pool, &bc.name).await?;
    // Cross-context event router (docs/architecture.md's
    // own write-up of this pass) - same "patched into
    // every bounded context, every startup" treatment.
    // See `ensure_cross_context_route_cursors_table`'s
    // own doc comment.
    super::ensure_cross_context_route_cursors_table(pool, &bc.name).await?;
    // issue #20: native one-shot, per-entity
    // deadlines - same "patched into every bounded
    // context, every startup" treatment, for the new
    // `deadline_cursors`/`deadlines` tables. See
    // `ensure_deadline_cursors_table`/`ensure_deadlines_table`'s
    // own doc comments.
    super::ensure_deadline_cursors_table(pool, &bc.name).await?;
    super::ensure_deadlines_table(pool, &bc.name).await?;
    // issue #25: partitioned async Projection
    // catch-up - same "patched into every bounded
    // context, every startup" treatment, for a brand-new
    // table that needs no migration dance. See
    // `ensure_projection_partition_progress_table`'s own
    // doc comment.
    super::ensure_projection_partition_progress_table(pool, &bc.name).await?;
    // issue #25 (docs/architecture.md §52):
    // partitioned Snapshot catch-up - same treatment,
    // for `Snapshot`'s own twin table. See
    // `ensure_snapshot_partition_progress_table`'s own
    // doc comment.
    super::ensure_snapshot_partition_progress_table(pool, &bc.name).await?;
    // issue #25 (docs/architecture.md §53): the
    // read_cursors checkout mechanism closing the
    // Kafka/AMQP/NATS outbound bridges' double-publish
    // gap. See `ensure_read_cursors_checkout_column`'s
    // own doc comment.
    super::ensure_read_cursors_checkout_column(pool, &bc.name).await?;
    // External-message dedup (docs/architecture.md §39,
    // specs/skilj.allium's own rule CreateExternalEvent) -
    // same "patched into every bounded context, every
    // startup" treatment, for a brand-new table that needs
    // no migration dance. See
    // `ensure_external_message_cursors_table`'s own doc
    // comment.
    super::ensure_external_message_cursors_table(pool, &bc.name).await?;
    // Its per-message counterpart (docs/architecture.md §175).
    super::ensure_external_message_keys_table(pool, &bc.name).await?;
    // "New subscriber replays all history" fix
    // (docs/architecture.md's own write-up of this pass) -
    // `access_tokens.start_from`, same "patched into every
    // bounded context, every startup" treatment. See
    // `ensure_event_read_token_start_from_column`'s own
    // doc comment.
    super::ensure_event_read_token_start_from_column(pool, &bc.name).await?;
    // Correlation/causation ids (issue #18) -
    // same "patched into every bounded context, every
    // startup" treatment. See
    // `ensure_correlation_causation_columns`'s own doc
    // comment.
    super::ensure_correlation_causation_columns(pool, &bc.name).await?;
    // issue #21 (dead-letter/parking for failed
    // event/message handler delivery) - `cross_context_route_cursors`'
    // own three new retry-backoff columns, same "patched
    // into every bounded context, every startup"
    // treatment. See
    // `ensure_cross_context_route_retry_columns`'s own
    // doc comment for why this is a separate `ALTER
    // TABLE` patch rather than folded into
    // `ensure_cross_context_route_cursors_table` above.
    super::ensure_cross_context_route_retry_columns(pool, &bc.name).await?;
    // Same pass's own `parked_deliveries` table - a
    // brand-new table, so (unlike the retry columns just
    // above) this needs no `ALTER TABLE` patch, only the
    // identical `CREATE TABLE IF NOT EXISTS` every other
    // brand-new per-bounded-context table already gets
    // here.
    super::ensure_parked_deliveries_table(pool, &bc.name).await?;
    // issue #25 review (docs/architecture.md
    // §56): the concurrent-instance parked-delivery
    // duplication fix's own belt-and-suspenders unique
    // index, plus the one-time dedup a bounded context
    // that already hit the race needs before that index
    // can even be created. See
    // `migrate_parked_deliveries_dedup_and_unique_index`'s
    // own doc comment.
    super::migrate_parked_deliveries_dedup_and_unique_index(pool, &bc.name).await?;
    // docs/architecture.md §189: the counter the event
    // cache stamps registrations with, instead of
    // hashing them on every read.
    super::ensure_registrations_generation(pool, &bc.name).await?;
    // docs/architecture.md §198: the per-tag index a
    // consistency query's typed items read, and the
    // column a command's query is recorded in, each in
    // its own transaction (§200). Always run here, not
    // skipped for one this process already saw (§204).
    super::make_bounded_context_current(pool, bc).await?;
    super::ensure_bounded_context_constraints(pool, &bc.name).await?;
    Ok(())
}

/// Creates the `admin` bounded context when it doesn't exist yet - a new
/// database - tolerating another instance's startup creating it at the
/// same moment. Shared by `Skilj::build()` and
/// [`crate::preflight::migrate`].
pub async fn ensure_admin_bounded_context(pool: &Pool) -> crate::error::Result<()> {
    let existing_admin_context =
        super::get_bounded_context(pool, crate::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME).await?;
    if let Some(admin_context) = crate::bootstrap::stamp_admin_bounded_context(
        existing_admin_context.as_ref(),
        jiff::Timestamp::now(),
    ) {
        if let Err(e) = super::insert_bounded_context(pool, &admin_context).await {
            if super::get_bounded_context(pool, crate::bootstrap::ADMIN_BOUNDED_CONTEXT_NAME)
                .await?
                .is_none()
            {
                return Err(e);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// docs/architecture.md §256: an inspection that failed on a bounded
    /// context is redone when its registry row is gone or is another row
    /// now, and not when it is the row the snapshot listed.
    #[test]
    fn a_failed_context_is_inspected_again_only_when_its_row_changed() {
        assert!(replaced_since("1234", None), "the row is gone");
        assert!(!replaced_since("1234", Some("1234")), "the same row");
        assert!(
            replaced_since("1234", Some("1240")),
            "deleted and created again under the same name, or updated"
        );
    }

    const TOKENED: &str = "# a comment\n\
        function f() aaaaaaaaaaaa 19:bbbbbbbbbbbb 21:cccccccccccc\n\
        function g(text, text) dddddddddddd\n\
        table t\n";

    /// docs/architecture.md §268: a function line's ` N:<hash>` tokens give
    /// its hash from major N on.
    #[test]
    fn a_shape_resolves_each_functions_hash_for_the_major() {
        let at = |major| shape_for_major(TOKENED, major).unwrap();
        let lines = |f: &str| {
            vec![
                format!("function f() {f}"),
                "function g(text, text) dddddddddddd".to_string(),
                "table t".to_string(),
            ]
        };
        assert_eq!(at(18), lines("aaaaaaaaaaaa"), "below the first token");
        assert_eq!(at(19), lines("bbbbbbbbbbbb"), "at a token's major");
        assert_eq!(at(20), lines("bbbbbbbbbbbb"), "between two tokens");
        assert_eq!(at(25), lines("cccccccccccc"), "above the last token");
    }

    #[test]
    fn a_malformed_or_misplaced_per_major_hash_is_rejected() {
        for bad in [
            "function f() aaaaaaaaaaaa 19:bbbb",
            "function f() aaaaaaaaaaaa 19:BBBBBBBBBBBB",
            "function f() aaaaaaaaaaaa x9:bbbbbbbbbbbb",
            "function f() aaaaaaaaaaaa :bbbbbbbbbbbb",
            "function f() aaaaaaaaaaaa +19:bbbbbbbbbbbb",
            "function f() aaaaaaaaaaaa 19:bbbbbbbbbbbbb",
            "function f() aaaaaaaaaaaa 19:bbbbbbbbbbbb 19:cccccccccccc",
            "function f() 19:bbbbbbbbbbbb",
            "table t 19:bbbbbbbbbbbb",
            "column t.a text null 19:bbbbbbbbbbbb",
        ] {
            assert!(shape_for_major(bad, 19).is_err(), "accepted {bad}");
        }
    }

    /// The shape this crate is built with parses, and gives the tag trigger
    /// function its 15-18 hash below DO_SELECT_MAJOR and another from it on.
    #[test]
    fn the_recorded_shape_resolves_for_every_supported_major() {
        let tag_trigger = |major| {
            expected_bounded_context_shape(major)
                .into_iter()
                .find(|l| l.starts_with("function index_event_tags() "))
                .unwrap()
        };
        for major in 15..super::super::DO_SELECT_MAJOR {
            assert_eq!(tag_trigger(major), tag_trigger(15));
        }
        assert_ne!(tag_trigger(super::super::DO_SELECT_MAJOR), tag_trigger(18));
        assert!(expected_bounded_context_shape(19)
            .iter()
            .all(|l| !l.contains(':')));
    }

    #[test]
    fn recording_below_19_carries_the_per_major_hashes_over() {
        let fresh = [
            "table u",
            "function f() eeeeeeeeeeee",
            "function g(text, text) dddddddddddd",
        ]
        .map(String::from);
        assert_eq!(
            record_bounded_context_shape(TOKENED, &fresh, 18).unwrap(),
            [
                "function f() eeeeeeeeeeee 19:bbbbbbbbbbbb 21:cccccccccccc",
                "function g(text, text) dddddddddddd",
                "table u",
            ]
        );
    }

    #[test]
    fn recording_on_19_sets_or_drops_only_the_19_hash() {
        let recorded = "function f() aaaaaaaaaaaa 19:bbbbbbbbbbbb\n\
            function g(text, text) dddddddddddd\ntable t\n";
        let fresh = |f: &str, g: &str| {
            vec![
                format!("function f() {f}"),
                format!("function g(text, text) {g}"),
                "table t".to_string(),
            ]
        };
        // The 19 body changed, and g's differs on 19 now.
        assert_eq!(
            record_bounded_context_shape(recorded, &fresh("eeeeeeeeeeee", "ffffffffffff"), 19)
                .unwrap(),
            [
                "function f() aaaaaaaaaaaa 19:eeeeeeeeeeee",
                "function g(text, text) dddddddddddd 19:ffffffffffff",
                "table t",
            ]
        );
        // f is the same on 19 as below it again: its token goes.
        assert_eq!(
            record_bounded_context_shape(recorded, &fresh("aaaaaaaaaaaa", "dddddddddddd"), 19)
                .unwrap(),
            [
                "function f() aaaaaaaaaaaa",
                "function g(text, text) dddddddddddd",
                "table t",
            ]
        );
        // Anything but a function's hash is recorded on 15-18.
        let mut other = fresh("bbbbbbbbbbbb", "dddddddddddd");
        other.push("table u".to_string());
        let err = record_bounded_context_shape(recorded, &other, 19).unwrap_err();
        assert!(err.contains("record on PostgreSQL 15-18 first"), "{err}");
        assert!(err.contains("table u"), "{err}");
        let renamed = ["function f() bbbbbbbbbbbb", "table t"].map(String::from);
        assert!(record_bounded_context_shape(recorded, &renamed, 19).is_err());
    }

    #[test]
    fn a_changed_function_body_is_outdated_not_missing() {
        let expected = ["function f() aaaa", "table t", "column t.a bigint not null"];
        let actual = vec![
            "function f() bbbb".to_string(),
            "table t".to_string(),
            "column t.b text null".to_string(),
        ];
        let diff = diff_shape(&expected, &actual);
        assert_eq!(diff.outdated, ["function f()"]);
        assert_eq!(diff.missing, ["column t.a bigint not null"]);
        assert_eq!(diff.unexpected, ["column t.b text null"]);
    }

    #[test]
    fn registered_by_version_is_lazy() {
        let expected = ["column projections.registered_by_version bigint null"];
        let diff = diff_shape(&expected, &[]);
        assert!(diff.missing.is_empty());
        assert_eq!(diff.lazy.len(), 1);
    }

    /// docs/architecture.md §256: concurrent index work is `lazy`, an
    /// operator's object under a managed name `unexpected`, never a drop or
    /// a repair.
    #[test]
    fn concurrent_index_work_is_lazy_and_foreign_objects_unexpected() {
        let expected = ["index deadlines_claimable on deadlines", "table deadlines"];
        let shape = |lines: &[&str]| -> Vec<String> {
            lines
                .iter()
                .map(|l| l.to_string())
                .chain(["table deadlines".to_string()])
                .collect()
        };
        let old = diff_shape(&expected, &shape(&["index deadlines_due on deadlines"]));
        assert_eq!(
            old.lazy,
            [
                "index deadlines_claimable on deadlines",
                "index deadlines_due on deadlines"
            ]
        );
        assert!(old.missing.is_empty() && old.drops.is_empty() && old.unexpected.is_empty());

        let invalid = diff_shape(
            &expected,
            &shape(&["index deadlines_claimable on deadlines invalid"]),
        );
        assert_eq!(
            invalid.lazy,
            ["index deadlines_claimable on deadlines invalid"]
        );
        assert!(invalid.outdated.is_empty() && invalid.unexpected.is_empty());

        let leftover = diff_shape(
            &expected,
            &shape(&[
                "index deadlines_claimable on deadlines",
                "index deadlines_due on deadlines",
            ]),
        );
        assert_eq!(leftover.lazy, ["index deadlines_due on deadlines"]);

        let foreign = diff_shape(
            &expected,
            &shape(&[
                "index deadlines_claimable on deadlines foreign",
                "index deadlines_due on deadlines",
            ]),
        );
        assert!(foreign.lazy.is_empty(), "{:?}", foreign.lazy);
        assert!(foreign.missing.is_empty() && foreign.drops.is_empty());
        assert_eq!(
            foreign.unexpected,
            [
                "index deadlines_claimable on deadlines foreign",
                "index deadlines_due on deadlines"
            ]
        );

        let foreign_old = diff_shape(
            &expected,
            &shape(&[
                "index deadlines_claimable on deadlines",
                "index deadlines_due on deadlines foreign",
            ]),
        );
        assert!(foreign_old.lazy.is_empty());
        assert_eq!(
            foreign_old.unexpected,
            ["index deadlines_due on deadlines foreign"]
        );

        let current = diff_shape(
            &expected,
            &shape(&["index deadlines_claimable on deadlines"]),
        );
        assert!(current.lazy.is_empty() && current.unexpected.is_empty());
    }

    #[test]
    fn concurrent_index_work_names_what_is_done() {
        assert_eq!(
            concurrent_index_work("index deadlines_claimable on deadlines"),
            Some((
                "deadlines",
                "builds index deadlines_claimable concurrently".to_string()
            ))
        );
        assert!(
            concurrent_index_work("index deadlines_claimable on deadlines invalid")
                .is_some_and(|(_, what)| what.starts_with("rebuilds index deadlines_claimable"))
        );
        assert_eq!(
            concurrent_index_work("index deadlines_due on deadlines"),
            Some((
                "deadlines",
                "drops index deadlines_due concurrently".to_string()
            ))
        );
        assert_eq!(
            concurrent_index_work("index encryption_keys_by_subject on encryption_keys"),
            Some((
                "encryption_keys",
                "builds index encryption_keys_by_subject concurrently".to_string()
            ))
        );
        assert_eq!(
            concurrent_index_work("column event_types.registered_by_version bigint null"),
            None
        );
    }

    /// The strongest lock on a table is the one reported: a plain index
    /// build next to a concurrent one still blocks writes.
    #[test]
    fn lock_modes_rank_by_what_they_block() {
        assert!(lock_rank("ACCESS EXCLUSIVE") > lock_rank("SHARE"));
        assert!(lock_rank("SHARE") > lock_rank("SHARE UPDATE EXCLUSIVE"));
    }

    #[test]
    fn a_compatible_record_lets_unknown_migrations_through() {
        let record = |min| RecordedLevel {
            level: SCHEMA_LEVEL + 1,
            min_compatible_level: min,
            upgraded_by: "9.9.9".into(),
            upgraded_at: Timestamp::now(),
        };
        assert!(compatibility_refusal(Some(&record(SCHEMA_LEVEL)), &[99]).is_none());
        assert!(compatibility_refusal(Some(&record(SCHEMA_LEVEL + 1)), &[]).is_some());
        assert!(compatibility_refusal(None, &[99]).is_some());
        assert!(compatibility_refusal(None, &[]).is_none());
    }

    #[test]
    fn non_default_column_storage_is_outdated_not_missing() {
        let expected = [
            "column blob_bytes.bytes bytea not null storage external",
            "column events.payload text not null",
        ];

        let default_blob = diff_shape(
            &expected,
            &[
                "column blob_bytes.bytes bytea not null".to_string(),
                "column events.payload text not null".to_string(),
            ],
        );
        assert_eq!(
            default_blob.outdated,
            ["column blob_bytes.bytes bytea not null"]
        );
        assert!(default_blob.missing.is_empty());
        assert!(default_blob.unexpected.is_empty());
        assert_eq!(
            crate::preflight::storage_shape_line(&default_blob.outdated[0]),
            Some(("blob_bytes", "bytes"))
        );

        let main_blob = diff_shape(
            &expected,
            &[
                "column blob_bytes.bytes bytea not null storage main".to_string(),
                "column events.payload text not null storage main".to_string(),
            ],
        );
        assert_eq!(
            main_blob.outdated,
            ["column blob_bytes.bytes bytea not null"]
        );
        assert_eq!(
            main_blob.unexpected,
            ["column events.payload text not null storage main"]
        );
        assert!(main_blob.missing.is_empty());
        assert_eq!(
            crate::preflight::storage_shape_line("column events.payload text not null"),
            None
        );

        let unmanaged_only = diff_shape(
            &expected,
            &[
                "column blob_bytes.bytes bytea not null storage external".to_string(),
                "column events.payload text not null storage main".to_string(),
            ],
        );
        assert!(unmanaged_only.outdated.is_empty());
        assert!(unmanaged_only.missing.is_empty());
        assert_eq!(
            unmanaged_only.unexpected,
            ["column events.payload text not null storage main"]
        );

        let current = diff_shape(
            &expected,
            &[
                "column blob_bytes.bytes bytea not null storage external".to_string(),
                "column events.payload text not null".to_string(),
            ],
        );
        assert!(current.outdated.is_empty());
        assert!(current.missing.is_empty());
        assert!(current.unexpected.is_empty());

        let recorded = "column blob_bytes.bytes bytea not null\n";
        let fresh = ["column blob_bytes.bytes bytea not null storage external".to_string()];
        let err = record_bounded_context_shape(recorded, &fresh, 19).unwrap_err();
        assert!(err.contains("record on PostgreSQL 15-18 first"), "{err}");
    }
}
