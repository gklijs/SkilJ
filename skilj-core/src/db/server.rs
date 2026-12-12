//! Which PostgreSQL major the database runs on: where version-specific SQL
//! and code ask, so that each choice between majors reads the same number
//! the same way (docs/architecture.md §268).

use sqlx::PgConnection;

/// The server's major version as a SQL expression, for a statement that
/// picks its SQL by major itself - the tag-index patch
/// ([`super::ensure_event_tags_index`]) does, in one round trip.
/// [`server_major`] runs the same expression for Rust callers.
const SERVER_MAJOR_SQL: &str = "(current_setting('server_version_num')::int / 10000)";

/// The first PostgreSQL major with `INSERT ... ON CONFLICT DO SELECT`. From
/// it on, a bounded context's `index_event_tags()` resolves every tag id in
/// the insert itself; below it, the function keeps a second statement
/// (docs/architecture.md §245, §268). The tag-index patch, the recorded
/// bounded context shape and the tests read this number, not a literal.
pub const DO_SELECT_MAJOR: u32 = 19;

/// The major version of the PostgreSQL server `conn` is connected to
/// (`server_version_num / 10000`), the number the tag-index patch computes
/// in SQL. Version-specific code asks this, not a parse of its own.
pub async fn server_major(conn: &mut PgConnection) -> crate::error::Result<u32> {
    let major: i32 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {SERVER_MAJOR_SQL}")))
        .fetch_one(&mut *conn)
        .await?;
    Ok(u32::try_from(major).unwrap_or_default())
}

/// `sql/event_tag_dictionary.sql` with both variants of `index_event_tags()`
/// and the SQL that picks one by the server's major filled in, leaving
/// `@SCHEMA@` and `@LOCK_KEY@` to [`super::ensure_event_tags_index`].
pub(super) fn event_tag_dictionary_sql() -> String {
    include_str!("sql/event_tag_dictionary.sql")
        .replace(
            "@INDEX_EVENT_TAGS_PG19@",
            include_str!("sql/index_event_tags_pg19.sql").trim_end(),
        )
        .replace(
            "@INDEX_EVENT_TAGS@",
            include_str!("sql/index_event_tags.sql").trim_end(),
        )
        .replace("@SERVER_MAJOR@", SERVER_MAJOR_SQL)
        .replace("@DO_SELECT_MAJOR@", &DO_SELECT_MAJOR.to_string())
}
