//! SQL plain-tag extraction, child scoping-tag tables, triggers, upgrade
//! backfill, and skew-proof LATERAL scoped listing for `command_proposals`
//! and `parked_deliveries` (docs/architecture.md §275).

use super::approvals::PROPOSAL_COLUMNS;
use super::concurrent_indexes::SCOPING_TAG_INDEXES;
use super::routes::PARKED_DELIVERY_COLUMNS;
use super::{schema_ident, sql_literal, Pool};
use crate::shared::TagMapping;

/// Version marker embedded in the scoping-tag PL/pgSQL functions so
/// `ensure_scoping_tags` detects missing or outdated definitions via `pg_proc`
/// without taking table locks. Every function embeds the prior markers
/// (`scoping_tags v1`, `scoping_tags v2`) and this one so older binaries do
/// not overwrite newer definitions during mixed-version rollouts. v3 writes a
/// fractional number with the fewest digits that read back as it, as
/// `payload_json::json_number_to_string` does, where v2 used PostgreSQL's
/// float output.
const SCOPING_TAGS_MARKER: &str = "scoping_tags v3";

pub(super) fn plain_tag_mappings_equal(a: &[TagMapping], b: &[TagMapping]) -> bool {
    a.iter()
        .filter(|m| !m.blind)
        .map(|m| (&m.key, &m.field))
        .eq(b.iter().filter(|m| !m.blind).map(|m| (&m.key, &m.field)))
}

pub(super) fn has_plain_tag_mappings(mappings: &[TagMapping]) -> bool {
    mappings.iter().any(|m| !m.blind)
}

pub(super) async fn scoping_tables_present(
    conn: &mut sqlx::PgConnection,
    schema: &str,
) -> crate::error::Result<(bool, bool)> {
    Ok(
        sqlx::query_as("SELECT to_regclass($1) IS NOT NULL, to_regclass($2) IS NOT NULL")
            .bind(format!("{schema}.command_proposal_tags"))
            .bind(format!("{schema}.parked_delivery_tags"))
            .fetch_one(conn)
            .await?,
    )
}

pub(super) fn extract_plain_tags_fn_sql(schema: &str) -> String {
    format!(
        "CREATE OR REPLACE FUNCTION {schema}.extract_plain_tags(\
             tag_mappings JSONB, \
             payload_text TEXT\
         ) RETURNS JSONB \
         LANGUAGE plpgsql IMMUTABLE \
         SET extra_float_digits = 1 \
         AS $extract$
         -- scoping_tags v1, scoping_tags v2, {SCOPING_TAGS_MARKER}
         DECLARE
             payload_json JSON;
             mapping JSONB;
             m_key TEXT;
             m_field TEXT;
             dot_pos INT;
             field_val JSON;
             elem JSON;
             elem_type TEXT;
             is_nonempty_arr BOOLEAN;
             elem_idx INT;
             elem_count INT;
             raw_num TEXT;
             num_val NUMERIC;
             f_val DOUBLE PRECISION;
             ftext TEXT;
             sign_str TEXT;
             e_pos INT;
             dot_f INT;
             mant_str TEXT;
             f_abs DOUBLE PRECISION;
             bits BYTEA;
             b_exp INT;
             b_man BIGINT;
             e2 INT;
             pw NUMERIC;
             pb NUMERIC;
             pn INT;
             all_digits TEXT;
             point INT;
             prec INT;
             lo_n NUMERIC;
             hi_n NUMERIC;
             lo_ok BOOLEAN;
             hi_ok BOOLEAN;
             hi_txt TEXT;
             half_cmp INT;
             int_part TEXT;
             frac_part TEXT;
             lz INT;
             l_len INT;
             kk INT;
             k INT;
             mag INT;
             no_sign TEXT;
             mant_only TEXT;
             exp_part INT;
             scalar_text TEXT;
             result JSONB := '[]'::jsonb;
             seen JSONB := '{{}}'::jsonb;
             dedup_key TEXT;
         BEGIN
             IF tag_mappings IS NULL OR jsonb_typeof(tag_mappings) <> 'array' OR jsonb_array_length(tag_mappings) = 0 THEN
                 RETURN '[]'::jsonb;
             END IF;
             IF NOT EXISTS (
                 SELECT 1 FROM jsonb_array_elements(tag_mappings) m
                  WHERE COALESCE(m->'blind', 'false'::jsonb) <> 'true'::jsonb
             ) THEN
                 RETURN '[]'::jsonb;
             END IF;
             IF payload_text IS NULL THEN
                 RETURN '[]'::jsonb;
             END IF;
             BEGIN
                 payload_json := payload_text::json;

                 FOR mapping IN SELECT value FROM jsonb_array_elements(tag_mappings)
             LOOP
                 IF COALESCE(mapping->'blind', 'false'::jsonb) = 'true'::jsonb THEN
                     CONTINUE;
                 END IF;
                 m_key := mapping->>'key';
                 m_field := mapping->>'field';
                 IF m_key IS NULL OR m_field IS NULL THEN
                     CONTINUE;
                 END IF;

                 IF json_typeof(payload_json) <> 'object' THEN
                     field_val := NULL;
                 ELSE
                     dot_pos := strpos(m_field, '.');
                     IF dot_pos = 0 THEN
                         field_val := payload_json -> m_field;
                     ELSE
                         field_val := payload_json -> substr(m_field, 1, dot_pos - 1);
                         IF json_typeof(field_val) = 'object' THEN
                             field_val := field_val -> substr(m_field, dot_pos + 1);
                         ELSE
                             field_val := NULL;
                         END IF;
                     END IF;
                 END IF;

                 is_nonempty_arr := COALESCE(json_typeof(field_val) = 'array' AND json_array_length(field_val) > 0, false);
                 IF is_nonempty_arr THEN
                     elem_count := json_array_length(field_val);
                 ELSE
                     elem_count := 1;
                 END IF;

                 FOR elem_idx IN 0 .. elem_count - 1
                 LOOP
                     IF is_nonempty_arr THEN
                         elem := field_val -> elem_idx;
                     ELSE
                         elem := field_val;
                     END IF;
                     elem_type := json_typeof(elem);
                     IF is_nonempty_arr AND (elem_type IS NULL OR elem_type NOT IN ('string', 'number', 'boolean')) THEN
                         CONTINUE;
                     END IF;

                     scalar_text := NULL;
                     IF elem_type = 'string' THEN
                         BEGIN
                             scalar_text := (elem::jsonb) #>> '{{}}';
                         EXCEPTION WHEN others THEN
                             RETURN '[]'::jsonb;
                         END;
                     ELSIF elem_type = 'boolean' THEN
                         scalar_text := elem::text;
                     ELSIF elem_type = 'number' THEN
                         raw_num := btrim(elem::text);
                         IF raw_num ~ '^-?[0-9]+$' THEN
                             IF raw_num = '-0' THEN
                                 scalar_text := '-0.0';
                             ELSIF length(raw_num) <= 21 THEN
                                 num_val := raw_num::numeric;
                                 IF (raw_num NOT LIKE '-%' AND num_val <= 18446744073709551615::numeric)
                                    OR (raw_num LIKE '-%' AND num_val >= -9223372036854775808::numeric) THEN
                                     scalar_text := raw_num;
                                 END IF;
                             END IF;
                         END IF;
                         IF scalar_text IS NULL THEN
                             IF raw_num NOT LIKE '-%' THEN
                                 sign_str := '';
                                 no_sign := raw_num;
                             ELSE
                                 sign_str := '-';
                                 no_sign := substr(raw_num, 2);
                             END IF;
                             BEGIN
                                 f_val := raw_num::double precision;
                             EXCEPTION WHEN numeric_value_out_of_range THEN
                                 e_pos := strpos(lower(no_sign), 'e');
                                 IF e_pos > 0 THEN
                                     mant_only := substr(no_sign, 1, e_pos - 1);
                                     BEGIN
                                         exp_part := substr(no_sign, e_pos + 1)::int;
                                     EXCEPTION WHEN others THEN
                                         IF substr(no_sign, e_pos + 1) LIKE '-%' THEN
                                             exp_part := -100000;
                                         ELSE
                                             exp_part := 100000;
                                         END IF;
                                     END;
                                 ELSE
                                     mant_only := no_sign;
                                     exp_part := 0;
                                 END IF;
                                 dot_f := strpos(mant_only, '.');
                                 IF dot_f > 0 THEN
                                     int_part := substr(mant_only, 1, dot_f - 1);
                                     frac_part := substr(mant_only, dot_f + 1);
                                 ELSE
                                     int_part := mant_only;
                                     frac_part := '';
                                 END IF;
                                 IF int_part ~ '^0*$' AND frac_part ~ '^0*$' THEN
                                     scalar_text := sign_str || '0.0';
                                 ELSIF int_part ~ '^0*$' THEN
                                     lz := length(frac_part) - length(ltrim(frac_part, '0'));
                                     mag := -lz - 1 + exp_part;
                                     IF mag < -10 THEN
                                         scalar_text := sign_str || '0.0';
                                     ELSE
                                         RETURN '[]'::jsonb;
                                     END IF;
                                 ELSE
                                     mag := length(ltrim(int_part, '0')) - 1 + exp_part;
                                     IF mag < -10 THEN
                                         scalar_text := sign_str || '0.0';
                                     ELSE
                                         RETURN '[]'::jsonb;
                                     END IF;
                                 END IF;
                                 f_val := NULL;
                             END;
                             IF scalar_text IS NULL THEN
                                 ftext := f_val::text;
                                 IF ftext = '0' THEN
                                     scalar_text := '0.0';
                                 ELSIF ftext = '-0' THEN
                                     scalar_text := '-0.0';
                                 ELSIF ftext IN ('Infinity', '-Infinity', 'NaN') THEN
                                     RETURN '[]'::jsonb;
                                 ELSE
                                     -- The fewest digits that read back as f_val, closest
                                     -- to it, the even one on a tie (the derive_tags number
                                     -- rule). Not f_val::text: PostgreSQL's float output can
                                     -- give a longer form (2e23 prints 1.9999999999999998e+23).
                                     -- The exact value is read from the bits: mantissa times a
                                     -- power of two, as an integer times a power of ten.
                                     sign_str := CASE WHEN f_val < 0 THEN '-' ELSE '' END;
                                     f_abs := abs(f_val);
                                     bits := float8send(f_abs);
                                     b_exp := ((get_byte(bits, 0) & 127) << 4) | (get_byte(bits, 1) >> 4);
                                     b_man := ((get_byte(bits, 1) & 15)::bigint << 48)
                                         | (get_byte(bits, 2)::bigint << 40) | (get_byte(bits, 3)::bigint << 32)
                                         | (get_byte(bits, 4)::bigint << 24) | (get_byte(bits, 5)::bigint << 16)
                                         | (get_byte(bits, 6)::bigint << 8) | get_byte(bits, 7)::bigint;
                                     IF b_exp = 0 THEN
                                         e2 := -1074;
                                     ELSE
                                         b_man := b_man + 4503599627370496;
                                         e2 := b_exp - 1075;
                                     END IF;
                                     -- m * 2^e2 = m * 2^e2 (e2 >= 0), or m * 5^-e2 * 10^e2.
                                     pw := 1;
                                     pb := CASE WHEN e2 >= 0 THEN 2 ELSE 5 END;
                                     pn := abs(e2);
                                     WHILE pn > 0 LOOP
                                         IF pn % 2 = 1 THEN pw := pw * pb; END IF;
                                         pb := pb * pb;
                                         pn := pn / 2;
                                     END LOOP;
                                     all_digits := trunc(b_man::numeric * pw)::text;
                                     point := length(all_digits) + CASE WHEN e2 >= 0 THEN 0 ELSE e2 END;
                                     all_digits := rtrim(all_digits, '0');
                                     mant_str := all_digits;
                                     kk := point;
                                     FOR prec IN 1 .. length(all_digits) - 1 LOOP
                                         lo_n := substr(all_digits, 1, prec)::numeric;
                                         hi_n := lo_n + 1;
                                         BEGIN
                                             lo_ok := (lo_n::text || 'e' || (point - prec))::double precision = f_abs;
                                         EXCEPTION WHEN numeric_value_out_of_range THEN
                                             lo_ok := false;
                                         END;
                                         BEGIN
                                             hi_ok := (hi_n::text || 'e' || (point - prec))::double precision = f_abs;
                                         EXCEPTION WHEN numeric_value_out_of_range THEN
                                             hi_ok := false;
                                         END;
                                         IF lo_ok AND hi_ok THEN
                                             half_cmp := sign(('0.' || substr(all_digits, prec + 1))::numeric - 0.5);
                                             IF half_cmp < 0 OR (half_cmp = 0 AND lo_n % 2 = 0) THEN
                                                 hi_ok := false;
                                             ELSE
                                                 lo_ok := false;
                                             END IF;
                                         END IF;
                                         IF lo_ok THEN
                                             mant_str := rtrim(lo_n::text, '0');
                                             kk := point;
                                             EXIT;
                                         ELSIF hi_ok THEN
                                             hi_txt := hi_n::text;
                                             mant_str := rtrim(hi_txt, '0');
                                             kk := point + CASE WHEN length(hi_txt) > prec THEN 1 ELSE 0 END;
                                             EXIT;
                                         END IF;
                                     END LOOP;
                                     l_len := length(mant_str);
                                     k := kk - l_len;
                                     IF 0 <= k AND kk <= 16 THEN
                                         scalar_text := sign_str || mant_str || repeat('0', kk - l_len) || '.0';
                                     ELSIF 0 < kk AND kk <= 16 THEN
                                         scalar_text := sign_str || substr(mant_str, 1, kk) || '.' || substr(mant_str, kk + 1);
                                     ELSIF -5 < kk AND kk <= 0 THEN
                                         scalar_text := sign_str || '0.' || repeat('0', -kk) || mant_str;
                                     ELSIF l_len = 1 THEN
                                         scalar_text := sign_str || mant_str || CASE WHEN kk - 1 >= 0 THEN 'e+' ELSE 'e' END || (kk - 1)::text;
                                     ELSE
                                         scalar_text := sign_str || substr(mant_str, 1, 1) || '.' || substr(mant_str, 2) || CASE WHEN kk - 1 >= 0 THEN 'e+' ELSE 'e' END || (kk - 1)::text;
                                     END IF;
                                 END IF;
                             END IF;
                         END IF;
                     END IF;

                     dedup_key := jsonb_build_array(m_key, scalar_text)::text;
                     IF NOT (seen ? dedup_key) THEN
                         seen := seen || jsonb_build_object(dedup_key, true);
                         result := result || jsonb_build_array(jsonb_build_object('key', m_key, 'value', scalar_text));
                     END IF;
                 END LOOP;
             END LOOP;
             EXCEPTION WHEN others THEN
                 RETURN '[]'::jsonb;
             END;
             RETURN result;
         END;
         $extract$"
    )
}

pub(super) fn sync_command_proposal_tags_fn_sql(schema: &str) -> String {
    format!(
        "CREATE OR REPLACE FUNCTION {schema}.sync_command_proposal_tags() RETURNS trigger \
         LANGUAGE plpgsql AS $sync$
         -- scoping_tags v1, scoping_tags v2, {SCOPING_TAGS_MARKER}
         BEGIN
             IF TG_OP = 'DELETE' THEN
                 DELETE FROM {schema}.command_proposal_tags WHERE proposal_id = OLD.id;
                 RETURN OLD;
             END IF;
             IF TG_OP = 'UPDATE' THEN
                 IF NEW.tags IS NOT DISTINCT FROM OLD.tags
                    AND NEW.command_type_name IS NOT DISTINCT FROM OLD.command_type_name
                    AND NEW.status IS NOT DISTINCT FROM OLD.status
                    AND NEW.created_at IS NOT DISTINCT FROM OLD.created_at THEN
                     RETURN NEW;
                 END IF;
                 IF NEW.tags IS NOT DISTINCT FROM OLD.tags
                    AND NEW.command_type_name IS NOT DISTINCT FROM OLD.command_type_name
                    AND NEW.created_at IS NOT DISTINCT FROM OLD.created_at THEN
                     UPDATE {schema}.command_proposal_tags
                        SET status = NEW.status
                      WHERE proposal_id = NEW.id
                        AND status IS DISTINCT FROM NEW.status;
                     RETURN NEW;
                 END IF;
                 DELETE FROM {schema}.command_proposal_tags WHERE proposal_id = OLD.id;
             END IF;
             INSERT INTO {schema}.command_proposal_tags
                 (tag_key, tag_value, command_type_name, status, created_at, proposal_id)
             SELECT DISTINCT t->>'key', t->>'value', NEW.command_type_name, NEW.status, NEW.created_at, NEW.id
               FROM jsonb_array_elements(NEW.tags) AS t
              WHERE jsonb_typeof(t->'value') = 'string'
                AND t->>'key' IS NOT NULL
             ON CONFLICT (tag_key, tag_value, proposal_id) DO NOTHING;
             RETURN NEW;
         END;
         $sync$"
    )
}

pub(super) fn sync_parked_delivery_tags_fn_sql(schema: &str) -> String {
    format!(
        "CREATE OR REPLACE FUNCTION {schema}.sync_parked_delivery_tags() RETURNS trigger \
         LANGUAGE plpgsql AS $sync$
         -- scoping_tags v1, scoping_tags v2, {SCOPING_TAGS_MARKER}
         BEGIN
             IF TG_OP = 'DELETE' THEN
                 DELETE FROM {schema}.parked_delivery_tags WHERE delivery_id = OLD.id;
                 RETURN OLD;
             END IF;
             IF TG_OP = 'UPDATE' THEN
                 IF NEW.tags IS NOT DISTINCT FROM OLD.tags
                    AND NEW.kind IS NOT DISTINCT FROM OLD.kind
                    AND NEW.target_bounded_context IS NOT DISTINCT FROM OLD.target_bounded_context
                    AND NEW.target_command_type IS NOT DISTINCT FROM OLD.target_command_type
                    AND NEW.access_token_id IS NOT DISTINCT FROM OLD.access_token_id
                    AND NEW.first_failed_at IS NOT DISTINCT FROM OLD.first_failed_at
                    AND NEW.id IS NOT DISTINCT FROM OLD.id
                    AND (NEW.request_json ? 'payload') IS NOT DISTINCT FROM (OLD.request_json ? 'payload') THEN
                     RETURN NEW;
                 END IF;
                 DELETE FROM {schema}.parked_delivery_tags WHERE delivery_id = OLD.id;
             END IF;
             IF NEW.kind IN ('external_event', 'command_trigger')
                AND NOT (NEW.request_json ? 'payload') THEN
                 RETURN NEW;
             END IF;
             INSERT INTO {schema}.parked_delivery_tags
                 (tag_key, tag_value, kind, target_bounded_context, target_command_type, access_token_id, first_failed_at, delivery_id)
             SELECT DISTINCT t->>'key', t->>'value', NEW.kind, NEW.target_bounded_context,
                             NEW.target_command_type, NEW.access_token_id, NEW.first_failed_at, NEW.id
               FROM jsonb_array_elements(NEW.tags) AS t
              WHERE jsonb_typeof(t->'value') = 'string'
                AND t->>'key' IS NOT NULL
             ON CONFLICT (tag_key, tag_value, delivery_id) DO NOTHING;
             RETURN NEW;
         END;
         $sync$"
    )
}

fn command_proposal_tags_table_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.command_proposal_tags (
            tag_key TEXT NOT NULL,
            tag_value TEXT NOT NULL,
            command_type_name TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            proposal_id TEXT NOT NULL,
            PRIMARY KEY (tag_key, tag_value, proposal_id)
        )"
    )
}

/// DDL for `{schema}.command_proposals` including the SQL-maintained `tags`
/// JSONB column (`provision_bounded_context_schema` & `ensure_command_approval_tables`).
///
/// `payload` is encrypted at rest as `commands.payload` is; `metadata_*`
/// mirror `commands` so approval replays the ordinary submission pipeline;
/// `command_external_id` is `commands.external_id` once approval produced one.
pub(super) fn command_proposals_table_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.command_proposals (
            id TEXT PRIMARY KEY,
            command_type_name TEXT NOT NULL REFERENCES {schema}.command_types (name),
            payload TEXT NOT NULL,
            metadata_version BIGINT NOT NULL,
            metadata_client_id TEXT NOT NULL,
            metadata_created_at TIMESTAMPTZ NOT NULL,
            metadata_correlation_id TEXT,
            metadata_causation_id TEXT,
            status TEXT NOT NULL CHECK (status IN \
                ('pending', 'approving', 'approved', 'rejected', 'expired', 'forgotten')),
            idempotency_key TEXT,
            created_at TIMESTAMPTZ NOT NULL,
            expires_at TIMESTAMPTZ,
            decided_at TIMESTAMPTZ,
            decided_by_role_id TEXT REFERENCES public.roles (id),
            rejection_reason TEXT,
            rejection_kind TEXT,
            command_external_id TEXT REFERENCES {schema}.commands (external_id),
            tags JSONB NOT NULL DEFAULT '[]'::jsonb
        )"
    )
}

fn parked_delivery_tags_table_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.parked_delivery_tags (
            tag_key TEXT NOT NULL,
            tag_value TEXT NOT NULL,
            kind TEXT NOT NULL,
            target_bounded_context TEXT,
            target_command_type TEXT,
            access_token_id TEXT,
            first_failed_at TIMESTAMPTZ NOT NULL,
            delivery_id TEXT NOT NULL,
            PRIMARY KEY (tag_key, tag_value, delivery_id)
        )"
    )
}

fn command_proposal_trigger_ddl(schema: &str) -> String {
    format!(
        "DROP TRIGGER IF EXISTS command_proposals_sync_tags ON {schema}.command_proposals;
         CREATE TRIGGER command_proposals_sync_tags
             AFTER INSERT OR UPDATE OR DELETE ON {schema}.command_proposals
             FOR EACH ROW EXECUTE FUNCTION {schema}.sync_command_proposal_tags()"
    )
}

fn parked_delivery_trigger_ddl(schema: &str) -> String {
    format!(
        "DROP TRIGGER IF EXISTS parked_deliveries_sync_tags ON {schema}.parked_deliveries;
         CREATE TRIGGER parked_deliveries_sync_tags
             AFTER INSERT OR UPDATE OR DELETE ON {schema}.parked_deliveries
             FOR EACH ROW EXECUTE FUNCTION {schema}.sync_parked_delivery_tags()"
    )
}

/// Provisions the scoping-tag functions, child tables, triggers, and all 10
/// `SCOPING_TAG_INDEXES` inside `provision_bounded_context_schema`.
pub(super) async fn provision_scoping_tags(
    conn: &mut sqlx::PgConnection,
    bounded_context: &str,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    for ddl in [
        extract_plain_tags_fn_sql(&schema),
        sync_command_proposal_tags_fn_sql(&schema),
        sync_parked_delivery_tags_fn_sql(&schema),
        command_proposal_tags_table_ddl(&schema),
        parked_delivery_tags_table_ddl(&schema),
        command_proposal_trigger_ddl(&schema),
        parked_delivery_trigger_ddl(&schema),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
            .execute(&mut *conn)
            .await?;
    }
    for spec in SCOPING_TAG_INDEXES {
        sqlx::query(sqlx::AssertSqlSafe(spec.create_sql(&schema, false)))
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

const PARKED_HYDRATION_PREDICATE: &str =
    "(p.kind IN ('cross_context_route', 'deadline') OR (p.request_json ? 'payload'))";

fn parked_delivery_valid_parent_exists_sql(schema: &str) -> String {
    format!(
        "EXISTS (
             SELECT 1
               FROM {schema}.parked_deliveries p
              WHERE p.id = t.delivery_id
                AND {PARKED_HYDRATION_PREDICATE}
         )"
    )
}

fn command_proposal_expected_tags_expr(schema: &str) -> String {
    format!(
        "COALESCE(
            (SELECT {schema}.extract_plain_tags(ct.tag_mappings, p.payload)
               FROM {schema}.command_types ct
              WHERE ct.name = p.command_type_name),
            '[]'::jsonb
        )"
    )
}

fn parked_delivery_expected_tags_expr(schema: &str, this_bc_literal: &str) -> String {
    format!(
        "COALESCE(
            CASE
                WHEN p.kind IN ('cross_context_route', 'deadline')
                     AND p.target_bounded_context = {this_bc_literal} THEN
                    (SELECT {schema}.extract_plain_tags(ct.tag_mappings, p.request_json::text)
                       FROM {schema}.command_types ct
                      WHERE ct.name = p.target_command_type)
                WHEN p.kind = 'external_event'
                     AND p.access_token_id IS NOT NULL
                     AND (p.request_json ? 'payload') THEN
                    (SELECT {schema}.extract_plain_tags(et.tag_mappings, (p.request_json->'payload')::text)
                       FROM {schema}.access_tokens tok
                       JOIN {schema}.event_types et ON et.name = tok.event_type_name
                      WHERE tok.id = p.access_token_id
                        AND tok.kind = 'external_event')
                WHEN p.kind = 'command_trigger'
                     AND p.access_token_id IS NOT NULL
                     AND (p.request_json ? 'payload') THEN
                    (SELECT {schema}.extract_plain_tags(ct.tag_mappings, (p.request_json->'payload')::text)
                       FROM {schema}.access_tokens tok
                       JOIN {schema}.command_types ct ON ct.name = tok.command_type_name
                      WHERE tok.id = p.access_token_id
                        AND tok.kind = 'command')
                ELSE '[]'::jsonb
            END,
            '[]'::jsonb
        )"
    )
}

/// Idempotently installs functions, adds `tags` columns, creates child tables,
/// backfills existing pre-0.5 rows (or repairs drifted rows / cleans up
/// stray child rows after a function upgrade or `proconfig` drift) under
/// `SHARE ROW EXCLUSIVE`, and attaches sync triggers — all in one transaction
/// so healing `extract_plain_tags` and repairing both tables is atomic. Never
/// creates the 10 `MANAGED_INDEXES` (which `build_concurrent_indexes` builds
/// concurrently outside a transaction).
pub(super) async fn ensure_scoping_tags(
    pool: &Pool,
    bounded_context: &str,
) -> crate::error::Result<()> {
    let schema = schema_ident(bounded_context);
    let cp_lock_key = format!("skilj_cp_scoping_tags:{schema}");
    let pd_lock_key = format!("skilj_pd_scoping_tags:{schema}");
    let mut tx = pool.begin().await?;
    // Acquire advisory locks in canonical `cp` -> `pd` order (matching older
    // `v1` binaries' sequential `cp` then `pd` transactions).
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1)::bigint)")
        .bind(&cp_lock_key)
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1)::bigint)")
        .bind(&pd_lock_key)
        .execute(&mut *tx)
        .await?;

    let (
        fn_extract_ok,
        fn_sync_cp_ok,
        fn_sync_pd_ok,
        cp_parent_ok,
        cp_objects_ok,
        pd_parent_ok,
        pd_objects_ok,
    ): (bool, bool, bool, bool, bool, bool, bool) = sqlx::query_as(
        "SELECT
            COALESCE((
                SELECT p.prosrc LIKE $1
                   AND p.proconfig IS NOT DISTINCT FROM ARRAY['extra_float_digits=1']
                  FROM pg_proc p
                 WHERE p.oid = to_regprocedure($2)
            ), false),
            COALESCE((
                SELECT p.prosrc LIKE $1
                   AND p.proconfig IS NULL
                  FROM pg_proc p
                 WHERE p.oid = to_regprocedure($3)
            ), false),
            COALESCE((
                SELECT p.prosrc LIKE $1
                   AND p.proconfig IS NULL
                  FROM pg_proc p
                 WHERE p.oid = to_regprocedure($4)
            ), false),
            to_regclass($5) IS NOT NULL,
            to_regclass($6) IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM pg_attribute a
                     WHERE a.attrelid = to_regclass($5) AND a.attname = 'tags' AND NOT a.attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_trigger t
                     WHERE t.tgrelid = to_regclass($5) AND t.tgname = 'command_proposals_sync_tags'
                       AND NOT t.tgisinternal
                ),
            to_regclass($7) IS NOT NULL,
            to_regclass($8) IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM pg_attribute a
                     WHERE a.attrelid = to_regclass($7) AND a.attname = 'tags' AND NOT a.attisdropped
                )
                AND EXISTS (
                    SELECT 1 FROM pg_trigger t
                     WHERE t.tgrelid = to_regclass($7) AND t.tgname = 'parked_deliveries_sync_tags'
                       AND NOT t.tgisinternal
                )",
    )
    .bind(format!("%{SCOPING_TAGS_MARKER}%"))
    .bind(format!("{schema}.extract_plain_tags(jsonb, text)"))
    .bind(format!("{schema}.sync_command_proposal_tags()"))
    .bind(format!("{schema}.sync_parked_delivery_tags()"))
    .bind(format!("{schema}.command_proposals"))
    .bind(format!("{schema}.command_proposal_tags"))
    .bind(format!("{schema}.parked_deliveries"))
    .bind(format!("{schema}.parked_delivery_tags"))
    .fetch_one(&mut *tx)
    .await?;

    let cp_needs_backfill = cp_parent_ok && !cp_objects_ok;
    let cp_needs_repair = cp_parent_ok && cp_objects_ok && !fn_extract_ok;
    let pd_needs_backfill = pd_parent_ok && !pd_objects_ok;
    let pd_needs_repair = pd_parent_ok && pd_objects_ok && (!fn_extract_ok || !fn_sync_pd_ok);

    if fn_extract_ok
        && fn_sync_cp_ok
        && fn_sync_pd_ok
        && !cp_needs_backfill
        && !cp_needs_repair
        && !pd_needs_backfill
        && !pd_needs_repair
    {
        crate::db::commit(tx).await?;
        return Ok(());
    }

    if !fn_extract_ok {
        sqlx::raw_sql(sqlx::AssertSqlSafe(extract_plain_tags_fn_sql(&schema)))
            .execute(&mut *tx)
            .await?;
    }
    if !fn_sync_cp_ok {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sync_command_proposal_tags_fn_sql(
            &schema,
        )))
        .execute(&mut *tx)
        .await?;
    }
    if !fn_sync_pd_ok {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sync_parked_delivery_tags_fn_sql(
            &schema,
        )))
        .execute(&mut *tx)
        .await?;
    }

    let cp_expected = command_proposal_expected_tags_expr(&schema);
    if cp_needs_backfill {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {schema}.command_proposals IN SHARE ROW EXCLUSIVE MODE;
             ALTER TABLE {schema}.command_proposals
                 ADD COLUMN IF NOT EXISTS tags JSONB NOT NULL DEFAULT '[]'::jsonb;
             {};
             UPDATE {schema}.command_proposals p
                SET tags = {cp_expected};
             DELETE FROM {schema}.command_proposal_tags;
             INSERT INTO {schema}.command_proposal_tags
                 (tag_key, tag_value, command_type_name, status, created_at, proposal_id)
             SELECT DISTINCT t->>'key', t->>'value', p.command_type_name, p.status, p.created_at, p.id
               FROM {schema}.command_proposals p,
                    jsonb_array_elements(p.tags) AS t
              WHERE jsonb_typeof(t->'value') = 'string'
                AND t->>'key' IS NOT NULL
             ON CONFLICT (tag_key, tag_value, proposal_id) DO NOTHING;
             {}",
            command_proposal_tags_table_ddl(&schema),
            command_proposal_trigger_ddl(&schema),
        )))
        .execute(&mut *tx)
        .await?;
    } else if cp_needs_repair {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {schema}.command_proposals IN SHARE ROW EXCLUSIVE MODE;
             UPDATE {schema}.command_proposals p
                SET tags = {cp_expected}
              WHERE p.tags IS DISTINCT FROM {cp_expected};"
        )))
        .execute(&mut *tx)
        .await?;
    }

    let this_bc_literal = sql_literal(bounded_context);
    let pd_expected = parked_delivery_expected_tags_expr(&schema, &this_bc_literal);
    if pd_needs_backfill {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {schema}.parked_deliveries IN SHARE ROW EXCLUSIVE MODE;
             ALTER TABLE {schema}.parked_deliveries
                 ADD COLUMN IF NOT EXISTS tags JSONB NOT NULL DEFAULT '[]'::jsonb;
             {};
             UPDATE {schema}.parked_deliveries p
                SET tags = {pd_expected};
             DELETE FROM {schema}.parked_delivery_tags;
             INSERT INTO {schema}.parked_delivery_tags
                 (tag_key, tag_value, kind, target_bounded_context, target_command_type, access_token_id, first_failed_at, delivery_id)
             SELECT DISTINCT t->>'key', t->>'value', p.kind, p.target_bounded_context,
                             p.target_command_type, p.access_token_id, p.first_failed_at, p.id
               FROM {schema}.parked_deliveries p,
                    jsonb_array_elements(p.tags) AS t
              WHERE jsonb_typeof(t->'value') = 'string'
                AND t->>'key' IS NOT NULL
             ON CONFLICT (tag_key, tag_value, delivery_id) DO NOTHING;
             {}",
            parked_delivery_tags_table_ddl(&schema),
            parked_delivery_trigger_ddl(&schema),
        )))
        .execute(&mut *tx)
        .await?;
    } else if pd_needs_repair {
        let cleanup_sql = if !fn_sync_pd_ok {
            format!(
                "DELETE FROM {schema}.parked_delivery_tags t
                  WHERE NOT EXISTS (
                      SELECT 1
                        FROM {schema}.parked_deliveries p
                       WHERE p.id = t.delivery_id
                         AND {PARKED_HYDRATION_PREDICATE}
                  );"
            )
        } else {
            String::new()
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {schema}.parked_deliveries IN SHARE ROW EXCLUSIVE MODE;
             UPDATE {schema}.parked_deliveries p
                SET tags = {pd_expected}
              WHERE p.tags IS DISTINCT FROM {pd_expected};
             {cleanup_sql}"
        )))
        .execute(&mut *tx)
        .await?;
    }

    crate::db::commit(tx).await
}

/// The SQL query `list_command_proposals_page` executes for scoped admin reads:
/// two LATERAL-per-`command_type` arms (un-tenanted on `command_proposals`,
/// tenanted on `command_proposal_tags`), using conditional status and cursor
/// predicates so PostgreSQL selects `*_by_type[_status]_order`.
///
/// Bind parameters: `$1 = scope`, `$2 = limit`, followed in order by optional
/// `command_type_name`, `status`, and `(after.created_at, after.id)`.
pub fn command_proposals_scoped_sql(
    schema: &str,
    filter_command_type: bool,
    filter_status: bool,
    has_after: bool,
) -> String {
    let mut next_param = 3_usize;
    let ct_filter = if filter_command_type {
        let p = next_param;
        next_param += 1;
        format!(" AND ct.name = ${p}")
    } else {
        String::new()
    };
    let (p_status_filter, t_status_filter) = if filter_status {
        let p = next_param;
        next_param += 1;
        (
            format!(" AND p.status = ${p}"),
            format!(" AND t.status = ${p}"),
        )
    } else {
        (String::new(), String::new())
    };
    let (p_cursor_filter, t_cursor_filter) = if has_after {
        let ts_p = next_param;
        let id_p = next_param + 1;
        (
            format!(" AND (p.created_at, p.id) > (${ts_p}, ${id_p})"),
            format!(" AND (t.created_at, t.proposal_id) > (${ts_p}, ${id_p})"),
        )
    } else {
        (String::new(), String::new())
    };
    let proposal_cols_p = PROPOSAL_COLUMNS
        .split(", ")
        .map(|col| format!("p.{}", col.trim()))
        .collect::<Vec<_>>()
        .join(", ");

    format!(
        "WITH top_ids AS (
             SELECT lat.id, lat.created_at
               FROM (
                   SELECT ct.name
                     FROM {schema}.command_types ct
                    WHERE ct.owner_tag_key IS NULL{ct_filter}
               ) ct
               CROSS JOIN LATERAL (
                   SELECT p.id, p.created_at
                     FROM {schema}.command_proposals p
                    WHERE p.command_type_name = ct.name{p_status_filter}{p_cursor_filter}
                    ORDER BY p.created_at, p.id
                    LIMIT $2
               ) lat
             UNION ALL
             SELECT lat.id, lat.created_at
               FROM (
                   SELECT ct.name, ct.owner_tag_key
                     FROM {schema}.command_types ct
                    WHERE ct.owner_tag_key IS NOT NULL{ct_filter}
               ) ct
               CROSS JOIN LATERAL (
                   SELECT t.proposal_id AS id, t.created_at
                     FROM {schema}.command_proposal_tags t
                    WHERE t.tag_key = ct.owner_tag_key
                      AND t.tag_value = $1
                      AND t.command_type_name = ct.name{t_status_filter}{t_cursor_filter}
                      AND EXISTS (
                          SELECT 1
                            FROM {schema}.command_proposals p
                           WHERE p.id = t.proposal_id
                      )
                    ORDER BY t.created_at, t.proposal_id
                    LIMIT $2
               ) lat
             ORDER BY created_at, id
             LIMIT $2
         )
         SELECT {proposal_cols_p}
           FROM top_ids
           JOIN {schema}.command_proposals p ON p.id = top_ids.id
          ORDER BY top_ids.created_at, top_ids.id"
    )
}

fn parked_target_untenanted_arm(schema: &str, kind: &str, p_cursor: &str) -> String {
    format!(
        "SELECT lat.id, lat.first_failed_at
           FROM (
               SELECT ct.name
                 FROM {schema}.command_types ct
                WHERE ct.owner_tag_key IS NULL
           ) ct
           CROSS JOIN LATERAL (
               SELECT p.id, p.first_failed_at
                 FROM {schema}.parked_deliveries p
                WHERE p.kind = '{kind}'
                  AND p.target_bounded_context = $1
                  AND p.target_command_type = ct.name{p_cursor}
                ORDER BY p.first_failed_at DESC, p.id DESC
                LIMIT $3
           ) lat"
    )
}

fn parked_target_tenanted_arm(schema: &str, kind: &str, t_cursor: &str) -> String {
    let valid_parent = parked_delivery_valid_parent_exists_sql(schema);
    format!(
        "SELECT lat.id, lat.first_failed_at
           FROM (
               SELECT ct.name, ct.owner_tag_key
                 FROM {schema}.command_types ct
                WHERE ct.owner_tag_key IS NOT NULL
           ) ct
           CROSS JOIN LATERAL (
               SELECT t.delivery_id AS id, t.first_failed_at
                 FROM {schema}.parked_delivery_tags t
                WHERE t.tag_key = ct.owner_tag_key
                  AND t.tag_value = $2
                  AND t.kind = '{kind}'
                  AND t.target_bounded_context = $1
                  AND t.target_command_type = ct.name{t_cursor}
                  AND {valid_parent}
                ORDER BY t.first_failed_at DESC, t.delivery_id DESC
                LIMIT $3
           ) lat"
    )
}

fn parked_token_untenanted_arm(
    schema: &str,
    delivery_kind: &str,
    token_kind: &str,
    type_table: &str,
    fk_col: &str,
    p_cursor: &str,
) -> String {
    format!(
        "SELECT lat.id, lat.first_failed_at
           FROM (
               SELECT tok.id
                 FROM {schema}.access_tokens tok
                 JOIN {schema}.{type_table} ty ON ty.name = tok.{fk_col}
                WHERE tok.kind = '{token_kind}' AND ty.owner_tag_key IS NULL
           ) tok
           CROSS JOIN LATERAL (
               SELECT p.id, p.first_failed_at
                 FROM {schema}.parked_deliveries p
                WHERE p.access_token_id = tok.id
                  AND p.access_token_id IS NOT NULL
                  AND (p.request_json ? 'payload')
                  AND p.kind = '{delivery_kind}'{p_cursor}
                ORDER BY p.first_failed_at DESC, p.id DESC
                LIMIT $3
           ) lat"
    )
}

fn parked_token_tenanted_arm(
    schema: &str,
    delivery_kind: &str,
    token_kind: &str,
    type_table: &str,
    fk_col: &str,
    t_cursor: &str,
) -> String {
    let valid_parent = parked_delivery_valid_parent_exists_sql(schema);
    format!(
        "SELECT lat.id, lat.first_failed_at
           FROM (
               SELECT tok.id, ty.owner_tag_key
                 FROM {schema}.access_tokens tok
                 JOIN {schema}.{type_table} ty ON ty.name = tok.{fk_col}
                WHERE tok.kind = '{token_kind}' AND ty.owner_tag_key IS NOT NULL
           ) tok
           CROSS JOIN LATERAL (
               SELECT t.delivery_id AS id, t.first_failed_at
                 FROM {schema}.parked_delivery_tags t
                WHERE t.tag_key = tok.owner_tag_key
                  AND t.tag_value = $2
                  AND t.access_token_id = tok.id
                  AND t.access_token_id IS NOT NULL
                  AND t.kind = '{delivery_kind}'{t_cursor}
                  AND {valid_parent}
                ORDER BY t.first_failed_at DESC, t.delivery_id DESC
                LIMIT $3
           ) lat"
    )
}

/// The 8-arm LATERAL SQL query `list_parked_deliveries_page_scoped` executes
/// for scoped admin reads across all 4 un-tenanted and 4 tenanted rule arms.
///
/// Bind parameters: `$1 = bounded_context`, `$2 = scope`, `$3 = limit`, and
/// when `has_after`, `$4 = after.first_failed_at` and `$5 = after.id`.
pub fn parked_deliveries_scoped_sql(schema: &str, has_after: bool) -> String {
    let (p_cursor, t_cursor) = if has_after {
        (
            " AND (p.first_failed_at, p.id) < ($4, $5)",
            " AND (t.first_failed_at, t.delivery_id) < ($4, $5)",
        )
    } else {
        ("", "")
    };
    let arms = [
        parked_target_untenanted_arm(schema, "cross_context_route", p_cursor),
        parked_target_untenanted_arm(schema, "deadline", p_cursor),
        parked_token_untenanted_arm(
            schema,
            "external_event",
            "external_event",
            "event_types",
            "event_type_name",
            p_cursor,
        ),
        parked_token_untenanted_arm(
            schema,
            "command_trigger",
            "command",
            "command_types",
            "command_type_name",
            p_cursor,
        ),
        parked_target_tenanted_arm(schema, "cross_context_route", t_cursor),
        parked_target_tenanted_arm(schema, "deadline", t_cursor),
        parked_token_tenanted_arm(
            schema,
            "external_event",
            "external_event",
            "event_types",
            "event_type_name",
            t_cursor,
        ),
        parked_token_tenanted_arm(
            schema,
            "command_trigger",
            "command",
            "command_types",
            "command_type_name",
            t_cursor,
        ),
    ];
    let parked_cols_p = PARKED_DELIVERY_COLUMNS
        .split(", ")
        .map(|col| format!("p.{}", col.trim()))
        .collect::<Vec<_>>()
        .join(", ");

    format!(
        "WITH top_ids AS (
             {}
             ORDER BY first_failed_at DESC, id DESC
             LIMIT $3
         )
         SELECT {parked_cols_p}
           FROM top_ids
           JOIN {schema}.parked_deliveries p ON p.id = top_ids.id
          WHERE {PARKED_HYDRATION_PREDICATE}
          ORDER BY top_ids.first_failed_at DESC, top_ids.id DESC",
        arms.join("\n             UNION ALL\n             ")
    )
}

/// Single-statement CTE insert/upsert for `parked_deliveries` that acquires
/// `FOR SHARE` on any live in-schema owning rule row (`ct_direct`, `et_token`,
/// `ct_token`) in materialized CTEs joined via `FROM (VALUES (1)) _seed LEFT JOIN`
/// and fails closed with `tags = '[]'::jsonb` when the rule is absent,
/// foreign, or lacks `'payload'`.
///
/// Bind parameters: `$1..=$12` matching `parked_deliveries` columns plus
/// `$13 = bounded_context`.
pub(super) fn insert_parked_delivery_sql(schema: &str) -> String {
    format!(
        "WITH
         ct_direct AS MATERIALIZED (
             SELECT ct.tag_mappings
               FROM {schema}.command_types ct
              WHERE $3 IN ('cross_context_route', 'deadline')
                AND $6::text = $13::text
                AND ct.name = $7::text
                FOR SHARE OF ct
         ),
         et_token AS MATERIALIZED (
             SELECT et.tag_mappings
               FROM {schema}.access_tokens tok
               JOIN {schema}.event_types et ON et.name = tok.event_type_name
              WHERE $3 = 'external_event'
                AND $5::text IS NOT NULL
                AND tok.id = $5::text
                AND tok.kind = 'external_event'
                FOR SHARE OF et
         ),
         ct_token AS MATERIALIZED (
             SELECT ct.tag_mappings
               FROM {schema}.access_tokens tok
               JOIN {schema}.command_types ct ON ct.name = tok.command_type_name
              WHERE $3 = 'command_trigger'
                AND $5::text IS NOT NULL
                AND tok.id = $5::text
                AND tok.kind = 'command'
                FOR SHARE OF ct
         )
         INSERT INTO {schema}.parked_deliveries
             (id, source, kind, identifier, access_token_id, target_bounded_context,
              target_command_type, request_json, error, attempt_count, first_failed_at,
              last_failed_at, tags)
         SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
                COALESCE(
                    CASE
                        WHEN $3 IN ('cross_context_route', 'deadline')
                             AND $6::text = $13::text THEN
                            {schema}.extract_plain_tags(ct_direct.tag_mappings, $8::text)
                        WHEN $3 = 'external_event'
                             AND ($8::jsonb ? 'payload') THEN
                            {schema}.extract_plain_tags(et_token.tag_mappings, ($8::jsonb->'payload')::text)
                        WHEN $3 = 'command_trigger'
                             AND ($8::jsonb ? 'payload') THEN
                            {schema}.extract_plain_tags(ct_token.tag_mappings, ($8::jsonb->'payload')::text)
                        ELSE '[]'::jsonb
                    END,
                    '[]'::jsonb
                )
           FROM (VALUES (1)) _seed
           LEFT JOIN ct_direct ON TRUE
           LEFT JOIN et_token ON TRUE
           LEFT JOIN ct_token ON TRUE
         ON CONFLICT (source, kind, identifier, (COALESCE(access_token_id, ''))) DO UPDATE SET
             target_bounded_context = EXCLUDED.target_bounded_context,
             target_command_type = EXCLUDED.target_command_type,
             request_json = EXCLUDED.request_json,
             error = EXCLUDED.error,
             attempt_count = EXCLUDED.attempt_count,
             last_failed_at = EXCLUDED.last_failed_at,
             tags = EXCLUDED.tags
         RETURNING {PARKED_DELIVERY_COLUMNS}"
    )
}

/// Checks whether a parked delivery is visible to a scoped admin using
/// persisted `parked_deliveries.tags` and the live in-schema owning rule's
/// `owner_tag_key`, failing closed when the rule cannot be resolved or payload
/// is absent.
pub(super) async fn parked_delivery_in_scope_db(
    pool: &Pool,
    bounded_context: &str,
    delivery_id: &str,
    scope: Option<&str>,
) -> crate::error::Result<bool> {
    let Some(scope) = scope else {
        return Ok(true);
    };
    let schema = schema_ident(bounded_context);
    let in_scope: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE((
             SELECT CASE
                 WHEN owner_tag_key IS NULL THEN TRUE
                 ELSE EXISTS (
                     SELECT 1
                       FROM jsonb_array_elements(resolved.tags) AS t
                      WHERE t->>'key' = resolved.owner_tag_key
                        AND jsonb_typeof(t->'value') = 'string'
                        AND t->>'value' = $3
                 )
             END
             FROM (
                 SELECT p.tags,
                        CASE
                            WHEN p.kind IN ('cross_context_route', 'deadline')
                                 AND p.target_bounded_context = $1 THEN
                                (SELECT ct.owner_tag_key
                                   FROM {schema}.command_types ct
                                  WHERE ct.name = p.target_command_type)
                            WHEN p.kind = 'external_event'
                                 AND p.access_token_id IS NOT NULL
                                 AND (p.request_json ? 'payload') THEN
                                (SELECT et.owner_tag_key
                                   FROM {schema}.access_tokens tok
                                   JOIN {schema}.event_types et ON et.name = tok.event_type_name
                                  WHERE tok.id = p.access_token_id
                                    AND tok.kind = 'external_event')
                            WHEN p.kind = 'command_trigger'
                                 AND p.access_token_id IS NOT NULL
                                 AND (p.request_json ? 'payload') THEN
                                (SELECT ct.owner_tag_key
                                   FROM {schema}.access_tokens tok
                                   JOIN {schema}.command_types ct ON ct.name = tok.command_type_name
                                  WHERE tok.id = p.access_token_id
                                    AND tok.kind = 'command')
                            ELSE NULL
                        END AS owner_tag_key,
                        CASE
                            WHEN p.kind IN ('cross_context_route', 'deadline')
                                 AND p.target_bounded_context = $1 THEN
                                EXISTS (
                                    SELECT 1
                                      FROM {schema}.command_types ct
                                     WHERE ct.name = p.target_command_type
                                )
                            WHEN p.kind = 'external_event'
                                 AND p.access_token_id IS NOT NULL
                                 AND (p.request_json ? 'payload') THEN
                                EXISTS (
                                    SELECT 1
                                      FROM {schema}.access_tokens tok
                                      JOIN {schema}.event_types et ON et.name = tok.event_type_name
                                     WHERE tok.id = p.access_token_id
                                       AND tok.kind = 'external_event'
                                )
                            WHEN p.kind = 'command_trigger'
                                 AND p.access_token_id IS NOT NULL
                                 AND (p.request_json ? 'payload') THEN
                                EXISTS (
                                    SELECT 1
                                      FROM {schema}.access_tokens tok
                                      JOIN {schema}.command_types ct ON ct.name = tok.command_type_name
                                     WHERE tok.id = p.access_token_id
                                       AND tok.kind = 'command'
                                )
                            ELSE FALSE
                        END AS rule_resolved
                   FROM {schema}.parked_deliveries p
                  WHERE p.id = $2
             ) resolved
             WHERE resolved.rule_resolved
         ), FALSE)"
    )))
    .bind(bounded_context)
    .bind(delivery_id)
    .bind(scope)
    .fetch_one(pool)
    .await?;
    Ok(in_scope)
}
