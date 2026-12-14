-- The tag trigger function skilj created from PostgreSQL 19 on before #258,
-- unreleased, for `skilj-core/tests/tag_indexed_events.rs` to put a bounded
-- context back in that state (docs/architecture.md §270). `@SCHEMA@` is the
-- schema. skilj-core/src/db/sql/index_event_tags_pg19.sql as it was then.
    -- PostgreSQL 19 and later (DO_SELECT_MAJOR): one statement adds the tags
    -- the dictionary lacks and resolves every incoming tag's id, through
    -- the dictionary's unique index only (docs/architecture.md §268).
    CREATE OR REPLACE FUNCTION @SCHEMA@.index_event_tags() RETURNS trigger
    LANGUAGE plpgsql AS $index$
    BEGIN
        -- PostgreSQL 19: one statement adds the tags the dictionary lacks and
        -- returns the id of every incoming tag, inserted, found, or inserted
        -- by a concurrent transaction this one waited for (ON CONFLICT DO SELECT).
        WITH resolved AS (
            INSERT INTO @SCHEMA@.event_tag_values(tag_key, tag_value)
                SELECT DISTINCT t->>'key', t->>'value'
                FROM new_events n, jsonb_array_elements(n.tags) t
                ORDER BY 1, 2 NULLS FIRST
                ON CONFLICT (tag_key, tag_value) DO SELECT
                RETURNING id, tag_key AS k, tag_value AS v
        )
        INSERT INTO @SCHEMA@.event_tag_refs
            SELECT r.id, n.event_type_name, n.sequence
            FROM new_events n, jsonb_array_elements(n.tags) t
            JOIN resolved r ON r.k = t->>'key' AND coalesce(r.v, '') = coalesce(t->>'value', '')
                AND (r.v IS NULL) = (t->>'value' IS NULL);
        RETURN NULL;
    END $index$;
