# Read replicas with WAIT FOR LSN: the PostgreSQL 19 experiment (#210)

Measured 2026-12-13, for docs/architecture.md [§269](architecture.md#read-replicas-wait-for-lsn),
which holds the verdict and the design. This page holds how it was measured: the
setup, skilj's captured append transaction and the procedure that replays it, the
commands, the settings and the numbers, so it can be run again. No script is
checked in; everything below ran from a scratch directory.

The questions: how long does `WAIT FOR LSN` on a streaming hot standby wait for an
LSN the primary hands out right after a commit, at no load and under skilj's own
append load; what does reading that LSN cost the append path; is the LSN read
after `COMMIT` ever below the transaction's own commit record; and what a
standby reports about its timeline and its WAL receiver, which the routing check
of §269 (4) reads.

## Results

- **Wait at no load:** p50 2.6 ms, p99 4.2 ms, max 12.3 ms, over 2,000 waits.
- **Wait under the replayed append load** (8 clients; 1 or 16 commands per
  transaction; unthrottled and at about half rate; up to about 1,500 commands a
  second): p50 3.9-5.4 ms, p99 8.7-38 ms, max 98 ms, over 4,000 waits.
- **Timeouts:** none, at a 1 s and at a 100 ms `TIMEOUT`.
- **The token's cost:** one statement after `COMMIT`, 0.10-0.13 ms per
  transaction under load for `pg_current_wal_lsn()`; with the epoch in the same
  statement, 0.055 ms against 0.047 ms at no load. The throughput runs were too
  noisy to show a difference that small.
- **The token's guarantee:** 3,000 of 3,000 commits, read right after `COMMIT`
  on the same session under 16 concurrent writers, had their own commit record's
  end at or below both the write and the flush LSN.
- **A disconnected standby** keeps reporting the primary's timeline and serves
  stale rows; only its WAL receiver's status shows it.

These are from one host (Docker on WSL2), with no network between the servers.
See [Limits](#limits).

## Setup

Server: `postgres:19-alpine`, local image, `PostgreSQL 19.0 on
x86_64-pc-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit`. Docker
29.6.1 on WSL2 (kernel 6.18.33.2-microsoft-standard-WSL2, 22 CPUs). Defaults
except where stated: `fsync = on`, `synchronous_commit = on`, `full_page_writes
= on`, `wal_level = replica`, `shared_buffers` 128 MB, `max_wal_size` 1 GB,
`checkpoint_timeout` 5 min, `hot_standby_feedback = off`, asynchronous
replication.

The primary, published on a loopback port so skilj-demo can reach it, logging
every statement for the capture:

```sh
docker run --rm -d --name factory-skilj-210-pg -p 127.0.0.1:55210:5432 \
  -e POSTGRES_PASSWORD=x postgres:19-alpine \
  -c log_statement=all -c log_min_duration_statement=-1
```

The standby, in the primary's network namespace, from a base backup:

```sh
docker run --rm -d --name factory-skilj-210-pg-standby \
  --network container:factory-skilj-210-pg --user postgres --entrypoint sh \
  postgres:19-alpine -c 'pg_basebackup -h 127.0.0.1 -U postgres -D /tmp/sb -R -X stream -c fast \
    && chmod 700 /tmp/sb && exec postgres -D /tmp/sb -p 5433'
```

`pg_stat_replication` on the primary then shows `walreceiver | streaming |
async`, and `pg_is_in_recovery()` on the standby is true. Both containers were
stopped at the end.

## Capturing skilj's append transaction

skilj-demo (the workspace at a9db0e1, `cargo build -p skilj-demo --bin server`)
provisioned its bounded contexts on the primary and minted command tokens:

```sh
DATABASE_URL=postgres://postgres:x@127.0.0.1:55210/postgres PORT=58210 target/debug/server
curl -H "authorization: Bearer <DepositMoney token>" -H 'content-type: application/json' \
  -d '{"payload":{"account_id":"a1","amount":100}}' http://localhost:58210/v1/commands/trigger
```

The answer was `{"accepted":true,"triggeredEventSequences":[0],...}`. The
primary's log holds that command's transaction, as the batch leader sent it
(`banking` has the sync projection `AccountBalance`, so its writes are in the
same transaction):

```text
statement: BEGIN
execute sqlx_s_23: SELECT generation::TEXT FROM bounded_contexts WHERE name = $1 FOR KEY SHARE
Parameters: $1 = 'banking'
execute sqlx_s_24: SELECT next_value, (to_jsonb(s) ->> 'max_payload_bytes')::bigint, (to_jsonb(s) ->> 'warn_payload_bytes')::bigint FROM "bc_banking".sequence s WHERE set_config('idle_in_transaction_session_timeout', $1, true) IS NOT NULL FOR UPDATE
Parameters: $1 = '30000ms'
execute sqlx_s_25: SELECT name FROM "bc_banking".projections WHERE sync ORDER BY name
statement: SAVEPOINT skilj_batch_as_set; UPDATE "bc_banking".sequence SET next_value = next_value + 1
execute sqlx_s_26: INSERT INTO "bc_banking".commands (external_id, command_type_name, payload, metadata_type, metadata_version, metadata_client_id, metadata_created_at, metadata_correlation_id, metadata_causation_id, consistency_tags, consistency_boundary, consistency_query) SELECT external_id, command_type_name, payload, metadata_type, metadata_version, client_id, created_at, correlation_id, causation_id, consistency_tags::jsonb, consistency_boundary, consistency_query::jsonb FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::bigint[], $6::text[], $7::timestamptz[], $8::text[], $9::text[], $10::text[], $11::bigint[], $12::text[]) AS u(external_id, command_type_name, payload, metadata_type, metadata_version, client_id, created_at, correlation_id, causation_id, consistency_tags, consistency_boundary, consistency_query) RETURNING id, external_id
Parameters: $1 = '{4047b322ee8196876b803b10b55ba0e4}', $2 = '{DepositMoney}', $3 = '{"{\"account_id\":\"a1\",\"amount\":100}"}', $4 = '{DepositMoney}', $5 = '{1}', $6 = '{a8c68603efbc06a3a42f8f3a0e0101d2}', $7 = '{"2026-12-13 10:56:15.224819+00"}', $8 = '{5daf175885851179130d9a0699fbc310}', $9 = '{NULL}', $10 = '{"[{\"key\":\"account\",\"value\":\"a1\"}]"}', $11 = '{NULL}', $12 = '{"[{\"event_types\":[],\"tags\":[],\"latest\":null}]"}'
execute sqlx_s_27: INSERT INTO "bc_banking".events (sequence, event_type_name, payload, metadata_type, metadata_version, metadata_client_id, metadata_created_at, metadata_correlation_id, metadata_causation_id, tags, origin_kind, origin_source_content, origin_source_context, origin_command_id) SELECT sequence, event_type_name, payload, metadata_type, metadata_version, client_id, created_at, correlation_id, causation_id, tags::jsonb, 'command_triggered', NULL, NULL, command_id FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[], $5::bigint[], $6::text[], $7::timestamptz[], $8::text[], $9::text[], $10::text[], $11::bigint[]) AS u(sequence, event_type_name, payload, metadata_type, metadata_version, client_id, created_at, correlation_id, causation_id, tags, command_id)
Parameters: $1 = '{0}', $2 = '{MoneyDeposited}', $3 = '{"{\"account_id\":\"a1\",\"amount\":100}"}', $4 = '{MoneyDeposited}', $5 = '{1}', $6 = '{a8c68603efbc06a3a42f8f3a0e0101d2}', $7 = '{"2026-12-13 10:56:15.224819+00"}', $8 = '{5daf175885851179130d9a0699fbc310}', $9 = '{4047b322ee8196876b803b10b55ba0e4}', $10 = '{"[{\"key\":\"account\",\"value\":\"a1\"}]"}', $11 = '{1}'
execute sqlx_s_28: SELECT 1 FROM "bc_banking".projections WHERE name = $1 FOR NO KEY UPDATE
Parameters: $1 = 'AccountBalance'
execute sqlx_s_29: SELECT schema, EXISTS (SELECT 1 FROM "bc_banking".projection_rebuilds WHERE projection_name = $1) FROM "bc_banking".projections WHERE name = $1
Parameters: $1 = 'AccountBalance'
execute sqlx_s_30: INSERT INTO "bc_banking".projection_state (projection_name, key, state, updated_at) SELECT $1, key, $3, now() FROM unnest($2::text[]) AS key ON CONFLICT (projection_name, key) DO UPDATE SET state = "bc_banking".projection_state.state RETURNING key, as_of_sequence, state
Parameters: $1 = 'AccountBalance', $2 = '{a1}', $3 = '{"balance":0}'
execute sqlx_s_31: UPDATE "bc_banking".projection_state AS s SET state = u.state, owner = COALESCE(u.owner, s.owner), as_of_sequence = u.as_of_sequence, updated_at = now() FROM unnest($2::text[], $3::text[], $4::text[], $5::bigint[]) AS u(key, state, owner, as_of_sequence) WHERE s.projection_name = $1 AND s.key = u.key
Parameters: $1 = 'AccountBalance', $2 = '{a1}', $3 = '{"{\"balance\":100}"}', $4 = '{NULL}', $5 = '{0}'
execute sqlx_s_32: UPDATE "bc_banking".projections SET caught_up_to = $1 WHERE name = $2
Parameters: $1 = '0', $2 = 'AccountBalance'
statement: COMMIT
```

After the commit, another connection sends `SELECT pg_notify('skilj_events',
$1)` with `{"bounded_context":"banking","origin_instance_id":"...","sequence":0}`.
48 concurrent deposits then showed the batched form: the same statements, with
`next_value = next_value + 30` (and `+ 18`) and arrays of 30 (and 18) in each
`unnest`, and the projection's new state for each account in the batch. The
DCB pre-read and the deposit's decision run before the transaction and write
nothing; `DepositMoney` has no consistency query, so there is no re-check under
the lock. `log_statement` was turned off afterwards (`ALTER ROLE postgres SET
log_statement = 'none'`) and skilj-demo stopped.

## Replaying it

`append_batch(commands, events_per_command)` is that transaction with generated
parameters: one call is one transaction, holding the sequence row for `commands`
commands, as the batch leader does (at most `DEFAULT_MAX_BATCH_SIZE`, 256). The
batch's `SAVEPOINT` is a PL/pgSQL exception block, which is a subtransaction as
well. Accounts rotate over 100 values; payloads are the demo's, 33 bytes. Events
per command were 1 throughout.

```sql
-- skilj's batch-leader transaction for DepositMoney in the banking bounded
-- context, as captured from skilj-demo with log_statement=all (one command,
-- and a batch of 30). Parameters are generated per call. One CALL is one
-- transaction holding the sequence row for `commands` commands.
CREATE OR REPLACE PROCEDURE append_batch(commands int, events_per_command int)
LANGUAGE plpgsql AS $$
DECLARE
  v bigint;
  n int := commands * events_per_command;
  client text := 'a8c68603efbc06a3a42f8f3a0e0101d2';
  ext text[];
  accts text[];
  cmd_ids bigint[];
  seqs bigint[];
  ev_accts text[];
  ev_cmds bigint[];
  keys text[];
  cnt int;
BEGIN
  PERFORM generation::TEXT FROM bounded_contexts WHERE name = 'banking' FOR KEY SHARE;
  SELECT next_value INTO v FROM "bc_banking".sequence s
   WHERE set_config('idle_in_transaction_session_timeout', '30000ms', true) IS NOT NULL FOR UPDATE;
  PERFORM name FROM "bc_banking".projections WHERE sync ORDER BY name;
  BEGIN -- the batch's SAVEPOINT skilj_batch_as_set
    UPDATE "bc_banking".sequence SET next_value = next_value + n;
    SELECT array_agg(md5(random()::text)), array_agg('a' || ((v + i) % 100))
      INTO ext, accts FROM generate_series(1, commands) i;
    WITH ins AS (
      INSERT INTO "bc_banking".commands (external_id, command_type_name, payload, metadata_type,
        metadata_version, metadata_client_id, metadata_created_at, metadata_correlation_id,
        metadata_causation_id, consistency_tags, consistency_boundary, consistency_query)
      SELECT external_id, command_type_name, payload, metadata_type, metadata_version, client_id,
        created_at, correlation_id, causation_id, consistency_tags::jsonb, consistency_boundary,
        consistency_query::jsonb
      FROM unnest(ext,
                  array_fill('DepositMoney'::text, ARRAY[commands]),
                  (SELECT array_agg(format('{"account_id":"%s","amount":100}', a)) FROM unnest(accts) a),
                  array_fill('DepositMoney'::text, ARRAY[commands]),
                  array_fill(1::bigint, ARRAY[commands]),
                  array_fill(client, ARRAY[commands]),
                  array_fill(now(), ARRAY[commands]),
                  (SELECT array_agg(md5(random()::text)) FROM generate_series(1, commands)),
                  array_fill(NULL::text, ARRAY[commands]),
                  (SELECT array_agg(format('[{"key":"account","value":"%s"}]', a)) FROM unnest(accts) a),
                  array_fill(NULL::bigint, ARRAY[commands]),
                  array_fill('[{"event_types":[],"tags":[],"latest":null}]'::text, ARRAY[commands]))
        AS u(external_id, command_type_name, payload, metadata_type, metadata_version, client_id,
             created_at, correlation_id, causation_id, consistency_tags, consistency_boundary,
             consistency_query)
      RETURNING id, external_id)
    SELECT array_agg(ins.id ORDER BY o.ord) INTO cmd_ids
      FROM ins JOIN unnest(ext) WITH ORDINALITY AS o(external_id, ord) USING (external_id);
    SELECT array_agg(v + k ORDER BY k), array_agg(accts[(k - 1) / events_per_command + 1] ORDER BY k),
           array_agg(cmd_ids[(k - 1) / events_per_command + 1] ORDER BY k)
      INTO seqs, ev_accts, ev_cmds FROM generate_series(1, n) k;
    INSERT INTO "bc_banking".events (sequence, event_type_name, payload, metadata_type,
      metadata_version, metadata_client_id, metadata_created_at, metadata_correlation_id,
      metadata_causation_id, tags, origin_kind, origin_source_content, origin_source_context,
      origin_command_id)
    SELECT sequence, event_type_name, payload, metadata_type, metadata_version, client_id,
      created_at, correlation_id, causation_id, tags::jsonb, 'command_triggered', NULL, NULL,
      command_id
    FROM unnest(seqs,
                array_fill('MoneyDeposited'::text, ARRAY[n]),
                (SELECT array_agg(format('{"account_id":"%s","amount":100}', a)) FROM unnest(ev_accts) a),
                array_fill('MoneyDeposited'::text, ARRAY[n]),
                array_fill(1::bigint, ARRAY[n]),
                array_fill(client, ARRAY[n]),
                array_fill(now(), ARRAY[n]),
                (SELECT array_agg(md5(random()::text)) FROM generate_series(1, n)),
                (SELECT array_agg(md5(random()::text)) FROM generate_series(1, n)),
                (SELECT array_agg(format('[{"key":"account","value":"%s"}]', a)) FROM unnest(ev_accts) a),
                ev_cmds)
      AS u(sequence, event_type_name, payload, metadata_type, metadata_version, client_id,
           created_at, correlation_id, causation_id, tags, command_id);
  EXCEPTION WHEN OTHERS THEN RAISE;
  END;
  -- the sync projection AccountBalance, in the same transaction
  PERFORM 1 FROM "bc_banking".projections WHERE name = 'AccountBalance' FOR NO KEY UPDATE;
  PERFORM schema, EXISTS (SELECT 1 FROM "bc_banking".projection_rebuilds WHERE projection_name = 'AccountBalance')
     FROM "bc_banking".projections WHERE name = 'AccountBalance';
  SELECT array_agg(DISTINCT a) INTO keys FROM unnest(accts) a;
  WITH r AS (
    INSERT INTO "bc_banking".projection_state (projection_name, key, state, updated_at)
    SELECT 'AccountBalance', key, '{"balance":0}', now() FROM unnest(keys) AS key
    ON CONFLICT (projection_name, key) DO UPDATE SET state = "bc_banking".projection_state.state
    RETURNING key, as_of_sequence, state)
  SELECT count(*) INTO cnt FROM r;
  UPDATE "bc_banking".projection_state AS s SET state = u.state, owner = COALESCE(u.owner, s.owner),
         as_of_sequence = u.as_of_sequence, updated_at = now()
    FROM unnest(keys,
                (SELECT array_agg(format('{"balance":%s}', (random() * 10000)::int)) FROM unnest(keys)),
                array_fill(NULL::text, ARRAY[cardinality(keys)]),
                array_fill(v + n, ARRAY[cardinality(keys)])) AS u(key, state, owner, as_of_sequence)
   WHERE s.projection_name = 'AccountBalance' AND s.key = u.key;
  UPDATE "bc_banking".projections SET caught_up_to = v + n WHERE name = 'AccountBalance';
END $$;
```

pgbench, inside the primary's container, is only the concurrency driver. Its
script is the replayed transaction and the notification after it (`load.sql`):

```sql
CALL append_batch(:n, 1);
SELECT pg_notify('skilj_events', '{"bounded_context":"banking","origin_instance_id":"c6983d4b5248198b4fa84e56cb375a17","sequence":0}');
```

```sh
docker exec factory-skilj-210-pg pgbench -U postgres -n -M prepared -c 8 -j 4 -T 80 [-R <rate>] \
  -D n=<1|16> -f /tmp/load.sql postgres
```

Steady-state WAL per transaction, from `pg_current_wal_lsn()` around 2,000 calls
of `append_batch(1, 1)` and 300 of `append_batch(16, 1)`: 8.2 KB and 74.8 KB.
Every transaction's commit waits for its own flush while the next one waits for
the sequence row, so throughput is bound by the disk's flush time: one client
reached 209 transactions a second, at 4.8 ms each.

## Wait time on the standby

The measuring session, on the primary, appends one command with
`append_batch(1, 1)`, commits, reads `pg_current_wal_lsn()` as the next
expression, and times a `WAIT FOR LSN` on the standby through a persistent
`dblink` connection, on the server, so no client overhead is counted. Results
stay in memory until the loop ends, so the loop adds only its appends to the
WAL. `CREATE EXTENSION dblink` replicates; that is harmless.

```sql
CREATE EXTENSION IF NOT EXISTS dblink;
CREATE TABLE IF NOT EXISTS wait_results (
  label text, i int, lsn pg_lsn, status text, ms double precision,
  started timestamptz, primary key (label, i));

-- One skilj-shaped append, then the token read right after COMMIT on the
-- same session, then WAIT FOR LSN on the standby, timed on the server.
-- Results are kept in memory and written once at the end, so the loop
-- itself adds only its appends to the WAL.
CREATE OR REPLACE PROCEDURE measure(label text, iterations int, timeout text)
LANGUAGE plpgsql AS $$
DECLARE
  l pg_lsn; t0 timestamptz; st text;
  lsns pg_lsn[] := '{}'; sts text[] := '{}'; mss double precision[] := '{}';
  starts timestamptz[] := '{}';
BEGIN
  IF NOT ('sb' = ANY (coalesce(dblink_get_connections(), '{}'))) THEN
    PERFORM dblink_connect('sb', 'host=127.0.0.1 port=5433 dbname=postgres user=postgres password=x');
  END IF;
  FOR i IN 1..iterations LOOP
    CALL append_batch(1, 1);
    COMMIT;
    l := pg_current_wal_lsn();
    t0 := clock_timestamp();
    SELECT s INTO st FROM dblink('sb',
      format('WAIT FOR LSN %L WITH (TIMEOUT %L, NO_THROW)', l, timeout)) AS r(s text);
    mss := mss || (extract(epoch FROM clock_timestamp() - t0) * 1000)::double precision;
    lsns := lsns || l; sts := sts || st; starts := starts || t0;
  END LOOP;
  INSERT INTO wait_results
    SELECT label, k, lsns[k], sts[k], mss[k], starts[k] FROM generate_subscripts(lsns, 1) k;
END $$;

-- The cost of the dblink call itself, with no wait.
CREATE OR REPLACE PROCEDURE measure_overhead(label text, iterations int)
LANGUAGE plpgsql AS $$
DECLARE t0 timestamptz; st text; mss double precision[] := '{}';
BEGIN
  IF NOT ('sb' = ANY (coalesce(dblink_get_connections(), '{}'))) THEN
    PERFORM dblink_connect('sb', 'host=127.0.0.1 port=5433 dbname=postgres user=postgres password=x');
  END IF;
  FOR i IN 1..iterations LOOP
    t0 := clock_timestamp();
    SELECT s INTO st FROM dblink('sb', 'SELECT 1::text') AS r(s text);
    mss := mss || (extract(epoch FROM clock_timestamp() - t0) * 1000)::double precision;
  END LOOP;
  INSERT INTO wait_results SELECT label, k, NULL, 'overhead', mss[k], NULL FROM generate_subscripts(mss, 1) k;
END $$;

CREATE OR REPLACE VIEW wait_summary AS
SELECT label, count(*) AS n,
       count(*) FILTER (WHERE status = 'success') AS success,
       count(*) FILTER (WHERE status = 'timeout') AS timeouts,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric, 2) AS p50_ms,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms)::numeric, 2) AS p99_ms,
       round(max(ms)::numeric, 2) AS max_ms,
       count(*) FILTER (WHERE ms > 100) AS over_100ms
  FROM wait_results GROUP BY label ORDER BY min(started) NULLS FIRST;
```

```sh
docker exec factory-skilj-210-pg psql -U postgres -c "CALL measure_overhead('dblink overhead', 500)" \
  -c "CALL measure('idle 1s', 1000, '1s')" -c "CALL measure('idle 100ms', 1000, '100ms')"
```

Under load, pgbench ran for 80 s; 5 s in, the same session ran `measure` 500
times with a 1 s `TIMEOUT` and then 500 times with 100 ms, and finished inside
the pgbench window. `pg_stat_replication` was sampled once a second meanwhile.
Half rate is pgbench's `-R` at about half the unthrottled run's transactions per
second: 60 for one command per transaction, 47 for sixteen.

| Load | Load's transactions/s (commands/s) | `TIMEOUT` | Waits | p50 ms | p99 ms | max ms | Timeouts |
|---|---|---|---|---|---|---|---|
| none | - | 1 s | 1,000 | 2.59 | 4.22 | 12.30 | 0 |
| none | - | 100 ms | 1,000 | 2.57 | 4.15 | 12.25 | 0 |
| 1 per transaction, unthrottled | 117 (117) | 1 s | 500 | 4.49 | 12.03 | 34.30 | 0 |
| 1 per transaction, unthrottled | 117 (117) | 100 ms | 500 | 5.36 | 13.72 | 20.03 | 0 |
| 16 per transaction, unthrottled | 93 (1,488) | 1 s | 500 | 4.03 | 38.25 | 81.37 | 0 |
| 16 per transaction, unthrottled | 93 (1,488) | 100 ms | 500 | 4.24 | 18.31 | 80.69 | 0 |
| 1 per transaction, `-R 60` | 59 (59) | 1 s | 500 | 5.29 | 11.11 | 13.41 | 0 |
| 1 per transaction, `-R 60` | 59 (59) | 100 ms | 500 | 5.31 | 17.44 | 24.68 | 0 |
| 16 per transaction, `-R 47` | 47 (758) | 1 s | 500 | 3.91 | 8.74 | 97.79 | 0 |
| 16 per transaction, `-R 47` | 47 (758) | 100 ms | 500 | 4.04 | 9.32 | 82.10 | 0 |

The `dblink` call itself, with `SELECT 1` instead of the wait, took 0.06 ms at
p50, 0.20 ms at p99 and 2.97 ms at most (500 calls), so the numbers above are
nearly all wait. The standby's `replay_lag` from `pg_stat_replication`, sampled
once a second: p50 0.3 ms and max 40 ms unthrottled at one command per
transaction, 0.5 ms and 15 ms at sixteen; 3.8 ms and 29 ms, 4.0 ms and 9 ms at
half rate. The most WAL the standby was behind in a sample was 406 KB.

## What reading the token costs

The same load with `SELECT pg_current_wal_lsn();` after the `CALL`
(`load_lsn.sql`), which is the batch leader's one extra statement, with
`pgbench -r` for per-statement latency, 20 s per run. Runs 1-3 ran each pair
without the statement first, runs 4-6 with it first.

| Run | Commands per transaction | Transactions/s without | with | Ratio | `pg_current_wal_lsn()` ms |
|---|---|---|---|---|---|
| 1 | 1 | 215.5 | 209.9 | 0.97 | 0.096 |
| 2 | 1 | 198.3 | 110.0 | 0.55 | 0.130 |
| 3 | 1 | 118.6 | 119.5 | 1.01 | 0.122 |
| 4 | 1 | 115.2 | 114.5 | 0.99 | 0.121 |
| 5 | 1 | 212.3 | 213.7 | 1.01 | 0.099 |
| 6 | 1 | 114.3 | 115.9 | 1.01 | 0.119 |
| 1 | 16 | 145.5 | 150.0 | 1.03 | 0.110 |
| 2 | 16 | 109.7 | 110.4 | 1.01 | 0.121 |
| 3 | 16 | 108.5 | 110.5 | 1.02 | 0.129 |
| 4 | 16 | 143.9 | 119.1 | 0.83 | 0.114 |
| 5 | 16 | 111.9 | 121.5 | 1.09 | 0.113 |
| 6 | 16 | 100.9 | 109.6 | 1.09 | 0.115 |

The statement takes 0.10-0.13 ms, the same as the `pg_notify` after it
(0.09-0.14 ms): one round trip on the leader's connection, once per batch, after
the sequence row is released. That per-statement latency is what the claim rests
on. The throughput ratio's median is 1.00 at one command per transaction and
1.03 at sixteen, but the runs are noisy: the host's throughput moved between
about 210 and 115 transactions a second with one command, for minutes at a time,
in runs with and without the statement alike. Both outliers, 0.55 and 0.83, have
the run with the statement slower. That they are this drift landing inside the
pair is plausible, since a 0.1 ms statement can't take 45% of a 5-9 ms
transaction, but it was not tested. Six runs per setting, in both orders, rather
than three, because of the drift.

The token is `(epoch, lsn)`. The epoch and the LSN in one statement, as §269 (1)
has the leader read them, against the LSN alone, one pgbench client, no load,
`-M prepared -r`, 10 s, three runs each, on a fresh `postgres:19-alpine`: 0.055
ms against 0.047 ms in every run.

```sql
SELECT coalesce(nullif(current_setting('skilj.system_identifier', true), ''),
         set_config('skilj.system_identifier', (SELECT system_identifier::text FROM pg_control_system()), false))
       || '-' || substr(pg_walfile_name(l), 1, 8), l
  FROM pg_current_wal_lsn() AS l;
```

It answered `7718756183854882855-00000001 | 0/01763BB8`, and the epoch equals
`EPOCH_SQL`'s on that server.

## Is the token ever below its commit record?

PostgreSQL has no function that returns a transaction's own commit-record LSN,
so §269 (1) rests on the LSN read after `COMMIT` being at or past it. Checked
with `pg_walinspect` while 16 other sessions committed: pgbench with the
replayed load (8 clients, one command per transaction, 52 transactions/s) and 8
clients inserting 10 rows of 1,000 bytes into another table (462 transactions/s),
for 330 s.

The probe reads the write and the flush LSN as the very next expressions after
`COMMIT`, on the same session, with no statement in between: that is the point
where skilj's batch leader would read its token. (An earlier version of this
check read them in the next statement, an `INSERT` into the probe table; reading
them before anything else runs tightens that.) A token read any later on that
session can only be higher, since the WAL position never goes back, so this
covers exactly the read point, and the worst case of it.

```sql
CREATE EXTENSION IF NOT EXISTS pg_walinspect;
CREATE TABLE IF NOT EXISTS probe (run text, i int, xid xid8, w pg_lsn, f pg_lsn, PRIMARY KEY (run, i));
CREATE TABLE IF NOT EXISTS probe_window (run text PRIMARY KEY, start_lsn pg_lsn, end_lsn pg_lsn);
CREATE TABLE IF NOT EXISTS other_load (id bigserial, body text);

-- The token check, tightened: the write and flush LSN are read as the very
-- next expressions after COMMIT, on the same session, as the batch leader
-- would read its token. Nothing else runs on this session in between, and
-- the probes are written to a table only after the loop.
CREATE OR REPLACE PROCEDURE probe_run(run text, iterations int)
LANGUAGE plpgsql AS $$
DECLARE
  x xid8; w pg_lsn; f pg_lsn; s pg_lsn;
  xs xid8[] := '{}'; ws pg_lsn[] := '{}'; fs pg_lsn[] := '{}';
BEGIN
  s := pg_current_wal_lsn();
  COMMIT;
  FOR i IN 1..iterations LOOP
    CALL append_batch(1, 1);
    x := pg_current_xact_id();
    COMMIT;
    w := pg_current_wal_lsn();
    f := pg_current_wal_flush_lsn();
    xs := xs || x; ws := ws || w; fs := fs || f;
  END LOOP;
  INSERT INTO probe SELECT run, k, xs[k], ws[k], fs[k] FROM generate_subscripts(xs, 1) k;
  INSERT INTO probe_window VALUES (run, s, pg_current_wal_lsn());
END $$;
```

```sh
docker exec factory-skilj-210-pg psql -U postgres -c "ALTER SYSTEM SET wal_keep_size = '6GB'" -c "SELECT pg_reload_conf()"
docker exec factory-skilj-210-pg pgbench -U postgres -n -M prepared -c 8 -j 4 -T 330 -D n=1 -f /tmp/load.sql postgres &
docker exec factory-skilj-210-pg pgbench -U postgres -n -M prepared -c 8 -j 4 -T 330 -f /tmp/other.sql postgres &
sleep 5; docker exec factory-skilj-210-pg psql -U postgres -c "CALL probe_run('tight', 3000)"
```

`other.sql` is `INSERT INTO other_load (body) SELECT repeat('x', 1000) FROM
generate_series(1, 10);`. `wal_keep_size` keeps the window's WAL for
`pg_walinspect`; the first attempt, without it, found the segments already
recycled. The probe ran 337 s, so its last 12 s had no other load. Every
`Transaction` record in the window was then joined to the probes by transaction
id:

```sql
-- Every Transaction COMMIT record in the probe window, joined to the probes
-- by xid. Each probe must match exactly one commit record, and the LSNs
-- read right after COMMIT must be at or past that record's end.
WITH win AS (SELECT * FROM probe_window WHERE run = 'tight'),
recs AS (
  SELECT r.* FROM win, pg_get_wal_records_info(win.start_lsn, win.end_lsn) r
  WHERE r.resource_manager = 'Transaction'),
commits AS (SELECT xid, end_lsn FROM recs WHERE record_type LIKE 'COMMIT%'),
aborts AS (SELECT xid FROM recs WHERE record_type LIKE 'ABORT%'),
m AS (
  SELECT p.i, p.w, p.f, c.end_lsn,
         count(c.xid) OVER (PARTITION BY p.i) AS matches
  FROM probe p LEFT JOIN commits c ON c.xid = p.xid::xid
  WHERE p.run = 'tight')
SELECT (SELECT count(*) FROM probe WHERE run = 'tight') AS probes,
       (SELECT count(*) FROM commits) AS commit_records_in_window,
       (SELECT count(*) FROM aborts) AS abort_records_in_window,
       count(*) FILTER (WHERE matches = 1) AS matched_once,
       count(*) FILTER (WHERE matches = 0) AS unmatched,
       count(DISTINCT i) FILTER (WHERE matches > 1) AS matched_more_than_once,
       (SELECT count(*) - count(DISTINCT xid) FROM probe WHERE run = 'tight') AS repeated_probe_xids,
       count(*) FILTER (WHERE w < end_lsn) AS write_lsn_below_commit_end,
       count(*) FILTER (WHERE f < end_lsn) AS flush_lsn_below_commit_end,
       count(*) FILTER (WHERE w = end_lsn) AS write_lsn_at_commit_end,
       count(*) FILTER (WHERE w > end_lsn) AS write_lsn_past_commit_end,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY pg_wal_lsn_diff(w, end_lsn)) AS p50_bytes_past,
       percentile_cont(0.99) WITHIN GROUP (ORDER BY pg_wal_lsn_diff(w, end_lsn)) AS p99_bytes_past,
       max(pg_wal_lsn_diff(w, end_lsn)) AS max_bytes_past
FROM m;
```

| Probes | Commit records in the window | Matched exactly once | Unmatched | Repeated xids | Write LSN below the commit's end | Flush LSN below it | Write LSN at it | past it | Bytes past: p50 / p99 / max |
|---|---|---|---|---|---|---|---|---|---|
| 3,000 | 187,000 | 3,000 | 0 | 0 | 0 | 0 | 2,809 | 191 | 0 / 330,080 / 480,112 |

No abort records were in the window. Every probe found its own commit record,
exactly one, so no probe went unmatched and no transaction id was reused within
the window. None of the 3,000 tokens was below its commit record's end; 191 were
past it because another session's commit landed between the commit returning
and the read, and a wait for those also waits for that commit. The source agrees:
with `synchronous_commit = on`, `COMMIT` returns after `XLogFlush` up to the end
of its commit record, and the write position is never behind the flush position.

## The standby's timeline and receiver

The routing check of §269 (4) is one query on the standby, in the read's own
transaction:

```sql
SELECT pg_is_in_recovery() AS in_recovery,
       r.promote_triggered, r.last_replayed_tli, r.replay_end_tli,
       w.received_tli, w.status AS receiver,
       (SELECT system_identifier FROM pg_control_system()) || '-' ||
         lpad(upper(to_hex(r.last_replayed_tli)), 8, '0') AS standby_epoch
  FROM pg_stat_recovery r LEFT JOIN pg_stat_wal_receiver w ON true;
```

A login role `app` with `pg_read_all_stats` (and `SELECT` on what it reads) ran,
in one `READ COMMITTED` transaction on the standby: `WAIT FOR LSN` for the
primary's current LSN, the query above, and a read. All three answered:
`success`; `t | f | 1 | 1 | 1 | streaming | 7718739739941367847-00000001`, the
same epoch the primary's `EPOCH_SQL` returns; and the row the primary had just
committed. The same with the check before the wait also worked: in `READ
COMMITTED` the check's snapshot is gone when the statement ends.

Then the receiver was cut off by pointing it at a closed port:

```sh
docker exec factory-skilj-210-pg-standby psql -U postgres -h 127.0.0.1 -p 5433 \
  -c "ALTER SYSTEM SET primary_conninfo = 'host=127.0.0.1 port=5999 user=postgres'" -c "SELECT pg_reload_conf()"
```

The check then answered `t | f | 1 | 1 | (null) | (null)` with the same epoch,
every half second for 3 s: the timelines still equal the primary's, and
`pg_stat_wal_receiver` has no row. A row committed on the primary next was not
on the standby: `WAIT FOR LSN` for it with `TIMEOUT '500ms', NO_THROW` answered
`timeout`, and a read without the wait missed it. Restoring `primary_conninfo`
(`host=127.0.0.1 port=5432 user=postgres`) brought the receiver back to
`streaming` within 2 s, and the same wait answered `success`. So a check on the
timelines alone would route reads to that standby for as long as it stayed
disconnected; the receiver's status is what tells. (Resetting `primary_conninfo`
with `ALTER SYSTEM RESET` removes the setting `pg_basebackup -R` wrote, so it
has to be set again explicitly.)

## Earlier checks

Checks run before the measurements, on the same image, set up the same way,
settle the rest of what §269 rests on:

- **Syntax and modes.** `WAIT FOR LSN 'lsn' [WITH (MODE 'standby_replay' |
  'standby_write' | 'standby_flush' | 'primary_flush', TIMEOUT 'timeout',
  NO_THROW)]`, default `standby_replay`. It returns one row, `status`.
- **Who can wait.** A plain login role with no grants can. A timeout without
  `NO_THROW` raises `timed out while waiting for target LSN ... to be replayed`;
  with it, the status is `timeout`.
- **In a transaction.** Allowed in a `READ COMMITTED` transaction, and a later
  `SELECT` in it sees the replayed row. Refused once a `REPEATABLE READ`
  transaction holds a snapshot: `WAIT cannot be executed while the current
  transaction holds a snapshot`.
- **Modes by server.** On a standby `primary_flush` is refused; on a primary
  `standby_replay` is refused (`recovery is not in progress`) and
  `primary_flush` works.
- **The insert LSN is unsafe.** 300 waits for `pg_current_wal_insert_lsn()` read
  after `COMMIT`: 299 succeeded and one timed out after 1 s, at `0/030D2018`, a
  page boundary plus the 24-byte page header. When a commit record ends exactly
  on a page boundary the insert position points past the next page's header,
  which nothing fills on an idle server. 2,000 waits for
  `pg_current_wal_lsn()` and `pg_current_wal_flush_lsn()` all succeeded,
  including one exactly on a page boundary.
- **A standby's epoch.** `pg_current_wal_lsn()` and `pg_walfile_name()` are
  refused during recovery. `pg_control_system()` works for `PUBLIC`;
  `pg_control_checkpoint()`'s timeline moves only at a restartpoint.
  `pg_stat_recovery`, new in 19, has `last_replayed_tli` and `replay_end_tli`,
  and is empty for a role without `pg_read_all_stats`, as is
  `pg_stat_wal_receiver`.
- **LISTEN** on a 19 standby: `cannot execute LISTEN during recovery`.
- **Promotion during a wait.** A pending `WAIT FOR LSN 'FFFF/0' WITH (TIMEOUT
  '10s')`, without `NO_THROW`, fails at once on `pg_promote()`: `ERROR: recovery
  is not in progress`, `Recovery ended before target LSN ... was replayed`.
  Afterwards the timeline is 2, `pg_stat_recovery` is empty, and `WAIT FOR LSN
  '0/1' WITH (NO_THROW)` still answers `success`.
- **`NO_THROW` off a standby**, checked again during the review on a fresh
  primary and standby. With `NO_THROW` the status is `not in recovery` instead of
  the error: on a primary that never was a standby, for `'0/1'` and for
  `'0/FFFFFFF'` with `TIMEOUT '100ms'` (without `NO_THROW`, `'0/1'` raises
  `recovery is not in progress`); and for a pending `WAIT FOR LSN 'FFFF/0' WITH
  (NO_THROW, TIMEOUT '10s')` on the standby when it was promoted, which returned
  at once (0.18 s after `pg_promote()` was sent) with `not in recovery`, not an
  error. On the promoted server, `'0/1'` answered `success` with and without
  `NO_THROW`, and `'FFFF/0'` with `NO_THROW` answered `not in recovery`. So
  `success` after a promotion is narrower than "any wait": it is what a wait for
  an LSN the server had already replayed answers. It still doesn't prove the
  server is a standby.
- **A timeline switch.** Two standbys at the same replay LSN on timeline 1;
  one promoted (timeline 2) and 100 rows inserted on it; the other repointed at
  it (`primary_conninfo` and `pg_reload_conf()`, `recovery_target_timeline`
  `latest`) and sampled every ~17 ms. 64 samples at `(replayed 1, end 1,
  received 1, streaming, 0 rows)`, one `connecting`, then 3 samples (about 50
  ms) with `received_tli` 2 while both replay timelines were still 1, 0 rows
  visible, and the replay LSN unchanged, then `(2, 2, 2, streaming, 100 rows)`.
  No sample showed timeline 2's rows while `last_replayed_tli` was 1. One
  sampled switch at that interval is evidence, not proof; requiring all three
  timelines to agree keeps routing off through the window either way.
- **The wait under a generic load.** pgbench's 10-row, 1,000-byte inserts with 8
  clients: 1,500 waits, p50 6.3 ms, p99 21.3 ms, max 87.6 ms. That load wrote
  more WAL per second than skilj's serialized appends, which is why its waits
  ran longer.

## Limits

- One host: Docker on WSL2, both servers in one network namespace, so no
  network latency or bandwidth limit between primary and standby. Across a
  network the wait grows by at least the replication round trip.
- The margin of the ~100 ms default `TIMEOUT` §269 (3) suggests is thin: the
  slowest wait here was 97.79 ms, within 2% of it, and the 16-per-transaction
  loads reached 80-82 ms, all with no network between the servers. Across a
  network, or under a heavier load, more waits would reach it and fall back to
  the primary. The bound has to be set from waits measured where it runs.
- The disk's flush time bounds the load (one sequence row, `fsync = on`), and
  drifted between two levels during the runs. A faster disk raises the commit
  rate, and with it the WAL rate the standby has to replay.
- Asynchronous streaming replication only. No synchronous replication, no
  cascading standby, no logical replication, no managed service (which may
  restrict `pg_read_all_stats` or `pg_stat_recovery`).
- One bounded context, one command type, 1 event per command, 33-byte payloads,
  no event encryption, no blobs. Larger payloads mean more WAL per command.
- The standby served no read load of its own during the measurements; replay
  competing with heavy queries on the standby was not measured.
- One sampled timeline switch, one sampled receiver disconnection.
