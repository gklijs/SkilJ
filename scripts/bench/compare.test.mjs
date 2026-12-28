import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import * as compareMod from './compare.mjs';
import { BENCHMARKS, checkServerSettings, checkUrls, DEFAULT_BENCHMARKS, main, parseArgs, redactLog, serverFlags,
  startServers } from './compare.mjs';
import { coefficientOfVariation, compare, compareServers, median, parseRecords, percentile, toMarkdown, validateRun,
  valueVerdict, verdict } from './report.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const EXPECTED_COMMITS_DEFAULTS = [
  'command_throughput',
  'command_options',
  'inbound_throughput',
  'inbound_batch',
  'projection_catch_up_throughput',
  'projection_instances',
  'graphql_bench',
  'agent_bench',
  'cross_context_route_bench',
];

// A stand-in for a benchmark binary: writes the records
// skilj_test_support::bench would, for the scenarios compare.mjs asks for,
// with a few percent of trial-to-trial noise and SKILJ_BENCH_SLOWDOWN_US
// added to every operation, as the real benchmarks do. FAKE_* make it
// misbehave the ways a real run can. Comparing servers, it reads the
// server from DATABASE_URL (pg19 or port 5419: a 19-like server with
// pg_stat_lock, anything else 18-like) and writes the server statistics
// SKILJ_BENCH_SERVER_STATS asks for, as skilj_test_support::bench does.
const FAKE = `
import { appendFileSync, writeFileSync } from 'node:fs';
const env = process.env;
const benchmark = env.FAKE_BINARY ?? env.FAKE_BENCHMARK;
// What skilj prints on a database without a superadmin; compare.mjs redacts it in logs/.
console.log('skilj: no active superadmin Role exists yet - bootstrap secret (use once, via the createSuperadmin GraphQL mutation): 0123456789abcdef');
if (env.FAKE_HANG === benchmark) { writeFileSync(env.FAKE_HANG_FILE, String(process.pid)); setInterval(() => {}, 1e6); await new Promise(() => {}); }
if (env.FAKE_SKIP === benchmark) { console.error('skipping: no test database'); console.log('test result: ok. 1 passed; 0 failed'); process.exit(0); }
if (env.FAKE_FILTERED === benchmark) { console.log('test result: ok. 0 passed; 0 failed; 1 filtered out'); process.exit(0); }
if (env.FAKE_CRASH === benchmark) { console.error('thread panicked'); process.exit(101); }
let seed = [...env.SKILJ_BENCH_RECORD.split('/').pop()].reduce((h, c) => (h * 31 + c.charCodeAt(0)) >>> 0, 7);
const noise = () => { seed = (seed * 1103515245 + 12345) >>> 0; return 1 + ((seed % 1000) / 1000 - 0.5) * 0.04; };
const slowdown = Number(env.SKILJ_BENCH_SLOWDOWN_US ?? 0);
const version = Number(env.FAKE_VERSION ?? 1);
const rounds = Number(env.SKILJ_BENCH_ROUNDS);
let count = 0;
const write = record => appendFileSync(env.SKILJ_BENCH_RECORD, JSON.stringify({ format: 1, benchmark, benchmark_version: version, ...record }) + '\\n');
const nineteen = /pg19|:5419/.test(env.DATABASE_URL ?? '');
const versionNum = env.FAKE_SERVER_VERSION_NUM ?? (nineteen ? '190000' : '180006');
const lockPass = env.SKILJ_BENCH_LOCK_PASS === '1';
const server = (scenario, ops = 50) => {
  if (env.SKILJ_BENCH_SERVER_STATS !== '1') return undefined;
  const scenarioAppends = ['command_throughput', 'inbound_throughput', 'peer_notify_bench'].includes(benchmark)
    || (benchmark === 'graphql_bench' && scenario.startsWith('submit-command/'))
    || (benchmark === 'agent_bench' && scenario.startsWith('tools-call/'));
  const readOnlyBench = (benchmark === 'graphql_bench' || benchmark === 'agent_bench') && !scenarioAppends;
  const part5Bench = benchmark === 'graphql_bench' || benchmark === 'agent_bench';
  const perEventWal = part5Bench ? 512 : 2000;
  const perEventFpi = part5Bench ? (nineteen ? 128 : 192) : (nineteen ? 600 : 720);
  return {
    wal_bytes: readOnlyBench ? 0 : 100000,
    wal: readOnlyBench
      ? { records: 0, record_bytes: 0, fpi_bytes: 0, combined_bytes: 0 }
      : { records: 500, record_bytes: 60000, fpi_bytes: nineteen ? 30000 : 36000, combined_bytes: 96000 },
    wal_error: null, fpi_share: readOnlyBench ? 0 : (nineteen ? 0.31 : 0.375),
    settle: 'idle', settle_ms: 11000, settle_wal_bytes: readOnlyBench ? 0 : 128,
    appended_events: scenarioAppends ? ops : 0,
    per_event: scenarioAppends ? { wal_bytes: perEventWal, fpi_bytes: perEventFpi } : null,
    per_event_reason: scenarioAppends ? null : 'no events appended', operations: ops,
    per_operation: { wal_bytes: readOnlyBench ? 0 : 2000, fpi_bytes: readOnlyBench ? 0 : 600, heap_fetches: benchmark === 'tag_read_bench' ? 0 : 1.5 },
    heap_fetches: 75, index_scans: 25, vacuums: 0, outside_activity: env.FAKE_OUTSIDE === scenario,
    lock: lockPass && nineteen ? { transactionid: { waits: 12, wait_time_ms: 30.5 }, tuple: { waits: 1, wait_time_ms: 2 }, all: { waits: 13, wait_time_ms: 32.5 } } : null,
    lock_reason: !lockPass ? 'not read: no lock pass' : nineteen ? null : 'not measured: no pg_stat_lock on 18.6',
  };
};
let scenarioItems;
if (benchmark === 'command_throughput') {
  const selected = name => env.SKILJ_BENCH_WORKLOADS ? env.SKILJ_BENCH_WORKLOADS.split(',').includes(name) : true;
  const workerCounts = counts => env.SKILJ_BENCH_WORKERS !== undefined
    ? counts.filter(w => env.SKILJ_BENCH_WORKERS.split(',').some(n => Number(n) === w))
    : counts;
  const batch = Number(env.SKILJ_BENCH_BATCH ?? 0);
  const instances = Number(env.SKILJ_BENCH_INSTANCES ?? 1);
  const latencyMs = Number(env.SKILJ_BENCH_LATENCY_MS ?? 0);
  const contexts = Math.max(1, Number(env.SKILJ_BENCH_CONTEXTS ?? 8));
  scenarioItems = [];
  for (const w of ['spread', 'spread-idem', 'spread-blind', 'spread-sync', 'ind-hot', 'cross', 'hot', 'hot-snap', 'hot-none']) {
    if (!selected(w)) continue;
    for (const workers of workerCounts([1, 8, 32, 80])) {
      scenarioItems.push({
        name: w + '/' + workers + 'w',
        settings: { workload: w, workers, commands_per_call: 1, commands: 50, instances, added_round_trip_ms: latencyMs, batches: 10, commands_in_batches: 50 },
      });
    }
    if (batch > 1 && w !== 'cross') {
      for (const workers of [1, 8]) {
        scenarioItems.push({
          name: w + '/' + workers + 'w/' + batch + 'c',
          settings: { workload: w, workers, commands_per_call: batch, commands: 50, instances, added_round_trip_ms: latencyMs, batches: 10, commands_in_batches: 50 },
        });
      }
    }
  }
  if (selected('multi')) {
    for (const workers of workerCounts([1, 8])) {
      scenarioItems.push({
        name: 'multi/' + contexts + 'bc/' + workers + 'w',
        settings: { workload: 'multi', contexts, workers_per_context: workers, commands_per_context: 50, added_round_trip_ms: latencyMs, batches: 10, commands_in_batches: 50 },
      });
    }
  }
} else if (benchmark === 'inbound_throughput') {
  const rawKinds = env.SKILJ_BENCH_KINDS;
  const kinds = (rawKinds !== undefined ? rawKinds : 'external,external-batch,trigger').split(',').filter(Boolean);
  const allowed = new Set(['external', 'external-batch', 'trigger']);
  if (kinds.length === 0 || kinds.some(k => !allowed.has(k))) {
    console.error('invalid SKILJ_BENCH_KINDS: ' + rawKinds);
    process.exit(101);
  }
  const batchSize = Number(env.SKILJ_BENCH_BATCH ?? 10);
  const messages = Number(env.SKILJ_BENCH_MESSAGES ?? 400);
  scenarioItems = [];
  for (const kind of kinds) {
    for (const partitions of [1, 8]) {
      const settings = { kind, partitions, messages };
      if (kind === 'external-batch') settings.batch_size = batchSize;
      scenarioItems.push({
        name: kind + '/' + partitions + 'p',
        unit: 'message',
        operations: messages,
        settings,
      });
    }
  }
} else if (benchmark === 'projection_catch_up_throughput') {
  const rawScenarios = env.SKILJ_BENCH_SCENARIOS;
  const scenarios = (rawScenarios !== undefined ? rawScenarios : 'total,per-account,both,partitioned,partitioned-2i,partitioned-4i')
    .split(',').filter(Boolean);
  const allowed = new Set(['total', 'per-account', 'both', 'partitioned', 'partitioned-2i', 'partitioned-4i']);
  if (scenarios.length === 0 || scenarios.some(s => !allowed.has(s))) {
    console.error('invalid SKILJ_BENCH_SCENARIOS: ' + rawScenarios);
    process.exit(101);
  }
  const events = Number(env.SKILJ_BENCH_EVENTS ?? 5000);
  const projMap = {
    total: ['Total'],
    'per-account': ['PerAccount'],
    both: ['Total', 'TotalCopy', 'PerAccount', 'PerAccountCopy'],
    partitioned: ['Partitioned'],
    'partitioned-2i': ['Partitioned'],
    'partitioned-4i': ['Partitioned'],
  };
  scenarioItems = scenarios.map(name => {
    const settings = { projections: projMap[name], events, accounts: 500, ticks: 5 };
    if (name === 'partitioned-2i') settings.instances = 2;
    else if (name === 'partitioned-4i') settings.instances = 4;
    return { name, unit: 'event', operations: events, settings };
  });
} else if (benchmark === 'peer_notify_bench') {
  const peers = Number(env.SKILJ_BENCH_PEERS ?? 1);
  if (!Number.isInteger(peers) || peers < 1) {
    console.error('invalid SKILJ_BENCH_PEERS: ' + env.SKILJ_BENCH_PEERS);
    process.exit(101);
  }
  const rawSubs = env.SKILJ_BENCH_SUBSCRIBERS;
  const subsList = (rawSubs !== undefined ? rawSubs : '0,1,4').split(',').filter(Boolean).map(Number);
  if (subsList.length === 0 || subsList.some(n => !Number.isInteger(n) || n < 0)) {
    console.error('invalid SKILJ_BENCH_SUBSCRIBERS: ' + rawSubs);
    process.exit(101);
  }
  const commands = Number(env.SKILJ_BENCH_COMMANDS ?? 400);
  scenarioItems = subsList.map(subs => ({
    name: 'peer-' + subs + 'sub',
    unit: 'command',
    operations: commands,
    settings: {
      peers,
      verified_peer_listeners: peers,
      subscribers_per_peer: subs,
      total_subscribers: peers * subs,
      workers: 8,
      commands,
    },
  }));
} else if (benchmark === 'graphql_bench') {
  const rawKinds = env.SKILJ_BENCH_KINDS;
  const kinds = rawKinds !== undefined ? rawKinds.split(',') : ['submit-command', 'projection', 'entities'];
  const allowed = new Set(['submit-command', 'projection', 'entities']);
  if (kinds.length === 0 || kinds.some(k => !allowed.has(k)) || new Set(kinds).size !== kinds.length) {
    console.error('invalid SKILJ_BENCH_KINDS: ' + rawKinds);
    process.exit(101);
  }
  const requests = Number(env.SKILJ_BENCH_REQUESTS ?? 400);
  if (!Number.isInteger(requests) || requests < 1 || requests % 8 !== 0) {
    console.error('invalid SKILJ_BENCH_REQUESTS: ' + env.SKILJ_BENCH_REQUESTS);
    process.exit(101);
  }
  const entitiesBatch = Number(env.SKILJ_BENCH_ENTITIES_BATCH ?? 8);
  if (!Number.isInteger(entitiesBatch) || entitiesBatch < 1) {
    console.error('invalid SKILJ_BENCH_ENTITIES_BATCH: ' + env.SKILJ_BENCH_ENTITIES_BATCH);
    process.exit(101);
  }
  scenarioItems = [];
  for (const kind of kinds) {
    for (const callers of [1, 8]) {
      const settings = { kind, callers, requests, contexts: 4, command_types: 32 };
      if (kind === 'entities') settings.entities_batch = entitiesBatch;
      if (kind === 'submit-command') settings.commands_called = Math.min(requests, 32);
      scenarioItems.push({
        name: kind + '/' + callers + 'c',
        unit: 'request',
        operations: requests,
        settings,
      });
    }
  }
} else if (benchmark === 'agent_bench') {
  const rawKinds = env.SKILJ_BENCH_KINDS;
  const kinds = rawKinds !== undefined ? rawKinds.split(',') : ['tools-list', 'tools-call'];
  const allowed = new Set(['tools-list', 'tools-call']);
  if (kinds.length === 0 || kinds.some(k => !allowed.has(k)) || new Set(kinds).size !== kinds.length) {
    console.error('invalid SKILJ_BENCH_KINDS: ' + rawKinds);
    process.exit(101);
  }
  const requests = Number(env.SKILJ_BENCH_REQUESTS ?? 400);
  if (!Number.isInteger(requests) || requests < 1 || requests % 8 !== 0) {
    console.error('invalid SKILJ_BENCH_REQUESTS: ' + env.SKILJ_BENCH_REQUESTS);
    process.exit(101);
  }
  scenarioItems = [];
  for (const kind of kinds) {
    for (const callers of [1, 8]) {
      const settings = { kind, callers, requests, contexts: 4, tools: 32 };
      if (kind === 'tools-call') settings.tools_called = Math.min(requests, 32);
      scenarioItems.push({
        name: kind + '/' + callers + 'c',
        unit: 'request',
        operations: requests,
        settings,
      });
    }
  }
} else {
  scenarioItems = (env.FAKE_SCENARIOS ?? '').split(',').filter(Boolean).map(name => ({ name, settings: {} }));
}
for (let round = 1; round <= rounds; round++) {
  for (const { name: scenario, settings, unit = 'command', operations: baseOps = 50 } of scenarioItems) {
    if (env.FAKE_DROP === scenario) continue;
    const trial = noise();
    const samples = Array.from({ length: 50 }, () => Math.round(1000 * trial * noise() + slowdown));
    const operations = env.FAKE_SHORT === scenario ? baseOps - 1 : baseOps;
    const batcher = benchmark === 'command_throughput' && env.FAKE_OLD !== '1' ? {
      sequence_statement: { batches: 10, sum_us: 4000, sum_us_per_command: 80 * trial * (nineteen ? 0.5 : 1), p50_us: 300, p99_us: 900 },
      leader_acquire: { batches: 10, sum_us: 9000 },
    } : {};
    const serverStats = server(scenario, baseOps);
    write({ kind: 'scenario', scenario, round, unit, operations, expected_operations: baseOps,
      elapsed_us: samples.reduce((a, b) => a + b, 0), samples_us: samples,
      settings, peak_rss_kb: 40960,
      ...batcher, ...(serverStats ? { server: serverStats } : {}) });
    count++;
  }
}
if (env.FAKE_INCOMPLETE !== benchmark) {
  const postgres = env.FAKE_OLD === '1'
    ? { fsync: env.FAKE_FSYNC ?? 'on', synchronous_commit: 'on', full_page_writes: 'on', server_version: '17.6' }
    : { fsync: env.FAKE_FSYNC ?? 'on', synchronous_commit: 'on', full_page_writes: 'on',
      server_version: nineteen ? '19.0' : '18.6', server_version_num: versionNum,
      jit: env.FAKE_JIT ?? 'off', default_toast_compression: 'lz4', io_method: 'worker',
      ...(nineteen ? { io_min_workers: '3', io_max_workers: '3' } : { io_workers: '3' }),
      shared_buffers: '65536', max_connections: '200', wal_level: 'replica', wal_compression: 'off',
      wal_keep_size: '4096',
      deadlock_timeout: /deadlock_timeout=1ms/.test(env.PGOPTIONS ?? '') && env.FAKE_IGNORE_PGOPTIONS !== '1' ? '1' : '1000',
      application_name: env.PGAPPNAME ?? '' };
  const environment = env.FAKE_POSTGRES === 'false'
    ? { cwd: process.cwd() }
    : { postgres, cwd: process.cwd() };
  write({ kind: 'complete', scenarios: count, peak_rss_kb: 51200, environment });
}
console.log('test result: ok. 1 passed; 0 failed');
`;

function fakeBinaries(t) {
  const dir = mkdtempSync(join(tmpdir(), 'skilj-bench-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  writeFileSync(join(dir, 'fake-bench.mjs'), FAKE);
  const binaryMap = compareMod.BINARY ?? Object.fromEntries(Object.keys(BENCHMARKS).map(b => [b, b]));
  const binaries = new Set([...Object.values(binaryMap), 'graphql_bench', 'agent_bench']);
  // <side>/ for two commits, the directory itself for two servers.
  for (const side of ['baseline', 'candidate', '.']) {
    mkdirSync(join(dir, 'bin', side), { recursive: true });
    for (const binary of binaries) {
      const path = join(dir, 'bin', side, binary);
      if (binary === 'command_throughput' || binary === 'inbound_throughput'
        || binary === 'projection_catch_up_throughput' || binary === 'peer_notify_bench'
        || binary === 'graphql_bench' || binary === 'agent_bench') {
        writeFileSync(path, `#!/usr/bin/env bash
FAKE_BINARY=${binary} exec node ${join(dir, 'fake-bench.mjs')} "$@"
`);
      } else {
        const benchmark = Object.keys(BENCHMARKS).find(b => binaryMap[b] === binary);
        const spec = BENCHMARKS[benchmark];
        writeFileSync(path, `#!/usr/bin/env bash
FAKE_BINARY=${binary} FAKE_SCENARIOS=${spec.scenarios.join(',')} FAKE_POSTGRES=${spec.postgres !== false} exec node ${join(dir, 'fake-bench.mjs')} "$@"
`);
      }
      chmodSync(path, 0o755);
    }
  }
  return dir;
}

function compareRun(dir, args, env = {}) {
  const out = join(dir, `out-${Math.random().toString(36).slice(2)}`);
  const childEnv = { ...process.env, ...env };
  delete childEnv.GITHUB_STEP_SUMMARY;
  const result = spawnSync('node', [join(HERE, 'compare.mjs'), '--baseline', 'base', '--candidate', 'cand',
    '--binaries', join(dir, 'bin'), '--out', out, ...args], { encoding: 'utf8', env: childEnv });
  const read = name => { try { return readFileSync(join(out, name), 'utf8'); } catch { return null; } };
  return { ...result, out, summary: read('summary.json') && JSON.parse(read('summary.json')), markdown: read('summary.md') };
}

const scenariosOf = report => report.benchmarks.flatMap(b => b.scenarios);

test('a controlled slowdown on the candidate is reported as slower, on every scenario', t => {
  const dir = fakeBinaries(t);
  const result = compareRun(dir, ['--trials', '3', '--candidate-env', 'SKILJ_BENCH_SLOWDOWN_US=500']);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.summary.status, 'ok');
  for (const s of scenariosOf(result.summary)) {
    assert.equal(s.verdict, 'slower', `${s.scenario}: ${s.verdict}`);
    assert.ok(s.delta < -0.25, `${s.scenario}: ${s.delta}`);
    assert.equal(s.baseline.trials.length, 3);
  }
  assert.match(result.markdown, /\*\*slower\*\*/);
  assert.match(result.markdown, /SKILJ_BENCH_SLOWDOWN_US/);
  assert.match(result.markdown, /Database memory: not measured/);
});

test('the same commit twice compares as noise, not as a regression', t => {
  const dir = fakeBinaries(t);
  const result = compareRun(dir, ['--trials', '3']);
  assert.equal(result.status, 0, result.stderr);
  for (const s of scenariosOf(result.summary)) {
    assert.equal(s.verdict, 'within noise', s.scenario);
    assert.ok(Math.abs(s.delta) < 0.05, `${s.scenario}: ${s.delta}`);
  }
});

test('a single trial gives no verdict, even for a real slowdown', t => {
  const dir = fakeBinaries(t);
  const result = compareRun(dir, ['--trials', '1', '--candidate-env', 'SKILJ_BENCH_SLOWDOWN_US=500']);
  assert.equal(result.status, 0, result.stderr);
  assert.ok(scenariosOf(result.summary).every(s => s.verdict === 'insufficient trials'));
});

test('trials alternate which commit runs first and keep every run\'s raw records', t => {
  const dir = fakeBinaries(t);
  const result = compareRun(dir, ['--trials', '2', '--benchmarks', 'inbound_throughput']);
  assert.equal(result.status, 0, result.stderr);
  const order = result.stdout.split('\n').filter(l => / scenarios in /.test(l)).map(l => l.split(':')[0]);
  assert.deepEqual(order, ['baseline-inbound_throughput-t1', 'candidate-inbound_throughput-t1',
    'candidate-inbound_throughput-t2', 'baseline-inbound_throughput-t2']);
  const raw = readFileSync(join(result.out, 'raw', 'candidate-inbound_throughput-t2.jsonl'), 'utf8');
  assert.equal(raw.trim().split('\n').length, 2 * 4 + 1);
});

for (const [name, env, message] of [
  ['a skipped benchmark', { FAKE_SKIP: 'inbound_throughput' }, /skipped/],
  ['a crashed benchmark', { FAKE_CRASH: 'projection_catch_up_throughput' }, /exited 101/],
  ['a missing workload', { FAKE_DROP: 'hot/8w' }, /scenario hot\/8w recorded 0 times/],
  ['a short sample count', { FAKE_SHORT: 'trigger/8p' }, /399 of 400 operations/],
  ['a run that did not finish', { FAKE_INCOMPLETE: 'command_throughput' }, /did not finish/],
  ['a binary whose test was filtered out', { FAKE_FILTERED: 'inbound_throughput' }, /test did not run/],
]) {
  test(`${name} fails the comparison`, t => {
    const dir = fakeBinaries(t);
    const result = compareRun(dir, ['--trials', '1'], env);
    assert.equal(result.status, 1, result.stdout);
    assert.match(result.stderr, message);
    assert.equal(result.summary.status, 'failed');
  });
}

test('--require-durable fails a run on a non-durable server', t => {
  const dir = fakeBinaries(t);
  const result = compareRun(dir, ['--trials', '1', '--require-durable'], { FAKE_FSYNC: 'off' });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /fsync=off, --require-durable needs on/);
});

test('different benchmark versions are reported as non-comparable', t => {
  const dir = fakeBinaries(t);
  // Only the candidate's binaries see FAKE_VERSION.
  for (const binary of new Set(DEFAULT_BENCHMARKS.commits.map(b => compareMod.BINARY[b]))) {
    const path = join(dir, 'bin', 'candidate', binary);
    writeFileSync(path, readFileSync(path, 'utf8').replace('exec node', 'FAKE_VERSION=2 exec node'));
  }
  const result = compareRun(dir, ['--trials', '3']);
  assert.equal(result.status, 2);
  assert.ok(scenariosOf(result.summary).every(s => s.verdict === 'non-comparable'));
  assert.match(result.markdown, /non-comparable/);
});

test('arguments are checked before anything runs', () => {
  assert.throws(() => parseArgs(['--baseline', 'a']), /--candidate are required/);
  assert.throws(() => parseArgs(['--baseline', 'a', '--candidate', 'b', '--benchmarks', 'nope']), /unknown benchmark/);
  assert.throws(() => parseArgs(['--baseline', 'a', '--candidate', 'b', '--trials', '0']), /positive whole number/);
  assert.throws(() => parseArgs(['--baseline', 'a', '--candidate', 'b', '--candidate-env', 'X']), /K=V/);
  const options = parseArgs(['--baseline', 'a', '--candidate', 'b', '--candidate-env', 'A=1=2']);
  assert.deepEqual(options.candidateEnv, { A: '1=2' });
});

test('statistics and verdicts', () => {
  assert.equal(median([3, 1, 2]), 2);
  assert.equal(median([4, 1, 2, 3]), 2.5);
  assert.equal(percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 0.5), 5);
  assert.equal(percentile([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 0.99), 9);
  const side = values => ({ trials: values.map(v => ({ throughput: v })),
    throughput: { median: median(values), min: Math.min(...values), max: Math.max(...values),
      cv: coefficientOfVariation(values) } });
  assert.equal(verdict(side([100, 101, 102]), side([80, 81, 82])), 'slower');
  assert.equal(verdict(side([100, 101, 102]), side([120, 121, 122])), 'faster');
  assert.equal(verdict(side([100, 101, 102]), side([95, 101, 104])), 'within noise');
  assert.equal(verdict(side([100, 101]), side([80, 81])), 'insufficient trials');
  // Separate ranges, but a change too small to call: what chance alone
  // produces for 1 scenario in 20.
  assert.equal(verdict(side([100, 101, 102]), side([96, 97, 98])), 'within noise');
  // Separate ranges and a 20% drop, but trials spread so widely (CV ~ 15%)
  // that a 20% difference is within twice the noise.
  assert.equal(verdict(side([100, 130, 135]), side([80, 90, 95])), 'within noise');
});

test('a run without records is not usable', () => {
  assert.match(validateRun([], { benchmark: 'b', scenarios: ['s'], rounds: 1 })[0], /no records/);
  const report = compare({ baseline: {}, candidate: {} }, { b: { scenarios: [] } });
  assert.equal(report.benchmarks[0].comparable, false);
  assert.match(toMarkdown(report), /non-comparable/);
});

// Comparing two Postgres servers.

const URLS = {
  SKILJ_BENCH_BASELINE_URL: 'postgres://postgres:secret@pg18.test:5432/postgres',
  SKILJ_BENCH_CANDIDATE_URL: 'postgres://postgres:secret@pg19.test:5432/postgres',
};

function serverRun(dir, args, env = URLS) {
  const out = join(dir, `out-${Math.random().toString(36).slice(2)}`);
  const childEnv = { ...process.env, ...env };
  delete childEnv.GITHUB_STEP_SUMMARY;
  const result = spawnSync('node', [join(HERE, 'compare.mjs'), '--binaries', join(dir, 'bin'), '--out', out, ...args],
    { encoding: 'utf8', env: childEnv });
  const read = name => { try { return readFileSync(join(out, name), 'utf8'); } catch { return null; } };
  return { ...result, out, read, summary: read('summary.json') && JSON.parse(read('summary.json')), markdown: read('summary.md') };
}

test('server mode arguments: exclusive modes, URLs from the environment, defaults per mode', () => {
  const images = parseArgs(['--baseline-image', 'postgres:18.6-alpine', '--candidate-image', 'postgres:19-alpine'], {});
  assert.equal(images.mode, 'images');
  assert.deepEqual(images.benchmarks, DEFAULT_BENCHMARKS.servers);
  assert.ok(images.benchmarks.includes('tag_read_bench'));
  assert.equal(images.runTimeout, 60);
  assert.equal(images.ioWorkers, 3);
  assert.equal(images.lockPass, true);
  assert.equal(images.requireDurable, true);
  assert.deepEqual(images.labels, { baseline: 'postgres:18.6-alpine', candidate: 'postgres:19-alpine' });

  const urls = parseArgs(['--candidate-label', 'nineteen', '--no-lock-pass', '--io-workers', '4', '--tag-events', '5000'], URLS);
  assert.equal(urls.mode, 'urls');
  assert.equal(urls.labels.baseline, 'postgres://postgres:***@pg18.test:5432/postgres');
  assert.equal(urls.labels.candidate, 'nineteen');
  assert.equal(urls.lockPass, false);
  assert.equal(urls.ioWorkers, 4);
  assert.equal(urls.tagEvents, 5000);

  const commits = parseArgs(['--baseline', 'a', '--candidate', 'b'], {});
  assert.equal(commits.mode, 'commits');
  assert.deepEqual(commits.benchmarks, DEFAULT_BENCHMARKS.commits);
  assert.ok(!commits.benchmarks.includes('tag_read_bench'));
  assert.equal(commits.runTimeout, 20);
  assert.equal(parseArgs(['--baseline-image', 'a', '--candidate-image', 'b', '--run-timeout', '5'], {}).runTimeout, 5);

  assert.throws(() => parseArgs(['--baseline', 'a', '--candidate', 'b', '--baseline-image', 'x', '--candidate-image', 'y'], {}), /exclusive/);
  assert.throws(() => parseArgs(['--baseline', 'a', '--candidate', 'b'], URLS), /exclusive/);
  assert.throws(() => parseArgs(['--baseline-image', 'x', '--candidate-image', 'y'], URLS), /exclusive/);
  assert.throws(() => parseArgs(['--baseline-image', 'x'], {}), /go together/);
  assert.throws(() => parseArgs([], { SKILJ_BENCH_BASELINE_URL: 'postgres://a/b' }), /go together/);
  assert.throws(() => parseArgs(['--baseline', 'a', '--candidate', 'b', '--tag-events', '10'], {}), /comparing servers only/);
  assert.throws(() => parseArgs(['--baseline-image', 'x', '--candidate-image', 'y', '--io-workers', '0'], {}), /positive whole number/);
});

test('two URLs for the same server and database are refused', () => {
  assert.throws(() => checkUrls({ baseline: 'postgres://a:x@h:5432/db', candidate: 'postgres://b:y@h/db' }), /same server and database/);
  checkUrls({ baseline: 'postgres://h:5432/db', candidate: 'postgres://h:5433/db' });
  const dir = mkdtempSync(join(tmpdir(), 'skilj-bench-test-'));
  try {
    const result = serverRun(dir, ['--trials', '1'], {
      SKILJ_BENCH_BASELINE_URL: 'postgres://u:p@pg.test/x', SKILJ_BENCH_CANDIDATE_URL: 'postgres://v:q@pg.test:5432/x' });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /same server and database/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('started servers get identical durable and pinned settings, per major', () => {
  const pinned = ['fsync=on', 'synchronous_commit=on', 'full_page_writes=on', 'shared_buffers=512MB',
    'max_connections=200', 'jit=off', 'default_toast_compression=lz4', 'wal_keep_size=4GB', 'io_method=worker'];
  const settings = flags => flags.filter(f => f !== '-c');
  assert.deepEqual(settings(serverFlags(18, 3)), [...pinned, 'io_workers=3']);
  assert.deepEqual(settings(serverFlags(19, 3)), [...pinned, 'io_min_workers=3', 'io_max_workers=3']);
  assert.ok(!settings(serverFlags(17, 3)).some(s => s.startsWith('io_')));
});

/** A docker stand-in for startServers: records every command, answers like Docker would. */
function fakeDocker({ missing = null, failReady = false, failStart = null } = {}) {
  const calls = [];
  const runner = (command, args) => {
    calls.push([command, ...args]);
    if (command !== 'docker') return '';
    const image = args.at(-1);
    if (args[0] === 'image' && args[1] === 'inspect') {
      if (image === missing) throw new Error(`No such image: ${image}`);
      return args.includes('{{.Id}} {{json .RepoDigests}}')
        ? `sha256:${image.includes('19') ? '19' : '18'}id ["postgres@sha256:${image.includes('19') ? 'd19' : 'd18'}"]` : 'sha256:x';
    }
    if (args[0] === 'run' && args.includes('--version')) {
      return args.includes('postgres:19-alpine') ? 'postgres (PostgreSQL) 19.0' : 'postgres (PostgreSQL) 18.6';
    }
    if (args[0] === 'port') return args[1].includes('baseline') ? '127.0.0.1:5418' : '127.0.0.1:5419';
    if (args[0] === 'exec' && failReady) throw new Error('no response');
    if (args[0] === 'run' && args.includes('-d') && failStart && args.includes(failStart)) {
      throw new Error('driver failed programming external connectivity: port is already allocated');
    }
    return '';
  };
  return { calls, runner };
}

const IMAGES = { baseline: 'postgres:18.6-alpine', candidate: 'postgres:19-alpine' };

test('image mode never pulls, starts both servers with the flags of their major, and removes them', async () => {
  const docker = fakeDocker();
  const { servers, stop } = await startServers({ images: IMAGES, ioWorkers: 3, stamp: 's' }, docker.runner);
  const runs = docker.calls.filter(c => c[1] === 'run');
  assert.ok(runs.every(c => c.includes('--pull') && c[c.indexOf('--pull') + 1] === 'never'), JSON.stringify(runs));
  const started = runs.filter(c => c.includes('-d'));
  assert.equal(started.length, 2);
  assert.ok(started[0].includes('io_workers=3') && !started[0].includes('io_min_workers=3'));
  assert.ok(started[1].includes('io_min_workers=3') && started[1].includes('io_max_workers=3') && !started[1].includes('io_workers=3'));
  for (const c of started) {
    for (const flag of ['wal_keep_size=4GB', 'jit=off', 'default_toast_compression=lz4', 'fsync=on', '127.0.0.1::5432']) {
      assert.ok(c.includes(flag), `${flag} in ${c.join(' ')}`);
    }
  }
  assert.equal(servers.baseline.major, 18);
  assert.equal(servers.candidate.url, 'postgres://postgres:postgres@127.0.0.1:5419/postgres');
  assert.deepEqual(servers.candidate.repo_digests, ['postgres@sha256:d19']);
  assert.ok(docker.calls.some(c => c[1] === 'exec' && c.includes('pg_isready')));
  assert.ok(!docker.calls.some(c => c[0] === 'docker' && c[1] === 'pull'));
  stop();
  assert.deepEqual(docker.calls.filter(c => c[1] === 'rm').map(c => c.at(-1)),
    ['skilj-bench-candidate-s', 'skilj-bench-baseline-s']);
});

test('a missing image fails before anything starts', async () => {
  const docker = fakeDocker({ missing: 'postgres:19-alpine' });
  await assert.rejects(() => startServers({ images: IMAGES, ioWorkers: 3, stamp: 's' }, docker.runner),
    /candidate image postgres:19-alpine is not a local image/);
  assert.ok(!docker.calls.some(c => c[1] === 'run'));
});

test('a server that never gets ready is removed with the other', async () => {
  const docker = fakeDocker({ failReady: true });
  await assert.rejects(() => startServers({ images: IMAGES, ioWorkers: 3, stamp: 's', readyTimeoutMs: 50, pollMs: 10 },
    docker.runner), /not ready/);
  assert.equal(docker.calls.filter(c => c[1] === 'rm').length, 2);
});

test('a container Docker created but could not start is removed too', async () => {
  const docker = fakeDocker({ failStart: 'postgres:19-alpine' });
  await assert.rejects(() => startServers({ images: IMAGES, ioWorkers: 3, stamp: 's' }, docker.runner),
    /port is already allocated/);
  assert.deepEqual(docker.calls.filter(c => c[1] === 'rm').map(c => c.at(-1)),
    ['skilj-bench-candidate-s', 'skilj-bench-baseline-s']);
});

test('bootstrap secrets are redacted from what goes into logs/', () => {
  const line = 'skilj: no active superadmin Role exists yet - bootstrap secret (use once, via the createSuperadmin ' +
    'GraphQL mutation): e3de55c8aa\nnext line';
  assert.equal(redactLog(line), 'skilj: no active superadmin Role exists yet - bootstrap secret (use once, via the ' +
    'createSuperadmin GraphQL mutation): <redacted>\nnext line');
  assert.equal(redactLog('nothing secret here'), 'nothing secret here');
});

/** Polls `check` until it returns something truthy, or fails after `ms`. */
async function until(check, what, ms = 15_000) {
  const deadline = Date.now() + ms;
  for (;;) {
    const value = check();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise(done => setTimeout(done, 50));
  }
}

for (const [signal, code] of [['SIGTERM', 143], ['SIGINT', 130]]) {
  test(`${signal} to the comparison stops the running benchmark and removes both containers`, async t => {
    const dir = fakeBinaries(t);
    const calls = join(dir, 'docker-calls.jsonl');
    const marker = join(dir, 'hanging-benchmark.pid');
    const out = join(dir, 'out-signal');
    // The comparison runs in a process of its own, with a docker stand-in
    // that logs its commands, so the signal reaches only that process -
    // as `kill <pid>` or a CI timeout would - and not the benchmark.
    const script = join(dir, 'compare-with-fake-docker.mjs');
    writeFileSync(script, `
import { appendFileSync } from 'node:fs';
import { main } from ${JSON.stringify(join(HERE, 'compare.mjs'))};
const [calls, ...argv] = process.argv.slice(2);
const runner = (command, args) => {
  appendFileSync(calls, JSON.stringify([command, ...args]) + '\\n');
  if (command !== 'docker') return '';
  if (args[0] === 'image') return args.includes('{{.Id}} {{json .RepoDigests}}') ? 'sha256:x []' : 'sha256:x';
  if (args[0] === 'run' && args.includes('--version')) {
    return args.includes('postgres:19-alpine') ? 'postgres (PostgreSQL) 19.0' : 'postgres (PostgreSQL) 18.6';
  }
  if (args[0] === 'port') return args[1].includes('baseline') ? '127.0.0.1:5418' : '127.0.0.1:5419';
  return '';
};
process.exitCode = await main(argv, runner);
`);
    const env = { ...process.env };
    for (const k of [...Object.keys(URLS), 'GITHUB_STEP_SUMMARY']) delete env[k];
    const child = spawn(process.execPath, [script, calls, '--baseline-image', IMAGES.baseline,
      '--candidate-image', IMAGES.candidate, '--trials', '1', '--benchmarks', 'command_throughput',
      '--binaries', join(dir, 'bin'), '--out', out,
      '--baseline-env', 'FAKE_HANG=command_throughput', '--baseline-env', `FAKE_HANG_FILE=${marker}`],
    { env, stdio: 'ignore' });
    t.after(() => child.kill('SIGKILL'));
    const exited = once(child, 'exit');
    const pid = Number(await until(() => existsSync(marker) && readFileSync(marker, 'utf8'), 'the benchmark to start'));
    child.kill(signal);
    const [status] = await exited;
    assert.equal(status, code);
    const removed = readFileSync(calls, 'utf8').trim().split('\n').map(l => JSON.parse(l))
      .filter(c => c[0] === 'docker' && c[1] === 'rm').map(c => c.at(-1));
    assert.equal(removed.length, 2, JSON.stringify(removed));
    assert.ok(removed.some(n => n.startsWith('skilj-bench-baseline-')) && removed.some(n => n.startsWith('skilj-bench-candidate-')));
    const alive = () => { try { process.kill(pid, 0); return true; } catch { return false; } };
    await until(() => !alive(), 'the benchmark to stop');
    const summary = JSON.parse(readFileSync(join(out, 'summary.json'), 'utf8'));
    assert.equal(summary.status, 'failed');
    assert.equal(summary.error, `interrupted by ${signal}`);
  });
}

test('image mode end to end: one set of binaries, no worktree, containers removed after a failing run', async t => {
  const dir = fakeBinaries(t);
  const out = join(dir, 'out-images');
  const saved = { ...process.env };
  for (const k of Object.keys(URLS)) delete process.env[k];
  delete process.env.GITHUB_STEP_SUMMARY;
  t.after(() => { Object.assign(process.env, saved); });
  const docker = fakeDocker();
  const log = console.log;
  console.log = () => {};
  try {
    assert.equal(await main(['--baseline-image', IMAGES.baseline, '--candidate-image', IMAGES.candidate, '--trials', '1',
      '--benchmarks', 'command_throughput', '--binaries', join(dir, 'bin'), '--out', out], docker.runner), 0);
    assert.ok(!docker.calls.some(c => c.includes('worktree')));
    assert.equal(docker.calls.filter(c => c[1] === 'rm').length, 2);
    const summary = JSON.parse(readFileSync(join(out, 'summary.json'), 'utf8'));
    assert.equal(summary.baseline.image_id, 'sha256:18id');
    assert.ok(summary.candidate.flags.includes('io_max_workers=3'));
    const logs = readdirSync(join(out, 'logs')).map(f => readFileSync(join(out, 'logs', f), 'utf8'));
    assert.ok(logs.length > 0 && logs.every(l => l.includes('GraphQL mutation): <redacted>')));
    assert.ok(!logs.some(l => l.includes('0123456789abcdef')));

    const failing = fakeDocker();
    await assert.rejects(() => main(['--baseline-image', IMAGES.baseline, '--candidate-image', IMAGES.candidate,
      '--trials', '1', '--benchmarks', 'inbound_throughput', '--candidate-env', 'FAKE_CRASH=inbound_throughput',
      '--binaries', join(dir, 'bin'), '--out', join(dir, 'out-fail')], failing.runner), /exited 101/);
    assert.equal(failing.calls.filter(c => c[1] === 'rm').length, 2);
  } finally {
    console.log = log;
  }
});

test('two servers: every benchmark with server statistics, the lock pass per trial, 19 measured and 18 not', t => {
  const dir = fakeBinaries(t);
  const result = serverRun(dir, ['--trials', '3', '--rounds', '1']);
  assert.equal(result.status, 0, result.stderr);
  const order = result.stdout.split('\n').filter(l => / scenarios in /.test(l)).map(l => l.split(':')[0]);
  assert.deepEqual(order.slice(0, 10), [
    'baseline-command_throughput-t1', 'baseline-inbound_throughput-t1', 'baseline-projection_catch_up_throughput-t1',
    'baseline-tag_read_bench-t1', 'candidate-command_throughput-t1', 'candidate-inbound_throughput-t1',
    'candidate-projection_catch_up_throughput-t1', 'candidate-tag_read_bench-t1', 'lock-baseline-t1', 'lock-candidate-t1']);
  assert.equal(order[10], 'candidate-command_throughput-t2');
  assert.ok(order.includes('lock-candidate-t3'));
  const lock = parseLines(result.read('raw/lock-candidate-t2.jsonl'));
  assert.equal(lock.find(r => r.kind === 'complete').environment.postgres.deadlock_timeout, '1');
  const timed = parseLines(result.read('raw/candidate-command_throughput-t2.jsonl'));
  const complete = timed.find(r => r.kind === 'complete');
  assert.equal(complete.environment.postgres.deadlock_timeout, '1000');
  assert.equal(complete.environment.postgres.application_name, 'skilj-bench');
  assert.match(complete.environment.cwd, /\/skilj$/);
  const projection = parseLines(result.read('raw/baseline-projection_catch_up_throughput-t1.jsonl'));
  assert.match(projection.find(r => r.kind === 'complete').environment.cwd, /\/skilj-core$/);

  const s = result.summary;
  assert.equal(s.mode, 'urls');
  assert.equal(s.baseline.url, 'postgres://postgres:***@pg18.test:5432/postgres');
  assert.ok(!JSON.stringify(s).includes('secret'));
  const hot = s.server_stats.find(r => r.benchmark === 'command_throughput' && r.scenario === 'hot/8w');
  assert.equal(hot.baseline.fpi_bytes_per_event.median, 720);
  assert.equal(hot.candidate.fpi_bytes_per_event.median, 600);
  const total = s.server_stats.find(r => r.scenario === 'total');
  assert.equal(total.baseline.per_event_reason, 'no events appended');
  assert.equal(total.baseline.wal_bytes_per_event, null);
  assert.equal(s.sequence_statement.length, 4);
  assert.equal(s.sequence_statement[0].baseline.trials.length, 3);
  assert.equal(s.sequence_statement[0].verdict, 'shorter');
  const lockRow = s.lock_pass.find(r => r.scenario === 'hot/8w');
  assert.equal(lockRow.candidate.transactionid_waits.median, 12);
  assert.equal(lockRow.candidate.transactionid_waits.n, 3);
  assert.equal(lockRow.baseline.transactionid_waits, null);
  assert.equal(lockRow.baseline.reason, 'not measured: no pg_stat_lock on 18.6');
  assert.deepEqual(s.outside_activity, []);
  assert.match(result.markdown, /Baseline server \*\*postgres:\/\/postgres:\*\*\*@pg18\.test:5432\/postgres\*\*/);
  assert.match(result.markdown, /no events appended/);
  assert.match(result.markdown, /not measured: no pg_stat_lock on 18\.6/);
  assert.match(result.markdown, /client side, one round trip plus the wait for the row lock/);
  assert.match(result.markdown, /\*\*shorter\*\*/);
  assert.match(result.markdown, /Server-wide row-lock waits/);
  assert.match(result.markdown, /io_min_workers=3/);
  assert.match(result.markdown, /No scenario saw a client of another database/);
});

function parseLines(text) {
  return text.trim().split('\n').map(line => JSON.parse(line));
}

test('a pinned setting that differs between the servers fails, naming it', t => {
  const dir = fakeBinaries(t);
  const result = serverRun(dir, ['--trials', '1', '--benchmarks', 'inbound_throughput', '--candidate-env', 'FAKE_JIT=on']);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /jit differs between the servers: baseline off, candidate on/);
});

test('two servers reporting the same version are refused unless allowed', t => {
  const dir = fakeBinaries(t);
  const env = { SKILJ_BENCH_BASELINE_URL: 'postgres://u@pg18.test/a', SKILJ_BENCH_CANDIDATE_URL: 'postgres://u@pg18-b.test/a' };
  const refused = serverRun(dir, ['--trials', '1', '--benchmarks', 'inbound_throughput'], env);
  assert.equal(refused.status, 1);
  assert.match(refused.stderr, /both servers report server_version_num 180006/);
  const allowed = serverRun(dir, ['--trials', '1', '--benchmarks', 'inbound_throughput', '--allow-same-version'], env);
  assert.equal(allowed.status, 0, allowed.stderr);
});

test('a lock pass whose deadlock_timeout did not reach the benchmark fails', t => {
  const dir = fakeBinaries(t);
  const result = serverRun(dir, ['--trials', '1', '--benchmarks', 'command_throughput',
    '--candidate-env', 'FAKE_IGNORE_PGOPTIONS=1']);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /deadlock_timeout=1000ms, the lock pass needs 1ms/);
});

test('--no-lock-pass runs no lock pass; outside activity is listed per scenario', t => {
  const dir = fakeBinaries(t);
  const result = serverRun(dir, ['--trials', '1', '--benchmarks', 'command_throughput', '--no-lock-pass',
    '--candidate-env', 'FAKE_OUTSIDE=hot/8w']);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.read('raw/lock-baseline-t1.jsonl'), null);
  assert.equal(result.summary.lock_pass, undefined);
  assert.deepEqual(result.summary.outside_activity, [
    { side: 'candidate', benchmark: 'command_throughput', scenario: 'hot/8w', trial: 1, round: 1 },
    { side: 'candidate', benchmark: 'command_throughput', scenario: 'hot/8w', trial: 1, round: 2 }]);
  assert.match(result.markdown, /- candidate: command_throughput hot\/8w, trial 1, round 1/);
});

test('two commits whose records lack server statistics and the new settings still compare', t => {
  const dir = fakeBinaries(t);
  const result = compareRun(dir, ['--trials', '1'], { FAKE_OLD: '1' });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.summary.mode, 'commits');
  assert.equal(result.summary.server_stats, undefined);
  assert.equal(result.summary.sequence_statement, undefined);
  assert.equal(result.summary.outside_activity, undefined);
  assert.doesNotMatch(result.markdown, /Server statistics|Sequence-row/);
  assert.match(result.markdown, /Baseline `base` → candidate `cand`/);
});

test('server settings checks', () => {
  const pg = over => ({ fsync: 'on', synchronous_commit: 'on', full_page_writes: 'on', server_version_num: '180006',
    jit: 'off', default_toast_compression: 'lz4', io_method: 'worker', io_workers: '3', shared_buffers: '65536',
    max_connections: '200', wal_level: 'replica', wal_compression: 'off', wal_keep_size: '4096', ...over });
  const options = { mode: 'images', ioWorkers: 3, allowSameVersion: false };
  const seen = {};
  assert.deepEqual(checkServerSettings('baseline', pg({}), seen, options), []);
  const nineteen = pg({ server_version_num: '190000', io_workers: undefined, io_min_workers: '3', io_max_workers: '3' });
  assert.deepEqual(checkServerSettings('candidate', nineteen, seen, options), []);
  assert.match(checkServerSettings('candidate', { ...nineteen, io_max_workers: '8' }, seen, options).join('\n'),
    /io_workers=3-8, the server was started with 3/);
  assert.match(checkServerSettings('baseline', pg({ synchronous_commit: 'off' }), {}, options).join('\n'),
    /synchronous_commit=off/);
});

test('verdicts on a time per command', () => {
  assert.equal(valueVerdict([100, 101, 102], [150, 151, 152]), 'longer');
  assert.equal(valueVerdict([100, 101, 102], [50, 51, 52]), 'shorter');
  assert.equal(valueVerdict([100, 101, 102], [99, 101, 103]), 'within noise');
  assert.equal(valueVerdict([100], [50]), 'insufficient trials');
  assert.equal(valueVerdict([], [50]), 'not measured');
  assert.deepEqual(compareServers({ baseline: {}, candidate: {} }, null, { b: { scenarios: ['s'] } }), {});
});

// Issue #277 part 1: opt-in #276 recorder benchmarks and non-Postgres guards.

test('opt-in #276 benchmarks: registers all four #276 benchmarks in BENCHMARKS', () => {
  assert.equal(BENCHMARKS.blob_storage_bench?.package, 'skilj-core');
  assert.equal(BENCHMARKS.blob_storage_bench?.test, 'blob_storage_bench');
  assert.deepEqual(BENCHMARKS.blob_storage_bench?.scenarios, ['get-32mib', 'put-32mib']);
  assert.notEqual(BENCHMARKS.blob_storage_bench?.postgres, false);

  assert.equal(BENCHMARKS.cross_context_route_bench?.package, 'skilj-core');
  assert.equal(BENCHMARKS.cross_context_route_bench?.test, 'cross_context_route_bench');
  assert.deepEqual(BENCHMARKS.cross_context_route_bench?.scenarios,
    ['single-200', 'concurrent-4x200', 'single-event-tick']);
  assert.notEqual(BENCHMARKS.cross_context_route_bench?.postgres, false);

  assert.equal(BENCHMARKS.temporal_ack_bench?.package, 'skilj-temporal');
  assert.equal(BENCHMARKS.temporal_ack_bench?.test, 'temporal_ack_bench');
  assert.deepEqual(BENCHMARKS.temporal_ack_bench?.scenarios, ['page-50', 'page-1']);
  assert.equal(BENCHMARKS.temporal_ack_bench?.postgres, false);

  assert.equal(BENCHMARKS.kafka_commit_bench?.package, 'skilj-kafka');
  assert.equal(BENCHMARKS.kafka_commit_bench?.test, 'kafka_commit_bench');
  assert.deepEqual(BENCHMARKS.kafka_commit_bench?.scenarios, ['batched-4p', 'single-off']);
  assert.equal(BENCHMARKS.kafka_commit_bench?.postgres, false);
});

test('opt-in #276 benchmarks: keeps DEFAULT_BENCHMARKS.commits and DEFAULT_BENCHMARKS.servers pinned', () => {
  assert.deepEqual(DEFAULT_BENCHMARKS.commits, EXPECTED_COMMITS_DEFAULTS);
  assert.deepEqual(DEFAULT_BENCHMARKS.servers,
    ['command_throughput', 'inbound_throughput', 'projection_catch_up_throughput', 'tag_read_bench']);
});

test('opt-in #276 benchmarks: servers mode rejects non-Postgres benchmarks and runs Postgres #276 benchmarks', t => {
  for (const bench of ['temporal_ack_bench', 'kafka_commit_bench', 'command_throughput,temporal_ack_bench']) {
    assert.throws(
      () => parseArgs(['--baseline-image', 'postgres:18.6-alpine', '--candidate-image', 'postgres:19-alpine',
        '--benchmarks', bench], {}),
      err => /postgres|server/i.test(err.message) && !/unknown benchmark/i.test(err.message),
    );
    assert.throws(
      () => parseArgs(['--benchmarks', bench], URLS),
      err => /postgres|server/i.test(err.message) && !/unknown benchmark/i.test(err.message),
    );
  }

  const dir = fakeBinaries(t);
  const result = serverRun(dir, ['--trials', '1', '--rounds', '1',
    '--benchmarks', 'blob_storage_bench,cross_context_route_bench']);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.summary.status, 'ok');
  assert.deepEqual(result.summary.benchmarks.map(b => b.benchmark),
    ['blob_storage_bench', 'cross_context_route_bench']);
});

test('opt-in #276 benchmarks: commits mode skips DATABASE_URL and --require-durable for non-Postgres benchmarks only', async t => {
  const dir = fakeBinaries(t);
  const nonPg = compareRun(dir, ['--trials', '1', '--require-durable',
    '--benchmarks', 'temporal_ack_bench,kafka_commit_bench']);
  assert.equal(nonPg.status, 0, nonPg.stderr);
  assert.equal(nonPg.summary.status, 'ok');
  assert.deepEqual(nonPg.summary.benchmarks.map(b => b.benchmark), ['temporal_ack_bench', 'kafka_commit_bench']);
  for (const bench of ['temporal_ack_bench', 'kafka_commit_bench']) {
    const raw = parseLines(readFileSync(join(nonPg.out, 'raw', `baseline-${bench}-t1.jsonl`), 'utf8'));
    assert.equal(raw.find(r => r.kind === 'complete').environment.postgres, undefined);
  }

  const pgNonDurable = compareRun(dir, ['--trials', '1', '--require-durable', '--benchmarks', 'blob_storage_bench'],
    { FAKE_FSYNC: 'off' });
  assert.equal(pgNonDurable.status, 1);
  assert.match(pgNonDurable.stderr, /fsync=off, --require-durable needs on/);

  const saved = {
    DATABASE_URL: process.env.DATABASE_URL,
    SKILJ_BENCH_BASELINE_URL: process.env.SKILJ_BENCH_BASELINE_URL,
    SKILJ_BENCH_CANDIDATE_URL: process.env.SKILJ_BENCH_CANDIDATE_URL,
    GITHUB_STEP_SUMMARY: process.env.GITHUB_STEP_SUMMARY,
  };
  delete process.env.DATABASE_URL;
  delete process.env.SKILJ_BENCH_BASELINE_URL;
  delete process.env.SKILJ_BENCH_CANDIDATE_URL;
  delete process.env.GITHUB_STEP_SUMMARY;
  t.after(() => {
    for (const [k, v] of Object.entries(saved)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  });

  const outDir = mkdtempSync(join(tmpdir(), 'skilj-bench-main-'));
  t.after(() => rmSync(outDir, { recursive: true, force: true }));

  await assert.rejects(
    () => main(['--baseline', 'HEAD', '--candidate', 'not-a-rev', '--benchmarks', 'temporal_ack_bench',
      '--out', join(outDir, 'non-pg')]),
    err => !/DATABASE_URL is not set/i.test(err.message) && !/unknown benchmark/i.test(err.message)
      && /not-a-rev/.test(err.message),
  );
  await assert.rejects(
    () => main(['--baseline', 'HEAD', '--candidate', 'not-a-rev', '--benchmarks', 'blob_storage_bench',
      '--out', join(outDir, 'pg')]),
    /DATABASE_URL is not set/,
  );
});

// Issue #277 part 2: opt-in command_throughput knobs sharing the command_throughput binary.

test('opt-in command_throughput knobs: exports BINARY and registers command_batch, command_instances, command_multi with pinned defaults', () => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.equal(compareMod.BINARY.command_throughput, 'command_throughput');
  assert.equal(compareMod.BINARY.command_batch, 'command_throughput');
  assert.equal(compareMod.BINARY.command_instances, 'command_throughput');
  assert.equal(compareMod.BINARY.command_multi, 'command_throughput');

  assert.equal(BENCHMARKS.command_batch?.package, 'skilj');
  assert.equal(BENCHMARKS.command_batch?.test, 'command_throughput');
  assert.deepEqual(BENCHMARKS.command_batch?.env, {
    SKILJ_BENCH_WORKLOADS: 'spread,ind-hot,hot,hot-snap',
    SKILJ_BENCH_WORKERS: '0',
    SKILJ_BENCH_BATCH: '8',
  });
  assert.deepEqual(BENCHMARKS.command_batch?.scenarios, [
    'spread/1w/8c', 'spread/8w/8c',
    'ind-hot/1w/8c', 'ind-hot/8w/8c',
    'hot/1w/8c', 'hot/8w/8c',
    'hot-snap/1w/8c', 'hot-snap/8w/8c',
  ]);
  assert.notEqual(BENCHMARKS.command_batch?.postgres, false);

  assert.equal(BENCHMARKS.command_instances?.package, 'skilj');
  assert.equal(BENCHMARKS.command_instances?.test, 'command_throughput');
  assert.deepEqual(BENCHMARKS.command_instances?.env, {
    SKILJ_BENCH_WORKLOADS: 'spread,ind-hot,hot,hot-snap',
    SKILJ_BENCH_WORKERS: '8',
    SKILJ_BENCH_INSTANCES: '2',
    SKILJ_BENCH_LATENCY_MS: '1',
  });
  assert.deepEqual(BENCHMARKS.command_instances?.scenarios, [
    'spread/8w', 'ind-hot/8w', 'hot/8w', 'hot-snap/8w',
  ]);
  assert.notEqual(BENCHMARKS.command_instances?.postgres, false);

  assert.equal(BENCHMARKS.command_multi?.package, 'skilj');
  assert.equal(BENCHMARKS.command_multi?.test, 'command_throughput');
  assert.deepEqual(BENCHMARKS.command_multi?.env, { SKILJ_BENCH_WORKLOADS: 'multi' });
  assert.deepEqual(BENCHMARKS.command_multi?.scenarios, ['multi/8bc/1w', 'multi/8bc/8w']);
  assert.notEqual(BENCHMARKS.command_multi?.postgres, false);

  assert.deepEqual(DEFAULT_BENCHMARKS.commits, EXPECTED_COMMITS_DEFAULTS);
  assert.deepEqual(DEFAULT_BENCHMARKS.servers,
    ['command_throughput', 'inbound_throughput', 'projection_catch_up_throughput', 'tag_read_bench']);
});

test('opt-in command_throughput knobs: buildBinaries deduplicates --test command_throughput across shared entries', t => {
  assert.equal(typeof compareMod.buildBinaries, 'function', 'buildBinaries must be exported');
  assert.ok(compareMod.BINARY, 'BINARY must be exported');

  const dir = mkdtempSync(join(tmpdir(), 'skilj-bench-build-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const builtExe = join(dir, 'built-command_throughput');
  writeFileSync(builtExe, '#!/bin/sh\nexit 0\n');
  const binDir = join(dir, 'bin');

  const cargoCalls = [];
  const runner = (command, args) => {
    cargoCalls.push([command, args]);
    return JSON.stringify({
      reason: 'compiler-artifact',
      target: { name: 'command_throughput' },
      executable: builtExe,
    }) + '\n';
  };

  compareMod.buildBinaries(
    dir,
    'test-build',
    {
      benchmarks: ['command_throughput', 'command_batch', 'command_instances', 'command_multi'],
      targetDir: join(dir, 'target'),
    },
    binDir,
    runner,
  );

  assert.equal(cargoCalls.length, 1);
  assert.equal(cargoCalls[0][0], 'cargo');
  const args = cargoCalls[0][1];
  const testFlags = [];
  for (let i = 0; i < args.length - 1; i++) {
    if (args[i] === '--test') testFlags.push(args[i + 1]);
  }
  assert.deepEqual(testFlags, ['command_throughput']);
  assert.equal(existsSync(join(binDir, 'command_throughput')), true);
  assert.equal(existsSync(join(binDir, 'command_batch')), false);
});

test('opt-in command_throughput knobs: shared binary on disk and validateRun recordBenchmark mapping with alias prefix', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.ok(BENCHMARKS.command_batch, 'BENCHMARKS.command_batch must exist');

  const dir = fakeBinaries(t);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'command_throughput')), true);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'command_batch')), false);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'command_instances')), false);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'command_multi')), false);

  const scenarios = BENCHMARKS.command_batch.scenarios;
  const makeRecords = (recordBenchmark, { dropScenario = null, shortScenario = null } = {}) => {
    const out = [];
    for (const s of scenarios) {
      if (s === dropScenario) continue;
      out.push({
        format: 1,
        benchmark: recordBenchmark,
        benchmark_version: 1,
        kind: 'scenario',
        scenario: s,
        round: 1,
        unit: 'command',
        operations: s === shortScenario ? 49 : 50,
        expected_operations: 50,
        elapsed_us: 50000,
        samples_us: [1000],
      });
    }
    out.push({
      format: 1,
      benchmark: recordBenchmark,
      benchmark_version: 1,
      kind: 'complete',
      scenarios: out.length,
    });
    return out;
  };

  assert.deepEqual(
    validateRun(makeRecords('command_throughput'), {
      benchmark: 'command_batch',
      recordBenchmark: compareMod.BINARY.command_batch,
      scenarios,
      rounds: 1,
    }),
    [],
  );

  const wrongBench = validateRun(makeRecords('inbound_throughput'), {
    benchmark: 'command_batch',
    recordBenchmark: compareMod.BINARY.command_batch,
    scenarios,
    rounds: 1,
  });
  assert.ok(wrongBench.length > 0);
  assert.ok(wrongBench.every(msg => msg.startsWith('command_batch:')), JSON.stringify(wrongBench));
  assert.ok(wrongBench.some(msg => /inbound_throughput/.test(msg)), JSON.stringify(wrongBench));

  const missingScenario = validateRun(makeRecords('command_throughput', { dropScenario: 'hot/8w/8c' }), {
    benchmark: 'command_batch',
    recordBenchmark: compareMod.BINARY.command_batch,
    scenarios,
    rounds: 1,
  });
  assert.ok(missingScenario.some(msg => msg.startsWith('command_batch:') && /hot\/8w\/8c/.test(msg)),
    JSON.stringify(missingScenario));

  const shortCount = validateRun(makeRecords('command_throughput', { shortScenario: 'spread/1w/8c' }), {
    benchmark: 'command_batch',
    recordBenchmark: compareMod.BINARY.command_batch,
    scenarios,
    rounds: 1,
  });
  assert.ok(shortCount.some(msg => msg.startsWith('command_batch ') && /49 of 50 operations/.test(msg)),
    JSON.stringify(shortCount));
});

test('opt-in command_throughput knobs: commits and servers runs individually and combined preserve keys and disambiguate sequence rows', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  for (const bench of ['command_batch', 'command_instances', 'command_multi']) {
    assert.ok(BENCHMARKS[bench], `BENCHMARKS.${bench} must exist`);
  }

  const dir = fakeBinaries(t);

  for (const bench of ['command_batch', 'command_instances', 'command_multi']) {
    const commitSingle = compareRun(dir, ['--trials', '1', '--rounds', '1', '--benchmarks', bench]);
    assert.equal(commitSingle.status, 0, commitSingle.stderr);
    assert.equal(commitSingle.summary.status, 'ok');
    assert.deepEqual(commitSingle.summary.benchmarks.map(b => b.benchmark), [bench]);
    assert.deepEqual(commitSingle.summary.benchmarks[0].scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);

    const serverSingle = serverRun(dir, ['--trials', '1', '--rounds', '1', '--benchmarks', bench]);
    assert.equal(serverSingle.status, 0, serverSingle.stderr);
    assert.equal(serverSingle.summary.status, 'ok');
    assert.deepEqual(serverSingle.summary.benchmarks.map(b => b.benchmark), [bench]);
    assert.deepEqual(serverSingle.summary.benchmarks[0].scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);
    for (const s of BENCHMARKS[bench].scenarios) {
      assert.ok(serverSingle.markdown.includes(`| ${bench} ${s} |`),
        `${bench} single server markdown missing disambiguated row for ${s}`);
    }
  }

  const allFour = ['command_throughput', 'command_batch', 'command_instances', 'command_multi'];
  const commitCombined = compareRun(dir, ['--trials', '3', '--rounds', '1', '--benchmarks', allFour.join(',')]);
  assert.equal(commitCombined.status, 0, commitCombined.stderr);
  assert.equal(commitCombined.summary.status, 'ok');
  assert.deepEqual(commitCombined.summary.benchmarks.map(b => b.benchmark), allFour);

  const serverCombined = serverRun(dir, ['--trials', '3', '--rounds', '1', '--benchmarks', allFour.join(',')]);
  assert.equal(serverCombined.status, 0, serverCombined.stderr);
  assert.equal(serverCombined.summary.status, 'ok');
  assert.deepEqual(serverCombined.summary.benchmarks.map(b => b.benchmark), allFour);

  for (const [modeName, run] of [['commits', commitCombined], ['servers', serverCombined]]) {
    for (const bench of allFour) {
      const benchSummary = run.summary.benchmarks.find(b => b.benchmark === bench);
      assert.ok(benchSummary, `${modeName} missing benchmark summary for ${bench}`);
      assert.deepEqual(benchSummary.scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);
      for (const s of benchSummary.scenarios) {
        assert.equal(s.baseline.trials.length, 3, `${modeName} ${bench} ${s.scenario} baseline trials`);
        assert.equal(s.candidate.trials.length, 3, `${modeName} ${bench} ${s.scenario} candidate trials`);
      }
      for (const side of ['baseline', 'candidate']) {
        for (const trial of [1, 2, 3]) {
          const raw = parseLines(readFileSync(join(run.out, 'raw', `${side}-${bench}-t${trial}.jsonl`), 'utf8'));
          assert.ok(
            raw.every(r => r.benchmark === 'command_throughput'),
            `${modeName} ${side}-${bench}-t${trial} raw records must record benchmark=command_throughput`,
          );
          assert.deepEqual(
            raw.filter(r => r.kind === 'scenario').map(r => r.scenario),
            BENCHMARKS[bench].scenarios,
          );
        }
      }
    }
  }

  for (const s of BENCHMARKS.command_throughput.scenarios) {
    assert.ok(serverCombined.markdown.includes(`| ${s} |`), `default command_throughput row ${s} must stay bare`);
    assert.ok(!serverCombined.markdown.includes(`| command_throughput ${s} |`),
      `command_throughput row ${s} must not be prefixed`);
  }
  for (const bench of ['command_batch', 'command_instances', 'command_multi']) {
    for (const s of BENCHMARKS[bench].scenarios) {
      assert.ok(serverCombined.markdown.includes(`| ${bench} ${s} |`),
        `combined server markdown missing disambiguated row for ${bench} ${s}`);
    }
  }
});

// Issue #277 part 3: inbound_batch (SKILJ_BENCH_KINDS) and command_options opt-in presets.

test('opt-in part 3 inbound: registers inbound_batch, sets SKILJ_BENCH_KINDS on inbound_throughput, pins DEFAULT_BENCHMARKS, and deduplicates buildBinaries', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.equal(compareMod.BINARY.inbound_throughput, 'inbound_throughput');
  assert.equal(compareMod.BINARY.inbound_batch, 'inbound_throughput');

  assert.equal(BENCHMARKS.inbound_throughput?.package, 'skilj');
  assert.equal(BENCHMARKS.inbound_throughput?.test, 'inbound_throughput');
  assert.deepEqual(BENCHMARKS.inbound_throughput?.env, { SKILJ_BENCH_KINDS: 'external,trigger' });
  assert.deepEqual(BENCHMARKS.inbound_throughput?.scenarios,
    ['external/1p', 'external/8p', 'trigger/1p', 'trigger/8p']);
  assert.notEqual(BENCHMARKS.inbound_throughput?.postgres, false);

  assert.equal(BENCHMARKS.inbound_batch?.package, 'skilj');
  assert.equal(BENCHMARKS.inbound_batch?.test, 'inbound_throughput');
  assert.deepEqual(BENCHMARKS.inbound_batch?.env, { SKILJ_BENCH_KINDS: 'external-batch' });
  assert.deepEqual(BENCHMARKS.inbound_batch?.scenarios, ['external-batch/1p', 'external-batch/8p']);
  assert.notEqual(BENCHMARKS.inbound_batch?.postgres, false);

  assert.deepEqual(DEFAULT_BENCHMARKS.commits, EXPECTED_COMMITS_DEFAULTS);
  assert.deepEqual(DEFAULT_BENCHMARKS.servers,
    ['command_throughput', 'inbound_throughput', 'projection_catch_up_throughput', 'tag_read_bench']);

  assert.equal(typeof compareMod.buildBinaries, 'function', 'buildBinaries must be exported');
  const dir = mkdtempSync(join(tmpdir(), 'skilj-bench-build-inbound-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const builtExe = join(dir, 'built-inbound_throughput');
  writeFileSync(builtExe, '#!/bin/sh\nexit 0\n');
  const binDir = join(dir, 'bin');

  const cargoCalls = [];
  const runner = (command, args) => {
    cargoCalls.push([command, args]);
    return JSON.stringify({
      reason: 'compiler-artifact',
      target: { name: 'inbound_throughput' },
      executable: builtExe,
    }) + '\n';
  };

  compareMod.buildBinaries(
    dir,
    'test-inbound-build',
    {
      benchmarks: ['inbound_throughput', 'inbound_batch'],
      targetDir: join(dir, 'target'),
    },
    binDir,
    runner,
  );

  assert.equal(cargoCalls.length, 1);
  assert.equal(cargoCalls[0][0], 'cargo');
  const args = cargoCalls[0][1];
  const testFlags = [];
  for (let i = 0; i < args.length - 1; i++) {
    if (args[i] === '--test') testFlags.push(args[i + 1]);
  }
  assert.deepEqual(testFlags, ['inbound_throughput']);
  assert.equal(existsSync(join(binDir, 'inbound_throughput')), true);
  assert.equal(existsSync(join(binDir, 'inbound_batch')), false);
});

test('opt-in part 3 command options: registers command_options, pins DEFAULT_BENCHMARKS, and deduplicates buildBinaries', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.equal(compareMod.BINARY.command_throughput, 'command_throughput');
  assert.equal(compareMod.BINARY.command_options, 'command_throughput');

  assert.equal(BENCHMARKS.command_options?.package, 'skilj');
  assert.equal(BENCHMARKS.command_options?.test, 'command_throughput');
  assert.deepEqual(BENCHMARKS.command_options?.env, {
    SKILJ_BENCH_WORKLOADS: 'spread-idem,spread-blind,spread-sync',
    SKILJ_BENCH_WORKERS: '8',
  });
  assert.deepEqual(BENCHMARKS.command_options?.scenarios,
    ['spread-idem/8w', 'spread-blind/8w', 'spread-sync/8w']);
  assert.notEqual(BENCHMARKS.command_options?.postgres, false);

  assert.deepEqual(DEFAULT_BENCHMARKS.commits, EXPECTED_COMMITS_DEFAULTS);
  assert.deepEqual(DEFAULT_BENCHMARKS.servers,
    ['command_throughput', 'inbound_throughput', 'projection_catch_up_throughput', 'tag_read_bench']);

  assert.equal(typeof compareMod.buildBinaries, 'function', 'buildBinaries must be exported');
  const dir = mkdtempSync(join(tmpdir(), 'skilj-bench-build-cmd-opts-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const builtExe = join(dir, 'built-command_throughput');
  writeFileSync(builtExe, '#!/bin/sh\nexit 0\n');
  const binDir = join(dir, 'bin');

  const cargoCalls = [];
  const runner = (command, args) => {
    cargoCalls.push([command, args]);
    return JSON.stringify({
      reason: 'compiler-artifact',
      target: { name: 'command_throughput' },
      executable: builtExe,
    }) + '\n';
  };

  compareMod.buildBinaries(
    dir,
    'test-command-options-build',
    {
      benchmarks: ['command_throughput', 'command_options'],
      targetDir: join(dir, 'target'),
    },
    binDir,
    runner,
  );

  assert.equal(cargoCalls.length, 1);
  assert.equal(cargoCalls[0][0], 'cargo');
  const args = cargoCalls[0][1];
  const testFlags = [];
  for (let i = 0; i < args.length - 1; i++) {
    if (args[i] === '--test') testFlags.push(args[i + 1]);
  }
  assert.deepEqual(testFlags, ['command_throughput']);
  assert.equal(existsSync(join(binDir, 'command_throughput')), true);
  assert.equal(existsSync(join(binDir, 'command_options')), false);
});

test('opt-in part 3 matrix: SKILJ_BENCH_KINDS, inbound_batch, and command_options run individually and combined in commits and servers modes', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.ok(BENCHMARKS.inbound_batch, 'BENCHMARKS.inbound_batch must exist');
  assert.ok(BENCHMARKS.command_options, 'BENCHMARKS.command_options must exist');
  assert.deepEqual(BENCHMARKS.inbound_throughput.env, { SKILJ_BENCH_KINDS: 'external,trigger' });

  const dir = fakeBinaries(t);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'inbound_throughput')), true);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'inbound_batch')), false);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'command_throughput')), true);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'command_options')), false);

  // Unset SKILJ_BENCH_KINDS emits all 6 inbound scenarios; filtering omits external-batch.
  const inboundBin = join(dir, 'bin', 'baseline', 'inbound_throughput');
  const unsetRecord = join(dir, 'inbound-unset.jsonl');
  const unsetEnv = { ...process.env, SKILJ_BENCH_RECORD: unsetRecord, SKILJ_BENCH_ROUNDS: '1' };
  delete unsetEnv.SKILJ_BENCH_KINDS;
  delete unsetEnv.SKILJ_BENCH_BATCH;
  const unsetRes = spawnSync(inboundBin, [], { encoding: 'utf8', env: unsetEnv });
  assert.equal(unsetRes.status, 0, unsetRes.stderr);
  const unsetRecords = parseRecords(readFileSync(unsetRecord, 'utf8'));
  const unsetScenarios = unsetRecords.filter(r => r.kind === 'scenario');
  assert.deepEqual(
    unsetScenarios.map(r => r.scenario),
    ['external/1p', 'external/8p', 'external-batch/1p', 'external-batch/8p', 'trigger/1p', 'trigger/8p'],
  );
  for (const r of unsetScenarios) {
    assert.equal(r.benchmark, 'inbound_throughput');
    assert.equal(r.unit, 'message');
    assert.equal(r.operations, 400);
    assert.equal(r.expected_operations, 400);
    if (r.scenario.startsWith('external-batch/')) {
      assert.equal(r.settings.batch_size, 10);
    } else {
      assert.equal(r.settings.batch_size, undefined);
    }
  }

  const filteredRecord = join(dir, 'inbound-filtered.jsonl');
  const filteredEnv = {
    ...process.env,
    SKILJ_BENCH_RECORD: filteredRecord,
    SKILJ_BENCH_ROUNDS: '1',
    SKILJ_BENCH_KINDS: 'external,trigger',
  };
  const filteredRes = spawnSync(inboundBin, [], { encoding: 'utf8', env: filteredEnv });
  assert.equal(filteredRes.status, 0, filteredRes.stderr);
  const filteredRecords = parseRecords(readFileSync(filteredRecord, 'utf8'));
  assert.deepEqual(
    filteredRecords.filter(r => r.kind === 'scenario').map(r => r.scenario),
    ['external/1p', 'external/8p', 'trigger/1p', 'trigger/8p'],
  );

  // Wrong recordBenchmark errors carry the alias prefix.
  const makeRecords = (recordBenchmark, scenarios, unit, ops) => {
    const out = scenarios.map(s => ({
      format: 1,
      benchmark: recordBenchmark,
      benchmark_version: 1,
      kind: 'scenario',
      scenario: s,
      round: 1,
      unit,
      operations: ops,
      expected_operations: ops,
      elapsed_us: 50000,
      samples_us: [1000],
    }));
    out.push({
      format: 1,
      benchmark: recordBenchmark,
      benchmark_version: 1,
      kind: 'complete',
      scenarios: out.length,
    });
    return out;
  };

  assert.deepEqual(
    validateRun(makeRecords('inbound_throughput', BENCHMARKS.inbound_batch.scenarios, 'message', 400), {
      benchmark: 'inbound_batch',
      recordBenchmark: compareMod.BINARY.inbound_batch,
      scenarios: BENCHMARKS.inbound_batch.scenarios,
      rounds: 1,
    }),
    [],
  );
  const wrongInbound = validateRun(
    makeRecords('command_throughput', BENCHMARKS.inbound_batch.scenarios, 'message', 400),
    {
      benchmark: 'inbound_batch',
      recordBenchmark: compareMod.BINARY.inbound_batch,
      scenarios: BENCHMARKS.inbound_batch.scenarios,
      rounds: 1,
    },
  );
  assert.ok(wrongInbound.length > 0);
  assert.ok(wrongInbound.every(msg => msg.startsWith('inbound_batch:')), JSON.stringify(wrongInbound));
  assert.ok(wrongInbound.some(msg => /command_throughput/.test(msg)), JSON.stringify(wrongInbound));

  assert.deepEqual(
    validateRun(makeRecords('command_throughput', BENCHMARKS.command_options.scenarios, 'command', 50), {
      benchmark: 'command_options',
      recordBenchmark: compareMod.BINARY.command_options,
      scenarios: BENCHMARKS.command_options.scenarios,
      rounds: 1,
    }),
    [],
  );
  const wrongCmdOpts = validateRun(
    makeRecords('inbound_throughput', BENCHMARKS.command_options.scenarios, 'command', 50),
    {
      benchmark: 'command_options',
      recordBenchmark: compareMod.BINARY.command_options,
      scenarios: BENCHMARKS.command_options.scenarios,
      rounds: 1,
    },
  );
  assert.ok(wrongCmdOpts.length > 0);
  assert.ok(wrongCmdOpts.every(msg => msg.startsWith('command_options:')), JSON.stringify(wrongCmdOpts));
  assert.ok(wrongCmdOpts.some(msg => /inbound_throughput/.test(msg)), JSON.stringify(wrongCmdOpts));

  // Individual commits and servers runs.
  for (const bench of ['inbound_batch', 'command_options']) {
    const commitSingle = compareRun(dir, ['--trials', '1', '--rounds', '1', '--benchmarks', bench]);
    assert.equal(commitSingle.status, 0, commitSingle.stderr);
    assert.equal(commitSingle.summary.status, 'ok');
    assert.deepEqual(commitSingle.summary.benchmarks.map(b => b.benchmark), [bench]);
    assert.deepEqual(commitSingle.summary.benchmarks[0].scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);

    const serverSingle = serverRun(dir, ['--trials', '1', '--rounds', '1', '--benchmarks', bench]);
    assert.equal(serverSingle.status, 0, serverSingle.stderr);
    assert.equal(serverSingle.summary.status, 'ok');
    assert.deepEqual(serverSingle.summary.benchmarks.map(b => b.benchmark), [bench]);
    assert.deepEqual(serverSingle.summary.benchmarks[0].scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);
    if (bench === 'command_options') {
      for (const s of BENCHMARKS.command_options.scenarios) {
        assert.ok(serverSingle.markdown.includes(`| command_options ${s} |`),
          `command_options single server markdown missing disambiguated row for ${s}`);
      }
    }
  }

  // Combined commits and servers runs with 3 trials per side.
  const allFour = ['inbound_throughput', 'inbound_batch', 'command_throughput', 'command_options'];
  const commitCombined = compareRun(dir, ['--trials', '3', '--rounds', '1', '--benchmarks', allFour.join(',')]);
  assert.equal(commitCombined.status, 0, commitCombined.stderr);
  assert.equal(commitCombined.summary.status, 'ok');
  assert.deepEqual(commitCombined.summary.benchmarks.map(b => b.benchmark), allFour);

  const serverCombined = serverRun(dir, ['--trials', '3', '--rounds', '1', '--benchmarks', allFour.join(',')]);
  assert.equal(serverCombined.status, 0, serverCombined.stderr);
  assert.equal(serverCombined.summary.status, 'ok');
  assert.deepEqual(serverCombined.summary.benchmarks.map(b => b.benchmark), allFour);

  for (const [modeName, run] of [['commits', commitCombined], ['servers', serverCombined]]) {
    for (const bench of allFour) {
      const benchSummary = run.summary.benchmarks.find(b => b.benchmark === bench);
      assert.ok(benchSummary, `${modeName} missing benchmark summary for ${bench}`);
      assert.deepEqual(benchSummary.scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);
      for (const s of benchSummary.scenarios) {
        assert.equal(s.baseline.trials.length, 3, `${modeName} ${bench} ${s.scenario} baseline trials`);
        assert.equal(s.candidate.trials.length, 3, `${modeName} ${bench} ${s.scenario} candidate trials`);
      }
      for (const side of ['baseline', 'candidate']) {
        for (const trial of [1, 2, 3]) {
          const raw = parseLines(readFileSync(join(run.out, 'raw', `${side}-${bench}-t${trial}.jsonl`), 'utf8'));
          assert.ok(
            raw.every(r => r.benchmark === compareMod.BINARY[bench]),
            `${modeName} ${side}-${bench}-t${trial} raw records must record benchmark=${compareMod.BINARY[bench]}`,
          );
          const rawScenarios = raw.filter(r => r.kind === 'scenario');
          assert.deepEqual(
            rawScenarios.map(r => r.scenario),
            BENCHMARKS[bench].scenarios,
          );
          if (bench === 'inbound_batch') {
            for (const r of rawScenarios) {
              assert.equal(r.unit, 'message');
              assert.equal(r.operations, 400);
              assert.equal(r.expected_operations, 400);
              assert.equal(r.settings.batch_size, 10);
            }
          } else if (bench === 'inbound_throughput') {
            assert.ok(rawScenarios.every(r => !r.scenario.startsWith('external-batch/')));
          }
        }
      }
    }
  }

  for (const s of BENCHMARKS.command_throughput.scenarios) {
    assert.ok(serverCombined.markdown.includes(`| ${s} |`), `default command_throughput row ${s} must stay bare`);
    assert.ok(!serverCombined.markdown.includes(`| command_throughput ${s} |`),
      `command_throughput row ${s} must not be prefixed`);
  }
  for (const s of BENCHMARKS.command_options.scenarios) {
    assert.ok(serverCombined.markdown.includes(`| command_options ${s} |`),
      `combined server markdown missing disambiguated row for command_options ${s}`);
  }
});

// Issue #277 part 4: projection_instances (multi-instance partitioned catch-up) and peer_notify_bench.

test('opt-in part 4 projection: pins projection_catch_up_throughput, registers projection_instances, deduplicates buildBinaries, and validates settings', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.equal(compareMod.BINARY.projection_catch_up_throughput, 'projection_catch_up_throughput');
  assert.equal(compareMod.BINARY.projection_instances, 'projection_catch_up_throughput');

  assert.deepEqual(BENCHMARKS.projection_catch_up_throughput?.env, {
    SKILJ_BENCH_SCENARIOS: 'total,per-account,both,partitioned',
  });
  assert.deepEqual(BENCHMARKS.projection_catch_up_throughput?.scenarios, [
    'total', 'per-account', 'both', 'partitioned',
  ]);

  assert.equal(BENCHMARKS.projection_instances?.package, 'skilj-core');
  assert.equal(BENCHMARKS.projection_instances?.test, 'async_projection_catch_up_throughput');
  assert.deepEqual(BENCHMARKS.projection_instances?.env, {
    SKILJ_BENCH_SCENARIOS: 'partitioned,partitioned-2i,partitioned-4i',
  });
  assert.deepEqual(BENCHMARKS.projection_instances?.scenarios, [
    'partitioned', 'partitioned-2i', 'partitioned-4i',
  ]);
  assert.notEqual(BENCHMARKS.projection_instances?.postgres, false);

  assert.equal(typeof compareMod.buildBinaries, 'function', 'buildBinaries must be exported');
  const buildDir = mkdtempSync(join(tmpdir(), 'skilj-bench-build-proj-'));
  t.after(() => rmSync(buildDir, { recursive: true, force: true }));
  const builtExe = join(buildDir, 'built-projection_catch_up_throughput');
  writeFileSync(builtExe, '#!/bin/sh\nexit 0\n');
  const binDir = join(buildDir, 'bin');

  const cargoCalls = [];
  const runner = (command, args) => {
    cargoCalls.push([command, args]);
    return JSON.stringify({
      reason: 'compiler-artifact',
      target: { name: 'projection_catch_up_throughput' },
      executable: builtExe,
    }) + '\n';
  };

  compareMod.buildBinaries(
    buildDir,
    'test-projection-build',
    {
      benchmarks: ['projection_catch_up_throughput', 'projection_instances'],
      targetDir: join(buildDir, 'target'),
    },
    binDir,
    runner,
  );

  assert.equal(cargoCalls.length, 1);
  assert.equal(cargoCalls[0][0], 'cargo');
  const args = cargoCalls[0][1];
  const testFlags = [];
  for (let i = 0; i < args.length - 1; i++) {
    if (args[i] === '--test') testFlags.push(args[i + 1]);
  }
  assert.deepEqual(testFlags, ['projection_catch_up_throughput']);
  assert.equal(existsSync(join(binDir, 'projection_catch_up_throughput')), true);
  assert.equal(existsSync(join(binDir, 'projection_instances')), false);

  const makeProjRecords = recordBenchmark => {
    const out = BENCHMARKS.projection_instances.scenarios.map(s => ({
      format: 1,
      benchmark: recordBenchmark,
      benchmark_version: 1,
      kind: 'scenario',
      scenario: s,
      round: 1,
      unit: 'event',
      operations: 5000,
      expected_operations: 5000,
      elapsed_us: 50000,
      samples_us: [50000],
    }));
    out.push({
      format: 1,
      benchmark: recordBenchmark,
      benchmark_version: 1,
      kind: 'complete',
      scenarios: out.length,
    });
    return out;
  };

  assert.deepEqual(
    validateRun(makeProjRecords('projection_catch_up_throughput'), {
      benchmark: 'projection_instances',
      recordBenchmark: compareMod.BINARY.projection_instances,
      scenarios: BENCHMARKS.projection_instances.scenarios,
      rounds: 1,
    }),
    [],
  );
  const wrongProj = validateRun(makeProjRecords('command_throughput'), {
    benchmark: 'projection_instances',
    recordBenchmark: compareMod.BINARY.projection_instances,
    scenarios: BENCHMARKS.projection_instances.scenarios,
    rounds: 1,
  });
  assert.ok(wrongProj.length > 0);
  assert.ok(wrongProj.every(msg => msg.startsWith('projection_instances:')), JSON.stringify(wrongProj));
  assert.ok(wrongProj.some(msg => /command_throughput/.test(msg)), JSON.stringify(wrongProj));

  const dir = fakeBinaries(t);
  const projBin = join(dir, 'bin', 'baseline', 'projection_catch_up_throughput');
  const unsetRecord = join(dir, 'projection-unset.jsonl');
  const unsetEnv = { ...process.env, SKILJ_BENCH_RECORD: unsetRecord, SKILJ_BENCH_ROUNDS: '1' };
  delete unsetEnv.SKILJ_BENCH_SCENARIOS;
  const unsetRes = spawnSync(projBin, [], { encoding: 'utf8', env: unsetEnv });
  assert.equal(unsetRes.status, 0, unsetRes.stderr);
  const unsetRecords = parseRecords(readFileSync(unsetRecord, 'utf8'));
  assert.deepEqual(
    unsetRecords.filter(r => r.kind === 'scenario').map(r => r.scenario),
    ['total', 'per-account', 'both', 'partitioned', 'partitioned-2i', 'partitioned-4i'],
  );

  const badScenarios = spawnSync(projBin, [], {
    encoding: 'utf8',
    env: {
      ...process.env,
      SKILJ_BENCH_RECORD: join(dir, 'projection-bad.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SCENARIOS: 'bogus',
    },
  });
  assert.notEqual(badScenarios.status, 0, 'invalid SKILJ_BENCH_SCENARIOS must fail');

  const instOnly = compareRun(dir, ['--trials', '1', '--rounds', '1', '--benchmarks', 'projection_instances']);
  assert.equal(instOnly.status, 0, instOnly.stderr);
  assert.equal(instOnly.summary.status, 'ok');
  assert.deepEqual(instOnly.summary.benchmarks.map(b => b.benchmark), ['projection_instances']);
  assert.deepEqual(
    instOnly.summary.benchmarks[0].scenarios.map(s => s.scenario),
    ['partitioned', 'partitioned-2i', 'partitioned-4i'],
  );

  const bothRun = compareRun(dir, [
    '--trials', '1', '--rounds', '1',
    '--benchmarks', 'projection_catch_up_throughput,projection_instances',
  ]);
  assert.equal(bothRun.status, 0, bothRun.stderr);
  assert.equal(bothRun.summary.status, 'ok');
  assert.deepEqual(
    bothRun.summary.benchmarks.map(b => b.benchmark),
    ['projection_catch_up_throughput', 'projection_instances'],
  );

  for (const side of ['baseline', 'candidate']) {
    const baseRaw = parseLines(readFileSync(join(bothRun.out, 'raw', `${side}-projection_catch_up_throughput-t1.jsonl`), 'utf8'));
    const baseScenarios = baseRaw.filter(r => r.kind === 'scenario');
    assert.deepEqual(baseScenarios.map(r => r.scenario), ['total', 'per-account', 'both', 'partitioned']);
    for (const r of baseScenarios) {
      assert.deepEqual(Object.keys(r.settings).sort(), ['accounts', 'events', 'projections', 'ticks']);
      assert.equal('instances' in r.settings, false, `${r.scenario} must omit settings.instances`);
    }

    const instRaw = parseLines(readFileSync(join(bothRun.out, 'raw', `${side}-projection_instances-t1.jsonl`), 'utf8'));
    const instScenarios = instRaw.filter(r => r.kind === 'scenario');
    assert.deepEqual(instScenarios.map(r => r.scenario), ['partitioned', 'partitioned-2i', 'partitioned-4i']);
    for (const r of instScenarios) {
      if (r.scenario === 'partitioned') {
        assert.deepEqual(Object.keys(r.settings).sort(), ['accounts', 'events', 'projections', 'ticks']);
        assert.equal('instances' in r.settings, false);
      } else {
        assert.equal(r.settings.instances, r.scenario === 'partitioned-2i' ? 2 : 4);
      }
    }
  }
});

test('opt-in part 4 matrix: peer_notify_bench and projection_instances run individually and combined in commits and servers modes', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.equal(compareMod.BINARY.peer_notify_bench, 'peer_notify_bench');

  assert.equal(BENCHMARKS.peer_notify_bench?.package, 'skilj');
  assert.equal(BENCHMARKS.peer_notify_bench?.test, 'peer_notify_bench');
  assert.deepEqual(BENCHMARKS.peer_notify_bench?.env, {});
  assert.deepEqual(BENCHMARKS.peer_notify_bench?.scenarios, ['peer-0sub', 'peer-1sub', 'peer-4sub']);
  assert.notEqual(BENCHMARKS.peer_notify_bench?.postgres, false);

  assert.deepEqual(DEFAULT_BENCHMARKS.commits, EXPECTED_COMMITS_DEFAULTS);
  assert.deepEqual(DEFAULT_BENCHMARKS.servers,
    ['command_throughput', 'inbound_throughput', 'projection_catch_up_throughput', 'tag_read_bench']);

  const dir = fakeBinaries(t);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'peer_notify_bench')), true);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'projection_catch_up_throughput')), true);
  assert.equal(existsSync(join(dir, 'bin', 'baseline', 'projection_instances')), false);

  const peerAlone = compareRun(dir, ['--trials', '1', '--rounds', '1', '--benchmarks', 'peer_notify_bench']);
  assert.equal(peerAlone.status, 0, peerAlone.stderr);
  assert.equal(peerAlone.summary.status, 'ok');
  assert.deepEqual(peerAlone.summary.benchmarks.map(b => b.benchmark), ['peer_notify_bench']);
  assert.deepEqual(
    peerAlone.summary.benchmarks[0].scenarios.map(s => s.scenario),
    ['peer-0sub', 'peer-1sub', 'peer-4sub'],
  );

  const pairRun = compareRun(dir, ['--trials', '1', '--rounds', '1', '--benchmarks', 'projection_instances,peer_notify_bench']);
  assert.equal(pairRun.status, 0, pairRun.stderr);
  assert.equal(pairRun.summary.status, 'ok');
  assert.deepEqual(
    pairRun.summary.benchmarks.map(b => b.benchmark),
    ['projection_instances', 'peer_notify_bench'],
  );

  const trio = ['projection_catch_up_throughput', 'projection_instances', 'peer_notify_bench'];
  const trioRun = compareRun(dir, ['--trials', '3', '--rounds', '1', '--benchmarks', trio.join(',')]);
  assert.equal(trioRun.status, 0, trioRun.stderr);
  assert.equal(trioRun.summary.status, 'ok');
  assert.deepEqual(trioRun.summary.benchmarks.map(b => b.benchmark), trio);
  for (const bench of trio) {
    const benchSummary = trioRun.summary.benchmarks.find(b => b.benchmark === bench);
    assert.deepEqual(benchSummary.scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);
    for (const s of benchSummary.scenarios) {
      assert.equal(s.baseline.trials.length, 3);
      assert.equal(s.candidate.trials.length, 3);
    }
  }

  const twoPeersRun = compareRun(dir, [
    '--trials', '1', '--rounds', '1',
    '--benchmarks', 'peer_notify_bench',
    '--candidate-env', 'SKILJ_BENCH_PEERS=2',
  ]);
  assert.equal(twoPeersRun.status, 0, twoPeersRun.stderr);
  assert.equal(twoPeersRun.summary.status, 'ok');
  const candRecords = parseLines(readFileSync(join(twoPeersRun.out, 'raw', 'candidate-peer_notify_bench-t1.jsonl'), 'utf8'));
  assert.deepEqual(
    validateRun(candRecords, {
      benchmark: 'peer_notify_bench',
      recordBenchmark: compareMod.BINARY.peer_notify_bench,
      scenarios: ['peer-0sub', 'peer-1sub', 'peer-4sub'],
      rounds: 1,
    }),
    [],
  );
  for (const [idx, expectedSubs] of [0, 1, 4].entries()) {
    const r = candRecords.filter(rec => rec.kind === 'scenario')[idx];
    assert.equal(r.scenario, `peer-${expectedSubs}sub`);
    assert.equal(r.settings.peers, 2);
    assert.equal(r.settings.verified_peer_listeners, 2);
    assert.equal(r.settings.subscribers_per_peer, expectedSubs);
    assert.equal(r.settings.total_subscribers, 2 * expectedSubs);
  }

  const serverRes = serverRun(dir, [
    '--trials', '1', '--rounds', '1',
    '--benchmarks', 'projection_instances,peer_notify_bench',
  ], { ...URLS, SKILJ_BENCH_SERVER_STATS: '1' });
  assert.equal(serverRes.status, 0, serverRes.stderr);
  assert.equal(serverRes.summary.status, 'ok');
  assert.ok(Array.isArray(serverRes.summary.server_stats) && serverRes.summary.server_stats.length > 0,
    'serverRun must record non-null server_stats');
  for (const s of ['partitioned', 'partitioned-2i', 'partitioned-4i']) {
    const row = serverRes.summary.server_stats.find(r => r.benchmark === 'projection_instances' && r.scenario === s);
    assert.ok(row, `server_stats missing projection_instances ${s}`);
    assert.equal(row.baseline.per_event_reason, 'no events appended');
  }
  for (const s of ['peer-0sub', 'peer-1sub', 'peer-4sub']) {
    const row = serverRes.summary.server_stats.find(r => r.benchmark === 'peer_notify_bench' && r.scenario === s);
    assert.ok(row, `server_stats missing peer_notify_bench ${s}`);
    assert.equal(row.baseline.per_event_reason, null);
    assert.ok(row.baseline.wal_bytes_per_event?.median > 0);
  }
  assert.match(serverRes.markdown, /### Server statistics/);
});

test('part 4 documentation covers scenarios, knobs, and opt-in presets', () => {
  const repoRoot = resolve(HERE, '..', '..');
  const arch = readFileSync(join(repoRoot, 'docs/architecture.md'), 'utf8');
  const archIndex = readFileSync(join(repoRoot, 'docs/architecture-index.md'), 'utf8');
  const perf = readFileSync(join(repoRoot, 'docs/performance.md'), 'utf8');

  const sec286Idx = arch.search(/^## 286\./m);
  assert.ok(sec286Idx >= 0, 'docs/architecture.md must have a ## 286. section');
  const sec286 = arch.slice(sec286Idx).split(/\n## /)[0];
  for (const token of [
    'partitioned-2i',
    'partitioned-4i',
    'SKILJ_BENCH_SCENARIOS',
    'SKILJ_BENCH_EVENTS',
    'SKILJ_BENCH_REQUIRE_DURABLE',
    'peer_notify_bench',
    'peer-0sub',
    'peer-1sub',
    'peer-4sub',
    'SKILJ_BENCH_PEERS',
    'SKILJ_BENCH_SUBSCRIBERS',
    'SKILJ_BENCH_COMMANDS',
    'projection_instances',
  ]) {
    assert.ok(sec286.includes(token), `docs/architecture.md §286 missing ${token}`);
  }
  assert.match(archIndex, /\[§286\]\(architecture\.md#[a-z0-9-]+\)/,
    'docs/architecture-index.md must link §286');

  const perfLines = perf.split('\n');
  const projRow = perfLines.find(l => l.startsWith('| `projection_catch_up_throughput` |'));
  assert.ok(projRow, 'docs/performance.md missing projection_catch_up_throughput table row');
  for (const token of [
    'SKILJ_BENCH_SCENARIOS=total,per-account,both,partitioned',
    'SKILJ_BENCH_EVENTS',
    'SKILJ_BENCH_REQUIRE_DURABLE=1',
  ]) {
    assert.ok(projRow.includes(token), `projection_catch_up_throughput row missing ${token}`);
  }

  const projInstRow = perfLines.find(l => l.startsWith('| `projection_instances` |'));
  assert.ok(projInstRow, 'docs/performance.md missing opt-in projection_instances row');
  for (const token of ['partitioned', 'partitioned-2i', 'partitioned-4i', 'SKILJ_BENCH_SCENARIOS']) {
    assert.ok(projInstRow.includes(token), `projection_instances row missing ${token}`);
  }

  const peerRow = perfLines.find(l => l.startsWith('| `peer_notify_bench` |'));
  assert.ok(peerRow, 'docs/performance.md missing opt-in peer_notify_bench row');
  for (const token of [
    'peer-0sub',
    'peer-1sub',
    'peer-4sub',
    'SKILJ_BENCH_PEERS',
    'SKILJ_BENCH_SUBSCRIBERS',
    'SKILJ_BENCH_COMMANDS',
  ]) {
    assert.ok(peerRow.includes(token), `peer_notify_bench row missing ${token}`);
  }
});

// Issue #277 part 5: graphql_bench, agent_bench (--features mcp), and buildBinaries feature forwarding.

test('opt-in part 5 presets and features: registers graphql_bench and agent_bench, pins DEFAULT_BENCHMARKS, and forwards deduplicated --features in buildBinaries', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.equal(compareMod.BINARY.graphql_bench, 'graphql_bench');
  assert.equal(compareMod.BINARY.agent_bench, 'agent_bench');

  assert.equal(BENCHMARKS.graphql_bench?.package, 'skilj');
  assert.equal(BENCHMARKS.graphql_bench?.test, 'graphql_bench');
  assert.deepEqual(BENCHMARKS.graphql_bench?.env, {});
  assert.equal(BENCHMARKS.graphql_bench?.features, undefined);
  assert.deepEqual(BENCHMARKS.graphql_bench?.scenarios, [
    'submit-command/1c', 'submit-command/8c',
    'projection/1c', 'projection/8c',
    'entities/1c', 'entities/8c',
  ]);
  assert.notEqual(BENCHMARKS.graphql_bench?.postgres, false);

  assert.equal(BENCHMARKS.agent_bench?.package, 'skilj');
  assert.equal(BENCHMARKS.agent_bench?.test, 'agent_bench');
  assert.deepEqual(BENCHMARKS.agent_bench?.features, ['mcp']);
  assert.deepEqual(BENCHMARKS.agent_bench?.env, {});
  assert.deepEqual(BENCHMARKS.agent_bench?.scenarios, [
    'tools-list/1c', 'tools-list/8c',
    'tools-call/1c', 'tools-call/8c',
  ]);
  assert.notEqual(BENCHMARKS.agent_bench?.postgres, false);

  assert.deepEqual(DEFAULT_BENCHMARKS.commits, EXPECTED_COMMITS_DEFAULTS);
  assert.deepEqual(DEFAULT_BENCHMARKS.servers,
    ['command_throughput', 'inbound_throughput', 'projection_catch_up_throughput', 'tag_read_bench']);

  assert.equal(typeof compareMod.buildBinaries, 'function', 'buildBinaries must be exported');
  const buildDir = mkdtempSync(join(tmpdir(), 'skilj-bench-build-part5-'));
  t.after(() => rmSync(buildDir, { recursive: true, force: true }));
  const builtGraphql = join(buildDir, 'built-graphql_bench');
  const builtAgent = join(buildDir, 'built-agent_bench');
  writeFileSync(builtGraphql, '#!/bin/sh\nexit 0\n');
  writeFileSync(builtAgent, '#!/bin/sh\nexit 0\n');

  const runBuild = (benchmarks, binSubdir) => {
    const binDir = join(buildDir, binSubdir);
    const cargoCalls = [];
    const runner = (command, args) => {
      cargoCalls.push([command, args]);
      return [
        JSON.stringify({ reason: 'compiler-artifact', target: { name: 'graphql_bench' }, executable: builtGraphql }),
        JSON.stringify({ reason: 'compiler-artifact', target: { name: 'agent_bench' }, executable: builtAgent }),
      ].join('\n') + '\n';
    };
    compareMod.buildBinaries(
      buildDir,
      `test-${binSubdir}`,
      { benchmarks, targetDir: join(buildDir, 'target') },
      binDir,
      runner,
    );
    return { binDir, cargoCalls };
  };

  // graphql_bench alone must NOT pass --features.
  const gqlOnly = runBuild(['graphql_bench'], 'bin-gql-only');
  assert.equal(gqlOnly.cargoCalls.length, 1);
  assert.equal(gqlOnly.cargoCalls[0][0], 'cargo');
  assert.equal(gqlOnly.cargoCalls[0][1].includes('--features'), false,
    `graphql_bench alone must not pass --features: ${gqlOnly.cargoCalls[0][1].join(' ')}`);
  assert.equal(existsSync(join(gqlOnly.binDir, 'graphql_bench')), true);

  // agent_bench alone passes --features mcp.
  const agentOnly = runBuild(['agent_bench'], 'bin-agent-only');
  assert.equal(agentOnly.cargoCalls.length, 1);
  const agentArgs = agentOnly.cargoCalls[0][1];
  const agentFeatIdx = agentArgs.indexOf('--features');
  assert.ok(agentFeatIdx >= 0, `agent_bench must pass --features: ${agentArgs.join(' ')}`);
  assert.equal(agentArgs[agentFeatIdx + 1], 'mcp');
  assert.equal(existsSync(join(agentOnly.binDir, 'agent_bench')), true);

  // Combined graphql_bench + agent_bench passes a single cargo invocation with --features mcp and both --test flags.
  const combined = runBuild(['graphql_bench', 'agent_bench'], 'bin-combined');
  assert.equal(combined.cargoCalls.length, 1);
  const combinedArgs = combined.cargoCalls[0][1];
  const featureFlags = [];
  const testFlags = [];
  for (let i = 0; i < combinedArgs.length - 1; i++) {
    if (combinedArgs[i] === '--features') featureFlags.push(combinedArgs[i + 1]);
    if (combinedArgs[i] === '--test') testFlags.push(combinedArgs[i + 1]);
  }
  assert.deepEqual(featureFlags, ['mcp']);
  assert.deepEqual(testFlags, ['graphql_bench', 'agent_bench']);
  assert.ok(combinedArgs.indexOf('--features') < combinedArgs.indexOf('--test'),
    '--features must precede --test');
  assert.equal(existsSync(join(combined.binDir, 'graphql_bench')), true);
  assert.equal(existsSync(join(combined.binDir, 'agent_bench')), true);

  // Duplicate feature entries across two benchmarks of the same package deduplicate to --features mcp.
  BENCHMARKS.__test_mcp_dup = {
    package: 'skilj',
    test: 'agent_bench',
    features: ['mcp'],
    env: {},
    scenarios: BENCHMARKS.agent_bench.scenarios,
  };
  compareMod.BINARY.__test_mcp_dup = 'agent_bench';
  try {
    const dupBuild = runBuild(['graphql_bench', 'agent_bench', '__test_mcp_dup'], 'bin-dedup');
    assert.equal(dupBuild.cargoCalls.length, 1);
    const dupArgs = dupBuild.cargoCalls[0][1];
    const dupFeatures = [];
    for (let i = 0; i < dupArgs.length - 1; i++) {
      if (dupArgs[i] === '--features') dupFeatures.push(dupArgs[i + 1]);
    }
    assert.deepEqual(dupFeatures, ['mcp']);
  } finally {
    delete BENCHMARKS.__test_mcp_dup;
    delete compareMod.BINARY.__test_mcp_dup;
  }
});

test('opt-in part 5 matrix: graphql_bench and agent_bench fake-binary filters, refusals, commits and servers with ServerStats', t => {
  assert.ok(compareMod.BINARY, 'BINARY must be exported');
  assert.ok(BENCHMARKS.graphql_bench, 'BENCHMARKS.graphql_bench must exist');
  assert.ok(BENCHMARKS.agent_bench, 'BENCHMARKS.agent_bench must exist');

  const dir = fakeBinaries(t);
  const gqlBin = join(dir, 'bin', 'baseline', 'graphql_bench');
  const agentBin = join(dir, 'bin', 'baseline', 'agent_bench');
  assert.equal(existsSync(gqlBin), true);
  assert.equal(existsSync(agentBin), true);

  // Unset SKILJ_BENCH_KINDS on graphql_bench emits all 6 scenarios with exact settings.
  const gqlAllRecord = join(dir, 'gql-all.jsonl');
  const gqlAllEnv = { ...process.env, SKILJ_BENCH_RECORD: gqlAllRecord, SKILJ_BENCH_ROUNDS: '1' };
  delete gqlAllEnv.SKILJ_BENCH_KINDS;
  delete gqlAllEnv.SKILJ_BENCH_REQUESTS;
  delete gqlAllEnv.SKILJ_BENCH_ENTITIES_BATCH;
  const gqlAllRes = spawnSync(gqlBin, [], { encoding: 'utf8', env: gqlAllEnv });
  assert.equal(gqlAllRes.status, 0, gqlAllRes.stderr);
  const gqlAllRecords = parseRecords(readFileSync(gqlAllRecord, 'utf8'));
  assert.deepEqual(
    validateRun(gqlAllRecords, {
      benchmark: 'graphql_bench',
      recordBenchmark: 'graphql_bench',
      scenarios: BENCHMARKS.graphql_bench.scenarios,
      rounds: 1,
    }),
    [],
  );
  for (const r of gqlAllRecords.filter(rec => rec.kind === 'scenario')) {
    assert.equal(r.benchmark_version, 1);
    assert.equal(r.unit, 'request');
    assert.equal(r.operations, 400);
    assert.equal(r.settings.contexts, 4);
    assert.equal(r.settings.command_types, 32);
    assert.equal(r.settings.requests, 400);
    if (r.scenario.startsWith('entities/')) {
      assert.equal(r.settings.entities_batch, 8);
    } else {
      assert.equal('entities_batch' in r.settings, false);
    }
  }

  // Filtered graphql_bench run.
  const gqlEntRecord = join(dir, 'gql-entities.jsonl');
  const gqlEntRes = spawnSync(gqlBin, [], {
    encoding: 'utf8',
    env: {
      ...process.env,
      SKILJ_BENCH_RECORD: gqlEntRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_KINDS: 'entities',
      SKILJ_BENCH_REQUESTS: '16',
      SKILJ_BENCH_ENTITIES_BATCH: '4',
    },
  });
  assert.equal(gqlEntRes.status, 0, gqlEntRes.stderr);
  const gqlEntRecords = parseRecords(readFileSync(gqlEntRecord, 'utf8'));
  assert.deepEqual(
    gqlEntRecords.filter(r => r.kind === 'scenario').map(r => r.scenario),
    ['entities/1c', 'entities/8c'],
  );
  for (const r of gqlEntRecords.filter(rec => rec.kind === 'scenario')) {
    assert.equal(r.operations, 16);
    assert.equal(r.settings.entities_batch, 4);
  }

  // Invalid env refusals for graphql_bench.
  for (const badEnv of [
    { SKILJ_BENCH_KINDS: '' },
    { SKILJ_BENCH_KINDS: 'bogus' },
    { SKILJ_BENCH_KINDS: 'projection,projection' },
    { SKILJ_BENCH_REQUESTS: '0' },
    { SKILJ_BENCH_REQUESTS: '17' },
    { SKILJ_BENCH_ENTITIES_BATCH: '0' },
  ]) {
    const res = spawnSync(gqlBin, [], {
      encoding: 'utf8',
      env: { ...process.env, SKILJ_BENCH_RECORD: join(dir, 'gql-bad.jsonl'), SKILJ_BENCH_ROUNDS: '1', ...badEnv },
    });
    assert.notEqual(res.status, 0, `graphql_bench must refuse ${JSON.stringify(badEnv)}`);
  }

  // Unset SKILJ_BENCH_KINDS on agent_bench emits all 4 scenarios with exact settings.
  const agentAllRecord = join(dir, 'agent-all.jsonl');
  const agentAllEnv = { ...process.env, SKILJ_BENCH_RECORD: agentAllRecord, SKILJ_BENCH_ROUNDS: '1' };
  delete agentAllEnv.SKILJ_BENCH_KINDS;
  delete agentAllEnv.SKILJ_BENCH_REQUESTS;
  const agentAllRes = spawnSync(agentBin, [], { encoding: 'utf8', env: agentAllEnv });
  assert.equal(agentAllRes.status, 0, agentAllRes.stderr);
  const agentAllRecords = parseRecords(readFileSync(agentAllRecord, 'utf8'));
  assert.deepEqual(
    validateRun(agentAllRecords, {
      benchmark: 'agent_bench',
      recordBenchmark: 'agent_bench',
      scenarios: BENCHMARKS.agent_bench.scenarios,
      rounds: 1,
    }),
    [],
  );
  for (const r of agentAllRecords.filter(rec => rec.kind === 'scenario')) {
    assert.equal(r.benchmark_version, 1);
    assert.equal(r.unit, 'request');
    assert.equal(r.operations, 400);
    assert.equal(r.settings.contexts, 4);
    assert.equal(r.settings.tools, 32);
    assert.equal(r.settings.requests, 400);
  }

  // Invalid env refusals for agent_bench.
  for (const badEnv of [
    { SKILJ_BENCH_KINDS: '' },
    { SKILJ_BENCH_KINDS: 'bogus' },
    { SKILJ_BENCH_KINDS: 'tools-list,tools-list' },
    { SKILJ_BENCH_REQUESTS: '0' },
    { SKILJ_BENCH_REQUESTS: '17' },
  ]) {
    const res = spawnSync(agentBin, [], {
      encoding: 'utf8',
      env: { ...process.env, SKILJ_BENCH_RECORD: join(dir, 'agent-bad.jsonl'), SKILJ_BENCH_ROUNDS: '1', ...badEnv },
    });
    assert.notEqual(res.status, 0, `agent_bench must refuse ${JSON.stringify(badEnv)}`);
  }

  // Individual commits runs.
  for (const bench of ['graphql_bench', 'agent_bench']) {
    const single = compareRun(dir, ['--trials', '1', '--rounds', '1', '--benchmarks', bench]);
    assert.equal(single.status, 0, single.stderr);
    assert.equal(single.summary.status, 'ok');
    assert.deepEqual(single.summary.benchmarks.map(b => b.benchmark), [bench]);
    assert.deepEqual(single.summary.benchmarks[0].scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);
  }

  // Combined commits run across 3 trials.
  const combined = compareRun(dir, ['--trials', '3', '--rounds', '1', '--benchmarks', 'graphql_bench,agent_bench']);
  assert.equal(combined.status, 0, combined.stderr);
  assert.equal(combined.summary.status, 'ok');
  assert.deepEqual(combined.summary.benchmarks.map(b => b.benchmark), ['graphql_bench', 'agent_bench']);
  for (const bench of ['graphql_bench', 'agent_bench']) {
    const summaryBench = combined.summary.benchmarks.find(b => b.benchmark === bench);
    assert.deepEqual(summaryBench.scenarios.map(s => s.scenario), BENCHMARKS[bench].scenarios);
    for (const s of summaryBench.scenarios) {
      assert.equal(s.baseline.trials.length, 3);
      assert.equal(s.candidate.trials.length, 3);
    }
  }

  // Servers mode with SKILJ_BENCH_SERVER_STATS=1 checks write vs read-only ServerStats rows.
  const serverRes = serverRun(dir, [
    '--trials', '1', '--rounds', '1',
    '--benchmarks', 'graphql_bench,agent_bench',
  ], { ...URLS, SKILJ_BENCH_SERVER_STATS: '1' });
  assert.equal(serverRes.status, 0, serverRes.stderr);
  assert.equal(serverRes.summary.status, 'ok');
  assert.ok(Array.isArray(serverRes.summary.server_stats) && serverRes.summary.server_stats.length > 0,
    'serverRun must record non-null server_stats');
  for (const s of ['submit-command/1c', 'submit-command/8c']) {
    const row = serverRes.summary.server_stats.find(r => r.benchmark === 'graphql_bench' && r.scenario === s);
    assert.ok(row, `server_stats missing graphql_bench ${s}`);
    assert.equal(row.baseline.per_event_reason, null);
    assert.ok(row.baseline.wal_bytes_per_event?.median > 0);
  }
  for (const s of ['projection/1c', 'projection/8c', 'entities/1c', 'entities/8c']) {
    const row = serverRes.summary.server_stats.find(r => r.benchmark === 'graphql_bench' && r.scenario === s);
    assert.ok(row, `server_stats missing graphql_bench ${s}`);
    assert.equal(row.baseline.per_event_reason, 'no events appended');
    assert.equal(row.baseline.wal_bytes_per_event, null);
  }
  for (const s of ['tools-call/1c', 'tools-call/8c']) {
    const row = serverRes.summary.server_stats.find(r => r.benchmark === 'agent_bench' && r.scenario === s);
    assert.ok(row, `server_stats missing agent_bench ${s}`);
    assert.equal(row.baseline.per_event_reason, null);
    assert.ok(row.baseline.wal_bytes_per_event?.median > 0);
  }
  for (const s of ['tools-list/1c', 'tools-list/8c']) {
    const row = serverRes.summary.server_stats.find(r => r.benchmark === 'agent_bench' && r.scenario === s);
    assert.ok(row, `server_stats missing agent_bench ${s}`);
    assert.equal(row.baseline.per_event_reason, 'no events appended');
    assert.equal(row.baseline.wal_bytes_per_event, null);
  }
  assert.match(serverRes.markdown, /### Server statistics/);
});

test('part 5 documentation covers scenarios, knobs, --features mcp, and opt-in presets', () => {
  const repoRoot = resolve(HERE, '..', '..');
  const arch = readFileSync(join(repoRoot, 'docs/architecture.md'), 'utf8');
  const archIndex = readFileSync(join(repoRoot, 'docs/architecture-index.md'), 'utf8');
  const perf = readFileSync(join(repoRoot, 'docs/performance.md'), 'utf8');

  const sec287Idx = arch.search(/^## 287\./m);
  assert.ok(sec287Idx >= 0, 'docs/architecture.md must have a ## 287. section');
  const sec287 = arch.slice(sec287Idx).split(/\n## /)[0];
  for (const token of [
    'graphql_bench',
    'submit-command/1c',
    'submit-command/8c',
    'projection/1c',
    'projection/8c',
    'entities/1c',
    'entities/8c',
    'SKILJ_BENCH_KINDS',
    'SKILJ_BENCH_REQUESTS',
    'SKILJ_BENCH_ENTITIES_BATCH',
    'SKILJ_BENCH_REQUIRE_DURABLE',
    'agent_bench',
    'tools-list/1c',
    'tools-list/8c',
    'tools-call/1c',
    'tools-call/8c',
    '--features mcp',
    "features: ['mcp']",
  ]) {
    assert.ok(sec287.includes(token), `docs/architecture.md §287 missing ${token}`);
  }
  assert.match(archIndex, /\[§287\]\(architecture\.md#[a-z0-9-]+\)/,
    'docs/architecture-index.md must link §287');

  const perfLines = perf.split('\n');
  const gqlRow = perfLines.find(l => l.startsWith('| `graphql_bench` |'));
  assert.ok(gqlRow, 'docs/performance.md missing opt-in graphql_bench row');
  for (const token of [
    'submit-command/1c',
    'submit-command/8c',
    'projection/1c',
    'projection/8c',
    'entities/1c',
    'entities/8c',
    'SKILJ_BENCH_KINDS',
    'SKILJ_BENCH_REQUESTS',
    'SKILJ_BENCH_ENTITIES_BATCH',
    'SKILJ_BENCH_REQUIRE_DURABLE',
  ]) {
    assert.ok(gqlRow.includes(token), `graphql_bench row missing ${token}`);
  }

  const agentRow = perfLines.find(l => l.startsWith('| `agent_bench` |'));
  assert.ok(agentRow, 'docs/performance.md missing opt-in agent_bench row');
  for (const token of [
    'tools-list/1c',
    'tools-list/8c',
    'tools-call/1c',
    'tools-call/8c',
    'SKILJ_BENCH_KINDS',
    'SKILJ_BENCH_REQUESTS',
    'SKILJ_BENCH_REQUIRE_DURABLE',
  ]) {
    assert.ok(agentRow.includes(token), `agent_bench row missing ${token}`);
  }
  assert.ok(/--features mcp|features: \['mcp'\]/.test(agentRow),
    'agent_bench row missing --features mcp / features: [\'mcp\']');
});

// Issue #277 part 6: weekly DEFAULT_BENCHMARKS.commits promotion, benchmarks.yml floor, and documentation.

test('part 6 weekly defaults', t => {
  assert.deepEqual(DEFAULT_BENCHMARKS.commits, EXPECTED_COMMITS_DEFAULTS);
  assert.deepEqual(DEFAULT_BENCHMARKS.servers, [
    'command_throughput',
    'inbound_throughput',
    'projection_catch_up_throughput',
    'tag_read_bench',
  ]);

  const optInPresets = [
    'command_batch',
    'command_instances',
    'command_multi',
    'peer_notify_bench',
    'tag_read_bench',
    'blob_storage_bench',
    'temporal_ack_bench',
    'kafka_commit_bench',
  ];
  for (const name of optInPresets) {
    assert.ok(BENCHMARKS[name], `BENCHMARKS.${name} must exist`);
    assert.equal(DEFAULT_BENCHMARKS.commits.includes(name), false, `${name} must remain opt-in`);
  }

  const commitsArgs = parseArgs(['--baseline', 'a', '--candidate', 'b'], {});
  assert.deepEqual(commitsArgs.benchmarks, EXPECTED_COMMITS_DEFAULTS);
  const serversArgs = parseArgs(['--baseline-image', 'a', '--candidate-image', 'b'], {});
  assert.deepEqual(serversArgs.benchmarks, DEFAULT_BENCHMARKS.servers);

  // Verify buildBinaries across all 9 default commits benchmarks deduplicates to 2 cargo invocations.
  const buildDir = mkdtempSync(join(tmpdir(), 'skilj-bench-build-part6-'));
  t.after(() => rmSync(buildDir, { recursive: true, force: true }));
  const uniqueBinaries = [...new Set(EXPECTED_COMMITS_DEFAULTS.map(b => compareMod.BINARY[b]))];
  const builtExes = Object.fromEntries(uniqueBinaries.map(name => {
    const exe = join(buildDir, `built-${name}`);
    writeFileSync(exe, '#!/bin/sh\nexit 0\n');
    return [name, exe];
  }));
  const binDir = join(buildDir, 'bin');
  const cargoCalls = [];
  const runner = (command, args) => {
    cargoCalls.push([command, args]);
    return uniqueBinaries
      .map(name => JSON.stringify({ reason: 'compiler-artifact', target: { name }, executable: builtExes[name] }))
      .join('\n') + '\n';
  };
  compareMod.buildBinaries(
    buildDir,
    'test-part6-defaults',
    { benchmarks: DEFAULT_BENCHMARKS.commits, targetDir: join(buildDir, 'target') },
    binDir,
    runner,
  );
  assert.equal(cargoCalls.length, 2, `expected 2 cargo calls, got ${cargoCalls.length}`);
  for (const [cmd] of cargoCalls) assert.equal(cmd, 'cargo');
  const parseCargoCall = args => {
    const pkg = args[args.indexOf('-p') + 1];
    const features = [];
    const tests = [];
    for (let i = 0; i < args.length - 1; i++) {
      if (args[i] === '--features') features.push(args[i + 1]);
      if (args[i] === '--test') tests.push(args[i + 1]);
    }
    return { pkg, features, tests, featIdx: args.indexOf('--features'), testIdx: args.indexOf('--test') };
  };
  const skiljCall = cargoCalls.map(([, args]) => parseCargoCall(args)).find(c => c.pkg === 'skilj');
  const coreCall = cargoCalls.map(([, args]) => parseCargoCall(args)).find(c => c.pkg === 'skilj-core');
  assert.ok(skiljCall, 'missing cargo invocation for -p skilj');
  assert.ok(coreCall, 'missing cargo invocation for -p skilj-core');
  assert.deepEqual(skiljCall.features, ['mcp']);
  assert.ok(skiljCall.featIdx >= 0 && skiljCall.featIdx < skiljCall.testIdx,
    '--features mcp must precede --test');
  assert.deepEqual(skiljCall.tests, [
    'command_throughput',
    'inbound_throughput',
    'graphql_bench',
    'agent_bench',
  ]);
  assert.deepEqual(coreCall.features, []);
  assert.deepEqual(coreCall.tests, [
    'projection_catch_up_throughput',
    'cross_context_route_bench',
  ]);
  for (const name of uniqueBinaries) {
    assert.equal(existsSync(join(binDir, name)), true, `missing copied binary ${name}`);
  }

  // Full 3-trial default compareRun (omitting --benchmarks).
  const dir = fakeBinaries(t);
  const defaultRun = compareRun(dir, ['--trials', '3', '--rounds', '1']);
  assert.equal(defaultRun.status, 0, defaultRun.stderr);
  assert.equal(defaultRun.summary.status, 'ok');
  assert.deepEqual(defaultRun.summary.benchmarks.map(b => b.benchmark), EXPECTED_COMMITS_DEFAULTS);
  for (const b of defaultRun.summary.benchmarks) {
    assert.ok(b.scenarios.length > 0, `${b.benchmark} missing scenarios`);
    for (const s of b.scenarios) {
      assert.equal(s.baseline.trials.length, 3, `${b.benchmark} ${s.scenario} baseline trials`);
      assert.equal(s.candidate.trials.length, 3, `${b.benchmark} ${s.scenario} candidate trials`);
    }
  }
});

test('part 6 benchmarks.yml baseline floor', t => {
  const repoRoot = resolve(HERE, '..', '..');
  const wf = readFileSync(join(repoRoot, '.github/workflows/benchmarks.yml'), 'utf8');
  const compareJob = wf.split(/\n  compare-servers:/)[0];
  assert.match(compareJob, /fetch-depth:\s*0\b/, 'compare job must use fetch-depth: 0');
  const lines = wf.split('\n');
  const stepIdx = lines.findIndex(l => /^\s*-\s*name:\s*Resolve commits\s*$/.test(l));
  assert.ok(stepIdx >= 0, 'benchmarks.yml missing Resolve commits step');
  const runIdx = lines.findIndex((l, i) => i > stepIdx && /^\s*run:\s*\|\s*$/.test(l));
  assert.ok(runIdx > stepIdx, 'Resolve commits missing run: | block');
  const runIndent = lines[runIdx].match(/^(\s*)/)[1].length;
  const scriptLines = [];
  for (let i = runIdx + 1; i < lines.length; i++) {
    const line = lines[i];
    if (line.trim() !== '' && line.match(/^(\s*)/)[1].length <= runIndent) break;
    scriptLines.push(line);
  }
  const minIndent = Math.min(
    ...scriptLines.filter(l => l.trim() !== '').map(l => l.match(/^(\s*)/)[1].length),
  );
  const script = scriptLines.map(l => l.slice(minIndent)).join('\n');
  const realFloor = '2542be3a176b4a41d6a7fdea72837103b9107e3c';
  assert.match(script, /^\s*floor=2542be3a176b4a41d6a7fdea72837103b9107e3c$/m);

  // When full history is available (non-shallow checkout), verify the pinned floor is an ancestor of HEAD.
  if (spawnSync('git', ['rev-parse', '--verify', '-q', `${realFloor}^{commit}`], { cwd: repoRoot }).status === 0) {
    assert.equal(
      spawnSync('git', ['merge-base', '--is-ancestor', realFloor, 'HEAD'], { cwd: repoRoot }).status,
      0,
      `pinned floor ${realFloor} must be an ancestor of HEAD`,
    );
  }

  const dir = mkdtempSync(join(tmpdir(), 'skilj-bench-wf-floor-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  // Build an empty-tree synthetic git repo so the test passes in fetch-depth: 1 shallow checkouts too.
  const fixtureRepo = join(dir, 'fixture-git');
  mkdirSync(fixtureRepo, { recursive: true });
  const git = (args, extraEnv = {}) => {
    const res = spawnSync('git', args, {
      cwd: fixtureRepo,
      encoding: 'utf8',
      env: { PATH: process.env.PATH ?? '', ...extraEnv },
    });
    assert.equal(res.status, 0, `git ${args.join(' ')} failed (${res.status}):\n${res.stdout}\n${res.stderr}`);
    return res.stdout.trim();
  };
  git(['init', '-q']);
  git(['config', 'user.name', 'test']);
  git(['config', 'user.email', 'test@example.invalid']);
  git(['config', 'commit.gpgsign', 'false']);
  const commitAt = (msg, epoch) => {
    const ts = `@${epoch}`;
    git(['commit', '--allow-empty', '-m', msg], { GIT_AUTHOR_DATE: ts, GIT_COMMITTER_DATE: ts });
    return git(['rev-parse', 'HEAD']);
  };
  const c0 = commitAt('c0', 1700000000);
  const c1 = commitAt('c1', 1700864000);
  const cFloor = commitAt('cFloor', 1701728000);
  const cWithin7d = commitAt('cWithin7d', 1701900800);
  const cAfter10d = commitAt('cAfter10d', 1702592000);

  const fixtureScript = script.replace(
    `floor=${realFloor}`,
    `floor=${cFloor}`,
  );
  assert.notEqual(fixtureScript, script);

  const runResolve = (name, BASELINE, CANDIDATE) => {
    const outPath = join(dir, `${name}.out`);
    writeFileSync(outPath, '');
    const res = spawnSync(
      'bash',
      ['--noprofile', '--norc', '-eo', 'pipefail', '-c', fixtureScript],
      {
        cwd: fixtureRepo,
        encoding: 'utf8',
        env: { PATH: process.env.PATH ?? '', BASELINE, CANDIDATE, GITHUB_OUTPUT: outPath },
      },
    );
    assert.equal(res.status, 0, `${name} failed (${res.status}):\n${res.stdout}\n${res.stderr}`);
    const out = {};
    for (const line of readFileSync(outPath, 'utf8').trim().split('\n')) {
      const eq = line.indexOf('=');
      if (eq > 0) out[line.slice(0, eq)] = line.slice(eq + 1);
    }
    return out;
  };

  // (a) Empty BASELINE with CANDIDATE at floor clamps 7-day lookback to floor.
  const atFloor = runResolve('at-floor', '', cFloor);
  assert.equal(atFloor.candidate, cFloor);
  assert.equal(atFloor.baseline, cFloor);

  // (b) Empty BASELINE with CANDIDATE 2 days after floor clamps 7-day lookback to floor.
  const within7d = runResolve('within-7d', '', cWithin7d);
  assert.equal(within7d.candidate, cWithin7d);
  assert.equal(within7d.baseline, cFloor);

  // (c) Empty BASELINE with HEAD >7 days after floor (10d after cFloor, 8d after cWithin7d) resumes rolling 7-day lookback.
  const atHead = runResolve('at-head', '', '');
  assert.equal(atHead.candidate, cAfter10d);
  assert.notEqual(atHead.baseline, cFloor);
  assert.equal(atHead.baseline, cWithin7d);

  // (d) Explicit BASELINE is never clamped.
  const explicit = runResolve('explicit', c1, '');
  assert.equal(explicit.candidate, cAfter10d);
  assert.equal(explicit.baseline, c1);

  // (e) Pre-floor CANDIDATE with empty BASELINE is never clamped forward to floor.
  const beforeFloor = runResolve('pre-floor', '', c1);
  assert.equal(beforeFloor.candidate, c1);
  assert.notEqual(beforeFloor.baseline, cFloor);
  assert.equal(beforeFloor.baseline, c0);
});

test('part 6 documentation', () => {
  const repoRoot = resolve(HERE, '..', '..');
  const arch = readFileSync(join(repoRoot, 'docs/architecture.md'), 'utf8');
  const archIndex = readFileSync(join(repoRoot, 'docs/architecture-index.md'), 'utf8');
  const perf = readFileSync(join(repoRoot, 'docs/performance.md'), 'utf8');

  const sec288Idx = arch.search(/^## 288\./m);
  assert.ok(sec288Idx >= 0, 'docs/architecture.md must have a ## 288. section');
  const sec288 = arch.slice(sec288Idx).split(/\n## /)[0];
  for (const token of [
    ...EXPECTED_COMMITS_DEFAULTS,
    'DEFAULT_BENCHMARKS.commits',
    'DEFAULT_BENCHMARKS.servers',
    '2542be3a',
    'skilj-amqp',
    'skilj-nats',
    'S3',
  ]) {
    assert.ok(sec288.includes(token), `docs/architecture.md §288 missing ${token}`);
  }
  assert.match(sec288, /3[- ]trials?/i, 'docs/architecture.md §288 missing 3-trial reference');
  assert.match(sec288, /\b\d+\.\d+\s*s\b/, 'docs/architecture.md §288 missing numeric seconds');
  assert.match(sec288, /\b\d+\.\d+%/, 'docs/architecture.md §288 missing CV percentage');
  assert.match(archIndex, /\[§288\]\(architecture\.md#[a-z0-9-]+\)/,
    'docs/architecture-index.md must link §288');

  assert.equal(
    perf.includes(
      "DEFAULT_BENCHMARKS.commits (`command_throughput`, `inbound_throughput`,\n`projection_catch_up_throughput`) and `DEFAULT_BENCHMARKS.servers` (those\nthree plus `tag_read_bench`) stay unchanged",
    ),
    false,
    'docs/performance.md must no longer claim DEFAULT_BENCHMARKS.commits has only three entries',
  );
  for (const token of [
    ...EXPECTED_COMMITS_DEFAULTS,
    '2542be3a',
    'skilj-amqp',
    'skilj-nats',
    'S3',
  ]) {
    assert.ok(perf.includes(token), `docs/performance.md missing ${token}`);
  }
  assert.match(perf, /\b\d+\.\d+\s*s\b/, 'docs/performance.md missing numeric 3-trial runtime seconds');
  assert.match(perf, /\b\d+\.\d+%/, 'docs/performance.md missing CV percentage');

  const perfLines = perf.split('\n');
  for (const rowPrefix of [
    '| `projection_catch_up_throughput` |',
    '| `projection_instances` |',
    '| `peer_notify_bench` |',
    '| `graphql_bench` |',
    '| `agent_bench` |',
  ]) {
    assert.ok(perfLines.some(l => l.startsWith(rowPrefix)), `docs/performance.md missing ${rowPrefix}`);
  }
});

if (process.env.SKILJ_TEST_LIVE_BENCH === '1') {
  const REPO_ROOT = resolve(HERE, '..', '..');

  const runLiveBench = (pkg, binary, env, testName = binary, features = []) => {
    const childEnv = { ...process.env, ...env };
    for (const [key, value] of Object.entries(env)) {
      if (value === undefined) delete childEnv[key];
    }
    return spawnSync(
      'cargo',
      [
        'test', '--release', '-p', pkg,
        ...(features.length ? ['--features', features.join(',')] : []),
        '--test', binary, '--', '--ignored', '--exact', testName,
        '--nocapture', '--test-threads=1',
      ],
      { cwd: REPO_ROOT, encoding: 'utf8', maxBuffer: 1 << 28, env: childEnv },
    );
  };

  const assertRecordedOk = (res, label) => {
    assert.equal(res.status, 0, `${label} failed (status ${res.status}):\n${res.stdout}\n${res.stderr}`);
    assert.match(res.stdout, /^test result: ok\. 1 passed;/m, `${label} did not run:\n${res.stdout}`);
    assert.doesNotMatch(`${res.stdout}\n${res.stderr}`, /^skipping:/m, `${label} skipped:\n${res.stderr}`);
  };

  test('live recorder AC1: blob_storage_bench and cross_context_route_bench record format-1 JSONL, ServerStats, slowdown, and skip panics', t => {
    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-ac1-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const blobRecord = join(dir, 'blob_storage_bench.jsonl');
    const blobRes = runLiveBench('skilj-core', 'blob_storage_bench', {
      SKILJ_BENCH_RECORD: blobRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SERVER_STATS: '1',
      SKILJ_BENCH_STATS_SETTLE_MS: '10',
      SKILJ_BENCH_SLOWDOWN_US: '150000',
    });
    assertRecordedOk(blobRes, 'blob_storage_bench');
    const blobRecords = parseRecords(readFileSync(blobRecord, 'utf8'));
    assert.deepEqual(
      validateRun(blobRecords, { benchmark: 'blob_storage_bench', scenarios: ['get-32mib', 'put-32mib'], rounds: 1 }),
      [],
    );
    for (const r of blobRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.slowdown_us, 150000);
      assert.equal(r.samples_us.length, 9);
      for (const s of r.samples_us) assert.ok(s >= 140000, `${r.scenario} sample ${s} < 140000`);
      assert.ok(r.elapsed_us >= 9 * 140000, `${r.scenario} elapsed_us ${r.elapsed_us} < ${9 * 140000}`);
      assert.ok(r.server && typeof r.server === 'object', `${r.scenario} missing server stats`);
    }
    const blobComplete = blobRecords.find(r => r.kind === 'complete');
    assert.equal(blobComplete.benchmark_version, 1);
    assert.ok(blobComplete.environment?.postgres && typeof blobComplete.environment.postgres === 'object');

    const blobPanic = runLiveBench('skilj-core', 'blob_storage_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'blob_panic.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(blobPanic.status, 0, 'blob_storage_bench must panic on skip when SKILJ_BENCH_RECORD is set');

    const routeRecord = join(dir, 'cross_context_route_bench.jsonl');
    const routeRes = runLiveBench('skilj-core', 'cross_context_route_bench', {
      SKILJ_BENCH_RECORD: routeRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SERVER_STATS: '1',
      SKILJ_BENCH_STATS_SETTLE_MS: '10',
      SKILJ_BENCH_SLOWDOWN_US: '2000',
    });
    assertRecordedOk(routeRes, 'cross_context_route_bench');
    const routeRecords = parseRecords(readFileSync(routeRecord, 'utf8'));
    assert.deepEqual(
      validateRun(routeRecords, {
        benchmark: 'cross_context_route_bench',
        scenarios: ['single-200', 'concurrent-4x200', 'single-event-tick'],
        rounds: 1,
      }),
      [],
    );
    for (const r of routeRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.slowdown_us, 2000);
      assert.ok(r.server && typeof r.server === 'object', `${r.scenario} missing server stats`);
      if (r.scenario === 'single-event-tick') {
        assert.equal(r.samples_us.length, 50);
        for (const s of r.samples_us) assert.ok(s >= 1800, `${r.scenario} sample ${s} < 1800`);
        assert.ok(r.elapsed_us >= 50 * 1800, `${r.scenario} elapsed_us ${r.elapsed_us} < ${50 * 1800}`);
      } else {
        assert.ok(r.elapsed_us >= 200 * 1800, `${r.scenario} elapsed_us ${r.elapsed_us} < ${200 * 1800}`);
      }
    }
    const routeComplete = routeRecords.find(r => r.kind === 'complete');
    assert.equal(routeComplete.benchmark_version, 1);
    assert.ok(routeComplete.environment?.postgres && typeof routeComplete.environment.postgres === 'object');

    const routePanic = runLiveBench('skilj-core', 'cross_context_route_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'route_panic.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(routePanic.status, 0,
      'cross_context_route_bench must panic on skip when SKILJ_BENCH_RECORD is set');
  });

  test('live recorder AC2: temporal_ack_bench and kafka_commit_bench record format-1 JSONL, extra fields, slowdown, and skip panics', t => {
    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-ac2-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const temporalRecord = join(dir, 'temporal_ack_bench.jsonl');
    const temporalRes = runLiveBench('skilj-temporal', 'temporal_ack_bench', {
      SKILJ_BENCH_RECORD: temporalRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SLOWDOWN_US: '25000',
    });
    assertRecordedOk(temporalRes, 'temporal_ack_bench');
    const temporalRecords = parseRecords(readFileSync(temporalRecord, 'utf8'));
    assert.deepEqual(
      validateRun(temporalRecords, { benchmark: 'temporal_ack_bench', scenarios: ['page-50', 'page-1'], rounds: 1 }),
      [],
    );
    for (const r of temporalRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.slowdown_us, 25000);
      for (const s of r.samples_us) assert.ok(s >= 23000, `${r.scenario} sample ${s} < 23000`);
      assert.ok(r.elapsed_us >= r.samples_us.length * 23000,
        `${r.scenario} elapsed_us ${r.elapsed_us} < ${r.samples_us.length * 23000}`);
    }
    const temporalComplete = temporalRecords.find(r => r.kind === 'complete');
    assert.equal(temporalComplete.benchmark_version, 1);
    assert.equal(temporalComplete.environment?.postgres, undefined);

    const temporalPanic = runLiveBench('skilj-temporal', 'temporal_ack_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'temporal_panic.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_TEMPORAL_TEST_SERVER: '/nonexistent/temporal-test-server',
    });
    assert.notEqual(temporalPanic.status, 0, 'temporal_ack_bench must panic on skip when SKILJ_BENCH_RECORD is set');

    const kafkaRecord = join(dir, 'kafka_commit_bench.jsonl');
    const kafkaRes = runLiveBench('skilj-kafka', 'kafka_commit_bench', {
      SKILJ_BENCH_RECORD: kafkaRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SLOWDOWN_US: '8000',
    });
    assertRecordedOk(kafkaRes, 'kafka_commit_bench');
    const kafkaRecords = parseRecords(readFileSync(kafkaRecord, 'utf8'));
    assert.deepEqual(
      validateRun(kafkaRecords, { benchmark: 'kafka_commit_bench', scenarios: ['batched-4p', 'single-off'], rounds: 1 }),
      [],
    );
    for (const r of kafkaRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.slowdown_us, 8000);
      assert.ok(r.elapsed_us >= 256 * 7500, `${r.scenario} elapsed_us ${r.elapsed_us} < ${256 * 7500}`);
      assert.ok(r.commit_writes > 0, `${r.scenario} commit_writes must be > 0`);
      if (r.scenario === 'batched-4p') {
        assert.ok(r.batch_calls > 0, 'batched-4p batch_calls must be > 0');
      } else {
        assert.equal(r.batch_calls, 0);
      }
    }
    const kafkaComplete = kafkaRecords.find(r => r.kind === 'complete');
    assert.equal(kafkaComplete.benchmark_version, 1);
    assert.equal(kafkaComplete.environment?.postgres, undefined);

    const kafkaPanic = runLiveBench('skilj-kafka', 'kafka_commit_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'kafka_panic.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      DOCKER_HOST: 'tcp://127.0.0.1:1',
    });
    assert.notEqual(kafkaPanic.status, 0, 'kafka_commit_bench must panic on skip when SKILJ_BENCH_RECORD is set');
  });

  test('live command_throughput knobs: real binary produces declared scenarios and settings for command_batch, command_instances, and command_multi', t => {
    assert.ok(compareMod.BINARY, 'BINARY must be exported');
    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-277-2-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    for (const [name, checkSettings] of [
      ['command_batch', s => {
        assert.ok(['spread', 'ind-hot', 'hot', 'hot-snap'].includes(s.workload));
        assert.ok(s.workers === 1 || s.workers === 8);
        assert.equal(s.commands_per_call, 8);
      }],
      ['command_instances', s => {
        assert.ok(['spread', 'ind-hot', 'hot', 'hot-snap'].includes(s.workload));
        assert.equal(s.workers, 8);
        assert.equal(s.instances, 2);
        assert.equal(s.added_round_trip_ms, 1);
      }],
      ['command_multi', s => {
        assert.equal(s.workload, 'multi');
        assert.equal(s.contexts, 8);
        assert.ok(s.workers_per_context === 1 || s.workers_per_context === 8);
      }],
    ]) {
      const spec = BENCHMARKS[name];
      assert.ok(spec, `BENCHMARKS.${name} must exist`);
      const record = join(dir, `${name}.jsonl`);
      const res = runLiveBench('skilj', 'command_throughput', {
        ...spec.env,
        SKILJ_BENCH_RECORD: record,
        SKILJ_BENCH_ROUNDS: '1',
        SKILJ_BENCH_COMMANDS: '16',
      });
      assertRecordedOk(res, name);
      const records = parseRecords(readFileSync(record, 'utf8'));
      assert.deepEqual(
        validateRun(records, {
          benchmark: name,
          recordBenchmark: compareMod.BINARY[name],
          scenarios: spec.scenarios,
          rounds: 1,
        }),
        [],
      );
      const scenarios = records.filter(r => r.kind === 'scenario');
      assert.equal(scenarios.length, spec.scenarios.length);
      assert.deepEqual(scenarios.map(r => r.scenario), spec.scenarios);
      for (const r of scenarios) {
        assert.equal(r.benchmark, 'command_throughput');
        assert.equal(r.benchmark_version, 1);
        assert.equal(r.operations, r.expected_operations);
        assert.ok(r.operations >= 16, `${name} ${r.scenario} operations=${r.operations} < 16`);
        assert.equal(r.samples_us.length, r.operations);
        assert.ok(r.elapsed_us > 0, `${name} ${r.scenario} elapsed_us=${r.elapsed_us} <= 0`);
        checkSettings(r.settings);
      }
      const complete = records.find(r => r.kind === 'complete');
      assert.equal(complete.benchmark, 'command_throughput');
      assert.equal(complete.benchmark_version, 1);
      assert.ok(
        complete.environment?.postgres && typeof complete.environment.postgres.server_version === 'string'
          && complete.environment.postgres.server_version.length > 0,
        `${name} complete record must report non-empty environment.postgres.server_version`,
      );
      console.log(`live ${name}: pg=${complete.environment.postgres.server_version} scenarios=${scenarios.map(s => s.scenario).join(',')}`);
    }
  });

  test('live inbound_throughput part 3: real binary records external, external-batch, and trigger with SKILJ_BENCH_KINDS, SKILJ_BENCH_BATCH, slowdown, server stats, and require-durable refusal', t => {
    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-277-3-inbound-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    // Unset SKILJ_BENCH_KINDS runs all 6 scenarios with uniform 10-event batches.
    const allRecord = join(dir, 'inbound_all.jsonl');
    const allRes = runLiveBench('skilj', 'inbound_throughput', {
      SKILJ_BENCH_KINDS: undefined,
      SKILJ_BENCH_RECORD: allRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_MESSAGES: '80',
      SKILJ_BENCH_BATCH: '10',
      SKILJ_BENCH_SLOWDOWN_US: '5000',
      SKILJ_BENCH_SERVER_STATS: '1',
      // Use ServerStats' documented 11s default settle so pooled backends flush pg_stat_user_tables (docs/performance.md).
      SKILJ_BENCH_STATS_SETTLE_MS: undefined,
    });
    assertRecordedOk(allRes, 'inbound_throughput (unset SKILJ_BENCH_KINDS)');
    const allRecords = parseRecords(readFileSync(allRecord, 'utf8'));
    const allExpected = [
      'external/1p', 'external/8p',
      'external-batch/1p', 'external-batch/8p',
      'trigger/1p', 'trigger/8p',
    ];
    assert.deepEqual(
      validateRun(allRecords, {
        benchmark: 'inbound_throughput',
        scenarios: allExpected,
        rounds: 1,
      }),
      [],
    );
    const allScenarios = allRecords.filter(r => r.kind === 'scenario');
    assert.deepEqual(allScenarios.map(r => r.scenario), allExpected);
    for (const r of allScenarios) {
      assert.equal(r.benchmark, 'inbound_throughput');
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.unit, 'message');
      assert.equal(r.operations, 80);
      assert.equal(r.expected_operations, 80);
      assert.equal(r.samples_us.length, 80);
      assert.equal(r.slowdown_us, 5000);
      assert.equal(r.server?.appended_events, 80, `${r.scenario} server.appended_events`);
      if (r.scenario.startsWith('external-batch/')) {
        assert.equal(r.settings?.batch_size, 10, `${r.scenario} settings.batch_size`);
      } else {
        assert.equal('batch_size' in (r.settings ?? {}), false, `${r.scenario} must omit settings.batch_size`);
      }
      if (r.scenario === 'external-batch/1p') {
        assert.ok(r.elapsed_us >= 8 * 4500, `external-batch/1p elapsed_us ${r.elapsed_us} < ${8 * 4500}`);
      } else if (r.scenario === 'external-batch/8p') {
        assert.ok(r.elapsed_us >= 4500, `external-batch/8p elapsed_us ${r.elapsed_us} < 4500`);
      }
    }
    const allComplete = allRecords.find(r => r.kind === 'complete');
    assert.equal(allComplete.benchmark_version, 1);
    assert.ok(
      typeof allComplete.environment?.postgres?.server_version === 'string'
        && allComplete.environment.postgres.server_version.length > 0,
      'inbound_throughput complete record must report non-empty environment.postgres.server_version',
    );

    assert.ok(compareMod.BINARY, 'BINARY must be exported');
    assert.ok(BENCHMARKS.inbound_batch, 'BENCHMARKS.inbound_batch must exist');

    // inbound_batch preset emits only external-batch/1p and external-batch/8p.
    const batchRecord = join(dir, 'inbound_batch.jsonl');
    const batchRes = runLiveBench('skilj', 'inbound_throughput', {
      ...BENCHMARKS.inbound_batch.env,
      SKILJ_BENCH_RECORD: batchRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_MESSAGES: '80',
      SKILJ_BENCH_BATCH: '10',
    });
    assertRecordedOk(batchRes, 'inbound_batch');
    const batchRecords = parseRecords(readFileSync(batchRecord, 'utf8'));
    assert.deepEqual(
      validateRun(batchRecords, {
        benchmark: 'inbound_batch',
        recordBenchmark: compareMod.BINARY.inbound_batch,
        scenarios: BENCHMARKS.inbound_batch.scenarios,
        rounds: 1,
      }),
      [],
    );
    for (const r of batchRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.operations, 80);
      assert.equal(r.settings?.batch_size, 10);
    }

    // inbound_throughput preset omits external-batch.
    const baseRecord = join(dir, 'inbound_base.jsonl');
    const baseRes = runLiveBench('skilj', 'inbound_throughput', {
      ...BENCHMARKS.inbound_throughput.env,
      SKILJ_BENCH_RECORD: baseRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_MESSAGES: '80',
      SKILJ_BENCH_BATCH: undefined,
    });
    assertRecordedOk(baseRes, 'inbound_throughput (preset)');
    const baseRecords = parseRecords(readFileSync(baseRecord, 'utf8'));
    assert.deepEqual(
      validateRun(baseRecords, {
        benchmark: 'inbound_throughput',
        recordBenchmark: compareMod.BINARY.inbound_throughput,
        scenarios: BENCHMARKS.inbound_throughput.scenarios,
        rounds: 1,
      }),
      [],
    );
    assert.ok(baseRecords.filter(rec => rec.kind === 'scenario').every(r => !r.scenario.startsWith('external-batch/')));
    for (const r of baseRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.operations, 80);
    }

    // Non-divisible message count and batch size fail up front before connecting to Postgres.
    const badMessages = runLiveBench('skilj', 'inbound_throughput', {
      SKILJ_BENCH_RECORD: join(dir, 'inbound_bad_messages.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_KINDS: 'external-batch',
      SKILJ_BENCH_MESSAGES: '81',
      SKILJ_BENCH_BATCH: '10',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(badMessages.status, 0,
      'inbound_throughput must exit non-zero when SKILJ_BENCH_MESSAGES is not divisible by PARTITIONS');
    assert.match(
      `${badMessages.stdout}\n${badMessages.stderr}`,
      /must be a positive multiple of 8/,
      'inbound_throughput must report non-divisible SKILJ_BENCH_MESSAGES clearly',
    );

    const badBatch = runLiveBench('skilj', 'inbound_throughput', {
      SKILJ_BENCH_RECORD: join(dir, 'inbound_bad_batch.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_KINDS: 'external-batch',
      SKILJ_BENCH_MESSAGES: '80',
      SKILJ_BENCH_BATCH: '100',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(badBatch.status, 0,
      'inbound_throughput must exit non-zero when SKILJ_BENCH_BATCH does not divide per-partition messages');
    assert.match(
      `${badBatch.stdout}\n${badBatch.stderr}`,
      /must divide per-partition messages/,
      'inbound_throughput must report non-divisible SKILJ_BENCH_BATCH clearly',
    );

    // SKILJ_BENCH_REQUIRE_DURABLE=1 refuses to skip when Postgres is unreachable.
    const durableFail = runLiveBench('skilj', 'inbound_throughput', {
      SKILJ_BENCH_RECORD: join(dir, 'inbound_durable_panic.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
      SKILJ_BENCH_REQUIRE_DURABLE: '1',
    });
    assert.notEqual(durableFail.status, 0,
      'inbound_throughput must exit non-zero when SKILJ_BENCH_REQUIRE_DURABLE=1 and database is unreachable');
    // skilj_test_support::database_url prints `skipping:` before returning None, so assert the durable panic directly.
    assert.match(
      `${durableFail.stdout}\n${durableFail.stderr}`,
      /durable benchmark requires a working database; it cannot skip/,
      'inbound_throughput must panic on durable refusal instead of returning early',
    );
  });

  test('live command_options part 3: real binary records spread-idem, spread-blind, and spread-sync in isolated contexts plus batch idempotencyKey and untouched primary setup', t => {
    assert.ok(compareMod.BINARY, 'BINARY must be exported');
    assert.ok(BENCHMARKS.command_options, 'BENCHMARKS.command_options must exist');
    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-277-3-cmd-opts-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    // command_options preset exercises isolated blind and sync contexts with active-schema ServerStats.
    const optsRecord = join(dir, 'command_options.jsonl');
    const optsRes = runLiveBench('skilj', 'command_throughput', {
      ...BENCHMARKS.command_options.env,
      SKILJ_BENCH_BATCH: undefined,
      SKILJ_BENCH_RECORD: optsRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_COMMANDS: '16',
      SKILJ_BENCH_SLOWDOWN_US: '2000',
      SKILJ_BENCH_SERVER_STATS: '1',
      // Use ServerStats' documented 11s default settle so pooled backends flush pg_stat_user_tables (docs/performance.md).
      SKILJ_BENCH_STATS_SETTLE_MS: undefined,
    });
    assertRecordedOk(optsRes, 'command_options');
    const optsRecords = parseRecords(readFileSync(optsRecord, 'utf8'));
    const optsExpected = ['spread-idem/8w', 'spread-blind/8w', 'spread-sync/8w'];
    assert.deepEqual(
      validateRun(optsRecords, {
        benchmark: 'command_options',
        recordBenchmark: compareMod.BINARY.command_options,
        scenarios: optsExpected,
        rounds: 1,
      }),
      [],
    );
    const optsScenarios = optsRecords.filter(r => r.kind === 'scenario');
    assert.deepEqual(optsScenarios.map(r => r.scenario), optsExpected);
    for (const r of optsScenarios) {
      assert.equal(r.benchmark, 'command_throughput');
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.unit, 'command');
      assert.equal(r.operations, 16);
      assert.equal(r.expected_operations, 16);
      assert.equal(r.samples_us.length, 16);
      assert.ok(r.elapsed_us > 0, `${r.scenario} elapsed_us=${r.elapsed_us} <= 0`);
      assert.equal(r.slowdown_us, 2000);
      assert.equal(r.server?.appended_events, 16, `${r.scenario} server.appended_events`);
    }
    const optsComplete = optsRecords.find(r => r.kind === 'complete');
    assert.equal(optsComplete.benchmark, 'command_throughput');
    assert.equal(optsComplete.benchmark_version, 1);
    assert.ok(
      typeof optsComplete.environment?.postgres?.server_version === 'string'
        && optsComplete.environment.postgres.server_version.length > 0,
      'command_options complete record must report non-empty environment.postgres.server_version',
    );

    // Batch idempotencyKey path on spread-idem.
    const batchRecord = join(dir, 'spread_idem_batch.jsonl');
    const batchRes = runLiveBench('skilj', 'command_throughput', {
      SKILJ_BENCH_WORKLOADS: 'spread-idem',
      SKILJ_BENCH_WORKERS: '0',
      SKILJ_BENCH_BATCH: '4',
      SKILJ_BENCH_RECORD: batchRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_COMMANDS: '16',
    });
    assertRecordedOk(batchRes, 'spread-idem batch 4');
    const batchRecords = parseRecords(readFileSync(batchRecord, 'utf8'));
    assert.deepEqual(
      validateRun(batchRecords, {
        benchmark: 'command_throughput',
        scenarios: ['spread-idem/1w/4c', 'spread-idem/8w/4c'],
        rounds: 1,
      }),
      [],
    );
    for (const r of batchRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.operations, 16);
      assert.equal(r.expected_operations, 16);
      assert.equal(r.settings?.commands_per_call, 4);
      assert.equal(r.settings?.workload, 'spread-idem');
    }

    // Primary command_throughput preset remains intact at benchmark_version 1.
    const primaryRecord = join(dir, 'command_throughput_primary.jsonl');
    const primaryRes = runLiveBench('skilj', 'command_throughput', {
      ...BENCHMARKS.command_throughput.env,
      SKILJ_BENCH_BATCH: undefined,
      SKILJ_BENCH_RECORD: primaryRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_COMMANDS: '16',
    });
    assertRecordedOk(primaryRes, 'command_throughput (primary)');
    const primaryRecords = parseRecords(readFileSync(primaryRecord, 'utf8'));
    assert.deepEqual(
      validateRun(primaryRecords, {
        benchmark: 'command_throughput',
        recordBenchmark: compareMod.BINARY.command_throughput,
        scenarios: ['spread/8w', 'ind-hot/8w', 'hot/8w', 'hot-snap/8w'],
        rounds: 1,
      }),
      [],
    );
    for (const r of primaryRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.operations, 16);
    }
  });

  test('live projection_catch_up_throughput part 4: real binary records partitioned-2i, partitioned-4i, preset filters, ServerStats, slowdown, and refusals', t => {
    assert.ok(compareMod.BINARY, 'BINARY must be exported');
    assert.ok(BENCHMARKS.projection_instances, 'BENCHMARKS.projection_instances must exist');
    assert.deepEqual(BENCHMARKS.projection_catch_up_throughput?.env, {
      SKILJ_BENCH_SCENARIOS: 'total,per-account,both,partitioned',
    });

    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-277-4-proj-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    // (a) Unset SKILJ_BENCH_SCENARIOS runs all 6 scenarios with ServerStats default 11s settle.
    const allRecord = join(dir, 'projection_all.jsonl');
    const allRes = runLiveBench('skilj-core', 'projection_catch_up_throughput', {
      SKILJ_BENCH_SCENARIOS: undefined,
      SKILJ_BENCH_RECORD: allRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_EVENTS: '500',
      SKILJ_BENCH_SLOWDOWN_US: '20',
      SKILJ_BENCH_SERVER_STATS: '1',
      SKILJ_BENCH_STATS_SETTLE_MS: undefined,
    }, 'async_projection_catch_up_throughput');
    assertRecordedOk(allRes, 'projection_catch_up_throughput (unset SKILJ_BENCH_SCENARIOS)');
    const allRecords = parseRecords(readFileSync(allRecord, 'utf8'));
    const allExpected = ['total', 'per-account', 'both', 'partitioned', 'partitioned-2i', 'partitioned-4i'];
    assert.deepEqual(
      validateRun(allRecords, {
        benchmark: 'projection_catch_up_throughput',
        scenarios: allExpected,
        rounds: 1,
      }),
      [],
    );
    const allScenarios = allRecords.filter(r => r.kind === 'scenario');
    assert.deepEqual(allScenarios.map(r => r.scenario), allExpected);
    for (const r of allScenarios) {
      assert.equal(r.benchmark, 'projection_catch_up_throughput');
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.unit, 'event');
      assert.equal(r.operations, 500);
      assert.equal(r.expected_operations, 500);
      assert.equal(r.slowdown_us, 20);
      assert.ok(r.elapsed_us > 0, `${r.scenario} elapsed_us=${r.elapsed_us} <= 0`);
      if (r.scenario === 'partitioned-2i' || r.scenario === 'partitioned-4i') {
        assert.equal(r.settings.instances, r.scenario === 'partitioned-2i' ? 2 : 4);
      } else {
        assert.deepEqual(Object.keys(r.settings).sort(), ['accounts', 'events', 'projections', 'ticks']);
        assert.equal('instances' in r.settings, false, `${r.scenario} must omit settings.instances`);
        assert.ok(r.elapsed_us >= 500 * 15, `${r.scenario} elapsed_us=${r.elapsed_us} < ${500 * 15}`);
      }
      assert.equal(r.server?.settle, 'idle', `${r.scenario} server.settle`);
      assert.equal(r.server?.settle_ms, 11000, `${r.scenario} server.settle_ms`);
      assert.equal(r.server?.operations, 500, `${r.scenario} server.operations`);
      assert.ok(r.server?.wal_bytes > 0, `${r.scenario} server.wal_bytes <= 0`);
      assert.equal(r.server?.appended_events, 0, `${r.scenario} server.appended_events`);
      assert.equal(r.server?.per_event, null, `${r.scenario} server.per_event`);
      assert.equal(r.server?.per_event_reason, 'no events appended', `${r.scenario} server.per_event_reason`);
    }
    const allComplete = allRecords.find(r => r.kind === 'complete');
    assert.equal(allComplete.benchmark_version, 1);
    assert.ok(
      typeof allComplete.environment?.postgres?.server_version === 'string'
        && allComplete.environment.postgres.server_version.length > 0,
      'projection_catch_up_throughput complete record must report non-empty environment.postgres.server_version',
    );

    // (b) projection_instances preset.
    const instRecord = join(dir, 'projection_instances.jsonl');
    const instRes = runLiveBench('skilj-core', 'projection_catch_up_throughput', {
      ...BENCHMARKS.projection_instances.env,
      SKILJ_BENCH_RECORD: instRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_EVENTS: '500',
    }, 'async_projection_catch_up_throughput');
    assertRecordedOk(instRes, 'projection_instances');
    const instRecords = parseRecords(readFileSync(instRecord, 'utf8'));
    assert.deepEqual(
      validateRun(instRecords, {
        benchmark: 'projection_instances',
        recordBenchmark: compareMod.BINARY.projection_instances,
        scenarios: ['partitioned', 'partitioned-2i', 'partitioned-4i'],
        rounds: 1,
      }),
      [],
    );

    // (c) projection_catch_up_throughput preset.
    const baseRecord = join(dir, 'projection_base.jsonl');
    const baseRes = runLiveBench('skilj-core', 'projection_catch_up_throughput', {
      ...BENCHMARKS.projection_catch_up_throughput.env,
      SKILJ_BENCH_RECORD: baseRecord,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_EVENTS: '500',
    }, 'async_projection_catch_up_throughput');
    assertRecordedOk(baseRes, 'projection_catch_up_throughput (preset)');
    const baseRecords = parseRecords(readFileSync(baseRecord, 'utf8'));
    assert.deepEqual(
      validateRun(baseRecords, {
        benchmark: 'projection_catch_up_throughput',
        recordBenchmark: compareMod.BINARY.projection_catch_up_throughput,
        scenarios: ['total', 'per-account', 'both', 'partitioned'],
        rounds: 1,
      }),
      [],
    );

    // Upfront refusal checks before DB connection.
    const badEvents = runLiveBench('skilj-core', 'projection_catch_up_throughput', {
      SKILJ_BENCH_RECORD: join(dir, 'proj_bad_events.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_EVENTS: '501',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    }, 'async_projection_catch_up_throughput');
    assert.notEqual(badEvents.status, 0);
    assert.match(`${badEvents.stdout}\n${badEvents.stderr}`, /SKILJ_BENCH_EVENTS/);

    const badScenarios = runLiveBench('skilj-core', 'projection_catch_up_throughput', {
      SKILJ_BENCH_RECORD: join(dir, 'proj_bad_scenarios.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SCENARIOS: 'bogus',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    }, 'async_projection_catch_up_throughput');
    assert.notEqual(badScenarios.status, 0);
    assert.match(`${badScenarios.stdout}\n${badScenarios.stderr}`, /SKILJ_BENCH_SCENARIOS/);

    const durableFail = runLiveBench('skilj-core', 'projection_catch_up_throughput', {
      SKILJ_BENCH_RECORD: join(dir, 'proj_durable.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_REQUIRE_DURABLE: '1',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    }, 'async_projection_catch_up_throughput');
    assert.notEqual(durableFail.status, 0);
    assert.match(`${durableFail.stdout}\n${durableFail.stderr}`, /durable benchmark requires a working database; it cannot skip/);
  });

  test('live peer_notify_bench part 4: unit test, 1-peer and multi-peer live runs, ServerStats, slowdown, and refusals', t => {
    assert.ok(compareMod.BINARY, 'BINARY must be exported');
    assert.ok(BENCHMARKS.peer_notify_bench, 'BENCHMARKS.peer_notify_bench must exist');
    assert.equal(compareMod.BINARY.peer_notify_bench, 'peer_notify_bench');

    const unitRes = spawnSync(
      'cargo',
      ['test', '-p', 'skilj', '--test', 'peer_notify_bench', '--', '--nocapture'],
      { cwd: REPO_ROOT, encoding: 'utf8' },
    );
    assert.equal(unitRes.status, 0, `peer_notify_bench unit test failed:\n${unitRes.stdout}\n${unitRes.stderr}`);
    assert.match(unitRes.stdout, /test result: ok\. [1-9]\d* passed;/, unitRes.stdout);

    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-277-4-peer-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    // Default 1-peer live run across 0, 1, 4 subscribers.
    const onePeerRecord = join(dir, 'peer_1p.jsonl');
    const onePeerRes = runLiveBench('skilj', 'peer_notify_bench', {
      SKILJ_BENCH_PEERS: undefined,
      SKILJ_BENCH_SUBSCRIBERS: undefined,
      SKILJ_BENCH_COMMANDS: '16',
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SLOWDOWN_US: '1000',
      SKILJ_BENCH_SERVER_STATS: '1',
      SKILJ_BENCH_STATS_SETTLE_MS: undefined,
      SKILJ_BENCH_RECORD: onePeerRecord,
    });
    assertRecordedOk(onePeerRes, 'peer_notify_bench (1 peer)');
    const onePeerRecords = parseRecords(readFileSync(onePeerRecord, 'utf8'));
    assert.deepEqual(
      validateRun(onePeerRecords, {
        benchmark: 'peer_notify_bench',
        recordBenchmark: compareMod.BINARY.peer_notify_bench,
        scenarios: ['peer-0sub', 'peer-1sub', 'peer-4sub'],
        rounds: 1,
      }),
      [],
    );
    for (const [idx, expectedSubs] of [0, 1, 4].entries()) {
      const r = onePeerRecords.filter(rec => rec.kind === 'scenario')[idx];
      assert.equal(r.scenario, `peer-${expectedSubs}sub`);
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.unit, 'command');
      assert.equal(r.operations, 16);
      assert.equal(r.expected_operations, 16);
      assert.equal(r.samples_us.length, 16);
      assert.equal(r.slowdown_us, 1000);
      assert.equal(r.settings.peers, 1);
      assert.equal(r.settings.verified_peer_listeners, 1);
      assert.equal(r.settings.subscribers_per_peer, expectedSubs);
      assert.equal(r.settings.total_subscribers, expectedSubs);
      assert.equal(r.server?.settle, 'idle', `${r.scenario} server.settle`);
      assert.equal(r.server?.settle_ms, 11000, `${r.scenario} server.settle_ms`);
      assert.equal(r.server?.operations, 16, `${r.scenario} server.operations`);
      assert.ok(r.server?.wal_bytes > 0, `${r.scenario} server.wal_bytes <= 0`);
      assert.equal(r.server?.appended_events, 16, `${r.scenario} server.appended_events`);
      assert.notEqual(r.server?.per_event, null, `${r.scenario} server.per_event`);
      assert.equal(r.server?.per_event_reason, null, `${r.scenario} server.per_event_reason`);
    }

    // Multi-peer live run (2 peers x 0,2 subscribers).
    const twoPeerRecord = join(dir, 'peer_2p.jsonl');
    const twoPeerRes = runLiveBench('skilj', 'peer_notify_bench', {
      SKILJ_BENCH_PEERS: '2',
      SKILJ_BENCH_SUBSCRIBERS: '0,2',
      SKILJ_BENCH_COMMANDS: '16',
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SERVER_STATS: '1',
      SKILJ_BENCH_STATS_SETTLE_MS: undefined,
      SKILJ_BENCH_RECORD: twoPeerRecord,
    });
    assertRecordedOk(twoPeerRes, 'peer_notify_bench (2 peers)');
    const twoPeerRecords = parseRecords(readFileSync(twoPeerRecord, 'utf8'));
    assert.deepEqual(
      validateRun(twoPeerRecords, {
        benchmark: 'peer_notify_bench',
        recordBenchmark: compareMod.BINARY.peer_notify_bench,
        scenarios: ['peer-0sub', 'peer-2sub'],
        rounds: 1,
      }),
      [],
    );
    for (const [idx, expectedSubs] of [0, 2].entries()) {
      const r = twoPeerRecords.filter(rec => rec.kind === 'scenario')[idx];
      assert.equal(r.scenario, `peer-${expectedSubs}sub`);
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.unit, 'command');
      assert.equal(r.operations, 16);
      assert.equal(r.expected_operations, 16);
      assert.equal(r.samples_us.length, 16);
      assert.equal(r.settings.peers, 2);
      assert.equal(r.settings.verified_peer_listeners, 2);
      assert.equal(r.settings.subscribers_per_peer, expectedSubs);
      assert.equal(r.settings.total_subscribers, 2 * expectedSubs);
      assert.equal(r.server?.settle, 'idle', `${r.scenario} server.settle`);
      assert.equal(r.server?.settle_ms, 11000, `${r.scenario} server.settle_ms`);
      assert.equal(r.server?.operations, 16, `${r.scenario} server.operations`);
      assert.ok(r.server?.wal_bytes > 0, `${r.scenario} server.wal_bytes <= 0`);
      assert.equal(r.server?.appended_events, 16, `${r.scenario} server.appended_events`);
      assert.notEqual(r.server?.per_event, null, `${r.scenario} server.per_event`);
      assert.equal(r.server?.per_event_reason, null, `${r.scenario} server.per_event_reason`);
    }

    // Upfront refusal checks before DB connection.
    const badCommands = runLiveBench('skilj', 'peer_notify_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'peer_bad_cmds.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_COMMANDS: '17',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(badCommands.status, 0);
    assert.match(`${badCommands.stdout}\n${badCommands.stderr}`, /SKILJ_BENCH_COMMANDS/);

    const badPeers = runLiveBench('skilj', 'peer_notify_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'peer_bad_peers.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_PEERS: '0',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(badPeers.status, 0);
    assert.match(`${badPeers.stdout}\n${badPeers.stderr}`, /SKILJ_BENCH_PEERS/);

    const durableFail = runLiveBench('skilj', 'peer_notify_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'peer_durable.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_REQUIRE_DURABLE: '1',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(durableFail.status, 0);
    assert.match(`${durableFail.stdout}\n${durableFail.stderr}`, /durable benchmark requires a working database; it cannot skip/);
  });

  test('live graphql_bench part 5: unit test, 6 scenarios, ServerStats, slowdown, entities filtering, and refusals', t => {
    assert.ok(BENCHMARKS.graphql_bench, 'BENCHMARKS.graphql_bench must exist');
    assert.ok(compareMod.BINARY, 'BINARY must be exported');
    assert.equal(compareMod.BINARY.graphql_bench, 'graphql_bench');

    const unitRes = spawnSync(
      'cargo',
      ['test', '-p', 'skilj', '--test', 'graphql_bench', '--', '--nocapture'],
      { cwd: REPO_ROOT, encoding: 'utf8' },
    );
    assert.equal(unitRes.status, 0, `graphql_bench unit test failed:\n${unitRes.stdout}\n${unitRes.stderr}`);
    assert.match(unitRes.stdout, /test result: ok\. [1-9]\d* passed;/, unitRes.stdout);

    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-277-5-gql-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    // All 6 scenarios with ServerStats default 11s settle.
    const allRecord = join(dir, 'graphql_all.jsonl');
    const allRes = runLiveBench('skilj', 'graphql_bench', {
      SKILJ_BENCH_KINDS: undefined,
      SKILJ_BENCH_REQUESTS: '32',
      SKILJ_BENCH_ENTITIES_BATCH: undefined,
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SLOWDOWN_US: '1000',
      SKILJ_BENCH_SERVER_STATS: '1',
      SKILJ_BENCH_STATS_SETTLE_MS: undefined,
      SKILJ_BENCH_RECORD: allRecord,
    });
    assertRecordedOk(allRes, 'graphql_bench (all kinds)');
    const allRecords = parseRecords(readFileSync(allRecord, 'utf8'));
    assert.deepEqual(
      validateRun(allRecords, {
        benchmark: 'graphql_bench',
        recordBenchmark: compareMod.BINARY.graphql_bench,
        scenarios: BENCHMARKS.graphql_bench.scenarios,
        rounds: 1,
      }),
      [],
    );
    const allScenarios = allRecords.filter(rec => rec.kind === 'scenario');
    assert.deepEqual(allScenarios.map(r => r.scenario), BENCHMARKS.graphql_bench.scenarios);
    for (const r of allScenarios) {
      assert.equal(r.benchmark, 'graphql_bench');
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.unit, 'request');
      assert.equal(r.operations, 32);
      assert.equal(r.expected_operations, 32);
      assert.equal(r.samples_us.length, 32);
      assert.equal(r.slowdown_us, 1000);
      assert.equal(r.settings.contexts, 4);
      assert.equal(r.settings.command_types, 32);
      if (r.scenario.startsWith('entities/')) {
        assert.equal(r.settings.entities_batch, 8, `${r.scenario} settings.entities_batch`);
      }
      assert.equal(r.server?.settle, 'idle', `${r.scenario} server.settle`);
      assert.equal(r.server?.settle_ms, 11000, `${r.scenario} server.settle_ms`);
      assert.equal(r.server?.operations, 32, `${r.scenario} server.operations`);
      if (r.scenario.startsWith('submit-command/')) {
        assert.equal(r.settings.commands_called, 32, `${r.scenario} settings.commands_called`);
        assert.ok(r.server?.wal_bytes > 0, `${r.scenario} server.wal_bytes <= 0`);
        assert.equal(r.server?.appended_events, 32, `${r.scenario} server.appended_events`);
        assert.notEqual(r.server?.per_event, null, `${r.scenario} server.per_event`);
        assert.equal(r.server?.per_event_reason, null, `${r.scenario} server.per_event_reason`);
      } else {
        assert.equal('commands_called' in r.settings, false, `${r.scenario} must omit settings.commands_called`);
        assert.ok(typeof r.server?.wal_bytes === 'number' && r.server.wal_bytes >= 0,
          `${r.scenario} server.wal_bytes must be a non-negative number`);
        assert.equal(r.server?.appended_events, 0, `${r.scenario} server.appended_events`);
        assert.equal(r.server?.per_event, null, `${r.scenario} server.per_event`);
        assert.equal(r.server?.per_event_reason, 'no events appended', `${r.scenario} server.per_event_reason`);
      }
    }
    const allComplete = allRecords.find(r => r.kind === 'complete');
    assert.equal(allComplete.benchmark_version, 1);
    assert.ok(
      typeof allComplete.environment?.postgres?.server_version === 'string'
        && allComplete.environment.postgres.server_version.length > 0,
      'graphql_bench complete record must report non-empty environment.postgres.server_version',
    );

    // Standalone entities kind with custom batch size (verifies setup seeding without submit-command).
    const entRecord = join(dir, 'graphql_entities.jsonl');
    const entRes = runLiveBench('skilj', 'graphql_bench', {
      SKILJ_BENCH_KINDS: 'entities',
      SKILJ_BENCH_ENTITIES_BATCH: '4',
      SKILJ_BENCH_REQUESTS: '16',
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_RECORD: entRecord,
    });
    assertRecordedOk(entRes, 'graphql_bench (entities only)');
    const entRecords = parseRecords(readFileSync(entRecord, 'utf8'));
    assert.deepEqual(
      validateRun(entRecords, {
        benchmark: 'graphql_bench',
        recordBenchmark: compareMod.BINARY.graphql_bench,
        scenarios: ['entities/1c', 'entities/8c'],
        rounds: 1,
      }),
      [],
    );
    for (const r of entRecords.filter(rec => rec.kind === 'scenario')) {
      assert.equal(r.settings.entities_batch, 4);
      assert.equal(r.operations, 16);
      assert.equal(r.samples_us.length, 16);
    }

    // Upfront refusal checks before DB connection.
    const badRequests = runLiveBench('skilj', 'graphql_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'gql_bad_reqs.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_REQUESTS: '17',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(badRequests.status, 0);
    assert.match(`${badRequests.stdout}\n${badRequests.stderr}`, /SKILJ_BENCH_REQUESTS/);

    const badKinds = runLiveBench('skilj', 'graphql_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'gql_bad_kinds.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_KINDS: 'bogus',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(badKinds.status, 0);
    assert.match(`${badKinds.stdout}\n${badKinds.stderr}`, /SKILJ_BENCH_KINDS/);

    const badBatch = runLiveBench('skilj', 'graphql_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'gql_bad_batch.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_ENTITIES_BATCH: '0',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(badBatch.status, 0);
    assert.match(`${badBatch.stdout}\n${badBatch.stderr}`, /SKILJ_BENCH_ENTITIES_BATCH/);

    const durableFail = runLiveBench('skilj', 'graphql_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'gql_durable.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_REQUIRE_DURABLE: '1',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    });
    assert.notEqual(durableFail.status, 0);
    assert.match(`${durableFail.stdout}\n${durableFail.stderr}`, /durable benchmark requires a working database; it cannot skip/);
  });

  test('live agent_bench part 5: unit test, 4 scenarios under --features mcp, ServerStats, slowdown, kind filtering, and refusals', t => {
    assert.ok(BENCHMARKS.agent_bench, 'BENCHMARKS.agent_bench must exist');
    assert.deepEqual(BENCHMARKS.agent_bench.features, ['mcp']);
    assert.ok(compareMod.BINARY, 'BINARY must be exported');
    assert.equal(compareMod.BINARY.agent_bench, 'agent_bench');

    const unitRes = spawnSync(
      'cargo',
      ['test', '-p', 'skilj', '--features', 'mcp', '--test', 'agent_bench', '--', '--nocapture'],
      { cwd: REPO_ROOT, encoding: 'utf8' },
    );
    assert.equal(unitRes.status, 0, `agent_bench unit test failed:\n${unitRes.stdout}\n${unitRes.stderr}`);
    assert.match(unitRes.stdout, /test result: ok\. [1-9]\d* passed;/, unitRes.stdout);

    const dir = mkdtempSync(join(tmpdir(), 'skilj-live-277-5-agent-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    // All 4 scenarios under --features mcp with ServerStats default 11s settle.
    const allRecord = join(dir, 'agent_all.jsonl');
    const allRes = runLiveBench('skilj', 'agent_bench', {
      SKILJ_BENCH_KINDS: undefined,
      SKILJ_BENCH_REQUESTS: '32',
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_SLOWDOWN_US: '1000',
      SKILJ_BENCH_SERVER_STATS: '1',
      SKILJ_BENCH_STATS_SETTLE_MS: undefined,
      SKILJ_BENCH_RECORD: allRecord,
    }, 'agent_bench', ['mcp']);
    assertRecordedOk(allRes, 'agent_bench (all kinds)');
    const allRecords = parseRecords(readFileSync(allRecord, 'utf8'));
    assert.deepEqual(
      validateRun(allRecords, {
        benchmark: 'agent_bench',
        recordBenchmark: compareMod.BINARY.agent_bench,
        scenarios: BENCHMARKS.agent_bench.scenarios,
        rounds: 1,
      }),
      [],
    );
    const allScenarios = allRecords.filter(rec => rec.kind === 'scenario');
    assert.deepEqual(allScenarios.map(r => r.scenario), BENCHMARKS.agent_bench.scenarios);
    for (const r of allScenarios) {
      assert.equal(r.benchmark, 'agent_bench');
      assert.equal(r.benchmark_version, 1);
      assert.equal(r.unit, 'request');
      assert.equal(r.operations, 32);
      assert.equal(r.expected_operations, 32);
      assert.equal(r.samples_us.length, 32);
      assert.equal(r.slowdown_us, 1000);
      assert.equal(r.settings.contexts, 4);
      assert.equal(r.settings.tools, 32);
      assert.equal(r.server?.settle, 'idle', `${r.scenario} server.settle`);
      assert.equal(r.server?.settle_ms, 11000, `${r.scenario} server.settle_ms`);
      assert.equal(r.server?.operations, 32, `${r.scenario} server.operations`);
      if (r.scenario.startsWith('tools-call/')) {
        assert.equal(r.settings.tools_called, 32, `${r.scenario} settings.tools_called`);
        assert.ok(r.server?.wal_bytes > 0, `${r.scenario} server.wal_bytes <= 0`);
        assert.equal(r.server?.appended_events, 32, `${r.scenario} server.appended_events`);
        assert.notEqual(r.server?.per_event, null, `${r.scenario} server.per_event`);
        assert.equal(r.server?.per_event_reason, null, `${r.scenario} server.per_event_reason`);
      } else {
        assert.equal('tools_called' in r.settings, false, `${r.scenario} must omit settings.tools_called`);
        assert.ok(typeof r.server?.wal_bytes === 'number' && r.server.wal_bytes >= 0,
          `${r.scenario} server.wal_bytes must be a non-negative number`);
        assert.equal(r.server?.appended_events, 0, `${r.scenario} server.appended_events`);
        assert.equal(r.server?.per_event, null, `${r.scenario} server.per_event`);
        assert.equal(r.server?.per_event_reason, 'no events appended', `${r.scenario} server.per_event_reason`);
      }
    }
    const allComplete = allRecords.find(r => r.kind === 'complete');
    assert.equal(allComplete.benchmark_version, 1);
    assert.ok(
      typeof allComplete.environment?.postgres?.server_version === 'string'
        && allComplete.environment.postgres.server_version.length > 0,
      'agent_bench complete record must report non-empty environment.postgres.server_version',
    );

    // Filtered tools-list run.
    const listRecord = join(dir, 'agent_list.jsonl');
    const listRes = runLiveBench('skilj', 'agent_bench', {
      SKILJ_BENCH_KINDS: 'tools-list',
      SKILJ_BENCH_REQUESTS: '16',
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_RECORD: listRecord,
    }, 'agent_bench', ['mcp']);
    assertRecordedOk(listRes, 'agent_bench (tools-list only)');
    const listRecords = parseRecords(readFileSync(listRecord, 'utf8'));
    assert.deepEqual(
      validateRun(listRecords, {
        benchmark: 'agent_bench',
        recordBenchmark: compareMod.BINARY.agent_bench,
        scenarios: ['tools-list/1c', 'tools-list/8c'],
        rounds: 1,
      }),
      [],
    );

    // Upfront refusal checks before DB connection.
    const badRequests = runLiveBench('skilj', 'agent_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'agent_bad_reqs.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_REQUESTS: '17',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    }, 'agent_bench', ['mcp']);
    assert.notEqual(badRequests.status, 0);
    assert.match(`${badRequests.stdout}\n${badRequests.stderr}`, /SKILJ_BENCH_REQUESTS/);

    const badKinds = runLiveBench('skilj', 'agent_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'agent_bad_kinds.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_KINDS: 'bogus',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    }, 'agent_bench', ['mcp']);
    assert.notEqual(badKinds.status, 0);
    assert.match(`${badKinds.stdout}\n${badKinds.stderr}`, /SKILJ_BENCH_KINDS/);

    const durableFail = runLiveBench('skilj', 'agent_bench', {
      SKILJ_BENCH_RECORD: join(dir, 'agent_durable.jsonl'),
      SKILJ_BENCH_ROUNDS: '1',
      SKILJ_BENCH_REQUIRE_DURABLE: '1',
      DATABASE_URL: 'postgres://postgres:postgres@127.0.0.1:1/postgres',
    }, 'agent_bench', ['mcp']);
    assert.notEqual(durableFail.status, 0);
    assert.match(`${durableFail.stdout}\n${durableFail.stderr}`, /durable benchmark requires a working database; it cannot skip/);
  });

  test('live part 6 promoted weekly defaults', async t => {
    // Check default promotion first so prove-before fails fast before starting Docker or Cargo.
    assert.deepEqual(DEFAULT_BENCHMARKS.commits, EXPECTED_COMMITS_DEFAULTS);

    const workDir = mkdtempSync(join(tmpdir(), 'skilj-live-part6-'));
    t.after(() => rmSync(workDir, { recursive: true, force: true }));

    const cname = `skilj-part6-pg19-${process.pid}-${Date.now()}`;
    t.after(() => spawnSync('docker', ['rm', '-f', cname], { stdio: 'ignore' }));
    const startPg = spawnSync(
      'docker',
      [
        'run', '-d', '--pull', 'never', '--name', cname,
        '-p', '127.0.0.1::5432', '--shm-size=1g',
        '-e', 'POSTGRES_PASSWORD=postgres',
        'postgres:19',
        '-c', 'fsync=on',
        '-c', 'synchronous_commit=on',
        '-c', 'full_page_writes=on',
        '-c', 'shared_buffers=512MB',
        '-c', 'max_connections=200',
      ],
      { encoding: 'utf8' },
    );
    assert.equal(startPg.status, 0, `docker run postgres:19 failed:\n${startPg.stdout}\n${startPg.stderr}`);

    let ready = false;
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const check = spawnSync('docker', ['exec', cname, 'pg_isready', '-U', 'postgres', '-h', '127.0.0.1'], {
        encoding: 'utf8',
      });
      if (check.status === 0) {
        ready = true;
        break;
      }
      await new Promise(r => setTimeout(r, 500));
    }
    assert.ok(ready, `postgres:19 container ${cname} did not become ready within 60s`);

    const portRes = spawnSync('docker', ['port', cname, '5432/tcp'], { encoding: 'utf8' });
    assert.equal(portRes.status, 0, `docker port failed: ${portRes.stderr}`);
    const port = portRes.stdout.trim().split('\n')[0].split(':').pop().trim();
    const dbUrl = `postgres://postgres:postgres@127.0.0.1:${port}/postgres`;

    const promoted = [
      'command_options',
      'inbound_batch',
      'projection_instances',
      'graphql_bench',
      'agent_bench',
      'cross_context_route_bench',
    ];
    const baselineBin = join(workDir, 'bin', 'baseline');
    compareMod.buildBinaries(
      REPO_ROOT,
      'part6-live',
      { benchmarks: promoted, targetDir: process.env.CARGO_TARGET_DIR || join(REPO_ROOT, 'target') },
      baselineBin,
    );
    symlinkSync('baseline', join(workDir, 'bin', 'candidate'));

    const outDir = join(workDir, 'out');
    const res = spawnSync(
      process.execPath,
      [
        join(HERE, 'compare.mjs'),
        '--baseline', 'HEAD',
        '--candidate', 'HEAD',
        '--binaries', join(workDir, 'bin'),
        '--trials', '3',
        '--rounds', '2',
        '--require-durable',
        '--benchmarks', promoted.join(','),
        '--out', outDir,
      ],
      {
        cwd: REPO_ROOT,
        encoding: 'utf8',
        maxBuffer: 1 << 28,
        env: { ...process.env, DATABASE_URL: dbUrl },
      },
    );
    assert.equal(res.status, 0, `compare.mjs failed (status ${res.status}):\n${res.stdout}\n${res.stderr}`);
    const summary = JSON.parse(readFileSync(join(outDir, 'summary.json'), 'utf8'));
    assert.equal(summary.status, 'ok');
    assert.deepEqual(summary.benchmarks.map(b => b.benchmark), promoted);

    const wallByLabel = new Map();
    for (const line of res.stdout.split('\n')) {
      const m = line.match(/^([a-z0-9_-]+): \d+ scenarios in (\d+(?:\.\d+)?) s$/);
      if (m) wallByLabel.set(m[1], Number(m[2]));
    }

    for (const b of promoted) {
      let elapsedUsSum = 0;
      let wallSecSum = 0;
      for (const side of ['baseline', 'candidate']) {
        for (let trial = 1; trial <= 3; trial++) {
          const label = `${side}-${b}-t${trial}`;
          const raw = parseRecords(readFileSync(join(outDir, 'raw', `${label}.jsonl`), 'utf8'));
          const complete = raw.find(r => r.kind === 'complete');
          assert.ok(complete, `${label} missing complete record`);
          assert.ok(
            String(complete.environment?.postgres?.server_version ?? '').startsWith('19.'),
            `${label} server_version=${complete.environment?.postgres?.server_version}`,
          );
          assert.equal(complete.environment?.postgres?.fsync, 'on', `${label} fsync`);
          assert.equal(complete.environment?.postgres?.synchronous_commit, 'on', `${label} synchronous_commit`);
          assert.equal(complete.environment?.postgres?.full_page_writes, 'on', `${label} full_page_writes`);
          if (side === 'candidate') {
            for (const rec of raw.filter(r => r.kind === 'scenario')) {
              elapsedUsSum += rec.elapsed_us;
            }
            wallSecSum += wallByLabel.get(label) ?? 0;
          }
        }
      }
      const elapsedSec = elapsedUsSum / 1e6;
      const benchSummary = summary.benchmarks.find(entry => entry.benchmark === b);
      assert.ok(benchSummary, `summary missing ${b}`);
      const cvs = [];
      for (const s of benchSummary.scenarios) {
        assert.equal(s.baseline.trials.length, 3, `${b} ${s.scenario} baseline trials`);
        assert.equal(s.candidate.trials.length, 3, `${b} ${s.scenario} candidate trials`);
        assert.ok(
          Number.isFinite(s.baseline.throughput.cv) && s.baseline.throughput.cv <= 0.36,
          `${b} ${s.scenario} baseline cv=${s.baseline.throughput.cv} > 0.36`,
        );
        assert.ok(
          Number.isFinite(s.candidate.throughput.cv) && s.candidate.throughput.cv <= 0.36,
          `${b} ${s.scenario} candidate cv=${s.candidate.throughput.cv} > 0.36`,
        );
        cvs.push(s.baseline.throughput.cv, s.candidate.throughput.cv);
      }
      const medianCv = median(cvs);
      const minCv = Math.min(...cvs);
      const maxCv = Math.max(...cvs);
      console.log(JSON.stringify({
        part6_live_measurement: b,
        candidate_wall_s: Number(wallSecSum.toFixed(1)),
        candidate_elapsed_s: Number(elapsedSec.toFixed(1)),
        cv_min_pct: Number((minCv * 100).toFixed(1)),
        cv_median_pct: Number((medianCv * 100).toFixed(1)),
        cv_max_pct: Number((maxCv * 100).toFixed(1)),
      }));
      assert.ok(elapsedSec < 120, `${b} candidate 3-trial elapsed_us sum ${elapsedSec.toFixed(1)}s >= 120s`);
      assert.ok(wallSecSum > 0 && wallSecSum < 120, `${b} candidate 3-trial wall time ${wallSecSum.toFixed(1)}s >= 120s`);
      assert.ok(medianCv <= 0.20, `${b} median scenario cv=${medianCv.toFixed(4)} > 0.20`);
    }
  });
}
