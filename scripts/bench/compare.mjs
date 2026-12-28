#!/usr/bin/env node
// Compares two commits on a representative set of skilj's `#[ignore]`d
// benchmarks (issue #190, docs/performance.md "Comparing two commits"):
//
//   DATABASE_URL=postgres://... node scripts/bench/compare.mjs \
//     --baseline <rev> --candidate <rev> [--trials 3] [--rounds 2]
//
// Each commit is checked out in a git worktree and its benchmark binaries
// are built in release mode first; build time is recorded, never measured.
// Then every trial runs each benchmark on both commits, alternating which
// commit goes first, each run on the database the benchmark recreates for
// itself. Every run must finish with the scenarios and operation counts it
// was asked for, or the comparison fails; the throughput deltas it reports
// are informational and fail nothing.
//
// Output (default target/bench-compare/<timestamp>): raw/*.jsonl, the
// benchmarks' records; logs/*.log, their output; summary.json and
// summary.md. With GITHUB_STEP_SUMMARY set, summary.md is appended there.
//
// The same script compares one commit on two Postgres servers (issue
// #208, docs/performance.md "Comparing two Postgres servers"):
//
//   node scripts/bench/compare.mjs --baseline-image postgres:18.6-alpine \
//     --candidate-image postgres:19-alpine --trials 3
//
// It starts both servers itself from local images (never pulling), with
// identical durable and pinned settings, or takes two servers the caller
// runs from SKILJ_BENCH_BASELINE_URL and SKILJ_BENCH_CANDIDATE_URL. The
// benchmark binaries are built once from the checkout, without a
// worktree, and every run also records the server's statistics
// (skilj_test_support::bench::ServerStats).

import { spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { appendFileSync, copyFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { cpus, platform, release, totalmem } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { compare, compareServers, parseRecords, toMarkdown, validateRun } from './report.mjs';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');

/**
 * The representative set: independent and shared hot tags, snapshot-backed
 * decisions, the inbound paths a bridge uses, and projection catch-up.
 * `env` narrows a benchmark to these scenarios; `scenarios` is what each
 * run must then have recorded, once per round.
 */
export const BENCHMARKS = {
  command_throughput: {
    package: 'skilj',
    test: 'command_throughput',
    env: { SKILJ_BENCH_WORKLOADS: 'spread,ind-hot,hot,hot-snap', SKILJ_BENCH_WORKERS: '8' },
    scenarios: ['spread/8w', 'ind-hot/8w', 'hot/8w', 'hot-snap/8w'],
  },
  command_batch: {
    package: 'skilj',
    test: 'command_throughput',
    env: { SKILJ_BENCH_WORKLOADS: 'spread,ind-hot,hot,hot-snap', SKILJ_BENCH_WORKERS: '0', SKILJ_BENCH_BATCH: '8' },
    scenarios: [
      'spread/1w/8c', 'spread/8w/8c',
      'ind-hot/1w/8c', 'ind-hot/8w/8c',
      'hot/1w/8c', 'hot/8w/8c',
      'hot-snap/1w/8c', 'hot-snap/8w/8c',
    ],
  },
  command_instances: {
    package: 'skilj',
    test: 'command_throughput',
    env: {
      SKILJ_BENCH_WORKLOADS: 'spread,ind-hot,hot,hot-snap',
      SKILJ_BENCH_WORKERS: '8',
      SKILJ_BENCH_INSTANCES: '2',
      SKILJ_BENCH_LATENCY_MS: '1',
    },
    scenarios: ['spread/8w', 'ind-hot/8w', 'hot/8w', 'hot-snap/8w'],
  },
  command_multi: {
    package: 'skilj',
    test: 'command_throughput',
    env: { SKILJ_BENCH_WORKLOADS: 'multi' },
    scenarios: ['multi/8bc/1w', 'multi/8bc/8w'],
  },
  command_options: {
    package: 'skilj',
    test: 'command_throughput',
    env: {
      SKILJ_BENCH_WORKLOADS: 'spread-idem,spread-blind,spread-sync',
      SKILJ_BENCH_WORKERS: '8',
    },
    scenarios: ['spread-idem/8w', 'spread-blind/8w', 'spread-sync/8w'],
  },
  inbound_throughput: {
    package: 'skilj',
    test: 'inbound_throughput',
    env: { SKILJ_BENCH_KINDS: 'external,trigger' },
    scenarios: ['external/1p', 'external/8p', 'trigger/1p', 'trigger/8p'],
  },
  inbound_batch: {
    package: 'skilj',
    test: 'inbound_throughput',
    env: { SKILJ_BENCH_KINDS: 'external-batch' },
    scenarios: ['external-batch/1p', 'external-batch/8p'],
  },
  projection_catch_up_throughput: {
    package: 'skilj-core',
    test: 'async_projection_catch_up_throughput',
    env: { SKILJ_BENCH_SCENARIOS: 'total,per-account,both,partitioned' },
    scenarios: ['total', 'per-account', 'both', 'partitioned'],
  },
  projection_instances: {
    package: 'skilj-core',
    test: 'async_projection_catch_up_throughput',
    env: { SKILJ_BENCH_SCENARIOS: 'partitioned,partitioned-2i,partitioned-4i' },
    scenarios: ['partitioned', 'partitioned-2i', 'partitioned-4i'],
  },
  peer_notify_bench: {
    package: 'skilj',
    test: 'peer_notify_bench',
    env: {},
    scenarios: ['peer-0sub', 'peer-1sub', 'peer-4sub'],
  },
  graphql_bench: {
    package: 'skilj',
    test: 'graphql_bench',
    env: {},
    scenarios: [
      'submit-command/1c', 'submit-command/8c',
      'projection/1c', 'projection/8c',
      'entities/1c', 'entities/8c',
    ],
  },
  agent_bench: {
    package: 'skilj',
    test: 'agent_bench',
    features: ['mcp'],
    env: {},
    scenarios: [
      'tools-list/1c', 'tools-list/8c',
      'tools-call/1c', 'tools-call/8c',
    ],
  },
  tag_read_bench: {
    package: 'skilj',
    test: 'tag_read_bench',
    env: {},
    scenarios: ['tags/short', 'tags/short-2-customers', 'tags/hot', 'tags/hot-after', 'tags/short-after',
      'items/short', 'items/hot-latest', 'items/hot-latest-all', 'items/hot-after'],
  },
  blob_storage_bench: {
    package: 'skilj-core',
    test: 'blob_storage_bench',
    env: {},
    scenarios: ['get-32mib', 'put-32mib'],
  },
  cross_context_route_bench: {
    package: 'skilj-core',
    test: 'cross_context_route_bench',
    env: {},
    scenarios: ['single-200', 'concurrent-4x200', 'single-event-tick'],
  },
  temporal_ack_bench: {
    package: 'skilj-temporal',
    test: 'temporal_ack_bench',
    env: {},
    scenarios: ['page-50', 'page-1'],
    postgres: false,
  },
  kafka_commit_bench: {
    package: 'skilj-kafka',
    test: 'kafka_commit_bench',
    env: {},
    scenarios: ['batched-4p', 'single-off'],
    postgres: false,
  },
};
// The test binary is named after its file; the projection benchmark's test
// function is not, and opt-in presets reuse `command_throughput`,
// `inbound_throughput`, and `projection_catch_up_throughput`.
export const BINARY = {
  command_throughput: 'command_throughput',
  command_batch: 'command_throughput',
  command_instances: 'command_throughput',
  command_multi: 'command_throughput',
  command_options: 'command_throughput',
  inbound_throughput: 'inbound_throughput',
  inbound_batch: 'inbound_throughput',
  projection_catch_up_throughput: 'projection_catch_up_throughput',
  projection_instances: 'projection_catch_up_throughput',
  peer_notify_bench: 'peer_notify_bench',
  graphql_bench: 'graphql_bench',
  agent_bench: 'agent_bench',
  tag_read_bench: 'tag_read_bench',
  blob_storage_bench: 'blob_storage_bench',
  cross_context_route_bench: 'cross_context_route_bench',
  temporal_ack_bench: 'temporal_ack_bench',
  kafka_commit_bench: 'kafka_commit_bench',
};

const usesPostgres = benchmark => BENCHMARKS[benchmark]?.postgres !== false;

/**
 * What each mode runs unless --benchmarks says otherwise. Two-commit weekly
 * comparisons run the fast, stable Postgres-only set covering the core command,
 * inbound, projection, GraphQL, MCP agent, and cross-context route surfaces,
 * while server comparisons stay on the four PostgreSQL-focused benchmarks by
 * default.
 */
export const DEFAULT_BENCHMARKS = {
  commits: [
    'command_throughput',
    'command_options',
    'inbound_throughput',
    'inbound_batch',
    'projection_catch_up_throughput',
    'projection_instances',
    'graphql_bench',
    'agent_bench',
    'cross_context_route_bench',
  ],
  servers: ['command_throughput', 'inbound_throughput', 'projection_catch_up_throughput', 'tag_read_bench'],
};

/** The application_name every benchmark connection carries (bench::APPLICATION_NAME). */
export const APPLICATION_NAME = 'skilj-bench';

/** Settings that must be on for every run of a server comparison. */
const DURABLE = ['fsync', 'synchronous_commit', 'full_page_writes'];

/**
 * Settings that must be equal on both servers of a comparison: the ones
 * whose defaults changed between majors, and the ones that shape what is
 * measured. `io_workers` stands for the effective I/O worker count.
 */
export const PINNED = ['jit', 'default_toast_compression', 'io_method', 'io_workers', 'shared_buffers',
  'max_connections', 'wal_level', 'wal_compression', 'wal_keep_size'];

const USAGE = `usage: node scripts/bench/compare.mjs --baseline <rev> --candidate <rev> [options]
       node scripts/bench/compare.mjs --baseline-image <image> --candidate-image <image> [options]
       SKILJ_BENCH_BASELINE_URL=... SKILJ_BENCH_CANDIDATE_URL=... node scripts/bench/compare.mjs [options]

  Two commits on DATABASE_URL, or the checkout on two Postgres servers: two
  local images the script starts and removes (never pulled), or two
  dedicated servers the caller runs, from the environment so credentials
  stay off the command line. The role needs superuser for the WAL figures.

  --trials <n>              trials per side (default 3; fewer gives no verdict)
  --rounds <n>              measured rounds per run (SKILJ_BENCH_ROUNDS, default 2)
  --commands <n>            commands per command_throughput scenario (default 800)
  --benchmarks <a,b>        subset of: ${Object.keys(BENCHMARKS).join(', ')}
                            (default: ${DEFAULT_BENCHMARKS.commits.join(', ')} for commits,
                            ${DEFAULT_BENCHMARKS.servers.join(', ')} for servers)
  --baseline-env K=V        extra environment for the baseline's runs (repeatable)
  --candidate-env K=V       extra environment for the candidate's runs (repeatable),
                            e.g. SKILJ_BENCH_SLOWDOWN_US=1000 for a known slowdown
  --require-durable         SKILJ_BENCH_REQUIRE_DURABLE=1, and fail unless every run
                            reports fsync, synchronous_commit and full_page_writes on
  --allow-embedded          run without DATABASE_URL, on the embedded server
  --run-timeout <minutes>   per benchmark run (default 20; 60 comparing servers)
  --out <dir>               output directory (default target/bench-compare/<timestamp>)
  --target-dir <dir>        Cargo target directory for the builds
                            (default target/bench-compare/build)
  --binaries <dir>          use <dir>/<baseline|candidate>/<binary> (commits) or
                            <dir>/<binary> (servers) instead of building;
                            --baseline/--candidate are then only labels

  Comparing servers:
  --baseline-label <text>   name of the baseline in the report (default the image or redacted URL)
  --candidate-label <text>  likewise for the candidate
  --io-workers <n>          I/O workers on both started servers (default 3): io_workers on 18,
                            io_min_workers = io_max_workers on 19 and later
  --tag-events <n>          history size of tag_read_bench (SKILJ_BENCH_EVENTS, default 1000000)
  --no-lock-pass            skip the untimed command_throughput run per side and trial with
                            deadlock_timeout=1ms that reads pg_stat_lock (19 and later)
  --allow-same-version      compare two servers that report the same server_version_num`;

export function parseArgs(argv, env = process.env) {
  const options = {
    trials: 3, rounds: 2, commands: 800,
    baselineEnv: {}, candidateEnv: {}, requireDurable: false, allowEmbedded: false,
    ioWorkers: 3, lockPass: true, allowSameVersion: false, images: {}, labels: {},
  };
  const value = (i, name) => {
    if (i >= argv.length) throw new Error(`${name} needs a value\n\n${USAGE}`);
    return argv[i];
  };
  const pair = (text, name) => {
    const eq = text.indexOf('=');
    if (eq < 1) throw new Error(`${name} takes K=V, got ${text}`);
    return [text.slice(0, eq), text.slice(eq + 1)];
  };
  const count = (text, name) => {
    const n = Number(text);
    if (!Number.isInteger(n) || n < 1) throw new Error(`${name} takes a positive whole number, got ${text}`);
    return n;
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    switch (arg) {
      case '--baseline': options.baseline = value(++i, arg); break;
      case '--candidate': options.candidate = value(++i, arg); break;
      case '--baseline-image': options.images.baseline = value(++i, arg); break;
      case '--candidate-image': options.images.candidate = value(++i, arg); break;
      case '--baseline-label': options.labels.baseline = value(++i, arg); break;
      case '--candidate-label': options.labels.candidate = value(++i, arg); break;
      case '--trials': options.trials = count(value(++i, arg), arg); break;
      case '--rounds': options.rounds = count(value(++i, arg), arg); break;
      case '--commands': options.commands = count(value(++i, arg), arg); break;
      case '--run-timeout': options.runTimeout = count(value(++i, arg), arg); break;
      case '--io-workers': options.ioWorkers = count(value(++i, arg), arg); break;
      case '--tag-events': options.tagEvents = count(value(++i, arg), arg); break;
      case '--benchmarks': {
        options.benchmarks = value(++i, arg).split(',').filter(Boolean);
        const unknown = options.benchmarks.filter(b => !BENCHMARKS[b]);
        if (unknown.length) throw new Error(`unknown benchmark(s) ${unknown.join(', ')}\n\n${USAGE}`);
        break;
      }
      case '--baseline-env': { const [k, v] = pair(value(++i, arg), arg); options.baselineEnv[k] = v; break; }
      case '--candidate-env': { const [k, v] = pair(value(++i, arg), arg); options.candidateEnv[k] = v; break; }
      case '--require-durable': options.requireDurable = true; break;
      case '--allow-embedded': options.allowEmbedded = true; break;
      case '--no-lock-pass': options.lockPass = false; break;
      case '--allow-same-version': options.allowSameVersion = true; break;
      case '--out': options.out = resolve(value(++i, arg)); break;
      case '--target-dir': options.targetDir = resolve(value(++i, arg)); break;
      case '--binaries': options.binaries = resolve(value(++i, arg)); break;
      case '-h': case '--help': options.help = true; break;
      default: throw new Error(`unknown argument ${arg}\n\n${USAGE}`);
    }
  }
  if (options.help) return options;
  const commits = options.baseline !== undefined || options.candidate !== undefined;
  const images = options.images.baseline !== undefined || options.images.candidate !== undefined;
  const urls = { baseline: env.SKILJ_BENCH_BASELINE_URL, candidate: env.SKILJ_BENCH_CANDIDATE_URL };
  const anyUrl = Boolean(urls.baseline || urls.candidate);
  if ([commits, images, anyUrl].filter(Boolean).length > 1) {
    throw new Error('--baseline/--candidate, --baseline-image/--candidate-image and ' +
      `SKILJ_BENCH_BASELINE_URL/SKILJ_BENCH_CANDIDATE_URL are exclusive: choose one\n\n${USAGE}`);
  }
  if (images) {
    if (!options.images.baseline || !options.images.candidate) {
      throw new Error(`--baseline-image and --candidate-image go together\n\n${USAGE}`);
    }
    options.mode = 'images';
  } else if (anyUrl) {
    if (!urls.baseline || !urls.candidate) {
      throw new Error(`SKILJ_BENCH_BASELINE_URL and SKILJ_BENCH_CANDIDATE_URL go together\n\n${USAGE}`);
    }
    options.mode = 'urls';
    options.urls = urls;
  } else {
    if (!options.baseline || !options.candidate) throw new Error(`--baseline and --candidate are required\n\n${USAGE}`);
    options.mode = 'commits';
  }
  const servers = options.mode !== 'commits';
  options.benchmarks ??= servers ? DEFAULT_BENCHMARKS.servers : DEFAULT_BENCHMARKS.commits;
  options.runTimeout ??= servers ? 60 : 20;
  if (servers) {
    const nonPostgres = options.benchmarks.filter(b => !usesPostgres(b));
    if (nonPostgres.length) {
      throw new Error(`benchmark(s) ${nonPostgres.join(', ')} do not use Postgres and cannot run when comparing servers\n\n${USAGE}`);
    }
    // Every server run must be durable; the comparison checks the settings itself.
    options.requireDurable = true;
    for (const side of ['baseline', 'candidate']) {
      options.labels[side] ??= options.mode === 'images' ? options.images[side] : redact(urls[side]);
    }
  } else {
    for (const flag of ['tagEvents']) {
      if (options[flag] !== undefined) throw new Error(`--tag-events applies to comparing servers only\n\n${USAGE}`);
    }
  }
  return options;
}

/**
 * Refuses two URLs for the same server and database: comparing a server
 * with itself would compare nothing, and would run both sides' benchmarks
 * into one database.
 */
export function checkUrls(urls) {
  const key = url => {
    let parsed;
    try {
      parsed = new URL(url);
    } catch {
      throw new Error(`a server URL is not a URL: ${redact(url)}`);
    }
    return `${parsed.hostname}:${parsed.port || '5432'}/${decodeURIComponent(parsed.pathname.replace(/^\//, '')) || 'postgres'}`;
  };
  if (key(urls.baseline) === key(urls.candidate)) {
    throw new Error(`SKILJ_BENCH_BASELINE_URL and SKILJ_BENCH_CANDIDATE_URL name the same server and database (${key(urls.baseline)})`);
  }
}

function run(command, args, opts = {}) {
  const result = spawnSync(command, args, { encoding: 'utf8', maxBuffer: 1 << 28, ...opts });
  if (result.error) throw new Error(`${command} ${args.join(' ')}: ${result.error.message}`);
  if (result.status !== 0) {
    throw new Error(`${command} ${args.join(' ')} exited ${result.status}\n${result.stderr}`);
  }
  return result.stdout.trim();
}

/**
 * Builds the benchmark binaries of `tree` (a worktree, or the checkout
 * itself) with `--release` and copies them into `bin`.
 */
export function buildBinaries(tree, label, options, bin, runner = run) {
  mkdirSync(bin, { recursive: true });
  const targets = options.benchmarks.map(b => BENCHMARKS[b]);
  for (const pkg of new Set(targets.map(t => t.package))) {
    const tests = options.benchmarks.filter(b => BENCHMARKS[b].package === pkg);
    const binaries = [...new Set(tests.map(b => BINARY[b]))];
    const features = [...new Set(tests.flatMap(b => BENCHMARKS[b].features ?? []))];
    const out = runner('cargo', ['test', '--release', '-p', pkg,
      ...(features.length ? ['--features', features.join(',')] : []),
      ...binaries.flatMap(name => ['--test', name]), '--no-run', '--message-format=json-render-diagnostics'], {
      cwd: tree, env: { ...process.env, CARGO_TARGET_DIR: options.targetDir }, stdio: ['ignore', 'pipe', 'inherit'],
    });
    for (const line of out.split('\n')) {
      if (!line.startsWith('{')) continue;
      const message = JSON.parse(line);
      const name = message.target?.name;
      if (message.reason === 'compiler-artifact' && message.executable && binaries.includes(name)) {
        // Copied out at once: the next commit's build may reuse the path.
        copyFileSync(message.executable, join(bin, name));
      }
    }
  }
  for (const binary of new Set(options.benchmarks.map(b => BINARY[b]))) {
    if (!existsSync(join(bin, binary))) throw new Error(`${label}: the build produced no ${binary} binary`);
  }
}

/** Builds `side`'s benchmark binaries at `commit` and copies them into `bin`. */
function build(side, commit, options, work) {
  const tree = join(work, 'src', side);
  rmSync(tree, { recursive: true, force: true });
  run('git', ['-C', ROOT, 'worktree', 'add', '--detach', '--force', tree, commit]);
  // The workspace commits no Cargo.lock. Starting both commits from the
  // same one keeps a dependency release published between their builds
  // from becoming a difference between them.
  const lock = join(ROOT, 'Cargo.lock');
  if (existsSync(lock)) copyFileSync(lock, join(tree, 'Cargo.lock'));
  const started = Date.now();
  const bin = join(work, 'bin', side);
  buildBinaries(tree, `${side}: building ${commit}`, options, bin);
  return {
    tree,
    bin,
    build_seconds: (Date.now() - started) / 1000,
    rustc: run('rustc', ['-V'], { cwd: tree }),
    cargo_lock_sha256: createHash('sha256').update(readFileSync(join(tree, 'Cargo.lock'))).digest('hex'),
  };
}

/**
 * The checkout's benchmark binaries for a server comparison: built once,
 * from ROOT itself (no worktree), or taken from --binaries.
 */
function buildCheckout(options, work, runner = run) {
  if (options.binaries) return { bin: options.binaries, build_seconds: 0, rustc: null };
  const started = Date.now();
  const bin = join(work, 'bin', 'checkout');
  buildBinaries(ROOT, 'the checkout', options, bin);
  const lock = join(ROOT, 'Cargo.lock');
  return {
    bin,
    build_seconds: (Date.now() - started) / 1000,
    rustc: runner('rustc', ['-V'], { cwd: ROOT }),
    commit: runner('git', ['-C', ROOT, 'rev-parse', 'HEAD']),
    dirty: runner('git', ['-C', ROOT, 'status', '--porcelain']) !== '',
    cargo_lock_sha256: existsSync(lock) ? createHash('sha256').update(readFileSync(lock)).digest('hex') : null,
  };
}

/** Waits `ms` milliseconds without blocking, so a signal handler can run meanwhile. */
function sleep(ms) {
  return new Promise(done => setTimeout(done, ms));
}

/**
 * Runs `command` like spawnSync, but without blocking the event loop, so
 * the SIGINT/SIGTERM handlers of a server comparison can run while a
 * benchmark does. `onChild` gets the child process as soon as it exists.
 * Resolves to `{ stdout, stderr, status, signal, error }`; `error` is set
 * when the command could not start or ran past `timeout` (ms).
 */
function spawnAsync(command, args, { timeout, onChild, ...opts } = {}) {
  return new Promise(done => {
    const child = spawn(command, args, { ...opts, stdio: ['ignore', 'pipe', 'pipe'] });
    onChild?.(child);
    const out = { stdout: [], stderr: [] };
    child.stdout.on('data', chunk => out.stdout.push(chunk));
    child.stderr.on('data', chunk => out.stderr.push(chunk));
    let error;
    const timer = timeout ? setTimeout(() => {
      error = new Error(`timed out after ${timeout / 60_000} min`);
      child.kill('SIGKILL');
    }, timeout) : null;
    child.on('error', e => { error ??= e; });
    child.on('close', (status, signal) => {
      if (timer) clearTimeout(timer);
      done({
        stdout: Buffer.concat(out.stdout).toString('utf8'), stderr: Buffer.concat(out.stderr).toString('utf8'),
        status, signal, error,
      });
    });
  });
}

/**
 * A benchmark's output with secrets taken out before it is written to
 * logs/: skilj prints a once-only superadmin bootstrap secret when a
 * database has no superadmin yet, which every fresh benchmark database is.
 */
export function redactLog(text) {
  return text.replace(/(bootstrap secret[^:\n]*: )\S+/g, '$1<redacted>');
}

/** The `-c` settings a started server runs with, for its major version. */
export function serverFlags(major, ioWorkers) {
  const settings = [
    'fsync=on', 'synchronous_commit=on', 'full_page_writes=on',
    'shared_buffers=512MB', 'max_connections=200',
    // Defaults that changed between 18 and 19, pinned to one value on both.
    'jit=off', 'default_toast_compression=lz4',
    // Keeps every scenario's WAL readable for pg_walinspect after checkpoints.
    'wal_keep_size=4GB',
  ];
  if (major >= 18) settings.push('io_method=worker');
  if (major >= 19) settings.push(`io_min_workers=${ioWorkers}`, `io_max_workers=${ioWorkers}`);
  else if (major === 18) settings.push(`io_workers=${ioWorkers}`);
  return settings.flatMap(setting => ['-c', setting]);
}

/**
 * Starts the two servers of an image comparison. `runner(command, args)`
 * returns a command's stdout and throws when it fails; compare.test.mjs
 * injects one, so the steps are tested without Docker. Images are never
 * pulled: a missing one fails before anything starts. Returns the
 * servers and a `stop()` that removes every container started, which the
 * caller runs on success, on failure and on a signal. `onStop(stop)` gets
 * that function before the first container starts, so a signal while the
 * servers start removes them too.
 */
export async function startServers({ images, ioWorkers, stamp, readyTimeoutMs = 120_000, pollMs = 500, onStop },
  runner = run) {
  const started = [];
  const stop = () => {
    while (started.length) {
      const name = started.pop();
      try {
        runner('docker', ['rm', '-f', name]);
      } catch (e) {
        console.error(`removing ${name}: ${e.message}`);
      }
    }
  };
  onStop?.(stop);
  const servers = {};
  try {
    for (const side of ['baseline', 'candidate']) {
      try {
        runner('docker', ['image', 'inspect', '--format', '{{.Id}}', images[side]]);
      } catch {
        throw new Error(`${side} image ${images[side]} is not a local image (docker images lists them; ` +
          'this script never pulls)');
      }
    }
    for (const side of ['baseline', 'candidate']) {
      const image = images[side];
      const versionText = runner('docker', ['run', '--rm', '--pull', 'never', image, 'postgres', '--version']);
      const major = Number(/(\d+)(?:\.\d+)?/.exec(versionText.replace(/^[^0-9]*/, ''))?.[1]);
      if (!Number.isInteger(major)) throw new Error(`${image}: cannot read the major version from ${versionText}`);
      const [id, digests] = runner('docker', ['image', 'inspect', '--format', '{{.Id}} {{json .RepoDigests}}', image])
        .split(' ');
      const name = `skilj-bench-${side}-${stamp}`;
      // Tracked before the run: Docker can create the container and then
      // fail to start it (a port already bound), and it must still go.
      started.push(name);
      runner('docker', ['run', '-d', '--pull', 'never', '--name', name, '-p', '127.0.0.1::5432', '--shm-size=1g',
        '-e', 'POSTGRES_PASSWORD=postgres', image, 'postgres', ...serverFlags(major, ioWorkers)]);
      const port = Number(runner('docker', ['port', name, '5432/tcp']).split('\n')[0].split(':').pop());
      servers[side] = {
        image, image_id: id, repo_digests: JSON.parse(digests ?? '[]'), major, version: versionText.trim(),
        container: name, port, url: `postgres://postgres:postgres@127.0.0.1:${port}/postgres`,
      };
    }
    for (const server of Object.values(servers)) {
      // Ready inside the container (the entrypoint's init server listens
      // on no TCP port, so this is the real one), then from the host.
      const deadline = Date.now() + readyTimeoutMs;
      const attempt = async (args, what) => {
        for (;;) {
          try {
            runner(...args);
            return;
          } catch (e) {
            if (Date.now() > deadline) throw new Error(`${server.container}: ${what} not ready: ${e.message}`);
            await sleep(pollMs);
          }
        }
      };
      await attempt(['docker', ['exec', server.container, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres']], 'Postgres');
      await attempt([process.execPath, ['-e', `require('net').connect(${server.port}, '127.0.0.1')` +
        `.on('connect', () => process.exit(0)).on('error', () => process.exit(1))`]], 'the published port');
    }
  } catch (e) {
    stop();
    throw e;
  }
  return { servers, stop };
}

/** The effective I/O worker count a complete record's settings show. */
export function ioWorkersOf(postgres) {
  if (postgres.io_workers !== undefined) return postgres.io_workers;
  if (postgres.io_min_workers === undefined && postgres.io_max_workers === undefined) return undefined;
  return postgres.io_min_workers === postgres.io_max_workers
    ? postgres.io_min_workers : `${postgres.io_min_workers}-${postgres.io_max_workers}`;
}

/** The pinned settings of a complete record, the I/O workers folded into one. */
export function pinnedOf(postgres) {
  return Object.fromEntries(PINNED.map(name => [name, name === 'io_workers' ? ioWorkersOf(postgres) : postgres[name]]));
}

/**
 * Checks a server comparison's run against the other side's and against
 * what a started server was given: durable settings on, the pinned
 * settings equal on both sides (and as pinned for started servers), two
 * different server versions unless allowed. Returns the problems.
 * `seen` keeps each side's first settings between calls.
 */
export function checkServerSettings(side, postgres, seen, options) {
  const problems = [];
  for (const name of DURABLE) {
    if (postgres[name] !== 'on') problems.push(`${side}: ${name}=${postgres[name]}, a server comparison needs on`);
  }
  const pinned = pinnedOf(postgres);
  if (options.mode === 'images') {
    const expected = { jit: 'off', default_toast_compression: 'lz4' };
    if (postgres.io_method !== undefined) {
      Object.assign(expected, { io_method: 'worker', io_workers: String(options.ioWorkers) });
    }
    for (const [name, value] of Object.entries(expected)) {
      if (pinned[name] !== value) problems.push(`${side}: ${name}=${pinned[name]}, the server was started with ${value}`);
    }
  }
  if (!seen[side]) seen[side] = { pinned, version: postgres.server_version_num, postgres };
  for (const name of PINNED) {
    if (pinned[name] !== seen[side].pinned[name]) {
      problems.push(`${side}: ${name} changed between runs, ${seen[side].pinned[name]} then ${pinned[name]}`);
    }
  }
  const other = seen[side === 'baseline' ? 'candidate' : 'baseline'];
  if (other) {
    const [b, c] = side === 'baseline' ? [pinned, other.pinned] : [other.pinned, pinned];
    for (const name of PINNED) {
      if (b[name] !== c[name]) problems.push(`${name} differs between the servers: baseline ${b[name]}, candidate ${c[name]}`);
    }
    if (!options.allowSameVersion && postgres.server_version_num === other.version) {
      problems.push(`both servers report server_version_num ${other.version}; pass --allow-same-version to compare them`);
    }
  }
  return problems;
}

/**
 * One benchmark run of one side in one trial. Returns its records, or
 * throws. `onChild` gets the benchmark's process, so a signal can stop it.
 */
async function runOnce({ side, benchmark, trial, prepared, options, work, lockPass = false, seen = {}, onChild }) {
  const spec = BENCHMARKS[benchmark];
  const label = lockPass ? `lock-${side}-t${trial}` : `${side}-${benchmark}-t${trial}`;
  const record = join(work, 'raw', `${label}.jsonl`);
  rmSync(record, { force: true });
  const servers = options.mode !== 'commits';
  const rounds = lockPass ? 1 : options.rounds;
  const env = {
    ...process.env,
    ...spec.env,
    SKILJ_BENCH_RECORD: record,
    SKILJ_BENCH_ROUNDS: String(rounds),
    SKILJ_BENCH_COMMANDS: String(options.commands),
    // The benchmark's sessions name themselves, so ServerStats can tell
    // its own connections in other databases from anyone else's.
    PGAPPNAME: APPLICATION_NAME,
    ...(options.requireDurable && spec.postgres !== false ? { SKILJ_BENCH_REQUIRE_DURABLE: '1' } : {}),
    ...(servers ? {
      DATABASE_URL: prepared.url,
      SKILJ_BENCH_SERVER_STATS: '1',
      ...(benchmark === 'tag_read_bench' && options.tagEvents ? { SKILJ_BENCH_EVENTS: String(options.tagEvents) } : {}),
    } : {}),
    ...(lockPass ? { SKILJ_BENCH_LOCK_PASS: '1', PGOPTIONS: '-c deadlock_timeout=1ms' } : {}),
    ...(side === 'baseline' ? options.baselineEnv : options.candidateEnv),
  };
  const started = Date.now();
  const result = await spawnAsync(join(prepared.bin, BINARY[benchmark]),
    ['--ignored', '--exact', spec.test, '--nocapture', '--test-threads=1'], {
      cwd: servers ? join(ROOT, spec.package) : prepared.tree ? join(prepared.tree, spec.package) : work,
      env, timeout: options.runTimeout * 60_000, onChild,
    });
  const log = redactLog(`${result.stdout ?? ''}\n--- stderr ---\n${result.stderr ?? ''}`);
  writeFileSync(join(work, 'logs', `${label}.log`), log);
  const seconds = ((Date.now() - started) / 1000).toFixed(1);
  if (result.error) throw new Error(`${label}: ${result.error.message} after ${seconds} s (see logs/${label}.log)`);
  if (result.status !== 0) throw new Error(`${label}: exited ${result.status ?? result.signal} (see logs/${label}.log)`);
  if (/^skipping:/m.test(log)) throw new Error(`${label}: the benchmark skipped (see logs/${label}.log)`);
  // With --nocapture the benchmark's own output splits `test <name> ...`
  // from its `ok`, so the harness's summary line is what says it ran.
  if (!/^test result: ok\. 1 passed;/m.test(result.stdout ?? '')) {
    throw new Error(`${label}: the benchmark test did not run (see logs/${label}.log)`);
  }
  const records = existsSync(record) ? parseRecords(readFileSync(record, 'utf8')) : [];
  const problems = validateRun(records, {
    benchmark,
    recordBenchmark: BINARY[benchmark],
    scenarios: spec.scenarios,
    rounds,
  });
  const postgres = records.find(r => r.kind === 'complete')?.environment?.postgres ?? {};
  if (servers) {
    problems.push(...checkServerSettings(side, postgres, seen, options).map(p => `${benchmark}: ${p}`));
    if (lockPass && postgres.deadlock_timeout !== '1') {
      problems.push(`${benchmark}: deadlock_timeout=${postgres.deadlock_timeout}ms, the lock pass needs 1ms (did PGOPTIONS reach the benchmark?)`);
    }
  } else if (options.requireDurable && spec.postgres !== false) {
    for (const name of DURABLE) {
      if (postgres[name] !== 'on') problems.push(`${benchmark}: ${name}=${postgres[name]}, --require-durable needs on`);
    }
  }
  if (problems.length) throw new Error(`${label}:\n  ${problems.join('\n  ')}`);
  if (servers && postgres.application_name !== undefined && postgres.application_name !== APPLICATION_NAME) {
    console.warn(`${label}: the benchmark's sessions are named ${postgres.application_name}, not ${APPLICATION_NAME} ` +
      '(does the URL set application_name?): its own connections in other databases count as outside activity');
  }
  console.log(`${label}: ${records.length - 1} scenarios in ${seconds} s`);
  return records;
}

function environment(options) {
  return {
    runner: process.env.RUNNER_NAME ? `${process.env.RUNNER_NAME} (${process.env.RUNNER_OS ?? '?'})` : null,
    cpus: cpus().length,
    cpu_model: cpus()[0]?.model ?? 'unknown',
    memory_kb: Math.round(totalmem() / 1024),
    os: `${platform()} ${release()}`,
    node: process.version,
    database: options.mode !== 'commits' ? 'two servers, below'
      : !options.benchmarks.some(usesPostgres) ? 'none'
      : process.env.DATABASE_URL ? redact(process.env.DATABASE_URL) : 'embedded',
    database_memory: 'not measured',
  };
}

function redact(url) {
  try {
    const parsed = new URL(url);
    if (parsed.password) parsed.password = '***';
    return parsed.toString();
  } catch {
    return 'unparseable';
  }
}

/**
 * Runs every trial: each benchmark once per side, alternating which side
 * goes first, and in a server comparison with a lock pass, one untimed
 * command_throughput run per side after both sides' timed runs.
 */
async function runTrials(sides, options, work, onChild) {
  const runs = { baseline: {}, candidate: {} };
  const lockRuns = { baseline: [], candidate: [] };
  const seen = {};
  const lockPass = options.mode !== 'commits' && options.lockPass && options.benchmarks.includes('command_throughput');
  for (let trial = 1; trial <= options.trials; trial++) {
    // Alternating which side runs first spreads warm caches, a
    // growing server and the runner's drift over both.
    const order = trial % 2 ? ['baseline', 'candidate'] : ['candidate', 'baseline'];
    for (const side of order) {
      for (const benchmark of options.benchmarks) {
        const records = await runOnce({ side, benchmark, trial, prepared: sides[side], options, work, seen, onChild });
        (runs[side][benchmark] ??= []).push({ trial, records });
      }
    }
    if (lockPass) {
      for (const side of order) {
        const records = await runOnce({ side, benchmark: 'command_throughput', trial, prepared: sides[side], options,
          work, lockPass: true, seen, onChild });
        lockRuns[side].push({ trial, records });
      }
    }
  }
  return { runs, lockRuns: lockPass ? lockRuns : null };
}

export async function main(argv = process.argv.slice(2), runner = run) {
  const options = parseArgs(argv);
  if (options.help) {
    console.log(USAGE);
    return 0;
  }
  const servers = options.mode !== 'commits';
  if (!servers && options.benchmarks.some(usesPostgres)
    && !process.env.DATABASE_URL && !options.allowEmbedded && !options.binaries) {
    throw new Error('DATABASE_URL is not set: compare on a dedicated Postgres, or pass --allow-embedded');
  }
  if (options.mode === 'urls') checkUrls(options.urls);
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  const work = options.out ?? join(ROOT, 'target', 'bench-compare', stamp);
  options.targetDir ??= join(ROOT, 'target', 'bench-compare', 'build');
  mkdirSync(join(work, 'raw'), { recursive: true });
  mkdirSync(join(work, 'logs'), { recursive: true });

  const sides = {};
  const report = {
    mode: options.mode, trials: options.trials, rounds: options.rounds, environment: environment(options),
    status: 'running',
  };
  const finish = (status, error) => {
    report.status = status;
    if (error) report.error = error;
    writeFileSync(join(work, 'summary.json'), JSON.stringify(report, null, 2) + '\n');
  };
  let stopServers = () => {};
  // The benchmark running now, if any: a signal stops it with the servers.
  let child = null;
  const onChild = c => {
    child = c;
    c.on('close', () => { if (child === c) child = null; });
  };
  // Comparing servers, SIGINT and SIGTERM stop the running benchmark and
  // remove the started containers before exiting. The handlers go in
  // after the build: the build blocks the event loop, so a handler could
  // not run during it, and would only take away the default exit. The
  // trials and the servers' start wait without blocking, so from then on
  // a signal is handled at once.
  const onSignal = signal => {
    child?.kill('SIGTERM');
    stopServers();
    finish('failed', `interrupted by ${signal}`);
    process.exit(signal === 'SIGINT' ? 130 : 143);
  };
  let handling = false;
  const handleSignals = () => {
    handling = true;
    process.on('SIGINT', onSignal);
    process.on('SIGTERM', onSignal);
  };
  try {
    if (servers) {
      // Built before any server starts: the build is never measured, and
      // an idle server would only wait.
      const checkout = buildCheckout(options, work, runner);
      report.checkout = {
        commit: checkout.commit ?? null, dirty: checkout.dirty ?? null, rustc: checkout.rustc,
        build_seconds: checkout.build_seconds, cargo_lock_sha256: checkout.cargo_lock_sha256 ?? null,
      };
      report.lock_pass_settings = options.lockPass && options.benchmarks.includes('command_throughput')
        ? { deadlock_timeout: '1ms', rounds: 1, benchmark: 'command_throughput' } : null;
      let urls;
      handleSignals();
      if (options.mode === 'images') {
        const started = await startServers({
          images: options.images, ioWorkers: options.ioWorkers, stamp, onStop: stop => { stopServers = stop; },
        }, runner);
        urls = started.servers;
        for (const side of ['baseline', 'candidate']) console.log(`${side}: ${urls[side].image} on port ${urls[side].port}`);
      } else {
        urls = { baseline: { url: options.urls.baseline }, candidate: { url: options.urls.candidate } };
      }
      for (const side of ['baseline', 'candidate']) {
        const server = urls[side];
        sides[side] = { bin: checkout.bin, url: server.url };
        report[side] = {
          label: options.labels[side], env: side === 'baseline' ? options.baselineEnv : options.candidateEnv,
          ...(options.mode === 'images' ? {
            image: server.image, image_id: server.image_id, repo_digests: server.repo_digests,
            version: server.version, io_workers: options.ioWorkers,
            flags: serverFlags(server.major, options.ioWorkers).filter(f => f !== '-c'),
          } : { url: redact(server.url) }),
        };
      }
    } else {
      const commits = options.binaries ? null : Object.fromEntries(
        ['baseline', 'candidate'].map(side => [
          side,
          run('git', ['-C', ROOT, 'rev-parse', '--verify', `${options[side]}^{commit}`]),
        ]),
      );
      for (const side of ['baseline', 'candidate']) {
        const rev = options[side];
        if (options.binaries) {
          sides[side] = { commit: rev, bin: join(options.binaries, side), tree: null };
        } else {
          const commit = commits[side];
          const same = side === 'candidate' && commit === sides.baseline.commit;
          console.log(`${side}: ${rev} = ${commit}${same ? ' (same commit as the baseline: reusing its build)' : ''}`);
          sides[side] = { commit, ...(same ? { ...sides.baseline } : build(side, commit, options, work)) };
          sides[side].commit = commit;
        }
        report[side] = {
          commit: sides[side].commit, rev, env: side === 'baseline' ? options.baselineEnv : options.candidateEnv,
          rustc: sides[side].rustc, build_seconds: sides[side].build_seconds,
          cargo_lock_sha256: sides[side].cargo_lock_sha256,
        };
      }
    }

    const { runs, lockRuns } = await runTrials(sides, options, work, onChild);
    const benchmarks = Object.fromEntries(options.benchmarks.map(b => [b, BENCHMARKS[b]]));
    Object.assign(report, compare(runs, benchmarks, {}));
    Object.assign(report, compareServers(runs, lockRuns, benchmarks));
    const nonComparable = report.benchmarks.filter(b => !b.comparable).map(b => b.benchmark);
    finish('ok');
    const markdown = toMarkdown(report);
    writeFileSync(join(work, 'summary.md'), markdown);
    if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, markdown);
    console.log(`\n${markdown}\nWritten to ${work}`);
    if (nonComparable.length) {
      console.error(`non-comparable benchmark versions: ${nonComparable.join(', ')}`);
      return 2;
    }
    return 0;
  } catch (e) {
    finish('failed', e.message);
    throw e;
  } finally {
    stopServers();
    if (handling) {
      process.off('SIGINT', onSignal);
      process.off('SIGTERM', onSignal);
    }
    for (const side of Object.values(sides)) {
      if (side.tree && existsSync(side.tree)) {
        spawnSync('git', ['-C', ROOT, 'worktree', 'remove', '--force', side.tree]);
      }
    }
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    process.exitCode = await main();
  } catch (e) {
    console.error(`bench compare failed: ${e.message}`);
    process.exitCode = 1;
  }
}
