import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { spawnSync } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(HERE, '..');
function selection(group) {
  const result = spawnSync('bash', ['-c',
    'HERE="$1"; source "$HERE/ci-test-targets.sh"; ci_test_targets "$2" || exit; printf "%s\\n" "$test_app_docs" "${test_args[@]}"',
    'bash', HERE, group], { encoding: 'utf8' });
  assert.equal(result.status, 0, result.stderr);
  const [docs, ...args] = result.stdout.trim().split('\n');
  return { docs: docs === 'true', args };
}
// What the stub `cargo generate` does, for these tests only: copies the
// template, drops what cargo-generate.toml's [conditional] ignores for the
// --define domain=..., fills {{project-name}} and {{crate_name}}, and renders
// the template's `{% if domain == ".." %}`/`{% else %}`/`{% endif %}` with
// Liquid's whitespace control - the subset templates/skilj-template uses.
const STUB_GENERATE = String.raw`
import { cpSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
const args = process.argv.slice(2);
if (args.includes('--version')) { console.log('cargo-generate 0.0.0-stub'); process.exit(0); }
const value = flag => args[args.indexOf(flag) + 1];
const domain = (args.find(arg => arg.startsWith('domain=')) ?? 'domain=rust').slice('domain='.length);
const name = value('--name');
const out = join(value('--destination'), name);
const template = value('--path');
mkdirSync(out, { recursive: true });
cpSync(template, out, { recursive: true });
const config = readFileSync(join(template, 'cargo-generate.toml'), 'utf8');
rmSync(join(out, 'cargo-generate.toml'));
for (const [, when, list] of config.matchAll(/\[conditional\.'domain == "(\w+)"'\]\s*ignore = \[([^\]]*)\]/g)) {
  if (when !== domain) continue;
  for (const [, path] of list.matchAll(/"([^"]+)"/g)) rmSync(join(out, path), { recursive: true, force: true });
}
const render = text => {
  const parts = text.split(/(\{%-?\s*.*?\s*-?%\})/);
  let result = '';
  const keep = [true];
  for (let i = 0; i < parts.length; i += 1) {
    let part = parts[i];
    if (i % 2 === 0) {
      if (parts[i - 1]?.endsWith('-%}')) part = part.replace(/^\s+/, '');
      if (parts[i + 1]?.startsWith('{%-')) part = part.replace(/\s+$/, '');
      if (keep.every(Boolean)) result += part;
      continue;
    }
    const tag = /\{%-?\s*(.*?)\s*-?%\}/.exec(part)[1];
    const test = /^if domain == "(\w+)"$/.exec(tag);
    if (test) keep.push(test[1] === domain);
    else if (tag === 'else') keep.push(!keep.pop());
    else if (tag === 'endif') keep.pop();
    else throw new Error('stub cargo generate: no tag ' + part);
  }
  return result.replaceAll('{{project-name}}', name).replaceAll('{{crate_name}}', name.replaceAll('-', '_'));
};
const walk = dir => readdirSync(dir).flatMap(entry => statSync(join(dir, entry)).isDirectory()
  ? walk(join(dir, entry)) : [join(dir, entry)]);
for (const file of walk(out)) writeFileSync(file, render(readFileSync(file, 'utf8')));
`;

function fixture(t) {
  const dir = mkdtempSync(join(tmpdir(), 'skilj-ci-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const bin = join(dir, 'bin');
  mkdirSync(bin);
  writeFileSync(join(dir, 'generate.mjs'), STUB_GENERATE);
  writeFileSync(join(bin, 'cargo'), `#!/usr/bin/env bash
if [[ "$1" == generate ]]; then
  [[ -z "\${FAKE_NO_GENERATE:-}" ]] || { echo "error: no such command: \\\`generate\\\`" >&2; exit 101; }
  exec node "$STUB_GENERATE" "\${@:2}"
fi
printf '%s\\n' "$*" >> "$CAPTURE"
printf '%s\\n' "target=$CARGO_TARGET_DIR" >> "$CAPTURE"
printf '%s\\n' "\${FAKE_TEST_OUTPUT:-tests passed}"
if [[ "$*" == 'build --bin server' && -n "\${FAKE_SERVER:-}" ]]; then
  mkdir -p "$CARGO_TARGET_DIR/debug"
  cp "$FAKE_SERVER" "$CARGO_TARGET_DIR/debug/server"
fi
if [[ " $* " == *" --doc "* ]]; then exit "\${FAKE_DOC_STATUS:-0}"; fi
exit "\${FAKE_TEST_STATUS:-0}"
`, { mode: 0o755 });
  writeFileSync(join(bin, 'pg_isready'), '#!/usr/bin/env bash\nexit 0\n', { mode: 0o755 });
  writeFileSync(join(dir, 'template-doctor'), `#!/usr/bin/env bash
printf '%s\\n' "template-doctor $1" >> "$CAPTURE"
`, { mode: 0o755 });
  writeFileSync(join(bin, 'psql'), `#!/usr/bin/env bash
printf '%s\\n' "psql $*" >> "$CAPTURE"
if [[ "$*" == *'SHOW server_version_num'* ]]; then
  echo "\${FAKE_POSTGRES_VERSION:-150019}"
  exit "\${FAKE_VERSION_STATUS:-0}"
fi
if [[ "$*" == *'CREATE DATABASE'* ]]; then exit "\${FAKE_CREATE_STATUS:-0}"; fi
if [[ "$*" == *'SELECT 1'* && "\${FAKE_POSTGRES_DOWN:-0}" == 1 ]]; then exit 1; fi
echo 1
`, { mode: 0o755 });
  return { dir, env: { ...process.env, PATH: `${bin}:${process.env.PATH}`,
    CAPTURE: join(dir, 'args'), CI_TEST_LOG: join(dir, 'tests.log'), CI_POSTGRES_TIMEOUT: '1',
    TEMPLATE_DOCTOR: join(dir, 'template-doctor'), STUB_GENERATE: join(dir, 'generate.mjs') } };
}
function run(script, args, env) {
  return spawnSync('bash', [join(HERE, script), ...args], { cwd: ROOT, env, encoding: 'utf8' });
}

test('test shards cover every Cargo integration target exactly once and preserve doctests', () => {
  const result = spawnSync('cargo', ['metadata', '--no-deps', '--format-version', '1'], { cwd: ROOT, encoding: 'utf8' });
  assert.equal(result.status, 0, result.stderr);
  const metadata = JSON.parse(result.stdout);
  const app = metadata.packages.find(p => p.name === 'skilj');
  const expected = app.targets.filter(t => t.kind.includes('test')).map(t => t.name).sort();
  const appShard = selection('app');
  const business = selection('business');
  const targetNames = args => args.flatMap((arg, i) => arg === '--test' ? [args[i + 1]] : []);
  const selected = [...targetNames(appShard.args), ...targetNames(business.args)].sort();
  assert.deepEqual(selected, expected);
  assert.equal(new Set(selected).size, selected.length);
  assert.ok(appShard.args.includes('--lib') && appShard.args.includes('--bins') && appShard.args.includes('--examples'));
  assert.ok(appShard.args.includes('local,mcp') && business.args.includes('local,mcp'));
  assert.equal(appShard.docs, true);
  assert.equal(business.docs, false);
  // Every other crate, including future members, stays in the libraries shard.
  assert.deepEqual(selection('libraries').args, ['--workspace', '--exclude', 'skilj']);
  assert.deepEqual(selection('all').args, ['--workspace']);
});

test('building a shard does not probe Postgres and emits Cargo timings', t => {
  const { env } = fixture(t);
  const result = run('ci-test.sh', ['--build-only'], { ...env, CI_TEST_GROUP: 'business' });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(readFileSync(env.CAPTURE, 'utf8').split('\n')[0],
    'test --locked -p skilj --features local,mcp --test graphql_business_surfaces --no-run --timings');
  assert.doesNotMatch(result.stdout, /preflight/);
});

test('shards preserve the skip guard and a test failure survives successful doctests', t => {
  const { env } = fixture(t);
  const skipped = run('ci-test.sh', [], { ...env, CI_TEST_GROUP: 'business', FAKE_TEST_OUTPUT: 'skipping: unavailable service' });
  assert.equal(skipped.status, 1, skipped.stdout + skipped.stderr);
  assert.match(skipped.stdout, /one or more tests silently skipped/);
  const failed = run('ci-test.sh', [], { ...env, CI_TEST_GROUP: 'app', FAKE_TEST_STATUS: '7', FAKE_DOC_STATUS: '0' });
  assert.equal(failed.status, 7);
  assert.match(readFileSync(env.CAPTURE, 'utf8'), /test --locked -p skilj --features local,mcp --doc --no-fail-fast -- --nocapture/);
  const passed = run('ci-test.sh', [], { ...env, CI_TEST_GROUP: 'app' });
  assert.equal(passed.status, 0, passed.stderr);
});

// The skip guard above only sees a skip that says so. A test whose setup
// turns an error into `None` without a `skipping:` line passes against a
// database that never migrated, and a migration failing is the code under
// test failing, not a missing service: it fails the test, never skips it
// (docs/architecture.md §166).
test('test setup never skips silently, and never skips a failed migration', () => {
  const sources = [];
  const walk = dir => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.name === 'target' || entry.name.startsWith('.')) continue;
      const path = join(dir, entry.name);
      if (entry.isDirectory()) walk(path);
      else if (entry.name.endsWith('.rs')) sources.push(path);
    }
  };
  for (const entry of readdirSync(ROOT, { withFileTypes: true })) {
    if (entry.isDirectory() && entry.name.startsWith('skilj')) walk(join(ROOT, entry.name));
  }
  const forbidden = [
    [/migrate\([^)]*\)\s*\.await\s*\.(ok|is_ok)\(\)/, 'a migration result turned into a skip'],
    [/skipping: migrating/, 'a failed migration reported as a skip'],
    [/connect\([^)]*\)\s*\.await\s*\.ok\(\)\?/, 'a failed connection skipped without a skipping: line'],
  ];
  const offences = [];
  for (const path of sources) {
    const text = readFileSync(path, 'utf8');
    for (const [pattern, what] of forbidden) {
      if (pattern.test(text)) offences.push(`${path.slice(ROOT.length + 1)}: ${what}`);
    }
  }
  assert.ok(sources.length > 100, `only ${sources.length} Rust files found`);
  assert.deepEqual(offences, []);
});

test('unknown test groups fail before probing services', t => {
  const { env } = fixture(t);
  const result = run('ci-test.sh', [], { ...env, CI_TEST_GROUP: 'typo' });
  assert.equal(result.status, 2);
  assert.match(result.stderr, /unknown CI_TEST_GROUP/);
});

test('Postgres compatibility selects existing whole binaries without brokers or doctests', () => {
  assert.deepEqual(selection('postgres'), { docs: false, args: ['-p', 'skilj', '-p', 'skilj-core',
    '--test', 'startup_bounded_contexts', '--test', 'conformance',
    '--test', 'sync_projections', '--test', 'async_projections',
    '--test', 'decrypt_on_read', '--test', 'blind_tags', '--test', 'tag_indexed_events', '--test', 'scoping_tags_plans'] });
});

test('compatibility requires an explicit major even for build-only, before probing services', t => {
  const { env } = fixture(t);
  for (const major of ['', 'bogus', '15; exit 0', '015']) {
    const result = run('ci-test.sh', ['--build-only'], {
      ...env, CI_TEST_GROUP: 'postgres', CI_POSTGRES_MAJOR: major,
    });
    assert.equal(result.status, 2, result.stdout + result.stderr);
    assert.match(result.stdout, /FATAL:.*CI_POSTGRES_MAJOR/);
  }
  assert.throws(() => readFileSync(env.CAPTURE, 'utf8'), /ENOENT/);
});

test('compatibility proves the actual server major on setup and test runs', t => {
  const { env } = fixture(t);
  for (const major of ['15', '18', '19']) {
    for (const args of [['--setup-only'], []]) {
      const result = run('ci-test.sh', args, { ...env, CI_TEST_GROUP: 'postgres',
        CI_POSTGRES_MAJOR: major, FAKE_POSTGRES_VERSION: `${major}0019` });
      assert.equal(result.status, 0, result.stdout + result.stderr);
      assert.match(result.stdout, new RegExp(`verified Postgres ${major}`));
    }
  }
  assert.match(readFileSync(env.CAPTURE, 'utf8'), /test --locked -p skilj -p skilj-core --test startup_bounded_contexts.*--test tag_indexed_events.*--test scoping_tags_plans.*--nocapture/);
});

test('wrong, unreadable or malformed server versions fail before database writes or tests', t => {
  const { env } = fixture(t);
  for (const settings of [
    { FAKE_POSTGRES_VERSION: '170011' }, { FAKE_POSTGRES_VERSION: 'unknown' },
    { FAKE_POSTGRES_VERSION: '150019\n180006' }, { FAKE_VERSION_STATUS: '3' },
  ]) {
    const result = run('ci-test.sh', [], { ...env, CI_TEST_GROUP: 'postgres',
      CI_POSTGRES_MAJOR: '15', ...settings });
    assert.equal(result.status, 1, result.stdout + result.stderr);
    assert.match(result.stdout, /FATAL:.*(expected Postgres|cannot read)/);
  }
  assert.doesNotMatch(readFileSync(env.CAPTURE, 'utf8'), /CREATE DATABASE|^test /m);
});

test('unavailable compatibility server fails without invoking the local fallback', t => {
  const { env } = fixture(t);
  const result = run('ci-test.sh', ['--setup-only'], { ...env, CI_TEST_GROUP: 'postgres',
    CI_POSTGRES_MAJOR: '15', CI_POSTGRES_HOST: '127.0.0.1', CI_POSTGRES_PORT: '1',
    FAKE_POSTGRES_DOWN: '1' });
  assert.equal(result.status, 1, result.stdout + result.stderr);
  assert.match(result.stdout, /refusing fallback/);
  assert.doesNotMatch(result.stdout, /\[postgres-local\]/);
});

test('compatibility preserves setup, test-exit and no-skip failures', t => {
  const { env } = fixture(t);
  for (const [settings, status] of [
    [{ FAKE_CREATE_STATUS: '4' }, 1],
    [{ FAKE_TEST_STATUS: '7' }, 7],
    [{ FAKE_TEST_OUTPUT: 'test prefix skipping: unavailable Postgres' }, 1],
  ]) {
    const result = run('ci-test.sh', [], { ...env, CI_TEST_GROUP: 'postgres',
      CI_POSTGRES_MAJOR: '15', ...settings });
    assert.equal(result.status, status, result.stdout + result.stderr);
  }
});

test('the required test check includes every compatibility job (15, 18, 19)', () => {
  const workflow = readFileSync(join(ROOT, '.github/workflows/ci.yml'), 'utf8');
  assert.match(workflow, /postgres: \[15, 18, 19\]/);
  assert.match(workflow, /image: postgres:\$\{\{ matrix.postgres \}\}-alpine/);
  assert.match(workflow, /CI_POSTGRES_MAJOR: \$\{\{ matrix.postgres \}\}/);
  assert.match(workflow, /needs: \[test-suites, postgres-compatibility\]/);
  assert.match(workflow, /POSTGRES_RESULT: \$\{\{ needs.postgres-compatibility.result \}\}/);
  assert.match(workflow, /test "\$RESULT" = success && test "\$POSTGRES_RESULT" = success/);
});

test('template preparation keeps the cached target and removes stale generated sources', t => {
  const { dir, env } = fixture(t);
  const cache = join(dir, 'template');
  mkdirSync(join(cache, 'build'), { recursive: true });
  writeFileSync(join(cache, 'build', 'keep'), 'cached artifacts');
  let result = run('check-template.sh', ['--prepare-only', '--cache-dir', cache], env);
  assert.equal(result.status, 0, result.stderr);
  writeFileSync(join(cache, 'app', 'src', 'stale.rs'), 'old source');
  result = run('check-template.sh', ['--prepare-only', '--cache-dir', cache], env);
  assert.equal(result.status, 0, result.stderr);
  assert.throws(() => readFileSync(join(cache, 'app', 'src', 'stale.rs')), /ENOENT/);
  assert.equal(readFileSync(join(cache, 'build', 'keep'), 'utf8'), 'cached artifacts');
  assert.match(readFileSync(join(cache, 'app', 'Cargo.toml'), 'utf8'), /name = "template-check"/);
  result = run('check-template.sh', ['--prepared', '--no-run', '--cache-dir', cache], env);
  assert.equal(result.status, 0, result.stderr);
  const calls = readFileSync(env.CAPTURE, 'utf8');
  assert.match(calls, /test --no-default-features --test wallet_fixture/);
  assert.match(calls, /check --all-targets --no-default-features/);
  assert.ok(calls.includes(`target=${join(cache, 'build')}`));
});

test('the toml variant is generated and built in directories of its own, never the rust ones', t => {
  const { dir, env } = fixture(t);
  const cache = join(dir, 'template');
  let result = run('check-template.sh', ['--prepare-only', '--cache-dir', cache], env);
  assert.equal(result.status, 0, result.stderr);
  mkdirSync(join(cache, 'build'), { recursive: true });
  writeFileSync(join(cache, 'build', 'keep'), 'rust artifacts');
  result = run('check-template.sh', ['--no-run', '--domain', 'toml', '--cache-dir', cache], env);
  assert.equal(result.status, 0, result.stdout + result.stderr);
  assert.match(result.stdout, /check-template: OK \(toml, not run\)/);
  const app = join(cache, 'app-toml');
  for (const file of ['build.rs', 'src/wallet.skilj.toml', 'src/wallet/mod.rs']) {
    assert.ok(readFileSync(join(app, file), 'utf8').length > 0, file);
  }
  assert.throws(() => readFileSync(join(app, 'src', 'wallet.rs')), /ENOENT/);
  const manifest = readFileSync(join(app, 'Cargo.toml'), 'utf8');
  assert.match(manifest, /\n\[build-dependencies\]\n[^\[]*\nskilj-codegen = "[^"]+"\n/);
  assert.doesNotMatch(manifest, /\{%|\{\{/);
  const calls = readFileSync(env.CAPTURE, 'utf8');
  assert.ok(calls.includes(`target=${join(cache, 'build-toml')}`));
  assert.ok(!calls.includes(`target=${join(cache, 'build')}\n`));
  // The rust variant's project and build directory are left alone.
  assert.equal(readFileSync(join(cache, 'build', 'keep'), 'utf8'), 'rust artifacts');
  assert.ok(readFileSync(join(cache, 'app', 'src', 'wallet.rs'), 'utf8').length > 0);
  assert.doesNotMatch(readFileSync(join(cache, 'app', 'Cargo.toml'), 'utf8'), /build-dependencies/);
  // Without --cache-dir, too: the temporary directory's app-toml and target-toml.
  result = run('check-template.sh', ['--no-run', '--domain', 'toml'], env);
  assert.equal(result.status, 0, result.stdout + result.stderr);
  assert.match(readFileSync(env.CAPTURE, 'utf8'), /target=[^\n]*\/target-toml\n/);
});

test('template-generate.sh without cargo-generate says how to install it', t => {
  const { dir, env } = fixture(t);
  const result = run('template-generate.sh', ['rust', join(dir, 'app')], { ...env, FAKE_NO_GENERATE: '1' });
  assert.notEqual(result.status, 0);
  const version = readFileSync(join(HERE, 'template-generate.sh'), 'utf8').match(/^CARGO_GENERATE_VERSION=(\S+)$/m)[1];
  assert.match(result.stderr, new RegExp(`cargo install cargo-generate --locked --version ${version.replaceAll('.', '\\.')}`));
  assert.equal(run('template-generate.sh', ['yaml', join(dir, 'app')], env).status, 2);
});

// A workflow's jobs by name, each the text of its block under `jobs:`.
function workflowJobs(workflow) {
  const jobs = new Map();
  const body = workflow.slice(workflow.indexOf('\njobs:\n'));
  for (const chunk of body.split(/\n(?=  [a-z][a-z0-9-]*:\n)/).slice(1)) {
    jobs.set(/^  ([a-z][a-z0-9-]*):/.exec(chunk)[1], chunk);
  }
  return jobs;
}

test('CI installs the pinned cargo-generate in exactly the jobs that generate the template', () => {
  const workflow = readFileSync(join(ROOT, '.github/workflows/ci.yml'), 'utf8');
  const version = readFileSync(join(HERE, 'template-generate.sh'), 'utf8').match(/^CARGO_GENERATE_VERSION=(\S+)$/m)[1];
  const jobs = workflowJobs(workflow);
  const installing = [...jobs].filter(([, text]) => /tool: cargo-generate@/.test(text)).map(([name]) => name).sort();
  assert.deepEqual(installing, ['agent-guide-solutions', 'check-template', 'check-template-docker']);
  for (const name of installing) assert.match(jobs.get(name), new RegExp(`tool: cargo-generate@${version.replaceAll('.', '\\.')}\\n`), name);
  // Both variants, in the template job and the Docker job.
  assert.match(jobs.get('check-template'), /check-template\.sh --prepared --domain toml --cache-dir target\/template-check/);
  assert.match(jobs.get('check-template'), /target\/template-check\/app-toml -> \.\.\/build-toml/);
  assert.match(jobs.get('agent-guide-solutions'), /target\/template-check\/app-toml -> \.\.\/build-toml/);
  assert.match(jobs.get('check-template-docker'), /check-template-docker\.sh --domain toml/);
});

test('eval tasks: the variants each runs on, and a reference solution for each', () => {
  const eval_ = join(HERE, 'agent-guides', 'eval');
  const result = spawnSync('bash', ['-c',
    'source "$1/lib.sh"; for task in $(eval_tasks); do echo "$task" $(eval_variants "$task") "$(basename "$(eval_solution "$task" toml)")"; done',
    'bash', eval_], { encoding: 'utf8' });
  assert.equal(result.status, 0, result.stderr);
  const rows = result.stdout.trim().split('\n').map(line => line.split(' '));
  const both = rows.filter(row => row.includes('toml')).map(([task]) => task).sort();
  assert.deepEqual(both, ['add-command', 'attach-document', 'evolve-event', 'second-context', 'sensitive-field',
    'unique-email', 'wallet-statement']);
  const rustOnly = rows.filter(row => !row.includes('toml')).map(([task]) => task).sort();
  assert.deepEqual(rustOnly, ['import-model', 'retry-idempotent', 'temporal-activity']);
  const solutions = readdirSync(join(eval_, 'solutions'));
  for (const [task] of rows) assert.ok(solutions.includes(`${task}.patch`), `${task}.patch`);
  for (const file of solutions.filter(name => name.endsWith('.toml.patch'))) {
    assert.ok(both.includes(file.replace('.toml.patch', '')), `${file} is of a task that runs on rust only`);
  }
  // A task on both variants has a toml patch, except one whose patch touches
  // no file the variants differ in.
  for (const [task, ...rest] of rows.filter(row => row.includes('toml'))) {
    if (rest.at(-1) === `${task}.toml.patch`) continue;
    const patch = readFileSync(join(eval_, 'solutions', `${task}.patch`), 'utf8');
    assert.doesNotMatch(patch, /^\+\+\+ b\/(src\/wallet\.rs|build\.rs|Cargo\.toml)$/m, `${task} needs a .toml.patch`);
  }
});

test('template domain test failure stops before builds and server startup', t => {
  const { env } = fixture(t);
  const result = run('check-template.sh', ['--no-run'], { ...env, FAKE_TEST_STATUS: '17' });
  assert.equal(result.status, 17, result.stdout + result.stderr);
  const calls = readFileSync(env.CAPTURE, 'utf8');
  assert.match(calls, /test --no-default-features --test wallet_fixture/);
  assert.ok(!calls.includes('check --all-targets') && !calls.includes('build --bin server'));
});

for (const domain of ['rust', 'toml']) test(`Docker cache arguments stay intact and the generated workspace contains only template dependencies (${domain})`, t => {
  const { dir, env } = fixture(t);
  const cargo = spawnSync('bash', ['-c', 'command -v cargo'], { encoding: 'utf8' });
  assert.equal(cargo.status, 0, cargo.stderr);
  const metadataPath = join(dir, 'docker-metadata.json');
  const argsPath = join(dir, 'docker-args');
  writeFileSync(join(dir, 'bin', 'docker'), `#!/usr/bin/env bash
case "$1" in
  buildx)
    printf '%s\\n' "$@" > "$DOCKER_ARGS"
    "$REAL_CARGO" metadata --no-deps --offline --format-version 1 > "$DOCKER_METADATA"
    ;;
  run) echo 'DATABASE_URL is required'; exit 1 ;;
  rmi) exit 0 ;;
  *) echo "unexpected Docker command: $*" >&2; exit 2 ;;
esac
`, { mode: 0o755 });
  const cache = `type=local,dest=${join(dir, 'cache with spaces')},mode=max`;
  const result = run('check-template-docker.sh', ['--domain', domain, '--cache-to', cache], {
    ...env, REAL_CARGO: cargo.stdout.trim(), DOCKER_ARGS: argsPath, DOCKER_METADATA: metadataPath,
  });
  assert.equal(result.status, 0, result.stdout + result.stderr);
  const args = readFileSync(argsPath, 'utf8').trim().split('\n');
  assert.deepEqual(args.slice(0, 5), ['buildx', 'build', '--load', '--cache-to', cache]);
  const metadata = JSON.parse(readFileSync(metadataPath, 'utf8'));
  const names = metadata.packages.map(p => p.name);
  for (const name of ['template-check', 'skilj', 'skilj-core', 'skilj-graphql', 'skilj-rest', 'skilj-test-fixture', 'skilj-mcp']) assert.ok(names.includes(name), name);
  assert.ok(!names.includes('skilj-kafka') && !names.includes('skilj-temporal'));
  // The toml variant's build-dependency resolves to the copied workspace too.
  assert.equal(names.includes('skilj-codegen'), domain === 'toml');
  if (domain === 'toml') {
    const app = metadata.packages.find(p => p.name === 'template-check');
    const codegen = app.dependencies.find(d => d.name === 'skilj-codegen');
    assert.equal(codegen.kind, 'build');
    assert.match(codegen.path, /skilj-workspace\/skilj-codegen$/);
  }
});

for (const [label, failures, message, expectedAttempts, status] of [
  ['recovers from an HTTP 504 download failure', 1, 'local Postgres: HTTP status server error (504 Gateway Timeout) for url (https://github.com/test)', 2, 0],
  ['stops after three HTTP 504 download failures', 3, 'local Postgres: HTTP status server error (504 Gateway Timeout) for url (https://github.com/test)', 3, 1],
  ['does not retry an application failure', 1, 'registration rejected', 1, 1],
  ['does not retry an HTTP 404 download failure', 1, 'local Postgres: HTTP status client error (404 Not Found) for url (https://github.com/test)', 1, 1],
]) {
  test(`template startup ${label}`, t => {
    const { dir, env } = fixture(t);
    const attempts = join(dir, 'attempts');
    const server = join(dir, 'server');
    writeFileSync(server, `#!/usr/bin/env node
const fs = require('node:fs');
const count = Number(fs.existsSync(process.env.ATTEMPTS) ? fs.readFileSync(process.env.ATTEMPTS, 'utf8') : 0) + 1;
fs.writeFileSync(process.env.ATTEMPTS, String(count));
if (count <= Number(process.env.FAILURES)) {
  console.error('error: ' + process.env.FAILURE_MESSAGE);
  process.exit(1);
}
// A new data directory, as local mode's embedded backend creates on 19.
fs.mkdirSync(process.env.SKILJ_LOCAL_DATA_DIR, { recursive: true });
fs.writeFileSync(process.env.SKILJ_LOCAL_DATA_DIR + '/PG_VERSION', '19\\n');
process.on('SIGINT', () => process.exit(0));
console.log('export DEPOSIT=deposit WITHDRAW=withdraw');
console.log('  curl $DEPOSIT');
console.log('  curl $WITHDRAW');
setInterval(() => {}, 1000);
`, { mode: 0o755 });
    writeFileSync(join(dir, 'bin', 'curl'), `#!/usr/bin/env bash
if [[ "$1" == deposit ]]; then echo '{"accepted":true}'; else echo '{"rejectionKind":"insufficient_funds"}'; fi
`, { mode: 0o755 });
    const result = run('check-template.sh', [], {
      ...env, FAKE_SERVER: server, ATTEMPTS: attempts, FAILURES: String(failures), FAILURE_MESSAGE: message,
    });
    assert.equal(result.status, status, result.stdout + result.stderr);
    assert.equal(Number(readFileSync(attempts, 'utf8')), expectedAttempts);
    if (status === 0) {
      assert.match(result.stdout, /quickstart ran: deposit accepted, overdraft rejected; doctor ran/);
      // The doctor without a database before the run, and on its data after.
      assert.match(readFileSync(env.CAPTURE, 'utf8'), /build --bin doctor[\s\S]*template-doctor --static[\s\S]*template-doctor --local/);
    }
    else assert.match(result.stderr, /the server exited before it was ready/);
  });
}

test('every image a container test names is pulled before the test run', () => {
  const listed = new Set(readFileSync(join(HERE, 'ci-pull-images.sh'), 'utf8')
    .match(/^IMAGES=\(\n([\s\S]*?)^\)/m)[1].split('\n')
    .map(line => line.trim()).filter(line => line && !line.startsWith('#')));
  const sources = spawnSync('git', ['grep', '-l', 'GenericImage::new', '--', '*.rs'],
    { cwd: ROOT, encoding: 'utf8' }).stdout.trim().split('\n').filter(Boolean);
  assert.ok(sources.length > 0, 'no test names an image with GenericImage::new');
  const named = [];
  for (const file of sources) {
    const source = readFileSync(join(ROOT, file), 'utf8');
    for (const [, name, tag] of source.matchAll(/GenericImage::new\(\s*"([^"]+)",\s*([^)\s]+)\s*\)/g)) {
      // A tag given as a constant of the same file: `const S3MOCK_VERSION: &str = "4.11.0";`.
      const value = tag.startsWith('"') ? tag.slice(1, -1)
        : source.match(new RegExp(`const ${tag}: &str = "([^"]+)"`))?.[1];
      assert.ok(value, `${file}: can't read the tag ${tag} of ${name}`);
      named.push(`${name}:${value}`);
    }
  }
  for (const image of named) assert.ok(listed.has(image), `${image} isn't in scripts/ci-pull-images.sh`);

  const workflow = readFileSync(join(ROOT, '.github/workflows/ci.yml'), 'utf8');
  const suites = workflow.slice(workflow.indexOf('\n  test-suites:'), workflow.indexOf('\n  postgres-compatibility:'));
  const pull = suites.indexOf('run: bash scripts/ci-pull-images.sh');
  assert.ok(pull > 0, 'the test-suites job no longer pulls the images');
  assert.ok(pull < suites.indexOf('run: bash scripts/ci-test.sh\n'), 'the images are pulled after the tests ran');
});

// A job's steps, each the text from its `- name:` or `- uses:` line.
function jobSteps(job) {
  return job.split(/\n(?=      - (?:name|uses): )/).slice(1);
}

// A step's `run: |` block, de-indented, and its `env:` entries.
function stepRun(step) {
  const lines = step.split('\n');
  const start = lines.findIndex(line => line === '        run: |');
  assert.ok(start >= 0, `no run block in ${step.split('\n')[0]}`);
  const block = [];
  for (const line of lines.slice(start + 1)) {
    if (line !== '' && !line.startsWith('          ')) break;
    block.push(line.slice(10));
  }
  return block.join('\n').trimEnd() + '\n';
}
function stepEnv(step) {
  const lines = step.split('\n');
  const start = lines.findIndex(line => line === '        env:');
  const env = {};
  if (start < 0) return env;
  for (const line of lines.slice(start + 1)) {
    const entry = /^          ([A-Z_]+): (.*)$/.exec(line);
    if (!entry) break;
    env[entry[1]] = entry[2];
  }
  return env;
}

test('benchmarks.yml: two commits on a pinned 19 minor, server mode only on dispatch', () => {
  const workflow = readFileSync(join(ROOT, '.github/workflows/benchmarks.yml'), 'utf8');
  const jobs = workflowJobs(workflow);
  assert.deepEqual([...jobs.keys()], ['compare', 'compare-servers']);
  const compare = jobs.get('compare');
  const servers = jobs.get('compare-servers');

  // (a) Every Postgres image tag pins a minor; the two-commit server is 19.0.
  const tags = workflow.match(/\bpostgres:\d[\w.-]*/g);
  for (const tag of tags) assert.match(tag, /^postgres:\d+\.\d+(-alpine)?$/, tag);
  assert.ok(!tags.some(tag => tag.startsWith('postgres:17')), 'a postgres:17 image is left');
  assert.match(compare, /-e POSTGRES_PASSWORD=postgres postgres:19\.0 \\\n/);

  // (b) The mode input, and which job each mode runs.
  assert.match(workflow, /\n      mode:\n        description: [^\n]+\n        type: choice\n        options:\n          - commits\n          - servers\n        default: commits\n/);
  assert.match(compare, /\n    if: inputs\.mode != 'servers'\n/);
  assert.match(servers, /\n    if: inputs\.mode == 'servers'\n/);
  assert.match(compare, /\n    timeout-minutes: 150\n/);
  assert.match(servers, /\n    timeout-minutes: 240\n/);

  // (c) Each job refuses the other mode's inputs, before it compares.
  const foreign = {
    compare: ['BASELINE_IMAGE', 'CANDIDATE_IMAGE', 'TAG_EVENTS'],
    'compare-servers': ['BASELINE', 'CANDIDATE', 'CANDIDATE_ENV'],
  };
  const inputOf = name => name.toLowerCase();
  for (const [name, vars] of Object.entries(foreign)) {
    const steps = jobSteps(jobs.get(name));
    const check = steps.findIndex(step => step.startsWith('      - name: Check inputs\n'));
    const compareStep = steps.findIndex(step => step.startsWith('      - name: Compare\n'));
    assert.ok(check >= 0 && check < compareStep, `${name} checks its inputs before comparing`);
    assert.match(steps[check], /\n        shell: bash\n/, name);
    assert.deepEqual(Object.keys(stepEnv(steps[check])).sort(), [...vars].sort(), name);
    const block = stepRun(steps[check]);
    assert.ok(!block.includes('${{'), `${name}'s check uses its env only`);
    const runCheck = env => spawnSync('bash', ['--noprofile', '--norc', '-eo', 'pipefail', '-c', block], {
      encoding: 'utf8', env: { PATH: process.env.PATH, ...Object.fromEntries(vars.map(v => [v, ''])), ...env },
    });
    const clean = runCheck({});
    assert.equal(clean.status, 0, clean.stdout + clean.stderr);
    for (const v of vars) {
      const result = runCheck({ [v]: 'x' });
      assert.notEqual(result.status, 0, `${name} accepts ${v}`);
      assert.match(result.stdout + result.stderr, new RegExp(`::error::${inputOf(v)} applies`), v);
    }
    const all = runCheck(Object.fromEntries(vars.map(v => [v, 'x'])));
    assert.notEqual(all.status, 0);
    for (const v of vars) assert.match(all.stdout, new RegExp(`::error::${inputOf(v)} applies`), v);
  }

  // (d) Server mode pulls before it compares, and writes outside the checkout.
  const serverSteps = jobSteps(servers);
  const pull = serverSteps.findIndex(step => step.startsWith('      - name: Pull images\n'));
  const run = serverSteps.findIndex(step => /\n        run: \|\n[^]*--baseline-image/.test(step));
  assert.ok(pull >= 0 && pull < run, 'the images are pulled before the comparison');
  assert.match(stepRun(serverSteps[pull]), /docker pull "\$image"/);
  const command = stepRun(serverSteps[run]);
  assert.match(command, /--out "\$RUNNER_TEMP\/bench-compare"\n/);
  assert.doesNotMatch(servers, /\n            bench-compare\//);

  // (d2) The comparison's command and the defaults that feed it.
  for (const arg of ['--baseline-image "$BASELINE_IMAGE"', '--candidate-image "$CANDIDATE_IMAGE"',
    '--trials "$TRIALS"', '--tag-events "${TAG_EVENTS:-100000}"']) {
    assert.ok(command.includes(arg), arg);
  }
  const images = {
    BASELINE_IMAGE: "${{ inputs.baseline_image || 'postgres:18.6-alpine' }}",
    CANDIDATE_IMAGE: "${{ inputs.candidate_image || 'postgres:19.0-alpine' }}",
  };
  assert.deepEqual(stepEnv(serverSteps[run]), {
    TRIALS: "${{ inputs.trials || '3' }}", TAG_EVENTS: '${{ inputs.tag_events }}', ...images,
  });
  assert.deepEqual(stepEnv(serverSteps[pull]), images);

  // (e) Both jobs keep their results, whatever happened.
  for (const [name, dir] of [['compare', 'bench-compare'], ['compare-servers', '${{ runner.temp }}/bench-compare']]) {
    const last = jobSteps(jobs.get(name)).at(-1);
    assert.match(last, /^      - uses: actions\/upload-artifact@v6\n        if: always\(\)\n/, name);
    for (const part of ['raw', 'logs', 'summary.json', 'summary.md']) {
      assert.ok(last.includes(`\n            ${dir}/${part}\n`) || last.endsWith(`\n            ${dir}/${part}`), `${name}: ${part}`);
    }
  }
});
