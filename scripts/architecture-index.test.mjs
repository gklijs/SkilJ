import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { anchors, linkProblems, ROOT } from './agent-guides/check.mjs';
import { compare, INDEX, indexTitle, readCommand, render, sections, SOURCE } from './architecture-index.mjs';

const SCRIPT = fileURLToPath(new URL('./architecture-index.mjs', import.meta.url));

const FIXTURE = [
  '# Architecture', '', '## Table of contents', '', 'See the index.', '',
  '<a id="first"></a>', '## 1. First things', '', 'Body of one.', '### 1.1 A subsection', '',
  '## 2. Second, without an anchor', '', 'Body of two.', '',
  '<a id="tracing"></a>', '## 10b. Tracing `#[non_exhaustive]` enums', '', 'Body of ten b.', '',
  '## Not numbered', '', '```md', '## 9. Inside a fence', '```', '',
  '<a name="old-style"></a>', '## 3. Third', 'Body of three.', '',
].join('\n');

/** A repository in miniature: docs/architecture.md and, unless null, its index. */
function repository(t, architecture, index = render(architecture)) {
  const root = mkdtempSync(join(tmpdir(), 'skilj-architecture-index-test-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  mkdirSync(join(root, 'docs'));
  writeFileSync(join(root, SOURCE), architecture);
  if (index !== null) writeFileSync(join(root, INDEX), index);
  return root;
}

const run = (root, ...args) => spawnSync(process.execPath, [SCRIPT, ...args, '--root', root], { encoding: 'utf8' });

test('one line per numbered heading, in order, with the <a id> before it or else the slug', () => {
  assert.deepEqual(sections(FIXTURE), [
    { number: '1', title: 'First things', anchor: 'first' },
    { number: '2', title: 'Second, without an anchor', anchor: '2-second-without-an-anchor' },
    { number: '10b', title: 'Tracing `#[non_exhaustive]` enums', anchor: 'tracing' },
    // A heading in a code fence counts, as it does for check-section-refs.sh's grep.
    { number: '9', title: 'Inside a fence', anchor: '9-inside-a-fence' },
    { number: '3', title: 'Third', anchor: 'old-style' },
  ]);
  const lines = render(FIXTURE).split('\n').filter(line => line.startsWith('- '));
  assert.deepEqual(lines, [
    '- [§1](architecture.md#first) First things',
    '- [§2](architecture.md#2-second-without-an-anchor) Second, without an anchor',
    '- [§10b](architecture.md#tracing) Tracing `#[non_exhaustive]` enums',
    '- [§9](architecture.md#9-inside-a-fence) Inside a fence',
    '- [§3](architecture.md#old-style) Third',
  ]);
});

test("every link of the index resolves under check.mjs's link check", t => {
  const root = repository(t, FIXTURE);
  const text = readFileSync(join(root, INDEX), 'utf8');
  assert.deepEqual(linkProblems({ root, path: join(root, INDEX), at: INDEX, text }), []);
  const found = anchors(FIXTURE);
  for (const { anchor } of sections(FIXTURE)) assert.ok(found.has(anchor), anchor);
});

test('a title with markdown link syntax makes no link in the index and passes the link check', t => {
  const architecture = '## 1. See [the spec](../specs/gone.allium) and `a[x](y)`\n';
  assert.equal(indexTitle('See [the spec](gone.md)'), 'See [the spec]\\(gone.md)');
  const root = repository(t, architecture);
  const text = readFileSync(join(root, INDEX), 'utf8');
  assert.match(text, /^- \[§1\]\(architecture\.md#1-see-the-specspecsgoneallium-and-axy\) See \[the spec\]\\\(\.\.\/specs\/gone\.allium\) and `a\[x\]\\\(y\)`$/m);
  assert.deepEqual(linkProblems({ root, path: join(root, INDEX), at: INDEX, text }), []);
});

test('two sections with one number or one anchor, none at all, or an unusable anchor refuse to render', () => {
  assert.throws(() => render('## 1. A\n## 1. B\n'), /two sections are numbered 1/);
  assert.throws(() => render('<a id="x"></a>\n## 1. A\n<a id="x"></a>\n## 2. B\n'), /two sections have the anchor x/);
  assert.throws(() => render('# Nothing\n'), /no '## N\. Title' heading/);
  assert.throws(() => render('<a id="a b"></a>\n## 1. A\n'), /can't be a link target/);
});

test('--check passes on a current index and --write regenerates a stale one', t => {
  const root = repository(t, FIXTURE);
  const ok = run(root, '--check');
  assert.equal(ok.status, 0, ok.stderr);
  assert.match(ok.stdout, /OK/);
  writeFileSync(join(root, INDEX), 'stale\n');
  assert.equal(run(root, '--write').status, 0);
  assert.equal(readFileSync(join(root, INDEX), 'utf8'), render(FIXTURE));
  assert.equal(run(root).stdout, render(FIXTURE));
});

test('--check fails on a section added, removed, renumbered or retitled without regenerating', t => {
  const changes = {
    added: `${FIXTURE}\n## 4. Fourth\n`,
    removed: FIXTURE.replace('## 2. Second, without an anchor\n', ''),
    renumbered: FIXTURE.replace('## 3. Third', '## 4. Third'),
    retitled: FIXTURE.replace('## 1. First things', '## 1. First matters'),
  };
  for (const [change, architecture] of Object.entries(changes)) {
    const root = repository(t, architecture, render(FIXTURE));
    const result = run(root, '--check');
    assert.equal(result.status, 1, `${change}: ${result.stdout}`);
    assert.match(result.stderr, /differs from what docs\/architecture\.md gives, first at line \d+/, change);
    assert.match(result.stderr, /node scripts\/architecture-index\.mjs --write/, change);
  }
});

test('--check fails on a missing index, and on headings that refuse to render', t => {
  const missing = run(repository(t, FIXTURE, null), '--check');
  assert.equal(missing.status, 1);
  assert.match(missing.stderr, /docs\/architecture-index\.md is missing/);
  const duplicate = run(repository(t, '## 1. A\n## 1. B\n', ''), '--check');
  assert.equal(duplicate.status, 1);
  assert.match(duplicate.stderr, /two sections are numbered 1/);
  assert.equal(run(repository(t, FIXTURE), '--bogus').status, 2);
});

test('compare names the first differing line', () => {
  assert.equal(compare('a\nb\n', 'a\nb\n'), null);
  assert.match(compare('a\nb\n', 'a\nc\n'), /first at line 2:\n  expected: b\n  found:    c/);
  assert.match(compare('a\nb\n', 'a\n'), /first at line 2:\n  expected: b\n  found:    $/m);
  assert.match(compare('a\n', null), /is missing/);
});

test("the header's command prints one section, up to the next", t => {
  const root = repository(t, FIXTURE);
  const section = number => spawnSync('sh', ['-c', readCommand(number)], { cwd: root, encoding: 'utf8' });
  const ten = section('10b');
  assert.equal(ten.status, 0, ten.stderr);
  assert.equal(ten.stdout, '## 10b. Tracing `#[non_exhaustive]` enums\n\nBody of ten b.\n\n## Not numbered\n\n```md\n');
  assert.equal(section('1').stdout, '## 1. First things\n\nBody of one.\n### 1.1 A subsection\n\n');
  assert.equal(section('3').stdout, '## 3. Third\nBody of three.\n');
  assert.ok(render(FIXTURE).includes(readCommand('205')));
});

test('the checked-in index is what docs/architecture.md gives', () => {
  assert.equal(readFileSync(join(ROOT, INDEX), 'utf8'), render(readFileSync(join(ROOT, SOURCE), 'utf8')));
});
