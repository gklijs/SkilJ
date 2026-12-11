import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import {
  MDBOOK_VERSION,
  GITHUB,
  anchorsOf,
  bookToml,
  candidatePages,
  coverageProblems,
  excludeEntries,
  guideIntro,
  headingId,
  rewriteLinks,
  summaryEntries,
  summaryParts,
} from './build.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const repo = path.resolve(here, '../..');

function context(files, pagesOnSite, texts = {}) {
  const fileSet = new Set(files);
  const dirs = new Set(files.flatMap((f) => f.split('/').slice(0, -1).map((_, i, a) => a.slice(0, i + 1).join('/'))));
  const site = new Map(pagesOnSite);
  const problems = [];
  return {
    site,
    ref: 'v9.9.9',
    exists: (p) => (fileSet.has(p) ? 'file' : dirs.has(p) ? 'dir' : null),
    anchors: (p) => anchorsOf(texts[p] ?? ''),
    problems,
  };
}

test('only top-level docs and the agent guides are candidates', () => {
  const pages = candidatePages([
    'docs/a.md',
    'docs/benchmarks/x/README.md',
    'docs/quickstart.gif',
    'skilj/agent-guides/README.md',
    'skilj/agent-guides/skilj/references/event-type.md',
    'README.md',
  ]);
  assert.deepEqual([...pages], [
    ['docs/a.md', 'a.md'],
    ['skilj/agent-guides/README.md', 'agent-guides/README.md'],
    ['skilj/agent-guides/skilj/references/event-type.md', 'agent-guides/skilj/references/event-type.md'],
  ]);
});

test('a doc must be in SUMMARY.md or exclude.txt, and not both', () => {
  const pages = candidatePages(['docs/a.md', 'docs/b.md', 'docs/c.md', 'docs/d.md']);
  const problems = coverageProblems(pages, ['a.md', 'b.md', 'gone.md'], ['docs/b.md', 'docs/c.md', 'docs/nope.md']);
  assert.deepEqual(problems, [
    'SUMMARY.md lists gone.md, which is not a doc',
    'docs/b.md is both in SUMMARY.md and in exclude.txt',
    'exclude.txt names docs/nope.md, which is not a doc',
    'docs/d.md is neither in scripts/docs-site/SUMMARY.md nor in scripts/docs-site/exclude.txt',
  ]);
});

test('summary and exclude entries are parsed', () => {
  assert.deepEqual(summaryEntries('# Summary\n\n[Intro](index.md)\n- [A](a.md)\n  - [B](x/b.md)\n'), ['index.md', 'a.md', 'x/b.md']);
  assert.deepEqual(excludeEntries('# why\ndocs/a.md\n\n  docs/b.md  \n'), ['docs/a.md', 'docs/b.md']);
});

test('heading ids follow mdBook, repeated ones get a number, explicit anchors count', () => {
  assert.equal(headingId('22. Background-polling and startup scaling (issue #15)'), '22-background-polling-and-startup-scaling-issue-15');
  assert.equal(headingId('The `decide()` call and [links](x.md)'), 'the-decide-call-and-links');
  const ids = anchorsOf('# Setup\n<a id="custom"></a>\n## Setup\n```\n# not a heading\n```\n');
  assert.deepEqual([...ids].sort(), ['custom', 'setup', 'setup-1']);
});

test('links between pages on the site stay relative; anything else goes to GitHub at the ref', () => {
  const ctx = context(
    ['docs/a.md', 'docs/b.md', 'docs/excluded.md', 'templates/t/README.md', 'skilj-core/src/lib.rs', 'skilj/agent-guides/g/SKILL.md'],
    [['docs/a.md', 'a.md'], ['docs/b.md', 'b.md'], ['skilj/agent-guides/g/SKILL.md', 'agent-guides/g/SKILL.md']],
    { 'docs/b.md': '## Part two\n' },
  );
  const out = rewriteLinks(
    [
      '[b](b.md#part-two) [x](excluded.md) [t](../templates/t/README.md "title") [dir](../templates/t)',
      '[web](https://example.com) [mail](mailto:a@b.c)',
      '[ref]: ../skilj-core/src/lib.rs',
      '<img src="../templates/t/README.md">',
    ].join('\n'),
    'docs/a.md',
    ctx,
  );
  assert.deepEqual(out.split('\n'), [
    `[b](b.md#part-two) [x](${GITHUB}/blob/v9.9.9/docs/excluded.md) [t](${GITHUB}/blob/v9.9.9/templates/t/README.md "title") [dir](${GITHUB}/tree/v9.9.9/templates/t)`,
    '[web](https://example.com) [mail](mailto:a@b.c)',
    `[ref]: ${GITHUB}/blob/v9.9.9/skilj-core/src/lib.rs`,
    `<img src="${GITHUB}/blob/v9.9.9/templates/t/README.md">`,
  ]);
  assert.deepEqual(ctx.problems, []);

  const fromGuide = rewriteLinks('[a](../../../docs/a.md)', 'skilj/agent-guides/g/SKILL.md', ctx);
  assert.equal(fromGuide, '[a](../../a.md)');
});

test('code is left alone', () => {
  const ctx = context(['docs/a.md'], [['docs/a.md', 'a.md']]);
  const text = '```md\n[x](../missing.md)\n```\nSee `[x](../missing.md)` here.';
  assert.equal(rewriteLinks(text, 'docs/a.md', ctx), text);
  assert.deepEqual(ctx.problems, []);
});

test('missing files, missing anchors and links out of the repository are problems', () => {
  const ctx = context(['docs/a.md', 'docs/b.md'], [['docs/a.md', 'a.md'], ['docs/b.md', 'b.md']], {
    'docs/a.md': '# A\n',
    'docs/b.md': '# B\n',
  });
  rewriteLinks('[1](gone.md) [2](b.md#nowhere) [3](#nope) [4](#a) [5](../../outside.md)', 'docs/a.md', ctx);
  assert.deepEqual(ctx.problems, [
    'docs/a.md: no such file: gone.md',
    'docs/a.md: no anchor #nowhere in docs/b.md',
    'docs/a.md: no anchor #nope',
    'docs/a.md: link leaves the repository: ../../outside.md',
  ]);
});

test("a guide's front matter becomes a note under its title, without the trigger phrases", () => {
  const text = [
    '---',
    'name: g',
    'description: >',
    '  Add a <thing> to it.',
    '  Triggers on "add", "more". Do NOT use for x.',
    'license: MIT',
    '---',
    '',
    '# The guide',
    '',
    'Body.',
  ].join('\n');
  assert.equal(guideIntro(text), '# The guide\n\n> **When this guide applies:** Add a &lt;thing&gt; to it.\n\n\nBody.');
  assert.equal(guideIntro('# No front matter\n'), '# No front matter\n');
});

test('every doc in the repository is on the site or excluded', () => {
  const files = execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard'], { cwd: repo, encoding: 'utf8' })
    .split('\n')
    .filter(Boolean);
  const problems = coverageProblems(
    candidatePages(files),
    summaryEntries(fs.readFileSync(path.join(here, 'SUMMARY.md'), 'utf8')),
    excludeEntries(fs.readFileSync(path.join(here, 'exclude.txt'), 'utf8')),
  );
  assert.deepEqual(problems, []);
});

test('the workflows and AGENTS.md install the mdBook version the script requires', () => {
  for (const workflow of ['ci.yml', 'docs.yml']) {
    const text = fs.readFileSync(path.join(repo, '.github/workflows', workflow), 'utf8');
    const pins = [...text.matchAll(/tool: mdbook@([0-9.]+)/g)].map((m) => m[1]);
    assert.ok(pins.length > 0, `${workflow} installs mdbook`);
    for (const v of pins) assert.equal(v, MDBOOK_VERSION, workflow);
  }
  const agents = fs.readFileSync(path.join(repo, 'AGENTS.md'), 'utf8');
  assert.match(agents, new RegExp(`cargo install mdbook --locked --version ${MDBOOK_VERSION.replaceAll('.', '\\.')}\\b`));
});

test('with a base, links to pages are absolute and keep .md; other links are unchanged', () => {
  const ctx = context(['docs/a.md', 'llms.txt', 'README.md'], [['docs/a.md', 'a.md'], ['llms.txt', 'llms.txt']]);
  ctx.base = 'https://docs.skilj.dev/0.5/';
  assert.equal(
    rewriteLinks('[a](docs/a.md) [r](README.md)', 'llms.txt', ctx),
    `[a](https://docs.skilj.dev/0.5/a.md) [r](${GITHUB}/blob/v9.9.9/README.md)`,
  );
});

test("SUMMARY.md's parts: the intro before the first part has none", () => {
  const parts = summaryParts('# Summary\n\n[Intro](index.md)\n\n# Learn\n\n- [A](a.md)\n  - [B](b.md)\n\n# Internals\n- [C](c.md)\n');
  assert.deepEqual(parts, [
    { part: '', page: 'index.md' },
    { part: 'Learn', page: 'a.md' },
    { part: 'Learn', page: 'b.md' },
    { part: 'Internals', page: 'c.md' },
  ]);
});

test("book.toml gets the version's site URL, the version switcher and the Mermaid loader, replacing what it had", () => {
  const toml = bookToml('[book]\ntitle = "t"\n\n[output.html]\nsite-url = "/"\ngit-repository-url = "x"\n', '/0.5/');
  assert.equal(toml, [
    '[book]', 'title = "t"', '', '[output.html]',
    'site-url = "/0.5/"', 'additional-js = ["version-switcher.js", "mermaid.js"]', 'additional-css = ["version-switcher.css"]',
    'git-repository-url = "x"', '',
  ].join('\n'));
  assert.throws(() => bookToml('[book]\n', '/'), /no \[output\.html\]/);
});
