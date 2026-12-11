#!/usr/bin/env node
// Builds the documentation site (docs.skilj.dev) with mdBook from the
// repository's own markdown: docs/*.md and skilj/agent-guides/. Nothing is
// written for the site alone; this script stages a copy, rewrites its links
// and runs mdBook on it.
//
//   node scripts/docs-site/build.mjs [--ref <git ref>] [--out <dir>] [--no-mdbook]
//
// --ref     the tag or branch links outside the site point at on GitHub
//           (default main)
// --out     where the staged source (stage/) and the site (book/) go
//           (default target/docs-site)
// --no-mdbook  stage and check only, without mdBook installed
//
// Next to the HTML go llms.txt (the repository's, links rewritten),
// llms-full.txt (every page outside SUMMARY.md's "Internals" part) and each
// page's markdown. This builds one version; site.mjs builds every version
// of the deployed site with build() below.
//
// What goes on the site, and in which order, is scripts/docs-site/SUMMARY.md.
// Every docs/*.md and skilj/agent-guides/**/*.md is either listed there or in
// scripts/docs-site/exclude.txt, so a new doc can't silently stay off the
// site. A link between two pages on the site stays a site link; a link to
// anything else in the repository (a template file, a source file, an
// excluded doc, docs/benchmarks/) becomes a GitHub link at --ref.
//
// It fails on a link to a file that doesn't exist, a link to an anchor a page
// on the site doesn't have, a link leaving the repository, and any warning
// mdBook prints (e.g. a bare `Set<Tag>` that a browser reads as an HTML tag).

import fs from 'node:fs';
import path from 'node:path';
import { execFileSync, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

export const MDBOOK_VERSION = '0.5.4';
export const GITHUB = 'https://github.com/gklijs/SkilJ';

const posix = path.posix;
const here = path.dirname(fileURLToPath(import.meta.url));

/** Repository path -> site path of every page that may go on the site. */
export function candidatePages(files) {
  const pages = new Map();
  for (const f of files) {
    if (/^docs\/[^/]+\.md$/.test(f)) pages.set(f, f.slice('docs/'.length));
    else if (/^skilj\/agent-guides\/.+\.md$/.test(f)) pages.set(f, f.slice('skilj/'.length));
  }
  return pages;
}

/** Site paths SUMMARY.md links to. */
export function summaryEntries(summary) {
  return [...summary.matchAll(/\]\(([^)]+)\)/g)].map((m) => m[1]);
}

/** Lines of exclude.txt that name a file. */
export function excludeEntries(text) {
  return text.split('\n').map((l) => l.trim()).filter((l) => l && !l.startsWith('#'));
}

/** What SUMMARY.md and exclude.txt get wrong against the candidates. */
export function coverageProblems(pages, summary, excluded) {
  const problems = [];
  const bySite = new Map([...pages].map(([r, s]) => [s, r]));
  const listed = new Set(summary);
  for (const s of summary) if (!bySite.has(s)) problems.push(`SUMMARY.md lists ${s}, which is not a doc`);
  for (const e of excluded) {
    if (!pages.has(e)) problems.push(`exclude.txt names ${e}, which is not a doc`);
    else if (listed.has(pages.get(e))) problems.push(`${e} is both in SUMMARY.md and in exclude.txt`);
  }
  const ex = new Set(excluded);
  for (const [r, s] of pages) {
    if (!listed.has(s) && !ex.has(r)) {
      problems.push(`${r} is neither in scripts/docs-site/SUMMARY.md nor in scripts/docs-site/exclude.txt`);
    }
  }
  return problems;
}

/** mdBook's id for a heading's text. */
export function headingId(text) {
  return text
    .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/<[^>]+>/g, '')
    .replace(/`/g, '')
    .trim()
    .toLowerCase()
    .replace(/[^\p{L}\p{N}\s_-]/gu, '')
    .replace(/\s/g, '-');
}

/** Every anchor a page has: heading ids (numbered when repeated) and explicit <a id>/<a name>. */
export function anchorsOf(text) {
  const ids = new Set();
  const seen = new Map();
  for (const line of outsideFences(text)) {
    for (const m of line.matchAll(/<a\s+(?:id|name)="([^"]+)"/g)) ids.add(m[1]);
    const h = /^#{1,6}\s+(.*?)\s*#*\s*$/.exec(line);
    if (h) {
      const base = headingId(h[1]);
      const n = seen.get(base) ?? 0;
      seen.set(base, n + 1);
      ids.add(n ? `${base}-${n}` : base);
    }
  }
  return ids;
}

function* outsideFences(text) {
  let fence = null;
  for (const line of text.split('\n')) {
    const f = /^\s*(```+|~~~+)/.exec(line);
    if (f) {
      if (!fence) fence = f[1][0];
      else if (f[1][0] === fence) fence = null;
      continue;
    }
    if (!fence) yield line;
  }
}

/**
 * Rewrites one link target of the page at repository path `from`.
 * `site` maps repository paths of pages on the site (and assets) to site
 * paths; `anchors(repoPath)` returns a page's anchors; `exists(repoPath)`
 * returns 'file', 'dir' or null. Problems are pushed onto `problems`. With
 * `base` (an absolute URL ending in '/'), a link to a page on the site is
 * absolute and keeps its .md: the raw markdown, for llms.txt and llms-full.txt.
 */
export function rewriteTarget(target, from, ctx) {
  const { site, ref, exists, problems } = ctx;
  if (/^([a-z][a-z0-9+.-]*:|\/\/)/i.test(target)) return target;
  if (target.startsWith('#')) {
    const id = decodeURIComponent(target.slice(1));
    if (id && !ctx.anchors(from).has(id)) problems.push(`${from}: no anchor ${target}`);
    return target;
  }
  const hashAt = target.indexOf('#');
  const file = hashAt < 0 ? target : target.slice(0, hashAt);
  const hash = hashAt < 0 ? null : target.slice(hashAt + 1);
  const resolved = posix.normalize(posix.join(posix.dirname(from), decodeURI(file)));
  if (resolved.startsWith('../') || resolved === '..') {
    problems.push(`${from}: link leaves the repository: ${target}`);
    return target;
  }
  const kind = exists(resolved);
  if (!kind) {
    problems.push(`${from}: no such file: ${target}`);
    return target;
  }
  const suffix = hash === null ? '' : `#${hash}`;
  if (site.has(resolved)) {
    if (hash && resolved.endsWith('.md') && !ctx.anchors(resolved).has(decodeURIComponent(hash))) {
      problems.push(`${from}: no anchor #${hash} in ${resolved}`);
    }
    if (ctx.base) return ctx.base + site.get(resolved) + suffix;
    const rel = posix.relative(posix.dirname(site.get(from)), site.get(resolved));
    return rel + suffix;
  }
  return `${GITHUB}/${kind === 'dir' ? 'tree' : 'blob'}/${ref}/${resolved}${suffix}`;
}

/** Rewrites every link of a page: inline, reference definitions, and href/src attributes; not inside code. */
export function rewriteLinks(text, from, ctx) {
  let fence = null;
  return text
    .split('\n')
    .map((line) => {
      const f = /^\s*(```+|~~~+)/.exec(line);
      if (f) {
        if (!fence) fence = f[1][0];
        else if (f[1][0] === fence) fence = null;
        return line;
      }
      if (fence) return line;
      const r = (t) => rewriteTarget(t, from, ctx);
      return line
        .split(/(`+[^`]*`+)/)
        .map((part, i) =>
          i % 2
            ? part
            : part
                .replace(/(\]\()(<[^>]*>|[^)\s]+)((?:\s+"[^"]*")?\))/g, (_, a, t, b) =>
                  a + (t.startsWith('<') ? `<${r(t.slice(1, -1))}>` : r(t)) + b)
                .replace(/^(\s*\[[^\]]+\]:\s*)(\S+)/, (_, a, t) => a + r(t))
                .replace(/((?:href|src)=")([^"]+)(")/g, (_, a, t, b) => a + r(t) + b),
        )
        .join('');
    })
    .join('\n');
}

/**
 * A guide's SKILL.md front matter, written for agents, becomes a short
 * "when this guide applies" note under its title: the description up to its
 * list of trigger phrases.
 */
export function guideIntro(text) {
  const m = /^---\n([\s\S]*?)\n---\n/.exec(text);
  if (!m) return text;
  const body = text.slice(m[0].length).trimStart();
  const d = /^description:[ \t]*[>|]?-?[ \t]*\n?([\s\S]*?)(?=^\S|(?![\s\S]))/m.exec(m[1]);
  const desc = d
    ? d[1].replace(/\s+/g, ' ').trim().split(/\s+Triggers on\b/)[0]
        .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    : '';
  if (!desc) return body;
  const nl = body.indexOf('\n');
  const title = nl < 0 ? body : body.slice(0, nl);
  const rest = nl < 0 ? '' : body.slice(nl);
  return `${title}\n\n> **When this guide applies:** ${desc}\n${rest}`;
}

/** Pages per SUMMARY.md part ("# Learn the model", ...); entries before the first part are under ''. */
export function summaryParts(summary) {
  const parts = [];
  let part = '';
  for (const line of summary.split('\n')) {
    const h = /^#\s+(.+)$/.exec(line);
    if (h) {
      // mdBook's own title line, "# Summary", starts no part.
      part = parts.length || h[1].trim() !== 'Summary' ? h[1].trim() : '';
      continue;
    }
    for (const m of line.matchAll(/\]\(([^)]+)\)/g)) parts.push({ part, page: m[1] });
  }
  return parts;
}

/** The SUMMARY.md part whose pages stay out of llms-full.txt. */
export const INTERNALS = 'Internals';

/**
 * Puts the site's URL, the version switcher and the Mermaid loader into
 * book.toml's [output.html] table. `siteUrl` is the path the version is served under.
 */
export function bookToml(text, siteUrl) {
  const lines = text.split('\n').filter((l) => !/^\s*(site-url|additional-js|additional-css)\s*=/.test(l));
  const at = lines.findIndex((l) => l.trim() === '[output.html]');
  if (at < 0) throw new Error('book.toml has no [output.html] table');
  lines.splice(at + 1, 0,
    `site-url = ${JSON.stringify(siteUrl)}`,
    'additional-js = ["version-switcher.js", "mermaid.js"]',
    'additional-css = ["version-switcher.css"]');
  return lines.join('\n');
}

/** The working tree (tracked and untracked, not ignored). */
export function workingTree(repo) {
  const files = execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard'], { cwd: repo, encoding: 'utf8' })
    .split('\n')
    .filter((f) => f && fs.existsSync(path.join(repo, f)));
  return { files, read: (p) => fs.readFileSync(path.join(repo, p)) };
}

/** The files of a tag or commit, read from git without checking it out. */
export function atRevision(repo, rev) {
  const files = execFileSync('git', ['ls-tree', '-r', '--name-only', rev], { cwd: repo, encoding: 'utf8', maxBuffer: 1 << 26 })
    .split('\n')
    .filter(Boolean);
  return { files, read: (p) => execFileSync('git', ['show', `${rev}:${p}`], { cwd: repo, maxBuffer: 1 << 28 }) };
}

export function checkMdbook() {
  const r = spawnSync('mdbook', ['--version'], { encoding: 'utf8' });
  if (r.error) {
    throw new Error(`mdbook is not installed; install it with: cargo install mdbook --locked --version ${MDBOOK_VERSION}`);
  }
  const v = r.stdout.trim().replace(/^mdbook\s+v?/, '');
  if (v !== MDBOOK_VERSION) {
    throw new Error(`mdbook ${v} found, the site is built with ${MDBOOK_VERSION}: cargo install mdbook --locked --version ${MDBOOK_VERSION}`);
  }
}

/**
 * Builds one version of the site from `source` (workingTree or atRevision).
 * SUMMARY.md, exclude.txt and book.toml come from the source itself, so an
 * older tag keeps its own table of contents; the version switcher comes from
 * this script's directory. `siteUrl` is the version's path ('/' for a local
 * build), `absoluteBase` the URL llms.txt and llms-full.txt link with (null:
 * relative). With `strict`, a problem fails the build; without (an older
 * release, checked when it was released), it is printed.
 */
export function build({ source, stageDir, destDir, ref = 'main', siteUrl = '/', absoluteBase = null, strict = true, mdbook = true }) {
  const { files } = source;
  const fileSet = new Set(files);
  const dirs = new Set(files.flatMap((f) => f.split('/').slice(0, -1).map((_, i, a) => a.slice(0, i + 1).join('/'))));
  const exists = (p) => (fileSet.has(p) ? 'file' : dirs.has(p) ? 'dir' : null);
  const texts = new Map();
  const read = (p) => {
    if (!texts.has(p)) texts.set(p, source.read(p).toString('utf8'));
    return texts.get(p);
  };

  const config = 'scripts/docs-site';
  const summary = read(`${config}/SUMMARY.md`);
  const excluded = excludeEntries(read(`${config}/exclude.txt`));
  const pages = candidatePages(files);
  const entries = summaryEntries(summary);
  const problems = coverageProblems(pages, entries, excluded);

  const listed = new Set(entries);
  const site = new Map([...pages].filter(([, s]) => listed.has(s)));
  for (const f of files) if (/^docs\/[^/]+\.(gif|png|svg|jpe?g)$/.test(f)) site.set(f, f.slice('docs/'.length));

  const anchorCache = new Map();
  const anchors = (p) => {
    if (!anchorCache.has(p)) anchorCache.set(p, anchorsOf(read(p)));
    return anchorCache.get(p);
  };
  const ctx = { site, ref, exists, anchors, problems };
  // llms.txt and llms-full.txt: links to pages are absolute (or relative to
  // the version's root, where llms.txt is), to the raw markdown.
  const llmsSite = new Map(site).set('llms.txt', 'llms.txt');
  const llmsCtx = { ...ctx, site: llmsSite, base: absoluteBase };

  fs.rmSync(stageDir, { recursive: true, force: true });
  const staged = new Map();
  for (const [r, s] of site) {
    const dest = path.join(stageDir, 'src', s);
    fs.mkdirSync(path.dirname(dest), { recursive: true });
    if (!r.endsWith('.md')) {
      fs.writeFileSync(dest, source.read(r));
      continue;
    }
    let text = read(r);
    if (r.endsWith('/SKILL.md')) text = guideIntro(text);
    staged.set(s, { repoPath: r, text });
    fs.writeFileSync(dest, rewriteLinks(text, r, ctx));
  }
  fs.writeFileSync(path.join(stageDir, 'src', 'SUMMARY.md'), summary);
  for (const f of ['version-switcher.js', 'version-switcher.css', 'mermaid.js']) fs.copyFileSync(path.join(here, f), path.join(stageDir, f));
  fs.writeFileSync(path.join(stageDir, 'book.toml'), bookToml(read(`${config}/book.toml`), siteUrl));

  const llms = fileSet.has('llms.txt') ? rewriteLinks(read('llms.txt'), 'llms.txt', llmsCtx) : null;
  const full = summaryParts(summary)
    .filter((e) => e.part !== INTERNALS && staged.has(e.page))
    .map((e) => {
      const { repoPath, text } = staged.get(e.page);
      return `<!-- ${absoluteBase ? absoluteBase + e.page : e.page} -->\n\n${rewriteLinks(text, repoPath, llmsCtx).trim()}\n`;
    })
    .join('\n');

  const report = (what, list) => {
    if (!list.length) return;
    for (const p of list) console.error(p);
    if (strict) throw new Error(`${list.length} ${what}`);
    console.error(`(${list.length} ${what}; not fatal for ${ref})`);
  };
  report("problem(s) in the docs site's sources", problems);
  console.log(`${staged.size} pages staged in ${stageDir}`);
  if (!mdbook) return;

  const r = spawnSync('mdbook', ['build', stageDir, '--dest-dir', destDir], { encoding: 'utf8' });
  process.stdout.write(r.stdout);
  process.stderr.write(r.stderr);
  if (r.status !== 0) throw new Error(`mdbook build failed for ${ref}`);
  report('mdbook warning(s)', `${r.stdout}\n${r.stderr}`.split('\n').filter((l) => /\bWARN\b/.test(l)));

  // Each page's markdown next to its HTML, for agents.
  for (const s of staged.keys()) fs.copyFileSync(path.join(stageDir, 'src', s), path.join(destDir, s));
  if (llms) fs.writeFileSync(path.join(destDir, 'llms.txt'), llms);
  fs.writeFileSync(path.join(destDir, 'llms-full.txt'), full);
  console.log(`site written to ${destDir}`);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const opt = (name, def) => {
    const i = args.indexOf(name);
    return i < 0 ? def : args[i + 1];
  };
  const repo = path.resolve(here, '../..');
  const out = path.resolve(opt('--out', path.join(repo, 'target/docs-site')));
  try {
    const mdbook = !args.includes('--no-mdbook');
    if (mdbook) checkMdbook();
    build({
      source: workingTree(repo),
      stageDir: path.join(out, 'stage'),
      destDir: path.join(out, 'book'),
      ref: opt('--ref', 'main'),
      mdbook,
    });
  } catch (e) {
    console.error(`error: ${e.message}`);
    process.exit(1);
  }
}
