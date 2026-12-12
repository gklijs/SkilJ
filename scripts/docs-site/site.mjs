#!/usr/bin/env node
// Builds the whole of docs.skilj.dev: one version per minor release (its
// newest patch, from the tag) under /<major>.<minor>/, the unreleased main
// branch under /main/, and the files that tie them together. Each version is
// read from git at its revision, never checked out, with that revision's own
// scripts/docs-site/SUMMARY.md, exclude.txt and book.toml
// (docs/architecture.md §267).
//
//   node scripts/docs-site/site.mjs [--out <dir>] [--site-url <url>] [--main <rev>] [--first <x.y.z>]
//
// --out       where the site goes (default target/docs-site/site); its stage/
//             subdirectory holds each version's mdBook source
// --site-url  the site's address (default https://docs.skilj.dev)
// --main      the revision /main/ is built from (default origin/main if it
//             exists, else main), so a deploy from a release tag's checkout
//             still publishes main's docs as main; `worktree` builds it from
//             the working tree, uncommitted changes included, to preview them
// --first     the oldest release built (default 0.5.0, the first with
//             scripts/docs-site/); an older one, for a local try-out only,
//             borrows the working tree's table of contents
//
// At the root: _redirects (read by Cloudflare's static assets: / and /latest/ to the newest
// release), versions.json (read by the version switcher), llms.txt (the
// newest release's, with absolute links) and 404.html.
//
// main is built strictly, like the CI job; a release's problems are printed
// but don't fail the deploy, since that release was checked when it was cut.

import fs from 'node:fs';
import path from 'node:path';
import { execFileSync, spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { atRevision, build, checkMdbook, workingTree } from './build.mjs';

export const FIRST_RELEASE = '0.5.0';
export const SITE_URL = 'https://docs.skilj.dev';

const here = path.dirname(fileURLToPath(import.meta.url));

function parse(v) {
  const m = /^v?(\d+)\.(\d+)\.(\d+)$/.exec(v);
  return m ? m.slice(1).map(Number) : null;
}
function cmp(a, b) {
  return a[0] - b[0] || a[1] - b[1] || a[2] - b[2];
}

/**
 * The releases on the site, newest first: per major.minor, the newest
 * vX.Y.Z tag at or after `first`. Pre-releases and other tags are left out.
 */
export function selectVersions(tags, first = FIRST_RELEASE) {
  const min = parse(first);
  const byMinor = new Map();
  for (const tag of tags) {
    const v = parse(tag);
    if (!v || !tag.startsWith('v') || cmp(v, min) < 0) continue;
    const key = `${v[0]}.${v[1]}`;
    const had = byMinor.get(key);
    if (!had || cmp(v, had.v) > 0) byMinor.set(key, { v, tag });
  }
  return [...byMinor.entries()]
    .sort(([, a], [, b]) => cmp(b.v, a.v))
    .map(([key, { v, tag }]) => ({ tag, path: key, label: v.join('.') }));
}

/** Cloudflare static-asset redirects: the root and /latest/ to the newest release, or to main before the first. */
export function redirects(latest) {
  return [
    `/ /${latest}/ 302`,
    `/latest /${latest}/ 302`,
    `/latest/* /${latest}/:splat 302`,
    '',
  ].join('\n');
}

export function versionsJson(releases) {
  const latest = releases.length ? releases[0].path : 'main';
  return {
    latest,
    versions: [
      ...releases.map((r) => ({ path: r.path, label: r.label })),
      { path: 'main', label: 'main (unreleased)' },
    ],
  };
}

function revisionExists(repo, rev) {
  return spawnSync('git', ['rev-parse', '--verify', '--quiet', `${rev}^{commit}`], { cwd: repo }).status === 0;
}

export function buildSite({ repo, out, siteUrl = SITE_URL, mainRev, first = FIRST_RELEASE }) {
  checkMdbook();
  const tags = execFileSync('git', ['tag', '--list', 'v*'], { cwd: repo, encoding: 'utf8' }).split('\n').filter(Boolean);
  const releases = selectVersions(tags, first);
  const main = mainRev ?? (revisionExists(repo, 'origin/main') ? 'origin/main' : 'main');

  fs.rmSync(out, { recursive: true, force: true });
  const targets = [
    ...releases.map((r) => ({ path: r.path, ref: r.tag, rev: r.tag, strict: false })),
    { path: 'main', ref: 'main', rev: main, strict: true },
  ];
  const borrowed = workingTree(repo);
  for (const t of targets) {
    console.log(`\n== /${t.path}/ from ${t.rev}`);
    let source = t.rev === 'worktree' ? borrowed : atRevision(repo, t.rev);
    if (!source.files.includes('scripts/docs-site/SUMMARY.md')) {
      // Only reachable with --first before 0.5.0: a local try-out.
      const own = source;
      const config = new Set(borrowed.files.filter((f) => f.startsWith('scripts/docs-site/')));
      source = {
        files: [...own.files, ...config],
        read: (p) => (config.has(p) ? borrowed.read(p) : own.read(p)),
      };
      console.warn(`${t.rev} has no scripts/docs-site/; using the working tree's table of contents`);
    }
    build({
      source,
      stageDir: path.join(out, 'stage', t.path),
      destDir: path.join(out, t.path),
      ref: t.ref,
      siteUrl: `/${t.path}/`,
      absoluteBase: `${siteUrl.replace(/\/$/, '')}/${t.path}/`,
      strict: t.strict,
    });
  }
  fs.rmSync(path.join(out, 'stage'), { recursive: true, force: true });

  const versions = versionsJson(releases);
  fs.writeFileSync(path.join(out, 'versions.json'), `${JSON.stringify(versions, null, 2)}\n`);
  fs.writeFileSync(path.join(out, '_redirects'), redirects(versions.latest));
  for (const f of ['llms.txt', '404.html']) {
    const from = path.join(out, versions.latest, f);
    if (fs.existsSync(from)) fs.copyFileSync(from, path.join(out, f));
  }
  console.log(`\nsite written to ${out}: ${versions.versions.map((v) => `/${v.path}/`).join(', ')}; /latest/ is /${versions.latest}/`);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const opt = (name, def) => {
    const i = args.indexOf(name);
    return i < 0 ? def : args[i + 1];
  };
  const repo = path.resolve(here, '../..');
  try {
    buildSite({
      repo,
      out: path.resolve(opt('--out', path.join(repo, 'target/docs-site/site'))),
      siteUrl: opt('--site-url', SITE_URL),
      mainRev: opt('--main', undefined),
      first: opt('--first', FIRST_RELEASE),
    });
  } catch (e) {
    console.error(`error: ${e.message}`);
    process.exit(1);
  }
}
