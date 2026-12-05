#!/usr/bin/env node
// Generates docs/architecture-index.md, the index of docs/architecture.md's
// top-level sections (docs/architecture.md §261), and checks that the
// checked-in index is what generating it gives.
//
// docs/architecture.md is over a megabyte, and guides and docs cite it one
// "§N" at a time. The index has one line per top-level "## N. Title"
// heading - the same headings scripts/check-section-refs.sh reads - in
// document order: "§N" linked to the section's anchor, then the title.
// The anchor is the <a id> (or <a name>) on the line directly before the
// heading, else the heading's slug as scripts/agent-guides/check.mjs
// computes it, so the index's links pass that script's link check.
// Nothing in the index is written by hand: a section added, removed,
// renumbered or retitled without regenerating fails --check.
//
// Usage: node scripts/architecture-index.mjs [--write | --check] [--root <dir>]
//   (no flag)  print the index
//   --write    write docs/architecture-index.md
//   --check    exit 1 when docs/architecture-index.md is missing or differs
//   --root     the repository to read and write (default: this one)
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { ROOT, slug } from './agent-guides/check.mjs';

export const SOURCE = 'docs/architecture.md';
export const INDEX = 'docs/architecture-index.md';

// The same headings check-section-refs.sh's `^## \K[0-9]+[a-z]?(?=\. )` finds.
const HEADING = /^## (\d+[a-z]?)\. (.*)$/;
const ANCHOR = /<a\s+(?:id|name)="([^"]+)"/;

/** Prints one section of docs/architecture.md, run from the repository root. */
export const readCommand = number =>
  `awk -v n=${number} '/^## [0-9]+[a-z]?\\. /{p = ($2 == n".")} p' ${SOURCE}`;

/** docs/architecture.md's top-level sections, in document order. */
export function sections(text) {
  const lines = text.split('\n');
  const found = [];
  lines.forEach((line, index) => {
    const heading = HEADING.exec(line);
    if (!heading) return;
    const id = index > 0 ? ANCHOR.exec(lines[index - 1]) : null;
    found.push({ number: heading[1], title: heading[2].trim(), anchor: id ? id[1] : slug(line.slice(3)) });
  });
  return found;
}

/**
 * A title as index text: "](" becomes "]\(", so no title, whatever it
 * quotes, makes a markdown link of its own there, or a link that
 * check.mjs would follow.
 */
export const indexTitle = title => title.replaceAll('](', ']\\(');

/** The index's text. Throws when the headings can't give a usable one. */
export function render(text) {
  const found = sections(text);
  if (found.length === 0) throw new Error(`${SOURCE} has no '## N. Title' heading - regex or file broken?`);
  const numbers = new Set();
  const anchors = new Set();
  for (const { number, anchor } of found) {
    if (numbers.has(number)) throw new Error(`${SOURCE}: two sections are numbered ${number}`);
    if (anchors.has(anchor)) throw new Error(`${SOURCE}: two sections have the anchor ${anchor}`);
    if (/[\s()]/.test(anchor)) throw new Error(`${SOURCE}: §${number}'s anchor '${anchor}' can't be a link target`);
    numbers.add(number);
    anchors.add(anchor);
  }
  return [
    `# Index of ${SOURCE.replace('docs/', '')}`,
    '',
    `Generated from [architecture.md](architecture.md) by \`node scripts/architecture-index.mjs --write\`;`,
    'do not edit it by hand. One line per top-level section, in document order:',
    'its number, linked to the section, and its title.',
    '',
    'Find the section here, then read only that section, never the whole file',
    '(it is over a megabyte). From the repository root, for section 205:',
    '',
    '```sh',
    readCommand('205'),
    '```',
    '',
    ...found.map(({ number, title, anchor }) => `- [§${number}](architecture.md#${anchor}) ${indexTitle(title)}`),
    '',
  ].join('\n');
}

/** What --check reports: null when the index is current, else the problem. */
export function compare(expected, actual) {
  if (actual === null) return `${INDEX} is missing`;
  if (actual === expected) return null;
  const want = expected.split('\n');
  const have = actual.split('\n');
  const line = want.findIndex((text, index) => text !== have[index]);
  const at = line === -1 ? want.length : line;
  return `${INDEX} differs from what ${SOURCE} gives, first at line ${at + 1}:\n` +
    `  expected: ${want[at] ?? '(end of file)'}\n  found:    ${have[at] ?? '(end of file)'}`;
}

function main(args) {
  let mode = 'print';
  let root = ROOT;
  for (let index = 0; index < args.length; index++) {
    const arg = args[index];
    if (arg === '--write' || arg === '--check') mode = arg.slice(2);
    else if (arg === '--root' && index + 1 < args.length) root = resolve(args[++index]);
    else {
      console.error('usage: node scripts/architecture-index.mjs [--write | --check] [--root <dir>]');
      return 2;
    }
  }
  const sourcePath = join(root, SOURCE);
  if (!existsSync(sourcePath)) {
    console.error(`architecture-index: ${sourcePath} not found`);
    return 1;
  }
  let expected;
  try {
    expected = render(readFileSync(sourcePath, 'utf8'));
  } catch (error) {
    console.error(`architecture-index: ${error.message}`);
    return 1;
  }
  const indexPath = join(root, INDEX);
  if (mode === 'print') process.stdout.write(expected);
  else if (mode === 'write') {
    writeFileSync(indexPath, expected);
    console.log(`architecture-index: wrote ${INDEX}`);
  } else {
    const problem = compare(expected, existsSync(indexPath) ? readFileSync(indexPath, 'utf8') : null);
    if (problem) {
      console.error(`architecture-index: ${problem}`);
      console.error('Regenerate it with: node scripts/architecture-index.mjs --write');
      return 1;
    }
    console.log(`architecture-index: OK - ${INDEX} matches ${SOURCE}.`);
  }
  return 0;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) process.exitCode = main(process.argv.slice(2));
