import test from 'node:test';
import assert from 'node:assert/strict';
import { redirects, selectVersions, versionsJson } from './site.mjs';

test('one version per minor release, its newest patch, from 0.5.0 on, newest first', () => {
  const tags = ['v0.4.0', 'v0.5.0', 'v0.5.2', 'v0.5.1', 'v0.6.0-rc.1', 'v0.6.0', 'v1.0.0', '0.7.0', 'release-1', 'v0.10.1'];
  assert.deepEqual(selectVersions(tags), [
    { tag: 'v1.0.0', path: '1.0', label: '1.0.0' },
    { tag: 'v0.10.1', path: '0.10', label: '0.10.1' },
    { tag: 'v0.6.0', path: '0.6', label: '0.6.0' },
    { tag: 'v0.5.2', path: '0.5', label: '0.5.2' },
  ]);
  assert.deepEqual(selectVersions(tags, '0.4.0').at(-1), { tag: 'v0.4.0', path: '0.4', label: '0.4.0' });
  assert.deepEqual(selectVersions(['v0.4.0']), []);
});

test('the newest release is latest; before the first release, main is', () => {
  const releases = selectVersions(['v0.5.0', 'v0.6.1']);
  assert.deepEqual(versionsJson(releases), {
    latest: '0.6',
    versions: [
      { path: '0.6', label: '0.6.1' },
      { path: '0.5', label: '0.5.0' },
      { path: 'main', label: 'main (unreleased)' },
    ],
  });
  assert.equal(versionsJson([]).latest, 'main');
});

test('the root and /latest/ redirect to the latest version, keeping the page', () => {
  assert.equal(redirects('0.6'), '/ /0.6/ 302\n/latest /0.6/ 302\n/latest/* /0.6/:splat 302\n');
});
