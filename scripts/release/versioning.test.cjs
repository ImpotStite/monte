'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {parseConventionalCommits} = require('release-please/build/src/commit');
const {buildVersioningStrategy} = require('release-please/build/src/factories/versioning-strategy-factory');
const {Version} = require('release-please/build/src/version');
const {registerManualMajor} = require('./versioning.cjs');

registerManualMajor();
const strategy = buildVersioningStrategy({
  type: 'manual-major',
  github: {repository: {owner: 'monad-xyz', repo: 'monte'}},
});

async function next(version, ...messages) {
  const commits = parseConventionalCommits(
    messages.map((message, i) => ({sha: `${i}`, message, files: []})),
  );
  return (await strategy.bump(Version.parse(version), commits)).toString();
}

test('a breaking change bumps the minor version, after 1.0 too', async () => {
  assert.equal(await next('1.4.2', 'feat(x)!: drop a key'), '1.5.0');
  assert.equal(await next('1.4.2', 'fix: y\n\nBREAKING CHANGE: z'), '1.5.0');
  assert.equal(await next('0.1.0', 'refactor!: drop a key'), '0.2.0');
});

test('a feature bumps the minor version', async () => {
  assert.equal(await next('1.4.2', 'fix: a', 'feat: b'), '1.5.0');
  assert.equal(await next('0.1.3', 'feat(signals): b'), '0.2.0');
});

test('anything else bumps the patch version', async () => {
  assert.equal(await next('1.4.2', 'fix: a', 'perf: b'), '1.4.3');
  assert.equal(await next('1.4.2', 'revert: a', 'chore: b'), '1.4.3');
});

test('only Release-As changes the major version', async () => {
  assert.equal(await next('1.4.2', 'feat!: a', 'chore: b\n\nRelease-As: 2.0.0'), '2.0.0');
});
