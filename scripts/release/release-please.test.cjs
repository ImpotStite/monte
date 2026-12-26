'use strict';

const assert = require('node:assert/strict');
const {spawnSync} = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

const SHA = 'f284554fc9d2972cf8244bdc7dae43b8cbbc663c';

// Runs the script with GitHub replaced by a manifest that has `releases`
// merged but untagged, each by `merger`, and opens a Release PR only when there
// are none.
function run(mode, {releases = [], env = {}, status = 0} = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'release-please-'));
  try {
    const output = path.join(dir, 'output');
    const stub = path.join(dir, 'stub.cjs');
    fs.writeFileSync(output, '');
    fs.writeFileSync(stub, `
      const {GitHub, Manifest} = require(${JSON.stringify(require.resolve('release-please'))});
      const releases = ${JSON.stringify(releases)}.map(r => ({...r, tag: {toString: () => r.tag}}));
      globalThis.fetch = async url => {
        if (url !== 'https://api.github.com/repos/monad-xyz/monte/pulls/7') throw new Error(url);
        return {ok: true, json: async () => ({merged_by: {login: 'merger'}})};
      };
      GitHub.create = async () => ({repository: {defaultBranch: 'main'}});
      Manifest.fromManifest = async () => ({
        buildReleases: async () => releases,
        createReleases: async () => { throw new Error('created a release'); },
        createPullRequests: async () =>
          releases.length ? [] : [{number: 8, title: 'chore(main): release 0.7.0'}],
      });
    `);
    const result = spawnSync(
      process.execPath,
      ['--require', stub, path.join(__dirname, 'release-please.cjs'), mode],
      {
        encoding: 'utf8',
        env: {
          PATH: process.env.PATH,
          GITHUB_REPOSITORY: 'monad-xyz/monte',
          RELEASE_PLEASE_TOKEN: 'unused',
          GITHUB_OUTPUT: output,
          ...env,
        },
      },
    );
    assert.equal(result.status, status, result.stderr);
    return {stdout: result.stdout, stderr: result.stderr, output: fs.readFileSync(output, 'utf8')};
  } finally {
    fs.rmSync(dir, {recursive: true});
  }
}

const merged = {path: '.', tag: 'v0.6.0', sha: SHA, notes: 'notes', pullRequest: {number: 7}};

test('a push while a release is unpublished warns and names it', () => {
  const {stdout, output} = run('prepare', {releases: [merged], env: {GITHUB_SHA: 'other'}});
  assert.match(stdout, /^::warning title=No Release PR opened::v0\.6\.0 \(f284554f\) is merged but not published\./m);
  assert.equal(output, 'release_pending=false\n');
});

test('the push that merged the Release PR starts its release without a warning', () => {
  const {stdout, output} = run('prepare', {releases: [merged], env: {GITHUB_SHA: SHA}});
  assert.doesNotMatch(stdout, /::warning/);
  assert.match(output, /^release_pending=true\ntag_name=v0\.6\.0\n/);
});

test('a push with nothing unpublished updates the Release PR without a warning', () => {
  const {stdout} = run('prepare', {env: {GITHUB_SHA: SHA}});
  assert.doesNotMatch(stdout, /::warning/);
  assert.match(stdout, /Release PR #8/);
});

const byHand = (actor, rerunBy = actor) => ({
  GITHUB_EVENT_NAME: 'workflow_dispatch',
  GITHUB_SHA: 'other',
  GITHUB_ACTOR: actor,
  GITHUB_TRIGGERING_ACTOR: rerunBy,
});

test('the merger can start the unpublished release by hand, at its own commit', () => {
  const {stdout, output} = run('prepare', {releases: [merged], env: byHand('merger')});
  assert.doesNotMatch(stdout, /::warning/);
  assert.match(output, new RegExp(`^release_pending=true\\ntag_name=v0\\.6\\.0\\nsha=${SHA}\\n`));
});

test('nobody else can start or re-run a release by hand', () => {
  for (const env of [byHand('other'), byHand('other', 'merger'), byHand('merger', 'other')]) {
    const {stderr, output} = run('prepare', {releases: [merged], env, status: 1});
    assert.match(stderr, /only merger, who merged Release PR #7, can start or re-run its release by hand, not other/);
    assert.equal(output, '');
  }
});

test('starting by hand fails unless exactly one release is unpublished', () => {
  for (const releases of [[], [merged, {...merged, tag: 'v0.7.0'}]]) {
    const {stderr, output} = run('prepare', {releases, env: byHand('merger'), status: 1});
    assert.match(stderr, new RegExp(`expected one merged but unpublished release, found ${releases.length}`));
    assert.equal(output, '');
  }
});

test('refresh only updates the Release PR', () => {
  const {stdout, output} = run('refresh');
  assert.match(stdout, /Release PR #8/);
  assert.equal(output, '');
});
