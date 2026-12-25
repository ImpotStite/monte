'use strict';

// Runs release-please with the "manual-major" versioning strategy from
// versioning.cjs and the "one-per-commit" notes from changelog-notes.cjs,
// which release-please-action cannot load, in two steps so that only the
// approved release job can create a release:
//
//   prepare  Updates the Release PR. When this push is the merge of a Release
//            PR, writes the release it makes (tag_name, sha, notes) to
//            GITHUB_OUTPUT without creating anything.
//   publish  Creates that release's tag and draft (draft: true in the config),
//            which must match EXPECTED_TAG and EXPECTED_SHA.
//
// Needs RELEASE_PLEASE_TOKEN and GITHUB_REPOSITORY, and GITHUB_SHA for prepare.

const crypto = require('node:crypto');
const fs = require('node:fs');
const {GitHub, Manifest, VERSION} = require('release-please');
const {registerOnePerCommit} = require('./changelog-notes.cjs');
const {registerManualMajor} = require('./versioning.cjs');

registerManualMajor();
registerOnePerCommit();

const CONFIG_FILE = 'release-please-config.json';
const MANIFEST_FILE = '.release-please-manifest.json';

function setOutput(key, value) {
  const text = String(value);
  if (text.includes('\n')) {
    const delimiter = `EOF_${crypto.randomBytes(16).toString('hex')}`;
    fs.appendFileSync(process.env.GITHUB_OUTPUT, `${key}<<${delimiter}\n${text}\n${delimiter}\n`);
  } else {
    fs.appendFileSync(process.env.GITHUB_OUTPUT, `${key}=${text}\n`);
  }
}

function requireEnv(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} is not set`);
  }
  return value;
}

async function loadManifest() {
  const [owner, repo] = requireEnv('GITHUB_REPOSITORY').split('/');
  const github = await GitHub.create({owner, repo, token: requireEnv('RELEASE_PLEASE_TOKEN')});
  return Manifest.fromManifest(github, github.repository.defaultBranch, CONFIG_FILE, MANIFEST_FILE);
}

const isRoot = release => (release.path || '.') === '.';

async function prepare() {
  const pushed = requireEnv('GITHUB_SHA');
  const candidates = (await (await loadManifest()).buildReleases()).filter(isRoot);
  // Only the push that merged the Release PR starts a release, so later
  // pushes do not queue more while it waits for approval.
  const release = candidates.find(candidate => candidate.sha === pushed);
  setOutput('release_pending', release ? 'true' : 'false');
  if (release) {
    const tagName = release.tag.toString();
    console.log(`Release PR #${release.pullRequest.number} merged: ${tagName} at ${release.sha}`);
    setOutput('tag_name', tagName);
    setOutput('sha', release.sha);
    setOutput('notes', release.notes);
  } else if (candidates.length) {
    console.log(`untagged Release PR merges are waiting: ${candidates.map(c => c.sha).join(', ')}`);
  }

  // Opens no new Release PR while a merged one is untagged.
  const pullRequests = (await (await loadManifest()).createPullRequests()).filter(Boolean);
  for (const pullRequest of pullRequests) {
    console.log(`Release PR #${pullRequest.number}: ${pullRequest.title}`);
  }
}

async function publish() {
  const expectedTag = requireEnv('EXPECTED_TAG');
  const expectedSha = requireEnv('EXPECTED_SHA');
  const created = (await (await loadManifest()).createReleases()).filter(Boolean).filter(isRoot);
  if (created.length === 0) {
    // A re-run after this step succeeded: the publish step checks the draft.
    console.log(`no untagged Release PR; expecting the draft ${expectedTag} to exist`);
    return;
  }
  const [release] = created;
  if (created.length !== 1 || release.tagName !== expectedTag || release.sha !== expectedSha) {
    throw new Error(
      `created ${created.map(r => `${r.tagName}@${r.sha}`).join(', ')}, expected ${expectedTag}@${expectedSha}`,
    );
  }
  console.log(`created draft ${release.tagName} at ${release.sha}`);
}

const modes = {prepare, publish};
const mode = modes[process.argv[2]];
if (!mode) {
  console.error('usage: release-please.cjs prepare|publish');
  process.exitCode = 2;
} else {
  console.log(`release-please ${VERSION}`);
  mode().catch(err => {
    console.error(`release-please failed: ${err.stack || err}`);
    process.exitCode = 1;
  });
}
