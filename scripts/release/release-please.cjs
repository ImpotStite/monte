'use strict';

// Runs release-please with the "manual-major" versioning strategy from
// versioning.cjs and the by-topic notes from changelog-notes.cjs,
// which release-please-action cannot load, in steps so that only the
// approved release job can create a release:
//
//   prepare  Updates the Release PR. When this push is the merge of a Release
//            PR, writes the release it makes (tag_name, sha, notes) to
//            GITHUB_OUTPUT without creating anything. Run by hand, it does so
//            for the merged but unpublished release, and only for the person
//            who merged its Release PR.
//   publish  Creates that release's tag and draft (draft: true in the config),
//            which must match EXPECTED_TAG and EXPECTED_SHA.
//   refresh  Opens the next Release PR once a release is published, for the
//            changes merged while it waited for approval.
//
// Needs RELEASE_PLEASE_TOKEN and GITHUB_REPOSITORY, and for prepare GITHUB_SHA,
// or GITHUB_ACTOR and GITHUB_TRIGGERING_ACTOR when GITHUB_EVENT_NAME is
// workflow_dispatch.

const crypto = require('node:crypto');
const fs = require('node:fs');
const {GitHub, Manifest, VERSION} = require('release-please');
const {registerByTopic} = require('./changelog-notes.cjs');
const {registerManualMajor} = require('./versioning.cjs');

registerManualMajor();
registerByTopic();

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

// The release environment stops whoever started a run from approving it. Letting
// only the merger start one by hand keeps them from approving their own merge.
// In a re-run the triggering actor is whoever re-ran it, so check both.
async function requireMerger(release) {
  const actors = [requireEnv('GITHUB_ACTOR'), requireEnv('GITHUB_TRIGGERING_ACTOR')];
  const {number} = release.pullRequest;
  const api = process.env.GITHUB_API_URL || 'https://api.github.com';
  const response = await fetch(`${api}/repos/${requireEnv('GITHUB_REPOSITORY')}/pulls/${number}`, {
    headers: {
      accept: 'application/vnd.github+json',
      authorization: `Bearer ${requireEnv('RELEASE_PLEASE_TOKEN')}`,
    },
  });
  if (!response.ok) {
    throw new Error(`reading Release PR #${number} failed: HTTP ${response.status}`);
  }
  const merger = (await response.json()).merged_by?.login;
  const other = actors.find(actor => actor !== merger);
  if (other) {
    throw new Error(`only ${merger || 'its merger'}, who merged Release PR #${number}, can start or re-run its release by hand, not ${other}`);
  }
}

async function releaseToStart(candidates) {
  if (process.env.GITHUB_EVENT_NAME !== 'workflow_dispatch') {
    // Only the push that merged the Release PR starts a release, so later
    // pushes do not queue more while it waits for approval.
    const pushed = requireEnv('GITHUB_SHA');
    return candidates.find(candidate => candidate.sha === pushed);
  }
  if (candidates.length !== 1) {
    throw new Error(`expected one merged but unpublished release, found ${candidates.length}`);
  }
  await requireMerger(candidates[0]);
  return candidates[0];
}

async function prepare() {
  const candidates = (await (await loadManifest()).buildReleases()).filter(isRoot);
  const release = await releaseToStart(candidates);
  setOutput('release_pending', release ? 'true' : 'false');
  if (release) {
    const tagName = release.tag.toString();
    console.log(`Release PR #${release.pullRequest.number} merged: ${tagName} at ${release.sha}`);
    setOutput('tag_name', tagName);
    setOutput('sha', release.sha);
    setOutput('notes', release.notes);
  } else if (candidates.length) {
    // An annotation, since the run itself succeeds.
    const waiting = candidates.map(c => `${c.tag} (${c.sha.slice(0, 8)})`).join(', ');
    console.log(
      `::warning title=No Release PR opened::${waiting} is merged but not published. ` +
        "No new Release PR opens until its Release Please run is approved, or re-run or started by hand if it failed or was rejected.",
    );
  }

  await updateReleasePr();
}

// Opens no new Release PR while a merged one is untagged.
async function updateReleasePr() {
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

const modes = {prepare, publish, refresh: updateReleasePr};
const mode = modes[process.argv[2]];
if (!mode) {
  console.error('usage: release-please.cjs prepare|publish|refresh');
  process.exitCode = 2;
} else {
  console.log(`release-please ${VERSION}`);
  mode().catch(err => {
    console.error(`release-please failed: ${err.stack || err}`);
    process.exitCode = 1;
  });
}
