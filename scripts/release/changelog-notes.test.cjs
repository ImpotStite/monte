'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {parseConventionalCommits} = require('release-please/build/src/commit');
const {OnePerCommitChangelogNotes, onePerCommit} = require('./changelog-notes.cjs');

const parse = (message, sha = 'a'.repeat(40), number = 12) =>
  parseConventionalCommits([{sha, message, files: [], pullRequest: number && {number, body: ''}}]);
const subjects = commits => onePerCommit(commits).map(commit => commit.bareMessage);

test('a body that repeats the title gives one entry, with the PR number', () => {
  const commits = parse('feat(x): add y (#12)\n\nfeat(x): add y\n\n- Detail.');
  assert.equal(commits.length, 2);
  assert.deepEqual(subjects(commits), ['add y (#12)']);
});

test('the title wins over a differently worded or differently numbered body', () => {
  assert.deepEqual(subjects(parse('fix(x): title (#12)\n\nfix(x): other words')), ['title (#12)']);
  assert.deepEqual(subjects(parse('fix(x): title (#12)\n\nfix(x): stacked (#11)')), ['title (#12)']);
});

test('the title wins when release-please does not list it first', () => {
  const commits = parse('fix(x): title (#12)\n\nBody.\nfix(x): other words').reverse();
  assert.deepEqual(subjects(commits), ['title (#12)']);
  assert.deepEqual(subjects([...commits].reverse()), ['title (#12)']);
});

test('without PR data the entry ending in a PR number wins', () => {
  const commits = parse('fix(x): title (#12)\n\nfix(x): other words', undefined, null).reverse();
  assert.deepEqual(subjects(commits), ['title (#12)']);
});

test('separate commits stay separate even with the same title', () => {
  const commits = [...parse('fix: a', 'a'.repeat(40)), ...parse('fix: a', 'b'.repeat(40))];
  assert.deepEqual(subjects(commits), ['a', 'a']);
});

test('a breaking change in a dropped entry stays in the notes', async () => {
  const commits = parse('feat(x): add y (#12)\n\nfeat(x): add y\n\nBREAKING CHANGE: z is gone');
  const notes = await new OnePerCommitChangelogNotes().buildNotes(commits, {
    owner: 'o',
    repository: 'r',
    version: '1.1.0',
    previousTag: 'v1.0.0',
    currentTag: 'v1.1.0',
    changelogSections: [{type: 'feat', section: 'Features'}],
  });
  assert.equal(notes.match(/add y/g).length, 1);
  assert.match(notes, /BREAKING CHANGES[\s\S]*z is gone/);
});
