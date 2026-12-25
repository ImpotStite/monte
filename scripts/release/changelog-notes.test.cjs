'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const {buildChangelogNotes} = require('release-please/build/src/factories/changelog-notes-factory');
const config = require('../../release-please-config.json');
const {parseConventionalCommits} = require('release-please/build/src/commit');
const {ByTopicChangelogNotes, onePerCommit, registerByTopic, topicOf} = require('./changelog-notes.cjs');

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

const changelogSections = config['changelog-sections'];
const build = messages =>
  new ByTopicChangelogNotes().buildNotes(
    messages.flatMap((message, i) => parse(message, String(i).repeat(40), i + 1)),
    {
      owner: 'o',
      repository: 'r',
      version: '1.1.0',
      previousTag: 'v1.0.0',
      currentTag: 'v1.1.0',
      changelogSections,
    },
  );
const headings = notes => notes.split('\n').filter(line => /^###/.test(line));

test('a breaking change in a dropped entry is listed once, above the topics', async () => {
  const notes = await build(['feat(okx): add y (#1)\n\nfeat(okx): add y\n\nBREAKING CHANGE: z is gone']);
  assert.equal(notes.match(/add y/g).length, 1);
  assert.equal(notes.match(/z is gone/g).length, 1);
  assert.deepEqual(headings(notes), ['### ⚠ BREAKING CHANGES', '### Venues', '#### Features']);
});

test('topics come in order, each split by type, without empty headings', async () => {
  const notes = await build([
    'fix(live-viewer): a (#1)',
    'perf(binance): b (#2)',
    'fix(kuru2): c (#3)',
    'feat(simulator): d (#4)',
    'feat(signals): e (#5)',
    'fix(strategy): f (#6)',
    'fix: g (#7)',
    'docs(okx): hidden (#8)',
  ]);
  assert.deepEqual(headings(notes), [
    '### Strategy & Runtime',
    '#### Bug Fixes',
    '### Signals',
    '#### Features',
    '### Simulator',
    '#### Features',
    '### Venues',
    '#### Bug Fixes',
    '#### Performance',
    '### Tools',
    '#### Bug Fixes',
    '### Other',
    '#### Bug Fixes',
  ]);
  assert.doesNotMatch(notes, /hidden/);
});

test('only hidden changes leave a single line, which release-please skips', async () => {
  const notes = await build(['docs(okx): a (#1)', 'ci: b (#2)']);
  assert.equal(notes.split('\n').length, 1);
});

test('the first scope picks the topic', () => {
  const topics = {
    'live_viewer': 'Tools',
    'market_data,signals': 'Venues',
    'signals,market-data': 'Signals',
    'pendle-lob': 'Venues',
    'engine': 'Signals',
    'execution': 'Strategy & Runtime',
    'nonsense': 'Other',
  };
  for (const [scope, topic] of Object.entries(topics)) {
    assert.equal(topicOf({scope}), topic, scope);
  }
  assert.equal(topicOf({scope: null}), 'Other');
});

test('the notes replace the default type, so the config names no custom type', () => {
  registerByTopic();
  assert.ok(buildChangelogNotes({type: 'default'}) instanceof ByTopicChangelogNotes);
  assert.equal(config.packages['.']['changelog-type'], undefined);
});
