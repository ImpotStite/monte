'use strict';

// monte's "one-per-commit" release notes for release-please: the default notes
// with one entry per commit on main.
//
// A squash commit's title is the PR title and its body is the branch's commit
// messages. release-please also reads a body line such as `feat(x): ...` as a
// change, so without this most single-commit PRs are listed twice.

const {registerChangelogNotes} = require('release-please');
const {DefaultChangelogNotes} = require('release-please/build/src/changelog-notes/default');

// The entry parsed from the commit's title, which GitHub ends with the PR
// number. release-please does not always put it first.
function titleEntry(entries) {
  const pr = entries[0].pullRequest?.number;
  return (
    entries.find(entry => pr && entry.bareMessage.endsWith(`(#${pr})`)) ||
    entries.find(entry => /\(#\d+\)$/.test(entry.bareMessage)) ||
    entries[0]
  );
}

function onePerCommit(commits) {
  const bySha = new Map();
  for (const commit of commits) {
    bySha.set(commit.sha, [...(bySha.get(commit.sha) || []), commit]);
  }
  return [...bySha.values()].map(entries => {
    // A BREAKING CHANGE footer can be parsed into a dropped entry, so keep
    // every distinct note.
    const notes = new Map();
    for (const note of entries.flatMap(entry => entry.notes)) {
      notes.set(`${note.title}\n${note.text}`, note);
    }
    return {...titleEntry(entries), notes: [...notes.values()]};
  });
}

class OnePerCommitChangelogNotes extends DefaultChangelogNotes {
  buildNotes(commits, options) {
    return super.buildNotes(onePerCommit(commits), options);
  }
}

function registerOnePerCommit() {
  registerChangelogNotes('one-per-commit', options => new OnePerCommitChangelogNotes(options));
}

module.exports = {OnePerCommitChangelogNotes, onePerCommit, registerOnePerCommit};
