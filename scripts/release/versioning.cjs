'use strict';

// monte's "manual-major" versioning strategy for release-please: a breaking
// change or a feature bumps the minor version, anything else the patch.
// Nothing bumps the major version, which changes only by hand with a
// `Release-As: X.0.0` commit footer.

const {registerVersioningStrategy} = require('release-please');
const {DefaultVersioningStrategy} = require('release-please/build/src/versioning-strategies/default');
const {MinorVersionUpdate, PatchVersionUpdate} = require('release-please/build/src/versioning-strategy');

function releaseBump(commits) {
  for (const commit of commits) {
    const type = commit.type.toLowerCase();
    if (commit.breaking || type === 'feat' || type === 'feature') {
      return 'minor';
    }
  }
  return 'patch';
}

class ManualMajorVersioningStrategy extends DefaultVersioningStrategy {
  determineReleaseType(version, commits) {
    // A Release-As footer sets the version, as in the default strategy.
    if (commits.some(commit => (commit.notes || []).some(note => note.title === 'RELEASE AS'))) {
      return super.determineReleaseType(version, commits);
    }
    return releaseBump(commits) === 'minor' ? new MinorVersionUpdate() : new PatchVersionUpdate();
  }
}

function registerManualMajor() {
  registerVersioningStrategy('manual-major', options => new ManualMajorVersioningStrategy(options));
}

module.exports = {ManualMajorVersioningStrategy, registerManualMajor, releaseBump};
