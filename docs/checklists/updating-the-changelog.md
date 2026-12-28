# Updating the changelog

The [changelog](../changelog.md) summarizes what changed for monte users in each
[release](../operations/deployment.md#releases). Changes from before the first
release, `v0.1.0`, stay grouped by the day they merged.

## Select changes

1. Find published releases that the changelog does not cover yet. Compare its
   latest entry with `gh release list`. Add a release only once it is
   published: a merged Release PR may still be waiting for approval.
2. List what each release added. A release contains the commits on `main` after
   the previous release's tag, up to and including its own tag. For example, for
   `v0.10.0`:

   ```sh
   git fetch --tags origin
   git log --first-parent --format='%h %s' v0.9.0..v0.10.0
   ```

   Go by the tags, not by merge dates: one day can have several releases, and
   a release can span two days. Check existing links to avoid duplicates.

   Read the diff or linked docs to verify what users can do.
3. Include new capabilities, behavior changes, important fixes, meaningful
   performance improvements, and required migrations. Skip routine tests,
   CI, refactors, and copy edits unless they affect users. Leave out unmerged
   work and details of individual production strategies.

   Decide by a change's effect, not its type. Read `refactor` PRs too: include
   one that changes what users write or see, such as a renamed setting or a
   refused config. Always include a breaking change, which has a `!` in its
   title, as in `refactor(simulator)!: …`, or a `BREAKING CHANGE` note, and say
   how to migrate.

## Organize each release

Use one heading per release, newest first, with the version linked to its tag on
GitHub:

```md
## [v0.10.0](https://github.com/monad-xyz/monte/releases/tag/v0.10.0) (2026-12-27)
```

The date is when the release was published, in Pacific time
(`America/Los_Angeles`). This command prints it for `v0.10.0`:

```sh
TZ=America/Los_Angeles date -d "$(gh release view v0.10.0 --json publishedAt -q .publishedAt)" +%F
```

On macOS, use `gdate` from Homebrew's `coreutils` instead of `date`.

Separate releases with `---`. Use only these `###` headings, in this order,
and omit empty sections. Apart from **Narrow fixes**, they match the topics in
the [release notes](../operations/deployment.md#releases).

| Heading | What belongs here |
| --- | --- |
| Strategy & Runtime | Strategy configuration, actors, risk checks, and live trading behavior shared by all venues |
| Signals | Signals, the signal graph, signal sampling, and model fitting |
| Simulator | Historical replay, strategy simulation, fill models, and simulated latency |
| Venues | Trading venues and data-only sources: supported products, order handling, reconciliation, recorders, and feeds |
| Tools | LiveViewer, dashboards, CLI tools, and deployment |
| Narrow fixes | Fixes limited to specific configurations, uncommon conditions, or minor display and diagnostic issues |

Under each topic, group bullets by type of change with these `####`
subheadings, in this order. Omit empty ones. **Narrow fixes** has no
subheadings.

| Subheading | What belongs here |
| --- | --- |
| Features | New capabilities and intended behavior changes, usually `feat` PRs |
| Bug Fixes | Corrections to existing behavior, usually `fix` PRs |
| Performance Improvements | Changes that make something faster or use less memory, usually `perf` PRs |

Start from the type in the PR title. Put a `refactor` that affects users under
**Features**. If a bullet covers several types, use
the one that matters most to users.

Place each change where users would look for it. For example, put a new
trading venue under **Venues**, along with a recorder fix that affects all
feeds. Put a Quoter change that applies to every venue under **Strategy &
Runtime**. Group related changes in the same release and split unrelated
changes into separate bullets. If related changes shipped in different
releases, give each release its own bullet that covers only what it added. Put
each performance improvement in the section for the feature it affects.

Within each subheading, order bullets by descending importance to users.
Weigh the consequences of missing a change and how many users it affects.
Lead with required migrations, changes to trading behavior, critical fixes,
or major new capabilities. Keep required migrations and fixes with serious
trading or data integrity consequences under their topic.

Collect the remaining narrow fixes under **Narrow fixes** at the end of the
release. Name the affected feature or venue in each bullet. If a change
also adds a major capability, describe it separately under its topic.

Rank performance improvements by the size and reach of the improvement.

## Write and verify

- Give each bullet a **bold subject** and explain the effect in one or
  two sentences. State any action users need to take. Use the
  [glossary](../glossary.md) and put identifiers and flags in backticks.
- For performance improvements, state what gets faster, uses less memory, or
  has lower latency. Include numbers only when supported
  by measurements.
- Link to relevant docs using paths relative to `docs/changelog.md`. End
  each bullet with the supporting pull request links in parentheses, separated
  by commas when there are several. Follow this example from the changelog.

  ```md
  - **[`PassiveOFIImpulse`](signals/passive-ofi-impulse.md)** now matches trades to book reductions at the execution price ([#901](https://github.com/monad-xyz/monte/pull/901)).
  ```

- Check versions, dates, heading order, bullet priority, and links. Review the
  diff for unintended changes to earlier entries. Run `npm --prefix apps/docs run build`
  from the repo root.
