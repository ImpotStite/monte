# Updating the changelog

The [changelog](../changelog.md) summarizes what changed for monte users each day.

## Select changes

1. Check the latest entry and review the first-parent history of the current
   `origin/main`. Include the latest listed day in your review so you catch
   changes merged later that day. Check existing links to avoid duplicates.
2. Group merges and squash commits by their committer timestamp on main in
   Pacific time (`America/Los_Angeles`). Each day starts at midnight PT and
   ends just before the next midnight, including daylight saving transitions.
   Use the command below. Git’s `%cs` uses the commit’s recorded offset and
   can put a late evening merge on the wrong day.

   ```sh
   TZ=America/Los_Angeles git log --first-parent --date=format-local:%F --format='%cd %h %s' origin/main
   ```

   Read the diff or linked docs to verify what users can do.
3. Include new capabilities, behavior changes, important fixes, meaningful
   performance improvements, and required migrations. Skip routine tests,
   CI, refactors, and copy edits unless they affect users. Leave out unmerged
   work and details of individual production strategies.

## Organize each day

Use one `## YYYY-MM-DD` heading per day, newest first. Separate days with
`---`. Use only these `###` headings, in this order, and omit empty sections.
Apart from **Narrow fixes**, they match the topics in the
[release notes](../operations/deployment.md#releases). Days before 2026-12-25
use older headings; leave those as they are.

| Heading | What belongs here |
| --- | --- |
| Strategy & Runtime | Strategy configuration, actors, risk checks, and live trading behavior shared by all venues |
| Signals | Signals, the signal graph, signal sampling, and model fitting |
| Simulator | Historical replay, strategy simulation, fill models, and simulated latency |
| Venues | Trading venues and data-only sources: supported products, order handling, reconciliation, recorders, and feeds |
| Tools | LiveViewer, dashboards, CLI tools, and deployment |
| Narrow fixes | Fixes limited to specific configurations, uncommon conditions, or minor display and diagnostic issues |

Place each change where users would look for it. For example, put a new
trading venue under **Venues**, along with a recorder fix that affects all
feeds. Put a Quoter change that applies to every venue under **Strategy &
Runtime**. Group
related changes on the same day and split unrelated changes into separate
bullets. Put each performance improvement in the section for the feature it
affects.

Within each section, order bullets by descending importance to users.
Weigh the consequences of missing a change and how many users it affects.
Lead with required migrations, changes to trading behavior, critical fixes,
or major new capabilities. Keep required migrations and fixes with serious
trading or data integrity consequences in their feature sections.

Collect the day’s remaining narrow fixes under **Narrow fixes** at the end
of the day. Name the affected feature or venue in each bullet. If a change
also adds a major capability, describe it separately in its feature section.

Keep `(perf)` bullets last and rank them separately by the size and reach
of the improvement.

## Write and verify

- Give each bullet a **bold subject** and explain the effect in one or
  two sentences. State any action users need to take. Use the
  [glossary](../glossary.md) and put identifiers and flags in backticks.
- For performance improvements, put `(perf)` before the bold subject, as in
  `- (perf) **Replay** …`. State what gets faster,
  uses less memory, or has lower latency. Include numbers only when supported
  by measurements.
- Link to relevant docs using paths relative to `docs/changelog.md`. End
  each bullet with the supporting pull request links in parentheses, separated
  by commas when there are several. Follow this example from the changelog.

  ```md
  - **[`PassiveOFIImpulse`](signals/passive-ofi-impulse.md)** now matches trades to book reductions at the execution price ([#901](https://github.com/monad-xyz/monte/pull/901)).
  ```

- Check dates, heading order, bullet priority, and links. Review the diff for
  unintended changes to earlier entries. Run `npm --prefix apps/docs run build`
  from the repo root.
