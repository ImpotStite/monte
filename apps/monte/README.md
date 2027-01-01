# monte console

Operator console for live strategies, under the monte name and wordmark. It reads the same backend as the
LiveViewer (`crates/live_viewer`) and answers one question first: does
anything need my attention right now?

It carries the monte wordmark (the "m" alone as the tab icon) and sets type
in the LiveViewer's families, Inter and Roboto Mono, bundled in
`src/ds/fonts.css`, so the two UIs read alike.

- **Overview.** The fleet's net PnL over time (15m, 1h, 4h or since the
  oldest run began) and how much it moved, with volume, fees, fills and PnL
  over volume. Each currency has its own PnL; they are never added together.
  Under it, what needs attention and the strategies. The table shows the
  strategies reporting now (**Online**, the default), those online in
  Normal or Reduce mode, excluding pauses and off hours (**Running**),
  or every one seen (**All**). One **Filter** control narrows it by health
  and by instrument; it names the filters that are on and its cross clears
  them.
- **Alert rules.** Telemetry lost or delayed, an invalid feed (crossed,
  gapped, stale), drawdown near the reduce or shutdown limit, Reduce or
  Stopped mode, an invalid PnL mark, a burst of log errors (five in a
  minute; single rejects are routine for a quoting strategy and only count
  in the table and the log), and gas running low (under two hours at the
  current rate of spend, critical under thirty minutes or when empty). They
  are in `src/lib/health.ts`.
- **Acknowledging** an alert (the check beside it) stops it counting toward
  "Needs attention", the fleet health counts and the tab title, until it
  changes or clears. Acknowledged alerts leave the list; **Show acknowledged**
  by the table's title brings them back, to be undone. A strategy stopped on purpose or
  retired is the usual case.
- **Strategies table.** Overview shows each strategy's drawdown on the way
  to its stop limit: the mark is the reduce limit, and past it the track is
  hatched. Execution has the counters of orders; a custom layout can also
  pair submits with cancels and order rejects with cancel rejects, sorted by
  the top number.
  Narrow the table by market (search, `Only`, counts per market). Δ mid is each
  actor's fair value against its book's mid, one figure per value. With controls
  on, each row's mode can be changed from the table, behind the same
  confirmation as on the strategy page. Fleet totals leave out strategies
  that stopped reporting (the backend keeps them listed); their alert still
  counts.
- **Columns → Customize columns…** starts from the current preset. Drag
  the shown metrics into order or focus a grip, press Space, move with
  the arrows and press Space again. Escape cancels a move. Hide a pair
  to add its counters separately. Strategy and Mode stay first.
  Changes save locally as **Custom**. Switch between the four presets
  and Custom without losing edits. **Restore defaults** clears Custom
  and returns to Overview. A link with `columns=custom` uses the recipient's
  own layout, falling back to Overview if they have none.
- **Modes from the table.** Locked until asked for, so a stray click cannot
  reach a strategy: **Modes locked** opens it for five minutes, or until the
  page is left. Each change still asks to confirm.
- **Alerts** take space only when there are any: one line per strategy. A
  click goes to what caused it: an error burst opens the log on its
  problems, with the burst's causes counted and its lines marked; a
  drawdown opens the limits; low gas opens the funds.
  Past four strategies the rest fold into one line that says how many, and
  how many of them are critical.
- **Nothing moves under the pointer.** While the pointer or the keyboard is
  in the strategies table its rows keep their order ("Order held" says when
  the sort has moved on) and alerts that come or go leave the table where it
  is. Out of the table, the rows glide to their new places.
- **Strategy page**, one per strategy, opened from the table, the navigation
  or the command menu. One screen says how it is: its figures (PnL, volume,
  fees, submits and cancels, markout, position, drawdown), the market it
  trades with its orders and fills on the price chart and the book beside
  it, its PnL against the high water mark, a stream of its fills or its
  orders, and its problems, each cause once with how often it happened in
  the last hour. With controls on, the header switches its mode and holds to
  stop, and the drawdown figure opens its limits. Under it are the tabs:
  markouts, every order, the log and the controls. A strip over the log
  shows when its lines were written, with the errors in red: dragging across
  it, or a press on a bar, leaves the lines of that time. Hours of silence
  before the rest are left off the strip, not off the log.
- **Book.** The strategy's orders on each price as `remaining / filled`,
  market trades, and its fair value against the midpoint. **Chart** opens it
  to the full width with its price grid and chart, and lists the open orders
  and where each stands: how far behind the touch, its edge against fair
  value, how much size can sit ahead of it at its price, and how long it has
  rested. That is the place to work out why an order is not filling. Only the
  markets the strategy trades are shown and streamed; any other book is on
  the Instruments page.
- **Price chart**: best bid and ask of a traded market, the strategy's fair
  value, its orders and its fills. Lines move only flat and straight up or
  down: a price holds from the snapshot that first carried it until the next
  one replaces it, and the line stops where the data did (a book no longer
  streamed, a lost connection) instead of being drawn on. 1, 5, 15 or 30
  minutes (`w`), shared with the Instruments charts.
- **Cards move.** Any card can be dragged by its header (six dots before
  its title) within its section, or from the keyboard: focus the dots,
  `Space`, arrows, `Space` (`Esc` puts it back). In Markouts, Orders
  and Controls the slots keep their sizes: a card dropped on another trades
  places with it, and each takes the size of the slot it lands in. The order
  is kept between sessions.
- **Markouts**: cumulative at each horizon the bot tracks, on the clock of
  the chosen range (15m, 1h, 4h, all), and by horizon for the run.
  Pointing at a horizon in either chart brings it forward in both.
- **Orders** lists the open orders, the fills this console saw (partial ones
  included), the actors and the funds. **Log** keeps milliseconds, colours
  order actions by side, links transactions to the explorer, and its
  Problems filter shows errors and warnings.
- **Instruments workspace.** Ladders chosen from a catalog, reordered by
  dragging their header (or from the keyboard: focus the grip, `Space`,
  arrows, `Space` to drop, `Esc` to undo; the figures under the title can
  be selected and copied instead), sorted by name or with the
  instruments a trading strategy uses first, kept between sessions. Each
  strategy row of the overview adds its instruments to the active view.
  Your existing list becomes **Main**. On the first visit with only this
  default view, a dismissible tip explains how tabs work.
  Choose **New view** to start empty,
  or use the view options (…) to duplicate, rename or delete the current view.
  Click a tab or press `[` or `]` to switch. Each view automatically saves
  its instruments and their order locally. Chart settings and levels are
  shared. Links carry the ordered instruments without local view names.
  An unfamiliar list opens in a separate **Shared** view.
  Three display modes:
  **Ladders** (level lists; any card can open its chart), **Price** (every
  instrument as a chart) and **Both** (every card with its chart). Charts show
  1, 5, 15 or 30 minutes; **Orders** turns our orders and fills on them on
  or off. 1 to 200 levels a side.
- **Ladder card.** Mid, spread, venue latency, publisher sequence and
  channel; our open bids and asks (count and remaining); fair value per
  value held, against the mid; with one strategy chosen, its position
  there. When several strategies trade a market, the card picks whose
  orders, fair value and fills it shows, or all of them. An unseeded book
  says so above the rows. Our orders at each price show by state: sent and
  not acknowledged (outlined), resting, and pending cancel (boxed `C`), each
  as `remaining / filled`; an order that filled completely stays 3 s where
  it filled. Past two marks in a row the rest fold into `+N`, listed in its
  tip. Market trades show 3 s by aggressor side, from the backend's
  totals, including those inside the spread.
- **Price grid and chart.** With the chart open the book is laid out on a
  fixed price grid: one row per tick, the empty ones and those inside the
  spread included, so equal distances mean equal prices. The tick is the
  smallest price step seen in the book; a book that has shown one price
  only is laid out on its price's last decimal until a second one shows
  the tick (the zoom label's tip says so). Rows stay where they are while the
  touch moves inside them and recentre only when it nears an edge (or on
  the centre button). The zoom is chosen to show at least four levels a
  side and the room the touch used in the last 15 s, grouping several ticks
  a row when needed (sizes summed); `−` and `+` set it by hand, the label
  goes back to automatic. A spread too wide to show tick by tick folds into
  one row. Prices deeper than the book the backend sends show `·`, not
  empty. Sizes far above the typical one on screen are marked. The chart
  beside it uses the grid's rows as its price axis: the spread as a band
  between best bid and ask, fair value per strategy, each of our orders as
  a line for as long as it rested at a price (with a dot while it still
  rests, a bar where it was canceled or moved), and our fills as arrows,
  hollow when only part of the order filled. Time ticks fall on round UTC
  times. The history is kept in the browser for 30 minutes from the
  stream. Prices start when the page opens; the orders and fills of a
  strategy on one market reach further back, read from its log, and a line
  marks where the prices begin.
- **Navigation** down the left: the pages, every strategy by worst alert
  with its dot, and Settings. `⌘B` folds it to icons and dots.
- **Top bar** with back and forward, search centred, fleet health counts that stay in view on every
  page, connection and control state.
- **Health**, from the connection pill at the top bar's right: the last hour
  of the backend connection and of each strategy, a row each, one bar a
  minute coloured by the worst it was (grey when healthy, hatched when nobody was looking),
  and every market data feed the strategies read with its last tick and any
  problem. The console records the hour itself, as the backend keeps no
  such history, and keeps it between launches.
- **Settings** (`g` `,`): every preference in one place (theme, sounds,
  notifications, single-key shortcuts, chart ranges, book depth, card
  order), and the backend and controls this console runs with.
- **Appearance** (in Settings): Dark by default, with Light and System as options. A
  list of themes, neutral and tinted, tried on by pointing at one; a custom
  theme from two colours (frame and accent) beside a small console drawn in
  it, moved where it would not read; bid/ask and gain/loss colours of
  their own; comfortable or compact density. Themes change the frame,
  surfaces and accent only: alert colours never change.
- **Command menu** (`⌘K` or `/`) to jump to any strategy, market, section or
  view.
- **Funds**, per wallet: deposit value, MON for gas and how long it lasts at
  the current rate, and every balance, with a link to the explorer. The
  strategy reads balances every 30 s; one that failed or is older than 90 s
  shows as unavailable, not as a number that may no longer hold.
- **Simulations** (`#/simulations`, `g` then `m`) lets you [run offline simulations](#run-an-offline-simulation),
  [import local results](#import-simulation-results) or browse backend runs. Backend runs have a card per run and a row per case with PnL
  (and after gas, when the spec counts it), max drawdown, fills, volume, the
  passive share, the reject rate and the furthest position. Ticking two to
  four cases shows their figures side by side, the best comparable values in
  bold, and their PnL on one clock (each from its own start when their days
  differ). A case opens as a strategy does, with its figures and four tabs:
  PnL with its drawdown and position, where it came from (spread captured,
  adverse selection, fees, inventory and gas, as a waterfall down to the
  net) and what each day made; fills against the fair value, a window
  that centres on the fill picked in the table; order traffic and rejects by
  reason; and, when the same strategy ran live over those days, the two
  against each other. The pages say they are not live and offer no control.
  The backend serves them at `GET /simulations` (every run, with each case's
  summary) and `GET /simulations/<case>` (its states cut down to a chartable
  size, fills, hourly traffic and rejects, and optionally `breakdown`:
  `spread − adverse − fees + inventory = pnl`); today only the mock does
  (`mock/simulations.mjs`, synthetic numbers), and a backend without them is
  shown as such.
- **Links keep the view.** The URL carries the columns, the view and the
  health and market filters of the overview (`#/overview?columns=risk&show=all&health=critical&market=OKX.BTCUSDTP`),
  the section of a strategy page (`#/strategy/<id>?tab=log&log=errors`), the cases
  compared (`#/simulations?compare=<case>,<case>`) and a case's tab
  (`#/simulations/<case>?tab=fills`), and the
  instruments, view, chart window, orders, levels and open charts of the
  Instruments page (`#/markets?markets=KURU2.MONUSDC,OKX.BTCUSDTP&view=both&window=15m&levels=12`).

### When something goes wrong

- **No strategies** in the top bar means the viewer reported a connected
  backend with an empty strategy list. Strategy subscriptions run separately
  from market data. The instrument count in Overview covers only instruments
  used by those strategies. Choose **Check backend** in the empty table for a
  one-time read of `/state.json`. If it lists strategies, **Reconnect stream**
  requests a fresh snapshot. If it also returns zero, check the selected
  destination, strategy publishers and viewer subscriptions. The check never
  changes the live state or enables controls.
- **The console loses the backend** (a tunnel drops, the laptop sleeps):
  after three seconds a banner says since when the data is frozen and when
  it tries again, and the page dims. Telemetry ages stop with the data, so
  no strategy is reported as gone quiet for what is the console's own
  problem. It reconnects by itself, waiting 1, 2, 5, 10 and then 30 s
  between attempts (**Retry now** skips the wait). The backend only sends
  what changed, so a quiet stream is not a dead one: after 5 s without
  updates the console asks the backend's `/healthz`, and reconnects only if
  it does not answer ("No updates from the backend").
- **A control gets no reply** (the strategy is busy, the request times out):
  the console says it may have applied and watches the strategy's status as
  for any accepted change. While a control is on its way, the controls wait,
  except Stop: a slow backend is when it matters most, so it can always
  overtake another change (but not a Stop already sent). A hold-to-confirm
  button shows its check only once the backend took the change.
- **The data is old**: while the data is frozen, or the strategy's own
  status is not current, only Stop remains available. Reduce can resume
  trading from Stopped. Confirmation rechecks the session, mode, connection,
  limits and immediate effect before sending. Every confirmation
  says how old the status it is based on is, and new drawdown limits at or
  below the current drawdown are flagged as acting the moment they apply.
  The form shows the distance to each limit as it is typed. The Controls tab
  lists what this console sent, from what to what, and how each one ended.
  The top bar separates connection health from execution mode. The mock
  identifies itself. Missing execution metadata displays Unknown and must
  be treated as potentially real.
- **The backend refuses controls** (started read-only, or it wants a
  control token the console was not given): the first refusal turns every
  control into a note that says which, in the Controls tab.
- **A market's feed is crossed, gapped or stale**: its ladder card says so
  in red, whatever its book claims; prices on it may not be the market's.
  On the price grid, the rows a crossed book spans are edged in red, and a
  bid at an ask's price shows beside it rather than being dropped.
- **No data has arrived yet**: the overview says it is waiting for the
  backend rather than "All clear", and totals show "—".
  A drawdown limit of 0 is off, as the bot treats it.
- **The backend is read-only, or wants a control token**: the console asks
  on connection and recovery, retrying an inconclusive or refused check
  every 15 seconds. Only Stop is available during an inconclusive check.
- **A feed has not been seeded yet** (just after a start): a warning, not a
  critical; the strategy does not quote on it until its first snapshot.
- **A control is accepted but not yet applied**: the mode shows where it is
  going ("Reduce → Normal…") and the controls wait until the strategy's
  status shows the change. If it has not after five seconds, the console
  says so instead of assuming it worked.
- **The tab is in the background**: its title names the page and carries
  the worst open alert ("2 critical alerts · Overview · monte"), or the
  connection when that matters more ("Not connected", "Disconnected",
  "Backend degraded"); its icon shows the same. Desktop
  notifications for new critical alerts, a strategy changing mode by itself
  and a lost connection can be turned on from the command menu; they are only
  sent while the tab is not in front.
- **Alerts cover the whole fleet.** Acknowledging an alert never changes
  membership in Online or Running. Use All for stale, offline or unknown
  telemetry, or to inspect the last snapshot while the feed is down.

Markouts are shown as the strategy reports them: each fill marked to its
instrument's markout mark (the microprice without our own orders, see
`docs/glossary.md`) at each horizon, net of fees.

## Run an offline simulation

Use the local mock with `monte` or the mock and development server. Open
**Simulations → Run simulation**. The launcher appears only with a connected
mock through the same-origin proxy. It needs Python 3.10+ and does not
require trading controls. Live connections have no launcher.

1. Choose a prepared plan and check the hypothesis, data, UTC window,
   instruments, cases and suggested baseline. The built-in **Demo · Fee
   comparison** uses synthetic fills and needs no simulator binary.
2. Select **Start demo** or **Start simulation**. The local worker prepares
   inputs, runs the replay and writes the report. The demo counts processed
   fills. Recorded replays show the current stage and elapsed time because
   the simulator does not report a completion percentage.
3. You can leave Simulations or reload the page while the mock keeps
   running. **Cancel run** asks for confirmation. A cancelled or failed
   run cannot be imported. Only one run can be active at a time.
4. **Save & review** verifies the report and saves it to **Imported**.
   A single case opens directly. A batch replaces the current comparison
   with the first four cases, including the suggested baseline if necessary.
   The demo should show 24 fills per case and a PnL difference of +0.2544 USDC.
   The mock keeps only the last five runs in memory. Save reports before
   closing the mock or starting enough runs to evict them.

### Ask the research agent

The local mock offers an optional **Ask agent** dialog. It uses a signed-in
Codex CLI with structured output. Model requests use your account and may
incur usage charges. Simulation execution remains local. The agent is off
by default and is unavailable on live connections.

Start the mock with the agent enabled using one of these commands.

```sh
MONTE_SIMULATION_AGENT=codex monte
# Or, for browser development from apps/monte
MONTE_SIMULATION_AGENT=codex npm run mock
```

Use Python 3.10+ for recorded plans. If your default interpreter is older,
set `MONTE_SIMULATION_PYTHON` to the path of a compatible interpreter before
starting the mock. The synthetic example works without a simulator binary.

1. Open **Simulations → Ask agent**. Pick **Compare fees** to fill in a
   sample request, then edit it or select it again to clear it. Expand
   **Shared with Codex** to check what leaves the console. Send with the
   arrow or Cmd/Ctrl+Enter. Enter adds a line. Stopping a reply restores
   your request for editing.
2. Ask follow-up questions or refine the proposal. **Review plan** shows the
   actual inputs. **Back to chat** or Escape returns to the conversation.
   Use the close button in the top corner to dismiss the chat. Clicking
   outside the dialog leaves it open.
   Only **Start demo** or **Start simulation** launches a job.
3. Use **Analyze** on a completed run with up to eight cases. Check the
   numbered cases in the dialog before sending. Verify the explanation
   against **Save & review**. Responses are suggestions and can be wrong.

For recorded data, ask which instruments have local samples. The worker
checks filenames and time spans under the supported test fixture folders.
It uses the longest eligible single file per instrument and reserves a
warm-up period. These short windows are for workflow checks. File coverage
does not guarantee uninterrupted data or a valid book throughout the replay.
The agent can propose 2–4 fee values for the demo or baseline edges for a
post-only Quoter. The first is the baseline. The worker validates the
values, constructs the strategies and calls `SimulationResearch.prepare_plan`
in a private temporary directory. It reconstructs the plan and verifies
its fingerprint on approval. The model cannot provide commands or paths.

The mock sends Codex the request, up to four previous exchanges and the
available sample descriptions. For analysis it also includes the replay
window, numbered case metrics, baseline flags and any agent-proposed market
and values. It omits custom case labels, paths, strategy files and private
research notes. Keep sensitive details out of prompts. Closing clears the
conversation from the page. The mock keeps up to five validated proposals
in memory. The CLI runs in a temporary directory with ephemeral sessions,
user configuration ignored, read-only sandboxing, shell tools, apps,
plugins, hooks and web search disabled. Provider data policies still apply.

### Prepare a recorded replay

With a prebuilt release `strategy_simulation` in the repository's
`target/release` directory, the launcher also offers a five-case example
using recorded test data. To use a different installation, set
`MONTE_STRATEGY_SIMULATION_BINARY` to the absolute path of a trusted release
binary before starting the mock. The worker never builds a binary.

To review a plan before running it, point the mock at a private directory
outside the repository. This replaces the recorded example. The synthetic
demo stays available. You can preview plans even without the simulator.

```sh
export MONTE_SIMULATION_PLANS="$HOME/.monte/plans"
monte
```

Give the research agent the same directory and a hypothesis. Ask it to
check the available recording window and prepare a local plan for review.
For example, given a Python `StrategySimulationBatch` named `batch` with
a case named `control`, the agent can use the following code.

```python
import os
from pathlib import Path
from monte.simulation_research import SimulationResearch

plans = Path(os.environ["MONTE_SIMULATION_PLANS"])
study = SimulationResearch(
    plans / "width-01",
    title="Width comparison",
    hypothesis="Do wider quotes reduce rejects?",
    baseline="control",
    parameters="Only quote width varies.",
)
study.prepare_plan(batch)
```

Use a fresh folder for each plan. For a single `StrategySimulation`, omit
`baseline`. Preparing a plan writes the inputs without creating simulation
outputs or launching a process. Include dataset coverage and assumptions
in `dataset`, `parameters` and `limitations`. Keep the plan private because it
contains the full strategies. Completed reviews omit strategy definitions
and cannot serve as plans.

Open **Simulations → Run simulation** and choose the plan. Reopen the
dialog to pick up new plans. Restart the mock only if you change the
configured directory or binary path.

For manual preparation, each of the 1–32 plan folders needs these files.

- A runnable `simulation.json` for one strategy or a batch, with recorded
  data available locally. Relative data roots resolve from the repository.
  Keep strategy JSON files inside the plan folder. Each `strategy_path`
  resolves relative to that folder. Existing output paths are discarded.
- A `research.json` with a title and hypothesis. Optional inputs are
  `phase`, `training_end_ns` (decimal string), `baseline` (case name),
  `dataset`, `revision`, `parameters` and `limitations`. Use the same hypothesis
  for related trials. Leave findings and the recording timestamp out.
  For example, for a batch containing a case named `control` use the following.

```json
{
  "title": "Width comparison",
  "hypothesis": "Do wider quotes reduce rejects?",
  "phase": "training",
  "baseline": "control",
  "parameters": "Only quote width varies."
}
```

The worker checks the selected input fingerprint again before launch,
runs from temporary copies
and uses `SimulationResearch` to package the returned summary. The page
submits only a plan ID and a single-use ticket. It cannot supply commands,
executable paths or simulation files to the runner.

Runs time out after one hour. If the connection drops, check the latest
status before retrying. Restarting the mock clears the session. Previously
saved reports remain in the local library for that origin.

## Import simulation results

Open **Simulations → Import results** and choose a single output folder from
`strategy_simulation`. To try the comparison with recorded test outputs, choose
`tests/fixtures/simulations/kuru2_monusdc_20261204_multi_strategy` from the
repository root. Tick two to four rows, then open a case by name for the
per-instrument figures, UTC window and spec fingerprint.

For a synthetic walkthrough, run this from the repository root.

```sh
PYTHONPATH=src python3 apps/monte/scripts/research-demo.py
```

Import each of the four subfolders separately. In **01-training**, select
**Variant** then **Control**. The suggested baseline is Control. The variant
has +3 USDC PnL, +20 fills, +5 percentage points of passive volume and −1
percentage point of rejects relative to Control. Change **Baseline** to
reverse the comparison. **Table** and **Bars** use the same differences.
Add a case from **03-out-of-sample** to see how mixed phases are handled.
The demonstration uses synthetic figures and runs no simulation.

- **Runs** lists recent imports by recording time, falling back to import
  time. **By hypothesis** groups experiments across pages, ignoring case
  and extra whitespace. Open a group to review its runs. Selected cases
  stay in the comparison while browsing other groups.
- The baseline defaults to the only suggested case in the selection, or
  the first case selected. A manual choice takes precedence and travels
  with the comparison link. Rate changes use percentage points (pp).
- Include one `simulation.json`. If it declares `output.summary_json`, include
  that exact `summary.json` inside the selected folder. For a batch, select
  the common folder containing all the declared case outputs. Preserve the
  directory structure. A missing or ambiguous output rejects the entire run.
  Only older specs without declared summary paths can use an adjacent
  `summary.json` or `result.json`, including a combined `strategies` summary.
- Imported summaries count volume in base units. Monte keeps quantities for
  different instruments separate and checks positions, fills, volume and PnL
  for consistency. Sparse state records cannot establish a PnL curve or
  maximum drawdown.
- A case that stopped trading before the end, lost a book for good, began only
  reducing its position, had a silent feed or ran without its drawdown limits
  says so above its figures, in the list and, when it stopped trading, in the
  comparison. **Paused** is the time it could send no new orders, and **Why the
  venue refused** counts its rejects by reason. Summaries written before these
  fields existed show only what they have.
- Rankings, deltas and bars require the same phase, instruments, exact time window, a
  known common quote and matching declared replay conditions. These include
  fees, gas, simulator settings, data source, initial positions and any
  declared dataset, revision and training cutoff. The check cannot verify recording contents
  or determine whether the experiment is statistically meaningful.
- The picker reads up to 256 cases and 8 MiB of relevant JSON. Monte saves
  the selected metrics, names, notes, time window and spec hash in local
  browser storage for this origin. It skips strategy files and CSVs. No files
  are uploaded. Reimporting the same experiment refreshes the title
  and notes in place. **Remove** deletes the local copy. Links require the
  same import on the receiving device. Older imports without validation
  metadata require reimporting from the original folder.
- The library loads ten runs at a time plus linked comparisons. Opening a
  case reads just its run. When local storage is unavailable, the page warns
  that imports will last only until reload.
- Switch between **Imported** and **Backend** to change sources. Switching
  clears the comparison. Importing results never starts or deploys a strategy.

An optional `research.json` beside the spec or at the selected folder root
adds context from a researcher or agent. All fields are optional strings.
Keep the title within 120 characters and each note within 4,000. Monte shows
the notes as unverified text and reads metrics only from the simulator summary.
The spec hash identifies the exact spec file. Keep the strategy files and
recorded data separately to reproduce the experiment.

Use `phase` values `training`, `validation`, `out_of_sample` or `unspecified`
(default). A batch can name a case in `baseline`. Supply `training_end_ns`
as a decimal string for the exclusive training cutoff. Monte rejects training
past the cutoff and evaluation starting before it. Phase labels come from
the author. Without a cutoff, overlap cannot be checked. A different
`recorded_at` timestamp (ISO 8601 with timezone, millisecond precision)
preserves repeated trials with identical results.

```json
{
  "title": "Quote width sweep",
  "hypothesis": "Wider quotes may reduce adverse selection.",
  "phase": "training",
  "findings": "Compare fill counts and net PnL across widths.",
  "limitations": "Short replay window. No out-of-sample validation.",
  "dataset": "Recorded test window",
  "revision": "Source revision used for the replay",
  "parameters": "Only the quote width varies."
}
```

### Export a research review

Pass the optional `research` argument to `StrategySimulation.run`,
`StrategySimulationBatch.run`, or the remote client's `run_simulation`
or `run_simulation_batch`. For example, given an existing batch with a case
named `control` and a known training cutoff, use the following.

```python
from pathlib import Path
from monte.simulation_research import SimulationResearch

review = SimulationResearch(
    directory=Path("reviews/width-01"),
    title="Quote width sweep",
    hypothesis="Wider quotes may reduce adverse selection.",
    phase="validation",
    training_end_ns=training_end_ns,
    baseline="control",
    parameters="Only the quote width varies.",
)
result = batch.run(repo_root, research=review)
```

Choose a new local directory separate from the simulation outputs. After a
successful run the runner writes `simulation.json` with the replay settings,
`summary.json` with the returned metrics and `research.json` with the supplied
context, recording time and SHA-256 digests of the two files. Import this
directory. A digest mismatch rejects the import. The digests detect file
mix-ups and do not authenticate the author. The review spec omits strategy
files and output paths and cannot rerun the experiment. Keep the originals.
Include only shareable names and notes. Add findings after reviewing the
results. The exporter never generates conclusions. Omitting `research`
leaves the runner's output unchanged.

## Run

Needs Node 22.18 or newer. Install once:

```sh
cd apps/monte && npm install
```

### Desktop shortcuts for development

On macOS, with the [desktop prerequisites](#desktop-app) installed, run
`npm run setup` from `apps/monte`. It links `~/.local/bin/monte` to this
checkout. It leaves existing commands and shell profiles alone. If needed,
add `~/.local/bin` to your PATH as shown by setup. Keep the checkout in
place and run these commands from any directory.

```sh
monte               # start the synthetic backend and open the desktop app
monte live          # use the desktop SSH tunnel and saved connection
monte --check       # start a temporary mock, verify synthetic strategies and exit
monte live --check  # check local tools only, without opening SSH or the app
monte --help
```

Both launch modes build the console with controls and click trading disabled.
The mock uses a free local port and exits with the app. Quit with ⌘Q before
switching modes. The first SSH launch opens the introduction even if you
finished it with the mock. A saved SSH connection can start immediately.
Choose **Monitor → Connection…** to open **Settings → Connection**. To remove the shortcut,
unlink `~/.local/bin/monte` after confirming it still points to this checkout.

### Browser development

Against the synthetic backend, no server access needed:

```sh
npm run mock      # synthetic backend on :8787
npm run dev       # console on http://127.0.0.1:8790
```

`MOCK_INCIDENTS=1 npm run mock` also replays an incident every few minutes:
one strategy stops by itself, restarts, and is set back to Normal, logging
each mode change as the bot does. `MOCK_CONTROL_TOKEN=<token> npm run mock`
wants that control token instead of refusing every control as read-only,
as a viewer started with a fixed token does. `MOCK_LOG=fields npm run mock`
sends log lines as fields rather than as text; the console reads both
(`src/lib/logLine.ts`).

Against production, through an SSH tunnel to the LiveViewer host. The host
is reached through a jump host: ask the team for the `~/.ssh/config`
entries, then (here the tunnel uses local port 18787, so the mock can keep
8787):

```sh
ssh -N -C -L 18787:127.0.0.1:8787 <liveviewer-host>    # leave it open
MONTE_BACKEND=http://127.0.0.1:18787 npm run dev
```

`curl http://127.0.0.1:18787/healthz` answers `ok` once the tunnel is up.
Leave controls off against production unless you mean to use them.

The dev server forwards the API paths (`/events`, `/state.json`,
`/strategy-log`, `/strategy-history`, `/strategy-control`, `/healthz`) to the backend, so
the browser uses one origin. The Host header goes through unchanged: the
backend accepts a control whose Origin matches its Host, so one sent from
the console passes and one from any other site is still refused. `npm run build` writes a static bundle to
`dist/`; `npm run preview` serves it with the same forwarding.

| Variable | Default | Meaning |
| --- | --- | --- |
| `MONTE_BACKEND` | `http://127.0.0.1:8787` | LiveViewer backend the API paths go to |
| `MONTE_PORT` | `8790` | Port the console is served on |
| `MONTE_CONTROLS` | off | `1` shows working strategy controls |
| `MONTE_CLICK_TRADING` | off | `1` (with `MONTE_CONTROLS=1`) builds in click trading; only for a runtime that takes order commands |
| `MONTE_CONTROL_TOKEN` | empty | A backend's fixed control token; without it, the token in the backend's page is used |
| `MONTE_BACKEND_URL` | empty | Call the backend directly instead of through the dev server |

Controls are off unless `MONTE_CONTROLS=1`. With them on, every mode
change and limit change asks for confirmation in a dialog. Stopping from the
strategy's header and resetting the high water mark are confirmed by holding the
button down instead (from the keyboard they open the dialog). A backend
started with `--read-only` still refuses them all. The setting is read
when the console is built or served.

Controls carry the backend's control token in `X-Control-Token`, added by
the dev server (and by the desktop app) only to the controls the console's
own page sends: the browser never holds it, and a request from any other page
or program goes on without it.

- **No setting needed** for a backend on a loopback address with neither a
  fixed token nor `--read-only` (production, reached through the SSH tunnel):
  it makes a new token at every start and puts it in its own page, and the
  console reads it from there, as that page does. Whoever can load that page
  can read the token anyway, so nothing is given away and nothing has to be
  handed out. When the backend refuses it, it restarted: the token is read
  again (the desktop app sends that control again at once; the dev server
  has it for the next one).
- **A fixed token** (`LIVE_VIEWER_CONTROL_TOKEN`): the backend never puts it in
  its page. Set `MONTE_CONTROL_TOKEN` to the same token where the console is
  served; it comes first.

Neither reaches a backend called directly (`MONTE_BACKEND_URL`).
`MOCK_EMBED_TOKEN=1 npm run mock` behaves like the loopback backend.

### Click trading

Orders placed by hand from a book's price grid (a ladder opened wide), into
the strategy that trades the book. Built in only with `MONTE_CLICK_TRADING=1`
(and `MONTE_CONTROLS=1`): it needs a runtime that takes order commands, and
today's refuses them. Off until armed in Settings → Connection,
next to Controls, and never kept: every launch starts disarmed, and it
disarms itself after 15 minutes unused or once the backend refuses controls
(the bar above the grid then says why). While armed, the top bar says so in
red and disarms with one click, and the grid's rows hold their zoom so a
price never moves from under the pointer.

- **Where**: only the price grid, whose rows stay put, never the level list,
  whose rows move with the book (a row of several ticks opens the ticket at
  its own price, to move to any tick there). Only a book a strategy trades,
  with a valid feed (not stale, gapped or crossed), current data and the
  strategy not stopped. The bar above the grid says why when it cannot trade.
- **A ticket for every order**: a click on a price (or Enter on it; ↑ and ↓
  move between prices) opens a ticket beside it. The side comes from the row;
  inside the spread, from which side of the mid the price is on, and at the
  mid itself the ticket asks. It shows the price (↑ ↓ a tick, Shift ten), the
  size last sent on that market, post-only (always, on UNIV3 and UNIV4), what
  it is worth, where it sits against the mid, and the strategy it goes into;
  the send button repeats side, size and price. What the strategy would
  refuse (between ticks, a post-only order that crosses, one that does not
  lower the position while reducing) cannot be sent, nor an order priced more
  than 20 bps through the far touch, and the ticket says why. A size ten
  times the last one sent there is flagged. Amounts take a point for
  decimals; a decimal comma is refused, never read as thousands.
- **No answer**: the order may have been placed. The request is kept for the
  market, not the ticket: until it is settled, every ticket there offers only
  the same request again (it carries a `request_id`, so it is never placed
  twice), or letting it go. Click trading does not disarm meanwhile.
- **Manual orders** are marked with a solid `M` chip beside the strategy's
  own, and `Manual` in the orders table; a click on the chip cancels them,
  armed or not: cancelling only lowers risk. The bar above the grid cancels
  every one on the book, in whichever strategy holds it.
- **Sounds** (Settings → General) mark only these moments: arming,
  disarming, and an order placed or not. Nothing else in the console sounds.

The strategy takes them as `place_order`, `cancel_order` and
`cancel_manual_orders` controls under its `Manual` actor, so its own actors
leave them alone; it cancels them when it stops. `MOCK_CONTROL_TOKEN=x npm run
mock` with `MONTE_CONTROL_TOKEN=x MONTE_CONTROLS=1 MONTE_CLICK_TRADING=1 npm run dev` tries it all
on synthetic data.

## Desktop app

`src-tauri/` wraps the same console in a macOS window. It needs nothing
from a terminal: the app opens the SSH tunnel itself and serves the console
and the API paths on one local origin, as the dev server does, so controls
pass the backend's origin check with no change on the server.

- **Tunnel.** The app runs the system `/usr/bin/ssh` with your
  `~/.ssh/config`, so jump hosts, keys, the agent and the keychain work as in
  a terminal. It opens `-L` on a free local port, watches it and reopens it
  after 1, 2, 5, 10 and then every 30 seconds if it drops. ssh runs with
  `BatchMode=yes`: the key must load without a prompt and the host key must
  already be known, so run `ssh <liveviewer-host>` once in a terminal first.
- **Introduction.** Direct connections (including the mock) and SSH tunnels
  remember completion separately. The first launch of each opens five short
  steps covering a welcome, the connection, what controls can do and how Stop
  is held, notifications and
  sounds, and the keys that matter. The connection step asks for the SSH host
  and the backend port on that host. It offers the aliases of `~/.ssh/config`
  (read only, nothing is connected to until you choose), the one that already
  forwards the backend's port first, and takes `user@machine`
  too. "Find the backend" asks each of those hosts, when you press it, whether
  the backend answers there on that port (ssh's own `-W` forwarding: nothing
  runs on the server and no local port opens), and marks each result without editing the form. It shows the tunnel, the backend and the data coming up one by one, and
  when ssh fails it says what to do (an unknown host key, a key not loaded, a
  name ssh does not know, a VPN to connect), with the command to copy. It is
  the one step that waits for a connection, an exact health reply and a
  complete connected snapshot. The main desktop window waits for the
  first launch decision before showing the console. An opaque screen covers
  the introduction while it loads. Saving during setup resumes Connect even
  if the connection changes before the save response arrives.
  Each window belongs to a connection generation. A previous generation
  cannot send controls to a new destination. Acknowledgements are scoped
  to the destination and strategy session, health history to the destination. Host and port are saved in
  `~/Library/Application Support/foundation.monad.monte/settings.json`, never
  in the repository. Monitor → Connection… (⇧⌘,) opens Settings → Connection,
  where you can edit the destination and check the tunnel and backend.
  Saving there reloads the same tab. Direct connections show status only.
  Settings → General replays the introduction. The modal contains keyboard focus and returns it on
  close. Skip and Open monte share an exit animation, skipped with reduced
  motion. The Controls step has a practice hold with no backend request.
  Illustrations pause in hidden windows and respect reduced
  motion. The console keeps a static glow and does not render it behind the
  introduction. Strategy views, charts and instruments load on demand.
- **Local origin.** The console is served on `http://127.0.0.1:18790` (another
  free port if that one is taken; preferences are kept per port). Requests
  whose Host is not that address, and connection changes posted from any
  other page, are refused.
- **Controls** follow `MONTE_CONTROLS` at build time, as in the browser.
  The control token is read from the backend's page, or comes from
  `MONTE_CONTROL_TOKEN` when the app is started from a terminal (`npm run
  desktop`, `--headless`), and is added the same way, only to controls from
  the app's own pages. A control refused because the backend restarted with
  a new token is sent once more with it. Every request goes to the
  backend on its own connection, so none is passed on without its head
  being read.

What the app adds to the console:

- **System notifications.** The same alerts the tab announces (new critical
  alerts, a strategy acting by itself, a lost connection), as macOS
  notifications, requested by default. Settings offers a delivery test.
  A successful submission does not establish system permission. They come while
  monte is not in front, hidden or on another desktop. Clicking one brings
  monte forward on the view it was left on.
- **Menu bar item and Dock badge.** The item shows the open alert count with
  the worst severity's colour, and nothing while all is well. Its menu lists
  each strategy with its state and PnL (choosing one opens it), the tunnel's
  state and the connection step. The Dock icon carries the open alert count.
- **Closing the window hides it.** monte keeps the tunnel, the stream and the
  alerts running from the menu bar until it is quit (⌘Q or Quit monte). The
  page runs unthrottled while hidden, so alerts keep their timing.
- **⌃⌥M from any app** brings monte forward, or hides it if it is in front.
- **Watch window.** ⇧⌘M, Monitor → Watch window or the menu bar item opens
  a small window in the screen's top right corner, kept above every other
  app and on every desktop: a status line and one row per strategy (worst
  first) with its PnL, drawdown against the shutdown limit, its mode when
  not Normal, and its open alert. Clicking a row brings the main window
  forward on that strategy. `#/watch` shows the same view in a browser.
- **Drawer.** ⇧⌘D, Monitor → Drawer or the menu bar item puts a tab on
  an edge of the screen, above every app and on every desktop. Its dot
  takes the colour of the worst open alert. Drag it anywhere along any
  edge of any screen. It holds to the edge and slides along it, comes free
  past a short pull, and catches the nearest edge again. Pushed into a
  corner it turns onto the next edge, and thrown, it lands on the edge it
  was heading for. On a screen with a camera notch it starts in the notch,
  as a black island around it: the state on its left, the fleet's PnL on
  its right. Slid along the top edge towards the notch, the tab is drawn
  in and grows into the island; slid away, it lets go. A click opens it into a panel: totals, every strategy
  with a PnL sparkline and drawdown gauge, and for the strategy chosen its
  limits, positions and alerts, which can be acknowledged there (every
  window sees it). It folds back when monte loses focus unless pinned, and
  it reopens where it was left. Changing modes or limits stays in the main
  window. The page computes the motion (`src/lib/drawerMotion.ts`) and
  the app moves the window one frame at a time.
- **More windows.** ⌘N, or the button in a strategy's header or on a book
  card, opens that view in a window of its own (on Instruments, ⌘N takes
  the focused book). Extra windows show the live data but keep their
  preferences to themselves and stay silent: notifications, the badge and
  the menu bar item come from the main window only.

The page asks the app for these with POSTs to its local server
(`/__desktop/notify`, `/signal`, `/window`, `/focus`, `/watch`, `/drawer`),
refused from any other origin; the drawer also reads its screens with a GET
on `/__desktop/drawer`. `src/lib/desktop.ts` makes these calls, and does
nothing in a browser.

Needs Rust (the version in `rust-toolchain.toml`) and the Xcode command line
tools. The crate has its own Cargo workspace and does not build with the
crates at the repository root.

```sh
npm run desktop          # build the console, run the app in debug
npm run desktop:build    # src-tauri/target/release/bundle/macos/monte.app
npm run desktop:test     # the shell's unit tests
```

`MONTE_BACKEND=http://127.0.0.1:8787 npm run desktop` skips the tunnel and
uses that backend directly, for the mock. `monte-desktop --headless dist`
runs the proxy and tunnel without a window, serving `dist/` from disk; it is
there for testing where no window can open.

The app is not signed. It runs on the Mac that built it; giving it to other
Macs needs a Developer ID signature.

## Keyboard

Everything can be done from the keyboard. `?` shows every shortcut, this
page's first, with a search; `⌘K` (Ctrl+K elsewhere) lists every action with
its key. Tooltips name the key of the button they belong to. All of these read
one table, `src/app/shortcuts.ts`, so what is shown is what works.

Rules the keys keep:

- The same key means the same thing on every page: `1`–`4` pick the page's
  views, `[` and `]` step through them, `+` and `-` change book levels, `Esc`
  goes back.
- No single key changes what a strategy does. `m` and `c` open the controls;
  mode, limits and the high-water reset still ask to confirm.
- Single-character shortcuts can be turned off (in the `?` sheet or the menu)
  for voice input; shortcuts with ⌘, Ctrl or Alt, the arrows, `Enter` and
  `Esc` keep working.
- Symbols match what they type, so `[`, `]` and `?` work on layouts where they
  need Option or AltGr.

| Keys | Where | Action |
| --- | --- | --- |
| `⌘K`, `/` | Everywhere | Search or run a command |
| `?` | Everywhere | Keyboard shortcuts |
| `⇧⌘,` | Desktop | Open Settings → Connection |
| `g` then `o` / `i` / `m` / `s` | Everywhere | Overview / Instruments / Simulations / the strategy list |
| `g` then `1`–`9` | Everywhere | Strategy 1 to 9, in the list's order |
| `n` / `Shift`+`n` | Everywhere | Next / previous strategy needing attention, worst first |
| `⌘[` / `⌘]` | Everywhere | Back and forward through the pages seen, as the arrows left of search do |
| `F6` / `Shift`+`F6` | Everywhere | Move between the navigation, the top bar and the page |
| `Shift`+`T` | Everywhere | Light or dark theme |
| `j` / `k`, `↓` / `↑` | Overview | Move through strategies |
| `Enter`, `o` | Overview | Open the selected strategy |
| `1`–`4` | Overview | Column view |
| `[` / `]` | Overview | Online, running or all strategies |
| `f` | Overview | Filter by health or instrument |
| `e` | Overview | Acknowledge the selected strategy's alerts |
| `Esc` | Overview | Clear filters |
| `j` / `k` | Strategy | Next / previous strategy |
| `1`–`4`, `[` / `]` | Strategy | Markouts, Orders, Log, Controls |
| `c` / `m` | Strategy | Controls / the mode options (still asks to confirm) |
| `e` | Strategy | Acknowledge this strategy's alerts |
| `w` | Strategy | Next price chart window |
| `+` / `-` | Strategy, Instruments | More / fewer book levels |
| `Esc` | Strategy | Back to Overview |
| `[` / `]` | Instruments | Previous / next instrument view |
| Arrows | Instruments | Move between cards |
| `Alt`+arrows | Instruments | Move the focused card |
| `x`, `Delete` | Instruments | Remove the focused card |
| `Enter` | Instruments | Show or hide the focused card's chart (ladders view) |
| `a` / `v` / `w` / `o` | Instruments | Add an instrument / next display mode / next window / our orders on charts |

`Enter`, `Space` and the arrows on a focused button, menu or set of options
act on that control, not on the page.

## Layout

| Path | Role |
| --- | --- |
| `src/ds/` | Design system: `tokens.css` and the components built on it |
| `src/lib/api.ts` | The only module that talks to the backend |
| `src/lib/store.ts` | State, derived values and redraw scheduling (`useTopics`, `useStore`) |
| `src/lib/prefs.ts` | Preferences: their vocabulary, defaults and the check on stored ones (pure, tested) |
| `src/lib/ownOrders.ts` | Our orders at each price of a book, and who trades an instrument |
| `src/lib/search.ts` | Binary search over time-sorted points, for the charts (pure, tested) |
| `src/lib/health.ts` | Alert rules and telemetry ages (pure, tested) |
| `src/lib/format.ts` | Number, time and label formatting (pure, tested) |
| `src/features/` | One folder per screen area: overview, strategy, books, markets, assets |
| `src/lib/logLine.ts` | A strategy's log line as the backend sends it, read into its fields and its text (pure, tested) |
| `src/lib/chains.ts` | The chain of a market: its explorer and its gas (pure, tested) |
| `src/lib/market.ts` | Instrument names split into venue, base, quote and kind (pure, tested) |
| `src/lib/marketHistory.ts` | Touch, fair values, order lifetimes and fills per market, 30 minutes (pure, tested) |
| `src/lib/timeTicks.ts` | Time axis ticks on round UTC clock times (pure, tested) |
| `src/lib/priceGrid.ts` | A book on a fixed price grid: rows, zoom, recentring, price to height (pure, tested) |
| `src/app/` | Shell, routes and URL state, keyboard, command menu, confirmed controls, tab title and notifications |
| `mock/backend.mjs` | Synthetic backend for development |
| `mock/simulationJobs.mjs`, `scripts/simulation-worker.py` | Local job tracking, offline replay and review export |

### Design system

Tokens come in three layers. Primitives (`--gray-800`, `--lavender-500`,
`--space-4`) are the raw palette and scales. Semantic tokens
(`--color-surface`, `--color-pos`, `--color-bid`, `--chart-1`) say what a
value means, and the light and dark themes redefine only these. Each
component declares its own tokens at the top of its CSS (`--button-bg`,
`--card-pad`) from semantic ones, so it can be restyled in one place.

Asset and venue logos come from `@web3icons/react`, imported one by one in
`src/features/assets/MarketIdentity.tsx`; anything without a logo gets a
monogram. Add a new asset or venue there.

### Motion and interaction

Motion is fast and quiet, and it tells the operator something: what moved,
where it went, that a press registered. The rules, all in `src/ds/`:

- Durations and curves are tokens (`--duration-*`, `--ease-*` in
  `tokens.css`): 70–300 ms, a strong ease-out for nearly everything, no
  bounce. Exits are faster than entries.
- Anything moving is moved with `transform` or `opacity`, so a change made
  mid-animation picks up from where it is. Tab underlines and segmented
  pills slide between options (`motion.ts`).
- Nothing on the page jumps. When cards are rearranged (a book opened wide,
  levels added, a card added, removed or moved, alerts acknowledged), each
  travels from where it was to where it lands and the ones around it make
  room (`animateLayout` in `motion.ts`, on the Web Animations API). Boxes
  whose content changes height (the alert list, the strategies table, a
  tab) ease to the new height, so what sits below glides (`useAutoHeight`).
  New content fades in over the old (`.motion-enter`).
- Waiting looks like what is coming. Pages are fetched shortly after the
  first one is up (`src/app/deferred.tsx`), so going to one does not wait;
  when it does, a skeleton has the page's own layout and the words already
  known, with bones only where data goes (`Skeleton`, `Bone`). It is shown
  after 120 ms, and the page takes its place without an entrance. A change
  to a page's layout goes to its skeleton too.
- A tab underline or segmented pill moved from the keyboard lands at once;
  the user is already looking at the result. Every animation has a
  `prefers-reduced-motion` path.
- Hover styles apply only to fine pointers; buttons give slightly when
  pressed; touch targets are at least 44 px.
- Labels show in one tooltip (`data-tip` on any element, `Tooltip.tsx`):
  after a short rest, at once for the next neighbour, kept inside the
  viewport, never on touch. Do not use `title`. While it shows, the element
  is described by it (`aria-describedby`). A tip is never the only label:
  a bare figure carries a screen-reader word too (`sr-only`), and an
  element whose tip explains more than it shows is focusable.
- The app fills the window. The bar sits on the chrome (`--color-chrome`);
  the page sits on a framed sheet under it, bordered
  and rounded, inset by `--frame-inset`, each scrolling on its own.
- A row of items (tags, pills, figures) stays on one line: what does not
  fit scrolls sideways, fading at a side with more to see (`ScrollRow`;
  a vertical wheel scrolls it too). Toolbars that open a menu wrap
  instead, since the scroll would clip the menu.
- Live data never changes the height of the page. Lists that grow and
  shrink with the market get a fixed height (`FeedList`, `DataTable`'s
  `height`); alerts on a strategy sit in one slot of fixed height. New
  rows are tinted briefly (`useArrivals`). Ladders do not animate rows:
  their depth bars glide and changed sizes flash, which is enough at that
  update rate.
- Destructive actions without a dialog use `HoldButton`; panel edges use
  `ResizeHandle`; reorderable grids use `useReorder` (insert, or `swap`
  for slots of different sizes), with `Grip` and a `ds-movable` header;
  sections keep their order through `useSortable` (`app/sortable.tsx`).

Feature code composes components from `src/ds/index.ts` and does not style
raw elements itself. A new pattern used in more than one place becomes a
component there first. The ones most often reached for:

- `ListItem` in a `List`: a tile, a title with tags, a line or two and an
  action on the right. `size="lg"` is a setting row.
- `RadioCards`: one choice of a few, each with a description, an icon or a
  swatch; one tab stop, arrows between cards, `onPreview` to try a choice
  on. `moveRadioFocus` gives any other radio group the same keys.
- `EmptyState`: what a place shows when it has nothing (`lg`, `sm`,
  `inline`; `tone` ok or unknown).
- `NativeSelect` for a choice inside a dense row (a table cell, a card
  header); `Select` for one that stands on its own.
- `MenuItem` and `MenuLabel` for lists that look like a menu; `ModalNote`
  and `CompareTable` in a confirmation; `SectionLabel` over a group;
  `Notice` (`live` when it appears while the operator is there).
- Toasts go after four seconds; an error stays until it is closed.

Layering: `ds` imports nothing from `app` or `features`, and `lib` nothing
from `ds`; the store announces a change that moves cards
(`onLayoutChange`) and the app animates it.

The mock repeats the backend's JSON shapes by hand. When `crates/live_viewer`
changes what it sends, update the mock and `src/lib/types.ts` too.

## Test

For the browser integration check, open `/tests/simulationLibrary.html` on
the development server. The page supplies synthetic files to the folder
input, reloads once, and checks repeat imports, paging, direct links and
removal in an isolated IndexedDB database. The native folder dialog still
needs a manual check.

```sh
npm test            # unit tests: alert rules, formatting, markets, price grid, market history, preferences, search, api replies
npm run typecheck
npm run desktop:test  # desktop shell: settings, ssh arguments, requests, routes
```
