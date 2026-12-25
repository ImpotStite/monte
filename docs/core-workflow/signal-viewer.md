# Signal Viewer

- **It explains an unexpected Signal value or simulated decision** by stepping
  through a signal sampling trace in a local browser: market updates, book
  state, end-of-packet frames, and which Signals changed.
- **It runs the real `signal_sampling` binary** with `--trace-json`, so it
  sees exactly what signal sampling and simulation see.
- **Overlay a simulation** with `actions_csv` (fills load from a sibling
  `fills.csv`) to see each submit, cancel, and fill beside the packet that
  produced it.
- **Focus a trace around an action, fill, or timestamp** with
  `scripts/signal_sampling/signal_viewer_sim.py`. The simulation start stays
  the `init` time, so stateful Signals warm up first.
- **Keep windows short.** Every market update and end-of-packet frame goes
  into one JSON trace.
- **The server blocks the Python process** unless `block=False`; press Ctrl-C
  to stop it.

The sampling model behind it: [Signal Sampling](signal-sampling.md). The raw
book alone: [Feed Replay](feed-replay.md).

## Contents

- [Quick Start](#quick-start)
- [Python Usage](#python-usage)
- [Simulation Events](#simulation-events)
- [Reading The Viewer](#reading-the-viewer)
- [Troubleshooting](#troubleshooting)

## Quick Start

From the repo root:

```sh
PYTHONPATH=src python3 examples/signal_viewer.py
```

- Builds a `PriceForSize` Signal (the average execution price to fill a target
  base quantity on the book) for `KURU2.MONUSDC`, replays one minute of
  historical data, prints a local URL, and opens the browser.
- The server blocks the Python process; press Ctrl-C to stop it.
- Under the hood it writes a temporary spec and runs the Rust
  `signal_sampling` binary through Cargo, repeating `--viewer-instrument` once
  per order book to display:

```sh
cargo run -q -p monte-signal-sampling --bin signal_sampling -- \
  --trace-json \
  --viewer-instrument COINBASE.MONUSD \
  --viewer-instrument BINANCE.MONUSDTP \
  --book-depth 8 \
  --viewer-instrument-depth COINBASE.MONUSD=20 \
  --spec /tmp/spec.json \
  --output-path /tmp/trace.json
```

## Python Usage

```python
from monte.signal_sampling import build_signal_viewer
from monte.signals import PriceForSize

instrument = "KURU2.MONUSDC"
signal = PriceForSize(instrument, target_qty=10_000, metric="mean")

build_signal_viewer(
    instrument,
    [signal],
    "2026-11-10 01:00:00Z",
    "2026-11-10 01:01:00Z",
    book_depth=50,
)
```

The first argument selects the order books to display: a string for one, a
list for several:

```python
build_signal_viewer(
    ["COINBASE.MONUSD", "BINANCE.MONUSDTP"],
    [signal],
    "2026-06-30 01:00:00Z",
    "2026-06-30 01:05:00Z",
    init_time="2026-06-30 01:00:00Z",
    source_from_cloud=True,
    colo="fal",
)
```

Options:

| Option | Effect |
| --- | --- |
| `init_time` | Warm up Signals before the displayed start time. |
| `market_data_root` | Override `MARKET_DATA_ROOT` for this run. |
| `binary_path` | Use a prebuilt `signal_sampling` binary or command. |
| `book_depth` | Book levels recorded for every book. If omitted, traded books (instruments the strategy places orders on) get `traded_book_depth` (default 20) and reference books (other venues feeding cross-venue signals) get `reference_book_depth` (default 8). Traded books are those named by `traded_instruments`, else those in the simulation CSVs, else the first instrument. |
| `actions_csv` | Overlay a strategy simulation's `actions.csv`. When neither `responses_csv` nor `fills_csv` is given, responses load from a sibling `responses.csv`, and fills from a sibling `fills.csv`, or failing that `responses.csv` (from runs before simulations wrote fills separately). |
| `responses_csv` | Overlay all non-fill responses from a simulation's `responses.csv`, including rejections and expirations. |
| `fills_csv` | Overlay a simulation's fills: a `fills.csv`, or a `responses.csv` with `fill` rows. Once `responses_csv` or `fills_csv` is given, only the files given are read, so a stale CSV beside `actions_csv` is never picked up. |
| `feed_settings` | Replay with a strategy's [per-instrument Feed settings](../concepts/strategies/config.md#feed-settings). The simulation helper below reads them from the run's strategy file. |
| `source_from_cloud=True` | Fetch the required partitions from object storage first, using the same manifest and rclone-backed fetch path as the historical research tooling. With `archive_source: "external"` and no `archive_channel`, the viewer lists the remote catalog and selects the external `default` channel or the only external channel. If several channels exist without a default, set `archive_channel` explicitly. |
| `remote` | rclone remote, for example `hetzner:your-bucket-name`. Defaults to `MARKET_DATA_RCLONE_REMOTE`, else a temporary rclone S3 config built from `MARKET_DATA_S3_*`. |
| `colo` | Whose recordings to read, such as `fal`. Required with `source_from_cloud`. Without `market_data_root`, reads `/data/market_data/{colo}`. |
| `catalog_root` | Local cache for fetched partition manifests. The viewer appends `/{colo}` to this directory or `MARKET_DATA_CATALOG_ROOT` unless it already ends in the selected colo. By default, `/data/market_data/{colo}` uses `/data/monte-catalog/{colo}`. |
| `open_browser=False` | Print the URL without opening a browser. |
| `block=False` | Return a `SignalViewerServer` instead of blocking. |

For faster repeated runs, prebuild once and pass the binary:

```sh
cargo build -p monte-signal-sampling --bin signal_sampling
```

```python
build_signal_viewer(
    instrument,
    [signal],
    starttime,
    endtime,
    binary_path="target/debug/signal_sampling",
)
```

## Simulation Events

To debug a simulated decision, run the simulation for the window with
`"actions"` and `"fills"` among its `SimulationOutput` CSVs, then open the
viewer on the strategy's top-level valuation Signal(s):

```python
result = simulation.run(repo)

build_signal_viewer(
    ["KURU2.MONUSDC", "COINBASE.MONUSD"],
    [valuation],
    "2026-11-10 01:00:00Z",
    "2026-11-10 01:14:57Z",
    actions_csv=result.actions_csv,
)
```

For an existing simulation fixture or output directory, the helper script
infers the strategy, time window, traded instrument, market-data root, and
simulation CSV overlays:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru2_monusdc_20261204 --port 8765
```

- Accepts a fixture name under `tests/fixtures/simulations` or a path to a
  simulation directory.
- Shows the traded book first, then reference books from `simulation.json`.
- Uses `target/release/signal_sampling`, else `target/debug/signal_sampling`,
  when available.
- Caches traces under `target/signal-viewer-traces`; pass `--refresh-cache`
  after changing market data, strategy JSON, or viewer options.

List simulation events to find IDs before focusing a trace:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru2_monusdc_20261204 \
  --list-actions --list-limit 20

PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru2_monusdc_20261204 \
  --list-fills --list-limit 20
```

- `--list-json` gives machine-readable output; `--list-limit 0` shows all.
- List commands respect the same `--start`, `--end`, `--around`,
  `--around-action`, and `--around-fill` window options as the viewer.

Focus the trace around an action, fill, or timestamp. The original simulation
start stays the `init` time so stateful Signals warm up first:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru2_monusdc_20261204 \
  --around-fill 203 --before 1s --after 250ms --port 8765
```

The viewer reads the simulation `actions.csv`, `responses.csv`, and
`fills.csv` that the run's `simulation.json` names (for a run from before
simulations wrote fills separately, fills come from its `responses.csv`). Each event inside the trace window attaches to the nearest
end-of-packet frame (events outside stay unmatched), so submits, cancels,
fills, actor metadata, position, fair value, and book context appear beside
the packet that produced them.

## Reading The Viewer

Frames, one at a time:

- `market_update`: after each normalized market-data update.
- `end_of_packet`: after signal sampling runs the before-end-of-packet Signal
  phase for a packet.

Order books:

- Each panel shows bid quantity, price, and ask quantity; multiple panels sit
  side by side.
- Dense ladders (vertical price grids showing every price tick, including
  empty levels) for instruments with close midpoints and the same inferred
  price granularity share one aligned price grid and one vertical scroll.
- Quantities use a compact inferred decimal precision, round away tiny
  floating-point artifacts, and align on the decimal point (including whole
  numbers).
- The book updated by the current market update, or by the packet of an
  end-of-packet frame, gets a subtle yellow highlight.
- Price-valued Signals are drawn as horizontal markers on each book when
  inside its visible price window.
- With simulation events loaded, the traded book shows active simulated
  orders: heavier marker for orders submitted on the current packet, lighter
  dashed marker at the previous price for orders cancelled on it. The book
  header shows the current instrument position (with a tooltip saying so).

Signals:

- Rows highlight when the end-of-packet notification list says the Signal
  changed.
- Nested rows show the child's role in its parent, such as `s0` under an
  `Expression` or `input` under an `EMA`.

Timeline (above the Signal tree):

- Step lines for the first displayed book's best bid and best ask and the
  first top-level Signal, sampled at each end-of-packet frame.
- With `actions_csv`: new orders are triangles, cancels squares; bid side
  blue, ask (offer) side red. Fills are triangles at fill price and packet
  time, green for buys, purple for sells.
- Dotted y-grid lines and left-edge ticks at visible book price levels.
- Hover snaps to the nearest packet and shows the packet number, valuation
  value, and timestamp a click will navigate to; the hovered (or else
  selected) packet's valuation value is labeled next to its point.
- Scroll zooms horizontally around the cursor; horizontal trackpad scroll or
  drag pans. A bottom zoom pane previews the whole trace with a draggable,
  resizable window. The chart fills the panel width and redraws on resize.

Panels and navigation:

- Click the Timeline, Signals, or Update panel header to collapse it.
- With simulation events loaded, the Simulation Events panel lists the current
  packet's actions and fills.
- Opens on packet 0's end-of-packet frame unless the URL names a `packet` and
  `update`; those query parameters keep the position across refreshes and
  shared links while the server runs.
- Left/right arrows (or double-arrow buttons): previous/next packet.
- Up/down arrows (or single-arrow buttons): previous/next update within the
  packet.
- `Compact view` (default on) shows only populated levels; turn it off for a
  dense price ladder. Compact view disables shared price-grid alignment.

## Troubleshooting

- **Trace fails before the browser opens**: the Python exception includes the
  command, stdout, and stderr.
- **No market data found**: set `market_data_root` or export
  `MARKET_DATA_ROOT`.
- **Spec spans several instruments**: pass the instrument(s) to inspect as the
  first `build_signal_viewer` argument; each becomes a `--viewer-instrument`.
- **Older tooling reads the trace JSON**: it can use the legacy
  `viewer_instrument` and `book` fields; newer traces also include
  `viewer_instruments` and per-frame `books`.
- **Slow or huge traces**: keep windows short. Every market update and
  end-of-packet frame is materialized into one JSON trace.

See [Signal Sampling](signal-sampling.md) for the sampling model behind the
viewer.
