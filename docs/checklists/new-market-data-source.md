# New Market Data Sources

Use this checklist for new sources and recorders. For contract, schema or
feed upgrades, apply the sections affected by the change and verify replay
across the transition. Read [Recording](../architecture/recording.md) first.

- [Source semantics and compatibility](#source-semantics-and-compatibility)
- [Recording and integration](#recording-and-integration)
- [Validation on recorded data](#validation-on-recorded-data)
- [Profiling and delivery](#profiling-and-delivery)
- [PR description](#pr-description)
- [Where venue details go](#where-venue-details-go)
- [Market data page standard](#market-data-page-standard)

## Source semantics and compatibility

- Inspect nearby recorders in `crates/market_data/src`, venue resolvers in
  `crates/venues/src`, replay adapters in `crates/market_data/src/replay` and
  the [archive schemas](../reference/market-data-spec/README.md). Follow
  [Market Data Correctness](../architecture/market-data-correctness.md).
- Before changing a parser, inspect its signal sampling tests. If they do
  not establish current behavior, add and commit the missing coverage first.
  Include pre-upgrade fixtures and exercise both versions and the transition
  when available.
- Prefer to preserve the meaning of what the exchange sent in both the
  archive and the live stream. Keep event order, IDs, timestamps and flags
  that a parser needs to interpret the data. For example, record a newest-first
  trade array as received and apply the same chronological ordering in the
  live and replay parsers. Test the recorded order and the resulting market
  state separately.
- When feeds overlap, archive each feed independently and publish each one
  on the live stream. Preserve each message's source channel and any sequence
  numbers the exchange supplies, even when another feed already reported the
  same change. Use the same parser logic in live trading and replay to
  arbitrate between feeds. Test that both messages survive capture and that
  live and replay produce the same book.
- Packet boundaries follow Monte's receive clock. Group the frames of one
  socket read into one packet per market. If interpretation depends on which
  events came from the same message, retain that information inside the
  packet. Test two messages in one read.
- Identify instruments and native IDs, units, precision, timestamps and
  ordering rules. Distinguish absolute quantities from deltas. Normalize
  trades to aggressor side. On the visible book, buys consume asks
  and sells consume bids.
- Identify off-book trades: prints that bypass displayed liquidity, such as
  block trades. Preserve their flags through recording and replay and classify
  them in `PublicTradeUpdate::is_book_trade`. Test an off-book print large
  enough to sweep the best level at its price. Trade Signals should see it,
  while visible depth stays unchanged. See
  [Off-book trades](../concepts/simulator-fill-model/level-venues.md#off-book-trades)
  for what each kind does to simulated orders.
- Check every venue for Retail Price Improvement (RPI) trades and follow
  [RPI trades](#rpi-trades), even if you expect none.
- If subscribing returns recent trades, test adding a market after the
  recorder starts. Include a print between recorder startup and the new
  market's recording start. Exclude it from both archive and live output.
  On resubscription, deduplicate overlapping history and retain any missed
  trades within the recording window exactly once.
- For migrations, specify how replay distinguishes historical formats.
  Preserve old decoding unless the compatibility change is intentional.
  For contract upgrades, record the chain, addresses, ABI versions, activation
  block or time, changed event meanings and token decimals. Account for
  block, transaction and log ordering, finality and reorgs.
- Choose the finest available feed. Prefer individual order changes and
  per-fill trades, then aggregate level deltas, then periodic snapshots.
  Preserve full depth and precision when available, including when that
  requires decoding on-chain logs. Snapshots lose intervening changes.
- Keep each atomic source event together in `MarketDataPacket`.
  For order-by-order books, emit `Order` changes with order ID and remaining
  quantity. Use `TradeOrder` when one event both prints a trade and changes
  the order. See [Market Update Types](../architecture/market-update-types.md)
  and [Market Data by Venue](../venues/market-data/README.md).
- Specify how to seed the book, including the first incremental update to
  apply. Replay from the latest snapshot at or before the requested start
  and apply only later updates. Handle reconnects, duplicates, sequence gaps
  and resynchronization explicitly. Keep incomplete books invalid. Test
  supported creates, changes, cancels, partial and full fills, and resets.
- For deltas with sequence ranges or predecessor IDs, test a gap
  after several valid updates. A higher end sequence alone cannot
  prove continuity. Check the start or previous sequence against the last
  applied update for that market.
  Verify that neither a subscription acknowledgement nor a delta can
  reseed the book while waiting for a required venue snapshot.
- Venues often cap a snapshot at the best few hundred or thousand levels per
  side. **It is fine to seed from one capped snapshot per connection** and let
  updates fill in the rest, however far the price then moves. Orders are usually
  added, canceled, or resized as the price gets close to them, so most missing
  levels near the best bid and ask appear by themselves. The Binance and Based
  recorders work this way.
  - Example: a snapshot reaches down to 95 and the price falls from 100 to 94. A
    bid placed at 93 before the snapshot stays missing until its size changes.
    Accept that: do not clear the book or request a new snapshot only because
    the price left the snapshot's range.
  - Apply updates at every price, including beyond the snapshot. Dropping them
    removes the levels this approach relies on.
  - Still clear the book on the standard conditions.
  - State the snapshot's depth on the venue page, and that levels far from the
    price can be missing. This matters most to Signals that add up size over
    many levels.
  - Where independent snapshots exist, compare total size near the price as well
    as the number of levels. Many missing levels can hold little size.
  - The Aster recorder is stricter: it ignores updates outside the snapshot's
    range, then clears the book and requests a new snapshot if a side runs out.
    That is optional, and only suits a source that can send a new snapshot at
    once. In a backfill it would discard mostly good data.
- When trades have an independent sequence, keep archiving and publishing
  valid prints during startup and book recovery. Preserve deduplication
  across book resets and verify a trade cannot seed an invalid book.
  Test a restart with a previously valid book and a trade before the new
  seed. Clear the old book before applying the trade in live and replay,
  even if the previous recorder crashed without sending an invalidation.
- Apply recovery backoff and retry limits until the book actually seeds.
  Test a successful REST response ahead of buffered diffs followed by a
  diff that skips the required bridge. Document which sequence guarantees
  survive filtering when unchanged diffs advance the wire sequence.
- While REST is pending, deliver the same bridging diff twice, then the
  next linked diff. Verify the bridge applies at most once without a false
  gap or another request. Test both startup and recovery after a gap.
- Budget weighted REST requests across all markets sharing a quota. Test
  simultaneous startup at the maximum market count followed by retries.
  Honor `Retry-After` across the affected markets without blocking WebSocket
  reads. Document headroom for other endpoints and processes on the same IP.
- For order-by-order venues, update `SourceExchange::is_order_by_order`,
  implement `monte_feed::OrderKeyedBook` for the recorder's book, and call
  `remove_stale_orders` from `crates/market_data/src/stale_orders.rs`
  after applying each event to the book. This keeps snapshots consistent
  with
  [feed cleanup](../architecture/market-update-types.md#removal-of-stale-orders-and-levels).

### RPI trades

A Retail Price Improvement (RPI) order is a market maker's quote that mainly
retail traders can take. Venues often leave these orders out of the public book
but still report their trades, so an RPI trade must not change the visible book.

1. **Look for them** in the venue's API docs and raw trades, for spot and
   futures separately. Record the book without RPI orders if there is a choice.
   If the only book includes them, agree on the handling first.
2. **Archive the venue's flag**, and don't let a trade-type filter drop these
   trades.
3. **Deliver them as `PublicTradeUpdate::Rpi`** live and in replay, not as a new
   variant.
4. **Keep each live trade's own venue time.** If you override
   `TradeExtra::live_public_trade`, return an update for every trade, not only
   RPI ones. Otherwise one order with both kinds of fill is split live but not
   in replay.
5. **Test such a mixed order** through live and replay. Updates and venue times
   should match, and `AggressorTradeImpulse` should see one order.
6. **On an existing venue**, deploy live stream readers, including LiveViewer,
   before the recorder if they predate `PublicTradeUpdate::Rpi`: they lose any
   message containing it.
7. **State the answer on the venue page**, even if it is "none" or "unknown",
   and when the recorded flag starts.

## Recording and integration

- Follow [recorder setup](../operations/recorder-setup/README.md). Write
  day-partitioned Avro OCF segments using the shared `AVRO_CODEC` selection
  (`null`, `deflate` or the default `zstandard`). For resumable sources,
  restart from the last checkpoint or archived snapshot and make repeated
  writes of an already finalized segment a no-op.
- Every recorder, and every backfill path for it, must write one segment per
  instrument and stream per UTC-aligned 15-minute window (`SEGMENT_SECONDS=900`,
  the production setting for every service). Request batching, polling
  intervals, catch-up, and restarts must not change segment boundaries: buffer
  or append until the window closes, and never let a segment span two windows.
  Only the first window of a recording or backfill may be partial. A restart
  mid-window splits a window only where data is really missing: a venue that
  can re-fetch the window (an on-chain recorder, from its newest archived book
  snapshot) resumes into its single segment, while a live-only venue ends the
  earlier segment where that run stopped and starts a new one where the restart
  began, so the gap shows in the names. Recorders finalize their open segments on SIGINT and
  SIGTERM, and on start finalize any segment a crashed run left open.
- Reconnect in process when a live-only feed loses its websocket: the venue
  closes it, it fails, or it goes silent past its limit. Use
  `record_connections` in `crates/market_data/src/recorder_websocket.rs`,
  which applies the shared [reconnect policy](../operations/recorder-setup/README.md#reconnects),
  instead of writing a new retry loop. Exiting instead splits the open
  segments and usually loses more data while the service restarts.
  - Still exit with an error when a new connection cannot help, such as a
    refused login, or when retries run out.
  - If the recorder must exit on every disconnect, explain why on the venue
    page. It must then finalize all open segments, so the gap shows in their
    names.
- With several websockets, decide what one loss affects by which books the
  connections feed. See [Connections](../architecture/recording.md#connections).
  - **Same book:** replace all of its connections together and clear every book
    they feed, so old and new data cannot mix. Count the group as healthy only
    if each connection still carried market data 30 s after it opened. Bybit
    and OKX are the reference.
  - **No shared book:** a loss should not interrupt the other connections'
    markets. Prefer a separate unit per connection.
  - Either way, give each connection its own silence limit. Traffic on one must
    not hide a stalled one.
- Test reconnects by losing each connection in turn, by a close and by silence:
  - every affected book is cleared in the archive and the live stream, and no
    change is applied until a new image seeds it;
  - every market is subscribed again, including ones added after startup;
  - the current segment stays whole, and live and replay give the same book;
  - reaching the retry limit stops the recorder, even if only one connection
    keeps failing.
- Document on the venue page how to find a gap within a segment, and whether
  trades missed during it are lost or sent again.
- On multiplexed streams, test one stalled market while another remains
  active. For continuous depth streams, track progress per market. Pongs,
  trades and duplicate depth IDs cannot establish book freshness. For
  markets that can legitimately go quiet, document how to verify freshness.
- Publish periodic live images of a recorder's local level book with
  `MarketDataUpdate::recorder_book_snapshot` (`RecorderBookSnapshot`).
  Use `MarketDataUpdate::book_snapshot` (`BookSnapshot`) for venue snapshots,
  initial and recovery seeds from the venue, and empty invalidation markers.
  Decode the live envelope and check `is_recorder_book_snapshot()`. Verify
  that a valid feed skips the periodic image, applies the invalidation and
  accepts the recovery seed. See [Two kinds of snapshot](../architecture/market-data-feeds.md#two-kinds-of-snapshot).
- For off-chain synthetic book images, archive the image creation time and
  use the last applied venue book receipt on the live envelope. Check that
  independent trades neither postpone the silence deadline nor clear a
  stale hold. Test a late join where a fresh trade precedes an old image.
  The consumer must still check the image's age and keep stale depth invalid.
  See [Feed Validity](../architecture/feed-validity.md).
- For incremental books that skip periodic live images when valid, drop
  a deletion in transit to the consumer. Deliver unrelated deltas and
  expire the publisher sequence gap hold. Verify the feed stays invalid
  until a nonempty full image removes the obsolete level. Test this separately
  from a gap on the venue connection.
- Order-by-order venues must also write a full book snapshot every minute,
  in their own snapshot stream (so also one segment per window), so replay can
  seed close to any start time.
- New on-chain (EVM log) venues should implement `OnchainVenue` on the shared
  on-chain recorder in `crates/market_data/src/onchain/` rather than a new
  recording loop; it already provides finality, windows, snapshots,
  resume, the spool, and the live stream.
- Avoid duplicating recorder, parser, or replay logic across venues. Reuse
  existing shared helpers (`OnchainVenue`, `SequencedObuVenue`,
  `RotatingAvroWriter`, `LiveBatcher`, `ReadyFrames`, `BackgroundAvroWriter`,
  etc.), and before opening a PR, audit the new code against existing venues
  for duplicated logic or boilerplate and refactor shared pieces into common
  helpers rather than copy-pasting.
- Do not throw away exchange timestamps. Map venue timestamps onto the common
  archive fields in `docs/reference/market-data-spec/README.md` ("Clock field
  per venue"): `receivedTimestampNs` (recorder receive time, the replay
  clock), `timestampNs` (venue matching-engine or execution time, exposed as
  `venue_timestamp_ns`), and `eventTimestampNs` (venue publish/message time,
  when reported separately from execution time). Preserve any additional
  distinct venue timestamps rather than dropping them, and update the
  clock-field table in `docs/reference/market-data-spec/README.md`.
- Check `supports_venue_time` in `crates/simulator/src/venue_time.rs`.
  Enable venue time whenever the simulator has a fill model and replay can
  supply `venue_timestamp_ns` on any stream. Document timestamp coverage,
  clock drift and delivery delays on the venue page so users can judge
  whether venue time suits their simulation.
- When a venue offers multiple feed or transport options (such as diff vs.
  snapshot depth streams, combined vs. per-symbol streams, or different
  endpoints/encodings), benchmark them to see which is faster and document the
  measurements and chosen option on the venue's page under
  `docs/venues/market-data/`.
- Every recorder must announce each finalized segment to the segment spool
  (`MARKET_DATA_SEGMENT_SPOOL`). The variable is required: resolve it with
  `avro_files::require_segment_spool` at startup so a misconfigured recorder
  fails immediately instead of recording into a tree nothing registers. A run
  that means to go unregistered, including a test, sets `none`. Rotating
  recorders get this from `avro_files::finalize_avro_file`; recorders that
  publish complete segments directly must call
  `avro_files::write_segment_spool_event`. Without it, segments stay on the
  recording host: they are never registered in the segment index
  (`market_data_segments`), never uploaded, and never shown on the Data
  Dashboard.
- No recorder reads a checked-in market config, and none may be added.
  `crates/market_data/config/` holds only `instrument-metadata.json`
  (quantity multipliers that are not 1).
- Every recorder records only its recorded instruments, from the file
  `MARKET_DATA_RECORDED_INSTRUMENTS` names (each unit's `instruments` in the
  production services config); there is no "all". The host lists the venue's
  native IDs. The venue resolves each market's definition at startup in
  `crates/venues` and names it by a checked-in rule, with tests pinning every
  existing name. Every segment carries the definition in its header
  (`market_definition`). See `docs/architecture/market-definitions.md`; the
  Hyperliquid recorder is the reference.
- Add the venue to `BASE_UNIT_VENUES` or `CONTRACT_SIZED_VENUES` in
  `crates/market_data/src/instrument_metadata.rs` (venues whose quantities are
  reported in base tokens vs. fixed-size derivative contracts, e.g. 1 contract
  = 10 MON, that need a constant multiplier); a venue in neither cannot
  replay or be consumed live. For `CONTRACT_SIZED_VENUES`, also populate
  `crates/market_data/config/instrument-metadata.json`, add a live-API fetcher
  in `src/monte/market_data/_metadata_check_sources.py`, and refuse to start
  the recorder when a recorded contract's multiplier is missing or mismatched
  (e.g. via `check_contract_multipliers`).
- Add a `SourceExchange` variant in `crates/feed/src/source_exchange.rs` and set
  `caps_book_depth` (whether the venue only publishes top-N levels),
  `feed_waits_for_a_snapshot`, and `trades_lead_the_book`
  from live-recording measurements (documenting `trades_lead_the_book` in
  `docs/analysis/leading-trades.md`). Sequenced diff / order-book-update (OBU)
  recorders whose feeds wait for a snapshot should emit an empty-snapshot unseed
  marker on a sequence gap so live and replay consumers hold the feed invalid
  until the resubscribe snapshot arrives; see
  `docs/architecture/feed-validity.md`.
- Add the venue's lowest-tier (VIP 0) default maker/taker fees with source and
  date (or an explicit `None`) in `crates/venues/src/fees.rs`.
- Publish the frames of one socket read as one envelope per market, as
  replay merges their rows into one packet: add each event to the market's
  `LiveBatcher`, hold its archive row with `BackgroundAvroWriter::hold_with`,
  take the rest of the read with `ReadyFrames`, and flush every market
  (publish, then release the held rows) once nothing is left. A websocket recorder that
  publishes per frame gives a live strategy one cycle per frame where replay
  gives one.
- Keep live wire parsing allocation-lean on the hot path: do not parse incoming
  market-data frames through `serde_json::Value` DOM trees. Use single-pass
  routing and typed `#[derive(Deserialize)]` structs with borrowed string
  fields (`&'a str` / `Cow<'a, str>` / `WsStr`) and allocation-free side/enum
  parsing (see `crates/market_data/src/coinbase.rs` and
  `crates/market_data/src/lighter.rs`), reserving `serde_json::Value` for
  startup, control, or error frames. Extract only what `LiveBatcher` needs
  before publishing and defer `apache_avro::types::Value` construction into
  `BackgroundAvroWriter::hold_with`.
- Every `publisher_sequence` a recorder takes must reach the live stream. A
  recorder that numbers a message and then does not publish it leaves a hole
  the strategy reads as lost messages, which holds its feed invalid; publish
  the envelope even when the message normalizes to no updates, which consumers
  parse to no packet. See `docs/architecture/feed-validity.md`.
- Every update a recorder normalizes must come off the live stream exactly as
  replay builds it. Build `MarketDataUpdate`s with the same normalizer replay
  uses and publish them with `live_updates_from_market_data_updates`, which
  sends each one whole through its serde derive; do not write per-venue JSON
  for them. A new field or variant on `MarketDataUpdate` needs a serde derive
  and, for a raw amount wider than `u64`, `crate::decimal_string`. Add a case
  for it, with every optional field set, to
  `every_update_round_trips_through_the_live_envelope`. A consumer drops an
  envelope it cannot parse, which holds its feed invalid, so a change to these
  types ships to consumers before the recorders that publish it. See the live
  stream section of `docs/architecture/market-data-correctness.md`. The one
  exception is the on-chain proposed channel, which can publish an abandoned
  proposal's updates before resyncing; keep it to the shared engine.
- Decode a real live envelope and compare update headers and payloads
  with replay. Include two same-side prints with different venue timestamps
  in one socket read. Both timestamps must survive batching. Account for
  the expected clock and source event type differences on synthetic images.
  Replay can retain the ordinary `BookSnapshot` type for archived images.
- Add the recorder's on-disk layout of market directories to
  `classify_partition` in `src/monte/market_data/catalog.py`. It, like
  replay, names a market from its segments' headers, then from its market
  directory's `legacy-market.json` sidecar, which exists only for segments
  recorded before their venue wrote definitions. Spool ingestion leaves
  unmapped events queued.
- Wire the recorder into deployment and UI lists:
  `src/monte/deployment/recorded_instruments.py`,
  `src/monte/deployment/services.py`, `src/monte/deployment/cpu_isolation.py`,
  and `supportedExchanges` in `data-dashboard/coverage.html`. If its book or trades
  are in a stream named like one of `SIDE_STREAMS` in
  `data-dashboard/lib/instruments-core.js`, change that list too.

## Validation on recorded data

Record an active window with the seed snapshot and incremental history
needed to reproduce it. Save the raw messages or logs alongside the replayable
archives for diagnosis. Record instrument, UTC window, source configuration,
schema or contract version, and sequence or block boundaries. Include trades,
book changes and meaningful state transitions. Commit a short live fixture
under `tests/fixtures/market_data/<venue>/` before opening a PR.

Use the same recording for the following checks. Run signal sampling on real
data with `MONTE_CARGO_PROFILE=release`. Leave it unset for tests.

### Reconstruct the book

Inspect a few seconds of [feed replay](../core-workflow/feed-replay.md)
before any downstream adjustments. Filters limit printed output while replay
still applies all updates. Check the following.

- book granularity: level books do not print `orders=[...]`, while
  order-by-order books do print real venue order IDs (no stray
  `aggregate:...` entries) whose quantities sum to `total`;
- timestamps: `timestamp` is monotonic in the right unit (nanoseconds) and
  `venue_timestamp` is populated where the venue provides one;
- book state and updates: both sides populate promptly with plausible depth
  and spreads. Investigate crosses (`best_bid > best_ask`) and locks
  (`best_bid == best_ask`). Preserve locks when the venue legitimately
  publishes them, as [Pendle LOB](../venues/market-data/pendle-lob.md) does.
  Document the exception and test that the Feed stays valid. Check that
  `qty_before`/`qty_after` match the transition and zero-quantity levels
  are removed;
- units and trades: prices, book quantities, and `trade_size` are in the
  expected quote/base units (e.g. contract multipliers applied), and
  `trade_side` is the aggressor side (`Buy` near/at ask, `Sell` near/at bid,
  and reducing opposite-side liquidity in the same packet for combined
  trade+book feeds);
- update types, metadata, and packets: `update_type` and `source_event_type`
  match the feed model, venue-specific fields (such as on-chain
  `block_number`/`transaction_index`/`log_index`/`transaction_hash` or
  `trade_id`/`owner`/`maker`) are populated when available, and atomic venue
  events stay grouped in one packet (`updates: N`).

Verify that values are finite, prices and trade sizes are positive and
displayed quantities are nonnegative. Check unique levels or order IDs,
descending bids, ascending asks, source ordering and gap recovery. Rule out
duplicate trades and reconcile trade notional. Compare aggressor side
with the immediately preceding book.
Quantify and explain mismatches on separate streams with different delays.

Require an uncrossed book with no unexplained locks. Inspect every lock
and cross both within packets and at packet end. Include
stale order removals from recorder logs because feed cleanup can mask a
crossing. Trace anomalies to raw messages and report rates and examples for
legitimate exceptions. Never hide anomalies by clipping or dropping rows.

Where independent snapshots exist, compare BBO and depth at a matching
sequence, block or timestamp, aligning units, depth limits and which side of
the boundary event the snapshot represents. Investigate mismatches and
state any alignment limits. Replay twice and compare counts and final state.

### Verify Signal outputs

Add `tests/test_<venue>_signal_sampling.py` with at least 200 meaningful
rows per instrument. Use `BookSampler` and `TradeSampler` for packet-end
observations, `intra_packet=True` for individual updates, and `ClockSampler`
for quiet periods. Use `EOPSignalSampler` to isolate suspicious conditions.
Include routine and anomalous cases. Check these outputs against feed replay
at the same observation phase, allowing for tick and lot precision.

- Sample best bid price and quantity and best ask quantity and price with
  `BookField` (`BP`, `BQ`, `AQ`, `AP`). Check quantities against the book.
  For a valid uncrossed book, verify `BP < AP`, midpoint `(BP + AP) / 2`
  and spread `AP - BP` using expressions. Verify the denominator for bps.
- Compare `TradeAttrImpulse` signed quantity and price with quantity, side
  and raw trades. Check aggressor sign, repeated trades, packet accumulation
  and reset timing for dropped or double-counted prints.
- Sample bid and ask `PriceForNotional` at several depths. For jointly valid
  samples using the same metric, increasing size cannot raise the bid
  execution price or lower the ask execution price. Verify invalidation or
  clamping on insufficient depth and check for stale outputs on missing data.
- Check `MarketDataCounter` packet and update counts against replay, including
  resets and synthetic events.

Follow [fixture review](../core-workflow/testing.md#reviewing-a-fixture-diff).
Explain every changed row, column, timestamp and value before accepting it.

### Reconcile hourly market stats

Run the [hourly market stats job](../operations/market-stats.md#local-usage)
locally or reuse `market_stats_signals` and `market_stats_signal_sampling_spec`
in `src/monte/market_stats/hourly_market_stats.py`. This check requires no
database upload or rollout. Cover active and quiet hours and multiple hour
boundaries when available.

Reconcile each hour's single `EndSampler` row with the underlying events and
clock samples. Exclude warm-up and check counter baselines at hour boundaries.

- Check trade counts, base volume, price range and notional, especially for
  multi-trade packets. Buy and sell notional should sum to total notional
  within numeric tolerance. Compare independent volume summaries where
  windows and definitions agree.
- Verify BBO and depth spreads at the configured clock interval (default
  60 seconds) for all `TARGET_NOTIONALS`. Compare depths on jointly valid
  samples. Hourly averages can differ in ordering when coverage varies.
  Missing depth throughout the hour should yield a missing statistic.
  Report coverage and initialization gaps separately from quiet periods.

## Profiling and delivery

- Profile the new parser and replay path before opening a PR: run a 5-minute
  `signal_sampling` job on a live recording of an active instrument on the new
  venue, invoking a representative set of standard Signals on that instrument:
  - top-of-book & imbalance: `Midpoint`, `Microprice`
    (`exclude_own_orders=True`), and `TopOfBookImbalanceFitSignal`;
  - depth walk: `PriceForNotionalFitSignal` (e.g. `max_depth_bps=25`);
  - book-change order flow: `PassiveOFIImpulse`;
  - trade flow: `TradeFlowImbalanceFitSignal` and
    `EventWeightedEMATradePriceFitSignal` (or `CumulativeTradeVolumeFitSignal`),
  sampled on a lightweight `ClockSampler` (e.g. 1s) so CSV serialization does
  not mask parser and book-maintenance cost. Measure the release binary using
  **both** callgrind instruction counts (`valgrind --tool=callgrind` +
  `callgrind_annotate` with `CARGO_PROFILE_RELEASE_DEBUG=true`, without
  `--features profiling`) **and** wall-clock timing paired with the built-in
  `--features profiling` counters (`MONTE_PROFILE=1`); see
  `docs/core-workflow/profiling.md`. Inspect the top hotspots (especially in
  `historical_replay.avro_read`, `historical_replay.packet_normalize`, and
  `feed_apply` / `feed_mutate` — such as avoidable allocations, wire/JSON
  parsing, decimal parsing, or redundant book work), remediate any clear
  hotspots, re-measure on the same 5-minute window to confirm the gain with
  unchanged output, and include the profiling summary in the PR description.
  Because `signal_sampling` exercises Avro replay rather than live wire
  framing, for high-rate feeds or complex wire formats also spot-check the live
  frame parser (e.g. a small benchmark or callgrind pass over captured frames)
  so `feed_receive_ts -> packet_publish_ts` stays lean.
- Run the recorder as a service that sets `MARKET_DATA_SEGMENT_SPOOL`, for
  example one generated from the production services config (currently under
  `recorders`, as `monte-recorder-<name>.service`). Then confirm
  its rows appear in `market_data_segments` with status `uploaded`.
- Add `docs/venues/market-data/<venue>.md` using the
  [Market data page standard](#market-data-page-standard) below.
  Link it from `docs/venues/market-data/README.md`, the venue table in `docs/README.md`,
  the [recorder table](../operations/recorder-setup/README.md#venues), and the
  sidebar in `apps/docs/.vitepress/config.mts`. CI fails if the recorder table
  has no row for the recorder or lists the wrong required fields. Follow
  [Where venue details go](#where-venue-details-go) before editing any other
  shared page.

### Tests and handoff

Run parser and replay tests, all signal sampling tests and, when changing
hourly integration or aggregation, the hourly stats tests. Follow the
[testing workflow](../core-workflow/testing.md#suites) for simulation
fixtures and full suites. Before opening a PR run `scripts/test_rust.sh`
first, then `scripts/test_python.sh`.

Report supported versions, recording and fixture locations, reproduction
commands and a few packets of `feed_replay` output. Include snapshot comparisons,
book and Signal checks, hourly findings and remaining limitations. Preserve
timestamps and source IDs for anomalies. Resolve discrepancies or explain
them with evidence from source semantics. If access or a snapshot is missing,
identify which checks remain unverified.

## PR description

Include the following in the PR description.

- **Scope and size** — List the main directories or modules changed and what
  changed in each. Report total lines added and removed separately across the
  full PR. Use `git diff --stat origin/main...HEAD` for a PR targeting `main`.
- **Decisions and trade-offs** — Explain each nontrivial decision, why you
  chose that approach and any venue-specific constraints or consequences.
  Cover feed and transport choices, timestamp behavior, contract multipliers,
  sequence gaps, snapshot handling and any exceptions to documented invariants
  where relevant.
- **Symbology** — Explain how native IDs map to symbols and full instrument
  IDs. Show concrete native ID → instrument ID examples from the new venue
  for each supported product type. Include any fields or suffixes needed to
  distinguish markets that share a ticker.

## Where venue details go

Put what is true of one venue on that venue's page, and what is true of many
venues on a shared page. A fact copied to several pages goes stale on some of
them: the recorder entry shapes were once listed on two shared pages as well as
the venue pages, and both shared lists were missing venues.

| What you are documenting | Where it goes |
| --- | --- |
| Feed quirks, precision, limits, recorder entries, environment variables | The venue's market data page |
| Order types, signing, credentials, fees, rejects, startup and shutdown, wallet locks, latency timestamps, `runtime.json` fields | The venue's order entry page, in the section the [page standard](order-entry-page-standard.md) gives |
| A rule or concept that applies to many venues | The shared page, without a paragraph per venue |
| A venue that breaks the shared rule | A row in a small table beside that rule: the venue, a few words, and a link to its page |
| A comparison across venues, such as simulator measurements | The shared page, since the comparison is the point |

For example, a recorder that needs a restart to add a market gets **No** under
*Hot-reloads* in the [recorder table](../operations/recorder-setup/README.md#venues).
Its page explains how to restart it.

- **Give each rule its own table.** One table of every venue's exceptions would
  be too large to read.
- **Don't write a count of venues**, such as "the 16 recorders that hot-reload".
  It is wrong as soon as someone adds one.
- **Don't add to older venue lists beyond a name and a link.** Some shared pages
  still explain venues one by one. If a list must be complete, add the venue's
  name, its category, and a link, and put the explanation on the venue's page.

## Market data page standard

Use [Binance Market Data](../venues/market-data/binance.md) as the
model for the **Feed Briefing**. Start with `# <Venue> Market Data`
and one sentence identifying the products and feed coverage.

Follow with a two-column **At a Glance** table. Use these rows in order.
Distinguish products and streams where their behavior differs. State when a
capability is absent or unknown.

| Row | What to document |
| --- | --- |
| **Products & IDs** | Supported products and an instrument ID example for each. |
| **Book** | Book model, streams, cadence, snapshot source, depth limits and overlays. |
| **Trades vs. book** | Which stream leads, how the Engine applies trades to the book and which prints bypass visible depth. State whether the venue has [RPI trades](#rpi-trades), how they are flagged and whether the recorded book shows RPI orders. |
| **Per-event updates** | Separately for book and trades, whether updates represent individual events, batches or sampled state. |
| **Same-event correlation** | Which IDs or sequence ranges link rows within or across streams, and where matching is ambiguous. |
| **Venue time ⇒ distinct event** | Whether a venue timestamp identifies a single event and where batching, precision or fallback clocks break that assumption. |
| **Clock** | Replay clock, preserved venue timestamps and `supports_venue_time`. |
| **Seeding & backfill** | Live and replay seed sources, lookback limits and whether missing history can be recovered. |
| **Simulation & trading** | Simulator queue model, book lead and a link to the order entry page if supported. |
| **Units** | Quantity units, contract multipliers and required instrument metadata. |
| **Config hot-reload** | Which changes take effect live, how soon and what requires a restart. |
| **Tardis support** | Availability and a link to [Tardis](../venues/market-data/tardis.md) when supported. |

Put a `::: warning Watch out` callout immediately below the table. Explain
the consequences of feed quirks for recording, replay and simulation.

Use these level-two headings in order.

1. **How the Feed Works**
   - **Instruments** maps native IDs to instrument IDs and explains validation
     and unit conversion.
   - **Book** walks through snapshot seeding, update ordering, depth and how
     the Engine combines streams.
   - **Trades and book alignment** explains trade filtering, deduplication
     and how to interpret the book at a trade.
   - **Clock and latency** maps wire timestamps to recorded fields by stream.
     Include fallbacks, measured clock drift and delivery delays.
2. **Gaps and Validity** explains how gaps are detected, when the book
   becomes invalid and how validity returns. Add **Recording history** for
   dated changes that affect interpretation of older recordings.
3. **Simulation** is required even when the venue has no live order entry.
   State separately whether the simulator can match on receive time and on
   [venue time](../concepts/execution-and-simulator-semantics.md#venue-time).
   If simulation is unsupported, say so and explain why. Otherwise, name
   the queue model and book lead, explain how the fill model uses book
   updates and trades, and describe its assumptions. Flag any feed quirks
   or limitations that affect simulated fill timing or quantity.
4. **Recording and Development** includes **Configuration** with a copyable
   `production-services.json` `recorders[]` entry and environment variables,
   **Output** with file layout and stream contents, and **Venue documentation**
   with links to the upstream specifications. Summarize transport choices
   inline and use `::: details` for wire mappings and benchmark tables.
