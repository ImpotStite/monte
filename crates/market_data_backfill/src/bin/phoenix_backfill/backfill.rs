//! Phoenix Eternal historical Parquet -> Monte 15-minute Avro backfill.
//!
//! Reads the flat `history/v1/` contract (`markets.json`, `corrections.json`,
//! `manifests/daily/{day}.json`, `manifests/book/{day}.json`, daily `trades`,
//! and hourly per-asset `l2_book`), streams and merges trades + end-of-slot L2
//! snapshots in causal chain order, and writes UTC-aligned segments under
//! `{MARKET_DATA_ROOT}/phoenix/events/{symbol}/YYYY/MM/DD/{start_ns}_{end_ns}.avro`.
//!
//! What a run writes for a time depends only on the history, never on the
//! window or the markets asked for: receive times come from the day's
//! [`SlotTimeline`], and quiet books are re-imaged on UTC minutes. Separate
//! runs therefore agree wherever they overlap, and an interrupted run can be
//! resumed.

use crate::history_client::{
    BookDayManifest, BookFileEntry, HISTORY_SCHEMA_VERSION, HistoryClient, HistoryOrigin,
    L2_BOOK_SCHEMA_FINGERPRINT, TRADES_SCHEMA_FINGERPRINT,
};
use crate::parquet_reader::{
    Level, PhoenixL2BookRow, PhoenixTradeRow, read_l2_book_parquet, read_trades_parquet,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, types::Value as AvroValue};
use chrono::{DateTime, NaiveDate};
use monte_market_data::phoenix::{BackfillEnv, EventSegmentWriter, backfill_env};
use monte_venues::phoenix::{HistoryMarket, MarketRequest, resolve_history_markets};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::path::PathBuf;
use std::time::Duration;
use tokio::task::JoinSet;

const NS_PER_SECOND: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SECOND;
/// Spacing of the book images carried through a quiet stretch.
const IMAGE_INTERVAL_NS: i64 = 60 * NS_PER_SECOND;
const BOOK_PREFETCH: usize = 8;

#[derive(Clone, Debug)]
pub(crate) struct BackfillConfig {
    pub origin: HistoryOrigin,
    pub market_data_root: PathBuf,
    pub markets: Vec<MarketRequest>,
    pub write_start_ns: i64,
    pub write_end_ns: i64,
    pub segment_duration: Duration,
    pub codec: Codec,
    pub require_verified_book: bool,
    pub staging: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct BackfillSummary {
    pub days_processed: usize,
    pub markets_written: usize,
    pub snapshots_written: usize,
    pub trades_written: usize,
    /// Instruments whose window opens before any book image the history has
    /// for them, so replay has no book there.
    pub missing_opening_books: Vec<String>,
}

/// Receive times for one UTC day's slots, from the trades of every market.
///
/// History stamps a slot with its block time in whole seconds only. A slot in
/// second `T` lies between the last slot traded before `T` and the first one
/// traded after it, and takes its proportional place between them as its
/// place within the second. Those bounds come from the day's `trades` file,
/// which holds every market, so a slot has one receive time in every market
/// and every run, and a later slot always has a later one.
struct SlotTimeline {
    /// First and last traded slot of each second that has trades.
    traded: BTreeMap<i64, (u64, u64)>,
}

impl SlotTimeline {
    /// Spacing of slots in a second with trades on one side only: before the
    /// day's first or after its last. Small enough that a day of slots stays
    /// within the second.
    const EDGE_SPACING_NS: i64 = 100;

    fn new(all_trades: &[PhoenixTradeRow]) -> Self {
        let mut traded = BTreeMap::new();
        for trade in all_trades {
            let (first, last) = traded
                .entry(trade.timestamp_s)
                .or_insert((trade.slot, trade.slot));
            *first = trade.slot.min(*first);
            *last = trade.slot.max(*last);
        }
        Self { traded }
    }

    fn received_ns(&self, slot: u64, timestamp_s: i64) -> Result<i64> {
        let before = self.traded.range(..timestamp_s).next_back();
        let before = before.map(|(_, &(_, last))| last);
        let after = self.traded.range(timestamp_s.saturating_add(1)..).next();
        let after = after.map(|(_, &(first, _))| first);
        ensure!(
            before.is_none_or(|before| before < slot) && after.is_none_or(|after| slot < after),
            "Phoenix slot {slot} at block time {timestamp_s} is out of order: \
             earlier seconds reach slot {before:?} and later ones start at {after:?}"
        );
        let midpoint = NS_PER_SECOND / 2;
        let offset = match (before, after) {
            (Some(before), Some(after)) => {
                let (place, span) = (slot - before, after - before);
                (u128::from(place) * NS_PER_SECOND as u128 / u128::from(span)) as i64
            }
            (Some(before), None) => {
                midpoint.saturating_add_unsigned((slot - before) * Self::EDGE_SPACING_NS as u64)
            }
            (None, Some(after)) => {
                midpoint.saturating_sub_unsigned((after - slot) * Self::EDGE_SPACING_NS as u64)
            }
            // No trades that could place it. The slot number itself still orders slots.
            (None, None) => (slot % NS_PER_SECOND as u64) as i64,
        };
        ensure!(
            (0..NS_PER_SECOND).contains(&offset),
            "Phoenix slot {slot} at block time {timestamp_s} is too far from the day's traded \
             slots ({before:?}, {after:?}) to place within its second"
        );
        Ok(timestamp_s
            .saturating_mul(NS_PER_SECOND)
            .saturating_add(offset))
    }
}

struct AssetStreamState {
    asset_id: u32,
    instrument: String,
    /// When the listing became active; its book cannot be older.
    active_start_ns: i64,
    writer: EventSegmentWriter,
    seq: i64,
    last_book: Option<PhoenixL2BookRow>,
    /// When the last book is next imaged: the window start, then every UTC
    /// minute, whether or not the market is quiet.
    next_image_ns: i64,
    last_event_ns: i64,
    missing_opening_book: bool,
}

impl AssetStreamState {
    fn new(market: &HistoryMarket, writer: EventSegmentWriter) -> Self {
        Self {
            asset_id: market.definition.asset_id,
            instrument: market.definition.instrument.clone(),
            active_start_ns: market.active_start_s.saturating_mul(NS_PER_SECOND),
            next_image_ns: writer.start_ns(),
            writer,
            seq: 0,
            last_book: None,
            last_event_ns: i64::MIN,
            missing_opening_book: false,
        }
    }

    fn in_range(&self, received_ns: i64) -> bool {
        (self.writer.start_ns()..self.writer.end_ns()).contains(&received_ns)
    }

    /// The slot's receive time, checked against the asset's previous event.
    fn received_ns(&mut self, timeline: &SlotTimeline, slot: u64, timestamp_s: i64) -> Result<i64> {
        let received_ns = timeline.received_ns(slot, timestamp_s)?;
        ensure!(
            received_ns >= self.last_event_ns,
            "{} history is not in slot order at slot {slot}",
            self.instrument
        );
        self.last_event_ns = received_ns;
        Ok(received_ns)
    }

    fn emit_book_image(
        &mut self,
        book: &PhoenixL2BookRow,
        received_ns: i64,
        venue_ts_ns: i64,
        summary: &mut BackfillSummary,
    ) -> Result<()> {
        self.seq += 1;
        let avro = book_to_avro(book, self.seq, received_ns, venue_ts_ns);
        self.writer.append(received_ns, avro)?;
        summary.snapshots_written += 1;
        Ok(())
    }

    /// Images the last book at each time due up to `until_ns`, never past the
    /// range's end, which is the listing's end if it closed first.
    fn emit_due_images(&mut self, until_ns: i64, summary: &mut BackfillSummary) -> Result<()> {
        let until_ns = until_ns.min(self.writer.end_ns() - 1);
        while self.next_image_ns <= until_ns {
            let image_ns = self.next_image_ns;
            self.next_image_ns = (image_ns.div_euclid(IMAGE_INTERVAL_NS) + 1) * IMAGE_INTERVAL_NS;
            if let Some(book) = self.last_book.clone() {
                self.emit_book_image(&book, image_ns, image_ns, summary)?;
            } else if image_ns == self.writer.start_ns() {
                self.missing_opening_book = self.active_start_ns < image_ns;
            }
        }
        Ok(())
    }

    fn emit_trade(
        &mut self,
        timeline: &SlotTimeline,
        trade: &PhoenixTradeRow,
        summary: &mut BackfillSummary,
    ) -> Result<()> {
        let venue_ts_ns = trade.timestamp_s.saturating_mul(NS_PER_SECOND);
        let received_ns = self.received_ns(timeline, trade.slot, trade.timestamp_s)?;
        if !self.in_range(received_ns) {
            return Ok(());
        }
        self.emit_due_images(received_ns, summary)?;
        self.seq += 1;
        let avro = trade_to_avro(trade, self.seq, received_ns, venue_ts_ns);
        self.writer.append(received_ns, avro)?;
        summary.trades_written += 1;
        Ok(())
    }

    fn restore_unchanged_book_after_trades(
        &mut self,
        timeline: &SlotTimeline,
        slot: u64,
        timestamp_s: i64,
        summary: &mut BackfillSummary,
    ) -> Result<()> {
        let venue_ts_ns = timestamp_s.saturating_mul(NS_PER_SECOND);
        let received_ns = self.received_ns(timeline, slot, timestamp_s)?;
        if !self.in_range(received_ns) {
            return Ok(());
        }
        let Some(mut carried) = self.last_book.clone() else {
            return Ok(());
        };
        carried.slot = slot;
        carried.timestamp_s = timestamp_s;
        self.emit_book_image(&carried, received_ns, venue_ts_ns, summary)
    }

    fn apply_book_row(
        &mut self,
        timeline: &SlotTimeline,
        book: PhoenixL2BookRow,
        summary: &mut BackfillSummary,
    ) -> Result<()> {
        let venue_ts_ns = book.timestamp_s.saturating_mul(NS_PER_SECOND);
        let received_ns = self.received_ns(timeline, book.slot, book.timestamp_s)?;
        if received_ns >= self.writer.end_ns() {
            self.emit_due_images(received_ns, summary)?;
            return Ok(());
        }
        if self.in_range(received_ns) {
            self.emit_due_images(received_ns, summary)?;
            self.emit_book_image(&book, received_ns, venue_ts_ns, summary)?;
        }
        self.last_book = Some(book);
        Ok(())
    }
}

fn level_to_avro(level: &Level) -> AvroValue {
    AvroValue::Record(vec![
        ("price".into(), AvroValue::Double(level.price)),
        ("size".into(), AvroValue::Double(level.size)),
    ])
}

fn book_to_avro(
    book: &PhoenixL2BookRow,
    sequence_number: i64,
    received_ts_ns: i64,
    venue_ts_ns: i64,
) -> AvroValue {
    let payload = AvroValue::Union(
        0,
        Box::new(AvroValue::Record(vec![
            (
                "bids".into(),
                AvroValue::Array(book.bids.iter().map(level_to_avro).collect()),
            ),
            (
                "asks".into(),
                AvroValue::Array(book.asks.iter().map(level_to_avro).collect()),
            ),
        ])),
    );
    AvroValue::Record(vec![
        ("eventType".into(), AvroValue::Enum(1, "Snapshot".into())),
        ("sequenceNumber".into(), AvroValue::Long(sequence_number)),
        (
            "sourceSequence".into(),
            AvroValue::Union(1, Box::new(AvroValue::Long(book.sequence_number as i64))),
        ),
        ("timestampNs".into(), AvroValue::Long(venue_ts_ns)),
        (
            "receivedTimestampNs".into(),
            AvroValue::Long(received_ts_ns),
        ),
        ("symbol".into(), AvroValue::String(book.symbol.clone())),
        (
            "slot".into(),
            AvroValue::Union(1, Box::new(AvroValue::Long(book.slot as i64))),
        ),
        (
            "slotIndex".into(),
            AvroValue::Union(0, Box::new(AvroValue::Null)),
        ),
        (
            "instructionIndex".into(),
            AvroValue::Union(0, Box::new(AvroValue::Null)),
        ),
        (
            "eventIndex".into(),
            AvroValue::Union(0, Box::new(AvroValue::Null)),
        ),
        ("payload".into(), payload),
    ])
}

fn trade_to_avro(
    trade: &PhoenixTradeRow,
    sequence_number: i64,
    received_ts_ns: i64,
    venue_ts_ns: i64,
) -> AvroValue {
    let side = if trade.is_buy {
        AvroValue::Enum(1, "Buy".into())
    } else {
        AvroValue::Enum(2, "Sell".into())
    };
    let trade_id = format!(
        "{}:{}:{}:{}:{}",
        trade.slot,
        trade.slot_index,
        trade.instruction_index,
        trade.event_index,
        trade.trade_sequence_number
    );
    let payload = AvroValue::Union(
        2,
        Box::new(AvroValue::Record(vec![
            ("side".into(), side),
            ("price".into(), AvroValue::Double(trade.price)),
            ("size".into(), AvroValue::Double(trade.size)),
            ("tradeId".into(), AvroValue::String(trade_id)),
            (
                "liquiditySource".into(),
                AvroValue::Union(
                    1,
                    Box::new(AvroValue::String(trade.liquidity_source.clone())),
                ),
            ),
            (
                "isLiquidation".into(),
                AvroValue::Union(1, Box::new(AvroValue::Boolean(trade.is_liquidation))),
            ),
        ])),
    );
    AvroValue::Record(vec![
        ("eventType".into(), AvroValue::Enum(3, "Trade".into())),
        ("sequenceNumber".into(), AvroValue::Long(sequence_number)),
        (
            "sourceSequence".into(),
            AvroValue::Union(
                1,
                Box::new(AvroValue::Long(trade.trade_sequence_number as i64)),
            ),
        ),
        ("timestampNs".into(), AvroValue::Long(venue_ts_ns)),
        (
            "receivedTimestampNs".into(),
            AvroValue::Long(received_ts_ns),
        ),
        ("symbol".into(), AvroValue::String(trade.symbol.clone())),
        (
            "slot".into(),
            AvroValue::Union(1, Box::new(AvroValue::Long(trade.slot as i64))),
        ),
        (
            "slotIndex".into(),
            AvroValue::Union(1, Box::new(AvroValue::Int(trade.slot_index as i32))),
        ),
        (
            "instructionIndex".into(),
            AvroValue::Union(1, Box::new(AvroValue::Int(trade.instruction_index as i32))),
        ),
        (
            "eventIndex".into(),
            AvroValue::Union(1, Box::new(AvroValue::Int(trade.event_index as i32))),
        ),
        ("payload".into(), payload),
    ])
}

fn flush_trades_up_to(
    state: &mut AssetStreamState,
    timeline: &SlotTimeline,
    trades: &[PhoenixTradeRow],
    cursor: &mut usize,
    target_slot: Option<u64>,
    summary: &mut BackfillSummary,
) -> Result<()> {
    let mut open_trade_slot: Option<(u64, i64)> = None;
    while *cursor < trades.len() {
        let trade = &trades[*cursor];
        if let Some(limit) = target_slot
            && trade.slot > limit
        {
            break;
        }
        if let Some((prev_slot, prev_ts)) = open_trade_slot
            && prev_slot != trade.slot
        {
            state.restore_unchanged_book_after_trades(timeline, prev_slot, prev_ts, summary)?;
        }
        state.emit_trade(timeline, trade, summary)?;
        open_trade_slot = Some((trade.slot, trade.timestamp_s));
        *cursor += 1;
    }
    if let Some((prev_slot, prev_ts)) = open_trade_slot
        && target_slot.is_none_or(|limit| prev_slot < limit)
    {
        state.restore_unchanged_book_after_trades(timeline, prev_slot, prev_ts, summary)?;
    }
    Ok(())
}

/// Bound both in-flight downloads and completed files awaiting an earlier
/// hour. Dropping the JoinSet on error cancels the remaining downloads.
pub(super) async fn for_each_book_hour(
    client: &HistoryClient,
    entries: &[&BookFileEntry],
    mut consume: impl FnMut(&BookFileEntry, Vec<u8>) -> Result<()>,
) -> Result<()> {
    let mut pending = entries.iter().copied();
    let mut downloads = JoinSet::new();
    let mut ready: HashMap<u8, Result<Vec<u8>>> = HashMap::new();
    for entry in entries {
        while downloads.len() + ready.len() < BOOK_PREFETCH {
            let Some(next) = pending.next() else { break };
            let next = next.clone();
            let client = client.clone();
            downloads.spawn(async move {
                let result = client
                    .fetch_verified_object(&next.path, &next.sha256, next.bytes)
                    .await;
                (next.hour, result)
            });
        }
        loop {
            if let Some(bytes) = ready.remove(&entry.hour) {
                consume(entry, bytes?)?;
                break;
            }
            let (hour, result) = downloads
                .join_next()
                .await
                .context("missing Phoenix book download")??;
            ready.insert(hour, result);
        }
    }
    Ok(())
}

/// Fetches a day's book manifest and applies the unverified-book policy to it.
async fn fetch_checked_book_manifest(
    client: &HistoryClient,
    day: NaiveDate,
    require_verified_book: bool,
) -> Result<BookDayManifest> {
    let manifest = client.fetch_book_manifest(day).await?;
    if !manifest.closing_snapshot_verified || !manifest.drift_warnings.is_empty() {
        let message = format!(
            "Phoenix book manifest for {day} is unverified (closing_snapshot_verified={}, drift_warnings={})",
            manifest.closing_snapshot_verified,
            manifest.drift_warnings.len()
        );
        ensure!(
            !require_verified_book,
            "{message} (PHOENIX_REQUIRE_VERIFIED_BOOK=true)"
        );
        eprintln!(
            "warning: {message}. Continuing backfill. \
             Set PHOENIX_REQUIRE_VERIFIED_BOOK=true to stop on unverified books."
        );
    }
    Ok(manifest)
}

/// Each asset's hourly `l2_book` files, in hour order.
fn book_hours_by_asset<'a>(
    manifest: &'a BookDayManifest,
    assets: &HashSet<u32>,
) -> Result<HashMap<u32, Vec<&'a BookFileEntry>>> {
    let day = manifest.date;
    let mut hours: HashMap<u32, Vec<&BookFileEntry>> = HashMap::new();
    let mut seen_asset_hours: HashSet<(u32, u8)> = HashSet::new();
    for entry in &manifest.files {
        if entry.dataset == "l2_book"
            && let Some(id) = entry.asset_id
            && assets.contains(&id)
        {
            ensure!(
                entry.hour < 24 && seen_asset_hours.insert((id, entry.hour)),
                "invalid or duplicate Phoenix l2_book hour {} on {day} for asset_id {id}",
                entry.hour
            );
            ensure!(
                entry.schema_fingerprint == L2_BOOK_SCHEMA_FINGERPRINT,
                "unexpected Phoenix l2_book schema_fingerprint {:?} on {day} hour {}",
                entry.schema_fingerprint,
                entry.hour
            );
            hours.entry(id).or_default().push(entry);
        }
    }
    for entries in hours.values_mut() {
        entries.sort_by_key(|entry| entry.hour);
    }
    Ok(hours)
}

fn decode_book_hour(
    entry: &BookFileEntry,
    bytes: Vec<u8>,
    asset_id: u32,
) -> Result<Vec<PhoenixL2BookRow>> {
    let books = read_l2_book_parquet(bytes)?;
    ensure!(
        books.len() as u64 == entry.rows,
        "l2_book row count mismatch for {}: decoded {}, manifest says {}",
        entry.path,
        books.len(),
        entry.rows
    );
    if let Some(book) = books.iter().find(|book| book.asset_id != asset_id) {
        bail!(
            "l2_book file {} contained unexpected asset_id {} (expected {asset_id})",
            entry.path,
            book.asset_id
        );
    }
    Ok(books)
}

/// Whether the origin has no such object, rather than failing to serve it.
/// Object stores answer 403 for a missing key the caller may not list.
fn is_missing_object(error: &anyhow::Error) -> bool {
    let root = error.root_cause();
    root.downcast_ref::<std::io::Error>()
        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
        || ["returned status 403", "returned status 404"]
            .iter()
            .any(|status| root.to_string().contains(status))
}

/// The last book image `day` has for each of `assets`. An asset with none,
/// or a day the history does not have, yields nothing.
async fn closing_books(
    client: &HistoryClient,
    day: NaiveDate,
    assets: &HashSet<u32>,
    require_verified_book: bool,
) -> Result<HashMap<u32, PhoenixL2BookRow>> {
    let manifest = match fetch_checked_book_manifest(client, day, require_verified_book).await {
        Ok(manifest) => manifest,
        Err(error) if is_missing_object(&error) => return Ok(HashMap::new()),
        Err(error) => return Err(error),
    };
    let mut closing = HashMap::new();
    for (asset_id, hours) in book_hours_by_asset(&manifest, assets)? {
        for entry in hours.into_iter().rev() {
            let bytes = client
                .fetch_verified_object(&entry.path, &entry.sha256, entry.bytes)
                .await?;
            if let Some(book) = decode_book_hour(entry, bytes, asset_id)?.pop() {
                closing.insert(asset_id, book);
                break;
            }
        }
    }
    Ok(closing)
}

/// The Python publisher promotes every segment under a staging root. Bind
/// that tree to its resolved listings and policy under the writer lock,
/// before a completed segment can bypass manifest verification.
fn check_staging(config: &BackfillConfig, markets: &[HistoryMarket]) -> Result<()> {
    let root = config.market_data_root.join("phoenix");
    let path = root.join(".backfill.json");
    let mut listings: Vec<_> = markets
        .iter()
        .map(|m| (&m.definition, m.active_start_s, m.active_end_s))
        .collect();
    listings.sort_by_key(|(definition, _, _)| definition.asset_id);
    let scope = serde_json::json!({
        "listings": listings,
        "start": config.write_start_ns,
        "end": config.write_end_ns,
        "require_verified_book": config.require_verified_book,
    });
    if path.try_exists()? {
        let previous: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        ensure!(
            previous == scope,
            "Phoenix staging markets or verification policy changed. Use a fresh --staging-root"
        );
    } else {
        ensure!(
            !root.join("events").try_exists()?,
            "Phoenix staging has no provenance. Use a fresh --staging-root"
        );
        std::fs::create_dir_all(&root)?;
        std::fs::write(path, serde_json::to_vec(&scope)?)?;
    }
    Ok(())
}

pub(crate) async fn run_backfill(config: &BackfillConfig) -> Result<BackfillSummary> {
    ensure!(
        config.write_start_ns >= 0 && config.write_start_ns < config.write_end_ns,
        "invalid backfill window [{}, {})",
        config.write_start_ns,
        config.write_end_ns
    );
    ensure!(
        !config.markets.is_empty(),
        "Phoenix backfill requires at least one market"
    );

    let window_start_s = config.write_start_ns.div_euclid(NS_PER_SECOND);
    let window_end_s = config
        .write_end_ns
        .saturating_add(NS_PER_SECOND - 1)
        .div_euclid(NS_PER_SECOND);

    let client = HistoryClient::new(config.origin.clone())?;
    let markets_index = client.fetch_markets_index().await?;
    let markets = resolve_history_markets(
        &markets_index,
        &config.markets,
        window_start_s,
        window_end_s,
    )
    .map_err(|e| anyhow!(e))?;

    if config.staging {
        check_staging(config, &markets)?;
    }
    let mut states: Vec<AssetStreamState> = Vec::new();
    for market in &markets {
        let active_start_ns = market.active_start_s.saturating_mul(NS_PER_SECOND);
        let active_end_ns = market.active_end_s.saturating_mul(NS_PER_SECOND);
        match EventSegmentWriter::resume(
            &config.market_data_root,
            &market.definition,
            config.codec,
            config.write_start_ns.max(active_start_ns),
            config.write_end_ns.min(active_end_ns),
            config.segment_duration,
        )? {
            Some(writer) => states.push(AssetStreamState::new(market, writer)),
            None => println!(
                "{} is already backfilled over the requested window",
                market.definition.instrument
            ),
        }
    }
    let mut summary = BackfillSummary {
        markets_written: states.len(),
        ..BackfillSummary::default()
    };
    let (Some(first_ns), Some(end_ns)) = (
        states.iter().map(|state| state.writer.start_ns()).min(),
        states.iter().map(|state| state.writer.end_ns()).max(),
    ) else {
        return Ok(summary);
    };
    let from_date = DateTime::from_timestamp_nanos(first_ns).date_naive();
    let until_date = DateTime::from_timestamp_nanos(end_ns - 1).date_naive();
    let assets: HashSet<u32> = states.iter().map(|state| state.asset_id).collect();
    let corrections = client.fetch_corrections().await?;

    let mut day = from_date;
    while day <= until_date {
        let daily_manifest = client.fetch_daily_manifest(day, &corrections).await?;
        let trades_entry = daily_manifest
            .files
            .iter()
            .find(|f| f.dataset == "trades")
            .ok_or_else(|| anyhow!("daily manifest for {day} is missing 'trades' dataset"))?;
        ensure!(
            trades_entry.schema_version == HISTORY_SCHEMA_VERSION
                && trades_entry.schema_fingerprint == TRADES_SCHEMA_FINGERPRINT,
            "unexpected Phoenix trades schema on {day}: version={:?}, fingerprint={:?}",
            trades_entry.schema_version,
            trades_entry.schema_fingerprint
        );
        let trades_bytes = client
            .fetch_verified_object(&trades_entry.path, &trades_entry.sha256, trades_entry.bytes)
            .await?;
        // Every market's trades: the timeline must not depend on `assets`.
        let (trades, total_trade_rows) = read_trades_parquet(trades_bytes, &HashSet::new())?;
        ensure!(
            total_trade_rows == trades_entry.rows,
            "trades row count mismatch on {day}: decoded {total_trade_rows}, manifest says {}",
            trades_entry.rows
        );
        let timeline = SlotTimeline::new(&trades);

        let mut trades_by_asset: HashMap<u32, Vec<PhoenixTradeRow>> = HashMap::new();
        for trade in trades {
            if assets.contains(&trade.asset_id) {
                trades_by_asset
                    .entry(trade.asset_id)
                    .or_default()
                    .push(trade);
            }
        }
        for list in trades_by_asset.values_mut() {
            list.sort_by_key(|t| {
                (
                    t.slot,
                    t.slot_index,
                    t.instruction_index,
                    t.event_index,
                    t.trade_sequence_number,
                )
            });
        }

        let book_manifest =
            fetch_checked_book_manifest(&client, day, config.require_verified_book).await?;
        let l2_by_asset = book_hours_by_asset(&book_manifest, &assets)?;

        let midnight_ns = |day: NaiveDate| {
            day.and_hms_opt(0, 0, 0)
                .and_then(|midnight| midnight.and_utc().timestamp_nanos_opt())
        };
        let next_day = day
            .succ_opt()
            .ok_or_else(|| anyhow!("date overflow after {day}"))?;
        let (day_start_ns, day_end_ns) = midnight_ns(day)
            .zip(midnight_ns(next_day))
            .ok_or_else(|| anyhow!("date overflow at {day}"))?;

        // Read a partial opening hour once before deciding whether we
        // need yesterday. A bad prior manifest must not block a window
        // whose opening image is already available today.
        let mut opening_hours = HashMap::new();
        if day == from_date
            && let Some(previous_day) = day.pred_opt()
        {
            let mut unopened = HashSet::new();
            for state in &states {
                if state.active_start_ns >= day_start_ns {
                    continue;
                }
                let start = state.writer.start_ns();
                let id = state.asset_id;
                if let Some(entry) = l2_by_asset
                    .get(&id)
                    .and_then(|hours| hours.iter().find(|e| e.rows > 0))
                {
                    let hour_start = day_start_ns + i64::from(entry.hour) * NS_PER_HOUR;
                    if hour_start + NS_PER_HOUR <= start {
                        continue;
                    }
                    if hour_start < start {
                        let bytes = client
                            .fetch_verified_object(&entry.path, &entry.sha256, entry.bytes)
                            .await?;
                        let books = decode_book_hour(entry, bytes, id)?;
                        let first = books.first().context("empty Phoenix opening hour")?;
                        let ready = timeline.received_ns(first.slot, first.timestamp_s)? < start;
                        opening_hours.insert(id, (entry.hour, books));
                        if ready {
                            continue;
                        }
                    }
                }
                unopened.insert(id);
            }
            if !unopened.is_empty() {
                let mut closing = closing_books(
                    &client,
                    previous_day,
                    &unopened,
                    config.require_verified_book,
                )
                .await?;
                for state in &mut states {
                    state.last_book = closing.remove(&state.asset_id);
                }
            }
        }

        for state in &mut states {
            let asset_id = state.asset_id;
            let asset_trades = trades_by_asset
                .get(&asset_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let mut trade_cursor = 0usize;

            if let Some(hourly_entries) = l2_by_asset.get(&asset_id) {
                let mut apply = |books: Vec<PhoenixL2BookRow>| -> Result<()> {
                    for book in books {
                        flush_trades_up_to(
                            state,
                            &timeline,
                            asset_trades,
                            &mut trade_cursor,
                            Some(book.slot),
                            &mut summary,
                        )?;
                        state.apply_book_row(&timeline, book, &mut summary)?;
                    }
                    Ok(())
                };
                let mut pending = hourly_entries.clone();
                if let Some((hour, books)) = opening_hours.remove(&asset_id) {
                    apply(books)?;
                    pending.retain(|entry| entry.hour != hour);
                }
                for_each_book_hour(&client, &pending, |entry, bytes| {
                    apply(decode_book_hour(entry, bytes, asset_id)?)
                })
                .await?;
            }

            flush_trades_up_to(
                state,
                &timeline,
                asset_trades,
                &mut trade_cursor,
                None,
                &mut summary,
            )?;
            state.emit_due_images(day_end_ns - 1, &mut summary)?;
        }

        summary.days_processed += 1;
        day = next_day;
    }

    for state in &mut states {
        state.writer.close()?;
        if state.missing_opening_book {
            eprintln!(
                "warning: {} has no book image from {} until its first one in the window: the \
                 history has none earlier that day or the day before",
                state.instrument,
                DateTime::from_timestamp_nanos(state.writer.start_ns()).to_rfc3339()
            );
            summary.missing_opening_books.push(state.instrument.clone());
        }
    }

    Ok(summary)
}

/// Entry point for the `phoenix_backfill` binary.
pub(crate) async fn run_backfill_from_env() -> Result<()> {
    let BackfillEnv {
        market_data_root,
        markets,
        segment_duration,
        codec,
    } = backfill_env()?;
    let origin = if let Ok(local_dir) = env::var("PHOENIX_HISTORY_LOCAL_DIR")
        && !local_dir.trim().is_empty()
    {
        HistoryOrigin::Local(PathBuf::from(local_dir.trim()))
    } else if let Ok(base_url) = env::var("PHOENIX_HISTORY_BASE_URL")
        && !base_url.trim().is_empty()
    {
        let cache_dir = env::var("PHOENIX_HISTORY_CACHE_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from);
        HistoryOrigin::Http {
            base_url,
            cache_dir,
        }
    } else {
        bail!("set PHOENIX_HISTORY_BASE_URL or PHOENIX_HISTORY_LOCAL_DIR");
    };

    let write_start_ns: i64 = env::var("WRITE_START_NS")
        .context("WRITE_START_NS is required")?
        .trim()
        .parse()
        .context("invalid WRITE_START_NS")?;
    let write_end_ns: i64 = env::var("WRITE_END_NS")
        .context("WRITE_END_NS is required")?
        .trim()
        .parse()
        .context("invalid WRITE_END_NS")?;
    let require_verified_book = env::var("PHOENIX_REQUIRE_VERIFIED_BOOK")
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"));

    let summary = run_backfill(&BackfillConfig {
        origin,
        market_data_root,
        markets,
        write_start_ns,
        write_end_ns,
        segment_duration,
        codec,
        require_verified_book,
        staging: env::var("PHOENIX_BACKFILL_STAGING").as_deref() == Ok("1"),
    })
    .await?;
    println!(
        "Phoenix backfill complete: {} day(s), {} market(s), {} L2 snapshots, {} trades",
        summary.days_processed,
        summary.markets_written,
        summary.snapshots_written,
        summary.trades_written,
    );
    if !summary.missing_opening_books.is_empty() {
        println!(
            "No opening book for: {}",
            summary.missing_opening_books.join(", ")
        );
    }
    Ok(())
}
