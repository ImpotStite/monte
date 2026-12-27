use crate::config::ViewerConfig;
use crate::strategy_history::{StrategyHistories, StrategyHistory};
use crate::strategy_log::{StrategyLogBatch, StrategyLogs, ViewerLogLine};
use crate::trades::{LadderTrade, RecentTrades, ViewerSpreadTrades, ViewerTradeLevel};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Log events a client may have queued before it is dropped. It reconnects and
/// reloads history, so a stalled client never holds more than this.
pub(crate) const LOG_EVENT_BACKLOG: usize = 1024;

/// How long a ladder stays subscribed after its last event stream closes. A
/// page reopens its stream to change ladders, and over a tunnel the new
/// request arrives after the old one is gone. Without this the gap dropped
/// every open book, and each ladder showed reset until its venue sent another
/// snapshot, up to a minute for an on-chain venue.
const LADDER_RELEASE_GRACE: Duration = Duration::from_secs(10);

/// How long an instrument stays listed after discovery last saw it on the
/// live stream. Several discovery windows, so one quiet window does not drop
/// a market whose recorder is still running.
pub(crate) const LIVE_INSTRUMENT_TTL: Duration = Duration::from_secs(15 * 60);

#[derive(Clone)]
pub(crate) struct SharedState {
    inner: Arc<Mutex<ViewerState>>,
    interests: Arc<Mutex<LadderInterests>>,
    release_grace: Duration,
}

#[derive(Default)]
struct LadderInterests {
    /// Open event streams per instrument.
    open: BTreeMap<String, usize>,
    /// When the last stream for an instrument closed.
    released: BTreeMap<String, Instant>,
}

impl SharedState {
    pub(crate) fn new(config: ViewerConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ViewerState::new(config))),
            interests: Arc::default(),
            release_grace: LADDER_RELEASE_GRACE,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_release_grace(mut self, grace: Duration) -> Self {
        self.release_grace = grace;
        self
    }

    pub(crate) fn open_ladders(&self, instruments: BTreeSet<String>) -> LadderInterest {
        // Envelopes name a renamed venue by its current name; a saved link
        // may still use the old one (`KURU1.MONUSDC`).
        let instruments: BTreeSet<String> = instruments
            .into_iter()
            .map(|instrument| monte_core::canonical_id(&instrument).into_owned())
            .collect();
        let mut interests = self.interests.lock().expect("viewer interests poisoned");
        for instrument in &instruments {
            *interests.open.entry(instrument.clone()).or_default() += 1;
            interests.released.remove(instrument);
        }
        LadderInterest {
            shared: self.clone(),
            instruments,
        }
    }

    /// Instruments an open event stream wants, or one closed within the grace.
    pub(crate) fn requested_instruments(&self) -> BTreeSet<String> {
        let mut interests = self.interests.lock().expect("viewer interests poisoned");
        let grace = self.release_grace;
        interests
            .released
            .retain(|_, released| released.elapsed() < grace);
        interests
            .open
            .keys()
            .chain(interests.released.keys())
            .cloned()
            .collect()
    }

    pub(crate) fn clear_books_except(&self, instruments: &BTreeSet<String>) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        state
            .books
            .retain(|instrument, _| instruments.contains(instrument));
        state
            .feeds
            .retain(|instrument, _| instruments.contains(instrument));
        state.trades.retain_instruments(instruments);
        state.changed("books");
    }

    pub(crate) fn set_subjects(&self, subjects: Vec<String>) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        state.status.subjects = subjects;
        state.changed("status");
    }

    /// The full snapshot, for `/state.json` and a client's first SSE event.
    /// Only this one lists `available_instruments`; streamed snapshots leave
    /// it out, and a change to it is sent as its own `instruments` event.
    pub(crate) fn snapshot(&self) -> ViewerSnapshot {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        let mut snapshot = state.snapshot();
        snapshot.available_instruments = state.live_instruments.keys().cloned().collect();
        snapshot
    }

    /// Record the instruments discovery just saw on the live stream. An
    /// instrument stays listed until [`LIVE_INSTRUMENT_TTL`] passes without
    /// it being seen again; when the list changes, every client is sent it.
    pub(crate) fn note_live_instruments(&self, seen: BTreeSet<String>) {
        self.note_live_instruments_at(seen, Instant::now());
    }

    pub(crate) fn note_live_instruments_at(&self, seen: BTreeSet<String>, now: Instant) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        let before: Vec<String> = state.live_instruments.keys().cloned().collect();
        for instrument in seen {
            state.live_instruments.insert(instrument, now);
        }
        state
            .live_instruments
            .retain(|_, last_seen| now.saturating_duration_since(*last_seen) < LIVE_INSTRUMENT_TTL);
        let available_instruments: Vec<String> = state.live_instruments.keys().cloned().collect();
        if available_instruments != before {
            let event = sse_json(
                "instruments",
                &AvailableInstruments {
                    available_instruments,
                },
            );
            state.broadcast(event);
        }
    }

    /// Subscribe to strategy log and instrument list events. Snapshots are not
    /// queued: clients poll
    /// `snapshot_event_since` instead.
    pub(crate) fn subscribe(&self) -> Receiver<String> {
        let (tx, rx) = mpsc::sync_channel(LOG_EVENT_BACKLOG);
        self.inner
            .lock()
            .expect("viewer state poisoned")
            .clients
            .push(tx);
        rx
    }

    /// The latest snapshot event and its version, if anything changed after
    /// version `seen`. It is serialized once per change however many clients
    /// ask, and a market data message only marks the state changed, so a slow
    /// client skips intermediate snapshots instead of queueing them.
    pub(crate) fn snapshot_event_since(&self, seen: u64) -> Option<(u64, Arc<str>)> {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        if state.version == seen {
            return None;
        }
        let version = state.version;
        if let Some((cached_version, event)) = &state.snapshot_event
            && *cached_version == version
        {
            return Some((version, event.clone()));
        }
        let event: Arc<str> = sse_event(state.last_change, &state.snapshot()).into();
        state.snapshot_event = Some((version, event.clone()));
        Some((version, event))
    }

    /// The current version, for a client about to send its initial snapshot.
    pub(crate) fn version(&self) -> u64 {
        self.inner.lock().expect("viewer state poisoned").version
    }

    pub(crate) fn set_connection(&self, connection: impl Into<String>, message: impl Into<String>) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        state.status.connection = connection.into();
        state.status.message = message.into();
        state.status.updated_unix_ms = unix_time_ms();
        state.changed("status");
    }

    pub(crate) fn apply_books(&self, update: AppliedEnvelope) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        state.status.connection = "connected".to_owned();
        state.status.message = "receiving market data".to_owned();
        state.status.updated_unix_ms = unix_time_ms();
        for instrument in update.cleared_books {
            state.books.remove(&instrument);
        }
        for book in update.books {
            state.books.insert(book.instrument.clone(), book);
        }
        for feed in update.feeds {
            state.feeds.insert(feed.instrument.clone(), feed);
        }
        let now = state.status.updated_unix_ms;
        state.trades.record(&update.trades, now);
        state.snapshot_sequence = state.snapshot_sequence.saturating_add(1);
        state.changed("books");
    }

    pub(crate) fn apply_strategy(&self, mut strategy: ViewerStrategy) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        if !should_apply_strategy_status(state.strategies.get(&strategy.strategy_id), &strategy) {
            return;
        }
        strategy.received_unix_ms = unix_time_ms();
        state.histories.record(&strategy);
        state
            .strategies
            .insert(strategy.strategy_id.clone(), strategy);
        state.snapshot_sequence = state.snapshot_sequence.saturating_add(1);
        state.changed("strategies");
    }

    pub(crate) fn apply_strategy_log(&self, batch: StrategyLogBatch) {
        let mut state = self.inner.lock().expect("viewer state poisoned");
        let strategy_id = batch.strategy_id.clone();
        let lines = state.logs.apply(batch);
        if lines.is_empty() {
            return;
        }
        let event = sse_json("strategy_log", &StrategyLogUpdate { strategy_id, lines });
        state.broadcast(event);
    }

    pub(crate) fn strategy_log(&self, strategy_id: &str) -> StrategyLogUpdate {
        let state = self.inner.lock().expect("viewer state poisoned");
        StrategyLogUpdate {
            strategy_id: strategy_id.to_owned(),
            lines: state.logs.lines(strategy_id),
        }
    }

    pub(crate) fn strategy_history(&self, strategy_id: &str) -> StrategyHistory {
        let state = self.inner.lock().expect("viewer state poisoned");
        state.histories.history(strategy_id)
    }

    pub(crate) fn strategy_control_subject(&self, strategy_id: &str) -> Option<String> {
        self.inner
            .lock()
            .expect("viewer state poisoned")
            .strategies
            .get(strategy_id)
            .map(|strategy| strategy.control_subject.clone())
    }
}

/// An SSE connection owns its ladder requests, including on write failure.
pub(crate) struct LadderInterest {
    shared: SharedState,
    instruments: BTreeSet<String>,
}

impl Drop for LadderInterest {
    fn drop(&mut self) {
        let mut interests = self
            .shared
            .interests
            .lock()
            .expect("viewer interests poisoned");
        for instrument in &self.instruments {
            if let Some(count) = interests.open.get_mut(instrument) {
                *count -= 1;
                if *count == 0 {
                    interests.open.remove(instrument);
                    interests
                        .released
                        .insert(instrument.clone(), Instant::now());
                }
            }
        }
    }
}

fn should_apply_strategy_status(
    existing: Option<&ViewerStrategy>,
    incoming: &ViewerStrategy,
) -> bool {
    let Some(existing) = existing else {
        return true;
    };
    if existing.session_id != incoming.session_id {
        return true;
    }
    incoming.sequence >= existing.sequence
}

struct ViewerState {
    config: ViewerConfig,
    pub(crate) status: ViewerStatus,
    pub(crate) books: BTreeMap<String, ViewerBook>,
    pub(crate) feeds: BTreeMap<String, ViewerFeed>,
    trades: RecentTrades,
    pub(crate) strategies: BTreeMap<String, ViewerStrategy>,
    logs: StrategyLogs,
    histories: StrategyHistories,
    /// Instruments discovery has seen on the live stream, and when it last
    /// did.
    live_instruments: BTreeMap<String, Instant>,
    clients: Vec<SyncSender<String>>,
    snapshot_sequence: u64,
    /// Bumped by every change a snapshot shows, including status.
    version: u64,
    /// The SSE event name for the most recent change.
    last_change: &'static str,
    snapshot_event: Option<(u64, Arc<str>)>,
}

impl ViewerState {
    pub(crate) fn new(config: ViewerConfig) -> Self {
        Self {
            status: ViewerStatus {
                connection: "starting".to_owned(),
                message: "starting viewer".to_owned(),
                nats_url: config.nats_label.clone(),
                subjects: Vec::new(),
                updated_unix_ms: unix_time_ms(),
            },
            config,
            books: BTreeMap::new(),
            feeds: BTreeMap::new(),
            trades: RecentTrades::default(),
            strategies: BTreeMap::new(),
            logs: StrategyLogs::default(),
            histories: StrategyHistories::default(),
            live_instruments: BTreeMap::new(),
            clients: Vec::new(),
            snapshot_sequence: 0,
            version: 0,
            last_change: "status",
            snapshot_event: None,
        }
    }

    /// Queue `event` for every client, dropping one whose backlog is full.
    fn broadcast(&mut self, event: String) {
        self.clients
            .retain(|client| match client.try_send(event.clone()) {
                Ok(()) => true,
                Err(TrySendError::Full(_)) => {
                    eprintln!("LiveViewer dropped an SSE client with a full event backlog");
                    false
                }
                Err(TrySendError::Disconnected(_)) => false,
            });
    }

    fn changed(&mut self, event: &'static str) {
        self.version = self.version.wrapping_add(1);
        self.last_change = event;
    }

    /// Takes `&mut self` because totalling the trades inside the spread
    /// remembers which side traded there last; see
    /// [`RecentTrades::inside_spread`].
    pub(crate) fn snapshot(&mut self) -> ViewerSnapshot {
        let now_unix_ms = unix_time_ms();
        let mut books = Vec::with_capacity(self.books.len());
        for book in self.books.values() {
            let spread_trades = best_prices(book).and_then(|(bid, ask)| {
                self.trades
                    .inside_spread(&book.instrument, bid, ask, now_unix_ms)
            });
            books.push(ViewerBook {
                trades: self.trades.levels(&book.instrument, now_unix_ms),
                spread_trades,
                ..book.clone()
            });
        }
        ViewerSnapshot {
            available_instruments: Vec::new(),
            sequence: self.snapshot_sequence,
            now_unix_ms,
            book_depth: self.config.book_depth,
            status: self.status.clone(),
            feeds: self.feeds.values().cloned().collect(),
            books,
            strategies: self.strategies.values().cloned().collect(),
        }
    }
}

#[derive(Serialize)]
struct AvailableInstruments {
    available_instruments: Vec<String>,
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerSnapshot {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) available_instruments: Vec<String>,
    pub(crate) sequence: u64,
    pub(crate) now_unix_ms: u128,
    pub(crate) book_depth: usize,
    pub(crate) status: ViewerStatus,
    pub(crate) feeds: Vec<ViewerFeed>,
    pub(crate) books: Vec<ViewerBook>,
    pub(crate) strategies: Vec<ViewerStrategy>,
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerStatus {
    pub(crate) connection: String,
    pub(crate) message: String,
    pub(crate) nats_url: String,
    pub(crate) subjects: Vec<String>,
    pub(crate) updated_unix_ms: u128,
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerFeed {
    pub(crate) feed_id: String,
    pub(crate) instrument: String,
    pub(crate) exchange: String,
    pub(crate) channel: String,
    pub(crate) publisher_sequence: Option<u64>,
    pub(crate) publisher_session_id: Option<String>,
    pub(crate) event_ts_ns: Option<u64>,
    pub(crate) received_ts_ns: Option<u64>,
    pub(crate) normalized_ts_ns: Option<u64>,
    pub(crate) published_ts_ns: Option<u64>,
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerBook {
    pub(crate) instrument: String,
    /// False until the feed has applied a snapshot. The ladder below is then
    /// only what arrived since the viewer connected, not the resting book.
    pub(crate) valid: bool,
    pub(crate) bids: Vec<ViewerLevel>,
    pub(crate) asks: Vec<ViewerLevel>,
    pub(crate) best_bid: Option<ViewerLevel>,
    pub(crate) best_ask: Option<ViewerLevel>,
    pub(crate) mid: Option<f64>,
    pub(crate) spread_bps: Option<f64>,
    pub(crate) last_update_ns: Option<u64>,
    pub(crate) publisher_sequence: Option<u64>,
    /// Trade totals per level, still fading; filled in for each snapshot.
    pub(crate) trades: Vec<ViewerTradeLevel>,
    /// The trades inside the spread, as one total; filled in for each
    /// snapshot.
    pub(crate) spread_trades: Option<ViewerSpreadTrades>,
}

/// The best bid and ask, when the book has both.
fn best_prices(book: &ViewerBook) -> Option<(f64, f64)> {
    let bid = book.bids.iter().map(|level| level.price).reduce(f64::max)?;
    let ask = book.asks.iter().map(|level| level.price).reduce(f64::min)?;
    Some((bid, ask))
}

#[derive(Clone, Serialize)]
pub(crate) struct ViewerLevel {
    pub(crate) price: f64,
    pub(crate) quantity: f64,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ViewerStrategy {
    pub(crate) schema_version: u64,
    pub(crate) message_type: String,
    pub(crate) strategy_id: String,
    pub(crate) prod_strategy_id: u64,
    pub(crate) session_id: String,
    pub(crate) status_subject: String,
    pub(crate) control_subject: String,
    pub(crate) timestamp_ns: u64,
    pub(crate) sequence: u64,
    #[serde(default)]
    pub(crate) received_unix_ms: u128,
    #[serde(default)]
    pub(crate) wallet: Option<serde_json::Value>,
    /// Every venue's wallet; strategies built before multi-venue send only
    /// `wallet`.
    #[serde(default)]
    pub(crate) wallets: Vec<serde_json::Value>,
    pub(crate) mode: String,
    #[serde(default)]
    pub(crate) positions: Vec<ViewerStrategyPosition>,
    pub(crate) pnl: Option<f64>,
    pub(crate) high_water_mark: f64,
    pub(crate) drawdown: Option<f64>,
    pub(crate) drawdown_reduce: f64,
    pub(crate) drawdown_shutdown: f64,
    pub(crate) pnl_mark_valid: bool,
    pub(crate) fair_value: Option<f64>,
    #[serde(default)]
    pub(crate) submit_actions_sent: u64,
    #[serde(default)]
    pub(crate) cancel_actions_sent: u64,
    #[serde(default)]
    pub(crate) fills: u64,
    /// `None` from a strategy that predates reject reporting.
    #[serde(default)]
    pub(crate) rejects: Option<u64>,
    /// `None` from a strategy that predates cancel-reject reporting.
    #[serde(default)]
    pub(crate) cancel_rejects: Option<u64>,
    #[serde(default)]
    pub(crate) fill_volume_quote: f64,
    /// `None` from a strategy that predates gas reporting, so the grid shows
    /// nothing rather than zero.
    #[serde(default)]
    pub(crate) gas_spent_mon: Option<f64>,
    #[serde(default)]
    pub(crate) markouts: Vec<ViewerStrategyMarkout>,
    /// Instrument to the signal its positions and markouts are marked to.
    /// Empty from a bot that predates reporting it.
    #[serde(default)]
    pub(crate) pnl_mark_signals: BTreeMap<String, String>,
    /// A publisher that predates feed validity reports nothing here, and a
    /// strategy it runs is not being held back, so the default is valid.
    #[serde(default = "feeds_valid_default")]
    pub(crate) feeds_valid: bool,
    #[serde(default)]
    pub(crate) feeds: Vec<ViewerStrategyFeed>,
    #[serde(default)]
    pub(crate) actors: Vec<ViewerStrategyActor>,
    #[serde(default)]
    pub(crate) active_orders: Vec<ViewerStrategyOrder>,
    #[serde(default)]
    pub(crate) recently_filled_orders: Vec<ViewerStrategyOrder>,
}

fn feeds_valid_default() -> bool {
    true
}

pub(crate) type ViewerStrategyFeed = monte_core::strategy_telemetry::StrategyFeedSnapshot;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ViewerStrategyMarkout {
    pub(crate) horizon_seconds: u64,
    /// Before fees.
    pub(crate) markout_quote: f64,
    /// The fees of the fills in `markout_quote`. `None` from a bot before
    /// fees were counted, whose markouts can only be shown before fees.
    #[serde(default)]
    pub(crate) fee_quote: Option<f64>,
}

impl ViewerStrategyMarkout {
    /// Net of fees where the bot sends them, else before fees.
    pub(crate) fn net_quote(&self) -> f64 {
        self.markout_quote - self.fee_quote.unwrap_or(0.0)
    }
}

pub(crate) type ViewerStrategyPosition = monte_core::strategy_telemetry::StrategyPositionSnapshot;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ViewerStrategyActor {
    pub(crate) actor_id: String,
    pub(crate) actor_type: String,
    pub(crate) instrument: String,
    pub(crate) valuation: String,
    pub(crate) fair_value: Option<serde_json::Value>,
    pub(crate) fair_value_number: Option<f64>,
    pub(crate) fair_value_is_valid: bool,
}

pub(crate) type ViewerStrategyOrder = monte_core::strategy_telemetry::StrategyOrderSnapshot;

#[derive(Serialize)]
pub(crate) struct StrategyLogUpdate {
    pub(crate) strategy_id: String,
    pub(crate) lines: Vec<ViewerLogLine>,
}

pub(crate) struct AppliedEnvelope {
    pub(crate) feeds: Vec<ViewerFeed>,
    pub(crate) books: Vec<ViewerBook>,
    pub(crate) cleared_books: Vec<String>,
    pub(crate) trades: Vec<LadderTrade>,
}

pub(crate) fn sse_event(event: &str, snapshot: &ViewerSnapshot) -> String {
    sse_json(event, snapshot)
}

fn sse_json(event: &str, value: &impl Serialize) -> String {
    let data = serde_json::to_string(value).expect("viewer event must serialize");
    format!("event: {event}\ndata: {data}\n\n")
}

pub(crate) fn unix_time_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
