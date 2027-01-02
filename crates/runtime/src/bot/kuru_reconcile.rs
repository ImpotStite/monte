//! Periodic in-run reconciliation for KURU2 against an independent second RPC
//! endpoint (`RECONCILE_RPC_URL`).
//!
//! KURU2 order outcomes (including all taker fills) come from
//! `eth_getTransactionReceipt` on `RPC_URL`, and passive fills come from market
//! data. Without an independent check, a lying or faulty `RPC_URL` that strips
//! `TradesPacked` logs—or a dropped passive fill—can leave the strategy
//! believing it is flat while real AccountCore inventory or resting slots
//! drift past every limit.
//!
//! This module runs a background thread that periodically reads, pinned to one
//! block via [`Kuru2ReconcileReader`]:
//! 1. All 62 `getOrderId(accountId, slot)` slots, compared against before/after
//!    snapshots of [`Kuru2Context::slot_snapshot`];
//! 2. AccountCore base balance (free + reserved), compared against
//!    `target_base_quantity + strategy_position` using the same tolerance as
//!    OKX spot reconciliation.
//!
//! A mismatch is re-checked across a confirmation window wider than the
//! observed 16s KURU2 market-data feed lag (`live.rs`), and only a specific
//! mismatch key (balance or a particular slot) that persists across every
//! confirmation read triggers a fatal stop via [`live_wake`].
//!
//! Each read also carries the block height Multicall3 executed at. The checker
//! counts reads that repeat or go below the highest height read so far, and a
//! fatal reason states how many distinct heights the confirmation reads
//! covered plus that run record, so five reads at one height are not mistaken
//! for five reads of an advancing chain. Height alone proves neither recency
//! against the chain tip nor finality. It adds no RPC call and no log write,
//! and does not change which passes are fatal.

use super::super::CliError;
use monte_config::VenueConfig;
use monte_execution::ExecutionError;
use monte_execution::live_wake;
use monte_venues::evm::fees;
use monte_venues::kuru::KuruOrderBookParams;
use monte_venues::kuru::v2::slots::{MAX_SLOTS, SlotState};
use monte_venues::kuru::v2::{
    Kuru2Context, Kuru2ReconcileReader, OccupiedSlot, ReconcileObservation,
};
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Base tolerance for spot base balance reconciliation (scaled with balance
/// magnitude for large-unit spot tokens), matching OKX spot recovery.
const SPOT_BALANCE_TOLERANCE: f64 = 1e-8;

/// Default cadence between reconciliation passes.
const DEFAULT_RECONCILE_INTERVAL: Duration = Duration::from_secs(30);

/// Maximum allowed interval for `KURU2_RECONCILE_INTERVAL_SECS` so a
/// misconfigured value cannot effectively disable reconciliation.
const MAX_RECONCILE_INTERVAL_SECS: u64 = 300;

/// Delay between confirmation re-reads when a pass sees a mismatch. Five
/// attempts spaced 5s apart give a 20s confirmation window, comfortably above
/// the 16s KURU2 market-data feed lag observed in `live.rs`.
const DEFAULT_CONFIRM_DELAY: Duration = Duration::from_secs(5);

/// Number of consecutive reads on which a specific mismatch key must persist
/// to declare a fatal divergence.
const DEFAULT_CONFIRM_ATTEMPTS: usize = 5;

/// Number of consecutive RPC read failures before stopping fatally, so
/// reconciliation cannot be silently disabled by blocking the second endpoint.
const DEFAULT_MAX_CONSECUTIVE_ERRORS: usize = 3;

/// Optional environment variable to override the reconciliation interval.
pub(super) const RECONCILE_INTERVAL_ENV: &str = "KURU2_RECONCILE_INTERVAL_SECS";

trait ChainReconcileSource: Send + 'static {
    fn read_state(&self) -> Result<ReconcileObservation, String>;
}

impl ChainReconcileSource for Kuru2ReconcileReader {
    fn read_state(&self) -> Result<ReconcileObservation, String> {
        Kuru2ReconcileReader::read_state(self).map_err(|error| error.to_string())
    }
}

/// Where a read's block sits against the highest block read so far.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BlockProgress {
    First,
    Advanced,
    /// Same block as the highest read so far.
    Repeated,
    /// Below the highest read so far.
    Regressed {
        highest: u64,
    },
}

/// Block heights seen by this reconciler's reads, kept for the thread's life.
/// It writes nothing itself: [`BlockHeightTracker::describe`] goes into the
/// fatal reason, so height adds no stderr writes to any path.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct BlockHeightTracker {
    highest: Option<u64>,
    /// Reads in a row, up to the latest, that did not advance past `highest`.
    stalled_reads: u64,
    repeated_reads: u64,
    regressed_reads: u64,
}

impl BlockHeightTracker {
    fn observe(&mut self, block: u64) -> BlockProgress {
        let progress = match self.highest {
            None => BlockProgress::First,
            Some(highest) if block > highest => BlockProgress::Advanced,
            Some(highest) if block == highest => BlockProgress::Repeated,
            Some(highest) => BlockProgress::Regressed { highest },
        };
        match progress {
            BlockProgress::First | BlockProgress::Advanced => {
                self.highest = Some(block);
                self.stalled_reads = 0;
            }
            BlockProgress::Repeated => {
                self.repeated_reads += 1;
                self.stalled_reads += 1;
            }
            BlockProgress::Regressed { .. } => {
                self.regressed_reads += 1;
                self.stalled_reads += 1;
            }
        }
        progress
    }

    /// The run's block height record, for a fatal reason.
    fn describe(&self) -> String {
        match self.highest {
            None => "no block height read this run".to_owned(),
            Some(highest) => format!(
                "highest block height {highest}; {} repeated and {} regressed read(s) this \
                 run, {} in a row without progress",
                self.repeated_reads, self.regressed_reads, self.stalled_reads
            ),
        }
    }
}

/// How many distinct blocks a pass's confirmation reads covered, and whether
/// the height went backwards between them.
fn describe_pass_blocks(blocks: &[u64]) -> String {
    let distinct: BTreeSet<u64> = blocks.iter().copied().collect();
    let regressed = blocks.windows(2).any(|pair| pair[1] < pair[0]);
    let summary = match (distinct.first(), distinct.last()) {
        (Some(only), _) if distinct.len() == 1 && blocks.len() > 1 => format!(
            "all {} confirmation reads at block height {only}, not {} distinct heights",
            blocks.len(),
            blocks.len()
        ),
        (Some(low), Some(high)) => format!(
            "{} confirmation read(s) across {} distinct block height(s) {low}..={high}",
            blocks.len(),
            distinct.len()
        ),
        _ => "no confirmation reads".to_owned(),
    };
    if regressed {
        format!("{summary}; block height went backwards between reads")
    } else {
        summary
    }
}

#[derive(Clone, Copy, Debug)]
struct ReconcileTimings {
    interval: Duration,
    confirm_delay: Duration,
    confirm_attempts: usize,
    max_consecutive_errors: usize,
}

impl Default for ReconcileTimings {
    fn default() -> Self {
        Self {
            interval: DEFAULT_RECONCILE_INTERVAL,
            confirm_delay: DEFAULT_CONFIRM_DELAY,
            confirm_attempts: DEFAULT_CONFIRM_ATTEMPTS,
            max_consecutive_errors: DEFAULT_MAX_CONSECUTIVE_ERRORS,
        }
    }
}

fn reconcile_interval_from_env() -> Result<Duration, CliError> {
    reconcile_interval_from_lookup(|name| match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => {
            Err(CliError::Live(format!("{name} is not valid UTF-8")))
        }
    })
}

fn reconcile_interval_from_lookup(
    lookup: impl Fn(&str) -> Result<Option<String>, CliError>,
) -> Result<Duration, CliError> {
    let Some(raw) = lookup(RECONCILE_INTERVAL_ENV)? else {
        return Ok(DEFAULT_RECONCILE_INTERVAL);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_RECONCILE_INTERVAL);
    }
    let secs: u64 = trimmed.parse().map_err(|_| {
        CliError::Live(format!(
            "{RECONCILE_INTERVAL_ENV} must be an integer between 1 and \
             {MAX_RECONCILE_INTERVAL_SECS} seconds"
        ))
    })?;
    if secs == 0 || secs > MAX_RECONCILE_INTERVAL_SECS {
        return Err(CliError::Live(format!(
            "{RECONCILE_INTERVAL_ENV} must be between 1 and {MAX_RECONCILE_INTERVAL_SECS} seconds"
        )));
    }
    Ok(Duration::from_secs(secs))
}

/// Handle to the background KURU2 reconciliation thread.
pub(in crate::bot) struct Kuru2Reconciler {
    position_bits: Arc<AtomicU64>,
    open_venue_order_ids: Arc<Mutex<Option<BTreeSet<u64>>>>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    fatal_rx: mpsc::Receiver<ExecutionError>,
    fatal_error: Option<ExecutionError>,
    _handle: JoinHandle<()>,
}

impl Kuru2Reconciler {
    /// Start periodic in-run reconciliation for a live KURU2 venue using the
    /// independent `RECONCILE_RPC_URL` endpoint. Verifies reachability and
    /// `eth_chainId` synchronously before spawning the background thread.
    pub(in crate::bot) fn start(
        venue_config: &VenueConfig,
        primary_rpc_url: &str,
        expected_chain_id: u64,
        params: &KuruOrderBookParams,
        starting_position: f64,
    ) -> Result<Self, CliError> {
        let reconcile_rpc_url = fees::reconcile_rpc_url_from_env(primary_rpc_url)
            .map_err(|error| CliError::Live(error.to_string()))?;
        let target_base_quantity = venue_config.target_base_quantity().ok_or_else(|| {
            CliError::Live("venue.target_base_quantity is required for KURU2 reconciliation".into())
        })?;
        let context = Arc::clone(&params.kuru2);
        let reader = Kuru2ReconcileReader::new(
            reconcile_rpc_url,
            context.market_address.clone(),
            context.account_id,
            expected_chain_id,
            params.base_asset_decimals,
        )
        .map_err(|error| CliError::Live(error.to_string()))?;
        let timings = ReconcileTimings {
            interval: reconcile_interval_from_env()?,
            ..ReconcileTimings::default()
        };
        Ok(Self::spawn_with_source(
            reader,
            context,
            target_base_quantity,
            starting_position,
            timings,
        ))
    }

    fn spawn_with_source(
        source: impl ChainReconcileSource,
        context: Arc<Kuru2Context>,
        target_base_quantity: f64,
        starting_position: f64,
        timings: ReconcileTimings,
    ) -> Self {
        let position_bits = Arc::new(AtomicU64::new(starting_position.to_bits()));
        let open_venue_order_ids = Arc::new(Mutex::new(None));
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let (fatal_tx, fatal_rx) = live_wake::channel();

        let thread_position = Arc::clone(&position_bits);
        let thread_open_ids = Arc::clone(&open_venue_order_ids);
        let thread_stop = Arc::clone(&stop);
        let handle = thread::Builder::new()
            .name("kuru2-reconcile".to_owned())
            .spawn(move || {
                run_reconcile_loop(
                    source,
                    context,
                    target_base_quantity,
                    thread_position,
                    thread_open_ids,
                    thread_stop,
                    fatal_tx,
                    timings,
                );
            })
            .expect("failed to spawn KURU2 reconciliation thread");

        Self {
            position_bits,
            open_venue_order_ids,
            stop,
            fatal_rx,
            fatal_error: None,
            _handle: handle,
        }
    }

    /// Publish the strategy's current believed position for this instrument.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn update_position(&self, position: f64) {
        self.position_bits
            .store(position.to_bits(), Ordering::Release);
    }

    /// Publish the strategy's current believed position and `OrderManager`-open
    /// venue order IDs for this instrument.
    pub(super) fn update_state(&self, position: f64, open_ids: BTreeSet<u64>) {
        self.position_bits
            .store(position.to_bits(), Ordering::Release);
        *self
            .open_venue_order_ids
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(open_ids);
    }

    /// Check whether reconciliation has detected a fatal divergence,
    /// persistent RPC failure, or unexpected reconciler thread exit.
    pub(super) fn check_health(&mut self) -> Result<(), ExecutionError> {
        if let Some(error) = &self.fatal_error {
            return Err(error.clone());
        }
        match self.fatal_rx.try_recv() {
            Ok(error) => {
                self.fatal_error = Some(error.clone());
                Err(error)
            }
            Err(mpsc::TryRecvError::Empty) => Ok(()),
            Err(mpsc::TryRecvError::Disconnected) => {
                if is_stopped(&self.stop) {
                    Ok(())
                } else {
                    let error =
                        ExecutionError::new("KURU2 reconciliation thread exited unexpectedly");
                    self.fatal_error = Some(error.clone());
                    Err(error)
                }
            }
        }
    }

    /// Signal the background thread to exit (called on shutdown and `Drop`).
    pub(super) fn stop(&self) {
        let (lock, cvar) = &*self.stop;
        let mut stopped = lock.lock().unwrap_or_else(|error| error.into_inner());
        *stopped = true;
        cvar.notify_all();
    }

    #[cfg(test)]
    pub(super) fn for_test_fatal(message: &str) -> Self {
        let (fatal_tx, fatal_rx) = live_wake::channel();
        let _ = fatal_tx.send(ExecutionError::new(message));
        let stop = Arc::new((Mutex::new(true), Condvar::new()));
        let handle = thread::spawn(|| {});
        Self {
            position_bits: Arc::new(AtomicU64::new(0.0f64.to_bits())),
            open_venue_order_ids: Arc::new(Mutex::new(None)),
            stop,
            fatal_rx,
            fatal_error: None,
            _handle: handle,
        }
    }
}

impl Drop for Kuru2Reconciler {
    fn drop(&mut self) {
        self.stop();
    }
}

fn is_stopped(stop: &(Mutex<bool>, Condvar)) -> bool {
    *stop.0.lock().unwrap_or_else(|error| error.into_inner())
}

/// Sleep for `duration`, returning `true` if `stop` was signalled.
fn wait_or_stop(stop: &(Mutex<bool>, Condvar), duration: Duration) -> bool {
    let (lock, cvar) = stop;
    let guard = lock.lock().unwrap_or_else(|error| error.into_inner());
    let (guard, _) = cvar
        .wait_timeout_while(guard, duration, |stopped| !*stopped)
        .unwrap_or_else(|error| error.into_inner());
    *guard
}

#[allow(clippy::too_many_arguments)]
fn run_reconcile_loop(
    source: impl ChainReconcileSource,
    context: Arc<Kuru2Context>,
    target_base_quantity: f64,
    position_bits: Arc<AtomicU64>,
    open_venue_order_ids: Arc<Mutex<Option<BTreeSet<u64>>>>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    fatal_tx: live_wake::WakingSender<ExecutionError>,
    timings: ReconcileTimings,
) {
    let confirm_attempts = timings.confirm_attempts.max(1);
    let max_errors = timings.max_consecutive_errors.max(1);
    let mut consecutive_errors: usize = 0;
    let mut heights = BlockHeightTracker::default();

    // Run the first pass immediately (before sleeping) so a forged startup
    // balance or hidden resting slot cannot enjoy a 30s unchecked window.
    loop {
        if is_stopped(&stop) {
            return;
        }
        match reconcile_pass(
            &source,
            &context,
            target_base_quantity,
            &position_bits,
            &open_venue_order_ids,
            &stop,
            confirm_attempts,
            timings.confirm_delay,
            &mut heights,
        ) {
            Ok(PassOutcome::Matched | PassOutcome::Stopped) => {
                consecutive_errors = 0;
                if is_stopped(&stop) {
                    return;
                }
            }
            Ok(PassOutcome::Diverged(reason)) => {
                if !is_stopped(&stop) {
                    let _ = fatal_tx.send(ExecutionError::new(reason));
                }
                return;
            }
            Err(read_error) => {
                if is_stopped(&stop) {
                    return;
                }
                consecutive_errors += 1;
                monte_venues::events::position_check_failed(
                    "kuru2",
                    format_args!("{consecutive_errors}/{max_errors}: {read_error}"),
                );
                if consecutive_errors >= max_errors {
                    let _ = fatal_tx.send(ExecutionError::new(format!(
                        "KURU2 reconciliation failed {consecutive_errors} consecutive times: \
                         {read_error}"
                    )));
                    return;
                }
            }
        }
        if wait_or_stop(&stop, timings.interval) {
            return;
        }
    }
}

enum PassOutcome {
    Matched,
    Diverged(String),
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum MismatchKey {
    Balance,
    Slot(u8),
}

#[allow(clippy::too_many_arguments)]
fn reconcile_pass(
    source: &impl ChainReconcileSource,
    context: &Kuru2Context,
    target_base_quantity: f64,
    position_bits: &AtomicU64,
    open_venue_order_ids: &Mutex<Option<BTreeSet<u64>>>,
    stop: &(Mutex<bool>, Condvar),
    confirm_attempts: usize,
    confirm_delay: Duration,
    heights: &mut BlockHeightTracker,
) -> Result<PassOutcome, String> {
    let mut persisting: Option<BTreeMap<MismatchKey, String>> = None;
    let mut pass_blocks = Vec::with_capacity(confirm_attempts);
    for attempt in 0..confirm_attempts {
        if is_stopped(stop) {
            return Ok(PassOutcome::Stopped);
        }
        let slots_before = context.slot_snapshot();
        let pos_before = f64::from_bits(position_bits.load(Ordering::Acquire));
        let ReconcileObservation {
            block_number,
            occupied: chain_occupied,
            base_balance: actual_base,
        } = source.read_state()?;
        let slots_after = context.slot_snapshot();
        let pos_after = f64::from_bits(position_bits.load(Ordering::Acquire));
        let open_ids = open_venue_order_ids
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        heights.observe(block_number);
        pass_blocks.push(block_number);

        let expected_before = target_base_quantity + pos_before;
        let expected_after = target_base_quantity + pos_after;
        let current = collect_mismatches(
            actual_base,
            expected_before,
            expected_after,
            &slots_before,
            &slots_after,
            &chain_occupied,
            open_ids.as_ref(),
        );
        let active = match persisting {
            None => current,
            Some(mut prev) => {
                prev.retain(|key, _| current.contains_key(key));
                for (key, desc) in current {
                    if let Some(existing) = prev.get_mut(&key) {
                        *existing = desc;
                    }
                }
                prev
            }
        };
        if active.is_empty() {
            return Ok(PassOutcome::Matched);
        }
        if attempt + 1 < confirm_attempts {
            if let Some(first_reason) = active.values().next() {
                monte_venues::events::position_mismatch(
                    "kuru2",
                    format_args!(
                        "attempt {}/{confirm_attempts}, block {block_number}: {first_reason}",
                        attempt + 1
                    ),
                );
            }
            persisting = Some(active);
            if wait_or_stop(stop, confirm_delay) {
                return Ok(PassOutcome::Stopped);
            }
        } else {
            let reason = active
                .into_values()
                .next()
                .unwrap_or_else(|| "KURU2 reconciliation mismatch".to_owned());
            let blocks = describe_pass_blocks(&pass_blocks);
            let run = heights.describe();
            return Ok(PassOutcome::Diverged(format!("{reason} ({blocks}; {run})")));
        }
    }
    Ok(PassOutcome::Matched)
}

fn collect_mismatches(
    actual_base: f64,
    expected_before: f64,
    expected_after: f64,
    slots_before: &[SlotState; MAX_SLOTS as usize],
    slots_after: &[SlotState; MAX_SLOTS as usize],
    chain_occupied: &[OccupiedSlot],
    open_venue_order_ids: Option<&BTreeSet<u64>>,
) -> BTreeMap<MismatchKey, String> {
    let mut mismatches = BTreeMap::new();
    if let Some(reason) = check_balance_divergence(actual_base, expected_before, expected_after) {
        mismatches.insert(MismatchKey::Balance, reason);
    }
    check_slot_divergences(
        slots_before,
        slots_after,
        chain_occupied,
        open_venue_order_ids,
        &mut mismatches,
    );
    mismatches
}

fn within_balance_tolerance(actual: f64, expected: f64) -> bool {
    if !actual.is_finite() || !expected.is_finite() {
        return false;
    }
    let tol = SPOT_BALANCE_TOLERANCE.max(expected.abs() * 1e-9);
    (actual - expected).abs() <= tol
}

fn check_balance_divergence(
    actual_base: f64,
    expected_before: f64,
    expected_after: f64,
) -> Option<String> {
    if !actual_base.is_finite() || !expected_before.is_finite() || !expected_after.is_finite() {
        return Some(format!(
            "KURU2 base balance is non-finite: on-chain {actual_base}, expected \
             {expected_before}..{expected_after}"
        ));
    }
    if within_balance_tolerance(actual_base, expected_before)
        || within_balance_tolerance(actual_base, expected_after)
    {
        return None;
    }
    let tol = SPOT_BALANCE_TOLERANCE.max(expected_after.abs() * 1e-9);
    let diff = (actual_base - expected_after).abs();
    Some(format!(
        "KURU2 AccountCore base balance mismatch: on-chain {actual_base}, expected \
         {expected_after} (diff {diff:.9}, tolerance {tol:.9})"
    ))
}

fn check_slot_divergences(
    before: &[SlotState; MAX_SLOTS as usize],
    after: &[SlotState; MAX_SLOTS as usize],
    chain_occupied: &[OccupiedSlot],
    open_venue_order_ids: Option<&BTreeSet<u64>>,
    out: &mut BTreeMap<MismatchKey, String>,
) {
    let mut chain = [None; MAX_SLOTS as usize];
    for entry in chain_occupied {
        let Some(slot) = chain.get_mut(usize::from(entry.slot)) else {
            out.insert(
                MismatchKey::Slot(entry.slot),
                format!(
                    "KURU2 on-chain occupied slot {} is out of range (max {})",
                    entry.slot, MAX_SLOTS
                ),
            );
            continue;
        };
        *slot = Some(entry.order_id);
    }
    for (slot_idx, ((slot_before, slot_after), chain_order_id)) in before
        .iter()
        .zip(after.iter())
        .zip(chain.iter())
        .enumerate()
    {
        // Skip slots that were in flight at either end of the scan or changed
        // locally while the pinned chain read was running.
        if slot_before.in_flight > 0
            || slot_after.in_flight > 0
            || slot_before.order_id != slot_after.order_id
        {
            continue;
        }
        if slot_after.order_id != *chain_order_id {
            out.insert(
                MismatchKey::Slot(slot_idx as u8),
                format!(
                    "KURU2 slot {slot_idx} mismatch: local {:?}, on-chain {:?}",
                    slot_after.order_id, chain_order_id
                ),
            );
        } else if let (Some(oid), Some(open_ids)) = (*chain_order_id, open_venue_order_ids)
            && !open_ids.contains(&oid)
        {
            out.insert(
                MismatchKey::Slot(slot_idx as u8),
                format!(
                    "KURU2 slot {slot_idx} holds order {oid} on chain after OrderManager closed it"
                ),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_venues::evm::abi::{push_word_u128, uint_word};
    use monte_venues::kuru::v2::Kuru2Gas;
    use monte_venues::kuru::v2::decode_reconcile_observation;
    use monte_venues::kuru::v2::slots::SlotBook;
    use std::collections::VecDeque;

    fn test_context(occupants: &[(u8, u64)]) -> Arc<Kuru2Context> {
        Arc::new(Kuru2Context::new(
            7,
            "0x2222222222222222222222222222222222222222",
            1,
            0,
            Kuru2Gas::default(),
            SlotBook::with_occupants(occupants),
        ))
    }

    /// Scripted reads, each at the next block, so these tests see advancing
    /// height.
    struct ScriptedSource {
        reads: Mutex<VecDeque<Result<(Vec<OccupiedSlot>, f64), String>>>,
        fallback: Result<(Vec<OccupiedSlot>, f64), String>,
        next_block: AtomicU64,
    }

    impl ScriptedSource {
        fn new(
            reads: Vec<Result<(Vec<OccupiedSlot>, f64), String>>,
            fallback: Result<(Vec<OccupiedSlot>, f64), String>,
        ) -> Self {
            Self {
                reads: Mutex::new(reads.into()),
                fallback,
                next_block: AtomicU64::new(1),
            }
        }
    }

    impl ChainReconcileSource for ScriptedSource {
        fn read_state(&self) -> Result<ReconcileObservation, String> {
            let mut reads = self.reads.lock().unwrap();
            let (occupied, base_balance) =
                reads.pop_front().unwrap_or_else(|| self.fallback.clone())?;
            Ok(ReconcileObservation {
                block_number: self.next_block.fetch_add(1, Ordering::Relaxed),
                occupied,
                base_balance,
            })
        }
    }

    /// Raw Multicall3 `aggregate` returns, decoded by the production decoder
    /// exactly as [`Kuru2ReconcileReader`] decodes the RPC reply.
    struct MulticallReplies(Mutex<VecDeque<Vec<u8>>>);

    impl ChainReconcileSource for MulticallReplies {
        fn read_state(&self) -> Result<ReconcileObservation, String> {
            let raw = self.0.lock().unwrap().pop_front().expect("scripted reply");
            decode_reconcile_observation(&raw, 6).map_err(|error| error.to_string())
        }
    }

    /// ABI-encode `(uint256 blockNumber, bytes[] returnData)` for the reader's
    /// 62 `getOrderId` calls plus free and reserved base balance (6 decimals).
    fn multicall_reply(block: u64, occupied: &[(u8, u64)], free_base_units: u128) -> Vec<u8> {
        let mut words = vec![0u128; usize::from(MAX_SLOTS)];
        for &(slot, order_id) in occupied {
            words[usize::from(slot)] = u128::from(order_id);
        }
        words.extend([free_base_units, 0]);
        let mut out = uint_word(u128::from(block)).to_vec();
        push_word_u128(&mut out, 64);
        push_word_u128(&mut out, words.len() as u128);
        for idx in 0..words.len() {
            // Each element is a 32-byte length word plus one data word.
            push_word_u128(&mut out, (words.len() * 32 + idx * 64) as u128);
        }
        for word in words {
            push_word_u128(&mut out, 32);
            out.extend_from_slice(&uint_word(word));
        }
        out
    }

    fn run_pass(
        replies: Vec<Vec<u8>>,
        heights: &mut BlockHeightTracker,
    ) -> Result<PassOutcome, String> {
        let source = MulticallReplies(Mutex::new(replies.into()));
        let context = test_context(&[]);
        let stop = (Mutex::new(false), Condvar::new());
        reconcile_pass(
            &source,
            &context,
            10.0,
            &AtomicU64::new(0.0f64.to_bits()),
            &Mutex::new(None),
            &stop,
            3,
            Duration::ZERO,
            heights,
        )
    }

    fn diverged_reason(outcome: Result<PassOutcome, String>) -> String {
        match outcome {
            Ok(PassOutcome::Diverged(reason)) => reason,
            Ok(PassOutcome::Matched) => panic!("expected divergence, got match"),
            Ok(PassOutcome::Stopped) => panic!("expected divergence, got stop"),
            Err(error) => panic!("expected divergence, got read error {error}"),
        }
    }

    struct PanickingSource;

    impl ChainReconcileSource for PanickingSource {
        fn read_state(&self) -> Result<ReconcileObservation, String> {
            panic!("simulated reconciler panic");
        }
    }

    fn fast_timings() -> ReconcileTimings {
        ReconcileTimings {
            interval: Duration::from_millis(5),
            confirm_delay: Duration::from_millis(5),
            confirm_attempts: 3,
            max_consecutive_errors: 3,
        }
    }

    fn wait_for_fatal(reconciler: &mut Kuru2Reconciler) -> ExecutionError {
        for _ in 0..200 {
            if let Err(error) = reconciler.check_health() {
                return error;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!("reconciler did not report a fatal error within timeout");
    }

    #[test]
    fn reconcile_interval_from_lookup_validates_bounds() {
        let lookup = |val: Option<&'static str>| move |_: &str| Ok(val.map(str::to_owned));
        assert_eq!(
            reconcile_interval_from_lookup(lookup(None)).unwrap(),
            DEFAULT_RECONCILE_INTERVAL
        );
        assert_eq!(
            reconcile_interval_from_lookup(lookup(Some("   "))).unwrap(),
            DEFAULT_RECONCILE_INTERVAL
        );
        assert_eq!(
            reconcile_interval_from_lookup(lookup(Some("15"))).unwrap(),
            Duration::from_secs(15)
        );
        assert_eq!(
            reconcile_interval_from_lookup(lookup(Some("300"))).unwrap(),
            Duration::from_secs(300)
        );
        for bad in ["0", "301", "86400", "-5", "abc"] {
            assert!(
                reconcile_interval_from_lookup(lookup(Some(bad))).is_err(),
                "expected error for {bad}"
            );
        }
    }

    #[test]
    fn balance_check_respects_tolerance_before_after_and_non_finite() {
        // Within tolerance (1e-8 base, or 1e-9 * |expected|).
        assert!(check_balance_divergence(10.0, 10.0, 10.0).is_none());
        assert!(check_balance_divergence(10.0 + 5e-9, 10.0, 10.0).is_none());
        assert!(check_balance_divergence(1e6 + 5e-4, 1e6, 1e6).is_none());
        // Matches before-snapshot when position updated mid-scan.
        assert!(check_balance_divergence(10.0, 10.0, 11.0).is_none());
        // Matches after-snapshot when fill arrived mid-scan.
        assert!(check_balance_divergence(11.0, 10.0, 11.0).is_none());
        // Beyond tolerance for both.
        let err = check_balance_divergence(10.5, 10.0, 10.0).unwrap();
        assert!(err.contains("AccountCore base balance mismatch"), "{err}");
        // Non-finite actual or expected.
        assert!(check_balance_divergence(f64::NAN, 10.0, 10.0).is_some());
        assert!(check_balance_divergence(10.0, f64::INFINITY, 10.0).is_some());
    }

    #[test]
    fn slot_check_skips_in_flight_or_changed_and_catches_settled_mismatches() {
        let mut book_before = SlotBook::with_occupants(&[(2, 100), (3, 200)]);
        let in_flight_slot = book_before.reserve_for_place().unwrap();
        assert_eq!(in_flight_slot, 0);
        let snap_before = book_before.snapshot();

        // Slot 3 changed locally mid-scan (order 200 gone).
        let mut book_after = book_before.clone();
        book_after.gone(200);
        let snap_after = book_after.snapshot();

        // Slot 0 is in-flight and slot 3 changed mid-scan -> both skipped.
        let chain_ok = vec![
            OccupiedSlot {
                slot: 0,
                order_id: 999,
            },
            OccupiedSlot {
                slot: 2,
                order_id: 100,
            },
            OccupiedSlot {
                slot: 3,
                order_id: 200,
            },
        ];
        let mut out = BTreeMap::new();
        check_slot_divergences(&snap_before, &snap_after, &chain_ok, None, &mut out);
        assert!(out.is_empty(), "unexpected mismatches: {out:?}");

        // Settled slot 2 holds order 100 on chain and in SlotBook, but OrderManager closed it.
        let mut out = BTreeMap::new();
        let closed = BTreeSet::new();
        check_slot_divergences(
            &snap_before,
            &snap_after,
            &chain_ok,
            Some(&closed),
            &mut out,
        );
        assert!(out.contains_key(&MismatchKey::Slot(2)));

        // Settled slot 2 has wrong order_id on-chain (100 vs 101).
        let mut out = BTreeMap::new();
        check_slot_divergences(
            &snap_before,
            &snap_after,
            &[OccupiedSlot {
                slot: 2,
                order_id: 101,
            }],
            None,
            &mut out,
        );
        assert!(out.contains_key(&MismatchKey::Slot(2)));

        // Out-of-range slot index from chain is flagged.
        let mut out = BTreeMap::new();
        check_slot_divergences(
            &snap_before,
            &snap_after,
            &[
                OccupiedSlot {
                    slot: 2,
                    order_id: 100,
                },
                OccupiedSlot {
                    slot: MAX_SLOTS,
                    order_id: 555,
                },
            ],
            None,
            &mut out,
        );
        assert!(out.contains_key(&MismatchKey::Slot(MAX_SLOTS)));
    }

    #[test]
    fn reconciler_triggers_fatal_on_persistent_balance_divergence() {
        let context = test_context(&[]);
        let source = ScriptedSource::new(vec![], Ok((vec![], 12.5)));
        let mut reconciler =
            Kuru2Reconciler::spawn_with_source(source, context, 10.0, 0.0, fast_timings());

        let error = wait_for_fatal(&mut reconciler);
        assert!(
            error
                .message()
                .contains("AccountCore base balance mismatch"),
            "{}",
            error.message()
        );
        assert!(reconciler.check_health().is_err());
    }

    #[test]
    fn reconciler_tracks_updated_strategy_position() {
        let context = test_context(&[]);
        let source = ScriptedSource::new(vec![], Ok((vec![], 12.5)));
        let mut reconciler = Kuru2Reconciler::spawn_with_source(
            source,
            context,
            10.0,
            2.5, // target 10.0 + pos 2.5 == 12.5
            fast_timings(),
        );
        thread::sleep(Duration::from_millis(30));
        assert!(reconciler.check_health().is_ok());

        // Strategy position changes to 0.0 while chain stays at 12.5 -> fatal.
        reconciler.update_position(0.0);
        let error = wait_for_fatal(&mut reconciler);
        assert!(
            error
                .message()
                .contains("AccountCore base balance mismatch"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn reconciler_triggers_fatal_on_persistent_slot_divergence() {
        let context = test_context(&[]);
        let source = ScriptedSource::new(
            vec![],
            Ok((
                vec![OccupiedSlot {
                    slot: 4,
                    order_id: 777,
                }],
                10.0,
            )),
        );
        let mut reconciler =
            Kuru2Reconciler::spawn_with_source(source, context, 10.0, 0.0, fast_timings());

        let error = wait_for_fatal(&mut reconciler);
        assert!(
            error.message().contains("slot 4 mismatch"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn reconciler_does_not_compound_unrelated_transient_mismatches() {
        // Attempt 1 diverges on slot 1, attempt 2 diverges on slot 2 (slot 1
        // resolved), then matches -> no single key persisted, so healthy.
        let context = test_context(&[]);
        let source = ScriptedSource::new(
            vec![
                Ok((
                    vec![OccupiedSlot {
                        slot: 1,
                        order_id: 10,
                    }],
                    10.0,
                )),
                Ok((
                    vec![OccupiedSlot {
                        slot: 2,
                        order_id: 20,
                    }],
                    10.0,
                )),
            ],
            Ok((vec![], 10.0)),
        );
        let mut reconciler =
            Kuru2Reconciler::spawn_with_source(source, context, 10.0, 0.0, fast_timings());

        thread::sleep(Duration::from_millis(60));
        assert!(reconciler.check_health().is_ok());
        reconciler.stop();
    }

    #[test]
    fn reconciler_recovers_from_transient_rpc_errors_and_fails_on_persistent_errors() {
        // Two transient errors followed by Ok reset consecutive_errors to 0.
        let context = test_context(&[]);
        let source = ScriptedSource::new(
            vec![Err("timeout 1".into()), Err("timeout 2".into())],
            Ok((vec![], 10.0)),
        );
        let mut reconciler =
            Kuru2Reconciler::spawn_with_source(source, context, 10.0, 0.0, fast_timings());
        thread::sleep(Duration::from_millis(60));
        assert!(reconciler.check_health().is_ok());
        reconciler.stop();

        // Three consecutive errors trigger fatal.
        let context = test_context(&[]);
        let source = ScriptedSource::new(vec![], Err("connection refused".into()));
        let mut reconciler =
            Kuru2Reconciler::spawn_with_source(source, context, 10.0, 0.0, fast_timings());
        let error = wait_for_fatal(&mut reconciler);
        assert!(
            error.message().contains("failed 3 consecutive times"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn reconciler_check_health_fails_if_background_thread_panics() {
        let context = test_context(&[]);
        let mut reconciler =
            Kuru2Reconciler::spawn_with_source(PanickingSource, context, 10.0, 0.0, fast_timings());
        let error = wait_for_fatal(&mut reconciler);
        assert!(
            error.message().contains("exited unexpectedly"),
            "{}",
            error.message()
        );
    }

    #[test]
    fn mismatch_on_advancing_blocks_reports_distinct_blocks() {
        let mut heights = BlockHeightTracker::default();
        // 12.5 on chain against an expected 10.0, at blocks 101, 102, 103.
        let replies = (101..=103)
            .map(|block| multicall_reply(block, &[], 12_500_000))
            .collect();
        let reason = diverged_reason(run_pass(replies, &mut heights));
        assert!(
            reason.contains("AccountCore base balance mismatch"),
            "{reason}"
        );
        assert!(
            reason.contains("3 confirmation read(s) across 3 distinct block height(s) 101..=103"),
            "{reason}"
        );
        assert_eq!(heights.highest, Some(103));
        assert_eq!((heights.repeated_reads, heights.regressed_reads), (0, 0));
        assert_eq!(heights.stalled_reads, 0);
    }

    #[test]
    fn mismatch_on_repeated_reads_reports_one_distinct_height() {
        let mut heights = BlockHeightTracker::default();
        let replies = (0..3)
            .map(|_| multicall_reply(500, &[(4, 777)], 10_000_000))
            .collect();
        // Policy is unchanged: the persistent mismatch is still fatal, but
        // the reason says the three reads shared one height.
        let reason = diverged_reason(run_pass(replies, &mut heights));
        assert!(reason.contains("slot 4 mismatch"), "{reason}");
        assert!(
            reason.contains("all 3 confirmation reads at block height 500, not 3 distinct heights"),
            "{reason}"
        );
        assert!(!reason.contains("distinct block height(s)"), "{reason}");
        assert_eq!(heights.highest, Some(500));
        assert_eq!(heights.repeated_reads, 2);
        assert_eq!(heights.stalled_reads, 2);
    }

    #[test]
    fn regressing_block_is_counted_and_never_lowers_the_highest_block() {
        let mut heights = BlockHeightTracker::default();
        let replies = [900, 899, 898]
            .into_iter()
            .map(|block| multicall_reply(block, &[], 12_500_000))
            .collect();
        let reason = diverged_reason(run_pass(replies, &mut heights));
        assert!(
            reason.contains(
                "3 confirmation read(s) across 3 distinct block height(s) 898..=900; block \
                 height went backwards between reads"
            ),
            "{reason}"
        );
        assert_eq!(heights.highest, Some(900));
        assert_eq!(heights.regressed_reads, 2);
        assert_eq!(heights.stalled_reads, 2);
        assert_eq!(
            heights.observe(897),
            BlockProgress::Regressed { highest: 900 }
        );
        assert!(
            reason.contains("highest block height 900; 0 repeated and 2 regressed read(s)"),
            "{reason}"
        );
    }

    #[test]
    fn matching_read_after_stalled_blocks_recovers_and_resets_the_stall() {
        let mut heights = BlockHeightTracker::default();
        assert_eq!(heights.observe(40), BlockProgress::First);
        assert_eq!(heights.observe(40), BlockProgress::Repeated);
        assert_eq!(
            heights.observe(39),
            BlockProgress::Regressed { highest: 40 }
        );
        assert_eq!(heights.stalled_reads, 2);

        // A matching read at a new block passes on the first read and clears
        // the stall; the lifetime repeat and regression counts stay.
        let outcome = run_pass(vec![multicall_reply(41, &[], 10_000_000)], &mut heights);
        assert!(matches!(outcome, Ok(PassOutcome::Matched)));
        assert_eq!(heights.highest, Some(41));
        assert_eq!(heights.stalled_reads, 0);
        assert_eq!((heights.repeated_reads, heights.regressed_reads), (1, 1));
        assert_eq!(heights.observe(42), BlockProgress::Advanced);
    }

    #[test]
    fn run_record_counts_repeats_and_regressions_and_resets_the_stall() {
        let mut heights = BlockHeightTracker::default();
        assert_eq!(heights.describe(), "no block height read this run");
        for block in [900, 899, 900, 900, 899, 898] {
            heights.observe(block);
        }
        assert_eq!(
            heights.describe(),
            "highest block height 900; 2 repeated and 3 regressed read(s) this run, 5 in a \
             row without progress"
        );
        assert_eq!(heights.observe(901), BlockProgress::Advanced);
        assert_eq!(heights.stalled_reads, 0);
        assert_eq!((heights.repeated_reads, heights.regressed_reads), (2, 3));
    }

    #[test]
    fn pass_block_summary_covers_single_read_and_mixed_blocks() {
        assert_eq!(
            describe_pass_blocks(&[7]),
            "1 confirmation read(s) across 1 distinct block height(s) 7..=7"
        );
        assert_eq!(
            describe_pass_blocks(&[7, 7, 8]),
            "3 confirmation read(s) across 2 distinct block height(s) 7..=8"
        );
        assert_eq!(
            describe_pass_blocks(&[8, 7, 8]),
            "3 confirmation read(s) across 2 distinct block height(s) 7..=8; block height \
             went backwards between reads"
        );
        assert_eq!(describe_pass_blocks(&[]), "no confirmation reads");
    }
}
