//! On-demand KURU2 slot removal confirmation through the strategy's own RPC.
//!
//! KURU2 passive fills and removals arrive over NATS market data rather than
//! our own transaction receipts. Before freeing a slot or suppressing a cancel
//! based on market data, the strategy confirms via its own RPC (`getOrderId`)
//! that the slot no longer holds that order. Periodic position and full-slot
//! reconciliation against an independent second RPC runs in `kuru_reconcile.rs`.

use super::*;
use crate::evm::abi::{encode_call, uint_word};
use crate::kuru2::views;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Default HTTP timeout for on-demand `getOrderId` RPC checks.
pub const DEFAULT_CONFIRM_RPC_TIMEOUT: Duration = Duration::from_secs(5);
/// Initial delay before retrying a confirmation (doubles each retry:
/// 250ms, 500ms, 1s, 2s, 4s -> ~7.75s total window).
pub const DEFAULT_CONFIRM_RETRY_DELAY: Duration = Duration::from_millis(250);
/// Maximum attempts for an on-demand slot confirmation before cooling down.
pub const DEFAULT_MAX_CONFIRM_ATTEMPTS: u32 = 6;
/// Cooldown after exhausted confirmation attempts before the same order ID may
/// trigger another burst of RPC checks.
pub const DEFAULT_CONFIRM_COOLDOWN: Duration = Duration::from_secs(5);
/// Bounded capacity for pending `ConfirmOrderGone` commands.
const CONFIRM_CHANNEL_CAPACITY: usize = 256;

/// Read-only KURU2 slot reader used to confirm market-data removals on chain.
pub trait Kuru2SlotReader: Send + 'static {
    /// On-chain order ID resting in `slot` (`0` when empty).
    fn read_slot_order_id(&self, slot: u8) -> Result<u64, KuruClientError>;
}

/// Live RPC implementation backed by a dedicated timed [`JsonRpc`] pointed at
/// the strategy's own RPC URL.
pub struct RpcKuru2SlotReader {
    rpc: JsonRpc,
    market_address: String,
    account_id: u64,
}

impl RpcKuru2SlotReader {
    pub fn from_client(
        client: &KuruRpcTransactionClient,
        params: &KuruOrderBookParams,
    ) -> Result<Self, KuruClientError> {
        let rpc = JsonRpc::new(client.rpc.url(), Some(DEFAULT_CONFIRM_RPC_TIMEOUT))?;
        Ok(Self {
            rpc,
            market_address: params.kuru2.market_address.clone(),
            account_id: params.kuru2.account_id,
        })
    }
}

impl Kuru2SlotReader for RpcKuru2SlotReader {
    fn read_slot_order_id(&self, slot: u8) -> Result<u64, KuruClientError> {
        let data = self.rpc.eth_call(
            &self.market_address,
            &encode_call(
                views::GET_ORDER_ID,
                &[
                    uint_word(u128::from(self.account_id)),
                    uint_word(u128::from(slot)),
                ],
            ),
        )?;
        data.get(..32)
            .and_then(word_to_u128)
            .and_then(|id| u64::try_from(id).ok())
            .ok_or_else(|| KuruClientError::new("KURU2 getOrderId is missing or too large"))
    }
}

#[derive(Clone, Debug)]
pub struct Kuru2SlotConfirmerConfig {
    pub retry_delay: Duration,
    pub max_attempts: u32,
    pub cooldown: Duration,
}

impl Default for Kuru2SlotConfirmerConfig {
    fn default() -> Self {
        Self {
            retry_delay: DEFAULT_CONFIRM_RETRY_DELAY,
            max_attempts: DEFAULT_MAX_CONFIRM_ATTEMPTS,
            cooldown: DEFAULT_CONFIRM_COOLDOWN,
        }
    }
}

struct PendingConfirm {
    attempts: u32,
    next_check: Instant,
}

/// Handle to the background KURU2 slot confirmation worker.
pub struct Kuru2SlotConfirmer {
    cmd_tx: Option<mpsc::SyncSender<u64>>,
    confirmed_gone_rx: mpsc::Receiver<VenueOrderId>,
    shutdown: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl Kuru2SlotConfirmer {
    pub fn spawn<R: Kuru2SlotReader>(
        reader: R,
        context: Arc<Kuru2Context>,
        config: Kuru2SlotConfirmerConfig,
    ) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::sync_channel(CONFIRM_CHANNEL_CAPACITY);
        let (confirmed_gone_tx, confirmed_gone_rx) = monte_execution::live_wake::channel();
        let shutdown = Arc::new(AtomicBool::new(false));
        let worker_shutdown = Arc::clone(&shutdown);
        let worker = std::thread::Builder::new()
            .name("kuru2-slot-confirm".into())
            .spawn(move || {
                run_confirm_worker(
                    reader,
                    context,
                    config,
                    worker_shutdown,
                    cmd_rx,
                    confirmed_gone_tx,
                );
            })
            .expect("spawn kuru2-slot-confirm thread");
        Self {
            cmd_tx: Some(cmd_tx),
            confirmed_gone_rx,
            shutdown,
            worker: Some(worker),
        }
    }

    /// Ask the background worker to confirm via RPC that `venue_order_id` is
    /// no longer resting in its slot on chain. Drops silently if the bounded
    /// queue is full; periodic reconciliation remains the backstop.
    pub fn request_slot_confirm(&self, venue_order_id: &VenueOrderId) {
        let Ok(order_id) = venue_order_id.as_str().parse::<u64>() else {
            return;
        };
        if let Some(tx) = &self.cmd_tx {
            let _ = tx.try_send(order_id);
        }
    }

    /// Drain order IDs whose removal has been confirmed on chain via RPC.
    pub fn drain_confirmed_gone(&mut self) -> Vec<VenueOrderId> {
        let mut confirmed = Vec::new();
        while let Ok(id) = self.confirmed_gone_rx.try_recv() {
            confirmed.push(id);
        }
        confirmed
    }
}

impl Drop for Kuru2SlotConfirmer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.cmd_tx.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn run_confirm_worker<R: Kuru2SlotReader>(
    reader: R,
    context: Arc<Kuru2Context>,
    config: Kuru2SlotConfirmerConfig,
    shutdown: Arc<AtomicBool>,
    cmd_rx: mpsc::Receiver<u64>,
    confirmed_gone_tx: WakingSender<VenueOrderId>,
) {
    let mut pending_confirms: BTreeMap<u64, PendingConfirm> = BTreeMap::new();
    let mut cooldowns: BTreeMap<u64, Instant> = BTreeMap::new();

    loop {
        if shutdown.load(Ordering::Acquire) {
            return;
        }
        let now = Instant::now();
        let wait = pending_confirms
            .values()
            .map(|pending| pending.next_check.saturating_duration_since(now))
            .min()
            .unwrap_or(Duration::from_millis(250))
            .min(Duration::from_millis(250));

        match cmd_rx.recv_timeout(wait) {
            Ok(order_id) => {
                enqueue_confirm(
                    order_id,
                    &mut pending_confirms,
                    &mut cooldowns,
                    Instant::now(),
                );
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
        for _ in 0..CONFIRM_CHANNEL_CAPACITY {
            match cmd_rx.try_recv() {
                Ok(order_id) => enqueue_confirm(
                    order_id,
                    &mut pending_confirms,
                    &mut cooldowns,
                    Instant::now(),
                ),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => return,
            }
        }
        process_pending_confirms(
            &reader,
            &context,
            &config,
            &shutdown,
            &mut pending_confirms,
            &mut cooldowns,
            &confirmed_gone_tx,
            Instant::now(),
        );
    }
}

fn enqueue_confirm(
    order_id: u64,
    pending_confirms: &mut BTreeMap<u64, PendingConfirm>,
    cooldowns: &mut BTreeMap<u64, Instant>,
    now: Instant,
) {
    if cooldowns.get(&order_id).is_some_and(|&until| now < until) {
        return;
    }
    cooldowns.remove(&order_id);
    pending_confirms.entry(order_id).or_insert(PendingConfirm {
        attempts: 0,
        next_check: now,
    });
}

#[allow(clippy::too_many_arguments)]
fn process_pending_confirms<R: Kuru2SlotReader>(
    reader: &R,
    context: &Kuru2Context,
    config: &Kuru2SlotConfirmerConfig,
    shutdown: &AtomicBool,
    pending_confirms: &mut BTreeMap<u64, PendingConfirm>,
    cooldowns: &mut BTreeMap<u64, Instant>,
    confirmed_gone_tx: &WakingSender<VenueOrderId>,
    now: Instant,
) {
    cooldowns.retain(|_, &mut until| now < until);
    let due: Vec<u64> = pending_confirms
        .iter()
        .filter_map(|(order_id, pending)| (pending.next_check <= now).then_some(*order_id))
        .collect();

    for order_id in due {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        let Some(slot) = context.slot_of(order_id) else {
            // Already cleared locally (for example by a receipt); confirm it.
            pending_confirms.remove(&order_id);
            let _ = confirmed_gone_tx.send(VenueOrderId::from(order_id.to_string()));
            continue;
        };
        let failure = match reader.read_slot_order_id(slot) {
            Ok(chain_order_id) if chain_order_id != order_id => {
                pending_confirms.remove(&order_id);
                let _ = confirmed_gone_tx.send(VenueOrderId::from(order_id.to_string()));
                continue;
            }
            Ok(_) => None,
            Err(error) => Some(error),
        };
        let exhausted = if let Some(pending) = pending_confirms.get_mut(&order_id) {
            pending.attempts += 1;
            if pending.attempts >= config.max_attempts {
                match failure {
                    None => crate::events::order_state_unknown(
                        "kuru2",
                        format_args!(
                            "market data reported order {order_id} (slot {slot}) gone, but chain still shows it resting after {} RPC checks; keeping slot reserved",
                            pending.attempts
                        ),
                    ),
                    Some(error) => crate::events::order_state_unknown(
                        "kuru2",
                        format_args!(
                            "failed to confirm order {order_id} (slot {slot}) gone via RPC after {} attempts ({error}); keeping slot reserved",
                            pending.attempts
                        ),
                    ),
                }
                true
            } else {
                let shift = (pending.attempts - 1).min(4);
                let backoff = config.retry_delay.saturating_mul(1u32 << shift);
                pending.next_check = now + backoff;
                false
            }
        } else {
            false
        };
        if exhausted {
            pending_confirms.remove(&order_id);
            if !config.cooldown.is_zero() {
                cooldowns.insert(order_id, now + config.cooldown);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::slots::MAX_SLOTS;
    use super::*;
    use std::sync::Mutex;

    struct FakeSlotReader {
        slots: Arc<Mutex<[u64; MAX_SLOTS as usize]>>,
        fail_reads: Arc<AtomicBool>,
    }

    impl Kuru2SlotReader for FakeSlotReader {
        fn read_slot_order_id(&self, slot: u8) -> Result<u64, KuruClientError> {
            if self.fail_reads.load(Ordering::Relaxed) {
                return Err(KuruClientError::new("simulated rpc error"));
            }
            Ok(self.slots.lock().unwrap()[usize::from(slot)])
        }
    }

    #[test]
    fn process_pending_confirms_checks_chain_retries_and_applies_cooldown() {
        let slots = Arc::new(Mutex::new([0u64; MAX_SLOTS as usize]));
        let fail_reads = Arc::new(AtomicBool::new(false));
        slots.lock().unwrap()[0] = 41;
        let reader = FakeSlotReader {
            slots: Arc::clone(&slots),
            fail_reads: Arc::clone(&fail_reads),
        };
        let ctx = Arc::new(Kuru2Context::new(
            54,
            "0xmarket",
            1,
            1,
            Kuru2Gas::default(),
            SlotBook::with_occupants(&[(0, 41)]),
        ));
        let config = Kuru2SlotConfirmerConfig {
            retry_delay: Duration::from_millis(5),
            max_attempts: 2,
            cooldown: Duration::from_secs(5),
        };
        let (tx, rx) = monte_execution::live_wake::channel();
        let shutdown = AtomicBool::new(false);
        let mut pending = BTreeMap::new();
        let mut cooldowns = BTreeMap::new();
        let t0 = Instant::now();

        enqueue_confirm(41, &mut pending, &mut cooldowns, t0);
        process_pending_confirms(
            &reader,
            &ctx,
            &config,
            &shutdown,
            &mut pending,
            &mut cooldowns,
            &tx,
            t0,
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(pending[&41].attempts, 1);

        let t1 = t0 + Duration::from_millis(10);
        process_pending_confirms(
            &reader,
            &ctx,
            &config,
            &shutdown,
            &mut pending,
            &mut cooldowns,
            &tx,
            t1,
        );
        assert!(rx.try_recv().is_err());
        assert!(pending.is_empty());
        assert!(cooldowns.contains_key(&41));

        // Cooldown suppresses immediate re-enqueue.
        enqueue_confirm(41, &mut pending, &mut cooldowns, t1);
        assert!(pending.is_empty());

        // RPC errors do not free the slot.
        fail_reads.store(true, Ordering::Relaxed);
        let t2 = t1 + config.cooldown + Duration::from_millis(1);
        enqueue_confirm(41, &mut pending, &mut cooldowns, t2);
        process_pending_confirms(
            &reader,
            &ctx,
            &config,
            &shutdown,
            &mut pending,
            &mut cooldowns,
            &tx,
            t2,
        );
        assert!(rx.try_recv().is_err());

        // Once RPC succeeds and chain cleared slot 0, confirmation fires immediately.
        fail_reads.store(false, Ordering::Relaxed);
        slots.lock().unwrap()[0] = 0;
        let t3 = t2 + Duration::from_millis(10);
        process_pending_confirms(
            &reader,
            &ctx,
            &config,
            &shutdown,
            &mut pending,
            &mut cooldowns,
            &tx,
            t3,
        );
        assert_eq!(rx.try_recv().unwrap(), VenueOrderId::from("41"));

        // Order already absent from SlotBook confirms immediately.
        enqueue_confirm(999, &mut pending, &mut cooldowns, t3);
        process_pending_confirms(
            &reader,
            &ctx,
            &config,
            &shutdown,
            &mut pending,
            &mut cooldowns,
            &tx,
            t3,
        );
        assert_eq!(rx.try_recv().unwrap(), VenueOrderId::from("999"));
    }
}
