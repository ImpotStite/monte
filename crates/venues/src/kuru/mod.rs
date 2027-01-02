use crate::evm::EvmError;
use crate::evm::abi::{function_selector, push_word_u128, word_to_u128};
use crate::evm::fees::{self, FeeCaps, GasFees};
use crate::evm::gas_spent::GasSpent;
use crate::evm::hex::{decode_hex_data, parse_evm_address, parse_hex_u64};
use crate::evm::nonce::{NonceSequence, next_nonce_none_pending};
use crate::evm::rpc::{JsonRpc, RpcCallError};
pub(crate) use crate::evm::signer::{Eip1559Transaction, EvmLocalSigner};
use crate::evm::sync_send::{SignedTransaction, SyncSender};
use monte_core::{
    ActionLifecycleTimestamps, InstrumentId, InternalOrderId, OrderType,
    ResponseLifecycleTimestamps, Side, TimeInForce, Timestamp, VenueOrderId,
};
use monte_execution::live_wake::{self, WakingSender};
use monte_execution::{
    BatchSendError, CancelOrderRequest, ExecutionError, ExecutionVenue, FillLiquidity, OrderEvent,
    OrderRequest, RejectReason, SubmitOrderRequest, TimedActionLifecycle, TimedOrderEvent,
    split_replaces,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha3::{Digest, Keccak256};
use std::collections::{BTreeMap, VecDeque};
use std::env;
use std::fmt;
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod batch;
pub use batch::{Kuru2Call, plan_calls};
#[cfg(test)]
mod batch_send_tests;
pub mod definition;
mod revert;
mod sync_send;
pub mod v2;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KuruMarket {
    pub instrument: InstrumentId,
    pub market_address: String,
    pub symbol: String,
}

impl KuruMarket {
    pub fn new(instrument: impl Into<InstrumentId>, market_address: impl Into<String>) -> Self {
        let instrument = instrument.into();
        let symbol = instrument.as_str().to_owned();
        Self {
            instrument,
            market_address: market_address.into(),
            symbol,
        }
    }

    pub fn with_symbol(
        instrument: impl Into<InstrumentId>,
        market_address: impl Into<String>,
        symbol: impl Into<String>,
    ) -> Self {
        Self {
            instrument: instrument.into(),
            market_address: market_address.into(),
            symbol: symbol.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruLimitOrderRequest {
    pub timestamp: Timestamp,
    pub internal_order_id: InternalOrderId,
    pub instrument: InstrumentId,
    pub market_address: String,
    pub side: Side,
    pub is_buy: bool,
    pub price: f64,
    pub size: f64,
    pub post_only: bool,
    #[serde(default)]
    pub reference_price: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KuruIocOrderRequest {
    pub timestamp: Timestamp,
    pub internal_order_id: InternalOrderId,
    pub instrument: InstrumentId,
    pub market_address: String,
    pub side: Side,
    pub is_buy: bool,
    pub limit_price: f64,
    pub base_quantity: f64,
    #[serde(default)]
    pub reference_price: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KuruCancelOrderRequest {
    pub timestamp: Timestamp,
    pub internal_order_id: InternalOrderId,
    pub venue_order_id: VenueOrderId,
    pub instrument: InstrumentId,
    pub market_address: String,
    pub side: Side,
    pub is_buy: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum KuruOrderEvent {
    Accepted {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        venue_order_id: VenueOrderId,
        transaction_hash: Option<String>,
    },
    Rejected {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        reason: RejectReason,
        transaction_hash: Option<String>,
    },
    CancelAccepted {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        transaction_hash: Option<String>,
    },
    CancelRejected {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        reason: RejectReason,
        transaction_hash: Option<String>,
    },
    Filled {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        fill_id: String,
        side: Side,
        price: f64,
        quantity: f64,
        fee_quote: f64,
        transaction_hash: Option<String>,
        /// The fill ended the order on the venue: whatever the fill sizes leave
        /// is dust no later fill will take (the receipt said it matched in full).
        left_book: bool,
    },
    Expired {
        timestamp: Timestamp,
        internal_order_id: InternalOrderId,
        transaction_hash: Option<String>,
    },
}

impl KuruOrderEvent {
    /// The action this event answers.
    pub fn internal_order_id(&self) -> &InternalOrderId {
        match self {
            Self::Accepted {
                internal_order_id, ..
            }
            | Self::Rejected {
                internal_order_id, ..
            }
            | Self::CancelAccepted {
                internal_order_id, ..
            }
            | Self::CancelRejected {
                internal_order_id, ..
            }
            | Self::Filled {
                internal_order_id, ..
            }
            | Self::Expired {
                internal_order_id, ..
            } => internal_order_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimedKuruOrderEvent {
    pub event: KuruOrderEvent,
    pub timing: ResponseLifecycleTimestamps,
}

impl TimedKuruOrderEvent {
    pub fn new(event: KuruOrderEvent, timing: ResponseLifecycleTimestamps) -> Self {
        Self { event, timing }
    }

    pub fn untimed(event: KuruOrderEvent) -> Self {
        Self {
            event,
            timing: ResponseLifecycleTimestamps::default(),
        }
    }
}

impl From<KuruOrderEvent> for OrderEvent {
    fn from(event: KuruOrderEvent) -> Self {
        match event {
            KuruOrderEvent::Accepted {
                timestamp,
                internal_order_id,
                venue_order_id,
                transaction_hash,
            } => Self::Accepted {
                timestamp,
                internal_order_id,
                venue_order_id,
                transaction_hash,
            },
            KuruOrderEvent::Rejected {
                timestamp,
                internal_order_id,
                reason,
                transaction_hash,
            } => Self::Rejected {
                timestamp,
                internal_order_id,
                reason,
                transaction_hash,
            },
            KuruOrderEvent::CancelAccepted {
                timestamp,
                internal_order_id,
                transaction_hash,
            } => Self::CancelAccepted {
                timestamp,
                internal_order_id,
                transaction_hash,
            },
            KuruOrderEvent::CancelRejected {
                timestamp,
                internal_order_id,
                reason,
                transaction_hash,
            } => Self::CancelRejected {
                timestamp,
                internal_order_id,
                reason,
                transaction_hash,
            },
            KuruOrderEvent::Filled {
                timestamp,
                internal_order_id,
                fill_id,
                side,
                price,
                quantity,
                fee_quote,
                transaction_hash,
                left_book,
            } => Self::Filled {
                timestamp,
                internal_order_id,
                fill_id,
                // Every Kuru order event comes from a receipt for a transaction
                // this client sent, so its Trade logs are our own taking.
                // Passive fills never reach here: they are derived from market
                // data, which labels them itself.
                liquidity: FillLiquidity::Aggressive,
                side,
                price,
                quantity,
                fee_quote,
                transaction_hash,
                left_book,
            },
            KuruOrderEvent::Expired {
                timestamp,
                internal_order_id,
                transaction_hash,
            } => Self::Expired {
                timestamp,
                internal_order_id,
                transaction_hash,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum KuruRequestError {
    UnsupportedInstrument {
        expected: InstrumentId,
        actual: InstrumentId,
    },
    PostOnlyIoc,
    UnsupportedSubmitShape {
        order_type: OrderType,
        time_in_force: TimeInForce,
    },
    MissingVenueOrderId {
        internal_order_id: InternalOrderId,
    },
    InvalidQuantity {
        field: &'static str,
        value: f64,
    },
}

impl fmt::Display for KuruRequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedInstrument { expected, actual } => {
                write!(
                    f,
                    "request instrument {actual} does not match Kuru market instrument {expected}"
                )
            }
            Self::PostOnlyIoc => write!(f, "IOC order cannot be post_only"),
            Self::UnsupportedSubmitShape {
                order_type,
                time_in_force,
            } => {
                write!(
                    f,
                    "unsupported Kuru submit shape: order_type={order_type:?}, time_in_force={time_in_force:?}"
                )
            }
            Self::MissingVenueOrderId { internal_order_id } => {
                write!(
                    f,
                    "cannot cancel Kuru order {internal_order_id} without a venue order id"
                )
            }
            Self::InvalidQuantity { field, value } => {
                write!(f, "invalid Kuru {field}: {value}")
            }
        }
    }
}

impl std::error::Error for KuruRequestError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruClientError {
    message: String,
    /// What an order refused locally with this error is rejected as, where
    /// the error says.
    reject: Option<RejectReason>,
}

impl From<EvmError> for KuruClientError {
    fn from(error: EvmError) -> Self {
        KuruClientError::new(error.0)
    }
}

impl From<RpcCallError> for KuruClientError {
    fn from(error: RpcCallError) -> Self {
        KuruClientError::new(error.message)
    }
}

impl KuruClientError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            reject: None,
        }
    }

    /// An error that refuses an order for `reason`.
    pub fn rejecting(reason: RejectReason) -> Self {
        Self {
            message: reason.to_string(),
            reject: Some(reason),
        }
    }

    /// This error, refusing its order as `reason` makes of its message.
    pub fn rejecting_as(self, reason: impl FnOnce(String) -> RejectReason) -> Self {
        Self::rejecting(reason(self.message))
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// What an order refused with this error is rejected as: the reason it
    /// was given, else an error the venue reported.
    pub fn reject_reason(&self) -> RejectReason {
        self.reject
            .clone()
            .unwrap_or_else(|| RejectReason::VenueError(self.message.clone()))
    }
}

impl fmt::Display for KuruClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}

impl std::error::Error for KuruClientError {}

pub trait KuruExecutionClient {
    fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError>;
    fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError>;
    fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError>;
    /// Cancel and place post-only limits together. The on-chain client sends
    /// one KURU2 packed call; the default sends each order on its own.
    fn batch_update(
        &mut self,
        cancels: Vec<KuruCancelOrderRequest>,
        submits: Vec<KuruLimitOrderRequest>,
    ) -> Result<(), BatchSendError<KuruClientError>> {
        let mut sent_internal_order_ids = Vec::new();
        let result = (|| {
            for cancel in cancels {
                let id = cancel.internal_order_id.clone();
                self.cancel_order(cancel)?;
                sent_internal_order_ids.push(id);
            }
            for submit in submits {
                let id = submit.internal_order_id.clone();
                self.submit_limit(submit)?;
                sent_internal_order_ids.push(id);
            }
            Ok(())
        })();
        result.map_err(|error| BatchSendError {
            error,
            sent_internal_order_ids,
        })
    }
    fn poll_events(&mut self) -> Vec<KuruOrderEvent>;
    fn poll_events_with_timing(&mut self) -> Vec<TimedKuruOrderEvent> {
        self.poll_events()
            .into_iter()
            .map(TimedKuruOrderEvent::untimed)
            .collect()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        false
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        Vec::new()
    }
    fn check_health(&mut self) -> Result<(), KuruClientError> {
        Ok(())
    }
    /// Orders market data saw leave the book. KURU2 frees their slots.
    fn on_venue_orders_gone(&mut self, _venue_order_ids: &[VenueOrderId]) {}
    /// The KURU2 account this client trades, as resolved at startup; `None`
    /// on a client that trades no account.
    fn kuru2_account_id(&self) -> Option<u64> {
        None
    }
}

/// Kuru's per-order caps; the check itself is shared with every live venue.
pub type KuruExecutionLimits = monte_execution::ExecutionLimits;

pub struct GuardedKuruExecutionClient<C> {
    inner: C,
    limits: KuruExecutionLimits,
}

impl<C> GuardedKuruExecutionClient<C> {
    pub fn new(inner: C, limits: KuruExecutionLimits) -> Self {
        Self { inner, limits }
    }

    pub fn limits(&self) -> KuruExecutionLimits {
        self.limits
    }

    pub fn inner(&self) -> &C {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut C {
        &mut self.inner
    }

    pub fn into_inner(self) -> C {
        self.inner
    }

    fn check_order(
        &self,
        action: &str,
        internal_order_id: &InternalOrderId,
        price: f64,
        base_quantity: f64,
        reference_price: Option<f64>,
    ) -> Result<(), KuruClientError> {
        self.limits
            .check(
                "Kuru",
                action,
                internal_order_id,
                price,
                base_quantity,
                reference_price,
            )
            .map_err(KuruClientError::new)
    }
}

impl<C: KuruExecutionClient> KuruExecutionClient for GuardedKuruExecutionClient<C> {
    fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
        self.check_order(
            "limit submit",
            &request.internal_order_id,
            request.price,
            request.size,
            request.reference_price,
        )?;
        self.inner.submit_limit(request)
    }

    fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
        self.check_order(
            "IOC submit",
            &request.internal_order_id,
            request.limit_price,
            request.base_quantity,
            request.reference_price,
        )?;
        self.inner.submit_ioc(request)
    }

    fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
        self.inner.cancel_order(request)
    }

    fn batch_update(
        &mut self,
        cancels: Vec<KuruCancelOrderRequest>,
        submits: Vec<KuruLimitOrderRequest>,
    ) -> Result<(), BatchSendError<KuruClientError>> {
        for submit in &submits {
            self.check_order(
                "limit submit",
                &submit.internal_order_id,
                submit.price,
                submit.size,
                submit.reference_price,
            )?;
        }
        self.inner.batch_update(cancels, submits)
    }

    fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
        self.inner.poll_events()
    }

    fn poll_events_with_timing(&mut self) -> Vec<TimedKuruOrderEvent> {
        self.inner.poll_events_with_timing()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.inner.defers_action_records_until_timing()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.inner.poll_action_lifecycle_timestamps()
    }

    fn check_health(&mut self) -> Result<(), KuruClientError> {
        self.inner.check_health()
    }

    fn on_venue_orders_gone(&mut self, venue_order_ids: &[VenueOrderId]) {
        self.inner.on_venue_orders_gone(venue_order_ids)
    }

    fn kuru2_account_id(&self) -> Option<u64> {
        self.inner.kuru2_account_id()
    }
}

/// A KURU2 market's scales, and its account and slot state.
#[derive(Clone)]
pub struct KuruOrderBookParams {
    pub price_precision: u64,
    pub size_precision: u128,
    pub base_asset_decimals: u32,
    pub quote_asset_decimals: u32,
    pub kuru2: Arc<v2::Kuru2Context>,
}

/// Two params are equal when their scales are and they share one context.
impl PartialEq for KuruOrderBookParams {
    fn eq(&self, other: &Self) -> bool {
        self.price_precision == other.price_precision
            && self.size_precision == other.size_precision
            && self.base_asset_decimals == other.base_asset_decimals
            && self.quote_asset_decimals == other.quote_asset_decimals
            && Arc::ptr_eq(&self.kuru2, &other.kuru2)
    }
}

impl fmt::Debug for KuruOrderBookParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KuruOrderBookParams")
            .field("price_precision", &self.price_precision)
            .field("size_precision", &self.size_precision)
            .field("base_asset_decimals", &self.base_asset_decimals)
            .field("quote_asset_decimals", &self.quote_asset_decimals)
            .field("kuru2", &self.kuru2)
            .finish()
    }
}

impl KuruOrderBookParams {
    pub fn new(
        price_precision: u64,
        size_precision: u128,
        base_asset_decimals: u32,
        quote_asset_decimals: u32,
        kuru2: Arc<v2::Kuru2Context>,
    ) -> Self {
        Self {
            price_precision,
            size_precision,
            base_asset_decimals,
            quote_asset_decimals,
            kuru2,
        }
    }

    fn kuru2(&self) -> &v2::Kuru2Context {
        &self.kuru2
    }
}

/// Params for a KURU2 market whose account rests `occupants` (slot, order id),
/// with the default gas. Market `0x…aa`, account 7, 6-decimal scales.
#[cfg(test)]
pub(crate) fn test_params(occupants: &[(u8, u64)]) -> KuruOrderBookParams {
    KuruOrderBookParams::new(
        1_000_000,
        1_000_000,
        6,
        6,
        Arc::new(v2::Kuru2Context::new(
            7,
            "0x00000000000000000000000000000000000000aa",
            1,
            1,
            v2::Kuru2Gas::default(),
            v2::slots::SlotBook::with_occupants(occupants),
        )),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KuruOnchainAction {
    SubmitLimit,
    SubmitIoc,
    Cancel,
    BatchUpdate { cancels: usize, submits: usize },
}

/// How long a startup call that got no receipt is asked for by hash, as long
/// as the on-chain venues' default pending timeout.
const STARTUP_RECEIPT_WAIT: Duration = Duration::from_secs(30);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruTransactionRequest {
    pub timestamp: Timestamp,
    pub internal_order_id: InternalOrderId,
    pub action: KuruOnchainAction,
    pub to: String,
    pub data: Vec<u8>,
    pub value: u128,
    /// Every KURU2 call is priced by what it does (see `Kuru2Gas`).
    pub gas_limit: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruTransactionLog {
    pub address: String,
    pub topic0: String,
    pub data: Vec<u8>,
    pub log_index: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KuruTransactionReceipt {
    pub tx_hash: String,
    pub timestamp: Timestamp,
    pub receipt_poll_start_ts: Timestamp,
    /// The block holding the transaction, when the receipt carries one.
    pub block_number: Option<u64>,
    /// The time of the block holding the transaction.
    pub block_ts: Option<Timestamp>,
    pub success: bool,
    pub logs: Vec<KuruTransactionLog>,
    /// Wei per gas the transaction paid, as the receipt reports it.
    pub effective_gas_price: Option<String>,
}

const KURU_ASYNC_COMMAND_QUEUE_CAPACITY: usize = 4096;
const KURU_ASYNC_RECEIPT_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Poll newly tracked transactions faster during the initial confirmation
/// window, then fall back to `KURU_ASYNC_RECEIPT_POLL_INTERVAL` so slow or
/// stuck hashes do not multiply RPC traffic.
const KURU_ASYNC_RECEIPT_FAST_POLL_INTERVAL: Duration = Duration::from_millis(15);
const KURU_ASYNC_RECEIPT_FAST_POLL_WINDOW: Duration = Duration::from_millis(2_000);
/// How long a transaction may sit unconfirmed before the poller gives up on it.
/// A send that never lands must surface: without this the poller would retry it
/// forever while `check_health` stayed green.
const KURU_RECEIPT_POLL_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a direct send whose nonce the account has not yet used is still
/// polled after `KURU_RECEIPT_POLL_TIMEOUT`, in steps of that timeout. Such a
/// transaction can still land, for example once a base fee that rose above
/// its max fee falls back; dropping it would leave whatever it does untracked.
const KURU_RECEIPT_UNUSED_NONCE_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingKuruTransactionRequest {
    request: KuruTransactionRequest,
    pending: PendingKuruTransaction,
    /// A KURU2 call as a trading-wallet intent and its `clientOrderId`, for
    /// sending through Kuru Relay instead of as `request`'s calldata.
    kuru2_intent: Option<(v2::WalletIntent, [u8; 32])>,
    relay_fees: KuruRelayFees,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SubmittedKuruTransaction {
    tx_hash: String,
    pending: PendingKuruTransaction,
    action_timing: ActionLifecycleTimestamps,
    gas_limit: u64,
    settled: SettleSignal,
    /// Set for a KURU2 intent whose Relay reply was lost and which, read from
    /// the chain once past its deadline, never ran: there is no transaction to
    /// poll, and its orders are rejected with this reason.
    never_ran: Option<String>,
    /// A direct send's sender and nonce; `None` through Relay.
    nonce: Option<SentNonce>,
    /// A Relay send's intent: its receipt answers the call only if it shows
    /// the intent run. `None` for a direct send, and for a transaction the
    /// chain already showed to be the call's answer.
    intent: Option<v2::SentIntent>,
    /// Its action timing is already sent, as for a call tracked again.
    timed: bool,
}

/// Which account nonce a direct send used, so the poller can tell whether it
/// may still land.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SentNonce {
    from: String,
    nonce: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingSubmittedKuruTransaction {
    pending: PendingKuruTransaction,
    action_timing: ActionLifecycleTimestamps,
    action_timing_sent: bool,
    /// When polling started for this transaction, for the fast-poll window.
    tracked_at: Instant,
    /// Whether an RPC error polling this receipt has already been logged.
    logged_poll_error: bool,
    /// When to stop polling and report the transaction as unconfirmed.
    poll_deadline: Instant,
    /// Past this, it is reported however things stand.
    last_deadline: Instant,
    nonce: Option<SentNonce>,
    gas_limit: u64,
    settled: SettleSignal,
    intent: Option<v2::SentIntent>,
}

impl PendingSubmittedKuruTransaction {
    fn new(submitted: SubmittedKuruTransaction) -> Self {
        let now = Instant::now();
        Self {
            pending: submitted.pending,
            action_timing: submitted.action_timing,
            action_timing_sent: submitted.timed,
            tracked_at: now,
            logged_poll_error: false,
            poll_deadline: now + KURU_RECEIPT_POLL_TIMEOUT,
            last_deadline: now + KURU_RECEIPT_POLL_TIMEOUT + KURU_RECEIPT_UNUSED_NONCE_TIMEOUT,
            nonce: submitted.nonce,
            gas_limit: submitted.gas_limit,
            settled: submitted.settled,
            intent: submitted.intent,
        }
    }
}

/// Told when the receipt poller is done with a transaction. A KURU2 Relay
/// worker waits on it before its key sends again, since that key's next
/// intent must not land first.
#[derive(Clone, Debug, Default)]
struct SettleSignal(Option<mpsc::Sender<Settled>>);

/// How the receipt poller finished with a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Settled {
    /// It answered the call from the receipt, or gave up on it.
    Answered,
    /// It answered the call as failed from the receipt of `tx_hash`, which
    /// reverted or in which Relay's wrapper caught an intent, but which does
    /// not show the call's intent: a failing intent rolls back its wallet
    /// log. That the intent never ran is known only once it has expired.
    FailedUnverified { tx_hash: String },
    /// The receipt of `tx_hash`, which Relay named, succeeded without showing
    /// the call's intent run, so it answered nothing.
    NotRun { tx_hash: String },
    /// `tx_hash`, which Relay named, had no receipt by its deadline: Relay
    /// may have broadcast it and seen it dropped or replaced. The Relay
    /// worker settles the call from the chain. `detail` says why the last
    /// poll found no receipt.
    NoReceipt { tx_hash: String, detail: String },
}

impl SettleSignal {
    fn notify(&self) {
        self.send(Settled::Answered);
    }

    fn send(&self, settled: Settled) {
        if let Some(sender) = &self.0 {
            let _ = sender.send(settled);
        }
    }
}

/// Not compared: which waiter is told does not change what was sent.
impl PartialEq for SettleSignal {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for SettleSignal {}

#[derive(Clone, Debug, PartialEq, Eq)]
enum KuruAsyncSendCommand {
    Send(Box<PendingKuruTransactionRequest>),
    Shutdown,
}

/// Optional sponsor fees in wei, outside the signed KURU2 wallet intent.
/// None leaves the corresponding route at Relay's default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KuruRelayFees {
    pub prio_fee_wei: Option<std::num::NonZeroU128>,
    pub fastlane_bid_wei: Option<std::num::NonZeroU128>,
}

type RelayFeeProvider =
    Box<dyn Fn(&[KuruCancelOrderRequest], &[KuruLimitOrderRequest]) -> KuruRelayFees + Send + Sync>;

pub struct KuruAsyncExecutionClient {
    relay_fee_provider: Option<RelayFeeProvider>,
    params: KuruOrderBookParams,
    /// Events answered without a send, such as a KURU2 cancel of an order
    /// that has already left the book.
    local_events: VecDeque<TimedKuruOrderEvent>,
    /// One timing per locally answered event. A venue that defers action
    /// records releases a record only when its action is timed, so an answer
    /// that never reaches a send thread has to time itself.
    local_action_timings: VecDeque<TimedActionLifecycle>,
    command_tx: mpsc::SyncSender<KuruAsyncSendCommand>,
    event_rx: mpsc::Receiver<TimedKuruOrderEvent>,
    action_timing_rx: mpsc::Receiver<TimedActionLifecycle>,
    fatal_rx: mpsc::Receiver<KuruClientError>,
    gas_spent: GasSpent,
    /// Through Relay, the shutdown sweep; taken when it runs.
    kuru2_sweep: Option<v2::Kuru2Sweep>,
    _send_handle: JoinHandle<()>,
    _receipt_handle: JoinHandle<()>,
}

impl KuruAsyncExecutionClient {
    pub fn new(transaction_client: KuruRpcTransactionClient, params: KuruOrderBookParams) -> Self {
        let receipt_client = transaction_client.receipt_client();
        let gas_spent = transaction_client.gas_spent.clone();
        let (command_tx, command_rx) = mpsc::sync_channel(KURU_ASYNC_COMMAND_QUEUE_CAPACITY);
        let (submitted_tx, submitted_rx) = mpsc::channel();
        // Everything the receipt poller and send workers report wakes the
        // live loop; see `live_wake`.
        let (event_tx, event_rx) = live_wake::channel();
        let (action_timing_tx, action_timing_rx) = live_wake::channel();
        let (fatal_tx, fatal_rx) = live_wake::channel();
        let receipt_params = params.clone();

        let mut transaction_client = transaction_client;
        let mut relays = std::mem::take(&mut transaction_client.kuru2_relays);
        let (send_handle, kuru2_sweep) = if relays.is_empty() {
            let handle = sync_send::spawn(
                transaction_client,
                params.clone(),
                command_rx,
                submitted_tx,
                event_tx.clone(),
                action_timing_tx.clone(),
                fatal_tx.clone(),
            );
            (handle, None)
        } else {
            let sweep = v2::Kuru2Sweep::new(transaction_client, &mut relays);
            let handle = v2::spawn_relay_sender(relays, command_rx, submitted_tx, fatal_tx.clone());
            (handle, sweep)
        };
        // Polls receipts for sends that got no answer.
        let receipt_handle = thread::Builder::new()
            .name("kuru-receipt-poll".to_owned())
            .spawn(move || {
                run_kuru_receipt_worker(
                    receipt_client,
                    receipt_params,
                    submitted_rx,
                    event_tx,
                    action_timing_tx,
                    fatal_tx,
                );
            })
            .expect("failed to spawn Kuru receipt poll worker");

        Self {
            relay_fee_provider: None,
            params,
            local_events: VecDeque::new(),
            local_action_timings: VecDeque::new(),
            command_tx,
            event_rx,
            action_timing_rx,
            fatal_rx,
            gas_spent,
            kuru2_sweep,
            _send_handle: send_handle,
            _receipt_handle: receipt_handle,
        }
    }

    /// Sample fees once before queuing a cancel-only or fully post-only Relay
    /// submission. The callback sees the original batch (including any locally
    /// rejected legs), runs on the strategy thread and should not block.
    pub fn with_relay_fee_provider(
        mut self,
        provider: impl Fn(&[KuruCancelOrderRequest], &[KuruLimitOrderRequest]) -> KuruRelayFees
        + Send
        + Sync
        + 'static,
    ) -> Self {
        if self.kuru2_sweep.is_some() {
            self.relay_fee_provider = Some(Box::new(provider));
        }
        self
    }

    pub fn params(&self) -> &KuruOrderBookParams {
        &self.params
    }

    fn enqueue(&self, request: PendingKuruTransactionRequest) -> Result<(), KuruClientError> {
        let command = KuruAsyncSendCommand::Send(Box::new(request));
        self.command_tx
            .try_send(command)
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => KuruClientError::new(
                    "Kuru async execution command queue is full; refusing to block strategy thread",
                ),
                mpsc::TrySendError::Disconnected(_) => {
                    KuruClientError::new("Kuru async execution send worker disconnected")
                }
            })
    }
}

impl Drop for KuruAsyncExecutionClient {
    fn drop(&mut self) {
        if let Err(mpsc::TrySendError::Full(_)) =
            self.command_tx.try_send(KuruAsyncSendCommand::Shutdown)
        {
            eprintln!(
                "Kuru async execution command queue full during Drop; shutdown signal not queued"
            );
        }
    }
}

impl KuruAsyncExecutionClient {
    /// What this client's sends, its startup calls included, have spent on gas.
    pub fn gas_spent(&self) -> &GasSpent {
        &self.gas_spent
    }

    /// After the shutdown cancels, through Relay: stop signing, wait until no
    /// intent this run signed can still land, then cancel every order the
    /// account rests in the market and confirm none is left. That catches an
    /// order the strategy never learned of, such as one whose Relay reply was
    /// lost. Returns how many cancels it sent; `None` when there is nothing to
    /// sweep (direct order entry, or already swept). Sends nothing afterwards.
    ///
    /// `open_orders` is whether the strategy still has orders open, or cannot
    /// tell. With no sweep to catch them, they are logged as left resting.
    pub fn sweep_after_shutdown(
        &mut self,
        open_orders: bool,
    ) -> Result<Option<usize>, KuruClientError> {
        let Some(sweep) = self.kuru2_sweep.take() else {
            if open_orders {
                crate::events::order_left_resting(
                    "kuru2",
                    "shutdown ended before every cancel was confirmed",
                );
            }
            return Ok(None);
        };
        let swept = sweep.run(&self.params);
        if let Err(error) = &swept {
            crate::events::order_left_resting("kuru2", error);
        }
        swept.map(Some)
    }

    /// Answer an action without sending it, timing it so the caller does not
    /// keep holding its action record for a send that never happens.
    fn answer_locally(&mut self, event: KuruOrderEvent) {
        self.local_action_timings
            .push_back(TimedActionLifecycle::new(
                event.internal_order_id().clone(),
                ActionLifecycleTimestamps::default(),
            ));
        self.local_events
            .push_back(TimedKuruOrderEvent::untimed(event));
    }

    /// Send a KURU2 packed call, answering locally whatever needs no send.
    fn enqueue_kuru2_packed(
        &mut self,
        cancels: &[KuruCancelOrderRequest],
        submits: &[KuruLimitOrderRequest],
    ) -> Result<(), KuruClientError> {
        let context = self.params.kuru2();
        let mut local = Vec::new();
        let request = v2::packed_transaction(&self.params, context, cancels, submits, &mut local)?;
        for event in local {
            self.answer_locally(event);
        }
        match request {
            Some(mut request) => {
                if let Some(provider) = &self.relay_fee_provider
                    && submits.iter().all(|order| order.post_only)
                {
                    request.relay_fees = provider(cancels, submits);
                }
                self.enqueue(request)
            }
            None => Ok(()),
        }
    }
}

impl KuruExecutionClient for KuruAsyncExecutionClient {
    fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
        self.enqueue_kuru2_packed(&[], std::slice::from_ref(&request))
    }

    fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
        // An order the contract would refuse is a reject, not a failed send.
        let (timestamp, internal_order_id) = (request.timestamp, request.internal_order_id.clone());
        match v2::ioc_transaction(&self.params, self.params.kuru2(), request) {
            Ok(request) => self.enqueue(request),
            Err(error) => {
                self.answer_locally(KuruOrderEvent::Rejected {
                    timestamp,
                    internal_order_id,
                    reason: error.reject_reason(),
                    transaction_hash: None,
                });
                Ok(())
            }
        }
    }

    fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
        self.enqueue_kuru2_packed(std::slice::from_ref(&request), &[])
    }

    fn batch_update(
        &mut self,
        cancels: Vec<KuruCancelOrderRequest>,
        submits: Vec<KuruLimitOrderRequest>,
    ) -> Result<(), BatchSendError<KuruClientError>> {
        self.enqueue_kuru2_packed(&cancels, &submits)
            .map_err(Into::into)
    }

    fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
        self.poll_events_with_timing()
            .into_iter()
            .map(|timed_event| timed_event.event)
            .collect()
    }

    fn poll_events_with_timing(&mut self) -> Vec<TimedKuruOrderEvent> {
        let mut events: Vec<TimedKuruOrderEvent> = self.local_events.drain(..).collect();
        loop {
            match self.event_rx.try_recv() {
                Ok(event) => events.push(event),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => break,
            }
        }
        events
    }

    fn defers_action_records_until_timing(&self) -> bool {
        true
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        let mut actions: Vec<TimedActionLifecycle> = self.local_action_timings.drain(..).collect();
        loop {
            match self.action_timing_rx.try_recv() {
                Ok(action) => actions.push(action),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => break,
            }
        }
        actions
    }

    fn on_venue_orders_gone(&mut self, venue_order_ids: &[VenueOrderId]) {
        self.params.kuru2().orders_gone(
            venue_order_ids
                .iter()
                .filter_map(|id| id.as_str().parse::<u64>().ok()),
        );
    }

    fn kuru2_account_id(&self) -> Option<u64> {
        Some(self.params.kuru2().account_id)
    }

    fn check_health(&mut self) -> Result<(), KuruClientError> {
        match self.fatal_rx.try_recv() {
            Ok(error) => Err(error),
            Err(mpsc::TryRecvError::Empty) => Ok(()),
            Err(mpsc::TryRecvError::Disconnected) => Err(KuruClientError::new(
                "Kuru async execution health channel disconnected",
            )),
        }
    }
}

fn run_kuru_receipt_worker(
    client: KuruRpcReceiptClient,
    params: KuruOrderBookParams,
    submitted_rx: mpsc::Receiver<SubmittedKuruTransaction>,
    event_tx: WakingSender<TimedKuruOrderEvent>,
    action_timing_tx: WakingSender<TimedActionLifecycle>,
    fatal_tx: WakingSender<KuruClientError>,
) {
    let mut pending_by_hash = BTreeMap::new();
    let mut pending_hashes = VecDeque::new();
    let mut submitted_disconnected = false;
    let tracker = SubmittedTracker {
        params: &params,
        event_tx: &event_tx,
        action_timing_tx: &action_timing_tx,
        fatal_tx: &fatal_tx,
    };
    loop {
        drain_submitted_kuru_transactions(
            &submitted_rx,
            &tracker,
            &mut pending_by_hash,
            &mut pending_hashes,
            &mut submitted_disconnected,
        );

        if pending_hashes.is_empty() {
            if submitted_disconnected {
                break;
            }
            match submitted_rx.recv_timeout(KURU_ASYNC_RECEIPT_POLL_INTERVAL) {
                Ok(submitted) => {
                    tracker.track(submitted, &mut pending_by_hash, &mut pending_hashes)
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => submitted_disconnected = true,
            }
            continue;
        }

        let poll_count = pending_hashes.len().min(client.poll_limit());
        for _ in 0..poll_count {
            let Some(tx_hash) = pending_hashes.pop_front() else {
                break;
            };
            if !pending_by_hash.contains_key(&tx_hash) {
                continue;
            }
            let receipt_poll_start_ts = now_timestamp_ns();
            if let Some(pending) = pending_by_hash.get_mut(&tx_hash)
                && !pending.action_timing_sent
            {
                let mut action_timing = pending.action_timing;
                action_timing.receipt_poll_start_ts = Some(receipt_poll_start_ts);
                for internal_order_id in pending.pending.internal_order_ids() {
                    if action_timing_tx
                        .send(TimedActionLifecycle::new(internal_order_id, action_timing))
                        .is_err()
                    {
                        return;
                    }
                }
                pending.action_timing_sent = true;
            }
            match client.transaction_receipt(&tx_hash, receipt_poll_start_ts) {
                Ok(Some(receipt)) => {
                    if let Some(pending) = pending_by_hash.remove(&tx_hash) {
                        // Relay names the transaction; only the wallet's log
                        // of the intent ties it to this call. A failure has
                        // none, so it is answered now and checked once its
                        // intent has expired; a success without it answers
                        // nothing, and the Relay worker settles the call.
                        let mut settled = Settled::Answered;
                        if let Some(intent) = &pending.intent
                            && !v2::ran_in(&receipt, intent)
                        {
                            let failed =
                                !receipt.success || v2::relayed_intent_failure(&receipt).is_some();
                            if !failed {
                                eprintln!(
                                    "KURU2 receipt {tx_hash} succeeded without intent nonce {}; \
                                     settling it from the chain",
                                    intent.header.nonce
                                );
                                pending.settled.send(Settled::NotRun { tx_hash });
                                continue;
                            }
                            settled = Settled::FailedUnverified {
                                tx_hash: tx_hash.clone(),
                            };
                        }
                        client
                            .gas_spent
                            .charge(pending.gas_limit, receipt.effective_gas_price.as_deref());
                        let timing = ResponseLifecycleTimestamps {
                            answer_observed_ts: Some(receipt.timestamp),
                            venue_ts: receipt.block_ts,
                            ..ResponseLifecycleTimestamps::default()
                        };
                        // A receipt whose records cannot be attributed
                        // produces no events: the fatal stops the strategy.
                        let bundled = v2::bundled_intents(&receipt);
                        let events = match bundled {
                            Some(error) => {
                                let _ = fatal_tx.send(error);
                                Vec::new()
                            }
                            None => revert::annotate_reverted_events(
                                events_for_kuru_receipt(&pending.pending, &receipt, &params),
                                &receipt,
                                &client.rpc,
                            ),
                        };
                        if let Some(error) = revert::stale_authorization(&events, &tx_hash) {
                            let _ = fatal_tx.send(error);
                        }
                        for event in events {
                            if event_tx
                                .send(TimedKuruOrderEvent::new(event, timing))
                                .is_err()
                            {
                                return;
                            }
                        }
                        pending.settled.send(settled);
                    }
                }
                Ok(None) => retry_or_expire(
                    tx_hash,
                    None,
                    |nonce| client.nonce_unused(nonce),
                    &mut pending_by_hash,
                    &mut pending_hashes,
                    &fatal_tx,
                ),
                Err(error) => {
                    if let Some(pending) = pending_by_hash.get_mut(&tx_hash)
                        && !pending.logged_poll_error
                    {
                        pending.logged_poll_error = true;
                        crate::events::order_state_unknown(
                            "kuru2",
                            format_args!("failed to poll the receipt of {tx_hash}: {error}"),
                        );
                    }
                    retry_or_expire(
                        tx_hash,
                        Some(error),
                        |nonce| client.nonce_unused(nonce),
                        &mut pending_by_hash,
                        &mut pending_hashes,
                        &fatal_tx,
                    );
                }
            }
        }

        if !pending_hashes.is_empty() {
            thread::sleep(receipt_poll_sleep_interval(
                &pending_by_hash,
                Instant::now(),
            ));
        }
    }
}

fn receipt_poll_sleep_interval(
    pending_by_hash: &BTreeMap<String, PendingSubmittedKuruTransaction>,
    now: Instant,
) -> Duration {
    let has_fresh_pending = pending_by_hash.values().any(|pending| {
        now.saturating_duration_since(pending.tracked_at) < KURU_ASYNC_RECEIPT_FAST_POLL_WINDOW
    });
    if has_fresh_pending {
        KURU_ASYNC_RECEIPT_FAST_POLL_INTERVAL
    } else {
        KURU_ASYNC_RECEIPT_POLL_INTERVAL
    }
}

/// Requeue a transaction that has no receipt yet, or drop it and report a fatal
/// once it is past its deadline. Polling forever would hide a dead endpoint.
///
/// A Relay send past its deadline is handed back to its key's worker instead
/// ([`Settled::NoReceipt`]), which reads from the chain whether its intent
/// ran: Relay's `BROADCAST` only means scheduled, and a transaction it
/// scheduled can be dropped or replaced without ever landing.
///
/// A direct send whose nonce the account has not used yet (`nonce_unused`,
/// read from the chain; `None` when that read fails) can still land: its
/// deadline moves on by `KURU_RECEIPT_POLL_TIMEOUT`, up to its last deadline.
/// Reporting it instead would stop the strategy while the transaction stays
/// valid, and when it then lands, the order it places is one nothing tracks.
fn retry_or_expire(
    tx_hash: String,
    error: Option<KuruClientError>,
    nonce_unused: impl FnOnce(&SentNonce) -> Option<bool>,
    pending_by_hash: &mut BTreeMap<String, PendingSubmittedKuruTransaction>,
    pending_hashes: &mut VecDeque<String>,
    fatal_tx: &WakingSender<KuruClientError>,
) {
    let now = Instant::now();
    let Some(pending) = pending_by_hash.get_mut(&tx_hash) else {
        return;
    };
    if now < pending.poll_deadline {
        pending_hashes.push_back(tx_hash);
        return;
    }
    if now < pending.last_deadline
        && let Some(nonce) = &pending.nonce
        && nonce_unused(nonce) == Some(true)
    {
        pending.poll_deadline = (now + KURU_RECEIPT_POLL_TIMEOUT).min(pending.last_deadline);
        eprintln!(
            "Kuru transaction {tx_hash} (nonce {}) has no receipt yet and its nonce is unused, \
             so it can still land; still polling",
            nonce.nonce
        );
        pending_hashes.push_back(tx_hash);
        return;
    }
    let detail = error.map_or_else(|| "no receipt".to_owned(), |error| error.to_string());
    if let Some(intent) = &pending.intent {
        crate::events::order_state_unknown(
            "kuru2",
            format_args!(
                "relay transaction {tx_hash} has no receipt after {KURU_RECEIPT_POLL_TIMEOUT:?} ({detail}); settling intent nonce {} from the chain",
                intent.header.nonce
            ),
        );
        if let Some(pending) = pending_by_hash.remove(&tx_hash) {
            pending.settled.send(Settled::NoReceipt { tx_hash, detail });
        }
        return;
    }
    let internal_order_id = pending_by_hash
        .remove(&tx_hash)
        .map(|pending| {
            pending.settled.notify();
            pending.pending.internal_order_id.to_string()
        })
        .unwrap_or_else(|| "unknown order".to_owned());
    let _ = fatal_tx.send(KuruClientError::new(format!(
        "Kuru transaction {tx_hash} for {internal_order_id} unconfirmed after \
         {KURU_RECEIPT_POLL_TIMEOUT:?}: {detail}"
    )));
}

/// Takes each send the receipt poller is handed.
struct SubmittedTracker<'a> {
    params: &'a KuruOrderBookParams,
    event_tx: &'a WakingSender<TimedKuruOrderEvent>,
    action_timing_tx: &'a WakingSender<TimedActionLifecycle>,
    fatal_tx: &'a WakingSender<KuruClientError>,
}

impl SubmittedTracker<'_> {
    /// Poll `submitted`'s receipt; or, for an intent that never ran, reject
    /// its orders and settle its slots now, since there is no receipt.
    fn track(
        &self,
        submitted: SubmittedKuruTransaction,
        pending_by_hash: &mut BTreeMap<String, PendingSubmittedKuruTransaction>,
        pending_hashes: &mut VecDeque<String>,
    ) {
        let Some(reason) = &submitted.never_ran else {
            // One transaction answers one call: a hash already polled for
            // another cannot answer this one too.
            if pending_by_hash.contains_key(&submitted.tx_hash) {
                let _ = self.fatal_tx.send(KuruClientError::new(format!(
                    "Kuru transaction {} for {} is already polled for another call",
                    submitted.tx_hash, submitted.pending.internal_order_id
                )));
                submitted.settled.notify();
                return;
            }
            pending_hashes.push_back(submitted.tx_hash.clone());
            pending_by_hash.insert(
                submitted.tx_hash.clone(),
                PendingSubmittedKuruTransaction::new(submitted),
            );
            return;
        };
        let timings = (!submitted.timed).then(|| submitted.pending.internal_order_ids());
        for internal_order_id in timings.into_iter().flatten() {
            let _ = self.action_timing_tx.send(TimedActionLifecycle::new(
                internal_order_id,
                submitted.action_timing,
            ));
        }
        let events = v2::events_for_never_ran(
            &submitted.pending,
            self.params.kuru2(),
            now_timestamp_ns(),
            reason,
        );
        for event in events {
            let _ = self.event_tx.send(TimedKuruOrderEvent::untimed(event));
        }
        submitted.settled.notify();
    }
}

fn drain_submitted_kuru_transactions(
    submitted_rx: &mpsc::Receiver<SubmittedKuruTransaction>,
    tracker: &SubmittedTracker<'_>,
    pending_by_hash: &mut BTreeMap<String, PendingSubmittedKuruTransaction>,
    pending_hashes: &mut VecDeque<String>,
    submitted_disconnected: &mut bool,
) {
    loop {
        match submitted_rx.try_recv() {
            Ok(submitted) => tracker.track(submitted, pending_by_hash, pending_hashes),
            Err(mpsc::TryRecvError::Empty) => return,
            Err(mpsc::TryRecvError::Disconnected) => {
                *submitted_disconnected = true;
                return;
            }
        }
    }
}

fn events_for_kuru_receipt(
    pending: &PendingKuruTransaction,
    receipt: &KuruTransactionReceipt,
    params: &KuruOrderBookParams,
) -> Vec<KuruOrderEvent> {
    v2::events_from_receipt(pending, receipt, params, params.kuru2())
}

/// `Debug` is written by hand: it shows the key's length, never the key,
/// and only the RPC URL's origin, since a provider's API key often sits in
/// its path.
#[derive(Clone, PartialEq, Eq)]
pub struct KuruRpcTransactionClientConfig {
    pub rpc_url: String,
    pub private_key_hex: String,
    pub chain_id: Option<u64>,
    pub fees: FeeCaps,
    pub poll_limit: usize,
}

impl std::fmt::Debug for KuruRpcTransactionClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KuruRpcTransactionClientConfig")
            .field("rpc_url", &url_origin(&self.rpc_url))
            .field(
                "private_key_hex",
                &format_args!("<redacted, {} chars>", self.private_key_hex.len()),
            )
            .field("chain_id", &self.chain_id)
            .field("fees", &self.fees)
            .field("poll_limit", &self.poll_limit)
            .finish()
    }
}

/// `scheme://host[:port]`, without the path or query.
fn url_origin(url: &str) -> String {
    reqwest::Url::parse(url)
        .map(|url| url.origin().ascii_serialization())
        .unwrap_or_else(|_| "<unparsable URL>".to_owned())
}

impl KuruRpcTransactionClientConfig {
    pub fn new(rpc_url: impl Into<String>, private_key_hex: impl Into<String>) -> Self {
        Self {
            rpc_url: rpc_url.into(),
            private_key_hex: private_key_hex.into(),
            chain_id: None,
            fees: FeeCaps::default(),
            poll_limit: 256,
        }
    }

    pub fn from_env() -> Result<Self, KuruClientError> {
        Self::from_env_with_key(crate::strategy_key::STRATEGY_PRIVATE_KEY)
    }

    /// [`Self::from_env`], with the signing key read from `key_env`.
    pub fn from_env_with_key(key_env: &str) -> Result<Self, KuruClientError> {
        Self::from_env_with_key_over_fees(key_env, FeeCaps::default())
    }

    /// [`Self::from_env_with_key`], with any fee cap the environment leaves
    /// unset taken from `default_fees` before validating the merged caps.
    pub fn from_env_with_key_over_fees(
        key_env: &str,
        default_fees: FeeCaps,
    ) -> Result<Self, KuruClientError> {
        let rpc_url = fees::rpc_url_from_env()?;
        let private_key_hex =
            crate::strategy_key::from_env_named(key_env).map_err(KuruClientError::new)?;
        let mut config = Self::new(rpc_url, private_key_hex);
        config.chain_id = optional_env_u64("KURU_CHAIN_ID")?;
        config.fees = FeeCaps::from_env_over(default_fees)?;
        if let Some(poll_limit) = optional_env_usize("KURU_RECEIPT_POLL_LIMIT")? {
            config.poll_limit = poll_limit;
        }
        Ok(config)
    }

    pub fn with_chain_id(mut self, chain_id: u64) -> Self {
        self.chain_id = Some(chain_id);
        self
    }

    pub fn with_fees(
        mut self,
        max_fee_per_gas_wei: u128,
        max_priority_fee_per_gas_wei: u128,
    ) -> Self {
        self.fees = FeeCaps::fixed(max_fee_per_gas_wei, max_priority_fee_per_gas_wei);
        self
    }
}

pub struct KuruRpcTransactionClient {
    rpc: JsonRpc,
    signer: EvmLocalSigner,
    chain_id: u64,
    fees: GasFees,
    poll_limit: usize,
    /// Charged for every transaction this client and its senders land.
    gas_spent: GasSpent,
    /// The nonce after this client's startup calls. The live sender starts
    /// from it, rather than from a node's pending count, which can lag a
    /// transaction just sent (see `evm::nonce`).
    startup_next_nonce: Option<u64>,
    /// One per trading key when KURU2 orders go through Kuru Relay; the live
    /// client then submits intents instead of sending transactions.
    kuru2_relays: Vec<v2::Kuru2Relay>,
}

impl KuruRpcTransactionClient {
    pub fn try_new(config: KuruRpcTransactionClientConfig) -> Result<Self, KuruClientError> {
        let signer = EvmLocalSigner::from_private_key_hex(&config.private_key_hex)?;
        let rpc = JsonRpc::new(config.rpc_url, None)?;
        let chain_id = match config.chain_id.filter(|&chain_id| chain_id != 0) {
            Some(chain_id) => chain_id,
            None => rpc.hex_u64("eth_chainId", json!([]))?,
        };
        let fees = GasFees::start(config.fees, &rpc)?;
        Ok(Self {
            rpc,
            signer,
            chain_id,
            fees,
            poll_limit: config.poll_limit.max(1),
            gas_spent: GasSpent::default(),
            startup_next_nonce: None,
            kuru2_relays: Vec::new(),
        })
    }

    pub fn from_env() -> Result<Self, KuruClientError> {
        Self::try_new(KuruRpcTransactionClientConfig::from_env()?)
    }

    pub fn address_hex(&self) -> String {
        self.signer.address_hex()
    }

    pub fn chain_id(&self) -> u64 {
        self.chain_id
    }

    fn receipt_client(&self) -> KuruRpcReceiptClient {
        KuruRpcReceiptClient::new(self.rpc.clone(), self.poll_limit, self.gas_spent.clone())
    }

    /// Send one call to `to` and block until it has a receipt, for startup
    /// work before the venue's own sender starts (see
    /// [`crate::resting_at_startup`]). The first refuses an account with
    /// transactions still pending, as every venue does at startup; later ones
    /// continue the local sequence.
    pub(crate) fn send_startup_call(
        &mut self,
        to: &str,
        data: Vec<u8>,
        gas_limit: u64,
        label: &str,
    ) -> Result<Option<u64>, KuruClientError> {
        let nonce = match self.startup_next_nonce {
            Some(nonce) => nonce,
            None => next_nonce_none_pending(&self.rpc, &self.signer.address_hex(), "Kuru")?,
        };
        let request = KuruTransactionRequest {
            timestamp: now_timestamp_ns(),
            internal_order_id: InternalOrderId::new(label),
            action: KuruOnchainAction::Cancel,
            to: to.to_owned(),
            data,
            value: 0,
            gas_limit,
        };
        let signed = self.sign_transaction(&request, nonce)?;
        // Taken once signed: a send that may have reached the node holds it.
        self.startup_next_nonce = Some(nonce + 1);
        let gas_limit = signed.gas_limit;
        let receipt = SyncSender::new("Kuru", self.rpc.url(), NonceSequence::default())?
            .send_and_await_receipt(signed, label, STARTUP_RECEIPT_WAIT)?;
        self.gas_spent
            .charge(gas_limit, receipt["effectiveGasPrice"].as_str());
        Ok(receipt["blockNumber"]
            .as_str()
            .map(parse_hex_u64)
            .transpose()?)
    }

    /// The nonce sequence the live sender continues: after the startup calls,
    /// else fetched on its first send.
    fn live_nonces(&self) -> NonceSequence {
        self.startup_next_nonce
            .map_or_else(NonceSequence::default, NonceSequence::starting_at)
    }

    fn fetch_pending_nonce(&self) -> Result<u64, KuruClientError> {
        Ok(self.rpc.hex_u64(
            "eth_getTransactionCount",
            json!([self.signer.address_hex(), "pending"]),
        )?)
    }

    /// Sign at `nonce`; no RPC unless fees are unknown. The caller allocates the
    /// nonce so it can hand a failed one back for reuse.
    fn sign_transaction(
        &mut self,
        request: &KuruTransactionRequest,
        nonce: u64,
    ) -> Result<SignedTransaction, KuruClientError> {
        let gas_limit = request.gas_limit;
        let (max_fee_per_gas, max_priority_fee_per_gas) = self.fees.current();
        let to = parse_evm_address("transaction.to", &request.to)?;
        let transaction = Eip1559Transaction {
            chain_id: self.chain_id,
            nonce,
            max_priority_fee_per_gas,
            max_fee_per_gas,
            gas_limit,
            to,
            value: request.value,
            data: request.data.clone(),
        };
        let raw = self.signer.sign_eip1559(&transaction)?;
        Ok(SignedTransaction::new(raw, nonce, gas_limit))
    }
}

struct KuruRpcReceiptClient {
    rpc: JsonRpc,
    poll_limit: usize,
    /// Charged for each transaction whose receipt this client finds.
    gas_spent: GasSpent,
}

impl KuruRpcReceiptClient {
    fn new(rpc: JsonRpc, poll_limit: usize, gas_spent: GasSpent) -> Self {
        Self {
            rpc,
            poll_limit: poll_limit.max(1),
            gas_spent,
        }
    }

    /// Whether `sent`'s account has not used its nonce yet, so the transaction
    /// can still land; `None` when the read fails.
    fn nonce_unused(&self, sent: &SentNonce) -> Option<bool> {
        self.rpc
            .hex_u64("eth_getTransactionCount", json!([sent.from, "latest"]))
            .ok()
            .map(|used| used <= sent.nonce)
    }

    fn poll_limit(&self) -> usize {
        self.poll_limit
    }

    fn transaction_receipt(
        &self,
        tx_hash: &str,
        receipt_poll_start_ts: Timestamp,
    ) -> Result<Option<KuruTransactionReceipt>, KuruClientError> {
        let receipt = self
            .rpc
            .nullable::<KuruRpcTransactionReceipt>("eth_getTransactionReceipt", json!([tx_hash]))?;
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        let answer_observed_ts = now_timestamp_ns();
        let block_number = receipt
            .block_number
            .as_deref()
            .map(parse_hex_u64)
            .transpose()?;
        // The events wait on this, so read the block time from the logs where
        // the node puts it there: a block lookup is a second round trip.
        let block_ts = match receipt.log_block_timestamp_ns()? {
            Some(ts) => Some(ts),
            None => self.block_timestamp_ns(receipt.block_number.as_deref())?,
        };
        Ok(Some(receipt.into_kuru_receipt(
            receipt_poll_start_ts,
            answer_observed_ts,
            block_number,
            block_ts,
        )))
    }

    fn block_timestamp_ns(
        &self,
        block_number: Option<&str>,
    ) -> Result<Option<Timestamp>, KuruClientError> {
        let Some(block_number) = block_number else {
            return Ok(None);
        };
        let Some(block) = self
            .rpc
            .nullable::<KuruRpcBlock>("eth_getBlockByNumber", json!([block_number, false]))?
        else {
            return Ok(None);
        };
        let seconds = parse_hex_u64(&block.timestamp)?;
        Ok(seconds.checked_mul(1_000_000_000))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KuruRpcTransactionReceipt {
    transaction_hash: String,
    status: String,
    #[serde(rename = "blockNumber")]
    block_number: Option<String>,
    logs: Vec<KuruRpcLog>,
    effective_gas_price: Option<String>,
}

#[derive(Deserialize)]
struct KuruRpcBlock {
    timestamp: String,
}

impl KuruRpcTransactionReceipt {
    /// The block time a log carries as `blockTimestamp`, as Monad's nodes
    /// write it; `None` when no log has one, as on a receipt with no logs.
    fn log_block_timestamp_ns(&self) -> Result<Option<Timestamp>, KuruClientError> {
        let Some(hex) = self
            .logs
            .iter()
            .find_map(|log| log.block_timestamp.as_deref())
        else {
            return Ok(None);
        };
        let seconds = parse_hex_u64(hex)?;
        Ok(seconds.checked_mul(1_000_000_000))
    }

    fn into_kuru_receipt(
        self,
        receipt_poll_start_ts: Timestamp,
        answer_observed_ts: Timestamp,
        block_number: Option<u64>,
        block_ts: Option<Timestamp>,
    ) -> KuruTransactionReceipt {
        KuruTransactionReceipt {
            tx_hash: self.transaction_hash,
            timestamp: answer_observed_ts,
            receipt_poll_start_ts,
            block_number,
            block_ts,
            success: self.status == "0x1",
            effective_gas_price: self.effective_gas_price,
            logs: self
                .logs
                .into_iter()
                .map(|log| KuruTransactionLog {
                    address: log.address,
                    topic0: log.topics.first().cloned().unwrap_or_default(),
                    data: decode_hex_data(&log.data).unwrap_or_default(),
                    log_index: log.log_index,
                })
                .collect(),
        }
    }
}

#[derive(Deserialize)]
struct KuruRpcLog {
    address: String,
    topics: Vec<String>,
    data: String,
    #[serde(rename = "logIndex")]
    log_index: Option<String>,
    #[serde(rename = "blockTimestamp")]
    block_timestamp: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingKuruTransaction {
    internal_order_id: InternalOrderId,
    action: KuruOnchainAction,
    side: Option<Side>,
    /// The cancel and submit legs of a `BatchUpdate`; empty otherwise.
    batch: Vec<PendingKuruTransaction>,
    /// What a KURU2 leg asked of its slot; `None` on a batch, whose legs
    /// carry theirs.
    kuru2: Option<v2::Kuru2Leg>,
}

impl PendingKuruTransaction {
    /// Every order this transaction acts on.
    fn internal_order_ids(&self) -> Vec<InternalOrderId> {
        if self.batch.is_empty() {
            return vec![self.internal_order_id.clone()];
        }
        self.batch
            .iter()
            .map(|leg| leg.internal_order_id.clone())
            .collect()
    }

    fn rejected(
        &self,
        timestamp: Timestamp,
        reason: RejectReason,
        transaction_hash: String,
    ) -> KuruOrderEvent {
        self.rejected_in(timestamp, reason, Some(transaction_hash))
    }

    /// [`Self::rejected`], by a transaction if there was one.
    fn rejected_in(
        &self,
        timestamp: Timestamp,
        reason: RejectReason,
        transaction_hash: Option<String>,
    ) -> KuruOrderEvent {
        match self.action {
            KuruOnchainAction::Cancel => KuruOrderEvent::CancelRejected {
                timestamp,
                internal_order_id: self.internal_order_id.clone(),
                reason,
                transaction_hash,
            },
            KuruOnchainAction::SubmitLimit
            | KuruOnchainAction::SubmitIoc
            | KuruOnchainAction::BatchUpdate { .. } => KuruOrderEvent::Rejected {
                timestamp,
                internal_order_id: self.internal_order_id.clone(),
                reason,
                transaction_hash,
            },
        }
    }
}

fn scale_to_raw_u128(field: &str, value: f64, precision: u128) -> Result<u128, KuruClientError> {
    if !value.is_finite() || value <= 0.0 {
        return Err(KuruClientError::new(format!(
            "{field} must be positive and finite; got {value}"
        )));
    }
    if precision == 0 {
        return Err(KuruClientError::new(format!(
            "{field} precision must be positive"
        )));
    }
    let scaled = value * precision as f64;
    if !scaled.is_finite() || scaled > u128::MAX as f64 {
        return Err(KuruClientError::new(format!(
            "{field} exceeds uint128: {scaled}"
        )));
    }
    // Within float noise of a whole unit, take that unit; otherwise round
    // down. Adding the tolerance before flooring instead would round up by
    // whole units once it exceeds one, as it does past 1e12 raw units.
    let nearest = scaled.round();
    let tolerance = 1e-9_f64.max(scaled.abs() * 1e-12);
    if (scaled - nearest).abs() <= tolerance {
        Ok(nearest as u128)
    } else {
        Ok(scaled.floor() as u128)
    }
}

fn ensure_u40(field: &str, value: u64) -> Result<(), KuruClientError> {
    if value > (1u64 << 40) - 1 {
        return Err(KuruClientError::new(format!(
            "{field} exceeds uint40: {value}"
        )));
    }
    Ok(())
}

fn ensure_u96(field: &str, value: u128) -> Result<(), KuruClientError> {
    if value > (1u128 << 96) - 1 {
        return Err(KuruClientError::new(format!(
            "{field} exceeds uint96: {value}"
        )));
    }
    Ok(())
}

fn parse_kuru_order_id(venue_order_id: &VenueOrderId) -> Result<u64, KuruClientError> {
    let value = venue_order_id.as_str().parse::<u64>().map_err(|error| {
        KuruClientError::new(format!(
            "Kuru venue_order_id must be numeric, got {}: {error}",
            venue_order_id.as_str()
        ))
    })?;
    ensure_u40("venue_order_id", value)?;
    Ok(value)
}

fn optional_env_u64(name: &str) -> Result<Option<u64>, KuruClientError> {
    optional_env_parse(name, |value| {
        value
            .parse::<u64>()
            .map_err(|error| KuruClientError::new(format!("{name} must be u64: {error}")))
    })
}

fn optional_env_usize(name: &str) -> Result<Option<usize>, KuruClientError> {
    optional_env_parse(name, |value| {
        value
            .parse::<usize>()
            .map_err(|error| KuruClientError::new(format!("{name} must be usize: {error}")))
    })
}

fn optional_env_parse<T>(
    name: &str,
    parse: impl FnOnce(String) -> Result<T, KuruClientError>,
) -> Result<Option<T>, KuruClientError> {
    match env::var(name) {
        Ok(value) if value.trim().is_empty() => Ok(None),
        Ok(value) => Ok(Some(parse(value)?)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(KuruClientError::new(format!(
            "{name} is not valid UTF-8: {error}"
        ))),
    }
}

fn now_timestamp_ns() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

pub struct KuruExecutionVenue<C> {
    client: C,
    market: KuruMarket,
    pending_events: VecDeque<OrderEvent>,
}

impl<C> KuruExecutionVenue<C> {
    pub fn new(client: C, market: KuruMarket) -> Self {
        Self {
            client,
            market,
            pending_events: VecDeque::new(),
        }
    }

    pub fn market(&self) -> &KuruMarket {
        &self.market
    }

    pub fn client(&self) -> &C {
        &self.client
    }

    pub fn client_mut(&mut self) -> &mut C {
        &mut self.client
    }

    pub fn into_inner(self) -> C {
        self.client
    }
}

impl<C: KuruExecutionClient> ExecutionVenue for KuruExecutionVenue<C> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        match (request.order_type, request.time_in_force) {
            (OrderType::Limit, TimeInForce::Gtc) => {
                let request = to_kuru_limit_order(&request, &self.market).map_err(request_error)?;
                self.client.submit_limit(request).map_err(client_error)
            }
            (OrderType::Ioc, TimeInForce::Ioc) => {
                let request = to_kuru_ioc_order(&request, &self.market).map_err(request_error)?;
                self.client.submit_ioc(request).map_err(client_error)
            }
            (order_type, time_in_force) => {
                Err(request_error(KuruRequestError::UnsupportedSubmitShape {
                    order_type,
                    time_in_force,
                }))
            }
        }
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        let request = to_kuru_cancel_order(&request, &self.market).map_err(request_error)?;
        self.client.cancel_order(request).map_err(client_error)
    }

    /// Kuru has no modify: a replace goes out as its cancel and its submit,
    /// batched into one packed call when both can be.
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        // Validate before splitting a replace so its parent stays live on error.
        for request in requests {
            request.validate_post_only()?;
        }
        let mut sent_internal_order_ids = Vec::new();
        let result = (|| {
            for call in batch::plan_calls(requests) {
                match call {
                    batch::Kuru2Call::Packed(side_requests) => {
                        let (cancels, submits) = batch::batch_parts(&side_requests, &self.market)
                            .map_err(request_error)?;
                        if let Err(error) = self.client.batch_update(cancels, submits) {
                            sent_internal_order_ids.extend(error.sent_internal_order_ids);
                            return Err(client_error(error.error));
                        }
                        sent_internal_order_ids.extend(
                            side_requests
                                .iter()
                                .map(|request| request.internal_order_id().clone()),
                        );
                    }
                    batch::Kuru2Call::Single(request) => {
                        let id = request.internal_order_id().clone();
                        self.send(request)?;
                        sent_internal_order_ids.push(id);
                    }
                }
            }
            Ok(())
        })();
        result.map_err(|error| BatchSendError {
            error,
            sent_internal_order_ids,
        })
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.poll_with_timing()
            .into_iter()
            .map(|timed_event| timed_event.event)
            .collect()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        let pending_events = self.pending_events.drain(..).map(TimedOrderEvent::untimed);
        let client_events = self
            .client
            .poll_events_with_timing()
            .into_iter()
            .map(|timed_event| {
                TimedOrderEvent::new(OrderEvent::from(timed_event.event), timed_event.timing)
            });
        pending_events.chain(client_events).collect()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.client.defers_action_records_until_timing()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.client.poll_action_lifecycle_timestamps()
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.client.check_health().map_err(client_error)
    }
}

pub fn to_kuru_limit_order(
    request: &SubmitOrderRequest,
    market: &KuruMarket,
) -> Result<KuruLimitOrderRequest, KuruRequestError> {
    ensure_market_instrument(&request.instrument, market)?;
    ensure_positive("price", request.price)?;
    ensure_positive("size", request.quantity)?;

    if request.order_type != OrderType::Limit || request.time_in_force != TimeInForce::Gtc {
        return Err(KuruRequestError::UnsupportedSubmitShape {
            order_type: request.order_type,
            time_in_force: request.time_in_force,
        });
    }

    Ok(KuruLimitOrderRequest {
        timestamp: request.timestamp,
        internal_order_id: request.internal_order_id.clone(),
        instrument: request.instrument.clone(),
        market_address: market.market_address.clone(),
        side: request.side,
        is_buy: side_to_is_buy(request.side),
        price: request.price,
        size: request.quantity,
        post_only: request.post_only,
        reference_price: request.reference_price,
    })
}

pub fn to_kuru_ioc_order(
    request: &SubmitOrderRequest,
    market: &KuruMarket,
) -> Result<KuruIocOrderRequest, KuruRequestError> {
    ensure_market_instrument(&request.instrument, market)?;
    ensure_positive("limit_price", request.price)?;
    ensure_positive("base_quantity", request.quantity)?;

    request
        .validate_post_only()
        .map_err(|_| KuruRequestError::PostOnlyIoc)?;
    if request.order_type != OrderType::Ioc || request.time_in_force != TimeInForce::Ioc {
        return Err(KuruRequestError::UnsupportedSubmitShape {
            order_type: request.order_type,
            time_in_force: request.time_in_force,
        });
    }

    Ok(KuruIocOrderRequest {
        timestamp: request.timestamp,
        internal_order_id: request.internal_order_id.clone(),
        instrument: request.instrument.clone(),
        market_address: market.market_address.clone(),
        side: request.side,
        is_buy: side_to_is_buy(request.side),
        limit_price: request.price,
        base_quantity: request.quantity,
        reference_price: request.reference_price,
    })
}

pub fn to_kuru_cancel_order(
    request: &CancelOrderRequest,
    market: &KuruMarket,
) -> Result<KuruCancelOrderRequest, KuruRequestError> {
    ensure_market_instrument(&request.instrument, market)?;
    let venue_order_id =
        request
            .venue_order_id
            .clone()
            .ok_or_else(|| KuruRequestError::MissingVenueOrderId {
                internal_order_id: request.internal_order_id.clone(),
            })?;

    Ok(KuruCancelOrderRequest {
        timestamp: request.timestamp,
        internal_order_id: request.internal_order_id.clone(),
        venue_order_id,
        instrument: request.instrument.clone(),
        market_address: market.market_address.clone(),
        side: request.side,
        is_buy: side_to_is_buy(request.side),
    })
}

pub fn side_to_is_buy(side: Side) -> bool {
    side == Side::Buy
}

pub fn is_buy_to_side(is_buy: bool) -> Side {
    if is_buy { Side::Buy } else { Side::Sell }
}

fn ensure_market_instrument(
    instrument: &InstrumentId,
    market: &KuruMarket,
) -> Result<(), KuruRequestError> {
    if instrument == &market.instrument {
        Ok(())
    } else {
        Err(KuruRequestError::UnsupportedInstrument {
            expected: market.instrument.clone(),
            actual: instrument.clone(),
        })
    }
}

fn ensure_positive(field: &'static str, value: f64) -> Result<(), KuruRequestError> {
    if value.is_finite() && value > 0.0 {
        Ok(())
    } else {
        Err(KuruRequestError::InvalidQuantity { field, value })
    }
}

fn request_error(error: KuruRequestError) -> ExecutionError {
    ExecutionError::new(error.to_string())
}

fn client_error(error: KuruClientError) -> ExecutionError {
    ExecutionError::new(format!("Kuru client error: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_debug_never_shows_the_key_or_the_rpc_path() {
        let key = "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
        let config =
            KuruRpcTransactionClientConfig::new("https://rpc.example.com/v2/PROVIDERAPIKEY", key)
                .with_chain_id(143);
        let debug = format!("{config:?}");
        assert!(!debug.contains(&key[..8]), "{debug}");
        assert!(!debug.contains(&key[40..]), "{debug}");
        assert!(!debug.contains("PROVIDERAPIKEY"), "{debug}");
        assert!(debug.contains("<redacted, 64 chars>"), "{debug}");
        assert!(debug.contains("https://rpc.example.com"), "{debug}");
        assert!(debug.contains("chain_id: Some(143)"), "{debug}");
        let pretty = format!("{config:#?}");
        assert!(!pretty.contains(&key[..8]), "{pretty}");
    }

    #[derive(Clone, Debug, PartialEq)]
    enum KuruCall {
        SubmitLimit(KuruLimitOrderRequest),
        SubmitIoc(KuruIocOrderRequest),
        Cancel(KuruCancelOrderRequest),
        BatchUpdate(Vec<KuruCancelOrderRequest>, Vec<KuruLimitOrderRequest>),
    }

    #[test]
    fn scale_to_raw_u128_never_rounds_up_by_whole_units() {
        // 800 MON at KURU2's size precision of 1e10 is 8e12 raw units, where
        // a relative tolerance is 8 units: the order must still be exactly
        // 8e12, or its fill exceeds the order the strategy placed.
        assert_eq!(
            scale_to_raw_u128("size", 800.0, 10_000_000_000).unwrap(),
            8_000_000_000_000
        );
        assert_eq!(
            scale_to_raw_u128("size", 123_456.789, 10_000_000_000).unwrap(),
            1_234_567_890_000_000
        );
        // Float noise just below a whole unit still lands on it.
        assert_eq!(scale_to_raw_u128("size", 0.1 + 0.2, 10).unwrap(), 3);
        // A real fraction of a unit rounds down.
        assert_eq!(scale_to_raw_u128("size", 2.675, 100).unwrap(), 267);
        assert_eq!(
            scale_to_raw_u128("size", 1.0000001, 1_000_000).unwrap(),
            1_000_000
        );
        assert_eq!(scale_to_raw_u128("size", 1.9999, 1).unwrap(), 1);
    }

    fn expiring_pending(deadline: Instant) -> PendingSubmittedKuruTransaction {
        PendingSubmittedKuruTransaction {
            pending: PendingKuruTransaction {
                internal_order_id: InternalOrderId::from("c1"),
                action: KuruOnchainAction::SubmitLimit,
                side: Some(Side::Buy),
                batch: Vec::new(),
                kuru2: None,
            },
            action_timing: ActionLifecycleTimestamps::default(),
            action_timing_sent: false,
            tracked_at: Instant::now(),
            logged_poll_error: false,
            poll_deadline: deadline,
            last_deadline: deadline,
            nonce: None,
            gas_limit: 0,
            settled: SettleSignal::default(),
            intent: None,
        }
    }

    #[test]
    fn unconfirmed_receipts_requeue_until_the_deadline_then_report_a_fatal() {
        let (fatal_tx, fatal_rx) = live_wake::channel();
        let mut pending_by_hash = BTreeMap::new();
        let mut pending_hashes = VecDeque::new();
        pending_by_hash.insert(
            "0xaa".to_owned(),
            expiring_pending(Instant::now() + Duration::from_secs(30)),
        );

        retry_or_expire(
            "0xaa".to_owned(),
            None,
            |_| panic!("not past its deadline: no nonce read"),
            &mut pending_by_hash,
            &mut pending_hashes,
            &fatal_tx,
        );
        assert_eq!(pending_hashes.pop_front().as_deref(), Some("0xaa"));
        assert!(pending_by_hash.contains_key("0xaa"));
        assert!(fatal_rx.try_recv().is_err());

        // A transaction that never lands must surface rather than poll forever.
        pending_by_hash.insert("0xaa".to_owned(), expiring_pending(Instant::now()));
        retry_or_expire(
            "0xaa".to_owned(),
            Some(KuruClientError::new("connection refused")),
            |_| None,
            &mut pending_by_hash,
            &mut pending_hashes,
            &fatal_tx,
        );
        assert!(pending_hashes.is_empty());
        assert!(pending_by_hash.is_empty());
        let fatal = fatal_rx.try_recv().unwrap().to_string();
        assert!(fatal.contains("0xaa"), "{fatal}");
        assert!(fatal.contains("connection refused"), "{fatal}");
    }

    /// A direct send past its deadline whose nonce the account has not used can
    /// still land, so it is polled on until its last deadline; one whose nonce
    /// is used, or whose nonce cannot be read, is reported as before.
    #[test]
    fn an_unconfirmed_direct_send_with_an_unused_nonce_is_polled_on() {
        let (fatal_tx, fatal_rx) = live_wake::channel();
        let mut pending_by_hash = BTreeMap::new();
        let mut pending_hashes = VecDeque::new();
        let sent = SentNonce {
            from: "0x01".to_owned(),
            nonce: 34_483,
        };
        let direct = |last_deadline: Instant| PendingSubmittedKuruTransaction {
            last_deadline,
            nonce: Some(sent.clone()),
            ..expiring_pending(Instant::now())
        };

        pending_by_hash.insert(
            "0xaa".to_owned(),
            direct(Instant::now() + Duration::from_secs(300)),
        );
        retry_or_expire(
            "0xaa".to_owned(),
            None,
            |nonce| {
                assert_eq!(nonce, &sent);
                Some(true)
            },
            &mut pending_by_hash,
            &mut pending_hashes,
            &fatal_tx,
        );
        assert_eq!(pending_hashes.pop_front().as_deref(), Some("0xaa"));
        assert!(pending_by_hash["0xaa"].poll_deadline > Instant::now());
        assert!(fatal_rx.try_recv().is_err());

        // Its nonce is used (by it, landing, or by a replacement), or can't be
        // read, or the last deadline passed: reported, as before.
        for (nonce_unused, last_deadline) in [
            (Some(false), Instant::now() + Duration::from_secs(300)),
            (None, Instant::now() + Duration::from_secs(300)),
            (Some(true), Instant::now()),
        ] {
            pending_by_hash.insert("0xaa".to_owned(), direct(last_deadline));
            retry_or_expire(
                "0xaa".to_owned(),
                None,
                |_| nonce_unused,
                &mut pending_by_hash,
                &mut pending_hashes,
                &fatal_tx,
            );
            assert!(pending_hashes.is_empty());
            assert!(pending_by_hash.is_empty());
            assert!(
                fatal_rx
                    .try_recv()
                    .unwrap()
                    .to_string()
                    .contains("unconfirmed")
            );
        }
    }

    /// A Relay send past its deadline is not a fatal: its key's worker is told
    /// to settle it from the chain, since Relay can schedule a transaction
    /// that is dropped or replaced and never lands.
    #[test]
    fn a_relay_send_without_a_receipt_is_handed_back_to_be_settled_from_the_chain() {
        let (fatal_tx, fatal_rx) = live_wake::channel();
        let (settled_tx, settled_rx) = mpsc::channel();
        let mut pending_by_hash = BTreeMap::new();
        let mut pending_hashes = VecDeque::new();
        pending_by_hash.insert(
            "0xaa".to_owned(),
            PendingSubmittedKuruTransaction {
                last_deadline: Instant::now() + Duration::from_secs(300),
                settled: SettleSignal(Some(settled_tx)),
                intent: Some(v2::SentIntent {
                    wallet: "0x01".to_owned(),
                    header: v2::IntentHeader {
                        account_id: 7,
                        market: [0; 20],
                        auth_nonce: 3,
                        nonce: 41,
                        deadline: 0,
                        client_order_id: [0; 32],
                    },
                }),
                ..expiring_pending(Instant::now())
            },
        );

        retry_or_expire(
            "0xaa".to_owned(),
            None,
            |_| panic!("a Relay send has no nonce to read"),
            &mut pending_by_hash,
            &mut pending_hashes,
            &fatal_tx,
        );

        assert!(pending_hashes.is_empty());
        assert!(pending_by_hash.is_empty());
        assert!(fatal_rx.try_recv().is_err());
        assert_eq!(
            settled_rx.try_recv().unwrap(),
            Settled::NoReceipt {
                tx_hash: "0xaa".to_owned(),
                detail: "no receipt".to_owned(),
            }
        );
    }

    #[derive(Default)]
    struct FakeKuruClient {
        calls: Vec<KuruCall>,
        events: VecDeque<KuruOrderEvent>,
        next_error: Option<KuruClientError>,
        health_error: Option<KuruClientError>,
    }

    impl FakeKuruClient {
        fn push_event(&mut self, event: KuruOrderEvent) {
            self.events.push_back(event);
        }
    }

    impl KuruExecutionClient for FakeKuruClient {
        fn submit_limit(&mut self, request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::SubmitLimit(request));
            self.next_error.take().map_or(Ok(()), Err)
        }

        fn submit_ioc(&mut self, request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::SubmitIoc(request));
            self.next_error.take().map_or(Ok(()), Err)
        }

        fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
            self.calls.push(KuruCall::Cancel(request));
            self.next_error.take().map_or(Ok(()), Err)
        }

        fn batch_update(
            &mut self,
            cancels: Vec<KuruCancelOrderRequest>,
            submits: Vec<KuruLimitOrderRequest>,
        ) -> Result<(), BatchSendError<KuruClientError>> {
            self.calls.push(KuruCall::BatchUpdate(cancels, submits));
            self.next_error
                .take()
                .map_or(Ok(()), |error| Err(error.into()))
        }

        fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
            self.events.drain(..).collect()
        }

        fn check_health(&mut self) -> Result<(), KuruClientError> {
            self.health_error.take().map_or(Ok(()), Err)
        }
    }

    #[test]
    fn limit_submit_maps_to_kuru_request_carrying_post_only() {
        for post_only in [false, true] {
            let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());
            let mut request = limit_submit(Side::Buy);
            request.post_only = post_only;

            venue.submit(request).unwrap();

            assert_eq!(
                venue.client().calls,
                vec![KuruCall::SubmitLimit(KuruLimitOrderRequest {
                    timestamp: 100,
                    internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
                    instrument: InstrumentId::from("KURU2.MONUSDC"),
                    market_address: "0xmarket".to_owned(),
                    side: Side::Buy,
                    is_buy: true,
                    price: 99.5,
                    size: 10.0,
                    post_only,
                    reference_price: None,
                })]
            );
        }
    }

    #[test]
    fn ioc_orders_carry_their_side_price_and_base_quantity() {
        let market = market();
        for (side, is_buy) in [(Side::Buy, true), (Side::Sell, false)] {
            let request = SubmitOrderRequest {
                timestamp: 100,
                internal_order_id: InternalOrderId::from("Strategy:s|Aggressor:a|buy|1"),
                actor_id: monte_core::ActorId::from("Aggressor:a"),
                instrument: InstrumentId::from("KURU2.MONUSDC"),
                side,
                order_type: OrderType::Ioc,
                time_in_force: TimeInForce::Ioc,
                price: 100.0,
                quantity: 2.5,
                post_only: false,
                reference_price: None,
            };

            let kuru = to_kuru_ioc_order(&request, &market).unwrap();

            assert_eq!(
                (kuru.side, kuru.is_buy, kuru.limit_price, kuru.base_quantity),
                (side, is_buy, 100.0, 2.5)
            );
        }
    }

    #[test]
    fn cancel_submit_requires_venue_order_id() {
        let market = market();
        let request = CancelOrderRequest {
            timestamp: 200,
            internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
            venue_order_id: None,
            actor_id: monte_core::ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            side: Side::Buy,
        };

        assert_eq!(
            to_kuru_cancel_order(&request, &market).unwrap_err(),
            KuruRequestError::MissingVenueOrderId {
                internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1")
            }
        );
    }

    #[test]
    fn cancel_submit_maps_venue_order_id_to_kuru_cancel() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);

        venue
            .cancel(CancelOrderRequest {
                timestamp: 200,
                internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|sell|1"),
                venue_order_id: Some(VenueOrderId::from("11560335")),
                actor_id: monte_core::ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU2.MONUSDC"),
                side: Side::Sell,
            })
            .unwrap();

        assert_eq!(
            venue.client().calls,
            vec![KuruCall::Cancel(KuruCancelOrderRequest {
                timestamp: 200,
                internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|sell|1"),
                venue_order_id: VenueOrderId::from("11560335"),
                instrument: InstrumentId::from("KURU2.MONUSDC"),
                market_address: "0xmarket".to_owned(),
                side: Side::Sell,
                is_buy: false,
            })]
        );
    }

    fn requote(side: Side, post_only: bool) -> Vec<OrderRequest> {
        vec![
            OrderRequest::Cancel(CancelOrderRequest {
                timestamp: 200,
                internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|old|1"),
                venue_order_id: Some(VenueOrderId::from("11560335")),
                actor_id: monte_core::ActorId::from("Quoter:q"),
                instrument: InstrumentId::from("KURU2.MONUSDC"),
                side,
            }),
            OrderRequest::Submit(SubmitOrderRequest {
                post_only,
                ..limit_submit(side)
            }),
        ]
    }

    #[test]
    fn venue_sends_each_side_of_a_post_only_requote_as_one_batch_update() {
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());

        let mut cycle = requote(Side::Sell, true);
        cycle.extend(requote(Side::Buy, true));
        venue.send_batch(&cycle).unwrap();

        // One batch per side, so a crossing replacement cannot undo the other
        // side's cancel.
        let sides: Vec<(usize, bool)> = venue
            .client()
            .calls
            .iter()
            .map(|call| match call {
                KuruCall::BatchUpdate(cancels, submits) => {
                    (cancels.len() + submits.len(), submits[0].is_buy)
                }
                other => panic!("expected a batch, got {other:?}"),
            })
            .collect();
        // In the strategy's order: sell first, then buy.
        assert_eq!(sides, [(2, false), (2, true)]);
    }

    #[test]
    fn failed_second_side_reports_both_ids_from_first_atomic_batch() {
        let client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(10.0),
                max_quote_notional: None,
            },
        );
        let mut venue = KuruExecutionVenue::new(client, market());
        let mut cycle = requote(Side::Buy, true);
        cycle.extend(requote(Side::Sell, true));
        for (index, request) in cycle.iter_mut().enumerate() {
            match request {
                OrderRequest::Cancel(cancel) => {
                    cancel.internal_order_id = format!("order-{index}").into()
                }
                OrderRequest::Submit(submit) => {
                    submit.internal_order_id = format!("order-{index}").into();
                    submit.quantity = if submit.side == Side::Buy { 1.0 } else { 20.0 };
                }
                _ => unreachable!(),
            }
        }
        cycle.swap(1, 2);
        let error = venue.send_batch(&cycle).unwrap_err();
        assert_eq!(
            error.sent_internal_order_ids,
            vec![
                InternalOrderId::from("order-0"),
                InternalOrderId::from("order-1")
            ]
        );
        assert!(matches!(
            venue.client().inner().calls.as_slice(),
            [KuruCall::BatchUpdate(_, _)]
        ));
    }

    #[test]
    fn venue_sends_a_taker_requote_one_request_at_a_time() {
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());

        venue.send_batch(&requote(Side::Sell, false)).unwrap();

        assert!(matches!(
            venue.client().calls.as_slice(),
            [KuruCall::Cancel(_), KuruCall::SubmitLimit(_)]
        ));
    }

    #[test]
    fn venue_keeps_the_strategy_order_when_a_cycle_can_trade() {
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());
        let mut cycle = requote(Side::Sell, true);
        cycle.insert(
            1,
            OrderRequest::Submit(SubmitOrderRequest {
                order_type: OrderType::Ioc,
                time_in_force: TimeInForce::Ioc,
                ..limit_submit(Side::Buy)
            }),
        );

        venue.send_batch(&cycle).unwrap();

        // Cancel our ask before the IOC buy that could otherwise trade with it.
        assert!(matches!(
            venue.client().calls.as_slice(),
            [
                KuruCall::Cancel(_),
                KuruCall::SubmitIoc(_),
                KuruCall::SubmitLimit(_)
            ]
        ));
    }

    #[test]
    fn guarded_client_checks_every_batched_submit_before_inner_call() {
        let market = market();
        let submit = to_kuru_limit_order(&limit_submit(Side::Buy), &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(9.0),
                max_quote_notional: None,
            },
        );

        let error = client.batch_update(Vec::new(), vec![submit]).unwrap_err();

        assert!(error.error.message().contains("exceeds max_base_quantity"));
        assert!(error.sent_internal_order_ids.is_empty());
        assert!(client.inner().calls.is_empty());
    }

    fn replace(side: Side, post_only: bool) -> OrderRequest {
        let [OrderRequest::Cancel(cancel), OrderRequest::Submit(submit)] =
            <[OrderRequest; 2]>::try_from(requote(side, post_only)).unwrap()
        else {
            unreachable!()
        };
        OrderRequest::Replace(monte_execution::ReplaceOrderRequest { cancel, submit })
    }

    #[test]
    fn post_only_ioc_replace_does_not_cancel_the_parent() {
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());
        let OrderRequest::Replace(mut replacement) = replace(Side::Sell, true) else {
            unreachable!()
        };
        replacement.submit.order_type = OrderType::Ioc;
        replacement.submit.time_in_force = TimeInForce::Ioc;

        assert!(matches!(
            to_kuru_ioc_order(&replacement.submit, &market()),
            Err(KuruRequestError::PostOnlyIoc)
        ));
        let error = venue
            .send_batch(&[OrderRequest::Replace(replacement)])
            .unwrap_err();
        assert!(error.sent_internal_order_ids.is_empty());
        assert!(venue.client().calls.is_empty());
    }

    #[test]
    fn venue_sends_a_post_only_replace_as_one_batch_update() {
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market());

        venue.send_batch(&[replace(Side::Sell, true)]).unwrap();

        // Kuru has no modify: the parent's cancel and the new order go out in
        // one atomic batch.
        let [KuruCall::BatchUpdate(cancels, submits)] = venue.client().calls.as_slice() else {
            panic!("expected one batch, got {:?}", venue.client().calls);
        };
        assert_eq!(cancels[0].venue_order_id, VenueOrderId::from("11560335"));
        assert_eq!(
            submits[0].internal_order_id,
            limit_submit(Side::Sell).internal_order_id
        );
    }

    #[test]
    fn poll_normalizes_kuru_order_events() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);
        venue.client_mut().push_event(KuruOrderEvent::Accepted {
            timestamp: 101,
            internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
            venue_order_id: VenueOrderId::from("11560335"),
            transaction_hash: None,
        });
        venue.client_mut().push_event(KuruOrderEvent::Filled {
            timestamp: 102,
            internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
            fill_id: "tx-1:0".to_owned(),
            side: Side::Buy,
            price: 99.0,
            quantity: 3.0,
            fee_quote: 0.01,
            transaction_hash: None,
            left_book: false,
        });

        assert_eq!(
            venue.poll(),
            vec![
                OrderEvent::Accepted {
                    timestamp: 101,
                    internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
                    venue_order_id: VenueOrderId::from("11560335"),
                    transaction_hash: None,
                },
                OrderEvent::Filled {
                    timestamp: 102,
                    internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|buy|1"),
                    fill_id: "tx-1:0".to_owned(),
                    liquidity: FillLiquidity::Aggressive,
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 3.0,
                    fee_quote: 0.01,
                    transaction_hash: None,
                    left_book: false,
                }
            ]
        );
        assert!(venue.poll().is_empty());
    }

    #[test]
    fn unsupported_instrument_is_rejected_before_client_call() {
        let market = market();
        let mut venue = KuruExecutionVenue::new(FakeKuruClient::default(), market);
        let mut request = limit_submit(Side::Buy);
        request.instrument = InstrumentId::from("KURU2.OTHER");

        let error = venue.submit(request).unwrap_err();

        assert!(error.message().contains("does not match Kuru market"));
        assert!(venue.client().calls.is_empty());
    }

    #[test]
    fn guarded_client_delegates_order_within_limits() {
        let market = market();
        let request = to_kuru_limit_order(&limit_submit(Side::Buy), &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(10.0),
                max_quote_notional: Some(1_000.0),
            },
        );

        client.submit_limit(request.clone()).unwrap();

        assert_eq!(client.inner().calls, vec![KuruCall::SubmitLimit(request)]);
    }

    #[test]
    fn guarded_client_rejects_limit_order_over_quantity_before_inner_call() {
        let market = market();
        let request = to_kuru_limit_order(&limit_submit(Side::Buy), &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(9.0),
                max_quote_notional: Some(1_000.0),
            },
        );

        let error = client.submit_limit(request).unwrap_err();

        assert!(error.message().contains("exceeds max_base_quantity"));
        assert!(client.inner().calls.is_empty());
    }

    #[test]
    fn guarded_client_rejects_ioc_order_over_quote_notional_before_inner_call() {
        let market = market();
        let request = SubmitOrderRequest {
            timestamp: 100,
            internal_order_id: InternalOrderId::from("Strategy:s|Aggressor:a|buy|1"),
            actor_id: monte_core::ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 500.0,
            quantity: 3.0,
            post_only: false,
            reference_price: None,
        };
        let request = to_kuru_ioc_order(&request, &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(10.0),
                max_quote_notional: Some(1_000.0),
            },
        );

        let error = client.submit_ioc(request).unwrap_err();

        assert!(error.message().contains("exceeds max_quote_notional"));
        assert!(client.inner().calls.is_empty());
    }

    #[test]
    fn guarded_client_rejects_low_priced_sell_using_reference_price() {
        let market = market();
        let ioc_request = SubmitOrderRequest {
            timestamp: 100,
            internal_order_id: InternalOrderId::from("Strategy:s|Aggressor:a|sell|1"),
            actor_id: monte_core::ActorId::from("Aggressor:a"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            side: Side::Sell,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: 0.01,
            quantity: 20.0,
            post_only: false,
            reference_price: Some(100.0),
        };
        let ioc_request = to_kuru_ioc_order(&ioc_request, &market).unwrap();
        let limit_request = SubmitOrderRequest {
            timestamp: 101,
            internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|sell|1"),
            actor_id: monte_core::ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            side: Side::Sell,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 0.01,
            quantity: 20.0,
            post_only: false,
            reference_price: Some(100.0),
        };
        let limit_request = to_kuru_limit_order(&limit_request, &market).unwrap();
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: None,
                max_quote_notional: Some(1_000.0),
            },
        );

        let err = client.submit_ioc(ioc_request).unwrap_err();
        assert!(err.message().contains("exceeds max_quote_notional"));
        let err = client.submit_limit(limit_request.clone()).unwrap_err();
        assert!(err.message().contains("exceeds max_quote_notional"));
        let err = client
            .batch_update(Vec::new(), vec![limit_request])
            .unwrap_err();
        assert!(err.error.message().contains("exceeds max_quote_notional"));
        assert!(client.inner().calls.is_empty());
    }

    #[test]
    fn guarded_client_delegates_cancels() {
        let request = KuruCancelOrderRequest {
            timestamp: 200,
            internal_order_id: InternalOrderId::from("Strategy:s|Quoter:q|sell|1"),
            venue_order_id: VenueOrderId::from("11560335"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            market_address: "0xmarket".to_owned(),
            side: Side::Sell,
            is_buy: false,
        };
        let mut client = GuardedKuruExecutionClient::new(
            FakeKuruClient::default(),
            KuruExecutionLimits {
                max_base_quantity: Some(1.0),
                max_quote_notional: Some(1.0),
            },
        );

        client.cancel_order(request.clone()).unwrap();

        assert_eq!(client.inner().calls, vec![KuruCall::Cancel(request)]);
    }

    #[test]
    fn venue_check_health_delegates_to_kuru_client() {
        let mut client = FakeKuruClient::default();
        client.health_error = Some(KuruClientError::new("send worker failed"));
        let mut venue = KuruExecutionVenue::new(client, market());

        let error = venue.check_health().unwrap_err();

        assert!(error.message().contains("send worker failed"));
    }

    fn market() -> KuruMarket {
        KuruMarket::new("KURU2.MONUSDC", "0xmarket")
    }

    fn limit_submit(side: Side) -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 100,
            internal_order_id: InternalOrderId::from(format!(
                "Strategy:s|Quoter:q|{}|1",
                if side == Side::Buy { "buy" } else { "sell" }
            )),
            actor_id: monte_core::ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU2.MONUSDC"),
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.5,
            quantity: 10.0,
            post_only: false,
            reference_price: None,
        }
    }

    /// A receipt whose logs carry `blockTimestamp` is answered without the
    /// block lookup its events would otherwise wait on; one without falls
    /// back to the lookup.
    #[test]
    fn a_receipt_reads_its_block_time_from_its_logs() {
        use crate::mock_rpc::mock_rpc;
        use serde_json::json;

        let receipt = |block_timestamp: Option<&str>| {
            let mut log = json!({
                "address": "0x01",
                "topics": ["0x02"],
                "data": "0x",
                "logIndex": "0x0",
            });
            if let Some(ts) = block_timestamp {
                log["blockTimestamp"] = json!(ts);
            }
            json!({"result": {
                "transactionHash": "0xa1",
                "status": "0x1",
                "blockNumber": "0x10",
                "logs": [log],
            }})
        };
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionReceipt", receipt(Some("0x6b0625cc"))),
            ("eth_getTransactionReceipt", receipt(None)),
            (
                "eth_getBlockByNumber",
                json!({"result": {"timestamp": "0x2"}}),
            ),
        ]);
        let client =
            KuruRpcReceiptClient::new(JsonRpc::new(url, None).unwrap(), 1, GasSpent::default());

        let from_logs = client.transaction_receipt("0xa1", 7).unwrap().unwrap();
        assert_eq!(from_logs.block_ts, Some(1_795_565_004_000_000_000));
        let looked_up = client.transaction_receipt("0xa1", 7).unwrap().unwrap();
        assert_eq!(looked_up.block_ts, Some(2_000_000_000));
        // Had the first receipt looked its block up, the script would be off
        // by one call and the server would have failed its method check.
        assert_eq!(server.join().unwrap().len(), 3);
    }

    #[test]
    fn receipt_poll_interval_slows_after_fast_window() {
        assert_eq!(
            KURU_ASYNC_RECEIPT_FAST_POLL_WINDOW,
            Duration::from_millis(2_000)
        );
        let now = Instant::now();
        let make_pending = |tracked_at: Instant| PendingSubmittedKuruTransaction {
            pending: PendingKuruTransaction {
                internal_order_id: InternalOrderId::from("o1"),
                action: KuruOnchainAction::SubmitLimit,
                side: Some(Side::Buy),
                batch: Vec::new(),
                kuru2: None,
            },
            action_timing: ActionLifecycleTimestamps::default(),
            action_timing_sent: false,
            tracked_at,
            logged_poll_error: false,
            poll_deadline: tracked_at + KURU_RECEIPT_POLL_TIMEOUT,
            last_deadline: tracked_at
                + KURU_RECEIPT_POLL_TIMEOUT
                + KURU_RECEIPT_UNUSED_NONCE_TIMEOUT,
            nonce: None,
            gas_limit: 0,
            settled: SettleSignal::default(),
            intent: None,
        };

        let mut pending = BTreeMap::new();
        pending.insert("0x1".to_owned(), make_pending(now));
        assert_eq!(
            receipt_poll_sleep_interval(&pending, now),
            KURU_ASYNC_RECEIPT_FAST_POLL_INTERVAL
        );
        // Still inside the fast window past Monad's ~400 ms block time.
        assert_eq!(
            receipt_poll_sleep_interval(&pending, now + Duration::from_millis(500)),
            KURU_ASYNC_RECEIPT_FAST_POLL_INTERVAL
        );
        assert_eq!(
            receipt_poll_sleep_interval(
                &pending,
                now + KURU_ASYNC_RECEIPT_FAST_POLL_WINDOW - Duration::from_millis(1)
            ),
            KURU_ASYNC_RECEIPT_FAST_POLL_INTERVAL
        );
        assert_eq!(
            receipt_poll_sleep_interval(&pending, now + KURU_ASYNC_RECEIPT_FAST_POLL_WINDOW),
            KURU_ASYNC_RECEIPT_POLL_INTERVAL
        );

        // A freshly tracked second hash brings the loop back to the fast interval.
        pending.insert(
            "0x2".to_owned(),
            make_pending(now + KURU_ASYNC_RECEIPT_FAST_POLL_WINDOW),
        );
        assert_eq!(
            receipt_poll_sleep_interval(
                &pending,
                now + KURU_ASYNC_RECEIPT_FAST_POLL_WINDOW + Duration::from_millis(10)
            ),
            KURU_ASYNC_RECEIPT_FAST_POLL_INTERVAL
        );
    }
}
