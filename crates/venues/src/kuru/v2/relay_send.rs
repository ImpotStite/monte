//! KURU2 order entry through Kuru Relay: a trading key signs each call as a
//! wallet intent ([`super::intent`]) and Relay sends it with its own gas.
//!
//! Each trading key keeps at most one intent in flight. A key's intent nonces
//! must land in order (the wallet refuses any at or below the last it ran),
//! and Relay spreads one wallet's transactions over many sponsors, so it does
//! not keep their order. A key's worker therefore waits until the receipt
//! poller has settled its transaction before it takes the next call. With
//! several keys on the account, several calls are in flight at once, one per
//! key, taken from one queue in the order the strategy sent them. Why that
//! is safe across keys is in `docs/architecture/kuru-relay.md`.
//!
//! A send whose reply was lost (a timeout, a dropped connection) or that
//! received a non-resent `REJECTED` or `UNKNOWN` reply may still have been
//! broadcast: the worker waits out its intent's deadline and reads from the
//! chain whether it ran ([`super::lost_intent`]). Permanent `REJECTED`
//! refusals (once confirmed never run), pre-send failures, and unreadable
//! chain checks are fatal but do not stop the worker, so graceful-shutdown
//! cancels still go out, and the shutdown sweep ([`super::shutdown`]) cancels
//! whatever was left resting.

use super::intent::{IntentHeader, WalletIntent};
use super::lost_intent::{LostIntent, intent_ran, ran_in, resolve_lost_intent};
use super::receipt::relayed_intent_failure;
use super::relay::{Login, RelayClient, RelayError, Submitted, base_url, now_ms};
use super::shutdown::SigningGate;
use super::wallet::{AccountCoreReader, Delegation, Deployment};
use super::*;
use crate::evm::abi::encode_call;
use crate::evm::signer::EvmLocalSigner;
use crate::kuru2::views;
use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};

/// Unix seconds an intent stays valid after it is signed. A quote that has not
/// reached Relay in this long is stale anyway.
const DEFAULT_DEADLINE: Duration = Duration::from_secs(10);
/// How many times a `Replace` intent is retried on `CONNECT` or an allowlisted
/// pre-broadcast `REJECTED` code (`RATE_LIMITED`), and the longest wait
/// honored between tries.
const MAX_RETRIES: usize = 3;
const MAX_RETRY_WAIT: Duration = Duration::from_secs(2);
/// How often an idle sender checks its token and socket, so a renewal or a
/// reconnect does not land on the next order's path.
#[cfg(not(test))]
const IDLE_CHECK: Duration = Duration::from_secs(5);
#[cfg(test)]
const IDLE_CHECK: Duration = Duration::from_millis(500);
/// Per chain read when settling a lost reply. Its key sends nothing until the
/// reads finish, so a hung node must fail fast rather than at reqwest's 30 s.
const LOST_INTENT_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// The trading EOA's Relay session and intent state for one KURU2 market.
#[derive(Clone)]
pub(crate) struct Kuru2Relay {
    client: RelayClient,
    chain_id: u64,
    account_id: u64,
    market: [u8; 20],
    account_core: String,
    /// The account root's authorization epoch every intent binds. A signer
    /// grant or revocation advances it, after which intents revert with
    /// `StaleAuthorizationEpoch` until the venue restarts.
    auth_nonce: u128,
    /// The last intent nonce used; the next is greater.
    last_nonce: u64,
    deadline: Duration,
    /// Admits each intent before it is signed; closed for the shutdown sweep.
    gate: SigningGate,
    /// For reading what became of an intent whose Relay reply was lost.
    rpc: JsonRpc,
    /// The header of the intent the last [`Self::submit`] signed, if any.
    signed: Option<IntentHeader>,
    /// Earlier headers signed during the last [`Self::submit`] that were
    /// superseded by a resend; each must be checked on chain after its
    /// deadline so a duplicate execution is fatal.
    superseded: Vec<IntentHeader>,
    /// When the last [`Self::submit`] first had a signed intent to send. A
    /// resend keeps it, so waiting to retry counts as sending. `None` if it
    /// signed nothing.
    send_start_ts: Option<Timestamp>,
}

impl Kuru2Relay {
    /// Check `signer` can trade the account through Relay, read its intent
    /// state, and log in. Read-only on chain.
    pub(crate) fn connect(
        tx_client: &KuruRpcTransactionClient,
        context: &Kuru2Context,
        signer: EvmLocalSigner,
    ) -> Result<Self, KuruClientError> {
        let wallet = signer.address_hex();
        let expected = Deployment::for_chain(tx_client.chain_id)?.trading_wallet;
        if let Some(problem) = Delegation::read(&tx_client.rpc, &wallet)?.problem(&wallet, expected)
        {
            return Err(KuruClientError::new(format!(
                "{problem}, or set venue.order_entry to direct"
            )));
        }
        let account_core = tx_client
            .rpc
            .eth_call(
                &context.market_address,
                &encode_call(views::ACCOUNT_CORE, &[]),
            )?
            .get(12..32)
            .map(|address| format!("0x{}", hex::encode(address)))
            .ok_or_else(|| KuruClientError::new("KURU2 accountCore() returned no address"))?;
        let core = AccountCoreReader {
            rpc: &tx_client.rpc,
            account_core,
        };
        if !core.can_trade(context.account_id, &signer.address())? {
            return Err(KuruClientError::new(format!(
                "trading key {wallet} may not trade KURU2 account {}; grant it TRADE with \
                 kuru2_onboard",
                context.account_id
            )));
        }
        let auth_nonce = core.authorization_epoch(context.account_id)?;
        let last_nonce = tx_client
            .rpc
            .eth_call(&wallet, &function_selector("lastSeenOrderNonce()"))?
            .get(..32)
            .and_then(word_to_u128)
            .ok_or_else(|| KuruClientError::new("KURU2 lastSeenOrderNonce is missing"))?;
        let url = base_url(env::var("KURU_RELAY_URL").ok(), tx_client.chain_id)
            .map_err(KuruClientError::new)?;
        let deadline = optional_env_u64("KURU_RELAY_DEADLINE_SECS")?
            .map_or(DEFAULT_DEADLINE, Duration::from_secs);
        let mut client = RelayClient::new(url, signer, context.account_id, Login::Account)
            .map_err(relay_error)?;
        // Log in and open the socket now, so a refusal stops the start.
        client.keep_alive().map_err(relay_error)?;
        Ok(Self {
            client,
            chain_id: tx_client.chain_id,
            account_id: context.account_id,
            market: parse_evm_address("market", &context.market_address)?,
            account_core: core.account_core,
            auth_nonce,
            last_nonce: u64::try_from(last_nonce).unwrap_or(u64::MAX),
            deadline,
            gate: SigningGate::default(),
            rpc: JsonRpc::new(tx_client.rpc.url(), Some(LOST_INTENT_READ_TIMEOUT))?,
            signed: None,
            superseded: Vec::new(),
            send_start_ts: None,
        })
    }

    /// Sign only what `gate` admits, so every key a run uses stops together.
    pub(super) fn use_gate(&mut self, gate: SigningGate) {
        self.gate = gate;
    }

    /// This key's session for the shutdown sweep, on a gate of its own, with
    /// nonces after `after_nonce`, the last the send workers signed, and the
    /// authorization epoch read again: a grant or revocation may be what
    /// stopped the run.
    pub(super) fn for_sweep(
        &self,
        rpc: &JsonRpc,
        after_nonce: u64,
    ) -> Result<Self, KuruClientError> {
        let core = AccountCoreReader {
            rpc,
            account_core: self.account_core.clone(),
        };
        let mut relay = self.clone();
        relay.auth_nonce = core.authorization_epoch(relay.account_id)?;
        relay.gate = SigningGate::default();
        relay.last_nonce = relay.last_nonce.max(after_nonce);
        relay.signed = None;
        relay.superseded.clear();
        Ok(relay)
    }

    pub(crate) fn wallet(&self) -> String {
        self.client.signer().address_hex()
    }

    /// Strictly increasing, and as close to the clock as that allows: the
    /// wallet refuses a nonce too far ahead of block time.
    fn next_nonce(&mut self) -> u64 {
        self.last_nonce = now_ms().max(self.last_nonce + 1);
        self.last_nonce
    }

    /// Sign `intent` and submit it. Only non-`Batch` intents may be re-signed
    /// and resent, and only on a pre-broadcast failure: `CONNECT`, an HTTP 401
    /// refusing the `/relay/ws` upgrade (once), or an allowlisted pre-broadcast
    /// `REJECTED` code (`RATE_LIMITED`). Every `UNKNOWN` reply (except
    /// `BROADCAST_RESULT_UNKNOWN` with a valid candidate hash) and every
    /// non-allowlisted `REJECTED` reply (including WebSocket
    /// `AUTHENTICATION_FAILED`) is returned for lost-reply chain settlement.
    ///
    /// Every header signed before a resend is kept in `self.superseded` so the
    /// caller can verify on chain after its deadline that it never ran.
    pub(crate) fn submit(
        &mut self,
        intent: &WalletIntent,
        client_order_id: [u8; 32],
    ) -> Result<Submitted, RelayError> {
        self.submit_with_fees(intent, client_order_id, Default::default())
    }

    fn submit_with_fees(
        &mut self,
        intent: &WalletIntent,
        client_order_id: [u8; 32],
        fees: crate::kuru::KuruRelayFees,
    ) -> Result<Submitted, RelayError> {
        self.signed = None;
        self.superseded.clear();
        self.send_start_ts = None;
        let mut renewed = false;
        let mut retries = 0;
        let started = now_ms() / 1000;
        let may_resend = intent.may_resend();
        loop {
            self.signed = None;
            let header = IntentHeader {
                account_id: self.account_id,
                market: self.market,
                auth_nonce: self.auth_nonce,
                nonce: self.next_nonce(),
                deadline: (now_ms() / 1000) + self.deadline.as_secs(),
                client_order_id,
            };
            if !self.gate.admit(header.nonce, header.deadline) {
                return Err(RelayError::signing_closed());
            }
            let payload = intent.signed_payload(self.client.signer(), self.chain_id, &header)?;
            self.signed = Some(header);
            self.send_start_ts.get_or_insert_with(now_timestamp_ns);
            match self
                .client
                .submit_with_fees(intent.relay_method(), &payload, fees)
            {
                Ok(submitted) => return Ok(submitted),
                Err(error) => {
                    if let Some(submitted) = error.unknown_broadcast() {
                        eprintln!("{error}; polling candidate {}", submitted.tx_hash());
                        return Ok(submitted);
                    }
                    // A call this old is stale, as its first intent would be.
                    let expired = now_ms() / 1000 >= started + self.deadline.as_secs();
                    if error.is_authentication() {
                        self.client.drop_session();
                        // Only an HTTP 401 on the /relay/ws upgrade happened
                        // before the signed intent was written. A WebSocket
                        // AUTHENTICATION_FAILED reply may follow a broadcast,
                        // so never resend it.
                        if may_resend && error.is_upgrade_authentication() && !renewed && !expired {
                            renewed = true;
                            continue;
                        }
                        return Err(error);
                    }
                    let can_retry =
                        may_resend && (error.is_connect() || error.is_allowlisted_rejection());
                    if !can_retry || retries >= MAX_RETRIES || expired {
                        return Err(error);
                    }
                    // Only intents that reached Relay (allowlisted REJECTED)
                    // could possibly be broadcast later; CONNECT failures never
                    // wrote bytes on the wire.
                    if error.is_allowlisted_rejection()
                        && let Some(previous) = self.signed.take()
                    {
                        self.superseded.push(previous);
                    }
                    retries += 1;
                    eprintln!("{error}; resending ({retries}/{MAX_RETRIES})");
                    thread::sleep(
                        error
                            .retry_after
                            .unwrap_or(Duration::from_millis(100))
                            .min(MAX_RETRY_WAIT),
                    );
                }
            }
        }
    }

    /// When the last [`Self::submit`]'s last attempt was written to Relay's
    /// socket. `None` if it signed nothing, or that attempt was not written.
    fn send_done_ts(&self) -> Option<Timestamp> {
        self.send_start_ts.and(self.client.written_ts())
    }

    fn keep_session(&mut self) {
        if let Err(error) = self.client.keep_alive() {
            eprintln!("KURU2 Relay login or socket failed while idle: {error}");
        }
    }
}

fn relay_error(error: RelayError) -> KuruClientError {
    KuruClientError::new(error.to_string())
}

/// The reason the orders of an intent that never ran are rejected with.
const NEVER_RAN_REASON: &str = "Relay reply lost; the intent expired without running";
/// The reason when Relay's transaction for it never landed.
pub(super) const NO_RECEIPT_REASON: &str =
    "Relay's transaction for it never landed; the intent expired without running";

/// Why a transaction Relay named for an intent is settled from the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unanswered {
    /// Its receipt succeeded without showing the intent run.
    NotRun,
    /// It had no receipt by its deadline: Relay scheduled it, but it was
    /// dropped or replaced, or has yet to land.
    NoReceipt,
}

/// An intent sent through Relay, with the trading key that signed it. A
/// receipt answers its call only if that key's wallet logged running it
/// ([`super::ran_in`]): Relay names the transaction, and nothing else ties
/// it to the intent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::kuru) struct SentIntent {
    pub(in crate::kuru) wallet: String,
    pub(in crate::kuru) header: IntentHeader,
}

/// What the receipt poller is to answer a call from.
pub(super) struct Track {
    pub(super) tx_hash: String,
    /// Checked against the receipt.
    pub(super) intent: Option<SentIntent>,
    pub(super) never_ran: Option<String>,
    /// The chain showed `intent` run in `tx_hash`, from a finalized block,
    /// so its receipt exists. If the poller still cannot read it, that is a
    /// fatal: settling again would find the same transaction and poll it
    /// forever.
    pub(super) ran_here: bool,
}

/// The fatal for an intent the chain showed run in `tx_hash`, whose receipt
/// the poller still could not read (`detail`).
fn unreadable_receipt(nonce: u64, tx_hash: &str, detail: &str) -> KuruClientError {
    KuruClientError::new(format!(
        "KURU2 Relay intent nonce {nonce} ran in {tx_hash}, but its receipt cannot be read: \
         {detail}"
    ))
}

/// Why an intent is verified on chain after its deadline.
enum UnverifiedKind {
    /// Answered as failed from `named`'s receipt, which does not show it:
    /// a failing intent rolls back its wallet log.
    FailedReceipt { named: String },
    /// Signed on an earlier attempt of a retried call and superseded by a
    /// newer nonce; Relay may still have broadcast it.
    Superseded,
}

struct Unverified {
    intent: SentIntent,
    kind: UnverifiedKind,
}

/// How many times the check of an unverified intent reads the chain before it
/// gives up, and how long it waits between tries.
const VERIFY_TRIES: usize = 3;
#[cfg(not(test))]
const VERIFY_RETRY_WAIT: Duration = Duration::from_secs(1);
#[cfg(test)]
const VERIFY_RETRY_WAIT: Duration = Duration::from_millis(50);

/// Check whether `intent` ran on chain after its deadline, retrying transient
/// RPC failures up to [`VERIFY_TRIES`] times.
fn verify_intent_ran(
    rpc: &JsonRpc,
    intent: &SentIntent,
    label: &str,
) -> Result<Option<String>, KuruClientError> {
    let nonce = intent.header.nonce;
    let mut tries = 0;
    loop {
        tries += 1;
        match intent_ran(rpc, &intent.wallet, &intent.header) {
            Err(error) if tries < VERIFY_TRIES => {
                eprintln!(
                    "KURU2: checking {label} intent nonce {nonce} ({tries}/{VERIFY_TRIES}): \
                     {error}"
                );
                thread::sleep(VERIFY_RETRY_WAIT);
            }
            ran => return ran,
        }
    }
}

/// Check each unverified intent (either answered as failed or superseded by a
/// retry) once it has expired. Until then Relay could still land the signed
/// intent, so the answer is not final, but waiting for that would hold the key
/// for the intent's whole deadline. The key sends on instead: once a later
/// intent of it runs, the wallet refuses this one's nonce.
///
/// An intent that ran after all is always fatal, since its orders or fills are
/// untracked. For a failed receipt whose chain reads keep failing, log a
/// warning and trade on; for a superseded intent whose chain reads keep
/// failing, treat it as fatal so a duplicate execution cannot go unnoticed.
fn run_verifier(
    rpc: JsonRpc,
    unverified: mpsc::Receiver<Unverified>,
    fatal_tx: WakingSender<KuruClientError>,
) {
    for Unverified { intent, kind } in unverified {
        let nonce = intent.header.nonce;
        let label = match &kind {
            UnverifiedKind::FailedReceipt { .. } => "failed",
            UnverifiedKind::Superseded => "superseded",
        };
        let ran = verify_intent_ran(&rpc, &intent, label);
        match (ran, kind) {
            (Ok(None), _) => {}
            (Ok(Some(tx_hash)), UnverifiedKind::FailedReceipt { named }) => {
                let _ = fatal_tx.send(KuruClientError::new(format!(
                    "KURU2 intent nonce {nonce} was answered as failed from {named}, but ran \
                     in {tx_hash}"
                )));
            }
            (Ok(Some(tx_hash)), UnverifiedKind::Superseded) => {
                let _ = fatal_tx.send(KuruClientError::new(format!(
                    "KURU2 superseded intent nonce {nonce} ran in {tx_hash}"
                )));
            }
            (Err(error), UnverifiedKind::FailedReceipt { named }) => {
                crate::events::order_state_unknown(
                    "kuru2",
                    format_args!(
                        "intent nonce {nonce} was answered as failed from {named}, and the chain cannot tell whether it ran ({error}); trading on"
                    ),
                )
            }
            (Err(error), UnverifiedKind::Superseded) => {
                let _ = fatal_tx.send(KuruClientError::new(format!(
                    "KURU2 superseded intent nonce {nonce} could not be checked on chain: {error}"
                )));
            }
        }
    }
}

/// What a call sent through Relay came to.
#[derive(Debug, PartialEq, Eq)]
enum Sent {
    /// A transaction carrying it, whose receipt answers it.
    Transaction(String),
    /// Its intent never ran, and is past its deadline.
    NeverRan,
}

impl Kuru2Relay {
    /// After a failed [`Self::submit`]: a send whose reply was lost
    /// ([`RelayError::reply_lost`]) once its intent was signed may have been
    /// broadcast, so wait out the intent's deadline and read from the chain
    /// whether it ran. If it ran, its receipt answers the call; if it never
    /// ran, permanent `REJECTED` refusals stay fatal while transient/ambiguous
    /// failures reject the order and let trading continue. Any other failure,
    /// or a read that cannot tell, is fatal.
    fn resolve_failed_send(
        &mut self,
        error: &RelayError,
        internal_order_id: &InternalOrderId,
    ) -> Result<Sent, KuruClientError> {
        let fatal = |detail: String| {
            KuruClientError::new(format!("{error} (for {internal_order_id}){detail}"))
        };
        let header = match self.signed.take() {
            Some(header) if error.reply_lost() => header,
            _ => return Err(fatal(String::new())),
        };
        eprintln!(
            "{error} (for {internal_order_id}); reading the chain for intent nonce {} once it \
             expires",
            header.nonce
        );
        match resolve_lost_intent(&self.rpc, &self.wallet(), &header) {
            Ok(LostIntent::Ran { tx_hash }) => {
                eprintln!(
                    "KURU2 Relay: intent nonce {} ran in {tx_hash}",
                    header.nonce
                );
                Ok(Sent::Transaction(tx_hash))
            }
            Ok(LostIntent::NeverRan) if error.is_permanent_rejection() => {
                eprintln!("KURU2 Relay: intent nonce {} never ran", header.nonce);
                Err(fatal(String::new()))
            }
            Ok(LostIntent::NeverRan) => {
                eprintln!("KURU2 Relay: intent nonce {} never ran", header.nonce);
                Ok(Sent::NeverRan)
            }
            Err(read) => Err(fatal(format!("; could not tell whether it ran: {read}"))),
        }
    }

    /// The intent the last [`Self::submit`] signed, by this key.
    fn sent_intent(&self) -> Option<SentIntent> {
        self.signed.clone().map(|header| SentIntent {
            wallet: self.wallet(),
            header,
        })
    }

    /// Earlier intents signed during the last [`Self::submit`] that were
    /// superseded by a resend, drained for post-deadline chain verification.
    fn take_superseded_intents(&mut self) -> Vec<SentIntent> {
        let wallet = self.wallet();
        self.superseded
            .drain(..)
            .map(|header| SentIntent {
                wallet: wallet.clone(),
                header,
            })
            .collect()
    }

    /// After the transaction Relay named for `intent`, `named`, answered
    /// nothing (`why`): wait out the intent's deadline and read from the
    /// chain what became of it, as for a lost reply. Until the deadline has
    /// passed, a signed intent can still land, so nothing short of that
    /// settles it.
    ///
    /// - It ran in another transaction: that one answers the call.
    /// - `named` had no receipt, and the chain says the intent ran there: its
    ///   receipt answers the call once the node has it.
    /// - `named` had no receipt, and the intent never ran: Relay's transaction
    ///   was dropped or replaced, so the call's orders are rejected.
    /// - Anything else is a fatal: Relay named a successful transaction that
    ///   did not carry it, or the chain cannot tell.
    pub(super) fn settle_from_chain(
        &self,
        intent: &SentIntent,
        named: &str,
        why: Unanswered,
    ) -> Result<Track, KuruClientError> {
        let nonce = intent.header.nonce;
        eprintln!("KURU2 Relay: reading the chain for intent nonce {nonce} once it expires");
        let fatal = |detail: String| {
            let what = match why {
                Unanswered::NotRun => "which does not show it run",
                Unanswered::NoReceipt => "which has no receipt",
            };
            KuruClientError::new(format!(
                "KURU2 Relay named {named} for intent nonce {nonce}, {what}; {detail}"
            ))
        };
        let tracked = |tx_hash: String| Track {
            tx_hash,
            intent: Some(intent.clone()),
            never_ran: None,
            ran_here: true,
        };
        match (
            resolve_lost_intent(&self.rpc, &intent.wallet, &intent.header),
            why,
        ) {
            (Ok(LostIntent::Ran { tx_hash }), _) if tx_hash != named => {
                eprintln!("KURU2 Relay: intent nonce {nonce} ran in {tx_hash}");
                Ok(tracked(tx_hash))
            }
            (Ok(LostIntent::Ran { tx_hash }), Unanswered::NoReceipt) => {
                eprintln!("KURU2 Relay: intent nonce {nonce} ran in {tx_hash}; polling it again");
                Ok(tracked(tx_hash))
            }
            (Ok(LostIntent::Ran { .. }), Unanswered::NotRun) => {
                Err(fatal("the chain says it ran there".to_owned()))
            }
            (Ok(LostIntent::NeverRan), Unanswered::NoReceipt) => {
                eprintln!(
                    "KURU2 Relay: intent nonce {nonce} never ran; {named} was dropped or replaced"
                );
                Ok(Track {
                    tx_hash: String::new(),
                    intent: None,
                    never_ran: Some(NO_RECEIPT_REASON.to_owned()),
                    ran_here: false,
                })
            }
            (Ok(LostIntent::NeverRan), Unanswered::NotRun) => Err(fatal(
                "that transaction succeeded, and the intent expired without running".to_owned(),
            )),
            (Err(read), _) => Err(fatal(format!("could not tell whether it ran: {read}"))),
        }
    }
}

/// Shared work queue for the Relay send workers. Unlike a mutex around
/// `mpsc::Receiver::recv_timeout`, `Condvar::wait_timeout` releases the lock
/// while a worker sleeps, so every idle worker wakes independently on
/// [`IDLE_CHECK`] to renew its session without starving its peers.
struct RelayQueue<T> {
    capacity: usize,
    state: Mutex<QueueState<T>>,
    ready: Condvar,
    not_full: Condvar,
}

struct QueueState<T> {
    pending: VecDeque<T>,
    closed: bool,
}

enum PopResult<T> {
    Item(T),
    Timeout,
    Closed,
}

impl<T> RelayQueue<T> {
    fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "RelayQueue capacity must be non-zero");
        Self {
            capacity,
            state: Mutex::new(QueueState {
                pending: VecDeque::new(),
                closed: false,
            }),
            ready: Condvar::new(),
            not_full: Condvar::new(),
        }
    }

    fn push(&self, item: T) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        while state.pending.len() >= self.capacity && !state.closed {
            state = self
                .not_full
                .wait(state)
                .unwrap_or_else(|error| error.into_inner());
        }
        if !state.closed {
            state.pending.push_back(item);
            self.ready.notify_one();
        }
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.closed = true;
        self.ready.notify_all();
        self.not_full.notify_all();
    }

    fn pop_timeout(&self, timeout: Duration) -> PopResult<T> {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        loop {
            if let Some(item) = state.pending.pop_front() {
                self.not_full.notify_one();
                return PopResult::Item(item);
            }
            if state.closed {
                return PopResult::Closed;
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return PopResult::Timeout;
            };
            if remaining.is_zero() {
                return PopResult::Timeout;
            }
            let (guard, wait_result) = self
                .ready
                .wait_timeout(state, remaining)
                .unwrap_or_else(|error| error.into_inner());
            state = guard;
            if wait_result.timed_out() {
                if let Some(item) = state.pending.pop_front() {
                    self.not_full.notify_one();
                    return PopResult::Item(item);
                }
                if state.closed {
                    return PopResult::Closed;
                }
                return PopResult::Timeout;
            }
        }
    }
}

/// Start one worker per trading key, in place of the direct sender. They
/// share one queue, so calls go out in the order the strategy sent them.
pub(in crate::kuru) fn spawn(
    relays: Vec<Kuru2Relay>,
    command_rx: mpsc::Receiver<KuruAsyncSendCommand>,
    submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
    fatal_tx: WakingSender<KuruClientError>,
) -> JoinHandle<()> {
    let queue = Arc::new(RelayQueue::new(KURU_ASYNC_COMMAND_QUEUE_CAPACITY));
    let dispatcher = {
        let queue = queue.clone();
        thread::Builder::new()
            .name("kuru2-relay-dispatch".to_owned())
            .spawn(move || {
                while let Ok(KuruAsyncSendCommand::Send(request)) = command_rx.recv() {
                    queue.push(request);
                }
                queue.close();
            })
            .expect("failed to spawn KURU2 Relay command dispatcher")
    };
    let (verify_tx, verify_rx) = mpsc::channel();
    let verifier = relays.first().map(|relay| {
        let (rpc, fatal_tx) = (relay.rpc.clone(), fatal_tx.clone());
        thread::Builder::new()
            .name("kuru2-relay-verify".to_owned())
            .spawn(move || run_verifier(rpc, verify_rx, fatal_tx))
            .expect("failed to spawn KURU2 Relay verifier")
    });
    let mut workers: Vec<JoinHandle<()>> = relays
        .into_iter()
        .enumerate()
        .map(|(index, relay)| {
            let (queue, submitted_tx, verify_tx, fatal_tx) = (
                queue.clone(),
                submitted_tx.clone(),
                verify_tx.clone(),
                fatal_tx.clone(),
            );
            thread::Builder::new()
                .name(format!("kuru2-relay-{index}"))
                .spawn(move || run_worker(relay, &queue, &submitted_tx, &verify_tx, &fatal_tx))
                .expect("failed to spawn KURU2 Relay send worker")
        })
        .collect();
    workers.push(dispatcher);
    workers.extend(verifier);
    // The client holds one handle; it outlives the workers it stands for.
    thread::Builder::new()
        .name("kuru2-relay-pool".to_owned())
        .spawn(move || {
            for worker in workers.drain(..) {
                let _ = worker.join();
            }
        })
        .expect("failed to spawn KURU2 Relay pool")
}

fn run_worker(
    mut relay: Kuru2Relay,
    queue: &RelayQueue<Box<PendingKuruTransactionRequest>>,
    submitted_tx: &mpsc::Sender<SubmittedKuruTransaction>,
    verify_tx: &mpsc::Sender<Unverified>,
    fatal_tx: &WakingSender<KuruClientError>,
) {
    let mut last_keep_session = Instant::now();
    loop {
        if last_keep_session.elapsed() >= IDLE_CHECK {
            // Renew JWT/WS proactively between orders so active keys never hit
            // synchronous login + TLS reconnect on an order's critical path.
            relay.keep_session();
            last_keep_session = Instant::now();
        }
        let request = match queue.pop_timeout(IDLE_CHECK) {
            PopResult::Item(request) => request,
            PopResult::Closed => return,
            PopResult::Timeout => {
                relay.keep_session();
                last_keep_session = Instant::now();
                continue;
            }
        };
        let worker_receive_ts = now_timestamp_ns();
        let Some((intent, client_order_id)) = &request.kuru2_intent else {
            let _ = fatal_tx.send(KuruClientError::new(
                "KURU2 Relay sender got a call it cannot sign as an intent",
            ));
            continue;
        };
        let result = relay.submit_with_fees(intent, *client_order_id, request.relay_fees);
        let sent_intent = relay.sent_intent();
        for superseded in relay.take_superseded_intents() {
            if verify_tx
                .send(Unverified {
                    intent: superseded,
                    kind: UnverifiedKind::Superseded,
                })
                .is_err()
            {
                let _ = fatal_tx.send(KuruClientError::new(
                    "KURU2 Relay verifier disconnected before superseded intent could be checked",
                ));
            }
        }
        let action_timing = ActionLifecycleTimestamps {
            worker_receive_ts: relay.send_start_ts.map(|_| worker_receive_ts),
            send_start_ts: relay.send_start_ts,
            send_done_ts: relay.send_done_ts(),
            ..ActionLifecycleTimestamps::default()
        };
        let internal_order_id = &request.request.internal_order_id;
        let sent = match result {
            Ok(submitted) => Sent::Transaction(submitted.tx_hash().to_owned()),
            // Shutting down: this attempt was not signed (any earlier
            // superseded attempt was already queued to verify_tx above).
            Err(error) if error.is_signing_closed() => {
                eprintln!(
                    "KURU2 Relay: not sending {internal_order_id} after the shutdown sweep began"
                );
                continue;
            }
            Err(error) => match relay.resolve_failed_send(&error, internal_order_id) {
                Ok(sent) => sent,
                Err(fatal) => {
                    let _ = fatal_tx.send(fatal);
                    continue;
                }
            },
        };
        let mut track = match sent {
            Sent::Transaction(tx_hash) => Track {
                tx_hash,
                intent: sent_intent,
                never_ran: None,
                ran_here: false,
            },
            Sent::NeverRan => Track {
                tx_hash: String::new(),
                intent: None,
                never_ran: Some(NEVER_RAN_REASON.to_owned()),
                ran_here: false,
            },
        };
        let mut timed = false;
        loop {
            let (settled_tx, settled_rx) = mpsc::channel();
            // Relay pays the gas, so nothing is charged to the strategy.
            let tracked = submitted_tx.send(SubmittedKuruTransaction {
                tx_hash: track.tx_hash.clone(),
                pending: request.pending.clone(),
                action_timing,
                gas_limit: 0,
                settled: SettleSignal(Some(settled_tx)),
                never_ran: track.never_ran.clone(),
                nonce: None,
                intent: track.intent.clone(),
                timed,
            });
            if tracked.is_err() {
                let _ = fatal_tx.send(KuruClientError::new(
                    "Kuru receipt poll worker disconnected before transaction could be tracked",
                ));
                break;
            }
            timed = true;
            // One in flight per key: wait until the poller has answered the
            // call, or until the chain has settled a transaction that did not
            // show the intent run or had no receipt.
            let (settled, Some(intent)) = (settled_rx.recv(), &track.intent) else {
                break;
            };
            let (tx_hash, why) = match settled {
                Ok(Settled::NotRun { tx_hash }) => (tx_hash, Unanswered::NotRun),
                Ok(Settled::NoReceipt { tx_hash, detail }) => {
                    if track.ran_here {
                        let _ = fatal_tx.send(unreadable_receipt(
                            intent.header.nonce,
                            &tx_hash,
                            &detail,
                        ));
                        break;
                    }
                    (tx_hash, Unanswered::NoReceipt)
                }
                Ok(Settled::FailedUnverified { tx_hash }) => {
                    let _ = verify_tx.send(Unverified {
                        intent: intent.clone(),
                        kind: UnverifiedKind::FailedReceipt { named: tx_hash },
                    });
                    break;
                }
                Ok(Settled::Answered) | Err(_) => break,
            };
            match relay.settle_from_chain(intent, &tx_hash, why) {
                Ok(next) => track = next,
                Err(fatal) => {
                    let _ = fatal_tx.send(fatal);
                    break;
                }
            }
        }
    }
}

impl KuruRpcTransactionClient {
    /// Submit one startup or shutdown intent through Relay and wait for its
    /// receipt, returning the block it landed in. An intent Relay's wrapper
    /// caught is an error, with its reason.
    pub(super) fn relay_startup_call(
        &mut self,
        intent: &WalletIntent,
        client_order_id: [u8; 32],
        label: &str,
    ) -> Result<Option<u64>, KuruClientError> {
        let relay = self
            .kuru2_relays
            .first_mut()
            .ok_or_else(|| KuruClientError::new("KURU2 Relay is not connected"))?;
        let verify_rpc = relay.rpc.clone();
        let submit_result = relay.submit(intent, client_order_id);
        let superseded = relay.take_superseded_intents();
        let tx_hash = submit_result.map_err(relay_error)?.tx_hash().to_owned();
        let sent = relay
            .sent_intent()
            .ok_or_else(|| KuruClientError::new(format!("{label} was not signed")))?;
        let receipts = self.receipt_client();
        let deadline = Instant::now() + STARTUP_RECEIPT_WAIT;
        let block_number = loop {
            if let Some(receipt) = receipts.transaction_receipt(&tx_hash, now_timestamp_ns())? {
                if !receipt.success {
                    return Err(KuruClientError::new(format!("{label} {tx_hash} reverted")));
                }
                // Relay's wrapper catches a failed intent inside a successful
                // transaction; name the failure rather than read on. A
                // transaction that shows neither the failure nor the intent
                // run is not the call's: Relay named the wrong one.
                match relayed_intent_failure(&receipt) {
                    Some(reason) => {
                        return Err(KuruClientError::new(format!("{label} {tx_hash}: {reason}")));
                    }
                    None if !ran_in(&receipt, &sent) => {
                        return Err(KuruClientError::new(format!(
                            "{label} {tx_hash} does not show intent nonce {} run",
                            sent.header.nonce
                        )));
                    }
                    None => break receipt.block_number,
                }
            }
            if Instant::now() >= deadline {
                return Err(KuruClientError::new(format!(
                    "{label} {tx_hash} has no receipt after {STARTUP_RECEIPT_WAIT:?}"
                )));
            }
            thread::sleep(KURU_ASYNC_RECEIPT_POLL_INTERVAL);
        };
        for prior in superseded {
            match verify_intent_ran(&verify_rpc, &prior, "superseded") {
                Ok(None) => {}
                Ok(Some(ran_tx)) => {
                    return Err(KuruClientError::new(format!(
                        "{label}: superseded intent nonce {} ran in {ran_tx}",
                        prior.header.nonce
                    )));
                }
                Err(error) => {
                    return Err(KuruClientError::new(format!(
                        "{label}: superseded intent nonce {} could not be checked on chain: \
                         {error}",
                        prior.header.nonce
                    )));
                }
            }
        }
        Ok(block_number)
    }
}

#[cfg(test)]
impl Kuru2Relay {
    /// A session against `url` with known intent state, skipping the chain
    /// reads and the login `connect` does.
    pub(crate) fn for_test(url: String, auth_nonce: u128, last_nonce: u64) -> Self {
        Self::for_test_key(url, 1, auth_nonce, last_nonce, false)
    }

    /// [`Self::for_test`] signing with private key `key`, optionally already
    /// logged in.
    pub(crate) fn for_test_key(
        url: String,
        key: u8,
        auth_nonce: u128,
        last_nonce: u64,
        logged_in: bool,
    ) -> Self {
        let signer = EvmLocalSigner::from_private_key_hex(&format!("{key:064x}")).unwrap();
        let rpc = JsonRpc::new(url.clone(), None).unwrap();
        let mut client = RelayClient::new(url, signer, 7, Login::Account).unwrap();
        if logged_in {
            client = client.with_test_session();
        }
        Self {
            client,
            chain_id: 143,
            account_id: 7,
            // The KURU2 tests' market.
            market: parse_evm_address("market", "0xc9de998e272d59a19cea3783c8dd44f87a86405d")
                .unwrap(),
            account_core: "0x264123a9b96cc1193944cc25c188f1bd3dfa670e".to_owned(),
            auth_nonce,
            last_nonce,
            deadline: DEFAULT_DEADLINE,
            gate: SigningGate::default(),
            rpc,
            signed: None,
            superseded: Vec::new(),
            send_start_ts: None,
        }
    }
}

#[cfg(test)]
impl Kuru2Relay {
    /// Intents valid for `deadline` rather than the default.
    pub(crate) fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// Chain reads go to `url` rather than the Relay's.
    pub(crate) fn with_rpc(mut self, url: String) -> Self {
        self.rpc = JsonRpc::new(url, None).unwrap();
        self
    }
}

#[cfg(test)]
mod tests {
    use super::super::relay::tests::{
        UNBOUND_URL, broadcast, hash, login_script, mock_relay, rejected,
    };
    use super::*;

    fn intent() -> WalletIntent {
        WalletIntent::Replace {
            ops: vec![[0x11; 32]],
        }
    }

    fn batch_intent() -> WalletIntent {
        WalletIntent::Batch {
            orders: vec![super::super::intent::NativeOrder {
                is_buy: true,
                quantity: 10,
                price: 100,
                tif: super::super::intent::NativeTif::Ioc,
                post_only: false,
            }],
        }
    }

    #[test]
    fn nonces_strictly_increase_from_the_wallet_last_seen() {
        let mut relay = Kuru2Relay::for_test("http://127.0.0.1:1".into(), 1, u64::MAX - 10);
        assert_eq!(relay.next_nonce(), u64::MAX - 9);
        let mut relay = Kuru2Relay::for_test("http://127.0.0.1:1".into(), 1, 0);
        let first = relay.next_nonce();
        assert!(first >= now_ms() - 1_000);
        assert!(relay.next_nonce() > first);
    }

    #[test]
    fn a_rate_limited_intent_is_signed_again_under_a_new_nonce() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push((
            "/relay",
            200,
            json!({"status": "REJECTED", "code": "RATE_LIMITED", "message": "slow", "retryable": true, "retryAfterMs": 10}),
        ));
        script.push(broadcast(&hash("aa")));
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);

        let fees = crate::kuru::KuruRelayFees {
            prio_fee_wei: std::num::NonZeroU128::new(45_000_000_000),
            fastlane_bid_wei: std::num::NonZeroU128::new(50_000_000_000_000_000),
        };
        let submitted = relay.submit_with_fees(&intent(), [0xab; 32], fees).unwrap();

        assert_eq!(submitted.tx_hash(), hash("aa"));
        let received = server.join().unwrap();
        let (first, second) = (&received[2].body, &received[3].body);
        assert_ne!(first["id"], second["id"]);
        for body in [first, second] {
            assert_eq!(body["prioFeeWei"], "45000000000");
            assert_eq!(body["fastlaneBidWei"], "50000000000000000");
        }
        // Relay refuses a nonce on a socket that is not above the last.
        let nonce = |body: &serde_json::Value| -> u64 {
            body["payload"]["header"]["nonce"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap()
        };
        assert!(nonce(second) > nonce(first));
        assert_ne!(
            first["payload"]["signature"],
            second["payload"]["signature"]
        );
        assert_eq!(
            first["payload"]["packedOps"],
            second["payload"]["packedOps"]
        );
        assert_eq!(received[2].socket, received[3].socket);
        let header = &second["payload"]["header"];
        assert_eq!(header["accountId"], "7");
        assert_eq!(header["authNonce"], "3");
        assert_eq!(header["clientOrderId"], format!("0x{}", "ab".repeat(32)));
        let deadline: u64 = header["deadline"].as_str().unwrap().parse().unwrap();
        assert_eq!(deadline, nonce(second) / 1000 + DEFAULT_DEADLINE.as_secs());
        // The lost-reply check reads the intent that was last sent, and every
        // superseded header is retained for post-deadline chain verification.
        assert_eq!(relay.signed.as_ref().unwrap().nonce, nonce(second));
        let superseded = relay.take_superseded_intents();
        assert_eq!(superseded.len(), 1);
        assert_eq!(superseded[0].header.nonce, nonce(first));
        // Nonces are the milliseconds each was signed at: the send started
        // with the first, not the resend.
        let started_ms = relay.send_start_ts.unwrap() / 1_000_000;
        assert!(started_ms >= nonce(first) && started_ms < nonce(second));
        // It ended with the resend's write.
        assert!(relay.send_done_ts().unwrap() / 1_000_000 >= nonce(second));
    }

    #[test]
    fn a_ws_authentication_refusal_drops_session_without_resending() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(rejected("AUTHENTICATION_FAILED", true));
        script.extend(login_script("2099-01-01T00:00:00Z"));
        script.push(broadcast(&hash("aa")));
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert!(error.is_authentication());
        assert!(error.reply_lost());
        assert!(relay.take_superseded_intents().is_empty());

        // The session was dropped, so a subsequent call logs in on a fresh socket.
        let next = relay.submit(&intent(), [0xcd; 32]).unwrap();
        assert_eq!(next.tx_hash(), hash("aa"));

        let received = server.join().unwrap();
        assert_eq!(received.len(), 6);
        assert_eq!(received[2].socket, Some(0));
        assert_eq!(received[5].socket, Some(1));
    }

    #[test]
    fn an_upgrade_refusing_the_token_logs_in_again_once() {
        let refused = ("/relay/ws", 401, json!({"code": "AUTHENTICATION_FAILED"}));
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(refused.clone());
        script.extend(login_script("2099-01-01T00:00:00Z"));
        script.push(refused);
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert!(error.is_authentication());
        assert!(error.is_upgrade_authentication());
        assert!(!error.reply_lost());
        // Nothing was written to the socket on an upgrade 401, so no superseded
        // header needs chain verification.
        assert!(relay.take_superseded_intents().is_empty());
        assert!(relay.send_start_ts.is_some());
        assert_eq!(relay.send_done_ts(), None);
        assert_eq!(server.join().unwrap().len(), 6);
    }

    #[test]
    fn non_allowlisted_rejected_and_unknown_replies_are_never_resent_and_go_to_lost_reply() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(rejected("INVALID_SIGNATURE", false));
        script.push(rejected("INTERNAL_ERROR", true));
        script.push(rejected("RATE_LIMITED", false));
        script.push(rejected("SIGNING_CLOSED", false));
        script.push((
            "/relay",
            200,
            json!({"status": "UNKNOWN", "code": "RATE_LIMITED", "message": "ambiguous", "retryable": true}),
        ));
        script.push((
            "/relay",
            200,
            json!({"status": "UNKNOWN", "code": "INTERNAL_ERROR", "message": "ambiguous", "retryable": true, "txHash": hash("bb")}),
        ));
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);

        for expected_code in [
            "INVALID_SIGNATURE",
            "INTERNAL_ERROR",
            "RATE_LIMITED",
            "SIGNING_CLOSED",
            "RATE_LIMITED",
            "INTERNAL_ERROR",
        ] {
            let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();
            assert_eq!(error.code, expected_code);
            assert!(!error.is_signing_closed());
            assert!(error.reply_lost());
            assert!(relay.signed.is_some());
            assert!(relay.take_superseded_intents().is_empty());
        }
        // Only the 2 login calls + 6 single submissions: zero resends.
        assert_eq!(server.join().unwrap().len(), 8);
    }

    #[test]
    fn rate_limited_retries_exhausted_retains_all_superseded_headers_and_last_signed() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        for _ in 0..=MAX_RETRIES {
            script.push((
                "/relay",
                200,
                json!({"status": "REJECTED", "code": "RATE_LIMITED", "message": "slow", "retryable": true, "retryAfterMs": 1}),
            ));
        }
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert_eq!(error.code, "RATE_LIMITED");
        assert!(error.reply_lost());
        let last = relay.signed.as_ref().unwrap().nonce;
        let superseded = relay.take_superseded_intents();
        assert_eq!(superseded.len(), MAX_RETRIES);
        assert!(superseded.iter().all(|prior| prior.header.nonce < last));
        assert_eq!(server.join().unwrap().len(), 2 + MAX_RETRIES + 1);
    }

    #[test]
    fn a_call_that_signs_nothing_has_no_send_start() {
        let gate = SigningGate::default();
        let mut relay = Kuru2Relay::for_test_key(UNBOUND_URL.into(), 1, 3, 0, true);
        relay.use_gate(gate.clone());
        relay.send_start_ts = Some(1); // Left by an earlier call.
        gate.close();
        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();
        assert!(error.is_signing_closed());
        assert!(relay.send_start_ts.is_none());
        assert_eq!(relay.send_done_ts(), None);
    }

    #[test]
    fn signing_gate_closed_mid_retry_preserves_superseded_header() {
        let (url, server) = mock_relay(vec![(
            "/relay",
            200,
            json!({"status": "REJECTED", "code": "RATE_LIMITED", "message": "slow", "retryable": true, "retryAfterMs": 300}),
        )]);
        let gate = SigningGate::default();
        let mut relay = Kuru2Relay::for_test_key(url, 1, 3, 0, true);
        relay.use_gate(gate.clone());

        let closer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            gate.close();
        });
        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();
        closer.join().unwrap();

        assert!(error.is_signing_closed());
        assert!(relay.signed.is_none());
        // Attempt 1 was sent to Relay before the gate closed, so it must still
        // be verified on chain.
        assert_eq!(relay.take_superseded_intents().len(), 1);
        assert_eq!(server.join().unwrap().len(), 1);
    }

    #[test]
    fn permanent_rejected_resolve_failed_send_is_fatal_when_never_ran_and_recovers_when_ran() {
        use super::super::lost_intent::WALLET_INTENT_RAN_TOPIC0;
        use crate::mock_rpc::mock_rpc;

        // Case 1: INVALID_SIGNATURE confirmed NeverRan on chain -> fatal.
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(rejected("INVALID_SIGNATURE", false));
        let (relay_url, relay_server) = mock_relay(script);
        let past_ts = (now_ms() / 1000) + 10;
        let (rpc_url, rpc_server) = mock_rpc(vec![
            (
                "eth_getBlockByNumber",
                json!({"result": {"number": "0x100", "timestamp": format!("0x{past_ts:x}")}}),
            ),
            ("eth_call", json!({"result": format!("0x{:064x}", 0u128)})),
        ]);
        let mut relay = Kuru2Relay::for_test(relay_url, 3, 0)
            .with_deadline(Duration::ZERO)
            .with_rpc(rpc_url);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();
        assert!(error.is_permanent_rejection());
        assert!(error.reply_lost());
        let fatal = relay
            .resolve_failed_send(&error, &InternalOrderId::from("order"))
            .unwrap_err();
        assert_eq!(fatal.to_string(), format!("{error} (for order)"));
        relay_server.join().unwrap();
        rpc_server.join().unwrap();

        // Case 2: Relay lied (replied INVALID_SIGNATURE) but broadcast it -> recovers tx hash.
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(rejected("INVALID_SIGNATURE", false));
        let (relay_url, relay_server) = mock_relay(script);
        let ran_tx = hash("ef");
        let fixed_nonce = u64::MAX - 10;
        let log_data = format!(
            "0x{}{}{:064x}",
            "00".repeat(12) + "c9de998e272d59a19cea3783c8dd44f87a86405d",
            hex::encode([0xab; 32]),
            fixed_nonce + 1,
        );
        let (rpc_url, rpc_server) = mock_rpc(vec![
            (
                "eth_getBlockByNumber",
                json!({"result": {"number": "0x100", "timestamp": format!("0x{past_ts:x}")}}),
            ),
            (
                "eth_call",
                json!({"result": format!("0x{:064x}", u128::from(fixed_nonce + 1))}),
            ),
            (
                "eth_getLogs",
                json!({"result": [{
                    "address": "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf",
                    "topics": [WALLET_INTENT_RAN_TOPIC0],
                    "data": log_data,
                    "transactionHash": ran_tx,
                }]}),
            ),
        ]);
        let mut relay = Kuru2Relay::for_test(relay_url, 3, fixed_nonce)
            .with_deadline(Duration::ZERO)
            .with_rpc(rpc_url);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();
        let sent = relay
            .resolve_failed_send(&error, &InternalOrderId::from("order"))
            .unwrap();
        assert_eq!(sent, Sent::Transaction(ran_tx));
        relay_server.join().unwrap();
        rpc_server.join().unwrap();
    }

    #[test]
    fn batch_intents_are_never_resent_on_rate_limit_connect_or_upgrade_auth() {
        // RATE_LIMITED on Batch: no resend, goes to lost-reply settlement.
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push((
            "/relay",
            200,
            json!({"status": "REJECTED", "code": "RATE_LIMITED", "message": "slow", "retryable": true, "retryAfterMs": 10}),
        ));
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);
        let error = relay.submit(&batch_intent(), [0xab; 32]).unwrap_err();
        assert_eq!(error.code, "RATE_LIMITED");
        assert!(error.reply_lost());
        assert!(relay.take_superseded_intents().is_empty());
        assert_eq!(server.join().unwrap().len(), 3);

        // CONNECT on Batch: no resend, returns immediately.
        let mut relay = Kuru2Relay::for_test_key(UNBOUND_URL.to_owned(), 1, 3, 0, true);
        let started = Instant::now();
        let error = relay.submit(&batch_intent(), [0xab; 32]).unwrap_err();
        assert_eq!(error.code, "CONNECT");
        assert!(started.elapsed() < Duration::from_millis(100));
        assert!(relay.take_superseded_intents().is_empty());

        // HTTP 401 upgrade on Batch: drops session, no resend.
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(("/relay/ws", 401, json!({"code": "AUTHENTICATION_FAILED"})));
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);
        let error = relay.submit(&batch_intent(), [0xab; 32]).unwrap_err();
        assert!(error.is_upgrade_authentication());
        assert!(relay.take_superseded_intents().is_empty());
        assert_eq!(server.join().unwrap().len(), 3);
    }

    #[test]
    fn a_connect_failure_is_resent_until_the_retries_run_out() {
        let mut relay = Kuru2Relay::for_test_key(UNBOUND_URL.to_owned(), 1, 3, 0, true);
        let started = Instant::now();

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert_eq!(error.code, "CONNECT");
        // MAX_RETRIES resends, 100 ms apart.
        assert!(started.elapsed() >= Duration::from_millis(100) * MAX_RETRIES as u32);
        // CONNECT never wrote bytes on the wire, so no superseded intents.
        assert!(relay.take_superseded_intents().is_empty());
    }

    #[test]
    fn a_bad_gateway_on_the_upgrade_is_resent() {
        let (url, server) = mock_relay(vec![
            ("/relay/ws", 502, json!("<html>bad gateway</html>")),
            broadcast(&hash("aa")),
        ]);
        let mut relay = Kuru2Relay::for_test_key(url, 1, 3, 0, true);

        let submitted = relay.submit(&intent(), [0xab; 32]).unwrap();

        assert_eq!(submitted.tx_hash(), hash("aa"));
        assert!(relay.take_superseded_intents().is_empty());
        assert_eq!(server.join().unwrap().len(), 2);
    }

    #[test]
    fn superseded_intent_verifier_raises_fatal_if_it_ran_or_cannot_be_checked() {
        use super::super::lost_intent::WALLET_INTENT_RAN_TOPIC0;
        use crate::mock_rpc::mock_rpc;

        let wallet = "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf";
        let past_deadline = (now_ms() / 1000).saturating_sub(5);
        let make_intent = |nonce: u64| SentIntent {
            wallet: wallet.to_owned(),
            header: IntentHeader {
                account_id: 7,
                market: [0x81; 20],
                auth_nonce: 3,
                nonce,
                deadline: past_deadline,
                client_order_id: [0xab; 32],
            },
        };
        let finalized = (
            "eth_getBlockByNumber",
            json!({"result": {"number": "0x100", "timestamp": format!("0x{:x}", past_deadline + 1)}}),
        );

        // Case 1: superseded intent ran on chain -> fatal.
        let ran_tx = hash("ee");
        let log_data = format!(
            "0x{}{}{:064x}",
            "00".repeat(12) + &"81".repeat(20),
            hex::encode([0xab; 32]),
            100u64,
        );
        let (url, server) = mock_rpc(vec![
            finalized.clone(),
            ("eth_call", json!({"result": format!("0x{:064x}", 101u128)})),
            (
                "eth_getLogs",
                json!({"result": [{
                    "address": wallet,
                    "topics": [WALLET_INTENT_RAN_TOPIC0],
                    "data": log_data,
                    "transactionHash": ran_tx,
                }]}),
            ),
        ]);
        let (tx, rx) = mpsc::channel();
        let (fatal_tx, fatal_rx) = monte_execution::live_wake::channel();
        tx.send(Unverified {
            intent: make_intent(100),
            kind: UnverifiedKind::Superseded,
        })
        .unwrap();
        drop(tx);
        run_verifier(JsonRpc::new(url, None).unwrap(), rx, fatal_tx);
        server.join().unwrap();
        let fatal = fatal_rx.try_recv().unwrap();
        assert!(
            fatal.to_string().contains("superseded intent nonce 100")
                && fatal.to_string().contains(&ran_tx),
            "{fatal}"
        );

        // Case 2: superseded intent never ran (lastSeenOrderNonce < nonce) -> no fatal.
        let (url, server) = mock_rpc(vec![
            finalized,
            ("eth_call", json!({"result": format!("0x{:064x}", 99u128)})),
        ]);
        let (tx, rx) = mpsc::channel();
        let (fatal_tx, fatal_rx) = monte_execution::live_wake::channel();
        tx.send(Unverified {
            intent: make_intent(100),
            kind: UnverifiedKind::Superseded,
        })
        .unwrap();
        drop(tx);
        run_verifier(JsonRpc::new(url, None).unwrap(), rx, fatal_tx);
        server.join().unwrap();
        assert!(fatal_rx.try_recv().is_err());

        // Case 3: superseded intent cannot be checked (RPC error x VERIFY_TRIES) -> fatal.
        // The node answers with an error, which ends each try at once; an unreachable
        // node would hold each for `CHAIN_CATCH_UP`.
        let refused = json!({"error": {"code": -32000, "message": "unavailable"}});
        let (url, server) = mock_rpc(vec![("eth_getBlockByNumber", refused); VERIFY_TRIES]);
        let (tx, rx) = mpsc::channel();
        let (fatal_tx, fatal_rx) = monte_execution::live_wake::channel();
        tx.send(Unverified {
            intent: make_intent(100),
            kind: UnverifiedKind::Superseded,
        })
        .unwrap();
        drop(tx);
        run_verifier(JsonRpc::new(url, None).unwrap(), rx, fatal_tx);
        server.join().unwrap();
        let fatal = fatal_rx.try_recv().unwrap();
        assert!(
            fatal
                .to_string()
                .contains("superseded intent nonce 100 could not be checked"),
            "{fatal}"
        );
    }

    #[test]
    fn relay_queue_idle_workers_wake_independently_on_timeout() {
        let queue = Arc::new(RelayQueue::<usize>::new(16));
        let worker_count = 4usize;
        let timeout = Duration::from_millis(25);
        let target_wakes = 3usize;
        let started = Instant::now();

        let workers: Vec<_> = (0..worker_count)
            .map(|_| {
                let queue = queue.clone();
                thread::spawn(move || {
                    let mut timeouts = 0usize;
                    while timeouts < target_wakes {
                        match queue.pop_timeout(timeout) {
                            PopResult::Timeout => timeouts += 1,
                            PopResult::Item(_) | PopResult::Closed => break,
                        }
                    }
                    timeouts
                })
            })
            .collect();

        for worker in workers {
            assert_eq!(worker.join().unwrap(), target_wakes);
        }
        // Serialized under one lock across recv_timeout, 4 workers * 3 wakes * 25 ms
        // would take at least 300 ms; waking independently takes ~75 ms.
        assert!(
            started.elapsed() < Duration::from_millis(220),
            "idle workers appeared serialized: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn relay_queue_close_wakes_all_waiting_workers_promptly() {
        let queue = Arc::new(RelayQueue::<usize>::new(16));
        let workers: Vec<_> = (0..4)
            .map(|_| {
                let queue = queue.clone();
                thread::spawn(move || {
                    matches!(
                        queue.pop_timeout(Duration::from_secs(10)),
                        PopResult::Closed
                    )
                })
            })
            .collect();

        thread::sleep(Duration::from_millis(20));
        let started = Instant::now();
        queue.close();

        for worker in workers {
            assert!(worker.join().unwrap());
        }
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "close took too long to wake workers: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn relay_queue_delivers_items_fifo_and_drains_before_closing() {
        let queue = RelayQueue::new(16);
        queue.push(1);
        queue.push(2);
        queue.push(3);
        queue.close();

        assert!(matches!(
            queue.pop_timeout(Duration::from_millis(10)),
            PopResult::Item(1)
        ));
        assert!(matches!(
            queue.pop_timeout(Duration::from_millis(10)),
            PopResult::Item(2)
        ));
        assert!(matches!(
            queue.pop_timeout(Duration::from_millis(10)),
            PopResult::Item(3)
        ));
        assert!(matches!(
            queue.pop_timeout(Duration::from_millis(10)),
            PopResult::Closed
        ));
    }

    #[test]
    fn relay_queue_blocks_push_when_full_until_pop_or_close() {
        let queue = Arc::new(RelayQueue::new(1));
        queue.push(1);

        let (pushed_tx, pushed_rx) = mpsc::channel();
        let producer = {
            let queue = queue.clone();
            thread::spawn(move || {
                queue.push(2);
                let _ = pushed_tx.send(());
            })
        };
        assert!(
            pushed_rx.recv_timeout(Duration::from_millis(30)).is_err(),
            "push should block while queue is at capacity"
        );

        assert!(matches!(
            queue.pop_timeout(Duration::from_millis(10)),
            PopResult::Item(1)
        ));
        pushed_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        producer.join().unwrap();
        assert!(matches!(
            queue.pop_timeout(Duration::from_millis(10)),
            PopResult::Item(2)
        ));

        // Refill to capacity and verify close() unblocks a waiting push without enqueuing.
        queue.push(3);
        let (closed_tx, closed_rx) = mpsc::channel();
        let blocked_producer = {
            let queue = queue.clone();
            thread::spawn(move || {
                queue.push(4);
                let _ = closed_tx.send(());
            })
        };
        assert!(
            closed_rx.recv_timeout(Duration::from_millis(30)).is_err(),
            "push should block while queue is full before close"
        );

        queue.close();
        closed_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        blocked_producer.join().unwrap();

        assert!(matches!(
            queue.pop_timeout(Duration::from_millis(10)),
            PopResult::Item(3)
        ));
        assert!(matches!(
            queue.pop_timeout(Duration::from_millis(10)),
            PopResult::Closed
        ));
    }

    #[test]
    fn relay_pool_shutdown_wakes_all_idle_workers_without_dropping_sender() {
        let relays: Vec<Kuru2Relay> = (1..=3)
            .map(|key| Kuru2Relay::for_test_key(UNBOUND_URL.to_owned(), key, 1, 0, true))
            .collect();
        let (command_tx, command_rx) = mpsc::channel();
        let (submitted_tx, _submitted_rx) = mpsc::channel();
        let (fatal_tx, _fatal_rx) = monte_execution::live_wake::channel();
        let pool = spawn(relays, command_rx, submitted_tx, fatal_tx);

        thread::sleep(Duration::from_millis(20));
        let started = Instant::now();
        command_tx.send(KuruAsyncSendCommand::Shutdown).unwrap();
        pool.join().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "pool shutdown waited on idle timeout: {:?}",
            started.elapsed()
        );
        drop(command_tx);
    }
}
