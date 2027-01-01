//! Order entry's connection to an on-chain venue (Crystal): each call
//! goes out on the shared [`SyncSender`], and polling reads back, in chain
//! order, this account's receipts and the venue's logs that concern it, such
//! as other users' fills of its resting orders.
//!
//! A venue supplies the contract it calls and the `eth_getLogs` topics for
//! its own events; its startup checks run on the connected transport.

use super::abi::address_word;
use super::fees::{FeeCaps, GasFees};
use super::gas_spent::GasSpent;
use super::hex::{parse_contract_address, parse_hex_u64};
use super::nonce::{NonceSequence, is_nonce_error, next_nonce_none_pending};
pub(crate) use super::rpc::JsonRpc;
use super::signer::{Eip1559Transaction, EvmLocalSigner};
use super::sync_send::{MAX_SEND_DURATION, SendOutcome, SignedTransaction, SyncSender};
use super::trace::{CallFrame, OUT_OF_GAS, TRACE_METHOD, trace_params};
use crate::worker::now_timestamp_ns;
use monte_core::{ActionLifecycleTimestamps, Timestamp};
use monte_execution::ExecutionError;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

mod bloom;
mod reader;
mod sweep;
use bloom::{bloom_may_match, extract_verified_logs, parse_bloom};
use reader::{Reader, rpc_read};

type Result<T> = std::result::Result<T, ExecutionError>;

fn error(message: impl Into<String>) -> ExecutionError {
    ExecutionError::new(message)
}

pub use super::chains::{MONAD_CHAIN_ID, MONAD_TESTNET_CHAIN_ID};

pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(20);
/// How often polling checks the account's confirmed nonce for another sender.
const OUTSIDE_SENDER_CHECK: Duration = Duration::from_secs(5);
pub(crate) const OUTSIDE_SENDER: &str = "account nonce used outside this transport";
/// Blocks one poll loads at most, so catching up never stalls the worker.
const MAX_BLOCKS_PER_POLL: u64 = 32;
/// Consecutive polls a block may stay incomplete (bloom match with empty
/// `eth_getLogs` and unavailable/partial `eth_getBlockReceipts`, or missing
/// our own receipt's logs) before polling fails.
pub(crate) const MAX_INCOMPLETE_BLOCK_RETRIES: u32 = 16;
/// How often startup polls for the receipts of its own cancels.
const STARTUP_RECEIPT_POLL: Duration = Duration::from_millis(100);

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainLog {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
    pub log_index: String,
    #[serde(default)]
    pub removed: bool,
}

/// One executed transaction: this account's own, with all its logs, or
/// another user's, with only the logs the venue's filter matched.
#[derive(Clone, Debug)]
pub struct ChainReceipt {
    pub transaction_hash: String,
    pub timestamp: Timestamp,
    pub success: bool,
    /// A failed transaction is known to have run out of gas. False when the
    /// node could not trace it.
    pub out_of_gas: bool,
    pub logs: Vec<ChainLog>,
}

impl ChainReceipt {
    /// Why a failed transaction failed, for a rejection.
    pub(crate) fn revert_reason(&self) -> String {
        if self.out_of_gas {
            format!("transaction reverted: {OUT_OF_GAS}")
        } else {
            "transaction reverted".to_owned()
        }
    }
}

/// Called from a send's own thread when the send returns.
pub type SendWaker = Arc<dyn Fn() + Send + Sync>;

/// Transports must return executed transactions once, in chain order, including
/// transactions from other users that fill this account's resting orders.
/// A send error must mean no transaction was submitted. An uncertain send must
/// return its locally computed hash and retain the nonce until reconciled.
pub trait ChainTransport {
    /// Sign and send a call to the venue's contract with `gas_limit`,
    /// returning its hash.
    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String>;
    fn poll(&mut self) -> Result<Vec<ChainReceipt>>;
    /// A condition that must stop the venue, such as another sender on this
    /// account, rather than count as a retryable poll failure.
    fn fault(&self) -> Option<ExecutionError> {
        None
    }
    /// When each send's call started, by transaction hash, since
    /// the last call.
    fn send_timings(&mut self) -> Vec<(String, ActionLifecycleTimestamps)> {
        Vec::new()
    }
    /// When the receipt of each of our own transactions arrived, by
    /// transaction hash, for those polling has returned since the last call.
    /// Polling returns one later, once it has read the transaction's block.
    fn take_answer_times(&mut self) -> Vec<(String, Timestamp)> {
        Vec::new()
    }
    /// Call `waker` whenever a send returns, so the owner polls for its
    /// receipt instead of waiting out its poll interval.
    fn on_send_done(&mut self, _waker: SendWaker) {}
    /// Make polling's RPC reads on a thread of their own, which calls the
    /// waker given to [`Self::on_send_done`] with each answer, so that a poll
    /// never holds up a send. A poll waiting for an answer returns nothing
    /// and reports itself [`Self::behind`]. Call after `on_send_done`.
    fn read_off_thread(&mut self) -> Result<()> {
        Ok(())
    }
    /// The last poll left something it could load right away.
    fn behind(&self) -> bool {
        false
    }
    /// The last poll returned early while waiting for an off-thread read, so
    /// it neither succeeded nor failed.
    fn poll_waiting(&self) -> bool {
        false
    }
    /// What this transport's sends have spent on gas so far, kept up to date
    /// as it polls.
    fn gas_spent(&self) -> GasSpent {
        GasSpent::default()
    }
    /// The newest block number polling has seen.
    fn head_block(&self) -> u64 {
        0
    }
    /// The last block polling has loaded: every log up to it has been
    /// returned.
    fn loaded_through(&self) -> u64 {
        0
    }
}

/// Private keys are supplied explicitly; this type deliberately has no Debug.
pub struct RpcTransportConfig {
    pub rpc_url: String,
    pub private_key_hex: String,
    pub fees: FeeCaps,
    pub pending_timeout: Duration,
}

/// The `eth_getLogs` topics for the venue's events that concern this account,
/// by position: each position lists the values it may take, and an empty one
/// takes any.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogTopics(pub Vec<Vec<String>>);

impl LogTopics {
    /// The topics as `eth_getLogs` takes them: one value as a string, several
    /// as an array, and any as null.
    fn to_json(&self) -> Value {
        Value::Array(
            self.0
                .iter()
                .map(|values| match values.as_slice() {
                    [] => Value::Null,
                    [value] => json!(value),
                    values => json!(values),
                })
                .collect(),
        )
    }

    fn matches(&self, topics: &Value) -> bool {
        self.0.iter().enumerate().all(|(position, values)| {
            values.is_empty()
                || topics[position]
                    .as_str()
                    .is_some_and(|topic| values.iter().any(|v| v.eq_ignore_ascii_case(topic)))
        })
    }
}

/// A transaction this transport sent that polling has not returned yet.
struct Pending {
    submitted: Instant,
    /// Upper bound on blocks polling may load while this send is unsettled:
    /// `anchor.max(head.saturating_sub(1)).min(head)` so an unanchored head
    /// block is held while pipelined sends still let earlier blocks drain.
    after_block: u64,
    nonce: u64,
    max_fee_per_gas: u128,
    max_priority_fee_per_gas: u128,
    gas_limit: u64,
    state: SendState,
    /// When we got the receipt in `state`.
    answered: Option<Timestamp>,
}

enum SendState {
    /// The sync send has not returned.
    InFlight,
    /// The send got no receipt; polling asks for it by hash.
    Unconfirmed,
    /// The receipt, from the send or from polling.
    Executed(Value),
}

/// What a send thread reports when its call returns.
struct Sent {
    hash: String,
    outcome: SendOutcome<Value>,
    timing: ActionLifecycleTimestamps,
}

/// Sends on the shared [`SyncSender`] and reports each transaction as soon as
/// its block executes: there is no wait for confirmations, so a reorg after
/// that is not undone, only detected (the poll then fails). Polling loads
/// blocks in order, and never past a block that a send still in flight could
/// land in, so this account's own transactions and other users' fills of its
/// orders come back in chain order.
pub struct RpcTransport {
    /// Names the venue in errors and logs, e.g. `Crystal`.
    venue: &'static str,
    chain_id: u64,
    rpc: JsonRpc,
    config: RpcTransportConfig,
    fees: GasFees,
    signer: EvmLocalSigner,
    /// The account whose transactions this transport sends and watches.
    address: String,
    sender: SyncSender,
    sent_tx: mpsc::Sender<Sent>,
    sent_rx: mpsc::Receiver<Sent>,
    waker: Option<SendWaker>,
    /// The contract every send calls.
    contract: String,
    /// The contract polled with `eth_getLogs` (defaults to `contract`; set to
    /// the pool / pool manager when sending through a separate executor).
    log_address: String,
    topics: LogTopics,
    next_block: u64,
    anchor: Option<(u64, String)>,
    /// The newest block number seen; a transaction signed now lands after it.
    head: u64,
    pending: HashMap<String, Pending>,
    /// Charged for each of this account's transactions as polling returns it.
    gas_spent: GasSpent,
    timings: Vec<(String, ActionLifecycleTimestamps)>,
    answer_times: Vec<(String, Timestamp)>,
    /// The last poll left blocks it could have loaded for the next one.
    behind: bool,
    /// The last poll returned early while waiting for an off-thread read.
    waiting: bool,
    /// Set when a send is refused or another sender used this account; the
    /// venue then stops.
    fault: Option<ExecutionError>,
    last_outside_sender_check: Option<Instant>,
    /// Makes polling's reads off the caller's thread, once
    /// [`ChainTransport::read_off_thread`] starts it.
    reader: Option<Reader>,
    /// Next nonce after the last receipt confirmed by a fatal sweep, so a
    /// subsequent sweep round cannot regress behind a lagging node.
    sweep_next_nonce: Option<u64>,
    /// `(block, attempts)` for consecutive polls where a block's logs were
    /// incomplete (bloom matched empty `eth_getLogs` and `eth_getBlockReceipts`
    /// could not verify it, or our own receipt's logs were missing).
    incomplete_block_retries: Option<(u64, u32)>,
}

impl RpcTransport {
    /// Check the chain, refuse an account with pending transactions, and start
    /// reading events after the current head. `topics` builds the log filter
    /// from the signer's address. Submits nothing; the venue runs its own
    /// startup checks on the result.
    pub(crate) fn connect(
        venue: &'static str,
        chain_id: u64,
        config: RpcTransportConfig,
        contract: String,
        topics: impl FnOnce(&str) -> Result<LogTopics>,
    ) -> Result<Self> {
        parse_contract_address(&contract).map_err(|e| error(format!("{venue}: {e}")))?;
        if config.fees.validate().is_err() {
            return Err(error(format!("invalid {venue} RPC limits")));
        }
        if config.pending_timeout <= MAX_SEND_DURATION {
            return Err(error(format!(
                "{venue} pending timeout must exceed {}s, the longest a send can run",
                MAX_SEND_DURATION.as_secs()
            )));
        }
        let signer = EvmLocalSigner::from_private_key_hex(&config.private_key_hex)
            .map_err(|_| error("invalid EVM signing key"))?;
        let topics = topics(&signer.address_hex())?;
        let mut client = Self::unchecked(venue, chain_id, config, signer, contract, topics)?;
        client.rpc.ensure_chain_id(venue, chain_id)?;
        let next_nonce = next_nonce_none_pending(&client.rpc, &client.address(), venue)?;
        client.sender.start_nonces_at(next_nonce);
        client.start_reading()?;
        Ok(client)
    }

    /// Start reading events after the current head. Replaying older events
    /// could collide with order identifiers this run hands out, even though
    /// those old orders are now closed.
    fn start_reading(&mut self) -> Result<()> {
        let client = self;
        let block = client.number("eth_blockNumber", json!([]))?;
        let header = client.rpc(
            "eth_getBlockByNumber",
            json!([format!("0x{block:x}"), false]),
        )?;
        client.anchor = Some((block, string(&header, "hash")?.to_owned()));
        client.head = block;
        client.next_block = block
            .checked_add(1)
            .ok_or_else(|| error("block overflow"))?;
        Ok(())
    }

    /// A transport with no startup checks run and no nonce sequence started.
    fn unchecked(
        venue: &'static str,
        chain_id: u64,
        config: RpcTransportConfig,
        signer: EvmLocalSigner,
        contract: String,
        topics: LogTopics,
    ) -> Result<Self> {
        let address = signer.address_hex();
        let rpc = JsonRpc::new(config.rpc_url.clone(), Some(RPC_TIMEOUT))?;
        let sender = SyncSender::new(venue, &config.rpc_url, NonceSequence::default())?;
        let (sent_tx, sent_rx) = mpsc::channel();
        Ok(Self {
            venue,
            chain_id,
            fees: GasFees::start(config.fees, &rpc)?,
            rpc,
            config,
            signer,
            address,
            sender,
            sent_tx,
            sent_rx,
            waker: None,
            log_address: contract.clone(),
            contract,
            topics,
            next_block: 0,
            anchor: None,
            head: 0,
            pending: HashMap::new(),
            gas_spent: GasSpent::default(),
            timings: Vec::new(),
            answer_times: Vec::new(),
            behind: false,
            waiting: false,
            fault: None,
            last_outside_sender_check: None,
            reader: None,
            sweep_next_nonce: None,
            incomplete_block_retries: None,
        })
    }

    /// Poll `eth_getLogs` from `address` instead of `contract` (used when
    /// transactions go through an executor contract while market `Swap` logs
    /// are emitted by a pool / pool manager).
    pub(crate) fn with_log_address(mut self, address: String) -> Result<Self> {
        parse_contract_address(&address).map_err(|e| error(format!("{}: {e}", self.venue)))?;
        self.log_address = address;
        Ok(self)
    }

    pub fn address(&self) -> String {
        self.address.clone()
    }

    /// For the venue's read-only startup checks.
    pub(crate) fn json_rpc(&self) -> &JsonRpc {
        &self.rpc
    }

    /// A read-only call to the venue's contract.
    pub(crate) fn eth_call(&self, data: &[u8]) -> Result<Vec<u8>> {
        Ok(self.rpc.eth_call(&self.contract, data)?)
    }

    /// Send each `(data, gas_limit)` call and poll until every one has a
    /// receipt, for startup work done before the venue reads events (see
    /// [`crate::resting_at_startup`]). Everything polled meanwhile is dropped:
    /// it concerns orders resting from before this run, which the strategy
    /// never placed. A reverted call is not an error here; the caller reads
    /// the account again to see what it did.
    pub(crate) fn send_and_await_receipts(&mut self, calls: Vec<(Vec<u8>, u64)>) -> Result<()> {
        let mut waiting = calls
            .into_iter()
            .map(|(data, gas_limit)| self.send(data, gas_limit))
            .collect::<Result<Vec<_>>>()?;
        // Each sync send returns with its receipt, so polling finds them all
        // at once after the sends return. `poll` fails once a send outlives
        // `pending_timeout`; the deadline also bounds blocks that never load.
        self.sender.await_quiesced();
        let deadline = Instant::now() + self.config.pending_timeout + MAX_SEND_DURATION;
        while !waiting.is_empty() {
            for receipt in self.poll()? {
                waiting.retain(|hash| !hash.eq_ignore_ascii_case(&receipt.transaction_hash));
            }
            if waiting.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                return Err(error(format!(
                    "{} startup transactions {waiting:?} not loaded by polling in time; \
                     reconcile them before restarting",
                    self.venue
                )));
            }
            std::thread::sleep(STARTUP_RECEIPT_POLL);
        }
        Ok(())
    }

    fn outside_sender(&self, detail: impl std::fmt::Display) -> ExecutionError {
        error(format!("{} {OUTSIDE_SENDER}: {detail}", self.venue))
    }

    /// The confirmed count can only pass our sequence's end if another sender
    /// used the account; RPC lag can only make it smaller, so this cannot
    /// false-alarm. Throttled to `OUTSIDE_SENDER_CHECK`.
    fn check_outside_sender(&mut self) -> Result<()> {
        if self
            .last_outside_sender_check
            .is_some_and(|checked| checked.elapsed() < OUTSIDE_SENDER_CHECK)
        {
            return Ok(());
        }
        let Some(issued_end) = self.sender.issued_end() else {
            return Ok(());
        };
        let confirmed =
            self.read_number("eth_getTransactionCount", json!([self.address(), "latest"]))?;
        self.last_outside_sender_check = Some(Instant::now());
        if confirmed > issued_end {
            let fault = self.outside_sender(format!(
                "confirmed nonce {confirmed}, this transport issued up to {}",
                issued_end.saturating_sub(1)
            ));
            self.fault = Some(fault.clone());
            return Err(fault);
        }
        Ok(())
    }

    /// A read during polling: on the reader thread when there is one.
    fn read(&mut self, method: &str, params: Value) -> Result<Value> {
        let Some(reader) = &mut self.reader else {
            return rpc_read(&self.rpc, method, params);
        };
        reader
            .read(method, params)
            .unwrap_or_else(|| Err(error("waiting for an RPC answer")))
    }

    /// Whether a failed transaction ran out of gas, which its receipt cannot
    /// say. Only explains the failure, so a node that cannot trace it, or takes
    /// too long, reads as no. Fails only while waiting for an off-thread read.
    fn ran_out_of_gas(&mut self, tx_hash: &str) -> Result<bool> {
        match self.read(TRACE_METHOD, trace_params(tx_hash, false)) {
            Ok(trace) => Ok(serde_json::from_value::<CallFrame>(trace)
                .is_ok_and(|frame| frame.ran_out_of_gas())),
            Err(waiting) if self.reader.as_ref().is_some_and(Reader::is_waiting) => Err(waiting),
            Err(_) => Ok(false),
        }
    }

    /// [`Self::read`] of a hex number.
    fn read_number(&mut self, method: &str, params: Value) -> Result<u64> {
        let value = self.read(method, params)?;
        let hex = value
            .as_str()
            .ok_or_else(|| error(format!("rpc {method} returned no number")))?;
        Ok(parse_hex_u64(hex)?)
    }

    fn number(&self, method: &str, params: Value) -> Result<u64> {
        Ok(self.rpc.hex_u64(method, params)?)
    }
    /// A JSON result, with a null result (such as a receipt not yet mined) as
    /// `Value::Null`.
    fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        Ok(self
            .rpc
            .nullable::<Value>(method, params)?
            .unwrap_or(Value::Null))
    }

    /// Take in what finished sends reported. A refused send never lands, but
    /// any refusal stops the transport, as it does on Kuru.
    fn collect_sent(&mut self) -> Result<()> {
        while let Ok(Sent {
            hash,
            outcome,
            timing,
        }) = self.sent_rx.try_recv()
        {
            self.timings.push((hash.clone(), timing));
            let Some(pending) = self.pending.get_mut(&hash) else {
                continue;
            };
            match outcome {
                SendOutcome::Receipt(receipt, answered) if is_full_receipt(&receipt) => {
                    pending.state = SendState::Executed(receipt);
                    pending.answered = Some(answered);
                }
                // Polling places a receipt in its block by hash and index;
                // without them, ask for the full receipt.
                SendOutcome::Receipt(..) | SendOutcome::Unconfirmed => {
                    pending.state = SendState::Unconfirmed
                }
                SendOutcome::Refused(refusal) => {
                    self.pending.remove(&hash);
                    // A nonce error means this account's sequence no longer
                    // matches the chain.
                    let fault = if is_nonce_error(&refusal.message) {
                        self.outside_sender(&refusal.message)
                    } else {
                        error(format!("{} send refused: {}", self.venue, refusal.message))
                    };
                    self.fault.get_or_insert(fault);
                }
            }
        }
        self.fault.clone().map_or(Ok(()), Err)
    }

    /// The `eth_getLogs` topics for this account's events.
    fn log_filter(&self) -> Value {
        self.topics.to_json()
    }

    /// Whether `eth_getLogs` for the venue's contract and topics returns `log`.
    fn matches_filter(&self, log: &Value) -> bool {
        log["address"]
            .as_str()
            .is_some_and(|address| address.eq_ignore_ascii_case(&self.log_address))
            && self.topics.matches(&log["topics"])
    }

    /// Ask for the receipts of sends that got none, and check every pending
    /// transaction's deadline. Returns the receipts by block, and the last
    /// block polling may load without passing a transaction still unaccounted
    /// for.
    fn pending_receipts(&mut self, head: u64) -> Result<(HashMap<u64, Vec<Value>>, u64)> {
        let unconfirmed: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, pending)| matches!(pending.state, SendState::Unconfirmed))
            .map(|(hash, _)| hash.clone())
            .collect();
        for hash in unconfirmed {
            let receipt = self.read("eth_getTransactionReceipt", json!([hash]))?;
            if !receipt.is_null()
                && let Some(pending) = self.pending.get_mut(&hash)
            {
                pending.state = SendState::Executed(receipt);
                pending.answered = Some(now_timestamp_ns());
            }
        }
        let mut by_block: HashMap<u64, Vec<Value>> = HashMap::new();
        let mut limit = head;
        for (hash, pending) in &self.pending {
            let SendState::Executed(receipt) = &pending.state else {
                if pending.submitted.elapsed() > self.config.pending_timeout {
                    return Err(error(format!(
                        "{} pending transaction timed out; reconcile nonce and receipt before restart",
                        self.venue
                    )));
                }
                limit = limit.min(pending.after_block);
                continue;
            };
            if !string(receipt, "transactionHash")?.eq_ignore_ascii_case(hash) {
                return Err(error(format!(
                    "{} receipt transaction hash mismatch",
                    self.venue
                )));
            }
            let block = parse_hex_u64(string(receipt, "blockNumber")?)?;
            if block < self.next_block {
                return Err(error(format!(
                    "late {} receipt behind event cursor; reconciliation required",
                    self.venue
                )));
            }
            // Venue reconciliation and stale receipt handling both use the
            // exact hash returned by send, regardless of RPC hex casing.
            let mut receipt = receipt.clone();
            receipt["transactionHash"] = Value::String(hash.clone());
            by_block.entry(block).or_default().push(receipt);
        }
        Ok((by_block, limit))
    }

    // A stale receipt may be returned again on every refetch. Check the
    // original deadline here too, since pending_receipts sees it as Executed.
    fn retry_receipt(&mut self, key: &str) -> Result<()> {
        let pending = self
            .pending
            .get_mut(key)
            .expect("known pending transaction");
        pending.state = SendState::Unconfirmed;
        if pending.submitted.elapsed() > self.config.pending_timeout {
            return Err(error(format!(
                "{} pending transaction timed out waiting for canonical receipt",
                self.venue
            )));
        }
        Ok(())
    }

    /// Hold a block containing our transaction until its full receipt agrees.
    fn awaiting_receipt(&mut self, tx: &str, block_hash: &str) -> Result<bool> {
        // Locally signed hashes are lowercase. Avoid allocating for the
        // normal RPC spelling while scanning every transaction in a block.
        let normalized;
        let key = if tx.bytes().any(|b| b.is_ascii_uppercase()) {
            normalized = tx.to_ascii_lowercase();
            normalized.as_str()
        } else {
            tx
        };
        let Some(pending) = self.pending.get(key) else {
            return Ok(false);
        };
        if let SendState::Executed(receipt) = &pending.state {
            if string(receipt, "blockHash")?.eq_ignore_ascii_case(block_hash) {
                return Ok(false);
            }
            self.retry_receipt(key)?;
        }
        Ok(true)
    }

    /// One poll, all of whose reads go through [`Self::read`].
    fn poll_once(&mut self) -> Result<Vec<ChainReceipt>> {
        let venue = self.venue;
        self.collect_sent()?;
        self.check_outside_sender()?;
        if let Some((block, hash)) = self.anchor.clone() {
            let header = self.read(
                "eth_getBlockByNumber",
                json!([format!("0x{block:x}"), false]),
            )?;
            if string(&header, "hash")? != hash {
                return Err(error(format!(
                    "{venue} chain reorganization; reconciliation required"
                )));
            }
        }
        let head = self.read_number("eth_blockNumber", json!([]))?;
        // Nodes behind a load balancer can disagree; keep the newest seen.
        self.head = self.head.max(head);
        let (mut pending_by_block, limit) = self.pending_receipts(head)?;
        let stop = limit.min(self.next_block.saturating_add(MAX_BLOCKS_PER_POLL - 1));
        let mut output = Vec::new();
        let mut anchor = self.anchor.clone();
        let mut loaded = None;
        // Set when a block is not ready on the node that answered, to retry soon.
        let mut retry = false;
        // Set when a block's logs could not be verified (either missing our own
        // receipt's logs or bloom matched empty `eth_getLogs` and
        // `eth_getBlockReceipts` was unavailable/incomplete).
        let mut incomplete_block = None;
        'blocks: for block in self.next_block..=stop {
            let header = self.read(
                "eth_getBlockByNumber",
                json!([format!("0x{block:x}"), false]),
            )?;
            if header.is_null() {
                // Behind a load balancer, this node has not seen the head yet.
                retry = true;
                break;
            }
            let hash = string(&header, "hash")?;
            if let Some((_, prev)) = &anchor
                && string(&header, "parentHash")? != prev
            {
                return Err(error(format!("{venue} block parent mismatch")));
            }
            let receipts = pending_by_block.remove(&block).unwrap_or_default();
            // A send node may have seen a different block at this height.
            for receipt in &receipts {
                if !string(receipt, "blockHash")?.eq_ignore_ascii_case(hash) {
                    self.retry_receipt(string(receipt, "transactionHash")?)?;
                    retry = true;
                }
            }
            if retry {
                break;
            }
            // Reverts and calls outside the log filter can only be seen in
            // the transaction list returned by eth_getBlockByNumber(false).
            if !self.pending.is_empty() {
                let hashes = header["transactions"]
                    .as_array()
                    .ok_or_else(|| error(format!("{venue} missing block transactions")))?;
                for tx in hashes {
                    let tx = tx
                        .as_str()
                        .ok_or_else(|| error(format!("{venue} invalid transaction hash")))?;
                    if self.awaiting_receipt(tx, hash)? {
                        retry = true;
                        break 'blocks;
                    }
                }
            }
            let timestamp = parse_hex_u64(string(&header, "timestamp")?)?
                .checked_mul(1_000_000_000)
                .ok_or_else(|| error("timestamp overflow"))?;
            let logs = self.read(
                "eth_getLogs",
                json!([{"address": self.log_address, "blockHash": hash, "topics": self.log_filter()}]),
            )?;
            let logs = logs
                .as_array()
                .ok_or_else(|| error(format!("invalid {venue} logs result")))?;
            // A node answers `[]` for a block hash it does not have, so an empty
            // answer is never trusted at the head or when this account's own
            // receipt has a log it should match.
            let ours_logged = receipts.iter().any(|receipt| {
                receipt["logs"]
                    .as_array()
                    .is_some_and(|logs| logs.iter().any(|log| self.matches_filter(log)))
            });
            if logs.is_empty() && block >= head {
                retry = ours_logged || !receipts.is_empty();
                break;
            }
            // Even behind the head, a lagging node behind a load balancer may
            // answer `eth_getLogs` by hash with `[]`. Before trusting `[]`,
            // check the header's `logsBloom`; if it may match our filter (or
            // our own receipt in this block has matching logs), verify with
            // `eth_getBlockReceipts` and require the receipts' blooms to
            // reproduce the header's.
            let recovered_logs;
            let logs: &[Value] = if logs.is_empty() {
                let header_bloom = parse_bloom(string(&header, "logsBloom")?)?;
                if ours_logged || bloom_may_match(&header_bloom, &self.log_address, &self.topics) {
                    let block_receipts = self.read("eth_getBlockReceipts", json!([hash]))?;
                    let Some(verified) = extract_verified_logs(
                        venue,
                        hash,
                        &header_bloom,
                        &block_receipts,
                        |log| self.matches_filter(log),
                    )?
                    .filter(|verified| !ours_logged || !verified.is_empty()) else {
                        incomplete_block = Some(block);
                        retry = true;
                        break;
                    };
                    recovered_logs = verified;
                    &recovered_logs
                } else {
                    logs
                }
            } else {
                logs
            };
            let mut transactions: BTreeMap<u64, ChainReceipt> = BTreeMap::new();
            for log in logs {
                if string(log, "blockHash")? != hash {
                    return Err(error(format!("{venue} log block mismatch")));
                }
                let position = parse_hex_u64(string(log, "transactionIndex")?)?;
                let tx = string(log, "transactionHash")?.to_owned();
                if self.awaiting_receipt(&tx, hash)? {
                    retry = true;
                    break 'blocks;
                }
                let entry = transactions
                    .entry(position)
                    .or_insert_with(|| ChainReceipt {
                        transaction_hash: tx.clone(),
                        timestamp,
                        success: true,
                        out_of_gas: false,
                        logs: Vec::new(),
                    });
                if entry.transaction_hash != tx {
                    return Err(error(format!("{venue} transaction index mismatch")));
                }
                entry.logs.push(
                    serde_json::from_value(log.clone())
                        .map_err(|_| error(format!("invalid {venue} log")))?,
                );
            }
            for receipt in receipts {
                let position = parse_hex_u64(string(&receipt, "transactionIndex")?)?;
                let status = parse_hex_u64(string(&receipt, "status")?)?;
                if status > 1 {
                    return Err(error(format!("invalid {venue} receipt status")));
                }
                let hash = string(&receipt, "transactionHash")?.to_owned();
                let out_of_gas = status == 0 && self.ran_out_of_gas(&hash)?;
                let logs: Vec<ChainLog> = serde_json::from_value(receipt["logs"].clone())
                    .map_err(|_| error("invalid receipt logs"))?;
                transactions.insert(
                    position,
                    ChainReceipt {
                        transaction_hash: hash,
                        timestamp,
                        success: status == 1,
                        out_of_gas,
                        logs,
                    },
                );
            }
            for (_, mut receipt) in transactions {
                receipt
                    .logs
                    .sort_by_key(|l| parse_hex_u64(&l.log_index).unwrap_or(u64::MAX));
                output.push(receipt);
            }
            anchor = Some((block, hash.to_owned()));
            loaded = Some(block);
        }
        // Track consecutive incomplete-block retries only after all reads in
        // this poll succeeded (never during off-thread waiting runs) and before
        // advancing cursors so a retry failure loses no blocks. Only clear the
        // counter once polling actually advances past a block, so alternating
        // hits to a lagging node (`header.is_null()`, `head < next_block`, etc.)
        // cannot reset the counter forever.
        if let Some(stuck_block) = incomplete_block {
            let attempts = match self.incomplete_block_retries {
                Some((prev, count)) if prev == stuck_block => count.saturating_add(1),
                _ => 1,
            };
            self.incomplete_block_retries = Some((stuck_block, attempts));
            if attempts >= MAX_INCOMPLETE_BLOCK_RETRIES {
                return Err(error(format!(
                    "{venue} block {stuck_block} logs incomplete after {attempts} attempts"
                )));
            }
        } else if loaded.is_some() {
            self.incomplete_block_retries = None;
        }
        // Do not advance any cursor or drop pending hashes until the full poll
        // succeeds. This permits retries without losing earlier blocks.
        for receipt in &output {
            let key = &receipt.transaction_hash;
            if self
                .pending
                .get(key)
                .is_some_and(|p| matches!(p.state, SendState::Executed(_)))
                && let Some(Pending {
                    gas_limit,
                    state: SendState::Executed(receipt),
                    answered,
                    ..
                }) = self.pending.remove(key)
            {
                self.answer_times
                    .extend(answered.map(|answered| (key.clone(), answered)));
                self.gas_spent.charge_for_chain(
                    self.chain_id,
                    gas_limit,
                    receipt["gasUsed"].as_str(),
                    receipt["effectiveGasPrice"].as_str(),
                );
            }
        }
        self.anchor = anchor;
        if let Some(block) = loaded {
            self.next_block = block
                .checked_add(1)
                .ok_or_else(|| error("block overflow"))?;
        }
        // More can load now if this poll hit its block cap, a block was not
        // ready on the node that answered, or a receipt is for a block this
        // node has not reached. A send still in flight wakes the worker itself
        // when it returns.
        self.behind = retry
            || (loaded == Some(stop) && stop < limit)
            || pending_by_block.keys().any(|&block| block > head);
        Ok(output)
    }
}

impl ChainTransport for RpcTransport {
    fn fault(&self) -> Option<ExecutionError> {
        self.fault.clone()
    }

    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String> {
        if let Some(fault) = &self.fault {
            return Err(fault.clone());
        }
        let signer = &self.signer;
        let (max_fee_per_gas, max_priority_fee_per_gas) = self.fees.current();
        let to = parse_contract_address(&self.contract)?;
        // The sequence is local: a node's pending count can omit a transaction
        // this transport sent moments earlier (see `evm::nonce`).
        let (rpc, owner) = (&self.rpc, self.address());
        let nonce = self
            .sender
            .next_nonce(|| rpc.hex_u64("eth_getTransactionCount", json!([owner, "pending"])))?;
        let transaction = Eip1559Transaction {
            chain_id: self.chain_id,
            nonce,
            max_priority_fee_per_gas,
            max_fee_per_gas,
            gas_limit,
            to,
            value: 0,
            data,
        };
        let raw = match signer.sign_eip1559(&transaction) {
            Ok(raw) => raw,
            Err(_) => {
                self.sender.release_nonce(nonce);
                return Err(error(format!("{} transaction signing failed", self.venue)));
            }
        };
        let signed = SignedTransaction::new(raw, nonce, gas_limit);
        let hash = signed.hash.clone();
        let (sent, waker, sent_hash) = (self.sent_tx.clone(), self.waker.clone(), hash.clone());
        let started = self
            .sender
            .send(signed, format!("nonce {nonce}"), move |outcome, timing| {
                let _ = sent.send(Sent {
                    hash: sent_hash,
                    outcome,
                    timing,
                });
                if let Some(waker) = waker {
                    waker();
                }
            });
        if let Err(refused) = started {
            // Nothing was sent, but the sender only refuses once sends have
            // stopped completing.
            let fault = error(format!("{} send not started: {refused}", self.venue));
            self.fault = Some(fault.clone());
            return Err(fault);
        }
        // Hold the unanchored head block (anchor when head == anchor + 1, or
        // head - 1 once head moves further ahead) so an unanchored head reorg
        // cannot overtake an in-flight send without starving earlier blocks
        // under overlapping sends.
        let anchored = self
            .anchor
            .as_ref()
            .map_or(self.next_block.saturating_sub(1), |(block, _)| *block);
        let after_block = anchored.max(self.head.saturating_sub(1)).min(self.head);
        self.pending.insert(
            hash.clone(),
            Pending {
                submitted: Instant::now(),
                after_block,
                nonce,
                max_fee_per_gas,
                max_priority_fee_per_gas,
                gas_limit,
                state: SendState::InFlight,
                answered: None,
            },
        );
        Ok(hash)
    }

    fn poll(&mut self) -> Result<Vec<ChainReceipt>> {
        let polled = self.poll_once();
        let Some(reader) = &mut self.reader else {
            self.waiting = false;
            if polled.is_err() {
                self.behind = false;
            }
            return polled;
        };
        if reader.take_waiting() {
            // The answer wakes the owner, and this poll runs again with it;
            // behind brings it back soon should the wake be lost.
            self.behind = true;
            self.waiting = true;
            return Ok(Vec::new());
        }
        self.waiting = false;
        if polled.is_err() {
            self.behind = false;
        }
        reader.finish();
        polled
    }

    fn send_timings(&mut self) -> Vec<(String, ActionLifecycleTimestamps)> {
        // A refusal recorded here surfaces through `fault`.
        let _ = self.collect_sent();
        std::mem::take(&mut self.timings)
    }

    fn take_answer_times(&mut self) -> Vec<(String, Timestamp)> {
        std::mem::take(&mut self.answer_times)
    }

    fn on_send_done(&mut self, waker: SendWaker) {
        self.waker = Some(waker);
    }

    fn read_off_thread(&mut self) -> Result<()> {
        if self.reader.is_none() {
            self.reader = Some(Reader::spawn(
                self.venue,
                self.rpc.clone(),
                self.waker.clone(),
            )?);
        }
        Ok(())
    }

    fn behind(&self) -> bool {
        self.behind
    }

    fn poll_waiting(&self) -> bool {
        self.waiting
    }

    fn gas_spent(&self) -> GasSpent {
        self.gas_spent.clone()
    }

    fn head_block(&self) -> u64 {
        self.head
    }

    fn loaded_through(&self) -> u64 {
        self.next_block.saturating_sub(1)
    }
}

/// An address as a log topic: the address left-padded to a word.
pub(crate) fn address_topic(address: &str) -> Result<String> {
    let raw = parse_contract_address(address)?;
    Ok(format!("0x{}", hex::encode(address_word(&raw))))
}

/// Whether a receipt has every field polling reads.
fn is_full_receipt(receipt: &Value) -> bool {
    [
        "transactionHash",
        "blockNumber",
        "blockHash",
        "transactionIndex",
        "status",
    ]
    .iter()
    .all(|key| receipt[key].is_string())
        && receipt["logs"].is_array()
}

pub(crate) fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .ok_or_else(|| error(format!("RPC field {key} missing")))
}
#[cfg(test)]
pub(crate) mod mock;
#[cfg(test)]
mod tests;
