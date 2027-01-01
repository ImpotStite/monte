//! On-chain sends: one `eth_sendRawTransactionSync` call per transaction, which
//! returns the receipt once the transaction's block executes. Kuru, KURU2, and
//! Crystal all send this way.
//!
//! The venue's signer takes nonces from [`SyncSender::next_nonce`] in order and
//! signs; [`SyncSender::send`] then gives each transaction its own thread for the
//! blocking call, so sends never queue behind each other. The threads are
//! reused ([`super::send_threads`]), so a send does not wait for one to spawn.
//! Concurrency is capped at `MAX_IN_FLIGHT_SENDS`. A send that may be live but
//! got no receipt is resent once and reported [`SendOutcome::Unconfirmed`], for
//! the venue to poll by its locally computed hash.
//!
//! A refused send leaves its nonce unused while later sends are already live at
//! higher nonces, so the sender reuses that one nonce rather than refetching:
//! the node reports the unused nonce as next pending, and refetching would hand
//! out the live ones a second time. A nonce error means the chain disagrees with
//! the whole sequence, so that alone forces a refetch.

use super::EvmError;
use super::hex::hex_data;
use super::nonce::{NonceSequence, is_nonce_error};
use super::rpc::{JsonRpc, RpcCallError};
use super::send_threads::SendThreads;
use crate::worker::now_timestamp_ns;
use monte_core::{ActionLifecycleTimestamps, Timestamp};
use serde::Deserialize;
use serde_json::json;
use sha3::{Digest, Keccak256};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

const SYNC_SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// EIP-7966 "no receipt before the node's timeout" (5 s on Monad): may still land.
pub(crate) const SYNC_SEND_TIMEOUT_CODE: i64 = 4;
/// Standard JSON-RPC "Method not found", returned by RPCs that do not implement
/// EIP-7966 `eth_sendRawTransactionSync` (such as HyperEVM).
pub(crate) const METHOD_NOT_FOUND_CODE: i64 = -32601;
/// How long to wait for in-flight sends to finish before refreshing the nonce.
/// A send that got no answer makes a second call to resend, so it ends within
/// two `SYNC_SEND_TIMEOUT`s; the slack covers thread scheduling.
const QUIESCE_TIMEOUT: Duration = MAX_SEND_DURATION;
/// The longest a send can run: the sync call and one resend, each bounded by
/// `SYNC_SEND_TIMEOUT`, plus slack for thread scheduling.
pub(crate) const MAX_SEND_DURATION: Duration = SYNC_SEND_TIMEOUT
    .saturating_mul(2)
    .saturating_add(Duration::from_secs(2));
const QUIESCE_POLL: Duration = Duration::from_millis(5);
/// How often [`SyncSender::send_and_await_receipt`] asks for a receipt the
/// send did not return.
const UNCONFIRMED_RECEIPT_POLL: Duration = Duration::from_millis(250);
/// Ceiling on concurrent send threads. A hung endpoint holds each one for the
/// sync send plus the resend, so prod's 6 actions per 0.5 s tops out near 240;
/// this only trips when sends have stopped completing.
const MAX_IN_FLIGHT_SENDS: usize = 256;
/// A send thread does one HTTP POST and a JSON decode, so it needs far less
/// than the 2 MiB default.
const SEND_THREAD_STACK: usize = 256 * 1024;
/// How long a send thread waits for another send before exiting. Far longer
/// than the gap between a live strategy's actions, so a running venue keeps
/// its threads.
const SEND_THREAD_IDLE: Duration = Duration::from_secs(60);

/// A signed transaction and the hash it has on chain.
#[derive(Clone, Debug)]
pub(crate) struct SignedTransaction {
    pub(crate) raw: Vec<u8>,
    pub(crate) hash: String,
    pub(crate) nonce: u64,
    /// What the transaction is charged for, at its effective gas price.
    pub(crate) gas_limit: u64,
}

impl SignedTransaction {
    pub(crate) fn new(raw: Vec<u8>, nonce: u64, gas_limit: u64) -> Self {
        let hash = hex_data(Keccak256::digest(&raw));
        Self {
            raw,
            hash,
            nonce,
            gas_limit,
        }
    }
}

/// How a send ended.
pub(crate) enum SendOutcome<R> {
    /// The node answered with the receipt, at this time.
    Receipt(R, Timestamp),
    /// The transaction may be live, but no receipt came back; it was resent
    /// once. Poll its hash.
    Unconfirmed,
    /// The node refused it, so it never lands. Its nonce is reused unless the
    /// refusal was a nonce error.
    Refused(RpcCallError),
}

#[derive(Clone)]
pub(crate) struct SyncSender {
    /// Names the venue in errors, logs, and thread names.
    venue: &'static str,
    /// Its own client: sync sends carry their own timeout.
    rpc: JsonRpc,
    /// Set once the endpoint answers `-32601` to `eth_sendRawTransactionSync`,
    /// so subsequent sends use `eth_sendRawTransaction` directly.
    sync_unsupported: Arc<AtomicBool>,
    /// Set after a nonce error; the next allocation then refetches.
    nonce_stale: Arc<AtomicBool>,
    /// The local sequence, shared with send threads that release a nonce whose
    /// transaction never reached the chain.
    nonces: Arc<Mutex<NonceSequence>>,
    /// Sends that have been signed but have not finished. A refetch waits for
    /// these so it cannot reissue a live nonce.
    in_flight: Arc<AtomicUsize>,
    /// Where each send's blocking call runs.
    threads: Arc<SendThreads>,
}

/// Decrements the in-flight count when a send thread ends, including on panic.
struct InFlightGuard(Arc<AtomicUsize>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl SyncSender {
    pub(crate) fn new(
        venue: &'static str,
        rpc_url: &str,
        nonces: NonceSequence,
    ) -> Result<Self, EvmError> {
        Ok(Self {
            venue,
            rpc: JsonRpc::new(rpc_url, Some(SYNC_SEND_TIMEOUT))?,
            sync_unsupported: Arc::new(AtomicBool::new(false)),
            nonce_stale: Arc::new(AtomicBool::new(false)),
            nonces: Arc::new(Mutex::new(nonces)),
            in_flight: Arc::new(AtomicUsize::new(0)),
            threads: Arc::new(SendThreads::new(
                format!("{}-tx-sync", venue.to_ascii_lowercase()),
                SEND_THREAD_STACK,
                SEND_THREAD_IDLE,
            )),
        })
    }

    pub(crate) fn rpc(&self) -> &JsonRpc {
        &self.rpc
    }

    pub(crate) fn is_sync_unsupported(&self) -> bool {
        self.sync_unsupported.load(Ordering::Relaxed)
    }

    pub(crate) fn mark_sync_unsupported(&self) {
        self.sync_unsupported.store(true, Ordering::Relaxed);
    }

    /// Reuse the lowest unused nonce, else continue the local sequence,
    /// fetching its start with `fetch` when it is not known. After a nonce
    /// error, waits for in-flight sends to finish and refetches.
    pub(crate) fn next_nonce<E>(&self, fetch: impl FnOnce() -> Result<u64, E>) -> Result<u64, E> {
        if self.nonce_stale.swap(false, Ordering::Relaxed) {
            // A refetch must not race sends that have not reached the node yet.
            self.await_quiesced();
            self.nonces().reset();
        }
        self.nonces().allocate(fetch)
    }

    /// Hand back a nonce whose transaction was never sent.
    pub(crate) fn release_nonce(&self, nonce: u64) {
        self.nonces().release(nonce);
    }

    /// Start the sequence at a nonce the caller has already checked.
    pub(crate) fn start_nonces_at(&self, next: u64) {
        *self.nonces() = NonceSequence::starting_at(next);
    }

    /// One past the highest nonce issued, once the sequence has started.
    pub(crate) fn issued_end(&self) -> Option<u64> {
        self.nonces().issued_end()
    }

    #[cfg(test)]
    pub(crate) fn saturate_in_flight(&self) {
        self.in_flight.store(MAX_IN_FLIGHT_SENDS, Ordering::SeqCst);
    }

    fn nonces(&self) -> MutexGuard<'_, NonceSequence> {
        self.nonces.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Send on a thread of its own, then call `done` there with the outcome and
    /// the call's start time. `label` names the send in logs.
    ///
    /// Refuses once `MAX_IN_FLIGHT_SENDS` are outstanding: at that point sends
    /// are not completing, which the venue's receipt deadline already treats as
    /// fatal. Queueing instead would reintroduce the head-of-line blocking that
    /// sending per thread exists to avoid. A refused or unstarted send releases
    /// its nonce.
    pub(crate) fn send<R>(
        &self,
        signed: SignedTransaction,
        label: String,
        done: impl FnOnce(SendOutcome<R>, ActionLifecycleTimestamps) + Send + 'static,
    ) -> Result<(), EvmError>
    where
        R: for<'de> Deserialize<'de> + Send + 'static,
    {
        let venue = self.venue;
        if self.in_flight.load(Ordering::SeqCst) >= MAX_IN_FLIGHT_SENDS {
            self.release_nonce(signed.nonce);
            return Err(EvmError::new(format!(
                "{MAX_IN_FLIGHT_SENDS} {venue} sends already in flight; not sending {label}"
            )));
        }
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let nonce = signed.nonce;
        let sender = self.clone();
        self.threads
            .run(move || sender.run(signed, label, done))
            .map_err(|error| {
                // The count is raised before the spawn, so a leak here would make
                // every later nonce refetch wait out QUIESCE_TIMEOUT.
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                self.release_nonce(nonce);
                EvmError::new(format!("failed to spawn {venue} sync send: {error}"))
            })
    }

    /// Send one signed transaction and block until it has a receipt, for
    /// startup work before the venue's own sending starts (see
    /// [`crate::resting_at_startup`]). A send that got no receipt is asked for
    /// by hash until `wait` runs out; a refused one is an error. Returns the
    /// receipt without checking its status: the caller reads the chain again.
    pub(crate) fn send_and_await_receipt(
        &self,
        signed: SignedTransaction,
        label: &str,
        wait: Duration,
    ) -> Result<serde_json::Value, EvmError> {
        let venue = self.venue;
        let hash = signed.hash.clone();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        self.send::<serde_json::Value>(signed, label.to_owned(), move |outcome, _| {
            let _ = done_tx.send(outcome);
        })?;
        let outcome = done_rx
            .recv_timeout(MAX_SEND_DURATION)
            .map_err(|_| EvmError::new(format!("{venue} {label} send did not return")))?;
        match outcome {
            SendOutcome::Receipt(receipt, _) => Ok(receipt),
            SendOutcome::Refused(error) => Err(EvmError::new(format!(
                "{venue} {label} refused: {}",
                error.message
            ))),
            SendOutcome::Unconfirmed => {
                let deadline = Instant::now() + wait;
                loop {
                    let receipt = self.rpc.nullable::<serde_json::Value>(
                        "eth_getTransactionReceipt",
                        json!([hash]),
                    )?;
                    if let Some(receipt) = receipt {
                        return Ok(receipt);
                    }
                    if Instant::now() >= deadline {
                        return Err(EvmError::new(format!(
                            "{venue} {label} ({hash}) has no receipt after {wait:?}; \
                             reconcile it before restarting"
                        )));
                    }
                    thread::sleep(UNCONFIRMED_RECEIPT_POLL);
                }
            }
        }
    }

    /// Block until no send is in flight. Bounded: a send that outlives
    /// `QUIESCE_TIMEOUT` has already broken the timeout the HTTP client enforces.
    pub(crate) fn await_quiesced(&self) {
        let deadline = Instant::now() + QUIESCE_TIMEOUT;
        while self.in_flight.load(Ordering::SeqCst) > 0 {
            if Instant::now() >= deadline {
                eprintln!(
                    "{} sends still in flight after {QUIESCE_TIMEOUT:?}; refreshing nonce anyway",
                    self.venue
                );
                return;
            }
            thread::sleep(QUIESCE_POLL);
        }
    }

    fn run<R>(
        self,
        signed: SignedTransaction,
        label: String,
        done: impl FnOnce(SendOutcome<R>, ActionLifecycleTimestamps),
    ) where
        R: for<'de> Deserialize<'de>,
    {
        let _in_flight = InFlightGuard(self.in_flight.clone());
        let send_start_ts = now_timestamp_ns();
        let outcome = if self.sync_unsupported.load(Ordering::Relaxed) {
            self.send_async(&signed, &label)
        } else {
            let result = self
                .rpc
                .nullable::<R>("eth_sendRawTransactionSync", json!([hex_data(&signed.raw)]));
            match result {
                Ok(Some(receipt)) => SendOutcome::Receipt(receipt, now_timestamp_ns()),
                Ok(None) => self.unconfirmed(&signed, &label, "no receipt".to_owned()),
                Err(error) if error.code == Some(METHOD_NOT_FOUND_CODE) => {
                    if !self.sync_unsupported.swap(true, Ordering::Relaxed) {
                        eprintln!(
                            "{} eth_sendRawTransactionSync unsupported (-32601); falling back to eth_sendRawTransaction",
                            self.venue
                        );
                    }
                    self.send_async(&signed, &label)
                }
                Err(error) if error.may_be_live || error.code == Some(SYNC_SEND_TIMEOUT_CODE) => {
                    // A gateway error may mean the node never saw the transaction.
                    // Resending the same bytes is harmless if it did ("already known").
                    let resend = self.rpc.nullable::<String>(
                        "eth_sendRawTransaction",
                        json!([hex_data(&signed.raw)]),
                    );
                    // Not fatal on its own: the original send may still be live, and
                    // the receipt poll decides. Worth seeing when an endpoint is down.
                    if let Err(resend_error) = resend {
                        eprintln!(
                            "{} resend for {label} failed: {}",
                            self.venue, resend_error.message
                        );
                    }
                    self.unconfirmed(&signed, &label, error.message)
                }
                Err(error) if is_already_known(&error.message) => {
                    self.unconfirmed(&signed, &label, error.message)
                }
                Err(error) => self.refused(&signed, error),
            }
        };
        // The call returns only with the node's answer, so nothing measures
        // `send_done_ts`, when the request was written.
        let timing = ActionLifecycleTimestamps {
            send_start_ts: Some(send_start_ts),
            ..ActionLifecycleTimestamps::default()
        };
        done(outcome, timing);
    }

    fn send_async<R>(&self, signed: &SignedTransaction, label: &str) -> SendOutcome<R> {
        match self
            .rpc
            .nullable::<String>("eth_sendRawTransaction", json!([hex_data(&signed.raw)]))
        {
            Ok(_) => SendOutcome::Unconfirmed,
            Err(error) if is_already_known(&error.message) => SendOutcome::Unconfirmed,
            Err(error) if error.may_be_live => self.unconfirmed(signed, label, error.message),
            Err(error) => self.refused(signed, error),
        }
    }

    fn refused<R>(&self, signed: &SignedTransaction, error: RpcCallError) -> SendOutcome<R> {
        if is_nonce_error(&error.message) {
            self.nonce_stale.store(true, Ordering::Relaxed);
        } else {
            // The node rejected it, so this nonce never lands. Later sends
            // are already live above it; reuse it instead of refetching.
            self.release_nonce(signed.nonce);
        }
        SendOutcome::Refused(error)
    }

    fn unconfirmed<R>(
        &self,
        signed: &SignedTransaction,
        label: &str,
        reason: String,
    ) -> SendOutcome<R> {
        eprintln!(
            "{} sync send for {label} ({}) unconfirmed, polling receipt: {reason}",
            self.venue, signed.hash
        );
        SendOutcome::Unconfirmed
    }
}

/// Whether a node rejected a transaction because it already holds the same one.
/// That transaction can still land, so this is not a refusal.
pub(crate) fn is_already_known(message: &str) -> bool {
    message.to_ascii_lowercase().contains("already known")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;
    use serde_json::Value;
    use std::sync::mpsc;

    fn sender(url: &str) -> SyncSender {
        SyncSender::new("Test", url, NonceSequence::default()).unwrap()
    }

    fn fetch(nonce: u64) -> impl FnOnce() -> Result<u64, ()> {
        move || Ok(nonce)
    }

    fn signed(nonce: u64) -> SignedTransaction {
        SignedTransaction::new(vec![2, nonce as u8], nonce, 21_000)
    }

    /// 10, 11 and 12 go out in parallel and 10 is rejected. 11 and 12 are already
    /// live at the node, so the next send must fill the hole at 10 and the one
    /// after it must continue at 13 rather than colliding with the live 11.
    #[test]
    fn a_rejected_nonce_is_reused_and_live_nonces_are_not_reissued() {
        let sender = sender("http://127.0.0.1:1");
        let issued: Vec<u64> = (0..3)
            .map(|_| sender.next_nonce(fetch(10)).unwrap())
            .collect();
        assert_eq!(issued, [10, 11, 12]);

        sender.release_nonce(10);

        assert_eq!(sender.next_nonce(fetch(99)).unwrap(), 10);
        assert_eq!(sender.next_nonce(fetch(99)).unwrap(), 13);
    }

    /// A nonce error means the chain disagrees with the sequence, so the local
    /// sequence and anything held for reuse are both discarded.
    #[test]
    fn a_nonce_error_refetches_and_drops_reusable_nonces() {
        let sender = sender("http://127.0.0.1:1");
        assert_eq!(sender.next_nonce(fetch(10)).unwrap(), 10);
        sender.release_nonce(10);
        sender.nonce_stale.store(true, Ordering::Relaxed);

        assert_eq!(sender.next_nonce(fetch(20)).unwrap(), 20);
    }

    #[test]
    fn sends_are_refused_once_the_in_flight_ceiling_is_reached() {
        let sender = sender("http://127.0.0.1:1");
        assert_eq!(sender.next_nonce(fetch(10)).unwrap(), 10);
        sender
            .in_flight
            .store(MAX_IN_FLIGHT_SENDS, Ordering::SeqCst);

        let error = sender
            .send::<Value>(signed(10), "c1".to_owned(), |_, _| {
                panic!("a refused send must not run")
            })
            .expect_err("should refuse past the ceiling");

        assert!(error.to_string().contains("already in flight"), "{error}");
        // Refusing must not consume a slot, and frees the nonce for the next send.
        assert_eq!(sender.in_flight.load(Ordering::SeqCst), MAX_IN_FLIGHT_SENDS);
        assert_eq!(sender.next_nonce(fetch(99)).unwrap(), 10);
    }

    #[test]
    fn nonce_refresh_waits_for_in_flight_sends() {
        let sender = sender("http://127.0.0.1:1");
        sender.in_flight.fetch_add(1, Ordering::SeqCst);
        let guard = InFlightGuard(sender.in_flight.clone());
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            drop(guard);
        });

        // Refreshing here would reissue the nonce the in-flight send already holds.
        let start = Instant::now();
        sender.await_quiesced();
        assert_eq!(sender.in_flight.load(Ordering::SeqCst), 0);
        assert!(start.elapsed() >= Duration::from_millis(50));
    }

    fn outcome(sender: &SyncSender, nonce: u64) -> (SendOutcome<Value>, ActionLifecycleTimestamps) {
        let (done_tx, done_rx) = mpsc::channel();
        sender
            .send(signed(nonce), "c1".to_owned(), move |outcome, timing| {
                done_tx.send((outcome, timing)).unwrap();
            })
            .unwrap();
        done_rx.recv_timeout(Duration::from_secs(10)).unwrap()
    }

    #[test]
    fn a_receipt_comes_back_with_the_call_timing() {
        let (url, server) = mock_rpc(vec![(
            "eth_sendRawTransactionSync",
            json!({"result": {"status": "0x1"}}),
        )]);
        let sender = sender(&url);

        let (outcome, timing) = outcome(&sender, 0);

        let SendOutcome::Receipt(receipt, answered) = outcome else {
            panic!("no receipt");
        };
        assert_eq!(receipt["status"], "0x1");
        assert!(timing.send_start_ts.unwrap() <= answered);
        assert_eq!(timing.send_done_ts, None);
        server.join().unwrap();
    }

    /// A timeout may still land, so the same bytes are resent and the caller is
    /// told to poll rather than that the send failed.
    #[test]
    fn a_timeout_resends_the_same_bytes_and_is_unconfirmed() {
        let (url, server) = mock_rpc(vec![
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": SYNC_SEND_TIMEOUT_CODE, "message": "not included"}}),
            ),
            (
                "eth_sendRawTransaction",
                json!({"error": {"code": -32000, "message": "already known"}}),
            ),
        ]);
        let sender = sender(&url);

        let (outcome, _) = outcome(&sender, 0);

        assert!(matches!(outcome, SendOutcome::Unconfirmed));
        let params = server.join().unwrap();
        assert_eq!(params[0], params[1]);
    }

    /// The node already holds these exact bytes, so the transaction may land:
    /// the caller must poll for it, and its nonce must not be handed out again.
    #[test]
    fn an_already_known_sync_send_is_unconfirmed_and_keeps_its_nonce() {
        let (url, server) = mock_rpc(vec![(
            "eth_sendRawTransactionSync",
            json!({"error": {"code": -32000, "message": "already known"}}),
        )]);
        let sender = sender(&url);
        let nonce = sender.next_nonce(fetch(5)).unwrap();

        let (outcome, _) = self::outcome(&sender, nonce);

        assert!(matches!(outcome, SendOutcome::Unconfirmed));
        assert_eq!(sender.next_nonce(fetch(99)).unwrap(), 6);
        server.join().unwrap();
    }

    #[test]
    fn a_refusal_frees_its_nonce_but_a_nonce_error_refetches() {
        let (url, server) = mock_rpc(vec![
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "insufficient funds"}}),
            ),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "nonce too low"}}),
            ),
        ]);
        let sender = sender(&url);
        let nonce = sender.next_nonce(fetch(5)).unwrap();

        let (outcome, _) = self::outcome(&sender, nonce);
        assert!(
            matches!(outcome, SendOutcome::Refused(error) if error.message.contains("insufficient funds"))
        );
        let nonce = sender.next_nonce(fetch(99)).unwrap();
        assert_eq!(nonce, 5, "reuses the unsent nonce");

        let (outcome, _) = self::outcome(&sender, nonce);
        assert!(matches!(outcome, SendOutcome::Refused(_)));
        assert_eq!(sender.next_nonce(fetch(9)).unwrap(), 9, "refetched");
        server.join().unwrap();
    }

    #[test]
    fn method_not_found_falls_back_to_async_send_and_remembers() {
        let (url, server) = mock_rpc(vec![
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": METHOD_NOT_FOUND_CODE, "message": "Method not found"}}),
            ),
            (
                "eth_sendRawTransaction",
                json!({"result": "0x0000000000000000000000000000000000000000000000000000000000000001"}),
            ),
            // Subsequent send skips eth_sendRawTransactionSync and goes straight to eth_sendRawTransaction.
            (
                "eth_sendRawTransaction",
                json!({"result": "0x0000000000000000000000000000000000000000000000000000000000000002"}),
            ),
        ]);
        let sender = sender(&url);

        let (first, _) = outcome(&sender, 0);
        assert!(matches!(first, SendOutcome::Unconfirmed));
        let (second, _) = outcome(&sender, 1);
        assert!(matches!(second, SendOutcome::Unconfirmed));
        let params = server.join().unwrap();
        assert_eq!(params.len(), 3);
        assert_eq!(params[0], params[1]);
    }
}
