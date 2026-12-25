//! The KURU2 Relay shutdown sweep: after the strategy's shutdown cancels,
//! cancel whatever the account still rests in the market.
//!
//! The strategy's cancels name only the orders it knows of. One whose Relay
//! reply was lost (a timeout or a dropped connection after the request went
//! out) can rest on the book with nothing tracking it: the send is fatal, but
//! Relay may already have broadcast it. Resending is no fix, since Relay does
//! not deduplicate intents and a second copy could land first and make ours
//! read as failed. So instead the sweep reads the chain:
//!
//! 1. Close the [`SigningGate`] the send workers sign through. No intent of
//!    this run is signed after that, and the latest deadline signed is known.
//! 2. Wait out that deadline on the host clock, then wait for a finalized block
//!    stamped strictly past it. Past that block, no intent of this run can
//!    still land, and pinning the slot reads to it keeps a lagging or
//!    load-balanced node from answering from an older view.
//! 3. Cancel every occupied slot and read the slots again at the cancel's
//!    block, as startup does.

use super::lost_intent::{CHAIN_CATCH_UP, finalized_block_past};
use super::relay_send::Kuru2Relay;
use super::startup::cancel_kuru2_resting_slots;
use super::*;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// The [`RelayError`](super::relay::RelayError) code of an intent the gate
/// refused to sign.
pub(super) const SIGNING_CLOSED: &str = "SIGNING_CLOSED";

/// Waited past the latest deadline: the wallet checks it against the block's
/// timestamp, in whole seconds, which can trail this host's clock.
#[cfg(not(test))]
pub(super) const BLOCK_TIME_MARGIN: Duration = Duration::from_secs(2);
#[cfg(test)]
pub(super) const BLOCK_TIME_MARGIN: Duration = Duration::from_millis(200);

#[derive(Debug, Default)]
struct GateState {
    closed: bool,
    latest_nonce: u64,
    latest_deadline: u64,
}

/// Shared by every send worker of a run. Each intent is admitted before it is
/// signed, so once the gate closes, the nonce and deadline it recorded bound
/// every intent the run signed.
#[derive(Clone, Debug, Default)]
pub(crate) struct SigningGate(Arc<Mutex<GateState>>);

impl SigningGate {
    /// Whether an intent with `nonce` and `deadline` (unix seconds) may be
    /// signed, recording both if so.
    pub(super) fn admit(&self, nonce: u64, deadline: u64) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if state.closed {
            return false;
        }
        state.latest_nonce = state.latest_nonce.max(nonce);
        state.latest_deadline = state.latest_deadline.max(deadline);
        true
    }

    /// Refuse every later intent. Returns the latest nonce and deadline signed.
    pub(super) fn close(&self) -> (u64, u64) {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        state.closed = true;
        (state.latest_nonce, state.latest_deadline)
    }
}

/// What the sweep needs once the send workers hold the trading keys: the
/// startup client for reads and receipts, and a copy of the first key's
/// Relay session.
pub(in crate::kuru) struct Kuru2Sweep {
    client: KuruRpcTransactionClient,
    relay: Kuru2Relay,
    gate: SigningGate,
}

impl Kuru2Sweep {
    /// Put every key in `relays` behind one gate, and keep what the sweep
    /// needs. `client` is the startup client whose relays these were.
    pub(in crate::kuru) fn new(
        client: KuruRpcTransactionClient,
        relays: &mut [Kuru2Relay],
    ) -> Option<Self> {
        let gate = SigningGate::default();
        for relay in relays.iter_mut() {
            relay.use_gate(gate.clone());
        }
        Some(Self {
            client,
            relay: relays.first()?.clone(),
            gate,
        })
    }

    /// Stop signing, wait until nothing this run signed can land and the node's
    /// finalized block is past that deadline, then cancel every order the
    /// account rests in the market. Returns how many cancels were sent.
    pub(in crate::kuru) fn run(
        self,
        params: &KuruOrderBookParams,
    ) -> Result<usize, KuruClientError> {
        self.run_with_catch_up(params, CHAIN_CATCH_UP)
    }

    fn run_with_catch_up(
        mut self,
        params: &KuruOrderBookParams,
        catch_up: Duration,
    ) -> Result<usize, KuruClientError> {
        let context = &params.kuru2;
        let (latest_nonce, latest_deadline) = self.gate.close();
        let quiet_at = UNIX_EPOCH + Duration::from_secs(latest_deadline) + BLOCK_TIME_MARGIN;
        if let Ok(wait) = quiet_at.duration_since(SystemTime::now()) {
            eprintln!(
                "KURU2: waiting {:.1}s for this run's last intent to expire before the \
                 shutdown sweep",
                wait.as_secs_f64()
            );
            thread::sleep(wait);
        }
        // The host clock passing the deadline is not proof that the RPC node
        // has every block up to it: anchor the slot reads to a finalized block
        // stamped strictly after the latest signed deadline.
        let (anchor, _) = finalized_block_past(&self.client.rpc, latest_deadline, catch_up)?;
        self.client.kuru2_relays = vec![self.relay.for_sweep(&self.client.rpc, latest_nonce)?];
        cancel_kuru2_resting_slots(&mut self.client, context, "shutdown", Some(anchor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;
    use serde_json::{Value, json};

    const MARKET: &str = "0x2222222222222222222222222222222222222222";
    const ANCHOR: &str = "0x74cc22c";

    fn sweep_params() -> KuruOrderBookParams {
        let context = Arc::new(Kuru2Context::new(
            7,
            MARKET,
            100,
            10_000,
            Kuru2Gas::default(),
            SlotBook::with_occupants(&[]),
        ));
        KuruOrderBookParams::new(100_000_000, 1_000_000, 18, 6, context)
    }

    fn finalized(number: &str, timestamp: u64) -> (&'static str, Value) {
        (
            "eth_getBlockByNumber",
            json!({"result": {"number": number, "timestamp": format!("0x{timestamp:x}")}}),
        )
    }

    fn empty_slot_reads() -> Vec<(&'static str, Value)> {
        (0..slots::MAX_SLOTS)
            .map(|_| ("eth_call", json!({"result": format!("0x{:064x}", 0u64)})))
            .collect()
    }

    fn test_sweep(rpc_url: String, deadline: u64) -> Kuru2Sweep {
        let mut relays = vec![Kuru2Relay::for_test_key(
            "http://127.0.0.1:1".into(),
            1,
            3,
            0,
            true,
        )];
        let tx_client = KuruRpcTransactionClient::try_new(
            KuruRpcTransactionClientConfig::new(rpc_url, format!("{:064x}", 1))
                .with_chain_id(143)
                .with_fees(100, 2),
        )
        .unwrap();
        let sweep = Kuru2Sweep::new(tx_client, &mut relays).unwrap();
        assert!(sweep.gate.admit(10, deadline));
        sweep
    }

    #[test]
    fn a_closed_gate_admits_nothing_and_reports_what_it_admitted() {
        let gate = SigningGate::default();
        assert!(gate.admit(5, 100));
        assert!(gate.clone().admit(9, 90));
        assert_eq!(gate.close(), (9, 100));
        assert!(!gate.admit(10, 110));
        assert_eq!(gate.close(), (9, 100));
    }

    /// A node whose finalized block has not passed the latest signed deadline
    /// may not yet hold a lost placement: the sweep fails rather than reading
    /// stale empty slots and reporting zero cancels.
    #[test]
    fn the_shutdown_sweep_fails_when_the_finalized_block_stays_before_the_deadline() {
        let deadline = 1_000_000;
        let (rpc_url, rpc_server) = mock_rpc(vec![finalized(ANCHOR, deadline)]);
        let sweep = test_sweep(rpc_url, deadline);

        let error = sweep
            .run_with_catch_up(&sweep_params(), Duration::ZERO)
            .unwrap_err();

        assert!(
            error.to_string().contains("not past the intent deadline"),
            "{error}"
        );
        // No slot reads were attempted against a stale view.
        assert_eq!(rpc_server.join().unwrap().len(), 1);
    }

    /// The sweep waits for a finalized block strictly past the latest signed
    /// deadline and pins every slot read to that block, never `"latest"`.
    #[test]
    fn the_shutdown_sweep_pins_slot_reads_to_a_finalized_block_past_the_deadline() {
        let deadline = 1_000_000;
        let epoch = ("eth_call", json!({"result": format!("0x{:064x}", 3)}));
        let mut script = vec![
            // Stamped at the deadline: an intent could still have run in it.
            finalized("0x74cc22a", deadline),
            finalized(ANCHOR, deadline + 1),
            epoch,
        ];
        script.extend(empty_slot_reads());
        let (rpc_url, rpc_server) = mock_rpc(script);
        let sweep = test_sweep(rpc_url, deadline);

        let sent = sweep
            .run_with_catch_up(&sweep_params(), Duration::from_secs(5))
            .unwrap();

        assert_eq!(sent, 0);
        let params = rpc_server.join().unwrap();
        assert_eq!(params[0], json!(["finalized", false]));
        assert_eq!(params[1], json!(["finalized", false]));
        for call in &params[3..] {
            assert_eq!(call[1], ANCHOR);
        }
    }
}
