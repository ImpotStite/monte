//! Settling unconfirmed sends before a venue's fatal-error sweep.
//!
//! Waiting only for in-flight send threads to return is not enough: a sync send
//! that timed out returns `Unconfirmed`, leaving its transaction live in the
//! mempool. If the sweep then sees an empty book and stops, that transaction
//! can still be mined later and place an unmanaged limit order or execute an
//! IOC after shutdown.
//!
//! Before sweeping resting orders, this module settles every unresolved pending
//! transaction in ascending nonce order: if it has not already been mined, it
//! submits a 0-value self-transfer at the same nonce with bumped fees to
//! invalidate the original order transaction on chain. If any nonce still
//! cannot be confirmed or replaced, the sweep still runs to cancel whatever is
//! already resting, and then returns an error naming the unresolved
//! transactions so the operator is never given a false all-clear.

use super::{OUTSIDE_SENDER, Result, RpcTransport, SendState, error};
use crate::evm::hex::{hex_data, parse_contract_address};
use crate::evm::nonce::{NonceSequence, is_nonce_error};
use crate::evm::signer::Eip1559Transaction;
use crate::evm::sync_send::{
    SYNC_SEND_TIMEOUT_CODE, SignedTransaction, SyncSender, is_already_known,
};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::{Duration, Instant};

/// Gas limit for a 0-value self-transfer used to invalidate an unconfirmed
/// transaction at the same nonce.
const REPLACEMENT_NOOP_GAS: u64 = 21_000;

/// How long to keep polling the account's confirmed nonce when a replacement
/// send returns without a receipt or is refused as a nonce error while a
/// load-balanced node catches up.
#[cfg(not(test))]
const SETTLE_POLL_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(test)]
const SETTLE_POLL_TIMEOUT: Duration = Duration::from_millis(500);

/// Interval between confirmed-nonce checks while waiting for a replacement to
/// settle.
#[cfg(not(test))]
const SETTLE_POLL_INTERVAL: Duration = Duration::from_millis(200);
#[cfg(test)]
const SETTLE_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// Brief pause before reading resting orders when an original unconfirmed
/// transaction was just confirmed as mined, so load-balanced RPC nodes catch
/// up before `eth_call` reads `"latest"`.
#[cfg(not(test))]
const SETTLE_AFTER_MINED: Duration = Duration::from_secs(1);
#[cfg(test)]
const SETTLE_AFTER_MINED: Duration = Duration::from_millis(10);

struct Unresolved {
    hash: String,
    nonce: u64,
    max_fee_per_gas: u128,
    max_priority_fee_per_gas: u128,
}

enum SettledAs {
    /// Our 0-value replacement mined, so the original order tx cannot execute.
    Replaced,
    /// The original tx (or another tx at its nonce) mined; a resting order may
    /// have been placed in a very recent block.
    OriginalMined,
}

impl RpcTransport {
    /// Send each `(data, gas_limit)` call and block until it has a receipt,
    /// for a fatal sweep after the transport has stopped. Bypasses any latched
    /// fault, avoids `poll()` (which fails on faults, reorgs, or timed-out
    /// pending transactions and may have an off-thread reader attached), uses
    /// a fresh [`SyncSender`] so a saturated in-flight count cannot block
    /// cleanup, and re-seeds the nonce from the chain so an outside sender or
    /// prior nonce gap does not prevent cancels from landing.
    pub(crate) fn send_sweep_and_await_receipts(
        &mut self,
        calls: Vec<(Vec<u8>, u64)>,
    ) -> Result<()> {
        if calls.is_empty() {
            return Ok(());
        }
        let signer = &self.signer;
        let to = parse_contract_address(&self.contract)?;
        let (max_fee_per_gas, max_priority_fee_per_gas) = self.fees.current();
        let sender = SyncSender::new(self.venue, self.rpc.url(), NonceSequence::default())?;
        let pending_nonce = self.rpc.hex_u64(
            "eth_getTransactionCount",
            json!([self.address(), "pending"]),
        )?;
        let mut nonce = self
            .sweep_next_nonce
            .map_or(pending_nonce, |next| pending_nonce.max(next));
        for (data, gas_limit) in calls {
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
            let raw = signer
                .sign_eip1559(&transaction)
                .map_err(|_| error(format!("{} transaction signing failed", self.venue)))?;
            let signed = SignedTransaction::new(raw, nonce, gas_limit);
            let receipt = sender.send_and_await_receipt(
                signed,
                &format!("fatal sweep nonce {nonce}"),
                self.config.pending_timeout,
            )?;
            self.gas_spent.charge_for_chain(
                self.chain_id,
                gas_limit,
                receipt["gasUsed"].as_str(),
                receipt["effectiveGasPrice"].as_str(),
            );
            nonce = nonce
                .checked_add(1)
                .ok_or_else(|| error("nonce overflow"))?;
            self.sweep_next_nonce = Some(nonce);
        }
        Ok(())
    }

    /// Wait for in-flight send threads, settle every unconfirmed transaction,
    /// then run `sweep` (typically [`crate::resting_at_startup::cancel_resting`]).
    ///
    /// If any transaction cannot be confirmed or replaced, `sweep` still runs
    /// so already-resting orders are cancelled when possible, and this returns
    /// an error naming the unresolved transactions.
    pub(crate) fn sweep_after_fatal(
        &mut self,
        sweep: impl FnOnce(&mut Self) -> Result<usize>,
    ) -> Result<usize> {
        let settled = self.settle_sends_for_sweep();
        let cancels = sweep(self);
        match (settled, cancels) {
            (Ok(()), Ok(cancels)) => Ok(cancels),
            (Err(settle_err), Ok(cancels)) => Err(error(format!(
                "{settle_err} (cancelled {cancels} resting orders)"
            ))),
            (Ok(()), Err(cancel_err)) => Err(cancel_err),
            (Err(settle_err), Err(cancel_err)) => Err(error(format!(
                "{settle_err}; resting-order cancel also failed: {cancel_err}"
            ))),
        }
    }

    /// Wait for in-flight send threads, drain their outcomes, and confirm or
    /// replace every transaction in `self.pending` that does not yet have an
    /// executed receipt.
    pub(crate) fn settle_sends_for_sweep(&mut self) -> Result<()> {
        let in_flight_before: HashSet<String> = self
            .pending
            .iter()
            .filter(|(_, pending)| matches!(pending.state, SendState::InFlight))
            .map(|(hash, _)| hash.clone())
            .collect();
        self.sender.await_quiesced();
        // Drain every finished send into `self.pending` without short-circuiting
        // on an earlier transport fault.
        let _ = self.collect_sent();

        let mut any_original_mined = false;
        for (hash, pending) in &self.pending {
            if matches!(pending.state, SendState::Executed(_)) {
                if let Some(next) = pending.nonce.checked_add(1) {
                    self.sweep_next_nonce =
                        Some(self.sweep_next_nonce.map_or(next, |cur| cur.max(next)));
                }
                if in_flight_before.contains(hash) {
                    any_original_mined = true;
                }
            }
        }

        let mut unresolved: Vec<Unresolved> = self
            .pending
            .iter()
            .filter(|(_, pending)| !matches!(pending.state, SendState::Executed(_)))
            .map(|(hash, pending)| Unresolved {
                hash: hash.clone(),
                nonce: pending.nonce,
                max_fee_per_gas: pending.max_fee_per_gas,
                max_priority_fee_per_gas: pending.max_priority_fee_per_gas,
            })
            .collect();
        if unresolved.is_empty() {
            if any_original_mined {
                std::thread::sleep(SETTLE_AFTER_MINED);
            }
            return Ok(());
        }
        unresolved.sort_by_key(|tx| tx.nonce);

        let outside_sender = self
            .fault
            .as_ref()
            .is_some_and(|fault| fault.message().contains(OUTSIDE_SENDER));

        let mut still_unresolved = Vec::new();
        let mut blocked_reason: Option<String> = None;
        for tx in &unresolved {
            if let Some(reason) = &blocked_reason {
                still_unresolved.push(format!(
                    "nonce {} ({}): blocked by earlier unresolved nonce ({reason})",
                    tx.nonce, tx.hash
                ));
                continue;
            }
            match self.settle_one(tx, outside_sender) {
                Ok(outcome) => {
                    if let Some(next) = tx.nonce.checked_add(1) {
                        self.sweep_next_nonce =
                            Some(self.sweep_next_nonce.map_or(next, |cur| cur.max(next)));
                    }
                    if matches!(outcome, SettledAs::OriginalMined) {
                        any_original_mined = true;
                    }
                }
                Err(err) => {
                    let reason = err.message().to_owned();
                    still_unresolved.push(format!("nonce {} ({}): {reason}", tx.nonce, tx.hash));
                    // EVM nonces execute strictly in order: once a lower nonce
                    // cannot be confirmed or replaced, higher nonces cannot mine
                    // either, and trying each one would multiply shutdown timeouts.
                    blocked_reason = Some(reason);
                }
            }
        }

        if any_original_mined {
            std::thread::sleep(SETTLE_AFTER_MINED);
        }

        if still_unresolved.is_empty() {
            return Ok(());
        }
        Err(error(format!(
            "{} has {} unconfirmed transaction(s) still pending after fatal error \
             (may still execute after shutdown): {}",
            self.venue,
            still_unresolved.len(),
            still_unresolved.join("; ")
        )))
    }

    fn settle_one(&mut self, tx: &Unresolved, outside_sender: bool) -> Result<SettledAs> {
        if let Ok(Some(_receipt)) = self
            .rpc
            .nullable::<Value>("eth_getTransactionReceipt", json!([tx.hash]))
        {
            self.pending.remove(&tx.hash);
            return Ok(SettledAs::OriginalMined);
        }
        if self.nonce_confirmed(tx.nonce) {
            self.pending.remove(&tx.hash);
            return Ok(SettledAs::OriginalMined);
        }
        if outside_sender {
            return Err(error(
                "not replacing while another sender is using this account",
            ));
        }
        let signer = &self.signer;
        let to = parse_contract_address(&self.address)?;
        let (cur_max, cur_prio) = self.fees.current();
        let replacement_ceiling = bump_fee(self.fees.max_fee_ceiling());
        let replacement_priority_ceiling = bump_fee(self.fees.priority_fee_ceiling());
        let max_fee_per_gas = bump_fee(tx.max_fee_per_gas)
            .max(cur_max)
            .min(replacement_ceiling);
        let max_priority_fee_per_gas = bump_fee(tx.max_priority_fee_per_gas)
            .max(cur_prio)
            .min(replacement_priority_ceiling)
            .min(max_fee_per_gas);
        let replacement = Eip1559Transaction {
            chain_id: self.chain_id,
            nonce: tx.nonce,
            max_priority_fee_per_gas,
            max_fee_per_gas,
            gas_limit: REPLACEMENT_NOOP_GAS,
            to,
            value: 0,
            data: Vec::new(),
        };
        let raw = signer
            .sign_eip1559(&replacement)
            .map_err(|_| error(format!("{} replacement signing failed", self.venue)))?;
        let signed = SignedTransaction::new(raw, tx.nonce, REPLACEMENT_NOOP_GAS);

        if self.sender.is_sync_unsupported() {
            return self.settle_one_async(tx, &signed);
        }

        match self
            .sender
            .rpc()
            .nullable::<Value>("eth_sendRawTransactionSync", json!([hex_data(&signed.raw)]))
        {
            Ok(Some(receipt)) => {
                self.gas_spent.charge_for_chain(
                    self.chain_id,
                    REPLACEMENT_NOOP_GAS,
                    receipt["gasUsed"].as_str(),
                    receipt["effectiveGasPrice"].as_str(),
                );
                self.pending.remove(&tx.hash);
                Ok(SettledAs::Replaced)
            }
            Ok(None) => {
                if self.wait_for_nonce_confirmed(tx.nonce) {
                    self.pending.remove(&tx.hash);
                    Ok(SettledAs::OriginalMined)
                } else {
                    Err(error(
                        "replacement send returned no receipt and nonce is still unconfirmed",
                    ))
                }
            }
            Err(err) if err.code == Some(super::super::sync_send::METHOD_NOT_FOUND_CODE) => {
                self.sender.mark_sync_unsupported();
                self.settle_one_async(tx, &signed)
            }
            // "already known": the node holds this replacement, so it can still mine.
            Err(err)
                if err.may_be_live
                    || err.code == Some(SYNC_SEND_TIMEOUT_CODE)
                    || is_already_known(&err.message) =>
            {
                if self.wait_for_nonce_confirmed(tx.nonce) {
                    self.pending.remove(&tx.hash);
                    Ok(SettledAs::OriginalMined)
                } else {
                    Err(error(format!(
                        "replacement send unconfirmed ({}) and nonce is still unconfirmed",
                        err.message
                    )))
                }
            }
            Err(refusal) if is_nonce_error(&refusal.message) => {
                if self.wait_for_nonce_confirmed(tx.nonce) {
                    self.pending.remove(&tx.hash);
                    Ok(SettledAs::OriginalMined)
                } else {
                    Err(error(format!(
                        "replacement refused ({}) and nonce is still unconfirmed",
                        refusal.message
                    )))
                }
            }
            Err(err) => {
                if self.nonce_confirmed(tx.nonce) {
                    self.pending.remove(&tx.hash);
                    Ok(SettledAs::OriginalMined)
                } else {
                    Err(error(format!("replacement send failed: {}", err.message)))
                }
            }
        }
    }

    fn settle_one_async(
        &mut self,
        tx: &Unresolved,
        signed: &SignedTransaction,
    ) -> Result<SettledAs> {
        match self
            .sender
            .rpc()
            .nullable::<String>("eth_sendRawTransaction", json!([hex_data(&signed.raw)]))
        {
            Ok(_) => {
                if !self.wait_for_nonce_confirmed(tx.nonce) {
                    return Err(error(
                        "replacement send via eth_sendRawTransaction unconfirmed and nonce is still unconfirmed",
                    ));
                }
                self.pending.remove(&tx.hash);
                if let Ok(Some(receipt)) = self
                    .rpc
                    .nullable::<Value>("eth_getTransactionReceipt", json!([&signed.hash]))
                {
                    self.gas_spent.charge_for_chain(
                        self.chain_id,
                        REPLACEMENT_NOOP_GAS,
                        receipt["gasUsed"].as_str(),
                        receipt["effectiveGasPrice"].as_str(),
                    );
                    Ok(SettledAs::Replaced)
                } else {
                    Ok(SettledAs::OriginalMined)
                }
            }
            Err(err) if err.may_be_live || is_already_known(&err.message) => {
                if self.wait_for_nonce_confirmed(tx.nonce) {
                    self.pending.remove(&tx.hash);
                    Ok(SettledAs::OriginalMined)
                } else {
                    Err(error(format!(
                        "replacement send unconfirmed ({}) and nonce is still unconfirmed",
                        err.message
                    )))
                }
            }
            Err(refusal) if is_nonce_error(&refusal.message) => {
                if self.wait_for_nonce_confirmed(tx.nonce) {
                    self.pending.remove(&tx.hash);
                    Ok(SettledAs::OriginalMined)
                } else {
                    Err(error(format!(
                        "replacement refused ({}) and nonce is still unconfirmed",
                        refusal.message
                    )))
                }
            }
            Err(err) => {
                if self.nonce_confirmed(tx.nonce) {
                    self.pending.remove(&tx.hash);
                    Ok(SettledAs::OriginalMined)
                } else {
                    Err(error(format!(
                        "replacement send via eth_sendRawTransaction failed: {}",
                        err.message
                    )))
                }
            }
        }
    }

    fn nonce_confirmed(&self, nonce: u64) -> bool {
        self.rpc
            .hex_u64("eth_getTransactionCount", json!([self.address, "latest"]))
            .is_ok_and(|confirmed| confirmed > nonce)
    }

    fn wait_for_nonce_confirmed(&self, nonce: u64) -> bool {
        let deadline = Instant::now() + SETTLE_POLL_TIMEOUT;
        loop {
            if self.nonce_confirmed(nonce) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(SETTLE_POLL_INTERVAL);
        }
    }
}

/// Bump a fee by 20% (at least 1 wei) so mempools accept the replacement
/// transaction at the same nonce. Intentionally allowed to exceed the `FeeCaps`
/// max-fee ceiling by 20% because mempools reject same-price replacements
/// and a `21,000`-gas self-transfer is ~17x cheaper than an order transaction.
fn bump_fee(fee: u128) -> u128 {
    fee.saturating_add((fee / 5).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::fees::FeeCaps;
    use crate::evm::signer::EvmLocalSigner;
    use crate::evm::sync_send::SyncSender;
    use crate::evm::transport::{
        LogTopics, MONAD_CHAIN_ID, Pending, RpcTransportConfig, address_topic,
    };
    use crate::mock_rpc::mock_rpc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const CONTRACT: &str = "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD";
    const EVENT_A: &str = "0x00000000000000000000000000000000000000000000000000000000000000a1";
    const MARKET: &str = "0x00000000000000000000000039fae95717cfd4bda22317f1c124660a166b6bec";

    fn transport(url: String) -> RpcTransport {
        let key = format!("{:064x}", 1);
        let config = RpcTransportConfig {
            rpc_url: url,
            private_key_hex: String::new(),
            fees: FeeCaps::fixed(100, 10),
            pending_timeout: Duration::from_secs(60),
        };
        let signer = EvmLocalSigner::from_private_key_hex(&key).unwrap();
        let owner = address_topic(&signer.address_hex()).unwrap();
        let topics = LogTopics(vec![vec![EVENT_A.into()], vec![MARKET.into()], vec![owner]]);
        let client = RpcTransport::unchecked(
            "Crystal",
            MONAD_CHAIN_ID,
            config,
            signer,
            CONTRACT.into(),
            topics,
        )
        .unwrap();
        client.sender.start_nonces_at(5);
        client
    }

    fn unconfirmed(nonce: u64, max_fee: u128, priority_fee: u128) -> Pending {
        Pending {
            submitted: Instant::now(),
            after_block: 10,
            nonce,
            max_fee_per_gas: max_fee,
            max_priority_fee_per_gas: priority_fee,
            gas_limit: 350_000,
            state: SendState::Unconfirmed,
            answered: None,
        }
    }

    #[test]
    fn bump_fee_adds_at_least_twenty_percent_and_one_wei() {
        assert_eq!(bump_fee(0), 1);
        assert_eq!(bump_fee(4), 5);
        assert_eq!(bump_fee(10), 12);
        assert_eq!(bump_fee(100), 120);
        assert_eq!(bump_fee(u128::MAX), u128::MAX);
    }

    /// An unconfirmed send that has not mined is invalidated on chain with a
    /// 0-value self-transfer at the same nonce before resting orders are swept.
    #[test]
    fn sweep_replaces_unconfirmed_nonce_with_noop_self_transfer() {
        // The transport caps are 100 and 10. Both ordinary and inflated
        // pending fees must yield the same bumped replacement fees (120, 12).
        assert_noop_replacement(100, 10);
        assert_noop_replacement(1_000_000, 1_000_000);
    }

    #[track_caller]
    fn assert_noop_replacement(max_fee: u128, priority_fee: u128) {
        let receipt = json!({
            "transactionHash": "0xrepl",
            "blockNumber": "0xc",
            "blockHash": "0x000000000000000000000000000000000000000000000000000000000000b00c",
            "transactionIndex": "0x0",
            "status": "0x1",
            "logs": [],
            "effectiveGasPrice": "0x78"
        });
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionReceipt", json!({"result": null})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_sendRawTransactionSync", json!({"result": receipt})),
        ]);
        let mut client = transport(url);
        client
            .pending
            .insert("0xorig".into(), unconfirmed(5, max_fee, priority_fee));

        let swept = AtomicUsize::new(0);
        let cancels = client
            .sweep_after_fatal(|t| {
                // Unconfirmed tx was settled and removed before the sweep runs,
                // and sweep_next_nonce advanced past it for subsequent cancels.
                assert!(t.pending.is_empty());
                assert_eq!(t.sweep_next_nonce, Some(6));
                swept.fetch_add(1, Ordering::SeqCst);
                Ok(0)
            })
            .unwrap();

        assert_eq!(cancels, 0);
        assert_eq!(swept.load(Ordering::SeqCst), 1);
        assert_eq!(client.gas_spent.wei(), REPLACEMENT_NOOP_GAS as u128 * 0x78);
        let calls = server.join().unwrap();
        assert_eq!(calls.len(), 3);
        let expected_signer = EvmLocalSigner::from_private_key_hex(&format!("{:064x}", 1)).unwrap();
        let expected_raw = expected_signer
            .sign_eip1559(&Eip1559Transaction {
                chain_id: MONAD_CHAIN_ID,
                nonce: 5,
                max_priority_fee_per_gas: 12,
                max_fee_per_gas: 120,
                gas_limit: REPLACEMENT_NOOP_GAS,
                to: parse_contract_address(&expected_signer.address_hex()).unwrap(),
                value: 0,
                data: Vec::new(),
            })
            .unwrap();
        assert_eq!(calls[2][0].as_str().unwrap(), hex_data(&expected_raw));
    }

    /// Pending entries that already have an executed receipt advance
    /// `sweep_next_nonce` so subsequent sweep cancels cannot regress behind
    /// them on a lagging node.
    #[test]
    fn sweep_advances_sweep_next_nonce_past_executed_pending_txs() {
        let (url, server) = mock_rpc(vec![]);
        let mut client = transport(url);
        client.pending.insert(
            "0xexec".into(),
            Pending {
                submitted: Instant::now(),
                after_block: 10,
                nonce: 8,
                max_fee_per_gas: 100,
                max_priority_fee_per_gas: 10,
                gas_limit: 350_000,
                state: SendState::Executed(json!({"status": "0x1"})),
                answered: None,
            },
        );

        let cancels = client
            .sweep_after_fatal(|t| {
                assert_eq!(t.sweep_next_nonce, Some(9));
                Ok(0)
            })
            .unwrap();
        assert_eq!(cancels, 0);
        assert!(server.join().unwrap().is_empty());
    }

    /// If the unconfirmed send already mined before the sweep, no replacement
    /// is sent and the sweep runs normally to cancel whatever it placed.
    #[test]
    fn sweep_accepts_unconfirmed_tx_that_mined_before_sweep() {
        let receipt = json!({
            "transactionHash": "0xorig",
            "blockNumber": "0xb",
            "status": "0x1",
            "logs": []
        });
        let (url, server) = mock_rpc(vec![(
            "eth_getTransactionReceipt",
            json!({"result": receipt}),
        )]);
        let mut client = transport(url);
        client
            .pending
            .insert("0xorig".into(), unconfirmed(5, 100, 10));

        let cancels = client.sweep_after_fatal(|_| Ok(1)).unwrap();
        assert_eq!(cancels, 1);
        assert!(client.pending.is_empty());
        assert_eq!(server.join().unwrap().len(), 1);
    }

    /// If the replacement is refused with a nonce error because the original
    /// transaction mined in the meantime, confirming the account nonce clears
    /// it and lets the sweep succeed.
    #[test]
    fn sweep_handles_original_tx_mining_during_replacement() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionReceipt", json!({"result": null})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "nonce too low"}}),
            ),
            ("eth_getTransactionCount", json!({"result": "0x6"})),
        ]);
        let mut client = transport(url);
        client
            .pending
            .insert("0xorig".into(), unconfirmed(5, 100, 10));

        let cancels = client.sweep_after_fatal(|_| Ok(1)).unwrap();
        assert_eq!(cancels, 1);
        assert!(client.pending.is_empty());
        assert_eq!(server.join().unwrap().len(), 4);
    }

    /// When an unconfirmed transaction cannot be confirmed or replaced, the
    /// sweep still runs (so already-resting orders are cancelled) and then
    /// returns an error instead of a false all-clear.
    #[test]
    fn sweep_errors_when_unconfirmed_tx_cannot_be_settled() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionReceipt", json!({"result": null})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "replacement transaction underpriced"}}),
            ),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
        ]);
        let mut client = transport(url);
        client
            .pending
            .insert("0xorig".into(), unconfirmed(5, 100, 10));

        let swept = AtomicUsize::new(0);
        let err = client
            .sweep_after_fatal(|_| {
                swept.fetch_add(1, Ordering::SeqCst);
                Ok(0)
            })
            .unwrap_err();

        assert_eq!(swept.load(Ordering::SeqCst), 1);
        assert!(
            err.message()
                .contains("unconfirmed transaction(s) still pending"),
            "unexpected error: {}",
            err.message()
        );
        assert!(err.message().contains("nonce 5 (0xorig)"));
        assert!(err.message().contains("cancelled 0 resting orders"));
        assert_eq!(server.join().unwrap().len(), 4);
    }

    /// Multiple unresolved nonces are settled in ascending order; if a lower
    /// nonce cannot be settled, higher nonces are immediately reported as
    /// blocked without extra RPC calls.
    #[test]
    fn sweep_stops_replacing_higher_nonces_when_lower_nonce_is_stuck() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionReceipt", json!({"result": null})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "insufficient funds"}}),
            ),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
        ]);
        let mut client = transport(url);
        // Insert out of nonce order to verify sorting.
        client
            .pending
            .insert("0xsecond".into(), unconfirmed(6, 100, 10));
        client
            .pending
            .insert("0xfirst".into(), unconfirmed(5, 100, 10));

        let err = client.sweep_after_fatal(|_| Ok(0)).unwrap_err();
        assert!(err.message().contains("2 unconfirmed transaction(s)"));
        assert!(err.message().contains("nonce 5 (0xfirst)"));
        assert!(
            err.message()
                .contains("nonce 6 (0xsecond): blocked by earlier")
        );
        assert_eq!(server.join().unwrap().len(), 4);
    }

    /// With an outside-sender fault, the sweep does not send replacements for
    /// nonces another sender may own, and reports any still-pending tx as an
    /// error.
    #[test]
    fn sweep_does_not_replace_when_outside_sender_fault_is_set() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionReceipt", json!({"result": null})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
        ]);
        let mut client = transport(url);
        client.fault = Some(client.outside_sender("confirmed nonce 7"));
        client
            .pending
            .insert("0xorig".into(), unconfirmed(5, 100, 10));

        let err = client.sweep_after_fatal(|_| Ok(0)).unwrap_err();
        assert!(err.message().contains("not replacing while another sender"));
        assert_eq!(server.join().unwrap().len(), 2);
    }

    /// When all pending sends already have executed receipts (or none are
    /// pending), no settlement RPC calls are made.
    #[test]
    fn sweep_makes_no_settlement_calls_when_nothing_is_unconfirmed() {
        let (url, server) = mock_rpc(vec![]);
        let mut client = transport(url);
        client.sender = SyncSender::new(
            "Crystal",
            &client.config.rpc_url,
            crate::evm::nonce::NonceSequence::starting_at(5),
        )
        .unwrap();

        let cancels = client.sweep_after_fatal(|_| Ok(2)).unwrap();
        assert_eq!(cancels, 2);
        assert!(server.join().unwrap().is_empty());
    }

    /// An EIP-7966 sync-send timeout (code 4) on the replacement polls the
    /// account's confirmed nonce until the nonce settles.
    #[test]
    fn sweep_polls_confirmed_nonce_after_eip7966_sync_send_timeout() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionReceipt", json!({"result": null})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": SYNC_SEND_TIMEOUT_CODE, "message": "timeout"}}),
            ),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_getTransactionCount", json!({"result": "0x6"})),
        ]);
        let mut client = transport(url);
        client
            .pending
            .insert("0xorig".into(), unconfirmed(5, 100, 10));

        let cancels = client.sweep_after_fatal(|_| Ok(0)).unwrap();
        assert_eq!(cancels, 0);
        assert!(client.pending.is_empty());
        assert_eq!(server.join().unwrap().len(), 5);
    }

    /// A node that answers "already known" holds the replacement, so the sweep
    /// polls the confirmed nonce for it to mine, on both send methods.
    #[test]
    fn sweep_polls_confirmed_nonce_when_replacement_is_already_known() {
        for method in ["eth_sendRawTransactionSync", "eth_sendRawTransaction"] {
            let (url, server) = mock_rpc(vec![
                ("eth_getTransactionReceipt", json!({"result": null})),
                ("eth_getTransactionCount", json!({"result": "0x5"})),
                (
                    method,
                    json!({"error": {"code": -32000, "message": "already known"}}),
                ),
                ("eth_getTransactionCount", json!({"result": "0x5"})),
                ("eth_getTransactionCount", json!({"result": "0x6"})),
            ]);
            let mut client = transport(url);
            if method == "eth_sendRawTransaction" {
                client.sender.mark_sync_unsupported();
            }
            client
                .pending
                .insert("0xorig".into(), unconfirmed(5, 100, 10));

            let cancels = client.sweep_after_fatal(|_| Ok(0)).unwrap();
            assert_eq!(cancels, 0, "{method}");
            assert!(client.pending.is_empty(), "{method}");
            assert_eq!(server.join().unwrap().len(), 5, "{method}");
        }
    }

    /// With unset `FeeCaps::default()`, replacement fees are bounded by
    /// `bump_fee(DEFAULT_MAX_FEE_PER_GAS_WEI)` and
    /// `bump_fee(DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI)` even when `eth_gasPrice`
    /// is inflated.
    #[test]
    fn sweep_clamps_replacement_fee_under_default_caps() {
        use crate::evm::fees::{DEFAULT_MAX_FEE_PER_GAS_WEI, DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI};
        let receipt = json!({
            "transactionHash": "0xrepl",
            "blockNumber": "0xc",
            "blockHash": "0x000000000000000000000000000000000000000000000000000000000000b00c",
            "transactionIndex": "0x0",
            "status": "0x1",
            "logs": [],
            "effectiveGasPrice": "0x174876e800"
        });
        let (url, server) = mock_rpc(vec![
            (
                "eth_gasPrice",
                json!({"result": "0xffffffffffffffffffffffff"}),
            ),
            ("eth_getTransactionReceipt", json!({"result": null})),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_sendRawTransactionSync", json!({"result": receipt})),
        ]);
        let key = format!("{:064x}", 1);
        let config = RpcTransportConfig {
            rpc_url: url,
            private_key_hex: String::new(),
            fees: FeeCaps::default(),
            pending_timeout: Duration::from_secs(60),
        };
        let signer = EvmLocalSigner::from_private_key_hex(&key).unwrap();
        let owner = address_topic(&signer.address_hex()).unwrap();
        let topics = LogTopics(vec![vec![EVENT_A.into()], vec![MARKET.into()], vec![owner]]);
        let mut client = RpcTransport::unchecked(
            "Crystal",
            MONAD_CHAIN_ID,
            config,
            signer,
            CONTRACT.into(),
            topics,
        )
        .unwrap();
        client.sender.start_nonces_at(5);
        client.pending.insert(
            "0xorig".into(),
            unconfirmed(
                5,
                DEFAULT_MAX_FEE_PER_GAS_WEI,
                DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI,
            ),
        );

        let cancels = client.sweep_after_fatal(|_| Ok(0)).unwrap();
        assert_eq!(cancels, 0);
        let calls = server.join().unwrap();
        let expected_signer = EvmLocalSigner::from_private_key_hex(&key).unwrap();
        let expected_raw = expected_signer
            .sign_eip1559(&Eip1559Transaction {
                chain_id: MONAD_CHAIN_ID,
                nonce: 5,
                max_priority_fee_per_gas: bump_fee(DEFAULT_MAX_PRIORITY_FEE_PER_GAS_WEI),
                max_fee_per_gas: bump_fee(DEFAULT_MAX_FEE_PER_GAS_WEI),
                gas_limit: REPLACEMENT_NOOP_GAS,
                to: parse_contract_address(&expected_signer.address_hex()).unwrap(),
                value: 0,
                data: Vec::new(),
            })
            .unwrap();
        assert_eq!(calls[3][0].as_str().unwrap(), hex_data(&expected_raw));
    }
}
