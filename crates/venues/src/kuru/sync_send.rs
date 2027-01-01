//! Kuru sends on the shared [`SyncSender`] (see `evm::sync_send`): one
//! `eth_sendRawTransactionSync` call per action, which returns the receipt once
//! the transaction's block executes.
//!
//! The signer thread here assigns nonces in order and signs; each send's outcome
//! becomes order events, a hash for the receipt poller, or a fatal. Any refusal,
//! including a nonce error, is fatal, and so is a send the sender refuses to
//! start, but none of them stops the signer, so graceful-shutdown cancels can
//! still be sent. The poller gives up on a hash after `KURU_RECEIPT_POLL_TIMEOUT`
//! and reports a fatal, unless the send's nonce is still unused: then it can
//! still land and is polled on (see `retry_or_expire`).

use super::*;
use crate::evm::sync_send::{SendOutcome, SyncSender};

pub(super) fn spawn(
    mut client: KuruRpcTransactionClient,
    params: KuruOrderBookParams,
    command_rx: mpsc::Receiver<KuruAsyncSendCommand>,
    submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
    event_tx: WakingSender<TimedKuruOrderEvent>,
    action_timing_tx: WakingSender<TimedActionLifecycle>,
    fatal_tx: WakingSender<KuruClientError>,
) -> JoinHandle<()> {
    let sender = SyncSender::new("Kuru", client.rpc.url(), client.live_nonces())
        .expect("failed to build Kuru sync send HTTP client");
    let outcomes = KuruSendOutcomes {
        rpc: sender.rpc().clone(),
        gas_spent: client.gas_spent.clone(),
        params,
        submitted_tx,
        event_tx,
        action_timing_tx,
        fatal_tx,
    };
    thread::Builder::new()
        .name("kuru-tx-sign".to_owned())
        .spawn(move || {
            // Ends on Shutdown or when the client is dropped.
            while let Ok(KuruAsyncSendCommand::Send(request)) = command_rx.recv() {
                let received = now_timestamp_ns();
                let nonce = match sender.next_nonce(|| client.fetch_pending_nonce()) {
                    Ok(nonce) => nonce,
                    Err(error) => {
                        let _ = outcomes.fatal_tx.send(error);
                        continue;
                    }
                };
                let signed = match client.sign_transaction(&request.request, nonce) {
                    Ok(signed) => signed,
                    Err(error) => {
                        // Keep running so graceful-shutdown cancels can still be sent.
                        sender.release_nonce(nonce);
                        let _ = outcomes.fatal_tx.send(error);
                        continue;
                    }
                };
                let (hash, gas_limit) = (signed.hash.clone(), signed.gas_limit);
                let sent_nonce = SentNonce {
                    from: client.address_hex(),
                    nonce,
                };
                let label = request.request.internal_order_id.to_string();
                let handler = outcomes.clone();
                // Failing to start a send must not kill the signer: it would take
                // graceful-shutdown cancels down with every later send.
                if let Err(error) = sender.send(signed, label, move |outcome, timing| {
                    let timing = ActionLifecycleTimestamps {
                        worker_receive_ts: Some(received),
                        ..timing
                    };
                    handler.finish(hash, gas_limit, sent_nonce, *request, outcome, timing)
                }) {
                    let _ = outcomes.fatal_tx.send(error.into());
                }
            }
        })
        .expect("failed to spawn Kuru tx sign worker")
}

/// Turns each send's outcome into what the client reports.
#[derive(Clone)]
struct KuruSendOutcomes {
    /// The sender's client, for reading revert reasons.
    rpc: JsonRpc,
    gas_spent: GasSpent,
    params: KuruOrderBookParams,
    submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
    event_tx: WakingSender<TimedKuruOrderEvent>,
    action_timing_tx: WakingSender<TimedActionLifecycle>,
    fatal_tx: WakingSender<KuruClientError>,
}

impl KuruSendOutcomes {
    fn finish(
        self,
        tx_hash: String,
        gas_limit: u64,
        nonce: SentNonce,
        request: PendingKuruTransactionRequest,
        outcome: SendOutcome<KuruRpcTransactionReceipt>,
        action_timing: ActionLifecycleTimestamps,
    ) {
        match outcome {
            SendOutcome::Receipt(receipt, answered) => {
                self.gas_spent
                    .charge(gas_limit, receipt.effective_gas_price.as_deref());
                for internal_order_id in request.pending.internal_order_ids() {
                    let _ = self
                        .action_timing_tx
                        .send(TimedActionLifecycle::new(internal_order_id, action_timing));
                }
                let submit_start = action_timing.send_start_ts.unwrap_or_default();
                // The node puts the block's time on each log; a receipt
                // without logs, or a node that leaves it out, has none.
                let block_number = receipt
                    .block_number
                    .as_deref()
                    .and_then(|hex| parse_hex_u64(hex).ok());
                let block_ts = receipt.log_block_timestamp_ns().ok().flatten();
                let receipt =
                    receipt.into_kuru_receipt(submit_start, answered, block_number, block_ts);
                let timing = ResponseLifecycleTimestamps {
                    answer_observed_ts: Some(answered),
                    venue_ts: block_ts,
                    ..ResponseLifecycleTimestamps::default()
                };
                let events = revert::annotate_reverted_events(
                    events_for_kuru_receipt(&request.pending, &receipt, &self.params),
                    &receipt,
                    &self.rpc,
                );
                for event in events {
                    let _ = self.event_tx.send(TimedKuruOrderEvent::new(event, timing));
                }
            }
            SendOutcome::Unconfirmed => {
                self.poll(tx_hash, gas_limit, nonce, request, action_timing)
            }
            SendOutcome::Refused(error) => {
                let _ = self.fatal_tx.send(error.into());
            }
        }
    }

    fn poll(
        self,
        tx_hash: String,
        gas_limit: u64,
        nonce: SentNonce,
        request: PendingKuruTransactionRequest,
        action_timing: ActionLifecycleTimestamps,
    ) {
        if self
            .submitted_tx
            .send(SubmittedKuruTransaction {
                tx_hash,
                pending: request.pending,
                action_timing,
                gas_limit,
                // Direct sends are ordered by the account nonce; nobody waits.
                settled: SettleSignal::default(),
                never_ran: None,
                nonce: Some(nonce),
                intent: None,
                timed: false,
            })
            .is_err()
        {
            let _ = self.fatal_tx.send(KuruClientError::new(
                "Kuru receipt poll worker disconnected before transaction could be tracked",
            ));
        }
    }
}

/// Fetch the gas price now and keep it fresh until the client is dropped.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::hex::hex_data;
    use crate::mock_rpc::mock_rpc;
    use serde_json::Value;
    use std::time::Instant;

    const MARKET: &str = "0x00000000000000000000000000000000000000aa";
    /// What a one-cancel packed call is priced at.
    fn cancel_gas() -> u64 {
        let gas = v2::Kuru2Gas::default();
        gas.packed_base + gas.packed_per_op
    }

    fn client(url: &str) -> KuruAsyncExecutionClient {
        let config = KuruRpcTransactionClientConfig::new(
            url,
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .with_chain_id(143)
        .with_fees(100, 2);
        // The account rests order 7, which `cancel` cancels.
        let params = test_params(&[(0, 7)]);
        KuruAsyncExecutionClient::new(KuruRpcTransactionClient::try_new(config).unwrap(), params)
    }

    fn cancel(client: &mut KuruAsyncExecutionClient) {
        client
            .cancel_order(KuruCancelOrderRequest {
                timestamp: 1,
                internal_order_id: InternalOrderId::from("c1"),
                venue_order_id: VenueOrderId::from("7"),
                instrument: InstrumentId::from("KURU2.XAUT0USDC"),
                market_address: MARKET.to_owned(),
                side: Side::Buy,
                is_buy: true,
            })
            .unwrap();
    }

    fn receipt(status: &str) -> Value {
        json!({"result": {"transactionHash": "0x01", "status": status, "blockNumber": "0x10", "logs": [], "effectiveGasPrice": "0x64"}})
    }

    fn wait_for_events(
        client: &mut KuruAsyncExecutionClient,
        count: usize,
    ) -> Vec<TimedKuruOrderEvent> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut events = Vec::new();
        while events.len() < count {
            client.check_health().unwrap();
            events.extend(client.poll_events_with_timing());
            assert!(Instant::now() < deadline, "timed out waiting for events");
            thread::sleep(Duration::from_millis(5));
        }
        events
    }

    fn test_outcomes(
        submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
        fatal_tx: WakingSender<KuruClientError>,
    ) -> KuruSendOutcomes {
        KuruSendOutcomes {
            rpc: JsonRpc::new("http://127.0.0.1:1", None).unwrap(),
            gas_spent: GasSpent::default(),
            params: test_params(&[]),
            submitted_tx,
            event_tx: live_wake::channel().0,
            action_timing_tx: live_wake::channel().0,
            fatal_tx,
        }
    }

    fn pending_request() -> PendingKuruTransactionRequest {
        PendingKuruTransactionRequest {
            request: KuruTransactionRequest {
                timestamp: 1,
                internal_order_id: InternalOrderId::from("c1"),
                action: KuruOnchainAction::Cancel,
                to: MARKET.to_owned(),
                data: Vec::new(),
                value: 0,
                gas_limit: cancel_gas(),
            },
            pending: PendingKuruTransaction {
                internal_order_id: InternalOrderId::from("c1"),
                action: KuruOnchainAction::Cancel,
                side: Some(Side::Buy),
                batch: Vec::new(),
                kuru2: None,
            },
            kuru2_intent: None,
            relay_fees: Default::default(),
        }
    }

    #[test]
    fn poll_reports_a_fatal_when_the_receipt_worker_is_gone() {
        let (submitted_tx, submitted_rx) = mpsc::channel();
        let (fatal_tx, fatal_rx) = live_wake::channel();
        let outcomes = test_outcomes(submitted_tx, fatal_tx);
        // A live transaction must not go untracked without anyone noticing.
        drop(submitted_rx);

        outcomes.poll(
            "0x0a".to_owned(),
            cancel_gas(),
            SentNonce {
                from: "0x01".to_owned(),
                nonce: 5,
            },
            pending_request(),
            ActionLifecycleTimestamps::default(),
        );

        assert!(
            fatal_rx
                .try_recv()
                .unwrap()
                .to_string()
                .contains("receipt poll worker disconnected")
        );
    }

    #[test]
    fn sync_send_is_one_rpc_call_per_action() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_sendRawTransactionSync", receipt("0x1")),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        let event = wait_for_events(&mut client, 1).remove(0);

        // The receipt has no book log, so the order was already gone; how
        // receipts map to events is `v2`'s, tested there.
        assert!(matches!(event.event, KuruOrderEvent::CancelRejected { .. }));
        assert_eq!(event.timing.venue_ts, None);
        let actions = client.poll_action_lifecycle_timestamps();
        assert_eq!(actions.len(), 1);
        // The call returns only with the receipt, which times the answer and
        // its event but not the end of the write.
        let sent = actions[0].timing;
        assert_eq!(sent.send_done_ts, None);
        let answered = event.timing.answer_observed_ts.unwrap();
        assert!(sent.send_start_ts.unwrap() <= answered && answered <= now_timestamp_ns());
        assert!(matches!(
            event.event,
            KuruOrderEvent::CancelRejected { timestamp, .. } if timestamp == answered
        ));
        assert_eq!(client.gas_spent().wei(), u128::from(cancel_gas()) * 100);
        server.join().unwrap();
    }

    /// A sync send's events carry the block's time as their venue time,
    /// read from the `blockTimestamp` the node puts on the receipt's logs.
    #[test]
    fn sync_send_events_carry_the_blocks_time() {
        let mut with_log = receipt("0x1");
        with_log["result"]["logs"] = json!([{
            "address": "0x0000000000000000000000000000000000000009",
            "topics": [], "data": "0x", "logIndex": "0x0",
            "blockTimestamp": "0x6a",
        }]);
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_sendRawTransactionSync", with_log),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        let event = wait_for_events(&mut client, 1).remove(0);

        assert_eq!(event.timing.venue_ts, Some(0x6a * 1_000_000_000));
        server.join().unwrap();
    }

    #[test]
    fn sync_send_timeout_polls_the_locally_computed_hash() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x0"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": crate::evm::sync_send::SYNC_SEND_TIMEOUT_CODE, "message": "not included"}}),
            ),
            (
                "eth_sendRawTransaction",
                json!({"error": {"code": -32000, "message": "already known"}}),
            ),
            ("eth_getTransactionReceipt", receipt("0x0")),
            (
                "eth_getBlockByNumber",
                json!({"result": {"timestamp": "0x1"}}),
            ),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        let event = wait_for_events(&mut client, 1).remove(0);

        assert!(matches!(event.event, KuruOrderEvent::CancelRejected { .. }));
        assert_eq!(client.gas_spent().wei(), u128::from(cancel_gas()) * 100);
        let params = server.join().unwrap();
        assert_eq!(params[2], params[1], "resends the same signed bytes");
        let raw = decode_hex_data(params[1][0].as_str().unwrap()).unwrap();
        assert_eq!(params[3][0], hex_data(Keccak256::digest(raw)));
    }

    fn wait_for_fatal(client: &mut KuruAsyncExecutionClient) -> KuruClientError {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Err(error) = client.check_health() {
                return error;
            }
            assert!(Instant::now() < deadline, "expected a fatal error");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn sync_send_rejection_is_fatal_but_later_cancels_still_send() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "insufficient funds"}}),
            ),
            ("eth_sendRawTransactionSync", receipt("0x1")),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        assert!(
            wait_for_fatal(&mut client)
                .message()
                .contains("insufficient funds")
        );
        // Shutdown cancels still send, on the nonce the rejected send left unused.
        cancel(&mut client);
        wait_for_events(&mut client, 1);

        let params = server.join().unwrap();
        assert_eq!(params[1], params[2], "reuses the unmined nonce");
    }

    /// Only a nonce error refetches. The sequence is worthless then, so the next
    /// send must not reuse the nonce the rejected one held.
    #[test]
    fn sync_send_nonce_error_refetches_before_the_next_send() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "nonce too low"}}),
            ),
            (
                "eth_getTransactionCount",
                json!({"error": {"code": -32005, "message": "rate limited"}}),
            ),
            ("eth_getTransactionCount", json!({"result": "0x9"})),
            ("eth_sendRawTransactionSync", receipt("0x1")),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        assert!(
            wait_for_fatal(&mut client)
                .message()
                .contains("nonce too low")
        );
        // The re-fetch fails, then the next one sends.
        cancel(&mut client);
        assert!(
            wait_for_fatal(&mut client)
                .message()
                .contains("rate limited")
        );
        cancel(&mut client);
        wait_for_events(&mut client, 1);

        let params = server.join().unwrap();
        assert_ne!(
            params[1], params[4],
            "refetched nonce, not the rejected one"
        );
    }
}
