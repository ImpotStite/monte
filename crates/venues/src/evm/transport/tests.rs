use super::*;
use crate::mock_rpc::mock_rpc;
use std::sync::mpsc;

const CONTRACT: &str = "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD";
const EVENT_A: &str = "0x00000000000000000000000000000000000000000000000000000000000000a1";
const EVENT_B: &str = "0x00000000000000000000000000000000000000000000000000000000000000b2";
const MARKET: &str = "0x00000000000000000000000039fae95717cfd4bda22317f1c124660a166b6bec";

fn client(url: String) -> RpcTransport {
    // Public test key, used only against the in-process mock RPC server.
    let key = format!("{:064x}", 1);
    let config = RpcTransportConfig {
        rpc_url: url,
        private_key_hex: String::new(),
        fees: FeeCaps::fixed(10, 1),
        pending_timeout: Duration::from_secs(60),
    };
    let signer = EvmLocalSigner::from_private_key_hex(&key).unwrap();
    // Crystal's shape: either of two events, then the market, then the owner.
    let owner = address_topic(&signer.address_hex()).unwrap();
    let topics = LogTopics(vec![
        vec![EVENT_A.into(), EVENT_B.into()],
        vec![MARKET.into()],
        vec![owner],
    ]);
    let mut client = RpcTransport::unchecked(
        "Test",
        MONAD_CHAIN_ID,
        config,
        signer,
        CONTRACT.into(),
        topics,
    )
    .unwrap();
    client.sender.start_nonces_at(0);
    client.head = 9;
    client.next_block = 10;
    // Polling tests script only their own calls; the outside-sender check
    // has its own tests.
    client.last_outside_sender_check = Some(Instant::now());
    client
}

/// Report each finished send on a channel, so a test can wait for it.
fn on_send_done(client: &mut RpcTransport) -> mpsc::Receiver<()> {
    let (done_tx, done_rx) = mpsc::channel();
    let done_tx = std::sync::Mutex::new(done_tx);
    client.on_send_done(std::sync::Arc::new(move || {
        let _ = done_tx.lock().unwrap().send(());
    }));
    done_rx
}

fn wait(done: &mpsc::Receiver<()>) {
    done.recv_timeout(Duration::from_secs(10)).unwrap();
}

fn block_hash(block: u64) -> String {
    format!("0x{:064x}", 0xb000 + block)
}

fn empty_bloom_hex() -> String {
    format!("0x{}", "00".repeat(256))
}

fn header_with_bloom(block: u64, logs_bloom: &str) -> Value {
    json!({"result":{
        "hash": block_hash(block),
        "parentHash": block_hash(block - 1),
        "timestamp": "0x64",
        "transactions": [],
        "logsBloom": logs_bloom,
    }})
}

fn header(block: u64) -> Value {
    header_with_bloom(block, &empty_bloom_hex())
}

fn executed(hash: &str, block: u64, status: &str) -> Value {
    json!({"blockNumber":format!("0x{block:x}"),"blockHash":block_hash(block),
        "transactionIndex":"0x0","transactionHash":hash,"status":status,"logs":[],
        "effectiveGasPrice":"0x64"})
}

fn pending(after_block: u64, state: SendState) -> Pending {
    Pending {
        submitted: Instant::now(),
        after_block,
        nonce: 0,
        max_fee_per_gas: 10,
        max_priority_fee_per_gas: 1,
        gas_limit: 300_000,
        state,
        answered: None,
    }
}

/// The send's own receipt is applied as soon as polling reaches its block,
/// with no confirmations, and the send is timed.
#[test]
fn a_sync_receipt_is_returned_once_polling_reaches_its_block() {
    let (url, server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"result": null}),
    )]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    let hash = client.send(vec![1], 300_000).unwrap();
    wait(&done);
    let params = server.join().unwrap();
    let raw = crate::evm::hex::decode_hex_data(params[0][0].as_str().unwrap()).unwrap();
    assert_eq!(SignedTransaction::new(raw, 0, 300_000).hash, hash);

    // The send went unanswered, so polling asks for the receipt by hash.
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        (
            "eth_getTransactionReceipt",
            json!({"result": executed(&hash, 10, "0x1")}),
        ),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        // The head block's empty answer waits for the next block.
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    let polled_from = now_timestamp_ns();
    let receipts = client.poll().unwrap();
    let answered = client.take_answer_times();
    assert_eq!(answered.len(), 1);
    assert_eq!(answered[0].0, hash);
    // When polling found the receipt.
    assert!((polled_from..=now_timestamp_ns()).contains(&answered[0].1));
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, hash);
    assert!(receipts[0].success);
    assert!(client.pending.is_empty());
    // Charged for its gas limit, not the gas it used.
    assert_eq!(client.gas_spent().wei(), 300_000 * 100);
    assert_eq!(client.next_block, 11);
    let timings = client.send_timings();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].0, hash);
    assert!(timings[0].1.send_start_ts.is_some());
    assert_eq!(timings[0].1.send_done_ts, None);
    server.join().unwrap();
}

#[test]
fn a_receipt_from_the_send_needs_no_receipt_call() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("debug_traceTransaction", json!({"result": null})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::InFlight));
    client
        .sent_tx
        .send(Sent {
            hash: hash.clone(),
            outcome: SendOutcome::Receipt(executed(&hash, 10, "0x0"), 1),
            timing: ActionLifecycleTimestamps::default(),
        })
        .unwrap();
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert!(!receipts[0].success);
    assert!(client.pending.is_empty());
    // Answered when the send returned, not when polling read the block.
    assert_eq!(client.take_answer_times(), [(hash, 1)]);
    assert!(client.take_answer_times().is_empty());
    // A reverted transaction still pays for its gas.
    assert_eq!(client.gas_spent().wei(), 300_000 * 100);
    server.join().unwrap();
}

/// A node may answer the send with a partial receipt; polling then asks for
/// the full one rather than misplace the transaction in its block.
#[test]
fn a_partial_sync_receipt_is_fetched_in_full() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        (
            "eth_getTransactionReceipt",
            json!({"result": executed(&hash, 10, "0x1")}),
        ),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        // The head block's empty answer waits for the next block.
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::InFlight));
    client
        .sent_tx
        .send(Sent {
            hash: hash.clone(),
            outcome: SendOutcome::Receipt(
                json!({"transactionHash": hash, "blockNumber": "0xa", "blockHash": block_hash(10)}),
                1,
            ),
            timing: ActionLifecycleTimestamps::default(),
        })
        .unwrap();
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert!(receipts[0].success);
    assert_eq!(client.gas_spent().wei(), 300_000 * 100);
    server.join().unwrap();
}

/// A node answers `[]` for a block hash it does not have, so an empty answer
/// for the head block waits for the next one.
#[test]
fn empty_logs_are_trusted_only_behind_the_head() {
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xa"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    // Nothing to retry soon: the next block or a returned send moves it on.
    assert!(!client.behind());
    server.join().unwrap();
}

/// Our own receipt has logs in a block, so a node answering `[]` for it has not
/// caught up, however far behind the head the block is.
#[test]
fn a_block_missing_our_own_logs_is_retried() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockReceipts", json!({"result": null})),
    ]);
    let mut client = client(url);
    let filter = client.log_filter();
    let mut receipt = executed(&hash, 10, "0x1");
    receipt["logs"] = json!([{"address": CONTRACT,
        "topics": [filter[0][1], filter[1], filter[2]]}]);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::Executed(receipt)));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    assert!(client.pending.contains_key(&hash));
    assert!(client.behind());
    server.join().unwrap();
}

/// Our receipt's other router events (here another owner's) are not in the
/// filtered answer, so they do not make an empty one suspect.
#[test]
fn our_unfiltered_logs_do_not_hold_polling() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(12)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    let filter = client.log_filter();
    let mut receipt = executed(&hash, 10, "0x1");
    receipt["logs"] = json!([{"address": CONTRACT,
        "topics": [filter[0][1], filter[1], format!("0x{:064x}", 9)],
        "data": "0x", "logIndex": "0x0"}]);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::Executed(receipt)));
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(client.next_block, 12);
    server.join().unwrap();
}

/// The node that ran the send saw a different block at that height: ask for the
/// receipt again instead of stopping on the mismatch.
#[test]
fn a_receipt_from_another_block_at_its_height_is_refetched() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
    ]);
    let mut client = client(url);
    let mut receipt = executed(&hash, 10, "0x1");
    receipt["blockHash"] = json!("0xreplaced");
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::Executed(receipt)));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    assert!(matches!(
        client.pending[&hash].state,
        SendState::Unconfirmed
    ));
    assert!(client.behind());
    server.join().unwrap();
}

#[test]
fn a_block_the_node_has_not_seen_is_retried() {
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", json!({"result": null})),
    ]);
    let mut client = client(url);
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    assert!(client.behind());
    server.join().unwrap();
}

/// A transaction still in flight lands after the block that was newest when it
/// was signed. Polling stops there, so another user's fill in a later block
/// cannot be applied ahead of it.
#[test]
fn polling_stops_before_blocks_a_send_in_flight_could_land_in() {
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client
        .pending
        .insert(format!("0x{:064x}", 7), pending(10, SendState::InFlight));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 11);
    // The send wakes the worker when it returns; nothing to load meanwhile.
    assert!(!client.behind());

    // Already at that block: load nothing until the send returns.
    let (url, server_2) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result":"0xc"})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 11);
    server.join().unwrap();
    server_2.join().unwrap();
}

/// A node behind a load balancer can lag the node that ran the send.
#[test]
fn a_receipt_past_the_head_waits_and_polling_comes_back_soon() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xa"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client.pending.insert(
        hash.clone(),
        pending(10, SendState::Executed(executed(&hash, 11, "0x1"))),
    );
    assert!(client.poll().unwrap().is_empty());
    assert!(client.pending.contains_key(&hash));
    assert!(client.behind());
    server.join().unwrap();
}

#[test]
fn an_unconfirmed_send_times_out() {
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xa"})),
        ("eth_getTransactionReceipt", json!({"result":null})),
    ]);
    let mut client = client(url);
    client.config.pending_timeout = Duration::from_millis(1);
    let mut late = pending(9, SendState::Unconfirmed);
    late.submitted = Instant::now() - Duration::from_secs(1);
    client.pending.insert(format!("0x{:064x}", 7), late);
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    server.join().unwrap();
}

/// Two sends in a row, as when cancelling both sides, take consecutive local
/// nonces. Neither asks the node for its pending count, which can lag the
/// first send; the script fails if either does.
#[test]
fn back_to_back_sends_use_the_local_sequence() {
    let (url, server) = mock_rpc(vec![
        ("eth_sendRawTransactionSync", json!({"result":{}})),
        ("eth_sendRawTransactionSync", json!({"result":{}})),
    ]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    let first = client.send(vec![1], 300_000).unwrap();
    let second = client.send(vec![2], 300_000).unwrap();
    wait(&done);
    wait(&done);
    assert_ne!(first, second);
    assert_eq!(client.sender.issued_end(), Some(2));
    server.join().unwrap();
}

#[test]
fn a_node_nonce_error_stops_the_transport() {
    let (url, server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"error":{"code":-32000,"message":"nonce too low"}}),
    )]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    client.send(vec![1], 300_000).unwrap();
    wait(&done);
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains(OUTSIDE_SENDER), "{error}");
    assert!(client.pending.is_empty(), "nothing was sent");
    assert!(client.fault().is_some());
    // Later sends stop without touching the node.
    assert!(client.send(vec![2], 300_000).is_err());
    server.join().unwrap();
}

#[test]
fn any_other_refusal_also_stops_the_transport() {
    let (url, server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"error":{"code":-32000,"message":"insufficient funds"}}),
    )]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    client.send(vec![1], 300_000).unwrap();
    wait(&done);
    assert_eq!(client.send_timings().len(), 1);
    let fault = client.fault().unwrap().to_string();
    assert!(fault.contains("insufficient funds"), "{fault}");
    server.join().unwrap();
}

/// The node holds the transaction, so it can still land. It must stay pending:
/// polling looks for its receipt, and a fatal sweep settles only pending sends.
#[test]
fn an_already_known_send_stays_pending() {
    let (url, server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"error":{"code":-32000,"message":"already known"}}),
    )]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    let hash = client.send(vec![1], 300_000).unwrap();
    wait(&done);
    client.collect_sent().unwrap();
    assert!(client.fault().is_none());
    assert!(matches!(
        client.pending[&hash].state,
        SendState::Unconfirmed
    ));
    server.join().unwrap();
}

#[test]
fn a_confirmed_nonce_past_our_sequence_stops_polling() {
    let (url, server) = mock_rpc(vec![("eth_getTransactionCount", json!({"result":"0x6"}))]);
    let mut client = client(url);
    client.sender.start_nonces_at(5);
    client.last_outside_sender_check = None;
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains(OUTSIDE_SENDER), "{error}");
    assert!(client.fault().is_some());
    server.join().unwrap();
}

/// A node behind on our own transactions reports a lower count; that is lag,
/// not another sender.
#[test]
fn a_lagging_confirmed_nonce_is_not_an_outside_sender() {
    let (url, server) = mock_rpc(vec![("eth_getTransactionCount", json!({"result":"0x3"}))]);
    let mut client = client(url);
    client.sender.start_nonces_at(5);
    client.last_outside_sender_check = None;
    client.check_outside_sender().unwrap();
    assert!(client.fault().is_none());
    server.join().unwrap();
}

#[test]
fn poll_failure_does_not_advance_the_block_cursor() {
    let hash_a = format!("0x{:064x}", 10);
    let hash_b = format!("0x{:064x}", 11);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xd"})),
        (
            "eth_getBlockByNumber",
            json!({"result":{"hash":hash_a,"timestamp":"0x64","logsBloom":empty_bloom_hex()}}),
        ),
        ("eth_getLogs", json!({"result":[]})),
        (
            "eth_getBlockByNumber",
            json!({"result":{"hash":hash_b,"parentHash":hash_a,"timestamp":"0x65","logsBloom":empty_bloom_hex()}}),
        ),
        (
            "eth_getLogs",
            json!({"error":{"code":-32000,"message":"temporary failure"}}),
        ),
    ]);
    let mut client = client(url);
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains("temporary failure"), "{error}");
    assert_eq!(client.next_block, 10);
    assert!(client.anchor.is_none());
    server.join().unwrap();
}

#[test]
fn a_reorg_stops_before_loading_new_events() {
    let (url, server) = mock_rpc(vec![(
        "eth_getBlockByNumber",
        json!({"result":{"hash":"0xchanged"}}),
    )]);
    let mut client = client(url);
    client.anchor = Some((9, "0xoriginal".into()));
    assert!(client.poll().is_err());
    assert_eq!(client.next_block, 10);
    server.join().unwrap();
}

/// The filter takes one value as a string, several as an array, and any as
/// null; a log matches when every constrained position does.
#[test]
fn log_topics_match_as_get_logs_filters() {
    let topics = LogTopics(vec![
        vec![EVENT_A.into(), EVENT_B.into()],
        vec![],
        vec![MARKET.into()],
    ]);
    assert_eq!(topics.to_json(), json!([[EVENT_A, EVENT_B], null, MARKET]));
    let upper = MARKET.to_ascii_uppercase().replace("0X", "0x");
    assert!(topics.matches(&json!([EVENT_B, "0x01", upper])));
    assert!(!topics.matches(&json!([EVENT_B, "0x01", EVENT_A])));
    assert!(!topics.matches(&json!([EVENT_B])));
    // Topic-0 alone.
    assert!(LogTopics(vec![vec![EVENT_A.into()]]).matches(&json!([EVENT_A, MARKET])));
}

/// The hash `client` gives its first send of `data`: signing is deterministic,
/// so a test can script the receipt before the send.
fn first_send_hash(data: Vec<u8>, gas_limit: u64) -> String {
    let client = client("http://127.0.0.1:1".into());
    let (max_fee_per_gas, max_priority_fee_per_gas) = client.fees.current();
    let transaction = Eip1559Transaction {
        chain_id: MONAD_CHAIN_ID,
        nonce: 0,
        max_priority_fee_per_gas,
        max_fee_per_gas,
        gas_limit,
        to: parse_contract_address(CONTRACT).unwrap(),
        value: 0,
        data,
    };
    SignedTransaction::new(
        client.signer.sign_eip1559(&transaction).unwrap(),
        0,
        gas_limit,
    )
    .hash
}

/// Startup cancels return once polling has their receipts, and nothing they
/// polled reaches the venue, which starts reading after them.
#[test]
fn startup_sends_wait_for_their_receipts() {
    let hash = first_send_hash(vec![1], 250_000);
    let (url, server) = mock_rpc(vec![
        (
            "eth_sendRawTransactionSync",
            json!({"result": executed(&hash, 10, "0x1")}),
        ),
        ("eth_blockNumber", json!({"result":"0xb"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client
        .send_and_await_receipts(vec![(vec![1], 250_000)])
        .unwrap();
    assert!(client.pending.is_empty());
    assert_eq!(client.next_block, 11);
    server.join().unwrap();
}

/// Poll with reads off the thread until a poll finishes, waiting for a wake
/// between runs; returns that poll's result and how many runs waited.
fn poll_until_finished(
    client: &mut RpcTransport,
    done: &mpsc::Receiver<()>,
) -> (Result<Vec<ChainReceipt>>, usize) {
    let finished = client.reader.as_ref().unwrap().polls_finished();
    let mut waits = 0;
    loop {
        let polled = client.poll();
        if client.reader.as_ref().unwrap().polls_finished() > finished {
            assert!(!client.poll_waiting());
            return (polled, waits);
        }
        // A waiting run changes nothing and comes back soon.
        assert!(polled.unwrap().is_empty());
        assert!(client.behind());
        assert!(client.poll_waiting());
        waits += 1;
        wait(done);
    }
}

/// With reads off the thread, each run stops at the first read not yet
/// answered, and the run that has every answer returns what a blocking poll
/// would.
#[test]
fn reads_off_the_thread_return_what_a_blocking_poll_does() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(12)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    client.read_off_thread().unwrap();
    client.pending.insert(
        hash.clone(),
        pending(9, SendState::Executed(executed(&hash, 10, "0x1"))),
    );
    let (polled, waits) = poll_until_finished(&mut client, &done);
    let receipts = polled.unwrap();
    assert_eq!(waits, 7, "one wait per read");
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, hash);
    assert!(client.pending.is_empty());
    assert_eq!(client.next_block, 12);
    assert!(!client.behind());
    server.join().unwrap();
}

/// Out of gas shows only in the call that ran out; the calls around it revert.
const OUT_OF_GAS_TRACE: &str = r#"{"error":"execution reverted","calls":[
    {"error":"execution reverted","calls":[{"error":"out of gas"}]}]}"#;

/// The reply to the trace of a failed send, and the reason polling gives.
fn revert_reasons() -> [(Value, &'static str); 3] {
    [
        (
            json!({"result": serde_json::from_str::<Value>(OUT_OF_GAS_TRACE).unwrap()}),
            "transaction reverted: out of gas",
        ),
        (
            json!({"result": {"error":"execution reverted","output":"0x"}}),
            "transaction reverted",
        ),
        // A node without tracing still gets its receipt reported.
        (
            json!({"error":{"code":-32601,"message":"method not found"}}),
            "transaction reverted",
        ),
    ]
}

fn poll_of_failed_send(
    trace: Value,
) -> (RpcTransport, String, std::thread::JoinHandle<Vec<Value>>) {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("debug_traceTransaction", trace),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client.pending.insert(
        hash.clone(),
        pending(9, SendState::Executed(executed(&hash, 10, "0x0"))),
    );
    (client, hash, server)
}

/// A failed send is traced to say whether it ran out of gas.
#[test]
fn a_failed_send_says_whether_it_ran_out_of_gas() {
    for (trace, reason) in revert_reasons() {
        let (mut client, hash, server) = poll_of_failed_send(trace);
        let receipts = client.poll().unwrap();
        assert_eq!(receipts.len(), 1);
        assert!(!receipts[0].success);
        assert_eq!(receipts[0].revert_reason(), reason);
        assert_eq!(client.next_block, 11);
        assert_eq!(server.join().unwrap()[3][0], hash);
    }
}

#[test]
fn a_failed_send_is_traced_off_the_thread_too() {
    for (trace, reason) in revert_reasons() {
        let (mut client, _, server) = poll_of_failed_send(trace);
        let done = on_send_done(&mut client);
        client.read_off_thread().unwrap();
        let (polled, waits) = poll_until_finished(&mut client, &done);
        let receipts = polled.unwrap();
        assert_eq!(waits, 6, "one wait per read");
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].revert_reason(), reason);
        assert!(client.pending.is_empty());
        assert_eq!(client.next_block, 11);
        server.join().unwrap();
    }
}

/// A send made while a poll waits for an answer is in flight when the poll
/// runs again, so polling stops before any block it could land in, as it
/// does for a send made before the poll.
#[test]
fn a_send_while_a_poll_waits_holds_polling_before_its_block() {
    let (send_url, send_server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"result": null}),
    )]);
    let (url, server) = mock_rpc(vec![("eth_blockNumber", json!({"result":"0xc"}))]);
    let mut client = client(send_url);
    client.rpc = JsonRpc::new(url, None).unwrap();
    let done = on_send_done(&mut client);
    client.read_off_thread().unwrap();

    assert!(client.poll().unwrap().is_empty());
    wait(&done);
    // The head has been answered but not yet taken in by a poll.
    client.send(vec![1], 300_000).unwrap();
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.reader.as_ref().unwrap().polls_finished(), 1);
    assert_eq!(client.head, 12);
    assert_eq!(
        client.next_block, 10,
        "nothing past the send's block loaded"
    );
    server.join().unwrap();
    send_server.join().unwrap();
}

/// A failed read fails that poll, leaving the cursor in place, and the next
/// poll asks again rather than reuse it.
#[test]
fn a_failed_read_fails_only_its_poll() {
    let (url, server) = mock_rpc(vec![
        (
            "eth_blockNumber",
            json!({"error":{"code":-32000,"message":"unavailable"}}),
        ),
        ("eth_blockNumber", json!({"result":"0xa"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    client.read_off_thread().unwrap();
    let (polled, waits) = poll_until_finished(&mut client, &done);
    assert!(polled.is_err());
    assert!(!client.behind());
    assert_eq!(waits, 1);
    assert_eq!(client.next_block, 10);
    let (polled, waits) = poll_until_finished(&mut client, &done);
    assert!(polled.unwrap().is_empty());
    assert_eq!(waits, 3);
    assert_eq!(client.next_block, 10);
    server.join().unwrap();
}

/// The hex-encoded signed transaction `client` produces for `(nonce, data, gas_limit)`.
fn signed_hex(nonce: u64, data: Vec<u8>, gas_limit: u64) -> String {
    let client = client("http://127.0.0.1:1".into());
    let (max_fee_per_gas, max_priority_fee_per_gas) = client.fees.current();
    let transaction = Eip1559Transaction {
        chain_id: MONAD_CHAIN_ID,
        nonce,
        max_priority_fee_per_gas,
        max_fee_per_gas,
        gas_limit,
        to: parse_contract_address(CONTRACT).unwrap(),
        value: 0,
        data,
    };
    let raw = client.signer.sign_eip1559(&transaction).unwrap();
    format!("0x{}", hex::encode(raw))
}

/// A fatal sweep still sends cancels after a latched fault, with an off-thread
/// reader and timed-out pending transaction present; it re-seeds the nonce from
/// the chain, keeps the fault latched for normal sends, charges gas, and does
/// not regress its nonce on a later sweep round against a lagging node.
#[test]
fn sweep_sends_bypass_latched_fault_and_reseed_nonce() {
    let (url, server) = mock_rpc(vec![
        // 1. Trigger a refused send to latch `self.fault`.
        (
            "eth_sendRawTransactionSync",
            json!({"error":{"code":-32000,"message":"temporary refusal"}}),
        ),
        // 2. Round 1 of fatal sweep: chain nonce is 5, two cancels go out at 5 and 6.
        ("eth_getTransactionCount", json!({"result":"0x5"})),
        (
            "eth_sendRawTransactionSync",
            json!({"result": executed(&format!("0x{:064x}", 1), 12, "0x1")}),
        ),
        (
            "eth_sendRawTransactionSync",
            json!({"result": executed(&format!("0x{:064x}", 2), 12, "0x1")}),
        ),
        // 3. Round 2 of fatal sweep: a lagging node still reports 5, but the
        //    sweep continues at 7 rather than reusing an already-mined nonce.
        ("eth_getTransactionCount", json!({"result":"0x5"})),
        (
            "eth_sendRawTransactionSync",
            json!({"result": executed(&format!("0x{:064x}", 3), 13, "0x1")}),
        ),
    ]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    client.read_off_thread().unwrap();

    // Latch a fault via a refused send.
    let _ = client.send(vec![0xff], 250_000).unwrap();
    wait(&done);
    let _ = client.send_timings();
    assert!(client.fault().is_some());
    // Normal sends remain blocked by the latched fault.
    assert!(client.send(vec![0xfe], 250_000).is_err());

    // Also add a timed-out pending entry to prove sweep does not call `poll()`.
    client.pending.insert(
        format!("0x{:064x}", 99),
        Pending {
            submitted: Instant::now() - Duration::from_secs(120),
            after_block: 9,
            nonce: 0,
            max_fee_per_gas: 10,
            max_priority_fee_per_gas: 1,
            gas_limit: 250_000,
            state: SendState::Unconfirmed,
            answered: None,
        },
    );

    client
        .send_sweep_and_await_receipts(vec![(vec![1], 250_000), (vec![2], 250_000)])
        .unwrap();
    // Fault stays latched and normal sends are still refused.
    assert!(client.fault().is_some());
    assert!(client.send(vec![0xfe], 250_000).is_err());
    // Both sweep cancels charged gas (250_000 * 0x64 each = 50_000_000 wei).
    assert_eq!(client.gas_spent().wei(), 50_000_000);

    // Round 2 against a lagging node continues at nonce 7.
    client
        .send_sweep_and_await_receipts(vec![(vec![3], 250_000)])
        .unwrap();
    assert_eq!(client.gas_spent().wei(), 75_000_000);

    let params = server.join().unwrap();
    assert_eq!(params[1][1], "pending");
    assert_eq!(params[2][0], signed_hex(5, vec![1], 250_000));
    assert_eq!(params[3][0], signed_hex(6, vec![2], 250_000));
    assert_eq!(params[4][1], "pending");
    assert_eq!(params[5][0], signed_hex(7, vec![3], 250_000));
}

/// After an outside-sender fault is latched by polling, the fatal sweep still
/// re-seeds its nonce from the chain and submits cancels.
#[test]
fn sweep_sends_after_outside_sender_fault_reseed_from_chain() {
    let (url, server) = mock_rpc(vec![
        // Outside-sender check sees confirmed nonce 9 > issued_end 0.
        ("eth_getTransactionCount", json!({"result":"0x9"})),
        // Fatal sweep fetches pending nonce 9 and submits cancel at nonce 9.
        ("eth_getTransactionCount", json!({"result":"0x9"})),
        (
            "eth_sendRawTransactionSync",
            json!({"result": executed(&format!("0x{:064x}", 1), 12, "0x1")}),
        ),
    ]);
    let mut client = client(url);
    client.last_outside_sender_check = None;
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains(OUTSIDE_SENDER), "{error}");
    assert!(client.fault().is_some());

    client
        .send_sweep_and_await_receipts(vec![(vec![1], 250_000)])
        .unwrap();

    let params = server.join().unwrap();
    assert_eq!(params[1][1], "pending");
    assert_eq!(params[2][0], signed_hex(9, vec![1], 250_000));
}

/// When the main sender hits `MAX_IN_FLIGHT_SENDS`, `send` latches a fault and
/// refuses further sends, but the fatal sweep uses a fresh sender and still
/// submits cancels.
#[test]
fn sweep_sends_work_when_main_sender_is_at_in_flight_ceiling() {
    let (url, server) = mock_rpc(vec![
        ("eth_getTransactionCount", json!({"result":"0x2"})),
        (
            "eth_sendRawTransactionSync",
            json!({"result": executed(&format!("0x{:064x}", 1), 12, "0x1")}),
        ),
    ]);
    let mut client = client(url);
    client.sender.saturate_in_flight();

    let error = client.send(vec![0xff], 250_000).unwrap_err();
    assert!(error.to_string().contains("send not started"), "{error}");
    assert!(client.fault().is_some());

    client
        .send_sweep_and_await_receipts(vec![(vec![1], 250_000)])
        .unwrap();

    let params = server.join().unwrap();
    assert_eq!(params[0][1], "pending");
    assert_eq!(params[1][0], signed_hex(2, vec![1], 250_000));
}

fn bloom_for_log(address: &str, topics: &[&str]) -> String {
    let mut b = [0u8; 256];
    bloom::bloom_insert(&mut b, &parse_contract_address(address).unwrap());
    for topic in topics {
        bloom::bloom_insert(&mut b, &crate::evm::hex::decode_hex_data(topic).unwrap());
    }
    format!("0x{}", hex::encode(b))
}

/// Behind a load balancer, a lagging node can answer `eth_getLogs` with `[]`
/// even for a block behind the head. When the header's `logsBloom` may match
/// our filter, polling verifies with `eth_getBlockReceipts` and recovers the
/// third-party maker fill.
#[test]
fn empty_logs_behind_head_with_matching_bloom_recovers_fill_from_block_receipts() {
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    let bloom = bloom_for_log(CONTRACT, &[EVENT_B, MARKET, &owner]);
    let taker_tx = format!("0x{:064x}", 0x999);
    let fill_log = json!({
        "address": CONTRACT,
        "topics": [EVENT_B, MARKET, owner],
        "data": "0x1234",
        "blockHash": block_hash(10),
        "transactionHash": taker_tx,
        "transactionIndex": "0x2",
        "logIndex": "0x5",
    });
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result": "0xc"})),
        ("eth_getBlockByNumber", header_with_bloom(10, &bloom)),
        ("eth_getLogs", json!({"result": []})),
        (
            "eth_getBlockReceipts",
            json!({"result": [{
                "blockHash": block_hash(10),
                "logsBloom": bloom,
                "logs": [fill_log],
            }]}),
        ),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": []})),
        ("eth_getBlockByNumber", header(12)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    let mut client = client(url);
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, taker_tx);
    assert_eq!(receipts[0].logs.len(), 1);
    assert_eq!(receipts[0].logs[0].data, "0x1234");
    assert_eq!(client.next_block, 12);
    server.join().unwrap();
}

/// When the header's `logsBloom` matches our filter due to unrelated logs
/// (cross-log collision or bloom false positive) and `eth_getBlockReceipts`
/// reproduces the bloom with zero matching logs, polling advances cleanly.
#[test]
fn empty_logs_behind_head_with_matching_bloom_and_no_matching_logs_advances() {
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    // Receipt 1 has CONTRACT + EVENT_B + MARKET (different owner); receipt 2
    // has another contract + our owner. Combined bloom matches our filter,
    // even though neither log matches.
    let other_owner = format!("0x{:064x}", 0xdead);
    let other_contract = "0x1111111111111111111111111111111111111111";
    let bloom1 = bloom_for_log(CONTRACT, &[EVENT_B, MARKET, &other_owner]);
    let bloom2 = bloom_for_log(other_contract, &[&owner]);
    let mut combined = [0u8; 256];
    for ((dst, a), b) in combined
        .iter_mut()
        .zip(bloom::parse_bloom(&bloom1).unwrap())
        .zip(bloom::parse_bloom(&bloom2).unwrap())
    {
        *dst = a | b;
    }
    let header_bloom = format!("0x{}", hex::encode(combined));
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result": "0xc"})),
        ("eth_getBlockByNumber", header_with_bloom(10, &header_bloom)),
        ("eth_getLogs", json!({"result": []})),
        (
            "eth_getBlockReceipts",
            json!({"result": [
                {
                    "blockHash": block_hash(10),
                    "logsBloom": bloom1,
                    "logs": [{
                        "address": CONTRACT,
                        "topics": [EVENT_B, MARKET, other_owner],
                        "data": "0x",
                        "blockHash": block_hash(10),
                        "transactionHash": format!("0x{:064x}", 1),
                        "transactionIndex": "0x0",
                        "logIndex": "0x0",
                    }],
                },
                {
                    "blockHash": block_hash(10),
                    "logsBloom": bloom2,
                    "logs": [{
                        "address": other_contract,
                        "topics": [owner],
                        "data": "0x",
                        "blockHash": block_hash(10),
                        "transactionHash": format!("0x{:064x}", 2),
                        "transactionIndex": "0x1",
                        "logIndex": "0x1",
                    }],
                },
            ]}),
        ),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": []})),
        ("eth_getBlockByNumber", header(12)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    let mut client = client(url);
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 12);
    server.join().unwrap();
}

/// When `logsBloom` may match an empty `eth_getLogs` answer and
/// `eth_getBlockReceipts` returns `null` or partial receipts that do not
/// reproduce the bloom, polling retries without advancing and fails after
/// `MAX_INCOMPLETE_BLOCK_RETRIES` attempts.
#[test]
fn empty_logs_behind_head_with_matching_bloom_retries_and_fails_after_limit() {
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    let bloom = bloom_for_log(CONTRACT, &[EVENT_B, MARKET, &owner]);
    let mut script = Vec::new();
    for attempt in 0..MAX_INCOMPLETE_BLOCK_RETRIES {
        script.push(("eth_blockNumber", json!({"result": "0xc"})));
        script.push(("eth_getBlockByNumber", header_with_bloom(10, &bloom)));
        script.push(("eth_getLogs", json!({"result": []})));
        // Alternate null receipts and partial receipts (empty bloom != header bloom).
        let receipts_reply = if attempt % 2 == 0 {
            json!({"result": null})
        } else {
            json!({"result": [{
                "blockHash": block_hash(10),
                "logsBloom": empty_bloom_hex(),
                "logs": [],
            }]})
        };
        script.push(("eth_getBlockReceipts", receipts_reply));
    }
    let (url, server) = mock_rpc(script);
    let mut client = client(url);
    for _ in 1..MAX_INCOMPLETE_BLOCK_RETRIES {
        assert!(client.poll().unwrap().is_empty());
        assert_eq!(client.next_block, 10);
        assert!(client.behind());
    }
    let err = client.poll().unwrap_err();
    assert!(err.to_string().contains("incomplete"), "{err}");
    assert_eq!(client.next_block, 10);
    server.join().unwrap();
}

/// With an off-thread reader, waiting runs for `eth_getBlockReceipts` do not
/// count as retry attempts, and the recovered fill is returned once the read
/// arrives.
#[test]
fn bloom_receipt_recovery_works_with_off_thread_reader() {
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    let bloom = bloom_for_log(CONTRACT, &[EVENT_B, MARKET, &owner]);
    let taker_tx = format!("0x{:064x}", 0x888);
    let fill_log = json!({
        "address": CONTRACT,
        "topics": [EVENT_B, MARKET, owner],
        "data": "0xabcd",
        "blockHash": block_hash(10),
        "transactionHash": taker_tx,
        "transactionIndex": "0x1",
        "logIndex": "0x3",
    });
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result": "0xb"})),
        ("eth_getBlockByNumber", header_with_bloom(10, &bloom)),
        ("eth_getLogs", json!({"result": []})),
        (
            "eth_getBlockReceipts",
            json!({"result": [{
                "blockHash": block_hash(10),
                "logsBloom": bloom,
                "logs": [fill_log],
            }]}),
        ),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    let mut client = client(url);
    let woke = on_send_done(&mut client);
    client.read_off_thread().unwrap();
    let receipts = loop {
        let out = client.poll().unwrap();
        if !client.poll_waiting() {
            break out;
        }
        wait(&woke);
    };
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, taker_tx);
    assert_eq!(client.next_block, 11);
    assert_eq!(client.incomplete_block_retries, None);
    server.join().unwrap();
}

/// A non-empty `logsBloom` from an unrelated contract/topic does not match
/// our filter, so polling trusts `[]` without calling `eth_getBlockReceipts`.
#[test]
fn non_empty_non_matching_bloom_skips_block_receipts() {
    let unrelated_bloom = bloom_for_log(
        "0x1111111111111111111111111111111111111111",
        &[&format!("0x{:064x}", 0xbeef)],
    );
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result": "0xb"})),
        (
            "eth_getBlockByNumber",
            header_with_bloom(10, &unrelated_bloom),
        ),
        ("eth_getLogs", json!({"result": []})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    let mut client = client(url);
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 11);
    server.join().unwrap();
}

/// Intervening polls that make no progress (e.g. a lagging LB node answering
/// `header: null`) must not reset `incomplete_block_retries`, so the retry
/// cap still triggers.
#[test]
fn lagging_node_non_advancing_poll_does_not_reset_incomplete_retries() {
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    let bloom = bloom_for_log(CONTRACT, &[EVENT_B, MARKET, &owner]);
    let (url, server) = mock_rpc(vec![
        // Poll 1: incomplete block 10 -> count = 1.
        ("eth_blockNumber", json!({"result": "0xc"})),
        ("eth_getBlockByNumber", header_with_bloom(10, &bloom)),
        ("eth_getLogs", json!({"result": []})),
        ("eth_getBlockReceipts", json!({"result": null})),
        // Poll 2: lagging LB node has not seen block 10 yet (header is null).
        ("eth_blockNumber", json!({"result": "0xc"})),
        ("eth_getBlockByNumber", json!({"result": null})),
        // Poll 3: incomplete block 10 again -> count must be 2, not reset to 1.
        ("eth_blockNumber", json!({"result": "0xc"})),
        ("eth_getBlockByNumber", header_with_bloom(10, &bloom)),
        ("eth_getLogs", json!({"result": []})),
        ("eth_getBlockReceipts", json!({"result": null})),
    ]);
    let mut client = client(url);
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.incomplete_block_retries, Some((10, 1)));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.incomplete_block_retries, Some((10, 1)));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.incomplete_block_retries, Some((10, 2)));
    server.join().unwrap();
}

/// When a block is initially incomplete and later recovers via
/// `eth_getBlockReceipts`, polling advances and clears the retry counter.
#[test]
fn incomplete_block_recovers_and_clears_retry_counter() {
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    let bloom = bloom_for_log(CONTRACT, &[EVENT_B, MARKET, &owner]);
    let taker_tx = format!("0x{:064x}", 0x777);
    let fill_log = json!({
        "address": CONTRACT,
        "topics": [EVENT_B, MARKET, owner],
        "data": "0x5678",
        "blockHash": block_hash(10),
        "transactionHash": taker_tx,
        "transactionIndex": "0x0",
        "logIndex": "0x1",
    });
    let (url, server) = mock_rpc(vec![
        // Poll 1: block 10 incomplete.
        ("eth_blockNumber", json!({"result": "0xb"})),
        ("eth_getBlockByNumber", header_with_bloom(10, &bloom)),
        ("eth_getLogs", json!({"result": []})),
        ("eth_getBlockReceipts", json!({"result": null})),
        // Poll 2: block 10 recovers via eth_getBlockReceipts.
        ("eth_blockNumber", json!({"result": "0xb"})),
        ("eth_getBlockByNumber", header_with_bloom(10, &bloom)),
        ("eth_getLogs", json!({"result": []})),
        (
            "eth_getBlockReceipts",
            json!({"result": [{
                "blockHash": block_hash(10),
                "logsBloom": bloom,
                "logs": [fill_log],
            }]}),
        ),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    let mut client = client(url);
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.incomplete_block_retries, Some((10, 1)));
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, taker_tx);
    assert_eq!(client.next_block, 11);
    assert_eq!(client.incomplete_block_retries, None);
    server.join().unwrap();
}

/// When our own receipt has a matching log behind the head and `eth_getLogs`
/// returns `[]`, polling recovers via `eth_getBlockReceipts` (including any
/// third-party fill in the same block).
#[test]
fn ours_logged_behind_head_recovers_via_block_receipts() {
    let our_tx = format!("0x{:064x}", 7);
    let taker_tx = format!("0x{:064x}", 0xabc);
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    let bloom = bloom_for_log(CONTRACT, &[EVENT_B, MARKET, &owner]);
    let our_log = json!({
        "address": CONTRACT,
        "topics": [EVENT_B, MARKET, owner],
        "data": "0x01",
        "blockHash": block_hash(10),
        "transactionHash": our_tx,
        "transactionIndex": "0x0",
        "logIndex": "0x0",
    });
    let taker_log = json!({
        "address": CONTRACT,
        "topics": [EVENT_B, MARKET, owner],
        "data": "0x02",
        "blockHash": block_hash(10),
        "transactionHash": taker_tx,
        "transactionIndex": "0x1",
        "logIndex": "0x1",
    });
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result": "0xb"})),
        ("eth_getBlockByNumber", header_with_bloom(10, &bloom)),
        ("eth_getLogs", json!({"result": []})),
        (
            "eth_getBlockReceipts",
            json!({"result": [
                {"blockHash": block_hash(10), "logsBloom": bloom, "logs": [our_log]},
                {"blockHash": block_hash(10), "logsBloom": bloom, "logs": [taker_log]},
            ]}),
        ),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    let mut client = client(url);
    let mut receipt = executed(&our_tx, 10, "0x1");
    receipt["logs"] = json!([our_log]);
    client
        .pending
        .insert(our_tx.clone(), pending(9, SendState::Executed(receipt)));
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 2);
    assert_eq!(receipts[0].transaction_hash, our_tx);
    assert_eq!(receipts[1].transaction_hash, taker_tx);
    assert_eq!(client.next_block, 11);
    server.join().unwrap();
}

/// Seeing a new head block without loading it must not advance `after_block`
/// past the latest anchored block: if that unanchored head reorgs while a send
/// is still in flight, polling must hold at the anchored block instead of
/// loading the reorged block or evicting the in-flight entry from `eth_getLogs`.
#[test]
fn unanchored_head_reorg_does_not_evict_in_flight_send_or_skip_gas() {
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    let expected_hash = first_send_hash(vec![1], 300_000);
    let reorged_hash_11 = format!("0x{:064x}", 0xdead_0011_u64);

    // Poll 1: anchor is block 10, head reports 11, block 11 has empty logs at head
    // so block 11 stays unanchored while `self.head` advances to 11.
    let (url, server_1) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result": "0xb"})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    let mut client = client(url);
    client.anchor = Some((10, block_hash(10)));
    client.head = 10;
    client.next_block = 11;
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.head, 11);
    assert_eq!(client.next_block, 11);
    assert_eq!(client.anchor, Some((10, block_hash(10))));
    server_1.join().unwrap();

    // Send a tx while block 11 is unanchored; keep the send thread waiting so
    // the entry stays `SendState::InFlight` during the next poll.
    let (send_tx, send_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let send_url = format!("http://{}", listener.local_addr().unwrap());
    let send_server = std::thread::spawn(move || {
        use std::io::{Read, Write};
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let _ = stream.read(&mut buf);
        let _ = send_tx.send(());
        let _ = release_rx.recv();
        let body = json!({"jsonrpc": "2.0", "id": 1, "result": null}).to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(reply.as_bytes());
    });
    client.sender = SyncSender::new("Test", &send_url, NonceSequence::default()).unwrap();
    client.sender.start_nonces_at(0);
    let done = on_send_done(&mut client);
    let hash = client.send(vec![1], 300_000).unwrap();
    assert_eq!(hash, expected_hash);
    send_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    // Reorg block 11 while the send is still InFlight: anchor 10 still matches,
    // and head moves to 12. Polling must not load block 11 until the receipt arrives.
    let (url, server_2) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result": "0xc"})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 11);
    assert!(client.pending.contains_key(&hash));
    assert_eq!(client.gas_spent().wei(), 0);
    server_2.join().unwrap();

    // Even if `after_block` reached block 11 and `eth_getLogs` already shows a
    // filtered log for the still-InFlight tx, `poll` must hold block 11 without
    // emitting partial logs or evicting the InFlight entry.
    client.pending.get_mut(&hash).unwrap().after_block = 11;
    let reorged_header_11 = json!({"result":{
        "hash": reorged_hash_11,
        "parentHash": block_hash(10),
        "timestamp": "0x65",
        "transactions": [],
        "logsBloom": empty_bloom_hex(),
    }});
    let partial_log = json!({
        "address": CONTRACT,
        "topics": [EVENT_A, MARKET, owner],
        "data": "0x01",
        "blockHash": reorged_hash_11,
        "transactionHash": hash,
        "transactionIndex": "0x0",
        "logIndex": "0x0",
    });
    let (url, server_3) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result": "0xc"})),
        ("eth_getBlockByNumber", reorged_header_11.clone()),
        ("eth_getLogs", json!({"result": [partial_log.clone()]})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 11);
    assert!(client.pending.contains_key(&hash));
    assert!(client.behind());
    assert_eq!(client.gas_spent().wei(), 0);
    server_3.join().unwrap();

    // Release the sync send (returns null -> Unconfirmed); the next poll fetches
    // the full receipt with both filtered and unfiltered logs and charges gas.
    let _ = release_tx.send(());
    wait(&done);
    send_server.join().unwrap();
    let unfiltered_log = json!({
        "address": CONTRACT,
        "topics": [format!("0x{:064x}", 0xc3)],
        "data": "0x02",
        "blockHash": reorged_hash_11,
        "transactionHash": hash,
        "transactionIndex": "0x0",
        "logIndex": "0x1",
    });
    let mut full_receipt = executed(&hash, 11, "0x1");
    full_receipt["blockHash"] = json!(reorged_hash_11);
    full_receipt["logs"] = json!([partial_log.clone(), unfiltered_log]);
    let (url, server_4) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result": "0xc"})),
        ("eth_getTransactionReceipt", json!({"result": full_receipt})),
        ("eth_getBlockByNumber", reorged_header_11),
        ("eth_getLogs", json!({"result": [partial_log]})),
        (
            "eth_getBlockByNumber",
            json!({"result":{
                "hash": block_hash(12),
                "parentHash": reorged_hash_11,
                "timestamp": "0x66",
                "transactions": [],
                "logsBloom": empty_bloom_hex(),
            }}),
        ),
        ("eth_getLogs", json!({"result": []})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, hash);
    assert_eq!(
        receipts[0].logs.len(),
        2,
        "must include unfiltered receipt logs"
    );
    assert!(client.pending.is_empty());
    assert_eq!(client.gas_spent().wei(), 300_000 * 100);
    assert_eq!(client.next_block, 12);
    server_4.join().unwrap();
}

/// Overlapping sends while `head` advances must still let earlier blocks and
/// already-executed receipts drain instead of freezing behind a stale anchor.
#[test]
fn overlapping_sends_while_head_advances_do_not_starve_polling() {
    let tx1_hash = format!("0x{:064x}", 0x1111_u64);
    let mut tx1_receipt = executed(&tx1_hash, 12, "0x1");
    tx1_receipt["blockHash"] = json!(block_hash(12));

    let mut client = client("http://127.0.0.1:1".into());
    client.anchor = Some((10, block_hash(10)));
    client.head = 13;
    client.next_block = 11;
    client.pending.insert(
        tx1_hash.clone(),
        Pending {
            submitted: Instant::now(),
            after_block: 10,
            nonce: 0,
            max_fee_per_gas: 100,
            max_priority_fee_per_gas: 1,
            gas_limit: 200_000,
            state: SendState::Executed(tx1_receipt),
            answered: None,
        },
    );

    // Send tx2 while anchor is still 10 and head is 13; keep tx2 InFlight.
    let (send_tx, send_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let send_url = format!("http://{}", listener.local_addr().unwrap());
    let send_server = std::thread::spawn(move || {
        use std::io::{Read, Write};
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let _ = stream.read(&mut buf);
        let _ = send_tx.send(());
        let _ = release_rx.recv();
        let body = json!({"jsonrpc": "2.0", "id": 1, "result": null}).to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(reply.as_bytes());
    });
    client.sender = SyncSender::new("Test", &send_url, NonceSequence::default()).unwrap();
    client.sender.start_nonces_at(1);
    let tx2_hash = client.send(vec![2], 200_000).unwrap();
    send_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(client.pending[&tx2_hash].after_block, 12);

    // Poll loads blocks 11 and 12, emits tx1's receipt, and holds block 13 for tx2.
    let (url, server) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result": "0xd"})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": []})),
        ("eth_getBlockByNumber", header(12)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, tx1_hash);
    assert_eq!(client.next_block, 13);
    assert_eq!(client.anchor, Some((12, block_hash(12))));
    assert!(!client.pending.contains_key(&tx1_hash));
    assert!(client.pending.contains_key(&tx2_hash));
    server.join().unwrap();

    let _ = release_tx.send(());
    send_server.join().unwrap();
}

/// If a pending send holds a stale `Executed` receipt from a forked block at a
/// different height, seeing its tx in canonical `eth_getLogs` must demote it
/// to `Unconfirmed` and refetch the canonical receipt instead of emitting
/// filtered logs or charging stale gas.
#[test]
fn stale_forked_executed_receipt_at_another_height_is_demoted_and_refetched() {
    let dummy = client("http://127.0.0.1:1".into());
    let owner = dummy.topics.0[2][0].clone();
    let tx_hash = format!("0x{:064x}", 0x2222_u64);
    let forked_hash_12 = format!("0x{:064x}", 0xbeef_0012_u64);

    let mut stale_receipt = executed(&tx_hash, 12, "0x1");
    stale_receipt["blockHash"] = json!(forked_hash_12);
    stale_receipt["effectiveGasPrice"] = json!("0x999");

    let canonical_log = json!({
        "address": CONTRACT,
        "topics": [EVENT_A, MARKET, owner],
        "data": "0x01",
        "blockHash": block_hash(11),
        "transactionHash": tx_hash,
        "transactionIndex": "0x0",
        "logIndex": "0x0",
    });
    let unfiltered_log = json!({
        "address": CONTRACT,
        "topics": [format!("0x{:064x}", 0xc4)],
        "data": "0x02",
        "blockHash": block_hash(11),
        "transactionHash": tx_hash,
        "transactionIndex": "0x0",
        "logIndex": "0x1",
    });

    // Poll 1: canonical block 11 has tx_hash in eth_getLogs, while pending holds
    // a stale receipt from forked block 12. Must hold and demote to Unconfirmed.
    let (url, server_1) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result": "0xc"})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": [canonical_log.clone()]})),
    ]);
    let mut client = client(url);
    client.anchor = Some((10, block_hash(10)));
    client.head = 11;
    client.next_block = 11;
    client.pending.insert(
        tx_hash.clone(),
        Pending {
            submitted: Instant::now(),
            after_block: 10,
            nonce: 0,
            max_fee_per_gas: 100,
            max_priority_fee_per_gas: 1,
            gas_limit: 300_000,
            state: SendState::Executed(stale_receipt),
            answered: None,
        },
    );
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 11);
    assert!(matches!(
        client.pending[&tx_hash].state,
        SendState::Unconfirmed
    ));
    assert_eq!(client.gas_spent().wei(), 0);
    server_1.join().unwrap();

    // Poll 2: refetches canonical receipt for block 11 and emits full logs + canonical gas.
    let mut canonical_receipt = executed(&tx_hash, 11, "0x1");
    canonical_receipt["blockHash"] = json!(block_hash(11));
    canonical_receipt["logs"] = json!([canonical_log.clone(), unfiltered_log]);
    let (url, server_2) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result": "0xc"})),
        (
            "eth_getTransactionReceipt",
            json!({"result": canonical_receipt}),
        ),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result": [canonical_log]})),
        ("eth_getBlockByNumber", header(12)),
        ("eth_getLogs", json!({"result": []})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].logs.len(), 2);
    assert!(client.pending.is_empty());
    assert_eq!(client.gas_spent().wei(), 300_000 * 100);
    assert_eq!(client.next_block, 12);
    server_2.join().unwrap();
}

#[test]
fn reorged_revert_without_filtered_logs_is_refetched_before_advancing() {
    let hash = format!("0x{:064x}", 0xabc);
    let rpc_hash = format!("0x{:064X}", 0xabc);
    let mut canonical = header(10);
    canonical["result"]["transactions"] = json!([rpc_hash]);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        ("eth_getBlockByNumber", canonical.clone()),
        ("eth_blockNumber", json!({"result":"0xb"})),
        (
            "eth_getTransactionReceipt",
            json!({"result":executed(&rpc_hash,10,"0x0")}),
        ),
        ("eth_getBlockByNumber", canonical),
        ("eth_getLogs", json!({"result":[]})),
        ("debug_traceTransaction", json!({"result": null})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    let mut stale = executed(&rpc_hash, 11, "0x1");
    stale["blockHash"] = json!(block_hash(999));
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::Executed(stale)));

    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    assert!(matches!(
        client.pending[&hash].state,
        SendState::Unconfirmed
    ));
    assert_eq!(client.gas_spent().wei(), 0);
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert!(!receipts[0].success);
    assert_eq!(receipts[0].transaction_hash, hash);
    assert!(client.pending.is_empty());
    assert_eq!(client.next_block, 11);
    assert!(client.gas_spent().wei() > 0);
    server.join().unwrap();
}

#[test]
fn mixed_case_stale_receipt_at_same_height_is_demoted() {
    let hash = format!("0x{:064x}", 0xabc);
    let mut stale = executed(&format!("0x{:064X}", 0xabc), 10, "0x1");
    stale["blockHash"] = json!(block_hash(999));
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        ("eth_getBlockByNumber", header(10)),
    ]);
    let mut client = client(url);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::Executed(stale)));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    assert!(matches!(
        client.pending[&hash].state,
        SendState::Unconfirmed
    ));
    server.join().unwrap();
}

#[test]
fn refetching_a_stale_receipt_cannot_bypass_pending_timeout() {
    let hash = format!("0x{:064x}", 0xabc);
    let mut canonical = header(10);
    canonical["result"]["transactions"] = json!([hash]);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        (
            "eth_getTransactionReceipt",
            json!({"result":executed(&hash,11,"0x1")}),
        ),
        ("eth_getBlockByNumber", canonical),
    ]);
    let mut client = client(url);
    let mut send = pending(9, SendState::Unconfirmed);
    send.submitted -= client.config.pending_timeout + Duration::from_secs(1);
    client.pending.insert(hash.clone(), send);
    let err = client.poll().unwrap_err();
    assert!(err.to_string().contains("timed out"), "{err}");
    assert_eq!(client.next_block, 10);
    assert!(matches!(
        client.pending[&hash].state,
        SendState::Unconfirmed
    ));
    server.join().unwrap();
}
