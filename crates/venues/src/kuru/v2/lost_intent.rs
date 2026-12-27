//! A KURU2 intent whose Relay reply was lost, resolved from the chain.
//!
//! A send that fails after the request may have reached Relay (a timeout, a
//! reset once connected) is ambiguous: Relay may have broadcast the intent.
//! Resending could land it twice, since Relay does not deduplicate. Instead
//! the worker waits until the intent's deadline has passed, after which it can
//! no longer land, and reads what happened.
//!
//! Every read is pinned to one finalized block stamped after the deadline.
//! The host clock passing the deadline is not enough: a node behind the chain
//! would not yet have the block the intent landed in, and would read as if it
//! never ran. A finalized block past the deadline holds every block the intent
//! could have landed in, and pinning the reads to it keeps a load-balanced
//! node that lacks it from answering from an older view (it errors instead).
//!
//! - The trading wallet's `lastSeenOrderNonce` is below the intent's nonce:
//!   it never ran, and never will. A wallet intent that ran and failed is
//!   rolled back with its nonce, so it reads the same way, and correctly: it
//!   changed nothing on the book.
//! - Otherwise the wallet ran it, and logged it: the transaction is the one
//!   whose wallet log carries the intent's nonce and `clientOrderId`. Its
//!   receipt then reads like any other.
//!
//! A read that fails in transit is repeated: reads change nothing, and one
//! dropped request says nothing about the intent. The wait for a finalized
//! block and every repeat share one time limit ([`CHAIN_CATCH_UP`]).
//!
//! Anything else (no finalized block past the deadline in time, a nonce used
//! with no such log, a read the node refuses or that keeps failing) stays the
//! fatal it was, and the shutdown sweep cleans up.

use super::intent::IntentHeader;
use super::relay_send::SentIntent;
use super::shutdown::BLOCK_TIME_MARGIN;
use super::*;
use crate::evm::abi::function_selector;
use crate::evm::hex::hex_data;
use serde::Deserialize;
use serde_json::Value;

/// Topic of the log the trading wallet emits for each intent it runs, with
/// `(market, clientOrderId, nonce)` as data. Read from mainnet receipts
/// (e.g. `0x8a276bc9…` from wallet `0xa25a1d29…`); the event is not in the
/// ABI this crate carries.
pub(super) const WALLET_INTENT_RAN_TOPIC0: &str =
    "0xb297136c1c3bba76101123d6e6d6fcb9e67b1a074c9d04a9e8079c12d0d715b1";

/// Blocks per `eth_getLogs` call, and how many calls back from the anchor
/// block to look. At Monad's block time that covers well over a minute; the
/// intent was signed about `deadline + margin` (about 12s) earlier.
const LOG_WINDOW_BLOCKS: u64 = 100;
const LOG_WINDOWS: u64 = 3;

/// How long to wait, once the host clock is past the deadline, for the node's
/// finalized block to be too, and to repeat reads that fail in transit. A node
/// further behind, or unreachable for longer, is fatal.
pub(super) const CHAIN_CATCH_UP: Duration = Duration::from_secs(10);
/// The wait between reads of the finalized block, and before repeating a read
/// that failed in transit.
const CATCH_UP_POLL: Duration = Duration::from_millis(500);
/// How far past an intent's deadline the finalized block may be when
/// checking whether it ran: well inside what the log windows reach back.
const MAX_CHECK_LAG: Duration = Duration::from_secs(60);

/// What became of an intent whose Relay reply was lost.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum LostIntent {
    /// The wallet ran it in `tx_hash`.
    Ran { tx_hash: String },
    /// It never ran, and is past its deadline, so it never will.
    NeverRan,
}

/// Wait until `header`'s intent can no longer land, then read what became of
/// it. `wallet` is the trading key that signed it.
pub(super) fn resolve_lost_intent(
    rpc: &JsonRpc,
    wallet: &str,
    header: &IntentHeader,
) -> Result<LostIntent, KuruClientError> {
    wait_out_deadline(header);
    read_lost_intent(rpc, wallet, header, CHAIN_CATCH_UP)
}

/// Wait until `header`'s intent can no longer land, then read whether it ran:
/// the transaction its wallet logged it in, or `None`. Unlike a lost reply,
/// the key may have run later intents meanwhile, so a used nonce with no log
/// of this intent means it never ran.
pub(super) fn intent_ran(
    rpc: &JsonRpc,
    wallet: &str,
    header: &IntentHeader,
) -> Result<Option<String>, KuruClientError> {
    wait_out_deadline(header);
    let give_up = Instant::now() + CHAIN_CATCH_UP;
    let (anchor, timestamp) = finalized_block_past(rpc, header.deadline, CHAIN_CATCH_UP)?;
    // The log search reaches back a fixed number of blocks from the anchor,
    // so the anchor must be near the deadline for it to cover every block
    // the intent could have run in.
    if timestamp > header.deadline + MAX_CHECK_LAG.as_secs() {
        return Err(KuruClientError::new(format!(
            "the node's finalized block {anchor} (timestamp {timestamp}) is too far past the \
             intent deadline {} to search its logs",
            header.deadline
        )));
    }
    if last_seen_nonce(rpc, wallet, anchor, give_up)? < u128::from(header.nonce) {
        return Ok(None);
    }
    intent_log_before(rpc, wallet, header, anchor, give_up)
}

/// Only so the first read usually finds the chain past `header`'s deadline;
/// the reads themselves check that it is.
fn wait_out_deadline(header: &IntentHeader) {
    let quiet_at = UNIX_EPOCH + Duration::from_secs(header.deadline) + BLOCK_TIME_MARGIN;
    if let Ok(wait) = quiet_at.duration_since(SystemTime::now()) {
        thread::sleep(wait);
    }
}

/// [`resolve_lost_intent`] once the deadline has passed, waiting up to
/// `catch_up` for the node's finalized block to pass it too.
fn read_lost_intent(
    rpc: &JsonRpc,
    wallet: &str,
    header: &IntentHeader,
    catch_up: Duration,
) -> Result<LostIntent, KuruClientError> {
    let give_up = Instant::now() + catch_up;
    let (anchor, _) = finalized_block_past(rpc, header.deadline, catch_up)?;
    let last_seen = last_seen_nonce(rpc, wallet, anchor, give_up)?;
    if last_seen < u128::from(header.nonce) {
        return Ok(LostIntent::NeverRan);
    }
    match intent_log_before(rpc, wallet, header, anchor, give_up)? {
        Some(tx_hash) => Ok(LostIntent::Ran { tx_hash }),
        None => Err(KuruClientError::new(format!(
            "wallet {wallet} used nonce {} (last seen {last_seen}) but no intent log of it was \
             found in the {} blocks to {anchor}",
            header.nonce,
            LOG_WINDOWS * LOG_WINDOW_BLOCKS
        ))),
    }
}

/// The wallet's `lastSeenOrderNonce` at block `anchor`.
fn last_seen_nonce(
    rpc: &JsonRpc,
    wallet: &str,
    anchor: u64,
    give_up: Instant,
) -> Result<u128, KuruClientError> {
    let data = hex_data(function_selector("lastSeenOrderNonce()"));
    let word: String = read_until(
        rpc,
        "eth_call",
        json!([{"to": wallet, "data": data}, format!("0x{anchor:x}")]),
        give_up,
    )?;
    decode_hex_data(&word)?
        .get(..32)
        .and_then(word_to_u128)
        .ok_or_else(|| KuruClientError::new("KURU2 lastSeenOrderNonce is missing"))
}

/// The transaction of the wallet's log of `header`'s intent, searched in the
/// blocks up to `anchor`.
fn intent_log_before(
    rpc: &JsonRpc,
    wallet: &str,
    header: &IntentHeader,
    anchor: u64,
    give_up: Instant,
) -> Result<Option<String>, KuruClientError> {
    for window in 0..LOG_WINDOWS {
        let to_block = anchor.saturating_sub(window * LOG_WINDOW_BLOCKS);
        let from_block = to_block.saturating_sub(LOG_WINDOW_BLOCKS - 1);
        let logs: Vec<Value> = read_until(
            rpc,
            "eth_getLogs",
            json!([{
                "address": wallet,
                "topics": [WALLET_INTENT_RAN_TOPIC0],
                "fromBlock": format!("0x{from_block:x}"),
                "toBlock": format!("0x{to_block:x}"),
            }]),
            give_up,
        )?;
        if let Some(tx_hash) = logs.iter().find_map(|log| intent_log_tx(log, header)) {
            return Ok(Some(tx_hash));
        }
        if from_block == 0 {
            break;
        }
    }
    Ok(None)
}

#[derive(Deserialize)]
struct BlockHead {
    number: String,
    timestamp: String,
}

/// The number and timestamp of the node's finalized block once its timestamp is past
/// `deadline`, reading it again until `catch_up` has passed. Strictly past:
/// a block stamped at the deadline could still have run the intent.
pub(super) fn finalized_block_past(
    rpc: &JsonRpc,
    deadline: u64,
    catch_up: Duration,
) -> Result<(u64, u64), KuruClientError> {
    finalized_block_past_ts(rpc, deadline, catch_up, "the intent deadline")
}

/// The number and timestamp of the node's finalized block once its timestamp is
/// strictly past `target`, polling (and repeating reads that fail in transit)
/// until `catch_up` has passed. `target_label` names `target` in the timeout
/// error.
pub(super) fn finalized_block_past_ts(
    rpc: &JsonRpc,
    target: u64,
    catch_up: Duration,
    target_label: &str,
) -> Result<(u64, u64), KuruClientError> {
    let give_up = Instant::now() + catch_up;
    loop {
        let head: BlockHead = read_until(
            rpc,
            "eth_getBlockByNumber",
            json!(["finalized", false]),
            give_up,
        )?;
        let (number, timestamp) = (
            parse_hex_u64(&head.number)?,
            parse_hex_u64(&head.timestamp)?,
        );
        if timestamp > target {
            return Ok((number, timestamp));
        }
        if Instant::now() >= give_up {
            return Err(KuruClientError::new(format!(
                "the node's finalized block {number} (timestamp {timestamp}) is not past \
                 {target_label} {target}"
            )));
        }
        thread::sleep(CATCH_UP_POLL);
    }
}

/// Call the read-only `method`, repeating a call that fails in transit until
/// `give_up`. It is always tried once. An error the node itself answers with is
/// returned at once.
fn read_until<T: for<'de> Deserialize<'de>>(
    rpc: &JsonRpc,
    method: &str,
    params: Value,
    give_up: Instant,
) -> Result<T, KuruClientError> {
    loop {
        match rpc.nullable(method, params.clone()) {
            Ok(Some(result)) => return Ok(result),
            Ok(None) => {
                return Err(KuruClientError::new(format!(
                    "rpc {method} returned no result"
                )));
            }
            Err(error) if error.transient && Instant::now() + CATCH_UP_POLL < give_up => {
                eprintln!("KURU2: {}; reading again", error.message);
                thread::sleep(CATCH_UP_POLL);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// The transaction of `log`, if it is the wallet's log of `header`'s intent.
fn intent_log_tx(log: &Value, header: &IntentHeader) -> Option<String> {
    let data = decode_hex_data(log["data"].as_str()?).ok()?;
    names_intent(&data, header)
        .then(|| log["transactionHash"].as_str().map(str::to_owned))
        .flatten()
}

/// Whether a wallet log's `(market, clientOrderId, nonce)` data names
/// `header`'s intent.
fn names_intent(data: &[u8], header: &IntentHeader) -> bool {
    data.get(32..64) == Some(header.client_order_id.as_slice())
        && data.get(64..96).and_then(word_to_u128) == Some(u128::from(header.nonce))
}

/// Whether `receipt`'s transaction ran `intent`: its wallet logged the
/// intent's nonce and `clientOrderId`. The wallet logs only an intent that
/// runs, so a transaction in which the intent failed, or which never carried
/// it, has no such log.
pub(in crate::kuru) fn ran_in(receipt: &KuruTransactionReceipt, intent: &SentIntent) -> bool {
    receipt.logs.iter().any(|log| {
        log.address.eq_ignore_ascii_case(&intent.wallet)
            && log.topic0.eq_ignore_ascii_case(WALLET_INTENT_RAN_TOPIC0)
            && names_intent(&log.data, &intent.header)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::{mock_rpc, mock_rpc_with_status};

    const WALLET: &str = "0xa25a1d296c4d87d03709f0835175ff790811418a";
    const DEADLINE: u64 = 1_794_749_920;
    /// The finalized block the reads are pinned to, once one is past
    /// `DEADLINE`.
    const ANCHOR: &str = "0x74cc22c";

    fn header(nonce: u64) -> IntentHeader {
        IntentHeader {
            account_id: 54,
            market: [0x81; 20],
            auth_nonce: 0,
            nonce,
            deadline: DEADLINE,
            client_order_id: [0x7e; 32],
        }
    }

    fn finalized(number: &str, timestamp: u64) -> (&'static str, Value) {
        (
            "eth_getBlockByNumber",
            json!({"result": {"number": number, "timestamp": format!("0x{timestamp:x}")}}),
        )
    }

    fn word(value: u128) -> Value {
        json!({"result": format!("0x{value:064x}")})
    }

    fn intent_log(client_order_id: [u8; 32], nonce: u64, tx_hash: &str) -> Value {
        json!({
            "address": WALLET,
            "topics": [WALLET_INTENT_RAN_TOPIC0],
            "data": format!(
                "0x{}{}{nonce:064x}",
                "00".repeat(12) + &"81".repeat(20),
                hex::encode(client_order_id),
            ),
            "transactionHash": tx_hash,
        })
    }

    #[test]
    fn an_intent_whose_nonce_the_wallet_never_saw_never_ran() {
        let (url, server) = mock_rpc(vec![
            finalized(ANCHOR, DEADLINE + 1),
            ("eth_call", word(1_794_749_910_790)),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let lost =
            read_lost_intent(&rpc, WALLET, &header(1_794_749_910_791), Duration::ZERO).unwrap();

        assert_eq!(lost, LostIntent::NeverRan);
        let params = server.join().unwrap();
        assert_eq!(params[0], json!(["finalized", false]));
        assert_eq!(params[1][0]["to"], WALLET);
        // Read at the finalized block past the deadline, not at `latest`.
        assert_eq!(params[1][1], ANCHOR);
    }

    /// A node whose finalized block is not yet past the deadline may not have
    /// the block the intent landed in: its nonce is not read until it is.
    #[test]
    fn the_nonce_is_read_only_once_a_finalized_block_is_past_the_deadline() {
        let (url, server) = mock_rpc(vec![
            // Stamped at the deadline: the intent could still have run in it.
            finalized("0x74cc22a", DEADLINE),
            finalized(ANCHOR, DEADLINE + 1),
            ("eth_call", word(1_794_749_910_790)),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let lost = read_lost_intent(
            &rpc,
            WALLET,
            &header(1_794_749_910_791),
            Duration::from_secs(5),
        )
        .unwrap();

        assert_eq!(lost, LostIntent::NeverRan);
        let params = server.join().unwrap();
        assert_eq!(params[2][1], ANCHOR);
    }

    #[test]
    fn a_node_whose_finalized_block_stays_before_the_deadline_is_an_error() {
        let (url, server) = mock_rpc(vec![finalized(ANCHOR, DEADLINE - 3)]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let error =
            read_lost_intent(&rpc, WALLET, &header(1_794_749_910_791), Duration::ZERO).unwrap_err();

        assert!(
            error.to_string().contains("not past the intent deadline"),
            "{error}"
        );
        // The nonce was never read.
        assert_eq!(server.join().unwrap().len(), 1);
    }

    #[test]
    fn an_intent_the_wallet_ran_is_found_by_its_log() {
        let nonce = 1_794_749_910_791;
        let (url, server) = mock_rpc(vec![
            finalized(ANCHOR, DEADLINE + 1),
            ("eth_call", word(u128::from(nonce))),
            (
                "eth_getLogs",
                json!({"result": [
                    // Another intent of the same call's orders, and another
                    // nonce with the same `clientOrderId`: neither is ours.
                    intent_log([0x11; 32], nonce, "0xother"),
                    intent_log([0x7e; 32], nonce - 1, "0xearlier"),
                    intent_log([0x7e; 32], nonce, "0x8a276bc9"),
                ]}),
            ),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let lost = read_lost_intent(&rpc, WALLET, &header(nonce), Duration::ZERO).unwrap();

        assert_eq!(
            lost,
            LostIntent::Ran {
                tx_hash: "0x8a276bc9".to_owned()
            }
        );
        let params = server.join().unwrap();
        // The log search counts back from the same finalized block.
        assert_eq!(
            params[2][0],
            json!({
                "address": WALLET,
                "topics": [WALLET_INTENT_RAN_TOPIC0],
                "fromBlock": "0x74cc1c9",
                "toBlock": ANCHOR,
            })
        );
    }

    #[test]
    fn a_used_nonce_without_its_log_is_an_error() {
        let nonce = 1_794_749_910_791;
        let empty = json!({"result": []});
        let (url, _server) = mock_rpc(vec![
            finalized("0x1000", DEADLINE + 1),
            ("eth_call", word(u128::from(nonce) + 5)),
            ("eth_getLogs", empty.clone()),
            ("eth_getLogs", empty.clone()),
            ("eth_getLogs", empty),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let error = read_lost_intent(&rpc, WALLET, &header(nonce), Duration::ZERO).unwrap_err();

        assert!(error.to_string().contains("no intent log"), "{error}");
    }

    /// An error the node answers with is not repeated, however much time is
    /// left.
    #[test]
    fn a_read_the_node_refuses_is_an_error() {
        let (url, server) = mock_rpc(vec![(
            "eth_getBlockByNumber",
            json!({"error": {"code": -32000, "message": "upstream unavailable"}}),
        )]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let error = read_lost_intent(&rpc, WALLET, &header(5), Duration::from_secs(5)).unwrap_err();

        assert!(
            error.to_string().contains("upstream unavailable"),
            "{error}"
        );
        assert_eq!(server.join().unwrap().len(), 1);
    }

    /// Each of the three reads fails once in transit and is repeated, still
    /// pinned to the same finalized block.
    #[test]
    fn reads_that_fail_in_transit_are_repeated() {
        let nonce = 1_794_749_910_791;
        let ok = |(method, reply): (&'static str, Value)| (method, 200, reply);
        let (url, server) = mock_rpc_with_status(vec![
            ("eth_getBlockByNumber", 503, json!({})),
            ok(finalized(ANCHOR, DEADLINE + 1)),
            ("eth_call", 502, json!({})),
            ok(("eth_call", word(u128::from(nonce)))),
            ("eth_getLogs", 429, json!({})),
            ok((
                "eth_getLogs",
                json!({"result": [intent_log([0x7e; 32], nonce, "0x8a276bc9")]}),
            )),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let lost = read_lost_intent(&rpc, WALLET, &header(nonce), Duration::from_secs(10)).unwrap();

        assert_eq!(
            lost,
            LostIntent::Ran {
                tx_hash: "0x8a276bc9".to_owned()
            }
        );
        let params = server.join().unwrap();
        assert_eq!(params[2], params[3]);
        assert_eq!(params[3][1], ANCHOR);
        assert_eq!(params[4], params[5]);
    }

    /// A request that cannot be sent at all (nothing accepts the connection)
    /// is repeated too, and is an error once the time limit has passed.
    #[test]
    fn a_node_that_stays_unreachable_is_an_error_after_the_time_limit() {
        // Bound then dropped, so nothing listens on it.
        let address = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let rpc = JsonRpc::new(format!("http://{address}"), None).unwrap();
        let started = Instant::now();

        let error =
            read_lost_intent(&rpc, WALLET, &header(5), Duration::from_millis(1_200)).unwrap_err();

        assert!(error.to_string().contains("send failed"), "{error}");
        // Two waits of `CATCH_UP_POLL` fit in the limit; a third does not.
        assert!(started.elapsed() >= CATCH_UP_POLL * 2);
    }
}
