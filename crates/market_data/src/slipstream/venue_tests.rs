//! Slipstream recording -> Avro -> book replay tests (including inverted WHYPE/KNTQ
//! and dynamic swap fees).
use super::*;
use crate::clmm::book::PoolBook;
use crate::clmm::math::sqrt_price_x96_at_tick;
use crate::clmm::venue::{PoolStates, PoolVenue};
use crate::onchain::{BlockRef, HeldMarkets, OnchainVenue};
use crate::univ3::events::{burn_topic, mint_topic, swap_topic};
use monte_engine::MarketDataUpdate;

const WHYPE_KNTQ_POOL: &str = "0x5ecb73050f35d8bd67231512c3bef91ad0b3dcc7";
const ROUTER: &str = "0x000000000000000000000000fe31f71c1b106eac32f1a19239c9a9a72ddfb900";
const TICK: i32 = 58_413;
const L: i128 = 1_571_924_378_459_091_334_655_321;

fn word_int(value: i128) -> String {
    hex::encode(monte_venues::evm::abi::int_word(value))
}

fn tick_topic(tick: i32) -> String {
    format!("0x{}", word_int(i128::from(tick)))
}

fn swap_log(tick: i32, amount0: i128, amount1: i128, index: u64) -> RpcLog {
    let lower = sqrt_price_x96_at_tick(tick);
    let price = &lower + (sqrt_price_x96_at_tick(tick + 1) - &lower) / 2u32;
    let data = format!(
        "0x{}{}{:0>64x}{}{}",
        word_int(amount0),
        word_int(amount1),
        price,
        word_int(L),
        word_int(i128::from(tick)),
    );
    RpcLog {
        address: Some(WHYPE_KNTQ_POOL.to_owned()),
        topics: vec![
            swap_topic().to_owned(),
            ROUTER.to_owned(),
            ROUTER.to_owned(),
        ],
        data,
        block_number: "0x15eb000".to_owned(),
        transaction_index: format!("0x{index:x}"),
        log_index: format!("0x{index:x}"),
        transaction_hash: format!("0x{index:064x}"),
        block_hash: None,
        block_timestamp: None,
        removed: None,
        received_timestamp_ns: None,
    }
}

fn mint_log(lower: i32, upper: i32, amount: i128, index: u64) -> RpcLog {
    RpcLog {
        address: Some(WHYPE_KNTQ_POOL.to_owned()),
        topics: vec![
            mint_topic().to_owned(),
            ROUTER.to_owned(),
            tick_topic(lower),
            tick_topic(upper),
        ],
        data: format!(
            "0x{}{}{}{}",
            &ROUTER[2..],
            word_int(amount),
            word_int(1),
            word_int(1)
        ),
        block_number: "0x15eb000".to_owned(),
        transaction_index: format!("0x{index:x}"),
        log_index: format!("0x{index:x}"),
        transaction_hash: format!("0x{index:064x}"),
        block_hash: None,
        block_timestamp: None,
        removed: None,
        received_timestamp_ns: None,
    }
}

fn burn_log(lower: i32, upper: i32, amount: i128, index: u64) -> RpcLog {
    RpcLog {
        address: Some(WHYPE_KNTQ_POOL.to_owned()),
        topics: vec![
            burn_topic().to_owned(),
            ROUTER.to_owned(),
            tick_topic(lower),
            tick_topic(upper),
        ],
        data: format!("0x{}{}{}", word_int(amount), word_int(1), word_int(1)),
        block_number: "0x15eb000".to_owned(),
        transaction_index: format!("0x{index:x}"),
        log_index: format!("0x{index:x}"),
        transaction_hash: format!("0x{index:064x}"),
        block_hash: None,
        block_timestamp: None,
        removed: None,
        received_timestamp_ns: None,
    }
}

fn whype_kntq() -> SlipstreamMarket {
    SlipstreamMarket {
        chain_id: 99901,
        instrument: "SLIPSTREAM.99901.KNTQHYPE_200".to_owned(),
        symbol: "99901.KNTQHYPE_200".to_owned(),
        pool_address: WHYPE_KNTQ_POOL.to_owned(),
        storage: monte_venues::slipstream::ELYSIUM_SLIPSTREAM_STORAGE,
        base_decimals: 18,
        quote_decimals: 18,
        fee: 2168,
        unstaked_fee: 0,
        tick_spacing: 200,
        inverted: true,
    }
}

#[test]
fn inverted_aero_pool_applies_logs_and_keeps_uncrossed_book() {
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let mut venue = PoolVenue::<Slipstream>::new(
        99901,
        vec![whype_kntq()],
        vec!["{}".to_owned()],
        rpc,
    );

    let mut pool = PoolState::empty();
    pool.sqrt_price_x96 = sqrt_price_x96_at_tick(TICK);
    pool.tick = TICK;
    pool.dynamic_fee_pips = Some(2168);
    pool.unstaked_fee_pips = Some(100_000);
    pool.modify(51_200, 65_000, L).unwrap();
    let mut state = PoolStates::new(vec![PoolBook::new(whype_kntq().clmm(), pool).unwrap()]);
    let mut replayed = state.books()[0].clone();

    let at = BlockRef {
        number: 22_982_656,
        hash: format!("0x{:064x}", 22_982_656),
        timestamp_ns: 1_797_054_900_000_000_000,
    };

    let logs = vec![
        mint_log(57_000, 60_000, 100_000_000, 0),
        swap_log(TICK + 5, 1_000_000_000, -344_000_000_000, 1),
        burn_log(57_000, 60_000, 50_000_000, 2),
    ];
    let applied = venue
        .apply_block(&mut state, &at, &logs, &HeldMarkets::default())
        .unwrap();
    assert_eq!(applied.rows.len(), 3);
    let live: Vec<MarketDataUpdate> = applied.live.into_iter().map(|(_, update)| update).collect();
    assert!(live.iter().any(|u| u.as_trade_update().is_some()));

    let mut from_archive = Vec::new();
    for (_, row) in applied.rows {
        let row = row.resolve(&crate::slipstream::store::INCREMENTAL).unwrap();
        let row: crate::univ3::store::StoredEvent = apache_avro::from_value(&row).unwrap();
        let (event, ctx) = crate::slipstream::store::from_stored_row(&row).unwrap();
        from_archive.extend(replayed.apply(&event.change().unwrap(), &ctx).unwrap());
    }
    assert_eq!(from_archive, live);

    let snap_val = venue.snapshot(&state, 0, &at, at.timestamp_ns).unwrap().unwrap();
    let snap: crate::slipstream::store::StoredSnapshot = apache_avro::from_value(&snap_val).unwrap();
    assert_eq!(snap.fee, 2168);
    assert_eq!(snap.unstaked_fee, 100_000);

    let live_snap = venue.live_snapshot(&state, 0, at.timestamp_ns).unwrap();
    let book = live_snap.as_book_snapshot().unwrap();
    let best_bid = book.bids.first().unwrap().price;
    let best_ask = book.asks.first().unwrap().price;
    assert!(
        best_bid < best_ask,
        "book crossed: bid={best_bid} ask={best_ask}"
    );
}

#[test]
fn pool_of_requires_matching_pool_address() {
    let pools = vec![whype_kntq()];
    let mut matching = swap_log(TICK + 2, 1_000, -1_000, 1);
    assert_eq!(Slipstream::pool_of(&pools, &matching), Some(0));

    matching.address = Some("0x0000000000000000000000000000000000000001".to_owned());
    assert_eq!(Slipstream::pool_of(&pools, &matching), None);

    matching.address = None;
    assert_eq!(Slipstream::pool_of(&pools, &matching), None);
}

#[test]
fn pool_venue_scopes_archive_root_and_lock_by_chain() {
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let base =
        PoolVenue::<Slipstream>::new(8453, vec![whype_kntq()], vec!["{}".to_owned()], rpc.clone());
    let elysium = PoolVenue::<Slipstream>::new(99901, vec![whype_kntq()], vec!["{}".to_owned()], rpc);
    assert_eq!(base.archive_category().as_deref(), Some("8453"));
    assert_eq!(elysium.archive_category().as_deref(), Some("99901"));
    assert_eq!(
        base.archive_root(std::path::Path::new("/data")),
        std::path::PathBuf::from("/data/slipstream/8453")
    );
    assert_eq!(
        elysium.archive_root(std::path::Path::new("/data")),
        std::path::PathBuf::from("/data/slipstream/99901")
    );
    assert_eq!(base.legacy_archive_root(std::path::Path::new("/data")), None);
    assert_eq!(elysium.legacy_archive_root(std::path::Path::new("/data")), None);
}

fn base_eth_usdc() -> SlipstreamMarket {
    SlipstreamMarket {
        chain_id: 8453,
        instrument: "SLIPSTREAM.8453.ETHUSDC_100".to_owned(),
        symbol: "8453.ETHUSDC_100".to_owned(),
        pool_address: "0xb2cc224c1c9fee385f8ad6a55b4d94e92359dc59".to_owned(),
        storage: monte_venues::slipstream::BASE_SLIPSTREAM_STORAGE,
        base_decimals: 18,
        quote_decimals: 6,
        fee: 131,
        unstaked_fee: 0,
        tick_spacing: 100,
        inverted: false,
    }
}

fn encode_slot0_word(tick: i32) -> String {
    let mut word = [0u8; 32];
    let tick_bytes = tick.to_be_bytes();
    word[9..12].copy_from_slice(&tick_bytes[1..4]);
    let price = sqrt_price_x96_at_tick(tick).to_bytes_be();
    let start = 32 - price.len();
    word[start..].copy_from_slice(&price);
    monte_venues::evm::hex::hex_data(word)
}

fn encode_slot0_view(tick: i32) -> String {
    let mut out = vec![0u8; 192];
    let price = sqrt_price_x96_at_tick(tick).to_bytes_be();
    out[32 - price.len()..32].copy_from_slice(&price);
    out[32..64].copy_from_slice(&monte_venues::evm::abi::int_word(i128::from(tick)));
    monte_venues::evm::hex::hex_data(&out)
}

fn encode_u128_word(val: u128) -> String {
    let mut word = [0u8; 32];
    word[16..].copy_from_slice(&val.to_be_bytes());
    monte_venues::evm::hex::hex_data(word)
}

fn encode_abi_string(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(64 + bytes.len().div_ceil(32) * 32);
    out.extend_from_slice(&monte_venues::evm::abi::uint_word(32));
    out.extend_from_slice(&monte_venues::evm::abi::uint_word(bytes.len() as u128));
    out.extend_from_slice(bytes);
    let pad = (32 - bytes.len() % 32) % 32;
    out.extend(std::iter::repeat_n(0u8, pad));
    monte_venues::evm::hex::hex_data(out)
}

async fn read_http_body(stream: &mut tokio::net::TcpStream) -> Option<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 1024];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let headers = String::from_utf8_lossy(&buf[..header_end]);
    let len = headers
        .lines()
        .find_map(|line| {
            let (name, val) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| val.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < header_end + len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Some(buf[header_end..buf.len().min(header_end + len)].to_vec())
}

async fn write_http_json(stream: &mut tokio::net::TcpStream, value: &serde_json::Value) {
    use tokio::io::AsyncWriteExt;
    let body = serde_json::to_vec(value).unwrap();
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(&body).await;
}

fn spawn_rpc_mock<F>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: Fn(&str, &serde_json::Value) -> serde_json::Value + Send + Sync + 'static,
{
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let addr = std_listener.local_addr().unwrap();
    let listener = tokio::net::TcpListener::from_std(std_listener).unwrap();
    let handler = std::sync::Arc::new(handler);
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let h = std::sync::Arc::clone(&handler);
            tokio::spawn(async move {
                let Some(body) = read_http_body(&mut stream).await else {
                    return;
                };
                let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let resp = if let Some(items) = parsed.as_array() {
                    let replies: Vec<serde_json::Value> = items
                        .iter()
                        .map(|req| {
                            let method = req["method"].as_str().unwrap_or("");
                            serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": req["id"].clone(),
                                "result": h(method, &req["params"]),
                            })
                        })
                        .collect();
                    serde_json::Value::Array(replies)
                } else {
                    let method = parsed["method"].as_str().unwrap_or("");
                    serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": parsed["id"].clone(),
                        "result": h(method, &parsed["params"]),
                    })
                };
                write_http_json(&mut stream, &resp).await;
            });
        }
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn from_definition_errors_log_filters_and_snapshot_fee_requirement() {
    let mut def = monte_venues::slipstream::definition::resolve(
        99901,
        monte_venues::slipstream::ELYSIUM_FACTORY,
        WHYPE_KNTQ_POOL,
        &monte_venues::slipstream::definition::ChainPool {
            factory: monte_venues::slipstream::ELYSIUM_FACTORY.to_owned(),
            token0: monte_venues::evm::market_definition::Token {
                address: monte_venues::clmm::ELYSIUM_WRAPPED_NATIVE.to_owned(),
                symbol: "WHYPE".to_owned(),
                decimals: 18,
            },
            token1: monte_venues::evm::market_definition::Token {
                address: "0xe45a355d9e9cad2ad85f2d03e3ee3102a036acf0".to_owned(),
                symbol: "KNTQ".to_owned(),
                decimals: 18,
            },
            fee: 2168,
            unstaked_fee: 0,
            tick_spacing: 200,
        },
    )
    .unwrap();
    for bad in [
        {
            let mut d = def.clone();
            d.base_decimals = 39;
            d
        },
        {
            let mut d = def.clone();
            d.quote_decimals = 39;
            d
        },
        {
            def.tick_spacing = 0;
            def
        },
    ] {
        assert!(SlipstreamMarket::from_definition(&bad).is_err());
    }

    let filters = Slipstream::log_filters(&[whype_kntq(), base_eth_usdc()]);
    assert_eq!(filters.len(), 1);
    assert_eq!(
        filters[0]["address"],
        serde_json::json!([WHYPE_KNTQ_POOL, base_eth_usdc().pool_address])
    );
    assert_eq!(filters[0]["topics"][0].as_array().unwrap().len(), 3);

    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let venue = PoolVenue::<Slipstream>::new(99901, vec![whype_kntq()], vec!["{}".to_owned()], rpc);
    let mut missing = PoolState::empty();
    missing.sqrt_price_x96 = sqrt_price_x96_at_tick(TICK);
    missing.tick = TICK;
    let state = PoolStates::new(vec![PoolBook::new(whype_kntq().clmm(), missing).unwrap()]);
    let at = BlockRef {
        number: 1,
        hash: format!("0x{:064x}", 1),
        timestamp_ns: 1_000,
    };
    assert!(venue.snapshot(&state, 0, &at, 1_000).is_err());
}

#[tokio::test]
async fn read_pool_uses_factory_specific_slots_and_reads_fees_in_parallel() {
    use monte_venues::slipstream::{BASE_SLIPSTREAM_STORAGE, ELYSIUM_SLIPSTREAM_STORAGE, slot};
    use std::sync::{Arc, Mutex};

    let fee_sel = hex::encode(&monte_venues::evm::abi::encode_call("fee()", &[])[..4]);
    let unstaked_sel = hex::encode(&monte_venues::evm::abi::encode_call("unstakedFee()", &[])[..4]);
    let seen_slots = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_slots_clone = Arc::clone(&seen_slots);

    let (url, server) = spawn_rpc_mock(move |method, params| {
        if method == "eth_getStorageAt" {
            let slot_hex = params[1].as_str().unwrap().to_owned();
            seen_slots_clone.lock().unwrap().push(slot_hex.clone());
            let mut reply = "0x0000000000000000000000000000000000000000000000000000000000000000".to_owned();
            if slot_hex == monte_venues::evm::hex::hex_data(slot(6)) {
                reply = encode_slot0_word(TICK);
            } else if slot_hex == monte_venues::evm::hex::hex_data(slot(16))
                || slot_hex == monte_venues::evm::hex::hex_data(slot(13))
            {
                reply = encode_u128_word(L as u128);
            }
            return serde_json::Value::String(reply);
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if data.contains(&fee_sel) || data.contains(&unstaked_sel) {
                return serde_json::Value::String(encode_u128_word(1_000_000));
            }
        }
        serde_json::Value::Null
    });
    let rpc = EvmRpcClient::new(url, None, 1).unwrap();
    let block = serde_json::json!("0x10");

    let base_state = crate::slipstream::chain::read_pool(&rpc, &base_eth_usdc(), &block, Some(200))
        .await
        .unwrap();
    assert_eq!(base_state.dynamic_fee_pips, Some(1_000_000));
    assert_eq!(base_state.unstaked_fee_pips, Some(1_000_000));
    assert_eq!(base_state.liquidity, L as u128);
    {
        let slots = seen_slots.lock().unwrap();
        assert!(slots.contains(&monte_venues::evm::hex::hex_data(slot(BASE_SLIPSTREAM_STORAGE.liquidity))));
        assert!(!slots.contains(&monte_venues::evm::hex::hex_data(slot(ELYSIUM_SLIPSTREAM_STORAGE.liquidity))));
    }

    // Aero's factory on Base deploys pools with Elysium's layout.
    seen_slots.lock().unwrap().clear();
    let aero = SlipstreamMarket {
        storage: monte_venues::slipstream::storage(8453, monte_venues::slipstream::BASE_AERO_FACTORY)
            .unwrap(),
        ..base_eth_usdc()
    };
    crate::slipstream::chain::read_pool(&rpc, &aero, &block, Some(200))
        .await
        .unwrap();
    {
        let slots = seen_slots.lock().unwrap();
        assert!(slots.contains(&monte_venues::evm::hex::hex_data(slot(ELYSIUM_SLIPSTREAM_STORAGE.liquidity))));
        assert!(!slots.contains(&monte_venues::evm::hex::hex_data(slot(BASE_SLIPSTREAM_STORAGE.liquidity))));
    }

    seen_slots.lock().unwrap().clear();
    let elysium_state = crate::slipstream::chain::read_pool(&rpc, &whype_kntq(), &block, Some(200))
        .await
        .unwrap();
    assert_eq!(elysium_state.dynamic_fee_pips, Some(1_000_000));
    assert!(
        seen_slots
            .lock()
            .unwrap()
            .contains(&monte_venues::evm::hex::hex_data(slot(ELYSIUM_SLIPSTREAM_STORAGE.liquidity)))
    );
    server.abort();
}

#[tokio::test]
async fn resolve_validates_overrides_expected_instrument_nulls_and_unknown_chain() {
    let null_json = format!(
        r#"{{"chain_id": 99901, "pool_address": "{WHYPE_KNTQ_POOL}", "factory_address": null}}"#
    );
    assert!(serde_json::from_str::<RecordedPool>(&null_json).is_err());
    let null_expected = format!(
        r#"{{"chain_id": 99901, "pool_address": "{WHYPE_KNTQ_POOL}", "expected_instrument": null}}"#
    );
    assert!(serde_json::from_str::<RecordedPool>(&null_expected).is_err());

    let custom_factory = "0x1111111111111111111111111111111111111111";
    let kntq = "0xe45a355d9e9cad2ad85f2d03e3ee3102a036acf0";
    let whype = monte_venues::clmm::ELYSIUM_WRAPPED_NATIVE;
    let entry_json = format!(
        r#"{{"chain_id": 99901, "pool_address": "{WHYPE_KNTQ_POOL}", "factory_address": "{custom_factory}", "expected_instrument": "SLIPSTREAM.99901.KNTQHYPE_200"}}"#
    );
    let entry: RecordedPool = serde_json::from_str(&entry_json).unwrap();

    let sel = |sig: &str| hex::encode(&monte_venues::evm::abi::encode_call(sig, &[])[..4]);
    let s_factory = sel("factory()");
    let s_t0 = sel("token0()");
    let s_t1 = sel("token1()");
    let s_fee = sel("fee()");
    let s_unstaked = sel("unstakedFee()");
    let s_ts = sel("tickSpacing()");
    let s_sym = sel("symbol()");
    let s_dec = sel("decimals()");
    let s_get_pool = sel("getPool(address,address,int24)");

    let (url, server) = spawn_rpc_mock(move |method, params| {
        if method != "eth_call" {
            return serde_json::Value::Null;
        }
        let to = params[0]["to"].as_str().unwrap();
        let data = params[0]["data"].as_str().unwrap();
        let word_addr = |addr: &str| {
            let parsed = monte_venues::evm::hex::parse_contract_address(addr).unwrap();
            monte_venues::evm::hex::hex_data(monte_venues::evm::abi::address_word(&parsed))
        };
        if to.eq_ignore_ascii_case(WHYPE_KNTQ_POOL) {
            if data.contains(&s_factory) {
                return serde_json::Value::String(word_addr(custom_factory));
            }
            if data.contains(&s_t0) {
                return serde_json::Value::String(word_addr(whype));
            }
            if data.contains(&s_t1) {
                return serde_json::Value::String(word_addr(kntq));
            }
            if data.contains(&s_fee) {
                return serde_json::Value::String(encode_u128_word(2168));
            }
            if data.contains(&s_unstaked) {
                return serde_json::Value::String(encode_u128_word(0));
            }
            if data.contains(&s_ts) {
                return serde_json::Value::String(encode_u128_word(200));
            }
        } else if to.eq_ignore_ascii_case(custom_factory) && data.contains(&s_get_pool) {
            return serde_json::Value::String(word_addr(WHYPE_KNTQ_POOL));
        } else if to.eq_ignore_ascii_case(whype) {
            if data.contains(&s_sym) {
                return serde_json::Value::String(encode_abi_string("WHYPE"));
            }
            if data.contains(&s_dec) {
                return serde_json::Value::String(encode_u128_word(18));
            }
        } else if to.eq_ignore_ascii_case(kntq) {
            if data.contains(&s_sym) {
                return serde_json::Value::String(encode_abi_string("KNTQ"));
            }
            if data.contains(&s_dec) {
                return serde_json::Value::String(encode_u128_word(18));
            }
        }
        serde_json::Value::Null
    });
    let rpc = EvmRpcClient::new(url, None, 1).unwrap();
    let defs = Slipstream::resolve(
        &rpc,
        crate::onchain::resolve::ResolveAt::Latest,
        99901,
        vec![entry],
    )
    .await
    .unwrap();
    assert_eq!(defs[0].factory, custom_factory);
    assert_eq!(defs[0].instrument, "SLIPSTREAM.99901.KNTQHYPE_200");

    // Non-Slipstream chain refuses factory lookup cleanly.
    let unknown_entry: RecordedPool =
        serde_json::from_str(&format!(r#"{{"chain_id": 143, "pool_address": "{WHYPE_KNTQ_POOL}"}}"#)).unwrap();
    assert!(
        Slipstream::resolve(
            &rpc,
            crate::onchain::resolve::ResolveAt::Latest,
            143,
            vec![unknown_entry]
        )
        .await
        .is_err()
    );
    server.abort();
}

#[tokio::test]
async fn verify_refreshes_dynamic_fees_on_historical_backfill_and_recent_blocks() {
    use monte_venues::slipstream::slot;
    use std::sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    };

    let fee_sel = hex::encode(&monte_venues::evm::abi::encode_call("fee()", &[])[..4]);
    let unstaked_sel = hex::encode(&monte_venues::evm::abi::encode_call("unstakedFee()", &[])[..4]);
    let slot0_sel = hex::encode(&monte_venues::evm::abi::encode_call("slot0()", &[])[..4]);
    let liq_sel = hex::encode(&monte_venues::evm::abi::encode_call("liquidity()", &[])[..4]);
    let chain_fee = Arc::new(AtomicU32::new(500));
    let chain_unstaked = Arc::new(AtomicU32::new(100_000));
    let storage_hits = Arc::new(AtomicUsize::new(0));
    let fee_clone = Arc::clone(&chain_fee);
    let unstaked_clone = Arc::clone(&chain_unstaked);
    let storage_hits_clone = Arc::clone(&storage_hits);

    let (url, server) = spawn_rpc_mock(move |method, params| {
        if method == "eth_getStorageAt" {
            storage_hits_clone.fetch_add(1, Ordering::SeqCst);
            let slot_hex = params[1].as_str().unwrap();
            if slot_hex == monte_venues::evm::hex::hex_data(slot(6)) {
                return serde_json::Value::String(encode_slot0_word(TICK));
            }
            if slot_hex == monte_venues::evm::hex::hex_data(slot(13)) {
                return serde_json::Value::String(encode_u128_word(L as u128));
            }
            return serde_json::Value::String(encode_u128_word(0));
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if data.contains(&fee_sel) {
                return serde_json::Value::String(encode_u128_word(u128::from(fee_clone.load(Ordering::SeqCst))));
            }
            if data.contains(&unstaked_sel) {
                return serde_json::Value::String(encode_u128_word(u128::from(unstaked_clone.load(Ordering::SeqCst))));
            }
            if data.contains(&slot0_sel) {
                return serde_json::Value::String(encode_slot0_view(TICK));
            }
            if data.contains(&liq_sel) {
                return serde_json::Value::String(encode_u128_word(L as u128));
            }
        }
        serde_json::Value::Null
    });

    let rpc = EvmRpcClient::new(url, None, 1).unwrap();
    let venue = PoolVenue::<Slipstream>::new(99901, vec![whype_kntq()], vec!["{}".to_owned()], rpc);
    let mut pool = PoolState::empty();
    pool.sqrt_price_x96 = sqrt_price_x96_at_tick(TICK);
    pool.tick = TICK;
    pool.modify(TICK - 1_000, TICK + 1_000, L).unwrap();
    pool.liquidity = L as u128;
    pool.dynamic_fee_pips = Some(2168);
    pool.unstaked_fee_pips = Some(0);
    let mut state = PoolStates::new(vec![PoolBook::new(whype_kntq().clmm(), pool).unwrap()]);

    // Historical block (>10m old) runs lightweight fee refresh with zero storage reads.
    let old = BlockRef {
        number: 22_000_000,
        hash: format!("0x{:064x}", 22_000_000),
        timestamp_ns: 1_700_000_000_000_000_000,
    };
    let outcome = venue.verify(&mut state, &old).await.unwrap();
    assert_eq!(storage_hits.load(Ordering::SeqCst), 0);
    assert!(outcome.state_changed);
    assert_eq!(outcome.updates.len(), 1);
    assert_eq!(state.books()[0].pool().dynamic_fee_pips, Some(500));
    assert_eq!(state.books()[0].pool().unstaked_fee_pips, Some(100_000));

    // Recent block repairs liquidity drift + updates fee via verify and marks state_changed.
    chain_fee.store(750, Ordering::SeqCst);
    let now_ns = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    let recent = BlockRef {
        number: 22_000_100,
        hash: format!("0x{:064x}", 22_000_100),
        timestamp_ns: now_ns,
    };
    let outcome = venue.verify(&mut state, &recent).await.unwrap();
    assert!(storage_hits.load(Ordering::SeqCst) > 0);
    assert!(outcome.state_changed);
    assert_eq!(outcome.updates.len(), 1);
    assert_eq!(state.books()[0].pool().dynamic_fee_pips, Some(750));
    assert_eq!(state.books()[0].pool().liquidity, L as u128);

    // Perturb local liquidity and an in-window tick with fee unchanged (750): recent verify must
    // detect drift, trigger full storage read + reconcile_pool, repair state, and mark state_changed.
    let drift_ctx = crate::clmm::EventContext {
        timestamp_ns: (now_ns + 500_000_000) as u64,
        block_number: 22_000_101,
        transaction_index: 0,
        log_index: 0,
        transaction_hash: format!("0x{:064x}", 1),
    };
    state.books_mut()[0]
        .apply(
            &crate::clmm::PoolChange::Liquidity {
                lower: TICK - 200,
                upper: TICK + 200,
                delta: L / 10,
            },
            &drift_ctx,
        )
        .unwrap();
    assert_eq!(state.books()[0].pool().liquidity, L as u128 + (L / 10) as u128);
    let hits_before_drift = storage_hits.load(Ordering::SeqCst);
    let drift_block = BlockRef {
        number: 22_000_101,
        hash: format!("0x{:064x}", 22_000_101),
        timestamp_ns: now_ns + 1_000_000_000,
    };
    let outcome = venue.verify(&mut state, &drift_block).await.unwrap();
    assert!(storage_hits.load(Ordering::SeqCst) > hits_before_drift);
    assert!(outcome.state_changed);
    assert!(outcome.updates.is_empty());
    assert_eq!(state.books()[0].pool().dynamic_fee_pips, Some(750));
    assert_eq!(state.books()[0].pool().liquidity, L as u128);
    assert!(!state.books()[0].pool().net.contains_key(&(TICK - 200)));
    server.abort();
}

#[test]
fn archived_frontiers_skips_empty_newest_snapshot_and_multi_window_replay_updates_fee() {
    use crate::onchain::files::{WindowFile, publish};
    use crate::replay::continuation::ReplayContinuation;
    use std::collections::BTreeMap;

    let dir = std::env::temp_dir().join(format!(
        "slipstream_tests_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let pool = whype_kntq();
    let market_def = serde_json::json!({
        "schema_version": 1,
        "instrument": pool.instrument,
        "chain_id": 99901,
        "factory": monte_venues::slipstream::ELYSIUM_FACTORY,
        "pool_address": pool.pool_address,
        "kind": "spot",
        "base": "KNTQ",
        "base_token": monte_venues::clmm::ELYSIUM_WRAPPED_NATIVE,
        "quote": "HYPE",
        "quote_token": "0xe45a355d9e9cad2ad85f2d03e3ee3102a036acf0",
        "base_decimals": 18,
        "quote_decimals": 18,
        "fee": 2168,
        "unstaked_fee": 0,
        "tick_spacing": 200,
        "inverted": true
    })
    .to_string();
    let meta = [("market_definition", market_def.clone())];

    let snap_dir = dir.join("slipstream/99901/snapshot").join(&pool.pool_address);
    let inc_dir = dir.join("slipstream/99901/incremental").join(&pool.pool_address);

    // Base UTC window 1_797_073_200s (0..900s) and 1_797_074_100s (900..1800s).
    let w0_start = 1_797_073_200_i64 * 1_000_000_000;
    let w1_start = w0_start + 900_i64 * 1_000_000_000;
    let w2_start = w1_start + 900_i64 * 1_000_000_000;

    let mut state1 = PoolState::empty();
    state1.sqrt_price_x96 = sqrt_price_x96_at_tick(TICK);
    state1.tick = TICK;
    state1.liquidity = L as u128;
    state1.dynamic_fee_pips = Some(2168);
    state1.unstaked_fee_pips = Some(0);
    state1.net = BTreeMap::from([(51_200, L), (65_000, -L)]);

    let row1 = apache_avro::to_value(
        crate::slipstream::store::to_stored_snapshot(&state1, w0_start, 100, "0xaa").unwrap(),
    )
    .unwrap();
    let mut state2 = state1.clone();
    state2.dynamic_fee_pips = Some(500);
    state2.unstaked_fee_pips = Some(100_000);
    let row2 = apache_avro::to_value(
        crate::slipstream::store::to_stored_snapshot(&state2, w1_start, 200, "0xbb").unwrap(),
    )
    .unwrap();

    publish(
        &WindowFile {
            market_dir: snap_dir.clone(),
            start_ns: w0_start,
            end_ns: w1_start,
            schema: Slipstream::snapshot_schema(),
            rows: &[row1],
            metadata: &meta,
        },
        apache_avro::Codec::Null,
        None,
    )
    .unwrap();
    publish(
        &WindowFile {
            market_dir: snap_dir.clone(),
            start_ns: w1_start,
            end_ns: w2_start,
            schema: Slipstream::snapshot_schema(),
            rows: &[row2],
            metadata: &meta,
        },
        apache_avro::Codec::Null,
        None,
    )
    .unwrap();
    // Newer empty snapshot file that archived_frontiers must skip past.
    publish(
        &WindowFile {
            market_dir: snap_dir.clone(),
            start_ns: w2_start,
            end_ns: w2_start + 900_i64 * 1_000_000_000,
            schema: Slipstream::snapshot_schema(),
            rows: &[],
            metadata: &meta,
        },
        apache_avro::Codec::Null,
        None,
    )
    .unwrap();
    let boundary_event = Slipstream::decode(&mint_log(TICK - 200, TICK + 200, L / 10, 1))
        .unwrap()
        .unwrap();
    let boundary_row = apache_avro::to_value(Slipstream::to_row(
        &boundary_event,
        &crate::clmm::EventContext {
            timestamp_ns: (w1_start - 1_000_000_000) as u64,
            block_number: 200,
            transaction_index: 0,
            log_index: 1,
            transaction_hash: format!("0x{:064x}", 200),
        },
    ))
    .unwrap();
    publish(
        &WindowFile {
            market_dir: inc_dir.clone(),
            start_ns: w0_start,
            end_ns: w1_start,
            schema: Slipstream::incremental_schema(),
            rows: &[boundary_row],
            metadata: &meta,
        },
        apache_avro::Codec::Null,
        None,
    )
    .unwrap();
    publish(
        &WindowFile {
            market_dir: inc_dir,
            start_ns: w1_start,
            end_ns: w2_start,
            schema: Slipstream::incremental_schema(),
            rows: &[],
            metadata: &meta,
        },
        apache_avro::Codec::Null,
        None,
    )
    .unwrap();

    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let venue = PoolVenue::<Slipstream>::new(99901, vec![pool.clone()], vec![market_def], rpc);
    let frontiers = venue.archived_frontiers(&dir).unwrap();
    assert_eq!(frontiers, vec![Some(200)]);

    let inst = monte_core::InstrumentId::from(pool.instrument.as_str());
    let mut cont = ReplayContinuation::default();
    let win1 = crate::clmm::replay::load_pool_packets::<Slipstream>(
        &dir,
        &inst,
        w0_start as u64,
        w1_start as u64,
        false,
        Some(&mut cont),
        #[cfg(feature = "profiling")]
        None,
    )
    .unwrap();
    assert_eq!(win1.len(), 2, "seed snapshot + block-200 log_index=1 mint");
    assert!(win1[0].updates()[0].is_recorder_book_snapshot());

    // Even though win1 ended at block 200 == state2.block_number, (200, u64::MAX) > (200, 1)
    // so refresh_on_continue must apply state2's dynamic fee update.
    let win2 = crate::clmm::replay::load_pool_packets::<Slipstream>(
        &dir,
        &inst,
        w1_start as u64,
        w2_start as u64,
        false,
        Some(&mut cont),
        #[cfg(feature = "profiling")]
        None,
    )
    .unwrap();
    assert_eq!(win2.len(), 1, "continuation must emit boundary fee diff");
    assert!(
        matches!(
            &win2[0].updates()[0].payload,
            monte_engine::MarketDataUpdatePayload::Level(
                monte_engine::LevelUpdate::MultiLevelBookUpdate(_)
            )
        ),
        "{:?}",
        win2[0]
    );

    // Unaligned chunked replay: chunk 2 starts at w1_start + 15s (> snap_ts = w1_start).
    // refresh_on_continue must clamp timestamp >= chunk_start_ns so the stream does not drop it.
    let offset_ns = 15_i64 * 1_000_000_000;
    let replay = crate::replay::HistoricalReplayRun::new(
        crate::replay::HistoricalMarketDataReader::new(Some(dir.clone())).unwrap(),
        vec![inst],
        (w0_start + offset_ns) as u64,
        w2_start as u64,
    )
    .unwrap();
    let chunked: Vec<_> = replay
        .load_continuous_packet_stream(900_u64 * 1_000_000_000)
        .unwrap()
        .collect();
    assert_eq!(chunked.len(), 3, "seed + block-200 mint + chunk-2 fee diff");
    assert_eq!(chunked[2].timestamp(), (w1_start + offset_ns) as u64);
    assert!(matches!(
        &chunked[2].updates()[0].payload,
        monte_engine::MarketDataUpdatePayload::Level(
            monte_engine::LevelUpdate::MultiLevelBookUpdate(_)
        )
    ));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn engine_verify_generation_resyncs_speculator_even_when_tip_is_ahead() {
    use crate::onchain::engine::{Engine, EngineSettings};
    use crate::onchain::live::LiveSink;
    use crate::onchain::source::LogSource;
    use crate::onchain::proposed_logs::ProposedBlock;
    use crate::onchain::speculative::Speculator;
    use monte_venues::slipstream::slot;
    use std::sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    };

    let dir = std::env::temp_dir().join(format!(
        "slipstream_spec_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let window_start_s = now_s.div_euclid(60) * 60 - 60;
    let boundary_s = window_start_s + 60;

    let fee_sel = hex::encode(&monte_venues::evm::abi::encode_call("fee()", &[])[..4]);
    let unstaked_sel = hex::encode(&monte_venues::evm::abi::encode_call("unstakedFee()", &[])[..4]);
    let slot0_sel = hex::encode(&monte_venues::evm::abi::encode_call("slot0()", &[])[..4]);
    let liq_sel = hex::encode(&monte_venues::evm::abi::encode_call("liquidity()", &[])[..4]);
    let fee_pips = Arc::new(AtomicU32::new(200));
    let fee_clone = Arc::clone(&fee_pips);

    let head_ts_s = window_start_s - 2;
    let (url, server) = spawn_rpc_mock(move |method, params| {
        if method == "eth_getBlockByNumber" {
            let tag = params[0].as_str().unwrap_or_default();
            let num = match tag {
                "finalized" | "latest" => 99u64,
                hex => u64::from_str_radix(hex.trim_start_matches("0x"), 16).unwrap_or(99),
            };
            let ts = if num <= 99 { head_ts_s } else { boundary_s };
            return serde_json::json!({
                "number": format!("0x{num:x}"),
                "hash": format!("0x{:064x}", num),
                "timestamp": format!("0x{ts:x}"),
            });
        }
        if method == "eth_getStorageAt" {
            let slot_hex = params[1].as_str().unwrap();
            if slot_hex == monte_venues::evm::hex::hex_data(slot(6)) {
                return serde_json::Value::String(encode_slot0_word(TICK));
            }
            if slot_hex == monte_venues::evm::hex::hex_data(slot(13)) {
                return serde_json::Value::String(encode_u128_word(L as u128));
            }
            return serde_json::Value::String(encode_u128_word(0));
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if data.contains(&fee_sel) {
                return serde_json::Value::String(encode_u128_word(u128::from(fee_clone.load(Ordering::SeqCst))));
            }
            if data.contains(&unstaked_sel) {
                return serde_json::Value::String(encode_u128_word(0));
            }
            if data.contains(&slot0_sel) {
                return serde_json::Value::String(encode_slot0_view(TICK));
            }
            if data.contains(&liq_sel) {
                return serde_json::Value::String(encode_u128_word(L as u128));
            }
        }
        serde_json::Value::Null
    });

    struct BoundarySource {
        window_start_s: i64,
        boundary_s: i64,
    }
    impl LogSource for BoundarySource {
        async fn logs(&self, _: &[serde_json::Value], _: u64, _: u64) -> anyhow::Result<Vec<RpcLog>> {
            Ok(Vec::new())
        }
        async fn block(&self, number: u64) -> anyhow::Result<BlockRef> {
            let ts_s = match number {
                99 => self.window_start_s - 2,
                100 => self.window_start_s + 5,
                101 => self.boundary_s - 1,
                102 => self.boundary_s,
                _ => self.boundary_s + 2,
            };
            Ok(BlockRef {
                number,
                hash: format!("0x{:064x}", number),
                timestamp_ns: ts_s * 1_000_000_000,
            })
        }
    }

    #[derive(Default)]
    struct CaptureSink {
        events: Vec<String>,
        sessions: usize,
    }
    impl LiveSink for CaptureSink {
        fn publish(
            &mut self,
            _: &str,
            _: &str,
            _: &crate::onchain::MarketKey,
            _: i64,
            _: i64,
            updates: Vec<MarketDataUpdate>,
        ) {
            for u in updates {
                let tag = if u.is_recorder_book_snapshot() {
                    "snapshot"
                } else {
                    "update"
                };
                self.events.push(tag.to_owned());
            }
        }
        fn new_session(&mut self) {
            self.sessions += 1;
            self.events.push("new_session".to_owned());
        }
    }

    let rpc = EvmRpcClient::new(url, None, 1).unwrap();
    let venue = PoolVenue::<Slipstream>::new(99901, vec![whype_kntq()], vec!["{}".to_owned()], rpc);
    let source = BoundarySource {
        window_start_s,
        boundary_s,
    };
    let settings = EngineSettings {
        root: &dir,
        segment_ns: 60_000_000_000,
        snapshot_ns: 60_000_000_000,
        batch: 10,
        codec: apache_avro::Codec::Null,
        spool: None,
        follow: true,
        write_in_background: false,
    };
    let mut engine = Engine::open(venue, &source, &settings, 100).await.unwrap();
    let mut sink = CaptureSink::default();
    engine.start_live(&mut sink);
    assert_eq!(engine.verify_generation(), 0);

    let mut speculator = Speculator::new(CaptureSink::default(), 60_000_000_000);
    speculator.start(&engine);

    // Apply proposed blocks 100..=103 before recording finalized blocks through 102, so tip (103)
    // stays strictly ahead of finalized (102) when on_finalized detects verify_generation drift.
    let proposed_chain = [
        (100_u64, 99_u64, window_start_s + 5),
        (101_u64, 100_u64, boundary_s - 1),
        (102_u64, 101_u64, boundary_s),
        (103_u64, 102_u64, boundary_s + 2),
    ];
    for (number, parent, ts_s) in proposed_chain {
        let block = ProposedBlock {
            number,
            hash: format!("0x{:064x}", number),
            parent_hash: format!("0x{:064x}", parent),
            timestamp_ns: ts_s * 1_000_000_000,
            logs_bloom: None,
        };
        speculator.on_proposed(block.clone());
        assert_eq!(speculator.next_fetch(), Some(block.clone()));
        speculator.apply_proposed(&mut engine, speculator.generation(), block, Vec::new());
    }

    // Finalized engine records across window boundary after dynamic fee changed on chain.
    fee_pips.store(600, Ordering::SeqCst);
    let before_events = sink.events.len();
    engine.record_to(&source, &settings, &mut sink, 102).await.unwrap();
    assert_eq!(engine.verify_generation(), 1);
    let boundary_events = &sink.events[before_events..];
    assert_eq!(boundary_events, &["update", "snapshot"]);

    // Tip (103) is strictly ahead of finalized (102), yet verify_generation mismatch resyncs speculator.
    speculator.on_finalized(&engine, &source, Vec::new()).await.unwrap();
    assert_eq!(speculator.sink().sessions, 1);
    assert_eq!(speculator.base(), 102);

    let _ = std::fs::remove_dir_all(&dir);
    server.abort();
}

#[tokio::test]
async fn read_pool_rejects_storage_layout_mismatch_against_views() {
    use monte_venues::slipstream::slot;

    let fee_sel = hex::encode(&monte_venues::evm::abi::encode_call("fee()", &[])[..4]);
    let unstaked_sel = hex::encode(&monte_venues::evm::abi::encode_call("unstakedFee()", &[])[..4]);
    let slot0_sel = hex::encode(&monte_venues::evm::abi::encode_call("slot0()", &[])[..4]);
    let liq_sel = hex::encode(&monte_venues::evm::abi::encode_call("liquidity()", &[])[..4]);

    let (url, server) = spawn_rpc_mock(move |method, params| {
        if method == "eth_getStorageAt" {
            let slot_hex = params[1].as_str().unwrap();
            if slot_hex == monte_venues::evm::hex::hex_data(slot(6)) {
                return serde_json::Value::String(encode_slot0_word(TICK));
            }
            // Simulate a shifted liquidity slot: slot 13 returns 0 while liquidity() returns L.
            return serde_json::Value::String(encode_u128_word(0));
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if data.contains(&fee_sel) {
                return serde_json::Value::String(encode_u128_word(500));
            }
            if data.contains(&unstaked_sel) {
                return serde_json::Value::String(encode_u128_word(100_000));
            }
            if data.contains(&slot0_sel) {
                return serde_json::Value::String(encode_slot0_view(TICK));
            }
            if data.contains(&liq_sel) {
                return serde_json::Value::String(encode_u128_word(L as u128));
            }
        }
        serde_json::Value::Null
    });

    let rpc = EvmRpcClient::new(url, None, 1).unwrap();
    let block = serde_json::json!("0x10");
    let err = crate::slipstream::chain::read_pool(&rpc, &whype_kntq(), &block, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("storage layout mismatch"),
        "{err:#}"
    );
    server.abort();
}

/// Every swap of a recorded WHYPE/USDC window, sent as an IOC of ours just
/// before it, costs what the real swapper paid before the fee, and the fee of
/// the swap before.
#[test]
fn simulated_iocs_cost_what_recorded_swaps_paid() {
    use monte_engine::{LevelUpdate, MarketDataUpdatePayload};
    use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
    use monte_execution::{ExecutionVenue, Gateway, OrderEvent, SubmitOrderRequest};
    use monte_simulator::{OrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig};

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
    let instrument = InstrumentId::from("SLIPSTREAM.99901.HYPEUSDC_100");
    let (start, end) = (1_797_074_100_000_000_000, 1_797_075_000_000_000_000);
    let packets = crate::clmm::replay::load_pool_packets::<Slipstream>(
        &root, &instrument, start, end, false, None,
        #[cfg(feature = "profiling")]
        None,
    )
    .unwrap();
    let fees = monte_venues::fees::default_fee_bps(instrument.as_str()).unwrap();
    let shown_fee = |update: &MarketDataUpdate| match &update.payload {
        MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(levels)) => {
            levels.updates.iter().find_map(|level| level.curve?.swap_fee_pips)
        }
        _ => update.as_book_snapshot()?.curves.as_ref()?.bids[0].curve.swap_fee_pips,
    };
    let (mut swaps, mut before) = (0, None);
    let updates: Vec<_> = packets.iter().flat_map(|packet| packet.updates()).collect();
    for (index, update) in updates.iter().enumerate() {
        before = shown_fee(update).or(before);
        let Some(trade) = update.as_trade_update() else {
            continue;
        };
        // A swap's own fee is on the levels that follow its trade.
        let known = before;
        let paid = updates.get(index + 1).and_then(|update| shown_fee(update)).or(known);
        let mut simulator = OrderBookExchangeSimulator::new(
            instrument.clone(),
            OrderBookExchangeSimulatorConfig::new(0, 0).with_fees(fees),
        );
        for update in &updates[..index] {
            simulator.on_market_data_update(update);
        }
        let _ = simulator.submit(SubmitOrderRequest {
            timestamp: trade.timestamp,
            internal_order_id: InternalOrderId::from("ioc"),
            actor_id: ActorId::from("Aggressor:a"),
            instrument: instrument.clone(),
            side: trade.side,
            order_type: OrderType::Ioc,
            time_in_force: TimeInForce::Ioc,
            price: trade.price * if trade.side == Side::Buy { 1.05 } else { 0.95 },
            quantity: trade.size,
            post_only: false,
            reference_price: None,
        });
        simulator.advance_to(trade.timestamp);
        let (mut quantity, mut notional, mut fee) = (0.0, 0.0, 0.0);
        for event in simulator.poll_order_events() {
            if let OrderEvent::Filled { price, quantity: filled, fee_quote, .. } = event {
                quantity += filled;
                notional += price * filled;
                fee += fee_quote;
            }
        }
        assert!((quantity / trade.size - 1.0).abs() < 1e-9, "{trade:?}: {quantity}");
        // The price before the fee: the curve's average over the swap.
        let sign = if trade.side == Side::Buy { 1.0 } else { -1.0 };
        let worse_bps = sign * (notional / quantity / trade.price - 1.0) * 1e4;
        assert!(worse_bps.abs() < 0.02, "{trade:?}: {worse_bps} bps");
        // The fee: the last one known, a step or two from the one paid.
        let rate = |pips: Option<u32>| f64::from(pips.unwrap()) / 1e6;
        let charged = match trade.side {
            Side::Buy => fee / (notional + fee),
            Side::Sell => fee / notional,
        };
        assert!((charged - rate(known)).abs() < 1e-12, "{charged} {known:?}");
        if swaps > 0 {
            assert!((charged - rate(paid)).abs() <= 24e-6, "{charged} {paid:?}");
        }
        swaps += 1;
    }
    assert_eq!(swaps, 40);
}

/// Simulations and signal samples replay an archive in one-minute windows. The
/// fee a swap paid outlasts them: recordings made before books followed that
/// fee repeat, in every minute's snapshot, the one read at the quarter hour.
#[test]
fn replay_in_minute_windows_keeps_the_last_swaps_fee() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
    let replay = |window_ns: u64| {
        crate::replay::HistoricalReplayRun::new(
            crate::replay::HistoricalMarketDataReader::new(Some(root.clone())).unwrap(),
            vec![monte_core::InstrumentId::from("SLIPSTREAM.99901.HYPEUSDC_100")],
            1_797_074_110_000_000_000,
            1_797_075_000_000_000_000,
        )
        .unwrap()
        .load_continuous_packet_stream(window_ns)
        .unwrap()
        .flat_map(|packet| packet.updates().iter().map(|update| format!("{update:?}")).collect::<Vec<_>>())
        .collect::<Vec<_>>()
    };
    let whole = replay(900_000_000_000);
    let minutes = replay(crate::replay::CONTINUOUS_REPLAY_WINDOW_NS);
    assert!(whole.len() > 40, "{}", whole.len());
    assert_eq!(whole.len(), minutes.len());
    for (whole, minutes) in whole.iter().zip(&minutes) {
        assert_eq!(whole, minutes);
    }
}

/// Three 15-minute windows of a quiet pool. Its `fee()` read 100 pips as the
/// first two opened and 300 as the third did, and three swaps paid their own.
/// Older recordings repeat a window's reading in every minute's snapshot, newer
/// ones store the last swap's fee. Replay must show the same fee from both,
/// whether or not its one-minute windows line up with the snapshots.
#[test]
fn replay_shows_the_newest_of_a_swaps_fee_and_a_fee_reading() {
    use crate::onchain::files::{WindowFile, publish};
    use monte_engine::{LevelUpdate, MarketDataUpdatePayload};
    const SECOND: i64 = 1_000_000_000;
    let start = 1_797_073_200 * SECOND;
    let block = |second: i64| (1_000 + second) as u64;
    let swaps = [(65, 900), (900 + 125, 700), (1_800 + 5, 610)];
    let readings = [100, 100, 300];
    // The fee known at a second: the last swap's, or a newer reading.
    let known = |second: i64| {
        let opened = second / 900 * 900;
        let swap = swaps.iter().rfind(|(at, _)| (opened..=second).contains(at));
        swap.map_or(readings[(opened / 900) as usize], |(_, fee)| *fee)
    };
    let pool = whype_kntq();
    let meta = [(
        "market_definition",
        serde_json::json!({
            "schema_version": 1, "instrument": pool.instrument, "chain_id": 99901,
            "factory": monte_venues::slipstream::ELYSIUM_FACTORY, "pool_address": pool.pool_address,
            "kind": "spot", "base": "KNTQ", "base_token": monte_venues::clmm::ELYSIUM_WRAPPED_NATIVE,
            "quote": "HYPE", "quote_token": "0xe45a355d9e9cad2ad85f2d03e3ee3102a036acf0",
            "base_decimals": 18, "quote_decimals": 18, "fee": 2168, "unstaked_fee": 0,
            "tick_spacing": 200, "inverted": true
        })
        .to_string(),
    )];
    let mid = |tick: i32| {
        let lower = sqrt_price_x96_at_tick(tick);
        &lower + (sqrt_price_x96_at_tick(tick + 1) - &lower) / 2u32
    };
    let mut state = PoolState::empty();
    state.sqrt_price_x96 = mid(TICK);
    state.tick = TICK;
    state.unstaked_fee_pips = Some(0);
    state.modify(51_200, 65_000, L).unwrap();

    for old_recording in [true, false] {
        let dir = std::env::temp_dir().join(format!(
            "slipstream_fee_readings_{}_{old_recording}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let root = dir.join("slipstream/99901");
        let file = |kind: &str, window: i64, rows: &[apache_avro::types::Value], schema| {
            publish(
                &WindowFile {
                    market_dir: root.join(kind).join(&pool.pool_address),
                    start_ns: start + window * 900 * SECOND,
                    end_ns: start + (window + 1) * 900 * SECOND,
                    schema,
                    rows,
                    metadata: &meta,
                },
                apache_avro::Codec::Null,
                None,
            )
            .unwrap();
        };
        for window in 0..3 {
            let snapshots: Vec<_> = (0..15)
                .map(|minute| {
                    let second = window * 900 + minute * 60;
                    let fee = if old_recording { readings[window as usize] } else { known(second) };
                    state.dynamic_fee_pips = Some(fee);
                    let at = start + second * SECOND;
                    apache_avro::to_value(
                        crate::slipstream::store::to_stored_snapshot(&state, at, block(second - 1), "0xaa")
                            .unwrap(),
                    )
                    .unwrap()
                })
                .collect();
            file("snapshot", window, &snapshots, Slipstream::snapshot_schema());
            let (second, fee) = swaps[window as usize];
            let tick = TICK + window as i32;
            let net = (num_bigint::BigUint::from(L as u128) * (mid(tick + 1) - mid(tick))) >> 96_u32;
            let input = i128::try_from(net * 1_000_000_u32 / (1_000_000 - fee)).unwrap() + 1;
            let event = Slipstream::decode(&swap_log(tick + 1, -1_000_000_000, input, 1)).unwrap().unwrap();
            let ctx = crate::clmm::EventContext {
                timestamp_ns: (start + second * SECOND) as u64,
                block_number: block(second),
                transaction_index: 0,
                log_index: 1,
                transaction_hash: format!("0x{:064x}", 1),
            };
            let row = apache_avro::to_value(Slipstream::to_row(&event, &ctx)).unwrap();
            file("incremental", window, &[row], Slipstream::incremental_schema());
        }
        for offset in [0, 10] {
            let replay = crate::replay::HistoricalReplayRun::new(
                crate::replay::HistoricalMarketDataReader::new(Some(dir.clone())).unwrap(),
                vec![monte_core::InstrumentId::from(pool.instrument.as_str())],
                (start + offset * SECOND) as u64,
                (start + 2_700 * SECOND) as u64,
            )
            .unwrap();
            let mut shown = Vec::new();
            for packet in replay
                .load_continuous_packet_stream(crate::replay::CONTINUOUS_REPLAY_WINDOW_NS)
                .unwrap()
            {
                for update in packet.updates() {
                    let fee = match &update.payload {
                        MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(levels)) => {
                            levels.updates.iter().find_map(|level| level.curve?.swap_fee_pips)
                        }
                        _ => update
                            .as_book_snapshot()
                            .and_then(|book| book.curves.as_ref()?.bids[0].curve.swap_fee_pips),
                    };
                    shown.extend(fee.map(|fee| (packet.timestamp() as i64, fee)));
                }
            }
            // From when an unaligned window has caught up with the snapshots.
            for second in (30..2_700).step_by(60) {
                let at = start + second * SECOND;
                let fee = shown.iter().rfind(|(time, _)| *time <= at).unwrap().1;
                assert_eq!(fee, known(second), "old {old_recording}, offset {offset}, second {second}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
