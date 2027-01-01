//! The Crystal recorder's markets, resolved against a fake chain from the
//! market addresses a host lists, and replayed from the definitions their
//! segments carry. Recording itself is the shared engine's, which writes a
//! venue's definitions into every segment (the KURU2 recorder
//! tests run it end to end); Crystal's seed walk reads the router's
//! book, which a fake chain would have to reimplement.
use super::*;
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::OnchainVenue;
use crate::onchain::files::{WindowFile, publish};
use crate::onchain::resolve::ResolveAt;
use crate::onchain::test_chain::{FakeChain, address, token, words};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::replay::recorded_markets::MARKET_DEFINITION_KEY;
use crate::test_env::{with_env, write_recorded_instruments};
use apache_avro::Codec;
use monte_core::InstrumentId;
use monte_venues::crystal::DEFAULT_ROUTER;
use monte_venues::evm::abi::address_word;
use monte_venues::evm::hex::parse_address;
use serde_json::{Value as JsonValue, json};

const MON_USDC: &str = "0x39fae95717cfd4bda22317f1c124660a166b6bec";
/// A market no sidecar names.
const FOO_USDC: &str = "0x1111111111111111111111111111111111111111";
const FOO_USDC_AGAIN: &str = "0x3333333333333333333333333333333333333333";
const FOO: &str = "0x2222222222222222222222222222222222222222";
const USDC: &str = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
const WMON: &str = "0x3bd359c1119da7da1d913d1c4d2b7c461115433a";

fn get_market(base: &str) -> String {
    let mut data = address(USDC);
    data.push_str(address(base).trim_start_matches("0x"));
    data.push_str(
        words(&[
            1,
            0,
            0,
            1_000_000_000_000_000_000_000,
            1,
            1 << 60,
            5_000_000,
        ])
        .trim_start_matches("0x"),
    );
    data.push_str(&"0".repeat(64 * 5));
    data
}

fn fake_chain() -> String {
    let mut chain = FakeChain::new(1, 0, 10);
    for (market, base) in [(MON_USDC, WMON), (FOO_USDC, FOO), (FOO_USDC_AGAIN, FOO)] {
        chain.view(
            DEFAULT_ROUTER,
            "getMarket(address)",
            &[address_word(&parse_address(market).unwrap())],
            get_market(base),
        );
    }
    chain.view(DEFAULT_ROUTER, "weth()", &[], address(WMON));
    token(&mut chain, USDC, "USDC", 6);
    token(&mut chain, WMON, "WMON", 18);
    token(&mut chain, FOO, "FOO", 18);
    chain.serve()
}

fn resolve(name: &str, entries: &[JsonValue]) -> anyhow::Result<(CrystalConfig, Vec<String>)> {
    let root = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
    let instruments = write_recorded_instruments(&root, entries);
    let rpc = EvmRpcClient::new(fake_chain(), None, 5).unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut result = None;
    with_env(
        &[
            (RECORDED_INSTRUMENTS_ENV, Some(&instruments)),
            ("CRYSTAL_ROUTER_ADDRESS", None),
            ("CRYSTAL_DISTANCE", None),
            ("CRYSTAL_MAX_LEVELS", Some("50")),
        ],
        || {
            result = Some(runtime.block_on(archive::resolve_markets(&rpc, ResolveAt::Latest)));
        },
    );
    let _ = std::fs::remove_dir_all(&root);
    result.unwrap()
}

fn entry(market_address: &str) -> JsonValue {
    json!({ "market_address": market_address })
}

#[test]
fn the_host_lists_addresses_and_the_router_names_them() {
    let (config, definitions) = resolve(
        "crystal_resolve",
        &[
            entry(&MON_USDC.to_ascii_uppercase().replace("0X", "0x")),
            entry(FOO_USDC),
        ],
    )
    .unwrap();
    let symbols: Vec<&str> = config.markets.iter().map(|m| m.symbol.as_str()).collect();
    assert_eq!(symbols, ["MONUSDC", "FOOUSDC"]);
    assert_eq!(config.markets[0].address, MON_USDC);
    assert_eq!(config.markets[0].scale_factor, "1000000000000000000000");
    assert_eq!(config.markets[0].distance, 100);
    assert_eq!(config.markets[0].max_levels, 50);
    assert_eq!(config.router_address, DEFAULT_ROUTER);
    let definition: JsonValue = serde_json::from_str(&definitions[0]).unwrap();
    assert_eq!(definition["instrument"], "CRYSTAL.MONUSDC");
    assert_eq!(definition["base_token"], WMON);

    // The venue hands each definition to the engine, which writes it into
    // every segment of that market.
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let venue = venue::CrystalVenue::new(config, rpc).with_definitions(definitions.clone());
    let keys: Vec<Option<&String>> = venue
        .markets()
        .iter()
        .map(|market| market.definition.as_ref())
        .collect();
    assert_eq!(keys, [Some(&definitions[0]), Some(&definitions[1])]);
}

#[test]
fn unlisted_repeated_and_same_named_markets_are_refused() {
    let nowhere = format!("0x{}", "44".repeat(20));
    for (name, entries, expected) in [
        (
            "crystal_unlisted",
            vec![entry(MON_USDC), entry(&nowhere)],
            "lists no market",
        ),
        (
            "crystal_twice",
            vec![entry(MON_USDC), entry(MON_USDC)],
            "listed twice",
        ),
        (
            "crystal_one_name",
            vec![entry(FOO_USDC), entry(FOO_USDC_AGAIN)],
            "would both be CRYSTAL.FOOUSDC",
        ),
        ("crystal_ids", vec![json!("CRYSTAL.MONUSDC")], "invalid"),
    ] {
        let error = resolve(name, &entries).unwrap_err();
        assert!(format!("{error:#}").contains(expected), "{name}: {error:#}");
    }
}

/// A market no sidecar names replays by the instrument ID its
/// segments' definition gives it.
#[test]
fn a_newly_listed_market_replays_from_its_segments() {
    let (_, definitions) = resolve("crystal_definitions", &[entry(FOO_USDC)]).unwrap();
    let root = std::env::temp_dir().join(format!("crystal_replay_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let start_ns = 1_786_633_200_000_000_000;
    let metadata = [
        ("exchange", "CRYSTAL".to_owned()),
        (MARKET_DEFINITION_KEY, definitions[0].clone()),
    ];
    for (dataset, schema) in [
        ("incremental", &*store::INCREMENTAL),
        ("snapshot", &*store::SNAPSHOT),
    ] {
        publish(
            &WindowFile {
                market_dir: root.join("crystal").join(dataset).join(FOO_USDC),
                start_ns,
                end_ns: start_ns + 900_000_000_000,
                schema,
                rows: &[],
                metadata: &metadata,
            },
            Codec::Null,
            None,
        )
        .unwrap();
    }
    let reader = crate::replay::HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    reader
        .load_packets(
            &InstrumentId::from("CRYSTAL.FOOUSDC"),
            start_ns as u64,
            start_ns as u64 + 60_000_000_000,
        )
        .expect("a recorded market replays from its segments alone");
    let error = reader
        .load_packets(
            &InstrumentId::from("CRYSTAL.BARUSDC"),
            start_ns as u64,
            start_ns as u64 + 60_000_000_000,
        )
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("no Crystal market recorded under"),
        "{error:#}"
    );
    let _ = std::fs::remove_dir_all(&root);
}
