use super::*;
use crate::evm::abi::{Word, address_word, int_word, uint_word};
use crate::evm::chains::MONAD_CHAIN_ID;
use crate::evm::hex::{hex_data, parse_address};
use crate::evm::market_definition::testing::RecordedViews;
use crate::evm::market_definition::{DistinctNames, ensure_distinct_names};
use crate::pendle::{MONAD_MARKET_FACTORY, MONAD_ROUTER};

const SUSDE_MARKET: &str = "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b";
const SUSDE_SY: &str = "0xd1279361528c3c4588506e1746f81175dfa5f64e";
const SUSDE_PT: &str = "0x39148079bca3abf3f3b40f6f1c1b1ae1f2927d13";
const SUSDE_YT: &str = "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd";
const SUSDE_YIELD: &str = "0x211cc4dd073734da055fbf44a2b4667d5e5fe5d2";
const SUSDE_USDE: &str = "0x5d3a1ff2b6bab83b63cd9ad0787074081a52ef34";
const SUSDE_EXPIRY: u64 = 1_801_094_400; // 2027-01-28T00:00:00Z
const SUSDE_SCALAR_ROOT: i128 = 75_742_575_689_254_618_507;

fn abi_string(s: &str) -> String {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&uint_word(32));
    bytes.extend_from_slice(&uint_word(s.len() as u128));
    let mut padded = s.as_bytes().to_vec();
    while !padded.len().is_multiple_of(32) {
        padded.push(0);
    }
    bytes.extend_from_slice(&padded);
    hex_data(bytes)
}

fn words_hex(words: &[Word]) -> String {
    let mut bytes = Vec::with_capacity(words.len() * 32);
    for w in words {
        bytes.extend_from_slice(w);
    }
    hex_data(bytes)
}

fn addr(s: &str) -> [u8; 20] {
    parse_address(s).unwrap()
}

fn monad_susde_views() -> RecordedViews {
    let market = addr(SUSDE_MARKET);
    let factory = addr(MONAD_MARKET_FACTORY);
    let router = addr(MONAD_ROUTER);
    let sy = addr(SUSDE_SY);
    let pt = addr(SUSDE_PT);
    let yt = addr(SUSDE_YT);
    let yield_tok = addr(SUSDE_YIELD);
    let usde = addr(SUSDE_USDE);

    let read_state = words_hex(&[
        int_word(6_439_981_011_968_969_223_184_988), // totalPt
        int_word(5_350_338_913_335_879_107_022_296), // totalSy
        int_word(5_867_731_671_742_178_651_248_252), // totalLp
        address_word(&[0x11; 20]),                   // treasury
        int_word(SUSDE_SCALAR_ROOT),                 // scalarRoot
        uint_word(u128::from(SUSDE_EXPIRY)),         // expiry
        uint_word(1_440_392_983_174_847),            // lnFeeRateRoot
        uint_word(80),                               // reserveFeePercent
        uint_word(48_007_314_779_127_117),           // lastLnImpliedRate
    ]);
    let read_tokens = words_hex(&[address_word(&sy), address_word(&pt), address_word(&yt)]);
    let asset_info = words_hex(&[uint_word(0), address_word(&usde), uint_word(18)]);

    let factory_hex = words_hex(&[address_word(&factory)]);
    let valid_true = words_hex(&[uint_word(1)]);
    let expiry_hex = words_hex(&[uint_word(u128::from(SUSDE_EXPIRY))]);
    let version_7 = words_hex(&[uint_word(7)]);
    let dec_18 = words_hex(&[uint_word(18)]);
    let sy_sym = abi_string("SY-sUSDE");
    let pt_sym = abi_string("PT-sUSDE-28JAN2027");
    let usde_sym = abi_string("USDe");
    let yield_hex = words_hex(&[address_word(&yield_tok)]);

    RecordedViews::new(&[
        (
            MONAD_MARKET_FACTORY,
            "isValidMarket(address)",
            &[address_word(&market)],
            &valid_true,
        ),
        (SUSDE_MARKET, "factory()", &[], &factory_hex),
        (SUSDE_MARKET, "readTokens()", &[], &read_tokens),
        (SUSDE_MARKET, "expiry()", &[], &expiry_hex),
        (
            SUSDE_MARKET,
            "readState(address)",
            &[address_word(&router)],
            &read_state,
        ),
        (SUSDE_MARKET, "VERSION()", &[], &version_7),
        (SUSDE_SY, "symbol()", &[], &sy_sym),
        (SUSDE_SY, "decimals()", &[], &dec_18),
        (SUSDE_SY, "yieldToken()", &[], &yield_hex),
        (SUSDE_SY, "assetInfo()", &[], &asset_info),
        (SUSDE_PT, "symbol()", &[], &pt_sym),
        (SUSDE_PT, "decimals()", &[], &dec_18),
        (SUSDE_YT, "decimals()", &[], &dec_18),
        (SUSDE_USDE, "symbol()", &[], &usde_sym),
    ])
}

#[test]
fn formats_expiry_dates_in_utc() {
    assert_eq!(format_expiry_date(SUSDE_EXPIRY), "28JAN2027");
    assert_eq!(format_expiry_date(0), "01JAN1970");
    assert_eq!(format_expiry_date(1_709_164_800), "29FEB2024"); // leap day
    assert_eq!(format_expiry_date(1_798_675_200), "31DEC2026");
}

#[tokio::test]
async fn resolves_monad_susde_pt_and_yt_from_recorded_views() {
    let views = monad_susde_views();
    let pt = fetch_definition(
        &views,
        MONAD_CHAIN_ID,
        MONAD_MARKET_FACTORY,
        MONAD_ROUTER,
        SUSDE_MARKET,
        PendleTokenKind::Pt,
    )
    .await
    .unwrap();
    let yt = fetch_definition(
        &views,
        MONAD_CHAIN_ID,
        MONAD_MARKET_FACTORY,
        MONAD_ROUTER,
        SUSDE_MARKET,
        PendleTokenKind::Yt,
    )
    .await
    .unwrap();

    assert_eq!(pt.instrument, "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C");
    assert_eq!(yt.instrument, "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C");
    assert_eq!(pt.symbol(), "143.PT_SUSDE_28JAN2027_9BF15C");
    assert_eq!(yt.symbol(), "143.YT_SUSDE_28JAN2027_9BF15C");
    assert_eq!(pt.archive_dir(), format!("{SUSDE_MARKET}_pt"));
    assert_eq!(yt.archive_dir(), format!("{SUSDE_MARKET}_yt"));
    assert_eq!(pt.token_kind, PendleTokenKind::Pt);
    assert_eq!(yt.token_kind, PendleTokenKind::Yt);
    assert_eq!(pt.accounting_asset_symbol, "USDe");
    assert_eq!(pt.pt_decimals, 18);
    assert_eq!(pt.sy_decimals, 18);
    assert_eq!(pt.accounting_asset_decimals, 18);
    assert!(!pt.is_scaled18);
    assert_eq!(pt.market_version, 7);
    assert_eq!(pt.scalar_root, SUSDE_SCALAR_ROOT.to_string());

    // Round-trip JSON and enforce `deny_unknown_fields`.
    let encoded = serde_json::to_string(&pt).unwrap();
    let decoded: MarketDefinition = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, pt);
    let with_extra = encoded.replacen('}', r#","extra":1}"#, 1);
    assert!(serde_json::from_str::<MarketDefinition>(&with_extra).is_err());
}

#[test]
fn detects_scaled18_and_handles_cross_chain_and_native_accounting_assets() {
    let base = ChainMarket {
        factory_address: MONAD_MARKET_FACTORY.to_owned(),
        is_valid_market: true,
        sy_address: SUSDE_SY.to_owned(),
        pt_address: SUSDE_PT.to_owned(),
        yt_address: SUSDE_YT.to_owned(),
        yield_token_address: SUSDE_YIELD.to_owned(),
        accounting_asset_address: SUSDE_USDE.to_owned(),
        accounting_asset_type: 0,
        accounting_asset_decimals: 6,
        accounting_asset_symbol: None, // cross-chain asset with no local contract
        sy_symbol: "SY-aUSDC-scaled18".to_owned(),
        sy_decimals: 18,
        pt_symbol: "PT-aUSDC-28JAN2027".to_owned(),
        pt_decimals: 18,
        yt_decimals: 18,
        expiry: SUSDE_EXPIRY,
        scalar_root: SUSDE_SCALAR_ROOT,
        market_version: 7,
    };
    let scaled = resolve(
        MONAD_CHAIN_ID,
        MONAD_MARKET_FACTORY,
        MONAD_ROUTER,
        SUSDE_MARKET,
        PendleTokenKind::Pt,
        &base,
    )
    .unwrap();
    assert_eq!(scaled.instrument, "PENDLE.143.PT_AUSDC_28JAN2027_9BF15C");
    assert!(scaled.is_scaled18);
    assert_eq!(scaled.accounting_asset_symbol, "AUSDC");

    let native = ChainMarket {
        accounting_asset_address: "0x0000000000000000000000000000000000000000".to_owned(),
        accounting_asset_decimals: 18,
        sy_symbol: "SY-aprMON".to_owned(),
        pt_symbol: "PT-aprMON-28JAN2027".to_owned(),
        ..base
    };
    let resolved_native = resolve(
        MONAD_CHAIN_ID,
        MONAD_MARKET_FACTORY,
        MONAD_ROUTER,
        SUSDE_MARKET,
        PendleTokenKind::Yt,
        &native,
    )
    .unwrap();
    assert_eq!(
        resolved_native.instrument,
        "PENDLE.143.YT_APRMON_28JAN2027_9BF15C"
    );
    assert!(!resolved_native.is_scaled18);
    assert_eq!(resolved_native.accounting_asset_symbol, "MON");
}

#[test]
fn rejects_invalid_factory_unlisted_market_and_bad_decimals() {
    let valid = ChainMarket {
        factory_address: MONAD_MARKET_FACTORY.to_owned(),
        is_valid_market: true,
        sy_address: SUSDE_SY.to_owned(),
        pt_address: SUSDE_PT.to_owned(),
        yt_address: SUSDE_YT.to_owned(),
        yield_token_address: SUSDE_YIELD.to_owned(),
        accounting_asset_address: SUSDE_USDE.to_owned(),
        accounting_asset_type: 0,
        accounting_asset_decimals: 18,
        accounting_asset_symbol: Some("USDe".to_owned()),
        sy_symbol: "SY-sUSDE".to_owned(),
        sy_decimals: 18,
        pt_symbol: "PT-sUSDE-28JAN2027".to_owned(),
        pt_decimals: 18,
        yt_decimals: 18,
        expiry: SUSDE_EXPIRY,
        scalar_root: SUSDE_SCALAR_ROOT,
        market_version: 7,
    };

    let unlisted = ChainMarket {
        is_valid_market: false,
        ..valid.clone()
    };
    assert!(
        resolve(
            MONAD_CHAIN_ID,
            MONAD_MARKET_FACTORY,
            MONAD_ROUTER,
            SUSDE_MARKET,
            PendleTokenKind::Pt,
            &unlisted
        )
        .unwrap_err()
        .contains("not listed")
    );

    let wrong_factory = ChainMarket {
        factory_address: "0x1111111111111111111111111111111111111111".to_owned(),
        ..valid.clone()
    };
    assert!(
        resolve(
            MONAD_CHAIN_ID,
            MONAD_MARKET_FACTORY,
            MONAD_ROUTER,
            SUSDE_MARKET,
            PendleTokenKind::Pt,
            &wrong_factory
        )
        .unwrap_err()
        .contains("not factory")
    );

    let bad_decimals = ChainMarket {
        yt_decimals: 6,
        ..valid.clone()
    };
    assert!(
        resolve(
            MONAD_CHAIN_ID,
            MONAD_MARKET_FACTORY,
            MONAD_ROUTER,
            SUSDE_MARKET,
            PendleTokenKind::Pt,
            &bad_decimals
        )
        .unwrap_err()
        .contains("differ")
    );

    let bad_scalar = ChainMarket {
        scalar_root: 0,
        ..valid.clone()
    };
    assert!(
        resolve(
            MONAD_CHAIN_ID,
            MONAD_MARKET_FACTORY,
            MONAD_ROUTER,
            SUSDE_MARKET,
            PendleTokenKind::Pt,
            &bad_scalar
        )
        .unwrap_err()
        .contains("non-positive scalarRoot")
    );

    // Two pools on the same PT/expiry get distinct names via `_<ADDR6>`.
    let pool_a = resolve(
        MONAD_CHAIN_ID,
        MONAD_MARKET_FACTORY,
        MONAD_ROUTER,
        SUSDE_MARKET,
        PendleTokenKind::Pt,
        &valid,
    )
    .unwrap();
    let pool_b = resolve(
        MONAD_CHAIN_ID,
        MONAD_MARKET_FACTORY,
        MONAD_ROUTER,
        "0xabcdef1824a4158d6f9c4ba8a19819e700f5e88b",
        PendleTokenKind::Pt,
        &valid,
    )
    .unwrap();
    assert_ne!(pool_a.instrument, pool_b.instrument);
    assert!(
        ensure_distinct_names(
            VENUE,
            [
                (pool_a.instrument.as_str(), pool_a.market_address.clone()),
                (pool_b.instrument.as_str(), pool_b.market_address.clone()),
            ]
        )
        .is_ok()
    );
    let mut names = DistinctNames::new("PENDLE markets");
    names
        .insert(&pool_a.instrument, &pool_a.market_address)
        .unwrap();
    assert!(
        names
            .insert(
                &pool_a.instrument,
                "0x9bf15cffffffffffffffffffffffffffffffffff"
            )
            .is_err()
    );
}

#[test]
fn asset_affixes_preserve_unicode_symbols() {
    assert_eq!(
        canonical_asset_part("SY-USD₮1234567", "").unwrap(),
        "USDT1234567"
    );
    assert_eq!(canonical_asset_part("US₮-Scaled18", "").unwrap(), "UST");
}
