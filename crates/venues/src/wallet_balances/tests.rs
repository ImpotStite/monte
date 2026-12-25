use super::{
    BalanceReader, BalanceSource, decimal_amount, evm, hellotrade, hyperliquid, lighter, okx,
};
use crate::bybit::balances::{bybit_linear_balances, bybit_spot_balances};
use crate::evm::{
    abi::{Word, address_word, encode_call, uint_word},
    hex::{hex_data, parse_address},
};
use num_bigint::BigUint;
use serde_json::json;

#[test]
fn token_amounts_keep_precision_and_reject_invalid_decimals() {
    assert_eq!(
        decimal_amount(BigUint::from(1u8), 18).unwrap(),
        "0.000000000000000001"
    );
    assert_eq!(
        decimal_amount(BigUint::from(12345678901234567890u128), 6).unwrap(),
        "12345678901234.56789"
    );
    assert_eq!(decimal_amount(BigUint::from(0u8), 18).unwrap(), "0");
    assert!(decimal_amount(BigUint::from(1u8), 255).is_err());
    assert!(evm::small_uint(&[255; 32]).is_err());
    assert!(evm::word(&[0; 31], 0).is_err());
}

#[test]
fn hello_uses_deposited_collateral_not_equity_or_withdrawable() {
    let data = json!({
        "marginSummary": {"totalRawUsd":"10600.00","accountValue":"10650.00"},
        "withdrawable":"9900.00",
        "assetPositions":[
            {"instrument":"BTC","szi":"-0.1"},
            {"instrument":"BTC","szi":"0.025"},
            {"instrument":"ETH","szi":"25"}
        ]
    });
    let balances = hellotrade::hello_balances(&data, "BTC").unwrap();
    assert_eq!(balances[0].amount, "10600.00");
    assert_eq!(balances[1].amount, "-0.075");
    assert_eq!(
        hellotrade::hello_balances(&data, "MON").unwrap()[1].amount,
        "0"
    );
    assert!(hellotrade::hello_balances(&json!({}), "MON").is_err());
    assert!(
        hellotrade::hello_balances(
            &json!({"marginSummary":{"totalRawUsd":"NaN"},"assetPositions":[]}),
            "MON"
        )
        .is_err()
    );
}

#[test]
fn hyperliquid_collateral_is_account_value_less_unrealized_pnl() {
    let data = json!({
        "marginSummary": {"accountValue": "2032.120239", "totalRawUsd": "-9654.572261"},
        "withdrawable": "1451.875",
        "assetPositions": [
            {"type": "oneWay", "position": {"coin": "BTC", "szi": "-0.19397",
                                            "unrealizedPnl": "0.03612"}},
            {"type": "oneWay", "position": {"coin": "ETH", "szi": "2.5",
                                            "unrealizedPnl": "-12.0"}}
        ]
    });
    let balances = hyperliquid::hyperliquid_balances(&data, "BTC").unwrap();
    assert_eq!(balances[0].amount, "2044.084119");
    assert_eq!(balances[0].kind, "deposited collateral");
    assert_eq!(balances[1].amount, "-0.19397");
    assert_eq!(balances[1].kind, "position");
    assert_eq!(
        hyperliquid::hyperliquid_balances(&data, "MON").unwrap()[1].amount,
        "0"
    );
    assert!(hyperliquid::hyperliquid_balances(&json!({}), "BTC").is_err());
}

#[test]
fn hyperliquid_outcome_balances_read_spot_share_and_usdc() {
    let data = json!({
        "balances": [
            {"coin": "OTHER_JUNK", "total": 123},
            {"coin": "USDC", "token": 0, "total": "1250.50", "hold": "0.0"},
            {"coin": "+713380", "token": 100713380, "total": "42", "hold": "10"},
            {"coin": "+713381", "token": 100713381, "total": "7", "hold": "0"}
        ]
    });
    let balances = hyperliquid::hyperliquid_outcome_balances(&data, "#713380").unwrap();
    // Base outcome token must come first for AccountRead::BaseBalance, and both
    // use kind="deposited" so WalletSnapshot::value_deposits values shares + USDC.
    assert_eq!(balances[0].asset, "+713380");
    assert_eq!(balances[0].amount, "42");
    assert_eq!(balances[0].kind, "deposited");
    assert_eq!(balances[1].asset, "USDC");
    assert_eq!(balances[1].amount, "1250.5");
    assert_eq!(balances[1].kind, "deposited");

    // Side 1 reads +713381 without mixing +713380.
    let side1 = hyperliquid::hyperliquid_outcome_balances(&data, "#713381").unwrap();
    assert_eq!(side1[0].asset, "+713381");
    assert_eq!(side1[0].amount, "7");

    // Missing outcome token defaults to 0 shares.
    let empty = json!({"balances": [{"coin": "USDC", "total": "500"}]});
    let balances = hyperliquid::hyperliquid_outcome_balances(&empty, "#713380").unwrap();
    assert_eq!(balances[0].asset, "+713380");
    assert_eq!(balances[0].amount, "0");
    assert_eq!(balances[1].amount, "500");

    // Malformed payloads and invalid outcome coins fail cleanly.
    assert!(hyperliquid::hyperliquid_outcome_balances(&json!({}), "#713380").is_err());
    assert!(
        hyperliquid::hyperliquid_outcome_balances(
            &json!({"balances": [{"coin": "+713380"}]}),
            "#713380"
        )
        .is_err()
    );
    assert!(hyperliquid::hyperliquid_outcome_balances(&data, "BTC").is_err());
    assert!(hyperliquid::hyperliquid_outcome_balances(&data, "#713382").is_err());
}

#[test]
fn lighter_reads_collateral_and_the_signed_position() {
    let data = json!({"code": 200, "total": 1, "accounts": [{
        "index": 12345, "collateral": "100.250000",
        "positions": [
            {"market_id": 1, "symbol": "BTC", "sign": 1, "position": "0.5"},
            {"market_id": 91, "symbol": "MON", "sign": -1, "position": "1234.5"}
        ]
    }]});
    let balances = lighter::lighter_balances(&data, 91, "LIGHTER.MONUSDCP").unwrap();
    assert_eq!(balances[0].amount, "100.250000");
    assert_eq!(balances[0].kind, "deposited collateral");
    assert_eq!(balances[1].asset, "MON");
    assert_eq!(balances[1].amount, "-1234.5");
    assert_eq!(balances[1].kind, "position");
    let flat = lighter::lighter_balances(&data, 2, "LIGHTER.SOLUSDCP").unwrap();
    assert_eq!(flat[1].amount, "0");
    assert!(lighter::lighter_balances(&json!({"accounts": []}), 91, "LIGHTER.MONUSDCP").is_err());
    // The owner is an account index, not an address.
    let source = |rest_url: &str| BalanceSource::Lighter {
        rest_url: rest_url.into(),
        market_index: 91,
        instrument: "LIGHTER.MONUSDCP".into(),
    };
    assert!(BalanceReader::new(source("http://x"), "12345".into(), None).is_ok());
    assert!(BalanceReader::new(source("http://x"), "0xabc".into(), None).is_err());
}

#[test]
fn an_aftermath_account_is_a_sui_object_not_an_evm_address() {
    let account = format!("0x{}", "7a".repeat(32));
    let source = || {
        BalanceSource::AftermathPerps(crate::aftermath_perps::balances::AftermathBalanceSource {
            api_url: "http://x".into(),
            graphql_url: "http://x".into(),
            account_object_id: account.clone(),
            market_id: format!("0x{}", "11".repeat(32)),
            instrument: "AFPERPS.BTCUSDCP".into(),
        })
    };
    assert!(BalanceReader::new(source(), account.clone(), None).is_ok());
    assert!(BalanceReader::new(source(), " ".into(), None).is_err());
}

#[test]
fn crystal_deposits_include_locked_tokens_without_reading_wallet_balances() {
    let owner = "0x1111111111111111111111111111111111111111";
    let router = "0x2222222222222222222222222222222222222222";
    let market = "0x3333333333333333333333333333333333333333";
    let base = "0x4444444444444444444444444444444444444444";
    let quote = "0x5555555555555555555555555555555555555555";
    let reply =
        |words: Vec<Word>| json!({"jsonrpc":"2.0","id":1,"result":hex_data(words.concat())});
    let symbol = |name: &[u8]| {
        let mut result = [0; 32];
        result[..name.len()].copy_from_slice(name);
        result
    };
    let (url, server) = crate::mock_rpc::mock_rpc(vec![
        (
            "eth_call",
            reply(vec![
                address_word(&parse_address(quote).unwrap()),
                address_word(&parse_address(base).unwrap()),
            ]),
        ),
        (
            "eth_call",
            reply(vec![
                uint_word(3000000),
                uint_word(1000000),
                uint_word(2000000),
            ]),
        ),
        ("eth_call", reply(vec![uint_word(6)])),
        ("eth_call", reply(vec![symbol(b"MON")])),
        (
            "eth_call",
            reply(vec![
                uint_word(7000000),
                uint_word(5000000),
                uint_word(2000000),
            ]),
        ),
        ("eth_call", reply(vec![uint_word(6)])),
        ("eth_call", reply(vec![symbol(b"USDC")])),
    ]);
    let reader = BalanceReader::new(
        BalanceSource::Crystal {
            market: market.into(),
            router: router.into(),
            deposited: true,
        },
        owner.into(),
        Some(url),
    )
    .unwrap();
    let balances = reader.read().unwrap();
    assert_eq!(balances[0].amount, "3");
    assert_eq!(balances[1].amount, "7");
    assert!(balances.iter().all(|b| b.kind == "deposited"));
    let calls = server.join().unwrap();
    assert_eq!(calls[1][0]["to"], router);
    assert_eq!(
        calls[1][0]["data"],
        hex_data(encode_call(
            "getDepositedBalance(address,address)",
            &[
                address_word(&parse_address(owner).unwrap()),
                address_word(&parse_address(base).unwrap())
            ]
        ))
    );
}

#[test]
fn native_balance_reads_the_accounts_own_mon() {
    let owner = "0x1111111111111111111111111111111111111111";
    let (url, server) = crate::mock_rpc::mock_rpc(vec![(
        "eth_getBalance",
        json!({"jsonrpc":"2.0","id":1,"result":"0x1bc16d674ec80000"}),
    )]);
    let source = BalanceSource::Kuru2 {
        market: owner.into(),
        account_id: None,
        order_entry: crate::kuru::v2::Kuru2OrderEntry::Direct,
    };
    let reader = BalanceReader::new(source.clone(), owner.into(), Some(url)).unwrap();
    assert_eq!(reader.native_balance().unwrap().as_deref(), Some("2"));
    assert_eq!(server.join().unwrap()[0], json!([owner, "latest"]));
    let gasless = BalanceReader::new(source, owner.into(), None).unwrap();
    assert_eq!(gasless.native_balance().unwrap(), None);
}

#[test]
fn native_balance_is_none_for_kuru2_relay() {
    let owner = "0x1111111111111111111111111111111111111111";
    let (url, server) = crate::mock_rpc::mock_rpc(vec![]);
    let source = BalanceSource::Kuru2 {
        market: owner.into(),
        account_id: Some(7),
        order_entry: crate::kuru::v2::Kuru2OrderEntry::Relay,
    };
    let reader = BalanceReader::new(source, owner.into(), Some(url)).unwrap();
    assert_eq!(reader.native_balance().unwrap(), None);
    assert!(server.join().unwrap().is_empty());
}

#[test]
fn okx_reads_spot_and_perp_balances_including_empty_pos() {
    let spot_bal = json!({
        "code": "0",
        "data": [{
            "details": [
                {"ccy": "BTC", "cashBal": "0.125", "eq": "0.125"},
                {"ccy": "USDT", "cashBal": "", "eq": "500.5"}
            ]
        }]
    });
    let spot = okx::parse_okx_spot_balances(&spot_bal, "BTC", "USDT");
    assert_eq!(spot.len(), 2);
    assert_eq!(
        (
            spot[0].asset.as_str(),
            spot[0].amount.as_str(),
            spot[0].kind.as_str()
        ),
        ("BTC", "0.125", "deposited")
    );
    assert_eq!(
        (
            spot[1].asset.as_str(),
            spot[1].amount.as_str(),
            spot[1].kind.as_str()
        ),
        ("USDT", "500.5", "deposited")
    );

    // Perp with signed contracts and an empty `pos: ""` row (closed position).
    let perp_bal = json!({
        "code": "0",
        "data": [{"details": [{"ccy": "USDT", "cashBal": "1000.0", "eq": "1010.0"}]}]
    });
    let perp_pos = json!({
        "code": "0",
        "data": [
            {"instId": "BTC-USDT-SWAP", "pos": ""},
            {"instId": "BTC-USDT-SWAP", "pos": "-2.5"},
            {"instId": "ETH-USDT-SWAP", "pos": "10"}
        ]
    });
    let perp = okx::parse_okx_perp_balances(
        &perp_bal,
        &perp_pos,
        "BTC-USDT-SWAP",
        "BTC",
        "USDT",
        0.01,
    )
    .unwrap();
    assert_eq!(perp.len(), 2);
    assert_eq!(
        (
            perp[0].asset.as_str(),
            perp[0].amount.as_str(),
            perp[0].kind.as_str()
        ),
        ("USDT", "1000.0", "deposited collateral")
    );
    assert_eq!((perp[1].asset.as_str(), perp[1].kind.as_str()), ("BTC", "position"));
    assert!((perp[1].amount.parse::<f64>().unwrap() + 0.025).abs() < 1e-12);
}

#[test]
fn bybit_spot_and_linear_balances_parse_correctly() {
    let wallet = json!({
        "retCode": 0,
        "result": {
            "list": [{
                "accountType": "UNIFIED",
                "coin": [
                    { "coin": "BTC", "walletBalance": "0.25", "equity": "0.25" },
                    { "coin": "USDT", "walletBalance": "5000.5", "equity": "5000.5" }
                ]
            }]
        }
    });
    let spot = bybit_spot_balances(&wallet, "BTC", "USDT").unwrap();
    assert_eq!(spot.len(), 2);
    assert_eq!(spot[0].asset, "BTC");
    assert_eq!(spot[0].amount, "0.25");
    assert_eq!(spot[0].kind, "deposited");
    assert_eq!(spot[1].asset, "USDT");
    assert_eq!(spot[1].amount, "5000.5");
    assert_eq!(spot[1].kind, "deposited");

    let positions = json!({
        "retCode": 0,
        "result": {
            "list": [{
                "symbol": "BTCUSDT",
                "side": "Sell",
                "size": "0.015"
            }]
        }
    });
    let linear = bybit_linear_balances(&wallet, &positions, "BTCUSDT", "BTC", "USDT").unwrap();
    assert_eq!(linear.len(), 2);
    assert_eq!(linear[0].asset, "USDT");
    assert_eq!(linear[0].amount, "5000.5");
    assert_eq!(linear[0].kind, "deposited collateral");
    assert_eq!(linear[1].asset, "BTC");
    assert_eq!(linear[1].amount, "-0.015");
    assert_eq!(linear[1].kind, "position");
}

mod live_tests {
    use super::*;
    /// Read-only contract compatibility check. Uses public addresses, no key.
    #[test]
    #[ignore = "requires a Monad RPC"]
    fn read_public_accounts() {
        let rpc =
            std::env::var("WALLET_RPC_URL").unwrap_or_else(|_| "https://rpc.monad.xyz".into());
        let owner = "0x2ac5ab63587d12f547ae04437a18cfe0eb8f8935";
        let sources = [
            BalanceSource::Kuru2 {
                market: "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D".into(),
                account_id: Some(1),
                order_entry: crate::kuru::v2::Kuru2OrderEntry::Relay,
            },
            BalanceSource::Crystal {
                market: "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc".into(),
                router: crate::crystal::DEFAULT_ROUTER.into(),
                deposited: true,
            },
        ];
        for (index, source) in sources.into_iter().enumerate() {
            let balances = BalanceReader::new(source, owner.into(), Some(rpc.clone()))
                .unwrap()
                .read()
                .unwrap_or_else(|e| panic!("venue {index}: {e}"));
            assert_eq!(balances.len(), 2);
            assert!(balances.iter().all(|b| !b.asset.is_empty()));
        }
    }
}
