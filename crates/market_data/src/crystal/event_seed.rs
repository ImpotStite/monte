//! Bounded, block-hash-pinned book-level queries.
use super::decode::bytes as abi_bytes;
use super::event_book::{Rules, integer};
use super::{CrystalConfig, CrystalMarket, snapshot_call};
use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, ensure};
use monte_venues::evm::abi::function_selector_hex;
use serde_json::json;
use std::collections::BTreeMap;

pub(super) async fn snapshot(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
) -> Result<String> {
    rpc.rpc(
        "eth_call",
        json!([{"to": config.router_address, "data": snapshot_call(market)?},
        {"blockHash": hash, "requireCanonical": true}]),
    )
    .await
}

/// Fetch the market's tick/price rules at a pinned block.
pub(super) async fn market_rules(
    rpc: &EvmRpcClient,
    market: &CrystalMarket,
    hash: &str,
) -> Result<Rules> {
    let mut params = Vec::new();
    for signature in ["marketType()", "tickSize()", "maxPrice()"] {
        let raw: String = rpc
            .rpc(
                "eth_call",
                json!([{"to": market.address, "data": function_selector_hex(signature)},
            {"blockHash": hash, "requireCanonical": true}]),
            )
            .await?;
        let data = abi_bytes(&raw)?;
        ensure!(data.len() == 32, "invalid Crystal market parameter");
        params.push(integer(&data)?);
    }
    let rules = Rules {
        market_type: params[0],
        tick_size: params[1],
        max_price: params[2],
    };
    ensure!(
        rules.market_type <= 1 && rules.max_price > 0 && rules.tick_size > 0,
        "invalid Crystal market rules"
    );
    Ok(rules)
}

/// Best bid and ask (raw) from the bounded snapshot at a pinned block.
pub(super) async fn best_bid_ask(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
) -> Result<(u128, u128)> {
    let expected = snapshot(rpc, config, market, hash).await?;
    let top = abi_bytes(&expected)?;
    ensure!(top.len() >= 64, "invalid Crystal seed snapshot");
    Ok((integer(&top[..32])?, integer(&top[32..64])?))
}

fn levels_calldata(
    market: &CrystalMarket,
    rules: &Rules,
    ascending: bool,
    start: u128,
) -> Result<String> {
    let tick = rules.tick(start)?;
    let max_distance = if ascending {
        rules
            .tick(rules.max_price)?
            .checked_sub(tick)
            .context("invalid ask tick")?
    } else {
        tick
    };
    let distance = max_distance.min(u128::from(market.distance));
    Ok(format!(
        "{}{:0>64}{:064x}{start:064x}{distance:064x}{:064x}{:064x}",
        function_selector_hex("getPriceLevels(address,bool,uint256,uint256,uint256,uint256)"),
        &market.address[2..],
        u8::from(ascending),
        1,
        market.max_levels
    ))
}

fn decode_levels(
    raw: &str,
    market: &CrystalMarket,
    rules: &Rules,
    ascending: bool,
    start: u128,
) -> Result<BTreeMap<u128, u128>> {
    let data = abi_bytes(raw)?;
    ensure!(
        data.len() >= 64 && integer(&data[..32])? == 32,
        "invalid Crystal levels offset"
    );
    let len = usize::try_from(integer(&data[32..64])?)?;
    ensure!(
        len == data.len() - 64 && len % 32 == 0,
        "invalid Crystal levels length"
    );
    ensure!(
        (len / 32) as u64 <= market.max_levels,
        "Crystal levels response exceeded max_levels ({})",
        market.max_levels
    );
    let mut result = BTreeMap::new();
    let mut previous = None;
    for bucket in data[64..].chunks_exact(32) {
        let price = integer(&bucket[..16])?;
        let size = integer(&bucket[16..])?;
        ensure!(
            price > 0 && price < rules.max_price && size > 0 && size < (1_u128 << 112),
            "invalid Crystal level"
        );
        rules.tick(price)?;
        ensure!(
            previous.is_none_or(|prev| if ascending {
                price > prev
            } else {
                price < prev
            }),
            "unsorted Crystal levels"
        );
        previous = Some(price);
        result.insert(price, size);
    }
    ensure!(
        result.contains_key(&start),
        "Crystal levels missing best level"
    );
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn levels(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
    rules: &Rules,
    ascending: bool,
    start: u128,
) -> Result<BTreeMap<u128, u128>> {
    if start == 0 || start == rules.max_price {
        return Ok(BTreeMap::new());
    }
    let data = levels_calldata(market, rules, ascending, start)?;
    let raw: String = rpc
        .rpc(
            "eth_call",
            json!([{"to": config.router_address, "data": data},
        {"blockHash": hash, "requireCanonical": true}]),
        )
        .await?;
    decode_levels(&raw, market, rules, ascending, start)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_market(distance: u64, max_levels: u64) -> CrystalMarket {
        CrystalMarket {
            symbol: "MONUSDC".into(),
            address: format!("0x{}", "11".repeat(20)),
            base_decimals: 18,
            quote_decimals: 6,
            scale_factor: "1000000000000000000000".into(),
            distance,
            max_levels,
        }
    }

    fn encode_levels_response(entries: &[(u128, u128)]) -> String {
        let mut out = format!("0x{:064x}{:064x}", 32u128, (entries.len() * 32) as u128);
        for &(price, size) in entries {
            out.push_str(&format!("{price:032x}{size:032x}"));
        }
        out
    }

    #[test]
    fn levels_calldata_bounds_distance_and_max_levels() {
        let rules = Rules {
            market_type: 0,
            tick_size: 10,
            max_price: 10_000,
        };
        let market = test_market(100, 50);
        // Start at tick 500: distance should be clamped to market.distance (100), not 500.
        let bid_call = levels_calldata(&market, &rules, false, 5_000).unwrap();
        assert_eq!(&bid_call[10 + 3 * 64..10 + 4 * 64], format!("{:064x}", 100));
        assert_eq!(&bid_call[10 + 5 * 64..10 + 6 * 64], format!("{:064x}", 50));

        // Start at tick 40 (< market.distance): distance must clamp to tick (40) to avoid underflow.
        let near_zero = levels_calldata(&market, &rules, false, 400).unwrap();
        assert_eq!(&near_zero[10 + 3 * 64..10 + 4 * 64], format!("{:064x}", 40));

        // Start at tick 970 (30 ticks below max_price): ask distance clamps to 30.
        let near_max = levels_calldata(&market, &rules, true, 9_700).unwrap();
        assert_eq!(&near_max[10 + 3 * 64..10 + 4 * 64], format!("{:064x}", 30));
    }

    #[test]
    fn decode_levels_enforces_max_levels_upfront() {
        let rules = Rules {
            market_type: 0,
            tick_size: 10,
            max_price: 10_000,
        };
        let market = test_market(100, 2);
        let ok_raw = encode_levels_response(&[(5_000, 10), (4_990, 20)]);
        let decoded = decode_levels(&ok_raw, &market, &rules, false, 5_000).unwrap();
        assert_eq!(decoded, BTreeMap::from([(4_990, 20), (5_000, 10)]));

        let too_many_raw = encode_levels_response(&[(5_000, 10), (4_990, 20), (4_980, 30)]);
        let err = decode_levels(&too_many_raw, &market, &rules, false, 5_000).unwrap_err();
        assert!(err.to_string().contains("exceeded max_levels"));
    }
}
