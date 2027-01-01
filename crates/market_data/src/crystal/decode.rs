use super::CrystalMarket;
use anyhow::{Context, Result, ensure};
use monte_engine::BookSnapshot;
use monte_feed::FeedBookLevel;
pub(crate) use monte_venues::evm::abi::event_topic_hex as topic;
use monte_venues::evm::abi::function_selector_hex;

pub fn snapshot_call(market: &CrystalMarket) -> Result<String> {
    market.validate()?;
    Ok(format!(
        "{}{:0>64}{:064x}{:064x}{:064x}",
        function_selector_hex("getPriceLevelsFromMid(address,uint256,uint256,uint256)"),
        &market.address[2..],
        market.distance,
        1,
        market.max_levels
    ))
}

pub(crate) use monte_venues::evm::hex::decode_hex_data as bytes;

/// An address left-padded to an indexed log topic.
pub(crate) fn address_topic(address: &str) -> String {
    format!("0x{:0>64}", &address[2..])
}

fn word(data: &[u8], offset: usize) -> Result<&[u8]> {
    data.get(offset..offset.checked_add(32).context("ABI offset overflow")?)
        .context("truncated ABI word")
}

fn integer(data: &[u8]) -> Result<u128> {
    ensure!(
        data.len() == 32 && data[..16].iter().all(|b| *b == 0),
        "ABI integer exceeds u128"
    );
    Ok(u128::from_be_bytes(data[16..].try_into()?))
}

fn dynamic(data: &[u8], slot: usize) -> Result<&[u8]> {
    let offset = usize::try_from(integer(word(data, slot * 32)?)?)?;
    ensure!(
        offset >= 128 && offset % 32 == 0,
        "invalid snapshot ABI offset"
    );
    let len = usize::try_from(integer(word(data, offset)?)?)?;
    ensure!(len % 32 == 0, "snapshot bucket data is not word aligned");
    let start = offset.checked_add(32).context("ABI offset overflow")?;
    data.get(start..start.checked_add(len).context("ABI length overflow")?)
        .context("truncated snapshot buckets")
}

/// Decode exact price buckets (interval=1). Bid sizes are quote units;
/// normalize them to base units before constructing the engine book.
pub fn decode_snapshot(market: &CrystalMarket, timestamp: u64, raw: &str) -> Result<BookSnapshot> {
    market.validate()?;
    let data = bytes(raw)?;
    ensure!(
        data.len() >= 192 && data.len() % 32 == 0,
        "invalid Crystal snapshot ABI length"
    );
    let mut sides = Vec::new();
    for slot in [2, 3] {
        let mut levels = Vec::new();
        let mut previous = None;
        for bucket in dynamic(&data, slot)?.chunks_exact(32) {
            let raw_price = u128::from_be_bytes(bucket[..16].try_into()?);
            let raw_size = u128::from_be_bytes(bucket[16..].try_into()?);
            ensure!(raw_price > 0 && raw_size > 0, "zero Crystal price or size");
            if let Some(prev) = previous {
                ensure!(
                    if slot == 2 {
                        raw_price < prev
                    } else {
                        raw_price > prev
                    },
                    "Crystal book is not strictly sorted"
                );
            }
            previous = Some(raw_price);
            let price = market.price(raw_price);
            let quantity = if slot == 2 {
                raw_size as f64 / 10_f64.powi(market.quote_decimals as i32) / price
            } else {
                raw_size as f64 / 10_f64.powi(market.base_decimals as i32)
            };
            ensure!(
                price.is_finite() && quantity.is_finite() && quantity > 0.0,
                "invalid normalized Crystal level"
            );
            levels.push(FeedBookLevel::aggregate(price, quantity));
        }
        ensure!(
            levels.len() as u64 <= market.max_levels,
            "Crystal snapshot exceeds configured depth"
        );
        sides.push(levels);
    }
    let asks = sides.pop().expect("two sides");
    let bids = sides.pop().expect("two sides");
    let highest_bid = integer(word(&data, 0)?)?;
    let lowest_ask = integer(word(&data, 32)?)?;
    // Crystal uses unchecked subtraction for the bid tick-distance bound.
    ensure!(
        highest_bid == 0 || !bids.is_empty(),
        "Crystal returned a bid price without bid levels; reduce distance"
    );
    if let Some(bid) = bids.first() {
        ensure!(
            bid.price == market.price(highest_bid),
            "Crystal best bid differs from first bucket"
        );
    }
    if let Some(ask) = asks.first() {
        ensure!(
            ask.price == market.price(lowest_ask),
            "Crystal best ask differs from first bucket"
        );
    }
    if let (Some(bid), Some(ask)) = (bids.first(), asks.first()) {
        ensure!(bid.price < ask.price, "crossed Crystal CLOB snapshot");
    }
    Ok(BookSnapshot::new(
        timestamp,
        market.instrument(),
        bids,
        asks,
    ))
}
