//! The OrderBook view recording reads to check its book: `getL2Book`. The
//! market's scales are resolved by `monte_venues::kuru2::definition`.
use super::Kuru2Market;
use super::book::Levels;
use crate::evm_abi::word_u128 as word;
use crate::evm_rpc::EvmRpcClient;
use anyhow::Result;
use monte_venues::evm::abi::function_selector_hex as selector;
use monte_venues::kuru2::views;
use serde_json::{Value as JsonValue, json};

async fn call(rpc: &EvmRpcClient, to: &str, data: &str, block: JsonValue) -> Result<Vec<u8>> {
    rpc.eth_call(to, data, block).await
}

/// The top `levels` of visible depth per side after block `block`, as raw
/// `(price, size)` best first, from `getL2Book`.
pub(crate) async fn l2_book(
    rpc: &EvmRpcClient,
    market: &Kuru2Market,
    levels: usize,
    block: u64,
) -> Result<(Levels, Levels)> {
    let data = format!("{}{:064x}", selector(views::GET_L2_BOOK), levels);
    let result = call(rpc, &market.address, &data, json!(format!("0x{block:x}"))).await?;
    let array = |head: usize| -> Result<Vec<u128>> {
        let offset = usize::try_from(word(&result, head)?)? / 32;
        let length = usize::try_from(word(&result, offset)?)?;
        (0..length)
            .map(|index| word(&result, offset + 1 + index))
            .collect()
    };
    let side = |prices: Vec<u128>, sizes: Vec<u128>| -> Levels {
        // The view pads to `levels` with zeros.
        prices
            .into_iter()
            .zip(sizes)
            .filter(|(_, size)| *size > 0)
            .map(|(price, size)| (price as u64, size))
            .collect()
    };
    Ok((side(array(0)?, array(1)?), side(array(2)?, array(3)?)))
}
