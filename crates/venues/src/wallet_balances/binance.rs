use super::{Result, WalletBalance};
use crate::evm::EvmError;
use serde_json::Value;
use std::time::Duration;

pub(super) fn read_binance_balances(
    rest_url: &str,
    category: crate::binance::Category,
    symbol: &str,
    base: &str,
    quote: &str,
    api_key: &str,
    api_secret: &str,
) -> Result<Vec<WalletBalance>> {
    read_binance_dialect_balances(
        "Binance",
        rest_url,
        category == crate::binance::Category::Perp,
        symbol,
        base,
        quote,
        api_key,
        api_secret,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn read_binance_dialect_balances(
    venue: &str,
    rest_url: &str,
    is_perp: bool,
    symbol: &str,
    base: &str,
    quote: &str,
    api_key: &str,
    api_secret: &str,
) -> Result<Vec<WalletBalance>> {
    let signer =
        crate::binance::signing::BinanceSigner::new(api_key.to_owned(), api_secret.to_owned())
            .map_err(EvmError::new)?;
    let timestamp_ms = crate::worker::now_timestamp_ns() / 1_000_000;
    let query = signer.signed_query(&[], timestamp_ms);
    let path = if is_perp {
        "/fapi/v2/account"
    } else {
        "/api/v3/account"
    };
    let url = format!("{}{path}?{query}", rest_url.trim_end_matches('/'));
    let response: Value = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .and_then(|client| {
            client
                .get(&url)
                .header("X-MBX-APIKEY", signer.api_key())
                .send()
        })
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|e| EvmError::new(format!("{venue} balance request: {}", e.without_url())))?;
    if is_perp {
        binance_perp_balances(venue, &response, symbol, base, quote)
    } else {
        binance_spot_balances(&response, base, quote)
    }
}

/// A Binance-dialect Spot `/api/v3/account`: total (`free + locked`) of `base`
/// then `quote`, both `"deposited"`.
fn binance_spot_balances(response: &Value, base: &str, quote: &str) -> Result<Vec<WalletBalance>> {
    let base_total =
        crate::binance::parse_spot_asset_total(response, base).map_err(EvmError::new)?;
    let quote_total =
        crate::binance::parse_spot_asset_total(response, quote).map_err(EvmError::new)?;
    Ok(vec![
        WalletBalance {
            asset: base.to_owned(),
            amount: base_total.to_string(),
            kind: "deposited".into(),
        },
        WalletBalance {
            asset: quote.to_owned(),
            amount: quote_total.to_string(),
            kind: "deposited".into(),
        },
    ])
}

/// A Binance-dialect USD-M Futures `/fapi/v2/account`: `totalWalletBalance`
/// (wallet collateral excluding unrealized PnL, matching Hyperliquid and
/// Lighter) as `"deposited collateral"`, and `symbol`'s `positionAmt`
/// (`positionSide=BOTH`) as `"position"`.
fn binance_perp_balances(
    venue: &str,
    response: &Value,
    symbol: &str,
    base: &str,
    quote: &str,
) -> Result<Vec<WalletBalance>> {
    let collateral = response["totalWalletBalance"]
        .as_str()
        .filter(|text| text.parse::<f64>().is_ok_and(f64::is_finite))
        .ok_or_else(|| EvmError::new(format!("{venue} USD-M totalWalletBalance invalid")))?;
    let position =
        crate::binance::parse_perp_position_amt(response, symbol).map_err(EvmError::new)?;
    Ok(vec![
        WalletBalance {
            asset: quote.to_owned(),
            amount: collateral.to_owned(),
            kind: "deposited collateral".into(),
        },
        WalletBalance {
            asset: base.to_owned(),
            amount: position.to_owned(),
            kind: "position".into(),
        },
    ])
}
