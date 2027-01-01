use crate::evm::EvmError;
use crate::wallet_balances::{WalletBalance, decimal_amount, decimal_units};
use num_bigint::{BigInt, Sign};
use serde_json::Value;
use std::time::Duration;

type Result<T> = std::result::Result<T, EvmError>;

fn bybit_signed_get_blocking(
    client: &reqwest::blocking::Client,
    rest_url: &str,
    path: &str,
    query: &str,
    signer: &crate::bybit::signing::BybitSigner,
) -> Result<Value> {
    let url = format!("{}{path}?{query}", rest_url.trim_end_matches('/'));
    let mut req = client.get(&url);
    for (name, val) in signer.rest_headers(crate::bybit::signing::now_unix_ms(), query) {
        req = req.header(name, val);
    }
    let value: Value = req
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|e| EvmError::new(format!("Bybit balance request: {}", e.without_url())))?;
    crate::bybit::check_ret_code(&value, &format!("Bybit {path}")).map_err(EvmError::new)?;
    Ok(value)
}

pub(crate) fn read_bybit_balances(
    rest_url: &str,
    category: crate::bybit::Category,
    symbol: &str,
    base: &str,
    quote: &str,
    api_key: &str,
    api_secret: &str,
) -> Result<Vec<WalletBalance>> {
    let signer =
        crate::bybit::signing::BybitSigner::new(api_key, api_secret).map_err(EvmError::new)?;
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| EvmError::new(format!("Bybit balance client: {e}")))?;
    match category {
        crate::bybit::Category::Spot => {
            let query = format!("accountType=UNIFIED&coin={base},{quote}");
            let wallet = bybit_signed_get_blocking(
                &client,
                rest_url,
                "/v5/account/wallet-balance",
                &query,
                &signer,
            )?;
            bybit_spot_balances(&wallet, base, quote)
        }
        crate::bybit::Category::Linear => {
            let wallet_query = format!("accountType=UNIFIED&coin={quote}");
            let wallet = bybit_signed_get_blocking(
                &client,
                rest_url,
                "/v5/account/wallet-balance",
                &wallet_query,
                &signer,
            )?;
            let pos_query = format!("category=linear&symbol={symbol}");
            let positions = bybit_signed_get_blocking(
                &client,
                rest_url,
                "/v5/position/list",
                &pos_query,
                &signer,
            )?;
            bybit_linear_balances(&wallet, &positions, symbol, base, quote)
        }
    }
}

pub(crate) fn bybit_spot_balances(
    wallet_response: &Value,
    base: &str,
    quote: &str,
) -> Result<Vec<WalletBalance>> {
    Ok(vec![
        WalletBalance {
            asset: base.into(),
            amount: crate::bybit::orders::coin_wallet_balance_str(wallet_response, base)
                .map_err(EvmError::new)?,
            kind: "deposited".into(),
        },
        WalletBalance {
            asset: quote.into(),
            amount: crate::bybit::orders::coin_wallet_balance_str(wallet_response, quote)
                .map_err(EvmError::new)?,
            kind: "deposited".into(),
        },
    ])
}

pub(crate) fn bybit_linear_balances(
    wallet_response: &Value,
    positions_response: &Value,
    symbol: &str,
    base: &str,
    quote: &str,
) -> Result<Vec<WalletBalance>> {
    let collateral = crate::bybit::orders::coin_wallet_balance_str(wallet_response, quote)
        .map_err(EvmError::new)?;
    let mut size = BigInt::from(0);
    for (side, raw, _) in crate::bybit::orders::linear_position_rows(positions_response, symbol)
        .map_err(EvmError::new)?
    {
        let magnitude = decimal_units(raw.trim_start_matches('-'))?;
        match side {
            "Buy" => size += magnitude,
            "Sell" => size -= magnitude,
            "" | "None" => {}
            other => {
                return Err(EvmError::new(format!(
                    "Bybit position has unknown side {other}"
                )));
            }
        }
    }
    let amount = decimal_amount(size.magnitude().clone(), 36)?;
    Ok(vec![
        WalletBalance {
            asset: quote.into(),
            amount: collateral,
            kind: "deposited collateral".into(),
        },
        WalletBalance {
            asset: base.into(),
            amount: if size.sign() == Sign::Minus && amount != "0" {
                format!("-{amount}")
            } else {
                amount
            },
            kind: "position".into(),
        },
    ])
}
