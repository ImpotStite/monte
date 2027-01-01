//! Read-only Aftermath Perpetuals account collateral, position, and resting
//! order queries via Sui GraphQL and `POST /api/perpetuals/accounts/positions`.

use crate::evm::EvmError;
use crate::wallet_balances::WalletBalance;
use serde_json::{Value, json};
use std::time::Duration;

/// Read-only source for Aftermath Perpetuals account balances and positions.
#[derive(Clone, Debug)]
pub struct AftermathBalanceSource {
    pub api_url: String,
    pub graphql_url: String,
    /// Shared `Account<C>` Sui object ID (`0x...`).
    pub account_object_id: String,
    /// ClearingHouse Sui object ID (`0x...`) of the traded market.
    pub market_id: String,
    /// Canonical Monte instrument ID (`AFPERPS.BTCUSDCP`).
    pub instrument: String,
}

/// One position entry returned by `POST /api/perpetuals/accounts/positions`.
#[derive(Clone, Debug, PartialEq)]
pub struct AftermathPositionSummary {
    pub market_id: String,
    /// Signed base exposure (positive = long, negative = short).
    pub base_asset_amount: f64,
    /// Allocated position collateral in native collateral units.
    pub collateral: f64,
    /// Pending resting order IDs (`u128`) on this market.
    pub pending_order_ids: Vec<u128>,
}

/// Account-level summary from `POST /api/perpetuals/accounts/positions`.
#[derive(Clone, Debug, PartialEq)]
pub struct AftermathAccountSnapshot {
    pub account_id: u64,
    pub available_collateral: f64,
    pub total_equity_usd: f64,
    pub positions: Vec<AftermathPositionSummary>,
}

fn http_client() -> Result<reqwest::blocking::Client, EvmError> {
    reqwest::blocking::Client::builder()
        .user_agent("Mozilla/5.0 (compatible; monte-venues/0.1)")
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| EvmError::new(format!("Aftermath HTTP client: {e}")))
}

/// Resolves the numeric `account_id: u64` from a shared `Account<C>` object on
/// Sui GraphQL.
pub fn resolve_numeric_account_id_blocking(
    graphql_url: &str,
    account_object_id: &str,
) -> Result<u64, EvmError> {
    const QUERY: &str =
        "query($id: SuiAddress!) { object(address: $id) { asMoveObject { contents { json } } } }";
    let body: Value = http_client()?
        .post(graphql_url)
        .json(&json!({ "query": QUERY, "variables": { "id": account_object_id } }))
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|e| EvmError::new(format!("Sui GraphQL account lookup: {}", e.without_url())))?;
    let raw = &body["data"]["object"]["asMoveObject"]["contents"]["json"]["account_id"];
    match raw {
        Value::String(text) => text.parse::<u64>().ok(),
        Value::Number(num) => num.as_u64(),
        _ => None,
    }
    .ok_or_else(|| {
        EvmError::new(format!(
            "Account {account_object_id} missing numeric account_id on Sui GraphQL"
        ))
    })
}

/// Fetches account collateral and positions across all markets via
/// `POST /api/perpetuals/accounts/positions`.
pub fn fetch_account_snapshot_blocking(
    api_url: &str,
    account_id: u64,
) -> Result<AftermathAccountSnapshot, EvmError> {
    let url = format!(
        "{}/api/perpetuals/accounts/positions",
        api_url.trim_end_matches('/')
    );
    let body: Value = http_client()?
        .post(&url)
        .json(&json!({ "accountIds": [account_id.to_string()] }))
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .map_err(|e| {
            EvmError::new(format!(
                "Aftermath accounts/positions request: {}",
                e.without_url()
            ))
        })?;
    parse_account_snapshot(&body, account_id)
}

/// `id` as a full Sui object ID, `0x` and 64 lowercase hex digits, so a
/// shortened spelling (leading zeros dropped) names the same market.
pub fn canonical_object_id(id: &str) -> Result<String, EvmError> {
    use std::str::FromStr;
    crate::sui::exec::Address::from_str(id.trim())
        .map(|address| address.to_string().to_ascii_lowercase())
        .map_err(|e| EvmError::new(format!("{id:?} is not a Sui object ID: {e}")))
}

/// A decimal amount the API writes as a JSON number or a decimal string.
/// Anything else is an error, never 0: a position read as flat when it is not
/// misleads the strategy. That includes a bigint string with an `n` suffix,
/// which this API uses for raw integers (order IDs, raw sizes and prices)
/// whose scale the field does not say.
fn json_amount(value: &Value, field: &str) -> Result<f64, EvmError> {
    let parsed = match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.trim().parse::<f64>().ok(),
        _ => None,
    };
    parsed.filter(|amount| amount.is_finite()).ok_or_else(|| {
        EvmError::new(format!(
            "Aftermath {field} is missing or not a number: {value}"
        ))
    })
}

/// Like [`json_amount`], but a field the API leaves out reads as 0.
fn json_amount_or_zero(value: &Value, field: &str) -> Result<f64, EvmError> {
    match value {
        Value::Null => Ok(0.0),
        _ => json_amount(value, field),
    }
}

pub fn parse_account_snapshot(
    body: &Value,
    account_id: u64,
) -> Result<AftermathAccountSnapshot, EvmError> {
    let accounts = body["accounts"]
        .as_array()
        .ok_or_else(|| EvmError::new("Aftermath accounts/positions missing accounts array"))?;
    let Some(account) = accounts.first() else {
        return Ok(AftermathAccountSnapshot {
            account_id,
            available_collateral: 0.0,
            total_equity_usd: 0.0,
            positions: Vec::new(),
        });
    };
    let available_collateral =
        json_amount_or_zero(&account["availableCollateral"], "availableCollateral")?;
    let total_equity_usd = json_amount_or_zero(&account["totalEquityUsd"], "totalEquityUsd")?;
    let mut positions = Vec::new();
    if let Some(items) = account["positions"].as_array() {
        for pos in items {
            let market_id = pos["marketId"].as_str().ok_or_else(|| {
                EvmError::new(format!("Aftermath position without a marketId: {pos}"))
            })?;
            let market_id = canonical_object_id(market_id)?;
            let base_asset_amount = json_amount(&pos["baseAssetAmount"], "baseAssetAmount")?;
            let collateral = json_amount_or_zero(&pos["collateral"], "collateral")?;
            let mut pending_order_ids = Vec::new();
            if let Some(orders) = pos["pendingOrders"].as_array() {
                for order in orders {
                    // A resting order that cannot be read would escape the
                    // startup cancel sweep and the foreign-market check.
                    let id = order
                        .as_str()
                        .or_else(|| order["orderId"].as_str())
                        .map(|s| s.trim_end_matches('n'))
                        .and_then(|s| s.parse::<u128>().ok())
                        .ok_or_else(|| {
                            EvmError::new(format!(
                                "Aftermath pending order on {market_id} has no readable orderId: {order}"
                            ))
                        })?;
                    pending_order_ids.push(id);
                }
            }
            positions.push(AftermathPositionSummary {
                market_id,
                base_asset_amount,
                collateral,
                pending_order_ids,
            });
        }
    }
    Ok(AftermathAccountSnapshot {
        account_id,
        available_collateral,
        total_equity_usd,
        positions,
    })
}

pub fn read_aftermath_perps_balances(
    source: &AftermathBalanceSource,
) -> Result<Vec<WalletBalance>, EvmError> {
    let numeric_id =
        resolve_numeric_account_id_blocking(&source.graphql_url, &source.account_object_id)?;
    let snapshot = fetch_account_snapshot_blocking(&source.api_url, numeric_id)?;
    let target_market = canonical_object_id(&source.market_id)?;
    let (position, allocated_collateral) = snapshot
        .positions
        .iter()
        .find(|p| p.market_id == target_market)
        .map_or((0.0, 0.0), |p| (p.base_asset_amount, p.collateral));
    let total_collateral = snapshot.available_collateral + allocated_collateral;
    Ok(vec![
        WalletBalance {
            asset: "USDC".to_owned(),
            amount: format!("{total_collateral:.6}"),
            kind: "deposited collateral".to_owned(),
        },
        WalletBalance {
            asset: source.instrument.clone(),
            amount: format!("{position}"),
            kind: "position".to_owned(),
        },
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_positions_and_pending_orders_with_bigint_suffix() {
        let payload = json!({
            "accounts": [{
                "accountId": "7n",
                "availableCollateral": 1000.5,
                "totalEquityUsd": 1250.25,
                "positions": [{
                    "marketId": "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1",
                    "baseAssetAmount": -0.25,
                    "collateral": 250.0,
                    "pendingOrders": [{ "orderId": "18446744073709551617n" }, "42n"]
                }]
            }]
        });
        let snap = parse_account_snapshot(&payload, 7).unwrap();
        assert_eq!(snap.account_id, 7);
        assert_eq!(snap.available_collateral, 1000.5);
        assert_eq!(snap.positions.len(), 1);
        assert_eq!(snap.positions[0].base_asset_amount, -0.25);
        assert_eq!(
            snap.positions[0].pending_order_ids,
            vec![18_446_744_073_709_551_617u128, 42u128]
        );
    }

    #[test]
    fn a_shortened_market_id_names_the_same_market() {
        let full = "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1";
        let short = "0x5B5C3BEA84C4B8F33CF592D899008336DCBAE8C9C6C75B2F8E7B8F7878744C1";
        assert_eq!(canonical_object_id(short).unwrap(), full);
        let payload = json!({
            "accounts": [{
                "availableCollateral": 10.0,
                "positions": [{ "marketId": short, "baseAssetAmount": 1.5 }]
            }]
        });
        let snap = parse_account_snapshot(&payload, 7).unwrap();
        assert_eq!(snap.positions[0].market_id, full);
        assert!(canonical_object_id("not-an-id").is_err());
    }

    #[test]
    fn amounts_written_as_strings_parse_and_unreadable_ones_are_errors_not_zero() {
        let market = "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1";
        let with = |position: Value| {
            parse_account_snapshot(
                &json!({ "accounts": [{ "availableCollateral": "12.5", "positions": [position] }] }),
                7,
            )
        };
        let snap =
            with(json!({ "marketId": market, "baseAssetAmount": "-0.25", "collateral": "3" }))
                .unwrap();
        assert_eq!(snap.available_collateral, 12.5);
        assert_eq!(snap.positions[0].base_asset_amount, -0.25);
        assert_eq!(snap.positions[0].collateral, 3.0);
        // A raw bigint of unknown scale is not read as a decimal amount.
        assert!(with(json!({ "marketId": market, "baseAssetAmount": "250000000n" })).is_err());
        // A position whose size cannot be read is not reported flat.
        assert!(with(json!({ "marketId": market })).is_err());
        assert!(with(json!({ "marketId": market, "baseAssetAmount": "lots" })).is_err());
        assert!(with(json!({ "marketId": market, "baseAssetAmount": { "value": 1 } })).is_err());
        // Nor does a resting order whose ID cannot be read go unswept.
        assert!(
            with(json!({ "marketId": market, "baseAssetAmount": 0, "pendingOrders": ["x"] }))
                .is_err()
        );
    }
}
