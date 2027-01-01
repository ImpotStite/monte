use super::{Result, WalletBalance};
use crate::evm::EvmError;
use serde_json::Value;
use std::time::Duration;

/// Read OKX balances (spot: base and quote `cashBal` falling back to `eq`;
/// perp: settlement collateral `cashBal`/`eq` and signed base position
/// `pos * ctVal`).
pub(super) fn read_okx_balances(
    rest_url: &str,
    inst_id: &str,
    credentials: &crate::okx::OkxCredentials,
) -> Result<Vec<WalletBalance>> {
    let base_url = rest_url.trim_end_matches('/');
    let kind = crate::okx::MarketKind::of(inst_id);
    let pair = inst_id.strip_suffix("-SWAP").unwrap_or(inst_id);
    let (base, quote) = pair
        .split_once('-')
        .ok_or_else(|| EvmError::new(format!("OKX inst_id {inst_id:?} has no base-quote pair")))?;
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| EvmError::new(format!("OKX HTTP client: {e}")))?;

    let get_signed = |path: &str, what: &str| -> Result<Value> {
        let ts = crate::okx::signing::rest_timestamp_now();
        let headers = credentials.rest_headers(&ts, "GET", path, "");
        let mut req = client.get(format!("{base_url}{path}"));
        for (name, value) in headers {
            req = req.header(name, value);
        }
        let body: Value = req
            .send()
            .and_then(reqwest::blocking::Response::error_for_status)
            .and_then(reqwest::blocking::Response::json)
            .map_err(|e| EvmError::new(format!("OKX {what}: {}", e.without_url())))?;
        if body["code"].as_str() != Some("0") {
            return Err(EvmError::new(format!(
                "OKX {what} refused ({}): {}",
                body["code"].as_str().unwrap_or(""),
                body["msg"].as_str().unwrap_or("")
            )));
        }
        Ok(body)
    };

    match kind {
        crate::okx::MarketKind::Spot => {
            let bal = get_signed(
                &format!("/api/v5/account/balance?ccy={base},{quote}"),
                "balance",
            )?;
            Ok(parse_okx_spot_balances(&bal, base, quote))
        }
        crate::okx::MarketKind::Perp => {
            let mut inst_req = client.get(format!(
                "{base_url}/api/v5/public/instruments?instType=SWAP&instId={inst_id}"
            ));
            if credentials.simulated {
                inst_req = inst_req.header("x-simulated-trading", "1");
            }
            let inst_resp: Value = inst_req
                .send()
                .and_then(reqwest::blocking::Response::error_for_status)
                .and_then(reqwest::blocking::Response::json)
                .map_err(|e| {
                    EvmError::new(format!("OKX instrument lookup: {}", e.without_url()))
                })?;
            let ct_val = inst_resp["data"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|row| row["ctVal"].as_str())
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v > 0.0)
                .ok_or_else(|| EvmError::new(format!("OKX {inst_id} missing valid ctVal")))?;

            let bal = get_signed(&format!("/api/v5/account/balance?ccy={quote}"), "balance")?;
            let pos_resp = get_signed(
                &format!("/api/v5/account/positions?instId={inst_id}"),
                "positions",
            )?;
            parse_okx_perp_balances(&bal, &pos_resp, inst_id, base, quote, ct_val)
        }
    }
}

pub(super) fn parse_okx_spot_balances(bal: &Value, base: &str, quote: &str) -> Vec<WalletBalance> {
    let ccy = |code: &str| {
        crate::okx::extract_ccy_balance(bal, code)
            .unwrap_or("0")
            .to_owned()
    };
    vec![
        WalletBalance {
            asset: base.to_owned(),
            amount: ccy(base),
            kind: "deposited".into(),
        },
        WalletBalance {
            asset: quote.to_owned(),
            amount: ccy(quote),
            kind: "deposited".into(),
        },
    ]
}

pub(super) fn parse_okx_perp_balances(
    bal: &Value,
    pos_resp: &Value,
    inst_id: &str,
    base: &str,
    quote: &str,
    ct_val: f64,
) -> Result<Vec<WalletBalance>> {
    let mut contracts = 0.0_f64;
    if let Some(rows) = pos_resp["data"].as_array() {
        for row in rows {
            if row["instId"].as_str() != Some(inst_id) {
                continue;
            }
            let pos_str = row["pos"].as_str().map(str::trim).unwrap_or("");
            if pos_str.is_empty() {
                continue;
            }
            let p = pos_str
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .ok_or_else(|| EvmError::new("OKX position invalid"))?;
            contracts += p;
        }
    }
    let base_pos = contracts * ct_val;
    let collateral = crate::okx::extract_ccy_balance(bal, quote)
        .unwrap_or("0")
        .to_owned();
    Ok(vec![
        WalletBalance {
            asset: quote.to_owned(),
            amount: collateral,
            kind: "deposited collateral".into(),
        },
        WalletBalance {
            asset: base.to_owned(),
            amount: format!("{base_pos}"),
            kind: "position".into(),
        },
    ])
}
