//! Order accounting and REST conventions shared by Binance and Based.
use crate::worker::{Stamp, now_timestamp_ns};
use monte_core::{InternalOrderId, Timestamp};
use monte_execution::ExecutionError;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};

pub(crate) mod held;
pub(crate) mod order;
pub(crate) mod sweep;

#[derive(Clone, Debug)]
pub(crate) struct RestOrderStatus {
    pub(crate) order_id: u64,
    pub(crate) status: String,
    pub(crate) update_time_ms: Option<u64>,
    pub(crate) orig_qty: Option<String>,
    pub(crate) price: Option<String>,
    pub(crate) executed: u64,
}

impl RestOrderStatus {
    fn ends_order(&self) -> bool {
        matches!(
            self.status.as_str(),
            "FILLED" | "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH"
        )
    }

    pub(crate) fn parse(row: &Value, client: &str, step: f64) -> Result<Self, String> {
        if row["clientOrderId"].as_str() != Some(client) {
            return Err("order query returned a different client order ID".into());
        }
        // Rounding an off-grid quantity down could hide a missing fill.
        let value = row["executedQty"]
            .as_str()
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| format!("invalid executedQty: {row}"))?;
        Ok(Self {
            order_id: row["orderId"].as_u64().ok_or("missing orderId")?,
            status: row["status"].as_str().ok_or("missing status")?.to_owned(),
            update_time_ms: row["updateTime"].as_u64().or_else(|| row["time"].as_u64()),
            orig_qty: row["origQty"].as_str().map(str::to_owned),
            price: row["price"].as_str().map(str::to_owned),
            executed: crate::recovery::driver::size(value, step)
                .map_err(|error| error.to_string())?,
        })
    }

    /// A stale REST report must not override a larger terminal stream total.
    pub(crate) fn reconciled(&self, filled: u64, reported: u64) -> bool {
        self.executed == filled && filled >= reported
    }
}

pub(crate) enum Listing {
    Spot,
    BasedSpot,
    Perp,
}

pub(crate) struct TradingFilters {
    pub tick_size: String,
    pub step_size: String,
    pub min_qty: Option<String>,
    pub min_notional: Option<String>,
}

pub(crate) fn trading_filters(
    venue: &str,
    symbol: &str,
    filters: &[Value],
    listing: Listing,
) -> Result<TradingFilters, String> {
    let field = |kind: &str, name: &str| {
        filters
            .iter()
            .find(|filter| filter["filterType"] == kind)
            .and_then(|filter| filter[name].as_str())
            .map(str::to_owned)
    };
    let required = |kind: &str, name: &str| {
        field(kind, name).ok_or_else(|| format!("{venue} {symbol} has no {kind} {name}"))
    };
    let spot = || field("NOTIONAL", "minNotional").or_else(|| field("MIN_NOTIONAL", "minNotional"));
    let notional = || field("MIN_NOTIONAL", "notional");
    Ok(TradingFilters {
        tick_size: required("PRICE_FILTER", "tickSize")?,
        step_size: required("LOT_SIZE", "stepSize")?,
        min_qty: field("LOT_SIZE", "minQty"),
        min_notional: match listing {
            Listing::Spot => spot(),
            Listing::BasedSpot => spot().or_else(notional),
            Listing::Perp => notional().or_else(|| field("MIN_NOTIONAL", "minNotional")),
        },
    })
}

#[derive(Default)]
pub(crate) struct ServerClock(AtomicI64);

impl ServerClock {
    fn local_now_ms() -> u64 {
        now_timestamp_ns() / 1_000_000
    }

    pub(crate) fn now_ms(&self) -> u64 {
        Self::local_now_ms().saturating_add_signed(self.0.load(Ordering::Relaxed))
    }

    /// Measure the offset at the midpoint of the server time request.
    pub(crate) async fn sync(
        &self,
        client: &reqwest::Client,
        venue: &str,
        base_url: &str,
        path: &str,
    ) -> Result<i64, String> {
        let url = format!("{base_url}{path}");
        let t0 = Self::local_now_ms();
        let resp = client
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("{venue} {path}: {}", e.without_url()))?;
        let t1 = Self::local_now_ms();
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| format!("{venue} {path} body: {e}"))?;
        if !status.is_success() {
            return Err(format!("{venue} {path} refused ({status}): {text}"));
        }
        let json: Value =
            serde_json::from_str(&text).map_err(|e| format!("{venue} {path} JSON: {e}"))?;
        let server_ms = json["serverTime"]
            .as_u64()
            .ok_or_else(|| format!("{venue} {path} missing serverTime: {json}"))?;
        let midpoint = t0 + (t1.saturating_sub(t0)) / 2;
        let offset =
            (server_ms as i128 - midpoint as i128).clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        self.0.store(offset, Ordering::Relaxed);
        Ok(offset)
    }
}

/// Normalized fill fields shared by stream events and REST recovery trades.
pub(crate) struct FillInput<'a> {
    pub(crate) internal_order_id: &'a InternalOrderId,
    pub(crate) order_id: u64,
    pub(crate) trade_id: u64,
    pub(crate) price: f64,
    pub(crate) qty_str: &'a str,
    pub(crate) commission: f64,
    pub(crate) commission_asset: Option<&'a str>,
    pub(crate) is_maker: bool,
    pub(crate) report: Option<(u64, bool)>,
    pub(crate) stamp: Stamp,
}

#[derive(Clone, Debug)]
pub(crate) struct RestTrade {
    pub(crate) trade_id: u64,
    pub(crate) order_id: u64,
    pub(crate) price: f64,
    pub(crate) qty_str: String,
    pub(crate) commission: f64,
    pub(crate) commission_asset: Option<String>,
    pub(crate) is_maker: bool,
    pub(crate) time_ms: u64,
}

impl RestTrade {
    /// Check against the current order state for each row. Applying a fill
    /// can mark its ID seen before the next row of the same page.
    pub(crate) fn recovery_order(
        &self,
        venue: &str,
        seen: &HashSet<u64>,
        orders: &HashMap<u64, InternalOrderId>,
    ) -> Result<Option<InternalOrderId>, ExecutionError> {
        if seen.contains(&self.trade_id) {
            return Ok(None);
        }
        let internal_order_id = orders.get(&self.order_id).cloned().ok_or_else(|| {
            ExecutionError::new(format!(
                "{venue} recovery found a fill (tradeId={}, orderId={}) for an order this strategy did not place",
                self.trade_id, self.order_id
            ))
        })?;
        Ok(Some(internal_order_id))
    }

    pub(crate) fn fill<'a>(
        &'a self,
        internal_order_id: &'a InternalOrderId,
        now_ns: Timestamp,
    ) -> FillInput<'a> {
        FillInput {
            internal_order_id,
            order_id: self.order_id,
            trade_id: self.trade_id,
            price: self.price,
            qty_str: &self.qty_str,
            commission: self.commission,
            commission_asset: self.commission_asset.as_deref(),
            is_maker: self.is_maker,
            report: None,
            stamp: Stamp::from_ms(Some(self.time_ms), now_ns),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn recovery_rejects_bad_identity_or_quantity_and_respects_stream_totals() {
        let mut row =
            json!({"clientOrderId":"a","orderId":1,"status":"CANCELED","executedQty":"0.002"});
        let status = RestOrderStatus::parse(&row, "a", 0.001).unwrap();
        assert!(status.reconciled(2, 0));
        assert!(!status.reconciled(2, 3));
        assert!(!status.reconciled(1, 0));
        assert!(RestOrderStatus::parse(&row, "b", 0.001).is_err());
        for invalid in [json!(null), json!("NaN"), json!("-0.001"), json!("0.0001")] {
            row["executedQty"] = invalid;
            assert!(RestOrderStatus::parse(&row, "a", 0.001).is_err());
        }
    }

    #[test]
    fn only_based_spot_accepts_the_perp_notional_fallback_on_spot() {
        let filters = [
            json!({"filterType": "PRICE_FILTER", "tickSize": "0.1"}),
            json!({"filterType": "LOT_SIZE", "stepSize": "1"}),
            json!({"filterType": "MIN_NOTIONAL", "notional": "5"}),
        ];
        let minimum = |listing| {
            trading_filters("test", "TEST", &filters, listing)
                .unwrap()
                .min_notional
        };
        assert_eq!(minimum(Listing::Spot), None);
        assert_eq!(minimum(Listing::BasedSpot).as_deref(), Some("5"));
        assert_eq!(minimum(Listing::Perp).as_deref(), Some("5"));
    }
}
