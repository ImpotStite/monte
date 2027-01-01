//! Linear Kraken Futures perpetuals. Inverse and dated contracts have different units.
pub use crate::kraken::MarketDefinition;
use crate::kraken::VENUE;
pub use crate::kraken::live::futures::{balances, connect_live};
use serde::Deserialize;

pub const REST: &str = "https://futures.kraken.com/derivatives/api/v3";

#[derive(Deserialize)]
pub struct Instruments {
    instruments: Vec<Product>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Product {
    symbol: String,
    #[serde(rename = "type")]
    kind: String,
    tick_size: f64,
    maker_protection_millis: Option<u64>,
    contract_size: f64,
    tradeable: bool,
    suspended: bool,
    is_expired: bool,
    contract_value_trade_precision: Option<i32>,
    base: String,
    quote: String,
}
impl Instruments {
    pub fn resolve(&self, id: &str) -> Result<MarketDefinition, String> {
        let p = self
            .instruments
            .iter()
            .find(|p| p.symbol == id)
            .ok_or_else(|| format!("unknown product {id}"))?;
        let precision = p.contract_value_trade_precision.unwrap_or(-1);
        if !id.starts_with("PF_")
            || p.kind != "flexible_futures"
            || p.contract_size != 1.
            || !p.tradeable
            || p.suspended
            || p.is_expired
            || !(0..=12).contains(&precision)
            || p.tick_size <= 0.
            || p.quote != "USD"
            || p.base.is_empty()
            || !p.base.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return Err(format!("unsupported or inactive linear perpetual {id}"));
        }
        let tick = p.tick_size.to_string();
        Ok(MarketDefinition {
            schema_version: 1,
            instrument: format!("{VENUE}.{}USDP", p.base.to_ascii_uppercase()),
            pair: id.into(),
            kind: "perp".into(),
            base: p.base.clone(),
            quote: p.quote.clone(),
            price_precision: tick.split_once('.').map_or(0, |(_, d)| d.len() as u32),
            qty_precision: precision as u32,
            min_base_amount: Some((1. / 10f64.powi(precision)).to_string()),
            min_quote_amount: None,
            tick_size: Some(tick),
            maker_protection_millis: p.maker_protection_millis,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn kraken_futures_names_and_sizes_linear_contracts() {
        for (symbol, base, tick, precision, expected, minimum) in [
            ("PF_XBTUSD", "BTC", 1., 4, "KRAKEN.BTCUSDP", "0.0001"),
            ("PF_MONUSD", "MON", 0.00001, 0, "KRAKEN.MONUSDP", "1"),
            ("PF_ETHUSD", "ETH", 0.1, 3, "KRAKEN.ETHUSDP", "0.001"),
        ] {
            let row = json!({"symbol":symbol,"base":base,"quote":"USD","type":"flexible_futures","tickSize":tick,"contractSize":1,"tradeable":true,"isExpired":false,"suspended":false,"contractValueTradePrecision":precision});
            let resolve = |product: serde_json::Value| {
                let products: Instruments =
                    serde_json::from_value(json!({"instruments":[product]})).unwrap();
                products.resolve(symbol)
            };
            let d = resolve(row.clone()).unwrap();
            assert_eq!(d.maker_protection_millis, None);
            let mut protected = row.clone();
            protected["makerProtectionMillis"] = json!(20);
            assert_eq!(
                resolve(protected).unwrap().maker_protection_millis,
                Some(20)
            );
            assert_eq!(d.instrument, expected);
            assert_eq!(d.min_base_amount.as_deref(), Some(minimum));
            assert_eq!(d.tick_size.unwrap(), tick.to_string());
            for (field, value) in [
                ("type", json!("inverse_futures")),
                ("contractSize", json!(10)),
                ("contractValueTradePrecision", json!(-3)),
                ("suspended", json!(true)),
                ("isExpired", json!(true)),
            ] {
                let mut bad = row.clone();
                bad[field] = value;
                assert!(resolve(bad).is_err());
            }
        }
    }
}
