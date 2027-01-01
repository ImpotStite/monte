//! Wire types shared between the strategy runtime (publisher) and the live
//! viewer (subscriber) on `strategy.<id>.status`.

use crate::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyFeedSnapshot {
    pub instrument: String,
    /// Whether an unseeded or crossed book holds this strategy.
    #[serde(default = "requires_book_by_default")]
    pub requires_book: bool,
    /// Raw feed validity, independent of the strategy's book requirement.
    pub valid: bool,
    /// Its data is arriving too old. A stale feed is also invalid.
    #[serde(default)]
    pub stale: bool,
    /// Its best bid is above its best ask. A crossed feed is also invalid.
    #[serde(default)]
    pub crossed: bool,
    /// It lost messages on the way here and is held for a moment. A gapped
    /// feed is also invalid.
    #[serde(default)]
    pub gapped: bool,
}

fn requires_book_by_default() -> bool {
    true
}

/// A `mode_change` entry of the strategy log: the modes as the status message
/// names them, and why as a stable code.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyModeChange {
    pub from: String,
    pub to: String,
    pub reason: String,
}

/// A `feed_status` entry of the strategy log: whether the feed can be priced
/// against from here on, and if not every reason why: `stale`, `gapped`,
/// `crossed` or `unseeded`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedStatusChange {
    pub valid: bool,
    pub problems: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StrategyPositionSnapshot {
    pub instrument: String,
    pub position: f64,
    #[serde(default)]
    pub starting_position: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StrategyActorSnapshot {
    #[serde(default)]
    pub actor_id: String,
    #[serde(default)]
    pub actor_type: String,
    #[serde(default)]
    pub instrument: String,
    #[serde(default)]
    pub valuation: String,
    #[serde(default)]
    pub fair_value: Option<JsonValue>,
    #[serde(default)]
    pub fair_value_number: Option<f64>,
    #[serde(default)]
    pub fair_value_is_valid: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StrategyOrderSnapshot {
    pub internal_order_id: String,
    pub venue_order_id: Option<String>,
    pub actor_id: String,
    pub instrument: String,
    pub side: String,
    pub order_type: String,
    pub time_in_force: String,
    pub price: f64,
    pub quantity: f64,
    pub remaining_quantity: f64,
    pub filled_quantity: f64,
    pub fee_quote: f64,
    pub status: String,
    pub created_timestamp: Timestamp,
    pub updated_timestamp: Timestamp,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feed_snapshot_defaults_optional_fault_flags_for_legacy_payloads() {
        let feed: StrategyFeedSnapshot =
            serde_json::from_str(r#"{"instrument":"KURU2.MONUSDC","valid":true}"#).unwrap();
        assert_eq!(
            feed,
            StrategyFeedSnapshot {
                instrument: "KURU2.MONUSDC".to_owned(),
                requires_book: true,
                valid: true,
                stale: false,
                crossed: false,
                gapped: false,
            }
        );
    }

    #[test]
    fn telemetry_snapshots_round_trip_json() {
        let feed = StrategyFeedSnapshot {
            instrument: "BINANCE.BTCUSDT".to_owned(),
            requires_book: false,
            valid: false,
            stale: true,
            crossed: false,
            gapped: true,
        };
        assert_eq!(
            serde_json::from_str::<StrategyFeedSnapshot>(&serde_json::to_string(&feed).unwrap())
                .unwrap(),
            feed
        );

        let position = StrategyPositionSnapshot {
            instrument: "BINANCE.BTCUSDT".to_owned(),
            position: -1.5,
            starting_position: 0.25,
        };
        assert_eq!(
            serde_json::from_str::<StrategyPositionSnapshot>(
                &serde_json::to_string(&position).unwrap()
            )
            .unwrap(),
            position
        );

        let order = StrategyOrderSnapshot {
            internal_order_id: "oid-1".to_owned(),
            venue_order_id: Some("vid-9".to_owned()),
            actor_id: "Quoter:q".to_owned(),
            instrument: "BINANCE.BTCUSDT".to_owned(),
            side: "buy".to_owned(),
            order_type: "limit".to_owned(),
            time_in_force: "gtc".to_owned(),
            price: 100_000.5,
            quantity: 0.2,
            remaining_quantity: 0.1,
            filled_quantity: 0.1,
            fee_quote: -0.05,
            status: "partially_filled".to_owned(),
            created_timestamp: 10,
            updated_timestamp: 20,
        };
        assert_eq!(
            serde_json::from_str::<StrategyOrderSnapshot>(&serde_json::to_string(&order).unwrap())
                .unwrap(),
            order
        );

        let actor = StrategyActorSnapshot {
            actor_id: "Quoter:q".to_owned(),
            actor_type: "Quoter".to_owned(),
            instrument: "BINANCE.BTCUSDT".to_owned(),
            valuation: "fair_btc".to_owned(),
            fair_value: Some(serde_json::json!(100_000.5)),
            fair_value_number: Some(100_000.5),
            fair_value_is_valid: true,
        };
        assert_eq!(
            serde_json::from_str::<StrategyActorSnapshot>(&serde_json::to_string(&actor).unwrap())
                .unwrap(),
            actor
        );
    }
}
