//! QFEX order-entry wire types, market-rule validation, and reject classification.

use crate::qfex::MarketDefinition;
use crate::units::DecimalStep;
use crate::worker::VenueEvent;
use monte_core::{InstrumentId, Side, Timestamp};
use monte_execution::{OrderEvent, RejectReason};
use serde::Deserialize;
use serde_json::Value;

/// Parsed QFEX market rules for local pre-send validation.
#[derive(Clone, Debug)]
pub struct QfexMarketRules {
    pub instrument: InstrumentId,
    pub venue_symbol: String,
    pub price_tick: DecimalStep,
    pub quantity_step: DecimalStep,
    pub min_quantity_lots: Option<u64>,
    pub max_quantity_lots: Option<u64>,
}

impl QfexMarketRules {
    pub fn from_definition(def: &MarketDefinition) -> Result<Self, String> {
        let price_tick = DecimalStep::parse(&def.price_tick, "QFEX", "tick_size")?;
        let quantity_step = DecimalStep::parse(&def.quantity_step, "QFEX", "lot_size")?;
        let min_quantity_lots = def
            .min_quantity
            .as_deref()
            .map(|s| quantity_step.parse_units_ceil(s))
            .transpose()?;
        let max_quantity_lots = def
            .max_quantity
            .as_deref()
            .map(|s| quantity_step.parse_units(s))
            .transpose()?;
        Ok(Self {
            instrument: InstrumentId::from(def.instrument.as_str()),
            venue_symbol: def.venue_symbol.clone(),
            price_tick,
            quantity_step,
            min_quantity_lots,
            max_quantity_lots,
        })
    }

    pub fn validate_price(&self, price: f64) -> Result<Value, RejectReason> {
        let (_, text) = self
            .price_tick
            .quantize_positive(price, "price")
            .map_err(RejectReason::InvalidPrice)?;
        json_number_from_decimal(&text).map_err(RejectReason::InvalidPrice)
    }

    pub fn validate_quantity(&self, qty: f64) -> Result<(u64, Value), RejectReason> {
        let (lots, text) = self
            .quantity_step
            .quantize_positive(qty, "quantity")
            .map_err(RejectReason::InvalidSize)?;
        if let Some(min_lots) = self.min_quantity_lots
            && lots < min_lots
        {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {text} is below QFEX min_quantity {}",
                self.quantity_step.format_units(min_lots)
            )));
        }
        if let Some(max_lots) = self.max_quantity_lots
            && lots > max_lots
        {
            return Err(RejectReason::InvalidSize(format!(
                "quantity {text} exceeds QFEX max_quantity {}",
                self.quantity_step.format_units(max_lots)
            )));
        }
        let num = json_number_from_decimal(&text).map_err(RejectReason::InvalidSize)?;
        Ok((lots, num))
    }

    /// Convert a signed floating-point position (from `/user/positions`) into
    /// exact integer lots.
    pub fn signed_position_to_lots(&self, position: f64) -> Result<i128, String> {
        if !position.is_finite() {
            return Err(format!("non-finite QFEX position {position}"));
        }
        if position == 0.0 {
            return Ok(0);
        }
        let sign: i128 = if position < 0.0 { -1 } else { 1 };
        let abs_str = format!("{:.12}", position.abs());
        let trimmed = abs_str.trim_end_matches('0').trim_end_matches('.');
        if trimmed.is_empty() {
            return Ok(0);
        }
        let lots = self
            .quantity_step
            .parse_units(trimmed)
            .map_err(|err| format!("QFEX position {position} off lot grid: {err}"))?;
        Ok(sign * i128::from(lots))
    }

    /// Convert a positive fill quantity into integer lots.
    pub fn fill_quantity_to_lots(&self, quantity: f64) -> Result<u64, String> {
        if !quantity.is_finite() || quantity <= 0.0 {
            return Err(format!("invalid QFEX fill quantity {quantity}"));
        }
        let abs_str = format!("{quantity:.12}");
        let trimmed = abs_str.trim_end_matches('0').trim_end_matches('.');
        self.quantity_step
            .parse_units(trimmed)
            .map_err(|err| format!("QFEX fill quantity {quantity} off lot grid: {err}"))
    }

    pub fn format_signed_lots(&self, lots: i128) -> String {
        self.quantity_step.format_signed_units(lots)
    }
}

pub(super) fn json_number_from_decimal(text: &str) -> Result<Value, String> {
    serde_json::from_str::<Value>(text)
        .ok()
        .filter(Value::is_number)
        .ok_or_else(|| format!("cannot encode {text:?} as JSON number"))
}

/// Wire `order_response` payload from QFEX Trade WebSocket.
#[allow(dead_code)]
#[derive(Clone, Debug, Deserialize)]
pub struct QfexOrderResponse {
    #[serde(default)]
    pub order_id: Option<String>,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub quantity: Option<f64>,
    #[serde(default)]
    pub quantity_remaining: Option<f64>,
    #[serde(default)]
    pub price: Option<f64>,
    #[serde(default)]
    pub side: Option<String>,
    #[serde(default, rename = "type")]
    pub order_type: Option<String>,
    #[serde(default)]
    pub time_in_force: Option<String>,
    #[serde(default)]
    pub reduce_only: Option<bool>,
    #[serde(default)]
    pub order_origin: Option<String>,
    #[serde(default)]
    pub update_time: Option<f64>,
    #[serde(default)]
    pub trade_id: Option<String>,
}

/// Wire `fill_response` payload from QFEX Trade WebSocket.
#[derive(Clone, Debug, Deserialize)]
pub struct QfexFillResponse {
    pub trade_id: String,
    #[serde(default)]
    pub order_id: Option<String>,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub symbol: Option<String>,
    pub price: f64,
    pub quantity: f64,
    pub side: String,
    #[serde(default)]
    pub aggressor_side: Option<String>,
    #[serde(default)]
    pub fee: f64,
    #[serde(default)]
    pub order_type: Option<String>,
    #[serde(default)]
    pub remaining_quantity: Option<f64>,
    #[serde(default)]
    pub execution_type: Option<String>,
    #[serde(default)]
    pub timestamp: Option<f64>,
}

/// Wire `user_trades_response` entry (from `get_user_trades` during recovery).
#[derive(Clone, Debug, Deserialize)]
pub struct QfexUserTrade {
    pub trade_id: String,
    #[serde(default)]
    pub symbol: Option<String>,
    pub price: f64,
    pub quantity: f64,
    pub side: String,
    #[serde(default)]
    pub aggressor_side: Option<String>,
    #[serde(default)]
    pub order_id: Option<String>,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub fee: f64,
    #[serde(default)]
    pub order_type: Option<String>,
    #[serde(default)]
    pub execution_type: Option<String>,
    #[serde(default)]
    pub timestamp: Option<f64>,
}

/// Wire `err` envelope from QFEX Trade WebSocket.
#[derive(Clone, Debug, Deserialize)]
pub struct QfexErrResponse {
    pub error_code: String,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub incoming_message: Option<Value>,
}

/// Convert QFEX's fractional Unix seconds (`update_time` or `timestamp`) to
/// integer nanoseconds, if finite and positive.
pub fn unix_secs_to_ns(secs: Option<f64>) -> Option<Timestamp> {
    let s = secs?;
    if !s.is_finite() || s <= 0.0 {
        return None;
    }
    let ns = (s * 1_000_000_000.0).round();
    if !ns.is_finite() || ns <= 0.0 || ns >= i64::MAX as f64 {
        return None;
    }
    Some(ns as Timestamp)
}

pub(super) fn stamped_event(
    venue_ts: Option<Timestamp>,
    local_ts: Timestamp,
    mut event: OrderEvent,
) -> VenueEvent {
    match venue_ts {
        Some(ts) => {
            event.set_timestamp(ts);
            VenueEvent::venue(event)
        }
        None => {
            event.set_timestamp(local_ts);
            VenueEvent::local(event)
        }
    }
}

/// Map a QFEX `OrderStatus` rejection code to a specific [`RejectReason`].
pub fn classify_order_status_reject(status: &str) -> RejectReason {
    let text = status.to_string();
    match status {
        "INVALID_PRICE"
        | "PRICE_LESS_THAN_MIN_PRICE"
        | "PRICE_GREATER_THAN_MAX_PRICE"
        | "INVALID_TICK_SIZE_PRECISION_PRICE"
        | "REJECTED_GREATER_THAN_MAX_PRICE_BAND"
        | "REJECTED_LESS_THAN_MIN_PRICE_BAND"
        | "INVALID_TAKE_PROFIT_PRICE"
        | "INVALID_STOP_LOSS_PRICE" => RejectReason::InvalidPrice(text),

        "INVALID_QUANTITY"
        | "INVALID_TICK_SIZE_PRECISION_QUANTITY"
        | "QUANTITY_LESS_THAN_MIN_QUANTITY"
        | "QUANTITY_GREATER_THAN_MAX_QUANTITY" => RejectReason::InvalidSize(text),

        "REJECTED_LESS_THAN_MIN_NOTIONAL" => RejectReason::BelowMinimumValue(text),

        "INVALID_ORDER_TYPE"
        | "BAD_SYMBOL"
        | "INVALID_TIME_IN_FORCE"
        | "INVALID_CLIENT_ORDER_ID"
        | "REJECTED_MUST_CHANGE_VALUE_MODIFY"
        | "NO_CHANGE_NO_UPDATE" => RejectReason::InvalidOrder(text),

        "CANNOT_MODIFY_ALO_WOULD_CROSS" => RejectReason::PostOnlyWouldCross(text),

        "NO_SUCH_ORDER" | "NOT_FOUND" | "CANNOT_MODIFY_NO_SUCH_ORDER" => {
            RejectReason::OrderNotLive(text)
        }

        "RATE_LIMITED" => RejectReason::RateLimited(text),

        _ => RejectReason::VenueError(text),
    }
}

/// Map a QFEX WebSocket `ErrResponse` to a specific [`RejectReason`].
pub fn classify_err_response(err: &QfexErrResponse) -> RejectReason {
    let text = match &err.message {
        Some(msg) if !msg.is_empty() => format!("{}: {msg}", err.error_code),
        _ => err.error_code.clone(),
    };
    match err.error_code.as_str() {
        "RateLimited" => RejectReason::RateLimited(text),
        "InvalidParameter" | "InvalidOrder" | "InvalidOrderId" | "InvalidJSONFormat" => {
            RejectReason::InvalidOrder(text)
        }
        _ => RejectReason::VenueError(text),
    }
}

pub(super) fn side_to_wire(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

pub(super) fn parse_wire_side(raw: &str) -> Option<Side> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "BUY" => Some(Side::Buy),
        "SELL" => Some(Side::Sell),
        _ => None,
    }
}

pub(super) fn is_modify_reject_status(status: &str) -> bool {
    matches!(
        status,
        "CANNOT_MODIFY_NO_SUCH_ORDER"
            | "CANNOT_MODIFY_PARTIAL_FILL"
            | "CANNOT_MODIFY_ALO_WOULD_CROSS"
            | "REJECTED_MUST_CHANGE_VALUE_MODIFY"
            | "NO_CHANGE_NO_UPDATE"
    )
}
