//! HelloTrade instrument metadata, as the market-data `instruments` channel
//! sends it, and the units orders are written in.

use crate::units::{decimal_text, to_raw};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Instrument attributes as typed values; decimal strings are decoded once on
/// ingest. The recorder archives these; order entry sizes orders from them.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Instrument {
    pub id: i64,
    pub activity_status: String,
    pub quote_currency: String,
    pub price_precision: i32,
    pub quantity_precision: i32,
    pub min_quantity: Option<f64>,
    pub max_quantity: Option<f64>,
    pub quantity_increment: Option<f64>,
    pub max_order_value: Option<f64>,
    pub max_depth: Option<f64>,
    pub funding_max: Option<f64>,
    pub funding_min: Option<f64>,
    pub interest_rate: Option<f64>,
    pub max_leverage: Option<f64>,
    pub stork_mark: Option<String>,
    pub stork_index: Option<String>,
}

impl Instrument {
    pub fn parse(data: &Value) -> Result<Self, String> {
        let string = |key: &str| -> Result<String, String> {
            Ok(data[key]
                .as_str()
                .ok_or_else(|| format!("missing {key}"))?
                .into())
        };
        let int = |key: &str| -> Result<i64, String> {
            data[key].as_i64().ok_or_else(|| format!("missing {key}"))
        };
        let precision = |key: &str| -> Result<i32, String> {
            int(key)?
                .try_into()
                .map_err(|_| format!("{key} out of range"))
        };
        Ok(Self {
            id: int("id")?,
            activity_status: string("activityStatus")?,
            quote_currency: string("quoteCurrency")?,
            price_precision: precision("pricePrecision")?,
            quantity_precision: precision("quantityPrecision")?,
            min_quantity: number(data, "minQuantity")?,
            max_quantity: number(data, "maxQuantity")?,
            quantity_increment: number(data, "quantityIncrement")?,
            max_order_value: number(data, "maxOrderValue")?,
            max_depth: number(data, "maxDepth")?,
            funding_max: number(data, "fundingMax")?,
            funding_min: number(data, "fundingMin")?,
            interest_rate: number(data, "interestRate")?,
            max_leverage: number(data, "maxLeverage")?,
            stork_mark: data["storkMark"].as_str().map(str::to_owned),
            stork_index: data["storkIndex"].as_str().map(str::to_owned),
        })
    }
}

fn number(data: &Value, key: &str) -> Result<Option<f64>, String> {
    if data[key].is_null() {
        return Ok(None);
    }
    let value = if let Some(text) = data[key].as_str() {
        text.parse::<f64>()
            .map_err(|error| format!("invalid {key}: {error}"))?
    } else {
        data[key].as_f64().ok_or_else(|| format!("invalid {key}"))?
    };
    if !value.is_finite() {
        return Err(format!("non-finite {key}"));
    }
    Ok(Some(value))
}

/// Decimals of the price every signed order carries.
const SIGNED_PRICE_DECIMALS: u32 = 18;

/// How one instrument's orders are written: decimal strings in the request,
/// integers in the signed payload (quantity at the instrument's precision,
/// price at 18 decimals). The two come from one integer, so they always agree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OrderUnits {
    /// The numeric ID orders sign as `market`.
    pub market: u32,
    /// The symbol requests name, e.g. `BTC`.
    pub native_id: String,
    price_decimals: u32,
    pub(super) quantity_decimals: u32,
    min_quantity: u64,
    quantity_increment: u64,
}

impl OrderUnits {
    pub(crate) fn new(native_id: &str, instrument: &Instrument) -> Result<Self, String> {
        if native_id.is_empty()
            || !native_id
                .bytes()
                .all(|b| b.is_ascii_graphic() && b != b'"' && b != b'\\')
        {
            return Err(format!(
                "HelloTrade native_id {native_id:?} is not a plain ASCII symbol"
            ));
        }
        if instrument.activity_status != "ACTIVE" {
            return Err(format!(
                "HelloTrade {native_id} is {}, not ACTIVE",
                instrument.activity_status
            ));
        }
        let market = u32::try_from(instrument.id).map_err(|_| {
            format!(
                "HelloTrade {native_id} id {} is not a uint32",
                instrument.id
            )
        })?;
        let decimals = |value: i32, field: &str| {
            u32::try_from(value)
                .ok()
                .filter(|decimals| *decimals <= SIGNED_PRICE_DECIMALS)
                .ok_or_else(|| format!("HelloTrade {native_id} {field} {value} is out of range"))
        };
        let price_decimals = decimals(instrument.price_precision, "pricePrecision")?;
        let quantity_decimals = decimals(instrument.quantity_precision, "quantityPrecision")?;
        let step = |value: Option<f64>, field: &str| -> Result<u64, String> {
            let Some(value) = value else {
                return Ok(1);
            };
            let raw = to_raw(value, quantity_decimals)
                .map_err(|error| format!("HelloTrade {native_id} {field}: {error}"))?;
            u64::try_from(raw.max(1))
                .map_err(|_| format!("HelloTrade {native_id} {field} {value} is out of range"))
        };
        Ok(Self {
            market,
            native_id: native_id.to_owned(),
            price_decimals,
            quantity_decimals,
            min_quantity: step(instrument.min_quantity, "minQuantity")?,
            quantity_increment: step(instrument.quantity_increment, "quantityIncrement")?,
        })
    }

    /// `price` in units of the instrument's price precision.
    pub(crate) fn price(&self, price: f64) -> Result<u128, String> {
        let raw = to_raw(price, self.price_decimals)
            .map_err(|error| format!("price {price}: {error}"))?;
        if raw == 0 {
            return Err(format!("price {price} must be positive"));
        }
        Ok(raw)
    }

    /// `quantity` in units of the instrument's quantity precision.
    pub(crate) fn quantity(&self, quantity: f64) -> Result<u64, String> {
        let raw = to_raw(quantity, self.quantity_decimals)
            .map_err(|error| format!("quantity {quantity}: {error}"))?;
        let raw = u64::try_from(raw).map_err(|_| format!("quantity {quantity} is too large"))?;
        if raw < self.min_quantity {
            return Err(format!(
                "quantity {quantity} is below the minimum {}",
                self.quantity_text(self.min_quantity)
            ));
        }
        if !raw.is_multiple_of(self.quantity_increment) {
            return Err(format!(
                "quantity {quantity} is not a multiple of {}",
                self.quantity_text(self.quantity_increment)
            ));
        }
        Ok(raw)
    }

    /// A quantity the venue reports, e.g. a fill or a position, in units of
    /// the instrument's quantity precision. Unlike [`Self::quantity`], this
    /// checks no order limits: the venue already applied them.
    pub(crate) fn reported_quantity(&self, text: &str) -> Result<u64, String> {
        let value = text
            .parse::<f64>()
            .map_err(|error| format!("quantity {text:?}: {error}"))?;
        let raw = to_raw(value, self.quantity_decimals)
            .map_err(|error| format!("quantity {text}: {error}"))?;
        u64::try_from(raw).map_err(|_| format!("quantity {text} is too large"))
    }

    pub(crate) fn price_text(&self, raw: u128) -> String {
        decimal_text(raw, self.price_decimals)
    }

    /// The 18-decimal price an order signs.
    pub(crate) fn signed_price(&self, raw: u128) -> u128 {
        raw * 10u128.pow(SIGNED_PRICE_DECIMALS - self.price_decimals)
    }

    pub(crate) fn quantity_text(&self, raw: u64) -> String {
        decimal_text(u128::from(raw), self.quantity_decimals)
    }

    /// Every price the strategy quotes is a multiple of `tick_size`, so the
    /// tick itself has to land on the venue's price grid.
    pub(crate) fn check_tick_size(&self, tick_size: f64) -> Result<(), String> {
        self.price(tick_size).map(|_| ()).map_err(|error| {
            format!(
                "tick_size {tick_size} is not on HelloTrade {}'s price grid of {} decimals ({error})",
                self.native_id, self.price_decimals
            )
        })
    }
}
