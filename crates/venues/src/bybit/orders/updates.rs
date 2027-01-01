//! Private WebSocket `order` / `execution` stream handling, fee currency
//! conversion, error code classification, and REST response parsers.

use super::{BybitOrders, QueuedCancel};
use crate::bybit::Category;
use crate::recovery::live::Execution;
use crate::worker::{Stamp, VenueEvent};
use monte_core::{InternalOrderId, Side, Timestamp};
use monte_execution::{ExecutionError, FillLiquidity, FundingPayment, RejectReason};
use serde_json::Value;

impl BybitOrders {
    /// Handle a Private WS JSON message (`order.*`, `execution.*`, `pong`).
    pub(crate) fn on_private_message(
        &mut self,
        message: &Value,
        now: Timestamp,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let Some(topic) = message["topic"].as_str() else {
            return Ok(Vec::new());
        };
        let Some(data) = message["data"].as_array() else {
            return Ok(Vec::new());
        };
        let mut events = Vec::new();
        if topic == "order" || topic.starts_with("order.") {
            for item in data {
                self.apply_order_update(item, now, &mut events)?;
            }
        } else if topic == "execution" || topic.starts_with("execution.") {
            for item in data {
                self.apply_execution(item, now, &mut events)?;
            }
        }
        Ok(events)
    }

    /// Apply one Bybit `order` record (from Private WS or REST recovery).
    pub(crate) fn apply_order_update(
        &mut self,
        item: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if !self.matches_market(item) {
            return Ok(());
        }
        let order_id = non_empty_str(&item["orderId"]);
        let order_link_id = non_empty_str(&item["orderLinkId"]);
        let status = item["orderStatus"].as_str().unwrap_or("");
        let cancel_type = item["cancelType"].as_str().unwrap_or("");
        let reject_reason = item["rejectReason"].as_str().unwrap_or("");
        let stamp = Stamp::from_ms(parse_u64_field(&item["updatedTime"]), now);
        let active = matches!(status, "New" | "PartiallyFilled" | "Untriggered");
        let qty_step = self.units.qty_step.value();
        let cumulative = || match non_empty_str(&item["cumExecQty"]) {
            Some(text) => crate::recovery::driver::size(
                text.parse()
                    .map_err(|_| ExecutionError::new("invalid Bybit cumExecQty"))?,
                qty_step,
            ),
            None if active || status == "Rejected" => Ok(0),
            None => Err(ExecutionError::new("missing Bybit terminal cumExecQty")),
        };
        let Some(internal_order_id) = self.lookup_order(order_link_id, order_id) else {
            if let Some(closed) = order_link_id
                .and_then(|id| self.recently_closed.get(id))
                .or_else(|| order_id.and_then(|id| self.recently_closed.get(id)))
            {
                return closed.check(active, cumulative()?, stamp);
            }
            return Err(ExecutionError::new(format!(
                "Bybit order update for unknown order (orderId={order_id:?}, orderLinkId={order_link_id:?})"
            )));
        };
        if let Some(order_id) = order_id {
            self.bind_order_id(&internal_order_id, order_id)?;
        }
        let stamp = Stamp::from_ms(
            parse_u64_field(&item["updatedTime"]).or_else(|| parse_u64_field(&item["createdTime"])),
            now,
        );

        if is_liquidation_cancel(cancel_type) {
            return Err(ExecutionError::new(format!(
                "Bybit cancelled order {} due to liquidation/ADL ({cancel_type})",
                internal_order_id
            )));
        }

        let Some(order) = self.orders.get_mut(&internal_order_id) else {
            return Ok(());
        };
        let accepted = order.live.accepted();
        let client = &order.order_link_id;
        match status {
            "New"
            | "PartiallyFilled"
            | "Filled"
            | "Cancelled"
            | "PartiallyFilledCanceled"
            | "Deactivated" => {
                let cumulative = cumulative()?;
                if !active
                    && !accepted
                    && cumulative == 0
                    && reject_reason == "EC_PostOnlyWillTakeLiquidity"
                {
                    order.live.reject(
                        RejectReason::PostOnlyWouldCross(reject_reason.to_owned()),
                        stamp,
                        events,
                    )?;
                } else {
                    let acknowledge = active || cumulative > 0 || status == "Filled";
                    order.live.report(
                        client,
                        cumulative,
                        (!active).then_some(stamp),
                        acknowledge.then_some(stamp),
                        events,
                    )?;
                }
                if !active {
                    order.retry_cancel_on_ack = false;
                    self.queued_cancels
                        .retain(|c| c.internal_order_id != internal_order_id);
                }
            }
            "Rejected" if order.live.ioc() && is_ioc_no_fill_reason(reject_reason) => {
                order.live.report(client, 0, Some(stamp), None, events)?;
            }
            "Rejected" => {
                order
                    .live
                    .reject(classify_reject_reason(reject_reason), stamp, events)?
            }
            _ => return Ok(()),
        }
        self.after_update(&internal_order_id);
        Ok(())
    }

    /// Apply one Bybit `execution` record (from Private WS or REST recovery).
    pub(crate) fn apply_execution(
        &mut self,
        item: &Value,
        now: Timestamp,
        events: &mut Vec<VenueEvent>,
    ) -> Result<(), ExecutionError> {
        if !self.matches_market(item) {
            return Ok(());
        }
        let exec_type = item["execType"].as_str().unwrap_or("Trade");
        match exec_type {
            "Funding" => {
                self.apply_funding(item, now);
                return Ok(());
            }
            "BustTrade" | "AdlTrade" | "Delivery" | "Settle" => {
                return Err(ExecutionError::new(format!(
                    "Bybit reported non-strategy execution {exec_type} on {}",
                    self.units.symbol
                )));
            }
            _ => {}
        }
        let Some(exec_id) = non_empty_str(&item["execId"]) else {
            return Err(ExecutionError::new(
                "Bybit execution missing execId".to_owned(),
            ));
        };
        if self.seen_exec_ids.contains(exec_id) {
            return Ok(());
        }

        let order_id = non_empty_str(&item["orderId"]);
        let order_link_id = non_empty_str(&item["orderLinkId"]);
        let Some(internal_order_id) = self.lookup_order(order_link_id, order_id) else {
            return Err(ExecutionError::new(format!(
                "Bybit fill {exec_id} for an order the strategy did not place (orderId={order_id:?}, orderLinkId={order_link_id:?})"
            )));
        };
        if let Some(order_id) = order_id {
            self.bind_order_id(&internal_order_id, order_id)?;
        }

        let price = parse_positive_f64_field(&item["execPrice"], "execPrice")?;
        let quantity = parse_positive_f64_field(&item["execQty"], "execQty")?;
        let raw_fee = parse_f64_or_zero(&item["execFee"]);
        let fee_currency = non_empty_str(&item["feeCurrency"]);
        let fee_rate = non_empty_str(&item["feeRate"]).and_then(|s| s.parse::<f64>().ok());
        let is_maker = item["isMaker"].as_bool();
        let liquidity = match is_maker {
            Some(true) => FillLiquidity::Passive,
            Some(false) => FillLiquidity::Aggressive,
            None => FillLiquidity::Unknown,
        };
        let fallback_side = match self.orders.get(&internal_order_id) {
            Some(order) => order.live.side(),
            None => return Ok(()),
        };
        let side = match item["side"].as_str() {
            Some("Buy") => Side::Buy,
            Some("Sell") => Side::Sell,
            None => fallback_side,
            Some(_) => return Err(ExecutionError::new("invalid Bybit execution side")),
        };

        let (fee_quote, base_fee_deducted) =
            self.compute_fee_quote(side, price, quantity, raw_fee, fee_currency, fee_rate);

        let stamp = Stamp::from_ms(parse_u64_field(&item["execTime"]), now);
        let steps = crate::recovery::driver::size(quantity, self.units.qty_step.value())?;
        let order = self
            .orders
            .get_mut(&internal_order_id)
            .expect("order looked up above");
        order.live.execute(
            &order.order_link_id,
            Execution {
                id: exec_id.to_owned(),
                steps,
                side,
                price,
                quantity,
                liquidity,
                fee_quote,
                at: stamp,
            },
            events,
        )?;
        self.record_exec_id(exec_id);
        match side {
            Side::Buy => self.position_delta += quantity - base_fee_deducted,
            Side::Sell => self.position_delta -= quantity,
        }
        self.after_update(&internal_order_id);
        Ok(())
    }

    /// Funding settled on our position. `execFee` is the amount, positive
    /// when we pay it.
    fn apply_funding(&mut self, item: &Value, now: Timestamp) {
        let paid = non_empty_str(&item["execFee"])
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite());
        let (Some(exec_id), Some(paid)) = (non_empty_str(&item["execId"]), paid) else {
            eprintln!("Bybit funding without a valid execId and execFee, not counted: {item}");
            return;
        };
        if self.record_exec_id(exec_id) {
            self.funding.push(FundingPayment {
                instrument: self.instrument.clone(),
                quote: -paid,
                timestamp: Stamp::from_ms(parse_u64_field(&item["execTime"]), now).timestamp(),
            });
        }
    }

    fn compute_fee_quote(
        &self,
        side: Side,
        price: f64,
        quantity: f64,
        raw_fee: f64,
        fee_currency: Option<&str>,
        fee_rate: Option<f64>,
    ) -> (f64, f64) {
        match self.units.category {
            Category::Linear => (raw_fee, 0.0),
            Category::Spot => match fee_currency {
                Some(coin) if coin.eq_ignore_ascii_case(&self.units.base) => {
                    // Spot Buy fees are typically deducted from the received base coin.
                    let base_deducted = if side == Side::Buy { raw_fee } else { 0.0 };
                    (raw_fee * price, base_deducted)
                }
                Some(coin) if coin.eq_ignore_ascii_case(&self.units.quote) => (raw_fee, 0.0),
                None => {
                    // Without feeCurrency, Bybit UTA charges spot Buy in base and Sell in quote.
                    if side == Side::Buy {
                        (raw_fee * price, raw_fee)
                    } else {
                        (raw_fee, 0.0)
                    }
                }
                Some(_) => {
                    // Fee paid in a third asset (e.g. MNT): approximate in quote via feeRate.
                    let quote_fee = fee_rate
                        .filter(|r| r.is_finite())
                        .map_or(raw_fee, |r| r * price * quantity);
                    (quote_fee, 0.0)
                }
            },
        }
    }

    fn after_update(&mut self, id: &InternalOrderId) {
        let Some(order) = self.orders.get_mut(id) else {
            return;
        };
        if order.live.complete() {
            self.close_order(id);
        } else if order.live.accepted() && std::mem::take(&mut order.retry_cancel_on_ack) {
            self.queued_cancels.push_back(QueuedCancel {
                internal_order_id: id.clone(),
                order_link_id: order.order_link_id.clone(),
                order_id: order.live.venue().map(str::to_owned),
                sent_before_ack: false,
            });
        }
    }

    fn matches_market(&self, item: &Value) -> bool {
        let symbol_ok = item["symbol"]
            .as_str()
            .is_some_and(|s| s == self.units.symbol);
        let category_ok = match item["category"].as_str() {
            Some(cat) => cat == self.units.category.as_str(),
            None => true,
        };
        symbol_ok && category_ok
    }

    fn lookup_order(
        &self,
        order_link_id: Option<&str>,
        order_id: Option<&str>,
    ) -> Option<InternalOrderId> {
        if let Some(link) = order_link_id
            && let Some(id) = self.by_link_id.get(link)
        {
            return Some(id.clone());
        }
        if let Some(oid) = order_id
            && let Some(id) = self.by_order_id.get(oid)
        {
            return Some(id.clone());
        }
        None
    }
}

pub(super) fn bybit_side(side: Side) -> &'static str {
    match side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    }
}

pub(crate) fn non_empty_str(value: &Value) -> Option<&str> {
    value.as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn parse_f64_or_zero(value: &Value) -> f64 {
    non_empty_str(value)
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite())
        .unwrap_or(0.0)
}

fn parse_positive_f64_field(value: &Value, label: &str) -> Result<f64, ExecutionError> {
    let parsed = non_empty_str(value)
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| {
            ExecutionError::new(format!("Bybit execution has invalid {label}: {value}"))
        })?;
    Ok(parsed)
}

pub(super) fn parse_u64_field(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| non_empty_str(value).and_then(|s| s.parse::<u64>().ok()))
}

fn is_liquidation_cancel(cancel_type: &str) -> bool {
    matches!(
        cancel_type,
        "CancelAllBeforeLiq" | "CancelByPrepareLiq" | "CancelAllBeforeAdl" | "CancelByPrepareAdl"
    )
}

fn is_ioc_no_fill_reason(reject_reason: &str) -> bool {
    matches!(
        reject_reason,
        "EC_NoImmediateQtyToFill" | "EC_NoEnoughQtyToFill" | "EC_CancelForNoFullFill"
    )
}

pub(super) fn is_order_not_found_code(code: i64) -> bool {
    // 110001: linear order does not exist / too late to cancel
    // 170213: spot order does not exist
    matches!(code, 110001 | 170213)
}

fn is_rate_limit_code(code: i64) -> bool {
    // 10006: API rate limit; 10018: IP rate limit; 10403: WS IP limit; 10429: system frequency protection
    matches!(code, 10006 | 10018 | 10403 | 10429)
}

pub(super) fn classify_submit_code(code: i64, msg: &str) -> RejectReason {
    let text = format!("Bybit {code}: {msg}");
    if is_rate_limit_code(code) {
        return RejectReason::RateLimited(text);
    }
    match code {
        // Price errors:
        // 110003: linear order price exceeds allowable range
        // 170132/170133/170134: spot price too high / below minimum / too many decimals
        // 170192/170193/170194: spot buy/sell price limit violations
        110003 | 170132 | 170133 | 170134 | 170192 | 170193 | 170194 => {
            RejectReason::InvalidPrice(text)
        }
        // Quantity / size errors:
        // 110017: linear orderQty truncated to zero
        // 170135/170136/170137: spot qty decimals too long / below min / above max
        // 170148: spot market order amount decimal too long
        110017 | 170135 | 170136 | 170137 | 170148 => RejectReason::InvalidSize(text),
        // Minimum notional / value errors:
        // 110094: linear order value below minimum
        // 170140: spot order value below lower limit
        110094 | 170140 => RejectReason::BelowMinimumValue(text),
        // Parameter validation errors: inspect message for price/qty/notional
        10001 => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("price") || lower.contains("tick") {
                RejectReason::InvalidPrice(text)
            } else if lower.contains("qty") || lower.contains("quantity") {
                RejectReason::InvalidSize(text)
            } else if lower.contains("notional") || lower.contains("value") || lower.contains("amt")
            {
                RejectReason::BelowMinimumValue(text)
            } else {
                RejectReason::InvalidOrder(text)
            }
        }
        // Duplicate orderLinkId / clientOrderId:
        // 110072: linear duplicate orderLinkId; 170141: spot duplicate clientOrderId
        110072 | 170141 => RejectReason::InvalidOrder(text),
        _ => RejectReason::VenueError(text),
    }
}

pub(super) fn classify_cancel_code(code: i64, msg: &str) -> RejectReason {
    let text = format!("Bybit {code}: {msg}");
    if is_rate_limit_code(code) {
        return RejectReason::RateLimited(text);
    }
    if is_order_not_found_code(code) {
        return RejectReason::OrderNotLive(text);
    }
    RejectReason::VenueError(text)
}

fn classify_reject_reason(reason: &str) -> RejectReason {
    match reason {
        "EC_PostOnlyWillTakeLiquidity" => RejectReason::PostOnlyWouldCross(reason.to_owned()),
        "EC_LimitOrderInvalidPrice" | "EC_InvalidPriceScale" | "EC_MarketOrderPriceIsNotZero" => {
            RejectReason::InvalidPrice(reason.to_owned())
        }
        "EC_QtyCannotBeZero" | "EC_EcInvalidQty" => RejectReason::InvalidSize(reason.to_owned()),
        "EC_InvalidAmount" | "EC_InvalidBaseValue" => {
            RejectReason::BelowMinimumValue(reason.to_owned())
        }
        "EC_DuplicatedClOrdID"
        | "EC_MissingClOrdID"
        | "EC_UnknownOrderType"
        | "EC_UnknownSide"
        | "EC_UnknownTimeInForce" => RejectReason::InvalidOrder(reason.to_owned()),
        other => RejectReason::VenueError(other.to_owned()),
    }
}

/// Extract `(side, size, position_idx)` rows for `symbol` from a
/// `/v5/position/list` response.
pub(crate) fn linear_position_rows<'a>(
    response: &'a Value,
    symbol: &str,
) -> Result<Vec<(&'a str, &'a str, i64)>, String> {
    let list = response["result"]["list"]
        .as_array()
        .ok_or_else(|| format!("Bybit position/list missing result.list: {response}"))?;
    Ok(list
        .iter()
        .filter(|entry| entry["symbol"].as_str() == Some(symbol))
        .map(|entry| {
            let side = entry["side"].as_str().unwrap_or("");
            let size = non_empty_str(&entry["size"]).unwrap_or("0");
            let position_idx = entry["positionIdx"].as_i64().unwrap_or(0);
            (side, size, position_idx)
        })
        .collect())
}

/// Extract the signed linear position from a `/v5/position/list` response,
/// refusing hedge mode (`positionIdx != 0`).
pub(crate) fn parse_linear_position(response: &Value, symbol: &str) -> Result<f64, String> {
    let mut signed = 0.0;
    for (side, size_str, position_idx) in linear_position_rows(response, symbol)? {
        if position_idx != 0 {
            return Err(format!(
                "Bybit {symbol} is in hedge mode (positionIdx={position_idx}); switch to one-way mode"
            ));
        }
        let size = size_str
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .unwrap_or(0.0);
        if size == 0.0 {
            continue;
        }
        match side {
            "Buy" => signed += size,
            "Sell" => signed -= size,
            "" | "None" => {}
            other => {
                return Err(format!(
                    "Bybit {symbol} position has unknown side {other:?}"
                ));
            }
        }
    }
    Ok(signed)
}

/// Extract one coin's `walletBalance` string from
/// `/v5/account/wallet-balance?accountType=UNIFIED`, defaulting to `"0"`.
pub(crate) fn coin_wallet_balance_str(response: &Value, coin: &str) -> Result<String, String> {
    let accounts = response["result"]["list"]
        .as_array()
        .ok_or_else(|| format!("Bybit wallet-balance missing result.list: {response}"))?;
    if let Some(account) = accounts.first()
        && let Some(coins) = account["coin"].as_array()
    {
        for entry in coins {
            if entry["coin"].as_str() == Some(coin) {
                let text = non_empty_str(&entry["walletBalance"]).unwrap_or("0");
                if !text.parse::<f64>().is_ok_and(f64::is_finite) {
                    return Err(format!("Bybit {coin} balance invalid: {text}"));
                }
                return Ok(text.to_owned());
            }
        }
    }
    Ok("0".to_owned())
}

/// Extract one coin's `walletBalance` as `f64` from
/// `/v5/account/wallet-balance?accountType=UNIFIED`.
pub(crate) fn parse_coin_wallet_balance(response: &Value, coin: &str) -> Result<f64, String> {
    let text = coin_wallet_balance_str(response, coin)?;
    text.parse::<f64>()
        .ok()
        .filter(|v| v.is_finite())
        .ok_or_else(|| format!("Bybit {coin} balance invalid: {text}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_submit_code_pins_linear_and_spot_codes() {
        for code in [10006, 10018, 10403, 10429] {
            assert!(
                matches!(
                    classify_submit_code(code, "rate"),
                    RejectReason::RateLimited(_)
                ),
                "code {code} should map to RateLimited"
            );
        }
        for code in [110003, 170132, 170133, 170134, 170192, 170193, 170194] {
            assert!(
                matches!(
                    classify_submit_code(code, "price"),
                    RejectReason::InvalidPrice(_)
                ),
                "code {code} should map to InvalidPrice"
            );
        }
        for code in [110017, 170135, 170136, 170137, 170148] {
            assert!(
                matches!(
                    classify_submit_code(code, "qty"),
                    RejectReason::InvalidSize(_)
                ),
                "code {code} should map to InvalidSize"
            );
        }
        for code in [110094, 170140] {
            assert!(
                matches!(
                    classify_submit_code(code, "notional"),
                    RejectReason::BelowMinimumValue(_)
                ),
                "code {code} should map to BelowMinimumValue"
            );
        }
        for code in [110072, 170141] {
            assert!(
                matches!(
                    classify_submit_code(code, "dup"),
                    RejectReason::InvalidOrder(_)
                ),
                "code {code} should map to InvalidOrder"
            );
        }
        assert!(matches!(
            classify_submit_code(10001, "invalid tick size"),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            classify_submit_code(10001, "invalid qty step"),
            RejectReason::InvalidSize(_)
        ));
        assert!(matches!(
            classify_submit_code(10001, "min notional not met"),
            RejectReason::BelowMinimumValue(_)
        ));
        assert!(matches!(
            classify_submit_code(10001, "bad param"),
            RejectReason::InvalidOrder(_)
        ));
        assert!(matches!(
            classify_submit_code(110007, "insufficient balance"),
            RejectReason::VenueError(_)
        ));
    }
}
