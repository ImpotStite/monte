//! What a failed Phoenix transaction means for its orders, and the account
//! state read over REST at startup: the resting orders the shared
//! `resting_at_startup` policy cancels.

use super::wire::{SnapshotResponse, SubaccountSnapshot, parse_u64};
use super::worker::TxSender;
use crate::resting_at_startup::{RestingAtStartup, RestingOrders};
use crate::solana::SolanaError;
use monte_execution::{ExecutionError, RejectReason};
use serde_json::Value;
use std::time::Duration;
use tokio::runtime::Runtime;

/// How long a startup cancel-all may take to land.
const STARTUP_CANCEL_LIMIT: Duration = Duration::from_secs(45);

/// The transaction instruction a transaction error names, from
/// `{"InstructionError": [index, error]}`.
pub(crate) fn failing_instruction(err: &Value) -> Option<usize> {
    err.get("InstructionError")?
        .get(0)?
        .as_u64()
        .and_then(|ix| usize::try_from(ix).ok())
}

/// A Phoenix program error code, from `{"InstructionError": [_, {"Custom": N}]}`.
fn custom_code(err: &Value) -> Option<u64> {
    err.get("InstructionError")?.get(1)?.get("Custom")?.as_u64()
}

/// The reason to refuse the order a transaction error names. The codes are
/// the program's `PhoenixError` values (`rise/rust/ix` diagnostics catalog).
pub(crate) fn reject_reason(err: &Value) -> RejectReason {
    let text = err.to_string();
    let Some(code) = custom_code(err) else {
        return RejectReason::Reverted(format!("Phoenix transaction failed: {text}"));
    };
    let detail = |name: &str| format!("Phoenix {name} ({code})");
    match code {
        24577 => RejectReason::PostOnlyWouldCross(detail("OrderPostOnlyCross")),
        24579 => RejectReason::NoFreeSlot(detail("TooManyLimitOrders")),
        24596 => RejectReason::NoFreeSlot(detail("OrderTraderOrderListTooLong")),
        24586 => RejectReason::NoFreeSlot(detail("OrderBookFull")),
        24580 => RejectReason::InvalidOrder(detail("ReduceOnlyViolation")),
        24584 => RejectReason::InvalidOrder(detail("InvalidPacket")),
        24588 => RejectReason::InvalidOrder(detail("ReduceOnlyIncreaseExposure")),
        24582 => RejectReason::InvalidPrice(detail("PriceOutsideAllowedBand")),
        24589 => RejectReason::InvalidPrice(detail("OutsideExecutionPriceBand")),
        24590 => RejectReason::InvalidPrice(detail("AfterHoursBBOOutsideBand")),
        24591 => RejectReason::InvalidPrice(detail("ZeroPrice")),
        24592 => RejectReason::InvalidSize(detail("ZeroSize")),
        24578 => RejectReason::VenueError(detail("IocMinimumNotMet")),
        24581 => RejectReason::VenueError(detail("OpenInterestCap")),
        24585 => RejectReason::VenueError(detail("SelfTradeAbort")),
        20481..=20486 => RejectReason::VenueError(detail("margin check failed")),
        8449 => RejectReason::VenueError(detail("MarketStateDisallowsAction")),
        8193 => RejectReason::VenueError(detail("ExchangeStateDisallowsAction")),
        16400 | 16401 => RejectReason::VenueError(detail("trader not found")),
        _ => RejectReason::Reverted(format!("Phoenix transaction failed: {text}")),
    }
}

/// The transaction error a node's preflight refusal carries, if it ran the
/// transaction: `data.err` of a `sendTransaction` error.
pub(crate) fn preflight_error(error: &SolanaError) -> Option<&Value> {
    match error {
        SolanaError::Rpc {
            data: Some(data), ..
        } => data.get("err").filter(|err| !err.is_null()),
        _ => None,
    }
}

/// `GET {rest_url}/v1/trader/state/{authority}?traderPdaIndex=N`.
pub(crate) async fn fetch_snapshot(
    http: &reqwest::Client,
    rest_url: &str,
    authority: &str,
    trader_pda_index: u8,
) -> Result<SnapshotResponse, String> {
    let url = format!(
        "{}/v1/trader/state/{authority}?traderPdaIndex={trader_pda_index}",
        rest_url.trim_end_matches('/')
    );
    let response = http
        .get(&url)
        .send()
        .await
        .map_err(|error| format!("Phoenix trader state: {}", error.without_url()))?;
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|error| format!("Phoenix trader state: {}", error.without_url()))?;
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err("Phoenix trader state: rate limited (HTTP 429)".to_string());
    }
    if !status.is_success() {
        return Err(format!("Phoenix trader state refused ({status}): {text}"));
    }
    serde_json::from_str(&text).map_err(|error| format!("Phoenix trader state ({error}): {text}"))
}

/// The subaccount `index` of a trader state read, or why there is none: the
/// trader account was never registered or funded.
pub(crate) fn subaccount(
    response: &SnapshotResponse,
    index: u8,
) -> Result<&SubaccountSnapshot, String> {
    response.snapshot.subaccount(index).ok_or_else(|| {
        format!(
            "the Phoenix trader has no subaccount {index}; register and fund the trader account \
             before trading"
        )
    })
}

/// The account's orders at startup, read over REST, and the cancel-all
/// transaction that clears them.
pub(crate) struct StartupOrders<'a> {
    pub runtime: &'a Runtime,
    pub http: &'a reqwest::Client,
    pub rest_url: &'a str,
    pub authority: String,
    pub trader_pda_index: u8,
    pub subaccount: u8,
    pub symbol: &'a str,
    pub pending_symbols: Vec<&'a str>,
    pub sender: &'a TxSender,
    /// The slot the last cancel-all landed in.
    pub cancelled_at: Option<u64>,
    /// Remember swept orders even if the stream starts after they left.
    pub swept: std::collections::HashSet<u64>,
}

impl RestingAtStartup for StartupOrders<'_> {
    /// `"<price ticks>:<sequence>"`.
    type Order = String;

    fn resting_orders(&mut self) -> Result<RestingOrders<Self::Order>, ExecutionError> {
        let response = self
            .runtime
            .block_on(fetch_snapshot(
                self.http,
                self.rest_url,
                &self.authority,
                self.trader_pda_index,
            ))
            .map_err(ExecutionError::new)?;
        let sub = subaccount(&response, self.subaccount).map_err(ExecutionError::new)?;
        let mut own = Vec::new();
        for row in sub.orders_in(self.symbol) {
            let seq = parse_u64(&row.order_sequence_number, "orderSequenceNumber")
                .map_err(ExecutionError::new)?;
            self.swept.insert(seq);
            own.push(format!("{}:{seq}", row.price_ticks));
        }
        let mut others = sub.other_markets_with_orders(self.symbol);
        others.retain(|symbol| {
            !self
                .pending_symbols
                .iter()
                .any(|pending| symbol.eq_ignore_ascii_case(pending))
        });
        let other_market = (!others.is_empty()).then(|| {
            ExecutionError::new(format!(
                "the Phoenix trader rests orders in other markets ({}); one wallet trades one \
                 strategy",
                others.join(", ")
            ))
        });
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    /// One `CancelAll`, which clears every order on the market whatever the
    /// list holds, sent and confirmed.
    fn cancel(&mut self, _orders: &[Self::Order]) -> Result<(), ExecutionError> {
        let slot = self
            .runtime
            .block_on(self.sender.cancel_all_and_confirm(STARTUP_CANCEL_LIMIT))
            .map_err(ExecutionError::new)?;
        self.cancelled_at = Some(slot);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn maps_program_errors_to_reject_reasons() {
        let err = |code: u64| json!({"InstructionError": [3, {"Custom": code}]});
        assert_eq!(failing_instruction(&err(24577)), Some(3));
        assert!(matches!(
            reject_reason(&err(24577)),
            RejectReason::PostOnlyWouldCross(_)
        ));
        assert!(matches!(
            reject_reason(&err(24586)),
            RejectReason::NoFreeSlot(_)
        ));
        assert!(matches!(
            reject_reason(&err(24596)),
            RejectReason::NoFreeSlot(_)
        ));
        assert!(matches!(
            reject_reason(&err(24592)),
            RejectReason::InvalidSize(_)
        ));
        assert!(matches!(
            reject_reason(&err(20483)),
            RejectReason::VenueError(_)
        ));
        assert!(matches!(reject_reason(&err(1)), RejectReason::Reverted(_)));
        assert!(matches!(
            reject_reason(&json!("InsufficientFundsForFee")),
            RejectReason::Reverted(_)
        ));
        assert_eq!(failing_instruction(&json!("AccountInUse")), None);
    }

    #[test]
    fn preflight_error_reads_the_simulated_error() {
        let refused = SolanaError::Rpc {
            code: -32002,
            message: "Transaction simulation failed".into(),
            data: Some(json!({"err": {"InstructionError": [2, {"Custom": 24577}]}, "logs": []})),
        };
        assert_eq!(
            preflight_error(&refused).and_then(failing_instruction),
            Some(2)
        );
        let other = SolanaError::Rpc {
            code: -32005,
            message: "Node is behind".into(),
            data: Some(json!({"err": null})),
        };
        assert!(preflight_error(&other).is_none());
    }
}
