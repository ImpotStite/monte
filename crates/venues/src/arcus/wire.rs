//! Arcus trading WebSocket and account rows, and what its refusals mean.
use super::signing::{ArcusAccount, Placement};
use monte_core::Side;
use monte_execution::{ExecutionError, RejectReason};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::time::Duration;

/// An order as the `orders` channel and `GET /v1/orders` send it.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OrderRow {
    #[serde(default)]
    pub(super) order_id: String,
    #[serde(default)]
    pub(super) client_id: String,
    pub(super) market_id: u32,
    pub(super) status: String,
    #[serde(default)]
    pub(super) filled_size: Option<String>,
    #[serde(default)]
    pub(super) rejection_reason: Option<String>,
    #[serde(default)]
    pub(super) cancel_reason: Option<String>,
    /// Epoch microseconds.
    #[serde(default)]
    pub(super) updated_at: Option<u64>,
    /// Epoch microseconds.
    #[serde(default)]
    pub(super) created_at: Option<u64>,
}

/// What a report says happened to the order it names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Live,
    Filled,
    /// Left the book with whatever it had filled.
    Closed,
    /// Never rested or traded.
    Rejected,
}

impl OrderRow {
    /// A cancel that found no order also reports as a `REJECTED` order: the
    /// target's ID with market 0.
    pub(super) fn is_missed_cancel(&self) -> bool {
        self.rejection_reason.as_deref() == Some("ORDER_NOT_FOUND")
    }

    pub(super) fn check_account(&self) -> Result<(), ExecutionError> {
        if matches!(self.status.as_str(), "LIQUIDATED" | "ADL") {
            return Err(ExecutionError::new(format!(
                "Arcus force-closed the account: order {} is {}",
                self.order_id, self.status
            )));
        }
        Ok(())
    }

    /// Read `status` for an order that is `ioc`, and `accepted` if it is known
    /// to have rested or traded.
    pub(super) fn outcome(&self, ioc: bool, accepted: bool) -> Result<Outcome, ExecutionError> {
        self.check_account()?;
        let filled = self
            .filled_size
            .as_deref()
            .is_some_and(|size| size.bytes().any(|b| (b'1'..=b'9').contains(&b)));
        Ok(match self.status.as_str() {
            "OPEN" => Outcome::Live,
            "FILLED" => Outcome::Filled,
            // This worker never sends a modify, whose first report is this.
            "CANCELED" if self.cancel_reason.as_deref() == Some("MODIFY_CANCELED") => {
                return Err(ExecutionError::new(format!(
                    "Arcus order {} was modified by someone else",
                    self.order_id
                )));
            }
            "CANCELED" | "MARGIN_CANCELED" => Outcome::Closed,
            "REJECTED" => match self.rejection_reason.as_deref() {
                // This worker never reuses an ID, so someone else sent one.
                Some("DUPLICATE_CLIENT_ID") => {
                    return Err(ExecutionError::new(format!(
                        "Arcus saw client order ID {} twice",
                        self.client_id
                    )));
                }
                // A resting order past its goodTilTime.
                Some("EXPIRED") => Outcome::Closed,
                Some("IOC_CANCELED" | "COULD_NOT_FILL") if ioc => Outcome::Closed,
                // The rest of an order that had already filled in part.
                _ if filled || accepted => Outcome::Closed,
                _ => Outcome::Rejected,
            },
            other => {
                return Err(ExecutionError::new(format!(
                    "unexpected Arcus status {other} on order {}",
                    self.order_id
                )));
            }
        })
    }

    pub(super) fn reject_reason(&self) -> RejectReason {
        let raw = self
            .rejection_reason
            .as_deref()
            .unwrap_or("no reason given");
        match raw {
            "POST_ONLY_WOULD_CROSS" => RejectReason::PostOnlyWouldCross(raw.to_owned()),
            "TOO_MANY_CLIENT_IDS" | "OPEN_ORDER_CAP_EXCEEDED" => {
                RejectReason::NoFreeSlot(raw.to_owned())
            }
            _ => RejectReason::VenueError(format!("Arcus rejected the order: {raw}")),
        }
    }
}

/// A fill as `userFills` and `GET /v1/fills` send it.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct FillRow {
    pub(super) trade_id: String,
    pub(super) order_id: String,
    #[serde(default)]
    pub(super) client_id: String,
    pub(super) market_id: u32,
    pub(super) side: String,
    pub(super) size: String,
    pub(super) price: String,
    /// Positive when paid, negative when a rebate.
    pub(super) fee: String,
    pub(super) role: String,
    /// Epoch microseconds.
    pub(super) created_at: u64,
    /// Present only on the forced leg of a liquidation or auto-deleveraging.
    #[serde(default)]
    pub(super) liquidation: Option<Liquidation>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Liquidation {
    #[serde(default)]
    pub(super) method: String,
}

impl FillRow {
    pub(super) fn side(&self) -> Result<Side, ExecutionError> {
        match self.side.as_str() {
            "BUY" => Ok(Side::Buy),
            "SELL" => Ok(Side::Sell),
            other => Err(ExecutionError::new(format!(
                "unknown Arcus fill side {other}"
            ))),
        }
    }

    /// Nothing but this worker's orders may move the account.
    pub(super) fn check_account(&self, market_id: u32) -> Result<(), ExecutionError> {
        if let Some(Liquidation { method }) = &self.liquidation {
            return Err(ExecutionError::new(format!(
                "Arcus force-closed the account ({method}): fill {}",
                self.trade_id
            )));
        }
        if self.market_id != market_id {
            return Err(ExecutionError::new(format!(
                "Arcus fill {} is on market {}, which this strategy does not trade",
                self.trade_id, self.market_id
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct FundingRow {
    pub(super) market_id: u32,
    /// Positive when received.
    pub(super) payment: String,
    /// Epoch microseconds.
    pub(super) time: u64,
}

#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(borrow, rename = "type")]
    kind: Option<Cow<'a, str>>,
    #[serde(borrow)]
    channel: Option<Cow<'a, str>>,
    /// A number on replies, an address on channels.
    #[serde(borrow)]
    id: Option<&'a RawValue>,
    #[serde(borrow)]
    method: Option<Cow<'a, str>>,
    status: Option<u16>,
    error: Option<ApiError>,
    #[serde(borrow)]
    result: Option<&'a RawValue>,
    #[serde(borrow)]
    contents: Option<&'a RawValue>,
    session_id: Option<String>,
    #[serde(default)]
    session_mode: bool,
}

/// A refusal, as an object on the WebSocket and as text over REST.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ApiError {
    #[serde(default, alias = "error")]
    pub(super) message: String,
    #[serde(default)]
    pub(super) error_type: String,
    #[serde(default)]
    pub(super) reason: Option<String>,
    #[serde(default)]
    pub(super) retry_after_ms: Option<u64>,
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.error_type, self.message)?;
        if let Some(reason) = &self.reason {
            write!(f, " ({reason})")?;
        }
        Ok(())
    }
}

/// Which allowance a throttle used up. Placements and cancels draw on separate
/// pools, and `ip` limits both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ThrottleScope {
    Pool,
    Ip,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Answer {
    /// The request reached the matching engine, which reports the outcome on
    /// `orders`. The order's ID, when the reply gives one.
    Acknowledged(Option<String>),
    /// Refused before the matching engine: nothing changed.
    Refused(RejectReason),
    Throttled(ThrottleScope, Duration, RejectReason),
    /// May have reached the matching engine.
    Unknown(String),
}

/// How long to wait when a throttle does not say.
const DEFAULT_THROTTLE: Duration = Duration::from_secs(1);
/// The longest wait to accept, since it can hold back cancels. Asking again
/// too early only earns another refusal.
const MAX_THROTTLE: Duration = Duration::from_secs(60);

pub(super) fn answer(status: u16, error: ApiError, order_id: Option<String>) -> Answer {
    let text = format!("Arcus {status}: {error}");
    match status {
        200..=299 => Answer::Acknowledged(order_id),
        429 => Answer::Throttled(
            match error.reason.as_deref() {
                Some("account_empty" | "account_partial") => ThrottleScope::Pool,
                _ => ThrottleScope::Ip,
            },
            error
                .retry_after_ms
                .map_or(DEFAULT_THROTTLE, Duration::from_millis)
                .min(MAX_THROTTLE),
            RejectReason::RateLimited(text),
        ),
        // The gateway says so when it could not reach the matching engine.
        500..=599 if error.error_type == "Transmission" => {
            Answer::Refused(RejectReason::NotSent(text))
        }
        503 if error.error_type == "Unavailable" => Answer::Refused(RejectReason::VenueError(text)),
        400..=499 => Answer::Refused(refusal(&error, text)),
        _ => Answer::Unknown(text),
    }
}

fn refusal(error: &ApiError, text: String) -> RejectReason {
    let about = error.message.to_ascii_lowercase();
    match error.error_type.as_str() {
        "OrderSizeTooLarge" => RejectReason::InvalidSize(text),
        "OracleDeviation" | "MarketPriceSlippageToleranceTooHigh" => {
            RejectReason::InvalidPrice(text)
        }
        "Tick" if about.contains("price") => RejectReason::InvalidPrice(text),
        "Tick" => RejectReason::InvalidSize(text),
        _ if about.contains("notional") => RejectReason::BelowMinimumValue(text),
        _ if about.contains("'quantity'") => RejectReason::InvalidSize(text),
        _ if about.contains("'price'") => RejectReason::InvalidPrice(text),
        "InvalidField" | "InvalidRequest" | "ReduceOnly" => RejectReason::InvalidOrder(text),
        _ => RejectReason::VenueError(text),
    }
}

/// One message from the trading WebSocket.
#[derive(Debug)]
pub(super) enum Update {
    Connected {
        session_id: String,
    },
    Subscribed(Channel),
    /// One order report.
    Order(Box<OrderRow>),
    Fills(Vec<FillRow>),
    Funding(Vec<FundingRow>),
    Reply {
        id: u64,
        answer: Answer,
    },
    /// An `error` frame. It names no request.
    Error(String),
    Ignored,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Channel {
    Orders,
    Fills,
    Funding,
}

impl Channel {
    pub(super) const ALL: [Self; 3] = [Self::Orders, Self::Fills, Self::Funding];

    fn name(self) -> &'static str {
        match self {
            Self::Orders => "orders",
            Self::Fills => "userFills",
            Self::Funding => "funding",
        }
    }

    /// Subscribe to every market the account trades. Recovery reads history
    /// over REST, so the snapshots are kept as small as the venue allows,
    /// except for funding's, which covers payments missed while disconnected.
    pub(super) fn subscribe(self, account: &ArcusAccount) -> String {
        let limit = match self {
            Self::Orders => r#","nRecentClosed":1"#,
            Self::Fills => r#","nFills":1"#,
            Self::Funding => "",
        };
        format!(
            r#"{{"type":"subscribe","channel":"{}","id":"{}","accountIndex":{}{limit}}}"#,
            self.name(),
            account.address(),
            account.index
        )
    }
}

fn malformed(what: &str, error: impl std::fmt::Display) -> ExecutionError {
    ExecutionError::new(format!("malformed Arcus {what}: {error}"))
}

pub(super) fn parse(text: &str) -> Result<Vec<Update>, ExecutionError> {
    let frame: Frame = serde_json::from_str(text).map_err(|e| malformed("message", e))?;
    if frame.method.is_some() {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Ack {
            order_id: Option<String>,
        }
        let id = frame
            .id
            .and_then(|id| id.get().parse().ok())
            .ok_or_else(|| malformed("reply", "no request ID"))?;
        let order_id = frame
            .result
            .and_then(|result| serde_json::from_str::<Ack>(result.get()).ok())
            .and_then(|ack| ack.order_id)
            .filter(|id| !id.is_empty());
        let status = frame
            .status
            .ok_or_else(|| malformed("reply", "no status"))?;
        let answer = answer(status, frame.error.unwrap_or_default(), order_id);
        return Ok(vec![Update::Reply { id, answer }]);
    }
    let channel = Channel::ALL
        .into_iter()
        .find(|channel| frame.channel.as_deref() == Some(channel.name()));
    let contents = frame.contents.map_or("{}", RawValue::get);
    Ok(match (frame.kind.as_deref(), channel) {
        (Some("connected"), _) => match frame.session_id {
            Some(session_id) if frame.session_mode => vec![Update::Connected { session_id }],
            _ => return Err(malformed("greeting", "session mode is off")),
        },
        (Some("error"), _) => vec![Update::Error(text.to_owned())],
        (Some("subscribed"), Some(Channel::Funding)) => vec![
            Update::Funding(funding(contents)?),
            Update::Subscribed(Channel::Funding),
        ],
        (Some("subscribed"), Some(channel)) => vec![Update::Subscribed(channel)],
        (Some("channel_data"), Some(Channel::Orders)) => vec![Update::Order(
            serde_json::from_str(contents).map_err(|e| malformed("order", e))?,
        )],
        (Some("channel_data"), Some(Channel::Fills)) => {
            #[derive(Deserialize)]
            struct Fills {
                fills: Vec<FillRow>,
            }
            let page: Fills = serde_json::from_str(contents).map_err(|e| malformed("fill", e))?;
            vec![Update::Fills(page.fills)]
        }
        (Some("channel_data"), Some(Channel::Funding)) => vec![Update::Funding(funding(contents)?)],
        _ => vec![Update::Ignored],
    })
}

/// The snapshot lists payments. A later message is one payment.
fn funding(contents: &str) -> Result<Vec<FundingRow>, ExecutionError> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Payments {
        List {
            #[serde(rename = "fundingPayments")]
            payments: Vec<FundingRow>,
        },
        One(FundingRow),
    }
    match serde_json::from_str(contents).map_err(|e| malformed("funding payment", e))? {
        Payments::List { payments } => Ok(payments),
        Payments::One(payment) => Ok(vec![payment]),
    }
}

#[derive(Serialize)]
struct Post<'a, P> {
    #[serde(rename = "type")]
    kind: &'static str,
    id: u64,
    request: Request<'a, P>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Request<'a, P> {
    #[serde(rename = "type")]
    kind: &'static str,
    payload: P,
    api_key: &'a str,
    timestamp: String,
    signature: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlacePayload<'a> {
    address: &'a str,
    account_index: u8,
    market_id: u32,
    order_side: &'static str,
    order_type: &'static str,
    time_in_force: &'static str,
    /// Epoch microseconds. Every order needs one, an IOC included.
    good_til_time: String,
    quantity: &'a str,
    price: &'a str,
    client_id: &'a str,
}

/// Names an order to cancel. Its fields are in the order the REST body signs.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CancelPayload<'a> {
    pub(super) account_index: u8,
    pub(super) address: &'a str,
    pub(super) market_id: u32,
    pub(super) order_id: &'a str,
}

/// The parts of a request that authorize it.
pub(super) struct Signed<'a> {
    pub(super) id: u64,
    pub(super) api_key: &'a str,
    pub(super) timestamp: u64,
    pub(super) signature: String,
}

fn post<P: Serialize>(kind: &'static str, payload: P, signed: Signed<'_>) -> String {
    serde_json::to_string(&Post {
        kind: "post",
        id: signed.id,
        request: Request {
            kind,
            payload,
            api_key: signed.api_key,
            timestamp: signed.timestamp.to_string(),
            signature: signed.signature,
        },
    })
    .expect("serializes to a String")
}

pub(super) fn place_request(
    account: &ArcusAccount,
    order: &Placement<'_>,
    price: &str,
    quantity: &str,
    signed: Signed<'_>,
) -> String {
    let payload = PlacePayload {
        address: account.address(),
        account_index: account.index,
        market_id: order.market_id,
        order_side: match order.side {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        },
        order_type: "LIMIT",
        time_in_force: order.time_in_force.wire(),
        good_til_time: order.good_til_us.to_string(),
        quantity,
        price,
        client_id: order.client_id,
    };
    post("placeOrder", payload, signed)
}

pub(super) fn cancel_request(
    account: &ArcusAccount,
    market_id: u32,
    order_id: &str,
    signed: Signed<'_>,
) -> String {
    let payload = CancelPayload {
        account_index: account.index,
        address: account.address(),
        market_id,
        order_id,
    };
    post("cancelOrder", payload, signed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row(status: &str, reason: Option<&str>, filled: &str) -> OrderRow {
        serde_json::from_value(json!({
            "orderId": "a1", "clientId": "c1", "marketId": 1, "status": status,
            "filledSize": filled, "rejectionReason": reason,
        }))
        .unwrap()
    }

    #[test]
    fn statuses_say_what_happened_to_the_order() {
        let read = |status, reason, filled, ioc, accepted| {
            row(status, reason, filled).outcome(ioc, accepted).unwrap()
        };
        assert_eq!(read("OPEN", None, "0", false, false), Outcome::Live);
        assert_eq!(read("FILLED", None, "1", false, true), Outcome::Filled);
        for status in ["CANCELED", "MARGIN_CANCELED"] {
            assert_eq!(read(status, None, "0", false, true), Outcome::Closed);
        }
        // Seen on testnet 2026-12-28: a missed IOC is CANCELED, and a crossing
        // post-only order or an unfunded take is REJECTED.
        assert_eq!(read("CANCELED", None, "0", true, false), Outcome::Closed);
        for reason in [
            "POST_ONLY_WOULD_CROSS",
            "UNDERCOLLATERALIZED",
            "FOK_FAILED",
            "SELF_TRADE",
        ] {
            assert_eq!(
                read("REJECTED", Some(reason), "0", false, false),
                Outcome::Rejected
            );
        }
        // Not rejections of the order, whatever the venue calls them.
        assert_eq!(
            read("REJECTED", Some("EXPIRED"), "0", false, false),
            Outcome::Closed
        );
        assert_eq!(
            read("REJECTED", Some("IOC_CANCELED"), "0", true, false),
            Outcome::Closed
        );
        assert_eq!(
            read("REJECTED", Some("SELF_TRADE"), "0.01", false, false),
            Outcome::Closed
        );
        assert_eq!(
            read("REJECTED", Some("SELF_TRADE"), "0", false, true),
            Outcome::Closed
        );
        for fatal in ["LIQUIDATED", "ADL", "UNTRIGGERED", "NEW_STATUS"] {
            assert!(
                row(fatal, None, "0").outcome(false, true).is_err(),
                "{fatal}"
            );
        }
        assert!(
            row("REJECTED", Some("DUPLICATE_CLIENT_ID"), "0")
                .outcome(false, false)
                .is_err()
        );
        let mut modified = row("CANCELED", None, "0");
        modified.cancel_reason = Some("MODIFY_CANCELED".into());
        assert!(modified.outcome(false, true).is_err());
    }

    /// Replies captured on testnet, 2026-12-28.
    #[test]
    fn captured_replies_map_to_specific_reasons() {
        let reply = |text: &str| match parse(text).unwrap().remove(0) {
            Update::Reply { id, answer } => (id, answer),
            other => panic!("{other:?}"),
        };
        let refused = |text: &str| match reply(text).1 {
            Answer::Refused(reason) => reason,
            other => panic!("{other:?}"),
        };
        assert!(matches!(
            refused(
                r#"{"method": "placeOrder", "id": 1, "status": 400, "error": {"type": "APIError", "message": "validation error on field 'quantity': order notional (quantity × price) must be at least $5", "errorSource": "Order", "errorType": "InvalidField"}}"#
            ),
            RejectReason::BelowMinimumValue(_)
        ));
        assert!(matches!(
            refused(
                r#"{"method": "placeOrder", "id": 2, "status": 400, "error": {"type": "APIError", "message": "Price must be divisible by tick size.", "errorSource": "Order", "errorType": "Tick"}}"#
            ),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            refused(
                r#"{"method": "placeOrder", "id": 3, "status": 400, "error": {"type": "APIError", "message": "Order price is too far from the oracle price for BTC-USD.", "errorSource": "Order", "errorType": "OracleDeviation"}}"#
            ),
            RejectReason::InvalidPrice(_)
        ));
        assert!(matches!(
            refused(
                r#"{"method": "placeOrder", "id": 4, "status": 400, "error": {"type": "APIError", "message": "validation error on field 'quantity': order quantity exceeds market max order size of 10000", "errorSource": "Order", "errorType": "OrderSizeTooLarge"}}"#
            ),
            RejectReason::InvalidSize(_)
        ));
        assert_eq!(
            reply(
                r#"{"method": "placeOrder", "id": 5, "status": 202, "rateLimit": {"pool": "order", "remaining": 19970}, "result": {"type": "LIMIT", "status": "ACK", "orderId": "0113a6086e9445a5", "clientId": "k1", "marketId": 1}}"#
            ),
            (5, Answer::Acknowledged(Some("0113a6086e9445a5".into())))
        );
    }

    /// Documented but not observed.
    #[test]
    fn throttles_and_gateway_failures() {
        let error = |error_type: &str, reason: Option<&str>, retry_after_ms| ApiError {
            message: "rate limited".into(),
            error_type: error_type.into(),
            reason: reason.map(str::to_owned),
            retry_after_ms,
        };
        for (reason, scope) in [
            (Some("account_empty"), ThrottleScope::Pool),
            (Some("account_partial"), ThrottleScope::Pool),
            (Some("ip"), ThrottleScope::Ip),
            (None, ThrottleScope::Ip),
        ] {
            let Answer::Throttled(got, wait, RejectReason::RateLimited(_)) =
                answer(429, error("RateLimited", reason, Some(850)), None)
            else {
                panic!("not a throttle")
            };
            assert_eq!((got, wait), (scope, Duration::from_millis(850)));
        }
        let endless = answer(429, error("RateLimited", None, Some(u64::MAX)), None);
        assert!(
            matches!(endless, Answer::Throttled(_, MAX_THROTTLE, _)),
            "{endless:?}"
        );
        assert!(matches!(
            answer(502, error("Transmission", None, None), None),
            Answer::Refused(RejectReason::NotSent(_))
        ));
        assert!(matches!(
            answer(503, error("Unavailable", None, None), None),
            Answer::Refused(RejectReason::VenueError(_))
        ));
        for (status, error_type) in [(500, "Internal"), (502, ""), (503, ""), (504, "")] {
            let answer = answer(status, error(error_type, None, None), None);
            assert!(
                matches!(answer, Answer::Unknown(_)),
                "{status} {error_type}: {answer:?}"
            );
        }
        let rest: ApiError =
            serde_json::from_str(r#"{"error":"rate limited","reason":"ip","retryAfterMs":40}"#)
                .unwrap();
        assert_eq!(
            (rest.message.as_str(), rest.retry_after_ms),
            ("rate limited", Some(40))
        );
    }

    #[test]
    fn parses_stream_frames() {
        let one = |text: &str| parse(text).unwrap().remove(0);
        assert!(matches!(
            one(r#"{"type":"connected","connection_id":"1","session_id":"ab","session_mode":true}"#),
            Update::Connected { session_id } if session_id == "ab"
        ));
        assert!(parse(r#"{"type":"connected","connection_id":"1"}"#).is_err());
        let missed = one(
            r#"{"type": "channel_data", "channel": "orders", "id": "0xab", "accountIndex": 0, "contents": {"orderId": "0113a6086e9445a5", "marketId": 0, "marketDisplayName": "MARKET-0", "side": "BUY", "type": "LIMIT", "status": "REJECTED", "price": "0", "originalSize": "0", "filledSize": "0", "remainingSize": "0", "timeInForce": "GTC", "rejectionReason": "ORDER_NOT_FOUND", "state": "REJECTED", "createdAt": 1798420445039064, "updatedAt": 1798420445039064, "sequenceNumber": 41}}"#,
        );
        assert!(matches!(missed, Update::Order(row) if row.is_missed_cancel()));
        // The documented fill, with the forced leg's marker.
        let fill = |extra: &str| {
            format!(
                r#"{{"type":"channel_data","channel":"userFills","id":"0xab","accountIndex":0,"market":"BTC-USD","contents":{{"isSnapshot":false,"fills":[{{"tradeId":"18001653","orderId":"78ca798fe0ba44f6","marketId":1,"marketDisplayName":"BTC-USD","clientId":"c1","side":"SELL","originalSize":"0.01","size":"0.01","price":"50000.0","fee":"0","closedPnl":"0","role":"MAKER","remainingSize":"0","positionEffect":"OPEN_SHORT","createdAt":1712345679000000,"sequenceNumber":5001{extra}}}]}}}}"#
            )
        };
        let Update::Fills(fills) = one(&fill("")) else {
            panic!()
        };
        fills[0].check_account(1).unwrap();
        assert!(fills[0].check_account(2).is_err(), "another market");
        let Update::Fills(fills) = one(&fill(
            r#","liquidation":{"method":"ADL","liquidatedUser":"0xab"}"#,
        )) else {
            panic!()
        };
        assert!(fills[0].check_account(1).is_err());

        let Update::Funding(paid) = one(
            r#"{"type":"channel_data","channel":"funding","id":"0xab","accountIndex":0,"contents":{"marketId":1,"marketDisplayName":"BTC-USD","fundingRate":"0.00001234","size":"0.5","payment":"-3.21","time":1700003600000000}}"#,
        ) else {
            panic!()
        };
        assert_eq!(
            (paid[0].payment.as_str(), paid[0].time),
            ("-3.21", 1_700_003_600_000_000)
        );
        let snapshot = parse(r#"{"type":"subscribed","channel":"funding","id":"0xab","accountIndex":0,"contents":{"isSnapshot":true,"fundingPayments":[]}}"#).unwrap();
        assert!(
            matches!(&snapshot[..], [Update::Funding(rows), Update::Subscribed(Channel::Funding)] if rows.is_empty())
        );
        assert!(matches!(
            one(
                r#"{"type": "error", "message": "\"id\" must be unique and strictly increasing per connection (got 1, last was 7)"}"#
            ),
            Update::Error(_)
        ));
    }
}
