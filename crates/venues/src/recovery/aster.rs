//! Offline Aster USD-M V3 recovery. Inputs are scoped to the session by
//! the caller. Client IDs in these fixtures equal internal order IDs.
//! No network access, signing or live order entry.
use super::tests::{buy, connected, reply};
use super::*;
use crate::aster::{MarketDefinition, MarketId, resolve_markets};
use crate::units::DecimalStep;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountRow {
    #[serde(alias = "s")]
    symbol: String,
    #[serde(alias = "ps")]
    position_side: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Report {
    #[serde(flatten)]
    account: AccountRow,
    #[serde(alias = "i")]
    order_id: u64,
    #[serde(alias = "c")]
    client_order_id: String,
    #[serde(alias = "S")]
    side: String,
    #[serde(alias = "X")]
    status: String,
    #[serde(alias = "q")]
    orig_qty: String,
    #[serde(alias = "z")]
    executed_qty: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Trade {
    #[serde(flatten)]
    account: AccountRow,
    #[serde(alias = "i")]
    order_id: u64,
    #[serde(alias = "t")]
    id: u64,
    #[serde(alias = "S")]
    side: String,
    #[serde(alias = "l")]
    qty: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Position {
    #[serde(flatten)]
    account: AccountRow,
    position_amt: String,
}

struct Aster {
    market: MarketDefinition,
    step: DecimalStep,
}

fn side(text: &str) -> Result<Side, String> {
    match text {
        "BUY" => Ok(Side::Buy),
        "SELL" => Ok(Side::Sell),
        _ => Err("invalid Aster side".into()),
    }
}

impl Aster {
    fn check(&self, row: &AccountRow) -> Result<(), String> {
        if row.symbol != self.market.symbol || row.position_side != "BOTH" {
            return Err("expected one-way Aster position on the configured symbol".into());
        }
        Ok(())
    }

    fn report(
        &self,
        manager: &RecoveryManager,
        batch: &mut Snapshot,
        row: Report,
        current: bool,
    ) -> Result<(), String> {
        self.check(&row.account)?;
        let id: Id = row.client_order_id.into();
        let order = manager
            .ledger
            .orders
            .get(&id)
            .ok_or("unknown Aster client order")?;
        let total = self.step.parse_units(&row.orig_qty)?;
        let executed = self.step.parse_units(&row.executed_qty)?;
        if total != order.quantity || side(&row.side)? != order.side {
            return Err("Aster order conflicts with submission".into());
        }
        let venue = row.order_id.to_string().into();
        let status = match row.status.as_str() {
            "NEW" if executed == 0 => None,
            "PARTIALLY_FILLED" if executed > 0 && executed < total => None,
            "FILLED" if executed == total => Some(Status::Closed(venue, Some(total))),
            "CANCELED" | "EXPIRED" => Some(Status::Closed(venue, Some(executed))),
            "REJECTED" if executed == 0 => Some(Status::Rejected),
            _ => return Err("inconsistent Aster status or executed quantity".into()),
        };
        let status = match (current, status) {
            (true, Some(_)) => return Err("terminal order in Aster open orders".into()),
            (false, Some(end)) => end,
            (true, None) => Status::Open(row.order_id.to_string().into()),
            (false, None) => Status::Accepted(row.order_id.to_string().into()),
        };
        batch.orders.push((id.clone(), Status::Reported(executed)));
        batch.orders.push((id, status));
        Ok(())
    }

    fn trade(&self, batch: &mut Snapshot, row: Trade) -> Result<(), String> {
        self.check(&row.account)?;
        batch.unattributed.push((
            row.order_id.to_string().into(),
            VenueFact::Trade {
                trade: row.id.to_string(),
                quantity: self.step.parse_units(&row.qty)?,
                side: Some(side(&row.side)?),
            },
        ));
        Ok(())
    }

    // Only openOrders establishes freshness. A history row or socket update
    // can establish a binding and a lower bound even when openOrders failed.
    fn read(
        &self,
        manager: &RecoveryManager,
        open: Option<Value>,
        history: Value,
        trades: Value,
        updates: Vec<Value>,
        complete: bool,
    ) -> Result<Reply, String> {
        let mut batch = Snapshot {
            history_complete: complete,
            ..Default::default()
        };
        for (current, rows) in [(false, Some(history)), (true, open)] {
            let Some(rows) = rows else { continue };
            let rows: Vec<Report> = serde_json::from_value(rows).map_err(|e| e.to_string())?;
            if current {
                batch.book_empty = Some(rows.is_empty());
            }
            for row in rows {
                self.report(manager, &mut batch, row, current)?;
            }
        }
        for trade in serde_json::from_value::<Vec<Trade>>(trades).map_err(|e| e.to_string())? {
            self.trade(&mut batch, trade)?;
        }
        for event in updates {
            if event["e"] != "ORDER_TRADE_UPDATE" {
                return Err("unexpected Aster stream event".into());
            }
            let row = &event["o"];
            self.report(
                manager,
                &mut batch,
                serde_json::from_value(row.clone()).map_err(|e| e.to_string())?,
                false,
            )?;
            if row["x"] == "TRADE" {
                self.trade(
                    &mut batch,
                    serde_json::from_value(row.clone()).map_err(|e| e.to_string())?,
                )?;
            }
        }
        Ok(Reply::Orders(batch))
    }

    fn position(&self, response: Value) -> Result<Reply, String> {
        let [row]: [Position; 1] = serde_json::from_value(response).map_err(|e| e.to_string())?;
        self.check(&row.account)?;
        Ok(Reply::Position(
            self.step.parse_signed_units(&row.position_amt)?,
        ))
    }
}

fn adapter() -> Aster {
    let listing = json!({"symbols":[{
        "symbol":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING",
        "baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
        "filters":[{"filterType":"PRICE_FILTER","tickSize":"0.10"},
                   {"filterType":"LOT_SIZE","stepSize":"0.001"}]
    }]});
    let market = resolve_markets(
        &[MarketId {
            symbol: "BTCUSDT".into(),
        }],
        &serde_json::to_vec(&listing).unwrap(),
    )
    .unwrap()
    .remove(0);
    let step = DecimalStep::parse(&market.qty_step, "Aster", "qty_step").unwrap();
    Aster { market, step }
}

fn order(status: &str) -> Value {
    json!({"symbol":"BTCUSDT","positionSide":"BOTH","side":"BUY","orderId":91,
        "clientOrderId":"a","origQty":"0.010","executedQty":"0.003","status":status})
}

fn trade() -> Value {
    json!({"symbol":"BTCUSDT","positionSide":"BOTH","side":"BUY","orderId":91,"id":42,"qty":"0.003"})
}

fn position(amount: &str) -> Value {
    json!([{"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":amount}])
}

#[test]
fn delayed_identity_and_duplicate_trades_converge_across_disconnects() {
    let a = adapter();
    for mask in 0..4 {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let history = if mask & 1 != 0 {
            json!([order("CANCELED")])
        } else {
            json!([])
        };
        let trades = if mask & 2 != 0 {
            json!([trade()])
        } else {
            json!([])
        };
        let first = a.read(&m, None, history, trades, vec![], false).unwrap();
        let mut events = reply(&mut m, 2, first);
        assert_eq!(events.pop(), Some(Action::Request(3, Step::Read)));
        assert_eq!(m.apply(3, Input::Lost), [Action::Request(4, Step::Connect)]);
        reply(&mut m, 4, Reply::Connected);
        // Omit previously delivered records to simulate a rolling history window.
        let history = if mask & 1 == 0 {
            json!([order("CANCELED")])
        } else {
            json!([])
        };
        let trades = if mask & 2 == 0 {
            json!([trade(), trade()])
        } else {
            json!([])
        };
        let second = a
            .read(&m, Some(json!([])), history, trades, vec![], true)
            .unwrap();
        events.extend(reply(&mut m, 5, second));
        assert!(
            matches!(
                events.as_slice(),
                [
                    Action::Accepted(..),
                    Action::Filled(Fill { quantity: 3, .. }),
                    Action::Expired(_),
                    Action::Request(_, Step::Position)
                ]
            ),
            "{events:?}"
        );
        assert!(matches!(
            reply(&mut m, 6, a.position(position("0.003")).unwrap()).as_slice(),
            [Action::Request(_, Step::Drain)]
        ));
        assert_eq!(reply(&mut m, 7, Reply::Drained), [Action::Resume]);
    }
}

#[test]
fn stream_trade_and_rest_replay_need_a_fresh_book_and_complete_history() {
    let a = adapter();
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let update = json!({"e":"ORDER_TRADE_UPDATE","o":{"s":"BTCUSDT","ps":"BOTH","S":"BUY",
        "c":"a","i":91,"x":"TRADE","X":"PARTIALLY_FILLED","q":"0.010","z":"0.003","l":"0.003","t":42}});
    let first = a
        .read(&m, None, json!([]), json!([trade()]), vec![update], true)
        .unwrap();
    assert!(matches!(
        reply(&mut m, 2, first).as_slice(),
        [
            Action::Accepted(..),
            Action::Filled(_),
            Action::Request(_, Step::Read)
        ]
    ));
    for (now, complete) in [(3, false), (4, true)] {
        let read = a
            .read(
                &m,
                Some(json!([order("PARTIALLY_FILLED")])),
                json!([]),
                json!([trade()]),
                vec![],
                complete,
            )
            .unwrap();
        let expected = if complete { Step::Position } else { Step::Read };
        assert_eq!(
            reply(&mut m, now, read),
            [Action::Request(now + 1, expected)]
        );
    }
    assert!(matches!(
        reply(&mut m, 5, a.position(position("0")).unwrap()).as_slice(),
        [Action::Request(_, Step::Read)]
    ));
}

#[test]
fn wrong_side_before_binding_stops_without_publishing() {
    let a = adapter();
    let mut m = connected(Policy::Keep, vec![buy("a")]);
    let mut sell = trade();
    sell["side"] = json!("SELL");
    let first = a
        .read(&m, None, json!([]), json!([sell]), vec![], true)
        .unwrap();
    assert_eq!(reply(&mut m, 2, first), [Action::Request(3, Step::Read)]);
    let next = a
        .read(
            &m,
            Some(json!([])),
            json!([order("EXPIRED")]),
            json!([]),
            vec![],
            true,
        )
        .unwrap();
    assert_eq!(
        reply(&mut m, 3, next),
        [
            Action::CancelMarket,
            Action::Stop("trade side conflicts with order")
        ]
    );
}

#[test]
fn reject_off_grid_quantities_and_ambiguous_position_scope() {
    let a = adapter();
    let m = connected(Policy::Keep, vec![buy("a")]);
    let mut bad = trade();
    bad["qty"] = json!("0.0031");
    assert!(
        a.read(&m, None, json!([]), json!([bad]), vec![], true)
            .is_err()
    );
    for (field, value) in [
        ("symbol", "ETHUSDT"),
        ("positionSide", "SHORT"),
        ("positionAmt", "0.0001"),
    ] {
        let mut rows = position("0");
        rows[0][field] = json!(value);
        assert!(a.position(rows).is_err());
    }
    assert!(a.position(json!([])).is_err());
}

#[test]
fn generated_recovery_history() {
    let a = adapter();
    for schedule in super::generated::schedules() {
        let mut m = connected(Policy::Keep, vec![buy("a")]);
        let mut now = 2;
        let mut events = vec![];
        for page in schedule.pages() {
            if page.reconnect {
                m.apply(now, Input::Lost);
                reply(&mut m, now + 1, Reply::Connected);
                reply(&mut m, now + 2, Reply::Failed);
                now += 3;
            }
            let trades = page
                .trades()
                .map(|id| {
                    let mut t = trade();
                    t["id"] = json!(id);
                    t["qty"] = json!("0.001");
                    t
                })
                .collect();
            let history = page
                .cancellations()
                .map(|_| {
                    let mut row = order("CANCELED");
                    row["executedQty"] = json!("0.002");
                    row
                })
                .collect();
            let read = a
                .read(
                    &m,
                    Some(json!([])),
                    Value::Array(history),
                    Value::Array(trades),
                    vec![],
                    true,
                )
                .unwrap();
            let mut actions = reply(&mut m, now, read);
            let step = if page.last {
                Step::Position
            } else {
                Step::Read
            };
            assert_eq!(
                actions.pop(),
                Some(Action::Request(m.sequence, step)),
                "{schedule:?}"
            );
            events.extend(actions);
            now += 1;
        }
        assert!(
            matches!(events.as_slice(),[Action::Accepted(..),Action::Filled(x),Action::Filled(y),Action::Expired(_)]
            if x.trade!=y.trade && x.quantity==1 && y.quantity==1),
            "{schedule:?}"
        );
        reply(&mut m, now, a.position(position("0.002")).unwrap());
        assert_eq!(reply(&mut m, now + 1, Reply::Drained), [Action::Resume]);
    }
}
