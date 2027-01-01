//! Which of the strategy's requests can go out now.
//!
//! Requests go out concurrently over separate HTTP connections, so the order
//! they are sent in says nothing about the order they arrive in. A request
//! that depends on an earlier one therefore waits for its reply.

use crate::worker::WorkerCommand;
use monte_core::{InternalOrderId, Side, Timestamp};
use std::collections::{HashSet, VecDeque};

/// Orders and modifies in flight at once.
pub(super) const MAX_ORDERS_IN_FLIGHT: usize = 8;
/// All requests in flight at once. The difference is kept for cancels.
pub(super) const MAX_IN_FLIGHT: usize = 12;

/// Two prices this close, relative to their size, are the same tick: one tick
/// can be computed in ways that differ in the last bits.
const SAME_PRICE: f64 = 1e-9;

/// A request not sent yet, and when the worker took it from the strategy.
pub(super) struct Queued {
    pub(super) command: WorkerCommand,
    pub(super) received: Timestamp,
}

/// The unfinished requests ahead of the one being considered.
struct Ahead<'a> {
    orders: HashSet<&'a InternalOrderId>,
    any: bool,
    cancel_all: bool,
    cancel: bool,
    /// The best prices of our own orders that are being cancelled or
    /// modified. They can still be resting there.
    leaving_bid: f64,
    leaving_ask: f64,
}

impl<'a> Ahead<'a> {
    fn new() -> Self {
        Self {
            orders: HashSet::new(),
            any: false,
            cancel_all: false,
            cancel: false,
            leaving_bid: f64::NEG_INFINITY,
            leaving_ask: f64::INFINITY,
        }
    }

    /// `price` is `None` for an order whose own submit has not gone out, so
    /// it could be anywhere.
    fn leaving(&mut self, side: Side, price: Option<f64>) {
        match side {
            Side::Buy => {
                self.leaving_bid = self.leaving_bid.max(price.unwrap_or(f64::INFINITY));
            }
            Side::Sell => {
                self.leaving_ask = self.leaving_ask.min(price.unwrap_or(f64::NEG_INFINITY));
            }
        }
    }

    fn add(
        &mut self,
        command: &'a WorkerCommand,
        price: &impl Fn(&InternalOrderId) -> Option<f64>,
    ) {
        self.any = true;
        match command {
            WorkerCommand::Submit(req) => {
                self.orders.insert(&req.internal_order_id);
            }
            WorkerCommand::Replace(req) => {
                let parent = &req.cancel.internal_order_id;
                self.orders.insert(parent);
                self.orders.insert(&req.submit.internal_order_id);
                self.leaving(req.cancel.side, price(parent));
            }
            WorkerCommand::Cancel(req) => {
                self.cancel = true;
                self.orders.insert(&req.internal_order_id);
                self.leaving(req.side, price(&req.internal_order_id));
            }
            WorkerCommand::CancelAll(_) => self.cancel_all = true,
        }
    }

    /// Whether an order at `price` would trade with one of ours that an
    /// earlier request is moving out of its way.
    fn crosses(&self, side: Side, price: f64) -> bool {
        match side {
            Side::Buy => price * (1.0 + SAME_PRICE) >= self.leaving_ask,
            Side::Sell => price * (1.0 - SAME_PRICE) <= self.leaving_bid,
        }
    }

    fn blocks(&self, command: &WorkerCommand) -> bool {
        self.cancel_all
            || match command {
                // A cancel still on its way would leave both orders resting.
                WorkerCommand::Submit(req) => {
                    self.cancel
                        || self.orders.contains(&req.internal_order_id)
                        || self.crosses(req.side, req.price)
                }
                WorkerCommand::Replace(req) => {
                    self.orders.contains(&req.cancel.internal_order_id)
                        || self.orders.contains(&req.submit.internal_order_id)
                        || self.crosses(req.submit.side, req.submit.price)
                }
                WorkerCommand::Cancel(req) => self.orders.contains(&req.internal_order_id),
                WorkerCommand::CancelAll(_) => self.any,
            }
    }
}

pub(super) fn places_order(command: &WorkerCommand) -> bool {
    matches!(
        command,
        WorkerCommand::Submit(_) | WorkerCommand::Replace(_)
    )
}

/// Take the next request that can go out: the oldest cancel that waits for
/// nothing, or else the oldest such order. `price` is an order's limit price.
pub(super) fn next_ready<'a>(
    queue: &mut VecDeque<Queued>,
    in_flight: impl Iterator<Item = &'a WorkerCommand>,
    price: impl Fn(&InternalOrderId) -> Option<f64>,
) -> Option<Queued> {
    if queue.is_empty() {
        return None;
    }
    let mut ahead = Ahead::new();
    let (mut total, mut orders) = (0, 0);
    for command in in_flight {
        total += 1;
        orders += usize::from(places_order(command));
        ahead.add(command, &price);
    }
    if total >= MAX_IN_FLIGHT {
        return None;
    }
    let mut ready_order = None;
    let mut ready_cancel = None;
    for (at, Queued { command, .. }) in queue.iter().enumerate() {
        if ahead.cancel_all {
            break;
        }
        let ready = !ahead.blocks(command);
        if ready && !places_order(command) {
            ready_cancel = Some(at);
            break;
        }
        if ready && ready_order.is_none() && orders < MAX_ORDERS_IN_FLIGHT {
            ready_order = Some(at);
        }
        ahead.add(command, &price);
    }
    queue.remove(ready_cancel.or(ready_order)?)
}

#[cfg(test)]
mod tests {
    use super::super::order_entry_tests::{cancel_req, submit_req};
    use super::*;
    use monte_execution::ReplaceOrderRequest;

    fn submit(id: &str, side: Side, price: f64) -> WorkerCommand {
        WorkerCommand::Submit(submit_req(id, side, price, 1.0, true))
    }

    fn cancel(id: &str, side: Side) -> WorkerCommand {
        WorkerCommand::Cancel(cancel_req(id, side))
    }

    fn modify(parent: &str, child: &str, side: Side, price: f64) -> WorkerCommand {
        WorkerCommand::Replace(ReplaceOrderRequest {
            cancel: cancel_req(parent, side),
            submit: submit_req(child, side, price, 1.0, true),
        })
    }

    /// What goes out, in order, while nothing in flight is answered. Our
    /// bids rest at 100 and 90 (`old`), and our ask at 102.
    fn sent(in_flight: Vec<WorkerCommand>, queued: Vec<WorkerCommand>) -> Vec<String> {
        let mut in_flight = in_flight;
        let mut queue: VecDeque<_> = queued
            .into_iter()
            .map(|command| Queued {
                command,
                received: 0,
            })
            .collect();
        let price = |id: &InternalOrderId| match id.as_str() {
            "bid" => Some(100.0),
            "ask" => Some(102.0),
            "old" => Some(90.0),
            _ => None,
        };
        let mut out = Vec::new();
        while let Some(next) = next_ready(&mut queue, in_flight.iter(), price) {
            out.push(match &next.command {
                WorkerCommand::CancelAll(_) => "all".to_owned(),
                other => other.internal_order_ids()[0].as_str().to_owned(),
            });
            in_flight.push(next.command);
        }
        out
    }

    #[test]
    fn unrelated_requests_go_out_together_with_cancels_first() {
        assert_eq!(
            sent(
                vec![],
                vec![
                    modify("bid", "b2", Side::Buy, 101.0),
                    modify("ask", "a2", Side::Sell, 103.0),
                    cancel("old", Side::Buy),
                ]
            ),
            ["old", "b2", "a2"]
        );
    }

    #[test]
    fn requests_touching_the_same_order_stay_in_sequence() {
        // Parent and child of a modify, and an order not submitted yet.
        for later in [cancel("bid", Side::Buy), cancel("b2", Side::Buy)] {
            assert!(sent(vec![modify("bid", "b2", Side::Buy, 99.0)], vec![later]).is_empty());
        }
        assert_eq!(
            sent(
                vec![],
                vec![submit("new", Side::Buy, 99.0), cancel("new", Side::Buy)]
            ),
            ["new"]
        );
        // An unsent request holds back a later one just the same.
        assert_eq!(
            sent(
                vec![modify("bid", "b2", Side::Buy, 99.0)],
                vec![
                    modify("b2", "b3", Side::Buy, 98.0),
                    modify("b3", "b4", Side::Buy, 97.0),
                ]
            ),
            Vec::<String>::new()
        );
    }

    #[test]
    fn an_order_waits_for_our_opposite_order_to_leave_its_way() {
        // The ask is moving from 102 to 105.
        let moving = || modify("ask", "a2", Side::Sell, 105.0);
        for (price, waits) in [(101.0, false), (102.0, true), (103.0, true)] {
            for order in [
                submit("b2", Side::Buy, price),
                modify("bid", "b2", Side::Buy, price),
            ] {
                let expected: &[&str] = if waits { &["a2"] } else { &["a2", "b2"] };
                assert_eq!(sent(vec![], vec![moving(), order]), expected, "{price}");
            }
        }
        // The same price can differ in its last bits.
        let order = submit("b2", Side::Buy, 102.0_f64.next_down());
        assert!(sent(vec![moving()], vec![order]).is_empty());
        // Likewise below a bid being cancelled.
        let order = modify("ask", "a2", Side::Sell, 100.0);
        assert!(sent(vec![cancel("bid", Side::Buy)], vec![order]).is_empty());
        // An order whose submit has not gone out could rest at any price.
        assert_eq!(
            sent(
                vec![],
                vec![
                    submit("new", Side::Sell, 101.0),
                    modify("new", "n2", Side::Sell, 105.0),
                    modify("bid", "b2", Side::Buy, 99.0),
                ]
            ),
            ["new"]
        );
    }

    #[test]
    fn a_submit_waits_for_earlier_cancels_but_a_modify_does_not() {
        let queued = vec![
            submit("b3", Side::Buy, 98.0),
            modify("bid", "b2", Side::Buy, 99.0),
        ];
        assert_eq!(sent(vec![cancel("old", Side::Buy)], queued), ["b2"]);
    }

    #[test]
    fn a_cancel_all_is_a_barrier() {
        let all = || WorkerCommand::CancelAll(vec![]);
        let queued = || {
            vec![
                submit("a", Side::Buy, 99.0),
                all(),
                cancel("old", Side::Buy),
            ]
        };
        assert_eq!(sent(vec![], queued()), ["a"]);
        assert_eq!(sent(vec![], vec![all(), cancel("old", Side::Buy)]), ["all"]);
        assert!(sent(vec![all()], vec![cancel("old", Side::Buy)]).is_empty());
    }

    #[test]
    fn orders_leave_room_for_cancels() {
        let mut queued: Vec<_> = (0..20)
            .map(|i| submit(&format!("s{i}"), Side::Buy, 99.0))
            .collect();
        let full = sent(vec![], queued.split_off(5));
        assert_eq!(full.len(), MAX_ORDERS_IN_FLIGHT);

        let orders: Vec<_> = (0..MAX_ORDERS_IN_FLIGHT)
            .map(|i| submit(&format!("s{i}"), Side::Buy, 99.0))
            .collect();
        let cancels = (0..20)
            .map(|i| cancel(&format!("c{i}"), Side::Buy))
            .collect();
        assert_eq!(
            sent(orders, cancels).len(),
            MAX_IN_FLIGHT - MAX_ORDERS_IN_FLIGHT
        );
    }
}
