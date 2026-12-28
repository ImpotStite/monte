use monte_core::{ActorId, BookLevel, Side};

use crate::helpers::{
    executable_buy, executable_sell, order_quantity, side_allowed, skewed_edges, tradable,
};
use crate::{Actor, ActorContext, ActorParams, OrderIntent};

#[derive(Clone, Debug, PartialEq)]
pub struct Aggressor {
    params: ActorParams,
}

impl Aggressor {
    pub fn new(params: ActorParams) -> Self {
        Self { params }
    }
}

impl Actor for Aggressor {
    fn id(&self) -> &ActorId {
        &self.params.id
    }

    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.mode.allows_only_cancels() {
            return Vec::new();
        }

        let Some(fair_value) = ctx.fair_value_number() else {
            return Vec::new();
        };

        let Some(edge) = self.params.unskewed_edge_bps(ctx) else {
            return Vec::new();
        };
        let edges = skewed_edges(
            &self.params,
            edge,
            ctx.instrument_position,
            ctx.global_position,
        );
        // An IOC the venue has not answered can still fill. Entering stops at
        // iterations_max_with_inflights of the position plus that side's
        // in-flight quantity (local and global), and a reduce-only size counts
        // it in full, so a burst of IOCs sent before the first fill arrives
        // cannot carry the position past the limit, or past flat.
        let buy_in_flight = ctx.in_flight_ioc.buy;
        let sell_in_flight = -ctx.in_flight_ioc.sell;
        let buy_limit = fair_value * (1.0 - edges.buy_edge_bps / 10_000.0);
        let sell_limit = fair_value * (1.0 + edges.sell_edge_bps / 10_000.0);
        let mut intents = Vec::new();

        if side_allowed(
            Side::Buy,
            &self.params,
            ctx.mode,
            ctx.instrument_position,
            ctx.global_position,
            buy_in_flight,
        ) && let Some(price) = executable_buy(&ctx.book.asks, buy_limit, ctx.tick_size)
            && reaches_past_in_flight(
                &ctx.book.asks,
                Side::Buy,
                price,
                ctx.in_flight_ioc.buy_limit,
            )
        {
            intents.push(OrderIntent::SubmitIoc {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                side: Side::Buy,
                limit_price: price,
                quantity: tradable(
                    order_quantity(
                        Side::Buy,
                        self.params.quantity,
                        ctx.mode,
                        ctx.instrument_position + buy_in_flight,
                        &ctx.order_rules,
                    ),
                    price,
                    &ctx.order_rules,
                ),
            });
        }

        if side_allowed(
            Side::Sell,
            &self.params,
            ctx.mode,
            ctx.instrument_position,
            ctx.global_position,
            sell_in_flight,
        ) && let Some(price) = executable_sell(&ctx.book.bids, sell_limit, ctx.tick_size)
            && reaches_past_in_flight(
                &ctx.book.bids,
                Side::Sell,
                price,
                ctx.in_flight_ioc.sell_limit,
            )
        {
            intents.push(OrderIntent::SubmitIoc {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                side: Side::Sell,
                limit_price: price,
                quantity: tradable(
                    order_quantity(
                        Side::Sell,
                        self.params.quantity,
                        ctx.mode,
                        ctx.instrument_position + sell_in_flight,
                        &ctx.order_rules,
                    ),
                    price,
                    &ctx.order_rules,
                ),
            });
        }
        intents
            .into_iter()
            .filter(|intent| match intent {
                OrderIntent::SubmitIoc { quantity, .. } => *quantity > 0.0,
                _ => true,
            })
            .collect()
    }

    fn on_signal_valid_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        Vec::new()
    }
}

/// Whether an IOC at `limit` on `side` crosses a level the most aggressive
/// IOC already in flight on that side cannot reach: a buy must cross an ask
/// above that IOC's limit, a sell a bid below it. Until the venue answers,
/// the book still shows what that IOC is taking, so an IOC that reaches no
/// further would only fire at the same liquidity again.
fn reaches_past_in_flight(
    levels: &[BookLevel],
    side: Side,
    limit: f64,
    in_flight_limit: Option<f64>,
) -> bool {
    let Some(in_flight_limit) = in_flight_limit else {
        return true;
    };
    levels.iter().any(|level| match side {
        Side::Buy => level.price > in_flight_limit && level.price <= limit,
        Side::Sell => level.price < in_flight_limit && level.price >= limit,
    })
}
