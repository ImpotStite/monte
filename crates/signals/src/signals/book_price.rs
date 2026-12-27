//! Shared shape of the signals that price a side of the book
//! (`PriceForSize`, `PriceForNotional`, `PriceForRestingQuantity`): they
//! subscribe to one instrument's book and emit the bid price, the ask price,
//! or their mean, differing only in how one side is priced.

use monte_config::SignalConfig;
use monte_core::{InstrumentId, Side, SignalId};
use monte_feed::{Feed, FeedBookUpdate, FeedMultiLevelBookUpdate};

use crate::{
    BookReach, BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue,
    required_id, required_string_param,
};

/// Prices one side of the book for a [`BookPriceSignal`].
pub(super) trait BookSidePricer {
    /// The price on `side`: [`Side::Buy`] for the bid metric, [`Side::Sell`]
    /// for the ask metric.
    fn price(&self, ctx: &SignalContext, feed: &Feed, side: Side) -> Option<f64>;

    /// See [`Signal::book_reach`].
    fn reach(&self) -> BookReach;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BookPriceMetric {
    Bid,
    Ask,
    Mean,
}

#[derive(Clone, Debug)]
pub(super) struct BookPriceSignal<P> {
    id: SignalId,
    book_update_subscriptions: Vec<InstrumentId>,
    metric: BookPriceMetric,
    pricer: P,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

impl<P: BookSidePricer> BookPriceSignal<P> {
    /// Builds the signal from `config`'s `id` and `instrument`.
    pub(super) fn build(
        config: &SignalConfig,
        metric: BookPriceMetric,
        pricer: P,
    ) -> Result<Self, BuildError> {
        Ok(Self {
            id: required_id(config)?,
            book_update_subscriptions: vec![required_string_param(config, "instrument")?.into()],
            metric,
            pricer,
            value: SignalValue::default(),
            is_valid: false,
            dependencies: Vec::new(),
        })
    }

    fn update_from_book(&mut self, ctx: &SignalContext, feed: &Feed) -> SignalUpdate {
        let bid_price = || self.pricer.price(ctx, feed, Side::Buy);
        let ask_price = || self.pricer.price(ctx, feed, Side::Sell);
        let next = match self.metric {
            BookPriceMetric::Bid => bid_price(),
            BookPriceMetric::Ask => ask_price(),
            BookPriceMetric::Mean => match (bid_price(), ask_price()) {
                (Some(bid), Some(ask)) => Some((bid + ask) / 2.0),
                _ => None,
            },
        };
        self.set_number_and_validity(next)
    }
}

impl<P: BookSidePricer> Signal for BookPriceSignal<P> {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.book_update_subscriptions
    }

    fn book_reach(&self) -> BookReach {
        self.pricer.reach()
    }

    fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        self.update_from_book(ctx, event.feed)
    }

    fn on_multi_level_book_update(
        &mut self,
        ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.update_from_book(ctx, event.feed)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl<P> MutableSignalState for BookPriceSignal<P> {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

/// Parses `metric`: `bid`, `ask`, or `mean`, defaulting to `mean`.
pub(super) fn book_price_metric(config: &SignalConfig) -> Result<BookPriceMetric, BuildError> {
    let Some(value) = config.params.get("metric") else {
        return Ok(BookPriceMetric::Mean);
    };
    let Some(metric) = value.as_str() else {
        return Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "metric".to_owned(),
            message: "must be a string".to_owned(),
        });
    };
    match metric {
        "bid" => Ok(BookPriceMetric::Bid),
        "ask" => Ok(BookPriceMetric::Ask),
        "mean" => Ok(BookPriceMetric::Mean),
        _ => Err(BuildError::InvalidField {
            signal: config.id.clone(),
            field: "metric".to_owned(),
            message: "must be 'bid', 'ask', or 'mean'".to_owned(),
        }),
    }
}
