use anyhow::{Result, bail};
use monte_feed::Feed;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EventTypeFilter {
    pub(crate) all: bool,
    pub(crate) trade: bool,
    pub(crate) bbo_quantity: bool,
    pub(crate) bbo_price: bool,
}

impl EventTypeFilter {
    // Multiple --type values are combined with OR semantics. The all flag is
    // intentionally dominant so "--type all --type trade" still prints all events.
    pub(crate) fn empty() -> Self {
        Self {
            all: false,
            trade: false,
            bbo_quantity: false,
            bbo_price: false,
        }
    }

    pub(crate) fn all() -> Self {
        Self {
            all: true,
            trade: false,
            bbo_quantity: false,
            bbo_price: false,
        }
    }

    pub(crate) fn add_arg(&mut self, value: &str) -> Result<()> {
        for raw_flag in value.split(',') {
            let flag = raw_flag.trim();
            if flag.is_empty() {
                bail!("--type contains an empty flag");
            }
            match flag {
                "trade" | "trades" => self.trade = true,
                "bbo" | "bbo_quantity" => self.bbo_quantity = true,
                "bbo_price" => self.bbo_price = true,
                "all" => self.all = true,
                other => bail!(
                    "unknown --type {other}; expected trade/trades, bbo/bbo_quantity, bbo_price, or all"
                ),
            }
        }
        Ok(())
    }

    pub(crate) fn matches(&self, event_type: EventTypeMatch) -> bool {
        self.all
            || (self.trade && event_type.trade)
            || (self.bbo_quantity && event_type.bbo_quantity)
            || (self.bbo_price && event_type.bbo_price)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct EventTypeMatch {
    trade: bool,
    bbo_quantity: bool,
    bbo_price: bool,
}

impl EventTypeMatch {
    pub(crate) fn from_update(is_trade: bool, before_bbo: &FeedBbo, after_bbo: &FeedBbo) -> Self {
        Self {
            trade: is_trade,
            bbo_quantity: before_bbo != after_bbo,
            bbo_price: !before_bbo.same_prices(after_bbo),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct FeedBbo {
    bid: Option<(f64, f64)>,
    ask: Option<(f64, f64)>,
}

impl FeedBbo {
    pub(crate) fn from_feed(feed: &Feed) -> Self {
        Self {
            bid: feed.best_bid().map(|level| (level.price, level.quantity)),
            ask: feed.best_ask().map(|level| (level.price, level.quantity)),
        }
    }

    fn same_prices(&self, other: &Self) -> bool {
        self.bid.map(|(price, _)| price) == other.bid.map(|(price, _)| price)
            && self.ask.map(|(price, _)| price) == other.ask.map(|(price, _)| price)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_type_match_detects_bbo_price_and_quantity_changes() {
        let before = FeedBbo {
            bid: Some((1.0, 2.0)),
            ask: Some((3.0, 4.0)),
        };
        let quantity_change = FeedBbo {
            bid: Some((1.0, 5.0)),
            ask: Some((3.0, 4.0)),
        };
        let price_change = FeedBbo {
            bid: Some((1.1, 5.0)),
            ask: Some((3.0, 4.0)),
        };

        assert_eq!(
            EventTypeMatch::from_update(false, &before, &quantity_change),
            EventTypeMatch {
                trade: false,
                bbo_quantity: true,
                bbo_price: false,
            }
        );
        assert_eq!(
            EventTypeMatch::from_update(false, &before, &price_change),
            EventTypeMatch {
                trade: false,
                bbo_quantity: true,
                bbo_price: true,
            }
        );
    }
}
