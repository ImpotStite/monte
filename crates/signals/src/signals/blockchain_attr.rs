//! `BlockchainAttr` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `attr`: one of `BlockNumber`, `TransactionIndex`, `LogIndex`, or
//!   `TransactionHash`.
//!
//! Behavior:
//! - Subscribes to book updates for `instrument`.
//! - On each subscribed book update, reads the latest blockchain
//!   attributes carried by the feed.
//! - Emits the selected numeric attribute as an integer.
//! - Emits `TransactionHash` as a text value.
//! - Becomes invalid when the feed does not currently have that attribute.

use monte_config::SignalConfig;
use monte_core::{InstrumentId, SignalId};
use monte_feed::{Feed, FeedBookUpdate, FeedMultiLevelBookUpdate};

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, ValueType,
    required_id, required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BlockchainAttrKind {
    BlockNumber,
    TransactionIndex,
    LogIndex,
    TransactionHash,
}

#[derive(Clone, Debug)]
struct BlockchainAttrSignal {
    id: SignalId,
    book_update_subscriptions: Vec<InstrumentId>,
    attr: BlockchainAttrKind,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

impl Signal for BlockchainAttrSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.book_update_subscriptions
    }

    fn on_book_update(&mut self, _ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        self.update_from_book(event.feed)
    }

    fn on_multi_level_book_update(
        &mut self,
        _ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.update_from_book(event.feed)
    }

    fn value_type(&self, _ctx: &SignalContext) -> ValueType {
        match self.attr {
            BlockchainAttrKind::BlockNumber
            | BlockchainAttrKind::TransactionIndex
            | BlockchainAttrKind::LogIndex => ValueType::Integer,
            BlockchainAttrKind::TransactionHash => ValueType::Text,
        }
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl BlockchainAttrSignal {
    fn update_from_book(&mut self, feed: &Feed) -> SignalUpdate {
        let next = match self.attr {
            BlockchainAttrKind::BlockNumber => feed
                .block_number()
                .map(|value| SignalValue::Integer(i128::from(value))),
            BlockchainAttrKind::TransactionIndex => feed
                .transaction_index()
                .map(|value| SignalValue::Integer(i128::from(value))),
            BlockchainAttrKind::LogIndex => feed
                .log_index()
                .map(|value| SignalValue::Integer(i128::from(value))),
            BlockchainAttrKind::TransactionHash => feed
                .transaction_hash()
                .map(|value| SignalValue::Text(value.to_owned())),
        };
        self.set_value_and_validity(next)
    }
}

impl MutableSignalState for BlockchainAttrSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_blockchain_attr_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let attr = match required_string_param(config, "attr")?.as_str() {
        "BlockNumber" => BlockchainAttrKind::BlockNumber,
        "TransactionIndex" => BlockchainAttrKind::TransactionIndex,
        "LogIndex" => BlockchainAttrKind::LogIndex,
        "TransactionHash" => BlockchainAttrKind::TransactionHash,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "attr".to_owned(),
                message: format!(
                    "must be BlockNumber, TransactionIndex, LogIndex, or TransactionHash, got {other}"
                ),
            });
        }
    };

    Ok(Box::new(BlockchainAttrSignal {
        id: required_id(config)?,
        book_update_subscriptions: vec![required_string_param(config, "instrument")?.into()],
        attr,
        value: SignalValue::default(),
        is_valid: false,
        dependencies: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, signal_config},
    };
    use monte_core::Side;
    use monte_feed::{BlockchainAttrs, BookUpdate, Feed, FeedBookLevel, FeedBookUpdate};
    use serde_json::Value;

    #[test]
    fn blockchain_attr_reads_latest_feed_attrs() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "BlockchainAttr:block",
                    "BlockchainAttr",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("BlockNumber".to_owned())),
                    ],
                ),
                signal_config(
                    "BlockchainAttr:tx",
                    "BlockchainAttr",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("TransactionIndex".to_owned())),
                    ],
                ),
                signal_config(
                    "BlockchainAttr:log",
                    "BlockchainAttr",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("LogIndex".to_owned())),
                    ],
                ),
                signal_config(
                    "BlockchainAttr:hash",
                    "BlockchainAttr",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("TransactionHash".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let mut feed = Feed::from_levels(
            "EX.A",
            vec![FeedBookLevel::aggregate(9.0, 5.0)],
            vec![FeedBookLevel::aggregate(10.0, 7.0)],
        );
        let update = BookUpdate::new(1, Side::Buy, 9.0, 5.0, 6.0).with_blockchain_attrs(
            BlockchainAttrs::new(77_013_785, 12, 34).with_transaction_hash("0xabcdef"),
        );
        feed.apply_book_update(&update);
        runtime.apply_feed_subscriptions(&mut feed);
        let updates = runtime.on_book_update(&FeedBookUpdate::new(&feed, update));

        assert_notification(&updates, "BlockchainAttr:block", true, true);
        assert_notification(&updates, "BlockchainAttr:tx", true, true);
        assert_notification(&updates, "BlockchainAttr:log", true, true);
        assert_notification(&updates, "BlockchainAttr:hash", true, true);
        assert_eq!(
            runtime.signal_value(&SignalId::from("BlockchainAttr:block")),
            Some(SignalValue::Integer(77_013_785))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("BlockchainAttr:tx")),
            Some(SignalValue::Integer(12))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("BlockchainAttr:log")),
            Some(SignalValue::Integer(34))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("BlockchainAttr:hash")),
            Some(SignalValue::Text("0xabcdef".to_owned()))
        );
    }
}
