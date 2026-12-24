use crate::{ActorConfig, FeedConfig, PriceSignalConfig, ValidationError};
use monte_core::{InstrumentId, SignalId};
use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// InstrumentId canonicalizes venue aliases during deserialization. Check
/// entries before a map can silently replace an earlier risk setting.
pub(crate) fn deserialize_order_reference_price<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<PriceSignalConfig>, D::Error> {
    struct Reference;

    impl<'de> Visitor<'de> for Reference {
        type Value = Option<PriceSignalConfig>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("order_reference_price as a Signal ID or instrument-to-Signal map")
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_str<E: de::Error>(self, id: &str) -> Result<Self::Value, E> {
            Ok(Some(PriceSignalConfig::single(id)))
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut references = BTreeMap::new();
            while let Some((instrument, signal)) = map.next_entry::<InstrumentId, SignalId>()? {
                if let Some(existing) = references.get(&instrument)
                    && existing != &signal
                {
                    return Err(de::Error::custom(format!(
                        "conflicting order_reference_price for {instrument} ({existing} and {signal})"
                    )));
                }
                references.insert(instrument, signal);
            }
            Ok(Some(PriceSignalConfig::ByInstrument(references)))
        }
    }

    deserializer.deserialize_any(Reference)
}

/// Each per-instrument price collar names an instrument traded by at least one
/// actor (with a feed) and sets a strictly positive, finite maximum deviation
/// in basis points.
pub(crate) fn validate_max_order_price_deviation_bps(
    max_order_price_deviation_bps: &BTreeMap<InstrumentId, f64>,
    actors: &[ActorConfig],
    feeds: &[FeedConfig],
    errors: &mut Vec<ValidationError>,
) {
    let subscribed: BTreeSet<&str> = feeds
        .iter()
        .filter_map(|feed| feed.params.get("instrument").and_then(Value::as_str))
        .collect();
    let traded: BTreeSet<&str> = actors
        .iter()
        .map(|actor| actor.fields().instrument.as_str())
        .collect();
    for (instrument, bps) in max_order_price_deviation_bps {
        let owner = format!("max_order_price_deviation_bps.{instrument}");
        if !subscribed.contains(instrument.as_str()) {
            errors.push(ValidationError::new(
                owner.clone(),
                "names an instrument with no feed",
            ));
        } else if !traded.contains(instrument.as_str()) {
            errors.push(ValidationError::new(
                owner.clone(),
                "names an instrument no actor trades",
            ));
        }
        if !(bps.is_finite() && *bps > 0.0) {
            errors.push(ValidationError::new(
                owner,
                "must be a positive number of basis points",
            ));
        }
    }
}
