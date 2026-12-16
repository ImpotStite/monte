use crate::Feed;
use monte_core::{InstrumentId, Timestamp};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A keyed numeric scalar update carried on a market-data feed.
///
/// `None` (or any non-finite `f64`, normalized to `None`) explicitly marks
/// `key` invalid on `instrument` until a later finite value arrives.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScalarUpdate {
    pub timestamp: Timestamp,
    pub instrument: InstrumentId,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<f64>,
}

impl ScalarUpdate {
    pub fn new(
        timestamp: Timestamp,
        instrument: impl Into<InstrumentId>,
        key: impl Into<String>,
        value: Option<f64>,
    ) -> Self {
        Self {
            timestamp,
            instrument: instrument.into(),
            key: key.into(),
            value: value.filter(|value| value.is_finite()),
        }
    }

    /// The finite numeric value, or `None` when invalid or non-finite.
    pub fn finite_value(&self) -> Option<f64> {
        self.value.filter(|value| value.is_finite())
    }
}

/// Keyed scalar state carried alongside a [`Feed`]'s order book.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FeedScalars {
    values: BTreeMap<String, Option<f64>>,
}

impl FeedScalars {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&mut self, update: &ScalarUpdate) {
        self.values
            .insert(update.key.clone(), update.finite_value());
    }

    /// Latest finite value for `key`, or `None` if absent or explicitly invalid.
    pub fn get(&self, key: &str) -> Option<f64> {
        self.values
            .get(key)
            .copied()
            .flatten()
            .filter(|value| value.is_finite())
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, Option<f64>)> {
        self.values
            .iter()
            .map(|(key, value)| (key.as_str(), *value))
    }
}

/// A scalar update as signals see it, with the feed borrowed as for
/// [`crate::FeedTradeUpdate`].
#[derive(Clone, Debug)]
pub struct FeedScalarUpdate<'a> {
    pub feed: &'a Feed,
    pub update: ScalarUpdate,
}

impl<'a> FeedScalarUpdate<'a> {
    pub fn new(feed: &'a Feed, update: ScalarUpdate) -> Self {
        Self { feed, update }
    }
}

impl Feed {
    pub fn with_scalars(mut self, scalars: FeedScalars) -> Self {
        self.seen_finite_scalar = scalars
            .iter()
            .any(|(_, value)| value.is_some_and(f64::is_finite));
        self.scalars = scalars;
        self
    }

    pub fn scalars(&self) -> &FeedScalars {
        &self.scalars
    }

    pub fn scalars_mut(&mut self) -> &mut FeedScalars {
        &mut self.scalars
    }

    pub fn scalar(&self, key: &str) -> Option<f64> {
        self.scalars.get(key)
    }

    pub fn apply_scalar_update(&mut self, update: &ScalarUpdate) {
        if update.finite_value().is_some() {
            self.seen_finite_scalar = true;
        }
        self.scalars.apply(update);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Feed;

    #[test]
    fn scalar_update_normalizes_non_finite_values_to_none() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let update = ScalarUpdate::new(10, "EXT.SIG", "alpha", Some(bad));
            assert_eq!(update.value, None);
            assert_eq!(update.finite_value(), None);
        }
        let raw_nan = ScalarUpdate {
            timestamp: 10,
            instrument: InstrumentId::from("EXT.SIG"),
            key: "alpha".to_owned(),
            value: Some(f64::NAN),
        };
        assert_eq!(raw_nan.finite_value(), None);

        let mut feed = Feed::new("EXT.SIG").with_seed_on_scalar(true);
        feed.apply_scalar_update(&ScalarUpdate::new(10, "EXT.SIG", "alpha", Some(1.25)));
        assert_eq!(feed.scalar("alpha"), Some(1.25));
        assert!(feed.is_valid());

        feed.apply_scalar_update(&raw_nan);
        assert_eq!(feed.scalar("alpha"), None);
        assert!(
            feed.is_valid(),
            "once seeded by a finite scalar, invalidating one key must not unseed the feed"
        );

        feed.apply_scalar_update(&ScalarUpdate::new(12, "EXT.SIG", "alpha", Some(-0.5)));
        assert_eq!(feed.scalar("alpha"), Some(-0.5));
    }

    #[test]
    fn leading_none_does_not_seed_and_seed_on_scalar_must_be_explicit() {
        // Default feed has seed_on_scalar == false and never seeds from scalars.
        let mut default_feed = Feed::new("EXT.MIX");
        assert!(!default_feed.seed_on_scalar());
        default_feed.apply_scalar_update(&ScalarUpdate::new(1, "EXT.MIX", "alpha", Some(1.0)));
        assert!(
            !default_feed.is_valid(),
            "without seed_on_scalar, scalar updates must not mark a feed valid"
        );

        // With seed_on_scalar enabled, a leading None or NaN must NOT seed the feed.
        let mut scalar_only = Feed::new("EXT.SIG").with_seed_on_scalar(true);
        assert!(!scalar_only.is_valid());
        scalar_only.apply_scalar_update(&ScalarUpdate::new(1, "EXT.SIG", "alpha", None));
        assert!(
            !scalar_only.is_valid(),
            "leading None invalidation must not seed a scalar-only feed"
        );
        scalar_only.apply_scalar_update(&ScalarUpdate::new(2, "EXT.SIG", "alpha", Some(f64::NAN)));
        assert!(!scalar_only.is_valid());

        // First finite scalar seeds the feed.
        scalar_only.apply_scalar_update(&ScalarUpdate::new(3, "EXT.SIG", "alpha", Some(1.0)));
        assert!(scalar_only.is_valid());

        // Subsequent None invalidation on one key does not unseed the feed.
        scalar_only.apply_scalar_update(&ScalarUpdate::new(4, "EXT.SIG", "alpha", None));
        assert_eq!(scalar_only.scalar("alpha"), None);
        assert!(scalar_only.is_valid());
    }

    #[test]
    fn scalar_update_omits_value_when_none_and_accepts_null_on_deserialize() {
        let absent = ScalarUpdate::new(42, "EXT.SIG", "alpha", None);
        let wire = serde_json::to_string(&absent).unwrap();
        assert!(!wire.contains("null"), "{wire}");
        assert_eq!(serde_json::from_str::<ScalarUpdate>(&wire).unwrap(), absent);
        let explicit_null =
            r#"{"timestamp":42,"instrument":"EXT.SIG","key":"alpha","value":null}"#;
        assert_eq!(
            serde_json::from_str::<ScalarUpdate>(explicit_null).unwrap(),
            absent
        );
    }
}
