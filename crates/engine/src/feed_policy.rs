//! Per-instrument feed policy overrides for [`MarketDataEngine`].

use crate::feeds::FeedIndex;
use crate::market_data::SourceExchange;
use crate::market_data_engine::{MarketDataEngine, max_book_depth_bps_from_settings};
use monte_config::{FeedRuntimeOverride, FeedSeedingMode, FeedSettings};
use monte_core::InstrumentId;
use monte_feed::LEVEL_UPDATES_TO_SEED;
use std::collections::BTreeMap;

/// Effective per-instrument feed policy after resolving overrides against
/// [`SourceExchange`] defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedFeedPolicy {
    pub level_updates_seed: bool,
    pub level_updates_to_seed: u32,
    pub trades_lead_the_book: bool,
    pub trades_lead_the_book_by_sequence: bool,
    pub caps_book_depth: bool,
}

/// Optional per-instrument overrides applied when building or updating a feed
/// slot in [`MarketDataEngine`]. Omitted fields fall back to the instrument's
/// [`SourceExchange`] defaults.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FeedPolicyOverride {
    pub seeding_mode: Option<FeedSeedingMode>,
    pub trades_lead_the_book: Option<bool>,
    pub caps_book_depth: Option<bool>,
}

impl FeedPolicyOverride {
    pub fn from_feed_settings(settings: &FeedSettings) -> Self {
        Self {
            seeding_mode: settings.seeding_mode,
            trades_lead_the_book: settings.trades_lead_the_book,
            caps_book_depth: settings.caps_book_depth,
        }
    }

    pub fn from_runtime_override(override_cfg: &FeedRuntimeOverride) -> Self {
        Self {
            seeding_mode: override_cfg.seeding_mode,
            trades_lead_the_book: override_cfg.trades_lead_the_book,
            caps_book_depth: override_cfg.caps_book_depth,
        }
    }

    /// Merge `self` (lower precedence) with `higher` (higher precedence)
    /// field by field: any `Some` field in `higher` overrides `self`.
    pub fn merge_with(self, higher: Self) -> Self {
        Self {
            seeding_mode: higher.seeding_mode.or(self.seeding_mode),
            trades_lead_the_book: higher.trades_lead_the_book.or(self.trades_lead_the_book),
            caps_book_depth: higher.caps_book_depth.or(self.caps_book_depth),
        }
    }

    /// Resolve this override against `instrument`'s [`SourceExchange`] defaults.
    pub fn resolve_for(&self, instrument: &InstrumentId) -> ResolvedFeedPolicy {
        let exchange = SourceExchange::from_instrument(instrument);
        let (level_updates_seed, level_updates_to_seed) =
            match self.seeding_mode.unwrap_or(FeedSeedingMode::Default) {
                FeedSeedingMode::Default => {
                    (!exchange.feed_waits_for_a_snapshot(), LEVEL_UPDATES_TO_SEED)
                }
                FeedSeedingMode::Immediate => (true, 1),
                FeedSeedingMode::WaitForSnapshot => (false, LEVEL_UPDATES_TO_SEED),
            };
        ResolvedFeedPolicy {
            level_updates_seed,
            level_updates_to_seed,
            trades_lead_the_book: self
                .trades_lead_the_book
                .unwrap_or_else(|| exchange.trades_lead_the_book()),
            trades_lead_the_book_by_sequence: self.trades_lead_the_book.is_none()
                && exchange.trades_lead_the_book_by_sequence(),
            caps_book_depth: self
                .caps_book_depth
                .unwrap_or_else(|| exchange.caps_book_depth()),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.seeding_mode.is_none()
            && self.trades_lead_the_book.is_none()
            && self.caps_book_depth.is_none()
    }
}

/// Extract engine-level feed policy overrides from `feed_settings`.
pub fn feed_policy_overrides_from_settings(
    feed_settings: &BTreeMap<InstrumentId, FeedSettings>,
) -> BTreeMap<InstrumentId, FeedPolicyOverride> {
    feed_settings
        .iter()
        .filter_map(|(instrument, settings)| {
            let policy = FeedPolicyOverride::from_feed_settings(settings);
            (!policy.is_empty()).then_some((instrument.clone(), policy))
        })
        .collect()
}

/// Extract engine-level feed policy overrides from `RuntimeConfig.feed_overrides`.
pub fn feed_policy_overrides_from_runtime(
    overrides: &BTreeMap<InstrumentId, FeedRuntimeOverride>,
) -> BTreeMap<InstrumentId, FeedPolicyOverride> {
    overrides
        .iter()
        .filter_map(|(instrument, override_cfg)| {
            let policy = FeedPolicyOverride::from_runtime_override(override_cfg);
            (!policy.is_empty()).then_some((instrument.clone(), policy))
        })
        .collect()
}

/// Merge two per-instrument policy maps field by field, with `higher` taking
/// precedence over `base` for every field it sets.
pub fn merge_feed_policy_overrides(
    mut base: BTreeMap<InstrumentId, FeedPolicyOverride>,
    higher: BTreeMap<InstrumentId, FeedPolicyOverride>,
) -> BTreeMap<InstrumentId, FeedPolicyOverride> {
    for (instrument, override_policy) in higher {
        base.entry(instrument)
            .and_modify(|existing| *existing = existing.merge_with(override_policy))
            .or_insert(override_policy);
    }
    base
}

impl MarketDataEngine {
    /// Apply both `max_book_depth_bps` and feed policy overrides from
    /// `feed_settings` (`StrategyConfig` or `SignalSamplingConfig`).
    pub fn apply_feed_settings(&mut self, feed_settings: &BTreeMap<InstrumentId, FeedSettings>) {
        self.set_max_book_depth_bps(max_book_depth_bps_from_settings(feed_settings));
        self.set_feed_policy_overrides(feed_policy_overrides_from_settings(feed_settings));
    }

    /// Builder variant of [`Self::set_feed_policy_overrides`].
    pub fn with_feed_policy_overrides(
        mut self,
        overrides: BTreeMap<InstrumentId, FeedPolicyOverride>,
    ) -> Self {
        self.set_feed_policy_overrides(overrides);
        self
    }

    /// Apply per-instrument policy overrides to existing and future feeds in
    /// this engine. Instruments absent from `overrides` revert to their
    /// [`SourceExchange`] defaults.
    pub fn set_feed_policy_overrides(
        &mut self,
        overrides: BTreeMap<InstrumentId, FeedPolicyOverride>,
    ) {
        self.feed_policy_overrides = overrides;
        let indices: Vec<FeedIndex> = self.feeds.indices().collect();
        for index in indices {
            let instrument = self.feeds.at(index).instrument().clone();
            let (level_updates_seed, level_updates_to_seed) = self.seeding_for(&instrument);
            let policy = self.resolved_policy_for(&instrument);
            let max_book_depth_bps = self.max_book_depth_bps_for(&instrument);
            self.feeds
                .set_trade_policy_at(index, policy);
            let feed = self.feeds.at_mut(index);
            feed.set_seeding(level_updates_seed, level_updates_to_seed);
            feed.set_max_book_depth_bps(max_book_depth_bps);
        }
    }

    pub(crate) fn resolved_policy_for(&self, instrument: &InstrumentId) -> ResolvedFeedPolicy {
        self.feed_policy_overrides
            .get(instrument)
            .copied()
            .unwrap_or_default()
            .resolve_for(instrument)
    }

    pub(crate) fn caps_book_depth_for(&self, instrument: &InstrumentId) -> bool {
        self.resolved_policy_for(instrument).caps_book_depth
    }

    #[cfg(test)]
    pub(crate) fn trades_lead_the_book_for(&self, instrument: &InstrumentId) -> bool {
        self.resolved_policy_for(instrument).trades_lead_the_book
    }

    pub(crate) fn seeding_for(&self, instrument: &InstrumentId) -> (bool, u32) {
        let resolved = self.resolved_policy_for(instrument);
        (resolved.level_updates_seed, resolved.level_updates_to_seed)
    }

    /// Whether `instrument` waits for a non-empty `BookSnapshot` to seed
    /// under its resolved feed policy (including `feed_settings` /
    /// `feed_overrides` overrides).
    pub fn feed_waits_for_snapshot(&self, instrument: &InstrumentId) -> bool {
        !self.seeding_for(instrument).0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_data::BookSnapshot;
    use monte_core::Side;
    use monte_feed::{BookUpdate, FeedBookLevel, TradeUpdate};
    use monte_signals::SignalRegistry;

    fn engine_for(instruments: &[&str]) -> MarketDataEngine {
        MarketDataEngine::from_signal_configs(
            &[],
            instruments.iter().map(|id| InstrumentId::from(*id)),
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
    }

    fn snapshot(instrument: &str, bid: f64, ask: f64) -> BookSnapshot {
        BookSnapshot::new(
            1_000,
            instrument,
            vec![FeedBookLevel::aggregate(bid, 10.0)],
            vec![FeedBookLevel::aggregate(ask, 10.0)],
        )
    }

    #[test]
    fn immediate_seeding_seeds_only_the_targeted_instrument_on_first_update() {
        let btc = InstrumentId::from("BINANCE.BTCUSDT");
        let eth = InstrumentId::from("BINANCE.ETHUSDT");
        let mut engine = engine_for(&["BINANCE.BTCUSDT", "BINANCE.ETHUSDT"])
            .with_feed_policy_overrides(BTreeMap::from([(
                btc.clone(),
                FeedPolicyOverride {
                    seeding_mode: Some(FeedSeedingMode::Immediate),
                    ..FeedPolicyOverride::default()
                },
            )]));

        assert!(!engine.feed_is_valid(&btc));
        assert!(!engine.feed_is_valid(&eth));

        engine.on_book_update(
            btc.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 1.0),
        );
        engine.on_book_update(
            eth.clone(),
            BookUpdate::new(100, Side::Buy, 100.0, 0.0, 1.0),
        );

        assert!(engine.feed_is_valid(&btc));
        assert!(!engine.feed_is_valid(&eth));

        // An empty snapshot unseeds `btc`, and its immediate override carries
        // across the rebuilt feed so the next single book update re-seeds it.
        engine.on_book_snapshot(BookSnapshot::new(
            200,
            "BINANCE.BTCUSDT",
            Vec::<FeedBookLevel>::new(),
            Vec::<FeedBookLevel>::new(),
        ));
        assert!(!engine.feed_is_valid(&btc));
        engine.on_book_update(
            btc.clone(),
            BookUpdate::new(300, Side::Buy, 101.0, 0.0, 2.0),
        );
        assert!(engine.feed_is_valid(&btc));
    }

    #[test]
    fn wait_for_snapshot_holds_only_the_targeted_coinbase_instrument() {
        let mon = InstrumentId::from("COINBASE.MONUSD");
        let eth = InstrumentId::from("COINBASE.ETHUSD");
        let mut engine = engine_for(&["COINBASE.MONUSD", "COINBASE.ETHUSD"])
            .with_feed_policy_overrides(BTreeMap::from([(
                mon.clone(),
                FeedPolicyOverride {
                    seeding_mode: Some(FeedSeedingMode::WaitForSnapshot),
                    ..FeedPolicyOverride::default()
                },
            )]));

        for idx in 0..LEVEL_UPDATES_TO_SEED {
            let price = 100.0 - idx as f64 * 0.01;
            engine.on_book_update(
                mon.clone(),
                BookUpdate::new(idx as u64 + 1, Side::Buy, price, 0.0, 1.0),
            );
            engine.on_book_update(
                eth.clone(),
                BookUpdate::new(idx as u64 + 1, Side::Buy, price, 0.0, 1.0),
            );
        }

        assert!(!engine.feed_is_valid(&mon));
        assert!(engine.feed_is_valid(&eth));

        engine.on_book_snapshot(snapshot("COINBASE.MONUSD", 100.0, 101.0));
        assert!(engine.feed_is_valid(&mon));
    }

    #[test]
    fn trades_lead_the_book_override_changes_only_targeted_instruments() {
        let binance_off = InstrumentId::from("BINANCE.BTCUSDT");
        let binance_default = InstrumentId::from("BINANCE.ETHUSDT");
        let coinbase_on = InstrumentId::from("COINBASE.MONUSD");
        let coinbase_default = InstrumentId::from("COINBASE.ETHUSD");

        let mut engine = engine_for(&[
            "BINANCE.BTCUSDT",
            "BINANCE.ETHUSDT",
            "COINBASE.MONUSD",
            "COINBASE.ETHUSD",
        ])
        .with_feed_policy_overrides(BTreeMap::from([
            (
                binance_off.clone(),
                FeedPolicyOverride {
                    trades_lead_the_book: Some(false),
                    ..FeedPolicyOverride::default()
                },
            ),
            (
                coinbase_on.clone(),
                FeedPolicyOverride {
                    trades_lead_the_book: Some(true),
                    ..FeedPolicyOverride::default()
                },
            ),
        ]));

        for instr in [
            "BINANCE.BTCUSDT",
            "BINANCE.ETHUSDT",
            "COINBASE.MONUSD",
            "COINBASE.ETHUSD",
        ] {
            engine.on_book_snapshot(snapshot(instr, 100.0, 101.0));
            engine.on_trade_update(instr, TradeUpdate::new(2_000, Side::Buy, 101.0, 4.0));
        }

        // Binance default deducts trade qty from ask (10 -> 6); overridden does not (stays 10).
        assert_eq!(engine.feeds[&binance_off].best_ask().unwrap().quantity, 10.0);
        assert_eq!(
            engine.feeds[&binance_default].best_ask().unwrap().quantity,
            6.0
        );
        // Coinbase default leaves ask at 10; overridden deducts (10 -> 6).
        assert_eq!(engine.feeds[&coinbase_on].best_ask().unwrap().quantity, 6.0);
        assert_eq!(
            engine.feeds[&coinbase_default].best_ask().unwrap().quantity,
            10.0
        );
    }

    #[test]
    fn caps_book_depth_override_enables_or_disables_depth_trimming() {
        let binance_uncapped = InstrumentId::from("BINANCE.BTCUSDT");
        let binance_default = InstrumentId::from("BINANCE.ETHUSDT");
        let hl_capped = InstrumentId::from("HYPERLIQUID.BTCUSDCP");
        let hl_default = InstrumentId::from("HYPERLIQUID.ETHUSDCP");

        let mut engine = engine_for(&[
            "BINANCE.BTCUSDT",
            "BINANCE.ETHUSDT",
            "HYPERLIQUID.BTCUSDCP",
            "HYPERLIQUID.ETHUSDCP",
        ])
        .with_feed_policy_overrides(BTreeMap::from([
            (
                binance_uncapped.clone(),
                FeedPolicyOverride {
                    caps_book_depth: Some(false),
                    ..FeedPolicyOverride::default()
                },
            ),
            (
                hl_capped.clone(),
                FeedPolicyOverride {
                    caps_book_depth: Some(true),
                    ..FeedPolicyOverride::default()
                },
            ),
        ]));

        // Build 30 levels per side with the tail > 200 bps from midpoint 100.0.
        let deep_snapshot = |instrument: &str| {
            let bids: Vec<FeedBookLevel> = (0..30)
                .map(|i| FeedBookLevel::aggregate(99.9 - i as f64 * 0.5, 1.0))
                .collect();
            let asks: Vec<FeedBookLevel> = (0..30)
                .map(|i| FeedBookLevel::aggregate(100.1 + i as f64 * 0.5, 1.0))
                .collect();
            BookSnapshot::new(1_000, instrument, bids, asks)
        };

        for instr in [
            "BINANCE.BTCUSDT",
            "BINANCE.ETHUSDT",
            "HYPERLIQUID.BTCUSDCP",
            "HYPERLIQUID.ETHUSDCP",
        ] {
            engine.on_book_snapshot(deep_snapshot(instr));
        }

        // Uncapped keeps all 30 levels; capped trims to MIN_RETAINED_LEVELS (20).
        assert_eq!(engine.feeds[&binance_uncapped].buy_book().levels().len(), 30);
        assert_eq!(engine.feeds[&binance_default].buy_book().levels().len(), 20);
        assert_eq!(engine.feeds[&hl_capped].buy_book().levels().len(), 20);
        assert_eq!(engine.feeds[&hl_default].buy_book().levels().len(), 30);
    }

    #[test]
    fn apply_feed_settings_and_merge_precedence_with_runtime_overrides() {
        let btc = InstrumentId::from("BINANCE.BTCUSDT");
        let eth = InstrumentId::from("BINANCE.ETHUSDT");
        let coinbase = InstrumentId::from("COINBASE.MONUSD");

        let feed_settings = BTreeMap::from([
            (
                btc.clone(),
                FeedSettings {
                    max_book_depth_bps: Some(500.0),
                    seeding_mode: Some(FeedSeedingMode::Immediate),
                    trades_lead_the_book: Some(false),
                    caps_book_depth: Some(false),
                    ..FeedSettings::default()
                },
            ),
            (
                eth.clone(),
                FeedSettings {
                    seeding_mode: Some(FeedSeedingMode::Immediate),
                    trades_lead_the_book: Some(false),
                    ..FeedSettings::default()
                },
            ),
        ]);

        let mut engine = engine_for(&["BINANCE.BTCUSDT", "BINANCE.ETHUSDT", "COINBASE.MONUSD"]);
        engine.apply_feed_settings(&feed_settings);
        assert_eq!(engine.seeding_for(&btc), (true, 1));
        assert!(!engine.trades_lead_the_book_for(&btc));
        assert!(!engine.caps_book_depth_for(&btc));
        assert_eq!(engine.max_book_depth_bps_for(&btc), None);

        // Runtime overrides merge field-by-field on top of feed_settings.
        let runtime_overrides = BTreeMap::from([
            (
                btc.clone(),
                FeedRuntimeOverride {
                    // Explicitly reverting seeding_mode to Default overrides Immediate.
                    seeding_mode: Some(FeedSeedingMode::Default),
                    // Re-enabling caps_book_depth restores feed_settings.max_book_depth_bps (500).
                    caps_book_depth: Some(true),
                    // Leaving trades_lead_the_book None preserves feed_settings (false).
                    ..FeedRuntimeOverride::default()
                },
            ),
            (
                coinbase.clone(),
                FeedRuntimeOverride {
                    trades_lead_the_book: Some(true),
                    ..FeedRuntimeOverride::default()
                },
            ),
        ]);

        let merged = merge_feed_policy_overrides(
            feed_policy_overrides_from_settings(&feed_settings),
            feed_policy_overrides_from_runtime(&runtime_overrides),
        );
        engine.set_feed_policy_overrides(merged);

        // BTC: seeding reverted to Binance default (wait for snapshot), trades_lead stayed false,
        // caps_book_depth became true -> uses feed_settings.max_book_depth_bps (500).
        assert_eq!(engine.seeding_for(&btc), (false, LEVEL_UPDATES_TO_SEED));
        assert!(!engine.trades_lead_the_book_for(&btc));
        assert!(engine.caps_book_depth_for(&btc));
        assert_eq!(engine.max_book_depth_bps_for(&btc), Some(500.0));

        // ETH: untouched by runtime_overrides, keeps feed_settings.
        assert_eq!(engine.seeding_for(&eth), (true, 1));
        assert!(!engine.trades_lead_the_book_for(&eth));

        // Coinbase: added by runtime_overrides.
        assert!(engine.trades_lead_the_book_for(&coinbase));
    }

    #[test]
    fn immediate_seeding_ignores_zero_qty_delete_on_empty_book() {
        let binance = InstrumentId::from("BINANCE.BTCUSDT");
        let mut engine = MarketDataEngine::from_signal_configs(
            &[],
            vec![binance.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap()
        .with_feed_policy_overrides(BTreeMap::from([(
            binance.clone(),
            FeedPolicyOverride {
                seeding_mode: Some(FeedSeedingMode::Immediate),
                ..Default::default()
            },
        )]));
        assert!(!engine.feed_waits_for_snapshot(&binance));

        // Zero-quantity deletion on an empty book must NOT mark the feed valid.
        engine.on_update(crate::MarketDataUpdate::book_update(
            binance.clone(),
            BookUpdate::new(1, Side::Buy, 100.0, 0.0, 0.0),
        ));
        assert!(!engine.feed_is_valid(&binance));

        // First positive resting level seeds immediately.
        engine.on_update(crate::MarketDataUpdate::book_update(
            binance.clone(),
            BookUpdate::new(2, Side::Buy, 100.0, 0.0, 1.5),
        ));
        assert!(engine.feed_is_valid(&binance));
    }
}
