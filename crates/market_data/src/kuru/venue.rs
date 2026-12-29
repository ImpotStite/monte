//! Kuru as an [`OnchainVenue`] for the shared recorder engine.
//!
//! One book per market, keyed by order with raw on-chain sizes, feeds both the
//! archive (incremental events and per-minute snapshots) and the live stream.
//! Kuru has no on-chain book to walk, so a run starts from an empty book and
//! fills it from events; the recorded instruments file is re-read while
//! running, so markets can be added or removed without a restart.
use super::*;
use crate::onchain::{
    BlockOutput, BlockRef, DatasetSpec, Datasets, HeldMarkets, MarketKey, OnchainVenue, Seed,
    SeedTarget,
};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataUpdate;
use apache_avro::types::Value as AvroValue;
use serde_json::Value as JsonValue;
use std::path::Path;

/// One market's book as the checkpoint stores it. The normalizer is derived
/// from `orders`, so it is rebuilt on resume rather than persisted twice.
#[derive(Clone, Default)]
pub(super) struct KuruMarketState {
    pub(super) address_hex: String,
    pub(super) orders: HashMap<u64, ActiveOrder>,
    pub(super) last_position: Option<PersistedPosition>,
    pub(super) book: KuruBookState,
}

/// Every configured market's book, in config order.
#[derive(Clone, Default)]
pub(super) struct KuruState {
    pub(super) markets: Vec<KuruMarketState>,
}

pub(super) struct KuruVenue {
    markets: Vec<MarketKey>,
    /// `getMarketParams` per market, in `markets` order. Read from the chain,
    /// so it is venue state rather than part of the book.
    params: Vec<MarketParams>,
    /// Market address (lowercase hex) per market, for matching a log.
    addresses: Vec<String>,
    /// Inclusive lower and exclusive upper bound on persisted timestamps.
    write_start_ns: Option<i64>,
    write_end_ns: Option<i64>,
    /// Pending market list from the config watcher, applied between blocks.
    refresh: Option<ConfigRefreshReceiver>,
}

/// What the config watcher hands back: the markets, resolved again.
pub(super) struct KuruConfigRefresh {
    pub(super) markets: Vec<MarketConfig>,
}

type ConfigRefreshReceiver = tokio::sync::mpsc::UnboundedReceiver<KuruConfigRefresh>;

fn market_key(market: &MarketConfig) -> MarketKey {
    MarketKey {
        dir: address_hex(&market.address),
        instrument: format!("KURU.{}", market.symbol),
        symbol: market.symbol.clone(),
        definition: market.definition.clone(),
    }
}

impl KuruVenue {
    pub(super) fn new(
        markets: Vec<MarketConfig>,
        write_start_ns: Option<i64>,
        write_end_ns: Option<i64>,
        refresh: Option<ConfigRefreshReceiver>,
    ) -> Self {
        Self {
            addresses: markets.iter().map(|m| address_hex(&m.address)).collect(),
            markets: markets.iter().map(market_key).collect(),
            params: markets.iter().map(|m| m.params.clone()).collect(),
            write_start_ns,
            write_end_ns,
            refresh,
        }
    }

    fn index_of(&self, address_hex: &str) -> Option<usize> {
        self.addresses
            .iter()
            .position(|known| known.eq_ignore_ascii_case(address_hex))
    }

    fn persists(&self, timestamp_ns: i64) -> bool {
        should_write_timestamp(timestamp_ns, self.write_start_ns, self.write_end_ns)
    }

    /// Rebuild a market's normalizer from its orders, after a checkpoint load
    /// or a market joining.
    fn rehydrate(&self, state: &mut KuruState) -> Result<()> {
        for (index, market) in state.markets.iter_mut().enumerate() {
            let params = self
                .params
                .get(index)
                .context("market state has no params")?;
            market.book = normalizer_from_active_orders(market.orders.values(), params)?;
        }
        Ok(())
    }
}

impl OnchainVenue for KuruVenue {
    type State = KuruState;

    fn exchange(&self) -> &'static str {
        "KURU"
    }

    fn market_type(&self) -> &'static str {
        "spot"
    }

    fn datasets(&self) -> Datasets {
        Datasets {
            root_dir: KURU_DATA_DIR_NAME,
            incremental: DatasetSpec {
                name: "incremental",
                schema: incremental_schema(),
            },
            snapshot: DatasetSpec {
                name: "snapshot",
                schema: snapshot_schema(),
            },
        }
    }

    fn markets(&self) -> &[MarketKey] {
        &self.markets
    }

    /// One filter for every market, so each fetch is a single `eth_getLogs`
    /// however many markets there are. None at all without markets: an empty
    /// address list would match every contract on the chain.
    fn log_filters(&self) -> Vec<JsonValue> {
        if self.addresses.is_empty() {
            return Vec::new();
        }
        vec![json!({
            "address": self.addresses,
            "topics": [KURU_MARKET_EVENT_TOPIC0S],
        })]
    }

    fn empty_state(&self) -> KuruState {
        KuruState {
            markets: self
                .addresses
                .iter()
                .map(|address_hex| KuruMarketState {
                    address_hex: address_hex.clone(),
                    ..Default::default()
                })
                .collect(),
        }
    }

    /// Kuru has no on-chain book to walk, so the archive is the authority:
    /// each market's newest snapshot at or before the target, with the engine
    /// re-recording the blocks after it.
    async fn seed(
        &self,
        root: &Path,
        target: SeedTarget<'_>,
    ) -> Result<Option<Seed<KuruState>>> {
        let target_ns = match target {
            SeedTarget::At(at) => at.timestamp_ns,
            SeedTarget::ResumeOr(_) => i64::MAX,
        };
        let mut state = recover(root, &self.addresses, target_ns)?;
        if let Some(seed) = state.as_mut() {
            self.rehydrate(&mut seed.state)?;
        }
        Ok(state)
    }

    /// Take the markets the recorded instruments file lists now, so a market
    /// can be added or removed without restarting the recorder.
    async fn poll_markets(&mut self, state: &mut KuruState, _at: &BlockRef) -> Result<bool> {
        let Some(refresh) = self.refresh.as_mut() else {
            return Ok(false);
        };
        let Ok(refresh) = refresh.try_recv() else {
            return Ok(false);
        };
        let addresses: Vec<String> = refresh
            .markets
            .iter()
            .map(|market| address_hex(&market.address))
            .collect();
        if addresses == self.addresses {
            return Ok(false);
        }
        // Carry each surviving market's book across by address; a market that
        // joined starts empty, as a fresh run does.
        let mut markets = Vec::with_capacity(addresses.len());
        for address_hex in &addresses {
            let existing = state
                .markets
                .iter()
                .position(|market| market.address_hex.eq_ignore_ascii_case(address_hex));
            match existing {
                Some(index) => markets.push(state.markets.swap_remove(index)),
                None => {
                    eprintln!("Kuru {address_hex}: now configured; starting from an empty book");
                    markets.push(KuruMarketState {
                        address_hex: address_hex.clone(),
                        ..Default::default()
                    });
                }
            }
        }
        for dropped in &state.markets {
            eprintln!("Kuru {}: no longer configured", dropped.address_hex);
        }
        state.markets = markets;
        self.addresses = addresses;
        self.markets = refresh.markets.iter().map(market_key).collect();
        self.params = refresh.markets.iter().map(|m| m.params.clone()).collect();
        self.rehydrate(state)?;
        Ok(true)
    }

    fn apply_block(
        &mut self,
        state: &mut KuruState,
        block: &BlockRef,
        logs: &[RpcLog],
        held: &HeldMarkets,
    ) -> Result<BlockOutput> {
        let mut output = BlockOutput::default();
        for log in logs {
            let Some(address) = log.address.as_deref() else {
                continue;
            };
            let Some(index) = self
                .index_of(address)
                .filter(|index| !held.contains(*index))
            else {
                continue;
            };
            let event = decoded_event(log, block.timestamp_ns)?;
            let params = &self.params[index];
            let market = &mut state.markets[index];
            // Build the row before the book moves, matching the order the
            // standalone writer used.
            let persist = self.persists(event.timestamp_ns);
            let row = match persist {
                true => Some(build_incremental_avro(&event, params)?),
                false => None,
            };
            remove_crossed_orders(
                &mut market.orders,
                &event,
                params,
                &self.markets[index].instrument,
            )?;
            market.last_position = Some(PersistedPosition::from_event(&event));
            apply_event_to_orders(&mut market.orders, &event);
            if let Some(row) = row {
                output.rows.push((index, row));
            }
            if persist {
                let instrument = InstrumentId::from(self.markets[index].instrument.clone());
                let action = incremental_action_from_decoded_event(&event, params)?;
                let updates = market.book.apply_incremental_action(
                    action,
                    Timestamp::try_from(event.timestamp_ns)
                        .context("Kuru event timestamp is negative")?,
                    Some(blockchain_attrs_from_decoded_event(&event)),
                    instrument,
                )?;
                output.live.extend(updates.into_iter().map(|u| (index, u)));
            }
        }
        Ok(output)
    }

    fn snapshot(
        &self,
        state: &KuruState,
        market: usize,
        at: &BlockRef,
        timestamp_ns: i64,
    ) -> Result<Option<AvroValue>> {
        if !self.persists(timestamp_ns) {
            return Ok(None);
        }
        let book = &state.markets[market];
        build_snapshot_avro(
            timestamp_ns,
            at.number,
            &book.orders,
            book.last_position.as_ref(),
            &self.params[market],
        )
        .map(Some)
    }

    fn live_snapshot(
        &self,
        state: &KuruState,
        market: usize,
        timestamp_ns: i64,
    ) -> Option<MarketDataUpdate> {
        let instrument = InstrumentId::from(self.markets[market].instrument.clone());
        state.markets[market]
            .book
            .book_snapshot(timestamp_ns, instrument)
            .ok()
    }
}
