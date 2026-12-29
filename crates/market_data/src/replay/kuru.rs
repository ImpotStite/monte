mod direct;

use super::continuation::ReplayContinuation;
use super::segments::Segments;
use crate::avro_decode::{Hex, UnscaledDecimal, read_rows_while};
use crate::avro_files::{
    discover_avro_files, discover_avro_files_at_or_before, ensure_avro_files_cover_start,
    ensure_partition_covers_end,
};
use crate::kuru::normalize::{
    KuruBookEventKind, KuruBookState, KuruIncrementalAction, KuruOrderCanceledAction,
    KuruOrderCreatedAction, KuruRestingOrder, KuruTradeAction,
};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{KuruSourceEventType, MarketDataPacket};
use monte_feed::BlockchainAttrs;
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::path::{Path, PathBuf};

use super::recorded_markets::market_dir_name;
use super::{
    ChainPosition, archived_side, collect_packets, is_after_seed_position, mark_received,
    replay_incremental_start_ns,
};
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

pub(crate) struct KuruHistoricalSource;

impl KuruHistoricalSource {
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
        let address = self.market_address(market_data_root, instrument)?;
        let start_ns_i64 = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns_i64 = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        // Preserve Avro replay order: use one seed snapshot, then consume
        // incremental records in their file order without timestamp sorting.
        #[cfg(feature = "profiling")]
        let snapshot_read_start = replay_profile_start(profile.as_deref());
        let seed_snapshot = if continuing {
            None
        } else {
            self.latest_snapshot(market_data_root, &address, start_ns_i64)?
        };
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            snapshot_read_start,
            usize::from(seed_snapshot.is_some()),
        );
        let seed_position = seed_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.chain_position);
        let snapshot_start_ns = seed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.timestamp_ns)
            .unwrap_or(start_ns_i64);
        let incremental_start_ns = replay_incremental_start_ns(seed_position, snapshot_start_ns);

        let mut local_state = KuruBookState::default();
        let mut transient = Segments::transient();
        let (book, segments) = match continuation {
            Some(state) => state.book_and_segments::<KuruBookState>(),
            None => (&mut local_state, &mut transient),
        };
        let mut packets = Vec::new();
        #[cfg(feature = "profiling")]
        let seed_normalize_start = replay_profile_start(profile.as_deref());
        if let Some(raw_event) = seed_snapshot {
            let mut updates = book.apply_to_updates(
                raw_event.kind,
                raw_event.timestamp_ns,
                raw_event.blockchain_attrs,
                instrument.clone(),
            )?;
            mark_received(&mut updates, raw_event.received_timestamp_ns);
            if !updates.is_empty() {
                packets.push(MarketDataPacket::new(updates));
            }
        }
        #[cfg(feature = "profiling")]
        if let (Some(profile), Some(seed_normalize_start)) =
            (profile.as_deref_mut(), seed_normalize_start)
        {
            profile.record_packet_normalize(seed_normalize_start.elapsed());
        }

        let mut raw_events = Vec::new();
        let dataset_name = format!("{instrument} incremental");
        #[cfg(feature = "profiling")]
        let raw_events_before = raw_events.len();
        #[cfg(feature = "profiling")]
        let incremental_read_start = replay_profile_start(profile.as_deref());
        self.read_incrementals(
            segments,
            market_data_root,
            &address,
            incremental_start_ns,
            end_ns_i64,
            seed_position.is_some(),
            &dataset_name,
            require_end_coverage,
            &mut raw_events,
        )?;
        raw_events
            .retain(|event| is_after_seed_position(seed_position, event.blockchain_attrs.as_ref()));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            incremental_read_start,
            raw_events.len().saturating_sub(raw_events_before),
        );
        packets.extend(collect_packets(
            raw_events,
            |event| event.timestamp_ns,
            i64::MAX,
            |event| {
                let received_timestamp_ns = event.received_timestamp_ns;
                let mut updates = book.apply_to_updates(
                    event.kind,
                    event.timestamp_ns,
                    event.blockchain_attrs,
                    instrument.clone(),
                )?;
                mark_received(&mut updates, received_timestamp_ns);
                Ok(updates)
            },
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )?);
        Ok(packets)
    }

    fn latest_snapshot(
        &self,
        market_data_root: &Path,
        market_address: &str,
        target_ns: i64,
    ) -> Result<Option<KuruRawBookEvent>> {
        let mut latest = None;
        let partition_root =
            market_data_partition_root(market_data_root, "snapshot", market_address);
        for path in discover_avro_files_at_or_before(&partition_root, target_ns)? {
            read_latest_snapshot_file(&path, i64::MIN, target_ns, &mut latest)?;
            if latest.is_some() {
                break;
            }
        }
        Ok(latest)
    }

    fn read_incrementals(
        &self,
        segments: &mut Segments,
        market_data_root: &Path,
        market_address: &str,
        start_ns: i64,
        end_ns: i64,
        require_start_coverage: bool,
        dataset_name: &str,
        require_end_coverage: bool,
        events: &mut Vec<KuruRawBookEvent>,
    ) -> Result<()> {
        let partition_root =
            market_data_partition_root(market_data_root, "incremental", market_address);
        let paths = discover_avro_files(&partition_root, start_ns, end_ns)?;
        if require_start_coverage {
            ensure_avro_files_cover_start(&paths, start_ns, dataset_name)?;
        }
        if require_end_coverage {
            ensure_partition_covers_end(&partition_root, &paths, end_ns, dataset_name)?;
        }
        segments.retain(&paths);
        for path in &paths {
            let rows = segments.rows_with(path, direct::compile, direct::decode)?;
            read_incrementals(rows, start_ns, end_ns, events)?;
        }
        Ok(())
    }

    /// The OrderBook address `instrument` is recorded under: the market
    /// directory its newest segment header or, for segments recorded before
    /// the header existed, its sidecar names.
    fn market_address(&self, market_data_root: &Path, instrument: &InstrumentId) -> Result<String> {
        let incremental = market_data_root.join("kuru").join("incremental");
        let dir = market_dir_name(&incremental, instrument.as_str())?.ok_or_else(|| {
            anyhow!(
                "no Kuru market recorded under {} for instrument {instrument}",
                incremental.display()
            )
        })?;
        normalize_address(&dir)
    }
}

#[derive(Clone, Debug)]
struct KuruRawBookEvent {
    timestamp_ns: i64,
    received_timestamp_ns: Option<i64>,
    blockchain_attrs: Option<BlockchainAttrs>,
    chain_position: Option<ChainPosition>,
    kind: KuruBookEventKind,
}

fn read_latest_snapshot_file(
    path: &Path,
    start_ns: i64,
    target_ns: i64,
    latest: &mut Option<KuruRawBookEvent>,
) -> Result<()> {
    read_rows_while(path, |row: ArchivedSnapshot| {
        let timestamp_ns = row.snapshot_timestamp_ns;
        if timestamp_ns < start_ns {
            return Ok(true);
        }
        if timestamp_ns > target_ns {
            return Ok(false);
        }
        let chain_position = row
            .last_block_number
            .zip(row.last_log_index)
            .map(|(block_number, log_index)| -> Result<ChainPosition> {
                Ok(ChainPosition {
                    block_number: u64::try_from(block_number)
                        .context("lastBlockNumber must be non-negative")?,
                    log_index: u64::try_from(log_index)
                        .context("lastLogIndex must be non-negative")?,
                })
            })
            .transpose()?;
        let mut orders = snapshot_orders(row.bids, Side::Buy)?;
        orders.extend(snapshot_orders(row.asks, Side::Sell)?);
        *latest = Some(KuruRawBookEvent {
            timestamp_ns,
            received_timestamp_ns: row.received_timestamp_ns,
            blockchain_attrs: None,
            chain_position,
            kind: KuruBookEventKind::Snapshot { orders },
        });
        Ok(true)
    })
}

/// Archived prices and sizes carry six decimal places.
const PRICE_SCALE: i32 = 6;

/// An archived book snapshot, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedSnapshot {
    snapshot_timestamp_ns: i64,
    last_block_number: Option<i64>,
    last_log_index: Option<i64>,
    bids: Vec<ArchivedSnapshotOrder>,
    asks: Vec<ArchivedSnapshotOrder>,
    /// Absent from rows written before the field existed.
    #[serde(default)]
    received_timestamp_ns: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedSnapshotOrder {
    order_id: i64,
    price: UnscaledDecimal,
    size: UnscaledDecimal,
}

fn snapshot_orders(
    orders: Vec<ArchivedSnapshotOrder>,
    side: Side,
) -> Result<Vec<KuruRestingOrder>> {
    orders
        .into_iter()
        .map(|order| {
            Ok(KuruRestingOrder {
                order_id: order.order_id,
                side,
                price: order.price.scaled(PRICE_SCALE)?,
                size: order.size.scaled(PRICE_SCALE)?,
            })
        })
        .collect()
}

fn read_incrementals(
    rows: &[ArchivedRecord],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<KuruRawBookEvent>,
) -> Result<()> {
    for row in rows {
        if row.timestamp_ns < start_ns || row.timestamp_ns >= end_ns {
            continue;
        }
        let blockchain_attrs =
            BlockchainAttrs::new_optional(row.block_number, row.transaction_index, row.log_index)
                .with_transaction_hash(row.transaction_hash.to_hex());
        events.push(KuruRawBookEvent {
            timestamp_ns: row.timestamp_ns,
            received_timestamp_ns: row.received_timestamp_ns,
            chain_position: Some(ChainPosition::from_attrs(&blockchain_attrs)),
            blockchain_attrs: Some(blockchain_attrs),
            kind: KuruBookEventKind::Incremental {
                action: incremental_action(row.source_event_type, &row.payload)?,
            },
        });
    }
    Ok(())
}

/// An archived incremental record, as far as replay reads it.
#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedRecord {
    /// Absent from rows written before flip orders were told apart.
    source_event_type: Option<ArchivedSourceEventType>,
    block_number: u64,
    transaction_index: Option<u64>,
    log_index: u64,
    timestamp_ns: i64,
    transaction_hash: Hex,
    payload: ArchivedPayload,
    /// Absent from rows written before the field existed.
    #[serde(default)]
    received_timestamp_ns: Option<i64>,
}

#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Clone, Copy, Deserialize)]
enum ArchivedSourceEventType {
    OrderCreated,
    FlipOrderCreated,
    FlippedOrderCreated,
    OrderCanceled,
    Trade,
}

impl From<ArchivedSourceEventType> for KuruSourceEventType {
    fn from(source: ArchivedSourceEventType) -> Self {
        match source {
            ArchivedSourceEventType::OrderCreated => Self::OrderCreated,
            ArchivedSourceEventType::FlipOrderCreated => Self::FlipOrderCreated,
            ArchivedSourceEventType::FlippedOrderCreated => Self::FlippedOrderCreated,
            ArchivedSourceEventType::OrderCanceled => Self::OrderCanceled,
            ArchivedSourceEventType::Trade => Self::Trade,
        }
    }
}

/// The payload union, read by branch index in schema order.
#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Deserialize)]
enum ArchivedPayload {
    OrderCreated(ArchivedOrderCreated),
    OrderCanceled(ArchivedOrderCanceled),
    Trade(ArchivedTrade),
}

#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrderCreated {
    order_id: i64,
    owner: Hex,
    #[serde(deserialize_with = "archived_side")]
    side: Side,
    price_raw: i64,
    price: UnscaledDecimal,
    size_raw: UnscaledDecimal,
    size: UnscaledDecimal,
    /// The flip fields are absent from rows written before flip orders.
    flipped_id: Option<i64>,
    flipped_price_raw: Option<i64>,
    flipped_price: Option<UnscaledDecimal>,
}

#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrderCanceled {
    order_id: i64,
    owner: Hex,
    #[serde(deserialize_with = "archived_side")]
    side: Side,
    price_raw: i64,
    price: UnscaledDecimal,
    size_raw: UnscaledDecimal,
    size: UnscaledDecimal,
}

#[cfg_attr(test, derive(Debug, PartialEq))]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedTrade {
    order_id: i64,
    /// The taker's side.
    #[serde(deserialize_with = "archived_side")]
    side: Side,
    maker: Hex,
    taker: Hex,
    price_raw: UnscaledDecimal,
    price: UnscaledDecimal,
    filled_size_raw: UnscaledDecimal,
    filled_size: UnscaledDecimal,
    remaining_size_raw: UnscaledDecimal,
    remaining_size: UnscaledDecimal,
    notional: UnscaledDecimal,
}

fn incremental_action(
    source_event_type: Option<ArchivedSourceEventType>,
    payload: &ArchivedPayload,
) -> Result<KuruIncrementalAction> {
    Ok(match payload {
        ArchivedPayload::OrderCreated(order) => {
            KuruIncrementalAction::OrderCreated(KuruOrderCreatedAction {
                source_event_type: source_event_type
                    .map_or(KuruSourceEventType::OrderCreated, KuruSourceEventType::from),
                resting_order: KuruRestingOrder {
                    order_id: order.order_id,
                    side: order.side,
                    price: order.price.scaled(PRICE_SCALE)?,
                    size: order.size.scaled(PRICE_SCALE)?,
                },
                owner: order.owner.to_hex(),
                price_raw: order.price_raw,
                size_raw: order.size_raw.to_decimal_string(),
                flipped_id: order.flipped_id.unwrap_or(0),
                flipped_price_raw: order.flipped_price_raw.unwrap_or(0),
                flipped_price: order
                    .flipped_price
                    .as_ref()
                    .map(|price| price.scaled(PRICE_SCALE))
                    .transpose()?
                    .unwrap_or(0.0),
            })
        }
        ArchivedPayload::OrderCanceled(order) => {
            KuruIncrementalAction::OrderCanceled(KuruOrderCanceledAction {
                order_id: order.order_id,
                side: order.side,
                price: order.price.scaled(PRICE_SCALE)?,
                owner: order.owner.to_hex(),
                price_raw: order.price_raw,
                size_raw: order.size_raw.to_decimal_string(),
                size: order.size.scaled(PRICE_SCALE)?,
            })
        }
        ArchivedPayload::Trade(trade) => KuruIncrementalAction::Trade(KuruTradeAction {
            order_id: trade.order_id,
            taker_side: trade.side,
            price: trade.price.scaled(PRICE_SCALE)?,
            maker: trade.maker.to_hex(),
            taker: trade.taker.to_hex(),
            price_raw: trade.price_raw.to_decimal_string(),
            filled_size_raw: trade.filled_size_raw.to_decimal_string(),
            filled_size: trade.filled_size.scaled(PRICE_SCALE)?,
            remaining_size_raw: trade.remaining_size_raw.to_decimal_string(),
            remaining_size: trade.remaining_size.scaled(PRICE_SCALE)?,
            notional: trade.notional.scaled(PRICE_SCALE)?,
        }),
    })
}

fn market_data_partition_root(
    market_data_root: &Path,
    dataset: &str,
    market_address: &str,
) -> PathBuf {
    market_data_root
        .join("kuru")
        .join(dataset)
        .join(market_address)
}

fn normalize_address(value: &str) -> Result<String> {
    use monte_venues::evm::hex::{address_hex, parse_address};
    let address = parse_address(value).with_context(|| format!("invalid address {value}"))?;
    Ok(address_hex(&address))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_engine::{MarketDataUpdatePayload, TradeOrderUpdate};

    #[test]
    fn trade_preserves_active_order_side_when_event_side_is_taker_side() {
        let mut book = KuruBookState::default();
        book.insert_order(KuruRestingOrder {
            order_id: 61722943,
            side: Side::Sell,
            price: 0.021063,
            size: 24_976.270219,
        });

        let updates = book
            .apply_incremental_action(
                KuruIncrementalAction::Trade(KuruTradeAction {
                    order_id: 61722943,
                    taker_side: Side::Buy,
                    price: 0.021063,
                    maker: "0xd0f8a6422ccdd812f29d8fb75cf5fcd41483badc".to_string(),
                    taker: "0xdc5166f35250d36b2151036e9e7c6390e0eee552".to_string(),
                    price_raw: "21063000000000000".to_string(),
                    filled_size_raw: "57976810886179".to_string(),
                    filled_size: 5_797.6810886179,
                    remaining_size_raw: "191785891304365".to_string(),
                    remaining_size: 19_178.5891304365,
                    notional: 122.116557,
                }),
                1,
                None,
                InstrumentId::from("KURU1.MONUSDC"),
            )
            .unwrap();

        assert_eq!(updates.len(), 1);
        let book_update = updates[0].as_book_update().unwrap();
        assert_eq!(book_update.side, Side::Sell);
        assert_eq!(book_update.price, 0.021063);
        assert_eq!(book_update.qty_before, 24_976.270219);
        assert_eq!(book_update.qty_after, 19_178.5891304365);
        let order_book_update = updates[0].as_order_book_update().unwrap();
        assert_eq!(order_book_update.order_qty_after, 19_178.5891304365);

        let trade_update = updates[0].as_trade_update().unwrap();
        assert_eq!(trade_update.side, Side::Buy);

        let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Kuru(update)) =
            &updates[0].payload
        else {
            panic!("expected Kuru TradeOrderUpdate");
        };
        assert_eq!(update.maker_side, Side::Sell);
        assert_eq!(update.taker_side, Side::Buy);
    }
}
