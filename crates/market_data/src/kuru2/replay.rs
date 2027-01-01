//! Order-by-order KURU2 replay, on the shared on-chain replay skeleton.
mod direct;
use super::book::Kuru2Book;
use super::events::{DecodedRecord, Kuru2Event, LogContext, TradeFees};
use super::store::ROOT_DIR;
use super::store::{
    StoredEventType, StoredSide, StoredSnapshot, incremental_partition_root,
    newest_snapshot_at_or_before,
};
use crate::replay::continuation::ReplayContinuation;
use crate::replay::onchain::{OnchainReplay, Seeded, load_packets};
use crate::replay::recorded_markets::{RecordedMarket, recorded_market};
use crate::replay::segments::Segments;
use anyhow::{Context, Result, bail};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_venues::kuru2::definition::MarketDefinition;
use monte_venues::kuru2::packed::{BookRecord, BookRecordKind, Outcome, PassiveBand, TradeRecord};
use serde::Deserialize;
use serde::de::{self, Deserializer, Visitor};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(feature = "profiling")]
use crate::replay::HistoricalReplayProfile;

fn deserialize_u64_from_str<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    struct U64StrVisitor;
    impl Visitor<'_> for U64StrVisitor {
        type Value = u64;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a decimal u64 string")
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<u64, E> {
            v.parse::<u64>()
                .map_err(|err| E::custom(format!("invalid decimal u64 {v:?}: {err}")))
        }
    }
    deserializer.deserialize_str(U64StrVisitor)
}

fn deserialize_u128_from_str<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u128, D::Error> {
    struct U128StrVisitor;
    impl Visitor<'_> for U128StrVisitor {
        type Value = u128;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a decimal u128 string")
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<u128, E> {
            v.parse::<u128>()
                .map_err(|err| E::custom(format!("invalid decimal u128 {v:?}: {err}")))
        }
    }
    deserializer.deserialize_str(U128StrVisitor)
}

fn deserialize_opt_u64_from_str<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    struct OptU64StrVisitor;
    impl<'de> Visitor<'de> for OptU64StrVisitor {
        type Value = Option<u64>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an optional decimal u64 string")
        }
        fn visit_none<E: de::Error>(self) -> Result<Option<u64>, E> {
            Ok(None)
        }
        fn visit_some<D2: Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> Result<Option<u64>, D2::Error> {
            deserialize_u64_from_str(deserializer).map(Some)
        }
    }
    deserializer.deserialize_option(OptU64StrVisitor)
}

fn deserialize_opt_u128_from_str<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u128>, D::Error> {
    struct OptU128StrVisitor;
    impl<'de> Visitor<'de> for OptU128StrVisitor {
        type Value = Option<u128>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an optional decimal u128 string")
        }
        fn visit_none<E: de::Error>(self) -> Result<Option<u128>, E> {
            Ok(None)
        }
        fn visit_some<D2: Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> Result<Option<u128>, D2::Error> {
            deserialize_u128_from_str(deserializer).map(Some)
        }
    }
    deserializer.deserialize_option(OptU128StrVisitor)
}

fn deserialize_arc_str<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Arc<str>, D::Error> {
    struct ArcStrVisitor;
    impl Visitor<'_> for ArcStrVisitor {
        type Value = Arc<str>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a string")
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<Arc<str>, E> {
            Ok(Arc::from(v))
        }
    }
    deserializer.deserialize_str(ArcStrVisitor)
}

/// Compact replay projection of `StoredEvent`: parses numeric string columns
/// inline without allocating `String`s, skips unused `executor`,
/// `clientOrderId`, and `builder` columns in place, and shares
/// `transactionHash` via `Arc<str>` across window slices.
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(Debug, PartialEq))]
pub(super) struct ReplayEvent {
    timestamp_ns: i64,
    block_number: i64,
    transaction_index: i64,
    log_index: i64,
    record_index: i32,
    #[serde(deserialize_with = "deserialize_arc_str")]
    transaction_hash: Arc<str>,
    event_type: StoredEventType,
    account_id: Option<i64>,
    user_id: i64,
    slot_idx: i32,
    side: Option<StoredSide>,
    price_raw: i64,
    #[serde(deserialize_with = "deserialize_u128_from_str")]
    size_raw: u128,
    #[serde(deserialize_with = "deserialize_u64_from_str")]
    order_id: u64,
    outcome: i32,
    operation_index: i32,
    min_size_after_block: i64,
    maker_fee_pps: i32,
    #[serde(default, deserialize_with = "deserialize_opt_u128_from_str")]
    remaining_size_raw: Option<u128>,
    #[serde(default, deserialize_with = "deserialize_opt_u64_from_str")]
    trade_id: Option<u64>,
    passive: bool,
    match_end: bool,
    replacement_slot: i32,
    effective_taker_fee_pps: Option<i32>,
    builder_fee_pps: Option<i32>,
    #[serde(default, deserialize_with = "deserialize_opt_u128_from_str")]
    quote_at_low: Option<u128>,
    #[serde(default, deserialize_with = "deserialize_opt_u128_from_str")]
    total_shares: Option<u128>,
    #[serde(default)]
    received_timestamp_ns: Option<i64>,
}

pub(super) fn from_replay_event(row: &ReplayEvent) -> Result<DecodedRecord> {
    let is_buy = || -> Result<bool> {
        match row.side {
            Some(StoredSide::Buy) => Ok(true),
            Some(StoredSide::Sell) => Ok(false),
            None => bail!("stored KURU2 record is missing its side"),
        }
    };
    let ctx = LogContext {
        timestamp_ns: row.timestamp_ns,
        block_number: u64::try_from(row.block_number)?,
        transaction_index: u64::try_from(row.transaction_index)?,
        log_index: u64::try_from(row.log_index)?,
        transaction_hash: row.transaction_hash.to_string(),
        account_id: row.account_id.map(u64::try_from).transpose()?,
        executor: None,
        client_order_id: None,
    };
    let event = match row.event_type {
        StoredEventType::BookLive
        | StoredEventType::BookDelete
        | StoredEventType::OperationSentinel => Kuru2Event::Book(BookRecord {
            user_id: u64::try_from(row.user_id)?,
            slot_idx: u8::try_from(row.slot_idx)?,
            is_buy: is_buy()?,
            kind: match row.event_type {
                StoredEventType::BookLive => BookRecordKind::Live,
                StoredEventType::BookDelete => BookRecordKind::Delete,
                _ => BookRecordKind::Sentinel,
            },
            outcome: Outcome::from_code(u8::try_from(row.outcome)?),
            price: u32::try_from(row.price_raw)?,
            size: row.size_raw,
            order_id: row.order_id,
            operation_index: u8::try_from(row.operation_index)?,
            min_size_after_block: u32::try_from(row.min_size_after_block)?,
            maker_fee_pps: u32::try_from(row.maker_fee_pps)?,
        }),
        StoredEventType::Trade => Kuru2Event::Trade(
            TradeRecord {
                user_id: u64::try_from(row.user_id)?,
                slot_idx: u8::try_from(row.slot_idx)?,
                maker_is_buy: is_buy()?,
                passive: row.passive,
                match_end: row.match_end,
                outcome: Outcome::from_code(u8::try_from(row.outcome)?),
                price: u32::try_from(row.price_raw)?,
                fill_size: row.size_raw,
                order_id: row.order_id,
                operation_index: u8::try_from(row.operation_index)?,
                updated_size: row
                    .remaining_size_raw
                    .context("stored KURU2 row is missing remainingSizeRaw")?,
                maker_fee_pps: u32::try_from(row.maker_fee_pps)?,
                replacement_slot: u8::try_from(row.replacement_slot)?,
                trade_id: row
                    .trade_id
                    .context("stored KURU2 row is missing tradeId")?,
            },
            TradeFees {
                effective_taker_fee_pps: u32::try_from(row.effective_taker_fee_pps.unwrap_or(0))?,
                builder: String::new(),
                builder_fee_pps: u32::try_from(row.builder_fee_pps.unwrap_or(0))?,
            },
        ),
        StoredEventType::PassiveBandUpdated => Kuru2Event::PassiveBand(PassiveBand {
            low_price: u32::try_from(row.price_raw)?,
            base_at_high: row.size_raw,
            quote_at_low: row
                .quote_at_low
                .context("stored KURU2 row is missing quoteAtLow")?,
            total_shares: row
                .total_shares
                .context("stored KURU2 row is missing totalShares")?,
        }),
    };
    Ok(DecodedRecord {
        ctx,
        record_index: u32::try_from(row.record_index)?,
        event,
    })
}

/// One configured market, ready to replay.
struct Kuru2Replay {
    market: super::Kuru2Market,
    address: String,
}

impl OnchainReplay for Kuru2Replay {
    type Row = ReplayEvent;
    type Snapshot = StoredSnapshot;
    type Book = Kuru2Book;
    /// Block, transaction, log, then the record's index within its log.
    type Position = (u64, u64, u64, u32);
    type Log = (i64, i64, i64);

    const VENUE: &'static str = "KURU2";

    fn incremental_root(&self, root: &Path) -> PathBuf {
        incremental_partition_root(root, &self.address)
    }

    fn read_rows<'s>(&self, segments: &'s mut Segments, path: &Path) -> Result<&'s [ReplayEvent]> {
        segments
            .rows_with(path, direct::compile, direct::decode)
            .context("invalid Kuru2MarketEvent")
    }

    fn newest_snapshot(&self, root: &Path, target_ns: i64) -> Result<Option<StoredSnapshot>> {
        newest_snapshot_at_or_before(root, &self.address, target_ns)
    }

    fn seed(&self, snapshot: StoredSnapshot) -> Result<Seeded<Kuru2Book, Self::Position>> {
        let book = Kuru2Book::from_snapshot(self.market.clone(), &snapshot)?;
        let update = MarketDataUpdate::kuru2_order_book_snapshot(
            book.book_snapshot(snapshot.snapshot_timestamp_ns as u64),
        );
        Ok(Seeded {
            book,
            snapshot: update,
            timestamp_ns: snapshot.snapshot_timestamp_ns,
            received_ns: snapshot.received_timestamp_ns,
            // The snapshot reflects every record through its block.
            position: (
                u64::try_from(snapshot.block_number)?,
                u64::MAX,
                u64::MAX,
                u32::MAX,
            ),
        })
    }

    fn empty_book(&self) -> Kuru2Book {
        Kuru2Book::new(self.market.clone())
    }

    fn row_timestamp_ns(row: &ReplayEvent) -> i64 {
        row.timestamp_ns
    }

    fn row_received_timestamp_ns(row: &ReplayEvent) -> Option<i64> {
        row.received_timestamp_ns
    }

    fn row_position(row: &ReplayEvent) -> Self::Position {
        (
            row.block_number as u64,
            row.transaction_index as u64,
            row.log_index as u64,
            row.record_index as u32,
        )
    }

    fn row_log(row: &ReplayEvent) -> Self::Log {
        (row.block_number, row.transaction_index, row.log_index)
    }

    fn apply(book: &mut Kuru2Book, row: ReplayEvent) -> Result<Vec<MarketDataUpdate>> {
        Ok(book.apply(&from_replay_event(&row)?))
    }
}

pub(crate) struct Kuru2HistoricalSource;

impl Kuru2HistoricalSource {
    /// The market `instrument` names, from its market directory's newest
    /// segment header or, for segments recorded before definitions were
    /// written, its sidecar, which holds the market's entry in the retired
    /// config.
    fn market(&self, root: &Path, instrument: &InstrumentId) -> Result<super::Kuru2Market> {
        let stream = root.join(ROOT_DIR).join("incremental");
        let (_, recorded) =
            recorded_market::<MarketDefinition, super::Kuru2Market>(&stream, instrument.as_str())?
                .with_context(|| {
                    format!(
                        "no KURU2 market recorded under {} for instrument {instrument}",
                        stream.display()
                    )
                })?;
        match recorded {
            RecordedMarket::Definition(definition) => {
                super::Kuru2Market::from_definition(&definition)
            }
            RecordedMarket::Legacy(legacy) => {
                legacy.market.validate()?;
                Ok(legacy.market)
            }
        }
    }

    pub(crate) fn load_packets(
        &self,
        root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let market = self.market(root, instrument)?;
        let venue = Kuru2Replay {
            address: market.address.to_ascii_lowercase(),
            market,
        };
        load_packets(
            &venue,
            root,
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }
}
