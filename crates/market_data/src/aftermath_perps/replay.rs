//! Aftermath Perpetuals replay from the recorder's Avro archive.
//!
//! Seeds from the newest `orderbook_snapshots` row at or before the replay
//! start, then applies every `order_events` row from checkpoints strictly
//! after the snapshot's checkpoint through the same [`PerpsBook`] and
//! [`normalize`] pipeline used by the live recorder, guaranteeing bit-for-bit
//! parity with the live stream.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_venues::aftermath_perps::definition::MarketDefinition;
use serde::Deserialize;
use serde::de::{IgnoredAny, Visitor};

use crate::avro_decode::RawBytes;
use crate::replay::continuation::ReplayContinuation;
use crate::replay::onchain::{OnchainReplay, Seeded, load_packets as load_onchain_packets};
use crate::replay::recorded_markets::{RecordedMarket, recorded_market};
use crate::replay::segments::Segments;
#[cfg(feature = "profiling")]
use crate::replay::HistoricalReplayProfile;

use super::DATA_DIR_NAME;
use super::book::{EventContext, PerpsBook};
use super::config::MarketConfig;
use super::events::{CanceledOrder, FilledMakerOrder, IFixed, PostedOrder};
use super::normalize;
use super::recover::{RecoveredSnapshot, market_data_partition_root, newest_snapshot};

pub(crate) struct AftermathPerpsHistoricalSource;

struct AftermathPerpsReplay {
    config: MarketConfig,
}

struct AftermathPerpsReplayBook {
    book: PerpsBook,
    config: MarketConfig,
}

impl AftermathPerpsHistoricalSource {
    fn market(&self, market_data_root: &Path, instrument: &InstrumentId) -> Result<MarketConfig> {
        let stream = market_data_root.join(DATA_DIR_NAME).join("order_events");
        let (_, recorded) =
            recorded_market::<MarketDefinition, IgnoredAny>(&stream, instrument.as_str())?
                .ok_or_else(|| {
                    anyhow!(
                        "no AFPERPS market recorded under {} for instrument {instrument}",
                        stream.display()
                    )
                })?;
        match recorded {
            RecordedMarket::Definition(definition) => MarketConfig::from_definition(&definition),
            RecordedMarket::Legacy(_) => {
                anyhow::bail!("AFPERPS does not use legacy sidecars for {instrument}")
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let venue = AftermathPerpsReplay {
            config: self.market(market_data_root, instrument)?,
        };
        load_onchain_packets(
            &venue,
            market_data_root,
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

impl OnchainReplay for AftermathPerpsReplay {
    type Row = ArchivedOrderEvent;
    type Snapshot = RecoveredSnapshot;
    type Book = AftermathPerpsReplayBook;
    type Position = (i64, i64, i64);
    type Log = (i64, i64);

    const VENUE: &'static str = "AFPERPS";

    fn incremental_root(&self, root: &Path) -> PathBuf {
        market_data_partition_root(root, "order_events", &self.config.clearing_house_id)
    }

    fn read_rows<'s>(&self, segments: &'s mut Segments, path: &Path) -> Result<&'s [Self::Row]> {
        segments.rows(path)
    }

    fn newest_snapshot(&self, root: &Path, target_ns: i64) -> Result<Option<Self::Snapshot>> {
        newest_snapshot(root, &self.config.clearing_house_id, target_ns)
    }

    fn seed(&self, snapshot: Self::Snapshot) -> Result<Seeded<Self::Book, Self::Position>> {
        let snapshot_ts = u64::try_from(snapshot.timestamp_ns)
            .with_context(|| format!("negative snapshot timestamp {}", snapshot.timestamp_ns))?;
        let checkpoint = i64::try_from(snapshot.checkpoint)
            .with_context(|| format!("snapshot checkpoint exceeds i64: {}", snapshot.checkpoint))?;
        let update = normalize::order_book_snapshot(
            &self.config.instrument,
            snapshot_ts,
            &snapshot.book,
        );
        Ok(Seeded {
            book: AftermathPerpsReplayBook {
                book: snapshot.book,
                config: self.config.clone(),
            },
            snapshot: update,
            timestamp_ns: snapshot.timestamp_ns,
            received_ns: snapshot.received_ns,
            position: (checkpoint, i64::MAX, i64::MAX),
        })
    }

    fn empty_book(&self) -> Self::Book {
        AftermathPerpsReplayBook {
            book: PerpsBook::new(),
            config: self.config.clone(),
        }
    }

    fn row_timestamp_ns(row: &Self::Row) -> i64 {
        row.timestamp_ns
    }

    fn row_received_timestamp_ns(row: &Self::Row) -> Option<i64> {
        row.received_timestamp_ns
    }

    fn row_position(row: &Self::Row) -> Self::Position {
        (row.checkpoint, row.event_index, row.event_sub_index)
    }

    fn row_log(row: &Self::Row) -> Self::Log {
        (row.checkpoint, row.event_index)
    }

    fn apply(state: &mut Self::Book, row: Self::Row) -> Result<Vec<MarketDataUpdate>> {
        let event = to_replay_event(row, &state.config)?;
        apply_replay_event(&mut state.book, &state.config, event)
    }
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrderEvent {
    event_type: ArchivedEventType,
    transaction_digest: String,
    transaction_index: i64,
    timestamp_ns: i64,
    #[serde(deserialize_with = "deserialize_u128_str")]
    order_id: u128,
    account_id: i64,
    taker_account_id: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_opt_u64_str")]
    client_order_id: Option<u64>,
    size_raw: i64,
    remaining_size_raw: Option<i64>,
    canceled_size_raw: Option<i64>,
    maker_fees: Option<RawBytes>,
    pnl: Option<RawBytes>,
    mark_price: Option<RawBytes>,
    integrator_fee_paid_usd: Option<RawBytes>,
    cancelation_reason: Option<i32>,
    reduce_only: Option<bool>,
    expiration_timestamp_ms: Option<i64>,
    integrator_id: Option<i64>,
    integrator_fee_rate: Option<i64>,
    book_price_raw: Option<i64>,
    checkpoint: i64,
    event_index: i64,
    event_sub_index: i64,
    #[serde(default)]
    received_timestamp_ns: Option<i64>,
}

fn deserialize_u128_str<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<u128, D::Error> {
    struct U128StrVisitor;
    impl Visitor<'_> for U128StrVisitor {
        type Value = u128;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a decimal u128 string")
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
            v.parse::<u128>()
                .map_err(|_| E::custom(format!("invalid orderId {v:?}")))
        }
    }
    deserializer.deserialize_str(U128StrVisitor)
}

fn deserialize_opt_u64_str<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error> {
    struct OptU64StrVisitor;
    struct U64StrVisitor;

    impl Visitor<'_> for U64StrVisitor {
        type Value = u64;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a decimal u64 string")
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
            v.parse::<u64>()
                .map_err(|_| E::custom(format!("invalid clientOrderId {v:?}")))
        }
    }

    impl<'de> Visitor<'de> for OptU64StrVisitor {
        type Value = Option<u64>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("optional decimal u64 string")
        }
        fn visit_none<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_some<D2: serde::Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> std::result::Result<Self::Value, D2::Error> {
            deserializer.deserialize_str(U64StrVisitor).map(Some)
        }
    }

    deserializer.deserialize_option(OptU64StrVisitor)
}

#[derive(Clone, Copy, Deserialize)]
enum ArchivedEventType {
    #[serde(rename = "PostedOrder")]
    Posted,
    #[serde(rename = "CanceledOrder")]
    Canceled,
    #[serde(rename = "FilledMakerOrder")]
    FilledMaker,
}

struct ReplayEvent {
    ctx: EventContext,
    sub_index: u32,
    payload: ReplayPayload,
}

enum ReplayPayload {
    Posted(PostedOrder),
    Canceled(CanceledOrder),
    FilledMaker(FilledMakerOrder),
}

fn non_negative_u64(value: i64, field: &str) -> Result<u64> {
    u64::try_from(value).with_context(|| format!("negative {field} ({value})"))
}

fn decode_ifixed(bytes: Option<&RawBytes>, field: &str) -> Result<IFixed> {
    match bytes {
        Some(raw) => {
            let slice = raw.as_slice();
            ensure!(
                slice.len() == 32,
                "{field} expected 32 bytes, got {}",
                slice.len()
            );
            let mut arr = [0u8; 32];
            arr.copy_from_slice(slice);
            Ok(IFixed(arr))
        }
        None => Ok(IFixed([0u8; 32])),
    }
}

fn to_replay_event(row: ArchivedOrderEvent, config: &MarketConfig) -> Result<ReplayEvent> {
    let checkpoint = non_negative_u64(row.checkpoint, "checkpoint")?;
    let transaction_index = non_negative_u64(row.transaction_index, "transactionIndex")?;
    let event_index = non_negative_u64(row.event_index, "eventIndex")?;
    let sub_index = u32::try_from(row.event_sub_index)
        .with_context(|| format!("invalid eventSubIndex {}", row.event_sub_index))?;
    let timestamp_u64 = non_negative_u64(row.timestamp_ns, "timestampNs")?;
    let account_id = non_negative_u64(row.account_id, "accountId")?;
    let size_raw = non_negative_u64(row.size_raw, "sizeRaw")?;
    let book_price = row
        .book_price_raw
        .map(|v| non_negative_u64(v, "bookPriceRaw"))
        .transpose()?;
    let integrator_id = row
        .integrator_id
        .map(|v| u32::try_from(v).with_context(|| format!("invalid integratorId {v}")))
        .transpose()?;

    let payload = match row.event_type {
        ArchivedEventType::Posted => ReplayPayload::Posted(PostedOrder {
            market: config.market_id,
            account_id,
            order_id: row.order_id,
            client_order_id: row.client_order_id,
            order_size: size_raw,
            reduce_only: row.reduce_only.unwrap_or(false),
            expiration_timestamp_ms: row
                .expiration_timestamp_ms
                .map(|v| non_negative_u64(v, "expirationTimestampMs"))
                .transpose()?,
            integrator_id,
            integrator_fee_rate: row
                .integrator_fee_rate
                .map(|v| u32::try_from(v).with_context(|| format!("invalid integratorFeeRate {v}")))
                .transpose()?
                .unwrap_or(0),
            mark_price: decode_ifixed(row.mark_price.as_ref(), "markPrice")?,
            book_price,
        }),
        ArchivedEventType::Canceled => ReplayPayload::Canceled(CanceledOrder {
            market: config.market_id,
            account_id,
            size: size_raw,
            order_id: row.order_id,
            client_order_id: row.client_order_id,
            cancelation_reason: row
                .cancelation_reason
                .map(|v| u8::try_from(v).with_context(|| format!("invalid cancelationReason {v}")))
                .transpose()?
                .unwrap_or(0),
            book_price,
        }),
        ArchivedEventType::FilledMaker => {
            let taker_account_id = non_negative_u64(
                row.taker_account_id
                    .context("FilledMakerOrder row missing takerAccountId")?,
                "takerAccountId",
            )?;
            let remaining_size = non_negative_u64(
                row.remaining_size_raw
                    .context("FilledMakerOrder row missing remainingSizeRaw")?,
                "remainingSizeRaw",
            )?;
            let canceled_size = non_negative_u64(
                row.canceled_size_raw
                    .context("FilledMakerOrder row missing canceledSizeRaw")?,
                "canceledSizeRaw",
            )?;
            let cancelation_reason = row
                .cancelation_reason
                .map(|v| u8::try_from(v).with_context(|| format!("invalid cancelationReason {v}")))
                .transpose()?;
            ReplayPayload::FilledMaker(FilledMakerOrder {
                market: config.market_id,
                maker_account_id: account_id,
                taker_account_id,
                order_id: row.order_id,
                client_order_id: row.client_order_id,
                filled_size: size_raw,
                remaining_size,
                canceled_size,
                cancelation_reason,
                pnl: decode_ifixed(row.pnl.as_ref(), "pnl")?,
                maker_fees: decode_ifixed(row.maker_fees.as_ref(), "makerFees")?,
                mark_price: decode_ifixed(row.mark_price.as_ref(), "markPrice")?,
                integrator_id,
                integrator_fee_paid_usd: decode_ifixed(
                    row.integrator_fee_paid_usd.as_ref(),
                    "integratorFeePaidUsd",
                )?,
            })
        }
    };

    Ok(ReplayEvent {
        ctx: EventContext {
            timestamp_ns: timestamp_u64,
            checkpoint,
            transaction_index,
            event_index,
            transaction_digest: row.transaction_digest,
        },
        sub_index,
        payload,
    })
}

fn apply_replay_event(
    book: &mut PerpsBook,
    config: &MarketConfig,
    event: ReplayEvent,
) -> Result<Vec<MarketDataUpdate>> {
    let update = match event.payload {
        ReplayPayload::Posted(order) => {
            let applied = book.apply_posted(&order);
            normalize::posted_order(&config.instrument, &event.ctx, &applied)
        }
        ReplayPayload::Canceled(order) => {
            let applied = book.apply_canceled(&order);
            normalize::canceled_order(&config.instrument, &event.ctx, &applied)
        }
        ReplayPayload::FilledMaker(fill) => {
            let applied = book.apply_fill(&fill);
            normalize::maker_fill(&config.instrument, &event.ctx, event.sub_index, &applied)
        }
    };
    Ok(update.into_iter().collect())
}
