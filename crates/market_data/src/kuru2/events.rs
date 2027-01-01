//! One chain log as the records the book applies, in record order.
use crate::evm_abi::parse_hex_bytes;
use crate::evm_rpc::{RpcLog, hex_seconds_to_ns, parse_hex_u64};
use anyhow::{Context, Result, anyhow};
use monte_venues::evm::hex::hex_data;
use monte_venues::kuru2::packed::{
    BOOK_UPDATES_PACKED_TOPIC0, BookRecord, PASSIVE_BAND_UPDATED_TOPIC0, PassiveBand,
    TRADES_PACKED_TOPIC0, TradeRecord, decode_book_updates, decode_passive_band, decode_trades,
};

/// Every topic0 a KURU2 market log is fetched for.
pub(crate) const MARKET_TOPIC0S: [&str; 3] = [
    BOOK_UPDATES_PACKED_TOPIC0,
    TRADES_PACKED_TOPIC0,
    PASSIVE_BAND_UPDATED_TOPIC0,
];

/// Where a record came from, shared by every record of one log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LogContext {
    pub timestamp_ns: i64,
    pub block_number: u64,
    pub transaction_index: u64,
    pub log_index: u64,
    pub transaction_hash: String,
    /// The account the action ran for; `None` for a passive band update.
    pub account_id: Option<u64>,
    /// The immediate caller; `None` for a passive band update.
    pub executor: Option<String>,
    /// Caller-chosen correlation id, hex; `None` for a passive band update.
    pub client_order_id: Option<String>,
}

/// The fee context a `TradesPacked` log applies to all of its matches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TradeFees {
    pub effective_taker_fee_pps: u32,
    pub builder: String,
    pub builder_fee_pps: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Kuru2Event {
    Book(BookRecord),
    Trade(TradeRecord, TradeFees),
    PassiveBand(PassiveBand),
}

/// One decoded record and its position in the chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DecodedRecord {
    pub ctx: LogContext,
    /// Index of the record within its log, for ordering and identity.
    pub record_index: u32,
    pub event: Kuru2Event,
}

fn topic_u64(log: &RpcLog, index: usize) -> Result<u64> {
    let topic = log
        .topics
        .get(index)
        .with_context(|| format!("KURU2 log is missing topic {index}"))?;
    let word: [u8; 32] = parse_hex_bytes(topic)?;
    anyhow::ensure!(
        word[..24].iter().all(|byte| *byte == 0),
        "KURU2 topic {index} exceeds u64"
    );
    Ok(u64::from_be_bytes(word[24..].try_into()?))
}

fn topic_address(log: &RpcLog, index: usize) -> Result<String> {
    let topic = log
        .topics
        .get(index)
        .with_context(|| format!("KURU2 log is missing topic {index}"))?;
    let word: [u8; 32] = parse_hex_bytes(topic)?;
    Ok(hex_data(&word[12..]))
}

/// Decode one market log into its records, stamped with the block's time
/// unless the log carries its own.
pub(crate) fn decode_log(log: &RpcLog, block_timestamp_ns: i64) -> Result<Vec<DecodedRecord>> {
    let topic0 = log
        .topics
        .first()
        .map(|topic| topic.to_ascii_lowercase())
        .ok_or_else(|| anyhow!("KURU2 log is missing topic0"))?;
    let data =
        monte_venues::evm::hex::decode_hex_data(&log.data).context("invalid KURU2 log data")?;
    let mut ctx = LogContext {
        timestamp_ns: match log.block_timestamp.as_deref() {
            Some(seconds) => hex_seconds_to_ns(seconds)?,
            None => block_timestamp_ns,
        },
        block_number: parse_hex_u64(&log.block_number)?,
        transaction_index: parse_hex_u64(&log.transaction_index)?,
        log_index: parse_hex_u64(&log.log_index)?,
        transaction_hash: log.transaction_hash.to_ascii_lowercase(),
        account_id: None,
        executor: None,
        client_order_id: None,
    };
    let events = if topic0 == BOOK_UPDATES_PACKED_TOPIC0 {
        let updates = decode_book_updates(&data).map_err(|error| anyhow!(error))?;
        ctx.account_id = Some(topic_u64(log, 1)?);
        ctx.executor = Some(topic_address(log, 2)?);
        ctx.client_order_id = Some(hex_data(updates.client_order_id));
        updates.records.into_iter().map(Kuru2Event::Book).collect()
    } else if topic0 == TRADES_PACKED_TOPIC0 {
        let trades = decode_trades(&data).map_err(|error| anyhow!(error))?;
        ctx.account_id = Some(topic_u64(log, 1)?);
        ctx.executor = Some(topic_address(log, 2)?);
        ctx.client_order_id = Some(hex_data(trades.client_order_id));
        let fees = TradeFees {
            effective_taker_fee_pps: trades.effective_taker_fee_pps,
            builder: hex_data(trades.builder),
            builder_fee_pps: trades.builder_fee_pps,
        };
        trades
            .records
            .into_iter()
            .map(|record| Kuru2Event::Trade(record, fees.clone()))
            .collect()
    } else if topic0 == PASSIVE_BAND_UPDATED_TOPIC0 {
        let low_price: [u8; 32] = parse_hex_bytes(
            log.topics
                .get(1)
                .context("PassiveBandUpdated is missing lowPrice")?,
        )?;
        vec![Kuru2Event::PassiveBand(
            decode_passive_band(&low_price, &data).map_err(|error| anyhow!(error))?,
        )]
    } else {
        anyhow::bail!("unsupported KURU2 topic0 {topic0}");
    };
    Ok(events
        .into_iter()
        .enumerate()
        .map(|(index, event)| DecodedRecord {
            ctx: ctx.clone(),
            record_index: index as u32,
            event,
        })
        .collect())
}
