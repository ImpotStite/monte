//! Recovering Aftermath Perpetuals books from archived order book snapshots.
//!
//! Both live restarts (when chain seeding is disabled or fails) and historical
//! replay seed each market from the newest `orderbook_snapshots` row at or
//! before the target timestamp.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::avro_decode::read_all;
use crate::onchain::files::newest_snapshot_at_or_before;
use crate::sui_onchain::{Seed, SeedBlock};

use super::DATA_DIR_NAME;
use super::book::PerpsBook;
use super::config::MarketConfig;
use super::venue::AftermathPerpsState;

pub(crate) fn market_data_partition_root(
    root: &Path,
    dataset: &str,
    clearing_house_id: &str,
) -> PathBuf {
    root.join(DATA_DIR_NAME)
        .join(dataset)
        .join(clearing_house_id)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedSnapshot {
    #[serde(alias = "timestampNs")]
    snapshot_timestamp_ns: i64,
    checkpoint: i64,
    #[serde(default)]
    received_timestamp_ns: Option<i64>,
    #[serde(default)]
    orders: Vec<ArchivedSnapshotOrder>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedSnapshotOrder {
    order_id: String,
    account_id: i64,
    size_raw: i64,
}

/// One recovered snapshot: the reconstructed book, the checkpoint sequence it
/// is valid as of, and the snapshot boundary timestamp.
pub(crate) struct RecoveredSnapshot {
    pub(crate) book: PerpsBook,
    pub(crate) checkpoint: u64,
    pub(crate) timestamp_ns: i64,
    /// When the recorder had received every checkpoint in it, if live.
    pub(crate) received_ns: Option<i64>,
}

impl ArchivedSnapshot {
    fn into_recovered(self) -> Result<RecoveredSnapshot> {
        let checkpoint = u64::try_from(self.checkpoint)
            .with_context(|| format!("negative snapshot checkpoint {}", self.checkpoint))?;
        let mut book = PerpsBook::new();
        for order in self.orders {
            let order_id: u128 = order
                .order_id
                .parse()
                .with_context(|| format!("invalid snapshot orderId {:?}", order.order_id))?;
            let account_id = u64::try_from(order.account_id)
                .with_context(|| format!("negative snapshot accountId {}", order.account_id))?;
            let size_raw = u64::try_from(order.size_raw)
                .with_context(|| format!("negative snapshot sizeRaw {}", order.size_raw))?;
            book.seed(order_id, account_id, size_raw);
        }
        Ok(RecoveredSnapshot {
            book,
            checkpoint,
            timestamp_ns: self.snapshot_timestamp_ns,
            received_ns: self.received_timestamp_ns,
        })
    }
}

/// The newest archived snapshot for `clearing_house_id` at or before
/// `target_ns`.
pub(crate) fn newest_snapshot(
    root: &Path,
    clearing_house_id: &str,
    target_ns: i64,
) -> Result<Option<RecoveredSnapshot>> {
    let partition = market_data_partition_root(root, "orderbook_snapshots", clearing_house_id);
    let found = newest_snapshot_at_or_before(
        &partition,
        target_ns,
        read_all::<ArchivedSnapshot>,
        |snapshot| snapshot.snapshot_timestamp_ns,
    )?;
    found.map(ArchivedSnapshot::into_recovered).transpose()
}

/// Rebuild every configured market's book from its newest archived snapshot
/// at or before `target_ns`. Returns `None` when nothing has been archived yet.
pub(crate) fn recover(
    root: &Path,
    configs: &[MarketConfig],
    target_ns: i64,
) -> Result<Option<Seed<AftermathPerpsState>>> {
    let mut books = Vec::with_capacity(configs.len());
    let mut checkpoints = Vec::with_capacity(configs.len());
    for config in configs {
        match newest_snapshot(root, &config.clearing_house_id, target_ns)? {
            Some(recovered) => {
                books.push(recovered.book);
                checkpoints.push(Some(SeedBlock::At(recovered.checkpoint)));
            }
            None => {
                books.push(PerpsBook::new());
                checkpoints.push(None);
            }
        }
    }
    Ok(Seed::per_market(
        AftermathPerpsState { books },
        &checkpoints,
    ))
}
