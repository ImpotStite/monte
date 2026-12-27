//! A single consumer's Bitget depth state for one instrument. Both replay
//! and live decoding call this before constructing an engine packet.
pub(crate) use super::config::BookChannel;
use crate::local_book::PrevSequenceCheck;
use crate::merged_book::{MergedBook, MergedUpdate};
use crate::replay::level_archive::LevelEventKind as Row;
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Mode {
    Start,
    Feed,
    Reset,
    ImageStart,
    ImagePart,
    ImageEnd,
    ImageOnly,
}

impl Mode {
    pub(crate) fn seeds(self) -> bool {
        matches!(
            self,
            Self::Start | Self::Reset | Self::ImageStart | Self::ImageOnly
        )
    }
}

// Other venues also use sourceChannel. Only Bitget rows carry a book mode.
pub(crate) fn channel<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<BookChannel>, D::Error> {
    Ok(Option::<String>::deserialize(d)?.and_then(|s| BookChannel::parse(&s).ok()))
}

#[derive(Default)]
pub(crate) struct Book {
    depths: Option<MergedBook>,
    building_image: bool,
}

impl Book {
    pub(crate) fn sequence(&self) -> Option<i64> {
        self.depths.as_ref().and_then(MergedBook::seq)
    }

    pub(crate) fn apply(
        &mut self,
        mode: Mode,
        channel: Option<BookChannel>,
        seq: Option<i64>,
        pseq: Option<i64>,
        row: Row,
    ) -> Result<Option<Row>> {
        if matches!(mode, Mode::Reset) {
            *self = Self::default();
            return Ok(Some(Row::Snapshot {
                snapshot_kind: 0,
                bids: vec![],
                asks: vec![],
            }));
        }
        let channel = channel.context("missing Bitget depth channel")?;
        let depth = channel.depth();
        let seq = seq.context("missing Bitget book sequence")?;
        match mode {
            Mode::Start | Mode::ImageStart | Mode::ImageOnly => {
                self.depths = None;
                self.building_image = matches!(mode, Mode::ImageStart);
            }
            Mode::ImagePart | Mode::ImageEnd => {
                ensure!(self.building_image, "incomplete Bitget image")
            }
            // A late join or lost NATS packet can leave deeper levels unknown.
            // Do not seed from a shallow snapshot alone until a complete image.
            Mode::Feed if self.depths.is_none() => return Ok(None),
            Mode::Feed => ensure!(!self.building_image, "interrupted Bitget image"),
            Mode::Reset => unreachable!(),
        }
        let book = self.depths.get_or_insert_with(|| {
            use BookChannel::*;
            MergedBook::new(&[Books1, Books5, Books50, Books].map(BookChannel::depth_spec))
        });
        let update = match row {
            Row::Snapshot { bids, asks, .. } => {
                if channel.is_incremental() {
                    book.apply_incremental_snapshot(depth, seq, &bids, &asks)?
                } else {
                    book.apply_fast_snapshot(depth, seq, &bids, &asks)?.update
                }
            }
            Row::L2Update { changes } => match book.check_prev_sequence(depth, pseq, seq) {
                None | Some(PrevSequenceCheck::Stale) => return Ok(None),
                Some(PrevSequenceCheck::Gap { .. }) => book.invalidate_depth(depth)?,
                Some(PrevSequenceCheck::Apply) => {
                    book.apply_incremental_delta(depth, seq, &changes)?
                }
            },
            Row::Trade { .. } => bail!("trade in Bitget book row"),
        };
        // All depths in a synthetic minute image form a single atomic seed.
        if matches!(mode, Mode::ImageEnd) {
            self.building_image = false;
            return Ok(book.image().map(|(bids, asks)| Row::Snapshot {
                snapshot_kind: 0,
                bids,
                asks,
            }));
        }
        if self.building_image {
            return Ok(None);
        }
        Ok(match update {
            MergedUpdate::Changes(changes) if changes.is_empty() => None,
            MergedUpdate::Changes(changes) => Some(Row::L2Update { changes }),
            MergedUpdate::Snapshot { bids, asks } => Some(Row::Snapshot {
                snapshot_kind: 0,
                bids,
                asks,
            }),
        })
    }
}
