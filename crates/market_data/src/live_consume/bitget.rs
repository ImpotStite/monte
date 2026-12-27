//! Reconstruct exchange messages using the indices into the original updates
//! array. In particular a snapshot on books1 is not a whole-book replacement.
use super::{EnvelopeMeta, FlatLevel, FlatUpdate, WireUpdate};
use crate::bitget::book::{Book, Mode};
use crate::level_events::{Level, LevelChange};
use crate::replay::level_archive::{LevelEvent, LevelEventKind};
use anyhow::{Result, bail, ensure};
use monte_core::Timestamp;
use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct BookRow {
    pub book_mode: Option<Mode>,
    #[serde(default, deserialize_with = "crate::bitget::book::channel")]
    source_channel: Option<crate::bitget::book::BookChannel>,
    source_sequence: Option<i64>,
    previous_final_update_id: Option<i64>,
    event_ts_ns: Option<u64>,
    preceding_trade_ts_ns: Option<u64>,
    update_index: usize,
    update_count: usize,
}

#[derive(Default)]
pub(super) struct Stream {
    session: Option<String>,
    sequence: Option<u64>,
    book: Book,
}

impl Stream {
    // Match runtime gap tracking. A redelivery must neither rewind the
    // sequence watermark nor apply its book or trades a second time.
    pub fn already_seen(&self, meta: &EnvelopeMeta) -> bool {
        self.session == meta.publisher_session_id
            && self
                .sequence
                .zip(meta.publisher_sequence)
                .is_some_and(|(last, next)| next <= last)
    }

    pub fn apply(
        &mut self,
        meta: &mut EnvelopeMeta,
        timestamp: Timestamp,
        rows: Vec<BookRow>,
        updates: &mut Vec<WireUpdate>,
    ) -> Result<()> {
        let mut lost_depth = false;
        if self.session != meta.publisher_session_id
            || self
                .sequence
                .zip(meta.publisher_sequence)
                .is_some_and(|(last, next)| last.checked_add(1) != Some(next))
        {
            lost_depth = self.book.sequence().is_some();
            self.book = Book::default();
            self.session.clone_from(&meta.publisher_session_id);
        }
        self.sequence = meta.publisher_sequence;
        if !rows.is_empty() && rows.iter().all(|row| row.book_mode.is_none()) {
            self.book = Book::default();
            return Ok(()); // Older recorder already merged all depths.
        }
        // Downstream consumers still hold the old levels. Unseed them before
        // any trades, unless the envelope already opens with a reset or seed.
        // Keep the original indices intact while decoding the raw rows.
        let invalidate = lost_depth
            && !rows
                .first()
                .is_some_and(|row| row.update_index == 0 && row.book_mode.is_some_and(Mode::seeds));
        if rows.is_empty() && !invalidate {
            return Ok(());
        }
        let mut output = Vec::with_capacity(updates.len() + usize::from(invalidate));
        if invalidate {
            output.push(WireUpdate::Flat(FlatUpdate::BookSnapshot {
                bids: Vec::new(),
                asks: Vec::new(),
            }));
        }
        let mut last_event = None;
        let mut cursor = 0;
        let mut input = std::mem::take(updates).into_iter();
        for row in rows {
            if let Some(ts) = row.preceding_trade_ts_ns {
                last_event = Some((ts, None));
            }
            let Some(mode) = row.book_mode else {
                bail!("mixed raw and merged Bitget rows");
            };
            let skip = row
                .update_index
                .checked_sub(cursor)
                .ok_or_else(|| anyhow::anyhow!("overlapping Bitget book rows"))?;
            ensure!(
                skip <= input.len() && row.update_count <= input.len() - skip,
                "Bitget row outside envelope"
            );
            output.extend(input.by_ref().take(skip));
            cursor = row.update_index + row.update_count;
            let kind = decode(&input.as_slice()[..row.update_count])?;
            input.by_ref().take(row.update_count).for_each(drop);
            if let Some(kind) = self.book.apply(
                mode,
                row.source_channel,
                row.source_sequence,
                row.previous_final_update_id,
                kind,
            )? {
                if let Some(ts) = row.event_ts_ns {
                    // The last image row can be older than a shallower overlay.
                    let seq = match mode {
                        Mode::ImageOnly | Mode::ImageEnd => self.book.sequence(),
                        _ => row.source_sequence,
                    };
                    last_event = Some((ts, seq.and_then(|s| s.try_into().ok())));
                }
                let event = LevelEvent {
                    timestamp_ns: timestamp as i64,
                    venue_timestamp_ns: None,
                    source_sequence: None,
                    kind,
                };
                output.extend(
                    event
                        .into_updates(meta.instrument.clone())?
                        .into_iter()
                        .map(|u| WireUpdate::Update(Box::new(u))),
                );
            }
        }
        // An overlapping feed may finish the read without changing the book.
        // Preserve the time of the last effective row, as the merged stream did.
        if input.len() == 0
            && let Some((ts, sequence)) = last_event
        {
            meta.event_ts_ns = Some(ts);
            meta.normalized_ts_ns = Some(ts);
            meta.source_sequence = sequence;
        }
        output.extend(input);
        *updates = output;
        Ok(())
    }
}

fn levels(rows: &[FlatLevel]) -> Vec<Level> {
    rows.iter()
        .map(|l| Level {
            price: l.price,
            size: l.quantity,
        })
        .collect()
}

fn decode(rows: &[WireUpdate]) -> Result<LevelEventKind> {
    if let [WireUpdate::Flat(FlatUpdate::BookSnapshot { bids, asks })] = rows {
        return Ok(LevelEventKind::Snapshot {
            snapshot_kind: 0,
            bids: levels(bids),
            asks: levels(asks),
        });
    }
    let mut changes = Vec::with_capacity(rows.len());
    for row in rows {
        let WireUpdate::Flat(FlatUpdate::BookDelta {
            side,
            price,
            qty_after,
            ..
        }) = row
        else {
            bail!("expected Bitget level change");
        };
        changes.push(LevelChange {
            side: *side,
            price: *price,
            size: *qty_after,
        });
    }
    Ok(LevelEventKind::L2Update { changes })
}
