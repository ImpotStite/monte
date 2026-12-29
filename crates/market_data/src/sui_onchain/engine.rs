//! The shared recording loop.
//!
//! Checkpoints are applied one at a time, in sequence, each one whole. Every
//! `SNAPSHOT_SECONDS` boundary (one minute) each market's book is snapshotted
//! as it stood after the last checkpoint before the boundary. Every
//! `SEGMENT_SECONDS` boundary (15 minutes) the window's incremental rows and
//! snapshots are published as one immutable file per market and dataset,
//! named `{window_start}_{window_end}` so consecutive files leave no gap.
//!
//! Nothing of the open window is on disk, so a restart has nothing to
//! finalize: it recovers each book from its newest archived snapshot and
//! re-reads the checkpoints after it, which re-records the open window into
//! its single segment. A window already on disk is replayed to rebuild the
//! book but never written again, so no row is written twice or lost. All of a
//! checkpoint's rows share its timestamp and so its window: a restart never
//! resumes partway through a checkpoint, or through an event that unpacked
//! into several rows.
use super::source::CheckpointSource;
use super::windows::Windows;
use super::{
    CHECKPOINT_FIELD, CheckpointRef, EVENT_INDEX_FIELD, EVENT_SUB_INDEX_FIELD, EventFilter,
    HeldMarkets, RECEIVED_TIMESTAMP_FIELD, RowKey, Seed, SeedBlock, SuiVenue,
};
use crate::onchain::engine::{
    ALLOW_EMPTY_BOOK_START, EngineSettings, empty_book_start_allowed, set_received_timestamp,
};
use crate::onchain::live::LiveSink;
use anyhow::{Result, bail, ensure};
use apache_avro::types::Value as AvroValue;
use monte_venues::sui::chain::{ChainEvent, CheckpointEvents};
use std::collections::BTreeMap;

pub(crate) struct Engine<V: SuiVenue> {
    venue: V,
    filter: EventFilter,
    state: V::State,
    next_sequence: u64,
    /// Last checkpoint applied to `state`.
    last: CheckpointRef,
    windows: Windows,
    /// Whether a window is open: from the first checkpoint applied.
    started: bool,
    next_boundary_ns: i64,
    /// Markets recovered as of a later checkpoint than the one recording
    /// resumed after, by market dir, with that checkpoint: their events are
    /// held back through it (see [`Seed::ahead`]). Emptied as recording
    /// passes each one.
    ahead: Vec<(String, u64)>,
    live: bool,
    /// The last receive time stamped, so the next is later. See
    /// [`Self::receive_now`].
    last_received_ns: i64,
}

impl<V: SuiVenue> Engine<V> {
    /// Recover the book and resume after the checkpoint it is valid as of.
    ///
    /// In follow mode that is as late as the venue's archive reaches, so a
    /// restart continues where recording stopped. A bounded backfill recovers
    /// as of the checkpoint before `start`. With nothing to recover,
    /// recording begins at `start` from an empty book.
    pub(crate) async fn open(
        venue: V,
        source: &impl CheckpointSource,
        settings: &EngineSettings<'_>,
        start: u64,
    ) -> Result<Self> {
        ensure!(start > 0, "START_CHECKPOINT must be positive");
        let exchange = venue.exchange();
        let windows = Windows::open(
            exchange,
            venue.datasets(),
            venue.extra_datasets(),
            venue.markets(),
            settings,
        )?;
        let before = checkpoint_ref(source, start - 1).await?;
        let target = match settings.follow {
            // Live recording resumes as late as the archive allows.
            true => None,
            false => Some(&before),
        };
        let recovered = venue.seed(settings.root, target).await?;
        let (state, last, ahead) = match recovered {
            // Resume where the book is actually valid, even when that is
            // behind `start`: replaying from there re-derives what lies
            // between, and the windows already on disk are not written twice.
            Some(Seed {
                at: SeedBlock::At(at),
                state,
                ahead,
            }) => {
                if at + 1 < start {
                    eprintln!(
                        "{exchange}: archive is valid as of checkpoint {at}, behind \
                         START_CHECKPOINT {start}; replaying {}..{start} to carry the book \
                         forward",
                        at + 1
                    );
                }
                let ahead = ahead_markets(&venue, source, settings, &windows, ahead).await?;
                (state, checkpoint_ref(source, at).await?, ahead)
            }
            // The snapshot cannot say which checkpoint it is valid as of, so
            // there is no point to replay from.
            Some(Seed {
                at: SeedBlock::Unknown,
                ..
            }) => {
                ensure!(
                    empty_book_start_allowed(),
                    "{exchange}: refusing to start from an empty book: the newest snapshot \
                     does not say which checkpoint it is valid as of. An empty book silently \
                     reports orders that rest on chain as absent. Regenerate the {exchange} \
                     archive, or set {ALLOW_EMPTY_BOOK_START}=true to start empty on purpose."
                );
                eprintln!(
                    "{exchange}: starting from an empty book on request; the newest \
                     snapshot does not say which checkpoint it is valid as of"
                );
                (venue.empty_state(), before, Vec::new())
            }
            None => {
                eprintln!("{exchange}: nothing to recover; starting from an empty book");
                (venue.empty_state(), before, Vec::new())
            }
        };
        Ok(Self {
            filter: venue.event_filter(),
            venue,
            state,
            next_sequence: last.sequence + 1,
            last,
            windows,
            started: false,
            next_boundary_ns: 0,
            ahead,
            live: false,
            last_received_ns: 0,
        })
    }

    /// The sequence number of the next checkpoint to apply.
    pub(crate) fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    /// The last checkpoint applied to the book.
    pub(crate) fn last(&self) -> &CheckpointRef {
        &self.last
    }

    /// The book as of [`Self::last`].
    #[allow(dead_code)]
    pub(crate) fn state(&self) -> &V::State {
        &self.state
    }

    /// Wait until every closed window is on disk and announced to the spool.
    /// This is all a recorder finalizes when it stops: the open window is in
    /// memory only, and the next run records it whole.
    pub(crate) fn wait_for_writes(&mut self) -> Result<()> {
        self.windows.wait()
    }

    /// Whether the engine publishes to the live stream: from
    /// [`Self::start_live`] on.
    pub(crate) fn is_live(&self) -> bool {
        self.live
    }

    /// Start publishing to the live stream, beginning with a snapshot of every
    /// market. Called once follow mode has caught up, so a restart's re-read
    /// of the open window is never republished.
    pub(crate) fn start_live(&mut self, sink: &mut impl LiveSink) {
        self.live = true;
        // The books so far are caught up on, not received checkpoint by
        // checkpoint, so they count as received now.
        self.receive_now();
        let at = self.last.timestamp_ns;
        self.publish_live_snapshots(sink, at);
    }

    /// Record through checkpoint `end` (inclusive), read from `source` a
    /// batch at a time.
    pub(crate) async fn record_to(
        &mut self,
        source: &impl CheckpointSource,
        settings: &EngineSettings<'_>,
        sink: &mut impl LiveSink,
        end: u64,
    ) -> Result<()> {
        while self.next_sequence <= end {
            let to = end.min(self.next_sequence + settings.batch - 1);
            for checkpoint in source.checkpoints(self.next_sequence, to).await? {
                self.ingest(settings, sink, checkpoint).await?;
            }
        }
        Ok(())
    }

    /// Apply the next checkpoint: close every snapshot and window boundary
    /// its timestamp has reached, then apply its events.
    pub(crate) async fn ingest(
        &mut self,
        settings: &EngineSettings<'_>,
        sink: &mut impl LiveSink,
        checkpoint: CheckpointEvents,
    ) -> Result<()> {
        // A window the background writer failed to write stops recording
        // here, as a failed inline write would have.
        self.windows.check()?;
        ensure!(
            checkpoint.sequence == self.next_sequence,
            "{}: expected checkpoint {}, got {}",
            self.venue.exchange(),
            self.next_sequence,
            checkpoint.sequence
        );
        let at = CheckpointRef::of(&checkpoint)?;
        // The chain never does this. Applying such a checkpoint would put its
        // rows in a window that claims a later time.
        ensure!(
            at.timestamp_ns >= self.last.timestamp_ns,
            "{}: checkpoint {} is stamped {}, before checkpoint {} at {}",
            self.venue.exchange(),
            at.sequence,
            at.timestamp_ns,
            self.last.sequence,
            self.last.timestamp_ns
        );
        if !self.started {
            self.begin(settings, at.timestamp_ns)?;
        }
        self.cross_boundaries(settings, sink, at.timestamp_ns)
            .await?;
        self.apply(sink, at, checkpoint.events)
    }

    /// Close every snapshot and window boundary at or before `until_ns`, in
    /// order, with the book as of the last applied checkpoint: what time
    /// passing does, whether or not any checkpoint came in the meantime.
    async fn cross_boundaries(
        &mut self,
        settings: &EngineSettings<'_>,
        sink: &mut impl LiveSink,
        until_ns: i64,
    ) -> Result<()> {
        while self.next_boundary_ns <= until_ns {
            let boundary_ns = self.next_boundary_ns;
            if boundary_ns == self.windows.start_ns() + settings.segment_ns {
                // Verify before publishing: the window's rows are already
                // buffered, so a repair cannot change them, but it must reach
                // what `publish_window` persists. A held market's book is
                // ahead of this checkpoint, so no check is meaningful until
                // every market has caught up.
                let applied = self.last.sequence;
                self.ahead.retain(|(_, through)| *through > applied);
                if self.ahead.is_empty() {
                    self.venue.verify(&mut self.state, &self.last).await?;
                }
                self.publish_window(settings, boundary_ns)?;
                self.windows
                    .begin(self.venue.markets(), boundary_ns, boundary_ns);
            }
            self.boundary(settings, boundary_ns)?;
            if self.live {
                self.publish_live_snapshots(sink, boundary_ns);
            }
        }
        Ok(())
    }

    /// End a bounded run: close every boundary the chain has passed by the
    /// checkpoint after the last one applied, exactly as ingesting that
    /// checkpoint would, so a bounded run writes the same files as a follow
    /// run. That publishes the open window if the run reached its last
    /// checkpoint, and every window after it the chain left empty. The window
    /// that next checkpoint falls in, or the open one if the node does not
    /// have it yet, is left unwritten. Writing it would end its file
    /// mid-window, and the next run, live or bounded, would then skip the
    /// whole window as already published and lose the rest of it. Left alone,
    /// the next run re-records it whole from the snapshot before it.
    pub(crate) async fn finish(
        &mut self,
        source: &impl CheckpointSource,
        settings: &EngineSettings<'_>,
    ) -> Result<()> {
        if !self.started {
            return Ok(());
        }
        if let Ok(next) = checkpoint_ref(source, self.last.sequence + 1).await {
            self.cross_boundaries(settings, &mut NoLive, next.timestamp_ns)
                .await?;
        }
        if self.windows.has_unwritten() {
            eprintln!(
                "{}: the run ends after checkpoint {}, before the window {}..{} closes; \
                 leaving it unwritten for the next run to record whole",
                self.venue.exchange(),
                self.last.sequence,
                self.windows.start_ns(),
                self.windows.start_ns() + settings.segment_ns
            );
        }
        self.wait_for_writes()
    }

    /// Publish the open window as it stands, its files ending at the last
    /// applied checkpoint. Only for tests that pin a venue's archive over a
    /// recorded chain too short to close a window; recording never writes a
    /// partial last window (see `finish`).
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn publish_open_window(&mut self, settings: &EngineSettings<'_>) -> Result<()> {
        let end_ns = self.last.timestamp_ns;
        self.publish_window(settings, end_ns)
    }

    /// Open the window holding the first checkpoint, stamped `first_ns`.
    ///
    /// The book is valid as of `last`. When that is before this window, the
    /// window is recorded from its start, so its files are named from it;
    /// otherwise recording begins partway through, and they are named from
    /// the first checkpoint.
    fn begin(&mut self, settings: &EngineSettings<'_>, first_ns: i64) -> Result<()> {
        let window_start = floor(first_ns, settings.segment_ns);
        let file_start = match self.last.timestamp_ns < window_start {
            true => window_start,
            false => first_ns,
        };
        self.windows
            .begin(self.venue.markets(), window_start, file_start);
        self.started = true;
        self.boundary(settings, file_start)
    }

    /// Snapshot every market at `timestamp_ns` into the open window and
    /// schedule the next snapshot.
    fn boundary(&mut self, settings: &EngineSettings<'_>, timestamp_ns: i64) -> Result<()> {
        // When a live consumer had everything in these books: replay must not
        // show one sooner. Not before the minute itself, for a quiet chain.
        let received_ns = self.live.then(|| self.last_received_ns.max(timestamp_ns));
        for (index, key) in self.venue.markets().iter().enumerate() {
            let row = self
                .venue
                .snapshot(&self.state, index, &self.last, timestamp_ns)?;
            if let Some(mut row) = row {
                set_received_timestamp(&mut row, received_ns)?;
                self.windows.push_snapshot(key, timestamp_ns, row);
            }
        }
        self.next_boundary_ns = floor(timestamp_ns, settings.snapshot_ns) + settings.snapshot_ns;
        Ok(())
    }

    fn publish_live_snapshots(&mut self, sink: &mut impl LiveSink, at: i64) {
        for index in 0..self.venue.markets().len() {
            if let Some(update) = self.venue.live_snapshot(&self.state, index, at) {
                let received_ns = self.receive_now();
                sink.publish(
                    self.venue.exchange(),
                    self.venue.market_type(),
                    &self.venue.markets()[index],
                    at,
                    received_ns,
                    vec![update],
                );
            }
        }
    }

    /// The time a checkpoint, or snapshot, is received: now, as the engine
    /// applies it straight after reading it, but always later than the last,
    /// so every checkpoint a run receives replays as its own packet and a
    /// feed never steps back, even if the wall clock does.
    fn receive_now(&mut self) -> i64 {
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
        self.last_received_ns = now.max(self.last_received_ns + 1);
        self.last_received_ns
    }

    /// The markets whose events checkpoint `sequence` must not change: those
    /// recovered as of it or later. Forgets each market once recording is
    /// past it.
    fn held_at(&mut self, sequence: u64) -> HeldMarkets {
        self.ahead.retain(|(_, through)| *through >= sequence);
        if self.ahead.is_empty() {
            return HeldMarkets::default();
        }
        HeldMarkets::new(
            self.venue
                .markets()
                .iter()
                .map(|key| self.ahead.iter().any(|(dir, _)| *dir == key.dir))
                .collect(),
        )
    }

    fn apply(
        &mut self,
        sink: &mut impl LiveSink,
        at: CheckpointRef,
        mut events: Vec<ChainEvent>,
    ) -> Result<()> {
        self.filter.retain(&mut events);
        let held = self.held_at(at.sequence);
        let output = self
            .venue
            .apply_checkpoint(&mut self.state, &at, &events, &held)?;
        output.check_order(at.sequence)?;
        // Only a checkpoint that goes out live is received: a catch-up or a
        // window re-read after a restart keeps its rows' null.
        let received_ns = self.live.then(|| self.receive_now());
        // Publish before buffering the checkpoint's rows: stamping and
        // buffering every row is archive work the live stream should not wait
        // on. One envelope per market holds everything the checkpoint did
        // there, as replay builds one packet from the rows of one receive
        // time.
        if let Some(received_ns) = received_ns
            && !output.live.is_empty()
        {
            let mut by_market: BTreeMap<usize, Vec<_>> = BTreeMap::new();
            for (index, update) in output.live {
                by_market.entry(index).or_default().push(update);
            }
            for (index, updates) in by_market {
                sink.publish_block(
                    at.sequence,
                    self.venue.exchange(),
                    self.venue.market_type(),
                    &self.venue.markets()[index],
                    at.timestamp_ns,
                    received_ns,
                    updates,
                );
            }
        }
        for mut row in output.rows {
            let key = RowKey {
                checkpoint: at.sequence,
                event_index: row.event_index,
                sub_index: row.sub_index,
            };
            stamp(&mut row.row, key, received_ns)?;
            self.windows
                .push_row(&self.venue.markets()[row.market], at.timestamp_ns, row.row);
        }
        for (market, dataset, row) in output.extra_rows {
            self.windows.push_extra(
                &self.venue.markets()[market],
                dataset,
                at.timestamp_ns,
                row,
            );
        }
        self.next_sequence = at.sequence + 1;
        self.last = at;
        Ok(())
    }

    /// Publish the open window's files, then what the venue persists for it.
    /// Each file's header names the last checkpoint applied before the
    /// window's end, by sequence number and digest.
    fn publish_window(&mut self, settings: &EngineSettings<'_>, end_ns: i64) -> Result<()> {
        let header = [
            ("last_checkpoint", self.last.sequence.to_string()),
            ("last_checkpoint_digest", self.last.digest.clone()),
        ];
        self.windows.publish(settings, end_ns, &header)
    }
}

/// A live feed that drops everything: what a bounded run publishes to.
pub(crate) struct NoLive;

impl LiveSink for NoLive {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &super::MarketKey,
        _: i64,
        _: i64,
        _: Vec<monte_engine::MarketDataUpdate>,
    ) {
    }
}

async fn checkpoint_ref(source: &impl CheckpointSource, sequence: u64) -> Result<CheckpointRef> {
    CheckpointRef::of(&source.checkpoint(sequence).await?)
}

/// Name the markets a seed recovered ahead of where recording resumes, and
/// check each can be held back safely. Holding a market leaves its rows for
/// the held checkpoints unbuilt, which is right only because they are already
/// on disk: every held checkpoint must lie in a window the market has
/// published in both datasets. Its snapshot there was written after its
/// incremental file, so this holds for an archive the engine wrote; one
/// edited by hand may not, and is refused rather than given an incomplete
/// window.
async fn ahead_markets<V: SuiVenue>(
    venue: &V,
    source: &impl CheckpointSource,
    settings: &EngineSettings<'_>,
    windows: &Windows,
    ahead: Vec<(usize, u64)>,
) -> Result<Vec<(String, u64)>> {
    let datasets = venue.datasets();
    let mut named = Vec::with_capacity(ahead.len());
    for (index, through) in ahead {
        let market = &venue.markets()[index];
        let checkpoint = checkpoint_ref(source, through).await?;
        let window_end = floor(checkpoint.timestamp_ns, settings.segment_ns) + settings.segment_ns;
        for dataset in [datasets.incremental, datasets.snapshot] {
            let end = windows.published_through(dataset.name, &market.dir);
            ensure!(
                end.is_some_and(|end| end >= window_end),
                "{}: market {} was recovered as of checkpoint {through}, but its {} files end \
                 at {}, before that checkpoint's window ends at {window_end}. Its rows for the \
                 checkpoints up to {through} would never be written. Remove its files from \
                 that window on and restart.",
                venue.exchange(),
                market.dir,
                dataset.name,
                end.map_or("nothing".to_owned(), |end| end.to_string()),
            );
        }
        eprintln!(
            "{}: market {} is recovered as of checkpoint {through}; holding its events until \
             then",
            venue.exchange(),
            market.dir
        );
        named.push((market.dir.clone(), through));
    }
    Ok(named)
}

/// Write an incremental row's key, and when its checkpoint was received, or
/// null when it was not received live, whatever its venue wrote.
fn stamp(row: &mut AvroValue, key: RowKey, received_ns: Option<i64>) -> Result<()> {
    let AvroValue::Record(fields) = row else {
        bail!("an incremental row must be an Avro record");
    };
    let long = |value: u64| -> Result<AvroValue> { Ok(AvroValue::Long(i64::try_from(value)?)) };
    let received = match received_ns {
        Some(received_ns) => AvroValue::Union(1, Box::new(AvroValue::Long(received_ns))),
        None => AvroValue::Union(0, Box::new(AvroValue::Null)),
    };
    for (name, value) in [
        (CHECKPOINT_FIELD, long(key.checkpoint)?),
        (EVENT_INDEX_FIELD, long(key.event_index)?),
        (
            EVENT_SUB_INDEX_FIELD,
            AvroValue::Long(i64::from(key.sub_index)),
        ),
        (RECEIVED_TIMESTAMP_FIELD, received),
    ] {
        match fields.iter_mut().rfind(|(field, _)| field == name) {
            Some((_, field)) => *field = value,
            None => fields.push((name.to_owned(), value)),
        }
    }
    Ok(())
}

fn floor(timestamp_ns: i64, interval_ns: i64) -> i64 {
    timestamp_ns.div_euclid(interval_ns) * interval_ns
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;
