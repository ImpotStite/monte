//! Opt-in NATS delivery-backlog recovery for `--live-sim`.
//!
//! When incoming envelopes lag past the configured `max_feed_age_seconds`,
//! open simulated orders are canceled, every feed is marked gapped, untrusted
//! backlog messages are drained for one full quiet window, and each feed stays
//! gapped until cancels drain and (for snapshot-backed venues) a fresh full
//! book snapshot replaces its book—preserving simulated positions and PnL
//! across the gap.

use super::*;

#[derive(Default)]
pub(in crate::bot) struct BacklogRecovery {
    /// All feeds marked gapped by the current backlog episode.
    gapped: BTreeSet<InstrumentId>,
    /// Subset of `gapped` feeds whose exchange requires a fresh full
    /// `BookSnapshot` before resuming (`feed_waits_for_a_snapshot() == true`).
    waiting: BTreeSet<InstrumentId>,
    draining: bool,
    cancels_drained: bool,
    discarded: u64,
    episodes: u64,
    last_stale_ns: u64,
}

impl BacklogRecovery {
    fn is_active(&self) -> bool {
        self.draining || !self.gapped.is_empty()
    }
}

#[cfg(test)]
impl BacklogRecovery {
    pub(in crate::bot) fn waiting_count(&self) -> usize {
        self.waiting.len()
    }

    pub(in crate::bot) fn gapped_count(&self) -> usize {
        self.gapped.len()
    }

    pub(in crate::bot) fn discarded(&self) -> u64 {
        self.discarded
    }

    pub(in crate::bot) fn episodes(&self) -> u64 {
        self.episodes
    }

    pub(in crate::bot) fn is_draining(&self) -> bool {
        self.draining
    }
}

fn delivery_is_stale(published_ns: u64, received_ns: u64, max_age_seconds: f64) -> bool {
    published_ns == 0
        || received_ns.saturating_sub(published_ns) as f64 > max_age_seconds * 1_000_000_000.0
}

impl<V: LiveVenue> LiveRuntime<V> {
    /// Gate an incoming envelope when backlog recovery is enabled for the venue.
    ///
    /// Returns `Ok(Some(cycles))` when the envelope was discarded (carrying any
    /// cancel cycles triggered on entering recovery), or `Ok(None)` when the
    /// envelope should proceed normally into [`Self::on_envelope`].
    pub(in crate::bot) fn backlog_delivery_gate(
        &mut self,
        envelope: &ParsedEnvelope,
        received_ns: u64,
    ) -> Result<Option<Vec<StrategyEngineCycle>>, CliError> {
        let Some(max_age) = self.runner.venue.backlog_max_feed_age_seconds() else {
            return Ok(None);
        };
        let now = self.runner.engine.market_data.set_live_now_ns(received_ns);
        // Only classify delivery as stale when `published_ts_ns` is present;
        // envelopes without a publisher timestamp degrade gracefully.
        let stale = envelope
            .meta
            .published_ts_ns
            .is_some_and(|published_ns| delivery_is_stale(published_ns, now, max_age));
        if !stale && !self.backlog_recovery.is_active() {
            return Ok(None);
        }

        let quiet_ns = (max_age * 1_000_000_000.0) as u64;
        let mut cycles = Vec::new();
        if stale {
            if !self.backlog_recovery.is_active()
                || now.saturating_sub(self.backlog_recovery.last_stale_ns) >= quiet_ns
            {
                self.backlog_recovery.episodes += 1;
                self.backlog_recovery.draining = true;
                self.backlog_recovery.cancels_drained = false;
                self.backlog_recovery.gapped = self
                    .runner
                    .engine
                    .market_data
                    .feeds
                    .keys()
                    .cloned()
                    .collect();
                self.backlog_recovery.waiting = self
                    .backlog_recovery
                    .gapped
                    .iter()
                    .filter(|instrument| {
                        self.runner
                            .engine
                            .market_data
                            .feed_waits_for_snapshot(instrument)
                    })
                    .cloned()
                    .collect();
                for instrument in &self.backlog_recovery.gapped {
                    self.runner
                        .engine
                        .market_data
                        .set_feed_gapped(instrument, true);
                    self.feed_sequences.clear_hold(instrument);
                }
                let message = format!(
                    "live-sim delivery backlog exceeds {max_age}s; source={} sequence={:?} \
                     session={:?}; canceling orders, discarding untrusted data and gating {} \
                     feeds ({} awaiting fresh full snapshots)",
                    envelope.meta.instrument,
                    envelope.meta.publisher_sequence,
                    envelope.meta.publisher_session_id,
                    self.backlog_recovery.gapped.len(),
                    self.backlog_recovery.waiting.len(),
                );
                market_data_lost(None, DataLostReason::Backlog, &message);
                self.strategy_log.warn(now, message);
                cycles.push(
                    self.runner
                        .cancel_all_for_invalid_feed_with_trigger(
                            now,
                            ActionTriggerType::FeedGap,
                            || Some(envelope.meta.market_data_trigger()),
                        )
                        .map_err(|error| CliError::Live(format!("{error:?}")))?,
                );
                self.record_market_cycles(&cycles);
                self.status_dirty = true;
            }
            self.backlog_recovery.last_stale_ns = now;
            self.backlog_recovery.draining = true;
            self.backlog_recovery.discarded += 1;
            return Ok(Some(cycles));
        }

        // Old and fresh publishers can interleave during a queued burst. Wait
        // for one complete freshness window before reseeding any feed. Record
        // non-stale discarded envelopes in `FeedSilence` so off-chain feeds
        // waiting for a snapshot do not trip the 30s silence timer; admitted
        // envelopes (`Ok(None)`) are recorded once in `on_envelope`.
        if now.saturating_sub(self.backlog_recovery.last_stale_ns) < quiet_ns {
            self.feed_silence
                .heard_envelope(&self.runner.engine.market_data, envelope, now);
            self.backlog_recovery.discarded += 1;
            return Ok(Some(cycles));
        }

        self.backlog_recovery.draining = false;
        if !self.backlog_recovery.cancels_drained && self.open_order_count() == 0 {
            self.backlog_recovery.cancels_drained = true;
        }
        if !self.backlog_recovery.cancels_drained {
            self.feed_silence
                .heard_envelope(&self.runner.engine.market_data, envelope, now);
            self.backlog_recovery.discarded += 1;
            return Ok(Some(cycles));
        }

        // Incremental-only venues (e.g. Lighter, OKX, Coinbase) do not emit
        // periodic BookSnapshots; release their gap holds once the quiet window
        // and cancels have drained so they do not deadlock.
        let incremental_ready: Vec<InstrumentId> = self
            .backlog_recovery
            .gapped
            .iter()
            .filter(|instrument| !self.backlog_recovery.waiting.contains(*instrument))
            .cloned()
            .collect();
        for instrument in incremental_ready {
            self.feed_sequences.reset_instrument(&instrument);
            self.feed_silence.reset_packet_ts(&instrument);
            self.runner
                .engine
                .market_data
                .set_feed_gapped(&instrument, false);
            self.backlog_recovery.gapped.remove(&instrument);
            let message = format!(
                "live-sim incremental feed {instrument} resumed after backlog drain; {} feeds \
                 still await snapshots",
                self.backlog_recovery.waiting.len()
            );
            self.strategy_log.info(now, message);
            self.status_dirty = true;
        }

        let instrument = &envelope.meta.instrument;
        if self.backlog_recovery.waiting.contains(instrument) {
            let snapshot_update = envelope.packet.as_ref().and_then(|packet| {
                // Delivery freshness (`now - published_ts_ns <= max_age`) is
                // already proven above; check `packet.timestamp()` against
                // `STALE_FEED_AGE_NS` so quiet off-chain minute book images
                // (which carry the last venue update timestamp) are accepted
                // while genuinely stale data is rejected.
                let stale_limit_ns = self.feed_silence.stale_limit_ns(instrument);
                let age_ok = packet.timestamp() > 0
                    && now.saturating_sub(packet.timestamp()) <= stale_limit_ns;
                let update = packet.updates().first()?;
                let snapshot = update.as_book_snapshot()?;
                // Reject empty BookSnapshot unseed markers emitted when a
                // recorder loses its book.
                let non_empty = !snapshot.bids.is_empty() || !snapshot.asks.is_empty();
                (age_ok
                    && non_empty
                    && !is_unexpected_snapshot(packet, &self.runner.engine.market_data))
                .then_some(update)
            });
            let Some(update) = snapshot_update else {
                self.feed_silence
                    .heard_envelope(&self.runner.engine.market_data, envelope, now);
                self.backlog_recovery.discarded += 1;
                return Ok(Some(cycles));
            };
            // Deliberate, validated full-book replacement after discarded
            // deltas. Restart sequence tracking and packet-timestamp watermark
            // here rather than releasing on a timer.
            self.feed_sequences.reset_instrument(instrument);
            self.feed_silence.reset_packet_ts(instrument);
            if update.is_recorder_book_snapshot() {
                self.feed_sequences.mark_reseeding(instrument.clone());
            }
            self.runner
                .engine
                .market_data
                .set_feed_gapped(instrument, false);
            self.backlog_recovery.waiting.remove(instrument);
            self.backlog_recovery.gapped.remove(instrument);
            let message = format!(
                "live-sim feed {instrument} resynchronized from fresh full snapshot \
                 sequence={:?} session={:?} packet_ts={:?}; {} feeds still await snapshots",
                envelope.meta.publisher_sequence,
                envelope.meta.publisher_session_id,
                envelope.packet.as_ref().map(MarketDataPacket::timestamp),
                self.backlog_recovery.waiting.len()
            );
            self.strategy_log.info(now, message);
            self.status_dirty = true;
        }

        Ok(None)
    }
}
