//! One market's live envelopes, one per socket read.
//!
//! Replay merges the rows a recorder stamped with one receive time into one
//! packet (`replay::collect_packets`), and a strategy runs one cycle per
//! packet. A recorder stamps every frame of one socket read with that read's
//! time, so the frames of one read, such as the trades of a sweep, are one
//! strategy cycle in replay. Publishing them one envelope each made them
//! several cycles live, each on a partly applied state the recorder already
//! knew was out of date. [`LiveBatcher`] gathers a market's events of one
//! receive time into one envelope instead, so live packets are the packets
//! replay builds.
//!
//! A recorder adds each event as it normalizes it and flushes once its
//! socket has nothing more ready (see `recorder_websocket::ReadyFrames`), so
//! an envelope waits only for the frames already read with it.

use super::{
    BestEffortNatsPublisher, LiveEnvelopeFields, LiveEnvelopeHeader, LiveMarketDataUpdate,
};

/// Gathers one market's events into live envelopes, one per receive time.
pub(crate) struct LiveBatcher {
    publisher: BestEffortNatsPublisher,
    header: LiveEnvelopeHeader,
    instrument_id: monte_core::InstrumentId,
    next_sequence: i64,
    pending: Option<PendingEnvelope>,
}

/// Optional exchange fields on an emitted book row. Synthetic rows and
/// trades have no book source.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub(crate) struct BookSource {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub book_mode: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_channel: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_final_update_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_update_id: Option<i64>,
}

/// Indices refer to the wire updates array, including row boundaries.
#[derive(serde::Serialize)]
pub(super) struct BookRow {
    #[serde(skip_serializing_if = "Option::is_none")]
    event_ts_ns: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    preceding_trade_ts_ns: Option<i64>,
    update_index: usize,
    update_count: usize,
    source_sequence: Option<i64>,
    #[serde(flatten)]
    source: BookSource,
}

struct PendingEnvelope {
    books: Vec<BookRow>,
    sequence: i64,
    event_ts_ns: i64,
    received_ts_ns: i64,
    source_sequence: Option<i64>,
    updates: Vec<LiveMarketDataUpdate>,
}

impl LiveBatcher {
    pub(crate) fn new(publisher: BestEffortNatsPublisher, header: LiveEnvelopeHeader) -> Self {
        let instrument_id = monte_core::InstrumentId::from(super::envelope_instrument_id(
            &header.market.exchange,
            &header.market.instrument,
        ));
        Self {
            publisher,
            header,
            instrument_id,
            next_sequence: 0,
            pending: None,
        }
    }

    pub(crate) fn instrument_id(&self) -> &monte_core::InstrumentId {
        &self.instrument_id
    }

    /// A leading boundary also distinguishes raw batches from older
    /// publishers that already applied the venue's trade ordering.
    pub(crate) fn mark_raw_trade_batch(&mut self, received_ts_ns: i64) {
        self.sequence_for(received_ts_ns);
        self.pending
            .as_mut()
            .expect("sequence_for opened the envelope")
            .updates
            .push(LiveMarketDataUpdate::RowBoundary);
    }

    /// Keep separate trade messages in one socket read distinguishable without
    /// starting a new strategy cycle. A boundary decodes to no engine update.
    pub(crate) fn start_trade_batch(&mut self, received_ts_ns: i64) {
        if let Some(pending) = &mut self.pending
            && pending.received_ts_ns == received_ts_ns
            && !pending.updates.is_empty()
        {
            pending.updates.push(LiveMarketDataUpdate::RowBoundary);
        }
    }

    /// Adds one event's updates to the envelope of its receive time, first
    /// publishing the pending envelope if it holds another receive time.
    /// Returns the envelope's publisher sequence, which the event's archive
    /// row records: every row of one envelope shares it.
    ///
    /// The envelope's event time and source sequence are those of its latest
    /// event. An event with no updates still joins it, so every sequence
    /// number is published.
    pub(crate) fn add(
        &mut self,
        event_ts_ns: i64,
        received_ts_ns: i64,
        source_sequence: Option<i64>,
        updates: Vec<LiveMarketDataUpdate>,
    ) -> i64 {
        self.add_with_book_source(event_ts_ns, received_ts_ns, source_sequence, updates, None)
    }

    pub(crate) fn add_with_book_source(
        &mut self,
        event_ts_ns: i64,
        received_ts_ns: i64,
        source_sequence: Option<i64>,
        updates: Vec<LiveMarketDataUpdate>,
        source: Option<BookSource>,
    ) -> i64 {
        self.sequence_for(received_ts_ns);
        let pending = self
            .pending
            .as_mut()
            .expect("sequence_for opened the envelope");
        // A consumer folds a run of book deltas into one level batch. Two
        // rows' deltas are two batches in replay, so a row boundary between
        // them keeps them apart: it parses to nothing but ends the run.
        if is_book_delta(pending.updates.last()) && is_book_delta(updates.first()) {
            pending.updates.push(LiveMarketDataUpdate::RowBoundary);
        }
        if let Some(source) = source {
            // A suppressed depth update must not overwrite the last trade's
            // time. Even a filtered trade batch has a leading row boundary.
            let raw = source.book_mode.is_some();
            pending.books.push(BookRow {
                event_ts_ns: raw.then_some(event_ts_ns),
                preceding_trade_ts_ns: (raw
                    && pending.source_sequence.is_none()
                    && !pending.updates.is_empty())
                .then_some(pending.event_ts_ns),
                update_index: pending.updates.len(),
                update_count: updates.len(),
                source_sequence,
                source,
            });
        }
        pending.event_ts_ns = event_ts_ns;
        pending.source_sequence = source_sequence;
        if pending.updates.is_empty() {
            // Most envelopes hold one event: keep its list rather than copy it.
            pending.updates = updates;
        } else {
            pending.updates.extend(updates);
        }
        pending.sequence
    }

    /// The sequence number of the envelope an event received at
    /// `received_ts_ns` joins, opening it, and first publishing the pending
    /// envelope if it holds another receive time. For a recorder that numbers
    /// an event before it has its updates; [`Self::add`] then adds them.
    pub(crate) fn sequence_for(&mut self, received_ts_ns: i64) -> i64 {
        if self
            .pending
            .as_ref()
            .is_some_and(|pending| pending.received_ts_ns != received_ts_ns)
        {
            self.flush();
        }
        let next_sequence = &mut self.next_sequence;
        self.pending
            .get_or_insert_with(|| {
                let sequence = *next_sequence;
                *next_sequence += 1;
                PendingEnvelope {
                    books: Vec::new(),
                    sequence,
                    event_ts_ns: received_ts_ns,
                    received_ts_ns,
                    source_sequence: None,
                    updates: Vec::new(),
                }
            })
            .sequence
    }

    /// Flushes the pending envelope if it already holds updates with a
    /// different `(event_ts_ns, source_sequence)`. Used by sequence-gated
    /// venues (ATLAS) so book, BBO, and trade frames arriving in one socket
    /// read keep their individual venue timestamps and source sequences.
    pub(crate) fn flush_if_metadata_differs(
        &mut self,
        event_ts_ns: i64,
        source_sequence: Option<i64>,
    ) {
        if self.pending.as_ref().is_some_and(|pending| {
            !pending.updates.is_empty()
                && (pending.event_ts_ns != event_ts_ns
                    || pending.source_sequence != source_sequence)
        }) {
            self.flush();
        }
    }

    /// Publishes the pending envelope, if any.
    pub(crate) fn flush(&mut self) {
        let Some(pending) = self.pending.take() else {
            return;
        };
        let fields = LiveEnvelopeFields::new(
            pending.sequence,
            pending.event_ts_ns,
            pending.received_ts_ns,
        )
        .with_source_sequence(pending.source_sequence);
        self.publisher
            .publish_with_books(&self.header, fields, &pending.updates, &pending.books);
    }

    /// The subject the envelopes go to.
    #[cfg(test)]
    pub(crate) fn subject(&self) -> &str {
        &self.header.subject
    }

    /// How many envelopes this market has numbered, the pending one included.
    #[cfg(test)]
    pub(crate) fn sequences_taken(&self) -> i64 {
        self.next_sequence
    }

    #[cfg(test)]
    pub(crate) fn pending_updates(&self) -> Option<&[LiveMarketDataUpdate]> {
        self.pending
            .as_ref()
            .map(|pending| pending.updates.as_slice())
    }

    #[cfg(test)]
    pub(crate) fn pending_timestamps(&self) -> Option<(i64, i64)> {
        self.pending
            .as_ref()
            .map(|pending| (pending.event_ts_ns, pending.received_ts_ns))
    }
}

fn is_book_delta(update: Option<&LiveMarketDataUpdate>) -> bool {
    matches!(update, Some(LiveMarketDataUpdate::BookDelta { .. }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_publish::LiveSide;

    fn batcher() -> LiveBatcher {
        LiveBatcher::new(
            BestEffortNatsPublisher::disabled(),
            LiveEnvelopeHeader::for_market("BINANCE", "BTCUSDT", None, "test"),
        )
    }

    fn delta(price: f64) -> LiveMarketDataUpdate {
        LiveMarketDataUpdate::BookDelta {
            side: LiveSide::Buy,
            price,
            qty_before: None,
            qty_after: 1.0,
            level: None,
        }
    }

    fn trade(price: f64) -> LiveMarketDataUpdate {
        LiveMarketDataUpdate::Trade {
            side: LiveSide::Sell,
            price,
            quantity: 1.0,
            trade_id: None,
        }
    }

    /// Events of one receive time share an envelope and its sequence; the
    /// next receive time opens the next envelope.
    #[test]
    fn one_receive_time_is_one_envelope() {
        let mut live = batcher();
        assert_eq!(live.add(1, 100, None, vec![trade(1.0)]), 0);
        assert_eq!(live.add(2, 100, None, vec![trade(2.0)]), 0);
        assert_eq!(live.pending_updates().unwrap().len(), 2);
        assert_eq!(live.add(3, 200, None, vec![trade(3.0)]), 1);
        assert_eq!(live.pending_updates().unwrap().len(), 1);
        live.flush();
        assert!(live.pending_updates().is_none());
        assert_eq!(live.add(4, 200, None, vec![trade(4.0)]), 2);
    }

    /// A recorder that numbers an event before normalizing it gets the
    /// sequence its updates then join.
    #[test]
    fn sequence_for_names_the_envelope_add_joins() {
        let mut live = batcher();
        assert_eq!(live.sequence_for(100), 0);
        assert_eq!(live.add(1, 100, None, vec![trade(1.0)]), 0);
        assert_eq!(live.sequence_for(100), 0);
        assert_eq!(live.sequence_for(200), 1);
        assert_eq!(live.add(2, 200, None, vec![trade(2.0)]), 1);
    }

    /// An event with nothing to publish still takes its envelope's sequence,
    /// and an envelope of only such events still goes out.
    #[test]
    fn an_event_with_no_updates_keeps_its_sequence() {
        let mut live = batcher();
        assert_eq!(live.add(1, 100, None, Vec::new()), 0);
        assert_eq!(live.pending_updates().unwrap().len(), 0);
        assert_eq!(live.add(2, 200, None, Vec::new()), 1);
    }

    /// Two rows' deltas stay two level batches: a row boundary separates
    /// them. One row's deltas, and deltas after a trade, need none.
    #[test]
    fn a_row_boundary_separates_two_rows_deltas() {
        let mut live = batcher();
        live.add(1, 100, None, vec![delta(1.0), delta(2.0)]);
        live.add(2, 100, None, vec![delta(3.0)]);
        live.add(3, 100, None, vec![trade(3.0)]);
        live.add(4, 100, None, vec![delta(4.0)]);
        let boundary = LiveMarketDataUpdate::RowBoundary;
        assert_eq!(
            live.pending_updates().unwrap(),
            [
                delta(1.0),
                delta(2.0),
                boundary,
                delta(3.0),
                trade(3.0),
                delta(4.0)
            ]
        );
    }

    #[test]
    fn book_metadata_tracks_rows_without_changing_updates_or_packet_boundaries() {
        let mut live = batcher();
        for seq in [101, 104] {
            live.add_with_book_source(
                1,
                100,
                Some(seq),
                vec![delta(seq as f64)],
                Some(BookSource {
                    first_update_id: Some(seq - 1),
                    ..Default::default()
                }),
            );
        }
        live.add(2, 100, None, vec![trade(3.0)]);
        let pending = live.pending.as_ref().unwrap();
        let fields = LiveEnvelopeFields::new(pending.sequence, 2, 100);
        let bytes = crate::live_publish::EnvelopeBody::encode_with_books(
            &live.header,
            &fields,
            &pending.updates,
            &pending.books,
        )
        .unwrap()
        .stamped(101);
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            json["source"]["book_rows"],
            serde_json::json!([
                {"source_sequence":101, "first_update_id":100, "update_index":0, "update_count":1},
                {"source_sequence":104, "first_update_id":103, "update_index":2, "update_count":1}
            ])
        );
        let decode = |raw: &[u8]| {
            crate::live_consume::parse_market_data_envelope(raw)
                .unwrap()
                .unwrap()
                .packet
                .unwrap()
        };
        let original =
            crate::live_publish::EnvelopeBody::encode(&live.header, &fields, &pending.updates)
                .unwrap()
                .stamped(101);
        assert_eq!(decode(&bytes).updates(), decode(&original).updates());
    }
}
