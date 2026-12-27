use crate::state::{AppliedEnvelope, ViewerBook, ViewerFeed, ViewerLevel};
use crate::trades::ladder_trades;
use monte_core::{BookEvent, BookLevel};
use monte_engine::MarketDataEngine;
use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope};
use anyhow::Result;
use std::collections::BTreeSet;

pub(crate) fn apply_envelope(
    envelope: ParsedEnvelope,
    engine: &mut MarketDataEngine,
    book_depth: usize,
) -> Result<Option<AppliedEnvelope>> {
    engine.ensure_feed(envelope.meta.instrument.clone());
    let Some(packet) = envelope.packet else {
        return Ok(Some(AppliedEnvelope {
            feeds: vec![viewer_feed(envelope.meta)],
            books: Vec::new(),
            cleared_books: Vec::new(),
            trades: Vec::new(),
        }));
    };
    let affected = packet
        .updates()
        .iter()
        .map(|update| update.instrument().clone())
        .collect::<BTreeSet<_>>();
    let trades = ladder_trades(&packet);

    let cycles = engine.on_packet(packet);
    drop(cycles);
    let before_end = engine.on_before_end_of_packet();
    drop(before_end);
    let after_packet = engine.on_after_packet();
    drop(after_packet);

    let books_by_instrument = engine.aggregate_books();
    // The engine omits empty books. Remove their cached ladders, too.
    let mut cleared_books = Vec::new();
    let books = affected
        .iter()
        .filter_map(|instrument| {
            let book = books_by_instrument.get(instrument);
            if book.is_none() {
                cleared_books.push(instrument.to_string());
            }
            book
        })
        .map(|book| {
            viewer_book(
                book,
                &envelope.meta,
                book_depth,
                engine.feed_is_valid(&book.instrument),
            )
        })
        .collect::<Vec<_>>();
    Ok(Some(AppliedEnvelope {
        feeds: vec![viewer_feed(envelope.meta)],
        books,
        cleared_books,
        trades,
    }))
}

fn viewer_feed(meta: EnvelopeMeta) -> ViewerFeed {
    ViewerFeed {
        feed_id: meta.feed_id,
        instrument: meta.instrument.to_string(),
        exchange: meta.exchange,
        channel: meta.channel,
        publisher_sequence: meta.publisher_sequence,
        publisher_session_id: meta.publisher_session_id,
        event_ts_ns: meta.event_ts_ns,
        received_ts_ns: meta.received_ts_ns,
        normalized_ts_ns: meta.normalized_ts_ns,
        published_ts_ns: meta.published_ts_ns,
    }
}

fn viewer_book(book: &BookEvent, meta: &EnvelopeMeta, depth: usize, valid: bool) -> ViewerBook {
    let bids = book
        .bids
        .iter()
        .take(depth)
        .map(viewer_level)
        .collect::<Vec<_>>();
    let asks = book
        .asks
        .iter()
        .take(depth)
        .map(viewer_level)
        .collect::<Vec<_>>();
    let best_bid = bids.first().cloned();
    let best_ask = asks.first().cloned();
    let (mid, spread_bps) = match (&best_bid, &best_ask) {
        (Some(bid), Some(ask)) if bid.price > 0.0 && ask.price > 0.0 => {
            let mid = (bid.price + ask.price) / 2.0;
            let spread_bps = if mid > 0.0 {
                Some((ask.price - bid.price) / mid * 10_000.0)
            } else {
                None
            };
            (Some(mid), spread_bps)
        }
        _ => (None, None),
    };
    ViewerBook {
        instrument: book.instrument.to_string(),
        valid,
        bids,
        asks,
        best_bid,
        best_ask,
        mid,
        spread_bps,
        last_update_ns: meta
            .event_ts_ns
            .or(meta.normalized_ts_ns)
            .or(meta.received_ts_ns)
            .or(meta.published_ts_ns),
        publisher_sequence: meta.publisher_sequence,
        trades: Vec::new(),
        spread_trades: None,
    }
}

fn viewer_level(level: &BookLevel) -> ViewerLevel {
    ViewerLevel {
        price: level.price,
        quantity: level.quantity,
    }
}
