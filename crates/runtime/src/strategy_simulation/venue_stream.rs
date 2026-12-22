//! Independent matching streams let a sparse instrument look ahead through
//! many windows without buffering the intervening updates of busier feeds.

use super::lookahead::LookaheadReplayHandler;
use anyhow::Result;
use monte_core::Timestamp;
use monte_engine::MarketDataPacket;
use monte_market_data::replay::{CONTINUOUS_REPLAY_WINDOW_NS, HistoricalReplayRun};
use monte_simulator::{SimulatorTimeline, VenueTimeClock};

type Window = Vec<(Timestamp, MarketDataPacket)>;
type FeedPacket = (usize, Timestamp, MarketDataPacket);

fn first_timestamp(window: &Window) -> Option<Timestamp> {
    window
        .iter()
        .flat_map(|(_, packet)| packet.updates())
        .find_map(|update| update.header.venue_timestamp_ns)
}

/// Keep the first nonempty window for the common case. If the untimed
/// prefix extends further, scan without retaining it and reopen the reader.
/// Only a feed with no venue timestamps at all falls back to receive time.
fn stamped_feed<I>(open: impl Fn() -> Result<I>) -> Result<impl Iterator<Item = Result<FeedPacket>>>
where
    I: Iterator<Item = Result<Window>>,
{
    let nonempty = || -> Result<_> {
        Ok(open()?
            .enumerate()
            .filter(|(_, window)| !matches!(window, Ok(w) if w.is_empty())))
    };
    let mut windows = nonempty()?;
    let mut first = windows
        .next()
        .map(|(i, window)| window.map(|w| (i, w)))
        .transpose()?;
    let mut first_ns = first
        .as_ref()
        .and_then(|(_, window)| first_timestamp(window));
    if first_ns.is_none() && first.is_some() {
        if let Some((_, second)) = windows.next() {
            first = None;
            first_ns = first_timestamp(&second?);
            while first_ns.is_none() {
                let Some((_, window)) = windows.next() else {
                    break;
                };
                first_ns = first_timestamp(&window?);
            }
            windows = nonempty()?;
        }
    }

    let mut clock = VenueTimeClock::new(first_ns);
    let mut windows = first.into_iter().map(|(i, w)| (i, Ok(w))).chain(windows);
    let mut packets = Window::new().into_iter();
    let mut updates = Vec::new().into_iter();
    let mut window_index = 0;
    let mut merge_ns = 0;
    Ok(std::iter::from_fn(move || {
        loop {
            if let Some(mut update) = updates.next() {
                clock.restamp(&mut update);
                return Some(Ok((
                    window_index,
                    merge_ns,
                    MarketDataPacket::single(update),
                )));
            }
            if let Some((key, packet)) = packets.next() {
                merge_ns = key;
                updates = packet.into_updates().into_iter();
                continue;
            }
            let (index, window) = windows.next()?;
            window_index = index;
            match window {
                Ok(window) => packets = window.into_iter(),
                Err(error) => return Some(Err(error)),
            }
        }
    }))
}

fn merge_feeds<I: Iterator<Item = Result<FeedPacket>>>(
    feeds: Vec<I>,
) -> impl Iterator<Item = Result<MarketDataPacket>> {
    let mut feeds: Vec<_> = feeds.into_iter().map(Iterator::peekable).collect();
    std::iter::from_fn(move || {
        // Venue time is monotone per feed. Resolve ties in the same order
        // as the buffered stable sort over receive-time replay.
        let mut best = None;
        for (i, feed) in feeds.iter_mut().enumerate() {
            match feed.peek() {
                Some(Ok((window, key, packet))) => {
                    let candidate = (packet.timestamp(), *window, *key, i);
                    if best.is_none_or(|old| candidate < old) {
                        best = Some(candidate);
                    }
                }
                Some(Err(_)) => return feed.next().map(|item| item.map(|(_, _, packet)| packet)),
                None => {}
            }
        }
        feeds[best?.3]
            .next()
            .map(|item| item.map(|(_, _, packet)| packet))
    })
}

pub(super) struct VenueTimeCursor {
    next_packet: Option<MarketDataPacket>,
    packets: Box<dyn Iterator<Item = Result<MarketDataPacket>>>,
}

impl VenueTimeCursor {
    pub(super) fn new(replays: Vec<HistoricalReplayRun>) -> Result<Self> {
        let feeds = replays
            .into_iter()
            .map(|replay| {
                stamped_feed(move || {
                    replay.load_continuous_feed_windows(CONTINUOUS_REPLAY_WINDOW_NS)
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Self::from_packets(merge_feeds(feeds))
    }

    pub(super) fn from_packets(
        mut packets: impl Iterator<Item = Result<MarketDataPacket>> + 'static,
    ) -> Result<Self> {
        Ok(Self {
            next_packet: packets.next().transpose()?,
            packets: Box::new(packets),
        })
    }

    pub(super) fn next_timestamp(&self) -> Option<Timestamp> {
        self.next_packet.as_ref().map(MarketDataPacket::timestamp)
    }

    pub(super) fn advance_to(
        &mut self,
        timestamp: Timestamp,
        handler: &mut impl LookaheadReplayHandler,
    ) -> Result<()> {
        while let Some(packet) = self.next_packet.as_ref() {
            if packet.timestamp() > timestamp {
                break;
            }
            handler.on_simulator_market_data_packet(SimulatorTimeline::Venue, packet);
            self.next_packet = self.packets.next().transpose()?;
        }
        handler.advance_simulator_to(SimulatorTimeline::Venue, timestamp);
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        end: Timestamp,
        handler: &mut impl LookaheadReplayHandler,
    ) -> Result<()> {
        self.advance_to(end, handler)?;
        // Even if the venue clock ran ahead of end, surface late reader errors.
        self.packets.try_for_each(|item| item.map(drop))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::Side;
    use monte_engine::MarketDataUpdate;
    use monte_feed::TradeUpdate;
    use monte_simulator::venue_time_packets;
    use std::cell::Cell;

    fn trade(instrument: &str, received: Timestamp, venue: Option<Timestamp>) -> MarketDataPacket {
        let mut update = MarketDataUpdate::trade_update(
            instrument,
            TradeUpdate::new(received, Side::Buy, 100.0, received as f64),
        );
        update.header.venue_timestamp_ns = venue;
        MarketDataPacket::single(update)
    }

    #[test]
    fn matches_buffered_order_across_feeds_and_windows() {
        let a = "BYBIT.BTCUSDTP";
        let b = "OKX.BTCUSDTP";
        let first = trade(a, 25, None);
        let late = trade(a, 50, Some(20));
        let backwards = trade(a, 30, Some(15));
        let early = trade(b, 40, Some(20));
        let tie = trade(b, 50, Some(20));
        let next = MarketDataPacket::new(vec![
            trade(b, 60, None).into_updates().remove(0),
            trade(b, 60, Some(19)).into_updates().remove(0),
        ]);
        let buffered = venue_time_packets(
            &[
                first.clone(),
                early.clone(),
                late.clone(),
                backwards.clone(),
                tie.clone(),
                next.clone(),
            ],
            |_| true,
        );
        let feeds = [
            vec![vec![(25, first)], vec![(50, late), (50, backwards)], vec![]],
            vec![vec![], vec![(40, early), (50, tie)], vec![(60, next)]],
        ]
        .into_iter()
        .map(|windows| stamped_feed(move || Ok(windows.clone().into_iter().map(Ok))).unwrap())
        .collect();
        let streamed = merge_feeds(feeds).collect::<Result<Vec<_>>>().unwrap();
        // Backfill the untimed update received at 25 from the next window.
        assert_eq!(streamed[0].timestamp(), 20);
        assert_eq!(streamed, buffered);
    }

    #[test]
    fn untimed_feed_uses_receive_time_across_windows() {
        let windows = vec![
            vec![(10, trade("BYBIT.BTCUSDTP", 10, None))],
            vec![],
            vec![(40, trade("BYBIT.BTCUSDTP", 40, None))],
        ];
        let stream = stamped_feed(move || Ok(windows.clone().into_iter().map(Ok))).unwrap();
        let times: Vec<_> = stream.map(|item| item.unwrap().2.timestamp()).collect();
        assert_eq!(times, [10, 40]);
    }

    #[test]
    fn reads_on_demand_and_propagates_late_failures() {
        let reads = Cell::new(0);
        let mut feed = stamped_feed(|| {
            Ok((1..=3).map(|i| {
                reads.set(reads.get() + 1);
                if i == 3 {
                    anyhow::bail!("late failure")
                }
                Ok(vec![(i, trade("BYBIT.BTCUSDTP", i, Some(i)))])
            }))
        })
        .unwrap();
        assert_eq!(feed.next().unwrap().unwrap().2.timestamp(), 1);
        assert_eq!(reads.get(), 1);
        assert_eq!(feed.next().unwrap().unwrap().2.timestamp(), 2);
        assert_eq!(
            feed.next().unwrap().unwrap_err().to_string(),
            "late failure"
        );
    }
}
