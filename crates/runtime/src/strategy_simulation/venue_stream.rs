//! Independent matching streams let a sparse instrument look ahead through
//! many windows without buffering the intervening updates of busier feeds.

use super::lookahead::LookaheadReplayHandler;
use anyhow::Result;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use monte_market_data::replay::{CONTINUOUS_REPLAY_WINDOW_NS, HistoricalReplayRun};
use monte_simulator::{SimulatorTimeline, VenueTimeClock};
use std::cell::RefCell;
use std::collections::{BTreeSet, VecDeque};
use std::rc::Rc;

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

/// One feed's packets, read once for all the cursors that match on it. Cursors
/// keep to the replay's time, so only the packets between the slowest and the
/// fastest are held.
struct SharedFeed<I> {
    packets: I,
    held: VecDeque<FeedPacket>,
    /// The number of packets read before those in `held`.
    dropped: usize,
    /// How many packets each reader has taken.
    taken: Vec<usize>,
}

impl<I: Iterator<Item = Result<FeedPacket>> + 'static> SharedFeed<I> {
    /// `count` iterators, each over every packet. The first to reach an error
    /// gets it, and the run ends there.
    fn readers(packets: I, count: usize) -> Vec<FeedReader> {
        if count == 1 {
            return vec![Box::new(packets)];
        }
        let feed = Rc::new(RefCell::new(Self {
            packets,
            held: VecDeque::new(),
            dropped: 0,
            taken: vec![0; count],
        }));
        (0..count)
            .map(|reader| -> FeedReader {
                let feed = feed.clone();
                Box::new(std::iter::from_fn(move || {
                    feed.borrow_mut().next_for(reader)
                }))
            })
            .collect()
    }

    fn next_for(&mut self, reader: usize) -> Option<Result<FeedPacket>> {
        let index = self.taken[reader] - self.dropped;
        if index == self.held.len() {
            match self.packets.next()? {
                Ok(packet) => self.held.push_back(packet),
                Err(error) => return Some(Err(error)),
            }
        }
        self.taken[reader] += 1;
        // The last reader to want the oldest packet takes it.
        if index == 0 && self.taken.iter().all(|&taken| taken > self.dropped) {
            self.dropped += 1;
            return self.held.pop_front().map(Ok);
        }
        Some(Ok(self.held[index].clone()))
    }
}

type FeedReader = Box<dyn Iterator<Item = Result<FeedPacket>>>;

pub(super) struct VenueTimeCursor {
    next_packet: Option<MarketDataPacket>,
    packets: Box<dyn Iterator<Item = Result<MarketDataPacket>>>,
}

impl VenueTimeCursor {
    /// A cursor for each of `groups`, over the feeds it matches on. `replays`
    /// has each feed once, in the order that breaks ties.
    pub(super) fn for_groups(
        replays: Vec<(InstrumentId, HistoricalReplayRun)>,
        groups: &[&BTreeSet<InstrumentId>],
    ) -> Result<Vec<Self>> {
        let mut feeds: Vec<Vec<FeedReader>> = groups.iter().map(|_| Vec::new()).collect();
        for (instrument, replay) in replays {
            let packets = stamped_feed(move || {
                replay.load_continuous_feed_windows(CONTINUOUS_REPLAY_WINDOW_NS)
            })?;
            let reading: Vec<_> = (feeds.iter_mut().zip(groups))
                .filter(|(_, group)| group.contains(&instrument))
                .collect();
            let readers = SharedFeed::readers(packets, reading.len());
            for ((feeds, _), reader) in reading.into_iter().zip(readers) {
                feeds.push(reader);
            }
        }
        (feeds.into_iter())
            .map(|feeds| Self::from_packets(merge_feeds(feeds)))
            .collect()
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
    fn readers_share_one_pass_over_a_feed() {
        let reads = Rc::new(Cell::new(0));
        let counted = reads.clone();
        let packets = (1..=4).map(move |i| {
            counted.set(counted.get() + 1);
            match i {
                4 => anyhow::bail!("late failure"),
                _ => Ok((0, i, trade("BYBIT.BTCUSDTP", i, Some(i)))),
            }
        });
        let mut readers = SharedFeed::readers(packets, 2);
        let mut next = |reader: usize| readers[reader].next().unwrap().map(|packet| packet.1);
        assert_eq!([next(0).unwrap(), next(0).unwrap()], [1, 2]);
        assert_eq!(
            [next(1).unwrap(), next(1).unwrap(), next(1).unwrap()],
            [1, 2, 3]
        );
        assert_eq!(next(0).unwrap(), 3);
        assert_eq!(reads.get(), 3);
        assert_eq!(next(1).unwrap_err().to_string(), "late failure");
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
