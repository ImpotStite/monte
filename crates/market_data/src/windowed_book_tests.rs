use super::*;
use WindowedKind::{Delta, ImagesStarted, ImagesStopped, PeriodicImage, SubscribeImage};
use rand::{Rng, SeedableRng, rngs::StdRng};

fn levels(rows: &[(f64, f64)]) -> Vec<Level> {
    rows.iter()
        .map(|&(price, size)| Level { price, size })
        .collect()
}

fn message(
    kind: WindowedKind,
    seq: i64,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
) -> WindowedUpdate {
    WindowedUpdate {
        pair: "BTC-USD".into(),
        kind,
        market_seq: seq,
        global_seq: seq * 10,
        timestamp_ns: seq * 1_000,
        bids: levels(bids),
        asks: levels(asks),
    }
}

const BIDS: &[(f64, f64)] = &[(99.0, 1.0), (98.0, 2.0)];
const ASKS: &[(f64, f64)] = &[(101.0, 1.0), (102.0, 2.0)];

fn image(kind: WindowedKind, seq: i64) -> WindowedUpdate {
    message(kind, seq, BIDS, ASKS)
}

/// A time [`MIN_IMAGES_ON`] after the last one, so images may stop.
fn later() -> Instant {
    thread_local!(static NOW: std::cell::Cell<Instant> = std::cell::Cell::new(Instant::now()));
    NOW.set(NOW.get() + MIN_IMAGES_ON);
    NOW.get()
}

/// A book of depth 100 seeded at `seq`.
fn seeded(seq: i64) -> WindowedBook {
    let mut book = WindowedBook::new(100);
    assert_eq!(
        book.apply(message(Delta, seq, &[(98.0, 2.0)], &[])),
        WindowedStep::Hold
    );
    assert!(matches!(
        book.apply(image(PeriodicImage, seq)),
        WindowedStep::Image(_)
    ));
    stop_images(&mut book);
    book
}

fn stop_images(book: &mut WindowedBook) {
    images_started(book);
    assert_eq!(book.take_image_request(later()), Some(false));
    assert_eq!(
        book.apply(message(ImagesStopped, 0, &[], &[])),
        WindowedStep::Hold
    );
}

/// Images were just seen to be on, so the next request is [`MIN_IMAGES_ON`] later.
fn images_started(book: &mut WindowedBook) {
    assert_eq!(book.take_image_request(later()), None);
}

fn delta(step: WindowedStep) -> WindowedUpdate {
    match step {
        WindowedStep::Delta(update) => update,
        other => panic!("not a delta: {other:?}"),
    }
}

/// The subscribe snapshot is at 100 but the first delta is 103, so 101 and 102
/// were never received. Only the image at 102 or later bridges.
#[test]
fn seeds_only_from_an_image_that_reaches_the_buffered_deltas() {
    let mut book = WindowedBook::new(100);
    assert_eq!(book.apply(image(SubscribeImage, 100)), WindowedStep::Hold);
    for seq in 103..=105 {
        let size = seq as f64;
        assert_eq!(
            book.apply(message(Delta, seq, &[(99.0, size)], &[])),
            WindowedStep::Hold
        );
    }
    assert_eq!(book.apply(image(PeriodicImage, 101)), WindowedStep::Hold);
    assert_eq!(
        book.take_image_request(later()),
        None,
        "images are already on"
    );
    let WindowedStep::Image(seed) = book.apply(image(PeriodicImage, 103)) else {
        panic!("103 bridges to 104 and 105")
    };
    assert_eq!(
        (seed.market_seq, seed.global_seq, seed.timestamp_ns),
        (105, 1_050, 105_000)
    );
    assert_eq!(seed.bids, levels(&[(99.0, 105.0), (98.0, 2.0)]));
    assert_eq!(seed.asks, levels(ASKS));
    assert_eq!(book.take_image_request(later()), Some(false));
    assert_eq!(book.take_image_request(later()), None);
    // The buffered deltas apply once: a repeat is stale, the next one links.
    assert_eq!(
        book.apply(message(Delta, 105, &[(99.0, 1.0)], &[])),
        WindowedStep::Hold
    );
    let next = delta(book.apply(message(Delta, 106, &[(98.0, 0.0)], &[])));
    assert_eq!(next.bids, levels(&[(98.0, 0.0)]));
    // A late image is not needed.
    assert_eq!(book.apply(image(PeriodicImage, 106)), WindowedStep::Hold);
}

#[test]
fn an_image_ahead_of_the_deltas_drops_those_it_includes() {
    let mut book = WindowedBook::new(100);
    book.apply(message(Delta, 103, &[(99.0, 7.0)], &[]));
    let WindowedStep::Image(seed) = book.apply(image(PeriodicImage, 105)) else {
        panic!("not seeded")
    };
    assert_eq!((seed.market_seq, seed.bids), (105, levels(BIDS)));
    assert_eq!(
        book.apply(message(Delta, 104, &[(99.0, 7.0)], &[])),
        WindowedStep::Hold
    );
    delta(book.apply(message(Delta, 106, &[(99.0, 7.0)], &[])));
}

/// Neither reply to the subscriptions proves the deltas had started, but a
/// sequence that stands still between two periodic images does.
#[test]
fn a_quiet_market_seeds_from_two_periodic_images_of_one_sequence() {
    let mut book = WindowedBook::new(100);
    for kind in [SubscribeImage, SubscribeImage, PeriodicImage] {
        assert_eq!(book.apply(image(kind, 100)), WindowedStep::Hold);
    }
    assert_eq!(book.apply(image(PeriodicImage, 101)), WindowedStep::Hold);
    assert!(matches!(
        book.apply(image(PeriodicImage, 101)),
        WindowedStep::Image(_)
    ));
}

#[test]
fn a_gap_loses_the_book_until_a_new_image_bridges() {
    let mut book = seeded(100);
    delta(book.apply(message(Delta, 101, &[(99.0, 3.0)], &[])));
    delta(book.apply(message(Delta, 102, &[(99.0, 4.0)], &[])));
    let WindowedStep::Lost(BookLoss { detail, .. }) =
        book.apply(message(Delta, 104, &[(99.0, 5.0)], &[]))
    else {
        panic!("103 is missing")
    };
    assert!(detail.contains("expected lastSequenceId 103"), "{detail}");
    assert_eq!(book.market_seq(), None);
    assert_eq!(book.take_image_request(later()), Some(true));
    // Neither a delta nor an image from before the gap brings it back.
    assert_eq!(
        book.apply(message(Delta, 105, &[], &[(101.0, 9.0)])),
        WindowedStep::Hold
    );
    assert_eq!(book.apply(image(SubscribeImage, 102)), WindowedStep::Hold);
    let WindowedStep::Image(seed) = book.apply(image(PeriodicImage, 103)) else {
        panic!("not seeded")
    };
    assert_eq!(seed.market_seq, 105);
    assert_eq!(
        seed.bids[0].size, 5.0,
        "the delta that showed the gap still counts"
    );
    assert_eq!(seed.asks[0].size, 9.0);
}

/// A second gap while waiting restarts the buffer, so an image between the two
/// cannot bridge over it.
#[test]
fn a_gap_inside_the_buffer_restarts_it() {
    let mut book = WindowedBook::new(100);
    book.apply(message(Delta, 100, &[], &[]));
    book.apply(message(Delta, 105, &[], &[]));
    assert_eq!(book.apply(image(PeriodicImage, 101)), WindowedStep::Hold);
    assert!(matches!(
        book.apply(image(PeriodicImage, 104)),
        WindowedStep::Image(_)
    ));
}

/// One exchange event can send a market several deltas (7% of them, measured
/// on mainnet on 2026-12-28).
#[test]
fn deltas_can_share_a_global_sequence_but_not_step_back() {
    let mut book = seeded(100);
    let mut same = message(Delta, 101, &[(99.0, 7.0)], &[]);
    same.global_seq = 1_000;
    assert_eq!(delta(book.apply(same)).bids, levels(&[(99.0, 7.0)]));
    let mut back = message(Delta, 102, &[], &[]);
    back.global_seq = 999;
    assert!(matches!(book.apply(back), WindowedStep::Lost(_)));
}

#[test]
fn images_that_never_bridge_give_up_on_the_connection() {
    let mut book = WindowedBook::new(100);
    book.apply(message(Delta, 100, &[], &[]));
    for _ in 1..MAX_UNUSABLE_IMAGES {
        assert_eq!(book.apply(image(PeriodicImage, 50)), WindowedStep::Hold);
    }
    assert!(matches!(
        book.apply(image(PeriodicImage, 50)),
        WindowedStep::Stuck(_)
    ));
}

fn ladder(from: f64, step: f64, count: usize) -> Vec<(f64, f64)> {
    (0..count).map(|i| (from + step * i as f64, 1.0)).collect()
}

/// A window of 100 seeded with both sides full, at sequence 100.
fn full_window() -> WindowedBook {
    let mut book = WindowedBook::new(100);
    book.apply(message(Delta, 100, &[], &[]));
    let full = message(
        PeriodicImage,
        100,
        &ladder(1_000.0, -1.0, 100),
        &ladder(1_001.0, 1.0, 100),
    );
    assert!(matches!(book.apply(full), WindowedStep::Image(_)));
    stop_images(&mut book);
    book
}

#[test]
fn levels_beyond_the_known_range_are_not_published() {
    let mut book = full_window();
    // 901 is the worst bid known. A bid at 890 leaves 891-900 unknown.
    let out = delta(book.apply(message(Delta, 101, &[(1_000.0, 0.0), (890.0, 5.0)], &[])));
    assert_eq!(out.bids, levels(&[(1_000.0, 0.0)]));
    // A better bid fills the window again, and the next pushes 901 out of it.
    delta(book.apply(message(Delta, 102, &[(1_000.0, 1.0)], &[])));
    let out = delta(book.apply(message(Delta, 103, &[(1_000.5, 1.0)], &[])));
    assert_eq!(out.bids, levels(&[(1_000.5, 1.0), (901.0, 0.0)]));
    // 901 is past the range now, so its later sizes are not trusted.
    let out = delta(book.apply(message(Delta, 104, &[(901.0, 9.0)], &[])));
    assert_eq!(out.bids, []);
}

/// Asks trade away until too few are known. The refill image is older than the
/// book, so the deltas since are replayed on it, and what it adds goes out with
/// the next delta.
#[test]
fn a_thin_side_refills_from_an_image_with_the_next_delta() {
    let mut book = full_window();
    let mut seq = 100;
    for ask in 0..75 {
        seq += 1;
        assert_eq!(book.take_image_request(later()), None);
        delta(book.apply(message(Delta, seq, &[], &[(1_001.0 + f64::from(ask), 0.0)])));
    }
    assert_eq!(book.take_image_request(later()), None, "25 left");
    delta(book.apply(message(Delta, 176, &[], &[(1_076.0, 0.0)])));
    assert_eq!(book.take_image_request(later()), Some(true));
    delta(book.apply(message(Delta, 177, &[], &[(1_077.0, 3.0)])));

    let late = message(
        PeriodicImage,
        175,
        &ladder(1_000.0, -1.0, 100),
        &ladder(1_076.0, 1.0, 100),
    );
    assert_eq!(book.apply(late), WindowedStep::Hold, "176 is not buffered");
    let refill = message(
        PeriodicImage,
        176,
        &ladder(1_000.0, -1.0, 100),
        &ladder(1_077.0, 1.0, 100),
    );
    assert_eq!(book.apply(refill), WindowedStep::Hold);
    images_started(&mut book);
    assert_eq!(book.take_image_request(later()), Some(false));

    let out = delta(book.apply(message(Delta, 178, &[], &[(1_077.0, 4.0), (1_101.0, 0.0)])));
    let mut expected = ladder(1_101.0, 1.0, 76);
    expected.extend([(1_077.0, 4.0), (1_101.0, 0.0)]);
    assert_eq!(out.asks, levels(&expected));
    assert_eq!(out.market_seq, 178);
}

#[test]
fn a_refill_that_disagrees_loses_the_book() {
    let mut book = full_window();
    let gone: Vec<_> = (0..76).map(|i| (1_001.0 + f64::from(i), 0.0)).collect();
    delta(book.apply(message(Delta, 101, &[], &gone)));
    assert_eq!(book.take_image_request(later()), Some(true));
    let mut asks = ladder(1_077.0, 1.0, 100);
    asks[3].1 = 2.0;
    let WindowedStep::Lost(BookLoss { detail, .. }) = book.apply(message(
        PeriodicImage,
        101,
        &ladder(1_000.0, -1.0, 100),
        &asks,
    )) else {
        panic!("drift accepted")
    };
    assert!(detail.contains("level at 1080"), "{detail}");
    assert_eq!(
        book.take_image_request(later()),
        None,
        "images stay on to reseed"
    );
}

#[test]
fn moving_past_every_known_level_loses_the_book() {
    let mut book = full_window();
    let gone: Vec<_> = (0..100).map(|i| (1_001.0 + f64::from(i), 0.0)).collect();
    assert!(matches!(
        book.apply(message(Delta, 101, &[], &gone)),
        WindowedStep::Lost(_)
    ));
    // A side the venue shows whole can empty: that is what the market is.
    let mut book = seeded(100);
    delta(book.apply(message(Delta, 101, &[], &[(101.0, 0.0), (102.0, 0.0)])));
}

/// Drives a venue whose whole book is known through random changes, telling the
/// recorder only what Arcus would: changes to levels inside its window, and
/// images that lag them. What is published must always be exactly the venue's
/// best levels, down to the depth known.
#[test]
fn published_books_match_a_random_venue_s_best_levels() {
    const WINDOW: usize = 100;
    type Whole = BTreeMap<u64, f64>;
    let top = |side: Side, whole: &Whole| -> Vec<(f64, f64)> {
        let level = |(p, s): (&u64, &f64)| (f64::from_bits(*p), *s);
        match side {
            Side::Buy => whole.iter().rev().take(WINDOW).map(level).collect(),
            Side::Sell => whole.iter().take(WINDOW).map(level).collect(),
        }
    };
    for seed in 0..20 {
        let mut rng = StdRng::seed_from_u64(seed);
        let start = Instant::now();
        let mut whole: [Whole; 2] = Default::default();
        for i in 0..400 {
            whole[0].insert(key(10_000.0 - f64::from(i)), 1.0);
            whole[1].insert(key(10_001.0 + f64::from(i)), 1.0);
        }
        let mut book = WindowedBook::new(WINDOW as u16);
        let mut published: [Whole; 2] = Default::default();
        let mut images = VecDeque::new();
        let (mut images_on, mut refills, mut checked) = (true, 0, 0);
        for seq in 1..12_000_i64 {
            // The market drifts, so one side keeps losing its best levels.
            let up = (seq / 1_500) % 2 == 0;
            let side = if rng.random_bool(0.5) {
                Side::Buy
            } else {
                Side::Sell
            };
            let index = usize::from(side == Side::Sell);
            let ranked = top(side, &whole[index]);
            let retreats = (side == Side::Sell) == up;
            let (price, size) = if rng.random_bool(0.4) && retreats {
                (ranked[0].0, 0.0)
            } else if rng.random_bool(0.3) {
                let toward = if side == Side::Buy { 1.0 } else { -1.0 };
                let price = ranked[0].0 + toward;
                let crossed = top([Side::Sell, Side::Buy][index], &whole[1 - index])[0].0 == price;
                (
                    if crossed { ranked[1].0 } else { price },
                    rng.random_range(1..9) as f64,
                )
            } else {
                let at = rng.random_range(0..150).min(whole[index].len() - 1);
                let deep = match side {
                    Side::Buy => *whole[index].keys().rev().nth(at).unwrap(),
                    Side::Sell => *whole[index].keys().nth(at).unwrap(),
                };
                (f64::from_bits(deep), f64::from(rng.random_range(0..9)))
            };
            let was_shown = ranked.iter().any(|level| level.0 == price);
            if size > 0.0 {
                whole[index].insert(key(price), size);
            } else {
                whole[index].remove(&key(price));
            }
            // Keep the unseen depth from running out.
            let worst = match side {
                Side::Buy => *whole[index].first_key_value().unwrap().0,
                Side::Sell => *whole[index].last_key_value().unwrap().0,
            };
            let deeper = f64::from_bits(worst) + if side == Side::Buy { -1.0 } else { 1.0 };
            whole[index].insert(key(deeper), 1.0);
            let shown = top(side, &whole[index])
                .iter()
                .any(|level| level.0 == price);
            let change = if was_shown || shown {
                vec![(price, size)]
            } else {
                vec![]
            };

            if images_on && seq % 12 == 0 {
                images.push_back((
                    seq + 9,
                    message(
                        PeriodicImage,
                        seq,
                        &top(Side::Buy, &whole[0]),
                        &top(Side::Sell, &whole[1]),
                    ),
                ));
            }
            let mut sent = vec![if side == Side::Buy {
                message(Delta, seq, &change, &[])
            } else {
                message(Delta, seq, &[], &change)
            }];
            while images.front().is_some_and(|(at, _)| *at <= seq) {
                sent.push(images.pop_front().unwrap().1);
            }
            for update in sent {
                match book.apply(update) {
                    WindowedStep::Hold => {}
                    WindowedStep::Image(image) => {
                        for (known, levels) in published.iter_mut().zip([image.bids, image.asks]) {
                            *known = levels.iter().map(|l| (key(l.price), l.size)).collect();
                        }
                    }
                    WindowedStep::Delta(update) => {
                        for (known, levels) in published.iter_mut().zip([update.bids, update.asks])
                        {
                            for level in levels {
                                if level.size > 0.0 {
                                    known.insert(key(level.price), level.size);
                                } else {
                                    known.remove(&key(level.price));
                                }
                            }
                        }
                    }
                    lost => panic!("seed {seed} seq {seq}: {lost:?}"),
                }
                if let Some(on) =
                    book.take_image_request(start + Duration::from_millis(100) * seq as u32)
                {
                    images_on = on;
                    refills += i32::from(on);
                    if !on {
                        book.apply(message(ImagesStopped, 0, &[], &[]));
                    }
                }
            }
            if book.market_seq() == Some(seq) {
                for (side, index) in [(Side::Buy, 0), (Side::Sell, 1)] {
                    let known = top(side, &published[index]);
                    assert!(known.len() > REFILL_BELOW / 2, "seed {seed} seq {seq}");
                    assert_eq!(
                        known,
                        top(side, &whole[index])[..known.len()],
                        "seed {seed} seq {seq}"
                    );
                }
                checked += 1;
            }
        }
        assert!(
            checked > 11_900 && refills > 3,
            "seed {seed}: {checked} {refills}"
        );
    }
}

/// Arcus answers a stop before a start, or a start before a stop, with an error.
#[test]
fn image_requests_wait_for_the_last_one_to_take_effect() {
    let mut book = full_window();
    let gone: Vec<_> = (0..76).map(|i| (1_001.0 + f64::from(i), 0.0)).collect();
    delta(book.apply(message(Delta, 101, &[], &gone)));
    assert_eq!(book.take_image_request(later()), Some(true));
    // Full again before the channel starts: stop only once an image shows it has.
    let back: Vec<_> = gone.iter().map(|&(price, _)| (price, 1.0)).collect();
    delta(book.apply(message(Delta, 102, &[], &back)));
    assert_eq!(book.take_image_request(later()), None);
    let image = message(
        SubscribeImage,
        102,
        &ladder(1_000.0, -1.0, 100),
        &ladder(1_001.0, 1.0, 100),
    );
    book.apply(image);
    images_started(&mut book);
    assert_eq!(book.take_image_request(later()), Some(false));
    // Thin again before it stops: start only once told that it has.
    delta(book.apply(message(Delta, 103, &[], &gone)));
    assert_eq!(book.take_image_request(later()), None);
    book.apply(message(ImagesStopped, 0, &[], &[]));
    assert_eq!(book.take_image_request(later()), Some(true));
}

/// A refused stop leaves images that start late. They are stopped again, and
/// a refused start counts as one that worked.
#[test]
fn refused_image_requests_correct_the_state() {
    let gone: Vec<_> = (0..76).map(|i| (1_001.0 + f64::from(i), 0.0)).collect();
    let mut book = full_window();
    book.apply(message(ImagesStopped, 0, &[], &[]));
    assert_eq!(book.take_image_request(later()), None);
    let late = message(
        SubscribeImage,
        100,
        &ladder(1_000.0, -1.0, 100),
        &ladder(1_001.0, 1.0, 100),
    );
    assert_eq!(book.apply(late), WindowedStep::Hold);
    images_started(&mut book);
    assert_eq!(book.take_image_request(later()), Some(false));
    book.apply(message(ImagesStopped, 0, &[], &[]));

    delta(book.apply(message(Delta, 101, &[], &gone)));
    assert_eq!(book.take_image_request(later()), Some(true));
    assert_eq!(
        book.apply(message(ImagesStarted, 0, &[], &[])),
        WindowedStep::Hold
    );
    assert_eq!(book.take_image_request(later()), None);
    // The refill needs no other reply.
    delta(book.apply(message(Delta, 102, &[(1_000.0, 2.0)], &[])));
    let mut bids = ladder(1_000.0, -1.0, 100);
    bids[0].1 = 2.0;
    book.apply(message(
        PeriodicImage,
        102,
        &bids,
        &ladder(1_077.0, 1.0, 100),
    ));
    assert_eq!(book.take_image_request(later()), Some(false));
}

/// The reply to a refused start can arrive once a stop is on its way. Deltas
/// since the stop are not buffered, so an image before them must not be used.
#[test]
fn a_late_start_refusal_does_not_undo_a_stop() {
    let bids = ladder(1_000.0, -1.0, 100);
    let asks = ladder(1_001.0, 1.0, 100);
    let gone: Vec<_> = asks[..76].iter().map(|&(price, _)| (price, 0.0)).collect();
    // Images are off, as after a refused stop.
    let mut book = full_window();
    delta(book.apply(message(Delta, 101, &[], &gone)));
    assert_eq!(book.take_image_request(later()), Some(true));
    // The original start takes effect late, with an image ahead of the book.
    let ahead = message(SubscribeImage, 102, &bids, &asks);
    assert_eq!(book.apply(ahead), WindowedStep::Hold);
    assert_eq!(book.take_image_request(later()), None);
    delta(book.apply(message(Delta, 102, &[], &asks[..76])));
    assert_eq!(book.take_image_request(later()), None, "not refilled yet");
    book.apply(message(PeriodicImage, 102, &bids, &asks));
    assert_eq!(book.take_image_request(later()), Some(false));
    delta(book.apply(message(Delta, 103, &[], &gone)));

    assert_eq!(
        book.apply(message(ImagesStarted, 0, &[], &[])),
        WindowedStep::Hold
    );
    assert_eq!(book.take_image_request(later()), None);
    let behind = message(PeriodicImage, 102, &bids, &asks);
    assert_eq!(book.apply(behind), WindowedStep::Hold);
    delta(book.apply(message(Delta, 104, &[(1_000.0, 2.0)], &[])));

    // The stop's own reply settles the state, and the thin side refills.
    book.apply(message(ImagesStopped, 0, &[], &[]));
    assert_eq!(book.take_image_request(later()), Some(true));
}

/// A side that keeps thinning asks for images once, not at every refill, and
/// they keep it full in the meantime.
#[test]
fn images_stay_on_while_a_side_keeps_thinning() {
    let mut book = full_window();
    let bids = ladder(1_000.0, -1.0, 100);
    let gone: Vec<_> = (0..76).map(|i| (1_001.0 + f64::from(i), 0.0)).collect();
    let back: Vec<_> = gone.iter().map(|&(price, _)| (price, 1.0)).collect();
    let refill = |seq| message(PeriodicImage, seq, &bids, &ladder(1_077.0, 1.0, 100));
    delta(book.apply(message(Delta, 101, &[], &gone)));
    assert_eq!(book.take_image_request(later()), Some(true));
    // The hold runs from the first image, however long that takes.
    let start = later() + MIN_IMAGES_ON * 5;
    let mut seq = 101;
    for second in 0..30 {
        let now = start + Duration::from_secs(second);
        assert_eq!(book.apply(refill(seq)), WindowedStep::Hold);
        assert_eq!(
            book.take_image_request(now),
            None,
            "refilled after {second} s"
        );
        delta(book.apply(message(Delta, seq + 1, &[], &back)));
        assert_eq!(book.take_image_request(now), None);
        delta(book.apply(message(Delta, seq + 2, &[], &gone)));
        assert_eq!(
            book.take_image_request(now),
            None,
            "thin, with images still on"
        );
        seq += 2;
    }
    assert_eq!(book.apply(refill(seq)), WindowedStep::Hold);
    assert_eq!(book.take_image_request(start + MIN_IMAGES_ON), Some(false));
}

/// New orders alone can take a side back over the refill level. Images stay on
/// until one has filled the book, or it would soon be thin again.
#[test]
fn images_stay_on_until_one_fills_the_book() {
    let mut book = full_window();
    let bids = ladder(1_000.0, -1.0, 100);
    let gone: Vec<_> = (0..76).map(|i| (1_001.0 + f64::from(i), 0.0)).collect();
    delta(book.apply(message(Delta, 101, &[], &gone)));
    assert_eq!(book.take_image_request(later()), Some(true));
    delta(book.apply(message(Delta, 102, &[], &[(1_076.0, 1.0)])));
    let asks = ladder(1_076.0, 1.0, 100);
    // From before the deltas buffered, so it cannot be used.
    assert_eq!(
        book.apply(message(SubscribeImage, 100, &bids, &asks)),
        WindowedStep::Hold
    );
    for _ in 0..3 {
        assert_eq!(
            book.take_image_request(later()),
            None,
            "25 left, none to spare"
        );
    }
    assert_eq!(
        book.apply(message(PeriodicImage, 102, &bids, &asks)),
        WindowedStep::Hold
    );
    assert_eq!(book.take_image_request(later()), Some(false));
}

/// The book is reset when a connection is lost, which can be a minute before
/// the next one subscribes. That wait does not count toward the hold.
#[test]
fn the_wait_for_a_new_connection_does_not_count_as_images_on() {
    let mut book = full_window();
    book.reset();
    book.apply(message(Delta, 200, &[], &[]));
    let connected = later() + MIN_IMAGES_ON * 2;
    assert!(matches!(
        book.apply(image(PeriodicImage, 200)),
        WindowedStep::Image(_)
    ));
    assert_eq!(book.take_image_request(connected), None);
    assert_eq!(book.take_image_request(connected + MIN_IMAGES_ON / 2), None);
    assert_eq!(
        book.take_image_request(connected + MIN_IMAGES_ON),
        Some(false)
    );
}

/// An image sent before a stop can arrive after its reply. The next thin side
/// still asks for images, rather than waiting on a channel that is off.
#[test]
fn an_image_after_a_stop_does_not_count_as_a_start() {
    let mut book = full_window();
    let late = message(
        PeriodicImage,
        100,
        &ladder(1_000.0, -1.0, 100),
        &ladder(1_001.0, 1.0, 100),
    );
    assert_eq!(book.apply(late), WindowedStep::Hold);
    let gone: Vec<_> = (0..76).map(|i| (1_001.0 + f64::from(i), 0.0)).collect();
    delta(book.apply(message(Delta, 101, &[], &gone)));
    assert_eq!(book.take_image_request(later()), Some(true));
}
