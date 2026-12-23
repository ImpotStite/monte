use crate::{
    process::{
        SampleTableCsvHandler, SignalSamplingProcess, apply_packet_to_sampling,
        finish_packet_sampling, sampling_event_loop_clock_config,
    },
    trace::{packet_exchanges, packet_instruments, trace_end_of_packet_update},
    util::init_ns_from_config,
};
use monte_config::SignalSamplingConfig;
use monte_core::{InstrumentId, Side, SignalId, Timestamp};
use monte_engine::{
    BookSnapshot, KuruTradeOrderUpdate, MarketDataEngine, MarketDataPacket, MarketDataUpdate,
    VenueEventLoop,
};
use monte_feed::{BookOrder, BookUpdate, FeedBookLevel, OrderBookUpdate, TradeUpdate};
use monte_signals::SignalRegistry;
use std::collections::BTreeSet;

/// Without `init_ts`, warmup starts ten seconds before `start_ts`, or at zero
/// when that would be negative; an explicit `init_ts` is used as given.
#[test]
fn init_ts_defaults_to_ten_seconds_before_start_ts() {
    for (init_ts, start_ts, expected) in [
        (None, 20_000_000_000_u64, 10_000_000_000_u64),
        (None, 5_000_000_000, 0),
        (Some(123_u64), 20_000_000_000, 123),
    ] {
        let init = init_ts.map_or(String::new(), |init| format!(r#""init_ts": {init},"#));
        let json = format!(
            r#"{{
              "samplers": [],
              "signals": [],
              "output_signals": [],
              "feeds": [],
              {init}
              "start_ts": {start_ts},
              "end_ts": 30000000000,
              "output_format": "csv"
            }}"#
        );
        let config = SignalSamplingConfig::from_json(&json).unwrap();

        assert_eq!(
            init_ns_from_config(&config, start_ts).unwrap(),
            expected,
            "init_ts {init_ts:?}, start_ts {start_ts}"
        );
    }
}

#[test]
fn trade_sampler_snapshots_signals_at_packet_end_by_default() {
    let json = r#"{
          "samplers": [
            {
              "id": "TradeSampler:any",
              "type": "TradeSampler",
              "instrument": "KURU1.MONUSDC"
            }
          ],
          "signals": [
            {
              "id": "TradeAttrImpulse:signed",
              "type": "TradeAttrImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "signed_quantity"
            }
          ],
          "output_signals": ["TradeAttrImpulse:signed"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 1000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();

    apply_packet_to_sampling(
        MarketDataPacket::new(vec![
            MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(100, Side::Buy, 1.0, 7.0),
            ),
            MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(100, Side::Sell, 1.0, 3.0),
            ),
        ]),
        &mut market_data,
        &mut signal_sampling,
    );
    finish_packet_sampling(100, &mut market_data, &mut signal_sampling);

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,TradeSampler:any,trade_signed_quantity\n100,1,-3\n"
    );
}

#[test]
fn trade_sampler_intra_packet_snapshots_signals_at_callback_time() {
    let json = r#"{
          "samplers": [
            {
              "id": "TradeSampler:any",
              "type": "TradeSampler",
              "instrument": "KURU1.MONUSDC",
              "intra_packet": true
            }
          ],
          "signals": [
            {
              "id": "TradeAttrImpulse:signed",
              "type": "TradeAttrImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "signed_quantity"
            }
          ],
          "output_signals": ["TradeAttrImpulse:signed"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 1000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();

    apply_packet_to_sampling(
        MarketDataPacket::new(vec![
            MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(100, Side::Buy, 1.0, 7.0),
            ),
            MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(100, Side::Sell, 1.0, 3.0),
            ),
        ]),
        &mut market_data,
        &mut signal_sampling,
    );

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,TradeSampler:any,trade_signed_quantity\n100,1,7\n100,1,-3\n"
    );
}

#[test]
fn impulse_sampler_coalesces_with_trade_sampler_rows() {
    let json = r#"{
          "samplers": [
            {
              "id": "TradeSampler:any",
              "type": "TradeSampler",
              "instrument": "KURU1.MONUSDC",
              "intra_packet": true
            },
            {
              "id": "ImpulseSampler:signed",
              "type": "ImpulseSampler",
              "input_signal": "TradeAttrImpulse:signed"
            }
          ],
          "signals": [
            {
              "id": "TradeAttrImpulse:signed",
              "type": "TradeAttrImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "signed_quantity"
            }
          ],
          "output_signals": ["TradeAttrImpulse:signed"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 1000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();

    apply_packet_to_sampling(
        MarketDataPacket::trade_update("KURU1.MONUSDC", TradeUpdate::new(100, Side::Buy, 1.0, 7.0)),
        &mut market_data,
        &mut signal_sampling,
    );
    apply_packet_to_sampling(
        MarketDataPacket::trade_update("KURU1.MONUSDC", TradeUpdate::new(101, Side::Buy, 1.5, 7.0)),
        &mut market_data,
        &mut signal_sampling,
    );

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,TradeSampler:any,ImpulseSampler:signed,trade_signed_quantity\n100,1,1,7\n101,1,1,7\n"
    );
}

#[test]
fn trade_sampler_can_sample_once_at_end_of_packet_by_default() {
    let json = r#"{
          "samplers": [
            {
              "id": "TradeSampler:eop",
              "type": "TradeSampler",
              "instrument": "KURU1.MONUSDC",
              "min_quantity": 10
            }
          ],
          "signals": [
            {
              "id": "TradePacketAccumulatorImpulse:signed",
              "type": "TradePacketAccumulatorImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "signed_quantity"
            }
          ],
          "output_signals": ["TradePacketAccumulatorImpulse:signed"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 1000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();

    apply_packet_to_sampling(
        MarketDataPacket::new(vec![
            MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(100, Side::Buy, 1.0, 7.0),
            ),
            MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(100, Side::Sell, 1.0, 3.0),
            ),
        ]),
        &mut market_data,
        &mut signal_sampling,
    );
    signal_sampling.on_end_of_packet(100, &market_data);
    market_data.on_after_packet();

    apply_packet_to_sampling(
        MarketDataPacket::new(vec![
            MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(101, Side::Buy, 1.0, 4.0),
            ),
            MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(101, Side::Sell, 1.0, 5.0),
            ),
        ]),
        &mut market_data,
        &mut signal_sampling,
    );
    signal_sampling.on_end_of_packet(101, &market_data);
    market_data.on_after_packet();

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,TradeSampler:eop,trade_packet_signed_quantity\n100,1,4\n"
    );
}

#[test]
fn end_of_packet_trace_update_lists_packet_exchanges() {
    let packet = MarketDataPacket::new(vec![
        MarketDataUpdate::trade_update("KURU1.MONUSDC", TradeUpdate::new(100, Side::Buy, 1.0, 7.0)),
        MarketDataUpdate::trade_update(
            "COINBASE.MONUSD",
            TradeUpdate::new(100, Side::Sell, 1.0, 3.0),
        ),
        MarketDataUpdate::book_update(
            "KURU1.MONUSDC",
            BookUpdate::new(100, Side::Buy, 1.0, 0.0, 2.0),
        ),
    ]);

    let update = trace_end_of_packet_update(packet_exchanges(&packet), packet_instruments(&packet));

    assert_eq!(update.update_type, "end_of_packet");
    assert_eq!(update.instrument, None);
    assert_eq!(update.source_event_type, None);
    assert_eq!(
        update.packet_exchanges,
        Some(vec!["COINBASE".to_owned(), "KURU1".to_owned()])
    );
    assert_eq!(
        update.packet_instruments,
        Some(vec![
            "COINBASE.MONUSD".to_owned(),
            "KURU1.MONUSDC".to_owned()
        ])
    );
}

#[test]
fn time_clock_trace_drives_ema_before_cleanup() {
    let json = r#"{
          "samplers": [],
          "signals": [
            {"id": "Constant:input", "type": "Constant", "value": 10.0},
            {"id": "Constant:length", "type": "Constant", "value": 3.0},
            {"id": "TimeClock:1s", "type": "TimeClock", "interval_seconds": 1.0},
            {
              "id": "EMA:clocked",
              "type": "EMA",
              "input": "Constant:input",
              "clock": "TimeClock:1s",
              "length": "Constant:length"
            }
          ],
          "output_signals": ["TimeClock:1s", "EMA:clocked"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 3000000000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let timestamp_ns = 1_000_000_000;
    let mut notifications = market_data.on_time_clock(timestamp_ns, &[1_000_000_000]);
    notifications.extend(market_data.on_before_end_of_packet());

    let ema = market_data
        .signal_snapshot(&SignalId::from("EMA:clocked"))
        .unwrap();
    assert!(ema.is_valid);
    assert_eq!(ema.value.as_f64(), Some(10.0));
    assert!(
        notifications
            .iter()
            .any(|notification| notification.id == SignalId::from("EMA:clocked"))
    );

    let mut cleanup_notifications = market_data.on_time_clock_cleanup();
    cleanup_notifications.extend(market_data.on_after_packet());

    let clock = market_data
        .signal_snapshot(&SignalId::from("TimeClock:1s"))
        .unwrap();
    assert!(clock.is_valid);
    assert_eq!(clock.value.as_f64(), Some(0.0));
    let ema = market_data
        .signal_snapshot(&SignalId::from("EMA:clocked"))
        .unwrap();
    assert!(ema.is_valid);
    assert_eq!(ema.value.as_f64(), Some(10.0));
}

fn sample_two_book_snapshots(intra_packet: bool) -> String {
    let mut json = serde_json::json!({
      "samplers": [
        {
          "id": "BookSampler:any",
          "type": "BookSampler",
          "instrument": "KURU1.MONUSDC"
        }
      ],
      "signals": [
        {
          "id": "Midpoint:mid",
          "type": "Midpoint",
          "instrument": "KURU1.MONUSDC"
        }
      ],
      "output_signals": ["Midpoint:mid"],
      "feeds": [{ "instrument": "KURU1.MONUSDC" }],
      "start_ts": 0,
      "end_ts": 1000,
      "output_format": "csv"
    });
    if intra_packet {
        json["samplers"][0]["intra_packet"] = true.into();
    }
    let config = SignalSamplingConfig::from_json(&json.to_string()).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();

    apply_packet_to_sampling(
        MarketDataPacket::new(vec![
            MarketDataUpdate::book_snapshot(BookSnapshot::new(
                100,
                "KURU1.MONUSDC",
                vec![FeedBookLevel::aggregate(10.0, 1.0)],
                vec![FeedBookLevel::aggregate(12.0, 1.0)],
            )),
            MarketDataUpdate::book_snapshot(BookSnapshot::new(
                100,
                "KURU1.MONUSDC",
                vec![FeedBookLevel::aggregate(20.0, 1.0)],
                vec![FeedBookLevel::aggregate(22.0, 1.0)],
            )),
        ]),
        &mut market_data,
        &mut signal_sampling,
    );
    finish_packet_sampling(100, &mut market_data, &mut signal_sampling);
    signal_sampling.to_csv()
}

#[test]
fn book_sampler_snapshots_signals_at_packet_end_by_default() {
    assert_eq!(
        sample_two_book_snapshots(false),
        "timestamp,BookSampler:any,Midpoint:mid\n100,1,21\n"
    );
}

#[test]
fn book_sampler_intra_packet_snapshots_signals_at_callback_time() {
    assert_eq!(
        sample_two_book_snapshots(true),
        "timestamp,BookSampler:any,Midpoint:mid\n100,1,11\n100,1,21\n"
    );
}

#[test]
fn book_sampler_samples_price_for_resting_quantity_signals() {
    let json = r#"{
          "samplers": [
            {
              "id": "BookSampler:any",
              "type": "BookSampler",
              "instrument": "KURU1.MONUSDC"
            }
          ],
          "signals": [
            {
              "id": "PriceForRestingQuantity:bid_l2",
              "type": "PriceForRestingQuantity",
              "instrument": "KURU1.MONUSDC",
              "metric": "bid",
              "levels": 2,
              "max_depth_bps": 10000
            },
            {
              "id": "PriceForRestingQuantity:ask_l2",
              "type": "PriceForRestingQuantity",
              "instrument": "KURU1.MONUSDC",
              "metric": "ask",
              "levels": 2,
              "max_depth_bps": 10000
            },
            {
              "id": "PriceForRestingQuantity:mean_l2",
              "type": "PriceForRestingQuantity",
              "instrument": "KURU1.MONUSDC",
              "levels": 2,
              "max_depth_bps": 10000
            },
            {
              "id": "PriceForRestingQuantity:ask_l1",
              "type": "PriceForRestingQuantity",
              "instrument": "KURU1.MONUSDC",
              "metric": "ask",
              "max_depth_bps": 10000
            }
          ],
          "output_signals": [
            "PriceForRestingQuantity:bid_l2",
            "PriceForRestingQuantity:ask_l2",
            "PriceForRestingQuantity:mean_l2",
            "PriceForRestingQuantity:ask_l1"
          ],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 1000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();

    apply_packet_to_sampling(
        MarketDataPacket::book_snapshot(BookSnapshot::new(
            100,
            "KURU1.MONUSDC",
            vec![
                FeedBookLevel::aggregate(9.0, 5.0),
                FeedBookLevel::aggregate(8.0, 3.0),
            ],
            vec![
                FeedBookLevel::aggregate(10.0, 2.0),
                FeedBookLevel::aggregate(11.0, 6.0),
            ],
        )),
        &mut market_data,
        &mut signal_sampling,
    );
    finish_packet_sampling(100, &mut market_data, &mut signal_sampling);

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,BookSampler:any,PriceForRestingQuantity:bid_l2,PriceForRestingQuantity:ask_l2,PriceForRestingQuantity:mean_l2,PriceForRestingQuantity:ask_l1\n100,1,8.625,10.75,9.6875,10.6\n"
    );
}

#[test]
fn trade_order_update_samples_once_after_all_emitted_cycles() {
    let json = r#"{
          "samplers": [
            {
              "id": "BookSampler:any",
              "type": "BookSampler",
              "instrument": "KURU1.MONUSDC",
              "intra_packet": true
            },
            {
              "id": "TradeSampler:any",
              "type": "TradeSampler",
              "instrument": "KURU1.MONUSDC",
              "intra_packet": true
            }
          ],
          "signals": [
            {
              "id": "BookField:bid_quantity",
              "type": "BookField",
              "instrument": "KURU1.MONUSDC",
              "side": "bid",
              "field": "quantity",
              "level": 0
            },
            {
              "id": "TradeAttrImpulse:signed",
              "type": "TradeAttrImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "signed_quantity"
            }
          ],
          "output_signals": ["BookField:bid_quantity", "TradeAttrImpulse:signed"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 1000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();

    apply_packet_to_sampling(
        MarketDataPacket::new(vec![MarketDataUpdate::kuru_trade_order(
            "KURU1.MONUSDC",
            KuruTradeOrderUpdate {
                order_book_update: OrderBookUpdate::new(
                    BookUpdate::new(100, Side::Buy, 10.0, 0.0, 2.0),
                    "order-1",
                    2.0,
                ),
                trade_update: TradeUpdate::new(100, Side::Buy, 10.0, 2.0),
                order_id: 1,
                maker: "maker".to_owned(),
                taker: "taker".to_owned(),
                maker_side: Side::Sell,
                taker_side: Side::Buy,
                price_raw: "10".to_owned(),
                price: 10.0,
                filled_size_raw: "2".to_owned(),
                filled_size: 2.0,
                remaining_size_raw: "0".to_owned(),
                remaining_size: 0.0,
                notional: 20.0,
            },
        )]),
        &mut market_data,
        &mut signal_sampling,
    );

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,BookSampler:any,TradeSampler:any,best_bid_quantity_0,trade_signed_quantity\n100,1,1,2,2\n"
    );
}

/// A trade on an order-keyed venue proves the resting orders that cross its
/// price stale. Their removal reaches the feed as a synthetic book cycle after
/// the trade, which every book sampler counts as a book change.
#[test]
fn book_samplers_on_a_trade_that_removes_stale_orders() {
    let json = r#"{
          "samplers": [
            {
              "id": "BookSampler:any",
              "type": "BookSampler",
              "instrument": "KURU1.MONUSDC"
            },
            {
              "id": "BookSampler:bbo",
              "type": "BookSampler",
              "instrument": "KURU1.MONUSDC",
              "bbo_quantity_only": true
            }
          ],
          "signals": [
            {
              "id": "BookField:bid_price",
              "type": "BookField",
              "instrument": "KURU1.MONUSDC",
              "side": "bid",
              "field": "price",
              "level": 0
            }
          ],
          "output_signals": ["BookField:bid_price"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 1000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();

    apply_packet_to_sampling(
        MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
            100,
            "KURU1.MONUSDC",
            vec![FeedBookLevel::new(10.0, vec![BookOrder::new("bid-1", 2.0)])],
            vec![FeedBookLevel::new(12.0, vec![BookOrder::new("ask-1", 1.0)])],
        ))]),
        &mut market_data,
        &mut signal_sampling,
    );
    finish_packet_sampling(100, &mut market_data, &mut signal_sampling);

    // A sell at 9 would have filled the bid at 10, so that bid is stale.
    apply_packet_to_sampling(
        MarketDataPacket::trade_update(
            "KURU1.MONUSDC",
            TradeUpdate::new(200, Side::Sell, 9.0, 1.0),
        ),
        &mut market_data,
        &mut signal_sampling,
    );
    finish_packet_sampling(200, &mut market_data, &mut signal_sampling);

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,BookSampler:any,BookSampler:bbo,best_bid_price_0\n100,1,1,10\n200,1,1,\n"
    );
}

#[test]
fn eop_signal_sampler_samples_before_impulse_reset() {
    let (mut market_data, mut signal_sampling) =
        eop_sampling("absolute", "EOPSignalSampler:absolute");

    apply_trade_packet(&mut market_data, &mut signal_sampling, 100, Side::Buy, 7.0);
    market_data.on_after_packet();

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,EOPSignalSampler:absolute,trade_signed_quantity\n100,1,7\n"
    );
}

#[test]
fn eop_signal_sampler_relative_mode_uses_last_fired_value() {
    let (mut market_data, mut signal_sampling) =
        eop_sampling("relative", "EOPSignalSampler:relative");

    apply_trade_packet(&mut market_data, &mut signal_sampling, 100, Side::Buy, 7.0);
    market_data.on_after_packet();
    apply_trade_packet(&mut market_data, &mut signal_sampling, 101, Side::Buy, 9.0);
    market_data.on_after_packet();
    apply_trade_packet(
        &mut market_data,
        &mut signal_sampling,
        102,
        Side::Sell,
        10.0,
    );
    market_data.on_after_packet();

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,EOPSignalSampler:relative,trade_signed_quantity\n100,1,7\n102,1,-10\n"
    );
}

#[test]
fn clock_sampler_injects_rows_at_absolute_intervals() {
    let json = r#"{
          "samplers": [
            {
              "id": "ClockSampler:1s",
              "type": "ClockSampler",
              "interval_ms": 1000
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 3000000000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 3_000_000_000).unwrap();

    run_sampling_packets_with_event_loop(
        &config,
        &mut market_data,
        &mut signal_sampling,
        0,
        3_000_000_000,
        vec![
            trade_packet(100, Side::Buy, 1.0),
            trade_packet(500, Side::Buy, 1.0),
            trade_packet(1_000_000_000, Side::Buy, 1.0),
            trade_packet(1_500_000_000, Side::Buy, 1.0),
            trade_packet(2_000_000_000, Side::Buy, 1.0),
        ],
    );

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,ClockSampler:1s\n1000000000,1\n2000000000,1\n"
    );
}

#[test]
fn clock_sampler_injects_rows_when_no_packets_arrive() {
    let json = r#"{
          "samplers": [
            {
              "id": "ClockSampler:1s",
              "type": "ClockSampler",
              "interval_ms": 1000
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 500000000,
          "end_ts": 3000000000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling =
        SignalSamplingProcess::new(&config, 500_000_000, 3_000_000_000).unwrap();

    run_sampling_packets_with_event_loop(
        &config,
        &mut market_data,
        &mut signal_sampling,
        500_000_000,
        3_000_000_000,
        Vec::new(),
    );

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,ClockSampler:1s\n1000000000,1\n2000000000,1\n"
    );
}

#[test]
fn time_clock_drives_signals_on_clock_rows() {
    let json = r#"{
          "samplers": [
            {
              "id": "ClockSampler:1s",
              "type": "ClockSampler",
              "interval_ms": 1000
            }
          ],
          "signals": [
            {"id": "Constant:input", "type": "Constant", "value": 10.0},
            {"id": "Constant:length", "type": "Constant", "value": 3.0},
            {"id": "TimeClock:1s", "type": "TimeClock", "interval_seconds": 1.0},
            {
              "id": "EMA:clocked",
              "type": "EMA",
              "input": "Constant:input",
              "clock": "TimeClock:1s",
              "length": "Constant:length"
            }
          ],
          "output_signals": ["TimeClock:1s", "EMA:clocked"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 3000000000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 3_000_000_000).unwrap();

    run_sampling_packets_with_event_loop(
        &config,
        &mut market_data,
        &mut signal_sampling,
        0,
        3_000_000_000,
        Vec::new(),
    );

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,ClockSampler:1s,TimeClock:1s,EMA:clocked\n1000000000,1,1,10\n2000000000,1,1,10\n"
    );
}

#[test]
fn time_clock_ticks_run_packet_end_signals_before_sampling() {
    let json = r#"{
          "samplers": [
            {
              "id": "ClockSampler:500ms",
              "type": "ClockSampler",
              "interval_ms": 500
            }
          ],
          "signals": [
            {"id": "TimeClock:1s", "type": "TimeClock", "interval_seconds": 1.0},
            {
              "id": "Accumulator:clock_count",
              "type": "Accumulator",
              "input_signal": "TimeClock:1s",
              "snap_signal": "TimeClock:1s"
            }
          ],
          "output_signals": ["TimeClock:1s", "Accumulator:clock_count"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 3000000000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 3_000_000_000).unwrap();

    run_sampling_packets_with_event_loop(
        &config,
        &mut market_data,
        &mut signal_sampling,
        0,
        3_000_000_000,
        Vec::new(),
    );

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,ClockSampler:500ms,TimeClock:1s,Accumulator:clock_count\n500000000,1,0,0\n1000000000,1,1,1\n1500000000,1,0,1\n2000000000,1,1,2\n2500000000,1,0,2\n"
    );
}

fn eop_sampling(mode: &str, sampler_id: &str) -> (MarketDataEngine, SignalSamplingProcess) {
    let json = format!(
        r#"{{
              "samplers": [
                {{
                  "id": "{sampler_id}",
                  "type": "EOPSignalSampler",
                  "input_signal": "TradeAttrImpulse:signed",
                  "threshold": "Constant:threshold",
                  "mode": "{mode}"
                }}
              ],
              "signals": [
                {{
                  "id": "TradeAttrImpulse:signed",
                  "type": "TradeAttrImpulse",
                  "instrument": "KURU1.MONUSDC",
                  "attr": "signed_quantity"
                }},
                {{
                  "id": "Constant:threshold",
                  "type": "Constant",
                  "value": 5.0
                }}
              ],
              "output_signals": ["TradeAttrImpulse:signed"],
              "feeds": [{{ "instrument": "KURU1.MONUSDC" }}],
              "start_ts": 0,
              "end_ts": 1000,
              "output_format": "csv"
            }}"#
    );
    let config = SignalSamplingConfig::from_json(&json).unwrap();
    let market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let signal_sampling = SignalSamplingProcess::new(&config, 0, 1000).unwrap();
    (market_data, signal_sampling)
}

fn apply_trade_packet(
    market_data: &mut MarketDataEngine,
    signal_sampling: &mut SignalSamplingProcess,
    timestamp_ns: Timestamp,
    side: Side,
    size: f64,
) {
    let packet = MarketDataPacket::trade_update(
        "KURU1.MONUSDC",
        TradeUpdate::new(timestamp_ns, side, 1.0, size),
    );
    apply_packet_to_sampling(packet, market_data, signal_sampling);
    market_data.on_before_end_of_packet();
    signal_sampling.on_end_of_packet(timestamp_ns, market_data);
}

fn run_sampling_packets_with_event_loop(
    config: &SignalSamplingConfig,
    market_data: &mut MarketDataEngine,
    signal_sampling: &mut SignalSamplingProcess,
    start_ns: Timestamp,
    end_ns: Timestamp,
    packets: Vec<MarketDataPacket>,
) {
    let mut event_loop = VenueEventLoop::new(
        start_ns,
        end_ns,
        sampling_event_loop_clock_config(config, start_ns).unwrap(),
    )
    .unwrap();
    {
        let mut handler = SampleTableCsvHandler {
            market_data,
            signal_sampling,
            writer: None,
        };
        event_loop.run_replay(packets, &mut handler).unwrap();
    }
    signal_sampling.fulfill_remaining_time_lookaheads(market_data);
}

fn trade_packet(timestamp_ns: Timestamp, side: Side, size: f64) -> MarketDataPacket {
    MarketDataPacket::trade_update(
        "KURU1.MONUSDC",
        TradeUpdate::new(timestamp_ns, side, 1.0, size),
    )
}

/// `EndSampler` writes exactly one row, at `end_ts`, after the last packet.
/// With an `Aggregate` whose `start_ns` is the window start, that row holds
/// the window's total and leaves out a packet from before it.
#[test]
fn end_sampler_writes_one_row_at_end_ts_with_the_window_aggregate() {
    let json = r#"{
          "samplers": [{ "id": "EndSampler:end", "type": "EndSampler" }],
          "signals": [
            {
              "id": "TradePacketAccumulatorImpulse:quantity",
              "type": "TradePacketAccumulatorImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "quantity"
            },
            {
              "id": "Aggregate:volume",
              "type": "Aggregate",
              "input_signal": "TradePacketAccumulatorImpulse:quantity",
              "mode": "sum",
              "start_ns": 100
            },
            { "id": "Now:now", "type": "Now" }
          ],
          "output_signals": ["Aggregate:volume", "Now:now"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 100,
          "end_ts": 1000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 100, 1000).unwrap();

    for (timestamp_ns, size) in [(50, 100.0), (100, 7.0), (900, 3.0)] {
        apply_packet_to_sampling(
            MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(timestamp_ns, Side::Buy, 1.0, size),
            )]),
            &mut market_data,
            &mut signal_sampling,
        );
        finish_packet_sampling(timestamp_ns, &mut market_data, &mut signal_sampling);
    }
    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,EndSampler:end,Aggregate:volume,Now:now\n"
    );

    signal_sampling.sample_end(&mut market_data);

    assert_eq!(
        signal_sampling.to_csv(),
        "timestamp,EndSampler:end,Aggregate:volume,Now:now\n1000,1,10,1000\n"
    );
}

#[test]
fn numbers_keep_fifteen_significant_digits_without_arithmetic_noise() {
    use crate::formatting::format_signal_value;
    use monte_signals::SignalValue;
    let cases = [
        (1582.2599999999998, "1582.26"),
        (0.1 + 0.2, "0.3"),
        (0.026281519089251755, "0.0262815190892518"),
        (0.009123456789, "0.009123456789"),
        (1_234_567_890.123456, "1234567890.12346"),
        (277.0, "277"),
        (1e-9, "0.000000001"),
        (-0.002502932825735304, "-0.0025029328257353"),
        (0.0, "0"),
        (f64::NAN, "NaN"),
        (f64::INFINITY, "inf"),
    ];
    for (value, expected) in cases {
        assert_eq!(
            format_signal_value(&SignalValue::Number(value)),
            expected,
            "{value:?}"
        );
    }
}

#[test]
fn volume_lookahead_handles_multiple_thresholds_non_positive_qty_and_rebasing() {
    let json = r#"{
          "samplers": [
            {
              "id": "TradeSampler:any",
              "type": "TradeSampler",
              "instrument": "KURU1.MONUSDC"
            }
          ],
          "signals": [
            {
              "id": "TradeAttrImpulse:price",
              "type": "TradeAttrImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "price"
            }
          ],
          "lookaheads": [
            {
              "id": "VolumeLookahead:small",
              "type": "VolumeLookahead",
              "signal": "TradeAttrImpulse:price",
              "instrument": "KURU1.MONUSDC",
              "volume": 1.0
            },
            {
              "id": "VolumeLookahead:large",
              "type": "VolumeLookahead",
              "signal": "TradeAttrImpulse:price",
              "instrument": "KURU1.MONUSDC",
              "volume": 10000000.0
            }
          ],
          "output_signals": ["TradeAttrImpulse:price"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 10000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 10000).unwrap();

    // Row 0 at ts=100 opens both VolumeLookahead:small (1.0) and VolumeLookahead:large (1e7).
    // Trade at ts=200 (size=5e6) fulfills VolumeLookahead:small (1.0) with price=20.0 and triggers
    // rebasing because cumulative_volume (5e6) >= min_threshold (1.0) * 1e6 while
    // VolumeLookahead:large is still pending (remaining 5e6).
    // Non-positive / NaN sizes at ts=250 must be ignored.
    // Trade at ts=300 (size=0.5) must NOT prematurely fulfill ts=200's VolumeLookahead:small (1.0).
    // Trade at ts=400 (size=0.5) fulfills ts=200's VolumeLookahead:small with price=40.0.
    // Trade at ts=500 (size=5e6) fulfills row 0's VolumeLookahead:large (remaining 5e6 -> 5e6 + 1.0 >= 5e6).
    let trades = [
        (100, 10.0, 1.0),
        (200, 20.0, 5_000_000.0),
        (250, 25.0, 0.0),
        (260, 26.0, -5.0),
        (270, 27.0, f64::NAN),
        (300, 30.0, 0.5),
        (400, 40.0, 0.5),
        (500, 50.0, 5_000_000.0),
    ];
    for (ts, price, size) in trades {
        apply_packet_to_sampling(
            MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(ts, Side::Buy, price, size),
            )]),
            &mut market_data,
            &mut signal_sampling,
        );
        finish_packet_sampling(ts, &mut market_data, &mut signal_sampling);
    }

    let csv = signal_sampling.to_csv();
    let lines: Vec<&str> = csv.lines().collect();
    assert_eq!(
        lines[0],
        "timestamp,TradeSampler:any,trade_price,VolumeLookahead:small,VolumeLookahead:large"
    );
    // Row 0 (ts=100): VolumeLookahead:small fulfilled at ts=200 (price=20), VolumeLookahead:large at ts=500 (price=50).
    assert_eq!(lines[1], "100,1,10,20,50");
    // Row 1 (ts=200): VolumeLookahead:small fulfilled at ts=400 (price=40, NOT prematurely at ts=300).
    assert_eq!(lines[2], "200,1,20,40,");
}

#[test]
fn signal_lookahead_min_heap_handles_out_of_order_and_equal_targets_with_streaming() {
    let json = r#"{
          "samplers": [
            {
              "id": "TradeSampler:any",
              "type": "TradeSampler",
              "instrument": "KURU1.MONUSDC"
            }
          ],
          "signals": [
            {
              "id": "TradeAttrImpulse:price",
              "type": "TradeAttrImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "price"
            },
            {
              "id": "TradeAttrImpulse:qty",
              "type": "TradeAttrImpulse",
              "instrument": "KURU1.MONUSDC",
              "attr": "quantity"
            }
          ],
          "lookaheads": [
            {
              "id": "SignalLookahead:sig_la",
              "type": "SignalLookahead",
              "observation_signal": "TradeAttrImpulse:price",
              "clock_signal": "TradeAttrImpulse:price",
              "threshold_signal": "TradeAttrImpulse:qty"
            }
          ],
          "output_signals": ["TradeAttrImpulse:price"],
          "feeds": [{ "instrument": "KURU1.MONUSDC" }],
          "start_ts": 0,
          "end_ts": 10000,
          "output_format": "csv"
        }"#;
    let config = SignalSamplingConfig::from_json(json).unwrap();
    let mut market_data = MarketDataEngine::from_signal_configs(
        &config.signals,
        BTreeSet::from([InstrumentId::from("KURU1.MONUSDC")]),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    let mut signal_sampling = SignalSamplingProcess::new(&config, 0, 10000).unwrap();

    // Row 0 (ts=100): price=10.0, qty=10.0 -> target=20.0.
    // Row 1 (ts=200): price=12.0, qty=3.0  -> target=15.0 (earlier target than Row 0).
    // Row 2 (ts=300): price=15.0, qty=5.0  -> fulfills Row 1 (15 >= 15), opens target=20.0 (ties Row 0).
    // Row 3 (ts=400): price=14.0, qty=10.0 -> non-monotonic dip, fulfills nothing, opens target=24.0.
    // Row 4 (ts=500): price=21.0, qty=1.0  -> fulfills both Row 0 and Row 2 (21 >= 20), opens target=22.0.
    for (ts, price, qty) in [
        (100, 10.0, 10.0),
        (200, 12.0, 3.0),
        (300, 15.0, 5.0),
        (400, 14.0, 10.0),
        (500, 21.0, 1.0),
    ] {
        apply_packet_to_sampling(
            MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
                "KURU1.MONUSDC",
                TradeUpdate::new(ts, Side::Buy, price, qty),
            )]),
            &mut market_data,
            &mut signal_sampling,
        );
        finish_packet_sampling(ts, &mut market_data, &mut signal_sampling);
    }

    // Stream with finished=false: Rows 0, 1, 2 are fulfilled and must flush; Row 3 (target=24) blocks Row 3 & 4.
    let mut streamed = Vec::new();
    signal_sampling.write_ready_csv(&mut streamed, false).unwrap();
    let streamed_str = String::from_utf8(streamed).unwrap();
    assert_eq!(
        streamed_str,
        concat!(
            "timestamp,TradeSampler:any,trade_price,SignalLookahead:sig_la\n",
            "100,1,10,21\n",
            "200,1,12,15\n",
            "300,1,15,21\n",
        )
    );
}
