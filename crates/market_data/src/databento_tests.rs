use super::*;
use crate::test_env::{
    replay_recent, segment_definition, segment_files, segment_rows, with_recorder_env,
};
use databento::dbn::{
    ErrorCode, ErrorMsg, Metadata, RecordRef, SymbolMappingMsg,
    encode::{DbnEncodable, EncodeRecord, dbn::Encoder},
};
use monte_core::Side;
use monte_engine::{MarketDataUpdatePayload, PublicTradeUpdate};
use monte_venues::databento::MarketDefinition;
use serde_json::{Value as JsonValue, json};
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn mapping(raw_symbol: &str, instrument_id: u32) -> SymbolMappingMsg {
    SymbolMappingMsg::new(
        instrument_id,
        0,
        SType::RawSymbol,
        raw_symbol,
        SType::RawSymbol,
        raw_symbol,
        0,
        u64::MAX,
    )
    .unwrap()
}

/// The live session maps every symbol it resolved; one it could not resolve
/// ends the recorder, as does one still unmapped once the gateway has had
/// time to map it.
#[test]
fn every_symbol_must_be_mapped_by_the_live_session() {
    let mut check = SymbolCheck::new(["SPY", "QQQ"], "EQUS.MINI");
    check
        .on_record(&RecordRef::from(&mapping("SPY", 1)))
        .unwrap();
    assert!(!check.is_done());
    let error = check.ensure_mapped().unwrap_err();
    assert!(
        format!("{error:#}").contains("did not map raw symbols QQQ"),
        "{error:#}"
    );
    check
        .on_record(&RecordRef::from(&mapping("QQQ", 2)))
        .unwrap();
    assert!(check.is_done());
    check.ensure_mapped().unwrap();

    let mut check = SymbolCheck::new(["SPY", "NOPE"], "EQUS.MINI");
    let other_error = ErrorMsg::new(0, Some(ErrorCode::InternalError), "transient", false);
    check.on_record(&RecordRef::from(&other_error)).unwrap();
    let unresolved = ErrorMsg::new(
        0,
        Some(ErrorCode::SymbolResolutionFailed),
        "Failed to resolve symbol: NOPE",
        false,
    );
    let error = check.on_record(&RecordRef::from(&unresolved)).unwrap_err();
    assert!(
        format!("{error:#}").contains("Failed to resolve symbol: NOPE"),
        "{error:#}"
    );
}

fn with_symbols(
    name: &str,
    entries: &[JsonValue],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let mut all_vars = vec![
        ("DATABENTO_DATASET", None),
        ("MARKET_DATA_DATASET", None),
        ("DATABENTO_SCHEMA", None),
        ("MARKET_DATA_SCHEMA", None),
    ];
    all_vars.extend_from_slice(vars);
    with_recorder_env(name, entries, &all_vars, body);
}

#[test]
fn the_recorded_instruments_file_lists_raw_symbols_once() {
    let refused =
        |name: &str, entries: &[JsonValue], vars: &[(&str, Option<&str>)], expected: &str| {
            with_symbols(name, entries, vars, |_| {
                let error = Config::from_env().err().expect("refused");
                assert!(format!("{error:#}").contains(expected), "{error:#}");
            });
        };
    let spy = json!({"raw_symbol": "SPY"});
    refused(
        "databento_twice",
        &[spy.clone(), spy.clone()],
        &[],
        "listed twice",
    );
    refused(
        "databento_case",
        &[json!({"raw_symbol": "spy"})],
        &[],
        "invalid",
    );
    refused("databento_ids", &[json!("DB.EQUSM.SPY")], &[], "invalid");
    refused(
        "databento_dataset",
        std::slice::from_ref(&spy),
        &[("DATABENTO_DATASET", Some("GLBX.MDP3"))],
        "not a US equity dataset",
    );
    with_symbols(
        "databento_ok",
        &[spy, json!({"raw_symbol": "BRK.B"})],
        &[],
        |_| {
            let config = Config::from_env().unwrap();
            assert_eq!(config.dataset, "EQUS.MINI");
            assert_eq!(config.namespace_dir, "equsm");
            assert!(
                config.data_dir.ends_with("db"),
                "{}",
                config.data_dir.display()
            );
            let symbols: Vec<&str> = config.markets.iter().map(|m| m.symbol.as_str()).collect();
            assert_eq!(symbols, ["EQUSM.SPY", "EQUSM.BRKB"]);
        },
    );
    with_symbols(
        "databento_nyse_cms_space",
        &[json!({"raw_symbol": "BRK B"})],
        &[("DATABENTO_DATASET", Some("XNYS.PILLAR"))],
        |_| {
            let config = Config::from_env().unwrap();
            assert_eq!(config.dataset, "XNYS.PILLAR");
            assert!(
                config.data_dir.ends_with("xnys"),
                "{}",
                config.data_dir.display()
            );
            assert_eq!(config.namespace_dir, "dbmbp10");
            assert_eq!(config.markets.len(), 1);
            assert_eq!(config.markets[0].raw_symbol, "BRK B");
            assert_eq!(config.markets[0].symbol, "DBMBP10.BRKB");
        },
    );
}

/// A DBN body of `records` for `schema`, as the historical API answers.
fn dbn_body<R: DbnEncodable>(schema: DbnSchema, records: &[R]) -> Vec<u8> {
    let metadata = Metadata::builder()
        .dataset("EQUS.MINI")
        .schema(Some(schema))
        .start(0)
        .stype_in(Some(SType::RawSymbol))
        .stype_out(SType::InstrumentId)
        .build();
    let mut body = Vec::new();
    let mut encoder = Encoder::new(&mut body, &metadata).unwrap();
    for record in records {
        encoder.encode_record(record).unwrap();
    }
    body
}

/// The one book a fake historical API serves, in the schema its
/// dataset offers.
#[derive(Clone)]
enum Book {
    Mbp1(Mbp1Msg),
    Cmbp1(Cmbp1Msg),
    Mbp10(Mbp10Msg),
    Mbo(Vec<MboMsg>),
}

/// A historical API answering a request for its book's schema with the book,
/// a request for the other book schema with Databento's refusal, and every
/// trades request with `trades`. Returns its URL.
async fn fake_historical(book: Book, trades: Vec<TradeMsg>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let book = book.clone();
            let trades = trades.clone();
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                loop {
                    let Some(body) = next_form(&mut stream, &mut buffer).await else {
                        return;
                    };
                    let is_mbp10 = body.contains("schema=mbp-10");
                    let is_mbp1 = !is_mbp10 && body.contains("schema=mbp-1");
                    let is_cmbp1 = body.contains("schema=cmbp-1");
                    let is_mbo = body.contains("schema=mbo");
                    let response = match (&book, is_mbp1, is_cmbp1, is_mbp10, is_mbo) {
                        (Book::Mbp1(book), true, _, _, _) => {
                            Ok(dbn_body(DbnSchema::Mbp1, std::slice::from_ref(book)))
                        }
                        (Book::Cmbp1(book), _, true, _, _) => {
                            Ok(dbn_body(DbnSchema::Cmbp1, std::slice::from_ref(book)))
                        }
                        (Book::Mbp10(book), _, _, true, _) => {
                            Ok(dbn_body(DbnSchema::Mbp10, std::slice::from_ref(book)))
                        }
                        (Book::Mbo(records), _, _, _, true) => {
                            Ok(dbn_body(DbnSchema::Mbo, records))
                        }
                        (_, false, false, false, false) => Ok(dbn_body(DbnSchema::Trades, &trades)),
                        _ => Err(br#"{"detail":{"case":"dataset_schema_not_supported"}}"#.to_vec()),
                    };
                    let (status, response) = match response {
                        Ok(body) => ("200 OK", body),
                        Err(body) => ("422 Unprocessable Entity", body),
                    };
                    let head = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/octet-stream\r\n\
                         content-length: {}\r\n\r\n",
                        response.len()
                    );
                    if stream.write_all(head.as_bytes()).await.is_err()
                        || stream.write_all(&response).await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    url
}

/// The body of the next request on a keep-alive connection.
async fn next_form(stream: &mut tokio::net::TcpStream, buffer: &mut Vec<u8>) -> Option<String> {
    loop {
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buffer[..end]).to_ascii_lowercase();
            let length: usize = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .map_or(0, |value| value.trim().parse().unwrap());
            if buffer.len() >= end + 4 + length {
                let body: Vec<u8> = buffer.drain(..end + 4 + length).skip(end + 4).collect();
                return Some(String::from_utf8_lossy(&body).into_owned());
            }
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

/// A backfill of a symbol no sidecar names writes its definition
/// into the segment, and the symbol replays by the name the rule gives it.
#[test]
fn a_backfill_carries_the_definition_and_replays_by_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = now_timestamp_ns().unwrap();
    let ts = u64::try_from(now - 90_000_000_000).unwrap();
    let mut book = Mbp1Msg::default();
    book.hd.ts_event = ts;
    book.ts_recv = ts;
    book.hd.instrument_id = 7;
    book.levels[0].bid_px = 101_500_000_000;
    book.levels[0].bid_sz = 300;
    book.levels[0].ask_px = 101_750_000_000;
    book.levels[0].ask_sz = 200;
    let historical_url = runtime.block_on(fake_historical(Book::Mbp1(book), Vec::new()));
    let start = (now - 120_000_000_000).to_string();
    let end = (now - 60_000_000_000).to_string();
    with_symbols(
        "databento_backfill",
        &[json!({"raw_symbol": "AAPL"})],
        &[
            ("DATABENTO_API_KEY", Some("db-test")),
            ("DATABENTO_HISTORICAL_URL", Some(historical_url.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
            ("DATABENTO_BACKFILL_CHUNK_SECONDS", None),
            ("BACKFILL_CHUNK_SECONDS", None),
            ("DATABENTO_BACKFILL_REQUEST_PAD_SECONDS", None),
            ("BACKFILL_REQUEST_PAD_SECONDS", None),
        ],
        |root| {
            runtime.block_on(run_backfill_from_env()).unwrap();
            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("db/equsm/events/AAPL"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            let rows = segment_rows(&files[0]);
            assert_eq!(definition.instrument, "DB.EQUSM.AAPL");
            assert_eq!(definition.dataset, "EQUS.MINI");
            assert_eq!(rows, 1, "the one book");

            let packets = replay_recent(&market_data, "DB.EQUSM.AAPL").unwrap();
            assert_eq!(packets.len(), 1, "the one book");
            let error = replay_recent(&market_data, "DB.EQUSM.NOPE").unwrap_err();
            assert!(
                format!("{error:#}").contains("no Databento market recorded under"),
                "{error:#}"
            );
        },
    );
}

/// Nasdaq Basic offers its top of book only as `cmbp-1`: a backfill asks for
/// that, records it as every other dataset's book, and names the market in
/// the dataset's namespace, beside the same symbol from EQUS.MINI. It
/// archives every print, but replays only Nasdaq's own.
#[test]
fn a_nasdaq_basic_backfill_records_its_consolidated_book() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = now_timestamp_ns().unwrap();
    let ts = u64::try_from(now - 90_000_000_000).unwrap();
    let mut book = Cmbp1Msg::default_for_schema(DbnSchema::Cmbp1);
    book.hd.ts_event = ts;
    book.ts_recv = ts;
    book.hd.instrument_id = 7;
    book.hd.publisher_id = 93;
    book.action = b'A' as std::ffi::c_char;
    book.side = b'B' as std::ffi::c_char;
    book.price = 87_510_000_000;
    book.size = 16;
    book.levels[0].bid_px = 87_510_000_000;
    book.levels[0].bid_sz = 16;
    book.levels[0].bid_pb = 81;
    book.levels[0].ask_px = 87_530_000_000;
    book.levels[0].ask_sz = 100;
    book.levels[0].ask_pb = 81;
    // A Nasdaq print, and a TRF print far from the book.
    let trade = |publisher_id: u16, price: i64, offset: u64| {
        let mut trade = TradeMsg::default();
        trade.hd.ts_event = ts + offset;
        trade.ts_recv = ts + offset;
        trade.hd.instrument_id = 7;
        trade.hd.publisher_id = publisher_id;
        trade.action = b'T' as std::ffi::c_char;
        trade.side = b'N' as std::ffi::c_char;
        trade.price = price;
        trade.size = 10;
        trade
    };
    let trades = vec![trade(81, 87_520_000_000, 1), trade(82, 90_085_000_000, 2)];
    let historical_url = runtime.block_on(fake_historical(Book::Cmbp1(book), trades));
    let start = (now - 120_000_000_000).to_string();
    let end = (now - 60_000_000_000).to_string();
    with_symbols(
        "databento_backfill_xnas_basic",
        &[json!({"raw_symbol": "ANT"})],
        &[
            ("DATABENTO_DATASET", Some("XNAS.BASIC")),
            ("DATABENTO_API_KEY", Some("db-test")),
            ("DATABENTO_HISTORICAL_URL", Some(historical_url.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
            ("DATABENTO_BACKFILL_CHUNK_SECONDS", None),
            ("BACKFILL_CHUNK_SECONDS", None),
            ("DATABENTO_BACKFILL_REQUEST_PAD_SECONDS", None),
            ("BACKFILL_REQUEST_PAD_SECONDS", None),
        ],
        |root| {
            runtime.block_on(run_backfill_from_env()).unwrap();
            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("xnas/dbcmbp1/events/ANT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "XNAS.DBCMBP1.ANT");
            assert_eq!(definition.dataset, "XNAS.BASIC");
            assert_eq!(segment_rows(&files[0]), 3, "the book and both prints");

            // The instrument carries Nasdaq's own print, not the TRF's.
            let packets = replay_recent(&market_data, "XNAS.DBCMBP1.ANT").unwrap();
            let trades: Vec<f64> = packets
                .iter()
                .flat_map(|packet| packet.updates())
                .filter_map(|update| match &update.payload {
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(trade)) => {
                        Some(trade.price)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(trades, vec![87.52]);
            let error = replay_recent(&market_data, "DB.EQUSM.ANT").unwrap_err();
            assert!(
                format!("{error:#}").contains("no Databento market recorded under"),
                "{error:#}"
            );
        },
    );
}

/// EQUS.MINI sessions started from Sunday 09:30 UTC until Monday 06:00 UTC
/// wait for Monday 06:00; any other start connects at once.
#[test]
fn equs_mini_sessions_wait_out_the_sunday_window() {
    let at = |text: &str| text.parse::<chrono::DateTime<chrono::Utc>>().unwrap();
    let monday_open = Some(at("2026-11-23T06:00:00Z"));
    for (now, expected) in [
        ("2026-11-22T09:29:59Z", None),
        ("2026-11-22T09:30:00Z", monday_open),
        ("2026-11-22T14:16:09Z", monday_open),
        ("2026-11-22T23:59:59Z", monday_open),
        ("2026-11-23T00:00:00Z", monday_open),
        ("2026-11-23T05:59:59Z", monday_open),
        ("2026-11-23T06:00:00Z", None),
        ("2026-11-21T12:00:00Z", None),
        ("2026-11-24T08:00:00Z", None),
    ] {
        assert_eq!(closed_until(at(now)), expected, "{now}");
    }
}

/// Live, as in replay, a Nasdaq Basic instrument publishes only Nasdaq's own
/// prints. A TRF print is still archived and still takes a publisher
/// sequence, but publishes no update and leaves trade-side inference alone.
#[test]
fn a_live_nasdaq_basic_market_publishes_only_nasdaqs_prints() {
    let root = std::env::temp_dir().join(format!("databento_live_trf_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let definition = monte_venues::databento::define(&["ANT".to_owned()], "XNAS.BASIC")
        .unwrap()
        .remove(0);
    let market = MarketConfig::new(definition).unwrap();
    let schema = Box::leak(Box::new(
        AvroSchema::parse_str(include_str!("../schemas/databento_market_event.avsc")).unwrap(),
    ));
    let mut runtime = MarketRuntime {
        writer: new_background(schema, Codec::Null, root.clone(), &market, 0, None).unwrap(),
        instrument: InstrumentId::from("XNAS.DBCMBP1.ANT"),
        config: market,
        live: LiveBatcher::new(
            BestEffortNatsPublisher::disabled(),
            LiveEnvelopeHeader::for_market("XNAS", "DBCMBP1.ANT", Some("equity"), "test"),
        ),
        snapshot_writer: None,
        mbo_book: None,
        next_snapshot_ns: None,
        pending_snapshot: None,
        side_inferer: DatabentoTradeSideInferer::default(),
    };
    let trade = |publisher_id: i32, price: f64| DatabentoEvent {
        ts_event_ns: 1,
        ts_recv_ns: 2,
        ts_in_delta: None,
        publisher_id,
        instrument_id: 7,
        raw_symbol: "ANT".to_owned(),
        source_sequence: None,
        payload: DatabentoPayload::Trade {
            side: None,
            price,
            size: 10.0,
        },
    };
    let book = DatabentoEvent {
        payload: DatabentoPayload::Bbo {
            action: "A".to_owned(),
            side: None,
            event_price: 87.50,
            event_size: 100.0,
            bid_price: 87.50,
            bid_size: 100.0,
            bid_count: 0,
            ask_price: 87.54,
            ask_size: 100.0,
            ask_count: 0,
        },
        ..trade(93, 0.0)
    };
    assert_eq!(runtime.live_updates_for_event(&book).len(), 1);
    // Inside the spread, a print is signed against the last one: 87.535
    // after 87.53 is an uptick, a buy. Had the TRF print at 90.085 counted
    // in between, it would be a downtick, a sell.
    let side_of = |updates: &[LiveMarketDataUpdate]| match updates {
        [LiveMarketDataUpdate::Update(update)] => {
            assert_eq!(update.header.venue_timestamp_ns, Some(1));
            update.as_trade_update().map(|trade| trade.side)
        }
        _ => None,
    };
    assert_eq!(
        side_of(&runtime.live_updates_for_event(&trade(81, 87.53))),
        Some(Side::Buy)
    );
    assert!(
        runtime
            .live_updates_for_event(&trade(82, 90.085))
            .is_empty()
    );
    assert_eq!(
        side_of(&runtime.live_updates_for_event(&trade(81, 87.535))),
        Some(Side::Buy)
    );
    runtime.writer.close().unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_record_late_for_its_window_goes_in_the_next_segment() {
    with_symbols(
        "databento_late_record",
        &[json!({"raw_symbol": "SPY"})],
        &[("SEGMENT_SECONDS", Some("60"))],
        |root| {
            let minute = 60_000_000_000;
            let boundary = (now_timestamp_ns().unwrap() / minute + 2) * minute;
            let config = Config::from_env().unwrap();
            let mut app = App::new(config, parse_event_schema().unwrap(), None).unwrap();
            let trade = |ts_recv_ns| DatabentoEvent {
                ts_event_ns: ts_recv_ns,
                ts_recv_ns,
                ts_in_delta: None,
                publisher_id: 95,
                instrument_id: 7,
                raw_symbol: "SPY".to_owned(),
                source_sequence: None,
                payload: DatabentoPayload::Trade {
                    side: None,
                    price: 500.0,
                    size: 10.0,
                },
            };

            app.append("SPY", trade(boundary - 2_000_000)).unwrap();
            app.close_expired_writers(boundary).unwrap();
            app.append("SPY", trade(boundary - 1_000_000)).unwrap();
            app.append("SPY", trade(boundary + 1_000_000)).unwrap();
            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let files = segment_files(&root.join("market_data/db/equsm/events/SPY"));
            let rows: Vec<usize> = files.iter().map(|f| segment_rows(f)).collect();
            assert_eq!(rows, vec![1, 2], "{files:?}");
        },
    );
}

/// Nasdaq TotalView-ITCH (`XNAS.ITCH`) at `mbp-10` depth records up to 10
/// levels per side into `xnas/dbmbp10/events`, replays the full depth snapshot,
/// and infers unknown trade sides from the top of book.
#[test]
fn a_nasdaq_itch_mbp10_backfill_records_and_replays_depth() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = now_timestamp_ns().unwrap();
    let ts = u64::try_from(now - 90_000_000_000).unwrap();
    let mut book = Mbp10Msg::default();
    book.hd.ts_event = ts;
    book.ts_recv = ts;
    book.hd.instrument_id = 42;
    book.hd.publisher_id = 2;
    book.action = b'A' as std::ffi::c_char;
    book.side = b'B' as std::ffi::c_char;
    book.price = 500_000_000_000;
    book.size = 100;
    for level in &mut book.levels {
        level.bid_px = databento::dbn::UNDEF_PRICE;
        level.ask_px = databento::dbn::UNDEF_PRICE;
    }
    book.levels[0].bid_px = 500_000_000_000;
    book.levels[0].bid_sz = 100;
    book.levels[0].bid_ct = 2;
    book.levels[1].bid_px = 499_990_000_000;
    book.levels[1].bid_sz = 250;
    book.levels[1].bid_ct = 5;
    book.levels[0].ask_px = 500_020_000_000;
    book.levels[0].ask_sz = 150;
    book.levels[0].ask_ct = 3;
    book.levels[1].ask_px = 500_030_000_000;
    book.levels[1].ask_sz = 300;
    book.levels[1].ask_ct = 4;

    let mut trade = TradeMsg::default();
    trade.hd.ts_event = ts + 10;
    trade.ts_recv = ts + 10;
    trade.hd.instrument_id = 42;
    trade.hd.publisher_id = 2;
    trade.action = b'T' as std::ffi::c_char;
    trade.side = b'N' as std::ffi::c_char;
    trade.price = 500_020_000_000;
    trade.size = 50;

    let historical_url = runtime.block_on(fake_historical(Book::Mbp10(book), vec![trade]));
    let start = (now - 120_000_000_000).to_string();
    let end = (now - 60_000_000_000).to_string();
    with_symbols(
        "databento_backfill_xnas_itch_mbp10",
        &[json!({"raw_symbol": "SPY"})],
        &[
            ("DATABENTO_DATASET", Some("XNAS.ITCH")),
            ("DATABENTO_API_KEY", Some("db-test")),
            ("DATABENTO_HISTORICAL_URL", Some(historical_url.as_str())),
            ("WRITE_START_NS", Some(start.as_str())),
            ("WRITE_END_NS", Some(end.as_str())),
            ("DATABENTO_BACKFILL_CHUNK_SECONDS", None),
            ("BACKFILL_CHUNK_SECONDS", None),
            ("DATABENTO_BACKFILL_REQUEST_PAD_SECONDS", None),
            ("BACKFILL_REQUEST_PAD_SECONDS", None),
        ],
        |root| {
            runtime.block_on(run_backfill_from_env()).unwrap();
            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("xnas/dbmbp10/events/SPY"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: MarketDefinition = segment_definition(&files[0]);
            crate::replay::check_databento_events(&files[0]);
            assert_eq!(definition.instrument, "XNAS.DBMBP10.SPY");
            assert_eq!(definition.dataset, "XNAS.ITCH");
            assert_eq!(segment_rows(&files[0]), 2);

            let packets = replay_recent(&market_data, "XNAS.DBMBP10.SPY").unwrap();
            assert_eq!(packets.len(), 2);
            let snapshot = packets[0].updates()[0]
                .as_book_snapshot()
                .expect("expected depth snapshot");
            assert_eq!(snapshot.bids.len(), 2);
            assert_eq!(snapshot.bids[0].price, 500.0);
            assert_eq!(snapshot.bids[0].quantity(), 100.0);
            assert_eq!(snapshot.bids[1].price, 499.99);
            assert_eq!(snapshot.bids[1].quantity(), 250.0);
            assert_eq!(snapshot.asks.len(), 2);
            assert_eq!(snapshot.asks[0].price, 500.02);
            assert_eq!(snapshot.asks[0].quantity(), 150.0);
            assert_eq!(snapshot.asks[1].price, 500.03);
            assert_eq!(snapshot.asks[1].quantity(), 300.0);

            let replayed_trade = packets[1].updates()[0]
                .as_trade_update()
                .expect("expected trade update");
            assert_eq!(replayed_trade.side, monte_core::Side::Buy);
            assert_eq!(replayed_trade.price, 500.02);
            assert_eq!(replayed_trade.size, 50.0);
        },
    );
}

/// Nasdaq TotalView-ITCH (`XNAS.ITCH`) in `mbo` mode seeds resting orders from
/// before `WRITE_START_NS`, writes 1-minute full book snapshots into
/// `xnas/dbmbo/snapshots`, archives every MBO event into `xnas/dbmbo/events`,
/// and replays order-by-order updates without double-counting Trade+Fill+Cancel.
#[test]
fn a_nasdaq_itch_mbo_backfill_writes_snapshots_and_replays_order_by_order() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = now_timestamp_ns().unwrap();
    let seed_start = now - 180_000_000_000;
    let write_start = now - 120_000_000_000;
    let write_end = now - 30_000_000_000;

    let mbo =
        |ts: i64, seq: u32, action: u8, side: u8, order_id: u64, price: i64, size: u32| -> MboMsg {
            let mut msg = MboMsg::default();
            msg.hd.ts_event = u64::try_from(ts).unwrap();
            msg.ts_recv = u64::try_from(ts).unwrap();
            msg.hd.instrument_id = 42;
            msg.hd.publisher_id = 2;
            msg.sequence = seq;
            msg.action = action as std::ffi::c_char;
            msg.side = side as std::ffi::c_char;
            msg.order_id = order_id;
            msg.price = price;
            msg.size = size;
            msg
        };

    let records = vec![
        // Pre-window resting orders: seeded into the initial snapshot at write_start.
        mbo(
            seed_start + 1_000,
            1,
            b'A',
            b'B',
            1001,
            500_000_000_000,
            100,
        ),
        mbo(
            seed_start + 2_000,
            2,
            b'A',
            b'A',
            1002,
            500_020_000_000,
            200,
        ),
        // In-window Add right at write_start (sequence 0) must not be skipped
        // by the pre-window seed snapshot at write_start (sequence -1).
        mbo(write_start, 3, b'A', b'B', 1003, 499_990_000_000, 50),
        // In-window Modify moving order 1003 up to 500.00 with size 75.
        mbo(
            write_start + 20_000,
            4,
            b'M',
            b'B',
            1003,
            500_000_000_000,
            75,
        ),
        // In-window Trade + Fill + partial Cancel against resting ask 1002 (50 shares).
        mbo(write_start + 30_000, 5, b'T', b'B', 0, 500_020_000_000, 50),
        mbo(
            write_start + 30_000,
            6,
            b'F',
            b'A',
            1002,
            500_020_000_000,
            50,
        ),
        mbo(
            write_start + 30_000,
            7,
            b'C',
            b'A',
            1002,
            500_020_000_000,
            50,
        ),
        // Event 65s later triggers a second 1-minute snapshot.
        mbo(
            write_start + 65_000_000_000,
            8,
            b'C',
            b'B',
            1001,
            500_000_000_000,
            100,
        ),
    ];

    let historical_url = runtime.block_on(fake_historical(Book::Mbo(records), Vec::new()));
    let seed_s = seed_start.to_string();
    let start_s = write_start.to_string();
    let end_s = write_end.to_string();
    with_symbols(
        "databento_backfill_xnas_itch_mbo",
        &[json!({"raw_symbol": "SPY"})],
        &[
            ("DATABENTO_DATASET", Some("XNAS.ITCH")),
            ("DATABENTO_SCHEMA", Some("mbo")),
            ("DATABENTO_API_KEY", Some("db-test")),
            ("DATABENTO_HISTORICAL_URL", Some(historical_url.as_str())),
            ("DATABENTO_MBO_SEED_START_NS", Some(seed_s.as_str())),
            ("WRITE_START_NS", Some(start_s.as_str())),
            ("WRITE_END_NS", Some(end_s.as_str())),
            ("DATABENTO_BACKFILL_CHUNK_SECONDS", None),
            ("BACKFILL_CHUNK_SECONDS", None),
            ("DATABENTO_BACKFILL_REQUEST_PAD_SECONDS", None),
            ("BACKFILL_REQUEST_PAD_SECONDS", None),
        ],
        |root| {
            runtime.block_on(run_backfill_from_env()).unwrap();
            let market_data = root.join("market_data");
            let event_files = segment_files(&market_data.join("xnas/dbmbo/events/SPY"));
            assert!(!event_files.is_empty(), "{event_files:?}");
            let definition: MarketDefinition = segment_definition(&event_files[0]);
            assert_eq!(definition.instrument, "XNAS.DBMBO.SPY");
            assert_eq!(definition.dataset, "XNAS.ITCH");
            let event_rows: usize = event_files.iter().map(|f| segment_rows(f)).sum();
            assert_eq!(event_rows, 6, "6 in-window MBO records");

            let snapshot_files = segment_files(&market_data.join("xnas/dbmbo/snapshots/SPY"));
            assert!(!snapshot_files.is_empty(), "{snapshot_files:?}");
            let snapshot_rows: usize = snapshot_files.iter().map(|f| segment_rows(f)).sum();
            assert_eq!(
                snapshot_rows, 2,
                "initial snapshot at write_start + 1-minute snapshot at +65s"
            );

            for path in &event_files {
                crate::replay::check_databento_events(path);
            }
            for path in &snapshot_files {
                crate::replay::check_databento_snapshots(path);
            }

            // Replay into a Feed and verify the book state matches every step.
            let packets = replay_recent(&market_data, "XNAS.DBMBO.SPY").unwrap();
            let mut feed = monte_feed::Feed::new("XNAS.DBMBO.SPY");
            let mut trades = Vec::new();
            for packet in &packets {
                for update in packet.updates() {
                    match &update.payload {
                        MarketDataUpdatePayload::Snapshot(
                            monte_engine::SnapshotUpdate::BookSnapshot(snap),
                        ) => {
                            feed = monte_feed::Feed::from_levels(
                                snap.instrument.clone(),
                                snap.bids.clone(),
                                snap.asks.clone(),
                            );
                        }
                        MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Add(
                            monte_engine::AddOrderUpdate::BookUpdate(order),
                        ))
                        | MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Change(
                            monte_engine::ChangeOrderUpdate::BookUpdate(order),
                        ))
                        | MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Cancel(
                            monte_engine::CancelOrderUpdate::BookUpdate(order),
                        )) => feed.apply_order_book_update(order),
                        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                            trades.push((t.side, t.price, t.size));
                        }
                        other => panic!("unexpected update: {other:?}"),
                    }
                }
            }
            assert!(feed.is_valid());
            // Only one trade print (Fill did not double-count).
            assert_eq!(trades, vec![(Side::Buy, 500.02, 50.0)]);
            // Final book: order 1001 canceled, order 1003 resting at 500.00 (75),
            // order 1002 reduced from 200 to 150 at 500.02.
            assert_eq!(feed.buy_book().levels().len(), 1);
            assert_eq!(feed.buy_book().levels()[0].price, 500.0);
            assert_eq!(feed.buy_book().levels()[0].quantity(), 75.0);
            assert_eq!(feed.sell_book().levels().len(), 1);
            assert_eq!(feed.sell_book().levels()[0].price, 500.02);
            assert_eq!(feed.sell_book().levels()[0].quantity(), 150.0);
        },
    );
}

/// Live MBO snapshot seeding (`F_SNAPSHOT` .. `F_SNAPSHOT | F_LAST`) emits one
/// `BookSnapshot` when `F_LAST` arrives and does not duplicate it with a second
/// `RecorderBookSnapshot` in the same envelope.
#[test]
fn a_live_mbo_snapshot_seed_emits_a_single_book_snapshot() {
    let root = std::env::temp_dir().join(format!("databento_live_mbo_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let definition = monte_venues::databento::define_with_schema(
        &["SPY".to_owned()],
        "XNAS.ITCH",
        Some(BookSchema::Mbo),
    )
    .unwrap()
    .remove(0);
    let market = MarketConfig::new(definition).unwrap();
    let schema = parse_event_schema().unwrap();
    let mut runtime = MarketRuntime {
        writer: new_background(schema, Codec::Null, root.clone(), &market, 0, None).unwrap(),
        instrument: InstrumentId::from("XNAS.DBMBO.SPY"),
        config: market,
        live: LiveBatcher::new(
            BestEffortNatsPublisher::disabled(),
            LiveEnvelopeHeader::for_market("XNAS", "DBMBO.SPY", Some("equity"), "test"),
        ),
        snapshot_writer: None,
        mbo_book: Some(MboBookState::default()),
        next_snapshot_ns: None,
        pending_snapshot: None,
        side_inferer: DatabentoTradeSideInferer::default(),
    };

    let f_snapshot = databento::dbn::flags::SNAPSHOT;
    let f_last = databento::dbn::flags::LAST;
    let make_mbo = |ts: i64, order_id: &str, side: Side, price: f64, flags: u8| DatabentoEvent {
        ts_event_ns: ts,
        ts_recv_ns: ts,
        ts_in_delta: None,
        publisher_id: 2,
        instrument_id: 42,
        raw_symbol: "SPY".to_owned(),
        source_sequence: Some(1),
        payload: DatabentoPayload::Mbo {
            action: "A".to_owned(),
            side: Some(side),
            order_id: order_id.to_owned(),
            price,
            size: 100.0,
            flags,
        },
    };

    // First snapshot record (without F_LAST): buffers silently.
    let (updates, due, emitted) =
        runtime.process_event(&make_mbo(1_000, "1", Side::Buy, 500.0, f_snapshot));
    assert!(updates.is_empty());
    assert!(!due);
    assert!(!emitted);

    // Final snapshot record (F_SNAPSHOT | F_LAST): emits the book snapshot and
    // marks emitted_snapshot = true so append_event does not append a duplicate.
    let (updates, due, emitted) = runtime.process_event(&make_mbo(
        1_000,
        "2",
        Side::Sell,
        500.02,
        f_snapshot | f_last,
    ));
    assert_eq!(updates.len(), 1);
    assert!(due);
    assert!(emitted);

    // Subsequent live event 61s later: periodic snapshot is due and emitted_snapshot is false.
    let (updates, due, emitted) =
        runtime.process_event(&make_mbo(61_000_001_000, "3", Side::Buy, 500.01, f_last));
    assert_eq!(updates.len(), 1);
    assert!(due);
    assert!(!emitted);

    runtime.writer.close().unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// Clearing an MBO book (`"R"`) empties the feed; the next `"A"` emits a
/// non-empty `BookSnapshot` so `Feed::is_valid()` becomes true again, and
/// `queue_sequence` preserves FIFO order even when string `order_id`s cross a
/// digit-length boundary (`"999"` ahead of `"1000"`).
#[test]
fn mbo_clear_revalidates_on_next_add_and_preserves_fifo_queue_sequence() {
    let instrument = InstrumentId::from("XNAS.DBMBO.SPY");
    let mut book = MboBookState::default();
    let mut feed = monte_feed::Feed::new("XNAS.DBMBO.SPY");
    let apply = |updates: Vec<MarketDataUpdate>, feed: &mut monte_feed::Feed| {
        for update in updates {
            match update.payload {
                MarketDataUpdatePayload::Snapshot(monte_engine::SnapshotUpdate::BookSnapshot(
                    snap,
                )) => {
                    *feed = monte_feed::Feed::from_levels(snap.instrument, snap.bids, snap.asks);
                }
                MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Add(
                    monte_engine::AddOrderUpdate::BookUpdate(order),
                ))
                | MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Change(
                    monte_engine::ChangeOrderUpdate::BookUpdate(order),
                ))
                | MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Cancel(
                    monte_engine::CancelOrderUpdate::BookUpdate(order),
                )) => feed.apply_order_book_update(&order),
                other => panic!("unexpected update: {other:?}"),
            }
        }
    };

    // Clear emits an empty BookSnapshot -> feed is invalid.
    apply(
        book.apply_record(
            &instrument,
            &MboRecord {
                timestamp_ns: 1,
                action: "R",
                side: None,
                order_id: "0",
                price: f64::NAN,
                size: 0.0,
                flags: 0,
            },
        ),
        &mut feed,
    );
    assert!(!feed.is_valid());

    // First Add after Clear emits a non-empty BookSnapshot -> feed becomes valid.
    apply(
        book.apply_record(
            &instrument,
            &MboRecord {
                timestamp_ns: 2,
                action: "A",
                side: Some(Side::Buy),
                order_id: "999",
                price: 500.0,
                size: 100.0,
                flags: 0,
            },
        ),
        &mut feed,
    );
    assert!(feed.is_valid());

    // Second Add with lexicographically smaller ID "1000" stays behind "999".
    apply(
        book.apply_record(
            &instrument,
            &MboRecord {
                timestamp_ns: 3,
                action: "A",
                side: Some(Side::Buy),
                order_id: "1000",
                price: 500.0,
                size: 50.0,
                flags: 0,
            },
        ),
        &mut feed,
    );
    let ids: Vec<&str> = feed.buy_book().levels()[0]
        .orders()
        .iter()
        .map(|o| o.order_id.as_ref().unwrap().as_str())
        .collect();
    assert_eq!(ids, vec!["999", "1000"]);
}

/// `default_mbo_seed_start_ns` picks the most recent `20:30 America/New_York`
/// (`01:30 UTC` in EST, `00:30 UTC` in EDT) at or before `write_start_ns`,
/// landing inside the daily 20:00–21:00 ET pause for 23/5 venues (`XNAS.ITCH`,
/// `ARCX.PILLAR`, `EDGX.PITCH`), the 20:00–02:30 ET closed window for
/// `BATS.PITCH`, and the 16:00–06:30 ET closed window for `XNYS.PILLAR`.
#[test]
fn default_mbo_seed_start_uses_most_recent_2030_eastern() {
    let utc = |y: i32, m: u32, d: u32, hh: u32, mm: u32| -> i64 {
        chrono::NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_opt(hh, mm, 0)
            .unwrap()
            .and_utc()
            .timestamp_nanos_opt()
            .unwrap()
    };

    // Winter (EST = UTC-5): 20:30 EST == 01:30 UTC next day.
    // 2026-01-15T00:30Z (2026-01-14 19:30 EST, still in after-hours) -> 2026-01-13 20:30 EST (2026-01-14T01:30Z).
    assert_eq!(
        backfill::default_mbo_seed_start_ns(utc(2026, 1, 15, 0, 30)),
        utc(2026, 1, 14, 1, 30)
    );
    // Exactly 20:30 EST (2026-01-15T01:30Z) -> same timestamp.
    assert_eq!(
        backfill::default_mbo_seed_start_ns(utc(2026, 1, 15, 1, 30)),
        utc(2026, 1, 15, 1, 30)
    );
    // Overnight session at 23:00 EST (2026-01-15T04:00Z) -> 2026-01-14 20:30 EST (2026-01-15T01:30Z).
    assert_eq!(
        backfill::default_mbo_seed_start_ns(utc(2026, 1, 15, 4, 0)),
        utc(2026, 1, 15, 1, 30)
    );
    // Core market open at 09:30 EST (2026-01-15T14:30Z) -> 2026-01-14 20:30 EST (2026-01-15T01:30Z).
    assert_eq!(
        backfill::default_mbo_seed_start_ns(utc(2026, 1, 15, 14, 30)),
        utc(2026, 1, 15, 1, 30)
    );

    // Summer (EDT = UTC-4): 20:30 EDT == 00:30 UTC next day.
    // 2026-07-15T00:15Z (2026-07-14 20:15 EDT, before 20:30 EDT) -> 2026-07-13 20:30 EDT (2026-07-14T00:30Z).
    assert_eq!(
        backfill::default_mbo_seed_start_ns(utc(2026, 7, 15, 0, 15)),
        utc(2026, 7, 14, 0, 30)
    );
    // Core market open at 09:30 EDT (2026-07-15T13:30Z) -> 2026-07-14 20:30 EDT (2026-07-15T00:30Z).
    assert_eq!(
        backfill::default_mbo_seed_start_ns(utc(2026, 7, 15, 13, 30)),
        utc(2026, 7, 15, 0, 30)
    );

    // DST spring-forward (2026-03-08 02:00 EST -> 03:00 EDT):
    // 2026-03-09T13:30Z (Mon 09:30 EDT) -> Sun 2026-03-08 20:30 EDT (2026-03-09T00:30Z).
    assert_eq!(
        backfill::default_mbo_seed_start_ns(utc(2026, 3, 9, 13, 30)),
        utc(2026, 3, 9, 0, 30)
    );

    // DST fall-back (2026-11-01 02:00 EDT -> 01:00 EST):
    // 2026-11-02T14:30Z (Mon 09:30 EST) -> Sun 2026-11-01 20:30 EST (2026-11-02T01:30Z).
    assert_eq!(
        backfill::default_mbo_seed_start_ns(utc(2026, 11, 2, 14, 30)),
        utc(2026, 11, 2, 1, 30)
    );
}

/// If a live `F_SNAPSHOT` stream ends without `F_LAST`, the first non-snapshot
/// record flushes the accumulated snapshot before applying itself. Separately,
/// a bare `"A"` without a prior snapshot or `"R"` leaves `is_complete() == false`
/// so a mid-session recorder never writes a partial book as a full snapshot.
#[test]
fn a_snapshot_without_f_last_flushes_before_next_event_and_bare_add_is_not_complete() {
    let instrument = InstrumentId::from("XNAS.DBMBO.SPY");

    // 1. Bare "A" without prior F_SNAPSHOT or "R" does not mark the book complete.
    let mut partial = MboBookState::default();
    let updates = partial.apply_record(
        &instrument,
        &MboRecord {
            timestamp_ns: 1_000,
            action: "A",
            side: Some(Side::Buy),
            order_id: "1",
            price: 500.0,
            size: 100.0,
            flags: 0,
        },
    );
    assert_eq!(updates.len(), 1);
    assert!(!partial.is_complete());

    // 2. F_SNAPSHOT records without F_LAST flush on the first non-snapshot record.
    let mut book = MboBookState::default();
    let f_snapshot = databento::dbn::flags::SNAPSHOT;
    assert!(
        book.apply_record(
            &instrument,
            &MboRecord {
                timestamp_ns: 1_000,
                action: "A",
                side: Some(Side::Buy),
                order_id: "1",
                price: 500.0,
                size: 100.0,
                flags: f_snapshot,
            },
        )
        .is_empty()
    );
    assert!(book.in_snapshot());
    assert!(!book.is_complete());

    let updates = book.apply_record(
        &instrument,
        &MboRecord {
            timestamp_ns: 2_000,
            action: "A",
            side: Some(Side::Sell),
            order_id: "2",
            price: 500.02,
            size: 50.0,
            flags: 0,
        },
    );
    assert!(!book.in_snapshot());
    assert!(book.is_complete());
    assert_eq!(updates.len(), 2);
    assert!(matches!(
        updates[0].payload,
        MarketDataUpdatePayload::Snapshot(monte_engine::SnapshotUpdate::BookSnapshot(_))
    ));
    assert!(matches!(
        updates[1].payload,
        MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Add(_))
    ));
}

/// Live MBO recording (`MarketRuntime::append_event` + `flush_live` with both
/// event and snapshot writers) produces archived segments whose replay via
/// `replay_recent` matches the live `MboBookState` and trades identically.
#[test]
fn a_live_mbo_session_matches_replay_over_the_same_records() {
    let root =
        std::env::temp_dir().join(format!("databento_live_mbo_parity_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let definition = monte_venues::databento::define_with_schema(
        &["SPY".to_owned()],
        "XNAS.ITCH",
        Some(BookSchema::Mbo),
    )
    .unwrap()
    .remove(0);
    let market = MarketConfig::new(definition).unwrap();
    let event_schema = parse_event_schema().unwrap();
    let snapshot_schema = parse_snapshot_schema().unwrap();
    let dataset_root = root.join("xnas").join("dbmbo");
    let mut runtime = MarketRuntime {
        writer: new_background(
            event_schema,
            Codec::Null,
            dataset_root.clone(),
            &market,
            0,
            None,
        )
        .unwrap(),
        snapshot_writer: Some(
            new_snapshot_background(snapshot_schema, Codec::Null, dataset_root, &market, 0, None)
                .unwrap(),
        ),
        instrument: InstrumentId::from("XNAS.DBMBO.SPY"),
        config: market,
        live: LiveBatcher::new(
            BestEffortNatsPublisher::disabled(),
            LiveEnvelopeHeader::for_market("XNAS", "DBMBO.SPY", Some("equity"), "test"),
        ),
        mbo_book: Some(MboBookState::default()),
        next_snapshot_ns: None,
        pending_snapshot: None,
        side_inferer: DatabentoTradeSideInferer::default(),
    };

    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let base_ns = now_ns - 120_000_000_000;
    let f_snapshot = databento::dbn::flags::SNAPSHOT;
    let f_last = databento::dbn::flags::LAST;
    let make = |ts: i64,
                action: &str,
                side: Option<Side>,
                order_id: &str,
                price: f64,
                size: f64,
                flags: u8| {
        DatabentoEvent {
            ts_event_ns: ts - 10,
            ts_recv_ns: ts,
            ts_in_delta: Some(10),
            publisher_id: 2,
            instrument_id: 42,
            raw_symbol: "SPY".to_owned(),
            source_sequence: Some(1),
            payload: DatabentoPayload::Mbo {
                action: action.to_owned(),
                side,
                order_id: order_id.to_owned(),
                price,
                size,
                flags,
            },
        }
    };

    // Batch 1: F_SNAPSHOT .. F_SNAPSHOT | F_LAST seeds the book and writes snapshot #1.
    runtime
        .append_event(make(
            base_ns,
            "A",
            Some(Side::Buy),
            "1001",
            500.00,
            100.0,
            f_snapshot,
        ))
        .unwrap();
    runtime
        .append_event(make(
            base_ns,
            "A",
            Some(Side::Sell),
            "1004",
            500.05,
            10.0,
            f_snapshot,
        ))
        .unwrap();
    runtime
        .append_event(make(
            base_ns,
            "A",
            Some(Side::Sell),
            "1002",
            500.02,
            200.0,
            f_snapshot | f_last,
        ))
        .unwrap();
    runtime.flush_live().unwrap();

    // Batch 2 (65s later, same ts_recv_ns): Trade + Fill + partial Cancel
    // triggers a deferred snapshot at flush_live() reflecting the post-cancel book.
    let batch2_ns = base_ns + 65_000_000_000;
    runtime
        .append_event(make(
            batch2_ns,
            "C",
            Some(Side::Sell),
            "1004",
            500.05,
            10.0,
            0,
        ))
        .unwrap();
    runtime
        .append_event(make(batch2_ns, "T", Some(Side::Buy), "0", 500.02, 50.0, 0))
        .unwrap();
    runtime
        .append_event(make(
            batch2_ns,
            "F",
            Some(Side::Sell),
            "1002",
            500.02,
            50.0,
            0,
        ))
        .unwrap();
    runtime
        .append_event(make(
            batch2_ns,
            "C",
            Some(Side::Sell),
            "1002",
            500.02,
            50.0,
            f_last,
        ))
        .unwrap();
    runtime.flush_live().unwrap();

    // Batch 3 (70s later): Add a new bid and modify order 1001.
    let batch3_ns = base_ns + 70_000_000_000;
    runtime
        .append_event(make(
            batch3_ns,
            "A",
            Some(Side::Buy),
            "1003",
            500.01,
            40.0,
            0,
        ))
        .unwrap();
    runtime
        .append_event(make(
            batch3_ns,
            "M",
            Some(Side::Buy),
            "1001",
            500.00,
            75.0,
            f_last,
        ))
        .unwrap();
    runtime.flush_live().unwrap();

    // Capture expected live final state before closing writers.
    let live_book = runtime.mbo_book.as_ref().unwrap();
    assert!(live_book.is_complete());
    let live_snapshot = live_book.to_book_snapshot(
        Timestamp::try_from(batch3_ns).unwrap(),
        InstrumentId::from("XNAS.DBMBO.SPY"),
    );

    runtime.writer.close().unwrap();
    runtime.snapshot_writer.take().unwrap().close().unwrap();

    let live_feed = monte_feed::Feed::from_levels(
        live_snapshot.instrument,
        live_snapshot.bids,
        live_snapshot.asks,
    );
    // Each level's orders, with their queue sequences, so a replay that
    // renumbered the queue would not match.
    let book = |feed: &monte_feed::Feed| -> [Vec<(f64, Vec<(String, f64, Option<u64>)>)>; 2] {
        [feed.buy_book().levels(), feed.sell_book().levels()].map(|levels| {
            levels
                .iter()
                .map(|lvl| {
                    (
                        lvl.price,
                        lvl.orders()
                            .iter()
                            .map(|o| {
                                (
                                    o.order_id.as_ref().unwrap().as_str().to_owned(),
                                    o.quantity,
                                    o.queue_sequence,
                                )
                            })
                            .collect(),
                    )
                })
                .collect()
        })
    };
    let replay_from = |start_ns: i64| {
        let packets = crate::replay::HistoricalMarketDataReader::new(Some(root.clone()))
            .unwrap()
            .load_packets(
                &InstrumentId::from("XNAS.DBMBO.SPY"),
                start_ns as u64,
                (now_ns + 60_000_000_000) as u64,
            )
            .unwrap();
        assert!(!packets.is_empty());
        let mut feed = monte_feed::Feed::new("XNAS.DBMBO.SPY");
        let mut trades: Vec<(Side, f64, f64)> = Vec::new();
        for packet in &packets {
            for update in packet.updates() {
                match &update.payload {
                    MarketDataUpdatePayload::Snapshot(
                        monte_engine::SnapshotUpdate::BookSnapshot(snap),
                    ) => {
                        feed = monte_feed::Feed::from_levels(
                            snap.instrument.clone(),
                            snap.bids.clone(),
                            snap.asks.clone(),
                        );
                    }
                    MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Add(
                        monte_engine::AddOrderUpdate::BookUpdate(order),
                    ))
                    | MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Change(
                        monte_engine::ChangeOrderUpdate::BookUpdate(order),
                    ))
                    | MarketDataUpdatePayload::Order(monte_engine::OrderUpdate::Cancel(
                        monte_engine::CancelOrderUpdate::BookUpdate(order),
                    )) => feed.apply_order_book_update(order),
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                        trades.push((t.side, t.price, t.size));
                    }
                    _ => {}
                }
            }
        }
        assert!(feed.is_valid());
        (feed, trades)
    };

    // From before the first snapshot: seeds from snapshot #1 and replays
    // every batch.
    let (replay_feed, replay_trades) = replay_from(base_ns - 1_000_000_000);
    assert_eq!(replay_trades, vec![(Side::Buy, 500.02, 50.0)]);
    assert_eq!(book(&replay_feed), book(&live_feed));

    // From just after batch 2: seeds from the deferred live snapshot taken at
    // the end of batch 2, which must already hold that batch's cancels, so
    // replay neither applies them twice nor misses them.
    let (replay_feed, replay_trades) = replay_from(batch2_ns + 1);
    assert_eq!(replay_trades, Vec::new());
    assert_eq!(book(&replay_feed), book(&live_feed));

    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn every_databento_dataset_matches_engine_source_exchange() {
    for dataset in monte_venues::databento::DATASETS {
        let instrument = InstrumentId::from(dataset.instrument_id("SPY").as_str());
        let expected_mbo = dataset.book_schema.is_order_by_order();
        let exchange = monte_engine::SourceExchange::from_instrument(&instrument);
        assert_eq!(
            exchange == monte_engine::SourceExchange::DatabentoMbo(dataset.venue.to_owned()),
            expected_mbo,
            "SourceExchange::from_instrument mismatch for {} ({}.{})",
            dataset.name,
            dataset.venue,
            dataset.namespace
        );
        assert_eq!(
            monte_engine::SourceExchange::instrument_is_order_by_order(&instrument),
            expected_mbo,
            "SourceExchange::instrument_is_order_by_order mismatch for {} ({}.{})",
            dataset.name,
            dataset.venue,
            dataset.namespace
        );
    }
}
