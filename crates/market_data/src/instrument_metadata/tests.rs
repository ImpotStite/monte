use super::*;
use crate::{live_consume::parse_market_data_envelope, quantity_scaling::scale_packet};
use monte_core::Side;
use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use monte_feed::{BookUpdate, FeedBookLevel, TradeUpdate};
use serde_json::json;

const TIMESTAMP: u64 = 1782777600000000000;

#[test]
fn looks_up_by_canonical_instrument() {
    let catalog = InstrumentMetadataCatalog::from_json(
        &json!({
            "schema_version": 1,
            "instruments": {"OKX.XAUUSDTP": {"quantity_multiplier": 0.001}}
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(catalog.quantity_multiplier("OKX.XAUUSDTP").unwrap(), 0.001);
    // An OKX swap sizes in contracts, so one without an entry is an error.
    let error = catalog.quantity_multiplier("OKX.DOGEUSDTP").unwrap_err();
    assert!(
        format!("{error:#}").contains("add its quantity_multiplier"),
        "{error:#}"
    );
    // OKX spot sizes in the base.
    assert_eq!(catalog.quantity_multiplier("OKX.DOGEUSDT").unwrap(), 1.0);
}

/// These venues' resolvers admit only markets sized in base units, so a new
/// listing needs no entry.
#[test]
fn venues_resolving_base_unit_markets_need_no_entry() {
    let catalog = InstrumentMetadataCatalog::from_json(
        &json!({"schema_version": 1, "instruments": {}}).to_string(),
    )
    .unwrap();
    for instrument in [
        "HYPERLIQUID.XYZ.TSLAUSDCP",
        "ASTER.BTCUSDTP",
        "BULK.BTCUSDCP",
        "GUM.BTCUSDCP",
        "BASED.BTCUSDTP",
        "BASED.BTCUSDT",
        "BINANCE.DOGEUSDTP",
        "BITGET.BTCUSDT",
        "BITGET.BTCUSDTP",
        "ARCUS.BTCUSDGP",
        "BULLET.BTCUSDCP",
        "BYBIT.DOGEUSDT",
        "COINBASE.AAVEUSD",
        "KRAKEN.DOGEUSD",
        "LIGHTER.WEETHUSDC",
        "HELLOTRADE.AAPLUSDCP",
        "DB.EQUSM.AAPL",
        "KURU1.FOOUSDC",
        "KURU2.FOOUSDC",
        "CRYSTAL.FOOUSDC",
        "POLYMARKET.FED-JAN-2027_YES_01234567",
        "PENDLE.143.PT_SUSDE_28JAN2027_9BF15C",
        "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
        "PENDLELOB.143.PT_SUSDE_28JAN2027_9BF15C",
        "PENDLELOB.143.YT_SUSDE_28JAN2027_9BF15C",
        "UNIV3.143.MONUSDC_3000",
        "UNIV4.143.MONUSDC_500",
        "SLIPSTREAM.99901.KNTQHYPE_200",
        "SLIPSTREAM.8453.ETHUSDC_100",
        "CDC.NEWUSD",
        "CDC.NEWUSDP",
        "GATE.NEWUSDT",
        "KUCOIN.NEWUSDT",
        "UPBIT.BTCKRW",
        "OKX.NEWUSDT",
        "XNAS.DBCMBP1.ANT",
        "XNAS.DBMBP10.SPY",
        "XNAS.DBMBO.SPY",
        "ARCX.DBMBP10.SPY",
        "BATS.DBMBO.SPY",
        "XNYS.DBMBP10.SPY",
        "XNYS.DBMBO.SPY",
        "IEXG.DBMBP1.SPY",
        "EDGX.DBMBP10.SPY",
        "EDGX.DBMBO.SPY",
        "EXT.MONUSDC",
        "EXTERNAL.BTCUSD",
        "EXT_MODEL.ETHUSDC",
    ] {
        assert_eq!(
            quantity_units(instrument).unwrap(),
            QuantityUnits::Base,
            "{instrument}"
        );
        assert_eq!(catalog.quantity_multiplier(instrument).unwrap(), 1.0);
    }
    for instrument in ["GATE.NEWUSDTP", "KUCOIN.NEWUSDTP", "OKX.NEWUSDTP"] {
        assert_eq!(
            quantity_units(instrument).unwrap(),
            QuantityUnits::Contracts,
            "{instrument}"
        );
        assert!(catalog.quantity_multiplier(instrument).is_err());
    }
}

/// A venue has to say how it sizes quantities before its instruments scale.
#[test]
fn a_venue_in_neither_list_is_an_error() {
    let catalog = InstrumentMetadataCatalog::from_json(
        &json!({"schema_version": 1, "instruments": {}}).to_string(),
    )
    .unwrap();
    let error = catalog.quantity_multiplier("NEWVENUE.FOOUSD").unwrap_err();
    assert!(
        format!("{error:#}").contains("neither BASE_UNIT_VENUES nor CONTRACT_SIZED_VENUES"),
        "{error:#}"
    );
    assert!(quantity_units("NODOT").is_err());
    assert!(quantity_units("EXT_.FOO").is_err());
    for (venue, _) in CONTRACT_SIZED_VENUES {
        assert!(!BASE_UNIT_VENUES.contains(venue), "{venue} is in both");
    }
}

#[test]
fn a_recorder_refuses_a_contract_value_the_catalog_lacks_or_contradicts() {
    let catalog = InstrumentMetadataCatalog::from_json(
        &json!({
            "schema_version": 1,
            "instruments": {"OKX.XAUUSDTP": {"quantity_multiplier": 0.001}}
        })
        .to_string(),
    )
    .unwrap();
    catalog
        .check_contract_multiplier("OKX.XAUUSDTP", 0.001)
        .unwrap();
    let error = catalog
        .check_contract_multiplier("OKX.XAUUSDTP", 0.01)
        .unwrap_err();
    assert!(error.to_string().contains("says 0.001"), "{error}");
    let error = catalog
        .check_contract_multiplier("OKX.DOGEUSDTP", 1000.0)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(r#"add "OKX.DOGEUSDTP": {"quantity_multiplier": 1000}"#),
        "{error}"
    );
    assert!(catalog.check_listed("OKX.FOOUSDTP").is_err());
}

#[test]
fn validates_catalog() {
    for instruments in [
        json!({"OKX.XAUUSDTP": {"quantity_multiplier": 0}}),
        json!({"OKX.XAUUSDTP": {"quantity_multiplier": -1}}),
        json!({"OKX.XAUUSDTP": {"quantity_multiplier": 1, "typo": 1}}),
        json!({"OKX.XAUUSDTP": {}}),
        json!({"XAUUSDTP": {"quantity_multiplier": 1}}),
        json!({"OKX.": {"quantity_multiplier": 1}}),
    ] {
        let raw = json!({"schema_version": 1, "instruments": instruments});
        assert!(
            InstrumentMetadataCatalog::from_json(&raw.to_string()).is_err(),
            "{raw}"
        );
    }
    assert!(
        InstrumentMetadataCatalog::from_json(r#"{"schema_version":2,"instruments":{}}"#).is_err()
    );
}

/// The checked-in catalog lists only what needs an entry: every instrument
/// that can size in contracts, and anything else whose multiplier is not 1.
#[test]
fn the_checked_in_catalog_lists_only_what_needs_an_entry() {
    let catalog =
        InstrumentMetadataCatalog::from_json(include_str!("../../config/instrument-metadata.json"))
            .unwrap();
    for instrument in catalog.instruments() {
        let multiplier = catalog.get(instrument).unwrap().quantity_multiplier;
        assert!(
            multiplier != 1.0 || quantity_units(instrument).unwrap() == QuantityUnits::Contracts,
            "{instrument} has multiplier 1 and needs no entry"
        );
    }
    for (instrument, multiplier) in [
        ("GATE.BTCUSDTP", 0.0001),
        ("GATE.ETHUSDTP", 0.01),
        ("GATE.BTCUSDT", 1.0),
        ("OKX.XAUUSDTP", 0.001),
        ("OKX.BTCUSDTP", 0.01),
        ("OKX.ETHUSDTP", 0.1),
        ("OKX.HYPEUSDTP", 0.1),
        ("OKX.MONUSDTP", 10.0),
        ("OKX.SOLUSDTP", 1.0),
        ("OKX.MONUSDT", 1.0),
        ("ASTER.BTCUSDTP", 1.0),
        ("BULK.BTCUSDCP", 1.0),
        ("GUM.BTCUSDCP", 1.0),
        ("BINANCE.XAUTUSDTP", 1.0),
        ("KURU1.MONUSDC", 1.0),
    ] {
        assert_eq!(
            catalog.quantity_multiplier(instrument).unwrap(),
            multiplier,
            "{instrument}"
        );
    }
}

#[test]
fn scales_snapshots_deltas_and_trades_but_not_prices() {
    let packet = MarketDataPacket::new(vec![
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            TIMESTAMP,
            "OKX.XAUUSDTP",
            vec![FeedBookLevel::aggregate(3000.0, 100.0)],
            vec![FeedBookLevel::aggregate(3001.0, 50.0)],
        )),
        MarketDataUpdate::book_update(
            "OKX.XAUUSDTP",
            BookUpdate::new(TIMESTAMP, Side::Buy, 3000.0, 100.0, 75.0),
        ),
        MarketDataUpdate::trade_update(
            "OKX.XAUUSDTP",
            TradeUpdate::new(TIMESTAMP, Side::Sell, 3000.0, 25.0),
        ),
    ]);
    let packet = scale_packet(packet, 0.001);
    let snapshot = packet.updates()[0].as_book_snapshot().unwrap();
    assert_eq!(snapshot.bids[0].quantity(), 0.1);
    assert_eq!(snapshot.bids[0].price, 3000.0);
    assert_eq!(snapshot.asks[0].quantity(), 0.05);
    let delta = packet.updates()[1].as_book_update().unwrap();
    assert_eq!((delta.qty_before, delta.qty_after), (0.1, 0.075));
    let trade = packet.updates()[2].as_trade_update().unwrap();
    assert_eq!((trade.price, trade.size), (3000.0, 0.025));
}

#[test]
fn identity_multiplier_leaves_the_packet_untouched() {
    let packet = MarketDataPacket::trade_update(
        "CRYSTAL.WBTCUSDC",
        TradeUpdate::new(TIMESTAMP, Side::Buy, 50000.0, 3.0),
    );
    assert_eq!(scale_packet(packet.clone(), 1.0), packet);
}

#[test]
fn live_okx_snapshot_delta_and_trade_use_same_units() {
    let payload = json!({"exchange":"OKX", "instrument":"XAUUSDTP", "event_ts_ns":TIMESTAMP,
    "updates":[
        {"type":"BookSnapshot", "bids":[{"price":3000,"quantity":100}], "asks":[{"price":3001,"quantity":50}]},
        {"type":"BookDelta", "side":"buy", "price":3000,"qty_before":100,"qty_after":75},
        {"type":"Trade", "side":"sell", "price":3000,"quantity":25}
    ]});
    let packet = parse_market_data_envelope(payload.to_string().as_bytes())
        .unwrap()
        .unwrap()
        .packet
        .unwrap();
    assert_eq!(
        packet.updates()[0].as_book_snapshot().unwrap().bids[0].quantity(),
        0.1
    );
    let delta = &packet.updates()[1]
        .as_multi_level_book_update()
        .unwrap()
        .updates[0];
    assert_eq!((delta.qty_before, delta.qty_after), (0.1, 0.075));
    let trade = packet.updates()[2].as_trade_update().unwrap();
    assert_eq!(trade.size * trade.price, 75.0);
}

#[test]
fn typed_order_fill_scales_all_decoded_quantities_but_preserves_raw_fields() {
    use monte_engine::{CrystalTradeOrderUpdate, MarketDataUpdatePayload, TradeOrderUpdate};
    use monte_feed::OrderBookUpdate;
    let mut update = MarketDataUpdate::crystal_maker_order_filled(
        "CRYSTAL.WBTCUSDC",
        CrystalTradeOrderUpdate {
            order_book_update: OrderBookUpdate::new(
                BookUpdate::new(TIMESTAMP, Side::Sell, 50000.0, 4.0, 3.0),
                "1:2",
                3.0,
            ),
            trade_update: TradeUpdate::new(TIMESTAMP, Side::Buy, 50000.0, 1.0),
            order_id: 2,
            maker: "0xmaker".into(),
            maker_side: Side::Sell,
            taker_side: Side::Buy,
            price_raw: 500000,
            price: 50000.0,
            filled_size_raw: 100000,
            filled_size: 1.0,
            remaining_size_raw: 300000,
            remaining_size: 3.0,
            notional: 50000.0,
            received_size_raw: None,
            fee_quote: Some(5.0),
        },
    );
    crate::quantity_scaling::scale_update(&mut update, 0.1);
    let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(fill)) = update.payload
    else {
        panic!()
    };
    assert_eq!(fill.order_book_update.book_update.qty_before, 0.4);
    assert_eq!(fill.order_book_update.book_update.qty_after, 3.0 * 0.1);
    assert_eq!(fill.order_book_update.order_qty_after, 3.0 * 0.1);
    assert_eq!(fill.trade_update.size, 0.1);
    assert_eq!(fill.filled_size, 0.1);
    assert_eq!(fill.remaining_size, 3.0 * 0.1);
    assert_eq!(fill.filled_size_raw, 100000);
    assert_eq!(fill.price_raw, 500000);
    assert_eq!(fill.price, 50000.0);
    assert_eq!(fill.fee_quote, Some(0.5));
    assert_eq!(fill.trade_update.price, 50000.0);
}
