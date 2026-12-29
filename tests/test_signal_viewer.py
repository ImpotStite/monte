from __future__ import annotations

import contextlib
import hashlib
import http.client
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest import mock
from urllib.request import urlopen

from monte.signal_sampling import build_signal_viewer
from monte.signal_sampling.signal_viewer._html import _viewer_html
from monte.signal_sampling.signal_viewer._server import (
    _IndexedTrace,
    copy_signal_viewer_trace_index,
    _trace_index_path,
    serve_signal_viewer_trace,
)
from monte.signal_sampling.signal_viewer._simulation import (
    _simulation_response_paths,
    _simulation_responses_from_csv,
    _annotate_viewer_trace,
    _enrich_viewer_trace_signal_tree_from_strategy,
)
from monte.signal_sampling.signal_viewer_sim import (
    build_simulation_viewer_request,
    serve_simulation_viewer,
)
from monte.signals import Constant, Expression, Midpoint, PriceForSize


def _write_single_frame_trace(path: Path, **metadata: object) -> None:
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "viewer_instrument": "KURU1.MONUSDC",
                "viewer_instruments": ["KURU1.MONUSDC"],
                "start_ns": 1782694800000000000,
                "end_ns": 1782694860000000000,
                "start": "2026-06-29T01:00:00Z",
                "end": "2026-06-29T01:01:00Z",
                "book_depth": 2,
                "book_depths": {"KURU1.MONUSDC": 2},
                "signals": [],
                **metadata,
                "frames": [
                    {
                        "index": 0,
                        "kind": "end_of_packet",
                        "packet_index": 0,
                        "packet_update_count": 0,
                        "timestamp_ns": 1782694800000000000,
                        "timestamp": "2026-06-29T01:00:00Z",
                        "books": [],
                        "signals": {},
                        "notifications": [],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )


class SignalViewerTests(unittest.TestCase):
    FIXTURES = Path(__file__).parent / "fixtures"

    def test_build_signal_viewer_writes_trace_and_serves_ui(self) -> None:
        with TemporaryDirectory() as root:
            fake_signal_sampling = Path(root) / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            signal = PriceForSize("KURU1.MONUSDC", target_qty=10000, metric="mean")
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                server = build_signal_viewer(
                    "KURU1.MONUSDC",
                    [signal],
                    "2026-06-29 01:00:00Z",
                    "2026-06-29 01:01:00Z",
                    binary_path=[sys.executable, fake_signal_sampling],
                    book_depth=2,
                    open_browser=False,
                    block=False,
                )
            try:
                self.assertIsNotNone(server._trace_store)
                self.assertIsNotNone(server._trace_store._index)
                expected_title = (
                    "Signal viewer: KURU1.MONUSDC "
                    "PriceForSize(KURU1.MONUSDC, qty=10000, metric=mean)"
                )
                self.assertEqual(server.title, expected_title)
                spec = json.loads(server.trace_path.with_name("spec.json").read_text())
                price_signal = next(
                    item for item in spec["signals"] if item["type"] == "PriceForSize"
                )
                self.assertEqual(price_signal["target_qty"], 10000)
                self.assertNotIn("size", price_signal)
                self.assertEqual(spec["start_ts"], "2026-06-29T01:00:00Z")
                self.assertEqual(spec["end_ts"], "2026-06-29T01:01:00Z")

                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(trace["viewer_instrument"], "KURU1.MONUSDC")
                self.assertEqual(trace["viewer_instruments"], ["KURU1.MONUSDC"])
                self.assertEqual(trace["book_depth"], 2)
                self.assertEqual([frame["kind"] for frame in trace["frames"]], [
                    "market_update",
                    "end_of_packet",
                ])
                self.assertEqual(
                    trace["frames"][0]["books"][0]["instrument"],
                    "KURU1.MONUSDC",
                )
                self.assertEqual(
                    trace["frames"][1]["update"]["packet_exchanges"],
                    ["KURU"],
                )
                self.assertEqual(
                    trace["frames"][1]["update"]["packet_instruments"],
                    ["KURU1.MONUSDC"],
                )

                with urlopen(server.url, timeout=2) as response:
                    html = response.read().decode("utf-8")
                _assert_viewer_shell(self, html, expected_title)

                with urlopen(f"{server.url}trace.json", timeout=2) as response:
                    served_trace = json.loads(response.read())
                self.assertEqual(served_trace["signals"][0]["id"], signal.id)
                self.assertEqual(
                    served_trace["top_level_signals"],
                    [{"id": signal.id, "label": signal.readable_str()}],
                )
                self.assertEqual(
                    signal.readable_str(),
                    "PriceForSize(KURU1.MONUSDC, qty=10000, metric=mean)",
                )
                self.assertEqual(
                    served_trace["signal_tree"],
                    [{"id": signal.id, "label": signal.readable_str(), "children": []}],
                )
                with urlopen(f"{server.url}trace-manifest.json", timeout=2) as response:
                    manifest = json.loads(response.read())
                self.assertTrue(manifest["lazy_frames"])
                self.assertEqual(manifest["frame_count"], 2)
                self.assertEqual(manifest["packet_count"], 1)
                self.assertEqual(
                    [frame["kind"] for frame in manifest["frames"]],
                    ["market_update", "end_of_packet"],
                )
                self.assertNotIn("signals", manifest["frames"][0])
                self.assertIn("signals", manifest["frames"][1])
                self.assertEqual(
                    manifest["frames"][1]["books"][0]["bids"],
                    [{"price": 1.0, "quantity": 10000.0}],
                )

                with urlopen(f"{server.url}packets/0.json", timeout=2) as response:
                    packet = json.loads(response.read())
                self.assertEqual(packet["packet"], 0)
                self.assertEqual(
                    [frame["kind"] for frame in packet["frames"]],
                    ["market_update", "end_of_packet"],
                )
                self.assertEqual(
                    packet["frames"][0]["books"][0]["instrument"],
                    "KURU1.MONUSDC",
                )
                self.assertEqual(
                    packet["frames"][0]["signals"][signal.id]["formatted"],
                    "1.050000",
                )
                self.assertIn(server.url, stdout.getvalue())
            finally:
                server.shutdown()

    def test_serve_signal_viewer_trace_serves_existing_trace(self) -> None:
        with TemporaryDirectory() as root:
            trace_path = Path(root) / "trace.json"
            _write_single_frame_trace(trace_path)

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                server = serve_signal_viewer_trace(
                    trace_path,
                    title="Existing trace",
                    open_browser=False,
                    block=False,
                )
            try:
                self.assertEqual(server.trace_path, trace_path)
                self.assertIsNotNone(server._trace_store)
                self.assertIsNotNone(server._trace_store._index)
                index_path = _trace_index_path(trace_path)
                self.assertTrue(index_path.is_file())
                with urlopen(server.url, timeout=2) as response:
                    html = response.read().decode("utf-8")
                self.assertIn("<title>Existing trace</title>", html)
                with urlopen(f"{server.url}trace-manifest.json", timeout=2) as response:
                    manifest = json.loads(response.read())
                self.assertTrue(manifest["lazy_frames"])
                self.assertEqual(manifest["frame_count"], 1)
                self.assertIn(server.url, stdout.getvalue())
            finally:
                server.shutdown()

            cached_index = json.loads(index_path.read_text(encoding="utf-8"))
            cached_index["manifest"]["cached_marker"] = "from-index"
            index_path.write_text(json.dumps(cached_index), encoding="utf-8")

            server = serve_signal_viewer_trace(
                trace_path,
                title="Existing trace",
                open_browser=False,
                block=False,
            )
            try:
                with urlopen(f"{server.url}trace-manifest.json", timeout=2) as response:
                    manifest = json.loads(response.read())
                self.assertEqual(manifest["cached_marker"], "from-index")
            finally:
                server.shutdown()

    def test_copy_signal_viewer_trace_index_rebases_for_destination_trace(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            source_path = root_path / "source.trace.json"
            destination_path = root_path / "destination.trace.json"
            _write_single_frame_trace(source_path)
            indexed = _IndexedTrace.from_trace(source_path)
            indexed.close()
            shutil.copyfile(source_path, destination_path)

            self.assertTrue(
                copy_signal_viewer_trace_index(source_path, destination_path)
            )

            destination_index = _trace_index_path(destination_path)
            self.assertTrue(destination_index.is_file())
            payload = json.loads(destination_index.read_text(encoding="utf-8"))
            destination_stat = destination_path.stat()
            self.assertEqual(payload["trace"]["size"], destination_stat.st_size)
            self.assertEqual(payload["trace"]["mtime_ns"], destination_stat.st_mtime_ns)

    def test_annotate_viewer_trace_records_strategy_source(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            trace_path = root_path / "trace.json"
            strategy_path = root_path / "strategy.json"
            left = Constant(1)
            right = Constant(2)
            signal = Expression("s0 + s1", [left, right])
            signal_specs = [
                {"id": left.id, "type": "Constant", "value": 1},
                {"id": right.id, "type": "Constant", "value": 2},
                {
                    "id": signal.id,
                    "type": "Expression",
                    "expression": "s0 + s1",
                    "signals": [left.id, right.id],
                },
            ]
            strategy_path.write_text(
                json.dumps(
                    {
                        "actors": [{"valuation": signal.id}],
                        "signals": signal_specs,
                    }
                ),
                encoding="utf-8",
            )
            _write_single_frame_trace(
                trace_path,
                signals=[
                    {"id": item.id, "label": item.readable_str()}
                    for item in signal.closure()
                ],
            )

            _annotate_viewer_trace(
                trace_path,
                [signal],
                signal_specs=signal_specs,
                strategy_source=strategy_path,
            )

            trace = json.loads(trace_path.read_text(encoding="utf-8"))
            self.assertEqual(trace["strategy_source"], str(strategy_path))
            self.assertEqual(trace["signal_tree_strategy_source"], str(strategy_path))
            self.assertEqual(
                [(child["role"], child["id"]) for child in trace["signal_tree"][0]["children"]],
                [("s0", left.id), ("s1", right.id)],
            )
            self.assertFalse(_enrich_viewer_trace_signal_tree_from_strategy(trace_path))

    def test_serve_signal_viewer_trace_enriches_signal_tree_from_strategy_json(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            actions_csv = root_path / "actions.csv"
            actions_csv.write_text("timestamp,action_type,instrument\n", encoding="utf-8")
            strategy_path = root_path / "strategy.json"
            strategy_path.write_text(
                json.dumps(
                    {
                        "actors": [
                            {"valuation": "LinearCombination:aaaaaaaaaaaaaaaa"}
                        ],
                        "signals": [
                            {
                                "id": "Constant:bbbbbbbbbbbbbbbb",
                                "type": "Constant",
                                "value": 1,
                            },
                            {
                                "id": "Constant:cccccccccccccccc",
                                "type": "Constant",
                                "value": 2,
                            },
                            {
                                "id": "LinearCombination:aaaaaaaaaaaaaaaa",
                                "type": "LinearCombination",
                                "signals": [
                                    "Constant:bbbbbbbbbbbbbbbb",
                                    "Constant:cccccccccccccccc",
                                ],
                                "weights": [0.25, 0.75],
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            trace_path = root_path / "trace.json"
            _write_single_frame_trace(
                trace_path,
                signals=[
                    {
                        "id": "LinearCombination:aaaaaaaaaaaaaaaa",
                        "label": "LinearCombination",
                    },
                    {
                        "id": "Constant:bbbbbbbbbbbbbbbb",
                        "label": "Constant(1)",
                    },
                    {
                        "id": "Constant:cccccccccccccccc",
                        "label": "Constant(2)",
                    },
                ],
                top_level_signals=[
                    {
                        "id": "LinearCombination:aaaaaaaaaaaaaaaa",
                        "label": "LinearCombination",
                    }
                ],
                signal_tree=[
                    {
                        "id": "LinearCombination:aaaaaaaaaaaaaaaa",
                        "label": "LinearCombination",
                        "children": [],
                    }
                ],
                simulation_actions_source=str(actions_csv),
            )

            server = serve_signal_viewer_trace(
                trace_path,
                title="Existing trace",
                open_browser=False,
                block=False,
            )
            try:
                with urlopen(f"{server.url}trace-manifest.json", timeout=2) as response:
                    manifest = json.loads(response.read())
                tree = manifest["signal_tree"][0]
                self.assertEqual(tree["id"], "LinearCombination:aaaaaaaaaaaaaaaa")
                self.assertEqual(
                    [(child["role"], child["id"]) for child in tree["children"]],
                    [
                        ("s0", "Constant:bbbbbbbbbbbbbbbb"),
                        ("s1", "Constant:cccccccccccccccc"),
                    ],
                )
                self.assertEqual(
                    manifest["signal_tree_strategy_source"],
                    str(strategy_path),
                )
            finally:
                server.shutdown()

            saved_trace = json.loads(trace_path.read_text(encoding="utf-8"))
            self.assertEqual(saved_trace["signal_tree"][0]["children"][0]["role"], "s0")

    def test_order_book_ladder_marks_two_sided_levels_without_hiding_price(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            const book = {
              instrument: "BYBIT.MONUSDT",
              bids: [
                { price: 0.0202, quantity: 12780.0 },
                { price: 0.02018, quantity: 41867.0 },
              ],
              asks: [
                { price: 0.0202, quantity: 309420.4 },
                { price: 0.02022, quantity: 310555.3 },
              ],
              best_bid: { price: 0.0202, quantity: 12780.0 },
              best_ask: { price: 0.0202, quantity: 309420.4 },
            };
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            const rows = renderDenseBook(book, meta, null, null);
            this.__result = {
              rows,
              twoSided: rows.find(row => row.includes("book-both-sided")),
            };
            """
        )

        two_sided = result["twoSided"]
        self.assertIsInstance(two_sided, str)
        self.assertIn('class="book-bid-start book-both-sided"', two_sided)
        self.assertIn('class="book-both-price">0.02020</td>', two_sided)
        self.assertIn(
            'title="Bid and ask both have quantity at 0.02020; '
            'bid 12780; ask 309420.4"',
            two_sided,
        )
        self.assertIn('class="ask book-both-quantity quantity"', two_sided)
        self.assertNotIn("B/A", two_sided)

    def test_order_book_ladder_keeps_the_levels_of_a_very_cheap_market_apart(self) -> None:
        # Bitget's PEPE, and Gate's BDX_BTC with more digits.
        for prices in (
            ["0.000003745", "0.000003744", "0.000003743", "0.000003742"],
            ["0.00000113360", "0.00000113359", "0.00000113358", "0.00000113357"],
        ):
            result = _run_order_book_js(
                """
                function frameBooks(frame) { return frame.books || []; }
                const level = price => ({ price: Number(price), quantity: 5 });
                const [ask2, ask1, bid1, bid2] = PRICES.map(level);
                const book = {
                  instrument: "TEST.USD", bids: [bid1, bid2], asks: [ask1, ask2], best_bid: bid1, best_ask: ask1,
                };
                bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
                const rows = renderDenseBook(book, bookMeta(book), null, null);
                this.__result = rows.map(row => row.match(/>(0[.][0-9]+)</)[1]);
                """.replace("PRICES", json.dumps(prices))
            )
            self.assertEqual(result, prices)

    def test_a_long_trace_still_gets_its_timeline(self) -> None:
        result = _run_viewer_js(
            """
            const frames = Array.from({ length: 50000 }, (_, i) => ({
              index: i, kind: "end_of_packet", packet_index: i, timestamp_ns: i,
              books: [{ instrument: "TEST.USD", bids: [], asks: [],
                        best_bid: { price: 10 + i }, best_ask: { price: 11 + i } }],
              signals: { mid: { value: 10.5 + i, is_valid: true } },
            }));
            trace = { frames, signals: [{ id: "mid" }], viewer_instruments: ["TEST.USD"] };
            const { minValue, maxValue } = buildTimelineModel("TEST.USD");
            this.__result = { minValue, maxValue };
            """
        )
        self.assertLess(result["minValue"], result["maxValue"])

    def test_order_book_ladder_ignores_zero_quantity_for_two_sided_levels(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            const book = {
              instrument: "KURU1.MONUSDC",
              bids: [
                { price: 0.018766, quantity: 26630.0 },
              ],
              asks: [
                { price: 0.018766, quantity: 0 },
                { price: 0.018772, quantity: 26642.0 },
              ],
              best_bid: { price: 0.018766, quantity: 26630.0 },
              best_ask: { price: 0.018772, quantity: 26642.0 },
            };
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            const rows = renderDenseBook(book, meta, null, null);
            this.__result = {
              row: rows.find(row => row.includes("0.018766")),
            };
            """
        )

        row = result["row"]
        self.assertIsInstance(row, str)
        self.assertIn('class="bid">0.018766</td>', row)
        self.assertIn('class="bid quantity"', row)
        self.assertNotIn("book-both-sided", row)
        self.assertNotIn("book-both-price", row)

    def test_compact_order_book_keeps_fill_on_existing_market_bid(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            trace = { book_depth: 2, book_depths: {} };
            orderBookCell = (priceKey, orderCellsByPrice) => {
              const entries = orderCellsByPrice?.get(priceKey) || [];
              return '<td class="orders-cell">'
                + entries.map(() => '<span class="order-fill-box">F 1000</span>').join("")
                + '</td>';
            };
            const book = {
              instrument: "KURU1.MONUSDC",
              bids: [
                { price: 0.018766, quantity: 26630.0 },
                { price: 0.018763, quantity: 26642.0 },
              ],
              asks: [
                { price: 0.018772, quantity: 26642.0 },
                { price: 0.018776, quantity: 26630.0 },
              ],
              best_bid: { price: 0.018766, quantity: 26630.0 },
              best_ask: { price: 0.018772, quantity: 26642.0 },
            };
            const orderCellsByPrice = new Map([
              [priceInt(0.018766), [{ side: "sell", fillQuantity: 1000 }]],
            ]);
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            const rows = renderCompactBook(book, meta, orderCellsByPrice);
            const matchingRows = rows.filter(row => row.includes("0.018766"));
            this.__result = {
              matchingRows,
              fillCount: rows.join("").split("order-fill-box").length - 1,
            };
            """
        )

        self.assertEqual(len(result["matchingRows"]), 1)
        self.assertIn('class="book-bid-start"', result["matchingRows"][0])
        self.assertIn('class="bid">0.018766</td>', result["matchingRows"][0])
        self.assertEqual(result["fillCount"], 1)

    def test_compact_order_only_levels_are_colored_by_price_not_order_side(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            trace = { book_depth: 1, book_depths: {} };
            orderBookCell = (priceKey, orderCellsByPrice) => {
              const entries = orderCellsByPrice?.get(priceKey) || [];
              return '<td class="orders-cell">' + entries.map(entry => entry.side).join(",") + '</td>';
            };
            const book = {
              instrument: "KURU1.MONUSDC",
              bids: [
                { price: 0.018765, quantity: 26640.0 },
              ],
              asks: [
                { price: 0.018772, quantity: 26630.0 },
              ],
              best_bid: { price: 0.018765, quantity: 26640.0 },
              best_ask: { price: 0.018772, quantity: 26630.0 },
            };
            const orderCellsByPrice = new Map([
              [priceInt(0.018761), [{ side: "sell" }]],
              [priceInt(0.018775), [{ side: "buy" }]],
              [priceInt(0.018768), [{ side: "sell" }]],
            ]);
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            const rows = renderCompactBook(book, meta, orderCellsByPrice);
            const rowFor = price => rows.find(row => row.includes(price));
            this.__result = {
              belowBid: rowFor("0.018761"),
              aboveAsk: rowFor("0.018775"),
              insideSpread: rowFor("0.018768"),
            };
            """
        )

        self.assertIn('class="bid">0.018761</td>', result["belowBid"])
        self.assertIn("sell", result["belowBid"])
        self.assertIn('class="ask">0.018775</td>', result["aboveAsk"])
        self.assertIn("buy", result["aboveAsk"])
        self.assertIn('class="">0.018768</td>', result["insideSpread"])
        self.assertNotIn('class="bid">0.018768</td>', result["insideSpread"])
        self.assertNotIn('class="ask">0.018768</td>', result["insideSpread"])

    def test_order_book_ladder_caps_continuous_amm_prices_to_eight_decimals(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            const book = {
              instrument: "PENDLE.143.YT_SUSDE_28JAN2027_9BF15C",
              bids: [
                { price: 0.010494236030751503, quantity: 12724.55 },
                { price: 0.010494236010751503, quantity: 10 },
                { price: 0.01047341169209448, quantity: 16302.95 },
              ],
              asks: [
                { price: 0.010926566273688043, quantity: 3589.04 },
                { price: 0.011080896531677986, quantity: 16385.29 },
              ],
              best_bid: { price: 0.010494236030751503, quantity: 12724.55 },
              best_ask: { price: 0.010926566273688043, quantity: 3589.04 },
            };
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            this.__result = {
              priceDecimals: meta.priceDecimals,
              displayedQuantity: sideMap(book.bids).get(priceInt(book.bids[0].price)).quantity,
              originalQuantity: book.bids[0].quantity,
              renderedAsk: formatBookNumber(priceFromInt(priceInt(0.011080896531677986)), meta.priceDecimals),
              renderedBid: formatBookNumber(priceFromInt(priceInt(0.010494236030751503)), meta.priceDecimals),
            };
            """
        )

        self.assertEqual(result["priceDecimals"], 8)
        self.assertEqual(result["displayedQuantity"], 12734.55)
        self.assertEqual(result["originalQuantity"], 12724.55)
        self.assertEqual(result["renderedAsk"], "0.01108090")
        self.assertEqual(result["renderedBid"], "0.01049424")

    def test_multi_level_book_updates_render_compact_table_and_collapse_past_ten(self) -> None:
        result = _run_viewer_js(
            """
            const levels = [];
            for (let i = 0; i < 12; i++) {
              levels.push({
                side: i % 2 === 0 ? "bid" : "ask",
                price: 0.0081 + i * 0.00001,
                qty_before: 150000 + i * 1000,
                qty_after: 153000 + i * 1000,
                level: i,
              });
            }
            const frame = {
              index: 4,
              kind: "market_update",
              update: {
                update_type: "multi_level_book",
                instrument: "COINBASE.MONUSD",
                source_event_type: "Generic(LevelUpdate)",
                update_count: 12,
                updates: levels,
              },
            };
            const collapsed = updateFieldRows(frame);
            expandedMultiLevelFrames.add(4);
            const expanded = updateFieldRows(frame);
            this.__result = { collapsed, expanded };
            """
        )

        self.assertIn("BID", result["collapsed"])
        self.assertIn("ASK", result["collapsed"])
        self.assertEqual(result["collapsed"].count('class="multi-level-row"'), 10)
        self.assertEqual(result["expanded"].count('class="multi-level-row"'), 12)

    def test_leaving_compact_view_centers_the_dense_ladder_instead_of_restoring_its_offset(self) -> None:
        result = _run_viewer_js(
            """
            const scroll = { scrollTop: 0 };
            const panel = { dataset: { instrument: "COINBASE.MONUSD" }, querySelector: () => scroll };
            const orderBooks = { innerHTML: "", querySelectorAll: () => [] };
            document = {
              getElementById: id => (id === "order-books" ? orderBooks : null),
              querySelectorAll: selector => (selector === ".order-book-panel" ? [panel] : []),
              querySelector: selector => (selector === ".order-book-panel .book-scroll" ? scroll : null),
            };
            trace = { viewer_instruments: ["COINBASE.MONUSD"], frames: [] };
            const frame = {
              index: 0,
              kind: "end_of_packet",
              book: {
                instrument: "COINBASE.MONUSD",
                bids: [{ price: 0.008192, quantity: 1932 }],
                asks: [{ price: 0.008198, quantity: 1003 }],
                best_bid: { price: 0.008192 },
                best_ask: { price: 0.008198 },
              },
            };
            // Compact ladders are on screen, then Compact view is unchecked.
            hideEmptyLevels = true;
            renderOrderBooks(frame);
            hideEmptyLevels = false;
            const fromCompact = [...currentBookScrollTops()];
            // Stepping between dense frames still keeps the user's scroll position.
            renderOrderBooks(frame);
            scroll.scrollTop = 102;
            const fromDense = [...currentBookScrollTops()];
            this.__result = { fromCompact, fromDense };
            """
        )

        self.assertEqual(result["fromCompact"], [])
        self.assertEqual(result["fromDense"], [["COINBASE.MONUSD", 102]])

    def test_aligned_reference_ladders_keep_their_own_scroll_position(self) -> None:
        result = _run_viewer_js(
            """
            requestAnimationFrame = callback => callback();
            const scrollStub = () => ({
              scrollTop: 0, scrollHeight: 2000, clientHeight: 224, classList: { toggle() {} }, querySelectorAll: () => [],
            });
            const panelStub = (index, instrument, scroll) => ({
              dataset: { bookIndex: String(index), instrument },
              classList: { contains: () => false },
              querySelector: selector => (selector === ".book" ? { innerHTML: "" } : selector === ".book-scroll" ? scroll : null),
              querySelectorAll: () => [],
            });
            const groupStub = (kind, panels) => {
              const scrolls = panels.map(panel => panel.querySelector(".book-scroll"));
              const body = {
                querySelectorAll: selector => (selector === ".order-book-panel" ? panels : selector === ".book-scroll" ? scrolls : []),
                querySelector: selector => (selector === ".order-book-panel .book-scroll" ? scrolls[0] : null),
              };
              return { dataset: { bookGroup: kind }, querySelector: selector => (selector === ".book-group-body" ? body : null) };
            };
            const tradedScroll = scrollStub();
            const referenceScrolls = [scrollStub(), scrollStub()];
            const tradedPanels = [panelStub(0, "KURU2.MONUSDC", tradedScroll)];
            const referencePanels = [
              panelStub(1, "BINANCE.MONUSDTP", referenceScrolls[0]),
              panelStub(2, "BYBIT.MONUSDTP", referenceScrolls[1]),
            ];
            const groups = [groupStub("traded", tradedPanels), groupStub("reference", referencePanels)];
            const orderBooks = { innerHTML: "", querySelectorAll: () => groups };
            document = {
              getElementById: id => (id === "order-books" ? orderBooks : null),
              querySelectorAll: selector => (selector === ".order-book-panel" ? [...tradedPanels, ...referencePanels] : []),
              querySelector: selector => (selector === ".order-book-panel .book-scroll" ? tradedScroll : null),
            };
            trace = { traded_instruments: ["KURU2.MONUSDC"], frames: [] };
            const level = (price, quantity) => ({ price, quantity });
            const book = instrument => ({
              instrument,
              bids: [level(0.00818, 1000), level(0.00817, 2000)],
              asks: [level(0.00819, 1500), level(0.0082, 2500)],
              best_bid: level(0.00818, 1000),
              best_ask: level(0.00819, 1500),
            });
            const frame = {
              index: 1,
              kind: "end_of_packet",
              books: [book("KURU2.MONUSDC"), book("BINANCE.MONUSDTP"), book("BYBIT.MONUSDTP")],
            };
            hideEmptyLevels = false;
            renderOrderBooks(frame);
            // The user scrolls the traded ladder down and the references to the top, then steps.
            tradedScroll.scrollTop = 302;
            referenceScrolls.forEach(scroll => { scroll.scrollTop = 0; });
            renderOrderBooks(frame);
            this.__result = {
              aligned: Boolean(alignedBookLayout(frame.books.slice(1), new Map())),
              traded: tradedScroll.scrollTop,
              references: referenceScrolls.map(scroll => scroll.scrollTop),
            };
            """
        )

        self.assertTrue(result["aligned"])
        self.assertEqual(result["traded"], 302)
        self.assertEqual(result["references"], [0, 0])

    def test_simulation_response_events_and_pending_order_states(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              simulation_actions: [
                {
                  timestamp_ns: 100,
                  packet_index: 0,
                  action_type: "submit",
                  internal_order_id: "1",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                  time_in_force: "gtc",
                },
                {
                  timestamp_ns: 120,
                  packet_index: 2,
                  action_type: "cancel",
                  internal_order_id: "1",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                },
                {
                  timestamp_ns: 101,
                  packet_index: 0,
                  action_type: "submit",
                  internal_order_id: "3",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.24,
                  quantity: 5,
                  time_in_force: "gtc",
                },
                {
                  timestamp_ns: 130,
                  packet_index: 2,
                  action_type: "submit",
                  internal_order_id: "2",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.25,
                  quantity: 7,
                  time_in_force: "gtc",
                },
                {
                  timestamp_ns: 135,
                  packet_index: 2,
                  action_type: "cancel",
                  internal_order_id: "2",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.25,
                  quantity: 7,
                },
              ],
              simulation_responses: [
                {
                  timestamp_ns: 115,
                  packet_index: 1,
                  response_type: "accepted",
                  internal_order_id: "1",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                  remaining_quantity: 10,
                },
                {
                  timestamp_ns: 116,
                  packet_index: 1,
                  response_type: "accepted",
                  internal_order_id: "3",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.24,
                  quantity: 5,
                  remaining_quantity: 5,
                },
                {
                  timestamp_ns: 140,
                  packet_index: 3,
                  response_type: "cancel_accepted",
                  internal_order_id: "1",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                  remaining_quantity: 0,
                },
              ],
              simulation_fills: [
                {
                  timestamp_ns: 117,
                  packet_index: 1,
                  internal_order_id: "3",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.24,
                  quantity: 5,
                  remaining_quantity: 0,
                },
              ],
            };
            const pendingSubmitFrame = { timestamp_ns: 110, packet_index: 0 };
            const pendingLaterPacketFrame = { timestamp_ns: 112, packet_index: 1 };
            const ackedFrame = { timestamp_ns: 118, packet_index: 1 };
            const pendingCancelFrame = { timestamp_ns: 136, packet_index: 2 };
            const pendingSubmit = orderCellEntryFromOrder(
              simulationOrderState(pendingSubmitFrame).activeOrders[0],
              pendingSubmitFrame
            );
            const pendingLaterPacket = orderCellEntryFromOrder(
              simulationOrderState(pendingLaterPacketFrame).activeOrders[0],
              pendingLaterPacketFrame
            );
            const ackedThisPacket = orderCellEntryFromOrder(
              simulationOrderState(ackedFrame).activeOrders[0],
              ackedFrame
            );
            const pendingCancelOrders = simulationOrderState(pendingCancelFrame).activeOrders;
            const pendingCancelAcked = orderCellEntryFromOrder(
              pendingCancelOrders.find(order => order.internal_order_id === "1"),
              pendingCancelFrame
            );
            const pendingCancelUnacked = orderCellEntryFromOrder(
              pendingCancelOrders.find(order => order.internal_order_id === "2"),
              pendingCancelFrame
            );
            const fillEntries = Array.from(
              bookOrderCellsByPrice({ timestamp_ns: 118, packet_index: 1 }, "KURU1.MONUSDC").values()
            ).flat();
            const fillHtml = fillEntries.map(renderBookOrderEntry).join("");
            const afterCancelAckIds = simulationOrderState({ timestamp_ns: 145, packet_index: 3 })
              .activeOrders.map(order => order.internal_order_id);
            this.__result = {
              ackRow: renderResponseRow(trace.simulation_responses[0]),
              cancelAckRow: renderResponseRow(
                trace.simulation_responses.find(response => response.response_type === "cancel_accepted")
              ),
              pendingSubmit,
              pendingSubmitHtml: renderBookOrderEntry(pendingSubmit),
              pendingLaterPacket,
              pendingLaterPacketHtml: renderBookOrderEntry(pendingLaterPacket),
              ackedThisPacket,
              ackedThisPacketHtml: renderBookOrderEntry(ackedThisPacket),
              pendingCancelAcked,
              pendingCancelAckedHtml: renderBookOrderEntry(pendingCancelAcked),
              pendingCancelUnacked,
              pendingCancelUnackedHtml: renderBookOrderEntry(pendingCancelUnacked),
              fillHtml,
              afterCancelAckIds,
            };
            """
        )

        self.assertIn(">Ack<", result["ackRow"])
        self.assertIn(">Cancel Ack<", result["cancelAckRow"])
        self.assertFalse(result["pendingSubmit"]["acknowledged"])
        self.assertFalse(result["pendingSubmit"]["pendingCancel"])
        self.assertTrue(result["pendingSubmit"]["submittedThisPacket"])
        self.assertIn("pending-submit", result["pendingSubmitHtml"])
        self.assertIn(
            '<span class="order-submit-box">S</span><span class="order-size-box">10</span>',
            result["pendingSubmitHtml"],
        )
        self.assertIn(
            '<span class="order-size-box">10</span><span class="order-id-box">#1</span>',
            result["pendingSubmitHtml"],
        )
        self.assertNotIn("order-cancel-box", result["pendingSubmitHtml"])
        self.assertFalse(result["pendingLaterPacket"]["acknowledged"])
        self.assertFalse(result["pendingLaterPacket"]["submittedThisPacket"])
        self.assertIn("pending-submit", result["pendingLaterPacketHtml"])
        self.assertNotIn("order-submit-box", result["pendingLaterPacketHtml"])
        self.assertTrue(result["ackedThisPacket"]["acknowledged"])
        self.assertFalse(result["ackedThisPacket"]["pendingCancel"])
        self.assertFalse(result["ackedThisPacket"]["submittedThisPacket"])
        self.assertNotIn("pending-submit", result["ackedThisPacketHtml"])
        self.assertNotIn("order-submit-box", result["ackedThisPacketHtml"])
        self.assertIn('class="order-id-box">#1</span>', result["ackedThisPacketHtml"])
        self.assertTrue(result["pendingCancelAcked"]["acknowledged"])
        self.assertTrue(result["pendingCancelAcked"]["pendingCancel"])
        self.assertIn("pending-cancel", result["pendingCancelAckedHtml"])
        self.assertIn('class="order-id-box">#1</span>', result["pendingCancelAckedHtml"])
        self.assertIn('class="order-cancel-box">C</span>', result["pendingCancelAckedHtml"])
        self.assertFalse(result["pendingCancelUnacked"]["acknowledged"])
        self.assertTrue(result["pendingCancelUnacked"]["pendingCancel"])
        self.assertIn("pending-submit", result["pendingCancelUnackedHtml"])
        self.assertIn("pending-cancel", result["pendingCancelUnackedHtml"])
        self.assertIn('class="order-id-box">#2</span>', result["pendingCancelUnackedHtml"])
        self.assertIn('class="order-cancel-box">C</span>', result["pendingCancelUnackedHtml"])
        self.assertIn('class="order-submit-box">S</span>', result["pendingCancelUnackedHtml"])
        self.assertIn(
            '<span class="order-fill-box">F 5</span><span class="order-id-box">#3</span>',
            result["fillHtml"],
        )
        self.assertNotIn("1", result["afterCancelAckIds"])

    def test_filled_only_ladder_order_entry_renders_single_fill_chip(self) -> None:
        result = _run_viewer_js(
            """
            const filledOnly = {
              acknowledged: true,
              internal_order_id: "2",
              fillQuantity: 1000,
              pendingCancel: false,
              price: 0.018766,
              remainingQuantity: 0,
              side: "sell",
              status: "filled",
            };
            this.__result = {
              html: renderBookOrderEntry(filledOnly),
            };
            """
        )

        self.assertIn(
            '<span class="order-fill-box">F 1000</span><span class="order-id-box">#2</span>',
            result["html"],
        )
        self.assertNotIn("order-size-box", result["html"])

    def test_simulation_order_state_uses_frame_order_not_raw_packet_ids(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              simulation_actions: [
                {
                  timestamp_ns: 2_000,
                  frame_index: 20,
                  packet_index: 10,
                  action_type: "submit",
                  internal_order_id: "future-low-packet",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                  time_in_force: "gtc",
                },
              ],
              simulation_responses: [],
              simulation_fills: [],
            };
            this.__result = {
              early: simulationOrderState({ index: 5, timestamp_ns: 1_000, packet_index: 100 })
                .activeOrders.map(order => order.internal_order_id),
              late: simulationOrderState({ index: 25, timestamp_ns: 2_500, packet_index: 110 })
                .activeOrders.map(order => order.internal_order_id),
            };
            """
        )

        self.assertEqual(result["early"], [])
        self.assertEqual(result["late"], ["future-low-packet"])

    def test_simulation_positions_prefer_instrument_positions(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              simulation_actions: [
                {
                  timestamp_ns: 100,
                  frame_index: 10,
                  record_index: 0,
                  action_type: "cancel",
                  instrument: "KURU1.MONUSDC",
                  position_instr: -1000,
                },
              ],
              simulation_responses: [],
              simulation_fills: [
                {
                  timestamp_ns: 200,
                  frame_index: 20,
                  record_index: 0,
                  instrument: "KURU1.MONUSDC",
                  position_instr_after_fill: -2000,
                },
                {
                  timestamp_ns: 201,
                  frame_index: 20,
                  record_index: 1,
                  instrument: "CRYSTAL.MONUSDC",
                  position_instr_after_fill: 12000,
                },
              ],
            };
            const beforeFill = simulationPositionsThroughFrame({ index: 15, timestamp_ns: 150 });
            const afterFill = simulationPositionsThroughFrame({ index: 25, timestamp_ns: 250 });
            this.__result = {
              beforeKuru: beforeFill.get("KURU1.MONUSDC"),
              afterKuru: afterFill.get("KURU1.MONUSDC"),
              afterCrystal: afterFill.get("CRYSTAL.MONUSDC"),
            };
            """
        )

        self.assertEqual(result["beforeKuru"], -1000)
        self.assertEqual(result["afterKuru"], -2000)
        self.assertEqual(result["afterCrystal"], 12000)

    def test_signal_tree_starts_collapsed_and_state_survives_packet_rerender(self) -> None:
        result = _run_viewer_js(
            """
            const tree = {
              id: "parent",
              label: "ParentSignal",
              children: [
                {
                  id: "child",
                  label: "ChildSignal",
                  role: "s0",
                  children: [
                    { id: "grandchild", label: "GrandchildSignal", children: [] },
                  ],
                },
              ],
            };
            trace = { signal_tree: [tree], signals: [] };
            const byId = new Map([
              ["parent", { id: "parent", label: "ParentSignal" }],
              ["child", { id: "child", label: "ChildSignal" }],
              ["grandchild", { id: "grandchild", label: "GrandchildSignal" }],
            ]);
            const firstFrame = {
              signals: {
                parent: { is_valid: true, formatted: "10" },
                child: { is_valid: true, formatted: "1" },
                grandchild: { is_valid: true, formatted: "0.5" },
              },
              notifications: [],
            };
            const nextFrame = {
              signals: {
                parent: { is_valid: true, formatted: "11" },
                child: { is_valid: true, formatted: "2" },
                grandchild: { is_valid: true, formatted: "0.6" },
              },
              notifications: [],
            };

            initializeExpandedSignalIds();
            const initial = renderSignalNode(tree, firstFrame, new Set(), byId, 0, 0);
            const expandedAfterPacket = renderSignalNode(tree, nextFrame, new Set(), byId, 0, 0);
            expandedSignalIds.delete("parent");
            const collapsedAgain = renderSignalNode(tree, nextFrame, new Set(), byId, 0, 0);

            this.__result = {
              initial,
              expandedAfterPacket,
              collapsedAgain,
            };
            """
        )

        self.assertIn('class="signal-toggle"', result["initial"])
        self.assertIn('data-signal-id="parent"', result["initial"])
        self.assertIn('aria-expanded="true"', result["initial"])
        self.assertIn(">-<", result["initial"])
        self.assertIn("ParentSignal", result["initial"])
        self.assertIn("ChildSignal", result["initial"])
        self.assertNotIn("GrandchildSignal", result["initial"])
        self.assertIn('aria-expanded="true"', result["expandedAfterPacket"])
        self.assertIn('<div class="value">11</div>', result["expandedAfterPacket"])
        self.assertIn("ChildSignal", result["expandedAfterPacket"])
        self.assertIn('aria-expanded="false"', result["collapsedAgain"])
        self.assertNotIn("ChildSignal", result["collapsedAgain"])

    def test_end_of_packet_highlights_all_packet_changes_and_shows_deltas(self) -> None:
        result = _run_viewer_js(
            """
            const elements = new Map([
              ["signals", { innerHTML: "" }],
              ["signal-note-text", { textContent: "" }],
            ]);
            document = { getElementById: id => elements.get(id) || null };
            trace = {
              signal_tree: [
                { id: "val", label: "Valuation", children: [] },
                { id: "flat", label: "Flat", children: [] },
              ],
              signals: [
                { id: "val", label: "Valuation" },
                { id: "flat", label: "Flat" },
              ],
              frames: [
                {
                  index: 0,
                  kind: "end_of_packet",
                  packet_index: 0,
                  signals: {
                    val: { is_valid: true, formatted: "0.008100", value: 0.008100 },
                    flat: { is_valid: true, formatted: "1.0", value: 1.0 },
                  },
                  notifications: [],
                },
                {
                  index: 1,
                  kind: "market_update",
                  packet_index: 1,
                  signals: {
                    val: { is_valid: true, formatted: "0.008105", value: 0.008105 },
                    flat: { is_valid: true, formatted: "1.0", value: 1.0 },
                  },
                  notifications: [{ id: "val", value_dirty: true, validity_changed: false }],
                },
                {
                  index: 2,
                  kind: "market_update",
                  packet_index: 1,
                  signals: {
                    val: { is_valid: true, formatted: "0.008105", value: 0.008105 },
                    flat: { is_valid: true, formatted: "1.0", value: 1.0 },
                  },
                  notifications: [],
                },
                {
                  index: 3,
                  kind: "end_of_packet",
                  packet_index: 1,
                  signals: {
                    val: { is_valid: true, formatted: "0.008105", value: 0.008105 },
                    flat: { is_valid: true, formatted: "1.0", value: 1.0 },
                  },
                  notifications: [],
                },
              ],
            };
            buildPacketOrdinals();
            renderSignals(trace.frames[3]);
            const eopHtml = elements.get("signals").innerHTML;
            const eopNote = elements.get("signal-note-text").textContent;
            renderSignals(trace.frames[2]);
            const upd2Html = elements.get("signals").innerHTML;
            const upd2Note = elements.get("signal-note-text").textContent;
            renderSignals(trace.frames[1]);
            const upd1Html = elements.get("signals").innerHTML;
            this.__result = { eopHtml, eopNote, upd2Html, upd2Note, upd1Html };
            """
        )

        self.assertIn('class="signal-node top-level changed"', result["eopHtml"])
        self.assertIn('class="signal-delta up"', result["eopHtml"])
        self.assertIn("+5e-6", result["eopHtml"])
        self.assertEqual(result["eopNote"], "Blue signal rows changed on this packet.")
        self.assertNotIn("changed", result["upd2Html"])
        self.assertNotIn("signal-delta", result["upd2Html"])
        self.assertEqual(result["upd2Note"], "Blue signal rows changed on this update.")
        self.assertIn('class="signal-node top-level changed"', result["upd1Html"])
        self.assertIn("+5e-6", result["upd1Html"])

    def test_lazy_packet_loading_preserves_existing_ladder_dom(self) -> None:
        result = _run_viewer_js(
            """
            const elements = new Map([
              ["range", { textContent: "" }],
              ["position", { innerHTML: "" }],
              ["frame-title", { textContent: "" }],
              ["frame-kind", { textContent: "" }],
              ["order-books", { innerHTML: "<section class=\\"order-book-panel\\">existing ladder</section>" }],
            ]);
            document = {
              getElementById: id => elements.get(id),
            };
            trace = {
              start: "start",
              end: "end",
              viewer_instruments: ["KURU1.MONUSDC"],
              frames: [
                {
                  index: 0,
                  kind: "end_of_packet",
                  packet_index: 0,
                  packet_update_count: 0,
                  timestamp_ns: 1,
                  timestamp: "t0",
                },
                {
                  index: 1,
                  kind: "end_of_packet",
                  packet_index: 1,
                  packet_update_count: 0,
                  timestamp_ns: 2,
                  timestamp: "t1",
                },
              ],
            };
            buildPacketOrdinals();
            renderLoadingFrame(trace.frames[1]);
            this.__result = {
              orderBooks: elements.get("order-books").innerHTML,
              position: elements.get("position").innerHTML,
              frameKind: elements.get("frame-kind").textContent,
            };
            """
        )

        self.assertEqual(
            result["orderBooks"],
            '<section class="order-book-panel">existing ladder</section>',
        )
        self.assertIn("loading packet data", result["position"])
        self.assertEqual(result["frameKind"], "loading")

    def test_order_books_split_traded_and_reference_groups(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              book_depth: 8,
              book_depths: {
                "KURU1.MONUSDC": 20,
                "BINANCE.MONUSDTP": 8,
                "BYBIT.MONUSDT": 8,
                "COINBASE.MONUSD": 8,
              },
              traded_instruments: ["KURU1.MONUSDC"],
              simulation_actions: [],
              simulation_responses: [],
              simulation_fills: [],
              viewer_instruments: ["KURU1.MONUSDC", "BINANCE.MONUSDTP", "BYBIT.MONUSDT", "COINBASE.MONUSD"],
            };
            const books = [
              { instrument: "BINANCE.MONUSDTP", bids: [], asks: [] },
              { instrument: "BYBIT.MONUSDT", bids: [], asks: [] },
              { instrument: "COINBASE.MONUSD", bids: [], asks: [] },
              { instrument: "KURU1.MONUSDC", bids: [], asks: [] },
            ];
            const groups = groupedBooks(books);
            this.__result = {
              traded: groups.traded.map(book => book.instrument),
              reference: groups.reference.map(book => book.instrument),
              tradedRows: bookVisibleRows(books[3]),
              referenceRows: bookVisibleRows(books[0]),
              tradedHtml: orderBookGroupHtml(
                "traded",
                groups.traded.map((book, index) => ({ ...book, index })),
                new Set(),
                new Map()
              ),
              referenceHtml: orderBookGroupHtml(
                "reference",
                groups.reference.map((book, index) => ({ ...book, index })),
                new Set(),
                new Map()
              ),
            };
            """
        )

        self.assertEqual(result["traded"], ["KURU1.MONUSDC"])
        self.assertEqual(
            result["reference"],
            ["BINANCE.MONUSDTP", "BYBIT.MONUSDT", "COINBASE.MONUSD"],
        )
        self.assertEqual(result["tradedRows"], 38)
        self.assertEqual(result["referenceRows"], 16)
        self.assertIn('data-book-group="traded"', result["tradedHtml"])
        self.assertIn('data-book-group="reference"', result["referenceHtml"])
        self.assertIn("--book-visible-levels:38", result["tradedHtml"])
        self.assertIn("--book-visible-levels:16", result["referenceHtml"])
        self.assertIn("--book-viewport-height:784px", result["tradedHtml"])
        self.assertIn("--book-viewport-height:344px", result["referenceHtml"])
        self.assertIn("--reference-book-row-count:2", result["referenceHtml"])
        self.assertNotIn("--reference-book-column-width", result["referenceHtml"])
        self.assertNotIn("book-group-title", result["tradedHtml"])
        self.assertNotIn(">Traded<", result["tradedHtml"])
        self.assertNotIn(">Reference<", result["referenceHtml"])

    def test_simulation_responses_and_fills_come_from_their_own_files(self) -> None:
        """A simulation writes fills to fills.csv and every other response to
        responses.csv; one from before it did has both in responses.csv."""
        with TemporaryDirectory() as root:
            root_path = Path(root)
            actions = root_path / "actions.csv"
            responses = root_path / "responses.csv"
            fills = root_path / "fills.csv"
            for path in (actions, responses):
                path.write_text("timestamp\n", encoding="utf-8")
            paths = _simulation_response_paths
            # Nothing named: both are found beside the actions.
            self.assertEqual(paths(None, None, actions), (responses, responses))
            fills.write_text("timestamp\n", encoding="utf-8")
            self.assertEqual(paths(None, None, actions), (responses, fills))
            # Named files are the only ones read: a responses.csv beside the
            # actions that the run did not name may be stale.
            self.assertEqual(paths(None, fills, actions), (fills, fills))
            self.assertEqual(paths(None, fills, None), (fills, fills))
            self.assertEqual(paths(responses, fills, actions), (responses, fills))
            # A named responses file is read without actions.
            self.assertEqual(paths(responses, fills, None), (responses, fills))
            self.assertEqual(paths(responses, None, actions), (responses, None))
            # An older run's responses.csv, named as both.
            self.assertEqual(paths(responses, responses, None), (responses, responses))
            responses.unlink()
            self.assertEqual(paths(None, None, actions), (None, fills))
            self.assertEqual(paths(None, None, None), (None, None))

    def test_ended_orders_leave_the_book_and_a_refused_cancel_does_not(self) -> None:
        run = self.FIXTURES / "simulations/univ4_monusdc_500_2026-11-29_074510_080000"
        self.assertEqual(
            {r["response_type"] for r in _simulation_responses_from_csv(run / "responses.csv")},
            {"accepted", "rejected", "cancel_accepted", "expired"},
        )
        orders = _run_viewer_js(
            """
            const event = (timestamp_ns, id, fields) => ({
              timestamp_ns, internal_order_id: id, side: "buy", price: 1, quantity: 10, ...fields,
            });
            const respond = (id, response_type) => event(2, id, { response_type });
            trace = {
              simulation_actions: [
                ...["1", "2", "3"].map(id => event(1, id, { action_type: "submit" })),
                event(2, "3", { action_type: "cancel" }),
              ],
              simulation_responses: [
                respond("1", "rejected"),
                respond("2", "accepted"), respond("2", "expired"),
                respond("3", "accepted"), respond("3", "cancel_rejected"),
              ],
            };
            this.__result = simulationOrderState({ timestamp_ns: 3, packet_index: 0 }).activeOrders;
            """
        )
        self.assertEqual(
            [(order["internal_order_id"], order["status"]) for order in orders], [("3", "resting")]
        )
        self.assertFalse(orders[0]["pending_cancel"])

    def test_build_signal_viewer_loads_simulation_actions_from_fixture(self) -> None:
        with TemporaryDirectory() as root:
            fake_signal_sampling = Path(root) / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            actions_csv = (
                self.FIXTURES
                / "simulations/kuru2_coinbase_2026-12-04_150000_151459/actions.csv"
            )
            signal = PriceForSize("KURU2.MONUSDC", target_qty=10000, metric="mean")
            server = build_signal_viewer(
                "KURU2.MONUSDC",
                [signal],
                "2026-12-04 15:00:00Z",
                "2026-12-04 15:01:00Z",
                binary_path=[sys.executable, fake_signal_sampling],
                book_depth=2,
                actions_csv=actions_csv,
                open_browser=False,
                block=False,
            )
            try:
                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(trace["simulation_actions_source"], str(actions_csv))
                self.assertEqual(
                    trace["simulation_responses_source"],
                    str(actions_csv.with_name("responses.csv")),
                )
                self.assertEqual(
                    trace["simulation_fills_source"],
                    str(actions_csv.with_name("fills.csv")),
                )
                actions = trace["simulation_actions"]
                responses = trace["simulation_responses"]
                fills = trace["simulation_fills"]
                self.assertEqual(len(actions), 5108)
                self.assertEqual(len(responses), 5100)
                self.assertEqual(len(fills), 62)

                first = actions[0]
                self.assertEqual(first["timestamp_ns"], 1796396400026230876)
                self.assertEqual(first["timestamp"], "2026-12-04T15:00:00.026230876Z")
                self.assertEqual(first["strategy_id"], "Strategy:default")
                self.assertEqual(first["actor_type"], "Quoter")
                self.assertEqual(first["action_type"], "submit")
                self.assertEqual(first["instrument"], "KURU2.MONUSDC")
                self.assertEqual(first["side"], "buy")
                self.assertAlmostEqual(first["price"], 0.008091)
                self.assertEqual(first["quantity"], 2000.0)
                self.assertTrue(first["fair_value_is_valid"])
                self.assertAlmostEqual(first["fair_value"], 0.0080915)
                self.assertEqual(first["frame_index"], 1)
                self.assertEqual(first["packet_index"], 0)

                cancel = next(
                    action for action in actions if action["action_type"] == "cancel"
                )
                self.assertEqual(cancel["side"], "buy")
                self.assertAlmostEqual(cancel["price"], 0.008091)
                self.assertEqual(cancel["quantity"], 2000.0)
                self.assertEqual(cancel["frame_index"], 1)
                self.assertEqual(cancel["packet_index"], 0)

                first_response = responses[0]
                self.assertEqual(first_response["timestamp_ns"], 1796396400426230876)
                self.assertEqual(first_response["response_type"], "accepted")
                self.assertEqual(first_response["internal_order_id"], "1")
                self.assertEqual(first_response["side"], "buy")
                self.assertAlmostEqual(first_response["price"], 0.008091)
                self.assertEqual(first_response["quantity"], 2000.0)
                self.assertEqual(first_response["remaining_quantity"], 2000.0)
                self.assertEqual(first_response["frame_index"], 1)
                self.assertEqual(first_response["packet_index"], 0)

                cancel_ack = next(
                    response
                    for response in responses
                    if response["response_type"] == "cancel_accepted"
                )
                self.assertEqual(cancel_ack["internal_order_id"], "1")
                self.assertAlmostEqual(cancel_ack["price"], 0.008091)
                self.assertEqual(cancel_ack["quantity"], 2000.0)

                first_fill = fills[0]
                self.assertEqual(first_fill["timestamp_ns"], 1796396404676225342)
                self.assertEqual(first_fill["fill_id"], "sim-fill-1")
                self.assertEqual(first_fill["internal_order_id"], "18")
                self.assertEqual(first_fill["side"], "sell")
                self.assertAlmostEqual(first_fill["price"], 0.008084)
                self.assertEqual(first_fill["quantity"], 2000.0)
                self.assertEqual(first_fill["remaining_quantity"], 0.0)
                self.assertEqual(first_fill["frame_index"], 1)
                self.assertEqual(first_fill["packet_index"], 0)

                with urlopen(server.url, timeout=2) as response:
                    html = response.read().decode("utf-8")
                _assert_viewer_shell(
                    self,
                    html,
                    "Signal viewer: KURU2.MONUSDC "
                    "PriceForSize(KURU2.MONUSDC, qty=10000, metric=mean)",
                )
                self.assertIn('data-panel="actions"', html)

                with urlopen(f"{server.url}trace.json", timeout=2) as response:
                    served_trace = json.loads(response.read())
                self.assertEqual(
                    served_trace["simulation_actions"][0]["internal_order_id"],
                    "1",
                )
                self.assertEqual(
                    served_trace["simulation_responses"][0]["response_type"],
                    "accepted",
                )
                self.assertEqual(
                    served_trace["simulation_fills"][0]["fill_id"],
                    "sim-fill-1",
                )
            finally:
                server.shutdown()

    def test_build_signal_viewer_captures_constituent_signal_tree(self) -> None:
        with TemporaryDirectory() as root:
            fake_signal_sampling = Path(root) / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            left = Constant(1)
            right = Constant(2)
            signal = Expression("s0 + s1", [left, right])
            server = build_signal_viewer(
                "KURU1.MONUSDC",
                [signal],
                "2026-06-29 01:00:00Z",
                "2026-06-29 01:01:00Z",
                binary_path=[sys.executable, fake_signal_sampling],
                book_depth=2,
                open_browser=False,
                block=False,
            )
            try:
                spec = json.loads(server.trace_path.with_name("spec.json").read_text())
                self.assertEqual(spec["output_signals"], [left.id, right.id, signal.id])

                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(
                    [item["id"] for item in trace["signals"]],
                    [left.id, right.id, signal.id],
                )
                self.assertEqual(
                    trace["top_level_signals"],
                    [{"id": signal.id, "label": signal.readable_str()}],
                )
                self.assertEqual(
                    trace["signal_tree"],
                    [
                        {
                            "id": signal.id,
                            "label": signal.readable_str(),
                            "children": [
                                {
                                    "id": left.id,
                                    "label": left.readable_str(),
                                    "role": "s0",
                                    "children": [],
                                },
                                {
                                    "id": right.id,
                                    "label": right.readable_str(),
                                    "role": "s1",
                                    "children": [],
                                },
                            ],
                        }
                    ],
                )
                self.assertEqual(
                    sorted(trace["frames"][0]["signals"]),
                    sorted([left.id, right.id, signal.id]),
                )
            finally:
                server.shutdown()

    def test_build_signal_viewer_accepts_multiple_viewer_instruments(self) -> None:
        with TemporaryDirectory() as root:
            fake_signal_sampling = Path(root) / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            signal = PriceForSize("KURU1.MONUSDC", target_qty=10000, metric="mean")
            server = build_signal_viewer(
                ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                [signal],
                "2026-06-29 01:00:00Z",
                "2026-06-29 01:01:00Z",
                binary_path=[sys.executable, fake_signal_sampling],
                book_depth=2,
                open_browser=False,
                block=False,
            )
            try:
                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(trace["viewer_instrument"], "KURU1.MONUSDC")
                self.assertEqual(
                    trace["viewer_instruments"],
                    ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                )
                self.assertEqual(
                    [book["instrument"] for book in trace["frames"][0]["books"]],
                    ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                )
                self.assertEqual(
                    trace["frames"][1]["update"]["packet_instruments"],
                    ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                )
            finally:
                server.shutdown()

    def test_build_signal_viewer_defaults_to_mixed_book_depths(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            fake_signal_sampling = root_path / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)
            actions_csv = root_path / "actions.csv"
            actions_csv.write_text(
                "\n".join(
                    [
                        "timestamp,action_type,instrument",
                        "1782694800000000000,submit,KURU1.MONUSDC",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            signal = PriceForSize("KURU1.MONUSDC", target_qty=10000, metric="mean")
            server = build_signal_viewer(
                ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                [signal],
                "2026-06-29 01:00:00Z",
                "2026-06-29 01:01:00Z",
                binary_path=[sys.executable, fake_signal_sampling],
                actions_csv=actions_csv,
                open_browser=False,
                block=False,
            )
            try:
                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(trace["book_depth"], 8)
                self.assertEqual(
                    trace["book_depths"],
                    {"KURU1.MONUSDC": 20, "BINANCE.MONUSDTP": 8},
                )
                self.assertEqual(trace["traded_instruments"], ["KURU1.MONUSDC"])
                first_books = {
                    book["instrument"]: book for book in trace["frames"][0]["books"]
                }
                self.assertEqual(len(first_books["KURU1.MONUSDC"]["bids"]), 20)
                self.assertEqual(len(first_books["KURU1.MONUSDC"]["asks"]), 20)
                self.assertEqual(len(first_books["BINANCE.MONUSDTP"]["bids"]), 8)
                self.assertEqual(len(first_books["BINANCE.MONUSDTP"]["asks"]), 8)
            finally:
                server.shutdown()

    def test_simulation_viewer_marks_multi_instrument_books_as_traded(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            fixture = root_path / "kuru2_crystal_coinbase_global"
            fixture.mkdir()
            (fixture / "strategy.json").write_text(
                json.dumps(
                    {
                        "actors": [
                            {
                                "id": "Quoter:kuru2",
                                "type": "Quoter",
                                "valuation": "Midpoint:28a51140ae0ab274",
                                "instrument": "KURU2.MONUSDC",
                                "post_only": True,
                            },
                            {
                                "id": "Quoter:crystal",
                                "type": "Quoter",
                                "valuation": "Midpoint:28a51140ae0ab274",
                                "instrument": "CRYSTAL.MONUSDC",
                                "post_only": True,
                            },
                        ],
                        "signals": [
                            {
                                "id": "Midpoint:28a51140ae0ab274",
                                "type": "Midpoint",
                                "instrument": "COINBASE.MONUSD",
                            }
                        ],
                        "feeds": [
                            {"instrument": "KURU2.MONUSDC"},
                            {"instrument": "CRYSTAL.MONUSDC"},
                            {"instrument": "COINBASE.MONUSD"},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            (fixture / "simulation.json").write_text(
                json.dumps(
                    {
                        "strategy_path": "strategy.json",
                        "market_data_root": str(self.FIXTURES / "market_data"),
                        "instruments": ["KURU2.MONUSDC", "CRYSTAL.MONUSDC", "COINBASE.MONUSD"],
                        "start_ns": 1_796_396_400_000_000_000,
                        "end_ns": 1_796_396_460_000_000_000,
                        "default_tick_size": 0.000001,
                        "simulators": [
                            {"instrument": "KURU2.MONUSDC"},
                            {"instrument": "CRYSTAL.MONUSDC"},
                        ],
                        "output": {
                            "actions_csv": "actions.csv",
                            "responses_csv": "responses.csv",
                            "fills_csv": "fills.csv",
                            "states_csv": "states.csv",
                            "result_json": "result.json",
                        },
                    }
                ),
                encoding="utf-8",
            )
            (fixture / "actions.csv").write_text(
                "timestamp,actor_id,internal_order_id,instrument,action_type,side,price,quantity\n"
                "1796396401000000000,Quoter:kuru2,1,KURU2.MONUSDC,submit,buy,0.01,100\n"
                "1796396402000000000,Quoter:crystal,2,CRYSTAL.MONUSDC,submit,sell,0.02,100\n",
                encoding="utf-8",
            )
            (fixture / "responses.csv").write_text(
                "timestamp,internal_order_id,instrument,response_type,side,price,quantity\n",
                encoding="utf-8",
            )
            (fixture / "fills.csv").write_text(
                "timestamp,actor_id,internal_order_id,instrument,side,price,quantity\n"
                "1796396403000000000,Quoter:kuru2,1,KURU2.MONUSDC,buy,0.01,50\n"
                "1796396404000000000,Quoter:crystal,2,CRYSTAL.MONUSDC,sell,0.02,50\n",
                encoding="utf-8",
            )
            (fixture / "states.csv").write_text(
                "timestamp,instrument,position\n",
                encoding="utf-8",
            )
            (fixture / "result.json").write_text("{}", encoding="utf-8")

            fake_signal_sampling = root_path / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            request = build_simulation_viewer_request(
                fixture,
                repo_root=self.FIXTURES.parent.parent,
                binary_path=[sys.executable, fake_signal_sampling],
                prefer_prebuilt_binary=False,
            )
            server = serve_simulation_viewer(
                request,
                port=0,
                open_browser=False,
                use_cache=False,
                block=False,
            )
            try:
                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(
                    trace["viewer_instruments"],
                    ["KURU2.MONUSDC", "CRYSTAL.MONUSDC", "COINBASE.MONUSD"],
                )
                self.assertEqual(
                    trace["traded_instruments"],
                    ["KURU2.MONUSDC", "CRYSTAL.MONUSDC"],
                )
                self.assertEqual(
                    trace["book_depths"],
                    {
                        "KURU2.MONUSDC": 20,
                        "CRYSTAL.MONUSDC": 20,
                        "COINBASE.MONUSD": 8,
                    },
                )
                first_books = {
                    book["instrument"]: book for book in trace["frames"][0]["books"]
                }
                self.assertEqual(len(first_books["KURU2.MONUSDC"]["bids"]), 20)
                self.assertEqual(len(first_books["CRYSTAL.MONUSDC"]["bids"]), 20)
                self.assertEqual(len(first_books["COINBASE.MONUSD"]["bids"]), 8)
                self.assertTrue(
                    {"KURU2.MONUSDC", "CRYSTAL.MONUSDC"}.issubset(
                        {
                            action["instrument"]
                            for action in trace["simulation_actions"]
                        }
                    )
                )
                self.assertEqual(
                    {fill["instrument"] for fill in trace["simulation_fills"]},
                    {"KURU2.MONUSDC", "CRYSTAL.MONUSDC"},
                )
            finally:
                server.shutdown()

    def test_build_signal_viewer_can_prefetch_from_cloud_storage(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            fake_signal_sampling = root_path / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            market_data_root = root_path / "market_data"
            catalog_root = root_path / "catalog"
            segment_body = b"closed"
            segment_hash = hashlib.sha256(segment_body).hexdigest()
            calls: list[list[str]] = []

            def fake_fetch_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                calls.append(argv)
                if argv[1] == "copy":
                    # A sidecar the bucket does not have: nothing copied.
                    return subprocess.CompletedProcess(argv, 0, "", "")
                local_path = Path(argv[3])
                local_path.parent.mkdir(parents=True, exist_ok=True)
                if argv[2].endswith("/manifest.json"):
                    local_path.write_text(
                        json.dumps(
                            {
                                "schema_version": 1,
                                "exchange": "COINBASE",
                                "instrument": "MONUSD",
                                "channel": "default",
                                "date": "2026-06-29",
                                "segments": [
                                    {
                                        "path": "coinbase/events/MON-USD/2026/06/29/1782694800000000000_1782694860000000000.avro",
                                        "source_stream": "events",
                                        "start_ns": 1782694800000000000,
                                        "end_ns": 1782694860000000000,
                                        "closed": True,
                                        "byte_size": len(segment_body),
                                        "sha256": segment_hash,
                                    },
                                    {
                                        "path": "coinbase/events/MON-USD/2026/06/29/1782698400000000000_1782698460000000000.avro",
                                        "source_stream": "events",
                                        "start_ns": 1782698400000000000,
                                        "end_ns": 1782698460000000000,
                                        "closed": True,
                                        "byte_size": len(segment_body),
                                        "sha256": segment_hash,
                                    }
                                ],
                            }
                        ),
                        encoding="utf-8",
                    )
                else:
                    local_path.write_bytes(segment_body)
                return subprocess.CompletedProcess(argv, 0, "", "")

            signal = PriceForSize("COINBASE.MONUSD", target_qty=10000, metric="mean")
            server = build_signal_viewer(
                "COINBASE.MONUSD",
                [signal],
                "2026-06-29 01:00:00Z",
                "2026-06-29 01:01:00Z",
                market_data_root=market_data_root,
                binary_path=[sys.executable, fake_signal_sampling],
                source_from_cloud=True,
                colo="tok",
                remote="hetzner:team-bucket",
                catalog_root=catalog_root,
                fetch_runner=fake_fetch_runner,
                open_browser=False,
                block=False,
            )
            try:
                # The manifest, the market directory's sidecar, then the segment.
                self.assertEqual([call[1] for call in calls], ["copyto", "copy", "copyto"])
                self.assertEqual(
                    calls[0][2],
                    "hetzner:team-bucket/tok/catalog/v1/COINBASE/MONUSD/default/2026-06-29/manifest.json",
                )
                self.assertEqual(
                    calls[1][-2], "hetzner:team-bucket/tok/market-data/v1/coinbase/events/MON-USD"
                )
                self.assertEqual(
                    calls[2][2],
                    "hetzner:team-bucket/tok/market-data/v1/coinbase/events/MON-USD/2026/06/29/1782694800000000000_1782694860000000000.avro",
                )
                self.assertTrue(
                    (
                        market_data_root
                        / "coinbase/events/MON-USD/2026/06/29/1782694800000000000_1782694860000000000.avro"
                    ).exists()
                )
            finally:
                server.shutdown()

    def test_cloud_catalog_overrides_keep_manifests_separate_by_colo(self) -> None:
        downloads = []

        def fetch(argv: list[str]) -> subprocess.CompletedProcess[str]:
            downloads.append(argv[2])
            destination = Path(argv[3])
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text('{"segments": []}', encoding="utf-8")
            return subprocess.CompletedProcess(argv, 0, "", "")

        with TemporaryDirectory() as root, mock.patch(
            "monte.signal_sampling.signal_viewer._builder.build_viewer_trace",
            side_effect=RuntimeError("stop after prefetch"),
        ):
            catalog = Path(root) / "catalog"
            with mock.patch.dict("os.environ", MARKET_DATA_CATALOG_ROOT=str(catalog)):
                for colo, override in (
                    ("fal", None),
                    ("tok", None),
                    ("fal", catalog / "fal"),
                    ("fal", catalog / "custom"),
                    ("tok", catalog / "custom"),
                ):
                    with self.assertRaisesRegex(RuntimeError, "stop after prefetch"):
                        build_signal_viewer(
                            "COINBASE.MONUSD",
                            [Midpoint("COINBASE.MONUSD")],
                            "2026-06-29 01:00:00Z",
                            "2026-06-29 01:01:00Z",
                            market_data_root=Path(root) / "market_data" / colo,
                            colo=colo,
                            remote="hetzner:team-bucket",
                            catalog_root=override,
                            fetch_runner=fetch,
                        )
            partition = "COINBASE/MONUSD/default/2026-06-29/manifest.json"
            for base in (catalog, catalog / "custom"):
                for colo in ("fal", "tok"):
                    self.assertTrue((base / colo / partition).is_file())
            # An already scoped override reuses the first manifest.
            self.assertEqual(downloads, [
                f"hetzner:team-bucket/{colo}/catalog/v1/{partition}"
                for colo in ("fal", "tok", "fal", "tok")
            ])

    def test_cloud_fetch_covers_the_displayed_books_and_the_warmup(self) -> None:
        start = 1_782_694_800_000_000_000
        viewer = "monte.signal_sampling.signal_viewer"
        with (
            mock.patch(f"{viewer}._prefetch.prefetch_market_data") as fetch,
            mock.patch(f"{viewer}._builder.build_viewer_trace", side_effect=RuntimeError("stop")),
            self.assertRaisesRegex(RuntimeError, "stop"),
        ):
            build_signal_viewer(
                ["KURU2.MONUSDC", "COINBASE.MONUSD"],
                [Midpoint("COINBASE.MONUSD")],
                start,
                start + 60_000_000_000,
                market_data_root="/data/market_data/tok",
                source_from_cloud=True,
                colo="tok",
                remote="hetzner:team-bucket",
                open_browser=False,
                block=False,
            )
        fetched = fetch.call_args.kwargs
        self.assertCountEqual(fetched["instruments"], ["KURU2.MONUSDC", "COINBASE.MONUSD"])
        self.assertEqual(fetched["start"], start - 10_000_000_000)
        self.assertEqual(fetched["segment_window_start"], start - 10_000_000_000)

    def test_cloud_fetch_reads_the_archives_the_feed_settings_select(self) -> None:
        start = 1_782_694_800_000_000_000
        viewer = "monte.signal_sampling.signal_viewer"
        runner = mock.Mock()
        runner.return_value.stdout = "default/\nbbo/\nexternal_default/\n"
        with (
            mock.patch(f"{viewer}._prefetch.prefetch_market_data") as fetch,
            mock.patch(
                f"{viewer}._builder.build_viewer_trace", side_effect=RuntimeError("stop")
            ) as build,
            self.assertRaisesRegex(RuntimeError, "stop"),
        ):
            build_signal_viewer(
                ["KURU2.MONUSDC", "COINBASE.MONUSD", "BINANCE.MONUSDT"],
                [Midpoint("COINBASE.MONUSD")],
                start,
                start + 60_000_000_000,
                market_data_root="/data/market_data/tok",
                feed_settings={
                    "COINBASE.MONUSD": {"archive_source": "external"},
                    "BINANCE.MONUSDT": {"archive_channel": "bbo"},
                },
                source_from_cloud=True,
                fetch_runner=runner,
                colo="tok",
                remote="hetzner:team-bucket",
                open_browser=False,
                block=False,
            )
        runner.assert_called_once_with([
            "rclone", "lsf", "--dirs-only", "hetzner:team-bucket/tok/catalog/v1/COINBASE/MONUSD"
        ])
        settings = build.call_args.kwargs["spec_payload"]["feed_settings"]
        self.assertEqual(settings["COINBASE.MONUSD"]["archive_channel"], "default")
        self.assertEqual(
            {call.kwargs["channel"]: call.kwargs["instruments"] for call in fetch.call_args_list},
            {
                "default": ["KURU2.MONUSDC"],
                "external_default": ["COINBASE.MONUSD"],
                "bbo": ["BINANCE.MONUSDT"],
            },
        )

    def test_cloud_fetch_resolves_external_channels_before_replay(self) -> None:
        viewer = "monte.signal_sampling.signal_viewer"
        instrument = "BINANCE.MONUSDT"
        settings = {instrument: {"archive_source": "external"}}
        start = 1_782_694_800_000_000_000
        for listing, catalog_channel, archive_channel, error in (
            ("default/\nbbo/\n", "bbo", "bbo", None),
            ("external_external_bbo/\n", "external_external_bbo", "external_bbo", None),
            ("default/\n", None, None, "no external archive"),
            ("bbo/\ntrades/\n", None, None, "set archive_channel"),
        ):
            runner = mock.Mock()
            runner.return_value.stdout = listing
            with (
                self.subTest(listing=listing),
                mock.patch(f"{viewer}._prefetch.prefetch_market_data") as fetch,
                mock.patch(
                    f"{viewer}._builder.build_viewer_trace", side_effect=RuntimeError("stop")
                ) as build,
            ):
                with self.assertRaisesRegex(ValueError if error else RuntimeError, error or "stop"):
                    build_signal_viewer(
                        [instrument], [Midpoint(instrument)], start, start + 60_000_000_000,
                        feed_settings=settings, colo="tok", remote="hetzner:team-bucket",
                        fetch_runner=runner, open_browser=False, block=False,
                    )
                self.assertNotIn("archive_channel", settings[instrument])
                if error:
                    fetch.assert_not_called()
                    build.assert_not_called()
                else:
                    self.assertEqual(fetch.call_args.kwargs["channel"], catalog_channel)
                    replay = build.call_args.kwargs["spec_payload"]["feed_settings"]
                    self.assertEqual(replay[instrument]["archive_channel"], archive_channel)

    def test_signal_viewer_validates_host_origin_and_sets_security_headers(
        self,
    ) -> None:
        with TemporaryDirectory() as root:
            trace_path = Path(root) / "trace.json"
            _write_single_frame_trace(trace_path)
            server = serve_signal_viewer_trace(
                trace_path,
                title="Security test",
                open_browser=False,
                block=False,
            )
            try:
                assert server._httpd is not None
                host, port = server._httpd.server_address[:2]

                def request(
                    path: str,
                    *,
                    host_header: str | None = f"{host}:{port}",
                    origin_header: str | None = None,
                ) -> tuple[int, dict[str, str], bytes]:
                    conn = http.client.HTTPConnection(host, port, timeout=2)
                    try:
                        conn.putrequest("GET", path, skip_host=True)
                        if host_header is not None:
                            conn.putheader("Host", host_header)
                        if origin_header is not None:
                            conn.putheader("Origin", origin_header)
                        conn.endheaders()
                        resp = conn.getresponse()
                        body = resp.read()
                        headers = {k.lower(): v for k, v in resp.getheaders()}
                        return resp.status, headers, body
                    finally:
                        conn.close()

                # Valid loopback requests succeed and include anti-framing / no-store headers.
                for path in ("/", "/trace.json", "/trace-manifest.json", "/packets/0.json"):
                    status, headers, _ = request(path)
                    self.assertEqual(status, 200, path)
                    self.assertEqual(headers.get("x-frame-options"), "DENY")
                    self.assertEqual(
                        headers.get("content-security-policy"),
                        "frame-ancestors 'none'",
                    )
                    self.assertEqual(headers.get("x-content-type-options"), "nosniff")
                    self.assertEqual(headers.get("cache-control"), "no-store")

                # Loopback aliases and forwarded loopback ports are accepted.
                for valid_host in (
                    f"localhost:{port}",
                    f"LOCALHOST:{port}",
                    f"[::1]:{port}",
                    "localhost:9999",
                    "127.0.0.1",
                ):
                    status, _, _ = request("/trace-manifest.json", host_header=valid_host)
                    self.assertEqual(status, 200, valid_host)

                # DNS-rebinding / foreign / missing / malformed Host headers are rejected.
                for bad_host in (
                    None,
                    "",
                    f"attacker.example:{port}",
                    "attacker.example",
                    f"127.0.0.1.attacker.example:{port}",
                    f"localhost.attacker.example:{port}",
                    f"127.0.0.1@attacker.example:{port}",
                    "127.0.0.1:notaport",
                    "127.0.0.1:70000",
                ):
                    for path in ("/", "/trace.json", "/trace-manifest.json", "/packets/0.json"):
                        status, headers, _ = request(path, host_header=bad_host)
                        self.assertEqual(status, 421, (bad_host, path))
                        self.assertEqual(headers.get("x-frame-options"), "DENY")

                # Same-origin Origin headers are accepted (including over forwarded port).
                status, _, _ = request(
                    "/trace-manifest.json",
                    host_header=f"{host}:{port}",
                    origin_header=f"http://{host}:{port}",
                )
                self.assertEqual(status, 200)
                status, _, _ = request(
                    "/trace-manifest.json",
                    host_header="localhost:9999",
                    origin_header="http://localhost:9999",
                )
                self.assertEqual(status, 200)

                # Cross-origin, null, and mismatched-port Origin headers are rejected.
                other_port = port + 1 if port < 65535 else port - 1
                for bad_origin in (
                    "null",
                    "https://attacker.example",
                    f"http://attacker.example:{port}",
                    f"http://localhost:{port}",
                    f"http://{host}:{other_port}",
                    f"http://{host}:{port}/extra",
                ):
                    status, _, _ = request(
                        "/trace-manifest.json",
                        host_header=f"{host}:{port}",
                        origin_header=bad_origin,
                    )
                    self.assertEqual(status, 403, bad_origin)
            finally:
                server.shutdown()


def _assert_viewer_shell(
    case: unittest.TestCase,
    html: str,
    expected_title: str,
) -> None:
    case.assertIn(f"<title>{expected_title}</title>", html)
    case.assertIn('aria-label="Packet navigation"', html)
    case.assertIn('id="order-books"', html)
    case.assertIn('data-panel="timeline"', html)
    case.assertIn('data-panel="update"', html)
    case.assertIn('data-panel="signals"', html)


def _run_order_book_js(script: str) -> dict[str, object]:
    node = shutil.which("node")
    if node is None:
        raise unittest.SkipTest("node is required for signal viewer JS tests")

    asset_path = (
        Path(__file__).resolve().parents[1]
        / "src/monte/signal_sampling/signal_viewer/assets/order_book.js"
    )
    wrapper = f"""
const fs = require("fs");
const vm = require("vm");
const context = {{
  console,
  orderBookCell: () => "",
}};
vm.createContext(context);
vm.runInContext(fs.readFileSync({json.dumps(str(asset_path))}, "utf8"), context);
vm.runInContext({json.dumps(script)}, context);
console.log(JSON.stringify(context.__result));
"""
    result = subprocess.run(
        [node, "-e", wrapper],
        text=True,
        capture_output=True,
        check=True,
    )
    return json.loads(result.stdout)


def _run_viewer_js(script: str) -> dict[str, object]:
    node = shutil.which("node")
    if node is None:
        raise unittest.SkipTest("node is required for signal viewer JS tests")

    viewer_script = (
        _viewer_html("Signal viewer: test")
        .split("<script>\n", 1)[1]
        .rsplit("\n</script>", 1)[0]
        .split("\nboot().catch(error => {", 1)[0]
    )
    with TemporaryDirectory() as root:
        script_path = Path(root) / "viewer.js"
        script_path.write_text(viewer_script, encoding="utf-8")
        wrapper = f"""
const fs = require("fs");
const vm = require("vm");
const context = {{
  console,
}};
vm.createContext(context);
vm.runInContext(fs.readFileSync({json.dumps(str(script_path))}, "utf8"), context);
vm.runInContext({json.dumps(script)}, context);
console.log(JSON.stringify(context.__result));
"""
        result = subprocess.run(
            [node, "-e", wrapper],
            text=True,
            capture_output=True,
            check=True,
        )
    return json.loads(result.stdout)


_FAKE_SIGNAL_SAMPLING = """\
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--trace-json", action="store_true")
parser.add_argument("--viewer-instrument", action="append", required=True)
parser.add_argument("--book-depth", type=int, required=True)
parser.add_argument("--viewer-instrument-depth", action="append", default=[])
parser.add_argument("--spec", required=True)
parser.add_argument("--output-path", required=True)
args = parser.parse_args()

spec = json.loads(Path(args.spec).read_text())
signal_ids = spec["output_signals"]
viewer_instrument = args.viewer_instrument[0]
book_depths = {instrument: args.book_depth for instrument in args.viewer_instrument}
for item in args.viewer_instrument_depth:
    instrument, raw_depth = item.split("=", 1)
    book_depths[instrument] = int(raw_depth)

def book(instrument):
    depth = book_depths[instrument]
    return {
        "instrument": instrument,
        "bids": [
            {"price": 1.0 - level * 0.01, "quantity": 10000.0 + level}
            for level in range(depth)
        ],
        "asks": [
            {"price": 1.1 + level * 0.01, "quantity": 10000.0 + level}
            for level in range(depth)
        ],
        "best_bid": {"price": 1.0, "quantity": 10000.0},
        "best_ask": {"price": 1.1, "quantity": 10000.0},
    }

def _parse_ts_ns(raw):
    if isinstance(raw, int):
        return raw
    text = str(raw).strip()
    if text.endswith(" GMT"):
        text = text[:-4] + "+00:00"
    elif text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1_000_000_000)

start_ns = _parse_ts_ns(spec["start_ts"])
end_ns = _parse_ts_ns(spec["end_ts"])

trace = {
    "schema_version": 1,
    "viewer_instrument": viewer_instrument,
    "viewer_instruments": args.viewer_instrument,
    "start_ns": start_ns,
    "end_ns": end_ns,
    "start": spec["start_ts"],
    "end": spec["end_ts"],
    "book_depth": args.book_depth,
    "book_depths": book_depths,
    "signals": [{"id": signal_id, "label": signal_id} for signal_id in signal_ids],
    "frames": [
        {
            "index": 0,
            "kind": "market_update",
            "packet_index": 0,
            "packet_update_index": 0,
            "packet_update_count": 1,
            "timestamp_ns": start_ns,
            "timestamp": spec["start_ts"],
            "update": {
                "update_type": "book",
                "instrument": viewer_instrument,
                "source_event_type": "fixture",
                "side": "buy",
                "price": 1.0,
                "qty_after": 10000.0,
            },
            "book": book(viewer_instrument),
            "books": [book(instrument) for instrument in args.viewer_instrument],
            "signals": {
                signal_id: {"is_valid": True, "formatted": "1.050000", "value": 1.05}
                for signal_id in signal_ids
            },
            "notifications": [],
        },
        {
            "index": 1,
            "kind": "end_of_packet",
            "packet_index": 0,
            "packet_update_index": None,
            "packet_update_count": 1,
            "timestamp_ns": start_ns,
            "timestamp": spec["start_ts"],
            "update": {
                "update_type": "end_of_packet",
                "packet_exchanges": ["KURU"],
                "packet_instruments": args.viewer_instrument,
            },
            "book": book(viewer_instrument),
            "books": [book(instrument) for instrument in args.viewer_instrument],
            "signals": {
                signal_id: {"is_valid": True, "formatted": "1.050000", "value": 1.05}
                for signal_id in signal_ids
            },
            "notifications": [
                {"id": signal_id, "value_dirty": True, "validity_changed": False}
                for signal_id in signal_ids
            ],
        },
    ],
}
Path(args.output_path).write_text(json.dumps(trace), encoding="utf-8")
"""


if __name__ == "__main__":
    unittest.main()
