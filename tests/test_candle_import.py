"""Venue wire formats, closed windows and exact coverage without network access."""

from http.client import IncompleteRead
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from monte.candles import download_candles

DAY = 86_400_000
OHLC = ["12", "14", "11", "13"]


class CandleImportTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "candles.jsonl"

    def download(self, instrument, count=1):
        download_candles(self.path, instrument=instrument, interval="1d", start_ns=0, end_ns=count * DAY * 1_000_000)
        header, *candles = map(json.loads, self.path.read_text().splitlines())
        self.assertEqual(
            header, dict(instrument=instrument, interval_ns=DAY * 1_000_000, start_ns=0, end_ns=count * DAY * 1_000_000)
        )
        return candles

    @patch("monte.market_data.candles._request")
    def test_binance_half_open_pages_and_native_market(self, request):
        self.path = self.path.parent / "data" / "candles.jsonl"

        def row(i):
            return [i * DAY, *OHLC, "10", (i + 1) * DAY - 1, "120"]

        request.side_effect = [[row(0), row(1)], [row(2)], [row(0)]]
        with patch.dict("monte.market_data.candles._PAGE_SIZE", BINANCE=2):
            rows = self.download("BINANCE.BTCUSDT", 3)
        self.assertEqual([row["start_ns"] for row in rows], [0, DAY * 1_000_000, 2 * DAY * 1_000_000])
        self.assertEqual(rows[0]["volume"], 10)
        first, second = request.call_args_list
        self.assertIn("/api/v3/klines", first.args[0])
        self.assertEqual(first.kwargs["endTime"], 2 * DAY - 1)
        self.assertEqual(second.kwargs["startTime"], 2 * DAY)
        self.assertEqual(second.kwargs["limit"], 1)
        self.download("BINANCE.BTCUSDTP")
        self.assertIn("/fapi/v1/klines", request.call_args.args[0])
        self.assertEqual(request.call_args.kwargs["symbol"], "BTCUSDT")

    @patch("monte.market_data.candles.time.sleep")
    @patch("monte.market_data.candles.urlopen")
    def test_retries_interrupted_and_throttled_pages(self, urlopen, sleep):
        for instrument, error, page in (
            (
                "BYBIT.BTCUSDTP",
                {"retCode": 10006, "retMsg": "rate limit"},
                {
                    "retCode": 0,
                    "time": DAY,
                    "result": {"symbol": "BTCUSDT", "category": "linear", "list": [["0", *OHLC, "5", "60"]]},
                },
            ),
            (
                "OKX.BTCUSDTP",
                {"code": "50011", "msg": "rate limit"},
                {"code": "0", "data": [["0", *OHLC, "500", "5", "60", "1"]]},
            ),
        ):
            with self.subTest(instrument=instrument):
                urlopen.side_effect = [
                    BytesIO(json.dumps(error).encode()),
                    IncompleteRead(b""),
                    BytesIO(json.dumps(page).encode()),
                ]
                self.assertEqual(self.download(instrument)[0]["volume"], 5)
                self.assertEqual(sleep.call_count, 2)
                sleep.reset_mock()

    @patch("monte.market_data.candles._request")
    def test_bybit_reverses_newest_first_and_checks_market(self, request):
        result = dict(category="linear", symbol="BTCUSDT", list=[[str(DAY), *OHLC, "5", "60"], ["0", *OHLC, "0", "0"]])
        request.return_value = dict(retCode=0, result=result, time=2 * DAY)
        self.assertEqual([row["volume"] for row in self.download("BYBIT.BTCUSDTP", 2)], [0, 5])
        self.assertEqual(request.call_args.kwargs["interval"], "D")
        with self.assertRaisesRegex(ValueError, "wrong Bybit market"):
            self.download("BYBIT.BTCUSDT", 2)
        request.return_value["time"] -= 1
        with self.assertRaisesRegex(ValueError, "closed"):
            self.download("BYBIT.BTCUSDTP", 2)

    @patch("monte.market_data.candles.urlopen")
    def test_scheduled_close_does_not_prove_the_candle_has_closed(self, urlopen):
        response = BytesIO(json.dumps([[0, *OHLC, "10", DAY - 1]]).encode())
        response.headers = {"Date": "Thu, 01 Jan 1970 23:59:59 GMT"}
        urlopen.return_value = response
        with self.assertRaisesRegex(ValueError, "closed"):
            self.download("BINANCE.BTCUSDT")
        self.assertFalse(self.path.exists())

    @patch("monte.market_data.candles._request")
    def test_okx_base_volume_and_confirmation(self, request):
        row = ["0", *OHLC, "500", "5", "60", "1"]
        request.return_value = dict(code="0", data=[row])
        self.assertEqual(self.download("OKX.BTCUSDTP")[0]["volume"], 5)
        self.assertEqual(request.call_args.kwargs, dict(instId="BTC-USDT-SWAP", bar="1Dutc", after=DAY, limit=1))
        self.assertEqual(self.download("OKX.BTCUSDT")[0]["volume"], 500)
        row[-1] = "0"
        with self.assertRaisesRegex(ValueError, "unconfirmed"):
            self.download("OKX.BTCUSDT")

    @patch("monte.market_data.candles._request")
    def test_hyperliquid_uses_coin_and_rejects_truncation(self, request):
        request.return_value = [dict(t=0, T=DAY - 1, i="1d", s="BTC", o="12", h="14", l="11", c="13", v="5")]
        self.assertEqual(
            self.download("HYPERLIQUID.BTCUSDCP")[0], dict(start_ns=0, open=12, high=14, low=11, close=13, volume=5)
        )
        self.assertEqual(
            request.call_args.kwargs["body"],
            {"type": "candleSnapshot", "req": dict(coin="BTC", interval="1d", startTime=0, endTime=DAY - 1)},
        )
        request.return_value = []
        with self.assertRaisesRegex(ValueError, "5000"):
            self.download("HYPERLIQUID.BTCUSDCP")

    @patch("monte.market_data.candles._request")
    def test_hyperliquid_markets_in_thousands_keep_their_lower_case_k(self, request):
        for coin in ("kPEPE", "KAS"):
            candle = dict(t=0, T=DAY - 1, i="1d", s=coin, o="12", h="14", l="11", c="13", v="5")
            request.side_effect = [{"universe": [{"name": "KAS"}, {"name": "kPEPE"}]}, [candle]]
            self.assertEqual(self.download(f"HYPERLIQUID.{coin.upper()}USDCP")[0]["volume"], 5)
            self.assertEqual(request.call_args.kwargs["body"]["req"]["coin"], coin)

    @patch("monte.market_data.candles._request")
    def test_okx_paginates_at_history_candles_limit(self, request):
        def page(start_idx, end_idx):
            rows = [[str(i * DAY), *OHLC, "500", "5", "60", "1"] for i in range(end_idx - 1, start_idx - 1, -1)]
            return dict(code="0", data=rows)

        request.side_effect = [page(0, 100), page(100, 101)]
        rows = self.download("OKX.BTCUSDTP", 101)
        self.assertEqual(len(rows), 101)
        self.assertEqual(rows[0]["start_ns"], 0)
        self.assertEqual(rows[-1]["start_ns"], 100 * DAY * 1_000_000)
        first, second = request.call_args_list
        self.assertEqual(first.kwargs, dict(instId="BTC-USDT-SWAP", bar="1Dutc", after=100 * DAY, limit=100))
        self.assertEqual(second.kwargs, dict(instId="BTC-USDT-SWAP", bar="1Dutc", after=101 * DAY, limit=1))

    @patch("monte.market_data.candles.time.sleep")
    @patch("monte.market_data.candles.urlopen")
    def test_http_error_retries_and_retry_after(self, urlopen, sleep):
        ok_page = {"code": "0", "data": [["0", *OHLC, "500", "5", "60", "1"]]}
        urlopen.side_effect = [
            HTTPError("https://www.okx.com", 429, "Too Many Requests", {"Retry-After": "3"}, BytesIO()),
            BytesIO(json.dumps(ok_page).encode()),
        ]
        self.assertEqual(self.download("OKX.BTCUSDTP")[0]["volume"], 5)
        sleep.assert_called_once_with(3)
        sleep.reset_mock()

        urlopen.side_effect = [
            HTTPError("https://www.okx.com", 429, "Too Many Requests", {"Retry-After": "61"}, BytesIO()),
        ]
        with self.assertRaises(HTTPError):
            self.download("OKX.BTCUSDTP")
        sleep.assert_not_called()

        urlopen.side_effect = [
            HTTPError("https://www.okx.com", 400, "Bad Request", {}, BytesIO()),
        ]
        with self.assertRaises(HTTPError):
            self.download("OKX.BTCUSDTP")
        sleep.assert_not_called()

    @patch("monte.market_data.candles._request")
    def test_invalid_ranges_fail_before_fetch(self, request):
        with patch("time.time_ns", return_value=DAY * 1_000_000 - 1):
            with self.assertRaisesRegex(ValueError, "closed candles"):
                self.download("BINANCE.BTCUSDT")
        for instrument in ("BYBIT.BTCUSD", "OKX.BTC", "HYPERLIQUID.BTCUSDT", "UNKNOWN.BTCUSDT"):
            with self.assertRaisesRegex(ValueError, "unsupported"):
                self.download(instrument)
        with self.assertRaisesRegex(ValueError, "unsupported candle interval"):
            download_candles(self.path, instrument="BINANCE.BTCUSDT", interval="2m", start_ns=0, end_ns=DAY * 1_000_000)
        for start_ns, end_ns in (
            (1, DAY * 1_000_000),
            (0, DAY * 1_000_000 + 1),
            (DAY * 1_000_000, DAY * 1_000_000),
            (-DAY * 1_000_000, DAY * 1_000_000),
            (False, DAY * 1_000_000),
        ):
            with self.subTest(start_ns=start_ns, end_ns=end_ns):
                with self.assertRaisesRegex(ValueError, "closed candles"):
                    download_candles(
                        self.path, instrument="BINANCE.BTCUSDT", interval="1d", start_ns=start_ns, end_ns=end_ns
                    )
        request.assert_not_called()

    @patch("monte.market_data.candles._request")
    def test_reject_bad_data_and_keep_last_complete_file(self, request):
        self.path.write_text("complete")
        good = [0, *OHLC, "10", DAY - 1]
        for rows in (
            [],
            [good, good],
            [[DAY, *OHLC, "10", 2 * DAY - 1]],
            [[0, *OHLC, "10", DAY]],
            [[0, *OHLC, "-1", DAY - 1]],
            [[0, "15", "14", "11", "13", "1", DAY - 1]],
            [[0, *OHLC, "NaN", DAY - 1]],
        ):
            with self.subTest(rows=rows):
                request.return_value = rows
                with self.assertRaises(ValueError):
                    self.download("BINANCE.BTCUSDT")
                self.assertEqual(self.path.read_text(), "complete")
                self.assertEqual(list(self.path.parent.iterdir()), [self.path])


if __name__ == "__main__":
    unittest.main()
