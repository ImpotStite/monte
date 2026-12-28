"""Download closed historical candles into a local research file."""

from __future__ import annotations

from email.utils import parsedate_to_datetime
from http.client import HTTPException
import json
import math
from pathlib import Path
import re
import time
from typing import Any, Iterator
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from monte._atomic_output import atomic_output

# Fixed UTC intervals common to all four APIs.
_MINUTES = {"1m": 1, "3m": 3, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "2h": 120, "4h": 240, "12h": 720, "1d": 1440}
_PAGE_SIZE = {"BINANCE": 1000, "BYBIT": 1000, "OKX": 100, "HYPERLIQUID": 500}
_NS_PER_MS = 1_000_000


def _request(url: str, *, body: dict | None = None, closed_through_ms: int | None = None, **params: Any) -> Any:
    if params:
        url += "?" + urlencode(params)
    request = Request(
        url,
        data=json.dumps(body).encode() if body else None,
        headers={"Content-Type": "application/json", "User-Agent": "monte-candles/1"},
    )
    for attempt in range(4):
        delay = 2**attempt
        try:
            with urlopen(request, timeout=30) as response:
                page = json.load(response)
                # Binance and Hyperliquid include scheduled close times even
                # on forming candles. Check the server's clock as well.
                if closed_through_ms is not None:
                    date = response.headers.get("Date")
                    if not date or parsedate_to_datetime(date).timestamp() * 1000 < closed_through_ms:
                        raise ValueError("server time does not confirm closed candles")
            # Bybit and OKX can report throttling in a successful HTTP response.
            throttled = isinstance(page, dict) and (page.get("retCode") == 10006 or page.get("code") == "50011")
            if not throttled or attempt == 3:
                return page
        except HTTPError as exc:
            exc.close()
            if exc.code not in (429, 500, 502, 503, 504) or attempt == 3:
                raise
            retry = (exc.headers or {}).get("Retry-After", "")
            if retry.isdecimal():
                # Abort a long cooldown rather than retry before the venue permits.
                if int(retry) > 60:
                    raise
                delay = max(delay, int(retry))
        except (OSError, HTTPException, json.JSONDecodeError):
            if attempt == 3:
                raise
        time.sleep(delay)


def _timestamp(value: Any) -> int:
    if type(value) is int or (isinstance(value, str) and value.isdecimal()):
        return int(value)
    raise ValueError(f"invalid candle timestamp {value!r}")


def _page(
    venue: str,
    base: str,
    perp: bool,
    interval: str,
    start: int,
    end: int,
    count: int,
) -> Iterator[tuple[int, list]]:
    """Normalize venue pages to open time in ms and OHLCV in base units."""
    minutes = _MINUTES[interval]
    step = minutes * 60_000
    symbol = base + "USDT"
    if venue == "BINANCE":
        endpoint = "https://fapi.binance.com/fapi/v1/klines" if perp else "https://api.binance.com/api/v3/klines"
        rows = _request(
            endpoint,
            closed_through_ms=end,
            symbol=symbol,
            interval=interval,
            startTime=start,
            endTime=end - 1,
            limit=count,
        )
        if not isinstance(rows, list):
            raise ValueError(f"Binance kline error {rows!r}")
        for row in rows:
            opened = _timestamp(row[0])
            if _timestamp(row[6]) != opened + step - 1:
                raise ValueError(f"wrong Binance candle duration at {opened}")
            yield opened, row[1:6]
    elif venue == "BYBIT":
        category = "linear" if perp else "spot"
        response = _request(
            "https://api.bybit.com/v5/market/kline",
            symbol=symbol,
            category=category,
            interval="D" if interval == "1d" else minutes,
            start=start,
            end=end - 1,
            limit=count,
        )
        if response["retCode"] != 0:
            raise ValueError(f"Bybit kline error {response['retMsg']}")
        if _timestamp(response["time"]) < end:
            raise ValueError("Bybit server time does not confirm closed candles")
        result = response["result"]
        if result["symbol"] != symbol or result["category"] != category:
            raise ValueError("wrong Bybit market")
        for row in result["list"]:
            yield _timestamp(row[0]), row[1:6]
    elif venue == "OKX":
        bar = {"12h": "12Hutc", "1d": "1Dutc"}.get(interval, interval.replace("h", "H"))
        response = _request(
            "https://www.okx.com/api/v5/market/history-candles",
            instId=base + ("-USDT-SWAP" if perp else "-USDT"),
            bar=bar,
            after=end,
            limit=count,
        )
        if response["code"] != "0":
            raise ValueError(f"OKX candle error {response['msg']}")
        for row in response["data"]:
            if row[8] != "1":
                raise ValueError(f"unconfirmed OKX candle at {row[0]}")
            # vol counts contracts for swaps. volCcy is then the base quantity.
            yield _timestamp(row[0]), [*row[1:5], row[6 if perp else 5]]
    else:
        rows = _request(
            "https://api.hyperliquid.xyz/info",
            closed_through_ms=end,
            body={
                "type": "candleSnapshot",
                "req": {"coin": base, "interval": interval, "startTime": start, "endTime": end - 1},
            },
        )
        if not isinstance(rows, list):
            raise ValueError(f"Hyperliquid candle error {rows!r}")
        for row in rows:
            opened = _timestamp(row["t"])
            if (row["s"], row["i"], _timestamp(row["T"])) != (base, interval, opened + step - 1):
                raise ValueError(f"wrong Hyperliquid market or interval at {opened}")
            yield opened, [row[key] for key in "ohlcv"]


def _candle(opened: int, values: list) -> dict:
    if any(isinstance(v, bool) for v in values):
        raise ValueError(f"invalid OHLCV at {opened}")
    o, h, low, c, volume = map(float, values)
    if not (0 < low <= min(o, c) <= max(o, c) <= h and volume >= 0 and all(map(math.isfinite, (o, h, low, c, volume)))):
        raise ValueError(f"invalid OHLCV at {opened}")
    return dict(start_ns=opened * _NS_PER_MS, open=o, high=h, low=low, close=c, volume=volume)


def download_candles(
    path: str | Path,
    *,
    instrument: str,
    interval: str,
    start_ns: int,
    end_ns: int,
) -> Path:
    """Fetch exactly [start_ns, end_ns), replacing path only after full coverage."""
    venue, _, symbol = instrument.partition(".")
    pattern = r"([A-Z0-9]+)USDCP" if venue == "HYPERLIQUID" else r"([A-Z0-9]+)USDTP?"
    match = re.fullmatch(pattern, symbol)
    if venue not in _PAGE_SIZE or not match:
        raise ValueError(f"unsupported candle instrument {instrument!r}")
    if interval not in _MINUTES:
        raise ValueError(f"unsupported candle interval {interval!r}")
    interval_ns = _MINUTES[interval] * 60_000_000_000
    if (
        type(start_ns) is not int
        or type(end_ns) is not int
        or not 0 <= start_ns < end_ns
        or start_ns % interval_ns
        or end_ns % interval_ns
        or end_ns > time.time_ns()
    ):
        raise ValueError("expected an aligned, nonempty range of closed candles in UTC nanoseconds")

    base = match[1]
    if venue == "HYPERLIQUID" and base.startswith("K"):
        # Markets in thousands are listed with a lower-case k, such as kPEPE.
        listed = _request("https://api.hyperliquid.xyz/info", body={"type": "meta"})["universe"]
        base = next((coin["name"] for coin in listed if coin["name"].upper() == base), base)

    path = Path(path)
    header = dict(instrument=instrument, interval_ns=interval_ns, start_ns=start_ns, end_ns=end_ns)
    step = interval_ns // _NS_PER_MS
    page_ns = interval_ns * _PAGE_SIZE[venue]
    with atomic_output(path) as output:
        print(json.dumps(header), file=output)
        for first in range(start_ns, end_ns, page_ns):
            start = first // _NS_PER_MS
            end = min(first + page_ns, end_ns) // _NS_PER_MS
            count = (end - start) // step
            rows = sorted(
                _page(venue, base, symbol.endswith("P"), interval, start, end, count), key=lambda row: row[0]
            )
            if [t for t, _ in rows] != list(range(start, end, step)):
                hint = " (only the latest 5000 candles are available)" if venue == "HYPERLIQUID" else ""
                raise ValueError(f"{instrument} missing, duplicate or unexpected candles in [{start}, {end}) ms{hint}")
            for opened, values in rows:
                print(json.dumps(_candle(opened, values), allow_nan=False), file=output)
    return path
