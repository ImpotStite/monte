#!/usr/bin/env python3
"""List what gas cost on a chain over time, as a simulation's `gas` takes it.

Prints the `prices` of docs/reference/config-schema.md#changing-gas-prices: for
each step, the median base fee of a few of its blocks, and the native token's
price in USD at its start, from DefiLlama.

    python3 scripts/simulation/gas_prices.py --chain-id 1 \\
        --start 2026-12-24T00:00Z --end 2026-12-25T00:00Z > gas_prices.json

The RPC defaults to the chain's public endpoint. It only needs to serve old block
headers, not old state.
"""

from __future__ import annotations

import argparse
from bisect import bisect_right
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from statistics import median
import sys
import time
from typing import Any
import urllib.error
import urllib.request

#: Chain ID to its RPC environment variable, public RPC and DefiLlama token.
CHAINS = {
    1: ("ETHEREUM_RPC_URL", "https://ethereum-rpc.publicnode.com", "ethereum"),
    56: ("BSC_RPC_URL", "https://bsc-rpc.publicnode.com", "binancecoin"),
    143: ("RPC_URL", "https://rpc.monad.xyz", "monad"),
    196: ("XLAYER_RPC_URL", "https://rpc.xlayer.tech", "okb"),
    999: ("HYPEREVM_RPC_URL", "https://rpc.hyperliquid.xyz/evm", "hyperliquid"),
    4663: ("ROBINHOOD_RPC_URL", "https://rpc.mainnet.chain.robinhood.com", "ethereum"),
    8453: ("BASE_RPC_URL", "https://mainnet.base.org", "ethereum"),
    9745: ("PLASMA_RPC_URL", "https://rpc.plasma.to", "plasma"),
    42161: ("ARBITRUM_RPC_URL", "https://arb1.arbitrum.io/rpc", "ethereum"),
}
LLAMA_MAX_POINTS = 500
ATTEMPTS = 6
WORKERS = 4

Block = tuple[int, int]  # timestamp in seconds, base fee in wei


def fetch_json(url: str, payload: Any = None) -> Any:
    data = None if payload is None else json.dumps(payload).encode()
    headers = {"Content-Type": "application/json", "User-Agent": "monte"}
    for attempt in range(ATTEMPTS):
        try:
            request = urllib.request.Request(url, data, headers)
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if (error.code != 429 and error.code < 500) or attempt == ATTEMPTS - 1:
                raise
        except (urllib.error.URLError, TimeoutError):
            if attempt == ATTEMPTS - 1:
                raise
        time.sleep(0.5 * 2**attempt)
    raise AssertionError("unreachable")


def block_reader(rpc_url: str, chain_id: int) -> Callable[[int | str], tuple[int, Block]]:
    """Read a block's number, time and base fee by number, or by `latest`."""

    def call(method: str, params: list[Any]) -> Any:
        payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        for attempt in range(ATTEMPTS):
            answer = fetch_json(rpc_url, payload)
            if answer.get("result") is not None:
                return answer["result"]
            # Some public RPCs report a rate limit in a successful response.
            time.sleep(0.5 * 2**attempt)
        raise RuntimeError(f"{method} {params} failed: {answer.get('error', 'no result')}")

    served = int(call("eth_chainId", []), 16)
    if served != chain_id:
        raise RuntimeError(f"the RPC serves chain {served}, not {chain_id}")

    def read(number: int | str) -> tuple[int, Block]:
        name = number if isinstance(number, str) else hex(number)
        block = call("eth_getBlockByNumber", [name, False])
        return int(block["number"], 16), (
            int(block["timestamp"], 16),
            int(block["baseFeePerGas"], 16),
        )

    return read


def first_block_from(
    read: Callable[[int | str], tuple[int, Block]], timestamp: int
) -> int:
    """The first block at or after `timestamp`, up to a few seconds of blocks.

    Steps back from the latest block at the chain's pace, rather than halving
    the whole chain, because public RPCs often drop the oldest blocks.
    """
    latest, (latest_timestamp, _) = read("latest")
    if latest_timestamp < timestamp:
        raise ValueError("the chain has not reached --end yet")
    number, at = max(latest - 1000, 0), 0
    known, known_at = latest, latest_timestamp
    for _ in range(12):
        at = read(number)[1][0]
        if abs(at - timestamp) <= 2 or number == known:
            break
        pace = max((known_at - at) / (known - number), 1e-3)
        known, known_at = number, at
        number = min(max(number + round((timestamp - at) / pace), 0), latest)
    return number


def base_fees_gwei(blocks: list[Block], starts: list[int]) -> list[float]:
    """The median base fee of the blocks in each step; a step with no sampled
    block keeps the fee before it."""
    steps: list[list[int]] = [[] for _ in starts]
    for timestamp, fee in blocks:
        step = bisect_right(starts, timestamp) - 1
        if step >= 0:
            steps[step].append(fee)
    fees: list[float] = []
    for step in steps:
        if step:
            fees.append(median(step) / 1e9)
        elif fees:
            fees.append(fees[-1])
        else:
            raise RuntimeError("no block sampled in the first step; raise --samples")
    return fees


def token_prices(token: str, starts: list[int], step_s: int) -> list[float]:
    """The token's USD price at each start: the last one known by then."""
    coin = f"coingecko:{token}"
    known: list[tuple[int, float]] = []
    # One step earlier, so that the first start has a price before it.
    at, end = starts[0] - step_s, starts[-1]
    while at <= end:
        span = min((end - at) // step_s + 1, LLAMA_MAX_POINTS)
        url = (
            f"https://coins.llama.fi/chart/{coin}"
            f"?start={at}&span={span}&period={step_s // 60}m"
        )
        points = fetch_json(url)["coins"].get(coin, {}).get("prices", [])
        known += [(point["timestamp"], point["price"]) for point in points]
        at += span * step_s
    known.sort()
    times = [timestamp for timestamp, _ in known]
    prices = []
    for start in starts:
        index = bisect_right(times, start) - 1
        if index < 0 or start - times[index] > max(3 * step_s, 6 * 3600):
            raise RuntimeError(f"DefiLlama has no {token} price near {start}")
        prices.append(known[index][1])
    return prices


def parse_time(text: str) -> int:
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp())


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--chain-id", type=int, required=True, choices=sorted(CHAINS))
    parser.add_argument("--start", type=parse_time, required=True, help="UTC unless it says")
    parser.add_argument("--end", type=parse_time, required=True)
    parser.add_argument("--step-minutes", type=int, default=60)
    parser.add_argument("--samples", type=int, default=6, help="blocks read per step")
    parser.add_argument("--rpc-url", help="default: the chain's variable, then a public RPC")
    parser.add_argument(
        "--no-native-price",
        action="store_true",
        help="leave out native_price, for a quote that is not worth 1 USD",
    )
    args = parser.parse_args()
    if args.end <= args.start or args.step_minutes < 1 or args.samples < 1:
        parser.error("--end must follow --start, and steps and samples must be positive")

    variable, public_rpc, token = CHAINS[args.chain_id]
    read = block_reader(
        args.rpc_url or os.environ.get(variable) or public_rpc, args.chain_id
    )
    step_s = args.step_minutes * 60
    starts = list(range(args.start, args.end, step_s))
    first, last = first_block_from(read, args.start), first_block_from(read, args.end)
    # Spread evenly by number: blocks come at a near constant pace, and each
    # one is filed under its own timestamp.
    count = len(starts) * args.samples
    numbers = sorted({first + (last - first) * i // count for i in range(count)})
    with ThreadPoolExecutor(WORKERS) as pool:
        blocks = [block for _, block in pool.map(read, numbers)]
    entries: list[dict[str, float]] = [
        {"start_ns": start * 10**9, "base_fee_gwei": fee}
        for start, fee in zip(starts, base_fees_gwei(blocks, starts))
    ]
    if not args.no_native_price:
        for entry, price in zip(entries, token_prices(token, starts, step_s)):
            entry["native_price"] = price
    json.dump(entries, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
