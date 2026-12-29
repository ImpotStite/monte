"""The instruments each recorder unit records.

Each recorder entry in the production services config lists its recorded
instruments under ``instruments``. There is no "everything": every unit lists
what it records. Generation writes each list to the unit's own JSON file,
``{"instruments": [...]}``, and the unit points the recorder at it through
``MARKET_DATA_RECORDED_INSTRUMENTS``. The recorder refuses to start without
it, so the choice is always explicit and local to the host.

Every recorder resolves its own market definitions, so each lists the
venue's native IDs and names the market itself: Hyperliquid takes
``{"coin": "xyz:ANT"}``, Lighter ``{"market_index": 91}``, ATLAS
``{"market_id": 4294967297}``, Kuru, KURU2, and
Crystal ``{"market_address": "0x..."}``,
Uniswap v3 ``{"chain_id": 143, "pool_address": "0x..."}``, Aerodrome / Aero
Slipstream ``{"chain_id": 99901, "pool_address": "0x..."}``, Uniswap v4 the
pool ID and the key it hashes from (``chain_id``, ``pool_id``, ``currency0``,
``currency1``, ``fee``, ``tick_spacing``, ``hooks``), and Binance and Bybit,
whose symbols repeat across spot and perpetuals, ``{"category": "spot",
"symbol": "BTCUSDT"}``. An instrument ID
is never an entry, and a recorder not in ``NATIVE_ID_RECORDERS`` lists
nothing until its entry shape is added there.
"""

from __future__ import annotations

import json
import re
from pathlib import PurePosixPath
from typing import Any

from monte.deployment.pool_keys import univ4_pool_id

RECORDED_INSTRUMENTS_ENV = "MARKET_DATA_RECORDED_INSTRUMENTS"
DEFAULT_RECORDED_INSTRUMENTS_DIR = "/etc/monte/recorded-instruments"
# Where generation writes the files, relative to the bundle.
BUNDLE_DIR = "etc/recorded-instruments"

# Every recorder: the keys each entry has, and the type of each key's value.
NATIVE_ID_RECORDERS: dict[str, dict[str, type]] = {
    "hyperliquid_recorder": {"coin": str},
    "based_recorder": {"category": str, "symbol": str},
    "binance_recorder": {"category": str, "symbol": str},
    "bitget_recorder": {"category": str, "symbol": str},
    "bybit_recorder": {"category": str, "symbol": str},
    "arcus_recorder": {"market": str},
    "bullet_recorder": {"symbol": str},
    "gate_recorder": {"category": str, "symbol": str},
    "ondo_recorder": {"market": str},
    "gum_recorder": {"symbol": str},
    "bulk_recorder": {"symbol": str},
    "kucoin_recorder": {"category": str, "symbol": str},
    "okx_recorder": {"inst_id": str},
    "cdc_recorder": {"instrument_name": str},
    "coinbase_recorder": {"product_id": str},
    "kraken_futures_recorder": {"pair": str},
    "kraken_recorder": {"pair": str},
    "polymarket_recorder": {"token_id": str},
    "kalshi_recorder": {"category": str, "ticker": str},
    "upbit_recorder": {"market": str},
    "edgex_recorder": {"contract_id": str},
    "extended_recorder": {"market": str},
    "lighter_recorder": {"market_index": int},
    "aster_recorder": {"symbol": str},
    "atlas_recorder": {"market_id": int},
    "qfex_recorder": {"symbol": str},
    "phoenix_recorder": {"symbol": str},
    "travix_recorder": {"symbol": str},
    "databento_recorder": {"raw_symbol": str},
    "pyth_recorder": {"pyth_lazer_id": int},
    # A strategy's HelloTrade venue block names the same symbol `native_id`.
    "hellotrade_recorder": {"native_id": str},
    "kuru_recorder": {"market_address": str},
    "aftermath_perps_recorder": {"clearing_house_id": str},
    "kuru2_recorder": {"market_address": str},
    "crystal_recorder": {"market_address": str},
    # A pool is named within its chain, so the chain is part of its native ID.
    "univ3_recorder": {"chain_id": int, "pool_address": str},
    "slipstream_recorder": {"chain_id": int, "pool_address": str},
    "pendle_recorder": {"chain_id": int, "market_address": str},
    "pendle_lob_recorder": {"chain_id": int, "market_address": str},
    # A v4 pool's ID is its key's hash, so the key is listed with it.
    "univ4_recorder": {
        "chain_id": int,
        "pool_id": str,
        "currency0": str,
        "currency1": str,
        "fee": int,
        "tick_spacing": int,
        "hooks": str,
    },
}

# The category each one-category unit (``spot`` or ``perp``) records, as a
# native-ID entry names it: Binance's own ``perp``, Bitget's, Gate's, and
# KuCoin's ``spot`` / ``perp``, Bybit's ``linear``, Kalshi's ``event`` / ``perp``,
# and an OKX instrument ID's ``-SWAP`` suffix.
_NATIVE_CATEGORY = {
    "based_recorder": lambda entry: entry["category"],
    "binance_recorder": lambda entry: entry["category"],
    "bitget_recorder": lambda entry: entry["category"],
    "bybit_recorder": lambda entry: "perp" if entry["category"] == "linear" else entry["category"],
    "gate_recorder": lambda entry: entry["category"],
    "kalshi_recorder": lambda entry: entry["category"],
    "kucoin_recorder": lambda entry: entry["category"],
    "okx_recorder": lambda entry: "perp" if entry["inst_id"].endswith("-SWAP") else "spot",
}


def _entry_shape(keys: dict[str, type]) -> str:
    """How an entry looks, for error messages: ``{"market_index": 0}``."""
    placeholders = {int: "0", str: '"..."'}
    return "{" + ", ".join(f'"{key}": {placeholders[kind]}' for key, kind in keys.items()) + "}"


def _valid_native_id(value: Any, kind: type) -> bool:
    if kind is int:
        return isinstance(value, int) and not isinstance(value, bool) and value >= 0
    return isinstance(value, str) and bool(value) and value == value.strip()


def _check_phoenix_entry(name: str, item: dict[str, Any]) -> None:
    """A Phoenix entry's optional ``asset_id`` is a ``u32``, as the recorder
    reads it."""
    if ASSET_ID_KEY not in item:
        return
    asset_id = item[ASSET_ID_KEY]
    if not _valid_native_id(asset_id, int) or asset_id > _U32_MAX:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; "
            f"asset_id must be an integer from 0 to {_U32_MAX}"
        )


# An entry may name its market for a reader, such as ``"KURU2.MONUSDC"`` beside
# an address. Recorders ignore it; it is never checked against the market.
COMMENT_KEY = "comment"
# Optional overrides per CLMM / on-chain AMM recorder binary.
EXPECTED_INSTRUMENT_KEY = "expected_instrument"
EXPECTED_PT_INSTRUMENT_KEY = "expected_pt_instrument"
EXPECTED_YT_INSTRUMENT_KEY = "expected_yt_instrument"
FACTORY_ADDRESS_KEY = "factory_address"
ROUTER_ADDRESS_KEY = "router_address"
KIND_KEY = "kind"
PRECISION_DECIMAL_KEY = "precision_decimal"
POOL_MANAGER_ADDRESS_KEY = "pool_manager_address"
# A Phoenix entry may pin the listing's asset ID, so a relisted symbol fails
# to resolve instead of recording the new market under the old name.
ASSET_ID_KEY = "asset_id"
_U32_MAX = 2**32 - 1
_EXPECTED_INSTRUMENT_RECORDERS = {
    "univ3_recorder",
    "univ4_recorder",
    "slipstream_recorder",
    "pendle_recorder",
    "pendle_lob_recorder",
}
_FACTORY_ADDRESS_RECORDERS = {"univ3_recorder", "slipstream_recorder", "pendle_recorder"}
_POOL_MANAGER_ADDRESS_RECORDERS = {"univ4_recorder"}
_PENDLE_EXTRA_KEYS = {
    KIND_KEY,
    ROUTER_ADDRESS_KEY,
    EXPECTED_PT_INSTRUMENT_KEY,
    EXPECTED_YT_INSTRUMENT_KEY,
}
_PENDLE_LOB_EXTRA_KEYS = {
    KIND_KEY,
    PRECISION_DECIMAL_KEY,
    EXPECTED_PT_INSTRUMENT_KEY,
    EXPECTED_YT_INSTRUMENT_KEY,
}


def parse_instruments(name: str, binary: str, value: Any) -> tuple[Any, ...]:
    """A recorder entry's ``instruments``: objects naming the venue's own
    IDs, in the shape ``NATIVE_ID_RECORDERS`` gives ``binary``."""
    native_keys = NATIVE_ID_RECORDERS.get(binary)
    if native_keys is None:
        raise ValueError(
            f"recorder {name}: {binary} has no recorded instruments entry shape; "
            "add it to NATIVE_ID_RECORDERS"
        )
    entry_shape = _entry_shape(native_keys)
    if not isinstance(value, list) or not value:
        raise ValueError(
            f"recorder {name}: instruments is required and must be a non-empty list, "
            f"such as [{entry_shape}]; there is no all"
        )
    optional_keys = {COMMENT_KEY}
    if binary in _EXPECTED_INSTRUMENT_RECORDERS:
        optional_keys.add(EXPECTED_INSTRUMENT_KEY)
    if binary in _FACTORY_ADDRESS_RECORDERS:
        optional_keys.add(FACTORY_ADDRESS_KEY)
    if binary in _POOL_MANAGER_ADDRESS_RECORDERS:
        optional_keys.add(POOL_MANAGER_ADDRESS_KEY)
    if binary == "phoenix_recorder":
        optional_keys.add(ASSET_ID_KEY)
    if binary == "pendle_recorder":
        optional_keys.update(_PENDLE_EXTRA_KEYS)
    elif binary == "pendle_lob_recorder":
        optional_keys.update(_PENDLE_LOB_EXTRA_KEYS)
    instruments: list[Any] = []
    seen: list[dict[str, Any]] = []
    lob_precisions: dict[tuple[int, str], int] = {}
    seen_pendle: set[tuple[int, str, str]] = set()
    for item in value:
        extra_keys = set(item) - set(native_keys) if isinstance(item, dict) else set()
        if (
            not isinstance(item, dict)
            or not set(native_keys).issubset(item)
            or not extra_keys.issubset(optional_keys)
            or not isinstance(item.get(COMMENT_KEY, ""), str)
            or any(
                key in item and not _valid_native_id(item[key], str)
                for key in (
                    EXPECTED_INSTRUMENT_KEY,
                    EXPECTED_PT_INSTRUMENT_KEY,
                    EXPECTED_YT_INSTRUMENT_KEY,
                    FACTORY_ADDRESS_KEY,
                    ROUTER_ADDRESS_KEY,
                    KIND_KEY,
                    POOL_MANAGER_ADDRESS_KEY,
                )
            )
            or not all(_valid_native_id(item[key], kind) for key, kind in native_keys.items())
        ):
            optional_names = ", ".join(f'"{key}"' for key in sorted(optional_keys))
            optional_desc = f"string field(s) {optional_names}"
            raise ValueError(
                f"recorder {name}: invalid instrument {item!r}; {binary} takes "
                f"{entry_shape} entries, each optionally with {optional_desc}"
            )
        if binary == "univ4_recorder":
            _check_univ4_pool_id(name, item)
        elif binary == "slipstream_recorder":
            _check_slipstream_entry(name, item)
        elif binary == "phoenix_recorder":
            _check_phoenix_entry(name, item)
        elif binary in ("pendle_recorder", "pendle_lob_recorder"):
            if binary == "pendle_recorder":
                _check_pendle_entry(name, item)
            else:
                _check_pendle_lob_entry(name, item)
            kind = item.get(KIND_KEY, "both")
            sides = ("pt", "yt") if kind == "both" else (kind,)
            addr_lower = item["market_address"].lower()
            if binary == "pendle_lob_recorder":
                precision = item.get(PRECISION_DECIMAL_KEY, 3)
                if lob_precisions.setdefault((item["chain_id"], addr_lower), precision) != precision:
                    raise ValueError(
                        f"recorder {name}: Pendle market {addr_lower} must use one precision_decimal"
                    )
            for side in sides:
                pair = (item["chain_id"], addr_lower, side)
                if pair in seen_pendle:
                    raise ValueError(
                        f"recorder {name}: Pendle market {addr_lower} ({side}) is listed twice"
                    )
                seen_pendle.add(pair)
            instruments.append(item)
            continue
        market = {key: item[key] for key in native_keys}
        if market in seen:
            raise ValueError(f"recorder {name}: instrument {market} is listed twice")
        seen.append(market)
        instruments.append(item)
    # On-chain recorders read one chain through one RPC; pendle_lob_recorder
    # reads Pendle's multi-chain off-chain API across chains in one unit.
    if binary != "pendle_lob_recorder":
        chains = sorted({item["chain_id"] for item in instruments if "chain_id" in native_keys})
        if len(chains) > 1:
            raise ValueError(
                f"recorder {name}: instruments name chains {chains}; one recorder records one chain"
            )
    return tuple(instruments)


_SUPPORTED_SLIPSTREAM_CHAINS = frozenset({8453, 99901})
_SUPPORTED_PENDLE_CHAINS = frozenset({1, 56, 143, 196, 999, 4663, 8453, 9745, 42161})
_SUPPORTED_PENDLE_LOB_CHAINS = frozenset({1, 56, 143, 196, 999, 4663, 8453, 9745, 42161})
_PENDLE_KINDS = frozenset({"pt", "yt", "both"})
_EVM_ADDRESS_RE = re.compile(r"0x[0-9a-fA-F]{40}")


def _check_evm_address(name: str, item: dict[str, Any], field: str, value: str) -> None:
    if _EVM_ADDRESS_RE.fullmatch(value) is None:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; {field} must be a 0x-prefixed 40-hex EVM address"
        )
    if all(ch == "0" for ch in value[2:]):
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; {field} must not be the zero address"
        )


def _check_slipstream_entry(name: str, item: dict[str, Any]) -> None:
    """Validate Slipstream-specific deployment invariants."""
    chain_id = item["chain_id"]
    if isinstance(chain_id, bool) or chain_id not in _SUPPORTED_SLIPSTREAM_CHAINS:
        supported = ", ".join(str(cid) for cid in sorted(_SUPPORTED_SLIPSTREAM_CHAINS))
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; chain_id must be one of {supported}"
        )
    _check_evm_address(name, item, "pool_address", item["pool_address"])
    factory_address = item.get(FACTORY_ADDRESS_KEY)
    if factory_address is not None:
        _check_evm_address(name, item, FACTORY_ADDRESS_KEY, factory_address)
    expected = item.get(EXPECTED_INSTRUMENT_KEY)
    if expected is not None:
        if any(not ch.isprintable() or ch.isspace() for ch in expected):
            raise ValueError(
                f"recorder {name}: invalid instrument {item!r}; expected_instrument must match "
                f"SLIPSTREAM.{chain_id}.<symbol>_<tick_spacing>"
            )
        parts = expected.split(".")
        sym_head, sep, tick_str = parts[2].rpartition("_") if len(parts) == 3 else ("", "", "")
        if (
            len(parts) != 3
            or parts[0] != "SLIPSTREAM"
            or parts[1] != str(chain_id)
            or not sep
            or not sym_head
            or not (tick_str.isascii() and tick_str.isdigit() and int(tick_str) > 0)
        ):
            raise ValueError(
                f"recorder {name}: invalid instrument {item!r}; expected_instrument must match "
                f"SLIPSTREAM.{chain_id}.<symbol>_<tick_spacing>"
            )


def _check_pendle_expected(
    name: str,
    item: dict[str, Any],
    field: str,
    expected: str,
    chain_id: int,
    prefix: str,
    *,
    venue: str = "PENDLE",
) -> None:
    suffix = item["market_address"][2:8].upper()
    pattern = (
        rf"{venue}\.{chain_id}\.{prefix}_[A-Z0-9]+_"
        r"(?:0[1-9]|[12][0-9]|3[01])(?:JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)[0-9]{4}_"
        rf"{suffix}"
    )
    if re.fullmatch(pattern, expected) is None:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; {field} must match "
            f"{venue}.{chain_id}.{prefix}_<ASSET>_<DDMMMYYYY>_<ADDR6>"
        )


def _check_pendle_common(
    name: str,
    item: dict[str, Any],
    *,
    venue: str,
    supported_chains: frozenset[int],
) -> None:
    chain_id = item["chain_id"]
    if isinstance(chain_id, bool) or chain_id not in supported_chains:
        supported = ", ".join(str(cid) for cid in sorted(supported_chains))
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; chain_id must be one of {supported}"
        )
    _check_evm_address(name, item, "market_address", item["market_address"])
    kind = item.get(KIND_KEY, "both")
    if kind not in _PENDLE_KINDS:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; kind must be one of 'pt', 'yt', 'both'"
        )
    if kind == "both" and EXPECTED_INSTRUMENT_KEY in item:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; kind='both' uses "
            "expected_pt_instrument / expected_yt_instrument instead of expected_instrument"
        )
    if kind == "pt" and EXPECTED_YT_INSTRUMENT_KEY in item:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; kind='pt' cannot set "
            "expected_yt_instrument"
        )
    if kind == "yt" and EXPECTED_PT_INSTRUMENT_KEY in item:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; kind='yt' cannot set "
            "expected_pt_instrument"
        )
    if kind == "pt" and EXPECTED_INSTRUMENT_KEY in item and EXPECTED_PT_INSTRUMENT_KEY in item:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; specify only one of "
            "expected_instrument or expected_pt_instrument"
        )
    if kind == "yt" and EXPECTED_INSTRUMENT_KEY in item and EXPECTED_YT_INSTRUMENT_KEY in item:
        raise ValueError(
            f"recorder {name}: invalid instrument {item!r}; specify only one of "
            "expected_instrument or expected_yt_instrument"
        )
    if EXPECTED_INSTRUMENT_KEY in item:
        _check_pendle_expected(
            name,
            item,
            EXPECTED_INSTRUMENT_KEY,
            item[EXPECTED_INSTRUMENT_KEY],
            chain_id,
            kind.upper(),
            venue=venue,
        )
    if EXPECTED_PT_INSTRUMENT_KEY in item:
        _check_pendle_expected(
            name,
            item,
            EXPECTED_PT_INSTRUMENT_KEY,
            item[EXPECTED_PT_INSTRUMENT_KEY],
            chain_id,
            "PT",
            venue=venue,
        )
    if EXPECTED_YT_INSTRUMENT_KEY in item:
        _check_pendle_expected(
            name,
            item,
            EXPECTED_YT_INSTRUMENT_KEY,
            item[EXPECTED_YT_INSTRUMENT_KEY],
            chain_id,
            "YT",
            venue=venue,
        )


def _check_pendle_entry(name: str, item: dict[str, Any]) -> None:
    """Validate Pendle AMM deployment invariants."""
    _check_pendle_common(
        name, item, venue="PENDLE", supported_chains=_SUPPORTED_PENDLE_CHAINS
    )
    for addr_field in (FACTORY_ADDRESS_KEY, ROUTER_ADDRESS_KEY):
        val = item.get(addr_field)
        if val is not None:
            _check_evm_address(name, item, addr_field, val)


def _check_pendle_lob_entry(name: str, item: dict[str, Any]) -> None:
    """Validate Pendle Limit Order Book deployment invariants."""
    _check_pendle_common(
        name, item, venue="PENDLELOB", supported_chains=_SUPPORTED_PENDLE_LOB_CHAINS
    )
    if PRECISION_DECIMAL_KEY in item:
        precision = item[PRECISION_DECIMAL_KEY]
        if isinstance(precision, bool) or not isinstance(precision, int) or not -3 <= precision <= 3:
            raise ValueError(
                f"recorder {name}: invalid instrument {item!r}; "
                "precision_decimal must be an integer between -3 and 3"
            )


def _check_univ4_pool_id(name: str, item: dict[str, Any]) -> None:
    """Refuse a v4 entry whose key does not hash to its pool ID, as the
    recorder would at startup."""
    try:
        pool_id = univ4_pool_id(
            currency0=item["currency0"],
            currency1=item["currency1"],
            fee=item["fee"],
            tick_spacing=item["tick_spacing"],
            hooks=item["hooks"],
        )
    except ValueError as error:
        raise ValueError(f"recorder {name}: invalid pool key in {item!r}: {error}") from error
    if pool_id != item["pool_id"].lower():
        raise ValueError(
            f"recorder {name}: the pool key listed for {item['pool_id']} hashes to {pool_id}; "
            "a field of it is wrong"
        )


def file_name(service_name: str) -> str:
    return f"{service_name}.json"


def env_value(installed_dir: str, service_name: str) -> str:
    """Where the unit's recorded instruments file is installed."""
    return str(PurePosixPath(installed_dir) / file_name(service_name))


def file_contents(instruments: tuple[Any, ...]) -> str:
    return json.dumps({"instruments": list(instruments)}, indent=2) + "\n"


def native_category_errors(
    name: str,
    binary: str,
    instruments: tuple[Any, ...],
    category: str | None,
) -> list[str]:
    """Errors for native-ID entries a one-category unit would refuse at
    startup: an entry of the other category than the unit's ``spot`` or
    ``perp``."""
    entry_category = _NATIVE_CATEGORY.get(binary)
    if entry_category is None or category is None:
        return []
    return [
        f"{name}: a {category} unit cannot record {instrument!r}"
        for instrument in instruments
        if entry_category(instrument) != category
    ]
