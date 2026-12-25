#!/usr/bin/env python3
"""Kimchi-Radar — Real-Time Korean Crypto Kimchi Premium, KRW Arbitrage & Global Perp Funding.

Provides:
  1. Pure-HTTP CLI across 4 analytical modes (`kimchi_premium`, `domestic_arb`,
     `orderbook`, `funding_matrix`):
       kimchi-radar --mode kimchi_premium --symbols BTC,ETH,XRP --max-items 10 --json
       kimchi-radar --mode domestic_arb --max-items 10
       kimchi-radar --mode orderbook --symbols BTC,ETH --json
       kimchi-radar --mode funding_matrix --max-items 10 --json
  2. Local MCP 2025-03-26 NDJSON stdio server (`kimchi-radar --stdio` / `kimchi-radar-mcp`)
     exposing the exact same 3 TDQS 4.5+ tools as `https://r7ai.xyz/kimchi/api/mcp` with
     identical `annotations`, `inputSchema`, `outputSchema`, and `structuredContent`:
       - `get_kimchi_premium_snapshot`
       - `get_krw_domestic_arb_and_orderbook`
       - `get_perp_funding_basis_matrix`
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import json
import math
import sys
import time
from typing import Any, Callable

import korea_kimchi_intel

MCP_PROTOCOL_VERSION = "2025-03-26"
MCP_SERVER_NAME = "kimchi-radar"
MCP_SERVER_VERSION = "1.0.0"
MCP_MAX_BATCH_SIZE = 20

WEB_UI_URL = "https://r7ai.xyz/kimchi"
GITHUB_REPO_URL = "https://github.com/R7lab/kimchi-radar"
REMOTE_MCP_URL = "https://r7ai.xyz/kimchi/api/mcp"
X402_REST_URL = "https://r7ai.xyz/mcp/v1/korea-kimchi"
APIFY_ACTOR_URL = "https://apify.com/r7lab/korea-kimchi-perp-api"

MCP_KIMCHI_SORT_OPTIONS = frozenset({"volume_usd", "kimchi_premium_desc", "kimchi_premium_asc"})
MCP_DOMESTIC_MODES = frozenset({"domestic_arb", "orderbook"})
MCP_FUNDING_SORT_OPTIONS = frozenset({"funding_abs_desc", "kimchi_premium_desc", "volume_usd"})

FX_SOURCE_LABELS: dict[str, str] = {
    "hana_bank_naver": "Hana Bank (Live)",
    "open_er_api_fallback": "Open ER-API Fallback",
    "frankfurter_ecb_fallback": "ECB Fallback",
    "coinbase_fx_fallback": "Coinbase FX Fallback",
    "stale_cache": "Stale Cache",
    "unavailable": "Unavailable",
}

_MCP_META_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "server": {"type": "string"},
        "tool": {"type": "string"},
        "elapsed_ms": {"type": "integer"},
        "web_ui": {"type": "string"},
        "github": {"type": "string"},
        "remaining_calls_this_hour": {"type": "integer"},
        "transport": {"type": "string"},
    },
    "required": ["server", "tool", "elapsed_ms"],
}

_MCP_KIMCHI_DATA_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "mode": {"type": "string"},
        "usd_krw_rate": {"type": ["number", "null"]},
        "fx_source": {"type": "string"},
        "fx_source_label": {"type": "string"},
        "btc_kimchi_premium_pct": {"type": ["number", "null"]},
        "median_krw_kimchi_pct": {"type": ["number", "null"]},
        "scanned_krw_pairs": {"type": "integer"},
        "returned_count": {"type": "integer"},
        "sort_by": {"type": "string"},
        "min_volume_usd_m": {"type": "number"},
        "requested_symbols": {
            "type": ["array", "null"],
            "items": {"type": "string"},
        },
        "missing_symbols": {
            "type": "array",
            "items": {"type": "string"},
        },
        "venue_status": {"type": "object"},
        "cached": {"type": "boolean"},
        "latency_ms": {"type": "number"},
        "timestamp_utc": {"type": "string"},
        "records": {
            "type": "array",
            "items": {"type": "object"},
        },
    },
    "required": [
        "mode",
        "usd_krw_rate",
        "fx_source",
        "btc_kimchi_premium_pct",
        "median_krw_kimchi_pct",
        "scanned_krw_pairs",
        "returned_count",
        "venue_status",
        "cached",
        "timestamp_utc",
        "records",
    ],
}

MCP_TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "get_kimchi_premium_snapshot",
        "description": (
            "Fetch a live Korea Crypto Kimchi Premium (김치프리미엄 / 김프) snapshot from R7Lab's Seoul "
            "co-located 8-exchange sweep, comparing Korean KRW spot prices (Upbit, Bithumb, Coinone) "
            "converted via live Hana Bank USD/KRW FX (with Frankfurter ECB fallback) against global Binance "
            "USDT spot across 300+ KRW pairs. Use this tool for Kimchi Premium % rankings, KRW-vs-USD spot "
            "price comparisons, 24h Upbit USD volume, and Upbit market warning/caution flags (use "
            "get_krw_domestic_arb_and_orderbook to rank intra-Korea Upbit/Bithumb/Coinone spreads or inspect "
            "live Upbit L2 KRW orderbook depth & $10,000 USD slippage, or get_perp_funding_basis_matrix to "
            "join Kimchi Premium with Binance/Bybit/OKX/Hyperliquid perpetual funding rates and carry APR). "
            "Optional `symbols` accepts up to 15 crypto base tickers (e.g. ['BTC', 'ETH', 'XRP', 'SOL']; "
            "lowercase and 'KRW-' prefixes are normalized automatically); omit or pass [] to scan top "
            "KRW-volume pairs meeting `min_volume_usd_m` (0 to 10000, default 1.0, ignored when explicit "
            "`symbols` are provided). `sort_by` chooses ranking: 'volume_usd' (default), "
            "'kimchi_premium_desc', or 'kimchi_premium_asc'; `max_items` caps returned records (1 to 30, "
            "default 10). Returns JSON `{tool, data: {mode, usd_krw_rate, fx_source, fx_source_label, "
            "btc_kimchi_premium_pct, median_krw_kimchi_pct, scanned_krw_pairs, returned_count, sort_by, "
            "min_volume_usd_m, requested_symbols, missing_symbols[], venue_status, cached, latency_ms, "
            "timestamp_utc, records[]}, _meta}`; invalid arguments return `isError: true`, unlisted tickers "
            "appear in `missing_symbols` without aborting valid tickers, and degraded venues report "
            "`error: ...` in `venue_status` while surviving exchanges still return data. Read-only HTTP "
            "market data query with zero state mutation, no API key required, 30 tool calls/hour per IP, "
            "<5ms on 10s Seoul snapshot cache hit (~250ms cold sweep)."
        ),
        "annotations": {
            "title": "Get Live Korea Crypto Kimchi Premium Snapshot",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbols": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 20},
                    "maxItems": 15,
                    "description": (
                        "Optional array of up to 15 uppercase crypto base tickers (e.g. ['BTC', 'ETH', "
                        "'XRP', 'SOL']; lowercase or 'KRW-' prefixes normalized automatically). Omit or "
                        "pass [] to scan top liquid KRW-volume coins meeting min_volume_usd_m."
                    ),
                },
                "sort_by": {
                    "type": "string",
                    "enum": ["volume_usd", "kimchi_premium_desc", "kimchi_premium_asc"],
                    "description": (
                        "Sort order: 'volume_usd' (highest 24h Upbit USD volume first, default), "
                        "'kimchi_premium_desc' (highest Kimchi Premium % first), or 'kimchi_premium_asc' "
                        "(steepest negative Kimchi discount first)."
                    ),
                    "default": "volume_usd",
                },
                "min_volume_usd_m": {
                    "type": "number",
                    "minimum": 0,
                    "maximum": 10000,
                    "description": (
                        "Minimum 24h KRW exchange volume in USD millions (0..10000, default 1.0). "
                        "Applied only when `symbols` is omitted."
                    ),
                    "default": 1.0,
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30,
                    "description": "Maximum number of coin records to return (integer 1..30, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": _MCP_KIMCHI_DATA_OUTPUT_SCHEMA,
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
    {
        "name": "get_krw_domestic_arb_and_orderbook",
        "description": (
            "Analyze intra-Korea KRW exchange price dislocations across Upbit, Bithumb, and Coinone OR "
            "inspect live Upbit L2 KRW orderbook depth and simulated $10,000 USD execution slippage. Use "
            "this tool for domestic Korea spot arbitrage routing (buy/sell venue spreads and Upbit caution "
            "warnings) or executable Upbit KRW orderbook liquidity analysis (use get_kimchi_premium_snapshot "
            "for Korea-vs-Binance Kimchi Premium rankings, or get_perp_funding_basis_matrix for global "
            "perpetual futures funding rates and annualized carry). Set `mode='domestic_arb'` (default) to "
            "rank pairs by `max_domestic_arb_pct` with `domestic_buy_venue`, `domestic_sell_venue`, and "
            "`upbit_bithumb_arb_pct`; set `mode='orderbook'` to fetch live Upbit top-15 L2 bids/asks, "
            "`orderbook_mid_krw`, `orderbook_spread_bps`, `orderbook_top15_bid_depth_usd`, "
            "`orderbook_top15_ask_depth_usd`, and `buy_slippage_10k_usd_bps` / `sell_slippage_10k_usd_bps` / "
            "`slippage_10k_usd_bps`. Optional `symbols` accepts up to 10 crypto tickers (e.g. ['BTC', 'ETH', "
            "'XRP']; lowercase and 'KRW-' prefixes normalized automatically); omit or pass [] to scan top "
            "liquid KRW pairs meeting `min_volume_usd_m` (0 to 10000, default 1.0, ignored when explicit "
            "`symbols` are supplied). `max_items` caps returned records (integer 1 to 25, default 10). "
            "Returns JSON `{tool, data: {mode, usd_krw_rate, fx_source, btc_kimchi_premium_pct, "
            "median_krw_kimchi_pct, scanned_krw_pairs, returned_count, sort_by, min_volume_usd_m, "
            "requested_symbols, missing_symbols[], venue_status, cached, latency_ms, timestamp_utc, "
            "records[]}, _meta}`; invalid parameters return `isError: true`, unlisted tickers appear in "
            "`missing_symbols`, and partial Upbit orderbook/venue errors degrade gracefully in `venue_status` "
            "with null orderbook fields rather than crashing. Read-only HTTP query with zero state mutation, "
            "no API key required, 30 tool calls/hour per IP, <5ms cached for `domestic_arb` (~100-350ms "
            "for live `orderbook` L2 fetch)."
        ),
        "annotations": {
            "title": "Get KRW Domestic Arbitrage Spreads & Upbit L2 Orderbook",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "mode": {
                    "type": "string",
                    "enum": ["domestic_arb", "orderbook"],
                    "description": (
                        "Analysis mode: 'domestic_arb' (default) returns Upbit vs Bithumb vs Coinone KRW "
                        "spreads ranked widest first; 'orderbook' fetches live Upbit L2 KRW top-15 depth, "
                        "spread bps, and simulated $10,000 USD buy/sell slippage bps."
                    ),
                    "default": "domestic_arb",
                },
                "symbols": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 20},
                    "maxItems": 10,
                    "description": (
                        "Optional array of up to 10 crypto tickers (e.g. ['BTC', 'ETH', 'XRP']; lowercase "
                        "or 'KRW-' prefixes normalized automatically). Omit or pass [] to scan top liquid "
                        "KRW pairs meeting min_volume_usd_m."
                    ),
                },
                "min_volume_usd_m": {
                    "type": "number",
                    "minimum": 0,
                    "maximum": 10000,
                    "description": (
                        "Minimum 24h KRW exchange volume in USD millions (0..10000, default 1.0). "
                        "Applied only when `symbols` is omitted."
                    ),
                    "default": 1.0,
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 25,
                    "description": "Maximum number of coin records to return (integer 1..25, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": _MCP_KIMCHI_DATA_OUTPUT_SCHEMA,
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
    {
        "name": "get_perp_funding_basis_matrix",
        "description": (
            "Join live Korea Crypto Kimchi Premium (Upbit KRW vs Binance USDT at live Hana Bank FX) with "
            "global perpetual futures funding rates across Binance (8h bps), Bybit (8h-normalized bps), "
            "OKX (8h-normalized bps, enriched for up to 10 top-ranked symbols), and Hyperliquid (1h bps), "
            "computing cross-venue `max_funding_spread_8h_bps` and headline `annualized_carry_pct` APR. "
            "Use this tool for cross-exchange perp funding carry, basis trade screening, and funding "
            "divergence alongside Korea spot premiums (use get_kimchi_premium_snapshot for pure Korean "
            "spot Kimchi Premium rankings, or get_krw_domestic_arb_and_orderbook for Upbit/Bithumb/Coinone "
            "domestic spreads and Upbit L2 orderbook slippage). Optional `symbols` accepts up to 15 crypto "
            "base tickers (e.g. ['BTC', 'ETH', 'SOL', 'XRP']; lowercase and 'KRW-' prefixes normalized "
            "automatically); omit or pass [] to scan liquid KRW pairs with active perp funding feeds "
            "meeting `min_volume_usd_m` (0 to 10000, default 1.0, ignored when explicit `symbols` are "
            "provided). `sort_by` chooses ranking: 'funding_abs_desc' (largest absolute 8h-equivalent "
            "funding magnitude first, default), 'kimchi_premium_desc', or 'volume_usd'; `max_items` caps "
            "returned records (integer 1 to 30, default 10). Returns JSON `{tool, data: {mode, usd_krw_rate, "
            "fx_source, btc_kimchi_premium_pct, median_krw_kimchi_pct, scanned_krw_pairs, returned_count, "
            "sort_by, min_volume_usd_m, requested_symbols, missing_symbols[], venue_status, cached, "
            "latency_ms, timestamp_utc, records[]}, _meta}`; invalid arguments return `isError: true`, "
            "unlisted tickers appear in `missing_symbols`, and individual venue/OKX errors degrade "
            "gracefully in `venue_status` while surviving venues still return data. Read-only HTTP query "
            "with zero state mutation, no API key required, 30 tool calls/hour per IP, ~5-400ms latency "
            "(10s Seoul snapshot & OKX cache)."
        ),
        "annotations": {
            "title": "Get Perpetual Funding & Kimchi Basis Matrix",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "symbols": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 20},
                    "maxItems": 15,
                    "description": (
                        "Optional array of up to 15 uppercase crypto base tickers (e.g. ['BTC', 'ETH', "
                        "'SOL', 'XRP']; lowercase or 'KRW-' prefixes normalized automatically). Omit or "
                        "pass [] to scan liquid KRW pairs with active perpetual funding feeds."
                    ),
                },
                "sort_by": {
                    "type": "string",
                    "enum": ["funding_abs_desc", "kimchi_premium_desc", "volume_usd"],
                    "description": (
                        "Sort order: 'funding_abs_desc' (largest absolute 8h-equivalent perp funding "
                        "magnitude first, default), 'kimchi_premium_desc' (highest Kimchi Premium % "
                        "first), or 'volume_usd' (highest 24h Upbit USD volume first)."
                    ),
                    "default": "funding_abs_desc",
                },
                "min_volume_usd_m": {
                    "type": "number",
                    "minimum": 0,
                    "maximum": 10000,
                    "description": (
                        "Minimum 24h KRW exchange volume in USD millions (0..10000, default 1.0). "
                        "Applied only when `symbols` is omitted."
                    ),
                    "default": 1.0,
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30,
                    "description": (
                        "Maximum number of coin records to return (integer 1..30, default 10; live OKX "
                        "swap funding enrichment covers up to 10 top-ranked symbols)."
                    ),
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": _MCP_KIMCHI_DATA_OUTPUT_SCHEMA,
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
]
MCP_TOOL_NAMES = frozenset(t["name"] for t in MCP_TOOL_DEFINITIONS)


def utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _mcp_jsonrpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _mcp_jsonrpc_error(
    req_id: Any, code: int, message: str, data: Any = None
) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


def _reject_unknown_keys(arguments: dict[str, Any], allowed: frozenset[str]) -> None:
    extra = sorted(set(arguments.keys()) - allowed)
    if extra:
        raise ValueError(f"Unexpected argument(s): {', '.join(extra)}.")


def _validate_int_arg(
    value: Any, *, default: int, minimum: int, maximum: int, field: str
) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
    if value < minimum or value > maximum:
        raise ValueError(f"`{field}` must be between {minimum} and {maximum}, got {value}.")
    return value


def _validate_float_arg(
    value: Any, *, default: float, minimum: float, maximum: float, field: str
) -> float:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"`{field}` must be a finite number between {minimum} and {maximum}.")
    num = float(value)
    if not math.isfinite(num) or num < minimum or num > maximum:
        raise ValueError(f"`{field}` must be between {minimum} and {maximum}, got {value}.")
    return num


def _validate_symbols_arg(raw_symbols: Any, *, max_items: int) -> list[str] | None:
    if raw_symbols is None:
        return None
    if not isinstance(raw_symbols, list):
        raise ValueError("`symbols` must be an array of crypto base ticker strings (e.g. ['BTC', 'ETH']).")
    if len(raw_symbols) == 0:
        return None
    if len(raw_symbols) > max_items:
        raise ValueError(f"`symbols` supports at most {max_items} tickers per call.")
    for item in raw_symbols:
        if not isinstance(item, str) or not item.strip():
            raise ValueError("Every entry in `symbols` must be a non-empty ticker string.")
        if len(item.strip()) > 20:
            raise ValueError("Each entry in `symbols` must be <= 20 characters.")
    normalized = korea_kimchi_intel._normalize_symbols(raw_symbols)
    if normalized is not None and len(normalized) > max_items:
        raise ValueError(f"`symbols` supports at most {max_items} tickers per call.")
    return normalized


def parse_cli_symbols(raw_values: list[str] | None) -> list[str] | None:
    """Parse CLI `--symbols` flags supporting comma- or whitespace-separated values."""
    if not raw_values:
        return None
    tokens: list[str] = []
    for raw in raw_values:
        for chunk in str(raw).replace(",", " ").split():
            tok = chunk.strip()
            if tok:
                tokens.append(tok)
    if not tokens:
        return None
    return korea_kimchi_intel._normalize_symbols(tokens)


def default_sort_for_mode(mode: str) -> str:
    if mode == "domestic_arb":
        return "domestic_spread_desc"
    if mode == "funding_matrix":
        return "funding_abs_desc"
    return "volume_usd"


def _format_tool_data(
    raw_res: dict[str, Any],
    *,
    sort_by: str,
    min_volume_usd_m: float,
    requested_symbols: list[str] | None,
) -> dict[str, Any]:
    records = list(raw_res.get("records") or [])
    present = {str(r.get("symbol") or "").upper() for r in records if isinstance(r, dict)}
    missing_symbols = (
        [sym for sym in requested_symbols if sym not in present]
        if requested_symbols
        else []
    )
    fx_source = str(raw_res.get("fx_source") or "unavailable")
    return {
        "mode": str(raw_res.get("mode") or "kimchi_premium"),
        "usd_krw_rate": raw_res.get("usd_krw_rate"),
        "fx_source": fx_source,
        "fx_source_label": FX_SOURCE_LABELS.get(fx_source, fx_source),
        "btc_kimchi_premium_pct": raw_res.get("btc_kimchi_premium_pct"),
        "median_krw_kimchi_pct": raw_res.get("median_krw_kimchi_pct"),
        "scanned_krw_pairs": int(raw_res.get("scanned_krw_pairs") or 0),
        "returned_count": len(records),
        "sort_by": sort_by,
        "min_volume_usd_m": float(min_volume_usd_m),
        "requested_symbols": list(requested_symbols) if requested_symbols is not None else None,
        "missing_symbols": missing_symbols,
        "venue_status": dict(raw_res.get("venue_status") or {}),
        "cached": bool(raw_res.get("cached", False)),
        "latency_ms": float(raw_res.get("latency_ms") or 0.0),
        "timestamp_utc": str(raw_res.get("timestamp_utc") or utc_iso()),
        "records": records,
    }


class KimchiRadarRuntime:
    """Core runtime driving both the CLI and the MCP 2025-03-26 stdio server."""

    def __init__(
        self,
        *,
        fetcher_fn: Callable[..., dict[str, Any]] | None = None,
        timeout_s: float = 12.0,
        use_cache: bool = True,
        transport: str = "stdio",
    ) -> None:
        self._fetcher_fn = fetcher_fn
        self.timeout_s = timeout_s
        self.use_cache = use_cache
        self.transport = transport

    def fetch_intel(
        self,
        *,
        mode: str,
        symbols: list[str] | None = None,
        sort_by: str = "volume_usd",
        min_volume_usd_m: float = 1.0,
        max_items: int = 10,
    ) -> dict[str, Any]:
        if self._fetcher_fn is not None:
            result = self._fetcher_fn(
                mode=mode,
                symbols=symbols,
                sort_by=sort_by,
                min_volume_usd_m=min_volume_usd_m,
                max_items=max_items,
                timeout_s=self.timeout_s,
                use_cache=self.use_cache,
            )
            if asyncio.iscoroutine(result):
                return asyncio.run(result)
            return result
        return asyncio.run(
            korea_kimchi_intel.fetch_korea_crypto_kimchi_intel(
                mode=mode,
                symbols=symbols,
                sort_by=sort_by,
                min_volume_usd_m=min_volume_usd_m,
                max_items=max_items,
                timeout_s=self.timeout_s,
                use_cache=self.use_cache,
            )
        )

    def exec_mcp_tool(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if tool_name == "get_kimchi_premium_snapshot":
            _reject_unknown_keys(
                arguments,
                frozenset({"symbols", "sort_by", "min_volume_usd_m", "max_items"}),
            )
            clean_symbols = _validate_symbols_arg(arguments.get("symbols"), max_items=15)
            raw_sort = arguments.get("sort_by", "volume_usd")
            if not isinstance(raw_sort, str) or raw_sort.strip() not in MCP_KIMCHI_SORT_OPTIONS:
                raise ValueError(
                    f"`sort_by` must be one of {sorted(MCP_KIMCHI_SORT_OPTIONS)}, got {raw_sort!r}."
                )
            sort_by = raw_sort.strip()
            min_vol = _validate_float_arg(
                arguments.get("min_volume_usd_m"),
                default=1.0,
                minimum=0.0,
                maximum=10_000.0,
                field="min_volume_usd_m",
            )
            max_items = _validate_int_arg(
                arguments.get("max_items"),
                default=10,
                minimum=1,
                maximum=30,
                field="max_items",
            )
            raw_res = self.fetch_intel(
                mode="kimchi_premium",
                symbols=clean_symbols,
                sort_by=sort_by,
                min_volume_usd_m=min_vol,
                max_items=max_items,
            )
            return _format_tool_data(
                raw_res,
                sort_by=sort_by,
                min_volume_usd_m=min_vol,
                requested_symbols=clean_symbols,
            )

        if tool_name == "get_krw_domestic_arb_and_orderbook":
            _reject_unknown_keys(
                arguments,
                frozenset({"mode", "symbols", "min_volume_usd_m", "max_items"}),
            )
            raw_mode = arguments.get("mode", "domestic_arb")
            if not isinstance(raw_mode, str) or raw_mode.strip() not in MCP_DOMESTIC_MODES:
                raise ValueError(
                    f"`mode` must be one of {sorted(MCP_DOMESTIC_MODES)}, got {raw_mode!r}."
                )
            mode = raw_mode.strip()
            clean_symbols = _validate_symbols_arg(arguments.get("symbols"), max_items=10)
            min_vol = _validate_float_arg(
                arguments.get("min_volume_usd_m"),
                default=1.0,
                minimum=0.0,
                maximum=10_000.0,
                field="min_volume_usd_m",
            )
            max_items = _validate_int_arg(
                arguments.get("max_items"),
                default=10,
                minimum=1,
                maximum=25,
                field="max_items",
            )
            sort_by = "domestic_spread_desc" if mode == "domestic_arb" else "volume_usd"
            raw_res = self.fetch_intel(
                mode=mode,
                symbols=clean_symbols,
                sort_by=sort_by,
                min_volume_usd_m=min_vol,
                max_items=max_items,
            )
            return _format_tool_data(
                raw_res,
                sort_by=sort_by,
                min_volume_usd_m=min_vol,
                requested_symbols=clean_symbols,
            )

        if tool_name == "get_perp_funding_basis_matrix":
            _reject_unknown_keys(
                arguments,
                frozenset({"symbols", "sort_by", "min_volume_usd_m", "max_items"}),
            )
            clean_symbols = _validate_symbols_arg(arguments.get("symbols"), max_items=15)
            raw_sort = arguments.get("sort_by", "funding_abs_desc")
            if not isinstance(raw_sort, str) or raw_sort.strip() not in MCP_FUNDING_SORT_OPTIONS:
                raise ValueError(
                    f"`sort_by` must be one of {sorted(MCP_FUNDING_SORT_OPTIONS)}, got {raw_sort!r}."
                )
            sort_by = raw_sort.strip()
            min_vol = _validate_float_arg(
                arguments.get("min_volume_usd_m"),
                default=1.0,
                minimum=0.0,
                maximum=10_000.0,
                field="min_volume_usd_m",
            )
            max_items = _validate_int_arg(
                arguments.get("max_items"),
                default=10,
                minimum=1,
                maximum=30,
                field="max_items",
            )
            raw_res = self.fetch_intel(
                mode="funding_matrix",
                symbols=clean_symbols,
                sort_by=sort_by,
                min_volume_usd_m=min_vol,
                max_items=max_items,
            )
            return _format_tool_data(
                raw_res,
                sort_by=sort_by,
                min_volume_usd_m=min_vol,
                requested_symbols=clean_symbols,
            )

        raise KeyError(f"Unknown tool: {tool_name}")

    def handle_mcp_rpc_message(self, msg: Any) -> dict[str, Any] | None:
        """Process one JSON-RPC 2.0 MCP 2025-03-26 message. Returns None for notifications."""
        if not isinstance(msg, dict):
            return _mcp_jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")

        req_id = msg.get("id")
        has_id = "id" in msg and req_id is not None
        if msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
            return _mcp_jsonrpc_error(
                req_id if has_id else None,
                -32600,
                "Invalid Request: missing jsonrpc='2.0' or method.",
            )

        method = msg["method"].strip()
        params = msg.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _mcp_jsonrpc_error(
                req_id if has_id else None,
                -32602,
                "Invalid params: expected JSON object.",
            )

        if method == "notifications/initialized" or (
            method.startswith("notifications/") and not has_id
        ):
            return None

        if method == "initialize":
            instructions = (
                "Kimchi-Radar Local Stdio MCP Server: Real-time Korean Crypto Kimchi Premium, "
                "Upbit/Bithumb/Coinone domestic KRW arbitrage spreads, Upbit L2 orderbook slippage, "
                "and global perpetual futures funding matrix (Binance, Bybit, OKX, Hyperliquid, "
                "Kraken Futures). Tools: get_kimchi_premium_snapshot, "
                "get_krw_domestic_arb_and_orderbook, get_perp_funding_basis_matrix. "
                f"Web Terminal: {WEB_UI_URL} | Remote MCP: {REMOTE_MCP_URL} | Repo: {GITHUB_REPO_URL}"
            )
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": MCP_SERVER_NAME,
                        "version": MCP_SERVER_VERSION,
                    },
                    "instructions": instructions,
                },
            )

        if method == "ping":
            return _mcp_jsonrpc_result(req_id, {})

        if method == "tools/list":
            return _mcp_jsonrpc_result(req_id, {"tools": MCP_TOOL_DEFINITIONS})

        if method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if not isinstance(tool_name, str) or not tool_name.strip():
                return _mcp_jsonrpc_error(
                    req_id, -32602, "Invalid params: `name` must be a non-empty string."
                )
            tool_name = tool_name.strip()
            if tool_name not in MCP_TOOL_NAMES:
                return _mcp_jsonrpc_error(req_id, -32602, f"Unknown tool: {tool_name!r}")
            if arguments is None:
                arguments = {}
            if not isinstance(arguments, dict):
                return _mcp_jsonrpc_error(
                    req_id, -32602, "Invalid params: `arguments` must be a JSON object."
                )

            t0 = time.monotonic()
            try:
                data = self.exec_mcp_tool(tool_name, arguments)
            except ValueError as exc:
                err_payload = {
                    "error": "invalid_arguments",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except Exception as exc:  # noqa: BLE001
                err_payload = {
                    "error": "tool_execution_error",
                    "tool": tool_name,
                    "message": f"{type(exc).__name__}: {exc}",
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )

            elapsed_ms = int(round((time.monotonic() - t0) * 1000))
            meta_footer = {
                "server": f"{MCP_SERVER_NAME}/{MCP_SERVER_VERSION}",
                "tool": tool_name,
                "elapsed_ms": elapsed_ms,
                "web_ui": WEB_UI_URL,
                "github": GITHUB_REPO_URL,
                "transport": self.transport,
            }
            envelope = {
                "tool": tool_name,
                "data": data,
                "_meta": meta_footer,
            }
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(envelope, ensure_ascii=False, indent=2),
                        }
                    ],
                    "structuredContent": envelope,
                    "isError": False,
                    "_meta": meta_footer,
                },
            )

        return _mcp_jsonrpc_error(
            req_id if has_id else None, -32601, f"Method not found: {method}"
        )


def run_stdio_mcp(
    stdin: Any = None,
    stdout: Any = None,
    *,
    fetcher_fn: Callable[..., dict[str, Any]] | None = None,
    timeout_s: float = 12.0,
    use_cache: bool = True,
) -> int:
    """Run Kimchi-Radar as an MCP 2025-03-26 NDJSON stdio server."""
    in_stream = sys.stdin if stdin is None else stdin
    out_stream = sys.stdout if stdout is None else stdout

    runtime = KimchiRadarRuntime(
        fetcher_fn=fetcher_fn,
        timeout_s=timeout_s,
        use_cache=use_cache,
        transport="stdio",
    )

    def _emit(obj: Any) -> None:
        out_stream.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
        out_stream.flush()

    try:
        for raw_line in in_stream:
            if isinstance(raw_line, bytes):
                line = raw_line.decode("utf-8", errors="replace").strip()
            else:
                line = str(raw_line).strip()
            if not line:
                continue

            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                _emit(_mcp_jsonrpc_error(None, -32700, f"Parse error: {exc}"))
                continue

            if isinstance(payload, list):
                if not payload:
                    _emit(_mcp_jsonrpc_error(None, -32600, "Invalid Request: empty batch."))
                    continue
                if len(payload) > MCP_MAX_BATCH_SIZE:
                    _emit(
                        _mcp_jsonrpc_error(
                            None,
                            -32600,
                            f"Invalid Request: batch exceeds {MCP_MAX_BATCH_SIZE} messages.",
                        )
                    )
                    continue
                responses: list[dict[str, Any]] = []
                for item in payload:
                    resp_obj = runtime.handle_mcp_rpc_message(item)
                    if resp_obj is not None:
                        responses.append(resp_obj)
                if responses:
                    _emit(responses)
                continue

            resp_obj = runtime.handle_mcp_rpc_message(payload)
            if resp_obj is not None:
                _emit(resp_obj)
    except (BrokenPipeError, KeyboardInterrupt):
        return 0
    return 0


# ---------------------------------------------------------------------------
# Human-readable CLI table formatting
# ---------------------------------------------------------------------------


def _fmt_num(val: Any, *, prefix: str = "", suffix: str = "", decimals: int = 2, signed: bool = False) -> str:
    if val is None:
        return "—"
    try:
        num = float(val)
    except (TypeError, ValueError):
        return "—"
    if not math.isfinite(num):
        return "—"
    fmt = f"{num:+,.{decimals}f}" if signed else f"{num:,.{decimals}f}"
    return f"{prefix}{fmt}{suffix}"


def _fmt_price(val: Any, *, prefix: str = "") -> str:
    if val is None:
        return "—"
    try:
        num = float(val)
    except (TypeError, ValueError):
        return "—"
    if num >= 1000:
        return f"{prefix}{num:,.0f}"
    if num >= 1:
        return f"{prefix}{num:,.2f}"
    if num >= 0.01:
        return f"{prefix}{num:,.4f}"
    return f"{prefix}{num:.6f}"


def render_cli_table(data: dict[str, Any]) -> str:
    mode = data.get("mode", "kimchi_premium")
    fx = _fmt_num(data.get("usd_krw_rate"), prefix="₩", decimals=2)
    btc_k = _fmt_num(data.get("btc_kimchi_premium_pct"), suffix="%", decimals=2, signed=True)
    med_k = _fmt_num(data.get("median_krw_kimchi_pct"), suffix="%", decimals=2, signed=True)
    scanned = data.get("scanned_krw_pairs", 0)
    latency = _fmt_num(data.get("latency_ms"), suffix="ms", decimals=1)
    fx_label = data.get("fx_source_label") or data.get("fx_source") or "unavailable"

    lines = [
        f"Kimchi-Radar ({mode}) | USD/KRW: {fx} ({fx_label}) | BTC Kimchi: {btc_k} | Median: {med_k} | Scanned: {scanned} KRW pairs ({latency})",
    ]
    records = data.get("records") or []
    if not records:
        lines.append("No matching records found.")
        return "\n".join(lines)

    if mode == "domestic_arb":
        lines.append("| Symbol | Upbit KRW | Bithumb KRW | Coinone KRW | Max Arb % | Route | 24h Vol ($M) |")
        lines.append("|---|---:|---:|---:|---:|---|---:|")
        for r in records:
            buy_v = r.get("domestic_buy_venue") or "—"
            sell_v = r.get("domestic_sell_venue") or "—"
            route = f"{buy_v}->{sell_v}" if buy_v != "—" and sell_v != "—" else "—"
            lines.append(
                f"| {r['symbol']} | {_fmt_price(r.get('upbit_krw'), prefix='₩')} | "
                f"{_fmt_price(r.get('bithumb_krw'), prefix='₩')} | {_fmt_price(r.get('coinone_krw'), prefix='₩')} | "
                f"{_fmt_num(r.get('max_domestic_arb_pct'), suffix='%', decimals=3)} | {route} | "
                f"{_fmt_num(r.get('upbit_24h_vol_usd_m'), prefix='$', suffix='M', decimals=2)} |"
            )
    elif mode == "orderbook":
        lines.append("| Symbol | Mid KRW | Spread (bps) | $10k Buy Slip | $10k Sell Slip | Top15 Bid ($) | Top15 Ask ($) |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|")
        for r in records:
            lines.append(
                f"| {r['symbol']} | {_fmt_price(r.get('orderbook_mid_krw'), prefix='₩')} | "
                f"{_fmt_num(r.get('orderbook_spread_bps'), suffix=' bps', decimals=2)} | "
                f"{_fmt_num(r.get('buy_slippage_10k_usd_bps'), suffix=' bps', decimals=2)} | "
                f"{_fmt_num(r.get('sell_slippage_10k_usd_bps'), suffix=' bps', decimals=2)} | "
                f"{_fmt_num(r.get('orderbook_top15_bid_depth_usd'), prefix='$', decimals=0)} | "
                f"{_fmt_num(r.get('orderbook_top15_ask_depth_usd'), prefix='$', decimals=0)} |"
            )
    elif mode == "funding_matrix":
        lines.append("| Symbol | Kimchi % | Binance 8h | Bybit 8h | OKX 8h | HL 1h | Kraken 1h | Max Spread 8h | Carry APR |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for r in records:
            lines.append(
                f"| {r['symbol']} | {_fmt_num(r.get('kimchi_premium_pct'), suffix='%', decimals=2, signed=True)} | "
                f"{_fmt_num(r.get('binance_funding_8h_bps'), suffix='bp', decimals=2, signed=True)} | "
                f"{_fmt_num(r.get('bybit_funding_8h_bps'), suffix='bp', decimals=2, signed=True)} | "
                f"{_fmt_num(r.get('okx_funding_8h_bps'), suffix='bp', decimals=2, signed=True)} | "
                f"{_fmt_num(r.get('hl_funding_1h_bps'), suffix='bp', decimals=2, signed=True)} | "
                f"{_fmt_num(r.get('kraken_funding_1h_bps'), suffix='bp', decimals=2, signed=True)} | "
                f"{_fmt_num(r.get('max_funding_spread_8h_bps'), suffix='bp', decimals=2)} | "
                f"{_fmt_num(r.get('annualized_carry_pct'), suffix='%', decimals=1, signed=True)} |"
            )
    else:
        lines.append("| Symbol | Upbit KRW | Upbit USD | Global Spot | Kimchi % | Domestic Arb | 24h Vol ($M) |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|")
        for r in records:
            lines.append(
                f"| {r['symbol']} | {_fmt_price(r.get('upbit_krw'), prefix='₩')} | "
                f"{_fmt_price(r.get('upbit_usd'), prefix='$')} | "
                f"{_fmt_price(r.get('binance_usdt'), prefix='$')} | "
                f"{_fmt_num(r.get('kimchi_premium_pct'), suffix='%', decimals=3, signed=True)} | "
                f"{_fmt_num(r.get('max_domestic_arb_pct'), suffix='%', decimals=3)} | "
                f"{_fmt_num(r.get('upbit_24h_vol_usd_m'), prefix='$', suffix='M', decimals=2)} |"
            )

    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="kimchi-radar",
        description=(
            "Real-time Korean Crypto Kimchi Premium, Upbit/Bithumb/Coinone KRW spreads, "
            "L2 orderbook slippage & global perp funding — CLI & Zero-Key MCP 2025-03-26 Server."
        ),
    )
    parser.add_argument(
        "--stdio",
        action="store_true",
        help="Run as an MCP 2025-03-26 NDJSON stdio server.",
    )
    parser.add_argument(
        "--mode",
        choices=list(korea_kimchi_intel.VALID_MODES),
        default="kimchi_premium",
        help="Analytical mode: kimchi_premium (default), domestic_arb, orderbook, or funding_matrix.",
    )
    parser.add_argument(
        "--symbols",
        action="append",
        default=[],
        help="Optional comma- or space-separated crypto base tickers (e.g. 'BTC,ETH,XRP').",
    )
    parser.add_argument(
        "--sort-by",
        choices=["auto", *korea_kimchi_intel.VALID_SORT_BY],
        default="auto",
        help="Ranking order (default: auto per mode).",
    )
    parser.add_argument(
        "--min-volume-usd-m",
        type=float,
        default=1.0,
        help="Minimum 24h KRW trading volume in USD millions when --symbols is omitted (default: 1.0).",
    )
    parser.add_argument(
        "--max-items",
        type=int,
        default=10,
        help="Maximum records to return (1..50, default: 10).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=12.0,
        help="Per-request HTTP timeout in seconds (default: 12.0).",
    )
    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="Bypass in-memory snapshot and FX TTL caches.",
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="Emit structured JSON output instead of a formatted Markdown table.",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Emit compact single-line JSON (implies --json).",
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    fetcher_fn: Callable[..., dict[str, Any]] | None = None,
    stdout: Any = None,
    stderr: Any = None,
) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()
    args = parser.parse_args(raw_argv)
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr

    if args.stdio:
        return run_stdio_mcp(
            fetcher_fn=fetcher_fn,
            timeout_s=args.timeout,
            use_cache=not args.no_cache,
        )

    try:
        clean_symbols = parse_cli_symbols(args.symbols)
        sort_by = (
            default_sort_for_mode(args.mode)
            if args.sort_by == "auto"
            else args.sort_by
        )
        runtime = KimchiRadarRuntime(
            fetcher_fn=fetcher_fn,
            timeout_s=args.timeout,
            use_cache=not args.no_cache,
            transport="cli",
        )
        raw_res = runtime.fetch_intel(
            mode=args.mode,
            symbols=clean_symbols,
            sort_by=sort_by,
            min_volume_usd_m=args.min_volume_usd_m,
            max_items=args.max_items,
        )
        data = _format_tool_data(
            raw_res,
            sort_by=sort_by,
            min_volume_usd_m=args.min_volume_usd_m,
            requested_symbols=clean_symbols,
        )
    except ValueError as exc:
        err.write(f"Error: {exc}\n")
        return 2
    except Exception as exc:  # noqa: BLE001
        err.write(f"Error: {type(exc).__name__}: {exc}\n")
        return 1

    if args.json_output or args.compact:
        indent = None if args.compact else 2
        out.write(json.dumps(data, indent=indent, ensure_ascii=False) + "\n")
    else:
        out.write(render_cli_table(data) + "\n")
    return 0


def main_stdio(argv: list[str] | None = None) -> int:
    """Entrypoint for `kimchi-radar-mcp` console script."""
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if "--stdio" not in raw_args:
        raw_args = ["--stdio", *raw_args]
    return main(raw_args)


if __name__ == "__main__":
    sys.exit(main())
