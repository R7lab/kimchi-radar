"""Deterministic offline unit tests for Kimchi-Radar engine, CLI, and MCP 2025-03-26 stdio server."""

from __future__ import annotations

import asyncio
import io
import json
import unittest
from typing import Any

import httpx

import kimchi_radar
import korea_kimchi_intel as kki


def _json_resp(payload: Any, status_code: int = 200) -> httpx.Response:
    return httpx.Response(
        status_code=status_code,
        headers={"content-type": "application/json"},
        content=json.dumps(payload).encode("utf-8"),
    )


def _make_mock_transport(
    *,
    fail_venues: set[str] | None = None,
    geo_block_us: bool = False,
    call_log: list[str] | None = None,
) -> httpx.MockTransport:
    """Offline MockTransport covering Korean KRW, FX, Global Spot & Perp Funding endpoints."""
    failed = set(fail_venues or ())
    log = call_log if call_log is not None else []

    upbit_markets = [
        {
            "market": "KRW-BTC",
            "korean_name": "비트코인",
            "english_name": "Bitcoin",
            "market_event": {"warning": False, "caution": {"PRICE_FLUCTUATIONS": False}},
        },
        {
            "market": "KRW-ETH",
            "korean_name": "이더리움",
            "english_name": "Ethereum",
            "market_event": {"warning": False, "caution": {}},
        },
        {
            "market": "KRW-XRP",
            "korean_name": "엑스알피",
            "english_name": "XRP",
            "market_event": {
                "warning": True,
                "caution": {"GLOBAL_PRICE_DIFFERENCES": True},
            },
        },
        {
            "market": "KRW-PEPE",
            "korean_name": "페페",
            "english_name": "Pepe",
            "market_event": {"warning": False, "caution": {}},
        },
        {
            "market": "KRW-COLLIDE",
            "korean_name": "충돌토큰",
            "english_name": "Collide",
            "market_event": {"warning": False, "caution": {}},
        },
        {
            "market": "KRW-MICRO",
            "korean_name": "마이크로",
            "english_name": "Micro",
            "market_event": {"warning": False, "caution": {}},
        },
    ]

    # FX = 1400.0 KRW/USD for clean exact math
    upbit_tickers_map: dict[str, dict[str, Any]] = {
        "KRW-BTC": {
            "market": "KRW-BTC",
            "trade_price": 141_400_000.0,  # $101,000 vs $100,000 => +1.000%
            "acc_trade_price_24h": 140_000_000_000.0,  # $100M
            "signed_change_rate": 0.025,
        },
        "KRW-ETH": {
            "market": "KRW-ETH",
            "trade_price": 4_158_000.0,  # $2,970 vs $3,000 => -1.000%
            "acc_trade_price_24h": 70_000_000_000.0,  # $50M
            "signed_change_rate": -0.012,
        },
        "KRW-XRP": {
            "market": "KRW-XRP",
            "trade_price": 2_870.0,  # $2.05 vs $2.00 => +2.500%
            "acc_trade_price_24h": 210_000_000_000.0,  # $150M
            "signed_change_rate": 0.085,
        },
        "KRW-PEPE": {
            "market": "KRW-PEPE",
            "trade_price": 0.01428,  # $0.0000102 vs $0.00001 => +2.000%
            "acc_trade_price_24h": 28_000_000_000.0,  # $20M
            "signed_change_rate": 0.04,
        },
        "KRW-COLLIDE": {
            "market": "KRW-COLLIDE",
            "trade_price": 1400.0,  # $1.00 implied, Binance has $100.0 (collision!), OKX has $0.99
            "acc_trade_price_24h": 14_000_000_000.0,  # $10M
            "signed_change_rate": 0.0,
        },
        "KRW-MICRO": {
            "market": "KRW-MICRO",
            "trade_price": 1400.0,
            "acc_trade_price_24h": 280_000_000.0,  # $0.2M (< default $1M filter)
            "signed_change_rate": 0.01,
        },
    }

    bithumb_payload = {
        "status": "0000",
        "data": {
            "BTC": {"closing_price": "140000000", "acc_trade_value_24H": "98000000000"},
            "ETH": {"closing_price": "4200000", "acc_trade_value_24H": "42000000000"},
            "XRP": {"closing_price": "2800", "acc_trade_value_24H": "112000000000"},
            "PEPE": {"closing_price": "0.014", "acc_trade_value_24H": "14000000000"},
        },
    }

    coinone_payload = {
        "result": "success",
        "tickers": [
            {"target_currency": "btc", "last": "140700000", "quote_volume": "14000000000"},
            {"target_currency": "eth", "last": "4100000", "quote_volume": "7000000000"},
            {"target_currency": "xrp", "last": "2750", "quote_volume": "10000000000"},
        ],
    }

    binance_spot_payload = [
        {"symbol": "BTCUSDT", "price": "100000.0"},
        {"symbol": "ETHUSDT", "price": "3000.0"},
        {"symbol": "XRPUSDT", "price": "2.0"},
        {"symbol": "PEPEUSDT", "price": "0.00001"},
        {"symbol": "COLLIDEUSDT", "price": "100.0"},  # 100x mismatch -> rejected by collision guard
        {"symbol": "MICROUSDT", "price": "0.95"},
    ]

    okx_spot_payload = {
        "code": "0",
        "data": [
            {"instId": "BTC-USDT", "last": "100000.0"},
            {"instId": "ETH-USDT", "last": "3000.0"},
            {"instId": "XRP-USDT", "last": "2.0"},
            {"instId": "COLLIDE-USDT", "last": "1.0"},  # valid match -> fallback resolves to okx
        ],
    }

    coinbase_spot_payload = {
        "products": [
            {
                "base_currency_id": "BTC",
                "quote_currency_id": "USD",
                "price": "100000.0",
                "status": "online",
                "is_disabled": False,
                "trading_disabled": False,
            },
            {
                "base_currency_id": "ETH",
                "quote_currency_id": "USD",
                "price": "3000.0",
                "status": "online",
                "is_disabled": False,
                "trading_disabled": False,
            },
        ]
    }

    kraken_spot_payload = {
        "error": [],
        "result": {
            "XXBTZUSD": {"c": ["100000.0", "1.0"]},
            "XETHZUSD": {"c": ["3000.0", "1.0"]},
        },
    }

    binance_perp_payload = [
        {"symbol": "BTCUSDT", "lastFundingRate": "0.00010000"},   # +1.0 bps/8h => +10.95% ann
        {"symbol": "ETHUSDT", "lastFundingRate": "-0.00020000"},  # -2.0 bps/8h => -21.90% ann
        {"symbol": "XRPUSDT", "lastFundingRate": "-0.00050000"},  # -5.0 bps/8h => -54.75% ann
        {"symbol": "1000PEPEUSDT", "lastFundingRate": "0.00030000"},
    ]

    bybit_payload = {
        "retCode": 0,
        "result": {
            "list": [
                {"symbol": "BTCUSDT", "fundingRate": "0.00012", "fundingIntervalHour": "8"},
                {"symbol": "ETHUSDT", "fundingRate": "0.00010", "fundingIntervalHour": "4"},
                {"symbol": "XRPUSDT", "fundingRate": "-0.00010", "fundingIntervalHour": "8"},
            ]
        },
    }

    hyperliquid_payload = [
        {"universe": [{"name": "BTC"}, {"name": "ETH"}, {"name": "XRP"}, {"name": "kPEPE"}]},
        [
            {"funding": "0.0000125"},   # +0.125 bps/1h (== 1.0 bps/8h)
            {"funding": "-0.0000250"},  # -0.25 bps/1h (== -2.0 bps/8h)
            {"funding": "-0.0000500"},  # -0.50 bps/1h (== -4.0 bps/8h)
            {"funding": "0.0000300"},
        ],
    ]

    okx_funding_all_payload = {
        "code": "0",
        "data": [
            {
                "instId": "BTC-USDT-SWAP",
                "fundingRate": "0.00008",
                "fundingTime": "1700000000000",
                "nextFundingTime": "1700028800000",  # 8h
            },
            {
                "instId": "ETH-USDT-SWAP",
                "fundingRate": "-0.00005",
                "fundingTime": "1700000000000",
                "nextFundingTime": "1700014400000",  # 4h => -0.00010 / 8h
            },
            {
                "instId": "XRP-USDT-SWAP",
                "fundingRate": "0.00020",
                "fundingTime": "1700000000000",
                "nextFundingTime": "1700028800000",
            },
        ],
    }

    kraken_futures_payload = {
        "tickers": [
            {
                "symbol": "PF_XBTUSD",
                "tag": "perpetual",
                "suspended": False,
                "relativeFundingRate": 0.000015,
            },
            {
                "symbol": "PF_ETHUSD",
                "tag": "perpetual",
                "suspended": False,
                "relativeFundingRate": -0.000010,
            },
            {
                "symbol": "PF_1000PEPEUSD",
                "tag": "perpetual",
                "suspended": False,
                "relativeFundingRate": 0.000020,
            },
        ]
    }

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        path = request.url.path
        log.append(f"{request.method} {host}{path}")

        if host == "api.upbit.com":
            if "upbit" in failed:
                return httpx.Response(503, text="Upbit down")
            if path == "/v1/market/all":
                return _json_resp(upbit_markets)
            if path == "/v1/ticker":
                mkts = request.url.params.get("markets", "").split(",")
                return _json_resp([upbit_tickers_map[m] for m in mkts if m in upbit_tickers_map])
            if path == "/v1/orderbook":
                if "upbit_orderbook" in failed:
                    return httpx.Response(500, text="OB error")
                mkts = [m for m in request.url.params.get("markets", "").split(",") if m]
                obs = []
                for m in mkts:
                    if m not in upbit_tickers_map:
                        continue
                    base_p = upbit_tickers_map[m]["trade_price"]
                    units = [
                        {
                            "ask_price": base_p * (1.0 + 0.0005 * (lvl + 1)),
                            "bid_price": base_p * (1.0 - 0.0005 * (lvl + 1)),
                            "ask_size": (20_000_000.0 / base_p),
                            "bid_size": (20_000_000.0 / base_p),
                        }
                        for lvl in range(20)
                    ]
                    obs.append({"market": m, "orderbook_units": units})
                return _json_resp(obs)

        if host == "api.bithumb.com":
            if "bithumb" in failed:
                return httpx.Response(503, text="Bithumb down")
            return _json_resp(bithumb_payload)

        if host == "api.coinone.co.kr":
            if "coinone" in failed:
                return httpx.Response(502, text="Coinone down")
            return _json_resp(coinone_payload)

        if host == "m.stock.naver.com":
            if "fx_hana" in failed:
                return httpx.Response(500, text="Naver FX down")
            return _json_resp({"isSuccess": True, "result": {"calcPrice": "1400.0"}})

        if host == "open.er-api.com":
            if "fx_open_er" in failed:
                return httpx.Response(500, text="open.er-api down")
            return _json_resp({"result": "success", "rates": {"KRW": 1400.0}})

        if host == "api.frankfurter.app":
            if "fx_frankfurter" in failed:
                return httpx.Response(500, text="Frankfurter down")
            return _json_resp({"amount": 1.0, "base": "USD", "rates": {"KRW": 1400.0}})

        if host == "data-api.binance.vision":
            if "binance_vision" in failed:
                return httpx.Response(503, text="Vision down")
            if path == "/api/v3/ticker/bookTicker":
                return _json_resp(
                    [
                        {"symbol": row["symbol"], "bidPrice": row["price"], "askPrice": row["price"]}
                        for row in binance_spot_payload
                    ]
                )
            return _json_resp(binance_spot_payload)

        if host == "api.binance.com":
            if geo_block_us or "binance_spot" in failed:
                return httpx.Response(451, text="Service unavailable from a restricted location")
            if path == "/api/v3/ticker/bookTicker":
                return _json_resp(
                    [
                        {"symbol": row["symbol"], "bidPrice": row["price"], "askPrice": row["price"]}
                        for row in binance_spot_payload
                    ]
                )
            return _json_resp(binance_spot_payload)

        if host == "fapi.binance.com":
            if geo_block_us or "binance_perp" in failed:
                return httpx.Response(451, text="Service unavailable from a restricted location")
            return _json_resp(binance_perp_payload)

        if host == "api.bybit.com":
            if geo_block_us or "bybit_perp" in failed:
                return httpx.Response(403, text="CloudFront geo-block")
            return _json_resp(bybit_payload)

        if host == "api.hyperliquid.xyz":
            if "hyperliquid" in failed:
                return httpx.Response(503, text="HL down")
            return _json_resp(hyperliquid_payload)

        if host == "www.okx.com":
            if path == "/api/v5/market/tickers":
                if "okx_spot" in failed:
                    return httpx.Response(503, text="OKX spot down")
                return _json_resp(okx_spot_payload)
            if path == "/api/v5/public/funding-rate":
                if "okx_perp" in failed:
                    return httpx.Response(503, text="OKX perp down")
                return _json_resp(okx_funding_all_payload)

        if host == "api.coinbase.com":
            if path == "/v2/exchange-rates":
                return _json_resp({"data": {"rates": {"KRW": "1400.0"}}})
            if "coinbase_spot" in failed:
                return httpx.Response(503, text="Coinbase down")
            return _json_resp(coinbase_spot_payload)

        if host == "api.kraken.com":
            if "kraken_spot" in failed:
                return httpx.Response(503, text="Kraken spot down")
            return _json_resp(kraken_spot_payload)

        if host == "futures.kraken.com":
            if "kraken_perp" in failed:
                return httpx.Response(503, text="Kraken futures down")
            return _json_resp(kraken_futures_payload)

        return httpx.Response(404, text=f"Unhandled mock URL: {request.url}")

    return httpx.MockTransport(handler)


class TestEngineMathAndResilience(unittest.TestCase):
    def setUp(self) -> None:
        kki.clear_caches()

    def tearDown(self) -> None:
        kki.clear_caches()

    def test_pure_math_helpers(self) -> None:
        usd, pct = kki.compute_kimchi_premium_pct(141_400_000.0, 1400.0, 100_000.0)
        self.assertEqual(usd, 101_000.0)
        self.assertEqual(pct, 1.0)

        arb = kki.compute_upbit_bithumb_arb_pct(141_400_000.0, 140_000_000.0)
        self.assertEqual(arb, 1.0)

        max_arb, buy_v, sell_v = kki.compute_max_domestic_arb(
            upbit_krw=2870.0, bithumb_krw=2800.0, coinone_krw=2750.0
        )
        self.assertAlmostEqual(max_arb or 0.0, 4.364, places=3)
        self.assertEqual(buy_v, "coinone")
        self.assertEqual(sell_v, "upbit")

        carry = kki.compute_annualized_carry_pct(binance_rate_8h=0.0001)
        self.assertEqual(carry, 10.95)
        carry_krk = kki.compute_annualized_carry_pct(kraken_rate_1h=0.00001)
        self.assertEqual(carry_krk, 8.76)

    def test_us_eu_geo_block_resilience_and_collision_guard(self) -> None:
        transport = _make_mock_transport(
            geo_block_us=True,
            fail_venues={"fx_hana"},
        )

        async def _run() -> dict[str, Any]:
            async with httpx.AsyncClient(transport=transport) as client:
                return await kki.fetch_korea_crypto_kimchi_intel(
                    mode="funding_matrix",
                    symbols=["BTC", "ETH", "COLLIDE"],
                    sort_by="funding_abs_desc",
                    max_items=10,
                    client=client,
                    use_cache=False,
                )

        res = asyncio.run(_run())
        self.assertEqual(res["usd_krw_rate"], 1400.0)
        self.assertEqual(res["fx_source"], "open_er_api_fallback")
        self.assertEqual(res["venue_status"]["binance_perp"], "geo_blocked_451")
        self.assertEqual(res["venue_status"]["bybit_perp"], "geo_blocked_403")
        self.assertEqual(res["venue_status"]["binance_spot"], "ok (binance_vision)")
        self.assertEqual(res["venue_status"]["okx_perp"], "ok")
        self.assertEqual(res["venue_status"]["kraken_perp"], "ok")

        by_sym = {r["symbol"]: r for r in res["records"]}
        # BTC gets Binance Vision spot + Hyperliquid, OKX, and Kraken Futures funding
        btc = by_sym["BTC"]
        self.assertEqual(btc["kimchi_premium_pct"], 1.0)
        self.assertEqual(btc["global_spot_venue"], "binance_vision")
        self.assertIsNone(btc["binance_funding_8h_bps"])
        self.assertIsNone(btc["bybit_funding_8h_bps"])
        self.assertEqual(btc["okx_funding_8h_bps"], 0.8)
        self.assertEqual(btc["hl_funding_1h_bps"], 0.125)
        self.assertEqual(btc["kraken_funding_1h_bps"], 0.15)
        self.assertIsNotNone(btc["annualized_carry_pct"])
        self.assertIsNotNone(btc["max_funding_spread_8h_bps"])

        # COLLIDE rejects 100x mismatched Binance price and falls back cleanly to OKX Spot ($1.00)
        collide = by_sym["COLLIDE"]
        self.assertEqual(collide["global_spot_venue"], "okx")
        self.assertEqual(collide["kimchi_premium_pct"], 0.0)

    def test_orderbook_mode_top15_and_slippage(self) -> None:
        transport = _make_mock_transport()

        async def _run() -> dict[str, Any]:
            async with httpx.AsyncClient(transport=transport) as client:
                return await kki.fetch_korea_crypto_kimchi_intel(
                    mode="orderbook",
                    symbols=["BTC"],
                    max_items=5,
                    client=client,
                    use_cache=False,
                )

        res = asyncio.run(_run())
        self.assertEqual(res["venue_status"]["upbit_orderbook"], "ok")
        self.assertEqual(len(res["records"]), 1)
        btc = res["records"][0]
        self.assertEqual(len(btc["orderbook_bids"]), 15)
        self.assertEqual(len(btc["orderbook_asks"]), 15)
        self.assertGreater(btc["orderbook_spread_bps"], 0.0)
        self.assertGreater(btc["buy_slippage_10k_usd_bps"], 0.0)
        self.assertGreater(btc["sell_slippage_10k_usd_bps"], 0.0)
        self.assertGreater(btc["orderbook_top15_bid_depth_usd"], 100_000.0)


def _make_stub_fetcher() -> Any:
    """Deterministic stub fetcher matching engine output shape for fast CLI/MCP tests."""
    transport = _make_mock_transport()

    def _fetch(
        *,
        mode: str = "kimchi_premium",
        symbols: list[str] | None = None,
        sort_by: str = "volume_usd",
        min_volume_usd_m: float = 1.0,
        max_items: int = 10,
        timeout_s: float = 10.0,
        use_cache: bool = False,
    ) -> dict[str, Any]:
        async def _go() -> dict[str, Any]:
            async with httpx.AsyncClient(transport=transport) as client:
                return await kki.fetch_korea_crypto_kimchi_intel(
                    mode=mode,
                    symbols=symbols,
                    sort_by=sort_by,
                    min_volume_usd_m=min_volume_usd_m,
                    max_items=max_items,
                    timeout_s=timeout_s,
                    client=client,
                    use_cache=False,
                )

        return asyncio.run(_go())

    return _fetch


class TestMcpStdioAndCli(unittest.TestCase):
    def setUp(self) -> None:
        kki.clear_caches()
        self.fetcher = _make_stub_fetcher()
        self.runtime = kimchi_radar.KimchiRadarRuntime(
            fetcher_fn=self.fetcher,
            transport="stdio",
        )

    def test_mcp_initialize_ping_and_tools_list(self) -> None:
        init_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}
        )
        assert init_resp is not None
        self.assertEqual(init_resp["result"]["protocolVersion"], "2025-03-26")
        self.assertEqual(init_resp["result"]["serverInfo"]["name"], "kimchi-radar")
        self.assertEqual(init_resp["result"]["serverInfo"]["version"], "1.0.0")

        notif_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}
        )
        self.assertIsNone(notif_resp)

        ping_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 2, "method": "ping"}
        )
        assert ping_resp is not None
        self.assertEqual(ping_resp["result"], {})

        list_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}
        )
        assert list_resp is not None
        tools = list_resp["result"]["tools"]
        self.assertEqual(len(tools), 3)
        names = [t["name"] for t in tools]
        self.assertEqual(
            names,
            [
                "get_kimchi_premium_snapshot",
                "get_krw_domestic_arb_and_orderbook",
                "get_perp_funding_basis_matrix",
            ],
        )
        for tool in tools:
            self.assertIn("annotations", tool)
            self.assertTrue(tool["annotations"]["readOnlyHint"])
            self.assertFalse(tool["annotations"]["destructiveHint"])
            self.assertIn("inputSchema", tool)
            self.assertIn("outputSchema", tool)
            self.assertFalse(tool["inputSchema"]["additionalProperties"])

    def test_mcp_call_kimchi_snapshot_and_missing_symbols(self) -> None:
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "get_kimchi_premium_snapshot",
                    "arguments": {
                        "symbols": ["krw-btc", "ETH", "NONEXISTENT"],
                        "sort_by": "kimchi_premium_desc",
                        "max_items": 5,
                    },
                },
            }
        )
        assert resp is not None
        result = resp["result"]
        self.assertFalse(result["isError"])
        sc = result["structuredContent"]
        self.assertEqual(sc["tool"], "get_kimchi_premium_snapshot")
        data = sc["data"]
        self.assertEqual(data["mode"], "kimchi_premium")
        self.assertEqual(data["usd_krw_rate"], 1400.0)
        self.assertEqual(data["fx_source_label"], "Hana Bank (Live)")
        self.assertEqual(data["returned_count"], 2)
        self.assertEqual(data["requested_symbols"], ["BTC", "ETH", "NONEXISTENT"])
        self.assertEqual(data["missing_symbols"], ["NONEXISTENT"])
        self.assertEqual([r["symbol"] for r in data["records"]], ["BTC", "ETH"])
        self.assertEqual(sc["_meta"]["transport"], "stdio")

    def test_mcp_call_domestic_arb_and_orderbook(self) -> None:
        arb_resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "get_krw_domestic_arb_and_orderbook",
                    "arguments": {"mode": "domestic_arb", "max_items": 5},
                },
            }
        )
        assert arb_resp is not None
        arb_data = arb_resp["result"]["structuredContent"]["data"]
        self.assertEqual(arb_data["mode"], "domestic_arb")
        self.assertEqual(arb_data["records"][0]["symbol"], "XRP")
        self.assertEqual(arb_data["records"][0]["domestic_buy_venue"], "coinone")
        self.assertEqual(arb_data["records"][0]["domestic_sell_venue"], "upbit")

        ob_resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "get_krw_domestic_arb_and_orderbook",
                    "arguments": {"mode": "orderbook", "symbols": ["BTC"], "max_items": 5},
                },
            }
        )
        assert ob_resp is not None
        ob_data = ob_resp["result"]["structuredContent"]["data"]
        self.assertEqual(ob_data["mode"], "orderbook")
        self.assertEqual(ob_data["returned_count"], 1)
        self.assertIsNotNone(ob_data["records"][0]["slippage_10k_usd_bps"])

    def test_mcp_call_perp_funding_matrix(self) -> None:
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": {
                    "name": "get_perp_funding_basis_matrix",
                    "arguments": {
                        "symbols": ["BTC", "ETH", "XRP"],
                        "sort_by": "funding_abs_desc",
                        "max_items": 5,
                    },
                },
            }
        )
        assert resp is not None
        data = resp["result"]["structuredContent"]["data"]
        self.assertEqual(data["mode"], "funding_matrix")
        self.assertEqual(data["records"][0]["symbol"], "XRP")
        self.assertEqual(data["records"][0]["binance_funding_8h_bps"], -5.0)
        self.assertEqual(data["records"][0]["okx_funding_8h_bps"], 2.0)
        self.assertEqual(data["records"][0]["max_funding_spread_8h_bps"], 7.0)

    def test_mcp_invalid_arguments_return_is_error_true(self) -> None:
        bad_cases = [
            ("get_kimchi_premium_snapshot", {"sort_by": "invalid_sort"}),
            ("get_kimchi_premium_snapshot", {"unexpected_key": 123}),
            ("get_kimchi_premium_snapshot", {"max_items": 99}),
            ("get_krw_domestic_arb_and_orderbook", {"mode": "funding_matrix"}),
            ("get_krw_domestic_arb_and_orderbook", {"symbols": [f"T{i}" for i in range(11)]}),
            ("get_perp_funding_basis_matrix", {"symbols": ["BAD$SYM"]}),
        ]
        for idx, (tool_name, args) in enumerate(bad_cases, start=20):
            resp = self.runtime.handle_mcp_rpc_message(
                {
                    "jsonrpc": "2.0",
                    "id": idx,
                    "method": "tools/call",
                    "params": {"name": tool_name, "arguments": args},
                }
            )
            assert resp is not None
            self.assertTrue(resp["result"]["isError"], f"Expected isError for {tool_name} {args}")

    def test_stdio_ndjson_loop_single_and_batch(self) -> None:
        lines = [
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
            json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json.dumps(
                [
                    {"jsonrpc": "2.0", "id": 2, "method": "ping"},
                    {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
                ]
            ),
            "{broken json",
        ]
        stdin_buf = io.StringIO("\n".join(lines) + "\n")
        stdout_buf = io.StringIO()
        code = kimchi_radar.run_stdio_mcp(
            stdin=stdin_buf,
            stdout=stdout_buf,
            fetcher_fn=self.fetcher,
        )
        self.assertEqual(code, 0)
        out_lines = [json.loads(ln) for ln in stdout_buf.getvalue().splitlines() if ln.strip()]
        self.assertEqual(len(out_lines), 3)
        self.assertEqual(out_lines[0]["id"], 1)
        self.assertIsInstance(out_lines[1], list)
        self.assertEqual(len(out_lines[1]), 2)
        self.assertEqual(out_lines[2]["error"]["code"], -32700)

    def test_cli_json_and_table_modes(self) -> None:
        out_json = io.StringIO()
        err_buf = io.StringIO()
        rc = kimchi_radar.main(
            ["--mode", "kimchi_premium", "--symbols", "BTC,ETH", "--max-items", "5", "--json"],
            fetcher_fn=self.fetcher,
            stdout=out_json,
            stderr=err_buf,
        )
        self.assertEqual(rc, 0)
        payload = json.loads(out_json.getvalue())
        self.assertEqual(payload["mode"], "kimchi_premium")
        self.assertEqual(payload["returned_count"], 2)

        for mode in ("kimchi_premium", "domestic_arb", "orderbook", "funding_matrix"):
            out_tbl = io.StringIO()
            rc_tbl = kimchi_radar.main(
                ["--mode", mode, "--symbols", "BTC,ETH", "--max-items", "5"],
                fetcher_fn=self.fetcher,
                stdout=out_tbl,
                stderr=err_buf,
            )
            self.assertEqual(rc_tbl, 0)
            self.assertIn(f"Kimchi-Radar ({mode})", out_tbl.getvalue())
            self.assertIn("| BTC |", out_tbl.getvalue())

        out_bad = io.StringIO()
        err_bad = io.StringIO()
        rc_bad = kimchi_radar.main(
            ["--mode", "kimchi_premium", "--symbols", "INVALID$$$"],
            fetcher_fn=self.fetcher,
            stdout=out_bad,
            stderr=err_bad,
        )
        self.assertEqual(rc_bad, 2)
        self.assertIn("Error:", err_bad.getvalue())


if __name__ == "__main__":
    unittest.main()
