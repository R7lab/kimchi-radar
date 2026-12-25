"""Korea Crypto Kimchi Premium, Multi-Venue KRW Arbitrage & Perp Funding Engine.

Pure-Python async HTTP (`httpx`) intelligence engine designed for both Seoul
and US/EU cloud containers (Docker, GitHub Actions, Fly.io, AWS us-east-1),
zero API keys, and <128 MB RAM.

Upstream venues (fetched concurrently with graceful per-venue degradation):
  - Korea Spot & L2: Upbit (market list, chunked tickers, batched L2 orderbook),
    Bithumb (`ALL_KRW`), Coinone (`v2/ticker_new/KRW`)
  - Live USD/KRW FX: Hana Bank via Naver Finance (fallbacks: `open.er-api.com`,
    Frankfurter ECB, Coinbase FX)
  - Global USD/USDT Spot (US/EU geo-block resilient):
    Binance Vision (`data-api.binance.vision`) -> Binance Spot (`api.binance.com`),
    OKX Spot, Coinbase Spot, Kraken Spot (priority resolution with 5x ticker-collision guard)
  - Global Perp Funding (US/EU geo-block resilient):
    Hyperliquid (`metaAndAssetCtxs`), OKX Swap (bulk `instId=ANY` + per-symbol fallback),
    Kraken Futures (`derivatives/api/v3/tickers`), plus opportunistic Binance USD-M Futures
    & Bybit Linear (gracefully report `geo_blocked_451` / `geo_blocked_403` in US regions)
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import math
import re
import statistics
import threading
import time
from typing import Any

import httpx

# ---------------------------------------------------------------------------
# Upstream endpoints & engine constants
# ---------------------------------------------------------------------------

UPBIT_MARKETS_URL = "https://api.upbit.com/v1/market/all?isDetails=true"
UPBIT_TICKER_URL = "https://api.upbit.com/v1/ticker"
UPBIT_ORDERBOOK_URL = "https://api.upbit.com/v1/orderbook"
BITHUMB_TICKER_URL = "https://api.bithumb.com/public/ticker/ALL_KRW"
COINONE_TICKER_URL = "https://api.coinone.co.kr/public/v2/ticker_new/KRW"

NAVER_FX_URL = (
    "https://m.stock.naver.com/front-api/marketIndex/productDetail"
    "?category=exchange&reutersCode=FX_USDKRW"
)
OPEN_ER_FX_URL = "https://open.er-api.com/v6/latest/USD"
FRANKFURTER_FX_URL = "https://api.frankfurter.app/latest?from=USD&to=KRW"
COINBASE_FX_URL = "https://api.coinbase.com/v2/exchange-rates?currency=USD"

BINANCE_VISION_SPOT_URL = "https://data-api.binance.vision/api/v3/ticker/price"
BINANCE_VISION_BOOK_URL = "https://data-api.binance.vision/api/v3/ticker/bookTicker"
BINANCE_SPOT_URL = "https://api.binance.com/api/v3/ticker/price"
BINANCE_BOOK_TICKER_URL = "https://api.binance.com/api/v3/ticker/bookTicker"
OKX_SPOT_TICKERS_URL = "https://www.okx.com/api/v5/market/tickers?instType=SPOT"
COINBASE_PRODUCTS_URL = "https://api.coinbase.com/api/v3/brokerage/market/products?product_type=SPOT"
KRAKEN_SPOT_TICKER_URL = "https://api.kraken.com/0/public/Ticker"

BINANCE_PERP_URL = "https://fapi.binance.com/fapi/v1/premiumIndex"
BYBIT_LINEAR_URL = "https://api.bybit.com/v5/market/tickers?category=linear"
HYPERLIQUID_INFO_URL = "https://api.hyperliquid.xyz/info"
OKX_FUNDING_ALL_URL = "https://www.okx.com/api/v5/public/funding-rate?instId=ANY"
OKX_FUNDING_URL = "https://www.okx.com/api/v5/public/funding-rate"
KRAKEN_FUTURES_TICKERS_URL = "https://futures.kraken.com/derivatives/api/v3/tickers"

VALID_MODES: tuple[str, ...] = (
    "kimchi_premium",
    "domestic_arb",
    "orderbook",
    "funding_matrix",
)
VALID_SORT_BY: tuple[str, ...] = (
    "volume_usd",
    "kimchi_premium_desc",
    "kimchi_premium_asc",
    "domestic_spread_desc",
    "funding_abs_desc",
)

SPOT_VENUE_PRIORITY: tuple[str, ...] = (
    "binance_vision",
    "binance",
    "okx",
    "coinbase",
    "kraken",
)

FIAT_CODES = frozenset(
    {
        "USD",
        "EUR",
        "GBP",
        "JPY",
        "KRW",
        "CNY",
        "AUD",
        "CAD",
        "CHF",
        "HKD",
        "SGD",
        "NZD",
        "SEK",
        "NOK",
        "MXN",
        "BRL",
        "TRY",
        "ZAR",
        "AED",
    }
)

KRAKEN_SYMBOL_ALIASES = {
    "XXBT": "BTC",
    "XBT": "BTC",
    "XETH": "ETH",
    "XXRP": "XRP",
    "XDG": "DOGE",
    "XXDG": "DOGE",
    "XLTC": "LTC",
    "XXLM": "XLM",
    "XETC": "ETC",
    "XZEC": "ZEC",
    "XXMR": "XMR",
    "ZUSD": "USD",
}

# Guard against cross-exchange ticker collisions (different tokens sharing a symbol)
MAX_SPOT_RATIO = 5.0
MIN_SPOT_RATIO = 0.2

UPBIT_TICKER_CHUNK_SIZE = 100
UPBIT_MARKETS_TTL_S = 600.0  # 10 minutes
BINANCE_ACTIVE_TTL_S = 600.0  # 10 minutes
FX_TTL_S = 60.0              # 60 seconds
SNAPSHOT_TTL_S = 10.0        # 10 seconds full multi-venue sweep cache
OKX_CACHE_TTL_S = 10.0       # 10 seconds per-symbol OKX funding cache

MAX_SYMBOLS_FILTER = 15
MAX_ITEMS_CAP = 50
MAX_OKX_REQUESTS = 10
ORDERBOOK_TOP_LEVELS = 15
SLIPPAGE_SIM_NOTIONAL_USD = 10_000.0

SYMBOL_RE = re.compile(r"^[A-Z0-9]{1,16}$")

DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) R7Lab-KimchiRadar/1.0 (+https://r7ai.xyz/kimchi)",
    "Accept": "application/json",
    "Accept-Encoding": "gzip",
}

# ---------------------------------------------------------------------------
# Thread-safe in-memory TTL caches
# ---------------------------------------------------------------------------

_CACHE_LOCK = threading.Lock()
_UPBIT_MARKETS_CACHE: tuple[float, dict[str, dict[str, Any]]] | None = None
_BINANCE_ACTIVE_CACHE: tuple[float, frozenset[str]] | None = None
_FX_CACHE: tuple[float, float, str] | None = None
_SNAPSHOT_CACHE: tuple[float, dict[str, Any]] | None = None
_OKX_FUNDING_CACHE: dict[str, tuple[float, float | None]] = {}


def clear_caches() -> None:
    """Clear all in-memory TTL caches (useful for testing or forced refreshes)."""
    global _UPBIT_MARKETS_CACHE, _BINANCE_ACTIVE_CACHE, _FX_CACHE, _SNAPSHOT_CACHE
    with _CACHE_LOCK:
        _UPBIT_MARKETS_CACHE = None
        _BINANCE_ACTIVE_CACHE = None
        _FX_CACHE = None
        _SNAPSHOT_CACHE = None
        _OKX_FUNDING_CACHE.clear()


class _LazyAsyncClient:
    """Lazily allocates an `httpx.AsyncClient` only when a network call is needed.

    Avoids ~15ms SSLContext initialization on warm snapshot cache hits (<1ms).
    """

    def __init__(self, timeout_s: float, existing: httpx.AsyncClient | None = None) -> None:
        self._timeout_s = timeout_s
        self._existing = existing
        self._owned: httpx.AsyncClient | None = None

    def get(self) -> httpx.AsyncClient:
        if self._existing is not None:
            return self._existing
        if self._owned is None:
            self._owned = httpx.AsyncClient(
                timeout=httpx.Timeout(self._timeout_s),
                follow_redirects=True,
                headers=DEFAULT_HEADERS,
                limits=httpx.Limits(max_connections=32, max_keepalive_connections=16),
            )
        return self._owned

    async def aclose(self) -> None:
        if self._owned is not None:
            await self._owned.aclose()
            self._owned = None


# ---------------------------------------------------------------------------
# Numeric & input validation helpers
# ---------------------------------------------------------------------------


def _safe_float(value: Any) -> float | None:
    """Parse finite float from string/number, returning None on invalid values."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        cleaned = value.strip().replace(",", "")
        if not cleaned:
            return None
        value = cleaned
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return num


def _positive_float(value: Any) -> float | None:
    num = _safe_float(value)
    if num is None or num <= 0.0:
        return None
    return num


def _format_error(exc: BaseException) -> str:
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        if code == 451:
            return "geo_blocked_451"
        if code == 403:
            return "geo_blocked_403"
        if code == 429:
            return "rate_limited_429"
        return f"http_{code}"
    if isinstance(exc, httpx.TimeoutException):
        return "timeout"
    msg = str(exc).strip().replace("\n", " ")
    if len(msg) > 120:
        msg = msg[:117] + "..."
    return f"error: {type(exc).__name__}: {msg}" if msg else f"error: {type(exc).__name__}"


def _normalize_symbols(symbols: list[str] | None) -> list[str] | None:
    if symbols is None:
        return None
    if not isinstance(symbols, (list, tuple)):
        raise ValueError("`symbols` must be a list of base asset ticker strings (e.g. ['BTC', 'ETH']).")
    if len(symbols) == 0:
        return None

    normalized: list[str] = []
    seen: set[str] = set()
    for raw in symbols:
        if not isinstance(raw, str):
            raise ValueError(f"Each symbol must be a string, got {type(raw).__name__}.")
        sym = raw.strip().upper()
        if sym.startswith("KRW-"):
            sym = sym[4:]
        if not SYMBOL_RE.match(sym):
            raise ValueError(f"Invalid asset symbol {raw!r}; expected 1-16 alphanumeric characters.")
        if sym not in seen:
            seen.add(sym)
            normalized.append(sym)

    if len(normalized) > MAX_SYMBOLS_FILTER:
        raise ValueError(f"`symbols` supports at most {MAX_SYMBOLS_FILTER} symbols per call.")
    return normalized


def _validate_inputs(
    *,
    mode: str,
    symbols: list[str] | None,
    sort_by: str,
    min_volume_usd_m: float,
    max_items: int,
    timeout_s: float,
) -> tuple[str, list[str] | None, str, float, int, float]:
    if not isinstance(mode, str) or mode.strip() not in VALID_MODES:
        raise ValueError(f"`mode` must be one of {VALID_MODES}, got {mode!r}.")
    clean_mode = mode.strip()

    if not isinstance(sort_by, str) or sort_by.strip() not in VALID_SORT_BY:
        raise ValueError(f"`sort_by` must be one of {VALID_SORT_BY}, got {sort_by!r}.")
    clean_sort = sort_by.strip()

    clean_symbols = _normalize_symbols(symbols)

    if isinstance(min_volume_usd_m, bool) or not isinstance(min_volume_usd_m, (int, float)):
        raise ValueError("`min_volume_usd_m` must be a finite number between 0 and 10000.")
    clean_min_vol = float(min_volume_usd_m)
    if not math.isfinite(clean_min_vol) or clean_min_vol < 0.0 or clean_min_vol > 10_000.0:
        raise ValueError("`min_volume_usd_m` must be between 0 and 10000.")

    if isinstance(max_items, bool) or not isinstance(max_items, int):
        raise ValueError(f"`max_items` must be an integer between 1 and {MAX_ITEMS_CAP}.")
    if max_items < 1 or max_items > MAX_ITEMS_CAP:
        raise ValueError(f"`max_items` must be between 1 and {MAX_ITEMS_CAP}, got {max_items}.")

    if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)):
        raise ValueError("`timeout_s` must be a positive number <= 60.")
    clean_timeout = float(timeout_s)
    if not math.isfinite(clean_timeout) or clean_timeout <= 0.0 or clean_timeout > 60.0:
        raise ValueError("`timeout_s` must be > 0 and <= 60.")

    return clean_mode, clean_symbols, clean_sort, clean_min_vol, max_items, clean_timeout


# ---------------------------------------------------------------------------
# Pure math functions (directly unit-testable)
# ---------------------------------------------------------------------------


def compute_kimchi_premium_pct(
    krw_price: float | None,
    usd_krw_rate: float | None,
    global_usdt_price: float | None,
) -> tuple[float | None, float | None]:
    """Return `(krw_price_in_usd, kimchi_premium_pct)`.

    `upbit_usd = upbit_krw / usd_krw_rate`
    `kimchi_premium_pct = round(((upbit_usd / global_usdt) - 1.0) * 100.0, 3)`
    """
    if (
        krw_price is None
        or usd_krw_rate is None
        or krw_price <= 0.0
        or usd_krw_rate <= 0.0
    ):
        return None, None

    usd_equiv = krw_price / usd_krw_rate
    usd_rounded = round(usd_equiv, 6)
    if global_usdt_price is None or global_usdt_price <= 0.0:
        return usd_rounded, None

    premium = round(((usd_equiv / global_usdt_price) - 1.0) * 100.0, 3)
    return usd_rounded, premium


def compute_upbit_bithumb_arb_pct(
    upbit_krw: float | None,
    bithumb_krw: float | None,
) -> float | None:
    """Signed Upbit vs Bithumb KRW spread (%). Positive means Upbit > Bithumb."""
    if (
        upbit_krw is None
        or bithumb_krw is None
        or upbit_krw <= 0.0
        or bithumb_krw <= 0.0
    ):
        return None
    base = min(upbit_krw, bithumb_krw)
    return round(((upbit_krw - bithumb_krw) / base) * 100.0, 3)


def compute_max_domestic_arb(
    *,
    upbit_krw: float | None,
    bithumb_krw: float | None,
    coinone_krw: float | None,
) -> tuple[float | None, str | None, str | None]:
    """Compute max `(high - low) / low * 100` across available KRW venues.

    Returns `(max_domestic_arb_pct, domestic_buy_venue, domestic_sell_venue)`.
    """
    venues: list[tuple[str, float]] = []
    for name, price in (
        ("upbit", upbit_krw),
        ("bithumb", bithumb_krw),
        ("coinone", coinone_krw),
    ):
        if price is not None and price > 0.0:
            venues.append((name, price))

    if len(venues) < 2:
        return None, None, None

    low_venue, low_price = min(venues, key=lambda kv: kv[1])
    high_venue, high_price = max(venues, key=lambda kv: kv[1])
    if high_price <= low_price:
        return 0.0, None, None

    spread_pct = round(((high_price - low_price) / low_price) * 100.0, 3)
    return spread_pct, low_venue, high_venue


def compute_annualized_carry_pct(
    *,
    binance_rate_8h: float | None = None,
    bybit_rate_8h: float | None = None,
    okx_rate_8h: float | None = None,
    hl_rate_1h: float | None = None,
    kraken_rate_1h: float | None = None,
) -> float | None:
    """Compute annualized perp funding carry (%) using Binance 8h or best globally available."""
    for rate_8h in (binance_rate_8h, bybit_rate_8h, okx_rate_8h):
        if rate_8h is not None:
            return round(rate_8h * 3.0 * 365.0 * 100.0, 2)
    for rate_1h in (hl_rate_1h, kraken_rate_1h):
        if rate_1h is not None:
            return round(rate_1h * 24.0 * 365.0 * 100.0, 2)
    return None


def compute_orderbook_metrics(
    units: list[dict[str, Any]],
    *,
    usd_krw_rate: float | None,
    notional_usd: float = SLIPPAGE_SIM_NOTIONAL_USD,
    top_levels: int = ORDERBOOK_TOP_LEVELS,
) -> dict[str, Any]:
    """Compute top-15 L2 bids/asks, mid price, spread bps, and $10k USD slippage bps."""
    asks: list[dict[str, float]] = []
    bids: list[dict[str, float]] = []

    for unit in units[:top_levels]:
        if not isinstance(unit, dict):
            continue
        ap = _positive_float(unit.get("ask_price"))
        asz = _positive_float(unit.get("ask_size"))
        if ap is not None and asz is not None:
            asks.append({"price_krw": ap, "size": asz})

        bp = _positive_float(unit.get("bid_price"))
        bsz = _positive_float(unit.get("bid_size"))
        if bp is not None and bsz is not None:
            bids.append({"price_krw": bp, "size": bsz})

    asks.sort(key=lambda x: x["price_krw"])
    bids.sort(key=lambda x: x["price_krw"], reverse=True)

    if not asks or not bids:
        return {
            "orderbook_mid_krw": None,
            "orderbook_spread_bps": None,
            "buy_slippage_10k_usd_bps": None,
            "sell_slippage_10k_usd_bps": None,
            "slippage_10k_usd_bps": None,
            "orderbook_top15_bid_depth_usd": None,
            "orderbook_top15_ask_depth_usd": None,
            "orderbook_bids": bids,
            "orderbook_asks": asks,
        }

    best_ask = asks[0]["price_krw"]
    best_bid = bids[0]["price_krw"]
    mid = (best_ask + best_bid) / 2.0
    spread_bps = round(((best_ask - best_bid) / mid) * 10_000.0, 3)

    bid_depth_krw = sum(level["price_krw"] * level["size"] for level in bids)
    ask_depth_krw = sum(level["price_krw"] * level["size"] for level in asks)

    buy_slip_bps: float | None = None
    sell_slip_bps: float | None = None
    bid_depth_usd: float | None = None
    ask_depth_usd: float | None = None

    if usd_krw_rate is not None and usd_krw_rate > 0.0:
        bid_depth_usd = round(bid_depth_krw / usd_krw_rate, 2)
        ask_depth_usd = round(ask_depth_krw / usd_krw_rate, 2)
        target_krw = notional_usd * usd_krw_rate

        # Simulated market BUY of `target_krw` KRW walking asks ascending
        rem_krw = target_krw
        spent_krw = 0.0
        bought_qty = 0.0
        for level in asks:
            price = level["price_krw"]
            size = level["size"]
            lvl_notional = price * size
            if rem_krw <= lvl_notional:
                bought_qty += rem_krw / price
                spent_krw += rem_krw
                rem_krw = 0.0
                break
            bought_qty += size
            spent_krw += lvl_notional
            rem_krw -= lvl_notional

        if rem_krw <= 1e-6 and bought_qty > 0.0:
            vwap_buy = spent_krw / bought_qty
            buy_slip_bps = round(((vwap_buy - mid) / mid) * 10_000.0, 3)

        # Simulated market SELL of `target_krw / mid` base asset walking bids descending
        target_qty = target_krw / mid
        rem_qty = target_qty
        proceeds_krw = 0.0
        sold_qty = 0.0
        for level in bids:
            price = level["price_krw"]
            size = level["size"]
            take = min(rem_qty, size)
            proceeds_krw += take * price
            sold_qty += take
            rem_qty -= take
            if rem_qty <= 1e-12:
                rem_qty = 0.0
                break

        if rem_qty <= 1e-9 and sold_qty > 0.0:
            vwap_sell = proceeds_krw / sold_qty
            sell_slip_bps = round(((mid - vwap_sell) / mid) * 10_000.0, 3)

    avg_slip: float | None
    if buy_slip_bps is not None and sell_slip_bps is not None:
        avg_slip = round((buy_slip_bps + sell_slip_bps) / 2.0, 3)
    elif buy_slip_bps is not None:
        avg_slip = buy_slip_bps
    else:
        avg_slip = sell_slip_bps

    return {
        "orderbook_mid_krw": round(mid, 6),
        "orderbook_spread_bps": spread_bps,
        "buy_slippage_10k_usd_bps": buy_slip_bps,
        "sell_slippage_10k_usd_bps": sell_slip_bps,
        "slippage_10k_usd_bps": avg_slip,
        "orderbook_top15_bid_depth_usd": bid_depth_usd,
        "orderbook_top15_ask_depth_usd": ask_depth_usd,
        "orderbook_bids": bids,
        "orderbook_asks": asks,
    }


# ---------------------------------------------------------------------------
# Upstream async fetchers: Korean KRW Spot
# ---------------------------------------------------------------------------


async def _fetch_upbit_markets(
    client: httpx.AsyncClient,
    *,
    use_cache: bool,
) -> dict[str, dict[str, Any]]:
    global _UPBIT_MARKETS_CACHE
    now = time.monotonic()
    if use_cache:
        with _CACHE_LOCK:
            if _UPBIT_MARKETS_CACHE is not None and (now - _UPBIT_MARKETS_CACHE[0]) < UPBIT_MARKETS_TTL_S:
                return _UPBIT_MARKETS_CACHE[1]

    resp = await client.get(UPBIT_MARKETS_URL)
    resp.raise_for_status()
    raw_list = resp.json()
    if not isinstance(raw_list, list):
        raise ValueError("Unexpected Upbit markets payload")

    markets: dict[str, dict[str, Any]] = {}
    for item in raw_list:
        if not isinstance(item, dict):
            continue
        market_code = item.get("market")
        if not isinstance(market_code, str) or not market_code.startswith("KRW-"):
            continue
        sym = market_code.split("-", 1)[1].upper()
        event = item.get("market_event") if isinstance(item.get("market_event"), dict) else {}
        warning = bool(event.get("warning", False))
        caution_dict = event.get("caution") if isinstance(event.get("caution"), dict) else {}
        cautions = sorted(k for k, v in caution_dict.items() if bool(v))
        markets[sym] = {
            "market": market_code,
            "korean_name": item.get("korean_name"),
            "english_name": item.get("english_name"),
            "warning": warning,
            "cautions": cautions,
        }

    if use_cache and markets:
        with _CACHE_LOCK:
            _UPBIT_MARKETS_CACHE = (time.monotonic(), markets)
    return markets


async def _fetch_upbit_chain(
    client: httpx.AsyncClient,
    *,
    use_cache: bool,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], str]:
    """Fetch Upbit KRW market metadata (cached 10m) + all KRW tickers concurrently."""
    markets = await _fetch_upbit_markets(client, use_cache=use_cache)
    market_codes = [meta["market"] for meta in markets.values()]
    if not market_codes:
        return markets, {}, "ok"

    chunks = [
        market_codes[i : i + UPBIT_TICKER_CHUNK_SIZE]
        for i in range(0, len(market_codes), UPBIT_TICKER_CHUNK_SIZE)
    ]

    async def _fetch_chunk(chunk: list[str]) -> list[dict[str, Any]]:
        resp = await client.get(UPBIT_TICKER_URL, params={"markets": ",".join(chunk)})
        if resp.status_code == 429:
            await asyncio.sleep(0.25)
            resp = await client.get(UPBIT_TICKER_URL, params={"markets": ",".join(chunk)})
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, list):
            raise ValueError("Unexpected Upbit ticker chunk payload")
        return data

    chunk_results = await asyncio.gather(
        *(_fetch_chunk(ch) for ch in chunks),
        return_exceptions=True,
    )

    tickers: dict[str, dict[str, Any]] = {}
    errors: list[BaseException] = []
    ok_chunks = 0
    for res in chunk_results:
        if isinstance(res, BaseException):
            errors.append(res)
            continue
        ok_chunks += 1
        for row in res:
            if not isinstance(row, dict):
                continue
            mkt = row.get("market")
            if not isinstance(mkt, str) or not mkt.startswith("KRW-"):
                continue
            sym = mkt.split("-", 1)[1].upper()
            price = _positive_float(row.get("trade_price"))
            if price is None:
                continue
            tickers[sym] = {
                "price_krw": price,
                "acc_trade_price_24h": _safe_float(row.get("acc_trade_price_24h")) or 0.0,
                "signed_change_rate": _safe_float(row.get("signed_change_rate")),
            }

    if not tickers and errors:
        raise errors[0]

    status = "ok" if not errors else f"partial ({ok_chunks}/{len(chunks)} chunks ok)"
    return markets, tickers, status


async def _fetch_bithumb(client: httpx.AsyncClient) -> dict[str, dict[str, float]]:
    resp = await client.get(BITHUMB_TICKER_URL)
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, dict) or str(payload.get("status")) != "0000":
        raise ValueError(f"Bithumb API status={payload.get('status') if isinstance(payload, dict) else 'invalid'}")

    data = payload.get("data")
    if not isinstance(data, dict):
        raise ValueError("Unexpected Bithumb data payload")

    out: dict[str, dict[str, float]] = {}
    for key, val in data.items():
        if not isinstance(val, dict):
            continue
        sym = str(key).strip().upper()
        price = _positive_float(val.get("closing_price"))
        if price is None:
            continue
        vol_krw = _safe_float(val.get("acc_trade_value_24H")) or 0.0
        out[sym] = {"price_krw": price, "vol_24h_krw": vol_krw}
    return out


async def _fetch_coinone(client: httpx.AsyncClient) -> dict[str, dict[str, float]]:
    resp = await client.get(COINONE_TICKER_URL)
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, dict) or payload.get("result") != "success":
        raise ValueError(f"Coinone API result={payload.get('result') if isinstance(payload, dict) else 'invalid'}")

    tickers = payload.get("tickers")
    if not isinstance(tickers, list):
        raise ValueError("Unexpected Coinone tickers payload")

    out: dict[str, dict[str, float]] = {}
    for row in tickers:
        if not isinstance(row, dict):
            continue
        sym_raw = row.get("target_currency")
        if not isinstance(sym_raw, str) or not sym_raw.strip():
            continue
        sym = sym_raw.strip().upper()
        price = _positive_float(row.get("last"))
        if price is None:
            continue
        vol_krw = _safe_float(row.get("quote_volume")) or 0.0
        out[sym] = {"price_krw": price, "vol_24h_krw": vol_krw}
    return out


# ---------------------------------------------------------------------------
# Upstream async fetchers: Live USD/KRW FX (Hana Primary + Global Fallbacks)
# ---------------------------------------------------------------------------


async def _fetch_fx(
    client: httpx.AsyncClient,
    *,
    use_cache: bool,
) -> tuple[float | None, str, dict[str, str]]:
    """Fetch live USD/KRW FX: Hana Bank -> open.er-api -> Frankfurter -> Coinbase FX (cached 60s)."""
    global _FX_CACHE
    now = time.monotonic()
    if use_cache:
        with _CACHE_LOCK:
            if _FX_CACHE is not None and (now - _FX_CACHE[0]) < FX_TTL_S:
                _, cached_rate, cached_src = _FX_CACHE
                return cached_rate, cached_src, {
                    "fx_hana": "ok (cached)" if "hana" in cached_src else "fallback_cached"
                }

    fx_statuses: dict[str, str] = {}

    # 1. Primary: Hana Bank live spot via Naver Finance
    try:
        resp = await client.get(NAVER_FX_URL)
        resp.raise_for_status()
        payload = resp.json()
        result = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(result, dict):
            raise ValueError("Missing result object in Naver FX payload")
        rate = _positive_float(result.get("calcPrice")) or _positive_float(result.get("closePrice"))
        if rate is None or rate < 500.0 or rate > 5000.0:
            raise ValueError(f"Invalid Hana USD/KRW rate: {rate}")
        fx_statuses["fx_hana"] = "ok"
        if use_cache:
            with _CACHE_LOCK:
                _FX_CACHE = (time.monotonic(), rate, "hana_bank_naver")
        return rate, "hana_bank_naver", fx_statuses
    except Exception as exc:
        fx_statuses["fx_hana"] = _format_error(exc)

    # 2. Fallback 1: open.er-api.com (globally open, zero key)
    try:
        resp = await client.get(OPEN_ER_FX_URL)
        resp.raise_for_status()
        payload = resp.json()
        rates = payload.get("rates") if isinstance(payload, dict) else None
        rate = _positive_float(rates.get("KRW")) if isinstance(rates, dict) else None
        if rate is None or rate < 500.0 or rate > 5000.0:
            raise ValueError(f"Invalid open.er-api USD/KRW rate: {rate}")
        fx_statuses["fx_open_er_api"] = "ok"
        if use_cache:
            with _CACHE_LOCK:
                _FX_CACHE = (time.monotonic(), rate, "open_er_api_fallback")
        return rate, "open_er_api_fallback", fx_statuses
    except Exception as exc:
        fx_statuses["fx_open_er_api"] = _format_error(exc)

    # 3. Fallback 2: Frankfurter (ECB daily USD/KRW)
    try:
        resp = await client.get(FRANKFURTER_FX_URL)
        resp.raise_for_status()
        payload = resp.json()
        rates = payload.get("rates") if isinstance(payload, dict) else None
        rate = _positive_float(rates.get("KRW")) if isinstance(rates, dict) else None
        if rate is None or rate < 500.0 or rate > 5000.0:
            raise ValueError(f"Invalid Frankfurter USD/KRW rate: {rate}")
        fx_statuses["fx_frankfurter"] = "ok"
        if use_cache:
            with _CACHE_LOCK:
                _FX_CACHE = (time.monotonic(), rate, "frankfurter_ecb_fallback")
        return rate, "frankfurter_ecb_fallback", fx_statuses
    except Exception as exc:
        fx_statuses["fx_frankfurter"] = _format_error(exc)

    # 4. Fallback 3: Coinbase USD/KRW exchange rate
    try:
        resp = await client.get(COINBASE_FX_URL)
        resp.raise_for_status()
        payload = resp.json()
        rates = payload.get("data", {}).get("rates") if isinstance(payload, dict) else None
        rate = _positive_float(rates.get("KRW")) if isinstance(rates, dict) else None
        if rate is None or rate < 500.0 or rate > 5000.0:
            raise ValueError(f"Invalid Coinbase USD/KRW rate: {rate}")
        fx_statuses["fx_coinbase"] = "ok"
        if use_cache:
            with _CACHE_LOCK:
                _FX_CACHE = (time.monotonic(), rate, "coinbase_fx_fallback")
        return rate, "coinbase_fx_fallback", fx_statuses
    except Exception as exc:
        fx_statuses["fx_coinbase"] = _format_error(exc)

    # Last-resort: stale in-memory FX cache if present
    if use_cache:
        with _CACHE_LOCK:
            if _FX_CACHE is not None:
                return _FX_CACHE[1], "stale_cache", fx_statuses

    return None, "unavailable", fx_statuses


# ---------------------------------------------------------------------------
# Upstream async fetchers: Global Spot (US/EU Geo-Block Resilient)
# ---------------------------------------------------------------------------


async def _fetch_binance_spot_host(
    client: httpx.AsyncClient,
    price_url: str,
    book_url: str,
    *,
    use_cache: bool,
) -> dict[str, float]:
    global _BINANCE_ACTIVE_CACHE
    now = time.monotonic()
    cached_active: frozenset[str] | None = None
    if use_cache:
        with _CACHE_LOCK:
            if _BINANCE_ACTIVE_CACHE is not None and (now - _BINANCE_ACTIVE_CACHE[0]) < BINANCE_ACTIVE_TTL_S:
                cached_active = _BINANCE_ACTIVE_CACHE[1]

    if cached_active is not None:
        price_resp = await client.get(price_url)
        price_resp.raise_for_status()
        rows = price_resp.json()
        active: frozenset[str] | None = cached_active
    else:
        price_res, book_res = await asyncio.gather(
            client.get(price_url),
            client.get(book_url),
            return_exceptions=True,
        )
        if isinstance(price_res, BaseException):
            raise price_res
        price_res.raise_for_status()
        rows = price_res.json()
        active = None
        if not isinstance(book_res, BaseException) and book_res.status_code == 200:
            try:
                book_rows = book_res.json()
                if isinstance(book_rows, list):
                    active_set: set[str] = set()
                    for row in book_rows:
                        if not isinstance(row, dict):
                            continue
                        sym = row.get("symbol")
                        if not isinstance(sym, str) or not sym.endswith("USDT"):
                            continue
                        if _positive_float(row.get("bidPrice")) and _positive_float(row.get("askPrice")):
                            active_set.add(sym[:-4].upper())
                    if active_set:
                        active = frozenset(active_set)
                        if use_cache:
                            with _CACHE_LOCK:
                                _BINANCE_ACTIVE_CACHE = (time.monotonic(), active)
            except Exception:
                active = None

    if not isinstance(rows, list):
        raise ValueError("Unexpected Binance spot payload")

    out: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        sym = row.get("symbol")
        if not isinstance(sym, str) or not sym.endswith("USDT"):
            continue
        base = sym[:-4].upper()
        if active is not None and base not in active:
            continue
        price = _positive_float(row.get("price"))
        if base and price is not None:
            out[base] = price
    return out


async def _fetch_binance_spot_with_fallback(
    client: httpx.AsyncClient,
    *,
    use_cache: bool,
) -> tuple[str | None, dict[str, float], dict[str, str]]:
    """Try globally open `data-api.binance.vision` first (US/EU safe); fall back to `api.binance.com`."""
    statuses: dict[str, str] = {}
    try:
        prices = await _fetch_binance_spot_host(
            client,
            BINANCE_VISION_SPOT_URL,
            BINANCE_VISION_BOOK_URL,
            use_cache=use_cache,
        )
        if prices:
            statuses["binance_spot"] = "ok (binance_vision)"
            return "binance_vision", prices, statuses
        statuses["binance_vision"] = "empty_response"
    except Exception as exc:
        statuses["binance_vision"] = _format_error(exc)

    try:
        prices = await _fetch_binance_spot_host(
            client,
            BINANCE_SPOT_URL,
            BINANCE_BOOK_TICKER_URL,
            use_cache=use_cache,
        )
        if prices:
            statuses["binance_spot"] = "ok"
            return "binance", prices, statuses
        statuses["binance_spot"] = "empty_response"
    except Exception as exc:
        statuses["binance_spot"] = _format_error(exc)

    return None, {}, statuses


async def _fetch_okx_spot(client: httpx.AsyncClient) -> dict[str, float]:
    resp = await client.get(OKX_SPOT_TICKERS_URL)
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, dict) or str(payload.get("code")) != "0":
        raise ValueError(f"OKX spot code={payload.get('code') if isinstance(payload, dict) else 'invalid'}")
    rows = payload.get("data")
    if not isinstance(rows, list):
        raise ValueError("Unexpected OKX spot payload")

    out: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        inst = row.get("instId")
        if not isinstance(inst, str) or not inst.endswith("-USDT"):
            continue
        base = inst[:-5].upper()
        px = _positive_float(row.get("last"))
        if base and px is not None:
            out[base] = px
    return out


async def _fetch_coinbase_spot(client: httpx.AsyncClient) -> dict[str, float]:
    """Fetch active USD/USDC crypto spot prices from Coinbase v3 public products API."""
    resp = await client.get(COINBASE_PRODUCTS_URL)
    resp.raise_for_status()
    payload = resp.json()
    products = payload.get("products") if isinstance(payload, dict) else None
    if not isinstance(products, list):
        raise ValueError("Unexpected Coinbase products payload")

    usd_prices: dict[str, float] = {}
    usdc_prices: dict[str, float] = {}
    for prod in products:
        if not isinstance(prod, dict):
            continue
        if prod.get("is_disabled") or prod.get("trading_disabled"):
            continue
        if str(prod.get("status", "")).lower() != "online":
            continue
        quote = str(prod.get("quote_currency_id") or "").upper()
        if quote not in ("USD", "USDC"):
            continue
        base = str(prod.get("base_currency_id") or "").strip().upper()
        if not base or base in FIAT_CODES:
            continue
        px = _positive_float(prod.get("price"))
        if px is None:
            continue
        if quote == "USD":
            usd_prices[base] = px
        else:
            usdc_prices[base] = px

    merged = dict(usdc_prices)
    merged.update(usd_prices)
    return merged


async def _fetch_kraken_spot(client: httpx.AsyncClient) -> dict[str, float]:
    """Fetch all active Kraken USD spot pairs in a single bulk call."""
    resp = await client.get(KRAKEN_SPOT_TICKER_URL)
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, dict):
        raise ValueError("Unexpected Kraken spot payload")
    result = payload.get("result")
    if not isinstance(result, dict):
        raise ValueError("Missing Kraken spot result")

    out: dict[str, float] = {}
    for pair_key, info in result.items():
        if not isinstance(pair_key, str) or not isinstance(info, dict):
            continue
        pk = pair_key.upper()
        if pk.endswith("ZUSD"):
            base_raw = pk[:-4]
        elif pk.endswith("USD") and not pk.endswith("USDT") and not pk.endswith("USDC"):
            base_raw = pk[:-3]
        else:
            continue
        if "." in base_raw or "/" in base_raw:
            continue
        base = KRAKEN_SYMBOL_ALIASES.get(base_raw, base_raw)
        if not base or base in FIAT_CODES:
            continue
        close = info.get("c")
        px = _positive_float(close[0]) if isinstance(close, list) and close else None
        if px is not None:
            out[base] = px
    return out


# ---------------------------------------------------------------------------
# Upstream async fetchers: Global Perp Funding & Upbit L2 Orderbook
# ---------------------------------------------------------------------------


async def _fetch_binance_perp(client: httpx.AsyncClient) -> dict[str, float]:
    """Return map of contract symbol (e.g. 'BTCUSDT', '1000PEPEUSDT') -> 8h funding decimal rate."""
    resp = await client.get(BINANCE_PERP_URL)
    resp.raise_for_status()
    rows = resp.json()
    if not isinstance(rows, list):
        raise ValueError("Unexpected Binance perp payload")

    out: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        sym = row.get("symbol")
        if not isinstance(sym, str) or not sym.endswith("USDT"):
            continue
        rate = _safe_float(row.get("lastFundingRate"))
        if rate is not None:
            out[sym.upper()] = rate
    return out


async def _fetch_bybit_linear(client: httpx.AsyncClient) -> dict[str, float]:
    """Return map of contract symbol -> 8h-normalized funding decimal rate."""
    resp = await client.get(BYBIT_LINEAR_URL)
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, dict) or payload.get("retCode") != 0:
        raise ValueError(f"Bybit API retCode={payload.get('retCode') if isinstance(payload, dict) else 'invalid'}")

    rows = payload.get("result", {}).get("list")
    if not isinstance(rows, list):
        raise ValueError("Unexpected Bybit linear tickers payload")

    out: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        sym = row.get("symbol")
        if not isinstance(sym, str) or not sym.endswith("USDT"):
            continue
        rate = _safe_float(row.get("fundingRate"))
        if rate is None:
            continue
        interval_h = _positive_float(row.get("fundingIntervalHour")) or 8.0
        rate_8h = rate * (8.0 / interval_h)
        out[sym.upper()] = rate_8h
    return out


async def _fetch_hyperliquid(client: httpx.AsyncClient) -> dict[str, float]:
    """Return map of Hyperliquid coin name (e.g. 'BTC', 'kPEPE') -> 1h funding decimal rate."""
    resp = await client.post(HYPERLIQUID_INFO_URL, json={"type": "metaAndAssetCtxs"})
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, list) or len(payload) < 2:
        raise ValueError("Unexpected Hyperliquid metaAndAssetCtxs payload")

    meta, ctxs = payload[0], payload[1]
    universe = meta.get("universe") if isinstance(meta, dict) else None
    if not isinstance(universe, list) or not isinstance(ctxs, list):
        raise ValueError("Malformed Hyperliquid universe/ctxs")

    out: dict[str, float] = {}
    for asset, ctx in zip(universe, ctxs):
        if not isinstance(asset, dict) or not isinstance(ctx, dict):
            continue
        name = asset.get("name")
        if not isinstance(name, str) or not name:
            continue
        rate_1h = _safe_float(ctx.get("funding"))
        if rate_1h is not None:
            out[name] = rate_1h
    return out


async def _fetch_okx_funding_all(client: httpx.AsyncClient) -> dict[str, float]:
    """Fetch all OKX USDT-SWAP funding rates in one globally open HTTP call (8h-normalized)."""
    resp = await client.get(OKX_FUNDING_ALL_URL)
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, dict) or str(payload.get("code")) != "0":
        raise ValueError(f"OKX funding code={payload.get('code') if isinstance(payload, dict) else 'invalid'}")
    rows = payload.get("data")
    if not isinstance(rows, list):
        raise ValueError("Unexpected OKX funding payload")

    out: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        inst = row.get("instId")
        if not isinstance(inst, str) or not inst.endswith("-USDT-SWAP"):
            continue
        rate = _safe_float(row.get("fundingRate"))
        if rate is None:
            continue
        ft = _safe_float(row.get("fundingTime"))
        nft = _safe_float(row.get("nextFundingTime"))
        interval_h = 8.0
        if ft is not None and nft is not None and nft > ft:
            hours = (nft - ft) / 3_600_000.0
            if 0.5 <= hours <= 24.0:
                interval_h = hours
        sym = inst[:-10].upper()
        out[sym] = rate * (8.0 / interval_h)
    return out


async def _fetch_kraken_futures(client: httpx.AsyncClient) -> dict[str, float]:
    """Fetch Kraken Futures perpetual 1h relative funding rates (globally open in US/EU/Asia)."""
    resp = await client.get(KRAKEN_FUTURES_TICKERS_URL)
    resp.raise_for_status()
    payload = resp.json()
    tickers = payload.get("tickers") if isinstance(payload, dict) else None
    if not isinstance(tickers, list):
        raise ValueError("Unexpected Kraken Futures tickers payload")

    out: dict[str, float] = {}
    for row in tickers:
        if not isinstance(row, dict):
            continue
        if row.get("tag") != "perpetual" or row.get("suspended"):
            continue
        contract = row.get("symbol")
        if not isinstance(contract, str):
            continue
        su = contract.upper()
        if not (su.startswith("PF_") and su.endswith("USD")):
            continue
        rate_1h = _safe_float(row.get("relativeFundingRate"))
        if rate_1h is None:
            continue
        base_raw = su[3:-3]
        if base_raw.startswith("1000") and len(base_raw) > 4:
            base_raw = base_raw[4:]
        sym = KRAKEN_SYMBOL_ALIASES.get(base_raw, base_raw)
        if sym:
            out[sym] = rate_1h
    return out


async def _fetch_upbit_orderbooks(
    client: httpx.AsyncClient,
    symbols: list[str],
) -> dict[str, list[dict[str, Any]]]:
    """Fetch batched Upbit L2 orderbooks for valid KRW symbols in one call."""
    if not symbols:
        return {}
    markets = [f"KRW-{sym}" for sym in symbols]
    resp = await client.get(UPBIT_ORDERBOOK_URL, params={"markets": ",".join(markets)})
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, list):
        raise ValueError("Unexpected Upbit orderbook payload")

    out: dict[str, list[dict[str, Any]]] = {}
    for item in payload:
        if not isinstance(item, dict):
            continue
        mkt = item.get("market")
        units = item.get("orderbook_units")
        if isinstance(mkt, str) and mkt.startswith("KRW-") and isinstance(units, list):
            out[mkt.split("-", 1)[1].upper()] = units
    return out


async def _fetch_okx_funding_batch(
    lazy_client: _LazyAsyncClient,
    symbols: list[str],
    *,
    use_cache: bool,
) -> tuple[dict[str, float | None], str]:
    """Per-symbol OKX swap funding fallback (used only if bulk `instId=ANY` failed)."""
    target = symbols[:MAX_OKX_REQUESTS]
    if not target:
        return {}, "skipped"

    now = time.monotonic()
    results: dict[str, float | None] = {}
    to_fetch: list[str] = []

    if use_cache:
        with _CACHE_LOCK:
            for sym in target:
                cached = _OKX_FUNDING_CACHE.get(sym)
                if cached is not None and (now - cached[0]) < OKX_CACHE_TTL_S:
                    results[sym] = cached[1]
                else:
                    to_fetch.append(sym)
    else:
        to_fetch = list(target)

    if not to_fetch:
        return results, "ok (cached)"

    client = lazy_client.get()

    async def _one(sym: str) -> tuple[str, float | None]:
        resp = await client.get(OKX_FUNDING_URL, params={"instId": f"{sym}-USDT-SWAP"})
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict):
            raise ValueError("Unexpected OKX payload")
        code = str(payload.get("code", ""))
        if code == "51001":
            return sym, None
        if code != "0":
            raise ValueError(f"OKX code={code} msg={payload.get('msg', '')}")
        rows = payload.get("data")
        if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
            return sym, None
        row = rows[0]
        rate = _safe_float(row.get("fundingRate"))
        if rate is None:
            return sym, None

        ft = _safe_float(row.get("fundingTime"))
        nft = _safe_float(row.get("nextFundingTime"))
        interval_h = 8.0
        if ft is not None and nft is not None and nft > ft:
            hours = (nft - ft) / 3_600_000.0
            if 0.5 <= hours <= 24.0:
                interval_h = hours
        rate_8h = rate * (8.0 / interval_h)
        return sym, rate_8h

    batch = await asyncio.gather(*(_one(sym) for sym in to_fetch), return_exceptions=True)
    ok_count = 0
    errors: list[BaseException] = []
    for sym, res in zip(to_fetch, batch):
        if isinstance(res, BaseException):
            errors.append(res)
            results[sym] = None
        else:
            _, rate_8h = res
            results[sym] = rate_8h
            ok_count += 1
            if use_cache:
                with _CACHE_LOCK:
                    _OKX_FUNDING_CACHE[sym] = (time.monotonic(), rate_8h)

    if ok_count == 0 and errors:
        return results, _format_error(errors[0])
    if errors:
        return results, f"partial ({ok_count}/{len(to_fetch)} ok)"
    return results, "ok"


# ---------------------------------------------------------------------------
# Cross-venue symbol lookup helpers (handles 1000x & k-prefix contracts)
# ---------------------------------------------------------------------------


def _lookup_binance_perp_rate(sym: str, perp_map: dict[str, float]) -> float | None:
    for candidate in (f"{sym}USDT", f"1000{sym}USDT", f"1000000{sym}USDT"):
        if candidate in perp_map:
            return perp_map[candidate]
    return None


def _lookup_bybit_perp_rate(sym: str, perp_map: dict[str, float]) -> float | None:
    for candidate in (
        f"{sym}USDT",
        f"1000{sym}USDT",
        f"{sym}1000USDT",
        f"10000{sym}USDT",
        f"1000000{sym}USDT",
    ):
        if candidate in perp_map:
            return perp_map[candidate]
    return None


def _lookup_hl_perp_rate(sym: str, hl_map: dict[str, float]) -> float | None:
    for candidate in (sym, f"k{sym}"):
        if candidate in hl_map:
            return hl_map[candidate]
    return None


# ---------------------------------------------------------------------------
# Multi-venue sweep + snapshot assembly
# ---------------------------------------------------------------------------


async def _fetch_multi_venue_snapshot(
    lazy_client: _LazyAsyncClient,
    *,
    use_cache: bool,
) -> tuple[dict[str, Any], bool]:
    """Run Korean KRW + FX + Global Spot + Perp Funding calls concurrently with 10s cache."""
    global _SNAPSHOT_CACHE
    now = time.monotonic()
    if use_cache:
        with _CACHE_LOCK:
            if _SNAPSHOT_CACHE is not None and (now - _SNAPSHOT_CACHE[0]) < SNAPSHOT_TTL_S:
                return _SNAPSHOT_CACHE[1], True

    client = lazy_client.get()
    tasks = (
        _fetch_upbit_chain(client, use_cache=use_cache),
        _fetch_bithumb(client),
        _fetch_coinone(client),
        _fetch_fx(client, use_cache=use_cache),
        _fetch_binance_spot_with_fallback(client, use_cache=use_cache),
        _fetch_okx_spot(client),
        _fetch_coinbase_spot(client),
        _fetch_kraken_spot(client),
        _fetch_binance_perp(client),
        _fetch_bybit_linear(client),
        _fetch_hyperliquid(client),
        _fetch_okx_funding_all(client),
        _fetch_kraken_futures(client),
    )
    results = await asyncio.gather(*tasks, return_exceptions=True)

    (
        upbit_res,
        bithumb_res,
        coinone_res,
        fx_res,
        binance_spot_res,
        okx_spot_res,
        coinbase_spot_res,
        kraken_spot_res,
        binance_perp_res,
        bybit_res,
        hl_res,
        okx_perp_res,
        kraken_perp_res,
    ) = results

    venue_status: dict[str, str] = {}

    if isinstance(upbit_res, BaseException):
        upbit_markets: dict[str, dict[str, Any]] = {}
        upbit_tickers: dict[str, dict[str, Any]] = {}
        venue_status["upbit"] = _format_error(upbit_res)
    else:
        upbit_markets, upbit_tickers, upbit_status = upbit_res
        venue_status["upbit"] = upbit_status

    if isinstance(bithumb_res, BaseException):
        bithumb_map: dict[str, dict[str, float]] = {}
        venue_status["bithumb"] = _format_error(bithumb_res)
    else:
        bithumb_map = bithumb_res
        venue_status["bithumb"] = "ok"

    if isinstance(coinone_res, BaseException):
        coinone_map: dict[str, dict[str, float]] = {}
        venue_status["coinone"] = _format_error(coinone_res)
    else:
        coinone_map = coinone_res
        venue_status["coinone"] = "ok"

    if isinstance(fx_res, BaseException):
        usd_krw_rate: float | None = None
        fx_source = "unavailable"
        venue_status["fx_hana"] = _format_error(fx_res)
    else:
        usd_krw_rate, fx_source, fx_statuses = fx_res
        venue_status.update(fx_statuses)

    # Global spot venues (priority: binance_vision -> binance -> okx -> coinbase -> kraken)
    spot_by_venue: dict[str, dict[str, float]] = {}
    if isinstance(binance_spot_res, BaseException):
        venue_status["binance_spot"] = _format_error(binance_spot_res)
    else:
        bn_venue_name, bn_prices, bn_statuses = binance_spot_res
        venue_status.update(bn_statuses)
        if bn_venue_name and bn_prices:
            spot_by_venue[bn_venue_name] = bn_prices

    if isinstance(okx_spot_res, BaseException):
        venue_status["okx_spot"] = _format_error(okx_spot_res)
    else:
        spot_by_venue["okx"] = okx_spot_res
        venue_status["okx_spot"] = "ok"

    if isinstance(coinbase_spot_res, BaseException):
        venue_status["coinbase_spot"] = _format_error(coinbase_spot_res)
    else:
        spot_by_venue["coinbase"] = coinbase_spot_res
        venue_status["coinbase_spot"] = "ok"

    if isinstance(kraken_spot_res, BaseException):
        venue_status["kraken_spot"] = _format_error(kraken_spot_res)
    else:
        spot_by_venue["kraken"] = kraken_spot_res
        venue_status["kraken_spot"] = "ok"

    # Global perp funding venues
    if isinstance(binance_perp_res, BaseException):
        binance_perp: dict[str, float] = {}
        venue_status["binance_perp"] = _format_error(binance_perp_res)
    else:
        binance_perp = binance_perp_res
        venue_status["binance_perp"] = "ok"

    if isinstance(bybit_res, BaseException):
        bybit_perp: dict[str, float] = {}
        venue_status["bybit_perp"] = _format_error(bybit_res)
    else:
        bybit_perp = bybit_res
        venue_status["bybit_perp"] = "ok"

    if isinstance(hl_res, BaseException):
        hl_perp: dict[str, float] = {}
        venue_status["hyperliquid_perp"] = _format_error(hl_res)
    else:
        hl_perp = hl_res
        venue_status["hyperliquid_perp"] = "ok"

    okx_bulk_ok = False
    if isinstance(okx_perp_res, BaseException):
        okx_perp: dict[str, float] = {}
        venue_status["okx_perp"] = _format_error(okx_perp_res)
    else:
        okx_perp = okx_perp_res
        okx_bulk_ok = bool(okx_perp)
        venue_status["okx_perp"] = "ok" if okx_bulk_ok else "empty_response"

    if isinstance(kraken_perp_res, BaseException):
        kraken_perp: dict[str, float] = {}
        venue_status["kraken_perp"] = _format_error(kraken_perp_res)
    else:
        kraken_perp = kraken_perp_res
        venue_status["kraken_perp"] = "ok"

    def _resolve_global_spot(sym: str, implied_usd: float | None) -> tuple[float | None, str | None]:
        for venue_name in SPOT_VENUE_PRIORITY:
            cand = spot_by_venue.get(venue_name, {}).get(sym)
            if cand is None or cand <= 0.0:
                continue
            if implied_usd is not None and implied_usd > 0.0:
                ratio = implied_usd / cand
                if not (MIN_SPOT_RATIO <= ratio <= MAX_SPOT_RATIO):
                    continue
            return cand, venue_name
        return None, None

    # Build unified base records across all discovered KRW symbols
    all_krw_symbols = sorted(set(upbit_tickers) | set(bithumb_map) | set(coinone_map))
    scanned_krw_pairs = len(upbit_tickers) if upbit_tickers else len(all_krw_symbols)

    records_by_sym: dict[str, dict[str, Any]] = {}
    all_kimchi_values: list[float] = []

    for sym in all_krw_symbols:
        u_meta = upbit_markets.get(sym, {})
        u_tick = upbit_tickers.get(sym)
        b_tick = bithumb_map.get(sym)
        c_tick = coinone_map.get(sym)

        upbit_krw = u_tick["price_krw"] if u_tick else None
        bithumb_krw = b_tick["price_krw"] if b_tick else None
        coinone_krw = c_tick["price_krw"] if c_tick else None

        # Prefer Upbit KRW for Kimchi Premium; fall back to Bithumb/Coinone if Upbit is down
        krw_ref = (
            upbit_krw
            if upbit_krw is not None
            else (bithumb_krw if bithumb_krw is not None else coinone_krw)
        )
        implied_usd_only, _ = compute_kimchi_premium_pct(krw_ref, usd_krw_rate, None)
        global_usdt, global_spot_venue = _resolve_global_spot(sym, implied_usd_only)

        upbit_usd, kimchi_pct = compute_kimchi_premium_pct(krw_ref, usd_krw_rate, global_usdt)
        if upbit_krw is None:
            upbit_usd = None

        if kimchi_pct is not None and (upbit_krw is not None or not upbit_tickers):
            all_kimchi_values.append(kimchi_pct)

        upbit_bithumb_arb = compute_upbit_bithumb_arb_pct(upbit_krw, bithumb_krw)
        max_dom_arb, dom_buy, dom_sell = compute_max_domestic_arb(
            upbit_krw=upbit_krw,
            bithumb_krw=bithumb_krw,
            coinone_krw=coinone_krw,
        )

        # Upbit 24h volume in USD millions (plus fallback Bithumb volume for sorting when Upbit down)
        upbit_vol_usd_m: float | None = None
        if u_tick is not None and usd_krw_rate is not None and usd_krw_rate > 0.0:
            upbit_vol_usd_m = round((u_tick["acc_trade_price_24h"] / usd_krw_rate) / 1_000_000.0, 3)

        bithumb_vol_usd_m: float | None = None
        if b_tick is not None and usd_krw_rate is not None and usd_krw_rate > 0.0:
            bithumb_vol_usd_m = round((b_tick["vol_24h_krw"] / usd_krw_rate) / 1_000_000.0, 3)

        upbit_change_pct: float | None = None
        if u_tick is not None and u_tick["signed_change_rate"] is not None:
            upbit_change_pct = round(u_tick["signed_change_rate"] * 100.0, 2)

        bn_rate_8h = _lookup_binance_perp_rate(sym, binance_perp)
        bb_rate_8h = _lookup_bybit_perp_rate(sym, bybit_perp)
        okx_rate_8h = okx_perp.get(sym)
        hl_rate_1h = _lookup_hl_perp_rate(sym, hl_perp)
        krk_rate_1h = kraken_perp.get(sym)

        bn_bps = round(bn_rate_8h * 10_000.0, 4) if bn_rate_8h is not None else None
        bb_bps = round(bb_rate_8h * 10_000.0, 4) if bb_rate_8h is not None else None
        okx_bps = round(okx_rate_8h * 10_000.0, 4) if okx_rate_8h is not None else None
        hl_bps = round(hl_rate_1h * 10_000.0, 4) if hl_rate_1h is not None else None
        krk_bps = round(krk_rate_1h * 10_000.0, 4) if krk_rate_1h is not None else None

        ann_carry = compute_annualized_carry_pct(
            binance_rate_8h=bn_rate_8h,
            bybit_rate_8h=bb_rate_8h,
            okx_rate_8h=okx_rate_8h,
            hl_rate_1h=hl_rate_1h,
            kraken_rate_1h=krk_rate_1h,
        )

        records_by_sym[sym] = {
            "symbol": sym,
            "korean_name": u_meta.get("korean_name"),
            "upbit_krw": upbit_krw,
            "upbit_usd": upbit_usd,
            "bithumb_krw": bithumb_krw,
            "coinone_krw": coinone_krw,
            "binance_usdt": global_usdt,
            "global_spot_venue": global_spot_venue,
            "kimchi_premium_pct": kimchi_pct,
            "upbit_bithumb_arb_pct": upbit_bithumb_arb,
            "max_domestic_arb_pct": max_dom_arb,
            "domestic_buy_venue": dom_buy,
            "domestic_sell_venue": dom_sell,
            "upbit_24h_vol_usd_m": upbit_vol_usd_m,
            "upbit_24h_change_pct": upbit_change_pct,
            "upbit_warning_flag": bool(u_meta.get("warning", False)),
            "upbit_cautions": list(u_meta.get("cautions", ())),
            "binance_funding_8h_bps": bn_bps,
            "bybit_funding_8h_bps": bb_bps,
            "okx_funding_8h_bps": okx_bps,
            "hl_funding_1h_bps": hl_bps,
            "kraken_funding_1h_bps": krk_bps,
            "annualized_carry_pct": ann_carry,
            # Internal fields (stripped before returning to caller)
            "_has_upbit": u_tick is not None,
            "_fallback_vol_usd_m": bithumb_vol_usd_m,
            "_bn_rate_8h": bn_rate_8h,
            "_bb_rate_8h": bb_rate_8h,
            "_okx_rate_8h": okx_rate_8h,
            "_hl_rate_1h": hl_rate_1h,
            "_krk_rate_1h": krk_rate_1h,
        }

    btc_rec = records_by_sym.get("BTC")
    btc_kimchi_pct = btc_rec["kimchi_premium_pct"] if btc_rec else None
    median_kimchi_pct = (
        round(statistics.median(all_kimchi_values), 3) if all_kimchi_values else None
    )

    snapshot: dict[str, Any] = {
        "usd_krw_rate": round(usd_krw_rate, 4) if usd_krw_rate is not None else None,
        "fx_source": fx_source,
        "btc_kimchi_premium_pct": btc_kimchi_pct,
        "median_krw_kimchi_pct": median_kimchi_pct,
        "scanned_krw_pairs": scanned_krw_pairs,
        "venue_status": venue_status,
        "records_by_sym": records_by_sym,
        "upbit_symbols": frozenset(upbit_markets.keys()) | frozenset(upbit_tickers.keys()),
        "has_upbit": bool(upbit_tickers),
        "okx_bulk_ok": okx_bulk_ok,
    }

    # Cache only if at least one Korean exchange returned live data
    if use_cache and (upbit_tickers or bithumb_map or coinone_map):
        with _CACHE_LOCK:
            _SNAPSHOT_CACHE = (time.monotonic(), snapshot)

    return snapshot, False


# ---------------------------------------------------------------------------
# Ranking, funding spread, and formatting helpers
# ---------------------------------------------------------------------------


def _compute_max_funding_spread_8h_bps(rec: dict[str, Any]) -> float | None:
    rates_8h_bps: list[float] = []
    if rec.get("binance_funding_8h_bps") is not None:
        rates_8h_bps.append(float(rec["binance_funding_8h_bps"]))
    if rec.get("bybit_funding_8h_bps") is not None:
        rates_8h_bps.append(float(rec["bybit_funding_8h_bps"]))
    if rec.get("okx_funding_8h_bps") is not None:
        rates_8h_bps.append(float(rec["okx_funding_8h_bps"]))
    if rec.get("hl_funding_1h_bps") is not None:
        rates_8h_bps.append(float(rec["hl_funding_1h_bps"]) * 8.0)
    if rec.get("kraken_funding_1h_bps") is not None:
        rates_8h_bps.append(float(rec["kraken_funding_1h_bps"]) * 8.0)
    if len(rates_8h_bps) < 2:
        return None
    return round(max(rates_8h_bps) - min(rates_8h_bps), 4)


def _max_abs_funding_8h_bps(rec: dict[str, Any]) -> float | None:
    vals: list[float] = []
    for k in ("binance_funding_8h_bps", "bybit_funding_8h_bps", "okx_funding_8h_bps"):
        if rec.get(k) is not None:
            vals.append(abs(float(rec[k])))
    if rec.get("hl_funding_1h_bps") is not None:
        vals.append(abs(float(rec["hl_funding_1h_bps"]) * 8.0))
    if rec.get("kraken_funding_1h_bps") is not None:
        vals.append(abs(float(rec["kraken_funding_1h_bps"]) * 8.0))
    return max(vals) if vals else None


def _sort_records(records: list[dict[str, Any]], sort_by: str) -> list[dict[str, Any]]:
    def _vol_key(r: dict[str, Any]) -> float:
        v = r.get("upbit_24h_vol_usd_m")
        if v is None:
            v = r.get("_fallback_vol_usd_m")
        return float(v) if v is not None else -1.0

    if sort_by == "volume_usd":
        return sorted(records, key=lambda r: (_vol_key(r), r["symbol"]), reverse=True)
    if sort_by == "kimchi_premium_desc":
        return sorted(
            records,
            key=lambda r: (
                r["kimchi_premium_pct"] is not None,
                r["kimchi_premium_pct"] if r["kimchi_premium_pct"] is not None else -1e9,
                _vol_key(r),
            ),
            reverse=True,
        )
    if sort_by == "kimchi_premium_asc":
        return sorted(
            records,
            key=lambda r: (
                r["kimchi_premium_pct"] is None,
                r["kimchi_premium_pct"] if r["kimchi_premium_pct"] is not None else 1e9,
                -_vol_key(r),
            ),
        )
    if sort_by == "domestic_spread_desc":
        return sorted(
            records,
            key=lambda r: (
                r["max_domestic_arb_pct"] is not None,
                r["max_domestic_arb_pct"] if r["max_domestic_arb_pct"] is not None else -1e9,
                _vol_key(r),
            ),
            reverse=True,
        )
    if sort_by == "funding_abs_desc":
        return sorted(
            records,
            key=lambda r: (
                _max_abs_funding_8h_bps(r) is not None,
                _max_abs_funding_8h_bps(r) if _max_abs_funding_8h_bps(r) is not None else -1e9,
                _vol_key(r),
            ),
            reverse=True,
        )
    return records


def _strip_internal_fields(rec: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in rec.items() if not k.startswith("_")}


# ---------------------------------------------------------------------------
# Primary public async entrypoint
# ---------------------------------------------------------------------------


async def fetch_korea_crypto_kimchi_intel(
    *,
    mode: str = "kimchi_premium",
    symbols: list[str] | None = None,
    sort_by: str = "volume_usd",
    min_volume_usd_m: float = 1.0,
    max_items: int = 10,
    timeout_s: float = 10.0,
    client: httpx.AsyncClient | None = None,
    use_cache: bool = True,
) -> dict[str, Any]:
    """Fetch real-time Korea Crypto Kimchi Premium, domestic KRW arb, L2 orderbook, or perp funding matrix.

    Args:
        mode: One of 'kimchi_premium', 'domestic_arb', 'orderbook', 'funding_matrix'.
        symbols: Optional list of up to 15 base asset tickers (e.g. ['BTC', 'ETH', 'XRP']).
            When omitted, scans all liquid KRW pairs meeting `min_volume_usd_m`.
        sort_by: Ranking order: 'volume_usd', 'kimchi_premium_desc',
            'kimchi_premium_asc', 'domestic_spread_desc', or 'funding_abs_desc'.
        min_volume_usd_m: Minimum 24h trading volume in USD millions (applied when
            `symbols` is omitted).
        max_items: Maximum records to return (1..50).
        timeout_s: HTTP client timeout in seconds (0 < timeout_s <= 60).
        client: Optional externally managed `httpx.AsyncClient` (for reuse or testing).
        use_cache: Enable 10s snapshot, 60s FX, and 10m Upbit market list caches.
    """
    t0 = time.perf_counter()
    clean_mode, clean_symbols, clean_sort, clean_min_vol, clean_max, clean_timeout = _validate_inputs(
        mode=mode,
        symbols=symbols,
        sort_by=sort_by,
        min_volume_usd_m=min_volume_usd_m,
        max_items=max_items,
        timeout_s=timeout_s,
    )

    lazy_client = _LazyAsyncClient(clean_timeout, existing=client)

    try:
        snapshot, from_cache = await _fetch_multi_venue_snapshot(
            lazy_client,
            use_cache=use_cache,
        )
        venue_status = dict(snapshot["venue_status"])
        records_by_sym: dict[str, dict[str, Any]] = snapshot["records_by_sym"]
        has_upbit: bool = snapshot["has_upbit"]
        upbit_symbols: frozenset[str] = snapshot["upbit_symbols"]
        usd_krw_rate: float | None = snapshot["usd_krw_rate"]
        okx_bulk_ok: bool = bool(snapshot.get("okx_bulk_ok"))

        # Select candidate records
        if clean_symbols is not None:
            candidates = [
                dict(records_by_sym[sym])
                for sym in clean_symbols
                if sym in records_by_sym
            ]
        else:
            candidates = []
            for rec in records_by_sym.values():
                if has_upbit and not rec["_has_upbit"]:
                    continue
                vol_m = rec["upbit_24h_vol_usd_m"]
                if vol_m is None and not has_upbit:
                    vol_m = rec["_fallback_vol_usd_m"]
                if clean_min_vol > 0.0:
                    if vol_m is None or vol_m < clean_min_vol:
                        continue
                candidates.append(dict(rec))

            # Mode-specific relevance filtering when scanning market-wide (with graceful fallback)
            if clean_mode == "kimchi_premium":
                with_kimchi = [r for r in candidates if r["kimchi_premium_pct"] is not None]
                if with_kimchi:
                    candidates = with_kimchi
            elif clean_mode == "domestic_arb":
                with_arb = [r for r in candidates if r["max_domestic_arb_pct"] is not None]
                if with_arb:
                    candidates = with_arb
            elif clean_mode == "funding_matrix":
                with_funding = [r for r in candidates if r["annualized_carry_pct"] is not None]
                if with_funding:
                    candidates = with_funding

        ranked = _sort_records(candidates, clean_sort)[:clean_max]

        # Mode-specific enrichments
        if clean_mode == "orderbook":
            ob_targets = [r["symbol"] for r in ranked if r["symbol"] in upbit_symbols]
            if ob_targets:
                try:
                    ob_map = await _fetch_upbit_orderbooks(lazy_client.get(), ob_targets)
                    venue_status["upbit_orderbook"] = "ok"
                except Exception as exc:
                    ob_map = {}
                    venue_status["upbit_orderbook"] = _format_error(exc)
            else:
                ob_map = {}
                venue_status["upbit_orderbook"] = "skipped" if has_upbit else venue_status.get("upbit", "skipped")

            for rec in ranked:
                units = ob_map.get(rec["symbol"])
                if units is not None:
                    rec.update(compute_orderbook_metrics(units, usd_krw_rate=usd_krw_rate))
                else:
                    rec.update(
                        {
                            "orderbook_mid_krw": None,
                            "orderbook_spread_bps": None,
                            "buy_slippage_10k_usd_bps": None,
                            "sell_slippage_10k_usd_bps": None,
                            "slippage_10k_usd_bps": None,
                            "orderbook_top15_bid_depth_usd": None,
                            "orderbook_top15_ask_depth_usd": None,
                            "orderbook_bids": [],
                            "orderbook_asks": [],
                        }
                    )
        elif clean_mode == "funding_matrix":
            venue_status["upbit_orderbook"] = "skipped"
            if not okx_bulk_ok:
                okx_targets = [r["symbol"] for r in ranked[:MAX_OKX_REQUESTS]]
                okx_rates, okx_status = await _fetch_okx_funding_batch(
                    lazy_client,
                    okx_targets,
                    use_cache=use_cache,
                )
                venue_status["okx_perp"] = okx_status

                for rec in ranked:
                    okx_rate = okx_rates.get(rec["symbol"])
                    if okx_rate is not None:
                        rec["okx_funding_8h_bps"] = round(okx_rate * 10_000.0, 4)
                        if rec["annualized_carry_pct"] is None:
                            rec["annualized_carry_pct"] = compute_annualized_carry_pct(
                                binance_rate_8h=rec["_bn_rate_8h"],
                                bybit_rate_8h=rec["_bb_rate_8h"],
                                okx_rate_8h=okx_rate,
                                hl_rate_1h=rec["_hl_rate_1h"],
                                kraken_rate_1h=rec["_krk_rate_1h"],
                            )
                if clean_sort == "funding_abs_desc":
                    ranked = _sort_records(ranked, clean_sort)
        else:
            venue_status["upbit_orderbook"] = "skipped"

        # Add cross-venue funding spread and strip private helper keys
        final_records: list[dict[str, Any]] = []
        for rec in ranked:
            rec["max_funding_spread_8h_bps"] = _compute_max_funding_spread_8h_bps(rec)
            final_records.append(_strip_internal_fields(rec))

        latency_ms = round((time.perf_counter() - t0) * 1000.0, 1)

        return {
            "mode": clean_mode,
            "usd_krw_rate": usd_krw_rate,
            "fx_source": snapshot["fx_source"],
            "btc_kimchi_premium_pct": snapshot["btc_kimchi_premium_pct"],
            "median_krw_kimchi_pct": snapshot["median_krw_kimchi_pct"],
            "scanned_krw_pairs": snapshot["scanned_krw_pairs"],
            "venue_status": venue_status,
            "cached": from_cache,
            "latency_ms": latency_ms,
            "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "records": final_records,
        }
    finally:
        await lazy_client.aclose()
