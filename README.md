# Kimchi-Radar

[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Live Seoul Terminal](https://img.shields.io/badge/live-r7ai.xyz%2Fkimchi-10b981)](https://r7ai.xyz/kimchi)
[![MCP 2025-03-26](https://img.shields.io/badge/MCP-2025--03--26-0ea5e9)](https://r7ai.xyz/kimchi/api/mcp)
[![GHCR Multi-Arch](https://img.shields.io/badge/GHCR-amd64%20%7C%20arm64-334155)](https://github.com/R7lab/kimchi-radar/pkgs/container/kimchi-radar)
[![Glama MCP Server](https://glama.ai/mcp/servers/R7lab/kimchi-radar/badges/score.svg)](https://glama.ai/mcp/servers/R7lab/kimchi-radar)
[![Indexed on TensorBlock MCP Index](https://mcp-index.tensorblock.co/v1/servers/github-r7lab-kimchi-radar-8867a33d/badge.svg)](https://www.tensorblock.co/mcp/servers/github-r7lab-kimchi-radar-8867a33d)


**Real-Time Korean Crypto Kimchi Premium (김치프리미엄 / 김프), Upbit/Bithumb/Coinone KRW Arbitrage Spreads, Live Upbit L2 Orderbook Slippage & Global Perpetual Funding Matrix — pure Python (`httpx`), zero API keys, CLI & MCP 2025-03-26 Server.**

- **Live Seoul Quant Terminal**: [https://r7ai.xyz/kimchi](https://r7ai.xyz/kimchi) *(refreshes every 30s across 300+ KRW pairs from Seoul)*
- **Remote Streamable-HTTP MCP**: `https://r7ai.xyz/kimchi/api/mcp` *(Official MCP Registry: `io.github.R7lab/kimchi-radar`)*
- **Docker Stdio MCP**: `docker run -i --rm ghcr.io/r7lab/kimchi-radar:latest`
- **Pay-Per-Call x402 v2 REST (`$0.01` Base/Polygon USDC)**: `POST https://r7ai.xyz/mcp/v1/korea-kimchi` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **LIVE Apify Store Actor (PPE, `$0.75/1K` items)**: [apify.com/r7lab/korea-kimchi-perp-api](https://apify.com/r7lab/korea-kimchi-perp-api) · 1-Click Tasks: [`upbit-bithumb-kimchi-premium`](https://apify.com/r7lab/korea-kimchi-perp-api/upbit-bithumb-kimchi-premium) · [`hyperliquid-okx-perp-funding-rates`](https://apify.com/r7lab/korea-kimchi-perp-api/hyperliquid-okx-perp-funding-rates) · [`korean-won-crypto-arbitrage-scanner`](https://apify.com/r7lab/korea-kimchi-perp-api/korean-won-crypto-arbitrage-scanner)

---

## Multi-Venue Coverage & US/EU Cloud Resilience

Kimchi-Radar runs out of the box both in **Seoul** and on **US/EU cloud containers** (AWS `us-east-1`, GitHub Actions, Fly.io, Docker Desktop) with zero API keys and automatic per-venue fallback:

| Data Layer | Primary Venues | Automatic US/EU Geo-Block Fallbacks |
|---|---|---|
| **Korean KRW Spot & L2** | Upbit (`KRW-*` + top-15 L2 orderbook), Bithumb (`ALL_KRW`), Coinone (`v2/ticker_new/KRW`) | Globally reachable from Seoul, US, and EU |
| **Live USD/KRW FX** | Hana Bank real-time rate via Naver Finance | `open.er-api.com` → Frankfurter ECB → Coinbase FX |
| **Global USD/USDT Spot** | Binance Vision (`data-api.binance.vision`) → Binance (`api.binance.com`) | OKX Spot, Coinbase Spot, Kraken Spot *(with 5× ticker-collision guard)* |
| **Global Perp Funding** | Hyperliquid (1h), OKX Swap (bulk 8h), Kraken Futures (1h), Binance USD-M (8h), Bybit Linear (8h) | Gracefully marks geo-blocked `451`/`403` venues in `venue_status` while surviving venues return full funding & carry APR |

---

## Connect via MCP (Claude Code / Claude Desktop / Cursor)

Kimchi-Radar implements **MCP `2025-03-26`** with full `annotations`, `inputSchema`, `outputSchema`, and `structuredContent` across both **Remote Streamable-HTTP** (Seoul co-located) and **Local Multi-Arch Docker / Python Stdio** transports.

### Option A — Remote Zero-Key Seoul MCP (`https://r7ai.xyz/kimchi/api/mcp`)

```json
{
  "mcpServers": {
    "kimchi-radar": {
      "url": "https://r7ai.xyz/kimchi/api/mcp",
      "transport": "streamable-http"
    }
  }
}
```

### Option B — Local Multi-Arch Docker Stdio (`ghcr.io/r7lab/kimchi-radar:latest`)

Runs as non-root (`10001:10001`) on `linux/amd64` and `linux/arm64` with zero API keys:

```bash
docker run -i --rm ghcr.io/r7lab/kimchi-radar:latest
```

Claude Desktop / Cursor MCP config:

```json
{
  "mcpServers": {
    "kimchi-radar-local": {
      "command": "docker",
      "args": ["run", "-i", "--rm", "ghcr.io/r7lab/kimchi-radar:latest"]
    }
  }
}
```

### Try Online on Glama

View the KIMCHI-Radar MCP server listing on [Glama (`R7lab/kimchi-radar`)](https://glama.ai/mcp/servers/R7lab/kimchi-radar) to:
- Browse all 3 MCP tools, schemas, and the live quality score badge.
- Test the server online before installing using [Glama MCP Inspector](https://glama.ai/mcp/inspector).

### MCP Tools

1. **`get_kimchi_premium_snapshot`** — Live Kimchi Premium % across Upbit/Bithumb/Coinone KRW spot vs global USD spot converted at live Hana Bank FX, with 24h Upbit USD volume, `btc_kimchi_premium_pct`, `median_krw_kimchi_pct`, and Upbit market warning/caution flags. Supports optional `symbols` (up to 15), `sort_by` (`volume_usd`, `kimchi_premium_desc`, `kimchi_premium_asc`), `min_volume_usd_m`, and `max_items` (`1..30`).
2. **`get_krw_domestic_arb_and_orderbook`** — Two modes:
   - `mode="domestic_arb"`: Ranks intra-Korea Upbit vs Bithumb vs Coinone KRW spreads (`max_domestic_arb_pct`, `domestic_buy_venue`, `domestic_sell_venue`, `upbit_bithumb_arb_pct`).
   - `mode="orderbook"`: Fetches live Upbit top-15 L2 bids/asks, `orderbook_mid_krw`, `orderbook_spread_bps`, top-15 bid/ask depth in USD, and simulated `$10,000` USD market buy/sell slippage in bps.
3. **`get_perp_funding_basis_matrix`** — Joins live Korea Kimchi Premium with global perpetual futures funding rates across Binance (`8h bps`), Bybit (`8h bps`), OKX (`8h bps`), Hyperliquid (`1h bps`), and Kraken Futures (`1h bps`), computing cross-venue `max_funding_spread_8h_bps` and headline `annualized_carry_pct` APR.

---

## CLI Usage

```bash
pip install -r requirements.txt
# Or install console entrypoints (`kimchi-radar` and `kimchi-radar-mcp`):
pip install .

# 1. Live Kimchi Premium snapshot (Markdown table or JSON)
python3 kimchi_radar.py --mode kimchi_premium --symbols BTC,ETH,XRP,SOL --max-items 10 --json
python3 kimchi_radar.py --mode kimchi_premium --sort-by kimchi_premium_desc --max-items 10

# 2. Intra-Korea Upbit / Bithumb / Coinone KRW arbitrage spreads
python3 kimchi_radar.py --mode domestic_arb --max-items 10

# 3. Live Upbit L2 orderbook depth & simulated $10k USD slippage
python3 kimchi_radar.py --mode orderbook --symbols BTC,ETH --json

# 4. Global perpetual futures funding & Kimchi carry matrix
python3 kimchi_radar.py --mode funding_matrix --symbols BTC,ETH,SOL,XRP --max-items 10 --json

# 5. Run local MCP 2025-03-26 NDJSON stdio server
python3 kimchi_radar.py --stdio
```

---

## Bulk & Pay-Per-Call APIs

- **LIVE Apify Store Actor (256MB Pay-Per-Event, `$0.75/1K` items)**: [https://apify.com/r7lab/korea-kimchi-perp-api](https://apify.com/r7lab/korea-kimchi-perp-api)
  - **1-Click Public Apify Tasks**: [`upbit-bithumb-kimchi-premium`](https://apify.com/r7lab/korea-kimchi-perp-api/upbit-bithumb-kimchi-premium) · [`hyperliquid-okx-perp-funding-rates`](https://apify.com/r7lab/korea-kimchi-perp-api/hyperliquid-okx-perp-funding-rates) · [`korean-won-crypto-arbitrage-scanner`](https://apify.com/r7lab/korea-kimchi-perp-api/korean-won-crypto-arbitrage-scanner)
- **x402 v2 Micropayment REST (`$0.01` Base/Polygon USDC, zero signup)**: `POST https://r7ai.xyz/mcp/v1/korea-kimchi` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **Live Web Terminal & Bilingual Coin Pages**: [https://r7ai.xyz/kimchi](https://r7ai.xyz/kimchi)

---

## Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT — © 2026 R7Lab

## Standalone Market Intel Pro Suite ($9 · Zero API Keys)

Need offline-ready Python 3 scripts bundling **Korea Kimchi Premium + Perp Basis + Prediction Market Arb + B2B Startup Lead Export** with zero API keys?

- **[B2B Lead Export, Outreach and Market Intel Pro ($9 one-time)](https://agensi.io/skills/b2b-lead-export-outreach-and-market-intel-pro)** — standalone pure Python 3 CLI bundle on Agensi
- [Browse all 8 R7Lab Agent Skills (6 free + 2 Pro)](https://agensi.io/creators/r7lab)
