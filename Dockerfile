FROM python:3.12-slim

LABEL io.modelcontextprotocol.server.name="io.github.R7lab/kimchi-radar" \
      org.opencontainers.image.title="Kimchi-Radar MCP Server" \
      org.opencontainers.image.description="Real-time Korean Crypto Kimchi Premium, Upbit/Bithumb/Coinone KRW spreads, L2 orderbook slippage & global perp funding MCP server" \
      org.opencontainers.image.url="https://r7ai.xyz/kimchi" \
      org.opencontainers.image.source="https://github.com/R7lab/kimchi-radar" \
      org.opencontainers.image.licenses="MIT"

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY LICENSE korea_kimchi_intel.py kimchi_radar.py /app/

RUN useradd --system --no-create-home --uid 10001 appuser && \
    chown -R 10001:10001 /app

USER 10001:10001

ENTRYPOINT ["python3", "kimchi_radar.py", "--stdio"]
CMD []
