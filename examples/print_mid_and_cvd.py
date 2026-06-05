"""Live demo: print the mid price and a running CVD (cumulative volume delta).

    python examples/print_mid_and_cvd.py BTCUSDT

Ctrl-C to stop. Requires network + `pip install websockets`.
"""
import asyncio
import logging
import sys

from binance_fapi_ws import FapiStream, Trade, BookTicker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


async def main(symbol: str) -> None:
    cvd = 0.0
    mid = 0.0
    stream = FapiStream(symbol)
    async for ev in stream.__aiter__():
        if isinstance(ev, Trade):
            cvd += ev.signed_qty
        elif isinstance(ev, BookTicker):
            mid = ev.mid
            print(f"{symbol}  mid={mid:,.2f}  spread={ev.spread_bps:5.2f}bps  "
                  f"CVD={cvd:+.3f}", end="\r", flush=True)


if __name__ == "__main__":
    sym = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
    try:
        asyncio.run(main(sym))
    except KeyboardInterrupt:
        print("\nbye")
