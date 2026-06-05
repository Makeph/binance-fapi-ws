"""A robust async reader for the Binance USDⓈ-M Futures combined stream.

Design goals, learned the hard way running this 24/7:

1. **Never trust a quiet socket.** A TCP connection can stay "open" long after
   the server stopped sending. We rely on the WebSocket ping/pong protocol
   (``ping_interval``/``ping_timeout``) to detect that, and use a ``recv``
   timeout that is *longer* than the ping interval so a slow-but-alive stream
   doesn't trigger a false reconnect.

2. **Reconnect forever, with backoff.** Any error reconnects with exponential
   backoff (capped), and the backoff resets once a connection delivers data.

3. **Pick streams that actually deliver.** On ``fstream.binance.com`` the
   aggregated streams (``aggTrade``, ``markPrice@1s``) can deliver **zero**
   messages depending on region. Raw ``@trade`` and ``@bookTicker`` are the
   reliable equivalents. This client defaults to those. See README → GOTCHAS.

Only dependency: ``websockets``.
"""
from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from typing import AsyncIterator, Iterable, Optional, Union

import websockets

log = logging.getLogger("binance_fapi_ws")

FSTREAM = "wss://fstream.binance.com/stream"


@dataclass(frozen=True)
class Trade:
    """A single executed trade (``@trade`` stream)."""
    symbol: str
    price: float
    qty: float
    buyer_is_maker: bool   # True => the aggressor was a seller (sell-side print)
    ts_ms: int

    @property
    def signed_qty(self) -> float:
        """Qty signed by aggressor side: + for buys, - for sells (for CVD)."""
        return -self.qty if self.buyer_is_maker else self.qty


@dataclass(frozen=True)
class BookTicker:
    """Top-of-book best bid/ask (``@bookTicker`` stream)."""
    symbol: str
    bid: float
    ask: float
    bid_qty: float
    ask_qty: float

    @property
    def mid(self) -> float:
        return (self.bid + self.ask) / 2.0

    @property
    def spread_bps(self) -> float:
        m = self.mid
        return (self.ask - self.bid) / m * 1e4 if m > 0 else 0.0


def parse_message(raw: Union[str, bytes]) -> Optional[Union[Trade, BookTicker]]:
    """Parse one combined-stream frame into a Trade/BookTicker, or None.

    Pure and network-free, so it is unit-testable without a socket.
    """
    msg = json.loads(raw)
    stream = msg.get("stream", "")
    d = msg.get("data", {})
    if stream.endswith("@trade"):
        return Trade(
            symbol=d.get("s", "").upper(),
            price=float(d["p"]), qty=float(d["q"]),
            buyer_is_maker=bool(d["m"]), ts_ms=int(d.get("T", 0)),
        )
    if stream.endswith("@bookTicker"):
        bid = float(d.get("b", 0) or 0)
        ask = float(d.get("a", 0) or 0)
        if bid <= 0 or ask <= 0:
            return None
        return BookTicker(
            symbol=d.get("s", "").upper(), bid=bid, ask=ask,
            bid_qty=float(d.get("B", 0) or 0), ask_qty=float(d.get("A", 0) or 0),
        )
    return None


class FapiStream:
    """Async iterator over a Binance Futures combined market-data stream.

    Example
    -------
    >>> async for ev in FapiStream("BTCUSDT"):
    ...     if isinstance(ev, BookTicker):
    ...         print(ev.mid)

    By default it subscribes to ``<symbol>@trade`` and ``<symbol>@bookTicker``
    for every symbol — the streams that reliably deliver on fstream. Override
    ``streams=`` to subscribe to anything else.
    """

    def __init__(
        self,
        symbols: Union[str, Iterable[str]],
        streams: Optional[Iterable[str]] = None,
        base_url: str = FSTREAM,
        ping_interval: float = 20.0,
        ping_timeout: float = 20.0,
        recv_timeout: float = 90.0,
        max_backoff: float = 30.0,
    ) -> None:
        if isinstance(symbols, str):
            symbols = [symbols]
        self.symbols = [s.lower() for s in symbols]
        if streams is None:
            streams = [f"{s}@trade" for s in self.symbols] + \
                      [f"{s}@bookTicker" for s in self.symbols]
        self.streams = list(streams)
        self.base_url = base_url
        self.ping_interval = ping_interval
        self.ping_timeout = ping_timeout
        # recv_timeout MUST exceed ping_interval, else a healthy-but-slow stream
        # trips a false reconnect before the ping protocol can prove liveness.
        self.recv_timeout = max(recv_timeout, ping_interval * 1.5)
        self.max_backoff = max_backoff
        self._stop = asyncio.Event()

    @property
    def url(self) -> str:
        return f"{self.base_url}?streams={'/'.join(self.streams)}"

    def stop(self) -> None:
        self._stop.set()

    async def __aiter__(self) -> AsyncIterator[Union[Trade, BookTicker]]:
        backoff = 1.0
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                    self.url, ping_interval=self.ping_interval,
                    ping_timeout=self.ping_timeout, max_size=None,
                ) as ws:
                    log.info("connected | %s", ", ".join(self.streams))
                    backoff = 1.0  # healthy connection — reset backoff
                    while not self._stop.is_set():
                        try:
                            raw = await asyncio.wait_for(
                                ws.recv(), timeout=self.recv_timeout)
                        except asyncio.TimeoutError:
                            log.warning("recv timeout (%.0fs) — reconnecting",
                                        self.recv_timeout)
                            break
                        ev = parse_message(raw)
                        if ev is not None:
                            yield ev
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — reconnect on anything
                log.error("stream error: %s — backoff %.1fs", exc, backoff)
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, self.max_backoff)
