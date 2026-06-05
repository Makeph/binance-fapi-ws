"""binance-fapi-ws — a small, robust async client for the Binance USDⓈ-M
Futures market-data WebSocket.

Battle-tested on a 24/7 trading bot. Handles the things a naive
``websockets.connect`` loop gets wrong: silent dead connections, false-positive
reconnects, exponential backoff, and the streams that *look* right but quietly
deliver zero messages (see ``GOTCHAS`` in the README).
"""
from .client import FapiStream, Trade, BookTicker

__all__ = ["FapiStream", "Trade", "BookTicker"]
__version__ = "0.1.0"
