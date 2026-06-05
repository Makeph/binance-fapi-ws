"""Network-free tests for message parsing and the stream-URL builder.

    python -m pytest -q
"""
import json

from binance_fapi_ws import FapiStream, Trade, BookTicker
from binance_fapi_ws.client import parse_message


def test_parse_trade():
    raw = json.dumps({"stream": "btcusdt@trade", "data": {
        "s": "BTCUSDT", "p": "65000.5", "q": "0.25", "m": False, "T": 1717600000000}})
    ev = parse_message(raw)
    assert isinstance(ev, Trade)
    assert ev.price == 65000.5 and ev.qty == 0.25
    assert ev.buyer_is_maker is False
    assert ev.signed_qty == 0.25            # aggressive buy => positive


def test_trade_signed_qty_for_sell():
    raw = json.dumps({"stream": "btcusdt@trade", "data": {
        "s": "BTCUSDT", "p": "1", "q": "2", "m": True, "T": 0}})
    assert parse_message(raw).signed_qty == -2.0   # maker-buy => sell aggressor


def test_parse_bookticker_mid_and_spread():
    raw = json.dumps({"stream": "btcusdt@bookTicker", "data": {
        "s": "BTCUSDT", "b": "100", "a": "102", "B": "5", "A": "7"}})
    ev = parse_message(raw)
    assert isinstance(ev, BookTicker)
    assert ev.mid == 101.0
    assert round(ev.spread_bps, 2) == round(2 / 101 * 1e4, 2)


def test_bookticker_with_zero_side_is_dropped():
    raw = json.dumps({"stream": "btcusdt@bookTicker", "data": {
        "s": "BTCUSDT", "b": "0", "a": "102"}})
    assert parse_message(raw) is None


def test_unknown_stream_is_none():
    assert parse_message(json.dumps({"stream": "btcusdt@depth", "data": {}})) is None


def test_default_streams_are_the_reliable_ones():
    s = FapiStream("BTCUSDT")
    assert s.streams == ["btcusdt@trade", "btcusdt@bookTicker"]
    assert "streams=btcusdt@trade/btcusdt@bookTicker" in s.url


def test_multi_symbol_streams():
    s = FapiStream(["BTCUSDT", "ETHUSDT"])
    assert s.streams == ["btcusdt@trade", "ethusdt@trade",
                         "btcusdt@bookTicker", "ethusdt@bookTicker"]


def test_recv_timeout_cannot_undercut_ping_interval():
    # A recv timeout shorter than the ping interval would cause false reconnects;
    # the client must clamp it up.
    s = FapiStream("BTCUSDT", ping_interval=20, recv_timeout=5)
    assert s.recv_timeout >= 20
