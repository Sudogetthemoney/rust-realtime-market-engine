#!/usr/bin/env python3
"""Deterministic unit tests for B2 event-driven feed contract + safety."""
from __future__ import annotations

import ast
import json
import queue
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
sys.path.insert(0, str(SRC))

from b2_feed_contract import (  # noqa: E402
    SymbolObState,
    exclusion_interval,
    parse_orderbook1_message,
    parse_public_trade_message,
    should_keep_trade,
)


def ob_msg(symbol="ETHUSDT", u=10, bid="100", ask="101", bq="1", aq="2", typ="snapshot"):
    return {
        "topic": f"orderbook.1.{symbol}",
        "type": typ,
        "ts": 1000,
        "cts": 900,
        "data": {
            "s": symbol,
            "b": [[bid, bq]],
            "a": [[ask, aq]],
            "u": u,
            "seq": 50,
        },
    }


class TestOrderbook1(unittest.TestCase):
    def test_snapshot_only_parsing(self):
        st = SymbolObState()
        rec, err = parse_orderbook1_message(ob_msg(), st, connection_id="c1", local_rx_monotonic_ns=1, local_rx_utc_ns=2)
        self.assertIsNone(err)
        assert rec is not None
        self.assertEqual(rec["bid_px"], 100.0)
        self.assertEqual(rec["ask_px"], 101.0)
        self.assertEqual(rec["u"], 10)
        self.assertFalse(rec["SAME_U_REFRESH"])
        self.assertEqual(rec["connection_id"], "c1")

    def test_delta_rejected_not_applied(self):
        st = SymbolObState()
        rec, err = parse_orderbook1_message(ob_msg(typ="delta"), st, connection_id="c", local_rx_monotonic_ns=1, local_rx_utc_ns=2)
        self.assertIsNone(rec)
        self.assertEqual(err, "DELTA_UNEXPECTED_FOR_DEPTH1")

    def test_same_u_refresh_not_gap(self):
        st = SymbolObState()
        parse_orderbook1_message(ob_msg(u=7), st, connection_id="c", local_rx_monotonic_ns=1, local_rx_utc_ns=2)
        rec, err = parse_orderbook1_message(ob_msg(u=7), st, connection_id="c", local_rx_monotonic_ns=3, local_rx_utc_ns=4)
        self.assertIsNone(err)
        assert rec is not None
        self.assertTrue(rec["SAME_U_REFRESH"])
        self.assertEqual(st.generation, 0)

    def test_u1_resets_generation(self):
        st = SymbolObState()
        parse_orderbook1_message(ob_msg(u=5), st, connection_id="c", local_rx_monotonic_ns=1, local_rx_utc_ns=2)
        rec, err = parse_orderbook1_message(ob_msg(u=1), st, connection_id="c", local_rx_monotonic_ns=3, local_rx_utc_ns=4)
        self.assertIsNone(err)
        assert rec is not None
        self.assertEqual(st.generation, 1)
        self.assertEqual(rec["generation"], 1)
        self.assertFalse(rec["SAME_U_REFRESH"])

    def test_crossed_invalid_rejected(self):
        st = SymbolObState()
        rec, err = parse_orderbook1_message(ob_msg(bid="102", ask="101"), st, connection_id="c", local_rx_monotonic_ns=1, local_rx_utc_ns=2)
        self.assertIsNone(rec)
        self.assertEqual(err, "CROSSED_BOOK")

    def test_na_not_converted_to_zero(self):
        st = SymbolObState()
        msg = ob_msg()
        msg["data"]["b"] = [[None, "1"]]
        rec, err = parse_orderbook1_message(msg, st, connection_id="c", local_rx_monotonic_ns=1, local_rx_utc_ns=2)
        self.assertIsNone(rec)
        self.assertEqual(err, "NA_PRICE_OR_QTY")


class TestPublicTrade(unittest.TestCase):
    def test_multi_trade_message(self):
        msg = {
            "topic": "publicTrade.ETHUSDT",
            "ts": 1,
            "seq": 9,
            "data": [
                {"T": 11, "s": "ETHUSDT", "S": "Buy", "v": "0.1", "p": "100", "i": "a"},
                {"T": 12, "s": "ETHUSDT", "S": "Sell", "v": "0.2", "p": "101", "i": "b"},
            ],
        }
        rows = parse_public_trade_message(msg, connection_id="c", generation=0, local_rx_monotonic_ns=1, local_rx_utc_ns=2)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["trade_id"], "a")
        self.assertEqual(rows[1]["S"], "Sell")

    def test_same_seq_multi_message_preserved(self):
        seen: set[str] = set()
        keep_all = []
        for tid in ("x1", "x2"):
            msg = {
                "topic": "publicTrade.ETHUSDT",
                "ts": 1,
                "seq": 42,  # same seq across messages
                "data": [{"T": 1, "s": "ETHUSDT", "S": "Buy", "v": "1", "p": "1", "i": tid}],
            }
            rows = parse_public_trade_message(msg, connection_id="c", generation=0, local_rx_monotonic_ns=1, local_rx_utc_ns=2, message_seq=42)
            for r in rows:
                keep, dup = should_keep_trade(r["trade_id"], seen)
                if keep and not dup:
                    keep_all.append(r)
        self.assertEqual(len(keep_all), 2)
        self.assertEqual(keep_all[0]["message_seq"], 42)
        self.assertEqual(keep_all[1]["message_seq"], 42)

    def test_dedupe_id_unavailable_preserved(self):
        msg = {
            "topic": "publicTrade.ETHUSDT",
            "data": [{"T": 1, "s": "ETHUSDT", "S": "Buy", "v": "1", "p": "1"}],
        }
        rows = parse_public_trade_message(msg, connection_id="c", generation=0, local_rx_monotonic_ns=1, local_rx_utc_ns=2)
        self.assertTrue(rows[0]["DEDUPE_ID_UNAVAILABLE"])
        keep, dup = should_keep_trade(rows[0]["trade_id"], set())
        self.assertTrue(keep)
        self.assertFalse(dup)


class TestReconnectExclusion(unittest.TestCase):
    def test_exclusion_interval_buffers(self):
        iv = exclusion_interval(1_000_000_000, 2_000_000_000, 5_000_000_000)
        self.assertEqual(iv["exclude_start_local_ns"], 1_000_000_000 - 5_000_000_000)
        self.assertEqual(iv["exclude_end_local_ns"], 2_000_000_000 + 5_000_000_000)


class TestQueueBackpressure(unittest.TestCase):
    def test_drop_counter_on_full(self):
        q: queue.Queue = queue.Queue(maxsize=1)
        q.put_nowait({"a": 1})
        dropped = 0
        try:
            q.put_nowait({"a": 2})
        except queue.Full:
            dropped += 1
        self.assertEqual(dropped, 1)
        self.assertEqual(q.qsize(), 1)


class TestShutdownDrain(unittest.TestCase):
    def test_drain_to_zero(self):
        q: queue.Queue = queue.Queue()
        for i in range(100):
            q.put(i)
        producers_stop = threading.Event()
        stop = threading.Event()

        def writer():
            while not (stop.is_set() and q.empty()):
                try:
                    q.get(timeout=0.01)
                    q.task_done()
                except queue.Empty:
                    if producers_stop.is_set() and q.empty():
                        break
            stop.set()

        t = threading.Thread(target=writer)
        t.start()
        producers_stop.set()
        t0 = time.time()
        while time.time() - t0 < 5:
            if q.empty():
                break
            time.sleep(0.01)
        stop.set()
        t.join(timeout=2)
        self.assertEqual(q.qsize(), 0)


class TestCheckpointRecovery(unittest.TestCase):
    def test_atomic_checkpoint(self):
        from collector_b2_event_driven import AtomicCheckpoint

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "checkpoint.json"
            ck = AtomicCheckpoint(p)
            ck.write({"n": 1, "DATASET_COMPLETE": True})
            self.assertTrue(p.exists())
            self.assertEqual(json.loads(p.read_text())["n"], 1)
            ck.write({"n": 2})
            self.assertEqual(json.loads(p.read_text())["n"], 2)
            self.assertFalse(p.with_suffix(".json.tmp").exists())


class TestNoTradingImports(unittest.TestCase):
    def test_no_trading_capabilities(self):
        paths = [
            SRC / "b2_feed_contract.py",
            SRC / "collector_b2_event_driven.py",
        ]
        forbidden_modules = {
            "dotenv",
            "ccxt",
            "gateway",
            "order_gateway",
            "pybit",
        }
        for path in paths:
            tree = ast.parse(path.read_text())
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for n in node.names:
                        self.assertNotIn(n.name.split(".")[0], forbidden_modules, path.name)
                if isinstance(node, ast.ImportFrom) and node.module:
                    self.assertNotIn(node.module.split(".")[0], forbidden_modules, path.name)
            text = path.read_text()
            # Reject callable trading APIs, not documentation strings
            self.assertNotRegex(text, r"\b(create_order|place_order)\s*\(")
            self.assertNotRegex(text, r"\bfrom\s+\S*gateway\s+import|\bimport\s+\S*gateway\b")
        self.assertIn("SHADOW_CAN_SEND_ORDER = False", (SRC / "collector_b2_event_driven.py").read_text())
        self.assertNotIn("wss://stream.bybit.com/v5/private", (SRC / "collector_b2_event_driven.py").read_text())


class TestUniverseFreeze(unittest.TestCase):
    def test_universe_exactly_34(self):
        from collector_b2_event_driven import load_universe

        u = load_universe(ROOT / "config" / "b2_universe_34.json")
        self.assertEqual(len(u), 34)


if __name__ == "__main__":
    unittest.main()
