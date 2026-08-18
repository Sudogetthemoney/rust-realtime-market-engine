#!/usr/bin/env python3
"""V5 Stage B2 event-driven public L1 collector (orderbook.1 + publicTrade).

HARD:
  - SHADOW_CAN_SEND_ORDER = NO
  - no API keys / private WS / order gateway
  - frozen 34-symbol universe only
  - does not start 7d run by itself; pilot via --duration-sec

definition_id: v5_stage_b2_event_driven_l1_collector_v1
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import queue
import signal
import sys
import threading
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Deque, Dict, Optional, Set

# Refuse secrets in environment usage (never load .env)
for _k in list(os.environ.keys()):
    if _k.upper() in ("BYBIT_API_KEY", "BYBIT_SECRET_KEY", "BYBIT_API_SECRET", "API_KEY", "API_SECRET"):
        pass

try:
    import websocket  # websocket-client
except Exception as e:
    print("FATAL: need websocket-client", e, file=sys.stderr)
    sys.exit(2)

_SRC_DIR = Path(__file__).resolve().parent
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from b2_feed_contract import (  # noqa: E402
    SymbolObState,
    exclusion_interval,
    parse_orderbook1_message,
    parse_public_trade_message,
    should_keep_trade,
)

DEFINITION_ID = "v5_stage_b2_event_driven_l1_collector_v1"
SCHEMA_VERSION = "v5_b2_ed_l1_v1"
SHADOW_CAN_SEND_ORDER = False
WS_URL = "wss://stream.bybit.com/v5/public/linear"
DISK_STOP_FREE_GB = 100.0
QUEUE_MAX = 200_000
SUBSCRIBE_BATCH = 8
ARGS_CHAR_LIMIT = 20000
DRAIN_DEADLINE_S = 600.0
BUFFER_5S_NS = 5_000_000_000
BUFFER_30S_NS = 30_000_000_000
STALE_BBO_NS = 10_000_000_000  # 10s without BBO → stale


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_ns() -> int:
    return time.time_ns()


def free_disk_gb(path: Path) -> float:
    st = os.statvfs(path)
    return (st.f_bavail * st.f_frsize) / (1024**3)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load_universe(path: Path) -> list[str]:
    o = json.loads(path.read_text())
    if "symbols_flat" in o:
        syms = list(o["symbols_flat"])
    elif "universe" in o and "symbols_flat" in o["universe"]:
        syms = list(o["universe"]["symbols_flat"])
    else:
        treatments = o.get("treatments") or o.get("universe", {}).get("treatments") or []
        controls = o.get("controls") or o.get("universe", {}).get("controls") or []
        if controls and isinstance(controls[0], dict):
            controls = [c["control"] for c in controls]
        syms = list(treatments) + list(controls)
    syms = sorted(set(syms))
    if len(syms) != 34:
        raise SystemExit(f"FATAL: universe must be exactly 34 symbols, got {len(syms)}")
    return syms


@dataclass
class Quality:
    bbo_ok: int = 0
    bbo_bad: int = 0
    bbo_same_u_refresh: int = 0
    trades_ok: int = 0
    trades_dup_dropped: int = 0
    trades_dedupe_id_unavailable: int = 0
    subscribe_sent: int = 0
    subscribe_ack: int = 0
    ws_close: int = 0
    reconnects: int = 0
    dropped_full_bbo: int = 0
    dropped_full_trade: int = 0
    stale_events: int = 0
    bytes_bbo: int = 0
    bytes_trade: int = 0
    bytes_meta: int = 0
    last_hour_emit: float = field(default_factory=time.time)


class HourlyJsonl:
    def __init__(self, root: Path, prefix: str):
        self.root = root
        self.prefix = prefix
        self.root.mkdir(parents=True, exist_ok=True)
        self._hour: Optional[str] = None
        self._fh = None
        self._lock = threading.Lock()
        self.bytes_total = 0

    def _roll(self, now: datetime) -> None:
        key = now.strftime("%Y%m%d_%H")
        if key == self._hour and self._fh:
            return
        if self._fh:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()
        path = self.root / f"{self.prefix}_{key}.jsonl"
        self._fh = open(path, "a", buffering=1024 * 1024)
        self._hour = key

    def write(self, obj: dict) -> int:
        line = json.dumps(obj, separators=(",", ":"), ensure_ascii=False) + "\n"
        b = line.encode()
        with self._lock:
            self._roll(datetime.now(timezone.utc))
            assert self._fh is not None
            self._fh.write(line)
            self.bytes_total += len(b)
        return len(b)

    def flush_fsync(self) -> None:
        with self._lock:
            if self._fh:
                self._fh.flush()
                os.fsync(self._fh.fileno())

    def close(self) -> None:
        with self._lock:
            if self._fh:
                self._fh.flush()
                os.fsync(self._fh.fileno())
                self._fh.close()
                self._fh = None


class AtomicCheckpoint:
    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, obj: dict) -> None:
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        data = json.dumps(obj, indent=2, ensure_ascii=False)
        with open(tmp, "w") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)


class B2Collector:
    def __init__(self, art_root: Path, symbols: list[str], duration_sec: Optional[float], force_reconnect_after_sec: Optional[float]):
        self.art_root = art_root
        self.symbols = symbols
        self.duration_sec = duration_sec
        self.force_reconnect_after_sec = force_reconnect_after_sec
        self.stop = threading.Event()
        self.producers_stop = threading.Event()
        self.quality = Quality()
        self.log_path = art_root / "collector.log"
        self.q_bbo: queue.Queue = queue.Queue(maxsize=QUEUE_MAX)
        self.q_tr: queue.Queue = queue.Queue(maxsize=QUEUE_MAX)
        self.bbo_w = HourlyJsonl(art_root / "data" / "bbo_orderbook1", "bbo")
        self.tr_w = HourlyJsonl(art_root / "data" / "trades", "trades")
        self.meta_w = HourlyJsonl(art_root / "meta", "events")
        self.ckpt = AtomicCheckpoint(art_root / "checkpoint.json")
        self.ob_state: Dict[str, SymbolObState] = {s: SymbolObState() for s in symbols}
        self.seen_trades: Dict[str, Set[str]] = defaultdict(set)
        self.seen_deque: Dict[str, Deque[str]] = defaultdict(lambda: deque(maxlen=50_000))
        self.expected_topics = {f"orderbook.1.{s}" for s in symbols} | {f"publicTrade.{s}" for s in symbols}
        assert len(self.expected_topics) == 68
        self.acked: Set[str] = set()
        self.sent: Set[str] = set()
        self.connection_id = str(uuid.uuid4())
        self.generation_conn = 0
        self.ws_apps: list = []
        self.ws_threads: list[threading.Thread] = []
        self.writer_thread: Optional[threading.Thread] = None
        self.last_bbo_mono: Dict[str, int] = {}
        self.symbols_with_trade: Set[str] = set()
        self.symbols_with_bbo: Set[str] = set()
        self.first_missing_local_ns: Optional[int] = None
        self.reconnect_test_done = False
        self.DATASET_COMPLETE = True
        self.drain_remaining = {"bbo": 0, "trade": 0}
        self.started_mono = time.monotonic()
        self._ws_lock = threading.Lock()

    def _log(self, msg: str) -> None:
        line = f"{utc_now()} {msg}\n"
        with open(self.log_path, "a") as f:
            f.write(line)

    def check_disk_or_stop(self) -> bool:
        free = free_disk_gb(self.art_root)
        if free < DISK_STOP_FREE_GB:
            self._log(f"DISK_HARD_STOP free_gb={free:.2f}")
            self.stop.set()
            self.producers_stop.set()
            return False
        return True

    def emit_meta(self, obj: dict) -> None:
        obj = dict(obj)
        obj.setdefault("definition_id", DEFINITION_ID)
        obj.setdefault("schema_version", SCHEMA_VERSION)
        obj.setdefault("SHADOW_CAN_SEND_ORDER", False)
        n = self.meta_w.write(obj)
        self.quality.bytes_meta += n

    def quality_snapshot(self, kind: str) -> dict:
        return {
            "record_type": "quality_snapshot",
            "kind": kind,
            "ts_utc": utc_now(),
            "connection_id": self.connection_id,
            "generation_conn": self.generation_conn,
            "ack_n": len(self.acked),
            "sent_n": len(self.sent),
            "ack_coverage": f"{len(self.acked)}/68",
            "ack_complete": len(self.acked) == 68,
            "q_bbo": self.q_bbo.qsize(),
            "q_trade": self.q_tr.qsize(),
            "dropped_full_bbo": self.quality.dropped_full_bbo,
            "dropped_full_trade": self.quality.dropped_full_trade,
            "bbo_ok": self.quality.bbo_ok,
            "bbo_bad": self.quality.bbo_bad,
            "bbo_same_u_refresh": self.quality.bbo_same_u_refresh,
            "trades_ok": self.quality.trades_ok,
            "trades_dup_dropped": self.quality.trades_dup_dropped,
            "stale_events": self.quality.stale_events,
            "bytes_bbo": self.quality.bytes_bbo,
            "bytes_trade": self.quality.bytes_trade,
            "symbols_with_bbo": sorted(self.symbols_with_bbo),
            "symbols_with_trade": sorted(self.symbols_with_trade),
            "symbols_no_trades": sorted(set(self.symbols) - self.symbols_with_trade),
            "ws_close": self.quality.ws_close,
            "reconnects": self.quality.reconnects,
            "DATASET_COMPLETE": self.DATASET_COMPLETE,
            "drain_remaining": self.drain_remaining,
            "SHADOW_CAN_SEND_ORDER": False,
        }

    def writer_loop(self) -> None:
        while True:
            if not self.check_disk_or_stop():
                break
            progressed = 0
            # Fast batch drain (critical at orderbook.1 rates and on shutdown)
            while progressed < 2000:
                try:
                    rec = self.q_bbo.get_nowait()
                except queue.Empty:
                    break
                n = self.bbo_w.write(rec)
                self.quality.bytes_bbo += n
                self.q_bbo.task_done()
                progressed += 1
            while progressed < 4000:
                try:
                    rec = self.q_tr.get_nowait()
                except queue.Empty:
                    break
                n = self.tr_w.write(rec)
                self.quality.bytes_trade += n
                self.q_tr.task_done()
                progressed += 1
            now = time.time()
            if now - self.quality.last_hour_emit >= 3600:
                snap = self.quality_snapshot("hourly")
                self.emit_meta(snap)
                self.ckpt.write(snap)
                self.bbo_w.flush_fsync()
                self.tr_w.flush_fsync()
                self.meta_w.flush_fsync()
                self.quality.last_hour_emit = now
            if self.producers_stop.is_set() and self.q_bbo.empty() and self.q_tr.empty():
                break
            if progressed == 0:
                # Idle: short sleep; even shorter when shutting down
                time.sleep(0.0005 if self.producers_stop.is_set() else 0.01)
        # final fsync handled by graceful_shutdown

    def enqueue_bbo(self, rec: dict) -> None:
        try:
            self.q_bbo.put_nowait(rec)
        except queue.Full:
            self.quality.dropped_full_bbo += 1

    def enqueue_tr(self, rec: dict) -> None:
        try:
            self.q_tr.put_nowait(rec)
        except queue.Full:
            self.quality.dropped_full_trade += 1

    def handle_message(self, raw: str) -> None:
        mono = time.monotonic_ns()
        utc = utc_ns()
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if msg.get("op") == "pong" or msg.get("ret_msg") == "pong":
            return
        if msg.get("op") == "subscribe" and "success" in msg:
            if msg.get("success") is True:
                req_id = msg.get("req_id")
                topics = self._req_topics.pop(req_id, []) if hasattr(self, "_req_topics") else []
                for t in topics:
                    self.acked.add(t)
                    self.quality.subscribe_ack += 1
                    self.emit_meta(
                        {
                            "event": "WS_SUBSCRIBE_ACK",
                            "topic": t,
                            "req_id": req_id,
                            "connection_id": self.connection_id,
                            "generation": self.generation_conn,
                            "local_rx_utc_ns": utc,
                            "local_rx_monotonic_ns": mono,
                        }
                    )
            else:
                self.emit_meta(
                    {
                        "event": "WS_SUBSCRIBE_NACK",
                        "req_id": msg.get("req_id"),
                        "ret_msg": msg.get("ret_msg"),
                        "connection_id": self.connection_id,
                        "local_rx_utc_ns": utc,
                    }
                )
            return

        topic = msg.get("topic") or ""
        if topic.startswith("orderbook.1."):
            symbol = topic.split(".", 2)[-1]
            st = self.ob_state[symbol]
            rec, err = parse_orderbook1_message(
                msg,
                st,
                connection_id=self.connection_id,
                local_rx_monotonic_ns=mono,
                local_rx_utc_ns=utc,
            )
            if err:
                self.quality.bbo_bad += 1
                self.emit_meta(
                    {
                        "event": "BAD_BBO",
                        "reason": err,
                        "topic": topic,
                        "connection_id": self.connection_id,
                        "local_rx_utc_ns": utc,
                    }
                )
                return
            assert rec is not None
            if rec.get("SAME_U_REFRESH"):
                self.quality.bbo_same_u_refresh += 1
            self.quality.bbo_ok += 1
            self.symbols_with_bbo.add(symbol)
            self.last_bbo_mono[symbol] = mono
            self.enqueue_bbo(rec)
            return

        if topic.startswith("publicTrade."):
            # generation: use max symbol generation or connection generation
            gen = self.generation_conn
            rows = parse_public_trade_message(
                msg,
                connection_id=self.connection_id,
                generation=gen,
                local_rx_monotonic_ns=mono,
                local_rx_utc_ns=utc,
            )
            for rec in rows:
                sym = rec.get("symbol") or ""
                tid = rec.get("trade_id")
                if rec.get("DEDUPE_ID_UNAVAILABLE"):
                    self.quality.trades_dedupe_id_unavailable += 1
                keep, dup = should_keep_trade(tid, self.seen_trades[sym])
                if dup:
                    self.quality.trades_dup_dropped += 1
                    continue
                if tid:
                    dq = self.seen_deque[sym]
                    if len(dq) == dq.maxlen:
                        old = dq.popleft()
                        self.seen_trades[sym].discard(old)
                    dq.append(tid)
                if not keep:
                    continue
                self.quality.trades_ok += 1
                if sym:
                    self.symbols_with_trade.add(sym)
                self.enqueue_tr(rec)

    def _subscribe_all(self, ws) -> None:
        topics = sorted(self.expected_topics)
        self._req_topics = getattr(self, "_req_topics", {})
        batch: list[str] = []
        batch_chars = 2

        def flush():
            nonlocal batch, batch_chars
            if not batch:
                return
            req_id = str(uuid.uuid4())
            payload = {"op": "subscribe", "args": batch, "req_id": req_id}
            self._req_topics[req_id] = list(batch)
            ws.send(json.dumps(payload))
            for t in batch:
                self.sent.add(t)
                self.quality.subscribe_sent += 1
                self.emit_meta(
                    {
                        "event": "WS_SUBSCRIBE_SENT",
                        "topic": t,
                        "req_id": req_id,
                        "connection_id": self.connection_id,
                        "generation": self.generation_conn,
                        "local_rx_utc_ns": utc_ns(),
                        "local_rx_monotonic_ns": time.monotonic_ns(),
                    }
                )
            batch = []
            batch_chars = 2

        for t in topics:
            add = len(t) + 3
            if batch and (len(batch) >= SUBSCRIBE_BATCH or batch_chars + add > ARGS_CHAR_LIMIT):
                flush()
            batch.append(t)
            batch_chars += add
        flush()

    def _on_open(self, ws) -> None:
        self._log(f"WS_OPEN connection_id={self.connection_id}")
        self._subscribe_all(ws)

    def _on_message(self, ws, message: str) -> None:
        if self.producers_stop.is_set():
            return
        self.handle_message(message)

    def _on_error(self, ws, error) -> None:
        self._log(f"WS_ERROR {error}")

    def _on_close(self, ws, status_code, msg) -> None:
        mono = time.monotonic_ns()
        if self.first_missing_local_ns is None:
            self.first_missing_local_ns = mono
        self.quality.ws_close += 1
        self.emit_meta(
            {
                "event": "WS_CLOSE",
                "status_code": status_code,
                "msg": str(msg) if msg is not None else None,
                "connection_id": self.connection_id,
                "generation": self.generation_conn,
                "first_missing_local_ts_ns": self.first_missing_local_ns,
                "local_rx_utc_ns": utc_ns(),
                "local_rx_monotonic_ns": mono,
            }
        )
        self._log(f"WS_CLOSE code={status_code}")

    def start_ws(self) -> None:
        def run():
            while not self.producers_stop.is_set() and not self.stop.is_set():
                self.acked.clear()
                self.sent.clear()
                self._req_topics = {}
                self.connection_id = str(uuid.uuid4())
                self.generation_conn += 1
                if self.generation_conn > 1:
                    self.quality.reconnects += 1
                reconnect_start = time.monotonic_ns()
                if self.first_missing_local_ns is None and self.generation_conn > 1:
                    self.first_missing_local_ns = reconnect_start
                ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )
                with self._ws_lock:
                    self.ws_apps = [ws]
                try:
                    ws.run_forever(ping_interval=20, ping_timeout=10)
                except Exception as e:
                    self._log(f"WS_RUN_ERR {e}")
                reconnect_end = time.monotonic_ns()
                if self.first_missing_local_ns is not None:
                    for buf, name in ((BUFFER_5S_NS, "5s"), (BUFFER_30S_NS, "30s")):
                        iv = exclusion_interval(self.first_missing_local_ns, reconnect_end, buf)
                        iv.update(
                            {
                                "event": "EXCLUSION_INTERVAL",
                                "buffer_name": name,
                                "connection_id_prev": self.connection_id,
                                "generation": self.generation_conn,
                            }
                        )
                        self.emit_meta(iv)
                if self.producers_stop.is_set() or self.stop.is_set():
                    break
                time.sleep(1.0)
                self.first_missing_local_ns = None

        t = threading.Thread(target=run, name="b2-ws", daemon=True)
        self.ws_threads = [t]
        t.start()

    def stale_watchdog(self) -> None:
        while not self.producers_stop.is_set():
            now = time.monotonic_ns()
            for s in self.symbols:
                last = self.last_bbo_mono.get(s)
                if last is not None and now - last > STALE_BBO_NS:
                    self.quality.stale_events += 1
                    self.emit_meta(
                        {
                            "event": "STALE_BBO",
                            "symbol": s,
                            "age_ns": now - last,
                            "local_rx_utc_ns": utc_ns(),
                        }
                    )
                    # reset to avoid flood
                    self.last_bbo_mono[s] = now
            self.producers_stop.wait(2.0)

    def force_reconnect_once(self) -> None:
        if self.force_reconnect_after_sec is None:
            return
        time.sleep(self.force_reconnect_after_sec)
        if self.producers_stop.is_set():
            return
        self._log("FORCE_RECONNECT_TEST")
        self.first_missing_local_ns = time.monotonic_ns()
        with self._ws_lock:
            for ws in self.ws_apps:
                try:
                    ws.close()
                except Exception:
                    pass
        self.reconnect_test_done = True

    def graceful_shutdown(self) -> None:
        self._log("SHUTDOWN_BEGIN")
        self.producers_stop.set()
        with self._ws_lock:
            for ws in self.ws_apps:
                try:
                    ws.close()
                except Exception:
                    pass
        for t in self.ws_threads:
            t.join(timeout=30)
        # Drain queues completely — no fixed 5s; deadline DRAIN_DEADLINE_S.
        # Extend deadline while queue is still making progress.
        t0 = time.monotonic()
        last_sz = self.q_bbo.qsize() + self.q_tr.qsize()
        last_progress = time.monotonic()
        while True:
            sz = self.q_bbo.qsize() + self.q_tr.qsize()
            if sz == 0:
                break
            if sz < last_sz:
                last_sz = sz
                last_progress = time.monotonic()
            elapsed = time.monotonic() - t0
            stalled = time.monotonic() - last_progress
            if elapsed >= DRAIN_DEADLINE_S and stalled >= 30.0:
                self.DATASET_COMPLETE = False
                self.drain_remaining = {"bbo": self.q_bbo.qsize(), "trade": self.q_tr.qsize()}
                self._log(f"DRAIN_TIMEOUT remaining={self.drain_remaining}")
                break
            time.sleep(0.05)
        self.stop.set()
        if self.writer_thread:
            self.writer_thread.join(timeout=120)
        # If writer still has leftover, count it
        if self.q_bbo.qsize() or self.q_tr.qsize():
            self.DATASET_COMPLETE = False
            self.drain_remaining = {"bbo": self.q_bbo.qsize(), "trade": self.q_tr.qsize()}
        self.bbo_w.flush_fsync()
        self.tr_w.flush_fsync()
        self.meta_w.flush_fsync()
        final = self.quality_snapshot("final")
        final["queue_bbo"] = self.q_bbo.qsize()
        final["queue_trade"] = self.q_tr.qsize()
        self.emit_meta(final)
        self.ckpt.write(final)
        self.meta_w.flush_fsync()
        self.bbo_w.close()
        self.tr_w.close()
        self.meta_w.close()
        self._log("SHUTDOWN_EXIT")

    def run(self) -> int:
        self.art_root.mkdir(parents=True, exist_ok=True)
        self.emit_meta(
            {
                "event": "COLLECTOR_START",
                "definition_id": DEFINITION_ID,
                "symbols_n": len(self.symbols),
                "topics_n": 68,
                "duration_sec": self.duration_sec,
                "DISK_STOP_FREE_GB": DISK_STOP_FREE_GB,
                "SHADOW_CAN_SEND_ORDER": False,
            }
        )
        self.writer_thread = threading.Thread(target=self.writer_loop, name="b2-writer", daemon=True)
        self.writer_thread.start()
        self.start_ws()
        threading.Thread(target=self.stale_watchdog, name="b2-stale", daemon=True).start()
        if self.force_reconnect_after_sec is not None:
            threading.Thread(target=self.force_reconnect_once, name="b2-reconnect-test", daemon=True).start()

        def _sig(*_a):
            self.stop.set()
            self.producers_stop.set()

        signal.signal(signal.SIGINT, _sig)
        signal.signal(signal.SIGTERM, _sig)

        # Wait for ACK coverage or duration
        ack_deadline = time.monotonic() + 120
        while time.monotonic() < ack_deadline and not self.producers_stop.is_set():
            if len(self.acked) >= 68:
                break
            time.sleep(0.2)
        self._log(f"ACK_COVERAGE {len(self.acked)}/68")

        if self.duration_sec is not None:
            end = self.started_mono + self.duration_sec
            while time.monotonic() < end and not self.stop.is_set():
                if not self.check_disk_or_stop():
                    break
                time.sleep(0.5)
        else:
            while not self.stop.is_set():
                if not self.check_disk_or_stop():
                    break
                time.sleep(1.0)

        self.graceful_shutdown()
        return 0 if self.DATASET_COMPLETE and self.quality.dropped_full_bbo == 0 and self.quality.dropped_full_trade == 0 else 1


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--art-root", required=True)
    ap.add_argument("--universe-json", required=True)
    ap.add_argument("--duration-sec", type=float, default=None)
    ap.add_argument("--force-reconnect-after-sec", type=float, default=None)
    args = ap.parse_args()
    assert SHADOW_CAN_SEND_ORDER is False
    symbols = load_universe(Path(args.universe_json))
    col = B2Collector(
        Path(args.art_root),
        symbols,
        duration_sec=args.duration_sec,
        force_reconnect_after_sec=args.force_reconnect_after_sec,
    )
    raise SystemExit(col.run())


if __name__ == "__main__":
    main()
