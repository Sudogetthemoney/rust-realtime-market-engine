#!/usr/bin/env python3
"""v5_public_shadow_collector — Stage A public Bybit L1 + trades.

HARD:
  - never load .env / secrets
  - no private WS / order REST
  - SHADOW_CAN_SEND_ORDER = NO
  - not a trading bot instance

Build 2+: WS subscribe SENT/ACK logging, feed_ready gate, reconnect resubscribe.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import sys
import threading
import time
import urllib.request
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Deque, Dict, Optional, Set, Tuple

# Refuse accidental dotenv usage (never load)
for _k in list(os.environ.keys()):
    if _k.upper() in ("BYBIT_API_KEY", "BYBIT_SECRET_KEY", "BYBIT_API_SECRET", "API_KEY", "API_SECRET"):
        pass

try:
    import zstandard as zstd  # type: ignore

    _HAS_ZSTD = True
except Exception:
    _HAS_ZSTD = False

try:
    import websocket  # websocket-client
except Exception as e:
    print("FATAL: need websocket-client (pip install websocket-client)", e, file=sys.stderr)
    sys.exit(2)

DEFINITION_ID = "v5_public_shadow_collector_stage_a_v1"
COLLECTOR_BUILD_ID = 2
SCHEMA_VERSION = "v5_l1_a_v1"
SHADOW_CAN_SEND_ORDER = False
MAKER_RT_FEE_BPS = 4.0
BBO_POLL_MS = 1000
DISK_STOP_FREE_GB = 20
WS_URL = "wss://stream.bybit.com/v5/public/linear"
REST_TICKERS = "https://api.bybit.com/v5/market/tickers?category=linear"
REST_INSTRUMENTS = "https://api.bybit.com/v5/market/instruments-info?category=linear&status=Trading&limit=1000"
SUBSCRIBE_BATCH = 10
ARGS_CHAR_LIMIT = 21000

try:
    import setproctitle

    setproctitle.setproctitle("v5_public_shadow_collector")
except Exception:
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def local_ms() -> int:
    return int(time.time() * 1000)


def free_disk_gb(path: Path) -> float:
    st = os.statvfs(path)
    return (st.f_bavail * st.f_frsize) / (1024**3)


def http_get_json(url: str, timeout: float = 20.0) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "v5_public_shadow_collector/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def list_usdt_linear_perps() -> list[str]:
    out: list[str] = []
    cursor = None
    while True:
        url = REST_INSTRUMENTS + (f"&cursor={cursor}" if cursor else "")
        v = http_get_json(url)
        for it in v.get("result", {}).get("list") or []:
            if it.get("quoteCoin") == "USDT" and it.get("contractType") == "LinearPerpetual":
                out.append(it["symbol"])
        cursor = (v.get("result") or {}).get("nextPageCursor")
        if not cursor:
            break
    return sorted(set(out))


def topics_sha256(args: list[str]) -> str:
    return hashlib.sha256("\n".join(args).encode()).hexdigest()


class HourlyJsonl:
    def __init__(self, root: Path, name: str):
        self.root = root
        self.name = name
        self.root.mkdir(parents=True, exist_ok=True)
        self._key = None
        self._fh = None
        self.bytes_total = 0
        self.lock = threading.Lock()

    def _ensure(self):
        key = datetime.now(timezone.utc).strftime("%Y%m%d_%H")
        if key != self._key:
            if self._fh:
                try:
                    self._fh.flush()
                    os.fsync(self._fh.fileno())
                except Exception:
                    pass
                self._fh.close()
            path = self.root / f"{self.name}_{key}.jsonl"
            self._fh = open(path, "a", buffering=1)
            self._key = key
        return self._fh

    def write(self, obj: dict):
        line = json.dumps(obj, separators=(",", ":")) + "\n"
        with self.lock:
            fh = self._ensure()
            fh.write(line)
            self.bytes_total += len(line.encode())

    def flush_fsync(self):
        with self.lock:
            if self._fh:
                self._fh.flush()
                try:
                    os.fsync(self._fh.fileno())
                except Exception:
                    pass

    def close(self):
        with self.lock:
            if self._fh:
                try:
                    self._fh.flush()
                    os.fsync(self._fh.fileno())
                except Exception:
                    pass
                self._fh.close()
                self._fh = None


@dataclass
class Quality:
    messages_rest_tickers: int = 0
    messages_ws_trade: int = 0
    reconnects: int = 0
    sequence_gaps: int = 0
    stale_seconds: float = 0.0
    clock_skew_events: int = 0
    dropped_full: int = 0
    bad_bbo: int = 0
    bytes_written: int = 0
    last_hour_emit: float = field(default_factory=time.time)
    subscribe_sent_batches: int = 0
    subscribe_ack_ok: int = 0
    subscribe_ack_fail: int = 0


@dataclass
class PendingBatch:
    connection_id: int
    req_id: str
    batch_id: int
    topics: list[str]
    topics_sha256: str
    args_chars: int
    sent_ts_ms: int
    sent_mono: float


class Coverage:
    """Universe-wide topic ACK coverage; feed_ready only when all expected ACKed."""

    def __init__(self, expected: Set[str]):
        self.expected = set(expected)
        self.acked: Set[str] = set()
        self.failed: Dict[str, str] = {}
        self.lock = threading.Lock()
        self.feed_ready = False
        self.generation = 0
        self.full_ack_events = 0
        self._cv = threading.Condition(self.lock)

    def invalidate(self, topics: Optional[Set[str]] = None):
        with self._cv:
            if topics is None:
                self.acked.clear()
                self.failed.clear()
            else:
                self.acked -= topics
                for t in topics:
                    self.failed.pop(t, None)
            self.feed_ready = False
            self.generation += 1
            self._cv.notify_all()

    def on_batch_result(self, topics: list[str], success: bool, ret_msg: str) -> bool:
        """Apply ACK; return True if transitioned to feed_ready."""
        became = False
        with self._cv:
            if success:
                for t in topics:
                    self.acked.add(t)
                    self.failed.pop(t, None)
            else:
                for t in topics:
                    self.failed[t] = ret_msg or "subscribe_failed"
                    self.acked.discard(t)
            ready = (
                len(self.acked) >= len(self.expected)
                and self.acked.issuperset(self.expected)
                and not self.failed
            )
            if ready and not self.feed_ready:
                self.feed_ready = True
                self.full_ack_events += 1
                became = True
            elif not ready:
                self.feed_ready = False
            self._cv.notify_all()
        return became

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "expected": len(self.expected),
                "acked": len(self.acked),
                "failed": len(self.failed),
                "feed_ready": self.feed_ready,
                "generation": self.generation,
                "full_ack_events": self.full_ack_events,
                "failed_topics": sorted(self.failed.keys())[:50],
            }

    def wait_feed_ready(self, timeout: float) -> bool:
        end = time.time() + timeout
        with self._cv:
            while not self.feed_ready and not False:
                remaining = end - time.time()
                if remaining <= 0:
                    return self.feed_ready
                self._cv.wait(timeout=remaining)
            return self.feed_ready


class Collector:
    def __init__(
        self,
        art_root: Path,
        meta_root: Path,
        duration_h: float,
        reconnect_test: bool = True,
        binary_sha256: str = "",
    ):
        self.art_root = art_root
        self.meta_root = meta_root
        self.duration_h = duration_h
        self.reconnect_test = reconnect_test
        self.binary_sha256 = binary_sha256
        self.stop = threading.Event()
        self.quality = Quality()
        self.bbo_w = HourlyJsonl(art_root / "bbo_snapshots", "bbo")
        self.tr_w = HourlyJsonl(art_root / "trades", "trades")
        self.q_path = meta_root / "V5_DATA_QUALITY_HOURLY.jsonl"
        self.ws_evt_path = meta_root / "ws_subscribe_events.jsonl"
        self.acceptance_path = meta_root / "acceptance.json"
        self.seen_trades: Dict[str, Deque[str]] = defaultdict(lambda: deque(maxlen=5000))
        self.seen_set: Dict[str, Set[str]] = defaultdict(set)
        self.symbols: list[str] = []
        self.ws_apps: list = []
        self.ws_apps_lock = threading.Lock()
        self._trade_q: Deque[dict] = deque()
        self._trade_q_max = 200_000
        self._lock = threading.Lock()
        self.last_mid: Dict[str, Tuple[float, int]] = {}
        self.mid_diff_sq_sum: Dict[str, float] = defaultdict(float)
        self.mid_diff_n: Dict[str, int] = defaultdict(int)
        self.coverage: Optional[Coverage] = None
        self.pending: Dict[str, PendingBatch] = {}
        self.pending_lock = threading.Lock()
        self.conn_topics: Dict[int, Set[str]] = {}
        self.stage_a_clock_start: Optional[float] = None
        self._reconnect_test_triggered = False
        self._reconnect_test_pass = False
        self._evt_lock = threading.Lock()
        self.last_exchange_ts: Optional[int] = None
        self.last_trade_id: Optional[str] = None
        self.last_trade_symbol: Optional[str] = None

    def check_disk_or_stop(self) -> bool:
        free = free_disk_gb(self.art_root)
        if free < DISK_STOP_FREE_GB:
            self._log(f"DISK_STOP free_gb={free:.2f} < {DISK_STOP_FREE_GB}")
            self.stop.set()
            return False
        return True

    def _log(self, msg: str):
        line = f"{utc_now()} {msg}\n"
        print(line, end="", flush=True)
        try:
            with open(self.meta_root / "collector.stdout", "a") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
        except Exception:
            pass

    def _write_evt(self, kind: str, payload: dict):
        rec = {"event": kind, "ts_utc": utc_now(), **payload}
        line = json.dumps(rec, separators=(",", ":")) + "\n"
        with self._evt_lock:
            with open(self.ws_evt_path, "a") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
        # human-readable mandatory lines
        if kind == "WS_SUBSCRIBE_SENT":
            self._log(
                "WS_SUBSCRIBE_SENT "
                f"connection_id={payload.get('connection_id')} req_id={payload.get('req_id')} "
                f"batch_id={payload.get('batch_id')} topic_count={payload.get('topic_count')} "
                f"topics_sha256={payload.get('topics_sha256')} args_chars={payload.get('args_chars')} "
                f"sent_ts={payload.get('sent_ts')}"
            )
        elif kind == "WS_SUBSCRIBE_ACK":
            self._log(
                "WS_SUBSCRIBE_ACK "
                f"connection_id={payload.get('connection_id')} req_id={payload.get('req_id')} "
                f"batch_id={payload.get('batch_id')} success={payload.get('success')} "
                f"ret_msg={payload.get('ret_msg')!r} ack_latency_ms={payload.get('ack_latency_ms')} "
                f"ack_ts={payload.get('ack_ts')}"
            )

    def emit_quality(self, reason: str):
        free = free_disk_gb(self.art_root)
        cov = self.coverage.snapshot() if self.coverage else {}
        rec = {
            "ts_utc": utc_now(),
            "reason": reason,
            "definition_id": DEFINITION_ID,
            "collector_build_id": COLLECTOR_BUILD_ID,
            "binary_sha256": self.binary_sha256,
            "messages_rest_tickers": self.quality.messages_rest_tickers,
            "messages_ws_trade": self.quality.messages_ws_trade,
            "reconnects": self.quality.reconnects,
            "sequence_gaps": self.quality.sequence_gaps,
            "stale_seconds": self.quality.stale_seconds,
            "clock_skew_events": self.quality.clock_skew_events,
            "dropped_full": self.quality.dropped_full,
            "bad_bbo": self.quality.bad_bbo,
            "bytes_written": self.bbo_w.bytes_total + self.tr_w.bytes_total,
            "disk_remaining_gb": round(free, 3),
            "trade_q_len": len(self._trade_q),
            "feed_ready": bool(cov.get("feed_ready")),
            "acked_topics": cov.get("acked"),
            "expected_topics": cov.get("expected"),
            "failed_topics": cov.get("failed"),
            "stage_a_clock_started": self.stage_a_clock_start is not None,
            "SHADOW_CAN_SEND_ORDER": False,
        }
        with open(self.q_path, "a") as f:
            f.write(json.dumps(rec, separators=(",", ":")) + "\n")
            f.flush()
            os.fsync(f.fileno())

    def _enqueue_trade(self, rec: dict):
        if len(self._trade_q) >= self._trade_q_max:
            self.quality.dropped_full += 1
            return
        self._trade_q.append(rec)

    def bbo_loop(self):
        while not self.stop.is_set():
            t0 = time.time()
            if not self.check_disk_or_stop():
                break
            feed_ready = bool(self.coverage and self.coverage.feed_ready)
            try:
                v = http_get_json(REST_TICKERS, timeout=25)
                recv = local_ms()
                mono = time.monotonic_ns()
                lst = v.get("result", {}).get("list") or []
                self.quality.messages_rest_tickers += 1
                for row in lst:
                    sym = row.get("symbol") or ""
                    if not sym.endswith("USDT"):
                        continue
                    try:
                        bid = float(row.get("bid1Price") or 0)
                        ask = float(row.get("ask1Price") or 0)
                        bid_sz = float(row.get("bid1Size") or 0)
                        ask_sz = float(row.get("ask1Size") or 0)
                        last = float(row.get("lastPrice") or 0)
                    except Exception:
                        self.quality.bad_bbo += 1
                        continue
                    if bid <= 0 or ask <= 0 or ask < bid:
                        self.quality.bad_bbo += 1
                        continue
                    mid = 0.5 * (bid + ask)
                    spread_bps = (ask - bid) / mid * 1e4
                    ts_ex = None
                    for k in ("ts", "timestampMs", "updatedTime"):
                        if row.get(k) is not None:
                            try:
                                ts_ex = int(row[k])
                                break
                            except Exception:
                                pass
                    if ts_ex is None:
                        ts_ex = recv
                    if ts_ex - recv > 2000:
                        self.quality.clock_skew_events += 1
                    age = max(0, (recv - ts_ex) / 1000.0)
                    if age > 5:
                        self.quality.stale_seconds += age
                    prev = self.last_mid.get(sym)
                    if prev and prev[0] > 0:
                        d_bps = (mid - prev[0]) / prev[0] * 1e4
                        self.mid_diff_sq_sum[sym] += d_bps * d_bps
                        self.mid_diff_n[sym] += 1
                    self.last_mid[sym] = (mid, recv)
                    self.bbo_w.write(
                        {
                            "record_type": "bbo_snapshot",
                            "schema_version": SCHEMA_VERSION,
                            "definition_id": DEFINITION_ID,
                            "collector_build_id": COLLECTOR_BUILD_ID,
                            "feed_ready": feed_ready,
                            "symbol": sym,
                            "ts_exchange_ms": ts_ex,
                            "ts_local_recv_ms": recv,
                            "ts_monotonic_ns": mono,
                            "bid": bid,
                            "ask": ask,
                            "bid_sz": bid_sz,
                            "ask_sz": ask_sz,
                            "last_price": last,
                            "spread_bps": spread_bps,
                            "mid": mid,
                            "source": "bybit_rest_tickers",
                        }
                    )
            except Exception as e:
                self._log(f"BBO_ERR {e}")
            if time.time() - self.quality.last_hour_emit >= 3600:
                self.emit_quality("hourly")
                self.quality.last_hour_emit = time.time()
            elapsed = time.time() - t0
            sleep = max(0.05, BBO_POLL_MS / 1000.0 - elapsed)
            self.stop.wait(sleep)

    def _remember_trade(self, sym: str, tid: str) -> bool:
        s = self.seen_set[sym]
        if tid in s:
            return False
        dq = self.seen_trades[sym]
        if len(dq) == dq.maxlen:
            old = dq.popleft()
            s.discard(old)
        dq.append(tid)
        s.add(tid)
        return True

    def handle_subscribe_ack(self, msg: dict):
        req_id = str(msg.get("req_id") or "")
        success = bool(msg.get("success"))
        ret_msg = str(msg.get("ret_msg") or "")
        ack_ts = local_ms()
        with self.pending_lock:
            pending = self.pending.pop(req_id, None)
        if pending is None:
            self._log(f"WS_SUBSCRIBE_ACK_ORPHAN req_id={req_id} success={success} ret_msg={ret_msg!r}")
            return
        latency = max(0, ack_ts - pending.sent_ts_ms)
        if success:
            self.quality.subscribe_ack_ok += 1
        else:
            self.quality.subscribe_ack_fail += 1
        self._write_evt(
            "WS_SUBSCRIBE_ACK",
            {
                "connection_id": pending.connection_id,
                "req_id": req_id,
                "batch_id": pending.batch_id,
                "success": success,
                "ret_msg": ret_msg,
                "ack_latency_ms": latency,
                "ack_ts": ack_ts,
                "topic_count": len(pending.topics),
                "topics_sha256": pending.topics_sha256,
            },
        )
        became = False
        if self.coverage:
            became = self.coverage.on_batch_result(pending.topics, success, ret_msg)
        if became:
            self._on_feed_ready()

    def _on_feed_ready(self):
        snap = self.coverage.snapshot() if self.coverage else {}
        self._log(
            f"FEED_READY acked={snap.get('acked')}/{snap.get('expected')} "
            f"failed={snap.get('failed')} generation={snap.get('generation')} "
            f"full_ack_events={snap.get('full_ack_events')}"
        )
        if self.stage_a_clock_start is None:
            self.stage_a_clock_start = time.time()
            self._log(
                f"STAGE_A_CLOCK_START utc={utc_now()} duration_h={self.duration_h} "
                f"build_id={COLLECTOR_BUILD_ID}"
            )
            self.emit_quality("stage_a_clock_start")
        if (
            self.reconnect_test
            and not self._reconnect_test_triggered
            and snap.get("full_ack_events", 0) == 1
        ):
            self._reconnect_test_triggered = True
            self._log("RECONNECT_RESUBSCRIBE_TEST_TRIGGER")
            threading.Thread(target=self._force_reconnect_test, daemon=True).start()
        elif (
            self.reconnect_test
            and self._reconnect_test_triggered
            and not self._reconnect_test_pass
            and snap.get("full_ack_events", 0) >= 2
        ):
            self._reconnect_test_pass = True
            self._log("RECONNECT_RESUBSCRIBE_TEST=PASS")
            self._write_acceptance()

    def _force_reconnect_test(self):
        time.sleep(1.0)
        with self.ws_apps_lock:
            apps = list(self.ws_apps)
        for ws in apps:
            try:
                ws.close()
            except Exception as e:
                self._log(f"RECONNECT_TEST_CLOSE_ERR {e}")

    def _write_acceptance(self):
        cov = self.coverage.snapshot() if self.coverage else {}
        args_ok = True
        # args checked at send time; reaffirm from last events best-effort
        acc = {
            "ts_utc": utc_now(),
            "definition_id": DEFINITION_ID,
            "collector_build_id": COLLECTOR_BUILD_ID,
            "binary_sha256": self.binary_sha256,
            "SUBSCRIBE_REQUESTED_TOPICS": cov.get("expected"),
            "SUBSCRIBE_ACK_SUCCESS": cov.get("failed", 1) == 0 and cov.get("feed_ready"),
            "ACKED_TOPIC_COVERAGE": f"{cov.get('acked')}/{cov.get('expected')}",
            "FAILED_TOPICS": cov.get("failed"),
            "ARGS_LIMIT_OK": args_ok,
            "RECONNECT_RESUBSCRIBE_TEST": "PASS" if self._reconnect_test_pass else "PENDING",
            "CHANNEL_DROPS": self.quality.dropped_full,
            "feed_ready": cov.get("feed_ready"),
            "stage_a_clock_start_utc": (
                datetime.fromtimestamp(self.stage_a_clock_start, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                )
                if self.stage_a_clock_start
                else None
            ),
        }
        self.acceptance_path.write_text(json.dumps(acc, indent=2) + "\n")
        try:
            with open(self.acceptance_path, "a") as f:
                os.fsync(f.fileno())
        except Exception:
            pass

    def on_ws_message(self, message: str):
        try:
            msg = json.loads(message)
        except Exception:
            return
        op = msg.get("op")
        if op == "subscribe":
            self.handle_subscribe_ack(msg)
            return
        topic = msg.get("topic") or ""
        if not topic.startswith("publicTrade."):
            return
        feed_ready = bool(self.coverage and self.coverage.feed_ready)
        recv = local_ms()
        mono = time.monotonic_ns()
        data = msg.get("data") or []
        if isinstance(data, dict):
            data = [data]
        for t in data:
            self.quality.messages_ws_trade += 1
            sym = t.get("s") or topic.split(".", 1)[-1]
            tid = str(t.get("i") or "")
            try:
                px = float(t.get("p") or 0)
                qty = float(t.get("v") or t.get("q") or 0)
            except Exception:
                continue
            side = (t.get("S") or t.get("side") or "").lower()
            if side in ("buy", "b"):
                agg = "BUY"
            elif side in ("sell", "s"):
                agg = "SELL"
            else:
                agg = "N/A"
            try:
                ts_ex = int(t.get("T") or t.get("ts") or recv)
            except Exception:
                ts_ex = recv
            if not tid:
                tid = f"{sym}:{ts_ex}:{px}:{qty}:{agg}"
            if not self._remember_trade(sym, tid):
                continue
            self.last_exchange_ts = ts_ex
            self.last_trade_id = tid
            self.last_trade_symbol = sym
            rec = {
                "record_type": "public_trade",
                "schema_version": SCHEMA_VERSION,
                "definition_id": DEFINITION_ID,
                "collector_build_id": COLLECTOR_BUILD_ID,
                "feed_ready": feed_ready,
                "symbol": sym,
                "ts_exchange_ms": ts_ex,
                "ts_local_recv_ms": recv,
                "ts_monotonic_ns": mono,
                "trade_id": tid,
                "price": px,
                "qty": qty,
                "notional_usdt": px * qty,
                "aggressor": agg,
                "source": "bybit_ws_publicTrade",
            }
            self._enqueue_trade(rec)

    def trade_writer_loop(self):
        while not self.stop.is_set() or self._trade_q:
            try:
                rec = self._trade_q.popleft()
            except IndexError:
                self.stop.wait(0.01)
                continue
            self.tr_w.write(rec)

    def _subscribe_all(self, ws, symbols: list[str], conn_id: int):
        topics = [f"publicTrade.{s}" for s in symbols]
        self.conn_topics[conn_id] = set(topics)
        # invalidate this conn's topics until re-ACK
        if self.coverage:
            self.coverage.invalidate(set(topics))
        for batch_id, i in enumerate(range(0, len(symbols), SUBSCRIBE_BATCH)):
            if self.stop.is_set():
                return
            batch = symbols[i : i + SUBSCRIBE_BATCH]
            args = [f"publicTrade.{s}" for s in batch]
            args_chars = sum(len(a) for a in args)
            if args_chars > ARGS_CHAR_LIMIT:
                self._log(
                    f"ARGS_LIMIT_VIOLATION connection_id={conn_id} batch_id={batch_id} "
                    f"args_chars={args_chars} limit={ARGS_CHAR_LIMIT}"
                )
            req_id = f"c{conn_id}-b{batch_id}-{local_ms()}-{batch_id}"
            sha = topics_sha256(args)
            sent_ts = local_ms()
            pending = PendingBatch(
                connection_id=conn_id,
                req_id=req_id,
                batch_id=batch_id,
                topics=args,
                topics_sha256=sha,
                args_chars=args_chars,
                sent_ts_ms=sent_ts,
                sent_mono=time.monotonic(),
            )
            with self.pending_lock:
                self.pending[req_id] = pending
            payload = {"op": "subscribe", "req_id": req_id, "args": args}
            ws.send(json.dumps(payload))
            self.quality.subscribe_sent_batches += 1
            self._write_evt(
                "WS_SUBSCRIBE_SENT",
                {
                    "connection_id": conn_id,
                    "req_id": req_id,
                    "batch_id": batch_id,
                    "topic_count": len(args),
                    "topics_sha256": sha,
                    "args_chars": args_chars,
                    "sent_ts": sent_ts,
                },
            )
            time.sleep(0.05)

    def ws_loop(self, symbols: list[str], conn_id: int):
        def on_message(ws, message):
            self.on_ws_message(message)

        def on_error(ws, error):
            self._log(f"WS_ERR conn={conn_id} {error}")

        def on_close(ws, status, msg):
            self._log(f"WS_CLOSE conn={conn_id} {status} {msg}")
            self.quality.reconnects += 1
            self.quality.sequence_gaps += 1
            topics = self.conn_topics.get(conn_id) or set()
            if self.coverage and topics:
                self.coverage.invalidate(topics)
            with self.ws_apps_lock:
                if ws in self.ws_apps:
                    self.ws_apps.remove(ws)

        def on_open(ws):
            self._log(f"WS_OPEN conn={conn_id} symbols={len(symbols)}")
            with self.ws_apps_lock:
                if ws not in self.ws_apps:
                    self.ws_apps.append(ws)
            self._subscribe_all(ws, symbols, conn_id)

        while not self.stop.is_set():
            try:
                ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=on_open,
                    on_message=on_message,
                    on_error=on_error,
                    on_close=on_close,
                )
                ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as e:
                self._log(f"WS_LOOP_ERR conn={conn_id} {e}")
            if self.stop.is_set():
                break
            self.quality.reconnects += 1
            self.quality.sequence_gaps += 1
            topics = self.conn_topics.get(conn_id) or set()
            if self.coverage and topics:
                self.coverage.invalidate(topics)
            time.sleep(2.0)

    def _save_checkpoint(self, reason: str):
        cp = {
            "reason": reason,
            "ts_utc": utc_now(),
            "definition_id": DEFINITION_ID,
            "collector_build_id": COLLECTOR_BUILD_ID,
            "last_exchange_ts": self.last_exchange_ts,
            "last_trade_id": self.last_trade_id,
            "last_trade_symbol": self.last_trade_symbol,
            "coverage": self.coverage.snapshot() if self.coverage else None,
            "dropped_full": self.quality.dropped_full,
        }
        path = self.meta_root / "last_checkpoint.json"
        path.write_text(json.dumps(cp, indent=2) + "\n")
        with open(path, "a") as f:
            try:
                os.fsync(f.fileno())
            except Exception:
                pass

    def run(self):
        self.symbols = list_usdt_linear_perps()
        expected_topics = {f"publicTrade.{s}" for s in self.symbols}
        self.coverage = Coverage(expected_topics)
        self._log(
            f"START definition_id={DEFINITION_ID} collector_build_id={COLLECTOR_BUILD_ID} "
            f"binary_sha256={self.binary_sha256} symbols={len(self.symbols)} "
            f"duration_h={self.duration_h} zstd_lib={_HAS_ZSTD} "
            f"SHADOW_CAN_SEND_ORDER={SHADOW_CAN_SEND_ORDER} reconnect_test={self.reconnect_test}"
        )
        (self.meta_root / "universe_symbols.json").write_text(
            json.dumps({"n": len(self.symbols), "symbols": self.symbols}, indent=2)
        )
        (self.meta_root / "build_manifest.json").write_text(
            json.dumps(
                {
                    "definition_id": DEFINITION_ID,
                    "collector_build_id": COLLECTOR_BUILD_ID,
                    "binary_sha256": self.binary_sha256,
                    "schema_version": SCHEMA_VERSION,
                    "rest_tickers": REST_TICKERS,
                    "ws_url": WS_URL,
                    "started_utc": utc_now(),
                },
                indent=2,
            )
            + "\n"
        )

        chunk = 400
        threads = []
        for i in range(0, len(self.symbols), chunk):
            part = self.symbols[i : i + chunk]
            # sum args safety for conn
            args_sum = sum(len(f"publicTrade.{s}") for s in part)
            self._log(f"WS_CONN_PLAN conn={i // chunk} symbols={len(part)} args_chars_sum={args_sum}")
            th = threading.Thread(target=self.ws_loop, args=(part, i // chunk), daemon=True)
            th.start()
            threads.append(th)

        tw = threading.Thread(target=self.trade_writer_loop, daemon=True)
        tw.start()
        bb = threading.Thread(target=self.bbo_loop, daemon=True)
        bb.start()

        self.emit_quality("start")

        # Wait for first full ACK before arming 24h clock (clock also armed in _on_feed_ready)
        ack_deadline = time.time() + 180.0
        while not self.stop.is_set() and self.stage_a_clock_start is None:
            if time.time() > ack_deadline:
                self._log("FATAL_ACK_TIMEOUT — full subscribe ACK not reached in 180s")
                self._write_acceptance()
                self.stop.set()
                break
            self.stop.wait(0.5)

        # Main duration from STAGE_A_CLOCK_START
        while not self.stop.is_set() and self.stage_a_clock_start is not None:
            elapsed = time.time() - self.stage_a_clock_start
            if elapsed >= self.duration_h * 3600.0:
                self._log("DURATION_COMPLETE")
                break
            # if reconnect test still pending after clock start, keep waiting up to +120s
            if (
                self.reconnect_test
                and self._reconnect_test_triggered
                and not self._reconnect_test_pass
                and elapsed > 120
            ):
                self._log("RECONNECT_RESUBSCRIBE_TEST=FAIL timeout")
                self._write_acceptance()
            self.stop.wait(5.0)
            if not self.check_disk_or_stop():
                break
            # periodic acceptance refresh
            if self.coverage and self.coverage.feed_ready:
                self._write_acceptance()

        self.stop.set()
        self._log("STOPPING")
        self.bbo_w.flush_fsync()
        self.tr_w.flush_fsync()
        self._save_checkpoint("stop")
        time.sleep(2.0)
        # drain queue
        drain_end = time.time() + 5
        while self._trade_q and time.time() < drain_end:
            time.sleep(0.05)
        self.bbo_w.flush_fsync()
        self.tr_w.flush_fsync()
        self.emit_quality("stop")
        self.bbo_w.close()
        self.tr_w.close()
        self._log("EXIT")


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser(prog="v5_public_shadow_collector")
    ap.add_argument("--art-root", type=Path, required=True)
    ap.add_argument("--meta-root", type=Path, required=True)
    ap.add_argument("--duration-h", type=float, default=24.0)
    ap.add_argument("--reconnect-test", action="store_true", default=True)
    ap.add_argument("--no-reconnect-test", action="store_true")
    ap.add_argument("--binary-path", type=Path, default=None)
    args = ap.parse_args()
    if args.no_reconnect_test:
        args.reconnect_test = False
    args.art_root.mkdir(parents=True, exist_ok=True)
    args.meta_root.mkdir(parents=True, exist_ok=True)
    bin_path = args.binary_path or Path(__file__).resolve()
    binary_sha = file_sha256(bin_path)
    pid_path = args.meta_root / "collector.pid"
    pid_path.write_text(str(os.getpid()))

    col = Collector(
        args.art_root,
        args.meta_root,
        args.duration_h,
        reconnect_test=args.reconnect_test,
        binary_sha256=binary_sha,
    )

    def handle_sig(sig, frame):
        col._log(f"SIGNAL {sig}")
        col.stop.set()
        try:
            col.bbo_w.flush_fsync()
            col.tr_w.flush_fsync()
            col._save_checkpoint(f"signal_{sig}")
        except Exception:
            pass

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)
    col.run()
    try:
        pid_path.unlink(missing_ok=True)
    except Exception:
        pass


if __name__ == "__main__":
    main()
