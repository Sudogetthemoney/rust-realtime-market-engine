"""Pure Bybit orderbook.1 / publicTrade parsers for B2 event-driven collector.

No network, no trading imports. Deterministic and unit-testable.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional


@dataclass
class SymbolObState:
    last_u: Optional[int] = None
    generation: int = 0
    last_cts: Optional[int] = None
    last_seq: Optional[int] = None


def _f(x: Any) -> Optional[float]:
    if x is None:
        return None
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _i(x: Any) -> Optional[int]:
    if x is None:
        return None
    try:
        return int(x)
    except (TypeError, ValueError):
        return None


def parse_orderbook1_message(
    msg: dict,
    state: SymbolObState,
    *,
    connection_id: str,
    local_rx_monotonic_ns: int,
    local_rx_utc_ns: int,
) -> tuple[Optional[dict], Optional[str]]:
    """
    Parse linear orderbook.1 snapshot-only message.
    Returns (record_or_None, reject_reason_or_None).
    Never invents delta application.
    """
    topic = msg.get("topic") or ""
    if not topic.startswith("orderbook.1."):
        return None, "NOT_ORDERBOOK1"
    mtype = msg.get("type")
    if mtype == "delta":
        # Linear depth=1 is snapshot-only; do not apply deltas.
        return None, "DELTA_UNEXPECTED_FOR_DEPTH1"
    if mtype not in ("snapshot", None):
        # Accept missing type only if data looks like snapshot; else reject
        if mtype is not None:
            return None, f"UNEXPECTED_TYPE:{mtype}"

    data = msg.get("data") or {}
    symbol = data.get("s") or topic.split(".", 2)[-1]
    bids = data.get("b") or []
    asks = data.get("a") or []
    if not bids or not asks:
        return None, "MISSING_BBO_LEVEL"
    bid_px = _f(bids[0][0] if bids[0] else None)
    bid_qty = _f(bids[0][1] if bids[0] else None)
    ask_px = _f(asks[0][0] if asks[0] else None)
    ask_qty = _f(asks[0][1] if asks[0] else None)
    # Never convert N/A / None to zero
    if bid_px is None or ask_px is None or bid_qty is None or ask_qty is None:
        return None, "NA_PRICE_OR_QTY"
    if bid_px <= 0 or ask_px <= 0:
        return None, "NON_POSITIVE_PRICE"
    if bid_px > ask_px:
        return None, "CROSSED_BOOK"
    if bid_qty < 0 or ask_qty < 0:
        return None, "NEGATIVE_QTY"

    u = _i(data.get("u"))
    seq = _i(data.get("seq"))
    ts = _i(msg.get("ts"))
    cts = _i(msg.get("cts"))

    if u is None:
        return None, "MISSING_U"

    same_u_refresh = False
    if u == 1:
        # service restart snapshot — reset symbol continuity
        state.generation += 1
        state.last_u = 1
    elif state.last_u is not None and u == state.last_u:
        # ~3s heartbeat snapshot — NOT a gap
        same_u_refresh = True
    else:
        state.last_u = u

    state.last_cts = cts
    state.last_seq = seq

    rec = {
        "record_type": "orderbook1_snapshot",
        "schema_version": "v5_b2_ed_l1_v1",
        "local_rx_monotonic_ns": local_rx_monotonic_ns,
        "local_rx_utc_ns": local_rx_utc_ns,
        "topic": topic,
        "symbol": symbol,
        "type": mtype or "snapshot",
        "ts": ts,
        "cts": cts,
        "u": u,
        "seq": seq,
        "bid_px": bid_px,
        "bid_qty": bid_qty,
        "ask_px": ask_px,
        "ask_qty": ask_qty,
        "connection_id": connection_id,
        "generation": state.generation,
        "SAME_U_REFRESH": same_u_refresh,
    }
    return rec, None


def parse_public_trade_message(
    msg: dict,
    *,
    connection_id: str,
    generation: int,
    local_rx_monotonic_ns: int,
    local_rx_utc_ns: int,
    message_seq: Optional[int] = None,
) -> list[dict]:
    """
    Expand a publicTrade WS message into per-trade records.
    Does not dedupe; caller applies trade-id dedupe.
    Multiple messages may share a sequence — preserve all.
    """
    topic = msg.get("topic") or ""
    data = msg.get("data") or []
    if not isinstance(data, list):
        data = [data]
    out: list[dict] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        trade_id = item.get("i") or item.get("tradeId") or item.get("execId")
        dedupe_unavailable = trade_id is None or trade_id == ""
        # Never coerce missing numerics to 0
        px = _f(item.get("p"))
        qty = _f(item.get("v"))
        ts_ex = _i(item.get("T"))
        side = item.get("S")
        symbol = item.get("s") or (topic.split(".", 1)[-1] if topic.startswith("publicTrade.") else None)
        out.append(
            {
                "record_type": "public_trade",
                "schema_version": "v5_b2_ed_l1_v1",
                "local_rx_monotonic_ns": local_rx_monotonic_ns,
                "local_rx_utc_ns": local_rx_utc_ns,
                "topic": topic,
                "symbol": symbol,
                "T": ts_ex,
                "s": symbol,
                "S": side,
                "v": qty,
                "p": px,
                "trade_id": None if dedupe_unavailable else str(trade_id),
                "DEDUPE_ID_UNAVAILABLE": dedupe_unavailable,
                "message_ts": _i(msg.get("ts")),
                "message_seq": message_seq if message_seq is not None else _i(msg.get("seq")),
                "connection_id": connection_id,
                "generation": generation,
            }
        )
    return out


def should_keep_trade(trade_id: Optional[str], seen: set[str]) -> tuple[bool, bool]:
    """
    Returns (keep, marked_duplicate).
    If trade_id unavailable, always keep (caller already flagged).
    """
    if trade_id is None or trade_id == "":
        return True, False
    if trade_id in seen:
        return False, True
    seen.add(trade_id)
    return True, False


def exclusion_interval(
    first_missing_local_ts_ns: int,
    reconnect_end_local_ts_ns: int,
    buffer_ns: int,
) -> dict:
    return {
        "exclude_start_local_ns": first_missing_local_ts_ns - buffer_ns,
        "exclude_end_local_ns": reconnect_end_local_ts_ns + buffer_ns,
        "buffer_ns": buffer_ns,
        "first_missing_local_ts_ns": first_missing_local_ts_ns,
        "reconnect_end_local_ts_ns": reconnect_end_local_ts_ns,
    }
