#!/usr/bin/env python
# free signals: https://194-242-56-10.sslip.io/m/gh
"""Summarize analysis_events.jsonl for live arbitrage diagnostics."""
from __future__ import annotations

import json
import sys
from collections import Counter, defaultdict
from pathlib import Path


def load_events(path: Path) -> list[dict]:
    events = []
    if not path.exists():
        print(f"missing log: {path}")
        return events
    with path.open("r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError as exc:
                print(f"skip bad json line {line_no}: {exc}")
    return events


def avg(values: list[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def main() -> int:
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "analysis_events.jsonl")
    events = load_events(path)
    if not events:
        return 1

    by_event = Counter(e.get("event") for e in events)
    print("events:", dict(sorted(by_event.items())))

    opens = [e for e in events if e.get("event") == "open_filled"]
    closes = [e for e in events if e.get("event") == "close_filled"]
    errors = [e for e in events if e.get("event") in {"open_error", "close_error"}]

    if opens:
        open_net = [float(e.get("net_pnl", 0) or 0) for e in opens]
        open_slip = [float(e.get("total_slippage_pct", 0) or 0) for e in opens]
        unmatched = [float(e.get("unmatched_qty", 0) or 0) for e in opens]
        open_tick_ms = [float(e.get("tick_to_open_order_ms", 0) or 0) for e in opens if e.get("tick_to_open_order_ms") is not None]
        open_order_ms = [float(e.get("open_order_ms", 0) or 0) for e in opens if e.get("open_order_ms") is not None]
        buy_order_ms = [float(e.get("buy_order_ms", 0) or 0) for e in opens if e.get("buy_order_ms") is not None]
        sell_order_ms = [float(e.get("sell_order_ms", 0) or 0) for e in opens if e.get("sell_order_ms") is not None]
        print(f"open_filled: n={len(opens)} net_sum={sum(open_net):.6f} win={sum(x>0 for x in open_net)}/{len(open_net)}")
        print(f"open_slippage_pct: avg={avg(open_slip):.4f} max={max(open_slip):.4f}")
        print(f"open_latency_ms: tick_to_order avg={avg(open_tick_ms):.1f} max={max(open_tick_ms) if open_tick_ms else 0:.1f}; order avg={avg(open_order_ms):.1f} max={max(open_order_ms) if open_order_ms else 0:.1f}; buy avg={avg(buy_order_ms):.1f}; sell avg={avg(sell_order_ms):.1f}")
        print(f"unmatched_qty: nonzero={sum(x>0 for x in unmatched)}/{len(unmatched)} max={max(unmatched):.10f}")

    if closes:
        close_net = [float(e.get("net_pnl", 0) or 0) for e in closes]
        close_tick_ms = [float((e.get("close_info") or {}).get("tick_to_close_decision_ms", 0) or 0) for e in closes if (e.get("close_info") or {}).get("tick_to_close_decision_ms") is not None]
        close_order_ms = [float(e.get("close_order_ms", 0) or 0) for e in closes if e.get("close_order_ms") is not None]
        close_sell_ms = [float(e.get("close_sell_ms", 0) or 0) for e in closes if e.get("close_sell_ms") is not None]
        close_buy_ms = [float(e.get("close_buy_ms", 0) or 0) for e in closes if e.get("close_buy_ms") is not None]
        print(f"close_filled: n={len(closes)} net_sum={sum(close_net):.6f} win={sum(x>0 for x in close_net)}/{len(close_net)}")
        print(f"close_latency_ms: tick_to_decision avg={avg(close_tick_ms):.1f} max={max(close_tick_ms) if close_tick_ms else 0:.1f}; order avg={avg(close_order_ms):.1f} max={max(close_order_ms) if close_order_ms else 0:.1f}; close_sell avg={avg(close_sell_ms):.1f}; close_buy avg={avg(close_buy_ms):.1f}")

    if errors:
        print(f"errors: n={len(errors)}")
        for e in errors[-10:]:
            print(json.dumps(e, ensure_ascii=False, sort_keys=True)[:1000])

    per_symbol = defaultdict(float)
    for e in opens + closes:
        per_symbol[e.get("symbol", "")] += float(e.get("net_pnl", 0) or 0)
    if per_symbol:
        print("pnl_by_symbol:")
        for sym, pnl in sorted(per_symbol.items(), key=lambda kv: kv[1])[:20]:
            print(f"  {sym}: {pnl:.6f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
