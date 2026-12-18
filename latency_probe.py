#!/usr/bin/env python
# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
"""Latency probe for Binance/Gate live arbitrage execution.

Default mode is read-only: DNS/TCP/TLS/HTTP timing only.
Optional modes:
  --ws-connect        initialize ccxt.pro clients and warm public/private connections, no orders
  --live-order SYMBOL submit tiny market open+reduce-only close test orders (REAL TRADING)
"""
from __future__ import annotations

import argparse
import asyncio
import json
import socket
import ssl
import statistics
import time
import urllib.request
from dataclasses import dataclass
from typing import Awaitable, Callable, Any

import config
from exchange import create_clients, ExchangeClient


@dataclass
class Timing:
    name: str
    ms: float
    ok: bool = True
    detail: str = ""


def now_ms() -> float:
    return time.perf_counter() * 1000


def summary(name: str, values: list[float]) -> str:
    if not values:
        return f"{name}: no samples"
    return (
        f"{name}: n={len(values)} avg={statistics.mean(values):.1f}ms "
        f"min={min(values):.1f}ms p50={statistics.median(values):.1f}ms max={max(values):.1f}ms"
    )


def socket_probe(name: str, host: str, port: int = 443, rounds: int = 3) -> list[Timing]:
    rows: list[Timing] = []
    print(f"\n[{name}] socket {host}:{port}")
    for i in range(rounds):
        t0 = now_ms()
        try:
            infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
            t_dns = now_ms()
            sock = socket.create_connection(infos[0][4], timeout=8)
            t_tcp = now_ms()
            ctx = ssl.create_default_context()
            tls_sock = ctx.wrap_socket(sock, server_hostname=host)
            t_tls = now_ms()
            tls_sock.close()
            dns_ms = t_dns - t0
            tcp_ms = t_tcp - t_dns
            tls_ms = t_tls - t_tcp
            total_ms = t_tls - t0
            rows.append(Timing(name, total_ms, detail=f"dns={dns_ms:.1f} tcp={tcp_ms:.1f} tls={tls_ms:.1f}"))
            print(f"  #{i+1}: total={total_ms:.1f}ms dns={dns_ms:.1f} tcp={tcp_ms:.1f} tls={tls_ms:.1f} ip={infos[0][4][0]}")
        except Exception as exc:
            rows.append(Timing(name, 0, False, f"{type(exc).__name__}: {exc}"))
            print(f"  #{i+1}: ERROR {type(exc).__name__}: {exc}")
    print("  " + summary(name, [r.ms for r in rows if r.ok]))
    return rows


def http_probe(name: str, url: str, rounds: int = 3) -> list[Timing]:
    rows: list[Timing] = []
    print(f"\n[{name}] http {url}")
    for i in range(rounds):
        t0 = now_ms()
        try:
            with urllib.request.urlopen(url, timeout=10) as resp:
                body = resp.read(256)
                status = getattr(resp, "status", 0)
            elapsed = now_ms() - t0
            rows.append(Timing(name, elapsed, detail=f"status={status} bytes={len(body)}"))
            print(f"  #{i+1}: {elapsed:.1f}ms status={status} bytes={len(body)}")
        except Exception as exc:
            rows.append(Timing(name, 0, False, f"{type(exc).__name__}: {exc}"))
            print(f"  #{i+1}: ERROR {type(exc).__name__}: {exc}")
    print("  " + summary(name, [r.ms for r in rows if r.ok]))
    return rows


async def timed(label: str, fn: Callable[[], Awaitable[Any]]) -> tuple[Any, float]:
    start = now_ms()
    result = await fn()
    elapsed = now_ms() - start
    print(f"  {label}: {elapsed:.1f}ms")
    return result, elapsed


async def ws_connect_probe() -> None:
    print("\n[ccxt.pro] init/load/balance probe (no orders)")
    start = now_ms()
    binance, gate = await create_clients()
    try:
        print(f"  create_clients total: {now_ms() - start:.1f}ms")
        _, b_bal_ms = await timed("binance fetch_balance", binance.fetch_balance)
        _, g_bal_ms = await timed("gate fetch_balance", gate.fetch_balance)
        print("  " + summary("ccxt_balance", [b_bal_ms, g_bal_ms]))
    finally:
        await binance.close()
        await gate.close()


async def timed_order(label: str, coro: Awaitable[dict]) -> tuple[dict | Exception, float]:
    start = now_ms()
    try:
        result = await coro
        elapsed = now_ms() - start
        print(f"  {label}: {elapsed:.1f}ms OK {json.dumps(result, ensure_ascii=False)}")
        return result, elapsed
    except Exception as exc:
        elapsed = now_ms() - start
        print(f"  {label}: {elapsed:.1f}ms ERROR {type(exc).__name__}: {exc}")
        return exc, elapsed


async def live_order_probe(symbol: str, qty: float, direction: str) -> None:
    print("\n[REAL ORDER PROBE] This submits market orders and immediate reduce-only closes.")
    print(f"  symbol={symbol} qty={qty} direction={direction}")
    binance, gate = await create_clients()
    try:
        if direction == "buy-gate-sell-binance":
            buy_ex, sell_ex = "gate", "binance"
            buy_client, sell_client = gate, binance
        else:
            buy_ex, sell_ex = "binance", "gate"
            buy_client, sell_client = binance, gate

        print("  open: concurrent market buy/sell")
        (buy_result, buy_ms), (sell_result, sell_ms) = await asyncio.gather(
            timed_order(f"open buy {buy_ex}", buy_client.create_market_buy(symbol, qty)),
            timed_order(f"open sell {sell_ex}", sell_client.create_market_sell(symbol, qty)),
        )
        print(f"  open summary: buy_ms={buy_ms:.1f} sell_ms={sell_ms:.1f} total≈{max(buy_ms, sell_ms):.1f}ms")

        if isinstance(buy_result, Exception) or isinstance(sell_result, Exception):
            print("  open failed on at least one leg; skip normal close to avoid compounding exposure")
            return

        print("  close: concurrent reduce-only reverse orders")
        close_sell_side = "LONG" if buy_ex == "binance" else None
        close_buy_side = "SHORT" if sell_ex == "binance" else None
        (close_sell_result, close_sell_ms), (close_buy_result, close_buy_ms) = await asyncio.gather(
            timed_order(
                f"close sell original-buy-leg {buy_ex}",
                buy_client.create_market_sell(symbol, qty, position_side=close_sell_side, reduce_only=True),
            ),
            timed_order(
                f"close buy original-sell-leg {sell_ex}",
                sell_client.create_market_buy(symbol, qty, position_side=close_buy_side, reduce_only=True),
            ),
        )
        print(
            f"  close summary: sell_ms={close_sell_ms:.1f} buy_ms={close_buy_ms:.1f} "
            f"total≈{max(close_sell_ms, close_buy_ms):.1f}ms"
        )
    finally:
        await binance.close()
        await gate.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Measure exchange/network/order latency")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--ws-connect", action="store_true", help="ccxt.pro init and balance timing, no orders")
    parser.add_argument("--live-order", metavar="SYMBOL", help="REAL market order probe symbol")
    parser.add_argument("--qty", type=float, default=0.0, help="Base-coin quantity for --live-order")
    parser.add_argument("--confirm-live-order", default="", help="Must be YES to submit real orders")
    parser.add_argument("--direction", choices=["buy-gate-sell-binance", "buy-binance-sell-gate"], default="buy-gate-sell-binance")
    return parser.parse_args()


async def async_main(args: argparse.Namespace) -> None:
    probes = [
        ("binance_fapi", "fapi.binance.com", "https://fapi.binance.com/fapi/v1/time"),
        ("binance_fstream", "fstream.binance.com", "https://fstream.binance.com"),
        ("gate_api", "api.gateio.ws", "https://api.gateio.ws/api/v4/futures/usdt/contracts/BTC_USDT"),
        ("gate_ws", "fx-ws.gateio.ws", "https://fx-ws.gateio.ws"),
    ]
    for name, host, url in probes:
        socket_probe(name, host, rounds=args.rounds)
        http_probe(name, url, rounds=args.rounds)
    if args.ws_connect:
        await ws_connect_probe()
    if args.live_order:
        if args.confirm_live_order != "YES" or args.qty <= 0:
            raise SystemExit("Refusing real orders: pass --qty > 0 and --confirm-live-order YES")
        await live_order_probe(args.live_order, args.qty, args.direction)


def main() -> int:
    args = parse_args()
    asyncio.run(async_main(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
