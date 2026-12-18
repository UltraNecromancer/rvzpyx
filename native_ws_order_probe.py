#!/usr/bin/env python
# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
"""Native WebSocket order latency probe for Binance USD-M and Gate USDT futures.

Default is safe: prints help unless --confirm-live-order YES is passed.
This bypasses ccxt.pro order helpers and sends native WS order messages directly.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import time
import uuid
from decimal import Decimal, ROUND_DOWN
from typing import Any

import websockets

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

BINANCE_WS_API = "wss://ws-fapi.binance.com/ws-fapi/v1"
GATE_FUTURES_WS = "wss://fx-ws.gateio.ws/v4/ws/usdt"


def ms() -> float:
    return time.perf_counter() * 1000


def hmac_hex(secret: str, payload: str, digestmod) -> str:
    return hmac.new(secret.encode(), payload.encode(), digestmod).hexdigest()


def query_string(params: dict[str, Any]) -> str:
    return "&".join(f"{k}={params[k]}" for k in sorted(params))


def short_id() -> str:
    return uuid.uuid4().hex[:24]


def gate_contracts_from_base(symbol: str, base_qty: str, contract_size: str) -> int:
    contracts = Decimal(str(base_qty)) / Decimal(str(contract_size))
    return int(contracts.to_integral_value(rounding=ROUND_DOWN))


async def recv_matching(ws, predicate, timeout: float = 10.0) -> dict:
    deadline = time.perf_counter() + timeout
    while True:
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            raise TimeoutError("timed out waiting for matching WS response")
        raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
        msg = json.loads(raw)
        print("recv", json.dumps(msg, ensure_ascii=False)[:800], flush=True)
        if predicate(msg):
            return msg


async def binance_order(
    ws,
    api_key: str,
    secret: str,
    symbol: str,
    side: str,
    qty: str,
    position_side: str,
    reduce_only: bool = False,
) -> tuple[dict, float]:
    request_id = str(uuid.uuid4())
    params: dict[str, Any] = {
        "apiKey": api_key,
        "symbol": symbol,
        "side": side.upper(),
        "type": "MARKET",
        "quantity": qty,
        "positionSide": position_side,
        "timestamp": int(time.time() * 1000),
        "newOrderRespType": "RESULT",
    }
    if reduce_only:
        # Binance hedge mode often rejects reduceOnly; keep omitted by default.
        params["reduceOnly"] = "true"
    params["signature"] = hmac_hex(secret, query_string(params), hashlib.sha256)
    req = {"id": request_id, "method": "order.place", "params": params}
    start = ms()
    await ws.send(json.dumps(req, separators=(",", ":")))
    resp = await recv_matching(ws, lambda m: str(m.get("id")) == request_id)
    return resp, ms() - start


async def gate_api_call(ws, api_key: str, secret: str, channel: str, req_param: dict[str, Any]) -> tuple[dict, float]:
    req_id = short_id()
    ts = int(time.time())
    req_param_json = json.dumps(req_param, separators=(",", ":"))
    signature_payload = "\n".join(["api", channel, req_param_json, str(ts)])
    signature = hmac_hex(secret, signature_payload, hashlib.sha512)
    payload: dict[str, Any] = {
        "req_id": req_id,
        "timestamp": str(ts),
        "api_key": api_key,
        "signature": signature,
        "req_param": req_param,
    }
    if channel == "futures.order_place":
        payload["req_header"] = {"X-Gate-Channel-Id": "native-probe"}
    req = {
        "id": req_id,
        "time": ts,
        "channel": channel,
        "event": "api",
        "payload": payload,
    }
    start = ms()
    await ws.send(json.dumps(req, separators=(",", ":")))
    resp = await recv_matching(
        ws,
        lambda m: str(m.get("id")) == req_id
        or str(m.get("request_id")) == req_id
        or str((m.get("payload") or {}).get("req_id")) == req_id,
    )
    return resp, ms() - start


async def gate_login(ws, api_key: str, secret: str) -> tuple[dict, float]:
    return await gate_api_call(ws, api_key, secret, "futures.login", {})


async def gate_order(
    ws,
    api_key: str,
    secret: str,
    symbol: str,
    size_contracts: int,
    reduce_only: bool = False,
) -> tuple[dict, float]:
    req_param: dict[str, Any] = {
        "contract": symbol.replace("USDT", "_USDT"),
        "settle": "usdt",
        "size": size_contracts,
        "price": "0",
        "tif": "ioc",
        "text": "t-native-probe-" + str(uuid.uuid4())[:12],
    }
    if reduce_only:
        req_param["reduce_only"] = True
    return await gate_api_call(ws, api_key, secret, "futures.order_place", req_param)


async def run_probe(args: argparse.Namespace) -> None:
    binance_key = os.getenv("BINANCE_API_KEY", "")
    binance_secret = os.getenv("BINANCE_SECRET", "")
    gate_key = os.getenv("GATE_API_KEY", "")
    gate_secret = os.getenv("GATE_SECRET", "")
    if not all([binance_key, binance_secret, gate_key, gate_secret]):
        raise SystemExit("Missing API keys in env/.env")

    gate_contracts = gate_contracts_from_base(args.symbol, args.qty, args.gate_contract_size)
    if gate_contracts <= 0:
        raise SystemExit("Gate contract size/qty results in 0 contracts")

    print(f"symbol={args.symbol} base_qty={args.qty} gate_contracts={gate_contracts} direction={args.direction}")
    async with websockets.connect(BINANCE_WS_API, ping_interval=20, ping_timeout=20) as bws, \
            websockets.connect(GATE_FUTURES_WS, ping_interval=20, ping_timeout=20) as gws:
        print("connected native WS")
        gate_login_resp, gate_login_ms = await gate_login(gws, gate_key, gate_secret)
        print(f"gate login={gate_login_ms:.1f}ms {json.dumps(gate_login_resp, ensure_ascii=False)[:800]}")
        if args.direction == "buy-gate-sell-binance":
            print("open: buy Gate, sell Binance")
            (gate_open, gate_open_ms), (binance_open, binance_open_ms) = await asyncio.gather(
                gate_order(gws, gate_key, gate_secret, args.symbol, gate_contracts),
                binance_order(bws, binance_key, binance_secret, args.symbol, "SELL", args.qty, "SHORT"),
            )
            print(f"open gate_buy={gate_open_ms:.1f}ms binance_sell={binance_open_ms:.1f}ms total≈{max(gate_open_ms, binance_open_ms):.1f}ms")
            print("gate open", json.dumps(gate_open, ensure_ascii=False)[:1200])
            print("binance open", json.dumps(binance_open, ensure_ascii=False)[:1200])
            print("close: sell Gate reduce-only, buy Binance SHORT")
            (gate_close, gate_close_ms), (binance_close, binance_close_ms) = await asyncio.gather(
                gate_order(gws, gate_key, gate_secret, args.symbol, -gate_contracts, reduce_only=True),
                binance_order(bws, binance_key, binance_secret, args.symbol, "BUY", args.qty, "SHORT"),
            )
            print(f"close gate_sell={gate_close_ms:.1f}ms binance_buy={binance_close_ms:.1f}ms total≈{max(gate_close_ms, binance_close_ms):.1f}ms")
            print("gate close", json.dumps(gate_close, ensure_ascii=False)[:1200])
            print("binance close", json.dumps(binance_close, ensure_ascii=False)[:1200])
        else:
            print("open: buy Binance, sell Gate")
            (binance_open, binance_open_ms), (gate_open, gate_open_ms) = await asyncio.gather(
                binance_order(bws, binance_key, binance_secret, args.symbol, "BUY", args.qty, "LONG"),
                gate_order(gws, gate_key, gate_secret, args.symbol, -gate_contracts),
            )
            print(f"open binance_buy={binance_open_ms:.1f}ms gate_sell={gate_open_ms:.1f}ms total≈{max(binance_open_ms, gate_open_ms):.1f}ms")
            print("binance open", json.dumps(binance_open, ensure_ascii=False)[:1200])
            print("gate open", json.dumps(gate_open, ensure_ascii=False)[:1200])
            print("close: sell Binance LONG, buy Gate reduce-only")
            (binance_close, binance_close_ms), (gate_close, gate_close_ms) = await asyncio.gather(
                binance_order(bws, binance_key, binance_secret, args.symbol, "SELL", args.qty, "LONG"),
                gate_order(gws, gate_key, gate_secret, args.symbol, gate_contracts, reduce_only=True),
            )
            print(f"close binance_sell={binance_close_ms:.1f}ms gate_buy={gate_close_ms:.1f}ms total≈{max(binance_close_ms, gate_close_ms):.1f}ms")
            print("binance close", json.dumps(binance_close, ensure_ascii=False)[:1200])
            print("gate close", json.dumps(gate_close, ensure_ascii=False)[:1200])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Native WS real order latency probe")
    parser.add_argument("--symbol", required=True, help="WS symbol, e.g. MOVEUSDT")
    parser.add_argument("--qty", required=True, help="base quantity as string, e.g. 1317.5")
    parser.add_argument("--gate-contract-size", default="1", help="Gate contractSize in base coin; MOVE=1, SPCX=0.01")
    parser.add_argument("--direction", choices=["buy-gate-sell-binance", "buy-binance-sell-gate"], default="buy-gate-sell-binance")
    parser.add_argument("--confirm-live-order", default="", help="must be YES")
    args = parser.parse_args()
    if args.confirm_live_order != "YES":
        raise SystemExit("Refusing real native WS orders: pass --confirm-live-order YES")
    return args


def main() -> int:
    args = parse_args()
    asyncio.run(run_probe(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
