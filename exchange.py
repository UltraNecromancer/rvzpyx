# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
"""
跨所套利 — 交易所 API 封装
REST 仍用于市场信息、余额、杠杆；实盘开仓/平仓下单直接走交易所原生 WebSocket API。
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
import uuid
from decimal import Decimal, ROUND_DOWN
from typing import Any

from ccxt.base.decimal_to_precision import NO_PADDING, TRUNCATE, decimal_to_precision
import ccxt.pro as ccxt
import websockets

import config

logger = logging.getLogger("exchange")


class OrderNotFilled(RuntimeError):
    """IOC/保护价订单未成交；不等同于交易所错误。"""

    def __init__(self, exchange_id: str, ws_symbol: str, side: str, status: str, raw: dict):
        self.exchange_id = exchange_id
        self.ws_symbol = ws_symbol
        self.side = side
        self.status = status
        self.raw = raw
        result = raw.get("result") if isinstance(raw, dict) else {}
        price = (result or {}).get("price")
        orig_qty = (result or {}).get("origQty") or (result or {}).get("size")
        super().__init__(
            f"{exchange_id} {ws_symbol} {side} IOC未成交 status={status} "
            f"price={price} qty={orig_qty}"
        )


BINANCE_ORDER_WS = "wss://ws-fapi.binance.com/ws-fapi/v1"
GATE_FUTURES_WS = "wss://fx-ws.gateio.ws/v4/ws/usdt"


def _to_ccxt_symbol(ws_symbol: str) -> str:
    """将 WS 格式的 symbol (如 BTCUSDT) 转为 ccxt swap 格式 (BTC/USDT:USDT)。"""
    if ws_symbol.endswith("USDT"):
        base = ws_symbol[:-4]
        return f"{base}/USDT:USDT"
    return ws_symbol


def _to_gate_contract(ws_symbol: str) -> str:
    if ws_symbol.endswith("USDT"):
        return f"{ws_symbol[:-4]}_USDT"
    return ws_symbol.replace("/USDT:USDT", "_USDT")


def _hmac_hex(secret: str, payload: str, digestmod) -> str:
    return hmac.new(secret.encode(), payload.encode(), digestmod).hexdigest()


def _query_string(params: dict[str, Any]) -> str:
    return "&".join(f"{key}={params[key]}" for key in sorted(params))


def _short_id() -> str:
    return uuid.uuid4().hex[:24]


def _ms() -> float:
    return time.perf_counter() * 1000


class ExchangeClient:
    """交易所客户端 — 原生 WS 下单 + ccxt REST 辅助。"""

    def __init__(self, exchange_id: str, api_key: str = "", secret: str = ""):
        self.id = exchange_id
        self.api_key = api_key
        self.secret = secret
        self._markets_loaded = False
        self._balance_cache: dict = {}
        self._balance_task: asyncio.Task | None = None
        self._order_ws = None
        self._order_recv_task: asyncio.Task | None = None
        self._pending: dict[str, asyncio.Queue] = {}
        self._pending_gate_text: dict[str, asyncio.Queue] = {}
        self._send_lock = asyncio.Lock()
        self._connect_lock = asyncio.Lock()

        exchange_class = getattr(ccxt, exchange_id)
        opts: dict = {
            "apiKey": api_key,
            "secret": secret,
            "options": {
                "defaultType": "swap",
                "adjustForTimeDifference": True,
            },
            "enableRateLimit": True,
        }
        if config.PROXY:
            opts["httpProxy"] = config.PROXY
        self._client = exchange_class(opts)

    # ── 生命周期 ──────────────────────────────────────────

    async def load_markets(self):
        """加载合约市场信息（只需调用一次，REST）。"""
        if self._markets_loaded:
            return
        await self._client.load_markets()
        self._markets_loaded = True
        logger.info(f"[{self.id}] 市场信息已加载")

    async def close(self):
        """关闭客户端，释放连接。"""
        if self._balance_task:
            self._balance_task.cancel()
            self._balance_task = None
        if self._order_recv_task:
            self._order_recv_task.cancel()
            self._order_recv_task = None
        if self._order_ws:
            await self._order_ws.close()
            self._order_ws = None
        await self._client.close()

    async def _ensure_order_ws(self):
        if not self.api_key or not self.secret:
            raise RuntimeError(f"[{self.id}] API key/secret 未配置")
        if self._order_ws:
            return
        async with self._connect_lock:
            if self._order_ws:
                return
            kwargs = {"ping_interval": 20, "ping_timeout": 20}
            if config.PROXY:
                kwargs["proxy"] = config.PROXY
            url = BINANCE_ORDER_WS if self.id == "binance" else GATE_FUTURES_WS
            try:
                self._order_ws = await websockets.connect(url, **kwargs)
            except TypeError:
                kwargs.pop("proxy", None)
                self._order_ws = await websockets.connect(url, **kwargs)
            self._order_recv_task = asyncio.create_task(self._recv_loop())
            if self.id == "gate":
                await self._gate_login()
            logger.info(f"[{self.id}] 原生下单 WS 已连接")

    async def _recv_loop(self):
        try:
            async for raw in self._order_ws:
                try:
                    msg = json.loads(raw)
                except Exception:
                    logger.warning("[%s] 非 JSON WS 回包: %s", self.id, str(raw)[:200])
                    continue
                req_id = self._message_request_id(msg)
                queue = self._pending.get(req_id) if req_id else None
                if not queue and self.id == "gate":
                    queue = self._pending_gate_text.get(self._gate_message_text(msg))
                if not queue:
                    logger.debug("[%s] 无等待者 WS 回包: %s", self.id, msg)
                    continue
                await queue.put(msg)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[%s] 原生下单 WS 接收中断: %s", self.id, exc)
            self._order_ws = None
            for queue in self._pending.values():
                await queue.put({"_error": str(exc)})

    def _message_request_id(self, msg: dict) -> str:
        if self.id == "binance":
            return str(msg.get("id") or "")
        return str(
            msg.get("id")
            or msg.get("request_id")
            or (msg.get("payload") or {}).get("req_id")
            or ""
        )

    async def _request(self, req_id: str, request: dict, timeout: float | None = None) -> asyncio.Queue:
        await self._ensure_order_ws()
        queue: asyncio.Queue = asyncio.Queue()
        self._pending[req_id] = queue
        try:
            async with self._send_lock:
                await self._order_ws.send(json.dumps(request, separators=(",", ":")))
            return queue
        except Exception:
            self._pending.pop(req_id, None)
            raise

    async def _next_response(self, queue: asyncio.Queue, timeout: float) -> dict:
        msg = await asyncio.wait_for(queue.get(), timeout=timeout)
        if isinstance(msg, dict) and msg.get("_error"):
            raise RuntimeError(msg["_error"])
        return msg

    # ── 余额（后台缓存）──────────────────────────────────

    async def start_balance_watcher(self, interval_seconds: int = 600):
        """启动后台余额刷新。首次同步拉取，之后每 interval_seconds 刷新。"""
        if self._balance_task:
            return
        try:
            self._balance_cache = await self.fetch_balance()
            logger.info(f"[{self.id}] 余额已加载: USDT free={self._balance_cache.get('USDT', {}).get('free', 0):.0f}")
        except Exception as e:
            logger.warning(f"[{self.id}] 首次余额加载失败: {type(e).__name__}")

        async def _watch():
            while True:
                await asyncio.sleep(interval_seconds)
                try:
                    self._balance_cache = await self.fetch_balance()
                except Exception as e:
                    logger.warning(f"[{self.id}] 余额刷新失败: {type(e).__name__}")

        self._balance_task = asyncio.create_task(_watch())
        logger.info(f"[{self.id}] 余额后台刷新已启动 (每 {interval_seconds}s)")

    def get_balance(self) -> dict:
        """返回缓存的余额（非阻塞）。可能为空 dict。"""
        return self._balance_cache

    def get_min_amount(self, ws_symbol: str) -> float:
        """返回该 symbol 的最小下单基础币数量，未加载市场则返回 0。"""
        symbol = _to_ccxt_symbol(ws_symbol)
        market = self._client.markets.get(symbol, {})
        min_amount = float(market.get("limits", {}).get("amount", {}).get("min", 0) or 0)
        contract_size = float(market.get("contractSize", 1) or 1)
        if self.id == "gate" and market.get("contract"):
            min_contracts = max(min_amount, 1.0)
            return min_contracts * contract_size
        return min_amount

    def _amount_to_precision_down(self, symbol: str, amount) -> float:
        """按交易所 amount 精度向下截断，禁止四舍五入放大下单数量。"""
        market = self._client.markets.get(symbol, {})
        precision = market.get("precision", {}).get("amount")
        if precision is None:
            return float(self._client.amount_to_precision(symbol, float(amount)))
        return float(decimal_to_precision(
            str(amount),
            TRUNCATE,
            precision,
            self._client.precisionMode,
            NO_PADDING,
        ))

    def _price_to_precision_text(self, symbol: str, price: float, side: str | None = None) -> str:
        """按交易所 price 精度格式化保护价。

        LIMIT IOC 保护单必须保持“可成交方向”的侵略性：
        - BUY 保护价若被精度处理向下压低，可能低于可接受价而不成交，所以向上补 1 tick。
        - SELL 保护价若被精度处理向上抬高，可能高于可接受价而不成交，所以向下补 1 tick。
        """
        raw = Decimal(str(float(price)))
        text = str(self._client.price_to_precision(symbol, float(price)))
        rounded = Decimal(text)
        side_upper = (side or "").upper()
        if side_upper not in {"BUY", "SELL"}:
            return text
        tick = Decimal("1").scaleb(rounded.as_tuple().exponent)
        if tick <= 0:
            return text
        if side_upper == "BUY" and rounded < raw:
            rounded += tick
        elif side_upper == "SELL" and rounded > raw:
            rounded -= tick
        return format(rounded.normalize(), "f")

    def _to_order_amount(self, symbol: str, base_amount: float) -> float:
        """将基础币数量转换为交易所下单 amount。Binance=基础币，Gate=合约张数。"""
        market = self._client.markets.get(symbol, {})
        order_amount = Decimal(str(base_amount))
        if self.id == "gate" and market.get("contract"):
            contract_size = Decimal(str(float(market.get("contractSize", 0) or 0)))
            if contract_size <= 0:
                raise ValueError(f"[{self.id}] {symbol} contractSize 无效")
            order_amount = Decimal(str(base_amount)) / contract_size
        return self._amount_to_precision_down(symbol, order_amount)

    def normalize_base_amount(self, ws_symbol: str, base_amount: float) -> float:
        """返回按交易所精度/合约张数截断后的基础币数量。"""
        symbol = _to_ccxt_symbol(ws_symbol)
        market = self._client.markets.get(symbol, {})
        order_amount = self._to_order_amount(symbol, base_amount)
        if self.id == "gate" and market.get("contract"):
            contract_size = Decimal(str(float(market.get("contractSize", 0) or 0)))
            if contract_size <= 0:
                raise ValueError(f"[{self.id}] {symbol} contractSize 无效")
            return float(Decimal(str(order_amount)) * contract_size)
        return order_amount

    # ── 原生 WS 下单 ───────────────────────────────────────

    async def create_market_buy(self, ws_symbol: str, amount: float,
                                position_side: str | None = None,
                                reduce_only: bool = False,
                                limit_price: float | None = None) -> dict:
        symbol = _to_ccxt_symbol(ws_symbol)
        await self._ensure_markets()
        order_amount = self._to_order_amount(symbol, amount)
        if self.id == "binance":
            return await self._binance_order(ws_symbol, "BUY", order_amount, position_side or "LONG", reduce_only, limit_price)
        return await self._gate_order(ws_symbol, abs(int(order_amount)), reduce_only, limit_price)

    async def create_market_sell(self, ws_symbol: str, amount: float,
                                 position_side: str | None = None,
                                 reduce_only: bool = False,
                                 limit_price: float | None = None) -> dict:
        symbol = _to_ccxt_symbol(ws_symbol)
        await self._ensure_markets()
        order_amount = self._to_order_amount(symbol, amount)
        if self.id == "binance":
            return await self._binance_order(ws_symbol, "SELL", order_amount, position_side or "SHORT", reduce_only, limit_price)
        return await self._gate_order(ws_symbol, -abs(int(order_amount)), reduce_only, limit_price)

    async def _binance_order(self, ws_symbol: str, side: str, quantity: float,
                             position_side: str, reduce_only: bool,
                             limit_price: float | None = None) -> dict:
        req_id = str(uuid.uuid4())
        quantity_text = self._format_decimal(quantity)
        params: dict[str, Any] = {
            "apiKey": self.api_key,
            "symbol": ws_symbol,
            "side": side,
            "type": "LIMIT" if limit_price and limit_price > 0 else "MARKET",
            "quantity": quantity_text,
            "positionSide": position_side,
            "timestamp": int(time.time() * 1000),
            "newOrderRespType": "RESULT",
        }
        if limit_price and limit_price > 0:
            params["price"] = self._price_to_precision_text(_to_ccxt_symbol(ws_symbol), limit_price, side)
            params["timeInForce"] = "IOC"
        # Binance USD-M hedge mode 平仓用正确 positionSide，实测 reduceOnly 可能返回 -1106。
        params["signature"] = _hmac_hex(self.secret, _query_string(params), hashlib.sha256)
        request = {"id": req_id, "method": "order.place", "params": params}
        start_ms = _ms()
        queue = await self._request(req_id, request, config.ORDER_TIMEOUT_SECONDS)
        try:
            resp = await self._next_response(queue, config.ORDER_TIMEOUT_SECONDS)
        finally:
            self._pending.pop(req_id, None)
        elapsed_ms = _ms() - start_ms
        status = int(resp.get("status", 0) or 0)
        if status and status >= 400:
            raise RuntimeError(f"Binance order error: {json.dumps(resp, ensure_ascii=False)[:800]}")
        result = resp.get("result") or {}
        executed_qty = float(result.get("executedQty", 0) or result.get("origQty", 0) or 0)
        avg_price = float(result.get("avgPrice", 0) or result.get("price", 0) or 0)
        cost = float(result.get("cumQuote", 0) or 0)
        if cost <= 0 and executed_qty > 0 and avg_price > 0:
            cost = executed_qty * avg_price
        if executed_qty <= 0:
            order_status = str(result.get("status") or "NO_FILL")
            raise OrderNotFilled("binance", ws_symbol, side, order_status, resp)
        if avg_price <= 0 or cost <= 0:
            raise RuntimeError(f"Binance order missing fill details: {json.dumps(resp, ensure_ascii=False)[:800]}")
        return {
            "filled": executed_qty,
            "raw_filled": executed_qty,
            "price": avg_price,
            "cost": cost,
            "raw_cost": cost,
            "symbol": _to_ccxt_symbol(ws_symbol),
            "exchange": "binance",
            "ack_ms": elapsed_ms,
            "filled_ms": elapsed_ms,
            "raw": resp,
        }

    async def _gate_login(self):
        req_id = _short_id()
        request = self._build_gate_api_request(req_id, "futures.login", {})
        queue = await self._request(req_id, request, config.ORDER_TIMEOUT_SECONDS)
        try:
            resp = await self._next_response(queue, config.ORDER_TIMEOUT_SECONDS)
        finally:
            self._pending.pop(req_id, None)
        if self._gate_is_error(resp):
            raise RuntimeError(f"Gate login error: {json.dumps(resp, ensure_ascii=False)[:800]}")

    async def _gate_order(self, ws_symbol: str, size_contracts: int, reduce_only: bool,
                          limit_price: float | None = None) -> dict:
        if size_contracts == 0:
            raise ValueError(f"[gate] {ws_symbol} 下单张数为 0")
        req_id = _short_id()
        text = "t-native-" + uuid.uuid4().hex[:12]
        price_text = self._price_to_precision_text(_to_ccxt_symbol(ws_symbol), limit_price) if limit_price and limit_price > 0 else "0"
        req_param: dict[str, Any] = {
            "contract": _to_gate_contract(ws_symbol),
            "settle": "usdt",
            "size": size_contracts,
            "price": price_text,
            "tif": "ioc",
            "text": text,
        }
        if reduce_only:
            req_param["reduce_only"] = True
        request = self._build_gate_api_request(req_id, "futures.order_place", req_param)
        start_ms = _ms()
        queue = await self._request(req_id, request, config.ORDER_TIMEOUT_SECONDS)
        self._pending_gate_text[text] = queue
        ack_resp = None
        final_resp = None
        ack_ms = None
        try:
            deadline = time.perf_counter() + config.ORDER_TIMEOUT_SECONDS
            while True:
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    break
                resp = await self._next_response(queue, remaining)
                if self._gate_is_error(resp):
                    raise RuntimeError(f"Gate order error: {json.dumps(resp, ensure_ascii=False)[:800]}")
                if self._gate_is_ack(resp):
                    if ack_resp is None:
                        ack_resp = resp
                        ack_ms = _ms() - start_ms
                    continue
                final_resp = resp
                break
        finally:
            self._pending.pop(req_id, None)
            self._pending_gate_text.pop(text, None)
        if final_resp is None:
            raise RuntimeError(f"Gate order final response missing after ack: {json.dumps(ack_resp, ensure_ascii=False)[:800]}")
        filled_ms = _ms() - start_ms
        return self._normalize_gate_order(final_resp, ws_symbol, size_contracts, ack_ms or filled_ms, filled_ms)

    def _build_gate_api_request(self, req_id: str, channel: str, req_param: dict[str, Any]) -> dict:
        ts = int(time.time())
        req_param_json = json.dumps(req_param, separators=(",", ":"))
        signature_payload = "\n".join(["api", channel, req_param_json, str(ts)])
        payload: dict[str, Any] = {
            "req_id": req_id,
            "timestamp": str(ts),
            "api_key": self.api_key,
            "signature": _hmac_hex(self.secret, signature_payload, hashlib.sha512),
            "req_param": req_param,
        }
        if channel == "futures.order_place":
            payload["req_header"] = {"X-Gate-Channel-Id": "native-live"}
        return {
            "id": req_id,
            "time": ts,
            "channel": channel,
            "event": "api",
            "payload": payload,
        }

    def _gate_result(self, resp: dict) -> dict:
        if isinstance(resp.get("result"), dict):
            return resp["result"]
        data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        if isinstance(data.get("result"), dict):
            return data["result"]
        return {}

    def _gate_is_ack(self, resp: dict) -> bool:
        result = self._gate_result(resp)
        if result.get("ack") is True:
            return True
        # Gate 有时返回 header.status=200 + data.result.req_param（请求回显），这不是成交详情。
        return isinstance(result.get("req_param"), dict) and not any(
            result.get(key) is not None
            for key in ("fill_size", "finish_size", "filled_size", "size", "order")
        )

    def _gate_message_text(self, resp: dict) -> str:
        result = self._gate_result(resp)
        payload = resp.get("payload") if isinstance(resp.get("payload"), dict) else {}
        req_param = result.get("req_param") if isinstance(result.get("req_param"), dict) else {}
        return str(
            result.get("text")
            or result.get("client_order_id")
            or req_param.get("text")
            or payload.get("text")
            or payload.get("client_order_id")
            or ""
        )

    def _gate_is_error(self, resp: dict) -> bool:
        if resp.get("error"):
            return True
        header = resp.get("header") if isinstance(resp.get("header"), dict) else {}
        if str(header.get("status", "")) and str(header.get("status")) != "200":
            return True
        result = self._gate_result(resp)
        if result.get("status") == "error":
            return True
        return False

    def _normalize_gate_order(self, resp: dict, ws_symbol: str, requested_contracts: int,
                              ack_ms: float, filled_ms: float | None) -> dict:
        symbol = _to_ccxt_symbol(ws_symbol)
        market = self._client.markets.get(symbol, {})
        contract_size = float(market.get("contractSize", 1) or 1)
        result = self._gate_result(resp)
        order = result.get("order") if isinstance(result.get("order"), dict) else result
        raw_size = abs(float(
            order.get("fill_size")
            or order.get("finish_size")
            or order.get("filled_size")
            or order.get("size")
            or 0
        ))
        if order.get("left") is not None and order.get("size") is not None and not any(
            order.get(key) is not None for key in ("fill_size", "finish_size", "filled_size")
        ):
            raw_size = abs(float(order.get("size", 0) or 0) - float(order.get("left", 0) or 0))
        filled = raw_size * contract_size
        avg_price = float(
            order.get("fill_price")
            or order.get("avg_deal_price")
            or order.get("finish_price")
            or order.get("price")
            or 0
        )
        cost = filled * avg_price if filled > 0 and avg_price > 0 else 0.0
        if filled <= 0:
            order_status = str(order.get("status") or order.get("finish_as") or "NO_FILL")
            raise OrderNotFilled("gate", ws_symbol, "ORDER", order_status, resp)
        if avg_price <= 0 or cost <= 0:
            raise RuntimeError(f"Gate order missing fill details: {json.dumps(resp, ensure_ascii=False)[:800]}")
        return {
            "filled": filled,
            "raw_filled": raw_size,
            "price": avg_price,
            "cost": cost,
            "raw_cost": cost,
            "symbol": symbol,
            "exchange": "gate",
            "ack_ms": ack_ms,
            "filled_ms": filled_ms,
            "raw": resp,
        }

    @staticmethod
    def _format_decimal(value: float) -> str:
        return format(Decimal(str(value)).normalize(), "f")

    # ── REST 查询 ──────────────────────────────────────────

    async def fetch_balance(self) -> dict:
        """REST 查询余额 → {"USDT": {"free": ..., "used": ..., "total": ...}}"""
        await self._ensure_markets()
        raw = await self._client.fetch_balance()
        parsed: dict[str, dict] = {}
        info = raw.get("info")
        if isinstance(info, dict):
            for coin, data in info.items():
                if isinstance(data, dict):
                    parsed[coin] = {
                        "free": float(data.get("free", 0) or 0),
                        "used": float(data.get("used", 0) or 0),
                        "total": float(data.get("total", 0) or 0),
                    }
        if not parsed:
            free = raw.get("free", {})
            used = raw.get("used", {})
            total = raw.get("total", {})
            for coin in ("USDT", "BTC", "ETH"):
                if coin in free:
                    parsed[coin] = {
                        "free": float(free.get(coin, 0) or 0),
                        "used": float(used.get(coin, 0) or 0),
                        "total": float(total.get(coin, 0) or 0),
                    }
        return parsed

    async def set_leverage(self, ws_symbol: str, leverage: int):
        """REST 设置合约杠杆倍数。"""
        symbol = _to_ccxt_symbol(ws_symbol)
        await self._ensure_markets()
        await self._client.set_leverage(leverage, symbol)
        logger.info(f"[{self.id}] {ws_symbol} 杠杆 → {leverage}x")

    async def _ensure_markets(self):
        if not self._markets_loaded:
            await self.load_markets()


# ── 工厂函数 ──────────────────────────────────────────────

async def create_clients() -> tuple[ExchangeClient, ExchangeClient]:
    """从 config 创建已配置的交易所客户端，返回 (binance, gate)。"""
    binance = ExchangeClient("binance", config.BINANCE_API_KEY, config.BINANCE_SECRET)
    gate = ExchangeClient("gate", config.GATE_API_KEY, config.GATE_SECRET)

    if config.BINANCE_API_KEY and config.GATE_API_KEY:
        await binance.load_markets()
        await gate.load_markets()
        await binance.set_leverage("BTCUSDT", config.LEVERAGE)
        await binance.start_balance_watcher(config.BALANCE_REFRESH_SECONDS)
        await gate.start_balance_watcher(config.BALANCE_REFRESH_SECONDS)
        await binance._ensure_order_ws()
        await gate._ensure_order_ws()
    return binance, gate
