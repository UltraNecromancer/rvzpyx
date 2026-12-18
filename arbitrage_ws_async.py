# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
"""
跨所套利 — 价差监控主程序 (WebSocket 异步版)
Binance + Gate.io USDT 永续合约 · 买一卖一

用法:
  python arbitrage_ws_async.py          # 监控模式（终端显示）
  python arbitrage_ws_async.py --quiet  # 静默模式（仅回调，给 trader 用）

接入实盘: 在 config.py 设置 SIGNAL_CALLBACK，信号自动推送
"""
import asyncio
import json
import math
import sys
import time
from collections import defaultdict
from datetime import datetime
from typing import Optional

import websockets
import aiohttp

import config

# ============ Windows 兼容 ============
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# ============ 全局状态 ============
orderbook: dict[str, dict] = defaultdict(lambda: {"binance": {}, "gate": {}})
lock = asyncio.Lock()
running = True
gate_ready = asyncio.Event()

stats = {"b_msg": 0, "g_msg": 0, "signals_fired": 0}
data_updated = asyncio.Event()  # 新数据到达时触发，驱动信号处理
updated_symbols: set[str] = set()
market_update_inflight: set[str] = set()
signal_inflight: set[str] = set()
spread_baselines: dict[tuple[str, str], dict] = {}
open_confirmations: dict[tuple[str, str], dict] = {}

# 寿命追踪
active_events: dict[str, tuple] = {}
completed_events: list[tuple] = []
lifetime_lock = asyncio.Lock()

# websockets 连接参数
_ws_kwargs = {
    "ping_interval": 20,
    "ping_timeout": 10,
    "close_timeout": 5,
    "max_size": 2 ** 22,
}
if config.PROXY:
    _ws_kwargs["proxy"] = config.PROXY


async def clear_exchange_books(exchange_id: str):
    """连接断开时清理该交易所旧盘口，避免重连窗口使用残留报价。"""
    async with lock:
        for ob in orderbook.values():
            ob[exchange_id] = {}


async def gate_keepalive(ws):
    """Gate 业务层心跳；协议层 ping 仍由 websockets 负责。"""
    while running:
        await asyncio.sleep(15)
        await ws.send(json.dumps({
            "time": int(time.time()),
            "channel": "futures.ping",
        }))


# ============ Gate 合约列表 ============
async def fetch_gate_contracts() -> list[str]:
    kw = {"timeout": aiohttp.ClientTimeout(total=15)}
    if config.PROXY:
        kw["proxy"] = config.PROXY
    async with aiohttp.ClientSession() as s:
        async with s.get(config.GATE_CONTRACTS_URL, **kw) as resp:
            data = await resp.json()
    return [c["name"] for c in data if c["name"].endswith("_USDT")]


# ============ Binance WebSocket ============
async def binance_stream():
    delay = 1
    while running:
        try:
            print("[B] 连接 Binance WS...", flush=True)
            async with websockets.connect(config.BINANCE_WS, **_ws_kwargs) as ws:
                print("[B] Binance WS 已连接 ✅", flush=True)
                delay = 1
                async for msg in ws:
                    if not running:
                        break
                    try:
                        data = json.loads(msg)
                        sym = data.get("s", "")
                        if sym.endswith("USDT"):
                            async with lock:
                                orderbook[sym]["binance"] = {
                                    "bid": float(data["b"]),
                                    "bid_qty": float(data["B"]),
                                    "ask": float(data["a"]),
                                    "ask_qty": float(data["A"]),
                                    "ts": time.time(),
                                }
                                updated_symbols.add(sym)
                                data_updated.set()
                            stats["b_msg"] += 1
                    except (json.JSONDecodeError, KeyError, ValueError):
                        pass
        except asyncio.CancelledError:
            break
        except Exception as e:
            if not running:
                break
            await clear_exchange_books("binance")
            data_updated.set()
            print(f"[B] 断开: {type(e).__name__}，已清理 Binance 旧盘口，{delay}s 后重连...", flush=True)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


# ============ Gate WebSocket ============
async def gate_stream():
    delay = 1
    while running:
        try:
            contracts = await fetch_gate_contracts()
            print(f"[G] 合约列表: {len(contracts)} 个，连接 WS...", flush=True)

            async with websockets.connect(config.GATE_WS, **_ws_kwargs) as ws:
                print("[G] Gate WS 已连接 ✅", flush=True)
                keepalive_task = asyncio.create_task(gate_keepalive(ws))
                try:
                    CHUNK = 200
                    for i in range(0, len(contracts), CHUNK):
                        chunk = contracts[i : i + CHUNK]
                        await ws.send(json.dumps({
                            "time": int(time.time()),
                            "channel": "futures.book_ticker",
                            "event": "subscribe",
                            "payload": chunk,
                        }))
                        await asyncio.sleep(0.01)

                    print(f"[G] 已订阅 {len(contracts)} 个合约", flush=True)
                    delay = 1
                    gate_ready.set()

                    async for msg in ws:
                        if not running:
                            break
                        try:
                            data = json.loads(msg)
                            if (data.get("channel") == "futures.book_ticker"
                                    and data.get("event") == "update"):
                                result = data["result"]
                                name = result.get("s", "")
                                if name.endswith("_USDT"):
                                    sym = name.replace("_USDT", "USDT")
                                    bid = float(result.get("b", 0) or 0)
                                    ask = float(result.get("a", 0) or 0)
                                    if bid > 0 and ask > 0:
                                        async with lock:
                                            orderbook[sym]["gate"] = {
                                                "bid": bid,
                                                "bid_qty": float(result.get("B", 0) or 0),
                                                "ask": ask,
                                                "ask_qty": float(result.get("A", 0) or 0),
                                                "ts": time.time(),
                                            }
                                            updated_symbols.add(sym)
                                            data_updated.set()
                                        stats["g_msg"] += 1
                        except (json.JSONDecodeError, KeyError, ValueError):
                            pass
                finally:
                    keepalive_task.cancel()
                    try:
                        await keepalive_task
                    except asyncio.CancelledError:
                        pass
        except asyncio.CancelledError:
            break
        except Exception as e:
            if not running:
                break
            gate_ready.clear()
            await clear_exchange_books("gate")
            data_updated.set()
            print(f"[G] 断开: {type(e).__name__}: {e}，{delay}s 后重连...", flush=True)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


async def notify_market_updates(symbols: set[str]):
    """通知 trader 有盘口更新，用于事件驱动平仓；下单 I/O 不阻塞主循环。"""
    callback = config.MARKET_UPDATE_CALLBACK
    if not callback or not symbols:
        return

    async with lock:
        if config.OPEN_POSITIONS_CALLBACK:
            open_symbols = set(config.OPEN_POSITIONS_CALLBACK())
            symbols = symbols & open_symbols
        candidates = [sym for sym in symbols if sym in orderbook and sym not in market_update_inflight]
        for sym in candidates:
            market_update_inflight.add(sym)
        snapshots = {
            sym: {
                "binance": dict(orderbook[sym].get("binance") or {}),
                "gate": dict(orderbook[sym].get("gate") or {}),
            }
            for sym in candidates
        }

    async def _run_callback(sym: str, snapshot: dict):
        try:
            await callback(sym, snapshot)
        except Exception as e:
            print(f"[市场更新回调异常] {sym}: {e}", flush=True)
        finally:
            market_update_inflight.discard(sym)

    for sym, ob in snapshots.items():
        asyncio.create_task(_run_callback(sym, ob))


# ============ 信号生成（含过滤） ============
TOTAL_FEE = config.BINANCE_TAKER_FEE + config.GATE_TAKER_FEE  # 双边总费率


def update_spread_baseline(sym: str, direction: str, spread: float, now: float) -> dict:
    """递推更新 symbol+方向的价差 EMA 基线，不保存历史 tick。"""
    key = (sym, direction)
    state = spread_baselines.get(key)
    stale_seconds = getattr(config, "SPREAD_BASELINE_STALE_SECONDS", 900.0)
    if not state or now - float(state.get("last_update_ts", 0) or 0) > stale_seconds:
        state = {
            "ema_spread": spread,
            "ema_abs_dev": 0.0,
            "last_update_ts": now,
            "samples": 1,
        }
        spread_baselines[key] = state
        return state

    last_update_ts = float(state.get("last_update_ts", now) or now)
    dt = max(now - last_update_ts, 0.001)
    tau = max(float(getattr(config, "SPREAD_BASELINE_TAU_SECONDS", 300.0) or 300.0), 1.0)
    alpha = 1 - math.exp(-dt / tau)
    old_ema = float(state.get("ema_spread", spread) or spread)
    old_dev = float(state.get("ema_abs_dev", 0.0) or 0.0)
    abs_dev = abs(spread - old_ema)
    state["ema_spread"] = old_ema + alpha * (spread - old_ema)
    state["ema_abs_dev"] = old_dev + alpha * (abs_dev - old_dev)
    state["last_update_ts"] = now
    state["samples"] = int(state.get("samples", 0) or 0) + 1
    return state


def baseline_filter_fields(sym: str, direction: str, spread: float, now: float) -> dict | None:
    """返回可写入 signal 的基线字段；None 表示基线过滤未通过。"""
    state = update_spread_baseline(sym, direction, spread, now)
    samples = int(state.get("samples", 0) or 0)
    warmup = int(getattr(config, "SPREAD_BASELINE_WARMUP_SAMPLES", 60) or 0)
    ema_spread = float(state.get("ema_spread", 0.0) or 0.0)
    ema_abs_dev = float(state.get("ema_abs_dev", 0.0) or 0.0)
    min_edge = float(getattr(config, "SPREAD_BASELINE_MIN_EDGE_PCT", 0.2) or 0.0)
    dev_mult = float(getattr(config, "SPREAD_BASELINE_DEV_MULT", 3.0) or 0.0)
    required_edge = max(min_edge, dev_mult * ema_abs_dev)
    edge = spread - ema_spread
    if samples < warmup or edge < required_edge:
        return None
    close_targets = calc_close_targets(ema_spread, edge, spread)
    return {
        "entry_baseline_spread_pct": round(ema_spread, 4),
        "entry_baseline_abs_dev_pct": round(ema_abs_dev, 4),
        "entry_baseline_edge_pct": round(edge, 4),
        "entry_baseline_required_edge_pct": round(required_edge, 4),
        **{k: v for k, v in close_targets.items() if k.startswith("entry_")},
        "entry_baseline_samples": samples,
    }


def calc_close_targets(ema_spread: float, edge: float, entry_spread: float) -> dict:
    """拆分计算平仓目标，保留回归目标、费用安全目标和最终触发目标。"""
    reversion_target = ema_spread + edge * config.CLOSE_SPREAD_RETRACE_RATIO
    round_trip_fee_pct = (config.BINANCE_TAKER_FEE + config.GATE_TAKER_FEE) * 2 * 100
    min_buffer_pct = float(getattr(config, "CLOSE_MIN_NET_PROFIT_BUFFER_PCT", 0.0) or 0.0)
    fee_safe_target = entry_spread - round_trip_fee_pct - min_buffer_pct
    trigger_target = max(0.0, min(reversion_target, fee_safe_target))
    return {
        "entry_reversion_target_spread_pct": round(reversion_target, 4),
        "entry_fee_safe_target_spread_pct": round(fee_safe_target, 4),
        "entry_close_target_spread_pct": round(trigger_target, 4),
        "reversion_target_spread_pct": reversion_target,
        "fee_safe_target_spread_pct": fee_safe_target,
        "trigger_target_spread_pct": trigger_target,
    }


def calc_close_target_spread(ema_spread: float, edge: float, entry_spread: float) -> float:
    """兼容旧调用：返回最终触发目标。"""
    return calc_close_targets(ema_spread, edge, entry_spread)["trigger_target_spread_pct"]


def make_signal(sym: str, spread: float, direction: str,
                buy_ex: str, sell_ex: str,
                buy_price: float, sell_price: float,
                buy_qty: float, sell_qty: float, ts: float,
                buy_tick_ts: float, sell_tick_ts: float,
                baseline_fields: dict) -> dict:
    """构建标准信号字典。"""
    max_qty = min(buy_qty, sell_qty) if buy_qty > 0 and sell_qty > 0 else 0
    notional = max_qty * min(buy_price, sell_price) if max_qty > 0 else 0
    latest_tick_ts = max(buy_tick_ts, sell_tick_ts)
    return {
        "symbol": sym,
        "spread_pct": round(spread, 4),
        "net_spread_pct": round(spread - TOTAL_FEE * 100, 4),
        "direction": direction,
        "buy_exchange": buy_ex,
        "sell_exchange": sell_ex,
        "buy_price": buy_price,
        "sell_price": sell_price,
        "buy_qty": buy_qty,
        "sell_qty": sell_qty,
        "buy_tick_ts": buy_tick_ts,
        "sell_tick_ts": sell_tick_ts,
        "latest_tick_ts": latest_tick_ts,
        "signal_delay_ms": (ts - latest_tick_ts) * 1000 if latest_tick_ts > 0 else None,
        "max_qty": max_qty,
        "notional_usd": notional,
        "timestamp": ts,
        **baseline_fields,
    }


def _format_open_confirmation_log(signal: dict, count: int, required_ticks: int, confirmed: bool) -> str:
    status = "通过" if confirmed else "待确认"
    return (
        f"🟠 开仓信号{status} {signal['symbol']} {signal['direction']} "
        f"{count}/{required_ticks} "
        f"价差={signal.get('spread_pct', 0):+.3f}% "
        f"EMA={signal.get('entry_baseline_spread_pct', 0):+.3f}% "
        f"偏离={signal.get('entry_baseline_edge_pct', 0):+.3f}% "
        f"要求={signal.get('entry_baseline_required_edge_pct', 0):+.3f}% "
        f"净估={signal.get('net_spread_pct', 0):+.3f}%"
    )


def confirm_open_signal(signal: dict, now: float) -> bool:
    """同一 symbol+方向 连续满足配置次数后，才允许推送开仓信号。

    推进条件：至少有一边报价时间戳更新（避免同一条旧数据反复计数），
    且未更新的那边报价不能太陈旧（MAX_QUOTE_STALE_SECONDS），
    防止单边 WS 卡死时用过期报价刷满确认次数。
    """
    required_ticks = int(getattr(config, "OPEN_CONFIRM_TICKS", 1) or 1)
    if required_ticks <= 1:
        return True

    max_stale = float(getattr(config, "MAX_QUOTE_STALE_SECONDS", 2.0) or 2.0)
    key = (signal["symbol"], signal["direction"])
    buy_tick_ts = float(signal.get("buy_tick_ts", 0) or now)
    sell_tick_ts = float(signal.get("sell_tick_ts", 0) or now)
    state = open_confirmations.get(key)
    if not state:
        count = 1
        open_confirmations[key] = {
            "count": count,
            "last_seen_ts": now,
            "last_buy_tick_ts": buy_tick_ts,
            "last_sell_tick_ts": sell_tick_ts,
            "last_spread_pct": signal.get("spread_pct"),
            "last_net_spread_pct": signal.get("net_spread_pct"),
        }
        print(_format_open_confirmation_log(signal, count, required_ticks, confirmed=False), flush=True)
        return False

    last_buy_tick_ts = float(state.get("last_buy_tick_ts", 0) or 0)
    last_sell_tick_ts = float(state.get("last_sell_tick_ts", 0) or 0)

    # 至少有一边报价时间戳推进，且未推进的那边不能太旧
    buy_refreshed = buy_tick_ts > last_buy_tick_ts
    sell_refreshed = sell_tick_ts > last_sell_tick_ts
    if not (buy_refreshed or sell_refreshed):
        state["last_seen_ts"] = now
        return False

    buy_stale = (now - buy_tick_ts) > max_stale
    sell_stale = (now - sell_tick_ts) > max_stale
    if (not buy_refreshed and buy_stale) or (not sell_refreshed and sell_stale):
        state["last_seen_ts"] = now
        return False

    state["count"] = int(state.get("count", 0) or 0) + 1
    state["last_seen_ts"] = now
    state["last_buy_tick_ts"] = buy_tick_ts
    state["last_sell_tick_ts"] = sell_tick_ts
    state["last_spread_pct"] = signal.get("spread_pct")
    state["last_net_spread_pct"] = signal.get("net_spread_pct")
    confirmed = state["count"] >= required_ticks
    print(_format_open_confirmation_log(signal, state["count"], required_ticks, confirmed=confirmed), flush=True)
    if confirmed:
        signal["open_confirm_ticks"] = state["count"]
        open_confirmations.pop(key, None)
        return True
    return False


def clear_open_confirmations_for_symbol(sym: str):
    """当前 symbol 没有可执行信号时，清理两方向待确认状态。"""
    open_confirmations.pop((sym, "买Gate卖BN"), None)
    open_confirmations.pop((sym, "买BN卖Gate"), None)


async def calc_signals(symbols: Optional[set[str]] = None, confirm: bool = False) -> list[dict]:
    """
    计算满足条件的套利信号。
    symbols=None 时全量扫描；传入 updated_symbols 时只增量计算本轮更新币对。
    过滤链: 价差% > 手续费率 > 最小数量 > 最小名义价值
    """
    signals = []
    now = time.time()

    if config.CAN_OPEN_POSITION_CALLBACK and not config.CAN_OPEN_POSITION_CALLBACK():
        return signals

    async with lock:
        if symbols is None:
            items = list(orderbook.items())
        else:
            items = [(sym, orderbook[sym]) for sym in symbols if sym in orderbook]

    if config.OPEN_POSITIONS_CALLBACK:
        open_symbols = set(config.OPEN_POSITIONS_CALLBACK())
    else:
        open_symbols = set()
    open_symbol_blacklist = set(getattr(config, "OPEN_SYMBOL_BLACKLIST", set()) or set())

    for sym, ob in items:
        if sym in open_symbol_blacklist:
            if confirm:
                clear_open_confirmations_for_symbol(sym)
            continue
        if sym in open_symbols:
            if confirm:
                clear_open_confirmations_for_symbol(sym)
            continue
        b = ob.get("binance")
        g = ob.get("gate")
        if not b or not g:
            if confirm:
                clear_open_confirmations_for_symbol(sym)
            continue
        # 情况1：Binance bid > Gate ask → 在Gate买、Binance卖
        s1 = ((b["bid"] - g["ask"]) / g["ask"] * 100) if g["ask"] > 0 and b["bid"] > 0 else 0
        # 情况2：Gate bid > Binance ask → 在Binance买、Gate卖
        s2 = ((g["bid"] - b["ask"]) / b["ask"] * 100) if b["ask"] > 0 and g["bid"] > 0 else 0

        s1_baseline = baseline_filter_fields(sym, "买Gate卖BN", s1, now) if s1 > 0 else None
        s2_baseline = baseline_filter_fields(sym, "买BN卖Gate", s2, now) if s2 > 0 else None

        best = max(s1, s2)
        if best < config.MIN_SPREAD_PCT:
            if confirm:
                clear_open_confirmations_for_symbol(sym)
            continue

        if s1 >= s2:
            direction = "买Gate卖BN"
            baseline_fields = s1_baseline
            buy_ex, sell_ex = "gate", "binance"
            buy_price, sell_price = g["ask"], b["bid"]
            buy_qty, sell_qty = g.get("ask_qty", 0), b.get("bid_qty", 0)
            buy_tick_ts, sell_tick_ts = g.get("ts", 0), b.get("ts", 0)
        else:
            direction = "买BN卖Gate"
            baseline_fields = s2_baseline
            buy_ex, sell_ex = "binance", "gate"
            buy_price, sell_price = b["ask"], g["bid"]
            buy_qty, sell_qty = b.get("ask_qty", 0), g.get("bid_qty", 0)
            buy_tick_ts, sell_tick_ts = b.get("ts", 0), g.get("ts", 0)

        if baseline_fields is None:
            if confirm:
                clear_open_confirmations_for_symbol(sym)
            continue

        max_qty = min(buy_qty, sell_qty) if buy_qty > 0 and sell_qty > 0 else 0

        # ---- 过滤链 ----
        # ① 手续费覆盖过滤：当前毛价差至少覆盖双边开仓手续费；主要开仓阈值由 EMA 偏离控制
        if best <= TOTAL_FEE * 100:
            if confirm:
                clear_open_confirmations_for_symbol(sym)
            continue

        # ② 最小数量过滤
        if config.MIN_QTY_TOKENS > 0 and max_qty < config.MIN_QTY_TOKENS:
            if confirm:
                clear_open_confirmations_for_symbol(sym)
            continue

        # ③ 名义价值过滤
        notional = max_qty * min(buy_price, sell_price) if max_qty > 0 else 0
        if notional < config.MIN_NOTIONAL_USD:
            if confirm:
                clear_open_confirmations_for_symbol(sym)
            continue

        signal = make_signal(sym, best, direction,
                           buy_ex, sell_ex, buy_price, sell_price,
                           buy_qty, sell_qty, now,
                           buy_tick_ts, sell_tick_ts,
                           baseline_fields)
        if confirm and not confirm_open_signal(signal, now):
            continue
        signals.append(signal)

    signals.sort(key=lambda x: x["net_spread_pct"], reverse=True)
    return signals


# ============ 寿命追踪 ============
async def update_lifetime_events(signals: list[dict]):
    now = time.time()
    current_set = {}
    for s in signals:
        current_set[s["symbol"]] = (s["direction"], now, s["spread_pct"], s["max_qty"])

    async with lifetime_lock:
        ended = []
        for sym, (old_dir, start, max_sp, max_q) in list(active_events.items()):
            cur = current_set.get(sym)
            if cur is None or cur[0] != old_dir:
                lifetime_ms = (now - start) * 1000
                ended.append(sym)
                completed_events.append((sym, old_dir, start, now, lifetime_ms, max_sp, max_q))
            else:
                cur_sp, cur_q = cur[2], cur[3]
                active_events[sym] = (old_dir, start, max(max_sp, cur_sp), max(max_q, cur_q))

        for sym in ended:
            del active_events[sym]

        for sym, (dir_key, ts, sp, qty) in current_set.items():
            if sym not in active_events:
                active_events[sym] = (dir_key, ts, sp, qty)

        if len(completed_events) > 2000:
            del completed_events[:-2000]


def get_lifetime_stats() -> dict:
    if not completed_events:
        return {"total": 0, "buckets": {}, "top10": []}
    lifetimes = [e[4] for e in completed_events]
    buckets = {"<100ms": 0, "100-500ms": 0, "0.5-1s": 0,
               "1-3s": 0, "3-10s": 0, ">10s": 0}
    for ms in lifetimes:
        if ms < 100: buckets["<100ms"] += 1
        elif ms < 500: buckets["100-500ms"] += 1
        elif ms < 1000: buckets["0.5-1s"] += 1
        elif ms < 3000: buckets["1-3s"] += 1
        elif ms < 10000: buckets["3-10s"] += 1
        else: buckets[">10s"] += 1
    avg = sum(lifetimes) / len(lifetimes)
    median = sorted(lifetimes)[len(lifetimes) // 2]
    top10 = sorted(completed_events, key=lambda x: x[4], reverse=True)[:10]
    return {"total": len(completed_events), "active": len(active_events),
            "avg_ms": avg, "median_ms": median, "buckets": buckets, "top10": top10}


# ============ 显示 / 信号处理 ============
async def display_loop(quiet: bool = False):
    if not quiet:
        print("\n⏳ 等待数据就绪...", flush=True)

    try:
        await asyncio.wait_for(gate_ready.wait(), timeout=30)
    except asyncio.TimeoutError:
        if not quiet:
            print("⚠️  Gate 连接超时，显示已有数据...", flush=True)

    await asyncio.sleep(1)  # 给首批数据一点积累时间
    last_report = time.time()
    last_display = 0.0

    while running:
        await data_updated.wait()
        async with lock:
            tick_symbols = set(updated_symbols)
            updated_symbols.clear()
            data_updated.clear()

        if not tick_symbols:
            continue

        signals = await calc_signals(tick_symbols, confirm=True)

        await notify_market_updates(tick_symbols)

        # 信号回调（给 trader 模块）：只处理本轮更新 symbol 的开仓信号
        if config.SIGNAL_CALLBACK and signals:
            for signal in signals:
                sym = signal["symbol"]
                if sym in signal_inflight:
                    continue
                signal_inflight.add(sym)

                async def _run_callback(signal: dict, sym: str):
                    try:
                        await config.SIGNAL_CALLBACK(signal)
                        stats["signals_fired"] += 1
                    except Exception as e:
                        print(f"[回调异常] {e}", flush=True)
                    finally:
                        signal_inflight.discard(sym)

                asyncio.create_task(_run_callback(signal, sym))

        # ---- 终端显示 / 寿命统计（非静默模式，低频全量扫描）----
        if not quiet and time.time() - last_display >= config.DISPLAY_INTERVAL:
            display_signals = await calc_signals()
            await update_lifetime_events(display_signals)
            last_display = time.time()
            now_str = datetime.now().strftime("%H:%M:%S")
            now_ts = time.time()
            b_stat = "✅" if stats["b_msg"] > 0 else "⏳"
            g_stat = "✅" if stats["g_msg"] > 0 else "⏳"

            print(f"\n{'─'*110}")
            print(f"  {now_str} │ B:{b_stat} {stats['b_msg']:,}条  G:{g_stat} {stats['g_msg']:,}条 "
                  f"│ 币对:{len(orderbook)} │ 过滤:价差>0.1% | 净利>0")
            print(f"{'─'*110}")

            if display_signals:
                header = (f"  {'币对':<12} {'毛价差%':>7}  {'净利%':>7}  {'方向':>10}  "
                          f"{'路径':>42}  {'数量(币数)':>14}  {'名义$':>8}")
                print(header)
                for s in display_signals[:config.TOP_N]:
                    print(f"  {s['symbol']:<12} {s['spread_pct']:>6.2f}% {s['net_spread_pct']:>6.2f}% "
                          f"{s['direction']:>10}  "
                          f"{s['buy_exchange'][0].upper()}:{s['buy_price']:.6f} → "
                          f"{s['sell_exchange'][0].upper()}:{s['sell_price']:.6f}   "
                          f"买:{s['max_qty']:>8.1f}  ${s['notional_usd']:>6.0f}")
                if len(display_signals) > config.TOP_N:
                    print(f"  ... 还有 {len(display_signals)-config.TOP_N} 个")
                print(f"  共 {len(display_signals)} 个可套利信号（过滤后）")
            else:
                print("  (暂无满足条件的信号)")

            # 寿命统计
            if now_ts - last_report >= config.LIFETIME_REPORT_INTERVAL:
                lt = get_lifetime_stats()
                if lt["total"] > 0:
                    print(f"\n  {'─'*90}")
                    print(f"  📊 寿命统计 ({config.LIFETIME_REPORT_INTERVAL}s, {lt['total']}事件)")
                    print(f"  活跃:{lt['active']} | 均:{lt['avg_ms']:.0f}ms | 中:{lt['median_ms']:.0f}ms")
                    parts = [f"{k}:{v}" for k, v in lt["buckets"].items() if v > 0]
                    print(f"  分布: {' | '.join(parts)}")
                    if lt["top10"]:
                        print(f"  Top10 最长存活:")
                        for i, (sym, dr, st, en, ms, mx_sp, mx_q) in enumerate(lt["top10"][:5], 1):
                            print(f"    {i}. {sym:<12} {ms:>7.0f}ms  {dr}  max {mx_sp:.2f}%  qty {mx_q:.0f}")
                last_report = now_ts


# ============ 主入口 ============
async def main(quiet: bool = False):
    global running

    print("=" * 55)
    print("  跨所套利 — 价差监控")
    print(f"  Binance vs Gate.io (USDT永续 L1)")
    print("=" * 55)
    print(f"  代理: {config.PROXY or '直连'}")
    print(f"  手续费: {TOTAL_FEE*100:.2f}% | 最小名义价值: ${config.MIN_NOTIONAL_USD}")
    print(f"  刷新: {config.DISPLAY_INTERVAL}s | 最低价差: {config.MIN_SPREAD_PCT}%")
    if config.SIGNAL_CALLBACK:
        print(f"  🔗 信号回调: 已注册")
    if quiet:
        print(f"  🤫 静默模式（仅回调）")

    try:
        await asyncio.gather(
            binance_stream(),
            gate_stream(),
            display_loop(quiet=quiet),
        )
    except KeyboardInterrupt:
        print("\n⏹ 用户中断")
    except Exception as e:
        print(f"\n❌ {type(e).__name__}: {e}")
    finally:
        running = False
        print("已退出")


if __name__ == "__main__":
    quiet = "--quiet" in sys.argv
    try:
        asyncio.run(main(quiet=quiet))
    except KeyboardInterrupt:
        print("\n⏹ 已退出")
