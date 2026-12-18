# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
"""
跨所套利 — 实盘引擎

从 arbitrage_ws_async.py 接收套利信号，经风控校验后自动下单。

用法:
    python trader.py              # 模拟模式（只打印不下单）
    python trader.py --live       # 实盘模式（需配置 API Key + LIVE_TRADING=True）
    python trader.py --dry        # 显式模拟模式
"""
import asyncio
import json
import logging
import os
import sys
import time
from datetime import datetime

import config
from exchange import create_clients, ExchangeClient, OrderNotFilled
from risk import RiskManager

logger = logging.getLogger("trader")


class ArbitrageTrader:
    """套利实盘引擎 — 信号 → 风控 → 下单。"""

    def __init__(self, dry_run: bool = True):
        self.dry_run = dry_run
        self.binance: ExchangeClient | None = None
        self.gate: ExchangeClient | None = None
        self.risk = RiskManager()
        self._signal_lock = asyncio.Lock()
        self._position_lock = asyncio.Lock()
        self.trades: list[dict] = []
        self.open_positions: dict[str, dict] = {}
        self.position_state_file = config.POSITION_STATE_FILE
        self._last_position_status_log = 0.0
        self._last_symbol_log: dict[tuple[str, str], float] = {}
        self._suppressed_symbol_logs: dict[str, int] = {}

    # ── 持仓状态持久化 ─────────────────────────────────────

    def _load_position_state(self):
        """启动时加载本地持仓状态，继续处理未平仓 symbol。"""
        if not os.path.exists(self.position_state_file):
            return
        try:
            with open(self.position_state_file, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception as e:
            logger.warning("⚠️ 持仓状态加载失败: %s", e)
            return

        positions = data.get("positions", {}) if isinstance(data, dict) else {}
        loaded = 0
        for sym, position in positions.items():
            if not isinstance(position, dict):
                continue
            position["closing"] = False
            self.open_positions[sym] = position
            self.risk.reserve_position(sym)
            loaded += 1
        if loaded:
            logger.info("📂 已加载本地持仓状态 %s 笔: %s", loaded, ", ".join(sorted(self.open_positions)))

    def _save_position_state(self):
        """保存当前未平仓状态，供重启后继续平仓。"""
        tmp_path = f"{self.position_state_file}.tmp"
        data = {
            "updated_at": datetime.now().isoformat(),
            "positions": self.open_positions,
        }
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2, sort_keys=True)
        os.replace(tmp_path, self.position_state_file)

    def _delete_position_state_if_empty(self):
        if self.open_positions:
            self._save_position_state()
            logger.info(
                "💾 已保存本地持仓状态 %s 笔: %s",
                len(self.open_positions),
                ", ".join(sorted(self.open_positions)),
            )
        elif os.path.exists(self.position_state_file):
            os.remove(self.position_state_file)
            logger.info("🧹 已清理本地持仓状态: 当前无未平仓")
        else:
            logger.info("💾 无未平仓持仓，无需保存本地状态")

    def _should_log_symbol_event(self, event: str, symbol: str, cooldown: float = 30.0) -> bool:
        now = time.time()
        key = (event, symbol)
        if now - self._last_symbol_log.get(key, 0.0) < cooldown:
            return False
        self._last_symbol_log[key] = now
        return True

    def _consume_global_log_slot(self, event: str, cooldown: float = 30.0) -> int | None:
        """高频诊断日志的全局冷却。返回被抑制条数；None 表示继续抑制。"""
        now = time.time()
        key = (event, "*")
        if now - self._last_symbol_log.get(key, 0.0) < cooldown:
            self._suppressed_symbol_logs[event] = self._suppressed_symbol_logs.get(event, 0) + 1
            return None
        self._last_symbol_log[key] = now
        suppressed = self._suppressed_symbol_logs.pop(event, 0)
        return suppressed

    def _log_open_skip(self, event: str, symbol: str, message: str, *args, cooldown: float = 30.0):
        """开仓前跳过原因诊断日志；不做冷却，确保每次跳过原因都可见。"""
        logger.info("⏭️ %s 跳过开仓: " + message, symbol, *args)

    def _bad_entry_remaining_seconds(self, symbol: str) -> float:
        cooldown = float(getattr(config, "BAD_ENTRY_COOLDOWN_SECONDS", 0) or 0)
        if cooldown <= 0:
            return 0.0
        last_bad_entry = self.risk._bad_entries.get(symbol, 0)
        return max(0.0, cooldown - (time.time() - last_bad_entry)) if last_bad_entry > 0 else 0.0

    def _log_event(self, event: str, symbol: str, **fields):
        """写入结构化 JSONL 诊断日志，便于复盘亏损来源。"""
        path = getattr(config, "ANALYSIS_LOG", "analysis_events.jsonl")
        record = {
            "time": datetime.now().isoformat(),
            "event": event,
            "symbol": symbol,
            "dry_run": self.dry_run,
            **fields,
        }
        try:
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
        except Exception as e:
            logger.warning("⚠️ 结构化日志写入失败: %s", e)

    def _order_has_fill(self, result) -> bool:
        return not isinstance(result, Exception) and float((result or {}).get("filled", 0) or 0) > 0

    def _calc_open_fill_metrics(self, buy_result: dict, sell_result: dict, signal: dict) -> dict:
        buy_filled = float(buy_result.get("filled", 0) or 0)
        sell_filled = float(sell_result.get("filled", 0) or 0)
        matched_qty = min(buy_filled, sell_filled)
        unmatched_qty = abs(buy_filled - sell_filled)
        buy_price = float(buy_result.get("price", 0) or 0)
        sell_price = float(sell_result.get("price", 0) or 0)
        buy_ex = signal["buy_exchange"]
        sell_ex = signal["sell_exchange"]
        buy_fee_rate = config.BINANCE_TAKER_FEE if buy_ex == "binance" else config.GATE_TAKER_FEE
        sell_fee_rate = config.BINANCE_TAKER_FEE if sell_ex == "binance" else config.GATE_TAKER_FEE
        matched_buy_cost = buy_price * matched_qty
        matched_sell_cost = sell_price * matched_qty
        open_leg_gross = matched_sell_cost - matched_buy_cost
        open_leg_fee = matched_buy_cost * buy_fee_rate + matched_sell_cost * sell_fee_rate
        open_leg_net = open_leg_gross - open_leg_fee
        open_leg_net_pct = (open_leg_net / matched_buy_cost * 100) if matched_buy_cost > 0 else 0
        round_trip_fee_pct = (config.BINANCE_TAKER_FEE + config.GATE_TAKER_FEE) * 2 * 100
        entry_spread_pct = float(signal.get("spread_pct", 0) or 0)
        target_spread_pct = float(signal.get("entry_close_target_spread_pct", 0) or 0)
        target_cycle_net_pct = entry_spread_pct - target_spread_pct - round_trip_fee_pct
        return {
            "matched_qty": matched_qty,
            "unmatched_qty": unmatched_qty,
            "matched_buy_cost": matched_buy_cost,
            "matched_sell_cost": matched_sell_cost,
            "open_leg_gross": open_leg_gross,
            "open_leg_fee": open_leg_fee,
            "open_leg_net": open_leg_net,
            "open_leg_net_pct": open_leg_net_pct,
            "target_cycle_net_pct": target_cycle_net_pct,
        }

    async def _timed_order(self, coro):
        """返回 (result_or_exception, elapsed_ms)，用于拆分单腿下单耗时。"""
        start = time.time()
        try:
            result = await coro
            return result, (time.time() - start) * 1000
        except Exception as e:
            return e, (time.time() - start) * 1000

    async def _begin_close_position(self, position: dict) -> bool:
        """原子化抢占平仓权，避免强平与盘口回归重复下 reduce-only。"""
        sym = position["symbol"]
        async with self._position_lock:
            current = self.open_positions.get(sym)
            if current is not position or current.get("closing"):
                return False
            current["closing"] = True
            return True

    async def _force_close_filled_position(self, position: dict, reason: str):
        """开仓成交质量异常时立即反向平仓，不等待价差回归。"""
        if not await self._begin_close_position(position):
            return
        close_info = {
            "current_spread_pct": 0.0,
            "retrace_ratio": 0.0,
            "tick_to_close_decision_ms": None,
            "close_sell_price": 0.0,
            "close_buyback_price": 0.0,
            "close_sell_qty": 0.0,
            "close_buyback_qty": 0.0,
            "close_sell_age": 0.0,
            "close_buyback_age": 0.0,
            "required_qty": float(position.get("qty", 0) or 0),
            "depth_ok": True,
        }
        await self._close_position(position, close_info, reason=reason)

    async def _compensate_open_leg(self, symbol: str, exchange_id: str, side: str,
                                   qty: float, original_result: dict) -> tuple[dict | Exception, float]:
        """开仓单腿成功、另一腿失败时，立刻反向 reduce-only 平掉成功腿。"""
        client = self.binance if exchange_id == "binance" else self.gate
        if client is None:
            return RuntimeError(f"{exchange_id} client missing"), 0.0
        close_qty = float((original_result or {}).get("filled", 0) or qty)
        if close_qty <= 0:
            return RuntimeError("successful leg has zero filled qty"), 0.0
        if side == "buy":
            position_side = "LONG" if exchange_id == "binance" else None
            return await self._timed_order(
                client.create_market_sell(symbol, close_qty, position_side=position_side, reduce_only=True)
            )
        position_side = "SHORT" if exchange_id == "binance" else None
        return await self._timed_order(
            client.create_market_buy(symbol, close_qty, position_side=position_side, reduce_only=True)
        )

    # ── 生命周期 ──────────────────────────────────────────

    async def start(self):
        """初始化交易所客户端。"""
        self.binance, self.gate = await create_clients()
        self._load_position_state()
        if self.dry_run:
            logger.info("🧪 模拟模式 — 只打印，不下单")
        else:
            logger.info("🔴 实盘模式 — 将执行真实下单")
        logger.info("交易所客户端就绪")

    async def close(self):
        """关闭交易所连接。"""
        self._delete_position_state_if_empty()
        if self.binance:
            await self.binance.close()
        if self.gate:
            await self.gate.close()

    def _build_position(self, signal: dict, buy_result: dict | None = None,
                        sell_result: dict | None = None, status: str = "open") -> dict:
        """基于开仓信号和成交结果构建持仓记录。"""
        signal_buy_price = float(signal.get("buy_price", 0) or 0)
        signal_sell_price = float(signal.get("sell_price", 0) or 0)
        entry_signal_spread_pct = (
            (signal_sell_price - signal_buy_price) / signal_buy_price * 100
            if signal_buy_price > 0 and signal_sell_price > 0 else 0
        )
        return {
            "symbol": signal["symbol"],
            "buy_exchange": signal["buy_exchange"],
            "sell_exchange": signal["sell_exchange"],
            "signal_buy_price": signal_buy_price,
            "signal_sell_price": signal_sell_price,
            "entry_signal_spread_pct": entry_signal_spread_pct,
            "entry_baseline_spread_pct": signal["entry_baseline_spread_pct"],
            "entry_baseline_abs_dev_pct": signal["entry_baseline_abs_dev_pct"],
            "entry_baseline_edge_pct": signal["entry_baseline_edge_pct"],
            "entry_baseline_required_edge_pct": signal["entry_baseline_required_edge_pct"],
            "entry_reversion_target_spread_pct": signal.get(
                "entry_reversion_target_spread_pct",
                signal["entry_close_target_spread_pct"],
            ),
            "entry_fee_safe_target_spread_pct": signal.get(
                "entry_fee_safe_target_spread_pct",
                signal["entry_close_target_spread_pct"],
            ),
            "entry_close_target_spread_pct": signal["entry_close_target_spread_pct"],
            "entry_baseline_samples": signal["entry_baseline_samples"],
            "qty": signal["max_qty"],
            "buy_result": buy_result,
            "sell_result": sell_result,
            "status": status,
            "closing": False,
            "opened_at": datetime.now().isoformat(),
        }

    def get_open_symbols(self) -> set[str]:
        """返回当前已持仓/预占的 symbol，用于监控侧跳过开仓计算。"""
        return set(self.risk._open_positions)

    def can_open_position(self) -> bool:
        """返回是否还有新开仓名额，用于监控侧提前跳过开仓计算。"""
        return self.risk.position_count < config.MAX_OPEN_POSITIONS

    async def on_market_update(self, symbol: str, orderbook: dict):
        """盘口事件回调 — 价差按开仓信号基准回归后触发平仓。"""
        async with self._position_lock:
            position = self.open_positions.get(symbol)
            if not position or position.get("closing"):
                return
            close_info = self._estimate_close_spread(position, orderbook)
            if not close_info or not self._should_close_on_retrace(position, close_info):
                self._log_position_status_if_due(symbol, position, close_info)
                return

        if not await self._begin_close_position(position):
            return
        await self._close_position(position, close_info, reason="价差回归")

    def _estimate_close_spread(self, position: dict, orderbook: dict) -> dict | None:
        """用当前 bid/ask 估算平仓时剩余价差。"""
        buy_book = orderbook.get(position["buy_exchange"]) or {}
        sell_book = orderbook.get(position["sell_exchange"]) or {}
        close_sell_price = float(buy_book.get("bid", 0) or 0)
        close_buyback_price = float(sell_book.get("ask", 0) or 0)
        close_sell_qty = float(buy_book.get("bid_qty", 0) or 0)
        close_buyback_qty = float(sell_book.get("ask_qty", 0) or 0)
        now = time.time()
        close_sell_age = now - float(buy_book.get("ts", 0) or 0)
        close_buyback_age = now - float(sell_book.get("ts", 0) or 0)
        latest_tick_ts = max(float(buy_book.get("ts", 0) or 0), float(sell_book.get("ts", 0) or 0))
        if close_sell_price <= 0 or close_buyback_price <= 0:
            return None

        current_spread_pct = (
            (close_buyback_price - close_sell_price) / close_sell_price * 100
            if close_sell_price > 0 else 0
        )
        entry_spread_pct = float(position.get("entry_signal_spread_pct", 0) or 0)
        retrace_ratio = current_spread_pct / entry_spread_pct if entry_spread_pct > 0 else float("inf")
        required_qty = float(position.get("qty", 0) or 0) * config.CLOSE_MIN_L1_DEPTH_RATIO
        depth_ok = (not config.CLOSE_REQUIRE_L1_DEPTH
                    or (close_sell_qty >= required_qty and close_buyback_qty >= required_qty))
        return {
            "close_sell_price": close_sell_price,
            "close_buyback_price": close_buyback_price,
            "close_sell_qty": close_sell_qty,
            "close_buyback_qty": close_buyback_qty,
            "close_sell_age": close_sell_age,
            "close_buyback_age": close_buyback_age,
            "latest_tick_ts": latest_tick_ts,
            "decision_ts": now,
            "tick_to_close_decision_ms": (now - latest_tick_ts) * 1000 if latest_tick_ts > 0 else None,
            "required_qty": required_qty,
            "depth_ok": depth_ok,
            "current_spread_pct": current_spread_pct,
            "retrace_ratio": retrace_ratio,
        }

    def _should_close_on_retrace(self, position: dict, close_info: dict) -> bool:
        """分别判断回归目标、费用安全目标和深度条件。"""
        current_spread_pct = float(close_info["current_spread_pct"])
        reversion_target_pct = float(position.get(
            "entry_reversion_target_spread_pct",
            position["entry_close_target_spread_pct"],
        ))
        fee_safe_target_pct = float(position.get(
            "entry_fee_safe_target_spread_pct",
            position["entry_close_target_spread_pct"],
        ))
        reversion_ok = current_spread_pct <= reversion_target_pct
        fee_safe_ok = current_spread_pct <= fee_safe_target_pct
        depth_ok = close_info.get("depth_ok", True)
        close_info.update({
            "reversion_target_spread_pct": reversion_target_pct,
            "fee_safe_target_spread_pct": fee_safe_target_pct,
            "trigger_target_spread_pct": float(position["entry_close_target_spread_pct"]),
            "reversion_ok": reversion_ok,
            "fee_safe_ok": fee_safe_ok,
            "depth_ok": depth_ok,
        })
        return depth_ok and reversion_ok and fee_safe_ok

    def _log_position_status_if_due(self, symbol: str, position: dict, close_info: dict | None):
        """低频输出持仓监控状态，避免静默模式看起来像卡住。"""
        now = time.time()
        if now - self._last_position_status_log < 60:
            return
        self._last_position_status_log = now
        if not close_info:
            logger.info("👀 持仓监控中: %s | 等待双边有效盘口", symbol)
            self._log_event("position_status", symbol, status="waiting_valid_quote")
            return
        entry_spread_pct = float(position.get("entry_signal_spread_pct", 0) or 0)
        target_spread_pct = float(position["entry_close_target_spread_pct"])
        reversion_target_pct = float(position.get("entry_reversion_target_spread_pct", target_spread_pct))
        fee_safe_target_pct = float(position.get("entry_fee_safe_target_spread_pct", target_spread_pct))
        logger.info(
            "👀 持仓监控中: %s | 信号价差=%.4f%% 当前剩余=%.4f%% 最终目标<=%.4f%% 回归目标<=%.4f%% 费用安全<=%.4f%% | 条件 回归=%s 费用=%s 深度=%s age=%.3fs/%.3fs",
            symbol,
            entry_spread_pct,
            close_info["current_spread_pct"],
            target_spread_pct,
            reversion_target_pct,
            fee_safe_target_pct,
            "OK" if close_info.get("reversion_ok", close_info["current_spread_pct"] <= reversion_target_pct) else "NO",
            "OK" if close_info.get("fee_safe_ok", close_info["current_spread_pct"] <= fee_safe_target_pct) else "NO",
            "OK" if close_info.get("depth_ok", True) else "不足",
            close_info["close_sell_age"],
            close_info["close_buyback_age"],
        )
        self._log_event(
            "position_status", symbol,
            entry_spread_pct=entry_spread_pct,
            target_spread_pct=target_spread_pct,
            **close_info,
        )

    async def _close_position(self, position: dict, close_info: dict, reason: str):
        """两腿反向市价平仓，成功后释放持仓占用。"""
        sym = position["symbol"]
        qty = position["qty"]
        buy_ex = position["buy_exchange"]
        sell_ex = position["sell_exchange"]
        remaining_ratio_pct = close_info["retrace_ratio"] * 100
        retraced_pct = 100 - remaining_ratio_pct
        target_spread_pct = float(position["entry_close_target_spread_pct"])
        reversion_target_pct = float(position.get("entry_reversion_target_spread_pct", target_spread_pct))
        fee_safe_target_pct = float(position.get("entry_fee_safe_target_spread_pct", target_spread_pct))
        logger.info(
            "🔁 %s 触发平仓: %s | 信号价差=%.4f%% 当前剩余=%.4f%% 最终目标<=%.4f%% 回归目标<=%.4f%% 费用安全<=%.4f%% 条件 回归=%s 费用=%s 深度=%s | 剩余比例=%.1f%% 已回归=%.1f%% | 平仓价 卖@%.8f age=%.3fs 买回@%.8f age=%.3fs | 深度 卖量=%.8f 买回量=%.8f 要求=%.8f",
            sym, reason, position["entry_signal_spread_pct"],
            close_info["current_spread_pct"], target_spread_pct,
            reversion_target_pct, fee_safe_target_pct,
            "OK" if close_info.get("reversion_ok", True) else "NO",
            "OK" if close_info.get("fee_safe_ok", True) else "NO",
            "OK" if close_info.get("depth_ok", True) else "不足",
            remaining_ratio_pct, retraced_pct,
            close_info.get("close_sell_price", 0),
            close_info.get("close_sell_age", 0),
            close_info.get("close_buyback_price", 0),
            close_info.get("close_buyback_age", 0),
            close_info.get("close_sell_qty", 0),
            close_info.get("close_buyback_qty", 0),
            close_info.get("required_qty", 0),
        )
        self._log_event(
            "close_trigger", sym,
            reason=reason,
            position=position,
            remaining_ratio_pct=remaining_ratio_pct,
            retraced_pct=retraced_pct,
            **close_info,
        )

        if self.dry_run:
            close_record = {
                **position,
                "status": "closed_dry_run",
                "close_reason": reason,
                "close_info": close_info,
                "closed_at": datetime.now().isoformat(),
            }
            async with self._position_lock:
                self.open_positions.pop(sym, None)
                self.risk.close_position(sym)
            self.trades.append(close_record)
            logger.info("🧪 [模拟] %s 平仓完成 | 持仓剩余 %s 笔", sym, self.risk.position_count)
            return

        buy_client = self.binance if buy_ex == "binance" else self.gate
        sell_client = self.binance if sell_ex == "binance" else self.gate
        if buy_client is None or sell_client is None:
            logger.error("❌ %s 平仓失败: 交易所客户端未初始化", sym)
            async with self._position_lock:
                if sym in self.open_positions:
                    self.open_positions[sym]["closing"] = False
            return

        close_sell_side = "LONG" if buy_ex == "binance" else None
        close_buy_side = "SHORT" if sell_ex == "binance" else None
        close_sell_task = (
            asyncio.sleep(0, result=(position.get("close_sell_result"), 0.0))
            if position.get("close_sell_done") else
            self._timed_order(buy_client.create_market_sell(sym, qty, position_side=close_sell_side, reduce_only=True))
        )
        close_buy_task = (
            asyncio.sleep(0, result=(position.get("close_buy_result"), 0.0))
            if position.get("close_buy_done") else
            self._timed_order(sell_client.create_market_buy(sym, qty, position_side=close_buy_side, reduce_only=True))
        )
        close_order_start = time.time()
        (close_sell_result, close_sell_ms), (close_buy_result, close_buy_ms) = await asyncio.gather(
            close_sell_task, close_buy_task,
        )
        close_order_ms = (time.time() - close_order_start) * 1000

        if not isinstance(close_sell_result, Exception) and close_sell_result:
            position["close_sell_done"] = True
            position["close_sell_result"] = close_sell_result
        if not isinstance(close_buy_result, Exception) and close_buy_result:
            position["close_buy_done"] = True
            position["close_buy_result"] = close_buy_result

        if isinstance(close_sell_result, Exception) or isinstance(close_buy_result, Exception):
            logger.error(
                "❌ %s 平仓异常: 原买入腿卖出=%s 原卖出腿买回=%s",
                sym, close_sell_result, close_buy_result,
            )
            self._log_event(
                "close_error", sym,
                position=position,
                close_info=close_info,
                close_sell_error=str(close_sell_result) if isinstance(close_sell_result, Exception) else None,
                close_buy_error=str(close_buy_result) if isinstance(close_buy_result, Exception) else None,
                close_sell_result=None if isinstance(close_sell_result, Exception) else close_sell_result,
                close_buy_result=None if isinstance(close_buy_result, Exception) else close_buy_result,
                close_order_ms=close_order_ms,
                close_sell_ms=close_sell_ms,
                close_buy_ms=close_buy_ms,
            )
            async with self._position_lock:
                if sym in self.open_positions:
                    self.open_positions[sym].update({
                        "closing": False,
                        "close_sell_done": position.get("close_sell_done", False),
                        "close_buy_done": position.get("close_buy_done", False),
                        "close_sell_result": position.get("close_sell_result"),
                        "close_buy_result": position.get("close_buy_result"),
                    })
            return

        entry_buy_cost = float((position.get("buy_result") or {}).get("cost", 0) or 0)
        entry_sell_cost = float((position.get("sell_result") or {}).get("cost", 0) or 0)
        close_sell_cost = close_sell_result["cost"]
        close_buy_cost = close_buy_result["cost"]
        gross_pnl = (entry_sell_cost - close_buy_cost) + (close_sell_cost - entry_buy_cost)
        buy_fee_rate = config.BINANCE_TAKER_FEE if buy_ex == "binance" else config.GATE_TAKER_FEE
        sell_fee_rate = config.BINANCE_TAKER_FEE if sell_ex == "binance" else config.GATE_TAKER_FEE
        estimated_fee = (
            entry_buy_cost * buy_fee_rate + entry_sell_cost * sell_fee_rate
            + close_sell_cost * buy_fee_rate + close_buy_cost * sell_fee_rate
        )
        net_pnl = gross_pnl - estimated_fee
        base_cost = entry_buy_cost if entry_buy_cost > 0 else max(close_buy_cost, 1)
        net_return_pct = net_pnl / base_cost * 100 if base_cost > 0 else 0

        async with self._position_lock:
            self.open_positions.pop(sym, None)
            self.risk.close_position(sym)

        self.trades.append({
            **position,
            "status": "closed",
            "close_reason": reason,
            "close_info": close_info,
            "close_sell_result": close_sell_result,
            "close_buy_result": close_buy_result,
            "gross_close_pnl": gross_pnl,
            "estimated_total_fee": estimated_fee,
            "net_close_pnl": net_pnl,
            "net_close_return_pct": net_return_pct,
            "closed_at": datetime.now().isoformat(),
        })
        logger.info(
            "✅ %s 平仓成交 | 原买入腿卖@%.8f $%.4f 原卖出腿买@%.8f $%.4f | 总毛PnL=$%.4f 费=$%.4f 净PnL=$%.4f 净%%=%+.3f%% | tick延迟=%.1fms 平仓请求=%.1fms(卖%.1f/买%.1f) | 持仓剩余 %s 笔",
            sym,
            close_sell_result["price"], close_sell_cost,
            close_buy_result["price"], close_buy_cost,
            gross_pnl, estimated_fee, net_pnl, net_return_pct,
            close_info.get("tick_to_close_decision_ms") or 0,
            close_order_ms,
            close_sell_ms,
            close_buy_ms,
            self.risk.position_count,
        )
        self._log_event(
            "close_filled", sym,
            reason=reason,
            position=position,
            close_info=close_info,
            close_sell_result=close_sell_result,
            close_buy_result=close_buy_result,
            entry_buy_cost=entry_buy_cost,
            entry_sell_cost=entry_sell_cost,
            close_sell_cost=close_sell_cost,
            close_buy_cost=close_buy_cost,
            gross_pnl=gross_pnl,
            estimated_total_fee=estimated_fee,
            net_pnl=net_pnl,
            net_return_pct=net_return_pct,
            close_order_ms=close_order_ms,
            close_sell_ms=close_sell_ms,
            close_buy_ms=close_buy_ms,
        )

    def _normalize_entry_qty(self, sym: str, qty: float) -> float:
        """将开仓数量归一到 Binance/Gate 都会实际下出的同一基础币数量。"""
        if self.dry_run or not self.binance or not self.gate:
            return qty
        normalized = qty
        try:
            for _ in range(3):
                b_qty = self.binance.normalize_base_amount(sym, normalized)
                g_qty = self.gate.normalize_base_amount(sym, normalized)
                next_qty = min(b_qty, g_qty)
                if next_qty <= 0:
                    return 0
                b_next = self.binance.normalize_base_amount(sym, next_qty)
                g_next = self.gate.normalize_base_amount(sym, next_qty)
                if abs(b_next - g_next) <= 1e-12:
                    return b_next
                if abs(next_qty - normalized) <= 1e-12:
                    return 0
                normalized = next_qty
        except Exception:
            return 0
        return 0

    def _has_open_l1_depth(self, signal: dict, qty: float) -> bool:
        """开仓前检查 L1 双边数量是否覆盖实际下单数量的配置倍数。"""
        ratio = config.OPEN_MIN_L1_DEPTH_RATIO
        if ratio <= 0:
            return True
        required_qty = qty * ratio
        buy_qty = float(signal.get("buy_qty", 0) or 0)
        sell_qty = float(signal.get("sell_qty", 0) or 0)
        return buy_qty >= required_qty and sell_qty >= required_qty

    def _entry_limit_prices(self, signal: dict) -> tuple[float | None, float | None, float]:
        """根据开仓信号价和最大单腿滑点，计算 LIMIT IOC 保护价。"""
        max_entry_slippage_pct = float(getattr(config, "MAX_ENTRY_LEG_SLIPPAGE_PCT", 0) or 0)
        if max_entry_slippage_pct <= 0:
            return None, None, max_entry_slippage_pct
        buy_limit_price = signal["buy_price"] * (1 + max_entry_slippage_pct / 100)
        sell_limit_price = signal["sell_price"] * (1 - max_entry_slippage_pct / 100)
        return buy_limit_price, sell_limit_price, max_entry_slippage_pct

    # ── 信号处理 ──────────────────────────────────────────

    async def on_signal(self, signal: dict):
        """
        信号回调 — 由 arbitrage_ws_async.py 的 SIGNAL_CALLBACK 触发。

        signal 结构:
            symbol, spread_pct, net_spread_pct, direction,
            buy_exchange, sell_exchange, buy_price, sell_price,
            buy_qty, sell_qty, max_qty, notional_usd, timestamp
        """
        signal = dict(signal)
        async with self._signal_lock:
            sym = signal["symbol"]
            open_symbol_blacklist = set(getattr(config, "OPEN_SYMBOL_BLACKLIST", set()) or set())
            if sym in open_symbol_blacklist:
                self._log_open_skip("blacklisted", sym, "命中开仓黑名单")
                return
            if self.risk.position_count >= config.MAX_OPEN_POSITIONS:
                self._log_open_skip(
                    "max_positions", sym,
                    "持仓已满 current=%s max=%s",
                    self.risk.position_count, config.MAX_OPEN_POSITIONS,
                )
                return
            if self.risk.has_position(sym):
                self._log_open_skip("existing_position", sym, "已有持仓/预占")
                return
            if self.risk.is_bad_entry_cooling(sym):
                self._log_open_skip(
                    "bad_entry_cooling", sym,
                    "坏成交冷却中 remaining=%.1fs",
                    self._bad_entry_remaining_seconds(sym),
                )
                return

            # 获取双边余额（后台缓存，非阻塞）
            if self.dry_run:
                b_bal = g_bal = {"USDT": {"free": 1e9, "used": 0}}
            else:
                b_bal = self.binance.get_balance() if self.binance else {}
                g_bal = self.gate.get_balance() if self.gate else {}

            # 数量截断：不超过单币上限（在风控之前，用截断后的 qty 做余额检查）
            buy_price = signal["buy_price"]
            max_qty_by_cap = config.MAX_POSITION_PER_SYMBOL_USD / buy_price if buy_price > 0 else 0
            if signal["max_qty"] > max_qty_by_cap:
                signal["max_qty"] = max_qty_by_cap
                signal["notional_usd"] = max_qty_by_cap * buy_price

            # 双边最低数量检查
            qty = signal["max_qty"]

            # 双边数量归一化：两边最终下出的基础币数量必须一致，否则不开单
            normalized_qty = self._normalize_entry_qty(sym, qty)
            if normalized_qty <= 0:
                self._log_open_skip(
                    "qty_normalize_failed", sym,
                    "数量归一化失败 raw_qty=%.8f buy_ex=%s sell_ex=%s buy_price=%.8f sell_price=%.8f",
                    qty, signal.get("buy_exchange"), signal.get("sell_exchange"),
                    signal.get("buy_price", 0), signal.get("sell_price", 0),
                )
                return
            if normalized_qty < qty:
                suppressed = self._consume_global_log_slot("qty_normalized")
                if suppressed is not None:
                    extra = f"（已抑制 {suppressed} 条同类日志）" if suppressed else ""
                    logger.info("📏 %s 下单数量归一化: %.8f → %.8f %s", sym, qty, normalized_qty, extra)
                signal["max_qty"] = normalized_qty
                signal["notional_usd"] = normalized_qty * buy_price
                qty = normalized_qty

            if not self._has_open_l1_depth(signal, qty):
                ratio = float(getattr(config, "OPEN_MIN_L1_DEPTH_RATIO", 0) or 0)
                required_qty = qty * ratio
                self._log_open_skip(
                    "l1_depth_insufficient", sym,
                    "L1深度不足 qty=%.8f required=%.8f buy_qty=%.8f sell_qty=%.8f ratio=%.2f",
                    qty, required_qty,
                    float(signal.get("buy_qty", 0) or 0),
                    float(signal.get("sell_qty", 0) or 0),
                    ratio,
                )
                return

            if not self.dry_run and self.binance and self.gate:
                min_b = self.binance.get_min_amount(sym)
                min_g = self.gate.get_min_amount(sym)
                if qty < min_b or qty < min_g:
                    self._log_open_skip(
                        "min_amount", sym,
                        "低于交易所最小下单量 qty=%.8f min_bn=%.8f min_gate=%.8f",
                        qty, min_b, min_g,
                    )
                    return  # 数量不满足交易所最低要求，静默跳过

            # 风控检查 + 预占仓位必须原子化，避免并发信号突破持仓上限
            result = await self.risk.check(signal, b_bal, g_bal)
            if not result.passed:
                self._log_open_skip(
                    "risk_rejected", sym,
                    "风控未通过 reason=%s net=%.4f%% notional=$%.4f qty=%.8f",
                    result.reason, signal.get("net_spread_pct", 0),
                    signal.get("notional_usd", 0), signal.get("max_qty", 0),
                )
                return

            self.risk.reserve_position(sym)

        qty = signal["max_qty"]
        direction = signal["direction"]
        net = signal["net_spread_pct"]
        notional = signal["notional_usd"]
        buy_limit_price, sell_limit_price, max_entry_slippage_pct = self._entry_limit_prices(signal)
        entry_slippage_budget_pct = max_entry_slippage_pct * 2
        open_order_start = time.time()
        latest_tick_ts = float(signal.get("latest_tick_ts", 0) or 0)
        tick_to_open_order_ms = (open_order_start - latest_tick_ts) * 1000 if latest_tick_ts > 0 else None
        self._log_event(
            "open_candidate", sym,
            direction=direction,
            buy_exchange=signal["buy_exchange"],
            sell_exchange=signal["sell_exchange"],
            buy_price=signal["buy_price"],
            sell_price=signal["sell_price"],
            buy_qty=signal.get("buy_qty"),
            sell_qty=signal.get("sell_qty"),
            qty=qty,
            notional_usd=notional,
            spread_pct=signal.get("spread_pct"),
            net_spread_pct=net,
            entry_baseline_spread_pct=signal["entry_baseline_spread_pct"],
            entry_baseline_abs_dev_pct=signal["entry_baseline_abs_dev_pct"],
            entry_baseline_edge_pct=signal["entry_baseline_edge_pct"],
            entry_baseline_required_edge_pct=signal["entry_baseline_required_edge_pct"],
            entry_reversion_target_spread_pct=signal.get("entry_reversion_target_spread_pct"),
            entry_fee_safe_target_spread_pct=signal.get("entry_fee_safe_target_spread_pct"),
            entry_close_target_spread_pct=signal["entry_close_target_spread_pct"],
            entry_baseline_samples=signal["entry_baseline_samples"],
            signal_timestamp=signal.get("timestamp"),
            buy_tick_ts=signal.get("buy_tick_ts"),
            sell_tick_ts=signal.get("sell_tick_ts"),
            latest_tick_ts=signal.get("latest_tick_ts"),
            signal_delay_ms=signal.get("signal_delay_ms"),
            tick_to_open_order_ms=tick_to_open_order_ms,
            open_confirm_ticks=signal.get("open_confirm_ticks"),
            entry_limit_slippage_pct=max_entry_slippage_pct,
            buy_limit_price=buy_limit_price,
            sell_limit_price=sell_limit_price,
            entry_slippage_budget_pct=entry_slippage_budget_pct,
            net_after_entry_slippage_budget_pct=net - entry_slippage_budget_pct,
        )

        if self.dry_run:
            logger.info(
                "🧪 [模拟] %s %s qty=%.1f 净利=%.2f%% $%.0f",
                sym, direction, qty, net, notional,
            )
            position = self._build_position(signal, status="dry_run_open")
            async with self._position_lock:
                self.open_positions[sym] = position
            self.trades.append({**signal, "status": "dry_run", "time": datetime.now().isoformat()})
            logger.info(f"📒 持仓记录: {sym} (共 {self.risk.position_count} 笔)")
            return

        # ── 实盘下单 ──
        buy_ex = signal["buy_exchange"]
        sell_ex = signal["sell_exchange"]

        buy_client = self.binance if buy_ex == "binance" else self.gate
        sell_client = self.binance if sell_ex == "binance" else self.gate

        if buy_client is None or sell_client is None:
            logger.error("❌ %s 交易所客户端未初始化", sym)
            self.risk.release_position(sym)
            return

        buy_task = self._timed_order(buy_client.create_market_buy(sym, qty, limit_price=buy_limit_price))
        sell_task = self._timed_order(sell_client.create_market_sell(sym, qty, limit_price=sell_limit_price))

        try:
            (buy_result, buy_order_ms), (sell_result, sell_order_ms) = await asyncio.gather(
                buy_task, sell_task,
            )
            open_order_ms = (time.time() - open_order_start) * 1000
            if isinstance(buy_result, Exception):
                sell_filled = self._order_has_fill(sell_result)
                if isinstance(buy_result, OrderNotFilled) and not sell_filled:
                    logger.info(
                        "🟡 %s 买入保护单未成交，已跳过开仓: %s | signal_buy=%.8f buy_limit=%s signal_sell=%.8f sell_limit=%s",
                        sym,
                        buy_result,
                        signal["buy_price"],
                        f"{buy_limit_price:.8f}" if buy_limit_price else "MARKET",
                        signal["sell_price"],
                        f"{sell_limit_price:.8f}" if sell_limit_price else "MARKET",
                    )
                else:
                    logger.error(
                        "❌ %s 买入失败: %s | signal_buy=%.8f buy_limit=%s signal_sell=%.8f sell_limit=%s",
                        sym,
                        buy_result,
                        signal["buy_price"],
                        f"{buy_limit_price:.8f}" if buy_limit_price else "MARKET",
                        signal["sell_price"],
                        f"{sell_limit_price:.8f}" if sell_limit_price else "MARKET",
                    )
                self._log_event(
                    "open_error", sym,
                    failed_leg="buy",
                    no_fill=isinstance(buy_result, OrderNotFilled),
                    buy_error=str(buy_result),
                    sell_result=None if isinstance(sell_result, Exception) else sell_result,
                    signal=signal,
                    entry_limit_slippage_pct=max_entry_slippage_pct,
                    buy_limit_price=buy_limit_price,
                    sell_limit_price=sell_limit_price,
                    entry_slippage_budget_pct=entry_slippage_budget_pct,
                    net_after_entry_slippage_budget_pct=net - entry_slippage_budget_pct,
                    tick_to_open_order_ms=tick_to_open_order_ms,
                    open_order_ms=open_order_ms,
                    buy_order_ms=buy_order_ms,
                    sell_order_ms=sell_order_ms,
                )
                compensation_result = compensation_ms = None
                if sell_filled:
                    compensation_result, compensation_ms = await self._compensate_open_leg(
                        sym, sell_ex, "sell", qty, sell_result,
                    )
                    logger.warning(
                        "🧯 %s 买入失败，已尝试补偿卖出腿: filled=%.8f price=%.8f cost=$%.4f result=%s",
                        sym,
                        float((compensation_result or {}).get("filled", 0) or 0) if not isinstance(compensation_result, Exception) else 0,
                        float((compensation_result or {}).get("price", 0) or 0) if not isinstance(compensation_result, Exception) else 0,
                        float((compensation_result or {}).get("cost", 0) or 0) if not isinstance(compensation_result, Exception) else 0,
                        "失败" if isinstance(compensation_result, Exception) else "成功",
                    )
                    self.risk.mark_bad_entry(sym)
                    self._log_event(
                        "open_compensate", sym,
                        failed_leg="buy",
                        compensated_leg="sell",
                        compensation_result=None if isinstance(compensation_result, Exception) else compensation_result,
                        compensation_error=str(compensation_result) if isinstance(compensation_result, Exception) else None,
                        compensation_ms=compensation_ms,
                    )
                self.risk.release_position(sym)
                return
            if isinstance(sell_result, Exception):
                buy_filled = self._order_has_fill(buy_result)
                if isinstance(sell_result, OrderNotFilled) and not buy_filled:
                    logger.info(
                        "🟡 %s 卖出保护单未成交，已跳过开仓: %s | signal_buy=%.8f buy_limit=%s signal_sell=%.8f sell_limit=%s",
                        sym,
                        sell_result,
                        signal["buy_price"],
                        f"{buy_limit_price:.8f}" if buy_limit_price else "MARKET",
                        signal["sell_price"],
                        f"{sell_limit_price:.8f}" if sell_limit_price else "MARKET",
                    )
                else:
                    logger.error(
                        "❌ %s 卖出失败: %s | signal_buy=%.8f buy_limit=%s signal_sell=%.8f sell_limit=%s",
                        sym,
                        sell_result,
                        signal["buy_price"],
                        f"{buy_limit_price:.8f}" if buy_limit_price else "MARKET",
                        signal["sell_price"],
                        f"{sell_limit_price:.8f}" if sell_limit_price else "MARKET",
                    )
                self._log_event(
                    "open_error", sym,
                    failed_leg="sell",
                    no_fill=isinstance(sell_result, OrderNotFilled),
                    buy_result=buy_result,
                    sell_error=str(sell_result),
                    signal=signal,
                    entry_limit_slippage_pct=max_entry_slippage_pct,
                    buy_limit_price=buy_limit_price,
                    sell_limit_price=sell_limit_price,
                    entry_slippage_budget_pct=entry_slippage_budget_pct,
                    net_after_entry_slippage_budget_pct=net - entry_slippage_budget_pct,
                    tick_to_open_order_ms=tick_to_open_order_ms,
                    open_order_ms=open_order_ms,
                    buy_order_ms=buy_order_ms,
                    sell_order_ms=sell_order_ms,
                )
                compensation_result = compensation_ms = None
                if buy_filled:
                    compensation_result, compensation_ms = await self._compensate_open_leg(
                        sym, buy_ex, "buy", qty, buy_result,
                    )
                    logger.warning(
                        "🧯 %s 卖出失败，已尝试补偿买入腿: filled=%.8f price=%.8f cost=$%.4f result=%s",
                        sym,
                        float((compensation_result or {}).get("filled", 0) or 0) if not isinstance(compensation_result, Exception) else 0,
                        float((compensation_result or {}).get("price", 0) or 0) if not isinstance(compensation_result, Exception) else 0,
                        float((compensation_result or {}).get("cost", 0) or 0) if not isinstance(compensation_result, Exception) else 0,
                        "失败" if isinstance(compensation_result, Exception) else "成功",
                    )
                    self.risk.mark_bad_entry(sym)
                    self._log_event(
                        "open_compensate", sym,
                        failed_leg="sell",
                        compensated_leg="buy",
                        compensation_result=None if isinstance(compensation_result, Exception) else compensation_result,
                        compensation_error=str(compensation_result) if isinstance(compensation_result, Exception) else None,
                        compensation_ms=compensation_ms,
                    )
                self.risk.release_position(sym)
                return

            open_metrics = self._calc_open_fill_metrics(buy_result, sell_result, signal)
            gross_pnl = open_metrics["open_leg_gross"]
            estimated_fee = open_metrics["open_leg_fee"]
            net_pnl = open_metrics["open_leg_net"]
            net_return_pct = open_metrics["open_leg_net_pct"]
            signal_buy_price = float(signal.get("buy_price", 0) or 0)
            signal_sell_price = float(signal.get("sell_price", 0) or 0)
            buy_slippage_pct = ((buy_result["price"] - signal_buy_price) / signal_buy_price * 100) if signal_buy_price > 0 else 0
            sell_slippage_pct = ((signal_sell_price - sell_result["price"]) / signal_sell_price * 100) if signal_sell_price > 0 else 0
            total_slippage_pct = buy_slippage_pct + sell_slippage_pct
            logger.info(
                "✅ %s 开仓成交 | qty=%.8f | 买@%.8f $%.4f 卖@%.8f $%.4f | 开仓腿价差=$%.4f 开仓腿费=$%.4f 开仓腿净值=$%.4f 净%%=%+.3f%% | 目标整笔净%%≈%+.3f%% | 滑点 买%+.3f%% 卖%+.3f%% 合计%+.3f%% | tick延迟=%.1fms 开仓请求=%.1fms(买%.1f/卖%.1f)",
                sym,
                open_metrics["matched_qty"],
                buy_result["price"], open_metrics["matched_buy_cost"],
                sell_result["price"], open_metrics["matched_sell_cost"],
                gross_pnl, estimated_fee, net_pnl, net_return_pct,
                open_metrics["target_cycle_net_pct"],
                buy_slippage_pct, sell_slippage_pct, total_slippage_pct,
                tick_to_open_order_ms or 0,
                open_order_ms,
                buy_order_ms,
                sell_order_ms,
            )
            position = self._build_position(signal, buy_result, sell_result)
            async with self._position_lock:
                self.open_positions[sym] = position
            self.trades.append({
                **signal,
                "status": "filled",
                "gross_pnl": gross_pnl,
                "estimated_fee": estimated_fee,
                "net_pnl": net_pnl,
                "pnl": net_pnl,
                "net_return_pct": net_return_pct,
                "buy_slippage_pct": buy_slippage_pct,
                "sell_slippage_pct": sell_slippage_pct,
                "total_slippage_pct": total_slippage_pct,
                "buy_result": buy_result,
                "sell_result": sell_result,
                "time": datetime.now().isoformat(),
            })
            self._log_event(
                "open_filled", sym,
                signal=signal,
                buy_result=buy_result,
                sell_result=sell_result,
                matched_qty=open_metrics["matched_qty"],
                unmatched_qty=open_metrics["unmatched_qty"],
                matched_buy_cost=open_metrics["matched_buy_cost"],
                matched_sell_cost=open_metrics["matched_sell_cost"],
                open_leg_gross=open_metrics["open_leg_gross"],
                open_leg_fee=open_metrics["open_leg_fee"],
                open_leg_net=open_metrics["open_leg_net"],
                open_leg_net_pct=open_metrics["open_leg_net_pct"],
                target_cycle_net_pct=open_metrics["target_cycle_net_pct"],
                gross_pnl=gross_pnl,
                estimated_fee=estimated_fee,
                net_pnl=net_pnl,
                net_return_pct=net_return_pct,
                buy_slippage_pct=buy_slippage_pct,
                sell_slippage_pct=sell_slippage_pct,
                total_slippage_pct=total_slippage_pct,
                tick_to_open_order_ms=tick_to_open_order_ms,
                open_order_ms=open_order_ms,
                buy_order_ms=buy_order_ms,
                sell_order_ms=sell_order_ms,
            )
            if net_pnl <= 0 or sell_result["price"] <= buy_result["price"]:
                logger.warning(
                    "⚠️ %s 开仓成交质量不合格，立即平仓: 净PnL=$%.4f 买@%.8f 卖@%.8f",
                    sym, net_pnl, buy_result["price"], sell_result["price"],
                )
                self.risk.mark_bad_entry(sym)
                await self._force_close_filled_position(position, reason="开仓成交质量不合格")
                return
            logger.info(f"📒 持仓记录: {sym} (共 {self.risk.position_count} 笔)")
        except Exception as e:
            if sym not in self.open_positions:
                self.risk.release_position(sym)
            logger.error("❌ %s 下单失败: %s", sym, e)


# ── 主入口 ────────────────────────────────────────────────

async def main(dry_run: bool = True):
    trader = ArbitrageTrader(dry_run=dry_run)
    await trader.start()

    # 注册信号/市场更新回调
    config.SIGNAL_CALLBACK = trader.on_signal
    config.MARKET_UPDATE_CALLBACK = trader.on_market_update
    config.OPEN_POSITIONS_CALLBACK = trader.get_open_symbols
    config.CAN_OPEN_POSITION_CALLBACK = trader.can_open_position

    # 启动 WS 监控（静默模式，信号走回调）
    from arbitrage_ws_async import main as ws_main
    # 在静默模式下 WS 只推信号，不在终端刷屏
    try:
        await ws_main(quiet=True)
    finally:
        await trader.close()


if __name__ == "__main__":
    args = set(sys.argv[1:])
    dry = "--live" not in args
    if "--dry" in args:
        dry = True

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    print("=" * 55)
    print("  跨所套利 — 实盘引擎")
    print(f"  模式: {'🧪 模拟' if dry else '🔴 实盘'}")
    print("=" * 55)

    try:
        asyncio.run(main(dry_run=dry))
    except KeyboardInterrupt:
        print("\n⏹ 用户中断")
    except Exception as e:
        logger.exception("致命错误")
