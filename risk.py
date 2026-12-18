# 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
"""
跨所套利 — 风控模块
在下单前校验信号是否安全可执行。
"""
import time
from dataclasses import dataclass
import config
import logging

logger = logging.getLogger("risk")


@dataclass
class RiskResult:
    passed: bool
    reason: str = ""


class RiskManager:
    """信号风控校验器 — 净利、名义价值、余额、持仓去重。"""

    def __init__(self, reject_cooldown: float = 30.0):
        self._open_positions: set[str] = set()
        self._rejected: dict[str, float] = {}       # symbol → reject_time
        self._bad_entries: dict[str, float] = {}    # symbol → bad_entry_time
        self._reject_cooldown = reject_cooldown

    # ── 公共接口 ──────────────────────────────────────────

    async def check(
        self,
        signal: dict,
        binance_balance: dict,
        gate_balance: dict,
    ) -> RiskResult:
        """
        检查信号是否可以执行。

        校验顺序（快速失败）:
          ① 名义价值 >= MIN
          ② 同 symbol 无已有持仓
          ③ 被拒冷却期内不重复检查
          ④ 买卖双方余额足够
        """
        sym = signal.get("symbol", "")

        # ① 名义价值下限
        notional = signal.get("notional_usd", 0)
        if notional < config.MIN_NOTIONAL_USD:
            return RiskResult(False, f"名义价值 ${notional:.0f} < ${config.MIN_NOTIONAL_USD}")

        # ③ 已达持仓上限
        if len(self._open_positions) >= config.MAX_OPEN_POSITIONS:
            return RiskResult(False, "持仓已满")

        # ④ 持仓去重
        if sym in self._open_positions:
            return RiskResult(False, "已有持仓")

        # ⑤ 被拒冷却（同 symbol 30s 内不再重复检查）
        last_reject = self._rejected.get(sym, 0)
        if time.time() - last_reject < self._reject_cooldown:
            return RiskResult(False, "冷却中")

        # ⑥ 坏成交冷却：刚因真实成交质量不合格强平的 symbol，暂不重复开仓
        bad_entry_cooldown = float(getattr(config, "BAD_ENTRY_COOLDOWN_SECONDS", 0) or 0)
        last_bad_entry = self._bad_entries.get(sym, 0)
        bad_entry_elapsed = time.time() - last_bad_entry
        if bad_entry_cooldown > 0 and bad_entry_elapsed < bad_entry_cooldown:
            remaining = bad_entry_cooldown - bad_entry_elapsed
            return RiskResult(False, f"坏成交冷却中 ({remaining:.1f}s)")

        # ⑦ 双边余额检查（1x 杠杆下买卖都需要保证金）
        buy_ex = signal.get("buy_exchange", "")
        sell_ex = signal.get("sell_exchange", "")
        buy_balance = binance_balance if buy_ex == "binance" else gate_balance
        sell_balance = binance_balance if sell_ex == "binance" else gate_balance

        cost = signal.get("buy_price", 0) * signal.get("max_qty", 0)

        usdt_buy = float(buy_balance.get("USDT", {}).get("free", 0))
        if usdt_buy < cost:
            self._rejected[sym] = time.time()
            return RiskResult(False, f"{buy_ex} 余额不足: ${usdt_buy:.0f} < ${cost:.0f}")

        usdt_sell = float(sell_balance.get("USDT", {}).get("free", 0))
        if usdt_sell < cost:
            self._rejected[sym] = time.time()
            return RiskResult(False, f"{sell_ex} 余额不足: ${usdt_sell:.0f} < ${cost:.0f}")

        return RiskResult(True)

    # ── 持仓管理 ──────────────────────────────────────────

    def open_position(self, symbol: str):
        """下单成功后记录持仓。"""
        self._open_positions.add(symbol)
        logger.info(f"📒 持仓记录: {symbol} (共 {len(self._open_positions)} 笔)")

    def reserve_position(self, symbol: str):
        """风控通过后立即预占仓位，避免连续信号穿透上限。"""
        self._open_positions.add(symbol)

    def release_position(self, symbol: str):
        """下单失败或放弃时释放预占仓位。"""
        self._open_positions.discard(symbol)

    def close_position(self, symbol: str):
        """平仓后删除记录（Phase 5 接入）。"""
        self._open_positions.discard(symbol)

    def mark_bad_entry(self, symbol: str):
        """真实成交质量不合格后标记冷却，避免同一 symbol 连续重开。"""
        self._bad_entries[symbol] = time.time()

    def is_bad_entry_cooling(self, symbol: str) -> bool:
        """返回 symbol 是否仍处于坏成交冷却期。"""
        bad_entry_cooldown = float(getattr(config, "BAD_ENTRY_COOLDOWN_SECONDS", 0) or 0)
        if bad_entry_cooldown <= 0:
            return False
        last_bad_entry = self._bad_entries.get(symbol, 0)
        return last_bad_entry > 0 and time.time() - last_bad_entry < bad_entry_cooldown

    def has_position(self, symbol: str) -> bool:
        return symbol in self._open_positions

    @property
    def position_count(self) -> int:
        return len(self._open_positions)
