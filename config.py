"""
跨所套利 — 集中配置
修改此文件即可调整所有参数，无需改动主逻辑。
"""
import os

# 尝试加载 .env 文件（可选依赖）
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

from dataclasses import dataclass, field
from typing import Optional

# ============================================================
# 网络
# ============================================================
# Windows 本地开发自动走代理，服务器（Linux）直连
import sys
_proxy = "http://127.0.0.1:7890" if sys.platform == "win32" else None
PROXY: Optional[str] = os.getenv("ARBITRAGE_PROXY", _proxy)  # 环境变量可覆盖

# ============================================================
# 交易所
# ============================================================
BINANCE_WS = "wss://fstream.binance.com/ws/!bookTicker"
GATE_WS = "wss://fx-ws.gateio.ws/v4/ws/usdt"
GATE_CONTRACTS_URL = "https://api.gateio.ws/api/v4/futures/usdt/contracts"

# ============================================================
# 显示
# ============================================================
TOP_N = 15                     # 终端显示前 N 名
DISPLAY_INTERVAL = 3.0         # 终端显示刷新间隔（秒），不影响交易处理
LIFETIME_REPORT_INTERVAL = 60  # 寿命统计间隔（秒）

# ============================================================
# 过滤（实盘用）
# ============================================================
MIN_SPREAD_PCT = 0.1           # 最低毛价差（%）

# 双边手续费率（taker，小数。0.0005 = 0.05%）
BINANCE_TAKER_FEE = 0.0005     # Binance USDT 合约默认 taker
GATE_TAKER_FEE = 0.0005        # Gate 永续合约默认 taker
# 总手续费 = BINANCE_TAKER_FEE + GATE_TAKER_FEE
# 价差必须 > 总手续费才有净利润

# 数量 / 名义价值过滤（避免小额假信号）
MIN_QTY_TOKENS = 0             # 最小可成交 token 数量（0 = 不过滤）
MIN_NOTIONAL_USD = 10.0        # 最小名义价值（USD）— 量 × 价
# 开仓黑名单：这些 symbol 不产生新开仓信号，但不影响已有持仓的平仓监控
# 示例: OPEN_SYMBOL_BLACKLIST = {"BLESSUSDT", "BRKBUSDT"}
OPEN_SYMBOL_BLACKLIST = set()
OPEN_MIN_L1_DEPTH_RATIO = 10.0 # 开仓 L1 双边深度至少为实际下单数量的 N 倍（0 = 不过滤）
# 开仓保护：市价改为限价 IOC，买价最多上浮、卖价最多下浮该比例；0 表示沿用市价
MAX_ENTRY_LEG_SLIPPAGE_PCT = 0.5
# 开仓信号连续确认：同一 symbol+方向 连续满足 N 次才推送给 trader，过滤单 tick 虚价差
OPEN_CONFIRM_TICKS = 2
# 确认推进时，未更新的那一边报价超过该秒数视为陈旧，不推进计数，防止单边 WS 卡死
MAX_QUOTE_STALE_SECONDS = 2.0

# 每个 symbol+方向的价差 EMA 基线过滤：只交易明显高于自身近期常态的价差
SPREAD_BASELINE_TAU_SECONDS = 300.0      # EMA 时间常数，越大越稳定
SPREAD_BASELINE_WARMUP_SAMPLES = 60      # 每个 symbol+方向至少观察 N 次后才允许开仓
SPREAD_BASELINE_MIN_EDGE_PCT = 1.0       # 当前 tick 毛价差至少高于 EMA 基线多少百分点
SPREAD_BASELINE_DEV_MULT = 3.0           # 当前价差至少高于基线 N 倍平均波动
SPREAD_BASELINE_STALE_SECONDS = 900.0    # 基线太久未更新则重新热身

# ============================================================
# 信号回调（未来 trader 模块接入点）
# ============================================================
# 设为 None 则不做回调（纯监控模式）
# 格式: async def callback(signal: dict) -> None
# signal 字典包含: symbol, spread_pct, net_spread_pct, direction,
#                  buy_exchange, sell_exchange, buy_price, sell_price,
#                  max_qty, notional_usd, timestamp
SIGNAL_CALLBACK = None

# 市场更新回调（给 trader 事件驱动平仓用）
# 格式: async def callback(symbol: str, orderbook: dict) -> None
# orderbook = {"binance": {bid, ask, bid_qty, ask_qty, ts}, "gate": {...}}
MARKET_UPDATE_CALLBACK = None
# 持仓查询回调（给监控侧跳过已有仓位的开仓信号计算）
# 格式: def callback() -> set[str]
OPEN_POSITIONS_CALLBACK = None
# 是否还能开新仓回调（持仓满时监控侧直接跳过开仓计算）
# 格式: def callback() -> bool
CAN_OPEN_POSITION_CALLBACK = None

# ============================================================
# 平仓参数
# ============================================================
# 价差回归比例：0.3 表示从异常价差回落到“基线 + 偏离幅度的30%”时平仓
CLOSE_SPREAD_RETRACE_RATIO = 0.3
# 平仓目标额外要求至少覆盖开仓+平仓四腿手续费，并保留该净利润缓冲（百分点）
CLOSE_MIN_NET_PROFIT_BUFFER_PCT = 0.2
# 平仓 L1 深度过滤：两条平仓腿的 bid/ask 数量都需覆盖持仓数量的该比例
CLOSE_REQUIRE_L1_DEPTH = True
CLOSE_MIN_L1_DEPTH_RATIO = 1.0
# 平仓盘口必须更严格新鲜，避免一边旧盘口触发市价平仓
CLOSE_STALE_SECONDS = 1.0

# 开仓单腿失败/成交质量不合格后对该 symbol 冷却，避免同一异常盘口连续重开
BAD_ENTRY_COOLDOWN_SECONDS = 180.0

# ============================================================
# 交易所 API（实盘用）
# ============================================================
# 交易所 API（实盘用）— 从环境变量读取
# 设置方式：
#   export BINANCE_API_KEY="your_key"
#   export BINANCE_SECRET="your_secret"
#   或创建 .env 文件（需 pip install python-dotenv）
BINANCE_API_KEY = os.getenv("BINANCE_API_KEY", "")
BINANCE_SECRET = os.getenv("BINANCE_SECRET", "")
GATE_API_KEY = os.getenv("GATE_API_KEY", "")
GATE_SECRET = os.getenv("GATE_SECRET", "")

# 是否启用实盘（False = 模拟模式，只打印不下单）
LIVE_TRADING = False

# ============================================================
# 交易参数
# ============================================================
MAX_POSITION_PER_SYMBOL_USD = 20       # 单币对最大仓位
MAX_OPEN_POSITIONS = 2                  # 最大同时持仓币对数
MAX_TOTAL_EXPOSURE_USD = 1000           # 总敞口上限
ORDER_TIMEOUT_SECONDS = 5               # 下单超时
LEVERAGE = 1                            # 杠杆倍数（1=现货等价）
BALANCE_REFRESH_SECONDS = 600           # 余额后台刷新间隔（秒，默认10分钟）

# ============================================================
# 日志
# ============================================================
TRADE_LOG = "trades.log"                # 成交记录
ANALYSIS_LOG = "analysis_events.jsonl"   # 结构化诊断日志（JSON Lines）
POSITION_STATE_FILE = "open_positions.json"  # 本地持仓状态，用于重启后继续平仓
