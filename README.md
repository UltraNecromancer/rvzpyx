> 📈 **free trading signals — daily picks** — [subscribe here](https://194-242-56-10.sslip.io/m/gh)

# Cross-Exchange Arbitrage — Binance × Gate.io Spread Monitoring and Automated Trading

A cross-exchange spread arbitrage system between Binance and Gate.io USDT perpetual contracts. It monitors both L1 order books in real time over WebSocket, filters abnormal spreads against an EMA baseline, automatically opens positions after signal confirmation, and performs event-driven closing on reversion.

## Architecture

```
┌─────────────────────────────────────────────────────┐
│  arbitrage_ws_async.py         价差监控主程序        │
│  ┌──────────┐  ┌──────────┐  ┌──────────────────┐  │
│  │ Binance   │  │ Gate.io  │  │ 信号生成          │  │
│  │ WS 盘口   │  │ WS 盘口   │  │ · 价差计算        │  │
│  │ bookTicker│  │ bookTicker│  │ · EMA 基线过滤    │  │
│  └──────────┘  └──────────┘  │ · 二次确认        │  │
│                               │ · 平仓回归判断    │  │
│                               └──────┬───────────┘  │
│                                      │ 信号回调      │
└──────────────────────────────────────┼──────────────┘
                                       │
┌──────────────────────────────────────┼──────────────┐
│  trader.py                          ▼  实盘引擎     │
│  ┌──────────┐  ┌──────────┐  ┌──────────────────┐  │
│  │ 风控检查  │  │ 余额检查  │  │ 并发下单          │  │
│  │ · 持仓上限│  │ · 数量归一│  │ · 原生 WS 下单    │  │
│  │ · 冷却黑名单│ │ · L1深度 │  │ · LIMIT IOC 保护  │  │
│  └──────────┘  └──────────┘  │ · 单腿补偿        │  │
│                               └──────────────────┘  │
└─────────────────────────────────────────────────────┘
```

## File Structure

| File | Description |
|------|-------------|
| `arbitrage_ws_async.py` | Main program: dual-exchange WS order book monitoring + signal generation + terminal display |
| `trader.py` | Live trading engine: signal → risk control → order placement → position closing; persists position state |
| `exchange.py` | Exchange API wrapper: native WS order placement (Binance USD-M / Gate perpetual), ccxt REST assistance |
| `config.py` | Centralized configuration: fees, filter parameters, EMA baseline, closing conditions, API keys |
| `risk.py` | Risk module: position limits, balance checks, bad-fill cooldown |
| `analyze_events.py` | Diagnostic log analysis tool; reads `analysis_events.jsonl` |
| `latency_probe.py` | Latency probe tool: DNS/TCP/TLS/HTTP and optional WS connection warm-up |
| `native_ws_order_probe.py` | Native WS order placement latency probe (requires live trading confirmation) |

## Quick Start

### Environment

```bash
pip install websockets aiohttp ccxt python-dotenv
```

Python 3.10+ (uses `dict | None` type syntax).

### Configuration

Copy `.env.example` or set the environment variables directly:

```bash
export BINANCE_API_KEY="your_key"
export BINANCE_SECRET="your_secret"
export GATE_API_KEY="your_key"
export GATE_SECRET="your_secret"
```

Core parameters are in `config.py`:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `MIN_SPREAD_PCT` | 0.1 | Minimum gross spread threshold |
| `OPEN_CONFIRM_TICKS` | 2 | Number of consecutive confirmations required for an opening signal |
| `SPREAD_BASELINE_MIN_EDGE_PCT` | 1.0 | Minimum required deviation from the EMA baseline |
| `MAX_ENTRY_LEG_SLIPPAGE_PCT` | 0.5 | Maximum slippage for the opening IOC protection price |
| `MAX_POSITION_PER_SYMBOL_USD` | 20 | Maximum position per symbol |
| `MAX_OPEN_POSITIONS` | 2 | Maximum number of simultaneous positions |

### Running

```bash
# 纯监控模式（终端显示信号，不下单）
python arbitrage_ws_async.py

# 模拟交易（打印不下单）
python trader.py --dry

# 实盘模式
python trader.py --live
```

## Strategy Logic

### Opening Positions

1. The spread exceeds fees + the EMA baseline deviation threshold.
2. The condition is met for `OPEN_CONFIRM_TICKS` consecutive times (to filter out false breakouts).
3. Risk checks pass (position count, balance, L1 depth).
4. Concurrently place LIMIT IOC protection orders on both exchanges.
5. If either leg is unfilled → compensate by closing the filled leg, and put the symbol into cooldown.

### Closing Positions (Event-Driven)

- When the order book of a held symbol updates, calculate the remaining spread in real time.
- Trigger closing when both the reversion target and the fee-safety target are met.
- Close both legs concurrently with market orders.

## Technical Features

- **Native WebSocket order placement**: bypasses REST API latency; both Binance/Gate use the exchanges’ WS order placement interfaces.
- **Async concurrency**: dual-exchange order book listening, signal processing, and order placement all run concurrently via asyncio.
- **EMA baseline filtering**: recursively updates the spread EMA and only trades spreads that deviate significantly from normal.
- **Single-leg compensation**: if opening fails, automatically closes the filled leg in reverse to prevent naked exposure.
- **Position persistence**: local `open_positions.json`; continues monitoring and closing after restart.

## License

MIT

---

### 📡 Follow

free trading signals — daily picks → https://194-242-56-10.sslip.io/m/gh
