# Masih Signal Bot

A crypto futures signal engine written in pure Python (standard library only).
It scans the top crypto majors, scores each one with multi-timeframe confluence
analysis, and issues trade signals with entry, stop loss, take profits and
suggested leverage. Every signal is paper-tracked to its outcome, and every
outcome is announced with a data-driven post-mortem explaining why it won or lost.

Live signals are published on Telegram: [@signalmasih](https://t.me/signalmasih)
(paper trading, not financial advice).

## How it works

- **Data:** OKX public REST API. Universe is the top 18 crypto majors by USDT turnover.
- **Analysis:** 1H trend + 15m structure + 5m trigger. EMA 20/50/200, RSI, MACD,
  daily VWAP, swing support/resistance, volume z-score, funding rate and BTC
  regime combine into a confluence score from -100 to +100.
- **Signal filter:** a signal is issued only when the score passes the threshold
  *and* the geometry is clean: stop loss behind market structure with a minimum
  distance of 0.45%, and at least 2.8R of room to the first target.
- **Hybrid entry:** MARKET only when price is already at the level with strong
  momentum; otherwise a LIMIT entry on the pullback (3h validity, no chasing).
- **Trade management:** TP1 at 3R closes half and moves the stop to entry;
  TP2 at 5R. Leverage is derived from stop distance (capped at 50x) so
  liquidation sits well beyond the stop. Suggested risk: at most 1% per trade.
- **Risk controls:** no same-direction duplicate while a signal is active on a
  coin, a 3-hour cooldown after a stop-out, and a cap of 3 concurrent
  same-direction signals to limit correlated exposure.
- **Learning:** all outcomes are stored (result in R including fees, MFE/MAE,
  post-mortem). After 20+ closed trades the bot auto-tunes its threshold and
  per-feature weights from realised expectancy.
- **Interfaces:** Telegram bot (`/signal`, `/top`, `/stats`), a key-protected
  web dashboard, and SQLite storage.

## Backtest

Threshold and entry rules were tuned on 14 days of 5m data across 8 majors:
41 trades, 44% win rate, +0.55R expectancy per trade. Limit entries clearly
beat market entries, which is why market entries require strict momentum
criteria. Backtests are not proof of future performance; live paper results
are the judge.

## Running it

Requires Python 3.10+. No third-party packages.

```bash
cp .env.example .env   # fill in your own values
python3 main.py
```

Configuration is read from environment variables / `.env`:

| Variable | Purpose |
|---|---|
| `TG_TOKEN` | Telegram bot token (from BotFather) |
| `DASHBOARD_KEY` | Key protecting the web dashboard |
| `PORT` | Dashboard port (default 8084) |
| `MARKET_MIN_SCORE` | Minimum score for market entries (default 60) |
| `MIN_SL_PCT` | Minimum stop distance (default 0.0045) |
| `MAX_ACTIVE_SAME_DIR` | Max concurrent same-direction signals (default 3) |

## Disclaimer

This is an experimental paper-trading system. Nothing here is financial
advice, and no signal is certain. Crypto futures are high risk; trade at
your own responsibility.
