# Arcus Python Good-Fill Market Maker (`arcus_mm_py`)

Python 3.11+ HFT market-making bot for Arcus Perpetuals with a concurrent **Hyperliquid lead venue** (`wss://api.hyperliquid.xyz/ws`, fast `bbo` + `trades`), live lead-lag move measurement (`lead_lag_moves.csv`), and all 4 toxic-flow defenses (`500ms` markout, event-driven Cont–Kukanov–Stoikov OFI, hard VPIN pull, and 3-hit same-side fill-streak breaker).

## Quick Start

```bash
pip install -r requirements.txt

# 1. Run self-tests
python3 test_py_bot.py

# 2. Paper mode with Hyperliquid lead feed (auto-maps HOOD-USD -> xyz:HOOD, BTC-USD -> BTC)
python3 bot.py --env .env --market HOOD-USD

# 3. Override Hyperliquid coin or enable LIVE mode
python3 bot.py --env .env --market HOOD-USD --hl-coin xyz:HOOD --live

# 4. Analyze fill quality (Green vs Blue line) + Hyperliquid lead-lag follow rate
python3 analyze_fills.py fill_markouts.csv --lead-csv lead_lag_moves.csv --out fill_quality_report.png
```
