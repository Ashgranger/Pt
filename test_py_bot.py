"""Automated verification suite for Arcus Python Good-Fill MM Bot + Hyperliquid Lead Venue."""
from __future__ import annotations

import os
import tempfile

from analyze_fills import analyze
from config import Config, MarketMeta, default_hl_coin_for_market
from good_fill_engine import FillContext, FillMarkoutForensics, GoodFillEngine
from hyperliquid_lead import LeadLagTracker
from signer import Ed25519Signer


def test_signer_and_coin_mapping() -> None:
    assert default_hl_coin_for_market("HOOD-USD") == "xyz:HOOD"
    assert default_hl_coin_for_market("SNDK-USD") == "xyz:SNDK"
    assert default_hl_coin_for_market("BTC-USD") == "BTC"
    assert default_hl_coin_for_market("HYPE-USD") == "HYPE"

    key_hex = "11" * 32
    addr = "0xAbCdEf0123456789aBcDeF0123456789AbCdEf01"
    s = Ed25519Signer(key_hex, addr, 0)
    m = MarketMeta(market_id=18, name="HOOD-USD", tick=0.01, step=1e-7)
    ts = 1700000000000000000
    gtt = 1700000060000000

    p = s.build_place(m, "BUY", 72.49, 0.5, gtt, "ALO", False, ts_override=ts)
    c = s.build_cancel(m, "ord_123", ts_override=ts)
    mod = s.build_modify(m, "ord_123", "BUY", 72.50, 0.5, gtt, False, ts_override=ts)
    assert len(s.api_key) == 64 and len(p["signature"]) == 128 and len(c["signature"]) == 128 and len(mod["signature"]) == 128
    print(f"PY_SIGNER_OK | apiKey={s.api_key[:16]}... placeSig={p['signature'][:16]}...")


def test_hyperliquid_lead_and_all_4_gaps() -> None:
    cfg = Config(address="0x" + "1" * 40, signing_key_hex="11" * 32, dry_run=True)
    m = MarketMeta(market_id=18, name="HOOD-USD", tick=0.01, step=1e-7)

    # 1. Hyperliquid LeadLagTracker measures impulse, follow rate, pass-through, and lag_ms
    with tempfile.TemporaryDirectory() as td:
        lead_csv = os.path.join(td, "lead_lag_moves.csv")
        lt = LeadLagTracker("xyz:HOOD", impulse_min_bps=1.5, csv_path=lead_csv)
        lt.on_hl_bbo(74.09, 74.11, 74.10, 100.0) # baseline
        shock = lt.on_hl_bbo(74.12, 74.14, 74.10, 100.2) # +4.05 bps HL jump before Arcus moves!
        assert shock >= 2.5
        lt.on_arcus_mid(74.11, 100.45)  # +250ms: Arcus up +1.35b
        lt.on_arcus_mid(74.12, 100.70)  # +500ms: Arcus up +2.70b (>50% of 4.05b -> lag ~500ms)
        lt.on_arcus_mid(74.13, 101.30)  # +1s
        lt.on_arcus_mid(74.13, 102.30)  # +2s
        done_l = lt.on_arcus_mid(74.13, 105.30) # +5s mature
        assert len(done_l) == 1 and done_l[0].followed and done_l[0].lag_ms > 0.0
        assert lt.follow_rate_pct == 100.0 and lt.avg_pass_through > 0.8

        # 2. HL Lead Shield pulls ASK immediately on +3.0b HL shock
        eng = GoodFillEngine(cfg)
        eng.on_bbo(74.08, 74.12, 10.0, 10.0, 0.0, 200.0)
        pl_hl = eng.decide(74.08, 74.12, 0.0, m, 0.0, 0.0, 0.0, 200.0, hl_shock_bps=3.0)
        assert pl_hl.ask is None and "hl_lead_up" in eng.last_status.shield

        # 3. Gap 2: True event-driven Cont-Kukanov-Stoikov OFI shield
        eng_ofi = GoodFillEngine(cfg)
        eng_ofi.on_bbo(74.08, 74.12, 10.0, 10.0, 0.0, 300.0)
        # Bid drops a tick (bid queue wiped) and ask size jumps -> strongly negative OFI
        eng_ofi.on_bbo(74.07, 74.12, 2.0, 35.0, -0.8, 300.2)
        assert eng_ofi.ofi_norm <= -0.72
        pl_ofi = eng_ofi.decide(74.07, 74.12, -0.8, m, 0.0, 0.0, 0.0, 300.2)
        assert pl_ofi.bid is None and "ofi_dn" in eng_ofi.last_status.shield

        # 4. Gap 3: Hard VPIN pull trigger (|vpin| >= 0.75)
        eng_vpin = GoodFillEngine(cfg)
        eng_vpin.on_bbo(74.08, 74.12, 10.0, 10.0, 0.0, 400.0)
        eng_vpin.on_trade(False, 10.0, 74.08, 400.1) # $740 sell bucket -> vpin = -1.0
        pl_vpin = eng_vpin.decide(74.08, 74.12, 0.0, m, 0.0, 0.0, 0.0, 400.2)
        assert pl_vpin.bid is None and "vpin_dn" in eng_vpin.last_status.shield

        # 5. Gap 4: 3 consecutive same-side fills in 45s -> buy_streak lock!
        eng_st = GoodFillEngine(cfg)
        eng_st.on_bbo(74.08, 74.12, 10.0, 10.0, 0.0, 500.0)
        eng_st.on_fill(True, 74.08, False, 501.0)
        eng_st.on_fill(True, 74.08, False, 505.0)
        eng_st.on_fill(True, 74.08, False, 510.0)
        pl_st = eng_st.decide(74.08, 74.12, 0.0, m, 0.0, 0.0, 0.0, 511.0)
        assert pl_st.bid is None and "buy_streak" in eng_st.last_status.shield

        # 6. Gap 1: 500ms markout catches latency-arb pickoff + analyzer runs cleanly
        csv_p = os.path.join(td, "fill_markouts.csv")
        png_p = os.path.join(td, "report.png")
        fmon = FillMarkoutForensics(csv_p)
        fmon.on_fill(FillContext("12-19 10:00:00", True, False, 0.47, 74.08, 74.10, 5.4, 0.1, 0.1, 0.0, 0.0, 1.5, 0.5, 0.0, "CALM_MR", "clean"), 100.0)
        fmon.on_mid(74.10, 100.6); fmon.on_mid(74.10, 101.2); fmon.on_mid(74.11, 105.5); fmon.on_mid(74.11, 115.5)
        d1 = fmon.on_mid(74.10, 130.5)
        assert len(d1) == 1 and d1[0].verdict == "GOOD" and d1[0].mo_500ms_bps > 2.0

        fmon.on_fill(FillContext("12-19 10:01:00", True, False, 0.47, 74.10, 74.10, 2.7, 0.0, -0.1, 0.0, -2.5, 2.0, -0.5, 0.0, "CALM_MR", "clean"), 200.0)
        fmon.on_mid(74.05, 200.55) # -6.75 bps inside 550ms!
        fmon.on_mid(74.04, 201.2); fmon.on_mid(74.02, 205.5); fmon.on_mid(74.00, 215.5)
        d2 = fmon.on_mid(74.00, 230.5)
        assert len(d2) == 1 and d2[0].verdict == "BAD" and d2[0].why == "LATENCY_ARB_500MS_PICKOFF"

        analyze(csv_p, png_p, lead_csv)
        assert os.path.exists(png_p) and os.path.getsize(png_p) > 5000

    print(f"HL_LEAD_AND_4_GAPS_VERIFIED | follow={lt.follow_rate_pct:.0f}% lag={done_l[0].lag_ms:.0f}ms | OFI={eng_ofi.ofi_norm:.2f} | 500ms pickoff PASSED")


if __name__ == "__main__":
    test_signer_and_coin_mapping()
    test_hyperliquid_lead_and_all_4_gaps()
    print("ALL_PYTHON_TESTS_PASSED")
