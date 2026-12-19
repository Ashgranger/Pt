"""Good-Fill HFT Market-Making Engine + Per-Fill Markout Forensics (Python).

Covers all 4 toxic-flow defenses + Hyperliquid lead-venue integration:
  1. 500ms / 1s / 5s / 15s / 30s Markout Forensics + Welford SE & t-stat
  2. True event-driven Cont-Kukanov-Stoikov OFI (queue deltas + price steps)
  3. Hard VPIN pull/widen trigger (|vpin| >= 0.75 pulls exposed side directly)
  4. Same-side fill-streak circuit breaker (3 consecutive fills in 45s -> lock)
  5. Hyperliquid lead-venue basis shock -> FV shift + pre-fill hl_lead shield
  6. FIFO Queue-Position protection + GARCH(1,1) vol + variance-scaled A-S skew
"""
from __future__ import annotations

import csv
import math
import os
from collections import deque
from dataclasses import dataclass
from typing import Deque, List, Optional, Tuple

from config import Config, MarketMeta
from signer import fmt_dec, q_down, q_up


def clamp(x: float, lo: float, hi: float) -> float:
    return lo if x < lo else (hi if x > hi else x)


@dataclass
class DesiredOrder:
    side: str
    price: float
    qty: float
    reduce_only: bool = False
    is_taker: bool = False
    reason: str = ""


@dataclass
class QuotePlan:
    bid: Optional[DesiredOrder] = None
    ask: Optional[DesiredOrder] = None


@dataclass
class EngineStatus:
    state: str = "INIT"
    regime: str = "CALM_MR"
    vpin: float = 0.0
    ofi: float = 0.0
    hl_shock_bps: float = 0.0
    pred_bps: float = 0.0
    fv_shift_bps: float = 0.0
    bid_off_bps: float = 2.0
    ask_off_bps: float = 2.0
    rvol_bps: float = 1.5
    garch_var: float = 2.25
    shield: str = "clean"


@dataclass
class FillContext:
    utc_ts: str
    is_buy: bool
    is_taker: bool
    qty: float
    fill_px: float
    mid_at_fill: float
    spr_bps: float
    obi: float
    ofi: float
    vpin: float
    hl_shock_bps: float
    rvol_bps: float
    pred_bps: float
    inv_before_usd: float
    regime: str
    shield: str


@dataclass
class MaturedFillAudit:
    fill_seq: int
    ctx: FillContext
    edge_bps: float
    mo_500ms_bps: float
    mo_1s_bps: float
    mo_5s_bps: float
    mo_15s_bps: float
    mo_30s_bps: float
    adverse_5s_bps: float
    verdict: str
    why: str


class QueuePositionTracker:
    """Protects resting orders in the front 30% of the FIFO queue from needless repricing."""

    def __init__(self) -> None:
        self._state = {
            True: {"active": False, "price": 0.0, "qty_ahead": 0.0, "init_l1": 1.0},
            False: {"active": False, "price": 0.0, "qty_ahead": 0.0, "init_l1": 1.0},
        }

    def on_order_placed(self, is_buy: bool, price: float, l1_size: float) -> None:
        s = self._state[is_buy]
        s["active"] = True
        s["price"] = price
        s["qty_ahead"] = max(0.0, l1_size)
        s["init_l1"] = max(1e-6, l1_size)

    def on_order_cleared(self, is_buy: bool) -> None:
        s = self._state[is_buy]
        s["active"] = False
        s["qty_ahead"] = 0.0

    def on_trade(self, is_buy_taker: bool, price: float, size: float) -> None:
        target_buy = not is_buy_taker
        s = self._state[target_buy]
        if s["active"] and abs(price - s["price"]) <= 1e-6:
            s["qty_ahead"] = max(0.0, s["qty_ahead"] - size)

    def is_front_of_queue(self, is_buy: bool, current_l1_size: float) -> bool:
        s = self._state[is_buy]
        if not s["active"]:
            return False
        ref = max(s["init_l1"], current_l1_size)
        return ref > 1e-6 and s["qty_ahead"] <= 0.30 * ref


class ShadowBanditObserver:
    """Tracks counterfactual markouts of paused quotes -> Shield Precision & Recall."""

    def __init__(self) -> None:
        self._pending: Deque[Tuple[float, bool, float]] = deque(maxlen=64)
        self._last_ts = {True: 0.0, False: 0.0}
        self._good_streak = {True: 0, False: 0}
        self._bad_streak = {True: 0, False: 0}
        self.tp = 0
        self.fp = 0
        self.fn = 0

    def observe_paused(self, is_buy: bool, touch_px: float, now: float) -> None:
        if touch_px <= 0.0 or (now - self._last_ts[is_buy]) < 4.0:
            return
        self._last_ts[is_buy] = now
        self._pending.append((now, is_buy, touch_px))

    def evaluate(self, mid: float, now: float) -> Tuple[str, str]:
        sig = {True: "NEUTRAL", False: "NEUTRAL"}
        if mid <= 0.0:
            return sig[True], sig[False]
        while self._pending and (now - self._pending[0][0]) >= 20.0:
            ts, is_buy, px = self._pending.popleft()
            if (now - ts) > 90.0:
                continue
            mo = ((mid - px) / px * 10000.0) if is_buy else ((px - mid) / px * 10000.0)
            if mo <= -1.0:
                self.tp += 1
            elif mo >= 0.5:
                self.fp += 1
            if mo >= 1.0:
                self._good_streak[is_buy] += 1
                self._bad_streak[is_buy] = 0
                if self._good_streak[is_buy] >= 3:
                    sig[is_buy] = "EARLY_RELEASE"
                    self._good_streak[is_buy] = 0
            elif mo <= -3.0:
                self._bad_streak[is_buy] += 1
                self._good_streak[is_buy] = 0
                if self._bad_streak[is_buy] >= 2:
                    sig[is_buy] = "EXTEND_LOCK"
                    self._bad_streak[is_buy] = 0
        return sig[True], sig[False]

    def on_unshielded_fill(self, mo_5s_bps: float) -> None:
        if mo_5s_bps <= -1.5:
            self.fn += 1

    @property
    def precision_pct(self) -> float:
        denom = self.tp + self.fp
        return (100.0 * self.tp / denom) if denom > 0 else 100.0

    @property
    def recall_pct(self) -> float:
        denom = self.tp + self.fn
        return (100.0 * self.tp / denom) if denom > 0 else 100.0


class FillMarkoutForensics:
    """Tracks 500ms/1s/5s/15s/30s markouts to separate Blue Line (fill quality) from Green Line."""

    CSV_HEADER = [
        "fill_seq", "utc_ts", "side", "maker", "qty", "fill_px", "mid_at_fill",
        "edge_bps", "mo_500ms_bps", "mo_1s_bps", "mo_5s_bps", "mo_15s_bps", "mo_30s_bps",
        "adverse_5s_bps", "verdict", "why", "spr_bps", "obi", "ofi", "vpin",
        "hl_shock_bps", "rvol_bps", "ens_pred_bps", "inv_before_usd", "regime", "shield",
    ]

    def __init__(self, csv_path: str = "fill_markouts.csv") -> None:
        self.csv_path = csv_path
        self._header_written = False
        self._seq = 0
        self.total_audited = 0
        self.good_count = 0
        self.bad_count = 0
        self._sum_edge = 0.0
        self._sum_mo500 = 0.0
        self._sum_mo5 = 0.0
        self._mean_mo5 = 0.0
        self._m2_mo5 = 0.0
        self._pending: Deque[dict] = deque(maxlen=256)

    def on_fill(self, ctx: FillContext, now: float) -> None:
        if ctx.fill_px <= 0.0:
            return
        ref_mid = ctx.mid_at_fill if ctx.mid_at_fill > 0.0 else ctx.fill_px
        edge = (
            ((ref_mid - ctx.fill_px) / ref_mid * 10000.0)
            if ctx.is_buy
            else ((ctx.fill_px - ref_mid) / ref_mid * 10000.0)
        )
        if ctx.is_taker:
            edge -= 2.25
        self._seq += 1
        self._pending.append({
            "seq": self._seq, "ts": now, "ctx": ctx, "edge": edge,
            "mo500": None, "mo1": None, "mo5": None, "mo15": None,
        })

    def on_mid(self, mid: float, now: float) -> List[MaturedFillAudit]:
        done: List[MaturedFillAudit] = []
        if mid <= 0.0:
            return done
        remaining: Deque[dict] = deque(maxlen=256)
        for pf in self._pending:
            age = now - pf["ts"]
            ctx: FillContext = pf["ctx"]
            mo = (
                ((mid - ctx.fill_px) / ctx.fill_px * 10000.0)
                if ctx.is_buy
                else ((ctx.fill_px - mid) / ctx.fill_px * 10000.0)
            )
            if ctx.is_taker:
                mo -= 2.25
            if pf["mo500"] is None and age >= 0.5:
                pf["mo500"] = mo
            if pf["mo1"] is None and age >= 1.0:
                pf["mo1"] = mo
            if pf["mo5"] is None and age >= 5.0:
                pf["mo5"] = mo
            if pf["mo15"] is None and age >= 15.0:
                pf["mo15"] = mo

            if age >= 30.0:
                mo500 = mo if pf["mo500"] is None else pf["mo500"]
                mo1 = mo if pf["mo1"] is None else pf["mo1"]
                mo5 = mo if pf["mo5"] is None else pf["mo5"]
                mo15 = mo if pf["mo15"] is None else pf["mo15"]
                adv5 = pf["edge"] - mo5
                verdict, why = self._classify(ctx, pf["edge"], mo500, mo5, mo15, adv5)
                aud = MaturedFillAudit(
                    fill_seq=pf["seq"], ctx=ctx, edge_bps=pf["edge"],
                    mo_500ms_bps=mo500, mo_1s_bps=mo1, mo_5s_bps=mo5, mo_15s_bps=mo15, mo_30s_bps=mo,
                    adverse_5s_bps=adv5, verdict=verdict, why=why,
                )
                self.total_audited += 1
                if verdict == "GOOD":
                    self.good_count += 1
                elif verdict == "BAD":
                    self.bad_count += 1
                self._sum_edge += aud.edge_bps
                self._sum_mo500 += aud.mo_500ms_bps
                self._sum_mo5 += aud.mo_5s_bps
                delta = aud.mo_5s_bps - self._mean_mo5
                self._mean_mo5 += delta / self.total_audited
                self._m2_mo5 += delta * (aud.mo_5s_bps - self._mean_mo5)
                self._append_csv(aud)
                done.append(aud)
            else:
                remaining.append(pf)
        self._pending = remaining
        return done

    @staticmethod
    def _classify(
        ctx: FillContext, edge: float, mo500: float, mo5: float, mo15: float, adv5: float
    ) -> Tuple[str, str]:
        if mo5 >= 0.0 and mo15 >= -0.5:
            if edge >= 1.5 and adv5 <= 1.0:
                return "GOOD", "CLEAN_SPREAD_CAPTURE"
            if mo15 > edge + 1.0:
                return "GOOD", "FAVORABLE_MEAN_REVERT"
            return "GOOD", "REPEATABLE_MAKER_FILL"
        if mo5 >= -1.5 and mo15 >= -2.5:
            return "MIXED", ("MILD_ADVERSE_DRIFT" if adv5 > 2.0 else "TIGHT_EDGE_NOISE")
        signed_vpin = ctx.vpin if ctx.is_buy else -ctx.vpin
        signed_ofi = ctx.ofi if ctx.is_buy else -ctx.ofi
        signed_hl = ctx.hl_shock_bps if ctx.is_buy else -ctx.hl_shock_bps
        signed_pred = ctx.pred_bps if ctx.is_buy else -ctx.pred_bps
        if ctx.is_taker:
            return "BAD", "TAKER_CROSS_SLIP"
        if mo500 <= -3.0:
            return "BAD", "LATENCY_ARB_500MS_PICKOFF"
        if signed_hl <= -1.2:
            return "BAD", "HL_LEAD_ARBITRAGE"
        if signed_vpin <= -0.50:
            return "BAD", "ADVERSE_SWEEP_VPIN"
        if signed_ofi <= -0.55:
            return "BAD", "ADVERSE_OFI_PRESSURE"
        if signed_pred <= -1.2:
            return "BAD", "ADVERSE_MOMENTUM_ENS"
        if ctx.rvol_bps >= 4.0:
            return "BAD", "HIGH_VOL_SHOCK"
        if ctx.regime in ("TOXIC", "LIQ_SHOCK"):
            return "BAD", "TOXIC_REGIME_HIT"
        if adv5 >= 3.0:
            return "BAD", "FAST_QUEUE_RUNOVER"
        return "BAD", "UNEXPLAINED_ADVERSE_JUMP"

    def _append_csv(self, a: MaturedFillAudit) -> None:
        if not self.csv_path:
            return
        if not self._header_written:
            need_hdr = not os.path.exists(self.csv_path) or os.path.getsize(self.csv_path) == 0
            if need_hdr:
                with open(self.csv_path, "w", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerow(self.CSV_HEADER)
            self._header_written = True
        with open(self.csv_path, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                a.fill_seq, a.ctx.utc_ts, "BUY" if a.ctx.is_buy else "SELL",
                0 if a.ctx.is_taker else 1, fmt_dec(a.ctx.qty), fmt_dec(a.ctx.fill_px),
                fmt_dec(a.ctx.mid_at_fill), round(a.edge_bps, 4), round(a.mo_500ms_bps, 4),
                round(a.mo_1s_bps, 4), round(a.mo_5s_bps, 4), round(a.mo_15s_bps, 4),
                round(a.mo_30s_bps, 4), round(a.adverse_5s_bps, 4), a.verdict, a.why,
                round(a.ctx.spr_bps, 4), round(a.ctx.obi, 4), round(a.ctx.ofi, 4),
                round(a.ctx.vpin, 4), round(a.ctx.hl_shock_bps, 4), round(a.ctx.rvol_bps, 4),
                round(a.ctx.pred_bps, 4), round(a.ctx.inv_before_usd, 2),
                a.ctx.regime, a.ctx.shield,
            ])

    @property
    def good_rate_pct(self) -> float:
        return (100.0 * self.good_count / self.total_audited) if self.total_audited else 0.0

    @property
    def avg_mo500ms_bps(self) -> float:
        return (self._sum_mo500 / self.total_audited) if self.total_audited else 0.0

    @property
    def avg_mo5s_bps(self) -> float:
        return (self._sum_mo5 / self.total_audited) if self.total_audited else 0.0

    @property
    def mo5s_se_bps(self) -> float:
        if self.total_audited < 2:
            return 0.0
        var = max(0.0, self._m2_mo5 / (self.total_audited - 1))
        return math.sqrt(var / self.total_audited)

    @property
    def mo5s_t_stat(self) -> float:
        se = self.mo5s_se_bps
        return (self._mean_mo5 / se) if (self.total_audited >= 2 and se > 1e-9) else 0.0


class GoodFillEngine:
    """Core Python HFT Market-Making Engine with all 4 toxic-flow defenses + HL lead venue."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.queue_tracker = QueuePositionTracker()
        self.shadow_bandit = ShadowBanditObserver()
        self.last_status = EngineStatus()

        # Orderbook, microprice, and true CKS OFI state
        self._ema_bid_sz = 0.0
        self._ema_ask_sz = 0.0
        self._prev_bid_px = 0.0
        self._prev_ask_px = 0.0
        self._prev_bid_sz = 0.0
        self._prev_ask_sz = 0.0
        self._prev_obi = 0.0
        self._d_obi = 0.0
        self._micro_bps = 0.0
        self._evap_imb = 0.0
        self._ofi_events: Deque[Tuple[float, float]] = deque(maxlen=256)
        self.ofi_norm = 0.0

        self._spoof_until = 0.0
        self._last_obi_flip_ts = 0.0
        self._last_trade_ts = 0.0
        self._evap_buy_until = 0.0
        self._evap_sell_until = 0.0

        # Trades, VPIN, Hawkes intensity
        self._trades: Deque[Tuple[float, bool, float]] = deque()
        self._vpin_b = 0.0
        self._vpin_s = 0.0
        self._vpin_buckets: Deque[float] = deque(maxlen=8)
        self._hawkes_b = 0.0
        self._hawkes_s = 0.0
        self._hawkes_ts = 0.0

        # Volatility (GARCH(1,1) + 10s sample vol) & Winner's Curse floor
        self._last_bar_ts = 0.0
        self._prev_bar_mid = 0.0
        self._ret_10s_bps = 0.0
        self._rets: Deque[float] = deque(maxlen=30)
        self.garch_var = 2.25
        self.garch_vol = 1.5
        self.rvol = 1.5
        self._curse_bps = {True: 0.5, False: 0.5}
        self._pending_mo: Deque[Tuple[float, bool, float]] = deque(maxlen=64)

        # Cooldowns, toxic freeze, and same-side fill-streak breaker
        self._buy_lock_until = 0.0
        self._sell_lock_until = 0.0
        self._freeze_until = 0.0
        self._stop_latch_until = 0.0
        self._recent_toxic: Deque[float] = deque()
        self._recent_fills: Deque[Tuple[float, bool]] = deque(maxlen=32)
        self._streak_tag = {True: "", False: ""}

    def on_bbo(
        self, bid_px: float, ask_px: float, bid_sz: float, ask_sz: float, obi: float, now: float
    ) -> None:
        if bid_px > 0.0 and ask_px > bid_px and (bid_sz + ask_sz) > 1e-9:
            mid = 0.5 * (bid_px + ask_px)
            micro = (bid_px * ask_sz + ask_px * bid_sz) / (bid_sz + ask_sz)
            self._micro_bps = clamp((micro - mid) / mid * 10000.0, -8.0, 8.0)

        # Spoof detector: extreme OBI flip without real trades
        if abs(obi) >= 0.88 and (now - self._last_trade_ts) > 1.5:
            if (self._prev_obi * obi) < 0.0 and (now - self._last_obi_flip_ts) <= 0.65:
                self._spoof_until = max(self._spoof_until, now + 4.0)
            self._last_obi_flip_ts = now

        if self._ema_bid_sz <= 0.0:
            self._ema_bid_sz = max(1e-6, bid_sz)
            self._ema_ask_sz = max(1e-6, ask_sz)
            self._prev_bid_px, self._prev_ask_px = bid_px, ask_px
            self._prev_bid_sz, self._prev_ask_sz = bid_sz, ask_sz
            self._prev_obi = obi
            return

        # True event-driven Cont-Kukanov-Stoikov OFI (queue deltas + price tick steps)
        if bid_px > self._prev_bid_px:
            e_b = bid_sz
        elif bid_px < self._prev_bid_px:
            e_b = -self._prev_bid_sz
        else:
            e_b = bid_sz - self._prev_bid_sz

        if ask_px < self._prev_ask_px:
            e_a = ask_sz
        elif ask_px > self._prev_ask_px:
            e_a = -self._prev_ask_sz
        else:
            e_a = ask_sz - self._prev_ask_sz

        ofi_raw = e_b - e_a
        self._ofi_events.append((now, ofi_raw))
        while self._ofi_events and (now - self._ofi_events[0][0]) > 2.0:
            self._ofi_events.popleft()
        denom = max(1e-6, self._ema_bid_sz + self._ema_ask_sz)
        self.ofi_norm = clamp(sum(v for _, v in self._ofi_events) / (2.0 * denom), -1.0, 1.0)

        d_obi = obi - self._prev_obi
        self._d_obi = 0.60 * self._d_obi + 0.40 * d_obi

        b_ratio = clamp(bid_sz / max(1e-6, self._ema_bid_sz), 0.0, 2.0)
        a_ratio = clamp(ask_sz / max(1e-6, self._ema_ask_sz), 0.0, 2.0)
        self._evap_imb = 0.50 * self._evap_imb + 0.50 * clamp((b_ratio - a_ratio) * 0.6, -1.0, 1.0)

        bid_not_imp = bid_px <= self._prev_bid_px
        ask_not_imp = ask_px >= self._prev_ask_px
        if bid_not_imp and bid_sz < self._ema_bid_sz * self.cfg.evap_ratio and d_obi <= -self.cfg.obi_snap_thresh and obi < -0.50:
            self._evap_buy_until = max(self._evap_buy_until, now + 2.0)
        elif ask_not_imp and ask_sz < self._ema_ask_sz * self.cfg.evap_ratio and d_obi >= self.cfg.obi_snap_thresh and obi > 0.50:
            self._evap_sell_until = max(self._evap_sell_until, now + 2.0)

        self._ema_bid_sz += 0.10 * (max(1e-6, bid_sz) - self._ema_bid_sz)
        self._ema_ask_sz += 0.10 * (max(1e-6, ask_sz) - self._ema_ask_sz)
        self._prev_bid_px, self._prev_ask_px = bid_px, ask_px
        self._prev_bid_sz, self._prev_ask_sz = bid_sz, ask_sz
        self._prev_obi = obi

    def on_trade(self, is_buy: bool, size: float, price: float, now: float) -> None:
        notl = size * price
        if notl <= 0.0:
            return
        self._last_trade_ts = now
        self.queue_tracker.on_trade(is_buy, price, size)

        dt = max(0.0, now - self._hawkes_ts) if self._hawkes_ts > 0.0 else 0.0
        decay = math.exp(-dt / 2.5)
        self._hawkes_b *= decay
        self._hawkes_s *= decay
        w = min(5.0, notl / 100.0)
        if is_buy:
            self._hawkes_b += w
            self._vpin_b += notl
        else:
            self._hawkes_s += w
            self._vpin_s += notl
        self._hawkes_ts = now

        self._trades.append((now, is_buy, notl))
        while self._trades and (now - self._trades[0][0]) > 5.0:
            self._trades.popleft()

        tot = self._vpin_b + self._vpin_s
        if tot >= self.cfg.vpin_bucket_usd:
            self._vpin_buckets.append((self._vpin_b - self._vpin_s) / tot)
            self._vpin_b = 0.0
            self._vpin_s = 0.0

    def on_fill(self, is_buy: bool, fill_px: float, is_taker: bool, now: float) -> None:
        if not is_taker and fill_px > 0.0:
            self._pending_mo.append((now, is_buy, fill_px))
            # Gap 4 fix: Consecutive same-side fill-streak breaker!
            self._recent_fills.append((now, is_buy))
            while self._recent_fills and (now - self._recent_fills[0][0]) > self.cfg.streak_window_s:
                self._recent_fills.popleft()
            streak = 0
            for _, side_b in reversed(self._recent_fills):
                if side_b == is_buy:
                    streak += 1
                else:
                    break
            if streak >= self.cfg.max_same_side_fills:
                if is_buy:
                    self._buy_lock_until = max(self._buy_lock_until, now + self.cfg.side_cooldown_s)
                    self._streak_tag[True] = "buy_streak"
                else:
                    self._sell_lock_until = max(self._sell_lock_until, now + self.cfg.side_cooldown_s)
                    self._streak_tag[False] = "sell_streak"

    def _register_toxic(self, is_buy: bool, now: float) -> None:
        if is_buy:
            self._buy_lock_until = max(self._buy_lock_until, now + self.cfg.side_cooldown_s)
        else:
            self._sell_lock_until = max(self._sell_lock_until, now + self.cfg.side_cooldown_s)
        self._recent_toxic.append(now)
        while self._recent_toxic and (now - self._recent_toxic[0]) > 600.0:
            self._recent_toxic.popleft()
        if len(self._recent_toxic) >= 2:
            self._freeze_until = max(self._freeze_until, now + self.cfg.freeze_cooldown_s)

    def _update_timers(self, mid: float, now: float) -> None:
        while self._pending_mo and (now - self._pending_mo[0][0]) >= 20.0:
            ts, is_buy, px = self._pending_mo.popleft()
            if (now - ts) > 90.0:
                continue
            mo = ((mid - px) / px * 10000.0) if is_buy else ((px - mid) / px * 10000.0)
            signed_uncond = self._ret_10s_bps if is_buy else -self._ret_10s_bps
            curse = clamp(signed_uncond - mo, -4.0, 12.0)
            self._curse_bps[is_buy] = 0.80 * self._curse_bps[is_buy] + 0.20 * max(0.0, curse)
            if mo <= self.cfg.adverse_markout_bps:
                self._register_toxic(is_buy, now)

        if self._last_bar_ts == 0.0 or (now - self._last_bar_ts) > 60.0:
            self._last_bar_ts = now
            self._prev_bar_mid = mid
            self._ret_10s_bps = 0.0
        elif (now - self._last_bar_ts) >= 10.0:
            self._last_bar_ts = now
            if self._prev_bar_mid > 0.0:
                r1 = (mid - self._prev_bar_mid) / self._prev_bar_mid * 10000.0
                self._ret_10s_bps = clamp(r1, -25.0, 25.0)
                self._rets.append(r1)
                self.garch_var = clamp(0.10 + 0.14 * (r1 * r1) + 0.80 * self.garch_var, 0.25, 400.0)
                self.garch_vol = math.sqrt(self.garch_var)
            self._prev_bar_mid = mid
            self._curse_bps[True] *= 0.995
            self._curse_bps[False] *= 0.995

        if len(self._rets) >= 3:
            sample_vol = math.sqrt(sum(r * r for r in self._rets) / len(self._rets))
            self.rvol = 0.65 * self.garch_vol + 0.35 * sample_vol
        elif self._rets:
            self.rvol = self.garch_vol

    def _signed_vpin(self) -> float:
        return (sum(self._vpin_buckets) / len(self._vpin_buckets)) if self._vpin_buckets else 0.0

    def _trade_tfi_5s(self, now: float) -> Tuple[float, int, int, float, float]:
        while self._trades and (now - self._trades[0][0]) > 5.0:
            self._trades.popleft()
        b_n = s_n = 0
        b_usd = s_usd = 0.0
        for _, is_buy, notl in self._trades:
            if is_buy:
                b_n += 1
                b_usd += notl
            else:
                s_n += 1
                s_usd += notl
        tot = b_usd + s_usd
        tfi = ((b_usd - s_usd) / tot) if tot > 0.0 else 0.0
        return tfi, b_n, s_n, b_usd, s_usd

    def decide(
        self,
        bid: float,
        ask: float,
        obi: float,
        meta: MarketMeta,
        pos_qty: float,
        avg_entry_px: float,
        hold_s: float,
        now: float,
        hl_shock_bps: float = 0.0,
    ) -> QuotePlan:
        plan = QuotePlan()
        if bid <= 0.0 or ask <= bid:
            return plan
        mid = 0.5 * (bid + ask)
        spr_bps = (ask - bid) / mid * 10000.0
        spr_ticks = (ask - bid) / meta.tick if meta.tick > 0.0 else 1.0

        self._update_timers(mid, now)
        vpin = self._signed_vpin()
        ofi = self.ofi_norm
        tfi5, b_n, s_n, b_usd, s_usd = self._trade_tfi_5s(now)
        dt_h = max(0.0, now - self._hawkes_ts) if self._hawkes_ts > 0.0 else 0.0
        hb = self._hawkes_b * math.exp(-dt_h / 2.5)
        hs = self._hawkes_s * math.exp(-dt_h / 2.5)
        h_imb = ((hb - hs) / (hb + hs)) if (hb + hs) > 1e-6 else 0.0

        # Unified directional forecast: microprice + CKS OFI + discounted OBI + Hawkes/TFI + VPIN + HL lead
        obi_trust = 0.25 if now < self._spoof_until else 1.0
        pred = clamp(
            0.35 * self._micro_bps
            + 1.35 * ofi
            + 0.70 * (obi * obi_trust)
            + 1.50 * (0.55 * h_imb + 0.45 * tfi5)
            + 1.20 * vpin
            + 0.25 * self._ret_10s_bps
            + self.cfg.hl_fv_weight * hl_shock_bps,
            -14.0,
            14.0,
        )
        regime = "TOXIC" if (abs(vpin) >= 0.65 or self.rvol >= 4.0) else ("TREND" if abs(pred) >= 2.2 else "CALM_MR")

        pos_usd = pos_qty * mid
        is_flat = (abs(pos_qty) < meta.min_size) or (abs(pos_usd) < meta.min_notional)
        inv_ratio = 0.0 if is_flat else clamp(pos_usd / max(10.0, self.cfg.order_usd), -3.0, 3.0)

        if not is_flat:
            is_long = pos_qty > 0.0
            ref_entry = avg_entry_px if avg_entry_px > 0.0 else mid
            unreal_bps = ((mid - ref_entry) / ref_entry * 10000.0) if is_long else ((ref_entry - mid) / ref_entry * 10000.0)
            stop_lim = max(self.cfg.stop_loss_bps, 4.5 * self.rvol)
            if unreal_bps <= -stop_lim and now >= self._stop_latch_until:
                self._stop_latch_until = now + 3.0
                self._register_toxic(is_long, now)
                exit_qty = q_down(abs(pos_qty), meta.step)
                if exit_qty >= meta.min_size:
                    px = q_down(bid * 0.998, meta.tick) if is_long else q_up(ask * 1.002, meta.tick)
                    d = DesiredOrder("SELL" if is_long else "BUY", px, exit_qty, True, True, "VOL_STOP_LOSS")
                    if is_long:
                        plan.ask = d
                    else:
                        plan.bid = d
                    self.last_status = EngineStatus(
                        "EMG_LONG" if is_long else "EMG_SHORT", regime, vpin, ofi, hl_shock_bps,
                        pred, 0.0, 0.0, 0.0, self.rvol, self.garch_var, "VOL_STOP_LOSS",
                    )
                    return plan

        if now < self._freeze_until:
            self.last_status = EngineStatus("TOXIC_FREEZE", "FREEZE", vpin, ofi, hl_shock_bps, pred, 0.0, 0.0, 0.0, self.rvol, self.garch_var, "TOXIC_FREEZE")
            return plan
        if spr_bps > self.cfg.max_spread_bps:
            self.last_status = EngineStatus("PAUSE", "WIDE_SPR", vpin, ofi, hl_shock_bps, pred, 0.0, 0.0, 0.0, self.rvol, self.garch_var, "wide_spr")
            return plan

        sh_b, sh_a = self.shadow_bandit.evaluate(mid, now)
        if sh_b == "EARLY_RELEASE":
            self._buy_lock_until = 0.0
            self._streak_tag[True] = ""
        elif sh_b == "EXTEND_LOCK" and now < self._buy_lock_until:
            self._buy_lock_until += 30.0
        if sh_a == "EARLY_RELEASE":
            self._sell_lock_until = 0.0
            self._streak_tag[False] = ""
        elif sh_a == "EXTEND_LOCK" and now < self._sell_lock_until:
            self._sell_lock_until += 30.0

        # Pre-fill shields (Hyperliquid lead, hard VPIN, CKS OFI, sweeps, evap, fill-streak cooldown)
        pause_b = False
        pause_a = False
        shields: List[str] = []
        if now < self._spoof_until:
            shields.append("spoof_disc")
        if hl_shock_bps <= -self.cfg.hl_shock_pull_bps:
            pause_b = True
            shields.append("hl_lead_dn")
        elif hl_shock_bps >= self.cfg.hl_shock_pull_bps:
            pause_a = True
            shields.append("hl_lead_up")
        if vpin <= -self.cfg.vpin_pull_thresh:
            pause_b = True
            shields.append("vpin_dn")
        elif vpin >= self.cfg.vpin_pull_thresh:
            pause_a = True
            shields.append("vpin_up")
        if ofi <= -self.cfg.ofi_pull_thresh:
            pause_b = True
            shields.append("ofi_dn")
        elif ofi >= self.cfg.ofi_pull_thresh:
            pause_a = True
            shields.append("ofi_up")
        if pred <= -self.cfg.pred_cancel_bps:
            pause_b = True
            shields.append("ens_dn")
        elif pred >= self.cfg.pred_cancel_bps:
            pause_a = True
            shields.append("ens_up")
        if tfi5 <= -self.cfg.tfi_thresh and (s_n >= 3 or s_usd >= 250.0):
            pause_b = True
            shields.append("sell_sweep")
        elif tfi5 >= self.cfg.tfi_thresh and (b_n >= 3 or b_usd >= 250.0):
            pause_a = True
            shields.append("buy_sweep")
        if now < self._evap_buy_until:
            pause_b = True
            shields.append("bid_evap")
        if now < self._evap_sell_until:
            pause_a = True
            shields.append("ask_evap")
        if now < self._buy_lock_until:
            pause_b = True
            shields.append(self._streak_tag[True] or "buy_cd")
        if now < self._sell_lock_until:
            pause_a = True
            shields.append(self._streak_tag[False] or "sell_cd")

        if pause_b:
            self.shadow_bandit.observe_paused(True, bid, now)
        if pause_a:
            self.shadow_bandit.observe_paused(False, ask, now)

        # Variance-scaled Avellaneda-Stoikov reservation skew (q * gamma * sigma_t^2)
        var_ratio = clamp(self.garch_var / 2.25, 0.5, 3.0)
        hft_skew = clamp(inv_ratio * self.cfg.hft_inv_skew_bps * var_ratio, -8.0, 8.0)
        fv_shift = clamp(0.75 * pred - hft_skew, -14.0, 14.0)
        fv = mid * (1.0 + fv_shift / 10000.0)

        # Spread composition: base + GARCH vol + VPIN cushion + adverse flow + Winner's Curse floor
        vol_pad = clamp((self.rvol - 1.5) * self.cfg.vol_spread_k, 0.0, 10.0)
        vpin_pad_b = max(0.0, -vpin - 0.45) * 4.0
        vpin_pad_a = max(0.0, vpin - 0.45) * 4.0
        flow_pad_b = max(0.0, -pred - 0.5) * 1.8
        flow_pad_a = max(0.0, pred - 0.5) * 1.8
        min_ev_b = self._curse_bps[True] + (2.0 if spr_ticks <= 1.1 else 1.2)
        min_ev_a = self._curse_bps[False] + (2.0 if spr_ticks <= 1.1 else 1.2)

        b_off = max(min_ev_b, self.cfg.base_half_bps + vol_pad + vpin_pad_b + flow_pad_b)
        a_off = max(min_ev_a, self.cfg.base_half_bps + vol_pad + vpin_pad_a + flow_pad_a)

        if not pause_b and (flow_pad_b + self._curse_bps[True]) > self.cfg.tob_risk_pull_bps:
            pause_b = True
            shields.append("tob_risk_b")
        if not pause_a and (flow_pad_a + self._curse_bps[False]) > self.cfg.tob_risk_pull_bps:
            pause_a = True
            shields.append("tob_risk_a")

        b_sz_m = 1.0 if b_off <= self.cfg.max_quote_off_bps else max(0.35, self.cfg.max_quote_off_bps / b_off)
        a_sz_m = 1.0 if a_off <= self.cfg.max_quote_off_bps else max(0.35, self.cfg.max_quote_off_bps / a_off)
        cap_b = min(b_off, self.cfg.max_quote_off_bps)
        cap_a = min(a_off, self.cfg.max_quote_off_bps)

        bid_reduces = (not is_flat) and (pos_qty < 0.0)
        ask_reduces = (not is_flat) and (pos_qty > 0.0)
        if not is_flat:
            if pos_usd >= self.cfg.max_inv_usd:
                pause_b = True
                shields.append("max_long")
            if pos_usd <= -self.cfg.max_inv_usd:
                pause_a = True
                shields.append("max_short")
            if bid_reduces:
                pause_b = False
            if ask_reduces:
                pause_a = False
            if not bid_reduces and pos_usd > 0.0:
                b_sz_m = max(0.35, b_sz_m / (1.0 + 0.6 * abs(inv_ratio)))
            if not ask_reduces and pos_usd < 0.0:
                a_sz_m = max(0.35, a_sz_m / (1.0 + 0.6 * abs(inv_ratio)))

        if not pause_b:
            min_bid = q_up(bid * (1.0 - self.cfg.max_quote_off_bps / 10000.0), meta.tick)
            if bid_reduces:
                fast_flat = spr_ticks >= 2.0 and (pred >= 1.5 or hold_s >= 12.0 or abs(inv_ratio) >= 0.8)
                b_px = min(q_down(ask - meta.tick, meta.tick), q_up(bid + meta.tick, meta.tick)) if fast_flat else bid
            else:
                b_px = clamp(q_down(fv * (1.0 - cap_b / 10000.0), meta.tick), min_bid, bid)
            b_qty = q_down(abs(pos_qty), meta.step) if bid_reduces else q_down((self.cfg.order_usd * b_sz_m) / b_px, meta.step)
            if not bid_reduces and b_qty * b_px < meta.min_notional:
                b_qty = q_up(meta.min_notional / b_px, meta.step)
            if b_qty >= meta.min_size:
                plan.bid = DesiredOrder("BUY", b_px, b_qty, bid_reduces, False, "HFT_FLAT_BID" if bid_reduces else regime)

        if not pause_a:
            max_ask = q_down(ask * (1.0 + self.cfg.max_quote_off_bps / 10000.0), meta.tick)
            if ask_reduces:
                fast_flat = spr_ticks >= 2.0 and (pred <= -1.5 or hold_s >= 12.0 or abs(inv_ratio) >= 0.8)
                a_px = max(q_up(bid + meta.tick, meta.tick), q_down(ask - meta.tick, meta.tick)) if fast_flat else ask
            else:
                a_px = clamp(q_up(fv * (1.0 + cap_a / 10000.0), meta.tick), ask, max_ask)
            a_qty = q_down(abs(pos_qty), meta.step) if ask_reduces else q_down((self.cfg.order_usd * a_sz_m) / a_px, meta.step)
            if not ask_reduces and a_qty * a_px < meta.min_notional:
                a_qty = q_up(meta.min_notional / a_px, meta.step)
            if a_qty >= meta.min_size:
                plan.ask = DesiredOrder("SELL", a_px, a_qty, ask_reduces, False, "HFT_FLAT_ASK" if ask_reduces else regime)

        state = (
            ("HFT_2S_SKEW" if (plan.bid and plan.ask) else "HFT_1S_REDUCE")
            if not is_flat
            else ("2S_UNIFIED" if (plan.bid and plan.ask) else ("1S_SHIELDED" if (plan.bid or plan.ask) else "SHIELDED"))
        )
        self.last_status = EngineStatus(
            state, regime, vpin, ofi, hl_shock_bps, pred, fv_shift, cap_b, cap_a,
            self.rvol, self.garch_var, ",".join(shields) or "clean",
        )
        return plan
