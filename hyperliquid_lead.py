"""Hyperliquid Lead Venue WebSocket Feed + Real-Time Lead-Lag Move Measurer.

Connects to wss://api.hyperliquid.xyz/ws (fast block-level `bbo` + `trades`),
computes real-time de-meaned basis shocks, and empirically measures how fast
and how far Arcus follows Hyperliquid impulses (+250ms, +500ms, +1s, +2s, +5s).
"""
from __future__ import annotations

import asyncio
import csv
import json
import os
import statistics
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Deque, List, Optional, Tuple

import websockets


def _utc_hms() -> str:
    return datetime.now(timezone.utc).strftime("%m-%d %H:%M:%S")


def _clamp(x: float, lo: float, hi: float) -> float:
    return lo if x < lo else (hi if x > hi else x)


@dataclass
class LeadMoveMeasurement:
    seq: int
    utc_ts: str
    coin: str
    hl_impulse_bps: float
    basis_shock_bps: float
    arcus_250ms_bps: float
    arcus_500ms_bps: float
    arcus_1s_bps: float
    arcus_2s_bps: float
    arcus_5s_bps: float
    followed: bool
    pass_through: float
    lag_ms: float


class LeadLagTracker:
    """Measures Hyperliquid -> Arcus lead-lag moves and emits live shock_bps."""

    CSV_HEADER = [
        "seq", "utc_ts", "hl_coin", "hl_impulse_bps", "basis_shock_bps",
        "arcus_250ms_bps", "arcus_500ms_bps", "arcus_1s_bps", "arcus_2s_bps",
        "arcus_5s_bps", "followed", "pass_through", "lag_ms",
    ]

    def __init__(
        self,
        coin: str,
        impulse_min_bps: float = 1.5,
        csv_path: str = "lead_lag_moves.csv",
    ) -> None:
        self.coin = coin
        self.impulse_min_bps = impulse_min_bps
        self.csv_path = csv_path
        self._header_written = False

        self.hl_bid = 0.0
        self.hl_ask = 0.0
        self.hl_mid = 0.0
        self.last_hl_ts = 0.0
        self._hl_hist: Deque[Tuple[float, float]] = deque(maxlen=256)

        self._basis_ewma = 0.0
        self._basis_init = False
        self._last_shock_bps = 0.0
        self._last_impulse_ts = 0.0

        self._seq = 0
        self._pending: Deque[dict] = deque(maxlen=128)
        self.total_impulses = 0
        self.followed_count = 0
        self._sum_follow_2s = 0.0
        self._sum_pass_through = 0.0
        self._lags_ms: Deque[float] = deque(maxlen=200)

    def on_hl_bbo(self, bid: float, ask: float, arcus_mid: float, now: float) -> float:
        if bid <= 0.0 or ask <= bid:
            return 0.0
        self.hl_bid = bid
        self.hl_ask = ask
        mid = 0.5 * (bid + ask)
        self.hl_mid = mid
        self.last_hl_ts = now
        self._hl_hist.append((now, mid))

        # 1s Hyperliquid impulse return
        hl_ret_1s = self._hl_return_since(now - 1.0, mid)

        # Basis divergence vs slow EWMA (removes persistent funding/oracle spread)
        basis_shock = 0.0
        if arcus_mid > 0.0:
            basis_bps = (mid - arcus_mid) / arcus_mid * 10000.0
            if not self._basis_init:
                self._basis_ewma = basis_bps
                self._basis_init = True
            else:
                self._basis_ewma = 0.992 * self._basis_ewma + 0.008 * basis_bps
            basis_shock = _clamp(basis_bps - self._basis_ewma, -15.0, 15.0)

        self._last_shock_bps = _clamp(0.65 * basis_shock + 0.35 * hl_ret_1s, -15.0, 15.0)

        # Record a new measurable HL impulse whenever HL jumps >= impulse_min_bps (debounced 2s)
        if arcus_mid > 0.0 and abs(hl_ret_1s) >= self.impulse_min_bps and (now - self._last_impulse_ts) >= 2.0:
            self._last_impulse_ts = now
            self._seq += 1
            self._pending.append({
                "seq": self._seq,
                "utc_ts": _utc_hms(),
                "ts": now,
                "hl_imp": hl_ret_1s,
                "b_shock": basis_shock,
                "arcus_0": arcus_mid,
                "r250": None,
                "r500": None,
                "r1s": None,
                "r2s": None,
                "half_lag_ms": None,
            })
        return self._last_shock_bps

    def on_arcus_mid(self, arcus_mid: float, now: float) -> List[LeadMoveMeasurement]:
        """Update live basis shock and mature pending HL->Arcus follow measurements."""
        done: List[LeadMoveMeasurement] = []
        if arcus_mid <= 0.0:
            return done

        # Refresh basis shock immediately on Arcus tick if HL feed is fresh
        if self.hl_mid > 0.0 and (now - self.last_hl_ts) <= 3.0 and self._basis_init:
            basis_bps = (self.hl_mid - arcus_mid) / arcus_mid * 10000.0
            basis_shock = _clamp(basis_bps - self._basis_ewma, -15.0, 15.0)
            hl_ret_1s = self._hl_return_since(now - 1.0, self.hl_mid)
            self._last_shock_bps = _clamp(0.65 * basis_shock + 0.35 * hl_ret_1s, -15.0, 15.0)

        remaining: Deque[dict] = deque(maxlen=128)
        for p in self._pending:
            age = now - p["ts"]
            a_move = (arcus_mid - p["arcus_0"]) / p["arcus_0"] * 10000.0
            sign = 1.0 if p["hl_imp"] > 0.0 else -1.0
            # Measure lag until Arcus catches 50% of the HL impulse in the same direction
            if p["half_lag_ms"] is None and (a_move * sign) >= 0.50 * abs(p["hl_imp"]):
                p["half_lag_ms"] = age * 1000.0

            if p["r250"] is None and age >= 0.25:
                p["r250"] = a_move
            if p["r500"] is None and age >= 0.50:
                p["r500"] = a_move
            if p["r1s"] is None and age >= 1.0:
                p["r1s"] = a_move
            if p["r2s"] is None and age >= 2.0:
                p["r2s"] = a_move

            if age >= 5.0:
                r250 = a_move if p["r250"] is None else p["r250"]
                r500 = a_move if p["r500"] is None else p["r500"]
                r1s = a_move if p["r1s"] is None else p["r1s"]
                r2s = a_move if p["r2s"] is None else p["r2s"]
                aligned_2s = r2s * sign
                followed = aligned_2s >= 0.4
                pt = aligned_2s / max(0.5, abs(p["hl_imp"]))
                lag_ms = p["half_lag_ms"] if p["half_lag_ms"] is not None else -1.0

                self.total_impulses += 1
                if followed:
                    self.followed_count += 1
                self._sum_follow_2s += aligned_2s
                self._sum_pass_through += pt
                if lag_ms >= 0.0:
                    self._lags_ms.append(lag_ms)

                m = LeadMoveMeasurement(
                    seq=p["seq"], utc_ts=p["utc_ts"], coin=self.coin,
                    hl_impulse_bps=p["hl_imp"], basis_shock_bps=p["b_shock"],
                    arcus_250ms_bps=r250, arcus_500ms_bps=r500, arcus_1s_bps=r1s,
                    arcus_2s_bps=r2s, arcus_5s_bps=a_move,
                    followed=followed, pass_through=pt, lag_ms=lag_ms,
                )
                self._append_csv(m)
                done.append(m)
            else:
                remaining.append(p)
        self._pending = remaining
        return done

    def shock_bps(self, now: float) -> float:
        if self.last_hl_ts <= 0.0 or (now - self.last_hl_ts) > 3.0:
            return 0.0
        return self._last_shock_bps

    def is_fresh(self, now: float) -> bool:
        return self.last_hl_ts > 0.0 and (now - self.last_hl_ts) <= 3.0

    @property
    def follow_rate_pct(self) -> float:
        return (100.0 * self.followed_count / self.total_impulses) if self.total_impulses else 0.0

    @property
    def avg_follow_2s_bps(self) -> float:
        return (self._sum_follow_2s / self.total_impulses) if self.total_impulses else 0.0

    @property
    def avg_pass_through(self) -> float:
        return (self._sum_pass_through / self.total_impulses) if self.total_impulses else 0.0

    @property
    def median_lag_ms(self) -> float:
        return statistics.median(self._lags_ms) if self._lags_ms else -1.0

    def _hl_return_since(self, cutoff_ts: float, cur_mid: float) -> float:
        ref = cur_mid
        for ts, m in self._hl_hist:
            if ts >= cutoff_ts:
                ref = m
                break
        return _clamp((cur_mid - ref) / ref * 10000.0, -25.0, 25.0) if ref > 0.0 else 0.0

    def _append_csv(self, m: LeadMoveMeasurement) -> None:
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
                m.seq, m.utc_ts, m.coin, round(m.hl_impulse_bps, 4), round(m.basis_shock_bps, 4),
                round(m.arcus_250ms_bps, 4), round(m.arcus_500ms_bps, 4), round(m.arcus_1s_bps, 4),
                round(m.arcus_2s_bps, 4), round(m.arcus_5s_bps, 4), int(m.followed),
                round(m.pass_through, 3), round(m.lag_ms, 1),
            ])


class HyperliquidLeadFeed:
    """Async WebSocket client streaming Hyperliquid `bbo` (fast) + `trades`."""

    def __init__(
        self,
        ws_url: str,
        coin: str,
        on_bbo_cb: Callable[[float, float, float], None],
    ) -> None:
        self.ws_url = ws_url
        self.coin = coin
        self._on_bbo_cb = on_bbo_cb
        self._running = True

    def stop(self) -> None:
        self._running = False

    async def _ping_loop(self, ws) -> None:
        while self._running:
            await asyncio.sleep(45.0)
            try:
                await ws.send(json.dumps({"method": "ping"}))
            except Exception:
                return

    async def run(self) -> None:
        backoff = 1.0
        while self._running:
            try:
                async with websockets.connect(self.ws_url, ping_interval=None) as ws:
                    backoff = 1.0
                    # Fast block-level BBO (~7 updates/sec) + trades
                    await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "bbo", "coin": self.coin}}))
                    await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": self.coin}}))
                    print(f"{_utc_hms()} INFO    Hyperliquid Lead Feed CONNECTED ({self.coin} via {self.ws_url})", flush=True)
                    ping_task = asyncio.create_task(self._ping_loop(ws))
                    try:
                        async for raw in ws:
                            if not self._running:
                                break
                            msg = json.loads(raw)
                            ch = msg.get("channel", "")
                            data = msg.get("data", {})
                            if ch == "bbo" and isinstance(data, dict):
                                bbo = data.get("bbo", [])
                                if isinstance(bbo, list) and len(bbo) >= 2 and bbo[0] and bbo[1]:
                                    bp = float(bbo[0]["px"])
                                    ap = float(bbo[1]["px"])
                                    self._on_bbo_cb(bp, ap, time.monotonic())
                            elif ch == "l2Book" and isinstance(data, dict):
                                levels = data.get("levels", [])
                                if len(levels) >= 2 and levels[0] and levels[1]:
                                    self._on_bbo_cb(float(levels[0][0]["px"]), float(levels[1][0]["px"]), time.monotonic())
                    finally:
                        ping_task.cancel()
            except Exception as exc:
                if not self._running:
                    break
                print(f"{_utc_hms()} WARNING Hyperliquid WS disconnected ({exc}); retrying in {backoff:.0f}s...", flush=True)
                await asyncio.sleep(backoff)
                backoff = min(20.0, backoff * 2.0)
