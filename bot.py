"""Async WebSocket Live/Paper Arcus HFT Market-Making Bot with Hyperliquid Lead Feed."""
from __future__ import annotations

import argparse
import asyncio
import json
import signal
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Deque, Optional, Set

import requests
import websockets

from config import Config, MarketMeta
from good_fill_engine import DesiredOrder, FillContext, FillMarkoutForensics, GoodFillEngine
from hyperliquid_lead import HyperliquidLeadFeed, LeadLagTracker
from signer import Ed25519Signer, fmt_dec


def utc_hms() -> str:
    return datetime.now(timezone.utc).strftime("%m-%d %H:%M:%S")


def epoch_us() -> int:
    return time.time_ns() // 1000


@dataclass
class LiveOrder:
    order_id: str
    side: str
    price: float
    qty: float
    reduce_only: bool
    is_taker: bool
    placed_ts: float


class PositionAccounting:
    """Flip-safe average-entry & realized PnL accounting."""

    def __init__(self) -> None:
        self.pos_qty = 0.0
        self.avg_entry_px = 0.0
        self.realized_pnl = 0.0
        self.trips = 0
        self.wins = 0
        self.entry_ts = 0.0
        self.last_fill_ts = 0.0
        self.last_fill_px = 0.0

    def on_fill(self, is_buy: bool, qty: float, px: float, is_taker: bool, now: float) -> float:
        signed = qty if is_buy else -qty
        fee = (qty * px * 0.000225) if is_taker else 0.0
        trip_pnl = 0.0
        prev = self.pos_qty

        if abs(prev) < 1e-12 or (prev > 0 and signed > 0) or (prev < 0 and signed < 0):
            new_qty = prev + signed
            self.avg_entry_px = (abs(prev) * self.avg_entry_px + qty * px) / abs(new_qty)
            self.pos_qty = new_qty
            if abs(prev) < 1e-12:
                self.entry_ts = now
        else:
            close_qty = min(abs(prev), qty)
            if self.avg_entry_px > 0.0:
                gross = ((px - self.avg_entry_px) if prev > 0 else (self.avg_entry_px - px)) * close_qty
            else:
                gross = 0.0
            trip_pnl = gross - fee
            self.realized_pnl += trip_pnl
            self.trips += 1
            if trip_pnl > 0.0:
                self.wins += 1
            rem = prev + signed
            if abs(rem) < 1e-9:
                self.pos_qty = 0.0
                self.avg_entry_px = 0.0
                self.entry_ts = 0.0
            elif (rem > 0) != (prev > 0):
                self.pos_qty = rem
                self.avg_entry_px = px
                self.entry_ts = now
            else:
                self.pos_qty = rem
        if trip_pnl == 0.0 and fee > 0.0:
            self.realized_pnl -= fee
        self.last_fill_ts = now
        self.last_fill_px = px
        return trip_pnl


class ArcusPythonBot:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.meta = self._fetch_market_meta()
        self.signer = Ed25519Signer(cfg.signing_key_hex, cfg.address, cfg.account_index)
        self.engine = GoodFillEngine(cfg)
        self.forensics = FillMarkoutForensics(cfg.markout_log_path)
        self.lead_tracker = LeadLagTracker(cfg.hl_lead_coin, cfg.hl_impulse_min_bps, cfg.lead_log_path)
        self.hl_feed = HyperliquidLeadFeed(cfg.hl_ws_url, cfg.hl_lead_coin, self._on_hl_bbo)
        self.acct = PositionAccounting()

        self.bid = 0.0
        self.ask = 0.0
        self.bid_sz = 0.0
        self.ask_sz = 0.0
        self.obi = 0.0
        self.buy_ord: Optional[LiveOrder] = None
        self.sell_ord: Optional[LiveOrder] = None
        self._req_id = 0
        self._dedup_keys: Deque[str] = deque(maxlen=512)
        self._dedup_set: Set[str] = set()
        self._last_status_ts = 0.0
        self._last_hb_ts = 0.0
        self._last_bbo_ts = 0.0
        self._running = True
        self._ws = None

    def _on_hl_bbo(self, hl_bid: float, hl_ask: float, now: float) -> None:
        arcus_mid = 0.5 * (self.bid + self.ask) if (self.bid > 0 and self.ask > self.bid) else 0.0
        self.lead_tracker.on_hl_bbo(hl_bid, hl_ask, arcus_mid, now)

    def _fetch_market_meta(self) -> MarketMeta:
        r = requests.get(f"{self.cfg.rest_url}/v1/markets", params={"market": self.cfg.market}, timeout=10)
        r.raise_for_status()
        data = r.json()
        item = data[0] if isinstance(data, list) else (data.get("markets", [data])[0] if isinstance(data, dict) else data)
        tick = float(item.get("tickSize", 0.01))
        step = float(item.get("stepSize", 1e-7))
        return MarketMeta(
            market_id=int(item.get("marketId", item.get("id", 18))),
            name=self.cfg.market,
            tick=tick,
            step=step,
            min_notional=float(item.get("minOrderNotional", 5.0)),
            min_size=max(float(item.get("minOrderSize", step)), step),
            mark=float(item.get("markPrice", 0.0)),
            funding_bps_8h=float(item.get("fundingRate", 0.0)) * 10000.0,
        )

    def _is_dup_fill(self, side: str, qty: float, px: float, now: float) -> bool:
        key = f"{side}:{round(qty, 6)}:{round(px, 4)}:{int(now // 2)}"
        if key in self._dedup_set:
            return True
        if len(self._dedup_keys) == self._dedup_keys.maxlen:
            old = self._dedup_keys.popleft()
            self._dedup_set.discard(old)
        self._dedup_keys.append(key)
        self._dedup_set.add(key)
        return False

    def _apply_fill(self, is_buy: bool, qty: float, px: float, is_taker: bool, now: float) -> None:
        side = "BUY" if is_buy else "SELL"
        if self._is_dup_fill(side, qty, px, now):
            return
        mid = 0.5 * (self.bid + self.ask) if (self.bid > 0 and self.ask > 0) else px
        spr_bps = ((self.ask - self.bid) / mid * 10000.0) if mid > 0 else 0.0
        inv_before = self.acct.pos_qty * mid
        trip_pnl = self.acct.on_fill(is_buy, qty, px, is_taker, now)
        self.engine.on_fill(is_buy, px, is_taker, now)
        self.engine.queue_tracker.on_order_cleared(is_buy)
        st = self.engine.last_status
        self.forensics.on_fill(
            FillContext(
                utc_hms(), is_buy, is_taker, qty, px, mid, spr_bps, self.obi,
                st.ofi, st.vpin, st.hl_shock_bps, st.rvol_bps, st.pred_bps,
                inv_before, st.regime, st.shield,
            ),
            now,
        )
        print(
            f"{utc_hms()} INFO    FILL {'BUY ' if is_buy else 'SELL'} {qty:.6f} @ {px:.4f} "
            f"| trip=${trip_pnl:+.4f} | total=${self.acct.realized_pnl:+.4f} | trips={self.acct.trips}",
            flush=True,
        )

    async def _send_json(self, obj: dict) -> None:
        if self._ws is not None:
            await self._ws.send(json.dumps(obj, separators=(",", ":")))

    async def _post_signed(self, req: dict) -> None:
        if self.cfg.dry_run:
            return
        self._req_id += 1
        await self._send_json({"type": "post", "id": self._req_id, "request": req})

    async def _sync_side(self, is_buy: bool, desired: Optional[DesiredOrder], now: float) -> None:
        slot = self.buy_ord if is_buy else self.sell_ord
        l1_sz = self.bid_sz if is_buy else self.ask_sz

        if desired is None:
            if slot is not None:
                if not self.cfg.dry_run and not slot.order_id.startswith("paper_"):
                    await self._post_signed(self.signer.build_cancel(self.meta, slot.order_id))
                self.engine.queue_tracker.on_order_cleared(is_buy)
                if is_buy:
                    self.buy_ord = None
                else:
                    self.sell_ord = None
            return

        if slot is not None and not desired.is_taker:
            eff_band = self.cfg.reprice_band_bps * (2.0 if self.engine.queue_tracker.is_front_of_queue(is_buy, l1_sz) else 1.0)
            px_diff_bps = abs(desired.price - slot.price) / max(1e-9, slot.price) * 10000.0
            qty_diff = abs(desired.qty - slot.qty) / max(1e-9, slot.qty)
            if px_diff_bps < eff_band and qty_diff < 0.15 and desired.reduce_only == slot.reduce_only:
                return
            if (now - slot.placed_ts) < self.cfg.requote_cooldown_s and not desired.reduce_only:
                return
            if not self.cfg.dry_run and not slot.order_id.startswith("paper_"):
                await self._post_signed(self.signer.build_cancel(self.meta, slot.order_id))

        tif = "IOC" if desired.is_taker else "ALO"
        gtt = epoch_us() + 60_000_000
        if not self.cfg.dry_run:
            await self._post_signed(
                self.signer.build_place(self.meta, desired.side, desired.price, desired.qty, gtt, tif, desired.reduce_only)
            )
        oid = f"paper_{int(now * 1000)}_{desired.side}"
        new_ord = LiveOrder(oid, desired.side, desired.price, desired.qty, desired.reduce_only, desired.is_taker, now)
        if is_buy:
            self.buy_ord = new_ord
        else:
            self.sell_ord = new_ord
        if not desired.is_taker:
            self.engine.queue_tracker.on_order_placed(is_buy, desired.price, l1_sz)

    def _check_audits_and_paper(self, now: float) -> None:
        if self.bid <= 0.0 or self.ask <= 0.0:
            return
        mid = 0.5 * (self.bid + self.ask)

        # Measure completed HL -> Arcus lead-lag moves
        for lm in self.lead_tracker.on_arcus_mid(mid, now):
            lag_s = f"{lm.lag_ms:.0f}ms" if lm.lag_ms >= 0 else "none"
            print(
                f"{utc_hms()} LEAD    HL#{lm.seq} {lm.coin} imp={lm.hl_impulse_bps:+.1f}b -> "
                f"Arcus 250ms={lm.arcus_250ms_bps:+.1f}b 500ms={lm.arcus_500ms_bps:+.1f}b "
                f"1s={lm.arcus_1s_bps:+.1f}b 2s={lm.arcus_2s_bps:+.1f}b | lag={lag_s} | "
                f"follow={self.lead_tracker.follow_rate_pct:.0f}% ({self.lead_tracker.followed_count}/{self.lead_tracker.total_impulses}) "
                f"pt={self.lead_tracker.avg_pass_through:.2f}x",
                flush=True,
            )

        for aud in self.forensics.on_mid(mid, now):
            if not aud.ctx.is_taker and aud.ctx.shield == "clean":
                self.engine.shadow_bandit.on_unshielded_fill(aud.mo_5s_bps)
            print(
                f"{utc_hms()} AUDIT   FILL #{aud.fill_seq} [{aud.verdict:<5}] "
                f"{'BUY ' if aud.ctx.is_buy else 'SELL'} @ {aud.ctx.fill_px:.4f} | "
                f"edge={aud.edge_bps:+.1f}b | mo500ms={aud.mo_500ms_bps:+.1f}b mo1s={aud.mo_1s_bps:+.1f}b "
                f"mo5s={aud.mo_5s_bps:+.1f}b mo15s={aud.mo_15s_bps:+.1f}b | why={aud.why} | "
                f"good={self.forensics.good_rate_pct:.0f}% avgMo5={self.forensics.avg_mo5s_bps:+.2f}b t={self.forensics.mo5s_t_stat:+.2f}",
                flush=True,
            )

        if not self.cfg.dry_run:
            return
        if self.buy_ord and (self.buy_ord.is_taker or mid <= self.buy_ord.price):
            o = self.buy_ord
            self.buy_ord = None
            self._apply_fill(True, o.qty, self.ask if o.is_taker else o.price, o.is_taker, now)
        if self.sell_ord and (self.sell_ord.is_taker or mid >= self.sell_ord.price):
            o = self.sell_ord
            self.sell_ord = None
            self._apply_fill(False, o.qty, self.bid if o.is_taker else o.price, o.is_taker, now)

    async def _handle_message(self, raw: str) -> None:
        now = time.monotonic()
        msg = json.loads(raw)
        mtype = msg.get("type", "")
        if mtype == "ping":
            await self._send_json({"type": "pong"})
            return
        if mtype in ("channel_data", "subscribed"):
            ch = msg.get("channel", "")
            cont = msg.get("contents", {})
            live_ev = (mtype == "channel_data")
            if ch == "bbo":
                bb = cont.get("bestBid", {})
                ba = cont.get("bestAsk", {})
                if "price" in bb and "price" in ba:
                    self.bid = float(bb["price"])
                    self.ask = float(ba["price"])
                    self.bid_sz = float(bb.get("size", 0.0))
                    self.ask_sz = float(ba.get("size", 0.0))
                    tot = self.bid_sz + self.ask_sz
                    self.obi = ((self.bid_sz - self.ask_sz) / tot) if tot > 1e-9 else 0.0
                    self._last_bbo_ts = now
                    self.engine.on_bbo(self.bid, self.ask, self.bid_sz, self.ask_sz, self.obi, now)
            elif ch == "trades" and live_ev:
                trades = cont.get("trades", cont) if isinstance(cont, dict) else cont
                if isinstance(trades, list):
                    for t in trades:
                        side = str(t.get("side", t.get("orderSide", ""))).upper()
                        self.engine.on_trade(side == "BUY", float(t.get("size", t.get("quantity", 0.0))), float(t.get("price", 0.0)), now)
            elif not self.cfg.dry_run and ch == "userFills" and live_ev:
                fills = cont.get("fills", cont.get("userFills", [cont])) if isinstance(cont, dict) else cont
                if isinstance(fills, list):
                    for fl in fills:
                        mkt = fl.get("market", "")
                        mid_id = fl.get("marketId")
                        if (mkt and mkt != self.meta.name) or (mid_id is not None and int(mid_id) != self.meta.market_id):
                            continue
                        px = float(fl.get("price", 0.0))
                        qty = float(fl.get("size", fl.get("quantity", 0.0)))
                        side = str(fl.get("side", fl.get("orderSide", ""))).upper()
                        is_taker = str(fl.get("liquidity", "")).upper() == "TAKER"
                        if px > 0 and qty > 0 and side in ("BUY", "SELL"):
                            self._apply_fill(side == "BUY", qty, px, is_taker, now)
            elif not self.cfg.dry_run and ch == "positions":
                positions = cont.get("positions", [cont]) if isinstance(cont, dict) else cont
                if isinstance(positions, list) and (now - self.acct.last_fill_ts) > 3.0:
                    for p in positions:
                        if p.get("market") == self.meta.name or p.get("marketId") == self.meta.market_id:
                            self.acct.pos_qty = float(p.get("size", p.get("position", 0.0)))
                            ep = float(p.get("entryPrice", p.get("avgEntryPrice", 0.0)) or 0.0)
                            if ep > 0.0:
                                self.acct.avg_entry_px = ep

        self._check_audits_and_paper(now)

        if self.bid > 0.0 and self.ask > self.bid and (now - self._last_bbo_ts) < 5.0:
            hold_s = (now - self.acct.entry_ts) if self.acct.entry_ts > 0.0 else 0.0
            hl_shock = self.lead_tracker.shock_bps(now) if self.cfg.hl_lead_enabled else 0.0
            plan = self.engine.decide(
                self.bid, self.ask, self.obi, self.meta,
                self.acct.pos_qty, self.acct.avg_entry_px, hold_s, now,
                hl_shock_bps=hl_shock,
            )
            await self._sync_side(True, plan.bid, now)
            await self._sync_side(False, plan.ask, now)

            if not self.cfg.dry_run and self.cfg.dms_enabled and (now - self._last_hb_ts) >= self.cfg.heartbeat_s:
                self._last_hb_ts = now
                await self._post_signed(self.signer.build_schedule_cancel(self.meta, epoch_us() + int(self.cfg.dms_ttl_s * 1e6)))

            if (now - self._last_status_ts) >= self.cfg.status_s:
                self._last_status_ts = now
                st = self.engine.last_status
                mid = 0.5 * (self.bid + self.ask)
                bs = f"B@{fmt_dec(self.buy_ord.price)}" if self.buy_ord else "B:-"
                as_ = f"A@{fmt_dec(self.sell_ord.price)}" if self.sell_ord else "A:-"
                hl_str = (
                    f"hl={st.hl_shock_bps:+.1f}b(f={self.lead_tracker.follow_rate_pct:.0f}%)"
                    if self.lead_tracker.is_fresh(now)
                    else "hl=off"
                )
                print(
                    f"{utc_hms()} STATUS  {st.state}({st.regime}) | mid={mid:.4f} ofi={st.ofi:+.2f} vpin={st.vpin:+.2f} {hl_str} "
                    f"good={self.forensics.good_rate_pct:.0f}%(mo5={self.forensics.avg_mo5s_bps:+.1f}b t={self.forensics.mo5s_t_stat:+.1f}) "
                    f"off={st.bid_off_bps:.1f}/{st.ask_off_bps:.1f}b | pos={self.acct.pos_qty:.5f} pnl=${self.acct.realized_pnl:+.4f} "
                    f"trips={self.acct.trips} | {bs} {as_} | {st.shield}",
                    flush=True,
                )

    async def _run_arcus_ws(self) -> None:
        while self._running:
            try:
                async with websockets.connect(self.cfg.ws_url, ping_interval=8, ping_timeout=10) as ws:
                    self._ws = ws
                    await self._send_json({"type": "subscribe", "channel": "bbo", "id": self.meta.name})
                    await self._send_json({"type": "subscribe", "channel": "trades", "id": self.meta.name})
                    if not self.cfg.dry_run:
                        for ch in ("orders", "userFills", "positions"):
                            await self._send_json({"type": "subscribe", "channel": ch, "id": self.cfg.address})
                    print(f"{utc_hms()} INFO    Connected Arcus WS ({self.cfg.ws_url}). Python Good-Fill Engine ACTIVE.", flush=True)
                    async for raw in ws:
                        if not self._running:
                            break
                        await self._handle_message(raw)
            except Exception as exc:
                if not self._running:
                    break
                print(f"{utc_hms()} WARNING Arcus WS disconnected ({exc}); reconnecting in 2s...", flush=True)
                await asyncio.sleep(2.0)

    async def run(self) -> None:
        mode = "PAPER" if self.cfg.dry_run else "LIVE"
        hl_lbl = self.cfg.hl_lead_coin if self.cfg.hl_lead_enabled else "DISABLED"
        print(f"{utc_hms()} INFO    Arcus Python Good-Fill MM starting ({self.cfg.env_name} | {self.meta.name} | {mode} | HL_LEAD={hl_lbl} | order=${self.cfg.order_usd:.1f})", flush=True)
        print(f"{utc_hms()} INFO    Loaded {self.meta.name} (ID {self.meta.market_id}) tick={self.meta.tick} step={self.meta.step} mark={self.meta.mark}", flush=True)

        tasks = [asyncio.create_task(self._run_arcus_ws())]
        if self.cfg.hl_lead_enabled:
            tasks.append(asyncio.create_task(self.hl_feed.run()))
        await asyncio.gather(*tasks, return_exceptions=True)

    def stop(self) -> None:
        self._running = False
        self.hl_feed.stop()


def main() -> None:
    ap = argparse.ArgumentParser(description="Arcus Python HFT Good-Fill Market Maker + Hyperliquid Lead Venue")
    ap.add_argument("--env", default=".env", help="Path to .env file")
    ap.add_argument("--market", default="", help="Override MARKET (e.g. HOOD-USD)")
    ap.add_argument("--hl-coin", default="", help="Override Hyperliquid lead coin (e.g. xyz:HOOD or BTC)")
    ap.add_argument("--no-hl", action="store_true", help="Disable Hyperliquid lead venue")
    ap.add_argument("--live", action="store_true", help="Enable LIVE trading (overrides DRY_RUN)")
    args = ap.parse_args()

    cfg = Config.load(args.env, cli_live=args.live, cli_market=args.market, cli_hl_coin=args.hl_coin, cli_no_hl=args.no_hl)
    bot = ArcusPythonBot(cfg)

    def _stop(*_: object) -> None:
        bot.stop()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    asyncio.run(bot.run())


if __name__ == "__main__":
    main()
