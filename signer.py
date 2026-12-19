"""Arcus Ed25519 request signer (100% byte-for-byte parity with arcus_mm_cpp)."""
from __future__ import annotations

import json
import math
import time
from typing import Optional

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from config import MarketMeta


def fmt_dec(val: float, max_dp: int = 8) -> str:
    if abs(val) < 1e-12:
        return "0"
    s = f"{val:.{max_dp}f}"
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def to_int_ticks(val: float, unit: float) -> int:
    return int(round(val / unit))


def q_down(val: float, unit: float) -> float:
    return math.floor(val / unit + 1e-9) * unit


def q_up(val: float, unit: float) -> float:
    return math.ceil(val / unit - 1e-9) * unit


class Ed25519Signer:
    OP_PLACE = 1
    OP_CANCEL = 2
    OP_MODIFY = 3
    TIF_CODES = {"GTT": 0, "GTC": 0, "FOK": 1, "IOC": 2, "ALO": 3}

    def __init__(self, key_hex: str, address: str, account_index: int = 0) -> None:
        raw = bytes.fromhex(key_hex)
        if len(raw) != 32:
            raise ValueError("Ed25519 signing key must be 32 bytes (64 hex chars)")
        self._priv = Ed25519PrivateKey.from_private_bytes(raw)
        pub = self._priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        self.api_key = pub.hex()
        self.address = address
        self.addr_lc = address.lower()
        self.ai = account_index
        self._last_ts = 0

    def next_ts(self) -> int:
        now_ns = time.time_ns()
        self._last_ts = max(now_ns, self._last_ts + 1)
        return self._last_ts

    def sign_hex(self, message: str) -> str:
        return self._priv.sign(message.encode("utf-8")).hex()

    def _envelope(self, req_type: str, payload: dict, message: str, ts: int) -> dict:
        return {
            "type": req_type,
            "payload": payload,
            "apiKey": self.api_key,
            "timestamp": str(ts),
            "signature": self.sign_hex(message),
        }

    def build_place(
        self,
        meta: MarketMeta,
        side: str,
        px: float,
        qty: float,
        good_til_us: int,
        tif: str = "ALO",
        reduce_only: bool = False,
        ts_override: Optional[int] = None,
    ) -> dict:
        ts = ts_override if ts_override else self.next_ts()
        tif_code = self.TIF_CODES.get(tif, 3)
        side_code = 0 if side == "BUY" else 1
        r_val = 1 if reduce_only else 0
        g_val = good_til_us * 1000
        p_int = to_int_ticks(px, meta.tick)
        q_int = to_int_ticks(qty, meta.step)

        msg = (
            f'{{"ad":"{self.addr_lc}","ai":{self.ai},"ct":{ts},"g":{g_val},'
            f'"m":{meta.market_id},"op":{self.OP_PLACE},"p":{p_int},"q":{q_int},'
            f'"r":{r_val},"s":{side_code},"t":{tif_code},"v":1}}'
        )
        payload = {
            "address": self.address,
            "accountIndex": self.ai,
            "marketId": meta.market_id,
            "orderSide": side,
            "orderType": "LIMIT",
            "timeInForce": tif,
            "goodTilTime": str(good_til_us),
            "quantity": fmt_dec(qty),
            "price": fmt_dec(px),
            "reduceOnly": reduce_only,
            "timestamp": ts,
        }
        return self._envelope("placeOrder", payload, msg, ts)

    def build_modify(
        self,
        meta: MarketMeta,
        order_id: str,
        side: str,
        px: float,
        qty: float,
        good_til_us: int,
        reduce_only: bool = False,
        ts_override: Optional[int] = None,
    ) -> dict:
        ts = ts_override if ts_override else self.next_ts()
        side_code = 0 if side == "BUY" else 1
        r_val = 1 if reduce_only else 0
        g_val = good_til_us * 1000
        p_int = to_int_ticks(px, meta.tick)
        q_int = to_int_ticks(qty, meta.step)

        msg = (
            f'{{"ad":"{self.addr_lc}","ai":{self.ai},"ct":{ts},"g":{g_val},'
            f'"id":"{order_id}","m":{meta.market_id},"op":{self.OP_MODIFY},'
            f'"p":{p_int},"q":{q_int},"r":{r_val},"s":{side_code},"t":3,"v":1}}'
        )
        payload = {
            "address": self.address,
            "accountIndex": self.ai,
            "marketId": meta.market_id,
            "orderId": order_id,
            "side": side,
            "quantity": fmt_dec(qty),
            "price": fmt_dec(px),
            "timeInForce": "ALO",
            "reduceOnly": reduce_only,
            "goodTilTime": str(good_til_us),
        }
        return self._envelope("modifyOrder", payload, msg, ts)

    def build_cancel(
        self, meta: MarketMeta, order_id: str, ts_override: Optional[int] = None
    ) -> dict:
        ts = ts_override if ts_override else self.next_ts()
        msg = (
            f'{{"ad":"{self.addr_lc}","ai":{self.ai},"ct":{ts},'
            f'"id":"{order_id}","m":{meta.market_id},"op":{self.OP_CANCEL},"v":1}}'
        )
        payload = {
            "address": self.address,
            "accountIndex": self.ai,
            "marketId": meta.market_id,
            "kind": "orderId",
            "orderId": order_id,
            "timestamp": ts,
        }
        return self._envelope("cancelOrder", payload, msg, ts)

    def build_schedule_cancel(
        self, meta: MarketMeta, deadline_us: int, ts_override: Optional[int] = None
    ) -> dict:
        ts = ts_override if ts_override else self.next_ts()
        payload = {
            "accountIndex": self.ai,
            "address": self.address,
            "marketId": meta.market_id,
        }
        if deadline_us > 0:
            payload["time"] = deadline_us
        canon = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        msg = f"{ts}scheduleCancel{canon}"
        return self._envelope("scheduleCancel", payload, msg, ts)
