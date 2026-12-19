"""Configuration loader for Arcus Python HFT Market-Making Bot."""
from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Dict


def _clean_str(val: str) -> str:
    cleaned = "".join(ch if 0x20 <= ord(ch) <= 0x7E else " " for ch in val)
    return cleaned.strip(" \t\r\n\"'")


def load_dotenv(path: str) -> Dict[str, str]:
    kv: Dict[str, str] = {}
    if not path or not os.path.exists(path):
        return kv
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        for raw in f:
            line = raw.split("#", 1)[0]
            if "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = _clean_str(k), _clean_str(v)
            if k:
                kv[k] = v
    return kv


def default_hl_coin_for_market(market: str) -> str:
    """Map Arcus market name to Hyperliquid coin (HIP-3 xyz: prefix for RWA equities)."""
    base = market.upper().split("-")[0].strip()
    rwa_equities = {
        "HOOD", "SNDK", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "META",
        "GOOGL", "GOOG", "COIN", "MSTR", "PLTR", "AMD", "SPY", "QQQ",
    }
    return f"xyz:{base}" if base in rwa_equities else base


@dataclass
class MarketMeta:
    market_id: int = 18
    name: str = "HOOD-USD"
    tick: float = 0.01
    step: float = 1e-7
    min_notional: float = 5.0
    min_size: float = 1e-4
    mark: float = 0.0
    funding_bps_8h: float = 0.0


@dataclass
class Config:
    env_name: str = "mainnet"
    host: str = "api.arcus.xyz"
    ws_url: str = "wss://api.arcus.xyz/v1/ws"
    rest_url: str = "https://api.arcus.xyz"

    address: str = ""
    signing_key_hex: str = ""
    account_index: int = 0
    market: str = "HOOD-USD"
    dry_run: bool = True

    order_usd: float = 35.0
    max_inv_usd: float = 70.0
    hft_inv_skew_bps: float = 2.5
    session_max_loss_usd: float = 1.50

    # Good-fill quoting & toxic-flow defense parameters
    base_half_bps: float = 2.0
    max_quote_off_bps: float = 5.0
    tob_risk_pull_bps: float = 12.0
    vol_spread_k: float = 1.5
    vpin_bucket_usd: float = 500.0
    vpin_pull_thresh: float = 0.75
    ofi_pull_thresh: float = 0.72
    pred_cancel_bps: float = 2.0
    tfi_thresh: float = 0.65
    evap_ratio: float = 0.15
    obi_snap_thresh: float = 0.60
    adverse_markout_bps: float = -6.5
    max_same_side_fills: int = 3
    streak_window_s: float = 45.0
    side_cooldown_s: float = 60.0
    freeze_cooldown_s: float = 120.0
    stop_loss_bps: float = 18.0

    # Hyperliquid Lead Venue
    hl_lead_enabled: bool = True
    hl_ws_url: str = "wss://api.hyperliquid.xyz/ws"
    hl_lead_coin: str = "xyz:HOOD"
    hl_shock_pull_bps: float = 1.8
    hl_fv_weight: float = 0.60
    hl_impulse_min_bps: float = 1.5
    lead_log_path: str = "lead_lag_moves.csv"

    # Queue & execution
    reprice_band_bps: float = 1.0
    requote_cooldown_s: float = 2.5
    max_spread_bps: float = 25.0
    heartbeat_s: float = 15.0
    reconcile_s: float = 15.0
    dms_ttl_s: float = 120.0
    dms_enabled: bool = True
    status_s: float = 10.0
    markout_log_path: str = "fill_markouts.csv"

    @classmethod
    def load(
        cls,
        env_path: str = ".env",
        cli_live: bool = False,
        cli_market: str = "",
        cli_hl_coin: str = "",
        cli_no_hl: bool = False,
    ) -> "Config":
        kv = load_dotenv(env_path)

        def get(key: str, default: str) -> str:
            ev = os.environ.get(key, "")
            if ev:
                return _clean_str(ev)
            return kv.get(key, default) or default

        def getf(key: str, default: float) -> float:
            return float(get(key, str(default)))

        def geti(key: str, default: int) -> int:
            return int(float(get(key, str(default))))

        def getb(key: str, default: bool) -> bool:
            return get(key, "1" if default else "0").lower() in ("1", "true", "yes", "on")

        env_name = get("ARCUS_ENV", "mainnet").lower()
        host = "api.testnet.arcus.xyz" if env_name == "testnet" else "api.arcus.xyz"
        address = get("ARCUS_WALLET_ADDRESS", "")
        key_hex = get("ARCUS_API_SIGNING_KEY", "")
        if key_hex.lower().startswith("0x"):
            key_hex = key_hex[2:]

        market = cli_market or get("MARKET", "HOOD-USD")
        order_usd = getf("ORDER_USD", 35.0)
        hl_coin = cli_hl_coin or get("HL_LEAD_COIN", default_hl_coin_for_market(market))

        cfg = cls(
            env_name=env_name,
            host=host,
            ws_url=f"wss://{host}/v1/ws",
            rest_url=f"https://{host}",
            address=address,
            signing_key_hex=key_hex,
            account_index=geti("ARCUS_ACCOUNT_INDEX", 0),
            market=market,
            dry_run=False if cli_live else getb("DRY_RUN", True),
            order_usd=order_usd,
            max_inv_usd=getf("MAX_INV_USD", max(2.0 * order_usd, 50.0)),
            hft_inv_skew_bps=getf("HFT_INV_SKEW_BPS", 2.5),
            session_max_loss_usd=getf("SESSION_MAX_LOSS_USD", 1.50),
            base_half_bps=getf("L10_BASE_HALF_BPS", getf("BASE_HALF_BPS", 2.0)),
            max_quote_off_bps=getf("L10_MAX_QUOTE_OFF_BPS", 5.0),
            tob_risk_pull_bps=getf("L10_TOB_RISK_PULL_BPS", 12.0),
            vol_spread_k=getf("L10_VOL_SPREAD_K", 1.5),
            vpin_bucket_usd=getf("L10_VPIN_BUCKET_USD", 500.0),
            vpin_pull_thresh=getf("VPIN_PULL_THRESH", 0.75),
            ofi_pull_thresh=getf("OFI_PULL_THRESH", 0.72),
            pred_cancel_bps=getf("L10_PRED_CANCEL_BPS", 2.0),
            tfi_thresh=getf("L10_TFI_THRESH", 0.65),
            evap_ratio=getf("L10_EVAP_RATIO", 0.15),
            obi_snap_thresh=getf("L10_OBI_SNAP_THRESH", 0.60),
            adverse_markout_bps=getf("L10_ADVERSE_MARKOUT_BPS", -6.5),
            max_same_side_fills=geti("MAX_SAME_SIDE_FILLS", 3),
            streak_window_s=getf("STREAK_WINDOW_S", 45.0),
            side_cooldown_s=getf("L10_SIDE_COOLDOWN_S", 60.0),
            freeze_cooldown_s=getf("L10_FREEZE_COOLDOWN_S", 120.0),
            stop_loss_bps=getf("L10_STOP_LOSS_BPS", 18.0),
            hl_lead_enabled=(False if cli_no_hl else getb("HL_LEAD_ENABLED", True)),
            hl_ws_url=get("HL_WS_URL", "wss://api.hyperliquid.xyz/ws"),
            hl_lead_coin=hl_coin,
            hl_shock_pull_bps=getf("HL_SHOCK_PULL_BPS", 1.8),
            hl_fv_weight=getf("HL_FV_WEIGHT", 0.60),
            hl_impulse_min_bps=getf("HL_IMPULSE_MIN_BPS", 1.5),
            lead_log_path=get("LEAD_LOG_PATH", "lead_lag_moves.csv"),
            reprice_band_bps=getf("REQUOTE_BPS", 1.0),
            requote_cooldown_s=getf("MIN_REQUOTE_S", 2.5),
            max_spread_bps=getf("MAX_MARKET_SPREAD_BPS", 25.0),
            heartbeat_s=getf("HEARTBEAT_S", 15.0),
            reconcile_s=getf("RECONCILE_S", 15.0),
            dms_ttl_s=min(300.0, max(30.0, getf("DMS_TTL_S", 120.0))),
            dms_enabled=getb("DMS_ENABLED", True),
            status_s=getf("STATUS_S", 10.0),
            markout_log_path=get("MARKOUT_LOG_PATH", "fill_markouts.csv"),
        )

        if len(cfg.address) != 42 or not cfg.address.lower().startswith("0x"):
            raise ValueError("ARCUS_WALLET_ADDRESS must be a valid 0x40-hex address")
        if len(cfg.signing_key_hex) != 64:
            raise ValueError("ARCUS_API_SIGNING_KEY must be a valid 64-hex Ed25519 private key")
        return cfg
