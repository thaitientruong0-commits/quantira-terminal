#!/usr/bin/env python3
"""GEX Terminal — Real-time Continuous Flow Pure Gamma Exposure Server.

Supports sanctioned live tick feeds (zero API key required out of the box):
  - USTEC / NQ / NAS100 : CME NQ=F Live Futures Tick + QQQ Options Chain
  - US500 / ES          : CME ES=F Live Futures Tick + SPY Options Chain
  - XAUUSD / XAU        : Swissquote Interbank XAU/USD BBO (OANDA-grade) + GLD Options Chain
  - GOLD / GC           : CME COMEX GC=F Live Futures Tick + GLD Options Chain
  - SPX / SPXW          : CBOE ^SPX (CME ES=F implied live outside RTH) + ^SPX Options Chain
  - BTC / ETH           : Binance 24/7 Live bookTicker + Deribit 24/7 Options Chain
  - US Stocks / ETFs    : Yahoo Live/Extended Quote + Parallel Options Chain

Optional broker upgrade hooks (via env vars or feeds_config.json):
  - OANDA v20 (`OANDA_API_KEY`, `OANDA_ACCOUNT_ID`, `OANDA_ENV`)
  - Tradier OPRA/CBOE (`TRADIER_API_KEY`)

Run:  python server.py   ->  http://localhost:8765
"""
from __future__ import annotations

import base64
import collections
import datetime as dt
import gc
import gzip
import hashlib
import hmac
import http.client
import http.cookiejar
import json
import math
import os
import queue
import re
import secrets
import select
import socket
import ssl
import struct
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http import cookies
from zoneinfo import ZoneInfo
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent
ENGINE_DIR = ROOT.parent / "gex-charting-indie"
AUTH_PATH = ROOT / "auth_config.json"
FEEDS_PATH = ROOT / "feeds_config.json"
if (ROOT / "real_gex_engine.py").exists():
    sys.path.insert(0, str(ROOT))
elif ENGINE_DIR.exists():
    sys.path.insert(0, str(ENGINE_DIR))
import real_gex_engine as eng  # noqa: E402

PORT = int(os.environ.get("PORT", "8765"))
OLLAMA = "http://127.0.0.1:11434"
CACHE: dict[str, tuple[float, dict]] = {}
CACHE_TTL = 25.0
CHAIN_CACHE: dict[str, dict] = {}
CHAIN_TTL = 180.0
CHAIN_MAX_STALE = 900.0
CHAIN_REFRESHING: set[str] = set()
RV_CACHE: dict[str, tuple[float, float]] = {}
RV_CACHE_TTL = 3600.0
YAHOO_SESS: dict[str, object] = {"ts": 0.0, "cookie": "", "crumb": ""}
YAHOO_SESS_TTL = 900.0
YAHOO_SENTINEL_IVS = (
    0.0078125, 0.015625, 0.0234375, 0.03125, 0.046875, 0.0625, 0.09375, 0.125
)
LOCK = threading.Lock()
_DISK_LOCK = threading.Lock()
_SYM_RE = re.compile(r"^[A-Z0-9^][A-Z0-9._^=-]{0,11}$")


def _clean_symbol(raw: str) -> str | None:
    r = str(raw or "").upper().strip()
    if not r or ".." in r or "\\" in r or r.count("/") > 1:
        return None
    s = r.replace("/", "")
    if not s or not _SYM_RE.fullmatch(s):
        return None
    return s


def _atomic_write_text(path: Path, text: str) -> None:
    with _DISK_LOCK:
        tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        try:
            tmp.write_text(text, encoding="utf-8")
            tmp.replace(path)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except Exception:
                    pass
COOKIE_NAME = "gex_sess"
IS_CLOUD = bool(os.environ.get("RENDER") or os.environ.get("SPACE_ID") or os.environ.get("CLOUD_PUBLIC") == "1")
# Single shared SSLContext + urllib opener: prevents OpenSSL load_default_certs() leaking ~2-4MB C-heap per HTTPS call on Linux!
_SHARED_SSL_CTX = ssl.create_default_context()
urllib.request.install_opener(urllib.request.build_opener(urllib.request.HTTPSHandler(context=_SHARED_SSL_CTX)))
_DUKA_CLOUD_LOCK = threading.Lock()
if IS_CLOUD:
    try:
        threading.stack_size(512 * 1024)
    except Exception:
        pass
_HEAVY_REQ_SEM = threading.Semaphore(4 if IS_CLOUD else 16)
STREAM_INTERVAL_SEC = 0.50 if IS_CLOUD else 0.15
DESK_INTERVAL_SEC = 0.45 if IS_CLOUD else 0.15
RADAR_SYMS = ("XAUUSD", "USTEC", "US500", "SPX", "BTC", "NVDA")
_CBOE_RAW_CACHE: dict[str, tuple[float, float, dict[int, list[dict]]]] = {}
_CBOE_LOCKS: dict[str, threading.Lock] = {}
_CBOE_CLOUD_LOCK = threading.Lock()
_CHAIN_LOCKS: dict[str, threading.Lock] = {}
_LIBC_REF = None


def _cloud_trim_mem() -> None:
    """Reclaim Python cyclic garbage, bound secondary caches, and ask Linux glibc to return free heap arenas."""
    if not IS_CLOUD:
        return
    with LOCK:
        for _d, _cap in (
            (CACHE, 4), (OPT_FLOW_CACHE, 3), (VP_REFS_CACHE, 2), (HIST_HVN_CACHE, 4),
            (SKEW_CACHE, 2), (EM_STATS_CACHE, 3), (TAPE_CACHE, 3),
        ):
            if len(_d) > _cap:
                for _ok in sorted(_d, key=lambda k: (_d[k][0] if isinstance(_d[k], tuple) else 0.0))[:-_cap]:
                    _d.pop(_ok, None)
        if len(DUKA_HOUR_CACHE) > 2:
            tot_dk = sum(len(v[1]) for v in DUKA_HOUR_CACHE.values())
            if tot_dk > 55000:
                for _ok in sorted(DUKA_HOUR_CACHE, key=lambda k: DUKA_HOUR_CACHE[k][0]):
                    if len(DUKA_HOUR_CACHE) <= 2 or tot_dk <= 55000:
                        break
                    tot_dk -= len(DUKA_HOUR_CACHE[_ok][1])
                    DUKA_HOUR_CACHE.pop(_ok, None)
    gc.collect()
    global _LIBC_REF
    try:
        if _LIBC_REF is None:
            import ctypes
            _LIBC_REF = ctypes.CDLL("libc.so.6")
        _LIBC_REF.malloc_trim(0)
    except Exception:
        pass


def _proc_mem_diag(deep: bool = False) -> dict:
    out: dict[str, object] = {}
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for ln in fh:
                if ln.startswith(("VmRSS:", "VmHWM:", "VmSize:")):
                    k, v = ln.split(":", 1)
                    out[k.lower()] = round(int(v.strip().split()[0]) / 1024.0, 1)
    except Exception:
        pass
    t_names: dict[str, int] = {}
    t_by_id = {th.ident: th.name for th in threading.enumerate()}
    for th in threading.enumerate():
        nm = re.sub(r"-\d+$", "", th.name or "Thread").split("-")[0]
        t_names[nm] = t_names.get(nm, 0) + 1
    with LOCK:
        duka_ticks = sum(len(v[1]) for v in DUKA_HOUR_CACHE.values())
        caches = {
            "CACHE": len(CACHE), "CHAIN": len(CHAIN_CACHE), "CBOE": len(_CBOE_RAW_CACHE),
            "RADAR": len(RADAR_CACHE), "CANDLE": len(CANDLE_CACHE), "CVD": len(CVD_CACHE),
            "CVD_SUB": len(CVD_SUB_CACHE), "DUKA_H": len(DUKA_HOUR_CACHE), "DUKA_TICKS": duka_ticks,
            "TV_BARS": len(TV_BARS_CACHE), "BQ_BARS": len(_BQ_BARS_CACHE),
            "LIVE_FR": len(LIVE_FRAME_CACHE), "CVD_1S_MIN": len(CVD_1S_MIN),
            "TAPE": len(TAPE_CACHE), "OPT_FLOW": len(OPT_FLOW_CACHE),
            "VP_REFS": len(VP_REFS_CACHE), "SKEW": len(SKEW_CACHE),
            "HIST": len(HIST_CACHE), "EM": len(EM_STATS_CACHE),
        }
    res: dict[str, object] = {"mem": out, "threads": threading.active_count(), "thread_groups": t_names, "caches": caches}
    if deep:
        locs: dict[str, int] = {}
        try:
            for tid, fr in sys._current_frames().items():
                stk = []
                cur = fr
                depth = 0
                while cur is not None and depth < 4:
                    fn = os.path.basename(cur.f_code.co_filename or "")
                    if "server.py" in fn or depth == 0:
                        stk.append(f"{cur.f_code.co_name}:{cur.f_lineno}")
                    cur = cur.f_back
                    depth += 1
                key = f"{re.sub(r'-\d+$', '', t_by_id.get(tid) or 'T').split('-')[0]}[{' -> '.join(stk[:3])}]"
                locs[key] = locs.get(key, 0) + 1
        except Exception as _fe:
            locs["err"] = str(_fe)  # type: ignore[assignment]
        res["frames"] = dict(sorted(locs.items(), key=lambda kv: -kv[1])[:18]) if isinstance(next(iter(locs.values()), 0), int) else locs
        tcnt: dict[str, int] = {}
        try:
            objs = gc.get_objects()
            res["gc_objs"] = len(objs)
            for o in objs:
                tn = type(o).__name__
                tcnt[tn] = tcnt.get(tn, 0) + 1
            res["top_types"] = dict(sorted(tcnt.items(), key=lambda kv: -kv[1])[:12])
            del objs
        except Exception:
            pass
    return res


def _proc_rss_mb() -> float | None:
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for ln in fh:
                if ln.startswith("VmRSS:"):
                    return round(int(ln.split()[1]) / 1024.0, 1)
    except Exception:
        pass
    return None
_CANDLE_ENRICH_INFLIGHT: set[tuple[str, str]] = set()
YAHOO_CRUMB_FAIL_UNTIL = 0.0
RADAR_CACHE: dict[str, dict] = {}
RADAR_STARTED = False
WS_HUB_STARTED = False
WS_STATUS: dict[str, object] = {"binance": False, "bybit": False, "okx": False, "coinbase": False, "tradfi": False, "biquote": False, "deribit": False, "hyperliquid": False, "ctrader": False, "capital": False, "yahoo_ws": False, "sina_fut": False, "binance_last": 0.0, "bybit_last": 0.0, "okx_last": 0.0, "coinbase_last": 0.0, "tradfi_last": 0.0, "biquote_last": 0.0, "deribit_last": 0.0, "hyperliquid_last": 0.0, "ctrader_last": 0.0, "capital_last": 0.0, "yahoo_ws_last": 0.0, "sina_fut_last": 0.0, "spot_feeder_last": 0.0}
CRYPTO_EXCH_TRADES: dict[tuple[str, str], collections.deque] = {
    (s, v): collections.deque(maxlen=120)
    for s in ("BTC", "ETH") for v in ("bybit", "okx", "coinbase")
}
CAPITAL_EPIC_MAP: dict[str, str] = {
    "XAUUSD": "GOLD", "XAU": "GOLD",
    "XAGUSD": "SILVER", "XAG": "SILVER",
    "USTEC": "US100", "NAS100": "US100", "NDX": "US100",
    "US500": "US500", "SP500": "US500",
    "NVDA": "NVDA", "AAPL": "AAPL", "MSFT": "MSFT", "TSLA": "TSLA",
    "AMD": "AMD", "AMZN": "AMZN", "GOOGL": "GOOGL", "META": "META", "AVGO": "AVGO",
    "QQQ": "QQQ", "SPY": "SPY", "JPM": "JPM", "WMT": "WMT", "V": "V", "XOM": "XOM",
}
CAPITAL_EPIC_TO_SYMS: dict[str, list[str]] = {}
for _cg, _ce in CAPITAL_EPIC_MAP.items():
    CAPITAL_EPIC_TO_SYMS.setdefault(_ce, []).append(_cg)
CAPITAL_TF_MAP: dict[str, tuple[str, int]] = {
    "m1": ("MINUTE", 60), "m3": ("MINUTE", 180), "m5": ("MINUTE_5", 300),
    "m15": ("MINUTE_15", 900), "m30": ("MINUTE_30", 1800),
    "h1": ("HOUR", 3600), "h4": ("HOUR_4", 14400), "d1": ("DAY", 86400),
}
CAPITAL_RES_TO_TF: dict[str, str] = {
    "MINUTE": "m1", "MINUTE_5": "m5", "MINUTE_15": "m15", "MINUTE_30": "m30",
    "HOUR": "h1", "HOUR_4": "h4", "DAY": "d1",
}
CAPITAL_BARS: dict[tuple[str, str], list[dict]] = {}
CAPITAL_QUOTES: dict[str, dict] = {}
CAPITAL_SESS: dict[str, object] = {"cst": "", "sec": "", "ts": 0.0, "env": "live"}
CAPITAL_META: dict[str, object] = {"error": "", "epics": 0, "env": "live"}
_CAPITAL_AUTH_LOCK = threading.Lock()
_CAPITAL_AUTH_FAIL_UNTIL = 0.0
_CAPITAL_MKT_CACHE: dict[str, tuple[float, dict]] = {}
CTRADER_QUOTES: dict[str, dict] = {}
_YH_V8_QUOTE_CACHE: dict[str, tuple[float, dict]] = {}
_FUT_OR_IDX_EXCL = ("NQ", "ES", "GOLD", "GC", "SPX", "SPXW")
CASH_NDX_SYMS = frozenset({"USTEC", "NAS100"})
CASH_SPX_SYMS = frozenset({"US500", "SP500"})
CASH_CFD_IDX_SYMS = CASH_NDX_SYMS | CASH_SPX_SYMS
FUT_NDX_SYMS = frozenset({"NQ"})
FUT_SPX_SYMS = frozenset({"ES"})
FUT_GOLD_SYMS = frozenset({"GOLD", "GC"})
SPOT_GOLD_SYMS = frozenset({"XAUUSD", "XAU"})
IDX_SPX_SYMS = frozenset({"SPX", "SPXW"})
FUT_TICK_SIZE: dict[str, float] = {"NQ": 0.25, "ES": 0.25, "GOLD": 0.10, "GC": 0.10}
_SCALE_SANITY: dict[str, tuple[float, float]] = {
    "XAUUSD|GLD": (9.0, 13.0), "XAU|GLD": (9.0, 13.0), "GOLD|GLD": (9.0, 13.0), "GC|GLD": (9.0, 13.0),
    "USTEC|QQQ": (34.0, 50.0), "NAS100|QQQ": (34.0, 50.0), "NQ|QQQ": (34.0, 50.0),
    "US500|SPY": (8.5, 12.0), "SP500|SPY": (8.5, 12.0), "ES|SPY": (8.5, 12.0),
}
_SCALE_DISK_PATH = ROOT / "scale_cache.json"


def _quantize_px(sym_u: str, px: float) -> float:
    if not (px > 0 and math.isfinite(px)):
        return 0.0
    tk = FUT_TICK_SIZE.get(sym_u)
    if tk:
        return round(round(px / tk) * tk, 2)
    return round(px, 2)


def _is_us_rth_now(ts_sec: float | None = None) -> bool:
    d_ny = _ny_dt(time.time() if ts_sec is None else float(ts_sec))
    if d_ny.weekday() >= 5 or _us_market_holiday_name(d_ny.date()):
        return False
    hm = d_ny.hour * 60 + d_ny.minute
    return 570 <= hm < 960


def _load_scale_disk() -> None:
    if not _SCALE_DISK_PATH.exists():
        return
    try:
        raw = json.loads(_SCALE_DISK_PATH.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            with LOCK:
                for k, v in raw.items():
                    try:
                        fv = float(v)
                    except Exception:
                        continue
                    bnd = _SCALE_SANITY.get(str(k))
                    if fv > 0 and (bnd is None or (bnd[0] <= fv <= bnd[1])):
                        LAST_VALID_SCALE[str(k)] = fv
    except Exception:
        pass


def _save_scale_disk() -> None:
    try:
        with LOCK:
            dump = {k: round(float(v), 8) for k, v in LAST_VALID_SCALE.items() if float(v) > 0}
        _atomic_write_text(_SCALE_DISK_PATH, json.dumps(dump))
    except Exception:
        pass


TICK_COND = threading.Condition(LOCK)
DESK_COND = threading.Condition(LOCK)
TICK_SEQ: dict[str, int] = collections.defaultdict(int)
_TRADFI_TAPE_OWNER: dict[str, str] = {}
YAHOO_WS_QUOTES: dict[str, dict] = {}
OSTIUM_QUOTES: dict[str, dict] = {}
_WS_SUB_LOCK = threading.Lock()
_WS_SUBS: dict[int, dict] = {}
_WS_SUB_SEQ = 0
_WS_WL_LAST_PUSH: dict[str, float] = {}


def _ws_server_build_frame(opcode: int, payload: bytes | str) -> bytes:
    """Build RFC 6455 unmasked server->client WebSocket frame."""
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    n = len(payload)
    hdr = bytearray([0x80 | (opcode & 0x0F)])
    if n < 126:
        hdr.append(n)
    elif n < 65536:
        hdr.append(126)
        hdr.extend(struct.pack("!H", n))
    else:
        hdr.append(127)
        hdr.extend(struct.pack("!Q", n))
    hdr.extend(payload)
    return bytes(hdr)


def _ws_q_put(q_obj: queue.Queue, item: tuple) -> None:
    try:
        q_obj.put_nowait(item)
    except queue.Full:
        try:
            q_obj.get_nowait()
        except queue.Empty:
            pass
        try:
            q_obj.put_nowait(item)
        except queue.Full:
            pass


def _ws_fanout_tick(sym_u: str, tick_pkt: dict, wl_delta: dict | None = None) -> None:
    """Push 0ms tick + watchlist/corr delta directly to matching /ws subscriber queues (never holds global LOCK)."""
    now_f = time.time()
    send_wl = False
    if wl_delta is not None:
        with _WS_SUB_LOCK:
            last_w = _WS_WL_LAST_PUSH.get(sym_u, 0.0)
            if (now_f - last_w) >= (0.04 if IS_CLOUD else 0.015):
                _WS_WL_LAST_PUSH[sym_u] = now_f
                send_wl = True
            subs_snap = list(_WS_SUBS.values())
    else:
        with _WS_SUB_LOCK:
            subs_snap = list(_WS_SUBS.values())
    if not subs_snap:
        return
    tick_raw = None
    wl_raw = None
    for sub in subs_snap:
        if sub.get("sym") == sym_u:
            if tick_raw is None:
                tick_raw = _ws_server_build_frame(1, json.dumps({"type": "tick", **tick_pkt}, separators=(",", ":")))
            _ws_q_put(sub["q"], ("raw", tick_raw))
        elif send_wl and wl_delta is not None:
            if wl_raw is None:
                wl_raw = _ws_server_build_frame(1, json.dumps({"type": "wl_tick", **wl_delta}, separators=(",", ":")))
            _ws_q_put(sub["q"], ("raw", wl_raw))


def _ws_fanout_frame(fk: str, sym_u: str, ver: int, hm_ver: int, bytes_full: bytes, bytes_slim: bytes) -> None:
    with _WS_SUB_LOCK:
        subs_snap = [s for s in _WS_SUBS.values() if s.get("fk") == fk]
    for sub in subs_snap:
        _ws_q_put(sub["q"], ("frame", ver, hm_ver, bytes_full, bytes_slim))


def _ws_owns_tradfi_key(writer: str, sym_u: str) -> bool:
    with LOCK:
        has_ct = bool(WS_STATUS.get("ctrader") and CTRADER_IS_LIVE)
        ct_has = sym_u in CTRADER_SYM_IDS
        has_cap = bool(WS_STATUS.get("capital") and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"))
        has_bq = bool(WS_STATUS.get("biquote"))
        has_sf = bool(WS_STATUS.get("sina_fut"))
        has_yw = bool(WS_STATUS.get("yahoo_ws") and (sym_u in YAHOO_WS_QUOTES))
        has_tv = bool(WS_STATUS.get("tradfi"))
    if has_ct and ct_has:
        return writer == "ctrader"
    if has_cap and sym_u in CAPITAL_EPIC_MAP:
        return writer == "capital"
    is_cfd_bq = sym_u in SPOT_GOLD_SYMS or sym_u in CASH_CFD_IDX_SYMS or sym_u in ("XAGUSD", "XAG")
    if has_bq and is_cfd_bq and sym_u in BIQUOTE_MAP:
        return writer == "biquote"
    if has_sf and (sym_u in FUT_NDX_SYMS or sym_u in FUT_SPX_SYMS or sym_u in FUT_GOLD_SYMS) and _is_market_open_now(sym_u)[0]:
        return writer == "sina_fut"
    if has_yw and sym_u not in SPOT_GOLD_SYMS and sym_u not in CASH_CFD_IDX_SYMS:
        return writer == "yahoo_ws"
    if has_tv:
        return writer == "tradfi"
    return writer in ("tradfi", "ostium")


def _publish_ws_tick(
    sym_u: str,
    mid: float,
    ts: float,
    source: str,
    state: str,
    writer: str,
    bid: float | None = None,
    ask: float | None = None,
    is_trade: bool = False,
    qty: float = 1.0,
    is_sell: bool | None = None,
    real_vol: bool = False,
) -> None:
    """Single 0ms event-driven tick bus: updates LIVE_TICK_CACHE, RADAR, TRADFI_QUOTES/TAPE, CANDLE_CACHE & wakes SSE."""
    global TRADFI_NEXT_TID, WS_WL_SEQ, _LAST_WL_BUMP
    if not (mid > 0 and math.isfinite(mid)):
        return
    sym_u = sym_u.upper().replace("/", "").strip()
    if writer != "binance" and not _ws_owns_tradfi_key(writer, sym_u):
        return
    now_t = time.time()
    px = _quantize_px(sym_u, mid)
    if px <= 0:
        return
    spec_p = TRADFI_TV_SPEC.get(sym_u)
    tv_k = spec_p[0] if spec_p else sym_u
    mkt_open_p = True if sym_u in ("BTC", "ETH") else _is_market_open_now(sym_u, now_t)[0]
    with LOCK:
        prev_tc = LIVE_TICK_CACHE.get(sym_u)
        prev_tk = (prev_tc or {}).get("tick") or {}
        sc_prev = float(prev_tk.get("scale") or 1.0)
        b_out = round(float(bid), 2) if (bid and bid > 0) else prev_tk.get("bid")
        a_out = round(float(ask), 2) if (ask and ask > 0) else prev_tk.get("ask")
        LIVE_TICK_CACHE[sym_u] = {
            "tick": {
                "spot": px,
                "spot_u": round(px / max(sc_prev, 1e-6), 6),
                "scale": sc_prev,
                "bid": b_out,
                "ask": a_out,
                "feed": source,
                "state": state,
                "ts": ts if ts > 0 else now_t,
            },
            "ts": now_t,
            "ws_pushed": True,
            "writer": writer,
        }
        rc = RADAR_CACHE.get(sym_u)
        if rc:
            if abs(px - float(rc.get("spot") or 0.0)) >= 0.001 or rc.get("market_state") != state:
                rc["spot"] = px
                rc["market_state"] = state
                cws = [float(x) for x in (rc.get("call_wall"), rc.get("put_wall")) if x and float(x) > 0]
                if cws:
                    nw_p = min(cws, key=lambda w: abs(w - px))
                    rc["nearest_pct"] = round((nw_p - px) / px * 100.0, 2)
                if now_t - _LAST_WL_BUMP >= 0.25:
                    WS_WL_SEQ += 1
                    _LAST_WL_BUMP = now_t
        if sym_u not in ("BTC", "ETH"):
            prev_owner = _TRADFI_TAPE_OWNER.get(tv_k)
            if prev_owner and prev_owner != writer:
                TRADFI_TAPE[tv_k].clear()
            _TRADFI_TAPE_OWNER[tv_k] = writer
            prev_q = dict(TRADFI_QUOTES.get(tv_k) or {})
            prev_lp = float(prev_q.get("lp") or 0.0)
            bbo_changed = False
            if bid and bid > 0 and ask and ask >= bid:
                if prev_q.get("bid") != float(bid) or prev_q.get("ask") != float(ask):
                    bbo_changed = True
                prev_q["bid"] = float(bid)
                prev_q["ask"] = float(ask)
            prev_q["lp"] = px
            prev_q["ts"] = now_t
            prev_q["writer"] = writer
            TRADFI_QUOTES[tv_k] = prev_q
            if bbo_changed:
                TRADFI_DEPTH_SEQ[tv_k] += 1
            if is_trade or (mkt_open_p and prev_lp > 0 and px != prev_lp):
                sell_flag = (px < prev_lp) if is_sell is None else bool(is_sell)
                tid = TRADFI_NEXT_TID
                TRADFI_NEXT_TID += 1
                TRADFI_TAPE[tv_k].append({
                    "id": tid,
                    "ts_ms": int((ts if ts > 0 else now_t) * 1000),
                    "p": px,
                    "q": max(float(qty or 0.0), 1.0),
                    "m": sell_flag,
                    "real_vol": bool(real_vol),
                })
                TRADFI_TAPE_SEQ[tv_k] += 1
        # Update in-memory forming candles immediately so /api/candles never lags the WS push!
        pref = f"{sym_u}|"
        for ck_c, hit_c in list(CANDLE_CACHE.items()):
            if not ck_c.startswith(pref):
                continue
            resp_c = hit_c[1]
            bs_c = resp_c.get("bars") if isinstance(resp_c, dict) else None
            if not bs_c:
                continue
            tf_sec_c = int(resp_c.get("tf_sec") or 300)
            tf_lc = str(resp_c.get("tf") or "m5")
            lb_c = bs_c[-1]
            cl0 = float(lb_c.get("c") or 0.0)
            if cl0 > 0 and abs(px - cl0) / cl0 < 0.02:
                if mkt_open_p and tf_lc not in ("h4", "d1") and ts >= float(lb_c.get("ts") or 0.0) + tf_sec_c:
                    new_ts = float(int(ts // tf_sec_c) * tf_sec_c)
                    if new_ts > float(lb_c.get("ts") or 0.0):
                        bs_c.append({"ts": new_ts, "o": px, "h": px, "l": px, "c": px, "v": 0.0, "is_tape": True})
                        if len(bs_c) > 1200:
                            del bs_c[:-1200]
                        continue
                lb_c["c"] = px
                if px > float(lb_c.get("h") or px):
                    lb_c["h"] = px
                if px < float(lb_c.get("l") or px):
                    lb_c["l"] = px
        TICK_SEQ[sym_u] += 1
        tseq_now = TICK_SEQ[sym_u]
        prev_sp_v = float(prev_tk.get("spot") or 0.0)
        s_dir_v = "up" if (prev_sp_v > 0 and px > prev_sp_v) else ("down" if (prev_sp_v > 0 and px < prev_sp_v) else "flat")
        rc_nw = rc.get("nearest_pct") if rc else None
        TICK_COND.notify_all()
        DESK_COND.notify_all()
    _ws_fanout_tick(
        sym_u,
        {
            "symbol": sym_u,
            "spot": px,
            "bid": b_out,
            "ask": a_out,
            "spot_dir": s_dir_v,
            "tick_seq": tseq_now,
            "ts": ts if ts > 0 else now_t,
            "srv_ms": int(now_t * 1000),
            "feed_label": source,
            "state": state,
        },
        {"symbol": sym_u, "spot": px, "state": state, "nearest_pct": rc_nw, "ts": now_t},
    )


def _resolve_authoritative_spot(sym_u: str, allow_network: bool = True) -> float:
    """Single-authority spot resolver matching fetch_live_tick precedence across all endpoints."""
    sym_u = sym_u.upper().replace("/", "").strip()
    now_t = time.time()
    mkt_open = _is_market_open_now(sym_u, now_t)[0]
    with LOCK:
        tc = LIVE_TICK_CACHE.get(sym_u)
        if tc and tc.get("tick"):
            sp = float(tc["tick"].get("spot") or 0.0)
            age = now_t - float(tc.get("ts") or 0.0)
            if sp > 0 and ((not mkt_open) or age < (10.0 if sym_u in ("BTC", "ETH") else 120.0)):
                return _quantize_px(sym_u, sp)
    if sym_u in ("BTC", "ETH"):
        with LOCK:
            tr_dq = WS_TRADES.get(sym_u)
            if tr_dq:
                px_w = float(tr_dq[-1].get("p") or 0.0)
                t_ms = float(tr_dq[-1].get("T") or 0.0)
                if px_w > 0 and (now_t - t_ms / 1000.0) < 15.0:
                    return round(px_w, 2)
        if allow_network:
            bk = fetch_binance_book(sym_u)
            if bk and bk[0] > 0:
                return round(float(bk[0]), 2)
        return 0.0
    if sym_u not in _FUT_OR_IDX_EXCL:
        with LOCK:
            ct_ok = bool(WS_STATUS.get("ctrader") and CTRADER_IS_LIVE)
            ct_q = dict(CTRADER_QUOTES.get(sym_u) or {}) if ct_ok else {}
        if ct_q and float(ct_q.get("mid") or 0.0) > 0:
            return round(float(ct_q["mid"]), 2)
        if sym_u in CAPITAL_EPIC_MAP and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"):
            if allow_network:
                cp_q = _fetch_capital_quote(sym_u)
                if cp_q and float(cp_q.get("mid") or 0.0) > 0:
                    return round(float(cp_q["mid"]), 2)
            else:
                ep = CAPITAL_EPIC_MAP[sym_u]
                with LOCK:
                    wq = dict(CAPITAL_QUOTES.get(ep) or {})
                if wq and float(wq.get("mid") or 0.0) > 0:
                    return round(float(wq["mid"]), 2)
    if sym_u in SPOT_GOLD_SYMS or sym_u in CASH_CFD_IDX_SYMS:
        if allow_network and sym_u in BIQUOTE_MAP:
            bq = fetch_biquote_quote(BIQUOTE_MAP[sym_u])
            if bq and float(bq.get("mid") or 0.0) > 0:
                return round(float(bq["mid"]), 2)
        with LOCK:
            rc = RADAR_CACHE.get(sym_u)
            if rc and float(rc.get("spot") or 0.0) > 0:
                return round(float(rc["spot"]), 2)
        return 0.0
    if sym_u in FUT_NDX_SYMS or sym_u in FUT_SPX_SYMS or sym_u in FUT_GOLD_SYMS or sym_u in IDX_SPX_SYMS:
        ref_t = "NQ=F" if sym_u in FUT_NDX_SYMS else ("ES=F" if sym_u in FUT_SPX_SYMS else ("GC=F" if sym_u in FUT_GOLD_SYMS else "^SPX"))
        if allow_network and mkt_open and sym_u in SINA_FUT_MAP:
            s_code = SINA_FUT_MAP[sym_u][0]
            sb = _fetch_sina_futures_bbo().get(s_code)
            if sb and sb.get("bid", 0) > 0 and sb.get("ask", 0) >= sb.get("bid", 0):
                return _quantize_px(sym_u, (float(sb["bid"]) + float(sb["ask"])) * 0.5)
        if allow_network:
            qv = _fetch_yahoo_v8_quote(ref_t)
            px_v = float((qv or {}).get("regularMarketPrice") or 0.0)
            if px_v > 0:
                return _quantize_px(sym_u, px_v)
        with LOCK:
            rc = RADAR_CACHE.get(sym_u)
            if rc and float(rc.get("spot") or 0.0) > 0:
                return _quantize_px(sym_u, float(rc["spot"]))
        return 0.0
    if allow_network:
        under_s, _ = ALIASES.get(sym_u, (sym_u, None))
        qv_s = _fetch_yahoo_v8_quote(under_s)
        px_s, _, _ = _yahoo_eff_quote(qv_s)
        if px_s > 0:
            return round(px_s, 2)
    with LOCK:
        rc = RADAR_CACHE.get(sym_u)
        if rc and float(rc.get("spot") or 0.0) > 0:
            return round(float(rc["spot"]), 2)
    return 0.0


def _lookup_broker_bar_close(sym_u: str, tf_l: str, target_ts: float, max_skew: float = 600.0, allow_fetch: bool = False) -> float:
    """Return active broker candle close strictly matching target_ts within max_skew seconds (0.0 if missing)."""
    # SPX/SPXW tracks cash ^SPX directly, NEVER raw US500 CFD!
    if sym_u in IDX_SPX_SYMS:
        return 0.0
    arr: list[dict] = []
    with LOCK:
        ep = CAPITAL_EPIC_MAP.get(sym_u)
        if ep and FEEDS.get("capital_api_key"):
            # Never fall back from d1 to m5 against a 00:00 UTC daily timestamp!
            arr = list(CAPITAL_BARS.get((ep, tf_l)) or [])
        if not arr:
            bq_s = BIQUOTE_MAP.get(sym_u)
            if bq_s:
                iv_b = "5m" if tf_l == "m5" else ("1m" if tf_l == "m1" else "1d")
                hit_b = _BQ_BARS_CACHE.get((bq_s, iv_b))
                if hit_b and hit_b[1]:
                    arr = list(hit_b[1])
        if not arr:
            ch = CANDLE_CACHE.get(f"{sym_u}|{tf_l}|full") or CANDLE_CACHE.get(f"{sym_u}|{tf_l}|tail")
            if ch and ch[1] and ch[1].get("bars"):
                fid = str(ch[1].get("feed_id") or "")
                if fid.startswith(("capital:", "ctrader:", "biquote:", "oanda:")):
                    arr = list(ch[1]["bars"])
    if arr:
        best = min(arr, key=lambda b: abs(float(b.get("ts") or 0.0) - target_ts))
        if abs(float(best.get("ts") or 0.0) - target_ts) <= max_skew and float(best.get("c") or 0.0) > 0:
            return float(best["c"])
    if allow_fetch:
        fetched: list[dict] = []
        try:
            if sym_u in CAPITAL_EPIC_MAP and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"):
                fetched = fetch_capital_candles(sym_u, tf_l, count=120) or []
            if not fetched and sym_u in BIQUOTE_MAP:
                iv_b = "5m" if tf_l == "m5" else ("1m" if tf_l == "m1" else "1d")
                fetched = fetch_biquote_bars(BIQUOTE_MAP[sym_u], iv=iv_b, limit=120) or []
        except Exception:
            fetched = []
        if fetched:
            best = min(fetched, key=lambda b: abs(float(b.get("ts") or 0.0) - target_ts))
            if abs(float(best.get("ts") or 0.0) - target_ts) <= max_skew and float(best.get("c") or 0.0) > 0:
                return float(best["c"])
    return 0.0


def _compute_matched_scale(sym: str, under: str, ref: str, live_ref: float, spot_u: float, now_t: float) -> float:
    """Compute options-underlying -> display scale strictly from timestamp-matched RTH quotes/bars (persisted to disk)."""
    key = f"{sym}|{under}"
    bnd = _SCALE_SANITY.get(key)
    def _ok(val: float) -> bool:
        if not (val > 0 and math.isfinite(val)):
            return False
        if bnd is not None:
            return bnd[0] <= val <= bnd[1]
        min_sc = 1.5 if (sym in CASH_CFD_IDX_SYMS or sym in FUT_NDX_SYMS or sym in FUT_SPX_SYMS or sym in FUT_GOLD_SYMS or sym in SPOT_GOLD_SYMS) else 0.0
        return val > min_sc

    with LOCK:
        prev_sc = LAST_VALID_SCALE.get(key, 0.0)
    if _is_us_rth_now(now_t) and live_ref > 0 and spot_u > 0:
        sc = live_ref / spot_u
        if _ok(sc):
            with LOCK:
                LAST_VALID_SCALE[key] = sc
            _save_scale_disk()
            return sc
    if _ok(prev_sc):
        return prev_sc

    # Cold start outside RTH: match last liquid RTH 5m bar of underlying with display symbol at the exact same timestamp!
    try:
        enc_u = urllib.parse.quote(under, safe="")
        d_u = _yahoo_get_json(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc_u}?interval=5m&range=5d&includePrePost=false", "", timeout=6)
        r_u = d_u["chart"]["result"][0]
        ts_u = r_u.get("timestamp") or []
        cl_u = ((r_u.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
        u_t, u_c = 0.0, 0.0
        for t_i, c_i in zip(reversed(ts_u), reversed(cl_u)):
            if c_i is not None and float(c_i) > 0:
                u_t, u_c = float(t_i), float(c_i)
                break
        if u_t > 0 and u_c > 0:
            ref_at_tu = 0.0
            if sym in CAPITAL_EPIC_MAP and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"):
                cb_r = fetch_capital_candles(sym, "m5", count=400)
                if cb_r:
                    best_cb = min(cb_r, key=lambda b: abs(b["ts"] - u_t))
                    if abs(best_cb["ts"] - u_t) <= 600.0 and best_cb["c"] > 0:
                        ref_at_tu = float(best_cb["c"])
            if ref_at_tu <= 0 and sym in BIQUOTE_MAP:
                bq_r = fetch_biquote_bars(BIQUOTE_MAP[sym], iv="m5", limit=500)
                if bq_r:
                    best_bq = min(bq_r, key=lambda b: abs(b["ts"] - u_t))
                    if abs(best_bq["ts"] - u_t) <= 600.0 and best_bq["c"] > 0:
                        ref_at_tu = float(best_bq["c"])
            if ref_at_tu <= 0 and ref and ref != "XAUUSD_BBO":
                enc_r = urllib.parse.quote(ref, safe="")
                d_r = _yahoo_get_json(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc_r}?interval=5m&range=5d&includePrePost=true", "", timeout=6)
                r_r = d_r["chart"]["result"][0]
                ts_r = r_r.get("timestamp") or []
                cl_r = ((r_r.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
                best_dt, best_rc = 999999.0, 0.0
                for t_r, c_r in zip(ts_r, cl_r):
                    if c_r is not None and float(c_r) > 0:
                        dt_r = abs(float(t_r) - u_t)
                        if dt_r < best_dt:
                            best_dt, best_rc = dt_r, float(c_r)
                if best_dt <= 600.0 and best_rc > 0:
                    ref_at_tu = best_rc
            if ref_at_tu > 0:
                sc_m = ref_at_tu / u_c
                if _ok(sc_m):
                    with LOCK:
                        LAST_VALID_SCALE[key] = sc_m
                    _save_scale_disk()
                    return sc_m
    except Exception:
        pass
    if live_ref > 0 and spot_u > 0:
        sc_fb = live_ref / spot_u
        if _ok(sc_fb):
            with LOCK:
                LAST_VALID_SCALE[key] = sc_fb
            return sc_fb
    return prev_sc if prev_sc > 0 else 1.0
HL_L2_MAP: dict[str, str] = {
    "BTC": "BTC", "ETH": "ETH",
    "XAUUSD": "xyz:GOLD", "XAU": "xyz:GOLD", "GOLD": "xyz:GOLD", "GC": "xyz:GOLD",
    "XAGUSD": "xyz:SILVER", "XAG": "xyz:SILVER",
    "USTEC": "xyz:XYZ100", "NAS100": "xyz:XYZ100", "NQ": "xyz:XYZ100", "NDX": "xyz:XYZ100",
    "US500": "xyz:SP500", "ES": "xyz:SP500", "SPX": "xyz:SP500", "SPXW": "xyz:SP500",
    "NVDA": "xyz:NVDA", "AAPL": "xyz:AAPL", "TSLA": "xyz:TSLA",
    "EURUSD": "xyz:EUR", "CL": "xyz:CL",
}
HL_L2_BOOK: dict[str, dict] = {}
CTRADER_DEPTH_BOOK: dict[str, dict] = {}
CTRADER_BARS: dict[tuple[str, str], list[dict]] = {}
CTRADER_SYM_IDS: dict[str, tuple[int, str]] = {}
CTRADER_PENDING: dict[str, dict] = {}
CTRADER_SEND_FN = None
CTRADER_MSG_SEQ = 0
CTRADER_ACC_ID = 0
CTRADER_IS_LIVE = False
CTRADER_TF_MAP: dict[str, tuple[int, int]] = {
    "m1": (1, 60), "m3": (3, 180), "m5": (5, 300), "m15": (7, 900),
    "m30": (8, 1800), "h1": (9, 3600), "h4": (10, 14400), "d1": (12, 86400),
}
CTRADER_PERIOD_TO_TF: dict[object, str] = {
    1: "m1", "M1": "m1", 3: "m3", "M3": "m3", 5: "m5", "M5": "m5",
    7: "m15", "M15": "m15", 8: "m30", "M30": "m30", 9: "h1", "H1": "h1",
    10: "h4", "H4": "h4", 12: "d1", "D1": "d1",
}
CTRADER_META: dict[str, object] = {"symbols": [], "accounts": 0, "error": "", "is_live": False, "trendbars_syms": []}
CTRADER_SYM_ALIASES: dict[str, tuple[str, ...]] = {
    "XAUUSD": ("XAUUSD", "XAU/USD", "XAUUSD.A", "XAUUSD.R", "GOLD", "GOLD.SPOT"),
    "XAU": ("XAUUSD", "XAU/USD", "GOLD"),
    "XAGUSD": ("XAGUSD", "XAG/USD", "SILVER"),
    "XAG": ("XAGUSD", "XAG/USD", "SILVER"),
    "USTEC": ("USTEC", "USTEC100", "NAS100", "US100", "US100.CASH", "NDX100", "NASDAQ"),
    "NAS100": ("NAS100", "USTEC", "USTEC100", "US100", "US100.CASH", "NDX100"),
    "NDX": ("USTEC", "NAS100", "US100", "NDX100"),
    "US500": ("US500", "US500.CASH", "SPX500", "SP500"),
    "SP500": ("US500", "US500.CASH", "SPX500", "SP500"),
    "QQQ": ("QQQ", "QQQ.US", "QQQ.NAS"),
    "SPY": ("SPY", "SPY.US", "SPY.NYSE"),
    "NVDA": ("NVDA", "NVDA.US", "NVDA.NAS"),
    "AAPL": ("AAPL", "AAPL.US", "AAPL.NAS"),
    "MSFT": ("MSFT", "MSFT.US", "MSFT.NAS"),
    "TSLA": ("TSLA", "TSLA.US", "TSLA.NAS"),
    "AMD": ("AMD", "AMD.US", "AMD.NAS"),
    "AMZN": ("AMZN", "AMZN.US", "AMZN.NAS"),
    "GOOGL": ("GOOGL", "GOOGL.US", "GOOG", "GOOGL.NAS"),
    "META": ("META", "META.US", "META.NAS"),
    "AVGO": ("AVGO", "AVGO.US", "AVGO.NAS"),
}
# sym_u -> (tv_symbol, extended_session, source_label, unit_label)
TRADFI_TV_SPEC: dict[str, tuple[str, bool, str, str]] = {
    "XAUUSD": ("OANDA:XAUUSD", False, "OANDA + Dukascopy ECN XAU/USD", "ticks"),
    "XAU":    ("OANDA:XAUUSD", False, "OANDA + Dukascopy ECN XAU/USD", "ticks"),
    "GOLD":   ("COMEX:GC1!", False, "COMEX GC=F Futures", "contracts"),
    "GC":     ("COMEX:GC1!", False, "COMEX GC=F Futures", "contracts"),
    "XAGUSD": ("OANDA:XAGUSD", False, "OANDA + Dukascopy ECN XAG/USD", "ticks"),
    "XAG":    ("OANDA:XAGUSD", False, "OANDA + Dukascopy ECN XAG/USD", "ticks"),
    "USTEC":  ("OANDA:NAS100USD", False, "CME NQ=F + Dukascopy USATECH", "contracts"),
    "NAS100": ("OANDA:NAS100USD", False, "CME NQ=F + Dukascopy USATECH", "contracts"),
    "NQ":     ("CME_MINI:NQ1!", False, "CME Globex NQ=F Futures", "contracts"),
    "US500":  ("OANDA:SPX500USD", False, "CME ES=F + Dukascopy USA500", "contracts"),
    "SP500":  ("OANDA:SPX500USD", False, "CME ES=F + Dukascopy USA500", "contracts"),
    "ES":     ("CME_MINI:ES1!", False, "CME Globex ES=F Futures", "contracts"),
    "SPX":    ("CBOE:SPX", False, "CBOE SPX Live + Dukascopy USA500", "shares"),
    "SPXW":   ("CBOE:SPX", False, "CBOE SPX Live + Dukascopy USA500", "shares"),
    "NDX":    ("TVC:NDX", False, "NASDAQ 100 Live + Dukascopy USATECH", "shares"),
    "QQQ":    ("NASDAQ:QQQ", True, "NASDAQ QQQ (Cboe L2 + Dukascopy ECN)", "shares"),
    "SPY":    ("AMEX:SPY", True, "NYSE Arca SPY (Cboe L2 + Dukascopy ECN)", "shares"),
    "GLD":    ("AMEX:GLD", True, "NYSE Arca GLD (Cboe L2)", "shares"),
    "IWM":    ("AMEX:IWM", True, "NYSE Arca IWM (Cboe L2)", "shares"),
    "NVDA":   ("NASDAQ:NVDA", True, "NASDAQ NVDA (Cboe L2 + Dukascopy ECN)", "shares"),
    "AAPL":   ("NASDAQ:AAPL", True, "NASDAQ AAPL (Cboe L2 + Dukascopy ECN)", "shares"),
    "MSFT":   ("NASDAQ:MSFT", True, "NASDAQ MSFT (Cboe L2 + Dukascopy ECN)", "shares"),
    "GOOGL":  ("NASDAQ:GOOGL", True, "NASDAQ GOOGL (Cboe L2 + Dukascopy ECN)", "shares"),
    "AMZN":   ("NASDAQ:AMZN", True, "NASDAQ AMZN (Cboe L2 + Dukascopy ECN)", "shares"),
    "META":   ("NASDAQ:META", True, "NASDAQ META (Cboe L2)", "shares"),
    "AVGO":   ("NASDAQ:AVGO", True, "NASDAQ AVGO (Cboe L2 + Dukascopy ECN)", "shares"),
    "TSLA":   ("NASDAQ:TSLA", True, "NASDAQ TSLA (Cboe L2 + Dukascopy ECN)", "shares"),
    "AMD":    ("NASDAQ:AMD", True, "NASDAQ AMD (Cboe L2 + Dukascopy ECN)", "shares"),
    "JPM":    ("NYSE:JPM", True, "NYSE JPM (Cboe L2)", "shares"),
    "WMT":    ("NYSE:WMT", True, "NYSE WMT (Cboe L2)", "shares"),
    "V":      ("NYSE:V", True, "NYSE V (Cboe L2)", "shares"),
    "XOM":    ("NYSE:XOM", True, "NYSE XOM (Cboe L2)", "shares"),
}
TV_LIVE_STREAMS = (
    "OANDA:XAUUSD", "VANTAGE:XAUUSD", "ICMARKETS:XAUUSD", "OANDA:XAGUSD",
    "OANDA:NAS100USD", "PEPPERSTONE:NAS100", "OANDA:SPX500USD", "PEPPERSTONE:US500",
    "CBOE:SPX", "TVC:NDX",
    "NASDAQ:QQQ", "AMEX:SPY", "NASDAQ:NVDA", "NASDAQ:AAPL", "NASDAQ:TSLA", "NASDAQ:MSFT",
    "NASDAQ:GOOGL", "NASDAQ:AMZN", "NASDAQ:META", "NASDAQ:AVGO", "NASDAQ:AMD",
    "NYSE:JPM", "NYSE:WMT", "NYSE:V", "NYSE:XOM",
)
# Verified Dukascopy Jetta ECN millisecond Bid/Ask tick feeds (HTTP 200, real bidVolumes/askVolumes, zero crypto!)
DUKA_JETTA_MAP: dict[str, str] = {
    "XAUUSD": "XAU-USD",
    "XAU":    "XAU-USD",
    "GOLD":   "XAU-USD",
    "GC":     "XAU-USD",
    "XAGUSD": "XAG-USD",
    "XAG":    "XAG-USD",
    "USTEC":  "USATECH.IDX-USD",
    "NAS100": "USATECH.IDX-USD",
    "NQ":     "USATECH.IDX-USD",
    "NDX":    "USATECH.IDX-USD",
    "US500":  "USA500.IDX-USD",
    "SP500":  "USA500.IDX-USD",
    "ES":     "USA500.IDX-USD",
    "SPX":    "USA500.IDX-USD",
    "SPXW":   "USA500.IDX-USD",
    "QQQ":    "QQQ.US-USD",
    "SPY":    "SPY.US-USD",
    "NVDA":   "NVDA.US-USD",
    "AAPL":   "AAPL.US-USD",
    "MSFT":   "MSFT.US-USD",
    "TSLA":   "TSLA.US-USD",
    "AMD":    "AMD.US-USD",
    "AMZN":   "AMZN.US-USD",
    "GOOGL":  "GOOGL.US-USD",
    "AVGO":   "AVGO.US-USD",
}
CBOE_BOOK_SYMS = {
    "QQQ", "SPY", "NVDA", "AAPL", "MSFT", "TSLA", "AMZN", "GOOGL", "META", "AVGO", "AMD",
    "IWM", "GLD", "JPM", "WMT", "V", "XOM",
}
SINA_FUT_MAP: dict[str, tuple[str, str]] = {
    "USTEC": ("hf_NQ", "CME NQ"),
    "NAS100": ("hf_NQ", "CME NQ"),
    "NQ": ("hf_NQ", "CME NQ"),
    "US500": ("hf_ES", "CME ES"),
    "SP500": ("hf_ES", "CME ES"),
    "ES": ("hf_ES", "CME ES"),
    "GOLD": ("hf_GC", "COMEX GC"),
    "GC": ("hf_GC", "COMEX GC"),
    "XAUUSD": ("hf_XAU", "London XAU"),
    "XAU": ("hf_XAU", "London XAU"),
}
DUKA_HOUR_CACHE: dict[tuple[str, str], tuple[float, list[tuple[int, float, float, float, float]]]] = {}
DUKA_LAST_ACTIVE_H: dict[str, int] = {}
CBOE_BOOK_CACHE: dict[str, tuple[float, dict]] = {}
SINA_BBO_CACHE: dict[str, tuple[float, dict]] = {}
EM_GC_TAPE_CACHE: dict[str, tuple[float, list[dict]]] = {}
TF_TO_TV_IV: dict[str, str] = {
    "m1": "1", "m3": "3", "m5": "5", "m15": "15", "m30": "30", "h1": "60", "h4": "240", "d1": "1D",
}
WS_TRADES: dict[str, collections.deque] = {"BTC": collections.deque(maxlen=400), "ETH": collections.deque(maxlen=400)}
WS_DEPTH_RAW: dict[str, dict] = {}
BINANCE_DEEP_L2_CACHE: dict[str, tuple[float, list, list]] = {}
HL_L2_WIDE: dict[str, dict] = {}
HL_TRADES: dict[str, collections.deque] = {}
HL_CORE_COINS = ("BTC", "ETH", "xyz:XYZ100", "xyz:SP500", "xyz:GOLD", "xyz:NVDA")
TRADFI_QUOTES: dict[str, dict] = {}
TRADFI_TAPE: dict[str, collections.deque] = collections.defaultdict(lambda: collections.deque(maxlen=300))
TRADFI_TAPE_SEQ: dict[str, int] = collections.defaultdict(int)
TRADFI_DEPTH_SEQ: dict[str, int] = collections.defaultdict(int)
TRADFI_NEXT_TID = 1
TV_BARS_CACHE: dict[tuple[str, str, bool], tuple[float, list[tuple[int, float, float, float, float, float]]]] = {}
SWISSQUOTE_BOOK_CACHE: dict[str, tuple[float, dict]] = {}
WS_OPT_TRADES: dict[str, collections.deque] = {"BTC": collections.deque(maxlen=60), "ETH": collections.deque(maxlen=60)}
WS_OPT_IDS: dict[str, set[str]] = {"BTC": set(), "ETH": set()}
WS_TAPE_SEQ: dict[str, int] = {"BTC": 0, "ETH": 0}
WS_DEPTH_SEQ: dict[str, int] = {"BTC": 0, "ETH": 0}
WS_OPT_SEQ: dict[str, int] = {"BTC": 0, "ETH": 0}
WS_WL_SEQ = 0
WS_OPT_CHAIN_SEQ: dict[str, int] = {}
WS_DERIBIT_CHAIN: dict[str, tuple[float, float, list[dict]]] = {}  # sym -> (ts, index_spot, contracts)
LAST_VALID_SCALE: dict[str, float] = {}
LIVE_TICK_SPEC: dict[str, dict] = {}
_LAST_WL_BUMP = 0.0
RADAR_FUT_BASIS: dict[str, tuple[float, float]] = {}  # sym -> (fut_px, cash_spot_at_sync)
IV_LIVE_SNAPSHOTS: dict[str, dict[int, dict[float, tuple[float, float]]]] = {}
LIVE_TICK_CACHE: dict[str, dict] = {}
LIVE_TICK_LAST_SEEN: dict[str, float] = {}
LIVE_TICK_POLLERS: set[str] = set()
LIVE_FRAME_CACHE: dict[str, dict] = {}
LIVE_FRAME_LAST_SEEN: dict[str, float] = {}
LIVE_FRAME_BUILDERS: set[str] = set()
CANDLE_CACHE: dict[str, tuple[float, dict]] = {}
CVD_CACHE: dict[tuple[str, str], tuple[float, dict]] = {}
CVD_TICK_EX: dict[tuple[str, int, int], list[float]] = {}
CVD_FP_TICK: dict[tuple[str, int, int], dict] = {}
CVD_1S_HIST: dict[tuple[str, int, int], list[float]] = {}
CVD_1S_MIN: dict[tuple[str, int], list[float]] = {}
CVD_1S_BACKFILLING: set[str] = set()
CVD_1S_CACHE_PATH = ROOT / "cvd_1s_cache.json"
CVD_SUB_CACHE: dict[tuple[str, str], tuple[float, object]] = {}


def _load_1s_cache() -> None:
    if not CVD_1S_CACHE_PATH.exists():
        return
    try:
        raw = json.loads(CVD_1S_CACHE_PATH.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return
        cutoff = int(time.time()) - 28 * 3600
        with LOCK:
            for k, v in raw.items():
                if not isinstance(v, list) or len(v) != 3 or ":" not in k:
                    continue
                s, ts_s = k.split(":", 1)
                ts_i = int(ts_s)
                if ts_i >= cutoff:
                    CVD_1S_MIN[(s, ts_i)] = [float(v[0]), float(v[1]), float(v[2])]
    except Exception:
        pass


def _save_1s_cache() -> None:
    try:
        cutoff = int(time.time()) - 28 * 3600
        with LOCK:
            dump = {
                f"{s}:{ts_i}": [round(v[0], 4), round(v[1], 4), round(v[2], 4)]
                for (s, ts_i), v in CVD_1S_MIN.items()
                if ts_i >= cutoff
            }
        _atomic_write_text(CVD_1S_CACHE_PATH, json.dumps(dump))
    except Exception:
        pass


def _record_1s_minutes(sym_u: str, rows_1s: list) -> int:
    """Reduce complete 60-second real Binance 1s klines into exact per-minute [hi, lo, d]."""
    by_min: dict[int, dict[int, float]] = {}
    for r in rows_1s:
        try:
            t_sec = int(int(r[0]) // 1000)
            m_ts = (t_sec // 60) * 60
            v = float(r[5] or 0.0)
            tbv = float(r[9] or 0.0) if len(r) > 9 else 0.0
            by_min.setdefault(m_ts, {})[t_sec] = 2.0 * tbv - v
        except Exception:
            continue
    added = 0
    now_min = (int(time.time()) // 60) * 60
    with LOCK:
        cutoff = now_min - 28 * 3600
        for sk in [k for k in CVD_1S_MIN if k[0] == sym_u and k[1] < cutoff]:
            CVD_1S_MIN.pop(sk, None)
        for m_ts, secs in by_min.items():
            # Only persist CLOSED complete 60-second minutes so excursions start cleanly at sec=0
            if m_ts >= now_min or len(secs) < 60:
                continue
            if (sym_u, m_ts) in CVD_1S_MIN:
                continue
            run = 0.0
            hi = 0.0
            lo = 0.0
            for t_s in sorted(secs):
                run += secs[t_s]
                if run > hi:
                    hi = run
                if run < lo:
                    lo = run
            CVD_1S_MIN[(sym_u, m_ts)] = [round(hi, 4), round(lo, 4), round(run, 4)]
            added += 1
    return added


def _count_1s_cov(sym_u: str, mins: int = 1000) -> int:
    now_min = (int(time.time()) // 60) * 60
    start_min = now_min - mins * 60
    with LOCK:
        return sum(1 for (s, ts_i) in CVD_1S_MIN if s == sym_u and start_min <= ts_i < now_min)


def _maybe_start_1s_backfill(sym_u: str) -> None:
    if sym_u not in ("BTC", "ETH"):
        return
    if _count_1s_cov(sym_u, 1000) >= 950:
        return
    with LOCK:
        if sym_u in CVD_1S_BACKFILLING:
            return
        CVD_1S_BACKFILLING.add(sym_u)

    def _worker() -> None:
        try:
            now_min = (int(time.time()) // 60) * 60
            # Build list of missing 1000s (~16.6m) chunks going back 1000 minutes (900s stride -> zero skipped mins!)
            end_ms_list: list[int] = []
            for p in range(68):
                end_s = now_min - p * 900
                start_s = end_s - 900
                # Check if all closed minutes in this chunk are already cached
                all_have = True
                with LOCK:
                    for m in range((start_s // 60) * 60, (end_s // 60) * 60, 60):
                        if m < now_min and (sym_u, m) not in CVD_1S_MIN:
                            all_have = False
                            break
                if not all_have:
                    end_ms_list.append(end_s * 1000)
            def _fetch_1s(ems: int):
                return eng.fetch_json(
                    f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval=1s&limit=1000&endTime={ems}",
                    timeout=9,
                )

            total_added = 0
            for idx in range(0, len(end_ms_list), 4):
                batch = end_ms_list[idx:idx + 4]
                batch_added = 0
                with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 4)) as ex:
                    futs = [ex.submit(_fetch_1s, ems) for ems in batch]
                    for f in futs:
                        try:
                            rs = f.result() or []
                            batch_added += _record_1s_minutes(sym_u, rs)
                        except Exception:
                            pass
                total_added += batch_added
                if batch_added > 0:
                    _save_1s_cache()
                    with LOCK:
                        for tfc in ("m1", "m3", "m5"):
                            CVD_CACHE.pop((sym_u, tfc), None)
                time.sleep(0.15)
        finally:
            with LOCK:
                CVD_1S_BACKFILLING.discard(sym_u)

    threading.Thread(target=_worker, daemon=True, name=f"cvd-1s-{sym_u}").start()


_load_1s_cache()
CORR_CACHE: dict[str, object] = {"ts": 0.0, "data": None}
SKEW_CACHE: dict[str, tuple[float, dict]] = {}
NEWS_CACHE: dict[str, object] = {
    "ts": 0.0, "last_attempt": 0.0, "data": None,
    "ff_ts": 0.0, "ff_last_attempt": 0.0, "ff_rows": None, "ff_urls": None,
    "ff_etag": "", "ff_last_mod": "",
    "ff_nw_last_attempt": 0.0, "ff_nw_rows": None, "ff_nw_urls": None,
    "ff_version": "", "ff_changed_at": "", "ff_new_count": 0, "ff_keys": None,
    "tv_ts": 0.0, "tv_events": None,
    "hl_ts": 0.0, "headlines": None,
}
NEWS_CACHE_TTL = 180.0
FF_CACHE_TTL = 300.0
FF_NEXTWEEK_TTL = 1800.0
TV_HL_CACHE_TTL = 180.0
NEWS_DISK_CACHE = ROOT / "ff_news_cache.json"
HIST_CACHE: dict[str, tuple[float, list[dict], str]] = {}
HIST_CACHE_TTL = 1800.0
LIVE_OHLC_TAPE: dict[str, list[dict]] = {}
LIVE_RT_RATIO: dict[str, tuple[float, float]] = {}
SWISSQUOTE_FAIL_UNTIL = 0.0
DERIBIT_FAIL_UNTIL = 0.0
CRYPTO_OPRA_PROXY = {"BTC": "IBIT", "ETH": "ETHA"}
GOLD_API_CACHE: dict[str, object] = {"ts": 0.0, "val": None}


def _yahoo_eff_quote(q: dict | None) -> tuple[float, float, str]:
    """Return (price, ts, state) honoring the freshest quote by timestamp (PRE / REGULAR / POST, even when CLOSED)."""
    if not q:
        return 0.0, 0.0, ""
    st = str(q.get("marketState") or "")
    cands: list[tuple[float, float, str]] = []
    reg_p = float(q.get("regularMarketPrice") or 0.0)
    reg_t = float(q.get("regularMarketTime") or 0.0)
    if reg_p > 0:
        cands.append((reg_t, reg_p, st or "REGULAR"))
    pre_p = float(q.get("preMarketPrice") or 0.0)
    pre_t = float(q.get("preMarketTime") or 0.0)
    if pre_p > 0:
        cands.append((pre_t, pre_p, "PRE"))
    post_p = float(q.get("postMarketPrice") or 0.0)
    post_t = float(q.get("postMarketTime") or 0.0)
    if post_p > 0:
        cands.append((post_t, post_p, st if st in ("POST", "POSTPOST", "CLOSED") else "POST"))
    if not cands:
        return 0.0, 0.0, st
    best_t, best_p, best_st = max(cands, key=lambda x: x[0])
    return best_p, best_t, best_st


def _fetch_yahoo_v8_quote(ticker: str) -> dict | None:
    """Crumb-free Yahoo v8 chart quote with extended-hours close & exact prior-day close."""
    tk = str(ticker or "").strip()
    if not tk:
        return None
    now_t = time.time()
    is_open = _is_market_open_now(tk.replace("^", "").replace("=F", ""), now_t)[0]
    ttl = 2.5 if is_open else 30.0
    with LOCK:
        hit = _YH_V8_QUOTE_CACHE.get(tk)
    if hit and (now_t - hit[0]) < ttl:
        return hit[1]
    enc = urllib.parse.quote(tk, safe="")
    try:
        d = _yahoo_get_json(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc}?interval=1m&range=5d&includePrePost=true", "", timeout=5)
        res = d["chart"]["result"][0]
        meta = res.get("meta") or {}
        reg_p = float(meta.get("regularMarketPrice") or 0.0)
        reg_t = float(meta.get("regularMarketTime") or 0.0)
        prev_c = float(meta.get("previousClose") or meta.get("regularMarketPreviousClose") or 0.0)
        ts_list = res.get("timestamp") or []
        closes = ((res.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
        last_ts = 0.0
        last_cl = 0.0
        for tv, cv in reversed(list(zip(ts_list, closes))):
            if cv is not None and float(cv) > 0:
                last_ts = float(tv)
                last_cl = float(cv)
                break
        if prev_c <= 0 and ts_list and closes:
            cur_d = _ny_dt(last_ts or reg_t or now_t).date() if tk not in ("BTC-USD", "ETH-USD") else dt.datetime.fromtimestamp(last_ts or now_t, dt.timezone.utc).date()
            for tv, cv in reversed(list(zip(ts_list, closes))):
                if cv is None or float(cv) <= 0:
                    continue
                d_i = _ny_dt(float(tv)).date() if tk not in ("BTC-USD", "ETH-USD") else dt.datetime.fromtimestamp(float(tv), dt.timezone.utc).date()
                if d_i < cur_d:
                    prev_c = float(cv)
                    break
        if prev_c <= 0:
            prev_c = float(meta.get("chartPreviousClose") or 0.0)
        if reg_p <= 0 and last_cl > 0:
            reg_p, reg_t = last_cl, last_ts
        if reg_p <= 0:
            return hit[1] if hit else None
        out = {
            "symbol": tk,
            "regularMarketPrice": reg_p,
            "regularMarketTime": reg_t,
            "regularMarketPreviousClose": prev_c,
            "marketState": str(meta.get("marketState") or ("REGULAR" if is_open else "CLOSED")),
            "exchange": str(meta.get("exchangeName") or meta.get("exchange") or "US"),
        }
        if last_cl > 0 and last_ts > reg_t + 30.0:
            out["postMarketPrice"] = last_cl
            out["postMarketTime"] = last_ts
        with LOCK:
            _YH_V8_QUOTE_CACHE[tk] = (now_t, out)
            if len(_YH_V8_QUOTE_CACHE) > 40:
                for ok_y in sorted(_YH_V8_QUOTE_CACHE, key=lambda k: _YH_V8_QUOTE_CACHE[k][0])[:-40]:
                    _YH_V8_QUOTE_CACHE.pop(ok_y, None)
        return out
    except Exception:
        return hit[1] if hit else None


def _record_live_tape(sym: str, price: float, ts_sec: float) -> None:
    if not (price > 0):
        return
    if not _is_market_open_now(sym, ts_sec)[0]:
        return
    min_ts = float(int(ts_sec // 60) * 60)
    with LOCK:
        tape = LIVE_OHLC_TAPE.setdefault(sym, [])
        if tape and tape[-1]["ts"] == min_ts:
            b = tape[-1]
            if price > b["h"]:
                b["h"] = price
            if price < b["l"]:
                b["l"] = price
            b["c"] = price
        else:
            # Never fabricate traded volume from HTTP poll counts (keep v=0.0, flag is_tape=True)
            tape.append({"ts": min_ts, "o": price, "h": price, "l": price, "c": price, "v": 0.0, "is_tape": True})
            if len(tape) > 240:
                del tape[:-240]

TF_SPEC: dict[str, tuple[int, str, str, str, float]] = {
    "m1": (60, "1m", "1m", "5d", 6.0),
    "m3": (180, "3m", "1m", "5d", 6.0),
    "m5": (300, "5m", "5m", "1mo", 8.0),
    "m15": (900, "15m", "15m", "1mo", 15.0),
    "m30": (1800, "30m", "30m", "1mo", 15.0),
    "h1": (3600, "1h", "60m", "3mo", 30.0),
    "h4": (14400, "4h", "60m", "6mo", 30.0),
    "d1": (86400, "1d", "1d", "2y", 60.0),
}


def _load_auth() -> dict:
    # Public access mode: no password gate or auth_config.json required.
    return {"access_key": "", "session_secret": "", "session_ttl_sec": 0}


def _load_feeds() -> dict:
    cfg = {
        "oanda_api_key": "",
        "oanda_account_id": "",
        "oanda_env": "practice",
        "tradier_api_key": "",
        "tradier_env": "live",
        "ctrader_client_id": "",
        "ctrader_client_secret": "",
        "ctrader_access_token": "",
        "ctrader_account_id": "",
        "ctrader_env": "live",
        "capital_api_key": "",
        "capital_identifier": "",
        "capital_password": "",
        "capital_env": "live",
    }
    if FEEDS_PATH.exists():
        try:
            disk = json.loads(FEEDS_PATH.read_text(encoding="utf-8"))
            if isinstance(disk, dict):
                for k in cfg:
                    if disk.get(k):
                        cfg[k] = str(disk[k]).strip()
        except Exception:
            pass
    env_map = {
        "oanda_api_key": "OANDA_API_KEY",
        "oanda_account_id": "OANDA_ACCOUNT_ID",
        "oanda_env": "OANDA_ENV",
        "tradier_api_key": "TRADIER_API_KEY",
        "tradier_env": "TRADIER_ENV",
        "ctrader_client_id": "CTRADER_CLIENT_ID",
        "ctrader_client_secret": "CTRADER_CLIENT_SECRET",
        "ctrader_access_token": "CTRADER_ACCESS_TOKEN",
        "ctrader_account_id": "CTRADER_ACCOUNT_ID",
        "ctrader_env": "CTRADER_ENV",
        "capital_api_key": "CAPITAL_API_KEY",
        "capital_identifier": "CAPITAL_IDENTIFIER",
        "capital_password": "CAPITAL_PASSWORD",
        "capital_env": "CAPITAL_ENV",
    }
    for k, env_name in env_map.items():
        if os.environ.get(env_name):
            cfg[k] = os.environ[env_name].strip()
    if cfg["oanda_env"] not in ("practice", "live"):
        cfg["oanda_env"] = "practice"
    if cfg["tradier_env"] not in ("live", "sandbox"):
        cfg["tradier_env"] = "live"
    if cfg["ctrader_env"] not in ("demo", "live"):
        cfg["ctrader_env"] = "live"
    if cfg["capital_env"] not in ("demo", "live"):
        cfg["capital_env"] = "live"
    return cfg


def _feeds_public_status() -> dict:
    acc = FEEDS.get("oanda_account_id") or ""
    acc_mask = (f"***{acc[-4:]}" if len(acc) > 4 else ("***" if acc else ""))
    ct_acc = FEEDS.get("ctrader_account_id") or ""
    ct_ok = bool(FEEDS.get("ctrader_client_id") and FEEDS.get("ctrader_client_secret") and FEEDS.get("ctrader_access_token"))
    return {
        "oanda_configured": bool(FEEDS.get("oanda_api_key") and acc),
        "oanda_env": FEEDS.get("oanda_env") or "practice",
        "oanda_account_masked": acc_mask,
        "oanda_env_override": bool(os.environ.get("OANDA_API_KEY") or os.environ.get("OANDA_ACCOUNT_ID")),
        "tradier_configured": bool(FEEDS.get("tradier_api_key")),
        "tradier_env": FEEDS.get("tradier_env") or "live",
        "tradier_env_override": bool(os.environ.get("TRADIER_API_KEY")),
        "ctrader_app_ready": bool(FEEDS.get("ctrader_client_id") and FEEDS.get("ctrader_client_secret")),
        "ctrader_configured": ct_ok,
        "ctrader_account_id": ct_acc,
        "ctrader_env": FEEDS.get("ctrader_env") or "live",
        "ctrader_is_live_account": bool(CTRADER_META.get("is_live")),
        "ctrader_live": bool(WS_STATUS.get("ctrader")),
        "ctrader_symbols": list(CTRADER_META.get("symbols") or []),
        "ctrader_trendbars_syms": list(CTRADER_META.get("trendbars_syms") or []),
        "ctrader_auth_url": "/ctrader/auth",
        "ctrader_error": str(CTRADER_META.get("error") or ""),
        "capital_configured": bool(FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password")),
        "capital_env": FEEDS.get("capital_env") or "live",
        "capital_live": bool(WS_STATUS.get("capital")),
        "capital_epics_count": int(CAPITAL_META.get("epics") or 0),
        "capital_error": str(CAPITAL_META.get("error") or ""),
        "binance_live": bool(WS_STATUS.get("binance")),
        "bybit_live": bool(WS_STATUS.get("bybit")),
        "okx_live": bool(WS_STATUS.get("okx")),
        "coinbase_live": bool(WS_STATUS.get("coinbase")),
        "hyperliquid_live": bool(WS_STATUS.get("hyperliquid")),
    }


def _test_feeds_live() -> dict:
    out: dict = {}
    ok_oa = bool(FEEDS.get("oanda_api_key") and FEEDS.get("oanda_account_id"))
    if ok_oa:
        try:
            host = "https://api-fxtrade.oanda.com" if FEEDS.get("oanda_env") == "live" else "https://api-fxpractice.oanda.com"
            url = f"{host}/v3/accounts/{urllib.parse.quote(FEEDS['oanda_account_id'])}/pricing?instruments=XAU_USD"
            req = urllib.request.Request(url, headers={"Authorization": f"Bearer {FEEDS['oanda_api_key']}", "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=6) as r:
                d = json.loads(r.read().decode("utf-8"))
            pr = (d.get("prices") or [{}])[0]
            b0 = (pr.get("bids") or [{}])[0].get("price")
            a0 = (pr.get("asks") or [{}])[0].get("price")
            out["oanda"] = {"ok": bool(b0 and a0), "http": r.status, "sample": f"XAU_USD {b0}/{a0}" if (b0 and a0) else "no quotes"}
        except urllib.error.HTTPError as e:
            out["oanda"] = {"ok": False, "http": e.code, "error": f"HTTP {e.code}"}
        except Exception as e:
            out["oanda"] = {"ok": False, "error": str(e)}
    if FEEDS.get("tradier_api_key"):
        try:
            host = "https://sandbox.tradier.com" if FEEDS.get("tradier_env") == "sandbox" else "https://api.tradier.com"
            req = urllib.request.Request(
                f"{host}/v1/markets/quotes?symbols=SPY",
                headers={"Authorization": f"Bearer {FEEDS['tradier_api_key']}", "Accept": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=6) as r:
                d = json.loads(r.read().decode("utf-8"))
            q0 = (d.get("quotes") or {}).get("quote") or {}
            if isinstance(q0, list):
                q0 = q0[0] if q0 else {}
            px = q0.get("last") or q0.get("close")
            out["tradier"] = {"ok": bool(px), "http": r.status, "sample": f"SPY {px}" if px else "no quote"}
        except urllib.error.HTTPError as e:
            out["tradier"] = {"ok": False, "http": e.code, "error": f"HTTP {e.code}"}
        except Exception as e:
            out["tradier"] = {"ok": False, "error": str(e)}
    if FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"):
        try:
            bars_c = fetch_capital_candles("XAUUSD", "m1", count=1)
            if bars_c:
                out["capital"] = {"ok": True, "http": 200, "sample": f"GOLD {bars_c[-1]['c']} ({FEEDS.get('capital_env', 'live')})"}
            else:
                out["capital"] = {"ok": False, "error": str(CAPITAL_META.get("error") or "No GOLD bar returned")}
        except Exception as e:
            out["capital"] = {"ok": False, "error": str(e)}
    return out


AUTH = _load_auth()
FEEDS = _load_feeds()


def make_session_token() -> str:
    exp = int(time.time()) + int(AUTH.get("session_ttl_sec", 315360000))
    payload = base64.urlsafe_b64encode(f"owner:{exp}".encode()).decode().rstrip("=")
    sig = hmac.new(AUTH["session_secret"].encode(), payload.encode(), hashlib.sha256).hexdigest()
    return f"{payload}.{sig}"


def verify_session_token(token: str) -> bool:
    if not token or "." not in token:
        return False
    payload, sig = token.rsplit(".", 1)
    expected = hmac.new(AUTH["session_secret"].encode(), payload.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        return False
    try:
        padded = payload + "=" * (-len(payload) % 4)
        _, exp_s = base64.urlsafe_b64decode(padded).decode().split(":", 1)
        return int(exp_s) > int(time.time())
    except Exception:
        return False


def verify_access_key(candidate: str) -> bool:
    return hmac.compare_digest((candidate or "").strip().upper(), AUTH["access_key"].upper())


LOGIN_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<meta name="robots" content="noindex, nofollow, noarchive, nosnippet" />
<meta name="referrer" content="no-referrer" />
<title>Quantira Terminal — Private Access</title>
<link rel="icon" type="image/svg+xml" href="/logo.svg" />
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;600;700&family=Plus+Jakarta+Sans:wght@600;700;800&display=swap" rel="stylesheet" />
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    min-height: 100vh; display: grid; place-items: center; padding: 20px;
    background: radial-gradient(circle at 50% 15%, rgba(37,99,235,0.08), transparent 48%), #f6f7f9;
    color: #0f172a; font-family: 'Inter', -apple-system, sans-serif;
  }
  .card {
    width: 100%; max-width: 410px; background: #ffffff;
    border: 1px solid rgba(15,23,42,0.09); border-radius: 16px; padding: 30px 26px;
    box-shadow: 0 20px 50px rgba(15,23,42,0.08), 0 1px 3px rgba(15,23,42,0.04);
  }
  .mark {
    width: 52px; height: 52px; border-radius: 14px; overflow: hidden;
    box-shadow: 0 6px 18px rgba(15,23,42,0.10); margin-bottom: 16px;
  }
  .mark img { width: 100%; height: 100%; display: block; }
  h1 { font-family: 'Plus Jakarta Sans', sans-serif; font-size: 26px; font-weight: 800; letter-spacing: -0.02em; line-height: 1.1; color: #0f172a; }
  h1 span { color: #2563eb; font-weight: 600; }
  p { margin-top: 8px; font-size: 12.5px; color: #475569; line-height: 1.55; }
  input {
    width: 100%; margin-top: 20px; padding: 12px 14px; border-radius: 10px;
    background: #f8fafc; border: 1px solid #cbd5e1; color: #0f172a;
    font-family: 'JetBrains Mono', monospace; font-size: 14px; letter-spacing: 0.08em;
    text-transform: uppercase; outline: none; transition: border-color .18s ease, box-shadow .18s ease;
  }
  input:focus { border-color: #2563eb; background: #ffffff; box-shadow: 0 0 0 4px rgba(37,99,235,0.10); }
  button {
    width: 100%; margin-top: 12px; padding: 12px; border: 0; border-radius: 10px;
    background: linear-gradient(135deg, #0f172a 0%, #2563eb 100%); color: #ffffff;
    font-family: 'Plus Jakarta Sans', sans-serif; font-weight: 700;
    font-size: 14px; letter-spacing: 0.04em; cursor: pointer;
    box-shadow: 0 8px 20px rgba(37,99,235,0.22);
  }
  button:hover { filter: brightness(1.06); }
  .err { margin-top: 12px; font-size: 11.5px; color: #e11d48; min-height: 16px; }
  .foot { margin-top: 16px; font-size: 10.5px; color: #64748b; text-align: center; }
</style>
</head>
<body>
  <form class="card" id="f">
    <div class="mark"><img src="/logo.svg" alt="Quantira Terminal" /></div>
    <h1>Quantira <span>Terminal</span></h1>
    <p>Private access gate · Enter your personal Access Key to unlock real-time Orderflow, Level 2 DOM &amp; Gamma Exposure.</p>
    <input id="k" type="password" placeholder="GEX-XXXX-XXXX" autocomplete="off" autofocus required />
    <button type="submit" id="b">UNLOCK TERMINAL</button>
    <div class="err" id="e"></div>
    <div class="foot">Session protected with HMAC-SHA256 HttpOnly cookie</div>
  </form>
  <script>
    document.getElementById('f').addEventListener('submit', async (ev) => {
      ev.preventDefault();
      const btn = document.getElementById('b'), err = document.getElementById('e');
      btn.disabled = true; err.textContent = '';
      try {
        const res = await fetch('/api/login', {
          method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ key: document.getElementById('k').value })
        });
        const j = await res.json();
        if (!res.ok || !j.ok) throw new Error(j.error || 'Invalid access key');
        location.replace('/');
      } catch (e) {
        err.textContent = e.message;
        btn.disabled = false;
      }
    });
  </script>
</body>
</html>"""

# Alias -> (options underlying, live spot reference)
ALIASES = {
    "SPX": ("^SPX", None),
    "SPXW": ("^SPX", None),
    "NDX": ("^NDX", None),
    "USTEC": ("QQQ", "NQ=F"),
    "NAS100": ("QQQ", "NQ=F"),
    "NQ": ("QQQ", "NQ=F"),
    "US500": ("SPY", "ES=F"),
    "SP500": ("SPY", "ES=F"),
    "ES": ("SPY", "ES=F"),
    "XAUUSD": ("GLD", "XAUUSD_BBO"),
    "XAU": ("GLD", "XAUUSD_BBO"),
    "GOLD": ("GLD", "GC=F"),
    "GC": ("GLD", "GC=F"),
}
OANDA_MAP = {
    "XAUUSD": "XAU_USD",
    "XAU": "XAU_USD",
    "USTEC": "NAS100_USD",
    "NAS100": "NAS100_USD",
    "US500": "SPX500_USD",
    "SP500": "SPX500_USD",
}
DTE_DAYS = {"0dte": 0.0, "2d": 2.0, "3d": 3.0, "1w": 7.0, "1m": 31.0}
_INV_SQRT_2PI = 1.0 / math.sqrt(2.0 * math.pi)
_EXP_CLOSE_CACHE: dict[object, float] = {}


def gamma(s: float, k: float, t: float, iv: float) -> float:
    t = max(t, 1.0 / (365.0 * 24.0))
    iv = max(iv, 0.02)
    srt = iv * math.sqrt(t)
    d1 = (math.log(s / k) + 0.5 * iv * iv * t) / srt
    if d1 > 5.0 or d1 < -5.0:
        return 0.0
    return math.exp(-0.5 * d1 * d1) * _INV_SQRT_2PI / (s * srt)


def bs_greeks_ext(s: float, k: float, t: float, iv: float) -> tuple[float, float, float, float, float]:
    """Exact Black-Scholes (r=0) returning (gamma, vanna_per_1pct_iv, charm_per_day, speed_per_1pct_s, zomma_per_1pct_iv)."""
    t = max(t, 1.0 / (365.0 * 24.0))
    iv = max(iv, 0.02)
    srt = iv * math.sqrt(t)
    d1 = (math.log(s / k) + 0.5 * iv * iv * t) / srt
    if d1 > 5.0 or d1 < -5.0:
        return 0.0, 0.0, 0.0, 0.0, 0.0
    d2 = d1 - srt
    pdf = math.exp(-0.5 * d1 * d1) * _INV_SQRT_2PI
    g = pdf / (s * srt)
    vanna = (-pdf * d2 / iv) * 0.01
    charm = (pdf * d2 / (2.0 * t)) / 365.0
    speed = -g * (d1 / srt + 1.0) * 0.01
    zomma = g * (d1 * d2 - 1.0) / iv * 0.01
    return g, vanna, charm, speed, zomma


def calc_max_pain(contracts: list[dict], scale: float = 1.0) -> float | None:
    """Exact O(N log N) intrinsic payout minimizer across ALL unique real strikes weighted by OI."""
    if not contracts:
        return None
    by_k: dict[float, list[float]] = {}
    for c in contracts:
        oi_v = float(c.get("oi") or 0.0)
        if oi_v <= 0.0:
            continue
        k_c = float(c["strike"])
        slot = by_k.setdefault(k_c, [0.0, 0.0])
        if c["side"] == "C":
            slot[0] += oi_v
        else:
            slot[1] += oi_v
    if not by_k:
        return None
    ks = sorted(by_k)
    rem_p = sum(by_k[k][1] for k in ks)
    rem_pk = sum(k * by_k[k][1] for k in ks)
    cum_c = 0.0
    cum_ck = 0.0
    best_k = ks[0]
    best_val = float("inf")
    for p_test in ks:
        c_oi, p_oi = by_k[p_test]
        rem_p -= p_oi
        rem_pk -= p_test * p_oi
        tot = (p_test * cum_c - cum_ck) + (rem_pk - p_test * rem_p)
        if tot < best_val:
            best_val = tot
            best_k = p_test
        cum_c += c_oi
        cum_ck += p_test * c_oi
    return round(best_k * scale, 2)


DEPTH_CACHE: dict[str, tuple[float, dict]] = {}
FUTURES_CACHE: dict[str, tuple[float, dict]] = {}
EM_STATS_CACHE: dict[str, tuple[float, dict]] = {}
GEX_SNAP_PATH = ROOT / "gex_snapshots.json"
GEX_SNAPS: dict[str, list[dict]] = {}
GEX_SNAP_LAST_TS: dict[str, float] = {}


def _load_gex_snaps() -> None:
    if not GEX_SNAP_PATH.exists():
        return
    try:
        d = json.loads(GEX_SNAP_PATH.read_text(encoding="utf-8"))
        if isinstance(d, dict):
            with LOCK:
                for k, arr in d.items():
                    if isinstance(arr, list):
                        GEX_SNAPS[k] = arr[-96:]
                        if arr:
                            GEX_SNAP_LAST_TS[k] = float(arr[-1].get("ts") or 0.0)
    except Exception:
        pass


def _save_gex_snaps() -> None:
    try:
        with LOCK:
            dump = {k: v[-96:] for k, v in GEX_SNAPS.items()}
        _atomic_write_text(GEX_SNAP_PATH, json.dumps(dump))
    except Exception:
        pass


def record_gex_snapshot(frame: dict, force: bool = False) -> dict | None:
    sym = str(frame.get("symbol") or "").upper()
    if not sym:
        return None
    now_t = time.time()
    with LOCK:
        last_t = float(GEX_SNAP_LAST_TS.get(sym) or 0.0)
        if not force and (now_t - last_t) < 900.0:
            return None
        gx = frame.get("greeks_ext") or {}
        snap = {
            "ts": round(now_t, 1),
            "utc": dt.datetime.now(dt.timezone.utc).strftime("%H:%M UTC"),
            "spot": frame.get("spot"),
            "call_wall": frame.get("call_wall"),
            "put_wall": frame.get("put_wall"),
            "flip": frame.get("flip"),
            "net_gex": round(float(frame.get("net_gex") or 0.0), 0),
            "iv": frame.get("iv"),
            "net_charm": round(float(gx.get("net_charm") or 0.0), 0),
            "net_vanna": round(float(gx.get("net_vanna") or 0.0), 0),
            "max_pain": gx.get("max_pain"),
        }
        arr = GEX_SNAPS.setdefault(sym, [])
        arr.append(snap)
        if len(arr) > 96:
            del arr[:-96]
        GEX_SNAP_LAST_TS[sym] = now_t
    _save_gex_snaps()
    return snap


def get_gex_snapshots(sym: str) -> dict:
    sym_u = sym.upper().replace("/", "").strip()
    with LOCK:
        arr = list(GEX_SNAPS.get(sym_u) or [])
    deltas = None
    if len(arr) >= 2:
        cur = arr[-1]
        first = arr[0]
        prev = arr[-2]
        def _df(a, b, key):
            try:
                return round(float(a.get(key) or 0.0) - float(b.get(key) or 0.0), 2)
            except Exception:
                return 0.0
        deltas = {
            "vs_prev": {k: _df(cur, prev, k) for k in ("spot", "call_wall", "put_wall", "flip", "net_gex", "max_pain", "iv")},
            "vs_first": {k: _df(cur, first, k) for k in ("spot", "call_wall", "put_wall", "flip", "net_gex", "max_pain", "iv")},
            "first_utc": first.get("utc"),
            "prev_utc": prev.get("utc"),
        }
    return {"symbol": sym_u, "count": len(arr), "snapshots": arr[-32:], "deltas": deltas}


def _ohlc_tick_path_buy_frac(o: float, h: float, l: float, c: float, prev_c: float = 0.0) -> float:
    """Institutional OHLC tick-path buy-volume fraction (no synthetic randomness)."""
    rng = h - l
    if rng > 1e-9:
        if c >= o:
            up = rng
            dn = (o - l) + (h - c)
        else:
            dn = rng
            up = (h - o) + (c - l)
        return max(0.04, min(0.96, up / max(up + dn, 1e-9)))
    if prev_c > 0 and c != prev_c:
        return 0.72 if c > prev_c else 0.28
    return 0.50


def _tv_ws_connect(timeout: float = 5.0) -> tuple[ssl.SSLSocket, bytes]:
    host = "data.tradingview.com"
    path = "/socket.io/websocket?from=chart%2F"
    raw_sock = socket.create_connection((host, 443), timeout=timeout)
    try:
        raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass
    try:
        ctx = _SHARED_SSL_CTX
        ssock = ctx.wrap_socket(raw_sock, server_hostname=host)
    except Exception:
        try:
            raw_sock.close()
        except Exception:
            pass
        raise
    ssock.settimeout(timeout)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    req = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}\r\n"
        "Origin: https://www.tradingview.com\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "User-Agent: Mozilla/5.0\r\n\r\n"
    ).encode("ascii")
    ssock.sendall(req)
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = ssock.recv(4096)
        if not chunk:
            ssock.close()
            raise RuntimeError("TradingView WS handshake closed")
        buf += chunk
        if len(buf) > 16384:
            ssock.close()
            raise RuntimeError("TradingView WS header overflow")
    hdr_end = buf.index(b"\r\n\r\n") + 4
    status_line = buf[:buf.index(b"\r\n")]
    if b" 101 " not in status_line and not status_line.endswith(b" 101"):
        ssock.close()
        raise RuntimeError(f"TradingView WS rejected: {status_line!r}")
    return ssock, buf[hdr_end:]


def _tv_pack_msg(obj_or_str: object) -> bytes:
    s = obj_or_str if isinstance(obj_or_str, str) else json.dumps(obj_or_str, separators=(",", ":"))
    return f"~m~{len(s)}~m~{s}".encode("utf-8")


def _tv_iter_packets(txt: str):
    pos = 0
    n = len(txt)
    while pos < n and txt.startswith("~m~", pos):
        end_len = txt.find("~m~", pos + 3)
        if end_len < 0:
            break
        try:
            ln = int(txt[pos + 3:end_len])
        except ValueError:
            break
        body_start = end_len + 3
        body_end = body_start + ln
        if body_end > n:
            break
        yield txt[body_start:body_end]
        pos = body_end


def _fetch_tv_bars_batch(
    req_list: list[tuple[str, str, int, bool, float]],
    timeout_s: float = 5.5,
) -> dict[tuple[str, str, bool], list[tuple[int, float, float, float, float, float]]]:
    """Fetch multiple real TradFi OHLCV series over a single TradingView WS with caching."""
    now_t = time.time()
    out: dict[tuple[str, str, bool], list[tuple[int, float, float, float, float, float]]] = {}
    need: list[tuple[str, str, int, bool]] = []
    seen_need: set[tuple[str, str, bool]] = set()
    for tv_sym, tv_iv, n_bars, ext, ttl_s in req_list:
        ck = (tv_sym, tv_iv, bool(ext))
        with LOCK:
            hit = TV_BARS_CACHE.get(ck)
        min_need = max(20, int(n_bars * 0.75))
        if hit and (now_t - hit[0]) < ttl_s and len(hit[1]) >= min_need:
            out[ck] = hit[1][-n_bars:] if n_bars > 0 and len(hit[1]) > n_bars else hit[1]
        elif ck not in seen_need:
            seen_need.add(ck)
            need.append((tv_sym, tv_iv, n_bars, bool(ext)))
    if not need:
        return out
    sock = None
    res_map: dict[str, list[tuple[int, float, float, float, float, float]]] = {}
    key_map: dict[str, tuple[str, str, bool]] = {}
    try:
        sock, leftover = _tv_ws_connect(timeout=min(4.5, timeout_s))
        sock.settimeout(timeout_s)
        buf = bytearray(leftover)
        # Read initial welcome frame
        _ws_recv_frame(sock, buf)
        _ws_send_frame(sock, 1, _tv_pack_msg({"m": "set_auth_token", "p": ["unauthorized_user_token"]}))
        for idx, (tv_sym, tv_iv, n_bars, ext) in enumerate(need):
            cs = f"cs_{idx}"
            ck = (tv_sym, tv_iv, ext)
            key_map[cs] = ck
            res_map[cs] = []
            _ws_send_frame(sock, 1, _tv_pack_msg({"m": "chart_create_session", "p": [cs, ""]}))
            spec: dict[str, object] = {"symbol": tv_sym, "adjustment": "splits"}
            if ext:
                spec["session"] = "extended"
            _ws_send_frame(sock, 1, _tv_pack_msg({"m": "resolve_symbol", "p": [cs, "sym_1", "=" + json.dumps(spec, separators=(",", ":"))]}))
            _ws_send_frame(sock, 1, _tv_pack_msg({"m": "create_series", "p": [cs, "sds_1", "s1", "sym_1", tv_iv, int(n_bars), ""]}))
        done: set[str] = set()
        frag_parts: list[bytes] = []
        deadline = time.time() + timeout_s
        while len(done) < len(need) and time.time() < deadline:
            fin, op, pl = _ws_recv_frame(sock, buf)
            if op == 9:
                _ws_send_frame(sock, 10, pl)
                continue
            if op == 8:
                break
            if op == 10:
                continue
            if op in (1, 0):
                frag_parts.append(pl)
                if not fin:
                    continue
                txt = b"".join(frag_parts).decode("utf-8", "ignore")
                frag_parts.clear()
            else:
                continue
            for body in _tv_iter_packets(txt):
                if body.startswith("~h~"):
                    _ws_send_frame(sock, 1, _tv_pack_msg(body))
                    continue
                if not body.startswith("{"):
                    continue
                try:
                    o = json.loads(body)
                except Exception:
                    continue
                m = o.get("m")
                p = o.get("p") or []
                if m == "timescale_update" and len(p) >= 2 and p[0] in res_map:
                    s_arr = (((p[1].get("sds_1")) or {}).get("s")) or []
                    dst = res_map[p[0]]
                    for r in s_arr:
                        v = r.get("v") or []
                        if len(v) >= 6:
                            try:
                                dst.append((int(float(v[0])), float(v[1]), float(v[2]), float(v[3]), float(v[4]), max(0.0, float(v[5] or 0.0))))
                            except Exception:
                                pass
                elif m in ("series_completed", "series_error", "symbol_error") and p and p[0] in res_map:
                    done.add(p[0])
    except Exception:
        pass
    finally:
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass
    save_t = time.time()
    for cs, ck in key_map.items():
        rows = res_map.get(cs) or []
        if rows:
            with LOCK:
                prev_entry = TV_BARS_CACHE.get(ck)
                merged_map = {r[0]: r for r in (prev_entry[1] if prev_entry and prev_entry[1] else [])}
                for r in rows:
                    merged_map[r[0]] = r
                sorted_rows = [merged_map[k] for k in sorted(merged_map)][-2200:]
                TV_BARS_CACHE[ck] = (save_t, sorted_rows)
                cap_tv = 6 if IS_CLOUD else 96
                if len(TV_BARS_CACHE) > cap_tv:
                    for ok_k in sorted(TV_BARS_CACHE, key=lambda k: TV_BARS_CACHE[k][0])[:-cap_tv]:
                        TV_BARS_CACHE.pop(ok_k, None)
            out[ck] = sorted_rows
        else:
            with LOCK:
                prev = TV_BARS_CACHE.get(ck)
            if prev and prev[1]:
                out[ck] = prev[1]
    return out


def _fetch_swissquote_interbank_book(pair: str = "XAU/USD") -> dict | None:
    """Real multi-venue Interbank XAU/USD or XAG/USD orderbook tiers from Swissquote Bank SA."""
    now_t = time.time()
    with LOCK:
        hit = SWISSQUOTE_BOOK_CACHE.get(pair)
    if hit and (now_t - hit[0]) < 0.8:
        return hit[1]
    try:
        req = urllib.request.Request(
            f"https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/{pair}",
            headers={"User-Agent": eng.UA, "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=3.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        if not isinstance(data, list) or not data:
            return hit[1] if hit else None
        bids: list[dict] = []
        asks: list[dict] = []
        for venue in data:
            topo = venue.get("topo") or {}
            v_name = str(topo.get("platform") or topo.get("server") or "Interbank")
            if "CapitalMarkets" in v_name:
                v_short = "SQ-CM"
            elif "SwissquoteLtd" in v_name:
                v_short = "SQ-Ltd"
            else:
                v_short = v_name[:8]
            for prof in (venue.get("spreadProfilePrices") or []):
                p_name = str(prof.get("spreadProfile") or "std").upper()
                b_px = float(prof.get("bid") or 0.0)
                a_px = float(prof.get("ask") or 0.0)
                b_sp = float(prof.get("bidSpread") or 0.0)
                a_sp = float(prof.get("askSpread") or 0.0)
                if b_px > 0:
                    bids.append({"price": b_px, "venue": v_short, "tier": p_name, "spread": b_sp})
                if a_px > 0:
                    asks.append({"price": a_px, "venue": v_short, "tier": p_name, "spread": a_sp})
        if not bids or not asks:
            return hit[1] if hit else None
        out = {"pair": pair, "bids": bids, "asks": asks, "ts": now_t}
        with LOCK:
            SWISSQUOTE_BOOK_CACHE[pair] = (now_t, out)
        return out
    except Exception:
        return hit[1] if hit else None


def _fetch_duka_jetta_hour(duka_sym: str, hour_ts: int) -> list[tuple[int, float, float, float, float]]:
    """Fetch & decode real millisecond Swiss ECN Bid/Ask ticks from jetta.dukascopy.com (zero WAF, zero crypto!)."""
    dt_h = dt.datetime.fromtimestamp((hour_ts // 3600) * 3600, dt.timezone.utc)
    h_key = dt_h.strftime("%Y/%m/%d/%H")
    ck = (duka_sym, h_key)
    now_t = time.time()
    cur_hour_start = int(now_t // 3600) * 3600
    is_cur_hour = ((hour_ts // 3600) * 3600) >= cur_hour_start
    with LOCK:
        hit = DUKA_HOUR_CACHE.get(ck)
    if hit:
        ttl = 4.0 if is_cur_hour else (3600.0 if hit[1] else 120.0)
        if (now_t - hit[0]) < ttl:
            return hit[1]
    if IS_CLOUD:
        _DUKA_CLOUD_LOCK.acquire()
    try:
        if IS_CLOUD:
            now_t = time.time()
            with LOCK:
                hit2 = DUKA_HOUR_CACHE.get(ck)
            if hit2:
                ttl2 = 4.0 if is_cur_hour else (3600.0 if hit2[1] else 120.0)
                if (now_t - hit2[0]) < ttl2:
                    return hit2[1]
            hit = hit2 or hit
        url = f"https://jetta.dukascopy.com/v1/ticks/{duka_sym}/{h_key}"
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": eng.UA, "Referer": "https://www.dukascopy.com/", "Accept": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=4.5) as resp:
                if resp.status != 200:
                    return hit[1] if hit else []
                raw = resp.read()
            j = json.loads(raw.decode("utf-8"))
            times = j.get("times") or []
            bids = j.get("bids") or []
            asks = j.get("asks") or []
            bvs = j.get("bidVolumes") or []
            avs = j.get("askVolumes") or []
            n = min(len(times), len(bids), len(asks), len(bvs), len(avs))
            if n <= 0 or j.get("bid") is None or j.get("ask") is None:
                with LOCK:
                    DUKA_HOUR_CACHE[ck] = (now_t, [])
                return []
            t_cur = int(j["timestamp"])
            mult = float(j.get("multiplier") or 0.001)
            b_cur = float(j["bid"])
            a_cur = float(j["ask"])
            out: list[tuple[int, float, float, float, float]] = []
            for idx in range(n):
                t_cur += int(times[idx])
                b_cur += float(bids[idx]) * mult
                a_cur += float(asks[idx]) * mult
                bv = max(0.0, float(bvs[idx] or 0.0))
                av = max(0.0, float(avs[idx] or 0.0))
                if b_cur > 0 and a_cur >= b_cur:
                    out.append((t_cur, b_cur, a_cur, bv, av))
            del raw, j, times, bids, asks, bvs, avs
            with LOCK:
                DUKA_HOUR_CACHE[ck] = (now_t, out)
                cap_dk = 8 if IS_CLOUD else 48
                if len(DUKA_HOUR_CACHE) > cap_dk:
                    for ok_k in sorted(DUKA_HOUR_CACHE, key=lambda k: DUKA_HOUR_CACHE[k][0])[:-cap_dk]:
                        DUKA_HOUR_CACHE.pop(ok_k, None)
                if IS_CLOUD and len(DUKA_HOUR_CACHE) > 2:
                    tot_dk = sum(len(v[1]) for v in DUKA_HOUR_CACHE.values())
                    if tot_dk > 55000:
                        for ok_k in sorted(DUKA_HOUR_CACHE, key=lambda k: DUKA_HOUR_CACHE[k][0]):
                            if ok_k == ck or len(DUKA_HOUR_CACHE) <= 2 or tot_dk <= 55000:
                                break
                            tot_dk -= len(DUKA_HOUR_CACHE[ok_k][1])
                            DUKA_HOUR_CACHE.pop(ok_k, None)
            return out
        except Exception:
            if not hit:
                with LOCK:
                    DUKA_HOUR_CACHE[ck] = (now_t, [])
            return hit[1] if hit else []
    finally:
        if IS_CLOUD:
            _DUKA_CLOUD_LOCK.release()


def _fetch_duka_jetta_recent_ticks(
    sym_u: str,
    ref_end_ts: int | None = None,
    n_hours: int = 4,
    max_probe_back: int = 8,
) -> tuple[str, list[tuple[int, float, float, float, float]]]:
    """Fetch the most recent active UTC hours of real Dukascopy ECN ticks in parallel."""
    duka_sym = DUKA_JETTA_MAP.get(sym_u)
    if not duka_sym:
        return "", []
    with LOCK:
        known_h = DUKA_LAST_ACTIVE_H.get(duka_sym, 0)
    if ref_end_ts and ref_end_ts > 0:
        anchor_h = (int(ref_end_ts) // 3600) * 3600
    elif known_h > 0:
        anchor_h = known_h
    else:
        anchor_h = (int(time.time()) // 3600) * 3600
    # Step back at most max_probe_back hours to find the latest active market hour (handles weekend/holiday close)
    cand_hours = [anchor_h - i * 3600 for i in range(max(1, n_hours))]
    fetched: dict[int, list[tuple[int, float, float, float, float]]] = {}
    if IS_CLOUD:
        deadline = time.monotonic() + 6.5
        for h in cand_hours:
            if time.monotonic() > deadline:
                break
            try:
                fetched[h] = _fetch_duka_jetta_hour(duka_sym, h) or []
            except Exception:
                fetched[h] = []
        if not any(fetched.values()) and max_probe_back > n_hours:
            empty_streak = 0
            for h in [anchor_h - i * 3600 for i in range(n_hours, max_probe_back)]:
                if time.monotonic() > deadline or empty_streak >= 3:
                    break
                try:
                    rows_p = _fetch_duka_jetta_hour(duka_sym, h) or []
                    fetched[h] = rows_p
                    empty_streak = 0 if rows_p else (empty_streak + 1)
                except Exception:
                    fetched[h] = []
                    empty_streak += 1
    else:
        with ThreadPoolExecutor(max_workers=min(8, len(cand_hours))) as ex:
            futs = {h: ex.submit(_fetch_duka_jetta_hour, duka_sym, h) for h in cand_hours}
            for h, fu in futs.items():
                try:
                    fetched[h] = fu.result() or []
                except Exception:
                    fetched[h] = []
        if not any(fetched.values()) and max_probe_back > n_hours:
            extra_h = [anchor_h - i * 3600 for i in range(n_hours, max_probe_back)]
            with ThreadPoolExecutor(max_workers=min(8, len(extra_h))) as ex:
                futs = {h: ex.submit(_fetch_duka_jetta_hour, duka_sym, h) for h in extra_h}
                for h, fu in futs.items():
                    try:
                        fetched[h] = fu.result() or []
                    except Exception:
                        fetched[h] = []
    # Also fetch earlier hours before the first active hour if we only grabbed the close edge
    active_h = sorted(h for h, r in fetched.items() if r)
    if not active_h:
        return duka_sym, []
    with LOCK:
        if active_h[-1] > DUKA_LAST_ACTIVE_H.get(duka_sym, 0):
            DUKA_LAST_ACTIVE_H[duka_sym] = active_h[-1]
    if len(active_h) < n_hours:
        min_a = active_h[0]
        fill_h = [min_a - i * 3600 for i in range(1, n_hours - len(active_h) + 1)]
        if IS_CLOUD:
            fill_dl = time.monotonic() + 3.0
            for h in fill_h:
                if time.monotonic() > fill_dl:
                    break
                try:
                    rows = _fetch_duka_jetta_hour(duka_sym, h) or []
                    if rows:
                        fetched[h] = rows
                except Exception:
                    pass
        else:
            with ThreadPoolExecutor(max_workers=min(4, len(fill_h))) as ex:
                futs = {h: ex.submit(_fetch_duka_jetta_hour, duka_sym, h) for h in fill_h}
                for h, fu in futs.items():
                    try:
                        rows = fu.result() or []
                        if rows:
                            fetched[h] = rows
                    except Exception:
                        pass
    all_ticks: list[tuple[int, float, float, float, float]] = []
    for h in sorted(fetched):
        if fetched[h]:
            all_ticks.extend(fetched[h])
    return duka_sym, all_ticks


def _aggregate_duka_ticks(
    ticks: list[tuple[int, float, float, float, float]],
    b_sec: int,
) -> tuple[dict[int, dict], dict[int, list]]:
    """Aggregate real millisecond Bid/Ask ticks into exact Lee-Ready/quote-rule delta, CVD wicks & VWAP/Abs peak."""
    if not ticks:
        return {}, {}
    aggs: dict[int, dict] = {}
    bins_by_bk: dict[int, dict[float, list[float]]] = {}
    # Detect fixed/asymmetric dummy quote sizes (e.g. Dukascopy USATECH 220/290, USA500 450/600)
    # that inject a permanent artificial buy/sell bias under quote-size weighting.
    use_unit_weight = False
    if len(ticks) >= 100:
        r_sum = 0.0
        r_cnt = 0
        uniq_pairs: set[tuple[int, int]] = set()
        for _, _, _, _bv, _av in ticks:
            if len(uniq_pairs) <= 4:
                uniq_pairs.add((round(_bv * 10), round(_av * 10)))
            _tot_sz = _bv + _av
            if _tot_sz > 0.0:
                r_sum += _av / _tot_sz
                r_cnt += 1
        mean_r = (r_sum / r_cnt) if r_cnt > 0 else 0.5
        if len(uniq_pairs) <= 3 or abs(mean_r - 0.5) >= 0.025:
            use_unit_weight = True

    prev_mid = 0.0
    prev_bv = 0.0
    prev_av = 0.0
    last_sign = 1.0
    # Precompute median positive quote depth so zero-side fractional-lot ticks (e.g. XAU-USD) never spike to 1.0!
    _pos_qs = sorted(x for _, _, _, _bv, _av in ticks for x in (_bv, _av) if x > 0)
    med_q_pos = _pos_qs[len(_pos_qs) // 2] if _pos_qs else 1.0
    for ts_ms, bid, ask, bv, av in ticks:
        mid = (bid + ask) * 0.5
        if prev_mid > 0.0:
            d_mid = mid - prev_mid
            if d_mid > 1e-9:
                last_sign = 1.0
            elif d_mid < -1e-9:
                last_sign = -1.0
            elif not use_unit_weight:
                imb_d = (bv - prev_bv) - (av - prev_av)
                if imb_d > 1e-6:
                    last_sign = 1.0
                elif imb_d < -1e-6:
                    last_sign = -1.0
        prev_mid = mid
        prev_bv = bv
        prev_av = av
        is_buy = last_sign > 0.0
        if use_unit_weight:
            # Equal-weight Lee-Ready tick rule (zero bias from constant asymmetric broker quote lots)
            q = 1.0
        else:
            # Quote-liquidity tick volume (av consumed on lift, bv hit on sell; NEVER inject 1.0 spike on fractional lots!)
            q_raw = max(av if is_buy else bv, 0.0)
            if q_raw > 0:
                q = q_raw
            else:
                half_ba = (bv + av) * 0.5
                q = half_ba if half_ba > 0 else med_q_pos
        signed_q = q if is_buy else -q
        bk = ((ts_ms // 1000) // b_sec) * b_sec
        sl = aggs.get(bk)
        if sl is None:
            sl = {
                "tot": q, "buy": q if is_buy else 0.0, "sell": 0.0 if is_buy else q,
                "pv": mid * q, "lo": mid, "hi": mid,
                "d_run": signed_q, "d_hi": max(0.0, signed_q), "d_lo": min(0.0, signed_q),
                "ticks": 1,
            }
            aggs[bk] = sl
        else:
            sl["tot"] += q
            if is_buy:
                sl["buy"] += q
            else:
                sl["sell"] += q
            sl["pv"] += mid * q
            if mid < sl["lo"]:
                sl["lo"] = mid
            if mid > sl["hi"]:
                sl["hi"] = mid
            run = sl["d_run"] + signed_q
            sl["d_run"] = run
            if run > sl["d_hi"]:
                sl["d_hi"] = run
            if run < sl["d_lo"]:
                sl["d_lo"] = run
            sl["ticks"] += 1
        # Bin mid price into ~20 slices per candle range (round dynamically by instrument scale)
        p_step = 0.01 if mid < 500 else (0.1 if mid < 5000 else 0.5)
        pk = round(round(mid / p_step) * p_step, 3)
        bm = bins_by_bk.setdefault(bk, {})
        bsl = bm.get(pk)
        if bsl is None:
            bm[pk] = [q if is_buy else 0.0, 0.0 if is_buy else q]
        elif is_buy:
            bsl[0] += q
        else:
            bsl[1] += q

    fp_out: dict[int, list] = {}
    for bk, sl in aggs.items():
        lo_p = sl["lo"]
        hi_p = sl["hi"]
        span = max(hi_p - lo_p, 1e-9)
        bm = bins_by_bk.get(bk) or {}
        abs_px = sl["pv"] / max(sl["tot"], 1e-9)
        abs_max = -1.0
        vol_px = abs_px
        vol_max = -1.0
        for pk, (bp, sp) in bm.items():
            ab = 2.0 * min(bp, sp)
            vt = bp + sp
            if ab > abs_max:
                abs_max = ab
                abs_px = pk
            if vt > vol_max:
                vol_max = vt
                vol_px = pk
        f_abs = max(0.0, min(1.0, (abs_px - lo_p) / span)) if (hi_p - lo_p) > 1e-9 else 0.5
        f_vol = max(0.0, min(1.0, (vol_px - lo_p) / span)) if (hi_p - lo_p) > 1e-9 else 0.5
        # mode=6: Dukascopy Jetta real millisecond ECN Bid/Ask tick microstructure!
        _rd = lambda val: round(val, 4 if abs(val) < 1.0 else 2)
        fp_out[bk] = [round(f_abs, 4), _rd(max(abs_max, 0.0)), round(f_vol, 4), _rd(max(vol_max, 0.0)), _rd(sl["buy"]), _rd(sl["sell"]), 6]
    return aggs, fp_out


def _fetch_cboe_multi_book(sym_u: str) -> dict | None:
    """Real multi-venue Cboe U.S. Equities order book + last 40 prints (EDGX + BZX + BYX + EDGA, HTTP 200 keyless!)."""
    if sym_u not in CBOE_BOOK_SYMS:
        return None
    now_t = time.time()
    with LOCK:
        hit = CBOE_BOOK_CACHE.get(sym_u)
    if hit and (now_t - hit[0]) < 1.2:
        return hit[1]
    exchs = ("edgx", "bzx", "byx", "edga")

    def _get_one(ex: str) -> tuple[str, dict | None]:
        try:
            req = urllib.request.Request(
                f"https://www.cboe.com/json/{ex}/book/{sym_u}",
                headers={"User-Agent": eng.UA, "Referer": f"https://www.cboe.com/us/equities/market_statistics/book/{sym_u}/", "Accept": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=3.5) as r:
                if r.status != 200:
                    return ex.upper(), None
                j = json.loads(r.read().decode("utf-8"))
                return ex.upper(), (j.get("data") if j.get("success") else None)
        except Exception:
            return ex.upper(), None

    raw_ex: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 4)) as ex:
        for nm, d in ex.map(_get_one, exchs):
            if d:
                raw_ex[nm] = d
    if not raw_ex:
        return hit[1] if hit else None

    bid_agg: dict[float, list] = {}  # px -> [qty, set(venues)]
    ask_agg: dict[float, list] = {}
    prints: list[dict] = []
    tot_vol = 0.0
    last_px = 0.0
    status_lbl = ""
    ts_lbl = ""
    for ex_nm, d in raw_ex.items():
        tot_vol += float(d.get("volume") or 0.0)
        if not last_px and float(d.get("last") or 0.0) > 0:
            last_px = float(d["last"])
        if not status_lbl and d.get("status"):
            status_lbl = str(d["status"])
        if not ts_lbl and d.get("timestamp"):
            ts_lbl = str(d["timestamp"])
        for row in (d.get("bids") or []):
            if len(row) >= 2:
                qty, px = float(row[0] or 0.0), round(float(row[1] or 0.0), 4)
                if qty > 0 and px > 0:
                    sl = bid_agg.setdefault(px, [0.0, set()])
                    sl[0] += qty
                    sl[1].add(ex_nm)
        for row in (d.get("asks") or []):
            if len(row) >= 2:
                qty, px = float(row[0] or 0.0), round(float(row[1] or 0.0), 4)
                if qty > 0 and px > 0:
                    sl = ask_agg.setdefault(px, [0.0, set()])
                    sl[0] += qty
                    sl[1].add(ex_nm)
        # Parse trade rows: ['HH:MM:SS', 'qty', 'price', 'HH:MM:SS.ffffff']
        date_part = str(d.get("timestamp") or "")[:10]
        for idx_t, tr in enumerate(d.get("trades") or []):
            if len(tr) >= 3:
                try:
                    t_str = str(tr[3] if len(tr) >= 4 else tr[0])
                    qty = float(tr[1] or 0.0)
                    px = float(tr[2] or 0.0)
                    if qty <= 0 or px <= 0:
                        continue
                    ts_ms = 0
                    if date_part and len(t_str) >= 8:
                        iso = f"{date_part}T{t_str[:15]}+00:00"
                        try:
                            # Cboe book timestamps are US/Eastern wall clock -> convert to UTC epoch
                            naive = dt.datetime.strptime(f"{date_part} {t_str[:15]}", "%Y-%m-%d %H:%M:%S.%f" if "." in t_str[:15] else "%Y-%m-%d %H:%M:%S")
                            et_tz = ZoneInfo("America/New_York")
                            ts_ms = int(naive.replace(tzinfo=et_tz).timestamp() * 1000)
                        except Exception:
                            ts_ms = int(now_t * 1000) - idx_t * 1000
                    prints.append({
                        "venue": ex_nm,
                        "time": t_str[:8],
                        "ts_ms": ts_ms,
                        "price": px,
                        "qty": qty,
                    })
                except Exception:
                    pass
    prints.sort(key=lambda x: (x["ts_ms"], x["price"]))
    # Assign aggressor side via tick rule across merged Cboe matching-engine prints
    prev_p = 0.0
    last_s = "BUY"
    for p_it in prints:
        if prev_p > 0:
            if p_it["price"] > prev_p:
                last_s = "BUY"
            elif p_it["price"] < prev_p:
                last_s = "SELL"
        p_it["side"] = last_s
        prev_p = p_it["price"]
    out = {
        "symbol": sym_u,
        "venues": sorted(raw_ex.keys()),
        "bids": sorted([[px, v[0], "+".join(sorted(v[1]))] for px, v in bid_agg.items()], key=lambda x: -x[0]),
        "asks": sorted([[px, v[0], "+".join(sorted(v[1]))] for px, v in ask_agg.items()], key=lambda x: x[0]),
        "prints": prints,
        "volume": tot_vol,
        "last": last_px,
        "status": status_lbl,
        "timestamp": ts_lbl,
        "ts": now_t,
    }
    with LOCK:
        CBOE_BOOK_CACHE[sym_u] = (now_t, out)
    return out


def _fetch_sina_futures_bbo() -> dict[str, dict]:
    """Single-shot real L1 BBO + contract bid/ask sizes for CME NQ, ES, COMEX GC, London XAU (~1.1s)."""
    now_t = time.time()
    with LOCK:
        hit = SINA_BBO_CACHE.get("_all")
    if hit and (now_t - hit[0]) < 0.25:
        return hit[1]
    try:
        req = urllib.request.Request(
            "https://hq.sinajs.cn/list=hf_GC,hf_NQ,hf_ES,hf_XAU",
            headers={"User-Agent": eng.UA, "Referer": "https://finance.sina.com.cn/"},
        )
        with urllib.request.urlopen(req, timeout=3.0) as r:
            txt = r.read().decode("gb18030", errors="ignore")
        parsed: dict[str, dict] = {}
        for line in txt.splitlines():
            if not line.startswith("var hq_str_"):
                continue
            eq = line.find("=")
            if eq < 0:
                continue
            code = line[len("var hq_str_"):eq].strip()
            val = line[eq + 1:].strip().strip('";')
            parts = val.split(",")
            if len(parts) < 12:
                continue
            bid = float(parts[2] or 0.0) if parts[2] else 0.0
            ask = float(parts[3] or 0.0) if parts[3] else 0.0
            b_sz = float(parts[10] or 0.0) if parts[10] else 0.0
            a_sz = float(parts[11] or 0.0) if parts[11] else 0.0
            if bid > 0 and ask >= bid:
                parsed[code] = {"bid": bid, "ask": ask, "bid_size": b_sz, "ask_size": a_sz, "ts_str": parts[6]}
        if parsed:
            with LOCK:
                SINA_BBO_CACHE["_all"] = (now_t, parsed)
        return parsed
    except Exception:
        return hit[1] if hit else {}


def _fetch_em_comex_gc_tape() -> list[dict]:
    """Real COMEX GC00Y contract prints (price, contracts, side 1=SELL/2=BUY) from Eastmoney."""
    now_t = time.time()
    with LOCK:
        hit = EM_GC_TAPE_CACHE.get("GC")
    if hit and (now_t - hit[0]) < 8.0:
        return hit[1]
    try:
        req = urllib.request.Request(
            "https://push2.eastmoney.com/api/qt/stock/details/get?secid=101.GC00Y&pos=-60&fields1=f1,f2,f3,f4&fields2=f51,f52,f53,f54,f55",
            headers={"User-Agent": eng.UA, "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=5.5) as r:
            j = json.loads(r.read().decode("utf-8"))
        dets = ((j.get("data") or {}).get("details")) or []
        out: list[dict] = []
        base_ms = int(now_t * 1000)
        for ix, row in enumerate(dets):
            ps = str(row).split(",")
            if len(ps) < 5:
                continue
            px = float(ps[1] or 0.0)
            qty = float(ps[2] or 0.0)
            side_c = str(ps[4])
            if px <= 0 or qty <= 0:
                continue
            out.append({
                "id": 900000 + ix,
                "ts_ms": base_ms - (len(dets) - ix) * 1000,
                "time_lbl": ps[0],
                "price": px,
                "qty": qty,
                "side": "SELL" if side_c == "1" else "BUY",
                "buy_v": 0.0 if side_c == "1" else qty,
                "sell_v": qty if side_c == "1" else 0.0,
            })
        if out:
            with LOCK:
                EM_GC_TAPE_CACHE["GC"] = (now_t, out)
        return out
    except Exception:
        return hit[1] if hit else []


def _build_depth_walls(sym_u: str, bids_raw: list, asks_raw: list, source_lbl: str, px_scale: float = 1.0) -> dict:
    best_bid = float(bids_raw[0][0]) * px_scale
    best_ask = float(asks_raw[0][0]) * px_scale
    mid = (best_bid + best_ask) * 0.5
    is_top20 = len(bids_raw) <= 25 and len(asks_raw) <= 25
    if mid >= 20000:
        step = 1.0 if is_top20 else 10.0
    elif mid >= 5000:
        step = 0.25 if is_top20 else 2.5
    elif mid >= 1000:
        step = 0.10 if is_top20 else 1.0
    else:
        step = 0.02 if is_top20 else 0.25
    b_map: dict[float, list[float]] = {}
    a_map: dict[float, list[float]] = {}
    bid_usd_tot = 0.0
    ask_usd_tot = 0.0
    for p_s, q_s in bids_raw:
        pf_raw, qf = float(p_s), float(q_s)
        if not (pf_raw > 0 and qf > 0):
            continue
        usd = pf_raw * qf
        pf = pf_raw * px_scale
        bid_usd_tot += usd
        bk = round(pf, 2) if is_top20 else round(math.floor(pf / step) * step, 2)
        sl = b_map.setdefault(bk, [0.0, 0.0])
        sl[0] += qf
        sl[1] += usd
    for p_s, q_s in asks_raw:
        pf_raw, qf = float(p_s), float(q_s)
        if not (pf_raw > 0 and qf > 0):
            continue
        usd = pf_raw * qf
        pf = pf_raw * px_scale
        ask_usd_tot += usd
        bk = round(pf, 2) if is_top20 else round(math.ceil(pf / step) * step, 2)
        sl = a_map.setdefault(bk, [0.0, 0.0])
        sl[0] += qf
        sl[1] += usd
    top_bids = [
        {"price": k, "qty": round(v[0], 4), "usd": round(v[1], 0), "dist_pct": round((k - mid) / mid * 100.0, 3)}
        for k, v in (sorted(b_map.items(), key=lambda kv: -kv[0])[:10] if is_top20 else sorted(b_map.items(), key=lambda kv: -kv[1][1])[:10])
    ]
    top_asks = [
        {"price": k, "qty": round(v[0], 4), "usd": round(v[1], 0), "dist_pct": round((k - mid) / mid * 100.0, 3)}
        for k, v in (sorted(a_map.items(), key=lambda kv: kv[0])[:10] if is_top20 else sorted(a_map.items(), key=lambda kv: -kv[1][1])[:10])
    ]
    tot = bid_usd_tot + ask_usd_tot
    return {
        "symbol": sym_u,
        "supported": True,
        "unit_mode": "usd",
        "source": source_lbl,
        "ws_live": "WS" in source_lbl,
        "mid": round(mid, 2),
        "best_bid": round(best_bid, 2),
        "best_ask": round(best_ask, 2),
        "bucket_step": step,
        "bid_usd_total": round(bid_usd_tot, 0),
        "ask_usd_total": round(ask_usd_tot, 0),
        "imbalance_pct": round((bid_usd_tot / tot * 100.0) if tot > 0 else 50.0, 1),
        "bids": top_bids,
        "asks": top_asks,
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
    }


def fetch_hyperliquid_l2(symbol: str) -> dict:
    """Real 24/7 Hyperliquid L2 Order Book (Crypto + HIP-3 TradFi perp DEX xyz:*, zero API key!)."""
    sym_u = symbol.upper().replace("/", "").strip()
    coin = HL_L2_MAP.get(sym_u)
    if not coin:
        return {"symbol": sym_u, "supported": False, "reason": f"No Hyperliquid L2 market mapped for {sym_u}.", "bids": [], "asks": []}
    now_t = time.time()
    with LOCK:
        bk = HL_L2_BOOK.get(coin)
        ws_ok = bool(WS_STATUS.get("hyperliquid"))
    if not bk or (now_t - float(bk.get("ts") or 0.0)) > 8.0:
        try:
            req = urllib.request.Request(
                "https://api.hyperliquid.xyz/info",
                data=json.dumps({"type": "l2Book", "coin": coin}).encode("utf-8"),
                headers={"Content-Type": "application/json", "User-Agent": eng.UA},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=4.5) as r:
                j = json.loads(r.read().decode("utf-8"))
            lv = j.get("levels") or [[], []]
            if lv[0] and lv[1]:
                bk = {"coin": coin, "bids": lv[0][:20], "asks": lv[1][:20], "ts": now_t, "ws": False}
                with LOCK:
                    HL_L2_BOOK[coin] = bk
        except Exception as e:
            if not bk:
                return {"symbol": sym_u, "supported": False, "reason": f"Hyperliquid L2 unavailable: {e}", "bids": [], "asks": []}
    bids_raw = bk.get("bids") or []
    asks_raw = bk.get("asks") or []
    if not bids_raw or not asks_raw:
        return {"symbol": sym_u, "supported": False, "reason": "Empty Hyperliquid L2 book", "bids": [], "asks": []}
    best_b = float(bids_raw[0]["px"])
    best_a = float(asks_raw[0]["px"])
    mid = (best_b + best_a) * 0.5
    b_rows = []
    a_rows = []
    b_usd = 0.0
    a_usd = 0.0
    for x in bids_raw[:15]:
        px, sz, cnt = float(x["px"]), float(x["sz"]), int(x.get("n") or 1)
        u = px * sz
        b_usd += u
        b_rows.append({"price": px, "qty": sz, "usd": round(u, 0), "n": cnt, "tier_label": f"{cnt} ord", "dist_pct": round((px - mid) / mid * 100.0, 4)})
    for x in asks_raw[:15]:
        px, sz, cnt = float(x["px"]), float(x["sz"]), int(x.get("n") or 1)
        u = px * sz
        a_usd += u
        a_rows.append({"price": px, "qty": sz, "usd": round(u, 0), "n": cnt, "tier_label": f"{cnt} ord", "dist_pct": round((px - mid) / mid * 100.0, 4)})
    tot_u = b_usd + a_usd
    is_hip3 = ":" in coin
    spot_ref = 0.0
    with LOCK:
        tc_h = LIVE_TICK_CACHE.get(sym_u)
        if tc_h and tc_h.get("tick"):
            spot_ref = float(tc_h["tick"].get("spot") or 0.0)
        if spot_ref <= 0:
            rc_h = RADAR_CACHE.get(sym_u)
            if rc_h:
                spot_ref = float(rc_h.get("spot") or 0.0)
    basis_pts = round(mid - spot_ref, 4 if mid < 50 else 2) if spot_ref > 0 else 0.0
    basis_pct = round((mid - spot_ref) / spot_ref * 100.0, 2) if spot_ref > 0 else 0.0
    basis_diverged = bool(spot_ref > 0 and abs(basis_pct) > 0.15)
    lbl = f"Hyperliquid {'HIP-3 Perp' if is_hip3 else 'Perp'} L2 ({coin} · {'WS' if (ws_ok and bk.get('ws')) else 'REST'} · {len(b_rows)}B/{len(a_rows)}A)"
    if basis_diverged:
        lbl += f" · ⚠ Perp Basis {basis_pts:+.2f} ({basis_pct:+.2f}%)"
    return {
        "symbol": sym_u,
        "coin": coin,
        "supported": True,
        "unit_mode": "hl_l2",
        "source": lbl,
        "ws_live": bool(ws_ok and bk.get("ws")),
        "mid": round(mid, 4 if mid < 50 else 2),
        "spot_ref": round(spot_ref, 4 if spot_ref < 50 else 2) if spot_ref > 0 else None,
        "basis_pts": basis_pts if spot_ref > 0 else None,
        "basis_pct": basis_pct if spot_ref > 0 else None,
        "basis_diverged": basis_diverged,
        "best_bid": best_b,
        "best_ask": best_a,
        "bucket_step": 0.01,
        "bid_usd_total": round(b_usd, 0),
        "ask_usd_total": round(a_usd, 0),
        "imbalance_pct": round((b_usd / tot_u * 100.0) if tot_u > 0 else 50.0, 1),
        "bids": b_rows,
        "asks": a_rows,
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
    }


def _reanchor_depth_resp(sym_u: str, resp: dict) -> dict:
    """Lock non-crypto DOM mid & levels to authoritative spot (0.000% equality across Spot & DOM)."""
    if not resp or not resp.get("supported") or sym_u in ("BTC", "ETH"):
        return resp
    auth_sp = _resolve_authoritative_spot(sym_u, allow_network=False)
    cur_mid = float(resp.get("mid") or 0.0)
    if auth_sp <= 0 or cur_mid <= 0:
        return resp
    q_sp = _quantize_px(sym_u, auth_sp)
    if abs(q_sp - cur_mid) / max(q_sp, 1e-6) >= 0.02:
        return resp
    delta = q_sp - cur_mid
    is_tiers = resp.get("unit_mode") == "interbank_tiers"
    dec_lv = 3 if is_tiers else 2
    out = dict(resp)
    out["mid"] = q_sp
    if abs(delta) >= 0.004:
        if resp.get("best_bid") is not None:
            out["best_bid"] = round(float(resp["best_bid"]) + delta, dec_lv)
        if resp.get("best_ask") is not None:
            out["best_ask"] = round(float(resp["best_ask"]) + delta, dec_lv)
        out["bids"] = [
            {**x, "price": round(float(x["price"]) + delta, dec_lv), "dist_pct": round(((float(x["price"]) + delta) - q_sp) / q_sp * 100.0, 4)}
            for x in (resp.get("bids") or [])
        ]
        out["asks"] = [
            {**x, "price": round(float(x["price"]) + delta, dec_lv), "dist_pct": round(((float(x["price"]) + delta) - q_sp) / q_sp * 100.0, 4)}
            for x in (resp.get("asks") or [])
        ]
    return out


def fetch_orderbook_walls(symbol: str) -> dict:
    """Real L2/Interbank Book:
    - Priority 0 (when ctrader_* configured): cTrader Open API Broker LP Real Level 2 DOM.
    - BTC/ETH: Binance Vision 100ms WebSocket L2 Depth.
    - XAUUSD/GOLD/XAG: Swissquote Bank SA Multi-Venue Interbank Book (9 Tiers).
    - US Equities/ETFs: Cboe 4-Venue Real Equities Order Book (EDGX/BZX/BYX/EDGA).
    - US Indices: Sina CME Futures L1 BBO / Live Institutional BBO."""
    sym_u = symbol.upper().replace("/", "").strip()
    now_t = time.time()
    # Priority 0: Live cTrader Open API Broker LP Level 2 DOM (auto-activates when user sets ctrader_* keys!)
    with LOCK:
        ct_d = CTRADER_DEPTH_BOOK.get(sym_u)
        ct_ok = bool(WS_STATUS.get("ctrader"))
    if ct_d and (now_t - float(ct_d.get("ts") or 0.0)) < 15.0 and ct_d.get("bids") and ct_d.get("asks"):
        bids_s = sorted(ct_d["bids"].values(), key=lambda x: -x["price"])[:10]
        asks_s = sorted(ct_d["asks"].values(), key=lambda x: x["price"])[:10]
        best_b, best_a = bids_s[0]["price"], asks_s[0]["price"]
        mid = (best_b + best_a) * 0.5
        b_tot = sum(x["size"] for x in bids_s)
        a_tot = sum(x["size"] for x in asks_s)
        tot = b_tot + a_tot
        return {
            "symbol": sym_u,
            "supported": True,
            "unit_mode": "ctrader_l2",
            "source": f"cTrader Open API LP L2 DOM ({ct_d.get('sym_name', sym_u)} · {'WS' if ct_ok else 'buf'} · {len(bids_s)}B/{len(asks_s)}A)",
            "ws_live": ct_ok,
            "mid": _quantize_px(sym_u, mid),
            "best_bid": best_b,
            "best_ask": best_a,
            "bucket_step": 0.01,
            "bid_usd_total": round(sum(x["price"] * x["size"] for x in bids_s), 0),
            "ask_usd_total": round(sum(x["price"] * x["size"] for x in asks_s), 0),
            "imbalance_pct": round((b_tot / tot * 100.0) if tot > 0 else 50.0, 1),
            "bids": [{"price": x["price"], "qty": x["size"], "usd": round(x["price"] * x["size"], 0), "tier_label": "LP L2", "dist_pct": round((x["price"] - mid) / mid * 100.0, 4)} for x in bids_s],
            "asks": [{"price": x["price"], "qty": x["size"], "usd": round(x["price"] * x["size"], 0), "tier_label": "LP L2", "dist_pct": round((x["price"] - mid) / mid * 100.0, 4)} for x in asks_s],
            "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
        }
    if sym_u in ("BTC", "ETH"):
        with LOCK:
            ws_d = WS_DEPTH_RAW.get(sym_u)
            ws_ok = bool(WS_STATUS.get("binance"))
        if ws_d and (now_t - float(ws_d.get("ts") or 0.0)) < 10.0 and ws_d.get("bids") and ws_d.get("asks"):
            lbl = f"Binance Vision WS {sym_u}USDT depth20@100ms" if ws_ok else f"Binance Vision {sym_u}USDT L2 (buffered)"
            out = _build_depth_walls(sym_u, ws_d["bids"], ws_d["asks"], lbl)
            with LOCK:
                DEPTH_CACHE[sym_u] = (now_t, out)
            return out
        with LOCK:
            hit = DEPTH_CACHE.get(sym_u)
        if hit and (now_t - hit[0]) < 1.5:
            return hit[1]
        try:
            raw = eng.fetch_json(f"https://data-api.binance.vision/api/v3/depth?symbol={sym_u}USDT&limit=1000", timeout=8)
        except Exception as e:
            if hit and hit[1]:
                return {**hit[1], "stale": True}
            return {"symbol": sym_u, "supported": True, "unit_mode": "usd", "bids": [], "asks": [], "error": f"depth fetch failed: {e}"}
        bids_raw = raw.get("bids") or []
        asks_raw = raw.get("asks") or []
        if not bids_raw or not asks_raw:
            if hit and hit[1]:
                return {**hit[1], "stale": True}
            return {"symbol": sym_u, "supported": True, "unit_mode": "usd", "bids": [], "asks": [], "error": "empty depth"}
        out = _build_depth_walls(sym_u, bids_raw, asks_raw, f"Binance Vision {sym_u}USDT L2 Depth (1000 lvls)")
        with LOCK:
            DEPTH_CACHE[sym_u] = (now_t, out)
        return out

    # Precious metals: Swissquote Bank SA Multi-Venue Interbank Book (9 real tiers, zero crypto!)
    if sym_u in ("XAUUSD", "XAU", "GOLD", "GC", "XAGUSD", "XAG"):
        pair = "XAG/USD" if sym_u in ("XAGUSD", "XAG") else "XAU/USD"
        sqb = _fetch_swissquote_interbank_book(pair)
        if sqb and sqb["bids"] and sqb["asks"]:
            best_b = max(x["price"] for x in sqb["bids"])
            best_a = min(x["price"] for x in sqb["asks"])
            sq_mid = (best_b + best_a) * 0.5
            basis = 0.0
            ref_sp = _resolve_authoritative_spot(sym_u, allow_network=True)
            if sym_u in ("GOLD", "GC", "XAUUSD", "XAU") and ref_sp > 0 and sq_mid > 0 and abs(ref_sp - sq_mid) / sq_mid < 0.05:
                basis = ref_sp - sq_mid
            mid = sq_mid + basis
            bids_sorted = sorted(sqb["bids"], key=lambda x: (-x["price"], x["spread"]))
            asks_sorted = sorted(sqb["asks"], key=lambda x: (x["price"], x["spread"]))
            b_out = [
                {
                    "price": round(x["price"] + basis, 3),
                    "qty": round(x["spread"], 1),
                    "usd": 0,
                    "tier_label": f"{x['venue']} {x['tier']}",
                    "spread_pts": round(x["spread"], 1),
                    "dist_pct": round(((x["price"] + basis) - mid) / mid * 100.0, 4),
                }
                for x in bids_sorted[:9]
            ]
            a_out = [
                {
                    "price": round(x["price"] + basis, 3),
                    "qty": round(x["spread"], 1),
                    "usd": 0,
                    "tier_label": f"{x['venue']} {x['tier']}",
                    "spread_pts": round(x["spread"], 1),
                    "dist_pct": round(((x["price"] + basis) - mid) / mid * 100.0, 4),
                }
                for x in asks_sorted[:9]
            ]
            b_tag_sq = f" · basis->{sym_u} ({basis:+.2f})" if abs(basis) >= 0.01 else ""
            return _reanchor_depth_resp(sym_u, {
                "symbol": sym_u,
                "supported": True,
                "unit_mode": "interbank_tiers",
                "source": f"Swissquote Bank SA Multi-Venue Interbank Book ({len(bids_sorted)} Bid / {len(asks_sorted)} Ask Tiers{b_tag_sq})",
                "ws_live": False,
                "mid": round(mid, 2),
                "best_bid": round(best_b + basis, 3),
                "best_ask": round(best_a + basis, 3),
                "bucket_step": 0.01,
                "bid_usd_total": 0,
                "ask_usd_total": 0,
                "imbalance_pct": None,
                "bids": b_out,
                "asks": a_out,
                "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
            })
        return {"symbol": sym_u, "supported": False, "reason": f"Swissquote {pair} Interbank Book temporarily unavailable.", "bids": [], "asks": []}

    # US Equities / ETFs: Real Multi-Venue Cboe Matching-Engine Order Book (EDGX + BZX + BYX + EDGA)!
    if sym_u in CBOE_BOOK_SYMS:
        cb = _fetch_cboe_multi_book(sym_u)
        if cb and cb.get("bids") and cb.get("asks"):
            best_b = float(cb["bids"][0][0])
            best_a = float(cb["asks"][0][0])
            mid = (best_b + best_a) * 0.5
            b_usd_tot = sum(float(x[0]) * float(x[1]) for x in cb["bids"])
            a_usd_tot = sum(float(x[0]) * float(x[1]) for x in cb["asks"])
            tot_u = b_usd_tot + a_usd_tot
            b_rows = [
                {
                    "price": round(float(x[0]), 2),
                    "qty": round(float(x[1]), 0),
                    "usd": round(float(x[0]) * float(x[1]), 0),
                    "tier_label": str(x[2]),
                    "dist_pct": round((float(x[0]) - mid) / mid * 100.0, 4),
                }
                for x in cb["bids"][:10]
            ]
            a_rows = [
                {
                    "price": round(float(x[0]), 2),
                    "qty": round(float(x[1]), 0),
                    "usd": round(float(x[0]) * float(x[1]), 0),
                    "tier_label": str(x[2]),
                    "dist_pct": round((float(x[0]) - mid) / mid * 100.0, 4),
                }
                for x in cb["asks"][:10]
            ]
            v_str = "/".join(cb["venues"])
            return _reanchor_depth_resp(sym_u, {
                "symbol": sym_u,
                "supported": True,
                "unit_mode": "usd",
                "source": f"Cboe U.S. Equities Live Book ({v_str} · {len(b_rows)}B/{len(a_rows)}A · {cb.get('status') or 'Book'})",
                "ws_live": False,
                "mid": round(mid, 2),
                "best_bid": round(best_b, 2),
                "best_ask": round(best_a, 2),
                "bucket_step": 0.01,
                "bid_usd_total": round(b_usd_tot, 0),
                "ask_usd_total": round(a_usd_tot, 0),
                "imbalance_pct": round((b_usd_tot / tot_u * 100.0) if tot_u > 0 else 50.0, 1),
                "bids": b_rows,
                "asks": a_rows,
                "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
            })

    # US Indices / Equities / ETFs fallback: Real L1 Institutional BBO (Sina CME/COMEX sizes / OANDA / Biquote / Yahoo)
    spec = TRADFI_TV_SPEC.get(sym_u)
    tv_sym = spec[0] if spec else sym_u
    bid_p, ask_p, bid_sz, ask_sz, bbo_src = 0.0, 0.0, 0.0, 0.0, ""
    if sym_u in SINA_FUT_MAP:
        s_code, s_lbl = SINA_FUT_MAP[sym_u]
        sb = _fetch_sina_futures_bbo().get(s_code)
        if sb and sb.get("bid", 0) > 0 and sb.get("ask", 0) >= sb.get("bid", 0):
            with LOCK:
                tc_s = LIVE_TICK_CACHE.get(sym_u)
                ref_s = float((tc_s or {}).get("tick", {}).get("spot") or 0.0)
            if ref_s <= 0 and sym_u in ("US500", "SP500", "USTEC", "NAS100") and sym_u in BIQUOTE_MAP:
                bq_ref = _fetch_capital_quote(sym_u) or fetch_biquote_quote(BIQUOTE_MAP[sym_u])
                if bq_ref and float(bq_ref.get("mid") or 0.0) > 0:
                    ref_s = float(bq_ref["mid"])
            s_mid = (sb["bid"] + sb["ask"]) * 0.5
            if ref_s <= 0 and sym_u in ("NQ", "ES") and not _is_market_open_now(sym_u, now_t)[0]:
                ref_s = _resolve_authoritative_spot(sym_u, allow_network=True)
            if ref_s <= 0 or abs(s_mid - ref_s) / ref_s <= 0.03:
                basis_s = 0.0
                if sym_u in ("US500", "SP500", "USTEC", "NAS100") and ref_s > 0 and abs(ref_s - s_mid) / s_mid <= 0.03:
                    basis_s = ref_s - s_mid
                elif sym_u in ("NQ", "ES") and not _is_market_open_now(sym_u, now_t)[0] and ref_s > 0 and abs(ref_s - s_mid) / s_mid <= 0.02:
                    basis_s = round((ref_s - s_mid) / 0.25) * 0.25
                bid_p, ask_p = float(sb["bid"]) + basis_s, float(sb["ask"]) + basis_s
                bid_sz, ask_sz = float(sb.get("bid_size") or 0.0), float(sb.get("ask_size") or 0.0)
                bbo_src = f"Sina {s_lbl} L1 BBO" + (f" · basis->{sym_u}" if abs(basis_s) > 0.05 else "")
    if bid_p <= 0 and sym_u in CAPITAL_EPIC_MAP:
        cp_b = _fetch_capital_quote(sym_u)
        if cp_b and float(cp_b.get("bid") or 0.0) > 0 and float(cp_b.get("ask") or 0.0) >= float(cp_b.get("bid") or 0.0):
            bid_p, ask_p = float(cp_b["bid"]), float(cp_b["ask"])
            bbo_src = str(cp_b.get("source") or f"Capital.com {sym_u}")
    if bid_p <= 0 and sym_u in BIQUOTE_MAP:
        bq = fetch_biquote_quote(BIQUOTE_MAP[sym_u])
        if bq and bq.get("bid", 0) > 0 and bq.get("ask", 0) > 0:
            bid_p, ask_p = float(bq["bid"]), float(bq["ask"])
            bbo_src = f"Biquote MT5 ({bq.get('source', 'OTC')})"
    with LOCK:
        tq = dict(TRADFI_QUOTES.get(tv_sym) or {})
    if tq.get("bid", 0) > 0 and tq.get("ask", 0) >= tq.get("bid", 0):
        t_mid = (float(tq["bid"]) + float(tq["ask"])) * 0.5
        t_spread_ok = t_mid > 0 and ((float(tq["ask"]) - float(tq["bid"])) / t_mid) <= 0.005
        if t_spread_ok and (bid_p <= 0 or float(tq.get("bid_size") or 0) > 0):
            bid_p, ask_p = float(tq["bid"]), float(tq["ask"])
            bid_sz = float(tq.get("bid_size") or 0.0)
            ask_sz = float(tq.get("ask_size") or 0.0)
            bbo_src = f"{tv_sym} Live BBO"
    if bid_p <= 0 or ask_p <= 0:
        yh_sym = "NQ=F" if sym_u in ("USTEC", "NQ", "NAS100") else ("ES=F" if sym_u in ("US500", "SP500", "ES") else ("GC=F" if sym_u in ("GOLD", "GC") else ("^SPX" if sym_u in ("SPX", "SPXW") else sym_u)))
        try:
            q_yh = (fetch_yahoo_quotes([yh_sym]) or {}).get(yh_sym) or {}
            qb, qa = float(q_yh.get("bid") or 0.0), float(q_yh.get("ask") or 0.0)
            q_reg = float(q_yh.get("regularMarketPrice") or 0.0)
            q_mid = (qb + qa) * 0.5 if (qb > 0 and qa >= qb) else 0.0
            if q_mid > 0 and ((qa - qb) / q_mid) <= 0.005 and (q_reg <= 0 or abs(q_mid - q_reg) / q_reg <= 0.02):
                basis_y = 0.0
                if sym_u in ("USTEC", "NAS100", "US500", "SP500"):
                    with LOCK:
                        tc_y = LIVE_TICK_CACHE.get(sym_u)
                        ref_y = float((tc_y or {}).get("tick", {}).get("spot") or 0.0)
                    if ref_y > 0 and abs(ref_y - q_mid) / q_mid <= 0.03:
                        basis_y = ref_y - q_mid
                    else:
                        qb = qa = 0.0
                if qb > 0 and qa > 0:
                    bid_p, ask_p = qb + basis_y, qa + basis_y
                    bid_sz = float(q_yh.get("bidSize") or 0.0)
                    ask_sz = float(q_yh.get("askSize") or 0.0)
                    bbo_src = f"Yahoo L1 ({yh_sym})" + (f" · basis->{sym_u}" if abs(basis_y) > 0.05 else "")
        except Exception:
            pass
    if bid_p > 0 and ask_p > 0 and ask_p >= bid_p:
        mid = (bid_p + ask_p) * 0.5
        tot_sz = bid_sz + ask_sz
        return _reanchor_depth_resp(sym_u, {
            "symbol": sym_u,
            "supported": True,
            "unit_mode": "l1_bbo",
            "source": f"L1 Institutional BBO ({bbo_src} — Full L2 requires paid CME/TotalView license)",
            "ws_live": bool(WS_STATUS.get("tradfi") or WS_STATUS.get("capital") or WS_STATUS.get("biquote") or WS_STATUS.get("sina_fut")),
            "mid": _quantize_px(sym_u, mid),
            "best_bid": round(bid_p, 2),
            "best_ask": round(ask_p, 2),
            "bucket_step": 0.01,
            "bid_usd_total": round(bid_sz * bid_p, 0) if bid_sz > 0 else 0,
            "ask_usd_total": round(ask_sz * ask_p, 0) if ask_sz > 0 else 0,
            "imbalance_pct": round(bid_sz / tot_sz * 100.0, 1) if tot_sz > 0 else None,
            "bids": [{"price": round(bid_p, 2), "qty": bid_sz, "usd": round(bid_sz * bid_p, 0) if bid_sz > 0 else 0, "tier_label": "L1 BID", "dist_pct": round((bid_p - mid) / mid * 100.0, 4)}],
            "asks": [{"price": round(ask_p, 2), "qty": ask_sz, "usd": round(ask_sz * ask_p, 0) if ask_sz > 0 else 0, "tier_label": "L1 ASK", "dist_pct": round((ask_p - mid) / mid * 100.0, 4)}],
            "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
        })
    return {
        "symbol": sym_u,
        "supported": False,
        "reason": f"No live L1/L2 bid-ask book for {sym_u} right now (cash index / closed session; full CME/TotalView L2 requires paid license).",
        "bids": [],
        "asks": [],
    }


def fetch_futures_metrics(symbol: str) -> dict:
    """Real crypto perpetual Funding Rate, Open Interest & Basis via Hyperliquid + Gate.io (BTC/ETH only)."""
    sym_u = symbol.upper().replace("/", "").strip()
    if sym_u not in ("BTC", "ETH"):
        return {
            "symbol": sym_u,
            "supported": False,
            "reason": "Perpetual Funding/OI applies to crypto perpetuals (BTC/ETH via Hyperliquid + Gate.io)",
        }
    now_t = time.time()
    with LOCK:
        hit = FUTURES_CACHE.get(sym_u)
    if hit and (now_t - hit[0]) < 12.0:
        return hit[1]

    hl_data = None
    gate_data = None

    def _get_hl():
        req = urllib.request.Request(
            "https://api.hyperliquid.xyz/info",
            data=json.dumps({"type": "metaAndAssetCtxs"}).encode(),
            headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=6) as r:
            d = json.loads(r.read().decode("utf-8"))
        names = [x["name"] for x in d[0]["universe"]]
        if sym_u not in names:
            return None
        ctx = d[1][names.index(sym_u)]
        oracle = float(ctx.get("oraclePx") or 0.0)
        mark = float(ctx.get("markPx") or 0.0)
        oi_coin = float(ctx.get("openInterest") or 0.0)
        f_1h = float(ctx.get("funding") or 0.0)
        return {
            "venue": "Hyperliquid Perp",
            "mark_px": mark,
            "oracle_px": oracle,
            "basis_usd": round(mark - oracle, 2),
            "basis_pct": round(((mark - oracle) / oracle * 100.0) if oracle > 0 else 0.0, 4),
            "funding_1h_pct": round(f_1h * 100.0, 5),
            "funding_8h_pct": round(f_1h * 8.0 * 100.0, 5),
            "oi_coin": round(oi_coin, 2),
            "oi_usd": round(oi_coin * oracle, 0),
            "vol_24h_usd": round(float(ctx.get("dayNtlVlm") or 0.0), 0),
        }

    def _get_gate():
        req = urllib.request.Request(
            f"https://api.gateio.ws/api/v4/futures/usdt/tickers?contract={sym_u}_USDT",
            headers={"User-Agent": "Mozilla/5.0"},
        )
        with urllib.request.urlopen(req, timeout=6) as r:
            arr = json.loads(r.read().decode("utf-8"))
        if not arr:
            return None
        g = arr[0]
        mk = float(g.get("mark_price") or 0.0)
        ix = float(g.get("index_price") or 0.0)
        f8 = float(g.get("funding_rate") or 0.0)
        t_sz = float(g.get("total_size") or 0.0)
        q_mult = float(g.get("quanto_multiplier") or 0.0)
        oi_usd_g = round(t_sz * q_mult * mk, 0) if (t_sz > 0 and q_mult > 0 and mk > 0) else None
        return {
            "venue": "Gate.io USDT-M Perp",
            "mark_px": mk,
            "index_px": ix,
            "basis_usd": round(mk - ix, 2),
            "basis_pct": round(((mk - ix) / ix * 100.0) if ix > 0 else 0.0, 4),
            "funding_8h_pct": round(f8 * 100.0, 5),
            "oi_usd": oi_usd_g,
            "vol_24h_usd": round(float(g.get("volume_24h_settle") or 0.0), 0),
        }

    with ThreadPoolExecutor(max_workers=2) as ex:
        f1 = ex.submit(_get_hl)
        f2 = ex.submit(_get_gate)
        try:
            hl_data = f1.result()
        except Exception:
            hl_data = None
        try:
            gate_data = f2.result()
        except Exception:
            gate_data = None

    if not hl_data and not gate_data and hit and hit[1]:
        return {**hit[1], "stale": True}
    out = {
        "symbol": sym_u,
        "supported": True,
        "hyperliquid": hl_data,
        "gate": gate_data,
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S UTC"),
    }
    if hl_data or gate_data:
        with LOCK:
            FUTURES_CACHE[sym_u] = (now_t, out)
    return out


def compute_em_stats(symbol: str) -> dict:
    """100% real causal historical EM respect stats using trailing 20-day Realized Volatility (RV20) on real D1 bars."""
    sym_u = symbol.upper().replace("/", "").strip()
    now_t = time.time()
    ttl_em = 1800.0 if IS_CLOUD else 600.0
    with LOCK:
        hit = EM_STATS_CACHE.get(sym_u)
    if hit and (now_t - hit[0]) < ttl_em:
        return hit[1]
    bars: list[dict] = []
    em_src = ""
    try:
        if sym_u not in ("BTC", "ETH"):
            if sym_u in CASH_CFD_IDX_SYMS or sym_u in SPOT_GOLD_SYMS:
                try:
                    sc_d1 = fetch_superchart_candles(sym_u, "d1", tail_only=False)
                    if len(sc_d1.get("bars") or []) >= 35:
                        bars = [{"ts": float(b["ts"]), "h": float(b["h"]), "l": float(b["l"]), "c": float(b["c"])} for b in sc_d1["bars"]]
                        em_src = str(sc_d1.get("source") or f"{sym_u} D1")
                except Exception:
                    bars = []
            if len(bars) < 35:
                yh_d1 = {"USTEC": "^NDX", "NAS100": "^NDX", "NQ": "NQ=F", "US500": "^GSPC", "SP500": "^GSPC", "ES": "ES=F", "SPX": "^GSPC", "SPXW": "^GSPC", "XAUUSD": "GC=F", "XAU": "GC=F", "GOLD": "GC=F", "GC": "GC=F"}.get(sym_u, ALIASES.get(sym_u, (sym_u, None))[0])
                enc_d1 = urllib.parse.quote(yh_d1, safe="")
                d_raw = _yahoo_get_json(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc_d1}?interval=1d&range=2y", get_yahoo_cookie_optional(), timeout=10)
                r0 = d_raw["chart"]["result"][0]
                q0 = (r0.get("indicators") or {}).get("quote", [{}])[0]
                for t_i, hi, lo, cl in zip(r0.get("timestamp") or [], q0.get("high") or [], q0.get("low") or [], q0.get("close") or []):
                    if cl is not None and float(cl) > 0:
                        cf = float(cl)
                        bars.append({"ts": float(t_i), "h": float(hi) if hi else cf, "l": float(lo) if lo else cf, "c": cf})
                if len(bars) >= 35:
                    em_src = f"Yahoo {yh_d1} D1 (2Y)"
                    if sym_u in CASH_CFD_IDX_SYMS or sym_u in SPOT_GOLD_SYMS:
                        sp_em = _resolve_authoritative_spot(sym_u, allow_network=True)
                        if sp_em > 0 and bars[-1]["c"] > 0 and abs(sp_em - bars[-1]["c"]) / bars[-1]["c"] < 0.04:
                            b_em = sp_em - bars[-1]["c"]
                            bars = [{"ts": b["ts"], "h": b["h"] + b_em, "l": b["l"] + b_em, "c": b["c"] + b_em} for b in bars]
                            em_src += f" (basis->{sym_u})"
        if len(bars) < 35:
            res = fetch_superchart_candles(sym_u, "d1", tail_only=False)
            bars = res.get("bars") or []
            em_src = str(res.get("source") or "")
    except Exception as e:
        if hit and hit[1]:
            return {**hit[1], "stale": True}
        return {"symbol": sym_u, "supported": False, "reason": f"D1 history unavailable: {e}"}
    ann = math.sqrt(365.0) if sym_u in ("BTC", "ETH") else math.sqrt(252.0)
    win = 20
    if len(bars) < win + 15:
        return {"symbol": sym_u, "supported": False, "reason": "Insufficient real D1 history"}
    n_look = min(len(bars) - 1, 365 if sym_u in ("BTC", "ETH") else 252)
    start_i = max(win + 1, len(bars) - n_look)
    tot = in_05_c = in_10_c = in_10_hl = revisit_pc = 0
    last_rv = 0.0
    last_em1 = 0.0
    for i in range(start_i, len(bars)):
        rets = []
        for j in range(i - win, i):
            c0 = float(bars[j - 1]["c"])
            c1 = float(bars[j]["c"])
            if c0 > 0 and c1 > 0:
                rets.append(math.log(c1 / c0))
        if len(rets) < 15:
            continue
        mu = sum(rets) / len(rets)
        sd = math.sqrt(sum((r - mu) ** 2 for r in rets) / max(1, len(rets) - 1))
        rv_ann = sd * ann
        prev_c = float(bars[i - 1]["c"])
        cur = bars[i]
        em_1 = prev_c * sd  # exact 1-day 1-sigma move (causal RV20)
        em_05 = em_1 * 0.5
        if em_1 <= 0:
            continue
        # Count closed days in historical stats; store latest day separately
        if i < len(bars) - 1:
            tot += 1
            if abs(float(cur["c"]) - prev_c) <= em_05:
                in_05_c += 1
            if abs(float(cur["c"]) - prev_c) <= em_1:
                in_10_c += 1
            if float(cur["h"]) <= prev_c + em_1 and float(cur["l"]) >= prev_c - em_1:
                in_10_hl += 1
            if float(cur["l"]) <= prev_c <= float(cur["h"]):
                revisit_pc += 1
        last_rv = rv_ann * 100.0
        last_em1 = em_1
    if tot < 1 or last_em1 <= 0:
        if hit and hit[1]:
            return {**hit[1], "stale": True}
        return {"symbol": sym_u, "supported": False, "reason": "Insufficient non-zero daily range for RV20"}
    cur_b = bars[-1]
    prev_b = bars[-2]
    used_pct = round(abs(float(cur_b["c"]) - float(prev_b["c"])) / last_em1 * 100.0, 1)
    rng_used_pct = round((float(cur_b["h"]) - float(cur_b["l"])) / (2.0 * last_em1) * 100.0, 1)
    out = {
        "symbol": sym_u,
        "supported": True,
        "basis": "Causal 20-session Realized Vol (RV20) on real D1 bars (not past option IV)",
        "sessions": tot,
        "close_in_05_pct": round(100.0 * in_05_c / max(1, tot), 1),
        "close_in_10_pct": round(100.0 * in_10_c / max(1, tot), 1),
        "hl_in_10_pct": round(100.0 * in_10_hl / max(1, tot), 1),
        "revisit_prev_close_pct": round(100.0 * revisit_pc / max(1, tot), 1),
        "rv20_pct": round(last_rv, 2),
        "em1_today": round(last_em1, 2),
        "prev_close": round(float(prev_b["c"]), 2),
        "today_move_vs_em_pct": used_pct,
        "today_range_vs_2em_pct": rng_used_pct,
        "source": em_src,
    }
    with LOCK:
        EM_STATS_CACHE[sym_u] = (now_t, out)
    return out


def get_watchlist_snapshot() -> dict:
    items = []
    wl_syms = ("XAUUSD", "USTEC", "US500", "BTC", "NVDA") if IS_CLOUD else RADAR_SYMS
    if IS_CLOUD:
        with LOCK:
            if "SPX" in RADAR_CACHE or "SPX|0dte" in CACHE or "SPX|0dte|oi" in CACHE:
                wl_syms = RADAR_SYMS
    for sym in wl_syms:
        with LOCK:
            rc = RADAR_CACHE.get(sym)
            fc = CACHE.get(f"{sym}|0dte") or CACHE.get(f"{sym}|0dte|oi")
            tc = LIVE_TICK_CACHE.get(sym)
        fr = fc[1] if fc else None
        now_w = time.time()
        tc_fresh = bool(tc and tc.get("tick") and (now_w - float(tc.get("ts") or 0.0)) < 10.0)
        sp = float((tc["tick"]["spot"] if tc_fresh else (rc["spot"] if (rc and rc.get("spot")) else (fr["spot"] if fr else 0.0))) or 0.0)
        cw = float((fr["call_wall"] if fr else (rc.get("call_wall") if rc else 0.0)) or 0.0)
        pw = float((fr["put_wall"] if fr else (rc.get("put_wall") if rc else 0.0)) or 0.0)
        zg = float((fr["flip"] if fr else (rc.get("flip") if rc else 0.0)) or 0.0)
        ng = float((fr["net_gex"] if fr else (rc.get("net_gex") if rc else 0.0)) or 0.0)
        gx = (fr.get("greeks_ext") or {}) if fr else {}
        nc = gx.get("net_charm") if gx else (rc.get("net_charm") if rc else None)
        nv = gx.get("net_vanna") if gx else (rc.get("net_vanna") if rc else None)
        mp_v = gx.get("max_pain") if gx else (rc.get("max_pain") if rc else None)
        iv_v = fr.get("iv") if fr else (rc.get("iv") if rc else None)
        loaded = bool(fr or rc)
        flip_ok = bool(fr.get("flip_exists", True)) if fr else True
        items.append({
            "symbol": sym,
            "spot": round(sp, 2) if sp > 0 else None,
            "regime": ("+GEX" if (ng >= 0 and (not flip_ok or zg <= 0 or sp >= zg)) else "-GEX") if loaded else "—",
            "net_gex": round(ng, 0) if loaded else None,
            "call_wall": cw or None,
            "put_wall": pw or None,
            "flip": zg or None,
            "cw_dist_pct": round((cw - sp) / sp * 100.0, 2) if (sp > 0 and cw > 0) else None,
            "pw_dist_pct": round((pw - sp) / sp * 100.0, 2) if (sp > 0 and pw > 0) else None,
            "zg_dist_pct": round((zg - sp) / sp * 100.0, 2) if (sp > 0 and zg > 0) else None,
            "net_charm": round(float(nc), 0) if nc is not None else None,
            "net_vanna": round(float(nv), 0) if nv is not None else None,
            "max_pain": mp_v,
            "iv": iv_v,
            "market_state": (rc.get("market_state") if (rc and rc.get("market_state")) else (fr.get("market_state") if fr else "")),
        })
    return {"items": items, "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S UTC")}


VP_REFS_CACHE: dict[str, tuple[float, dict]] = {}
HIST_HVN_CACHE: dict[str, tuple[float, dict]] = {}


def _is_us_dst_utc(ts_sec: float) -> bool:
    """Exact US Eastern DST rule (2nd Sunday Mar 07:00 UTC to 1st Sunday Nov 06:00 UTC); zero tzdata dependency."""
    d_utc = dt.datetime.fromtimestamp(ts_sec, dt.timezone.utc)
    yr = d_utc.year
    mar1 = dt.datetime(yr, 3, 1, 7, 0, tzinfo=dt.timezone.utc)
    # weekday(): Mon=0..Sun=6; days until first Sunday = (6 - mar1.weekday()) % 7
    dst_start = mar1 + dt.timedelta(days=(6 - mar1.weekday()) % 7 + 7)
    nov1 = dt.datetime(yr, 11, 1, 6, 0, tzinfo=dt.timezone.utc)
    dst_end = nov1 + dt.timedelta(days=(6 - nov1.weekday()) % 7)
    return dst_start <= d_utc < dst_end


def _ny_dt(ts_sec: float) -> dt.datetime:
    off_h = -4 if _is_us_dst_utc(ts_sec) else -5
    return dt.datetime.fromtimestamp(ts_sec, dt.timezone(dt.timedelta(hours=off_h)))


def _us_exp_close_utc(exp_val) -> float:
    """Convert YYYY-MM-DD or midnight-UTC exp_ts to exact 16:00 ET (20:00 UTC EDT / 21:00 UTC EST) timestamp (memoized)."""
    cached = _EXP_CLOSE_CACHE.get(exp_val)
    if cached is not None:
        return cached
    if isinstance(exp_val, str):
        d_obj = dt.datetime.strptime(exp_val[:10], "%Y-%m-%d").date()
    else:
        ts_f = float(exp_val)
        if ts_f % 86400 != 0:
            return ts_f
        d_obj = dt.datetime.fromtimestamp(ts_f, dt.timezone.utc).date()
    noon_utc = dt.datetime(d_obj.year, d_obj.month, d_obj.day, 17, 0, tzinfo=dt.timezone.utc).timestamp()
    close_h_utc = 20 if _is_us_dst_utc(noon_utc) else 21
    val = dt.datetime(d_obj.year, d_obj.month, d_obj.day, close_h_utc, 0, tzinfo=dt.timezone.utc).timestamp()
    if len(_EXP_CLOSE_CACHE) > 2048:
        _EXP_CLOSE_CACHE.clear()
    _EXP_CLOSE_CACHE[exp_val] = val
    return val


def _easter_date(yr: int) -> dt.date:
    a = yr % 19
    b = yr // 100
    c = yr % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l_v = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l_v) // 451
    month = (h + l_v - 7 * m + 114) // 31
    day = ((h + l_v - 7 * m + 114) % 31) + 1
    return dt.date(yr, month, day)


def _us_market_holiday_name(d_date: dt.date) -> str:
    yr = d_date.year
    def _obs(dt_in: dt.date) -> dt.date:
        if dt_in.weekday() == 5:
            return dt_in - dt.timedelta(days=1)
        if dt_in.weekday() == 6:
            return dt_in + dt.timedelta(days=1)
        return dt_in
    def _nth_wd(m: int, wd: int, n: int) -> dt.date:
        first = dt.date(yr, m, 1)
        return first + dt.timedelta(days=(wd - first.weekday()) % 7 + 7 * (n - 1))
    def _last_wd(m: int, wd: int) -> dt.date:
        nxt = dt.date(yr + (1 if m == 12 else 0), 1 if m == 12 else m + 1, 1)
        last = nxt - dt.timedelta(days=1)
        return last - dt.timedelta(days=(last.weekday() - wd) % 7)
    hols = {
        _obs(dt.date(yr, 1, 1)): "New Year's Day",
        _obs(dt.date(yr + 1, 1, 1)): "New Year's Day",
        _nth_wd(1, 0, 3): "Martin Luther King Jr. Day",
        _nth_wd(2, 0, 3): "Presidents' Day",
        _easter_date(yr) - dt.timedelta(days=2): "Good Friday",
        _last_wd(5, 0): "Memorial Day",
        _obs(dt.date(yr, 6, 19)): "Juneteenth",
        _obs(dt.date(yr, 7, 4)): "Independence Day",
        _nth_wd(9, 0, 1): "Labor Day",
        _nth_wd(11, 3, 4): "Thanksgiving Day",
        _obs(dt.date(yr, 12, 25)): "Christmas Day",
    }
    return hols.get(d_date, "")


def _is_market_open_now(sym: str, ts_sec: float | None = None) -> tuple[bool, str]:
    sym_u = str(sym or "").upper().replace("/", "").strip()
    if sym_u in ("BTC", "ETH"):
        return True, "OPEN"
    now_t = time.time() if ts_sec is None else float(ts_sec)
    d_ny = _ny_dt(now_t)
    wd = d_ny.weekday()  # Mon=0..Sun=6
    hm = d_ny.hour * 60 + d_ny.minute
    hol = _us_market_holiday_name(d_ny.date())
    if wd == 5:
        return False, "CLOSED"
    if sym_u in ("USTEC", "NQ", "NAS100", "US500", "SP500", "ES", "XAUUSD", "XAU", "GOLD", "GC", "XAGUSD", "XAG"):
        if hol in ("New Year's Day", "Good Friday", "Christmas Day"):
            return False, "CLOSED"
        if wd == 6:
            return (hm >= 1080, "GLOBEX" if hm >= 1080 else "CLOSED")
        if wd == 4 and hm >= 1020:
            return False, "CLOSED"
        if 1020 <= hm < 1080:
            return False, "CLOSED"
        return True, ("RTH" if 570 <= hm < 960 else "GLOBEX")
    if sym_u in ("SPX", "SPXW"):
        if wd == 6 or hol:
            return False, "CLOSED"
        if 570 <= hm <= 975:
            return True, "REGULAR"
        return False, "CLOSED"
    if wd == 6 or hol:
        return False, "CLOSED"
    if 570 <= hm < 960:
        return True, "REGULAR"
    if 240 <= hm < 570:
        return True, "PRE"
    if 960 <= hm < 1200:
        return True, "POST"
    return False, "CLOSED"


def _extract_hvns_from_bars(
    bars_slice: list[dict],
    lo: float,
    hi: float,
    n_bins: int = 160,
    max_nodes: int = 6,
    min_sep_override: float | None = None,
    min_mult: float = 1.28,
    p_quant: float = 0.68,
) -> list[dict]:
    """Extract real smoothed High Volume Node (HVN) bands with origin_ts and directional flow."""
    if not bars_slice or not (hi > lo):
        return []
    step = (hi - lo) / n_bins
    tot_v = [0.0] * n_bins
    buy_v = [0.0] * n_bins
    sell_v = [0.0] * n_bins
    max_bv = [0.0] * n_bins
    orig_ts = [float(bars_slice[0]["ts"])] * n_bins
    for b in bars_slice:
        v = float(b.get("v") or 0.0)
        if v <= 0:
            continue
        bl = float(b["l"])
        bh = float(b["h"])
        bc = float(b["c"])
        rng = max(0.0, bh - bl)
        tbv_raw = b.get("tbv")
        if tbv_raw is not None and 0.0 <= float(tbv_raw) <= v:
            bv = float(tbv_raw)
            sv = v - bv
        else:
            bf = max(0.05, min(0.95, (bc - bl) / rng)) if rng > 0 else 0.5
            bv = v * bf
            sv = v - bv
        b0 = max(0, min(n_bins - 1, int((bl - lo) / step)))
        b1 = max(b0, min(n_bins - 1, int((bh - lo) / step)))
        span = b1 - b0 + 1
        per, pb, ps = v / span, bv / span, sv / span
        bts = float(b["ts"])
        for k in range(b0, b1 + 1):
            tot_v[k] += per
            buy_v[k] += pb
            sell_v[k] += ps
            if per > max_bv[k]:
                max_bv[k] = per
                orig_ts[k] = bts
    sm = [
        0.25 * (tot_v[k - 1] if k > 0 else tot_v[k])
        + 0.5 * tot_v[k]
        + 0.25 * (tot_v[k + 1] if k < n_bins - 1 else tot_v[k])
        for k in range(n_bins)
    ]
    nz = sorted(x for x in sm if x > 0)
    if not nz:
        return []
    med = nz[len(nz) // 2]
    pq_val = nz[int(len(nz) * p_quant)]
    min_peak = max(pq_val, med * min_mult)
    peaks = [(k, sm[k]) for k in range(1, n_bins - 1) if sm[k] >= sm[k - 1] and sm[k] >= sm[k + 1] and sm[k] >= min_peak]
    if not peaks:
        best_k = max(range(n_bins), key=lambda k: sm[k])
        peaks = [(best_k, sm[best_k])]
    peaks.sort(key=lambda x: -x[1])
    min_sep = float(min_sep_override) if (min_sep_override is not None and min_sep_override > 0) else max((hi - lo) * 0.045, step * 3.0)
    nodes: list[dict] = []
    for pk_k, pk_val in peaks:
        k_lo = pk_k
        k_hi = pk_k
        while k_lo > 0 and sm[k_lo - 1] >= 0.72 * pk_val and (pk_k - k_lo) < 2:
            k_lo -= 1
        while k_hi < n_bins - 1 and sm[k_hi + 1] >= 0.72 * pk_val and (k_hi - pk_k) < 2:
            k_hi += 1
        if k_hi - k_lo + 1 > 4:
            k_hi = k_lo + 3
        p_lo = lo + k_lo * step
        p_hi = lo + (k_hi + 1) * step
        mid_p = (p_lo + p_hi) * 0.5
        if any(abs(nd["mid"] - mid_p) < min_sep for nd in nodes):
            continue
        h_vol = sum(tot_v[k] for k in range(k_lo, k_hi + 1))
        h_buy = sum(buy_v[k] for k in range(k_lo, k_hi + 1))
        h_sell = sum(sell_v[k] for k in range(k_lo, k_hi + 1))
        best_orig_k = max(range(k_lo, k_hi + 1), key=lambda k: max_bv[k])
        nodes.append({
            "p_lo": round(p_lo, 4),
            "p_hi": round(p_hi, 4),
            "mid": round(mid_p, 4),
            "vol": round(h_vol, 2),
            "buy_v": round(h_buy, 2),
            "sell_v": round(h_sell, 2),
            "start_ts": orig_ts[best_orig_k],
        })
        if len(nodes) >= max_nodes:
            break
    return nodes


def _calc_vp_summary_py(bars_slice: list[dict], n_bins: int = 800, va_frac: float = 0.70, label: str = "") -> dict | None:
    """Exact 800-row / 70% Value Area volume profile summary matching frontend SVP math."""
    if not bars_slice or len(bars_slice) < 3:
        return None
    lo = float("inf")
    hi = float("-inf")
    real_cnt = 0
    for b in bars_slice:
        if b["l"] < lo:
            lo = b["l"]
        if b["h"] > hi:
            hi = b["h"]
        if b["v"] > 0:
            real_cnt += 1
    if not (hi > lo) or real_cnt < 2:
        return None
    bins = [0.0] * n_bins
    step = (hi - lo) / n_bins
    tot_v = 0.0
    for b in bars_slice:
        v = b["v"]
        if v <= 0:
            continue
        b0 = max(0, min(n_bins - 1, int((b["l"] - lo) / step)))
        b1 = max(b0, min(n_bins - 1, int((b["h"] - lo) / step)))
        per = v / (b1 - b0 + 1)
        for k in range(b0, b1 + 1):
            bins[k] += per
        tot_v += v
    if tot_v <= 0:
        return None
    poc_b = 0
    max_bv = bins[0]
    for k in range(1, n_bins):
        if bins[k] > max_bv:
            max_bv = bins[k]
            poc_b = k
    acc = max_bv
    lo_b = poc_b
    hi_b = poc_b
    target = tot_v * va_frac
    while acc < target and (lo_b > 0 or hi_b < n_bins - 1):
        v_dn = bins[lo_b - 1] if lo_b > 0 else -1.0
        v_up = bins[hi_b + 1] if hi_b < n_bins - 1 else -1.0
        if v_up >= v_dn:
            hi_b += 1
            acc += bins[hi_b]
        else:
            lo_b -= 1
            acc += bins[lo_b]
    # 9-bin smoothed LVN valley detection (matches frontend _calcVpSummary, eliminates raw single-bin 800-row noise!)
    lvns: list[float] = []
    sm_lvn = [0.0] * n_bins
    for k in range(n_bins):
        j0 = max(0, k - 4)
        j1 = min(n_bins - 1, k + 4)
        sm_lvn[k] = sum(bins[j0:j1 + 1]) / (j1 - j0 + 1)
    k_s10 = int(n_bins * 0.10)
    k_e90 = min(n_bins - 1, int(n_bins * 0.90))
    nz_lvn = sorted(sm_lvn[k] for k in range(k_s10, k_e90 + 1) if sm_lvn[k] > 0)
    med_lvn = nz_lvn[len(nz_lvn) // 2] if nz_lvn else 0.0
    if med_lvn > 0:
        cands_lvn: list[tuple[float, float]] = []
        k_s12 = max(1, int(n_bins * 0.12))
        k_e88 = min(n_bins - 2, int(n_bins * 0.88))
        for k in range(k_s12, k_e88 + 1):
            if 0 < sm_lvn[k] < med_lvn * 0.38 and sm_lvn[k] <= sm_lvn[k - 1] and sm_lvn[k] <= sm_lvn[k + 1]:
                cands_lvn.append((sm_lvn[k], round(lo + (k + 0.5) * step, 2)))
        cands_lvn.sort(key=lambda x: x[0])
        picked_lvns: list[float] = []
        for _, pv in cands_lvn:
            if all(abs(pv - qv) / max(pv, 1.0) > 0.0018 for qv in picked_lvns):
                picked_lvns.append(pv)
            if len(picked_lvns) >= 3:
                break
        lvns = picked_lvns
    return {
        "label": label,
        "start_ts": bars_slice[0]["ts"],
        "end_ts": bars_slice[-1]["ts"],
        "poc": round(lo + (poc_b + 0.5) * step, 2),
        "vah": round(lo + (hi_b + 1) * step, 2),
        "val": round(lo + lo_b * step, 2),
        "lvns": lvns,
        "hvns": _extract_hvns_from_bars(bars_slice, lo, hi, n_bins=160, max_nodes=6),
        "bars": len(bars_slice),
        "vol": round(tot_v, 2),
    }


def _score_hist_hvns(nodes: list[dict], d_bars: list[dict], require_tested: bool = True) -> list[dict]:
    """Score HVN bands on real OHLCV using rolling 20-bar ATR (strict post-exit tests + close-confirmed entry rejection)."""
    n = len(d_bars)
    if not nodes or n < 10:
        return []
    ts_arr = [float(b["ts"]) for b in d_bars]
    rngs = [max(0.0, float(b["h"]) - float(b["l"])) for b in d_bars]
    atr_arr = [0.0] * n
    s_win = 0.0
    for idx in range(n):
        s_win += rngs[idx]
        if idx >= 20:
            s_win -= rngs[idx - 20]
        cnt = min(idx + 1, 20)
        atr_arr[idx] = s_win / cnt if cnt > 0 else 0.0

    def _idx_ts(t_val: float) -> int:
        lo_i, hi_i = 0, n - 1
        while lo_i < hi_i:
            mid_i = (lo_i + hi_i) >> 1
            if ts_arr[mid_i] < t_val:
                lo_i = mid_i + 1
            else:
                hi_i = mid_i
        return lo_i

    scored: list[dict] = []
    for nd in nodes:
        p_lo = float(nd["p_lo"])
        p_hi = float(nd["p_hi"])
        mid_p = float(nd["mid"])
        vol = float(nd["vol"])
        buy_v = float(nd.get("buy_v") or 0.0)
        sell_v = float(nd.get("sell_v") or 0.0)
        o_idx = max(0, min(n - 1, _idx_ts(float(nd.get("start_ts") or ts_arr[0]))))
        tests = 0
        reversals = 0
        last_touch = -99
        mitigated = False
        mitigate_ts = 0.0
        exited = False
        for j in range(o_idx + 1, n):
            bj = d_bars[j]
            bl = float(bj["l"])
            bh = float(bj["h"])
            touches = (bl <= p_hi and bh >= p_lo)
            if not exited:
                if not touches and j >= o_idx + 2:
                    exited = True
                continue
            if not mitigated and touches:
                mitigated = True
                mitigate_ts = ts_arr[j]
            if j - last_touch < 3:
                continue
            atr_j = max(atr_arr[j], mid_p * 0.002)
            if bl <= p_hi + 0.15 * atr_j and bh >= p_lo - 0.15 * atr_j:
                tests += 1
                last_touch = j
                from_above = float(d_bars[max(0, j - 1)]["c"]) >= mid_p
                held = True
                rejected = False
                end_f = min(n - 1, j + 5)
                for f in range(j, end_f + 1):
                    bf = d_bars[f]
                    bc_f = float(bf["c"])
                    if from_above:
                        if bc_f < p_lo - 0.15 * atr_j:
                            held = False
                            break
                        if f == j:
                            # Touch bar must CLOSE back above zone (entry bar's opening high is NOT a bounce!)
                            if bc_f >= p_hi + 0.25 * atr_j:
                                rejected = True
                        else:
                            if float(bf["h"]) >= p_hi + 0.45 * atr_j or bc_f >= mid_p + 0.25 * atr_j:
                                rejected = True
                    else:
                        if bc_f > p_hi + 0.15 * atr_j:
                            held = False
                            break
                        if f == j:
                            if bc_f <= p_lo - 0.25 * atr_j:
                                rejected = True
                        else:
                            if float(bf["l"]) <= p_lo - 0.45 * atr_j or bc_f <= mid_p - 0.25 * atr_j:
                                rejected = True
                if held and rejected:
                    reversals += 1
        abs_eff_pct = round(((2.0 * min(buy_v, sell_v)) / max(vol, 1e-9)) * 100.0)
        rev_pct = round((reversals / tests) * 100.0) if tests > 0 else None
        untested = (tests == 0)
        disp_pct = abs_eff_pct if untested else int(rev_pct)  # type: ignore[arg-type]
        pass34 = (tests >= 1 and rev_pct is not None and int(rev_pct) > 34) if require_tested else (disp_pct > 34)
        scored.append({
            "p_lo": p_lo,
            "p_hi": p_hi,
            "mid": mid_p,
            "vol": vol,
            "buy_v": buy_v,
            "sell_v": sell_v,
            "start_ts": float(nd.get("start_ts") or ts_arr[o_idx]),
            "src": str(nd.get("src") or "23-27"),
            "sources": [str(nd.get("src") or "23-27")],
            "tests": tests,
            "reversals": reversals,
            "rev_pct": rev_pct,
            "abs_eff_pct": abs_eff_pct,
            "untested": untested,
            "disp_pct": disp_pct,
            "pass34": pass34,
            "mitigated": mitigated,
            "mitigate_ts": mitigate_ts,
            "pre_scored": True,
        })
    return scored


def _fetch_hist_hvns_2023(sym_u: str, live_spot: float = 0.0, precomputed_basis: float | None = None) -> tuple[list[dict], dict]:
    """Fetch 2023-01-01 to present daily OHLCV, extract composite + yearly HVNs, score on 4Y daily reactions, keep strictly >34%."""
    now_t = time.time()
    ttl = 21600.0  # 6h cache (4Y daily HVNs barely move intraday)
    with LOCK:
        hit = HIST_HVN_CACHE.get(sym_u)
    raw_entry = hit[1] if (hit and (now_t - hit[0]) < ttl) else None
    if raw_entry is None:
        p1_sec = int(dt.datetime(2023, 1, 1, tzinfo=dt.timezone.utc).timestamp())
        p1_ms = p1_sec * 1000
        d_bars: list[dict] = []
        src_lbl = ""
        last_rth_ts = 0.0
        last_rth_px = 0.0
        is_cry = sym_u in ("BTC", "ETH")
        if is_cry:
            by_ts: dict[float, dict] = {}
            try:
                cur_ms = p1_ms
                for _ in range(3):
                    u_bn = f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval=1d&startTime={cur_ms}&limit=1000"
                    rows = eng.fetch_json(u_bn, timeout=6)
                    if not rows:
                        break
                    for r in rows:
                        cl = float(r[4])
                        if cl <= 0:
                            continue
                        ts_s = float(r[0]) / 1000.0
                        op_f = float(r[1]) if float(r[1]) > 0 else cl
                        v_f = max(0.0, float(r[5] or 0.0))
                        tbv_f = max(0.0, min(v_f, float(r[9] or 0.0))) if len(r) > 9 else 0.0
                        by_ts[ts_s] = {
                            "ts": ts_s, "o": op_f,
                            "h": max(float(r[2]), op_f, cl),
                            "l": min(float(r[3]), op_f, cl),
                            "c": cl, "v": v_f, "tbv": tbv_f,
                        }
                    if len(rows) < 1000:
                        break
                    cur_ms = int(rows[-1][0]) + 86400000
                if len(by_ts) >= 100:
                    d_bars = [by_ts[k] for k in sorted(by_ts)]
                    src_lbl = f"Binance Vision {sym_u}USDT (1d 2023→)"
            except Exception:
                d_bars = []
        if not d_bars:
            if is_cry:
                yh_sym = f"{sym_u}-USD"
            elif sym_u in ("USTEC", "NAS100"):
                yh_sym = "^NDX"
            elif sym_u in ("NQ",):
                yh_sym = "NQ=F"
            elif sym_u in ("US500", "SP500", "SPX", "SPXW"):
                yh_sym = "^GSPC"
            elif sym_u in ("ES",):
                yh_sym = "ES=F"
            elif sym_u in ("XAUUSD", "XAU", "GOLD", "GC"):
                yh_sym = "GC=F"
            elif sym_u in ("XAGUSD", "XAG"):
                yh_sym = "SI=F"
            else:
                yh_sym, _ = ALIASES.get(sym_u, (sym_u, None))
            try:
                cookie_hdr = get_yahoo_cookie_optional()
                enc = urllib.parse.quote(yh_sym, safe="")
                url_y = f"https://query2.finance.yahoo.com/v8/finance/chart/{enc}?interval=1d&period1={p1_sec}&period2={int(now_t) + 86400}"
                data_y = _yahoo_get_json(url_y, cookie_hdr, timeout=10)
                res_y = data_y["chart"]["result"][0]
                meta_y = res_y.get("meta") or {}
                last_rth_ts = float(meta_y.get("regularMarketTime") or 0.0)
                last_rth_px = float(meta_y.get("regularMarketPrice") or 0.0)
                ts_l = res_y.get("timestamp") or []
                q0 = (res_y.get("indicators") or {}).get("quote", [{}])[0]
                ops, his, los, cls, vls = q0.get("open") or [], q0.get("high") or [], q0.get("low") or [], q0.get("close") or [], q0.get("volume") or []
                for idx_y, (t_y, op_y, hi_y, lo_y, cl_y) in enumerate(zip(ts_l, ops, his, los, cls)):
                    if cl_y is None or float(cl_y) <= 0:
                        continue
                    cf = float(cl_y)
                    of = float(op_y) if op_y is not None and float(op_y) > 0 else cf
                    hf = max(float(hi_y) if hi_y is not None and float(hi_y) > 0 else cf, of, cf)
                    lf = min(float(lo_y) if lo_y is not None and float(lo_y) > 0 else cf, of, cf)
                    vf = float(vls[idx_y]) if idx_y < len(vls) and vls[idx_y] is not None and float(vls[idx_y]) > 0 else 0.0
                    d_bars.append({"ts": float(int(float(t_y) // 86400) * 86400), "o": of, "h": hf, "l": lf, "c": cf, "v": vf})
                if d_bars:
                    src_lbl = f"Yahoo {yh_sym} (1d 2023→)"
            except Exception:
                d_bars = []

        if len(d_bars) < 30:
            if hit and hit[1]:
                raw_entry = hit[1]
            else:
                return [], {"from": "2023-01-01", "to": "", "bars": 0, "source": ""}
        else:
            d0 = dt.datetime.fromtimestamp(d_bars[0]["ts"], dt.timezone.utc).strftime("%Y-%m-%d")
            d1 = dt.datetime.fromtimestamp(d_bars[-1]["ts"], dt.timezone.utc).strftime("%Y-%m-%d")
            y_tag_all = f"{d0[2:4]}-{d1[2:4]}"
            g_lo = min(b["l"] for b in d_bars)
            g_hi = max(b["h"] for b in d_bars)
            raw_nodes: list[dict] = []
            # 1) Full 2023-present composite HVNs
            comp_sep = max((g_hi - g_lo) * 0.018, ((g_lo + g_hi) * 0.5) * 0.0045)
            for nd in _extract_hvns_from_bars(d_bars, g_lo, g_hi, n_bins=200, max_nodes=16, min_sep_override=comp_sep, min_mult=1.18, p_quant=0.60):
                raw_nodes.append({**nd, "src": y_tag_all})
            # 2) Per-calendar-year HVNs (Y23, Y24, Y25, Y26, Y27...)
            yr_map: dict[int, list[dict]] = {}
            for b in d_bars:
                yr = dt.datetime.fromtimestamp(b["ts"], dt.timezone.utc).year
                yr_map.setdefault(yr, []).append(b)
            for yr in sorted(yr_map):
                y_bars = yr_map[yr]
                if len(y_bars) < 10:
                    continue
                y_lo = min(b["l"] for b in y_bars)
                y_hi = max(b["h"] for b in y_bars)
                y_sep = max((y_hi - y_lo) * 0.025, ((y_lo + y_hi) * 0.5) * 0.004)
                for nd in _extract_hvns_from_bars(y_bars, y_lo, y_hi, n_bins=120, max_nodes=7, min_sep_override=y_sep, min_mult=1.15, p_quant=0.58):
                    raw_nodes.append({**nd, "src": f"Y{yr % 100:02d}"})
            scored_all = _score_hist_hvns(raw_nodes, d_bars, require_tested=True)
            scored_all.sort(key=lambda x: (-int(x["pass34"]), -int(x["disp_pct"]), -float(x["vol"])))
            merged_h: list[dict] = []
            for cand in scored_all:
                sep_m = max(cand["mid"] * 0.0045, 1e-6)
                hit_m = next((z for z in merged_h if abs(z["mid"] - cand["mid"]) < sep_m), None)
                if hit_m:
                    if cand["src"] not in hit_m["sources"]:
                        hit_m["sources"].append(cand["src"])
                    if cand["vol"] > hit_m["vol"]:
                        hit_m["vol"] = cand["vol"]
                else:
                    merged_h.append(cand)
            pass_nodes = [z for z in merged_h if z["pass34"]]
            pass_nodes.sort(key=lambda x: -x["mid"])
            raw_entry = {
                "nodes": pass_nodes[:60],
                "last_c": float(d_bars[-1]["c"]),
                "last_ts": float(d_bars[-1]["ts"]),
                "last_rth_ts": last_rth_ts,
                "last_rth_px": last_rth_px,
                "meta": {"from": d0, "to": d1, "bars": len(d_bars), "source": src_lbl, "count": len(pass_nodes[:60])},
            }
            with LOCK:
                HIST_HVN_CACHE[sym_u] = (now_t, raw_entry)
                cap_hh = 6 if IS_CLOUD else 24
                if len(HIST_HVN_CACHE) > cap_hh:
                    for ok_h in sorted(HIST_HVN_CACHE, key=lambda k: HIST_HVN_CACHE[k][0])[:-cap_hh]:
                        HIST_HVN_CACHE.pop(ok_h, None)

    # SPX/SPXW already uses ^GSPC (exact cash ^SPX) -> basis MUST be 0.0!
    need_basis = sym_u in ("USTEC", "NAS100", "US500", "SP500", "XAUUSD", "XAU", "XAGUSD", "XAG")
    last_c = float(raw_entry.get("last_c") or 0.0)
    last_rth_ts = float(raw_entry.get("last_rth_ts") or 0.0)
    last_rth_px = float(raw_entry.get("last_rth_px") or 0.0)
    basis = 0.0
    if need_basis and last_c > 0:
        if sym_u in ("XAUUSD", "XAU", "XAGUSD", "XAG") and precomputed_basis is not None and abs(precomputed_basis) / last_c < 0.04:
            # Exact timestamp-matched GC=F/SI=F -> Spot CFD basis from fetch_vp_refs (works BOTH live & weekend!)
            basis = float(precomputed_basis)
        else:
            # Match broker m5 bar at exact ^NDX / ^GSPC regularMarketTime (16:00 NY RTH close or live), NEVER 00:00 UTC!
            ref_px = last_rth_px if (last_rth_px > 0 and abs(last_rth_px - last_c) / last_c < 0.005) else last_c
            matched_c = _lookup_broker_bar_close(sym_u, "m5", last_rth_ts, max_skew=900.0, allow_fetch=True) if last_rth_ts > 0 else 0.0
            if matched_c <= 0 and not _is_market_open_now(sym_u, now_t)[0] and live_spot > 0:
                matched_c = live_spot
            if matched_c > 0 and abs(matched_c - ref_px) / ref_px < 0.04:
                basis = matched_c - ref_px
    out_nodes: list[dict] = []
    for nd in raw_entry.get("nodes") or []:
        if basis != 0.0:
            out_nodes.append({
                **nd,
                "p_lo": round(float(nd["p_lo"]) + basis, 4),
                "p_hi": round(float(nd["p_hi"]) + basis, 4),
                "mid": round(float(nd["mid"]) + basis, 4),
            })
        else:
            out_nodes.append(nd)
    meta = dict(raw_entry.get("meta") or {})
    if basis != 0.0:
        meta["basis_applied"] = round(basis, 4)
    return out_nodes, meta


def fetch_vp_refs(symbol: str) -> dict:
    """Real multi-week 5m Volume Profile reference levels (PW, PD, pON POC/VAH/VAL; 800 rows / 70% VA)."""
    sym_u = symbol.upper().replace("/", "").strip()
    now_t = time.time()
    is_cry = sym_u in ("BTC", "ETH")
    # SPX/SPXW uses ES=F 24h Globex bars for multi-week 5m VP -> MUST partition on 18:00 NY Globex day!
    is_globex_vp = sym_u in ("USTEC", "NQ", "NAS100", "US500", "SP500", "ES", "SPX", "SPXW", "XAUUSD", "XAU", "GOLD", "GC", "XAGUSD", "XAG")
    mkt_open_vp = _is_market_open_now("ES" if sym_u in ("SPX", "SPXW") else sym_u, now_t)[0]
    on_start_hm = 1080 if is_globex_vp else 960  # Globex OVN starts 18:00 NY; Equities ext-hours starts 16:00 NY
    if is_cry:
        now_utc_dt = dt.datetime.fromtimestamp(now_t, dt.timezone.utc)
        now_sess_d = now_utc_dt.date()
        now_in_on = (now_utc_dt.hour >= 21 or now_utc_dt.hour < 7)
        cur_on_tag = (now_utc_dt + dt.timedelta(days=1) if now_utc_dt.hour >= 21 else now_utc_dt).strftime("%Y-%m-%d")
        now_dk = now_sess_d.strftime("%Y-%m-%d")
        now_wk = f"W-{(now_sess_d - dt.timedelta(days=now_sess_d.weekday())).strftime('%Y-%m-%d')}"
        roll_key = f"{now_dk}|{now_wk}|{'ON' if now_in_on else 'DAY'}"
    else:
        ny_now_s = _ny_dt(now_t)
        now_sess_d = ((ny_now_s + dt.timedelta(days=1)).date() if ny_now_s.hour >= 18 else ny_now_s.date()) if is_globex_vp else ny_now_s.date()
        now_hm_s = ny_now_s.hour * 60 + ny_now_s.minute
        now_in_on = (now_hm_s >= on_start_hm or now_hm_s < 570)
        cur_on_tag = (ny_now_s + dt.timedelta(days=1) if now_hm_s >= on_start_hm else ny_now_s).strftime("%Y-%m-%d")
        now_dk = now_sess_d.strftime("%Y-%m-%d")
        now_wk = f"W-{(now_sess_d - dt.timedelta(days=now_sess_d.weekday())).strftime('%Y-%m-%d')}"
        roll_key = f"{now_dk}|{now_wk}|{'ON' if now_in_on else 'RTH'}|{1 if mkt_open_vp else 0}"
    ttl = 180.0 if is_cry else 300.0
    with LOCK:
        hit = VP_REFS_CACHE.get(sym_u)
    if hit and (now_t - hit[0]) < ttl and hit[1].get("_roll_key") == roll_key:
        return hit[1]

    bars: list[dict] = []
    source_lbl = ""
    basis = 0.0
    basis_ok = False
    try:
        if sym_u in ("BTC", "ETH"):
            # 5 parallel pages x 1000 5m klines = 17.4 full days -> ALWAYS covers full PW (Mon-Sun), PD & pON!
            now_ms = int(now_t // 300) * 300 * 1000
            def _fetch_bn_p(p_idx: int):
                u = f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval=5m&limit=1000"
                if p_idx > 0:
                    end_ms = now_ms - p_idx * 1000 * 300 * 1000 + 300 * 1000
                    u += f"&endTime={end_ms}"
                return eng.fetch_json(u, timeout=10)
            by_ts: dict[float, dict] = {}
            with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 5)) as ex:
                futs = [ex.submit(_fetch_bn_p, i) for i in range(5)]
                for fu in futs:
                    try:
                        rows = fu.result()
                    except Exception:
                        continue
                    for r in rows or []:
                        cl = float(r[4])
                        if cl > 0:
                            ts = float(r[0]) / 1000.0
                            op_f = float(r[1]) if float(r[1]) > 0 else cl
                            v_f = max(0.0, float(r[5] or 0.0))
                            tbv_f = max(0.0, min(v_f, float(r[9] or 0.0))) if len(r) > 9 else None
                            by_ts[ts] = {
                                "ts": ts,
                                "o": op_f,
                                "h": max(float(r[2]), op_f, cl),
                                "l": min(float(r[3]), op_f, cl),
                                "c": cl,
                                "v": v_f,
                                **({"tbv": tbv_f} if tbv_f is not None else {}),
                            }
            bars = [by_ts[k] for k in sorted(by_ts)]
            source_lbl = f"Binance Vision {sym_u}USDT (5m · 800 rows · 70% VA)"
        else:
            if sym_u in ("USTEC", "NQ", "NAS100"):
                yh_sym = "NQ=F"
            elif sym_u in ("US500", "SP500", "ES", "SPX", "SPXW"):
                yh_sym = "ES=F"
            elif sym_u in ("XAUUSD", "XAU", "GOLD", "GC"):
                yh_sym = "GC=F"
            elif sym_u in ("XAGUSD", "XAG"):
                yh_sym = "SI=F"
            else:
                yh_sym, _ = ALIASES.get(sym_u, (sym_u, None))
            cookie_hdr = get_yahoo_cookie_optional()
            enc = urllib.parse.quote(yh_sym, safe="")
            data = _yahoo_get_json(
                f"https://query2.finance.yahoo.com/v8/finance/chart/{enc}?interval=5m&range=30d&includePrePost=true",
                cookie_hdr,
                timeout=14,
            )
            res = data["chart"]["result"][0]
            ts_list = res.get("timestamp") or []
            q0 = (res.get("indicators") or {}).get("quote", [{}])[0]
            opens = q0.get("open") or []
            highs = q0.get("high") or []
            lows = q0.get("low") or []
            closes = q0.get("close") or []
            vols = q0.get("volume") or []
            tmp_b: list[dict] = []
            for idx, (t, op, hi, lo, cl) in enumerate(zip(ts_list, opens, highs, lows, closes)):
                if cl is None or float(cl) <= 0:
                    continue
                cf = float(cl)
                of = float(op) if op is not None and float(op) > 0 else cf
                hf = max(float(hi) if hi is not None and float(hi) > 0 else cf, of, cf)
                lf = min(float(lo) if lo is not None and float(lo) > 0 else cf, of, cf)
                vf = float(vols[idx]) if idx < len(vols) and vols[idx] is not None and float(vols[idx]) > 0 else 0.0
                tmp_b.append({"ts": float(t), "o": of, "h": hf, "l": lf, "c": cf, "v": vf})
            # Additive basis alignment to live cash/CFD spot (matches fetch_superchart_candles!)
            basis_tag = ""
            need_basis = sym_u in ("USTEC", "NAS100", "US500", "SP500", "SPX", "SPXW", "XAUUSD", "XAU", "XAGUSD", "XAG")
            if tmp_b and sym_u in ("SPX", "SPXW"):
                # Align ES=F directly to ^SPX at matched RTH close timestamp (NEVER US500 CFD!)
                b_sx, tag_sx = _spx_matched_basis(tmp_b, now_t)
                if tag_sx:
                    basis = b_sx
                    basis_ok = True
                    basis_tag = f" basis->{sym_u}"
            elif tmp_b and need_basis:
                # Try last completed bar (-2) then final bar (-1) with active broker tail fetch on cache miss (zero 10-15m delay skew!)
                for cand_bar in ([tmp_b[-2], tmp_b[-1]] if len(tmp_b) >= 2 else [tmp_b[-1]]):
                    ref_ts = float(cand_bar["ts"])
                    ref_c = float(cand_bar["c"])
                    matched_b_c = _lookup_broker_bar_close(sym_u, "m5", ref_ts, max_skew=600.0, allow_fetch=True)
                    if matched_b_c > 0 and ref_c > 0 and abs(matched_b_c - ref_c) / ref_c < 0.04:
                        basis = matched_b_c - ref_c
                        basis_ok = True
                        basis_tag = f" basis->{sym_u}"
                        break
                if not basis_ok:
                    last_fut_c = float(tmp_b[-1]["c"])
                    live_spot = _resolve_authoritative_spot(sym_u, allow_network=True)
                    if live_spot <= 0:
                        ref_q = {"USTEC": "^NDX", "NAS100": "^NDX", "US500": "^GSPC", "SP500": "^GSPC"}.get(sym_u)
                        if ref_q:
                            try:
                                q_v8 = _fetch_yahoo_v8_quote(ref_q)
                                live_spot = float((q_v8 or {}).get("regularMarketPrice") or 0.0)
                            except Exception:
                                live_spot = 0.0
                        elif sym_u in ("XAUUSD", "XAU"):
                            try:
                                sq = fetch_swissquote_xau() or fetch_gold_api_xau()
                                if sq and sq[0] > 0:
                                    live_spot = float(sq[0])
                            except Exception:
                                live_spot = 0.0
                    if live_spot > 0 and last_fut_c > 0 and abs(live_spot - last_fut_c) / last_fut_c < 0.04:
                        basis = live_spot - last_fut_c
                        basis_ok = True
                        basis_tag = f" basis->{sym_u}"
            elif tmp_b and sym_u in CAPITAL_EPIC_MAP and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"):
                # Optional timestamp-matched alignment for Capital.com US Equity CFDs (ex-div/AH spread)
                ref_b = tmp_b[-2] if len(tmp_b) >= 2 else tmp_b[-1]
                mc_eq = _lookup_broker_bar_close(sym_u, "m5", float(ref_b["ts"]), max_skew=600.0, allow_fetch=False)
                if mc_eq > 0 and ref_b["c"] > 0 and abs(mc_eq - ref_b["c"]) / ref_b["c"] < 0.02 and abs(mc_eq - ref_b["c"]) >= 0.01:
                    basis = mc_eq - ref_b["c"]
                    basis_tag = f" basis->{sym_u}"
            if need_basis and not basis_ok:
                if hit and hit[1]:
                    return {**hit[1], "stale": True}
                return {"symbol": sym_u, "source": f"Yahoo {yh_sym} (basis unavailable)", "pd": None, "pw": None, "pon": None, "error": "Could not align futures basis to live spot"}
            if basis != 0.0:
                bars = [{"ts": b["ts"], "o": b.get("o", b["c"]) + basis, "h": b["h"] + basis, "l": b["l"] + basis, "c": b["c"] + basis, "v": b["v"]} for b in tmp_b]
            else:
                bars = tmp_b
            source_lbl = f"Yahoo {yh_sym}{basis_tag} (5m · 800 rows · 70% VA)"
    except Exception as e:
        if hit and hit[1]:
            return {**hit[1], "stale": True}
        return {"symbol": sym_u, "source": "", "pd": None, "pw": None, "pon": None, "error": str(e)}

    if len(bars) < 6:
        if hit and hit[1]:
            return {**hit[1], "stale": True}
        return {"symbol": sym_u, "source": source_lbl, "pd": None, "pw": None, "pon": None}

    def _is_non_trading_next_day(d_ny_obj: dt.datetime) -> bool:
        nxt_d = d_ny_obj.date() + dt.timedelta(days=1)
        return nxt_d.weekday() >= 5 or bool(_us_market_holiday_name(nxt_d))

    day_map: dict[str, list[dict]] = {}
    wk_map: dict[str, list[dict]] = {}
    is_cry = sym_u in ("BTC", "ETH")
    on_blocks: list[tuple[str, list[dict]]] = []
    cur_tag = ""
    cur_list: list[dict] = []
    for b in bars:
        ts_i = int(b["ts"])
        if is_cry:
            d_obj = dt.datetime.fromtimestamp(ts_i, dt.timezone.utc).date()
            hr = dt.datetime.fromtimestamp(ts_i, dt.timezone.utc).hour
            in_on = (hr >= 21 or hr < 7)
            s_ts = ts_i + 86400 if hr >= 21 else ts_i
            b_tag = dt.datetime.fromtimestamp(s_ts, dt.timezone.utc).strftime("%Y-%m-%d")
        else:
            d_ny = _ny_dt(ts_i)
            hm = d_ny.hour * 60 + d_ny.minute
            # Globex futures/metals roll trading day at 18:00 NY; US equities/ETFs stay on NY calendar date (04:00–20:00 NY)
            d_obj = ((d_ny + dt.timedelta(days=1)).date() if d_ny.hour >= 18 else d_ny.date()) if is_globex_vp else d_ny.date()
            # Skip post-close stub before ANY weekend or US market holiday (e.g. Fri or Thu New Year's Eve!)
            if hm >= on_start_hm and _is_non_trading_next_day(d_ny):
                in_on = False
                b_tag = ""
            else:
                in_on = (hm >= on_start_hm or hm < 570)
                s_ny = d_ny + dt.timedelta(days=1) if hm >= on_start_hm else d_ny
                b_tag = s_ny.strftime("%Y-%m-%d")
        dk = d_obj.strftime("%Y-%m-%d")
        day_map.setdefault(dk, []).append(b)
        wk_mon = (d_obj - dt.timedelta(days=d_obj.weekday())).strftime("%Y-%m-%d")
        wk_map.setdefault(f"W-{wk_mon}", []).append(b)
        if in_on:
            if not on_blocks or b_tag != cur_tag:
                cur_tag = b_tag
                cur_list = [b]
                on_blocks.append((b_tag, cur_list))
            else:
                cur_list.append(b)

    d_keys = sorted(day_map)
    w_keys = sorted(wk_map)

    pd_res = None
    if d_keys:
        vol_d_keys_full = [k for k in d_keys if sum(1 for x in day_map[k] if x["v"] > 0) >= 12]
        vol_d_keys = vol_d_keys_full or [k for k in d_keys if sum(1 for x in day_map[k] if x["v"] > 0) >= 2]
        cand_dk = vol_d_keys or d_keys
        is_last_live = (cand_dk[-1] == now_dk) if is_cry else (mkt_open_vp and (cand_dk[-1] == now_dk or day_map[cand_dk[-1]][-1]["ts"] >= now_t - 900.0))
        if len(cand_dk) >= 2 and is_last_live:
            pd_pick = cand_dk[-2]
        else:
            pd_pick = cand_dk[-1]
        pd_res = _calc_vp_summary_py(day_map[pd_pick], 800, 0.70, pd_pick)

    pw_res = None
    if w_keys:
        is_hol_fri = (not is_cry) and (now_sess_d.weekday() == 4) and bool(_us_market_holiday_name(now_sess_d))
        wk_done_weekend = (not is_cry) and (now_sess_d.weekday() >= 5 or is_hol_fri or (now_sess_d.weekday() == 4 and ny_now_s.hour >= 16 and not mkt_open_vp))
        wk_still_live = (not wk_done_weekend) and (w_keys[-1] == now_wk or (mkt_open_vp and wk_map[w_keys[-1]][-1]["ts"] >= now_t - 900.0))
        if len(w_keys) >= 2 and wk_still_live:
            pw_pick = w_keys[-2]
        else:
            pw_pick = w_keys[-1]
        pw_res = _calc_vp_summary_py(wk_map[pw_pick], 800, 0.70, pw_pick)
    pon_res = None
    min_on_vol_bars = 18 if is_globex_vp else 6
    full_on_blocks = [(tg, bl) for tg, bl in on_blocks if sum(1 for x in bl if x["v"] > 0) >= min_on_vol_bars]
    if not full_on_blocks:
        full_on_blocks = [(tg, bl) for tg, bl in on_blocks if sum(1 for x in bl if x["v"] > 0) >= 6]
    if full_on_blocks:
        last_tag, last_blk = full_on_blocks[-1]
        still_open = now_in_on and (last_tag == cur_on_tag)
        pick_tag, pick_blk = full_on_blocks[-2] if (still_open and len(full_on_blocks) >= 2) else (last_tag, last_blk)
        if len(pick_blk) >= 3:
            pon_res = _calc_vp_summary_py(pick_blk, 800, 0.70, pick_tag)

    # Fallback for US ETFs/stocks (QQQ, SPY, NVDA...) where Yahoo 5m overnight bars carry 0 volume: use TradingView Cboe BZX extended-hours or Biquote!
    if pon_res is None and not is_cry:
        spec_vp = TRADFI_TV_SPEC.get(sym_u)
        if spec_vp and spec_vp[1]:
            try:
                tv_sym_vp = spec_vp[0]
                tv_d_vp = _fetch_tv_bars_batch([(tv_sym_vp, "5", 360, True, 180.0)], 3.0)
                tv_r_vp = tv_d_vp.get((tv_sym_vp, "5", True)) or []
                tv_on: dict[str, list[dict]] = {}
                for ts_t, op_t, hi_t, lo_t, cl_t, v_t in tv_r_vp:
                    if cl_t <= 0 or v_t <= 0:
                        continue
                    d_ny = _ny_dt(ts_t)
                    hm = d_ny.hour * 60 + d_ny.minute
                    if hm >= on_start_hm and _is_non_trading_next_day(d_ny):
                        continue
                    if hm >= on_start_hm or hm < 570:
                        s_ny = d_ny + dt.timedelta(days=1) if hm >= on_start_hm else d_ny
                        tag = s_ny.strftime("%Y-%m-%d")
                        tv_on.setdefault(tag, []).append({"ts": float(ts_t), "o": op_t, "h": hi_t, "l": lo_t, "c": cl_t, "v": v_t})
                if tv_on:
                    t_tags = [tg for tg in sorted(tv_on) if len(tv_on[tg]) >= 6] or sorted(tv_on)
                    still_open_tv = now_in_on and (t_tags[-1] == cur_on_tag)
                    pick_tv = t_tags[-2] if (len(t_tags) >= 2 and still_open_tv) else t_tags[-1]
                    if len(tv_on[pick_tv]) >= 3:
                        pon_res = _calc_vp_summary_py(tv_on[pick_tv], 800, 0.70, pick_tv)
                        if pon_res:
                            pon_res["source"] = f"{tv_sym_vp} Ext-Hours"
                            source_lbl = f"{source_lbl} · pON: {tv_sym_vp}"
            except Exception:
                pass
    if pon_res is None and sym_u in BIQUOTE_MAP and not is_cry:
        bq_sym = BIQUOTE_MAP[sym_u]
        try:
            raw_bq = _biquote_get_json(f"/api/{urllib.parse.quote(bq_sym)}/ohlc?interval=5m&limit=500", timeout=6.0)
            bq_rows = (raw_bq.get("bars") or raw_bq.get("candles")) if isinstance(raw_bq, dict) else (raw_bq if isinstance(raw_bq, list) else [])
            bq_on: dict[str, list[dict]] = {}
            bq_last_ts = 0.0
            for rw in bq_rows or []:
                ts_b = _parse_iso_ts(rw.get("openTime") or rw.get("timestamp") or rw.get("time") or "")
                if ts_b <= 0:
                    continue
                if ts_b > bq_last_ts:
                    bq_last_ts = ts_b
                tv_b = float(rw.get("tickVolume") or rw.get("volume") or 0.0)
                cl_b = float(rw.get("close") or 0.0)
                if cl_b <= 0 or tv_b <= 0:
                    continue
                d_ny = _ny_dt(ts_b)
                hm = d_ny.hour * 60 + d_ny.minute
                if hm >= on_start_hm and _is_non_trading_next_day(d_ny):
                    continue
                if hm >= on_start_hm or hm < 570:
                    s_ny = d_ny + dt.timedelta(days=1) if hm >= on_start_hm else d_ny
                    tag = s_ny.strftime("%Y-%m-%d")
                    op_b = float(rw.get("open") or cl_b)
                    hi_b = max(float(rw.get("high") or cl_b), op_b, cl_b)
                    lo_b = min(float(rw.get("low") or cl_b), op_b, cl_b)
                    bq_on.setdefault(tag, []).append({"ts": ts_b, "h": hi_b, "l": lo_b, "c": cl_b, "v": tv_b})
            if bq_on and bq_last_ts >= (bars[-1]["ts"] - 4 * 86400.0):
                b_tags = [tg for tg in sorted(bq_on) if len(bq_on[tg]) >= 6] or sorted(bq_on)
                still_open_bq = now_in_on and (b_tags[-1] == cur_on_tag)
                pick_t = b_tags[-2] if (len(b_tags) >= 2 and still_open_bq) else b_tags[-1]
                if len(bq_on[pick_t]) >= 3:
                    pon_res = _calc_vp_summary_py(bq_on[pick_t], 800, 0.70, pick_t)
                    if pon_res:
                        pon_res["source"] = f"Biquote {bq_sym} tickVolume"
                        source_lbl = f"{source_lbl} · pON: Biquote tickVolume"
        except Exception:
            pass

    # Pre-score PW / PD / pON HVNs on full 30-day 5m bars so reversal % is 100% timeframe-independent across M1/M5/H1!
    for vp_tag_k, vp_obj in (("PW", pw_res), ("PD", pd_res), ("OVN", pon_res)):
        if vp_obj and vp_obj.get("hvns"):
            tagged_nds = [{**nd, "src": vp_tag_k} for nd in vp_obj["hvns"]]
            vp_obj["hvns"] = _score_hist_hvns(tagged_nds, bars, require_tested=True)

    # Authoritative multi-week Structural Reference Levels (guarantees exact PWH/PWL/PDH/PDL/PDC/D-O/W-O even on M1/M3 & Stage-1!)
    struct_refs: dict[str, object] = {}
    if d_keys:
        pd_k = pd_pick if "pd_pick" in locals() else d_keys[-1]
        pd_list = day_map.get(pd_k) or []
        if pd_list:
            struct_refs["pdh"] = round(max(x["h"] for x in pd_list), 4)
            struct_refs["pdl"] = round(min(x["l"] for x in pd_list), 4)
            struct_refs["pdc"] = round(pd_list[-1]["c"], 4)
            struct_refs["pd_key"] = pd_k
        cur_d_list = day_map.get(d_keys[-1]) or []
        if cur_d_list:
            struct_refs["d_open"] = round(float(cur_d_list[0].get("o", cur_d_list[0]["c"])), 4)
            struct_refs["d_key"] = d_keys[-1]
    if w_keys:
        pw_k = pw_pick if "pw_pick" in locals() else w_keys[-1]
        pw_list = wk_map.get(pw_k) or []
        if pw_list:
            struct_refs["pwh"] = round(max(x["h"] for x in pw_list), 4)
            struct_refs["pwl"] = round(min(x["l"] for x in pw_list), 4)
            struct_refs["pw_key"] = pw_k
        cur_w_list = wk_map.get(w_keys[-1]) or []
        if cur_w_list:
            struct_refs["w_open"] = round(float(cur_w_list[0].get("o", cur_w_list[0]["c"])), 4)
            struct_refs["w_key"] = w_keys[-1]

    # Real HVNs from up to 12 earlier completed sessions (pre-scored on full 30-day 5m bars!)
    prev_hvns_raw: list[dict] = []
    if d_keys:
        pd_k_ex = pd_pick if "pd_pick" in locals() else ""
        prior_dks = [k for k in d_keys if k != pd_k_ex and k != now_dk][-12:]
        for p_dk in prior_dks:
            p_bars = day_map.get(p_dk) or []
            if len(p_bars) < 6:
                continue
            p_lo_d = min(x["l"] for x in p_bars)
            p_hi_d = max(x["h"] for x in p_bars)
            for nd in _extract_hvns_from_bars(p_bars, p_lo_d, p_hi_d, n_bins=120, max_nodes=4):
                prev_hvns_raw.append({**nd, "src": p_dk[5:]})
    prev_hvns = [z for z in _score_hist_hvns(prev_hvns_raw, bars, require_tested=True) if z["pass34"]] if prev_hvns_raw else []

    # Real 2023-present multi-year daily HVNs (composite + yearly Y23/Y24/Y25/Y26/Y27), strictly >34% reversal rate!
    hist_spot = float(bars[-1]["c"]) if bars else 0.0
    _pre_b = basis if (basis_ok and sym_u in ("XAUUSD", "XAU", "XAGUSD", "XAG")) else None
    hist_hvns, hist_meta = _fetch_hist_hvns_2023(sym_u, hist_spot, precomputed_basis=_pre_b)

    out = {
        "symbol": sym_u,
        "source": source_lbl,
        "pd": pd_res,
        "pw": pw_res,
        "pon": pon_res,
        "prev_hvns": prev_hvns[-36:],
        "hist_hvns": hist_hvns,
        "hist_meta": hist_meta,
        "struct": struct_refs,
        "days_covered": len(d_keys),
        "weeks_covered": len(w_keys),
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S UTC"),
        "_roll_key": roll_key,
    }
    cache_ok = bool(pd_res or pw_res or pon_res) and (sym_u not in ("USTEC", "NAS100", "US500", "SP500", "SPX", "SPXW", "XAUUSD", "XAU", "XAGUSD", "XAG") or "basis->" in source_lbl)
    if cache_ok:
        with LOCK:
            VP_REFS_CACHE[sym_u] = (now_t, out)
    return out


TAPE_CACHE: dict[str, tuple[float, dict]] = {}
OPT_FLOW_CACHE: dict[str, tuple[float, dict]] = {}


def _build_orderflow_desk(sym_u: str, rows: list, source_lbl: str, px_scale: float = 1.0) -> dict:
    prices_all = [float(tr["p"]) * px_scale for tr in rows] if rows else []
    px_span = (max(prices_all) - min(prices_all)) if len(prices_all) >= 2 else 0.0
    mid_px = prices_all[-1] if prices_all else 0.0
    if mid_px >= 20000:
        step = 1.0 if px_span < 25.0 else 5.0
    elif mid_px >= 5000:
        step = 0.25 if px_span < 6.0 else 1.0
    elif mid_px >= 1000:
        step = 0.10 if px_span < 2.5 else 0.50
    else:
        step = 0.02 if px_span < 0.4 else (0.05 if px_span < 1.5 else 0.10)
    big_thresh = 50000.0 if sym_u == "BTC" else (25000.0 if sym_u in ("ETH", "XAUUSD", "XAU", "GOLD", "GC", "NVDA") else 15000.0)
    tape_out = []
    buy_usd_all = 0.0
    sell_usd_all = 0.0
    for tr in reversed(rows[-60:]):
        p_raw = float(tr["p"])
        p = p_raw * px_scale
        q = float(tr["q"])
        usd = p_raw * q
        is_sell = bool(tr.get("m"))
        ts_ms = int(tr.get("T") or 0)
        tape_out.append({
            "id": int(tr.get("a") or 0),
            "ts_ms": ts_ms,
            "time": dt.datetime.fromtimestamp(ts_ms / 1000.0, dt.timezone.utc).strftime("%H:%M:%S"),
            "price": round(p, 2),
            "qty": round(q, 4),
            "usd": round(usd, 0),
            "side": "SELL" if is_sell else "BUY",
            "big": usd >= big_thresh,
        })

    t_first = int(rows[0].get("T") or 0) / 1000.0
    t_last = int(rows[-1].get("T") or 0) / 1000.0
    span_sec = max(1.0, t_last - t_first)
    bins: dict[float, list[float]] = {}
    tot_usd = 0.0
    for tr in rows:
        p_raw = float(tr["p"])
        p = p_raw * px_scale
        q = float(tr["q"])
        usd = p_raw * q
        tot_usd += usd
        is_sell = bool(tr.get("m"))
        if is_sell:
            sell_usd_all += usd
        else:
            buy_usd_all += usd
        pk = round(round(p / step) * step, 2)
        sl = bins.setdefault(pk, [0.0, 0.0])
        if is_sell:
            sl[0] += usd
        else:
            sl[1] += usd

    fp_rows = []
    poc_px = None
    poc_tot = -1.0
    for pk in sorted(bins, reverse=True):
        bid_u, ask_u = bins[pk]
        row_tot = bid_u + ask_u
        if row_tot > poc_tot:
            poc_tot = row_tot
            poc_px = pk
        imb = ""
        if ask_u >= max(bid_u * 3.0, 5000.0):
            imb = "BUY_IMB"
        elif bid_u >= max(ask_u * 3.0, 5000.0):
            imb = "SELL_IMB"
        fp_rows.append({
            "price": pk,
            "bid_usd": round(bid_u, 0),
            "ask_usd": round(ask_u, 0),
            "delta_usd": round(ask_u - bid_u, 0),
            "total_usd": round(row_tot, 0),
            "imb": imb,
        })
    if len(fp_rows) > 16 and poc_px is not None:
        p_idx = next((i for i, r in enumerate(fp_rows) if r["price"] == poc_px), len(fp_rows) // 2)
        lo_i = max(0, min(len(fp_rows) - 16, p_idx - 8))
        fp_rows = fp_rows[lo_i:lo_i + 16]
    for r in fp_rows:
        r["is_poc"] = (r["price"] == poc_px)

    return {
        "symbol": sym_u,
        "supported": True,
        "unit_mode": "usd",
        "source": source_lbl,
        "ws_live": "WS" in source_lbl,
        "step": step,
        "tape": tape_out,
        "footprint": fp_rows,
        "poc_price": poc_px,
        "window_sec": round(span_sec, 1),
        "tape_speed": {
            "tps": round(len(rows) / span_sec, 2),
            "usd_per_sec": round(tot_usd / span_sec, 0),
            "buy_usd": round(buy_usd_all, 0),
            "sell_usd": round(sell_usd_all, 0),
            "delta_usd": round(buy_usd_all - sell_usd_all, 0),
        },
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
    }


def _build_tradfi_desk_from_units(sym_u: str, items: list[dict], source_lbl: str, unit_label: str, ws_live: bool) -> dict:
    prices_all = [float(x["price"]) for x in items] if items else []
    px_span = (max(prices_all) - min(prices_all)) if len(prices_all) >= 2 else 0.0
    mid_px = prices_all[-1] if prices_all else 0.0
    if mid_px >= 20000:
        step = 1.0 if px_span < 25.0 else 5.0
    elif mid_px >= 5000:
        step = 0.25 if px_span < 6.0 else 1.0
    elif mid_px >= 1000:
        step = 0.10 if px_span < 2.5 else 0.50
    else:
        step = 0.02 if px_span < 0.4 else (0.05 if px_span < 1.5 else 0.10)
    qtys_sorted = sorted(float(x["qty"]) for x in items if float(x["qty"]) > 0)
    big_q = qtys_sorted[int(len(qtys_sorted) * 0.85)] if qtys_sorted else 0.0
    tape_out = []
    buy_tot = 0.0
    sell_tot = 0.0
    for x in reversed(items[-60:]):
        q = float(x["qty"])
        side = str(x["side"])
        ts_ms = int(x["ts_ms"])
        tape_out.append({
            "id": int(x["id"]),
            "ts_ms": ts_ms,
            "time": dt.datetime.fromtimestamp(ts_ms / 1000.0, dt.timezone.utc).strftime("%H:%M:%S"),
            "price": round(float(x["price"]), 2),
            "qty": round(q, 2),
            "usd": 0,
            "side": side,
            "big": (big_q > 0 and q >= big_q),
            "real_vol": bool(x.get("real_vol", True)),
        })
    t_first = int(items[0]["ts_ms"]) / 1000.0 if items else 0.0
    t_last = int(items[-1]["ts_ms"]) / 1000.0 if items else 0.0
    span_sec = max(1.0, t_last - t_first)
    bins: dict[float, list[float]] = {}
    for x in items:
        p = float(x["price"])
        bv = float(x["buy_v"])
        sv = float(x["sell_v"])
        buy_tot += bv
        sell_tot += sv
        pk = round(round(p / step) * step, 2)
        sl = bins.setdefault(pk, [0.0, 0.0])
        sl[0] += sv
        sl[1] += bv
    fp_rows = []
    poc_px = None
    poc_tot = -1.0
    for pk in sorted(bins, reverse=True):
        bid_v, ask_v = bins[pk]
        row_tot = bid_v + ask_v
        if row_tot > poc_tot:
            poc_tot = row_tot
            poc_px = pk
        imb = ""
        if ask_v >= max(bid_v * 3.0, 1.0):
            imb = "BUY_IMB"
        elif bid_v >= max(ask_v * 3.0, 1.0):
            imb = "SELL_IMB"
        fp_rows.append({
            "price": pk,
            "bid_usd": round(bid_v, 1),
            "ask_usd": round(ask_v, 1),
            "delta_usd": round(ask_v - bid_v, 1),
            "total_usd": round(row_tot, 1),
            "imb": imb,
        })
    if len(fp_rows) > 16 and poc_px is not None:
        p_idx = next((i for i, r in enumerate(fp_rows) if r["price"] == poc_px), len(fp_rows) // 2)
        lo_i = max(0, min(len(fp_rows) - 16, p_idx - 8))
        fp_rows = fp_rows[lo_i:lo_i + 16]
    for r in fp_rows:
        r["is_poc"] = (r["price"] == poc_px)
    return {
        "symbol": sym_u,
        "supported": True,
        "unit_mode": "units",
        "unit_label": unit_label,
        "source": source_lbl,
        "ws_live": ws_live,
        "step": step,
        "tape": tape_out,
        "footprint": fp_rows,
        "poc_price": poc_px,
        "window_sec": round(span_sec, 1),
        "tape_speed": {
            "tps": round(len(items) / span_sec, 2),
            "usd_per_sec": round((buy_tot + sell_tot) / span_sec, 1),
            "buy_usd": round(buy_tot, 1),
            "sell_usd": round(sell_tot, 1),
            "delta_usd": round(buy_tot - sell_tot, 1),
        },
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
    }


def _reanchor_desk_resp(sym_u: str, resp: dict) -> dict:
    """Re-anchor newest-first T&S tape (tape[0]) & footprint POC to authoritative spot (0.000% deviation)."""
    if not resp or not resp.get("supported") or sym_u in ("BTC", "ETH"):
        return resp
    tape = resp.get("tape") or []
    if not tape:
        return resp
    auth_sp = _resolve_authoritative_spot(sym_u, allow_network=False)
    newest_p = float(tape[0].get("price") or 0.0)
    if auth_sp <= 0 or newest_p <= 0:
        return resp
    q_sp = _quantize_px(sym_u, auth_sp)
    delta = q_sp - newest_p
    if abs(delta) < 0.005 or abs(delta) / max(q_sp, 1e-6) >= 0.02:
        return resp
    new_tape = [{**x, "price": _quantize_px(sym_u, float(x["price"]) + delta)} for x in tape]
    if new_tape:
        new_tape[0]["price"] = q_sp
    new_fp = [{**x, "price": _quantize_px(sym_u, float(x["price"]) + delta)} for x in (resp.get("footprint") or [])]
    out = {**resp, "tape": new_tape, "footprint": new_fp}
    if resp.get("poc") is not None:
        out["poc"] = _quantize_px(sym_u, float(resp["poc"]) + delta)
    return out


def fetch_orderflow_desk(symbol: str) -> dict:
    """Real-time Time & Sales + Active Footprint:
    - BTC/ETH: Binance Vision Spot WS @aggTrade.
    - Non-crypto: Live OANDA/NASDAQ/Cboe BZX Lee-Ready tick stream (open session) or real 1m exchange sub-bars."""
    sym_u = symbol.upper().replace("/", "").strip()
    now_t = time.time()
    if sym_u in ("BTC", "ETH"):
        with LOCK:
            ws_rows = list(WS_TRADES[sym_u])
            ws_ok = bool(WS_STATUS.get("binance"))
        if len(ws_rows) >= 5:
            lbl = f"Binance Vision WS {sym_u}USDT @aggTrade (live 0.1s · {len(ws_rows)} ticks)" if ws_ok else f"Binance Vision {sym_u}USDT (buffered {len(ws_rows)} ticks)"
            out = _build_orderflow_desk(sym_u, ws_rows[-300:], lbl)
            out["venues"] = _crypto_multi_venue_stats(sym_u)
            with LOCK:
                TAPE_CACHE[sym_u] = (now_t, out)
            return out
        with LOCK:
            hit = TAPE_CACHE.get(sym_u)
        if hit and (now_t - hit[0]) < 1.0:
            return hit[1]
        try:
            rows = eng.fetch_json(f"https://data-api.binance.vision/api/v3/aggTrades?symbol={sym_u}USDT&limit=300", timeout=7)
        except Exception as e:
            if hit and hit[1]:
                return {**hit[1], "stale": True}
            return {"symbol": sym_u, "supported": True, "unit_mode": "usd", "tape": [], "footprint": [], "tape_speed": None, "error": str(e)}
        if not rows:
            if hit and hit[1]:
                return {**hit[1], "stale": True}
            return {"symbol": sym_u, "supported": True, "unit_mode": "usd", "tape": [], "footprint": [], "tape_speed": None, "error": "empty aggTrades"}
        out = _build_orderflow_desk(sym_u, rows, f"Binance Vision {sym_u}USDT aggTrades (300 real ticks)")
        with LOCK:
            TAPE_CACHE[sym_u] = (now_t, out)
        return out

    spec = TRADFI_TV_SPEC.get(sym_u)
    if not spec:
        return {
            "symbol": sym_u,
            "supported": False,
            "reason": f"Real-time exchange sub-bar orderflow not configured for {sym_u}.",
            "tape": [],
            "footprint": [],
            "tape_speed": None,
        }
    tv_sym, ext_sess, src_lbl, unit_lbl = spec
    mkt_open, _ = _is_market_open_now(sym_u, now_t)
    with LOCK:
        live_rows = list(TRADFI_TAPE.get(tv_sym) or ())
    if mkt_open and len(live_rows) >= 5:
        items = []
        for tr in live_rows[-120:]:
            q = float(tr["q"])
            is_sell = bool(tr["m"])
            items.append({
                "id": int(tr["id"]),
                "ts_ms": int(tr["ts_ms"]),
                "price": float(tr["p"]),
                "qty": q,
                "side": "SELL" if is_sell else "BUY",
                "buy_v": 0.0 if is_sell else q,
                "sell_v": q if is_sell else 0.0,
                "real_vol": bool(tr.get("real_vol", False)),
            })
        out = _build_tradfi_desk_from_units(sym_u, items, f"{src_lbl} · Live Lee-Ready Stream ({len(live_rows)} ticks)", unit_lbl, ws_live=True)
        with LOCK:
            TAPE_CACHE[sym_u] = (now_t, out)
        return out

    with LOCK:
        hit = TAPE_CACHE.get(sym_u)
    if hit and (now_t - hit[0]) < (5.0 if IS_CLOUD else 2.5):
        return _reanchor_desk_resp(sym_u, hit[1])

    # Evict oversized per-symbol caches on 512MB cloud containers
    if IS_CLOUD and len(TAPE_CACHE) > 4:
        with LOCK:
            for ok_t in sorted(TAPE_CACHE, key=lambda k: TAPE_CACHE[k][0])[:-4]:
                TAPE_CACHE.pop(ok_t, None)
    # 1) Cboe 4-Venue Real Matching-Engine Prints (QQQ, SPY, NVDA, AAPL, ...) merged with millisecond timestamps
    if sym_u in CBOE_BOOK_SYMS:
        cb = _fetch_cboe_multi_book(sym_u)
        cb_prints = (cb or {}).get("prints") or []
        if cb_prints:
            items = []
            for ix, tr in enumerate(cb_prints[-60:]):
                q = float(tr["qty"])
                is_sell = tr["side"] == "SELL"
                items.append({
                    "id": 800000 + ix,
                    "ts_ms": int(tr["ts_ms"] or (now_t * 1000)),
                    "price": float(tr["price"]),
                    "qty": q,
                    "side": tr["side"],
                    "buy_v": 0.0 if is_sell else q,
                    "sell_v": q if is_sell else 0.0,
                })
            v_str = "/".join(cb["venues"])
            st_sfx = " · Market Closed" if not mkt_open else ""
            out = _build_tradfi_desk_from_units(sym_u, items, f"Cboe {v_str} Real Prints ({len(items)}{st_sfx})", unit_lbl, ws_live=False)
            with LOCK:
                TAPE_CACHE[sym_u] = (now_t, out)
            return _reanchor_desk_resp(sym_u, out)

    # 2) COMEX GC00Y Real Contract Prints (Eastmoney) for GOLD / GC
    if sym_u in ("GOLD", "GC"):
        em_rows = _fetch_em_comex_gc_tape()
        if len(em_rows) >= 10:
            st_sfx = " · Market Closed" if not mkt_open else ""
            out = _build_tradfi_desk_from_units(sym_u, em_rows[-60:], f"COMEX GC00Y Real Contract Prints ({len(em_rows)}{st_sfx})", "contracts", ws_live=False)
            with LOCK:
                TAPE_CACHE[sym_u] = (now_t, out)
            return _reanchor_desk_resp(sym_u, out)

    # 3) Dukascopy Jetta Real 50ms Swiss ECN Bid/Ask Ticks (XAUUSD, USTEC, NQ, US500, ES, SPX, QQQ, SPY, NVDA...)
    if sym_u in DUKA_JETTA_MAP:
        ref_desk_ts = 0
        with LOCK:
            for c_key in (f"{sym_u}|m5|full", f"{sym_u}|m1|full", f"{sym_u}|m5|tail", f"{sym_u}|h1|full"):
                ch = CANDLE_CACHE.get(c_key)
                if ch and ch[1] and (ch[1].get("bars")):
                    ref_desk_ts = int(float(ch[1]["bars"][-1].get("ts") or 0.0))
                    if ref_desk_ts > 0:
                        break
        duka_sym, duka_ticks = _fetch_duka_jetta_recent_ticks(
            sym_u,
            ref_end_ts=(ref_desk_ts or None),
            n_hours=1,
            max_probe_back=(10 if ref_desk_ts > 0 else 72),
        )
        if len(duka_ticks) >= 20:
            items = []
            prev_m = 0.0
            last_buy = True
            tail_tk = duka_ticks[-120:]
            dk_basis = 0.0
            dk_aligned = False
            if tail_tk:
                last_tk_m = (float(tail_tk[-1][1]) + float(tail_tk[-1][2])) * 0.5
                ref_dk = _resolve_authoritative_spot(sym_u, allow_network=True)
                if ref_dk > 0 and last_tk_m > 0 and abs(ref_dk - last_tk_m) / ref_dk < 0.03:
                    raw_b = ref_dk - last_tk_m
                    tk_sz_dk = FUT_TICK_SIZE.get(sym_u)
                    dk_basis = (round(raw_b / tk_sz_dk) * tk_sz_dk) if tk_sz_dk else raw_b
                    dk_aligned = abs(dk_basis) >= 0.01
            _pos_dk = sorted(x for _, _, _, _bv, _av in tail_tk for x in (_bv, _av) if x > 0)
            _med_dk = _pos_dk[len(_pos_dk) // 2] if _pos_dk else 1.0
            for ix, (ts_ms, b_p, a_p, bv, av) in enumerate(tail_tk):
                mid = (b_p + a_p) * 0.5 + dk_basis
                if sym_u in FUT_TICK_SIZE:
                    mid = _quantize_px(sym_u, mid)
                if prev_m > 0:
                    if mid > prev_m + 1e-9:
                        last_buy = True
                    elif mid < prev_m - 1e-9:
                        last_buy = False
                prev_m = mid
                q_raw = max(av if last_buy else bv, 0.0)
                q = q_raw if q_raw > 0 else (((bv + av) * 0.5) if (bv + av) > 0 else _med_dk)
                items.append({
                    "id": ts_ms + ix,
                    "ts_ms": int(ts_ms),
                    "price": mid,
                    "qty": q,
                    "side": "BUY" if last_buy else "SELL",
                    "buy_v": q if last_buy else 0.0,
                    "sell_v": 0.0 if last_buy else q,
                    "real_vol": False,
                })
            st_sfx = " · Market Closed" if not mkt_open else ""
            al_sfx = " · aligned" if dk_aligned else ""
            out = _build_tradfi_desk_from_units(sym_u, items, f"Dukascopy ECN {duka_sym} ({len(tail_tk)} Real Ticks{al_sfx}{st_sfx})", unit_lbl, ws_live=False)
            with LOCK:
                TAPE_CACHE[sym_u] = (now_t, out)
            return _reanchor_desk_resp(sym_u, out)

    # 4) Fallback: Real 1m exchange sub-bars (CME NQ=F / ES=F / GC=F or OANDA / NASDAQ / Cboe BZX extended)
    sub_bars: list[tuple[int, float, float, float, float, float]] = []
    sub_src = src_lbl
    yh_1m_sym = "NQ=F" if sym_u in ("USTEC", "NAS100", "NQ") else ("ES=F" if sym_u in ("US500", "ES") else ("GC=F" if sym_u in ("GOLD", "GC") else ("^SPX" if sym_u in ("SPX", "SPXW") else "")))
    if yh_1m_sym:
        try:
            cookie_hdr = get_yahoo_cookie_optional()
            yd = _yh_fetch_sub(yh_1m_sym, "interval=1m&range=5d&includePrePost=true", cookie_hdr, 30.0, 8.0)
            res = yd["chart"]["result"][0]
            ts_l = res.get("timestamp") or []
            q0 = (res.get("indicators") or {}).get("quote", [{}])[0]
            for ix, (t, op, hi, lo, cl) in enumerate(zip(ts_l, q0.get("open") or [], q0.get("high") or [], q0.get("low") or [], q0.get("close") or [])):
                vl = float((q0.get("volume") or [])[ix] or 0.0) if ix < len(q0.get("volume") or []) else 0.0
                if cl is not None and float(cl) > 0 and vl > 0:
                    cf = float(cl)
                    of = float(op) if op is not None and float(op) > 0 else cf
                    hf = max(float(hi) if hi is not None and float(hi) > 0 else cf, of, cf)
                    lf = min(float(lo) if lo is not None and float(lo) > 0 else cf, of, cf)
                    sub_bars.append((int(t), of, hf, lf, cf, vl))
            if sub_bars:
                sub_src = f"{'CBOE' if yh_1m_sym == '^SPX' else 'CME'} {yh_1m_sym}"
        except Exception:
            pass
    if len(sub_bars) < 20:
        tv_got = _fetch_tv_bars_batch([(tv_sym, "1", 120, ext_sess, 25.0)], timeout_s=4.5)
        tv_rows = tv_got.get((tv_sym, "1", ext_sess)) or []
        if tv_rows:
            sub_bars = [r for r in tv_rows if r[5] > 0]
            sub_src = f"{tv_sym}"
    if not sub_bars and (not yh_1m_sym) and sym_u not in SPOT_GOLD_SYMS and sym_u not in ("XAGUSD", "XAG"):
        under_1m, _ = ALIASES.get(sym_u, (sym_u, None))
        if under_1m:
            try:
                cookie_hdr = get_yahoo_cookie_optional()
                yd = _yh_fetch_sub(under_1m, "interval=1m&range=5d&includePrePost=true", cookie_hdr, 30.0, 8.0)
                res = yd["chart"]["result"][0]
                ts_l = res.get("timestamp") or []
                q0 = (res.get("indicators") or {}).get("quote", [{}])[0]
                for ix, (t, op, hi, lo, cl) in enumerate(zip(ts_l, q0.get("open") or [], q0.get("high") or [], q0.get("low") or [], q0.get("close") or [])):
                    vl = float((q0.get("volume") or [])[ix] or 0.0) if ix < len(q0.get("volume") or []) else 0.0
                    if cl is not None and float(cl) > 0 and vl > 0:
                        cf = float(cl)
                        of = float(op) if op is not None and float(op) > 0 else cf
                        hf = max(float(hi) if hi is not None and float(hi) > 0 else cf, of, cf)
                        lf = min(float(lo) if lo is not None and float(lo) > 0 else cf, of, cf)
                        sub_bars.append((int(t), of, hf, lf, cf, vl))
                if sub_bars:
                    sub_src = f"Yahoo {under_1m}"
            except Exception:
                pass
    if not sub_bars:
        return {"symbol": sym_u, "supported": False, "reason": f"No 1m exchange sub-bars returned for {sym_u}.", "tape": [], "footprint": [], "tape_speed": None}
    items = []
    prev_c = 0.0
    for ts_i, of, hf, lf, cf, vl in sub_bars[-60:]:
        bf = _ohlc_tick_path_buy_frac(of, hf, lf, cf, prev_c)
        prev_c = cf
        bv = vl * bf
        sv = max(0.0, vl - bv)
        items.append({
            "id": ts_i,
            "ts_ms": ts_i * 1000,
            "price": cf,
            "qty": vl,
            "side": "BUY" if bf >= 0.5 else "SELL",
            "buy_v": bv,
            "sell_v": sv,
        })
    st_sfx = " · Market Closed" if not mkt_open else ""
    out = _build_tradfi_desk_from_units(sym_u, items, f"{sub_src} (1m Real Exchange Sub-Bars{st_sfx})", unit_lbl, ws_live=False)
    with LOCK:
        TAPE_CACHE[sym_u] = (now_t, out)
    return _reanchor_desk_resp(sym_u, out)


def _build_deribit_opt_flow(sym_u: str, trs: list, source_lbl: str) -> dict:
    items = []
    call_not = 0.0
    put_not = 0.0
    for t in trs[:40]:
        try:
            nm = str(t.get("instrument_name") or "")
            parts = nm.split("-")
            exp_s = parts[1] if len(parts) > 1 else ""
            strike = float(parts[2]) if len(parts) > 2 else 0.0
            side = parts[3] if len(parts) > 3 else ""
            amt = float(t.get("amount") or 0.0)
            px_coin = float(t.get("price") or 0.0)
            idx_px = float(t.get("index_price") or 0.0)
            prem_usd = amt * px_coin * idx_px
            not_usd = amt * idx_px
            if side == "C":
                call_not += not_usd
            elif side == "P":
                put_not += not_usd
            ts_ms = int(t.get("timestamp") or 0)
            items.append({
                "time": dt.datetime.fromtimestamp(ts_ms / 1000.0, dt.timezone.utc).strftime("%H:%M:%S"),
                "ts_ms": ts_ms,
                "instrument": nm,
                "expiry": exp_s,
                "strike": strike,
                "side": side,
                "direction": str(t.get("direction") or "").upper(),
                "size": round(amt, 2),
                "iv": round(float(t.get("iv") or 0.0), 1),
                "premium_usd": round(prem_usd, 0),
                "notional_usd": round(not_usd, 0),
                "block": not_usd >= (500000.0 if sym_u == "BTC" else 250000.0),
            })
        except Exception:
            continue
    return {
        "symbol": sym_u,
        "mode": "live_trades",
        "ws_live": "WS" in source_lbl,
        "source": source_lbl,
        "summary": {"call_notional": round(call_not, 0), "put_notional": round(put_not, 0), "count": len(items)},
        "items": items,
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S.%f")[:-5] + " UTC",
    }


def fetch_option_flow(symbol: str) -> dict:
    """Real-time Option Flow:
    - BTC/ETH: live Deribit 100ms WebSocket option trades tape (REST fallback).
    - Equities/Indices/Metals: real high Vol/OI contracts from live cached Yahoo/Tradier OPRA chain."""
    sym_u = symbol.upper().replace("/", "").strip()
    now_t = time.time()
    if sym_u in ("BTC", "ETH"):
        with LOCK:
            ws_trs = list(WS_OPT_TRADES[sym_u])
            ws_ok = bool(WS_STATUS.get("deribit"))
        if ws_trs:
            lbl = f"Deribit WS 24/7 Live Option Trades 100ms ({sym_u})" if ws_ok else f"Deribit 24/7 Option Trades ({sym_u}, buffered)"
            out = _build_deribit_opt_flow(sym_u, ws_trs, lbl)
            with LOCK:
                OPT_FLOW_CACHE[sym_u] = (now_t, out)
            return out
    ttl = 6.0 if sym_u in ("BTC", "ETH") else 15.0
    with LOCK:
        hit = OPT_FLOW_CACHE.get(sym_u)
    if hit and (now_t - hit[0]) < ttl:
        return hit[1]

    if sym_u in ("BTC", "ETH"):
        try:
            url = f"https://www.deribit.com/api/v2/public/get_last_trades_by_currency?currency={sym_u}&kind=option&count=40"
            raw = eng.fetch_json(url, timeout=8)
            trs = (raw.get("result") or {}).get("trades") or []
            out = _build_deribit_opt_flow(sym_u, trs, f"Deribit 24/7 Live Option Trades ({sym_u})")
            with LOCK:
                OPT_FLOW_CACHE[sym_u] = (now_t, out)
            return out
        except Exception as e:
            if hit and hit[1]:
                return {**hit[1], "stale": True}
            return {"symbol": sym_u, "mode": "live_trades", "source": "Deribit", "items": [], "error": str(e)}

    # Non-crypto: real high Volume & Vol/OI contracts directly from live options chain (honest OPRA chain snapshot)
    try:
        bundle = None
        for dk in ("0dte", "1w", "1m"):
            with LOCK:
                b = CHAIN_CACHE.get(f"{sym_u}|{dk}")
            if b and b.get("contracts") and (now_t - float(b.get("fetched_at") or 0.0)) < 600.0:
                bundle = b
                break
        if bundle is None:
            bundle = load_chain_bundle(sym_u, "0dte", force=False)
        contracts = bundle.get("contracts") or []
        scale = float(bundle.get("base_scale") or 1.0)
        under = str(bundle.get("under") or sym_u)
        cands = []
        call_vol = 0.0
        put_vol = 0.0
        for c in contracts:
            vol = float(c.get("volume") or 0.0)
            oi = float(c.get("oi") or 0.0)
            if vol < 10:
                continue
            mult = float(c.get("contract_mult") or 100.0)
            lp = float(c.get("mid") or c.get("last") or c.get("bid") or 0.0)
            prem_usd = vol * lp * mult
            side = str(c.get("side") or "")
            if side == "C":
                call_vol += vol
            else:
                put_vol += vol
            ratio = (vol / oi) if oi > 0 else vol
            iv_v = float(c.get("iv") or 0.0)
            exp_lbl = dt.datetime.fromtimestamp(int(c["exp_ts"]), dt.timezone.utc).strftime("%b %d").upper()
            cands.append({
                "instrument": f"{under} {exp_lbl} {round(float(c['strike']) * scale, 2):g}{side}",
                "expiry": exp_lbl,
                "strike": round(float(c["strike"]) * scale, 2),
                "side": side,
                "volume": int(vol),
                "oi": int(oi),
                "vol_oi": round(ratio, 2),
                "iv": round(iv_v * 100.0, 1) if not is_broken_iv(iv_v, bid=c.get("bid"), ask=c.get("ask"), is_yahoo=bool(c.get("is_yahoo", True))) else None,
                "premium_usd": round(prem_usd, 0),
                "unusual": (oi > 0 and ratio >= 1.5 and vol >= 100),
            })
        cands.sort(key=lambda x: (-int(x["unusual"]), -x["volume"]))
        is_cboe_ch = bool(contracts) and not bool(contracts[0].get("is_yahoo", True))
        out = {
            "symbol": sym_u,
            "mode": "chain_uoa",
            "source": f"{'Cboe' if is_cboe_ch else 'Yahoo'} OPRA Chain Vol/OI ({under} · live sweeps need paid OPRA feed)",
            "summary": {"call_vol": int(call_vol), "put_vol": int(put_vol), "count": len(cands[:30])},
            "items": cands[:30],
            "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S UTC"),
        }
        with LOCK:
            OPT_FLOW_CACHE[sym_u] = (now_t, out)
        return out
    except Exception as e:
        if hit and hit[1]:
            return {**hit[1], "stale": True}
        return {"symbol": sym_u, "mode": "chain_uoa", "source": "OPRA Chain", "items": [], "error": str(e)}


_load_gex_snaps()
_load_scale_disk()


def is_broken_iv(iv: float, bid: float | None = None, ask: float | None = None, is_yahoo: bool = True) -> bool:
    """Detect Yahoo Finance overnight dyadic sentinel IVs (1/2^n) when bid/ask are 0; skip false positives on Deribit/Tradier."""
    if iv < 0.04 or iv > 4.0:
        return True
    if not is_yahoo:
        return False
    if bid is not None and ask is not None and (bid > 0.0 or ask > 0.0):
        return False
    return (
        iv < 0.065
        or abs(iv - 0.250007) < 0.00003
        or abs(iv - 0.500007) < 0.00003
        or any(abs(iv - s) < 0.00035 for s in YAHOO_SENTINEL_IVS)
    )


def get_yahoo_cookie_optional() -> str:
    """Return cached Yahoo cookie if available, else empty string without ever blocking on getcrumb."""
    with LOCK:
        if YAHOO_SESS.get("cookie") and time.time() - float(YAHOO_SESS.get("ts") or 0.0) < YAHOO_SESS_TTL:
            return str(YAHOO_SESS["cookie"])
    return ""


def get_yahoo_session(force: bool = False) -> tuple[str, str]:
    """Thread-safe cached (cookie_header, crumb) session for Yahoo Finance with 429 cooldown."""
    global YAHOO_CRUMB_FAIL_UNTIL
    now_t = time.time()
    with LOCK:
        if not force and YAHOO_SESS["crumb"] and now_t - float(YAHOO_SESS["ts"]) < YAHOO_SESS_TTL:
            return str(YAHOO_SESS["cookie"]), str(YAHOO_SESS["crumb"])
        if (not force) and now_t < YAHOO_CRUMB_FAIL_UNTIL:
            raise RuntimeError("Yahoo crumb rate-limited (cooldown)")
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    opener.addheaders = [("User-Agent", eng.UA)]
    try:
        opener.open("https://fc.yahoo.com", timeout=3).read()
    except Exception:
        pass
    try:
        crumb = opener.open("https://query2.finance.yahoo.com/v1/test/getcrumb", timeout=4).read().decode("utf-8").strip()
    except urllib.error.HTTPError as e:
        if e.code in (429, 401, 403):
            with LOCK:
                YAHOO_CRUMB_FAIL_UNTIL = time.time() + 300.0
        raise
    if not crumb:
        with LOCK:
            YAHOO_CRUMB_FAIL_UNTIL = time.time() + 120.0
        raise RuntimeError("Failed to obtain Yahoo Finance crumb.")
    cookie_hdr = "; ".join(f"{c.name}={c.value}" for c in cj)
    with LOCK:
        YAHOO_SESS["ts"] = time.time()
        YAHOO_SESS["cookie"] = cookie_hdr
        YAHOO_SESS["crumb"] = crumb
    return cookie_hdr, crumb


def _yahoo_get_json(url: str, cookie_hdr: str, timeout: int = 8) -> dict:
    hdrs = {
        "User-Agent": eng.UA,
        "Accept": "application/json",
    }
    if cookie_hdr:
        hdrs["Cookie"] = cookie_hdr
    req = urllib.request.Request(url, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        if e.code in (401, 403, 429) and "query2.finance.yahoo.com" in url:
            alt_url = url.replace("query2.finance.yahoo.com", "query1.finance.yahoo.com", 1)
            req2 = urllib.request.Request(alt_url, headers={"User-Agent": eng.UA, "Accept": "application/json"})
            with urllib.request.urlopen(req2, timeout=timeout) as resp2:
                return json.loads(resp2.read().decode("utf-8"))
        raise


def fetch_yahoo_quotes(symbols: list[str]) -> dict[str, dict]:
    """Batch-fetch live quotes in 1 HTTP call (~180-250ms) for futures/indices/stocks."""
    if not symbols:
        return {}
    enc = urllib.parse.quote(",".join(symbols), safe=",")
    for attempt in range(2):
        try:
            cookie_hdr, crumb = get_yahoo_session(force=(attempt == 1))
            url = f"https://query2.finance.yahoo.com/v7/finance/quote?symbols={enc}&crumb={urllib.parse.quote(crumb)}"
            data = _yahoo_get_json(url, cookie_hdr, timeout=3)
            rows = (data.get("quoteResponse") or {}).get("result") or []
            return {str(r.get("symbol")): r for r in rows if r.get("symbol")}
        except urllib.error.HTTPError as e:
            if e.code in (401, 403) and attempt == 0:
                continue
            return {}
        except Exception:
            return {}
    return {}


def fetch_swissquote_xau() -> tuple[float, float, float] | None:
    """Real-time Interbank XAU/USD BBO spot with fast timeout + cooldown on unreachable networks."""
    global SWISSQUOTE_FAIL_UNTIL
    now_t = time.time()
    with LOCK:
        if now_t < SWISSQUOTE_FAIL_UNTIL:
            return None
    try:
        req = urllib.request.Request(
            "https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/XAU/USD",
            headers={"User-Agent": eng.UA, "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=1.5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        prices = data[0].get("spreadProfilePrices") or []
        if not prices:
            return None
        p0 = prices[0]
        bid = float(p0["bid"])
        ask = float(p0["ask"])
        if bid > 0 and ask > 0:
            return ((bid + ask) * 0.5, bid, ask)
    except Exception:
        with LOCK:
            SWISSQUOTE_FAIL_UNTIL = now_t + 300.0
    return None


BIQUOTE_MAP = {
    "USTEC": "USTEC",
    "NAS100": "USTEC",
    "US500": "US500",
    "SP500": "US500",
    "XAUUSD": "XAUUSD",
    "XAU": "XAUUSD",
    "US30": "US30",
    "NVDA": "NVDA",
    "AAPL": "AAPL",
    "TSLA": "TSLA",
    "MSFT": "MSFT",
    "AMD": "AMD",
    "GOOGL": "GOOGL",
    "AMZN": "AMZN",
    "META": "META",
    "AVGO": "AVGO",
}
_BQ_TLS = threading.local()
_BQ_QUOTE_CACHE: dict[str, tuple[float, dict]] = {}
_BQ_BARS_CACHE: dict[tuple[str, str], tuple[float, list[dict]]] = {}
_SPX_BASIS_CACHE: dict[str, tuple[float, float]] = {}
_BQ_FAIL_UNTIL: dict[str, float] = {}
_BQ_BARS_FAIL_UNTIL: dict[tuple[str, str], float] = {}
_HTML_CACHE: dict[str, object] = {"mtime": -1, "bytes": b"", "gz": b""}


def _biquote_get_json(path: str, timeout: float = 5.0) -> object:
    """Thread-local HTTP/1.1 keep-alive GET to biquote.io (retries dropped sockets only, never stalls on timeouts)."""
    for attempt in range(2):
        conn = getattr(_BQ_TLS, "conn", None)
        if conn is None:
            conn = http.client.HTTPSConnection("biquote.io", timeout=timeout)
            _BQ_TLS.conn = conn
        try:
            conn.timeout = timeout
            conn.request("GET", path, headers={"User-Agent": eng.UA, "Accept": "application/json", "Connection": "keep-alive"})
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status != 200:
                if resp.status in (400, 404):
                    return None
                raise RuntimeError(f"biquote HTTP {resp.status}")
            return json.loads(raw.decode("utf-8"))
        except (TimeoutError, socket.timeout):
            try:
                conn.close()
            except Exception:
                pass
            _BQ_TLS.conn = None
            raise
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            _BQ_TLS.conn = None
            if attempt == 1:
                raise
    return None


def _parse_iso_ts(s: str) -> float:
    try:
        return dt.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def _sanitize_bars(bars: list[dict], tf_sec: int, tf_l: str, tail_limit: int = 0) -> list[dict]:
    """Canonical OHLCV gatekeeper: grid-align ts, dedupe, clamp H>=max(O,C) & L<=min(O,C), strip corrupt rows."""
    if not bars:
        return []
    b_sec = 86400 if tf_l == "d1" else max(60, int(tf_sec or 300))
    buckets: dict[int, dict] = {}
    for b in bars:
        try:
            ts_raw = float(b.get("ts") or 0.0)
            cl = float(b.get("c") or 0.0)
            if not (ts_raw > 0 and math.isfinite(ts_raw) and cl > 0 and math.isfinite(cl)):
                continue
            op = float(b.get("o") or cl)
            if not (op > 0 and math.isfinite(op)):
                op = cl
            hi = float(b.get("h") or max(op, cl))
            lo = float(b.get("l") or min(op, cl))
            if not (hi > 0 and math.isfinite(hi)):
                hi = max(op, cl)
            if not (lo > 0 and math.isfinite(lo)):
                lo = min(op, cl)
            hi = max(hi, op, cl)
            lo = min(lo, op, cl)
            is_tape = bool(b.get("is_tape", False))
            vl = 0.0 if is_tape else max(0.0, float(b.get("v") or 0.0))
            if not math.isfinite(vl):
                vl = 0.0
            tbv_raw = b.get("tbv")
            tbv_f: float | None = None
            if (not is_tape) and tbv_raw is not None:
                tv = float(tbv_raw)
                if math.isfinite(tv) and tv >= 0:
                    tbv_f = min(vl, tv)
            qv_raw = b.get("qv")
            qv_f: float | None = None
            if (not is_tape) and qv_raw is not None:
                qf = float(qv_raw)
                if math.isfinite(qf) and qf >= 0:
                    qv_f = qf
            tbqv_raw = b.get("tbqv")
            tbqv_f: float | None = None
            if (not is_tape) and qv_f is not None and tbqv_raw is not None:
                tqf = float(tbqv_raw)
                if math.isfinite(tqf) and tqf >= 0:
                    tbqv_f = min(qv_f, tqf)
            tr_raw = b.get("tr")
            tr_i: int | None = int(tr_raw) if (not is_tape and tr_raw is not None and int(tr_raw) >= 0) else None
            of_v_raw = b.get("of_v")
            of_v_f: float | None = None
            if (not is_tape) and of_v_raw is not None:
                ov = float(of_v_raw)
                if math.isfinite(ov) and ov >= 0:
                    of_v_f = ov
            of_tbv_raw = b.get("of_tbv")
            of_tbv_f: float | None = None
            if (not is_tape) and of_v_f is not None and of_tbv_raw is not None:
                otv = float(of_tbv_raw)
                if math.isfinite(otv) and otv >= 0:
                    of_tbv_f = min(of_v_f, otv)
            of_vwap_raw = b.get("of_vwap")
            of_vwap_f: float | None = None
            if (not is_tape) and of_vwap_raw is not None:
                ow = float(of_vwap_raw)
                if math.isfinite(ow) and ow > 0:
                    of_vwap_f = max(lo, min(hi, ow))
            of_sym_s: str | None = str(b.get("of_sym")) if (not is_tape and b.get("of_sym")) else None
            of_unit_s: str | None = str(b.get("of_unit")) if (not is_tape and b.get("of_unit")) else None
            of_ticks_i: int | None = int(b.get("of_ticks")) if (not is_tape and b.get("of_ticks")) else None
            of_aggr_s: str | None = str(b.get("of_aggr")) if (not is_tape and b.get("of_aggr")) else None
        except Exception:
            continue
        bk = int(ts_raw // b_sec) * b_sec
        cur = buckets.get(bk)
        if cur is None:
            buckets[bk] = {
                "ts": float(bk),
                "o": round(op, 2),
                "h": round(hi, 2),
                "l": round(lo, 2),
                "c": round(cl, 2),
                "v": round(vl, 4 if vl < 100 and vl != int(vl) else 2),
                "tbv": round(tbv_f, 4 if tbv_f < 100 and tbv_f != int(tbv_f) else 2) if tbv_f is not None else None,
                "qv": round(qv_f, 2) if qv_f is not None else None,
                "tbqv": round(tbqv_f, 2) if tbqv_f is not None else None,
                "tr": tr_i,
                "of_v": round(of_v_f, 4) if of_v_f is not None else None,
                "of_tbv": round(of_tbv_f, 4) if of_tbv_f is not None else None,
                "of_vwap": round(of_vwap_f, 4) if of_vwap_f is not None else None,
                "of_sym": of_sym_s,
                "of_unit": of_unit_s,
                "of_ticks": of_ticks_i,
                "of_aggr": of_aggr_s,
                "is_tape": is_tape,
                "_src_ts": ts_raw,
            }
        else:
            # Prefer real exchange bar over synthetic tape bar on the same bucket
            if cur["is_tape"] and not is_tape:
                cur["o"] = round(op, 2)
                cur["h"] = round(max(hi, op, cl), 2)
                cur["l"] = round(min(lo, op, cl), 2)
                cur["c"] = round(cl, 2)
                cur["v"] = round(vl, 4 if vl < 100 and vl != int(vl) else 2)
                cur["tbv"] = round(tbv_f, 4 if tbv_f < 100 and tbv_f != int(tbv_f) else 2) if tbv_f is not None else None
                cur["qv"] = round(qv_f, 2) if qv_f is not None else None
                cur["tbqv"] = round(tbqv_f, 2) if tbqv_f is not None else None
                cur["tr"] = tr_i
                cur["of_v"] = round(of_v_f, 4) if of_v_f is not None else None
                cur["of_tbv"] = round(of_tbv_f, 4) if of_tbv_f is not None else None
                cur["of_vwap"] = round(of_vwap_f, 4) if of_vwap_f is not None else None
                cur["of_sym"] = of_sym_s
                cur["of_unit"] = of_unit_s
                cur["of_ticks"] = of_ticks_i
                cur["of_aggr"] = of_aggr_s
                cur["is_tape"] = False
                cur["_src_ts"] = ts_raw
            elif not is_tape or cur["is_tape"]:
                cur["h"] = round(max(cur["h"], hi, op, cl), 2)
                cur["l"] = round(min(cur["l"], lo, op, cl), 2)
                if ts_raw >= cur["_src_ts"]:
                    cur["c"] = round(cl, 2)
                    cur["_src_ts"] = ts_raw
                if tbv_f is not None and (cur.get("tbv") is None or vl >= cur["v"]):
                    cur["tbv"] = round(tbv_f, 4 if tbv_f < 100 and tbv_f != int(tbv_f) else 2)
                if qv_f is not None and (cur.get("qv") is None or qv_f >= cur["qv"]):
                    cur["qv"] = round(qv_f, 2)
                    if tbqv_f is not None:
                        cur["tbqv"] = round(tbqv_f, 2)
                    if tr_i is not None:
                        cur["tr"] = tr_i
                    if of_v_f is not None:
                        cur["of_v"] = round(of_v_f, 4)
                    if of_tbv_f is not None:
                        cur["of_tbv"] = round(of_tbv_f, 4)
                    if of_vwap_f is not None:
                        cur["of_vwap"] = round(of_vwap_f, 4)
                    if of_sym_s:
                        cur["of_sym"] = of_sym_s
                    if of_unit_s:
                        cur["of_unit"] = of_unit_s
                    if of_ticks_i:
                        cur["of_ticks"] = of_ticks_i
                    if of_aggr_s:
                        cur["of_aggr"] = of_aggr_s
                elif of_v_f is not None and (cur.get("of_v") is None or of_v_f >= cur["of_v"]):
                    cur["of_v"] = round(of_v_f, 4)
                    if of_tbv_f is not None:
                        cur["of_tbv"] = round(of_tbv_f, 4)
                    if of_vwap_f is not None:
                        cur["of_vwap"] = round(of_vwap_f, 4)
                    if of_sym_s:
                        cur["of_sym"] = of_sym_s
                    if of_unit_s:
                        cur["of_unit"] = of_unit_s
                    if of_ticks_i:
                        cur["of_ticks"] = of_ticks_i
                    if of_aggr_s:
                        cur["of_aggr"] = of_aggr_s
                cur["v"] = round(max(cur["v"], vl), 4 if max(cur["v"], vl) < 100 else 2)
                cur["is_tape"] = bool(cur["is_tape"] and is_tape)
    out = []
    for k in sorted(buckets.keys()):
        r = buckets[k]
        row = {"ts": r["ts"], "o": r["o"], "h": max(r["h"], r["o"], r["c"]), "l": min(r["l"], r["o"], r["c"]), "c": r["c"], "v": 0.0 if r["is_tape"] else r["v"]}
        if (not r["is_tape"]) and r.get("tbv") is not None:
            row["tbv"] = min(row["v"], r["tbv"])
        if (not r["is_tape"]) and r.get("qv") is not None:
            row["qv"] = r["qv"]
            if r.get("tbqv") is not None:
                row["tbqv"] = min(row["qv"], r["tbqv"])
            if r.get("tr") is not None:
                row["tr"] = r["tr"]
        if (not r["is_tape"]) and r.get("of_v") is not None:
            row["of_v"] = r["of_v"]
            if r.get("of_tbv") is not None:
                row["of_tbv"] = min(row["of_v"], r["of_tbv"])
        if (not r["is_tape"]) and r.get("of_vwap") is not None:
            row["of_vwap"] = max(row["l"], min(row["h"], r["of_vwap"]))
        if (not r["is_tape"]) and r.get("of_sym"):
            row["of_sym"] = r["of_sym"]
        if (not r["is_tape"]) and r.get("of_unit"):
            row["of_unit"] = r["of_unit"]
        if (not r["is_tape"]) and r.get("of_ticks"):
            row["of_ticks"] = r["of_ticks"]
        if (not r["is_tape"]) and r.get("of_aggr"):
            row["of_aggr"] = r["of_aggr"]
        if r["is_tape"]:
            row["is_tape"] = True
        out.append(row)
    if tail_limit > 0 and len(out) > tail_limit:
        out = out[-tail_limit:]
    return out


def fetch_biquote_quote(bq_sym: str) -> dict | None:
    """Live Bid/Ask quote from biquote.io (matches OANDA:XAUUSD ~$0.13, PEPPERSTONE:NAS100 ~4pts)."""
    now_t = time.time()
    with LOCK:
        hit = _BQ_QUOTE_CACHE.get(bq_sym)
        fail_until = _BQ_FAIL_UNTIL.get(bq_sym, 0.0)
    if now_t < fail_until:
        # Reuse recent Biquote quote instead of jumping +275pts onto NQ=F futures during transient blips!
        if hit and (now_t - hit[0]) < 900.0:
            return hit[1]
        return None
    if hit and (now_t - hit[0]) < 0.22:
        return hit[1]
    try:
        d = _biquote_get_json(f"/api/{urllib.parse.quote(bq_sym)}", timeout=5.5)
        if not isinstance(d, dict):
            return hit[1] if (hit and (now_t - hit[0]) < 900.0) else None
        bid = float(d.get("bid") or 0.0)
        ask = float(d.get("ask") or 0.0)
        if bid <= 0 or ask <= 0:
            return hit[1] if (hit and (now_t - hit[0]) < 900.0) else None
        mid = (bid + ask) * 0.5
        ts_raw = d.get("timestamp")
        ts_f = _parse_iso_ts(ts_raw) if ts_raw else 0.0
        if ts_f <= 0:
            ts_f = 0.0
        out = {
            "mid": mid,
            "bid": bid,
            "ask": ask,
            "ts": ts_f,
            "source": str(d.get("source") or "MT5 CFD"),
            "high": float(d.get("high") or mid),
            "low": float(d.get("low") or mid),
            "day_diff_pct": float(d.get("dayDiffPercent") or 0.0),
        }
        with LOCK:
            _BQ_QUOTE_CACHE[bq_sym] = (now_t, out)
        return out
    except Exception:
        with LOCK:
            _BQ_FAIL_UNTIL[bq_sym] = now_t + 15.0
        return hit[1] if (hit and (now_t - hit[0]) < 900.0) else None


def fetch_biquote_bars(bq_sym: str, iv: str = "5m", limit: int = 500, fast_only: bool = False) -> list[dict]:
    """Fetch continuous real-time OHLC bars (sorted oldest->newest) with retry + stale cache fallback."""
    iv_map = {"m1": "1m", "m3": "1m", "m5": "5m", "m15": "15m", "m30": "30m", "h1": "1h", "h4": "4h", "d1": "1d",
              "1m": "1m", "5m": "5m", "15m": "15m", "30m": "30m", "1h": "1h", "4h": "4h", "1d": "1d"}
    bq_iv = iv_map.get(iv.lower(), "5m")
    tf_sec = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400}.get(bq_iv, 300)
    ck = (bq_sym, bq_iv)
    now_t = time.time()
    with LOCK:
        fail_until = _BQ_BARS_FAIL_UNTIL.get(ck, 0.0)
        prev_fast = _BQ_BARS_CACHE.get(ck)
    fast_ttl = 12.0 if fast_only else 3.0
    if prev_fast and (now_t - prev_fast[0]) < fast_ttl and len(prev_fast[1]) >= min(limit, 50):
        cached_slice = prev_fast[1][-limit:] if limit > 0 else prev_fast[1]
        return _aggregate_ohlcv(cached_slice, 180) if iv.lower() == "m3" else list(cached_slice)
    if now_t < fail_until:
        if prev_fast and (now_t - prev_fast[0]) < 900.0 and len(prev_fast[1]) >= 5:
            fallback = prev_fast[1][-limit:] if limit > 0 else prev_fast[1]
            return _aggregate_ohlcv(fallback, 180) if iv.lower() == "m3" else list(fallback)
        return []
    try:
        d = _biquote_get_json(f"/api/{urllib.parse.quote(bq_sym)}/ohlc?interval={bq_iv}&limit={limit}", timeout=3.0 if fast_only else 6.0)
        if not isinstance(d, dict):
            raise RuntimeError("empty biquote bars payload")
        raw_bars = d.get("bars") or []
        out: list[dict] = []
        for b in raw_bars:
            ts_s = b.get("openTime")
            ts_f = _parse_iso_ts(ts_s) if ts_s else 0.0
            cl = float(b.get("close") or 0.0)
            if ts_f <= 0 or cl <= 0:
                continue
            op = float(b.get("open") or cl)
            hi = float(b.get("high") or max(op, cl))
            lo = float(b.get("low") or min(op, cl))
            vol = float(b.get("tickVolume") or b.get("volume") or 0.0)
            out.append({
                "ts": ts_f,
                "o": op,
                "h": max(hi, op, cl),
                "l": min(lo, op, cl),
                "c": cl,
                "v": max(0.0, vol),
            })
        out = _sanitize_bars(out, tf_sec, "d1" if bq_iv == "1d" else bq_iv)
        if len(out) >= 5:
            with LOCK:
                prev = _BQ_BARS_CACHE.get(ck)
                # Keep the deeper cached history when a short tail call returns fewer bars
                if prev is None or len(out) >= len(prev[1]):
                    _BQ_BARS_CACHE[ck] = (now_t, out)
                if IS_CLOUD and len(_BQ_BARS_CACHE) > 6:
                    for old_bq in sorted(_BQ_BARS_CACHE, key=lambda k: _BQ_BARS_CACHE[k][0])[:-6]:
                        _BQ_BARS_CACHE.pop(old_bq, None)
        if iv.lower() == "m3":
            out = _aggregate_ohlcv(out, 180)
        return out
    except Exception:
        with LOCK:
            _BQ_BARS_FAIL_UNTIL[ck] = now_t + 30.0
            prev = _BQ_BARS_CACHE.get(ck)
        if prev and (now_t - prev[0]) < 900.0 and len(prev[1]) >= 5:
            fallback = prev[1][-limit:] if limit > 0 else prev[1]
            return _aggregate_ohlcv(fallback, 180) if iv.lower() == "m3" else list(fallback)
        return []


def fetch_gold_api_xau() -> tuple[float, float, float] | None:
    """Real-time Spot Gold XAU/USD from official public Gold-API (1.0s cache)."""
    now_t = time.time()
    with LOCK:
        hit_ts = float(GOLD_API_CACHE.get("ts") or 0.0)
        hit_val = GOLD_API_CACHE.get("val")
    if hit_val is not None and (now_t - hit_ts) < 1.0:
        return hit_val  # type: ignore[return-value]
    try:
        req = urllib.request.Request(
            "https://api.gold-api.com/price/XAU",
            headers={"User-Agent": eng.UA, "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=4) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        px = float(data.get("price") or 0.0)
        if px > 0:
            val = (px, px, px)
            with LOCK:
                GOLD_API_CACHE["ts"] = now_t
                GOLD_API_CACHE["val"] = val
            return val
    except Exception:
        pass
    return hit_val if hit_val is not None else None  # type: ignore[return-value]


def fetch_oanda_spot(instrument: str) -> tuple[float, float, float] | None:
    """Optional OANDA v20 pricing upgrade when OANDA_API_KEY & OANDA_ACCOUNT_ID are set."""
    key = FEEDS.get("oanda_api_key")
    acc = FEEDS.get("oanda_account_id")
    if not key or not acc:
        return None
    host = "https://api-fxtrade.oanda.com" if FEEDS.get("oanda_env") == "live" else "https://api-fxpractice.oanda.com"
    url = f"{host}/v3/accounts/{urllib.parse.quote(acc)}/pricing?instruments={urllib.parse.quote(instrument)}"
    try:
        req = urllib.request.Request(
            url,
            headers={"Authorization": f"Bearer {key}", "Accept": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=4) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        prices = data.get("prices") or []
        if not prices:
            return None
        bids = prices[0].get("bids") or []
        asks = prices[0].get("asks") or []
        if bids and asks:
            bid = float(bids[0]["price"])
            ask = float(asks[0]["price"])
            return ((bid + ask) * 0.5, bid, ask)
    except Exception:
        pass
    return None


def fetch_oanda_candles(instrument: str, tf_l: str, count: int = 500) -> list[dict]:
    """Direct OANDA v20 historical/live midpoint OHLCV candles when OANDA keys are configured."""
    key = FEEDS.get("oanda_api_key")
    if not key:
        return []
    gran_map = {"m1": "M1", "m3": "M1", "m5": "M5", "m15": "M15", "m30": "M30", "h1": "H1", "h4": "H4", "d1": "D"}
    gran = gran_map.get(tf_l, "M5")
    req_cnt = min(5000, count * 3 if tf_l == "m3" else count)
    host = "https://api-fxtrade.oanda.com" if FEEDS.get("oanda_env") == "live" else "https://api-fxpractice.oanda.com"
    url = f"{host}/v3/instruments/{urllib.parse.quote(instrument)}/candles?granularity={gran}&count={req_cnt}&price=M"
    try:
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=8) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        out: list[dict] = []
        for c in data.get("candles") or []:
            mid = c.get("mid") or {}
            if not mid:
                continue
            t_s = str(c.get("time") or "").replace("Z", "+00:00")
            try:
                # Truncate nanoseconds to microseconds for Python fromisoformat
                if "." in t_s and "+" in t_s:
                    base, tzp = t_s.split("+", 1)
                    sec_p, frac_p = base.split(".", 1)
                    t_s = f"{sec_p}.{frac_p[:6]}+{tzp}"
                ts_f = dt.datetime.fromisoformat(t_s).timestamp()
            except Exception:
                continue
            o_f = float(mid.get("o") or 0.0)
            h_f = float(mid.get("h") or 0.0)
            l_f = float(mid.get("l") or 0.0)
            c_f = float(mid.get("c") or 0.0)
            v_f = float(c.get("volume") or 0.0)
            if c_f > 0:
                out.append({"ts": ts_f, "o": o_f, "h": max(h_f, o_f, c_f), "l": min(l_f, o_f, c_f), "c": c_f, "v": v_f})
        if tf_l == "m3" and out:
            out = _aggregate_ohlcv(out, 180)
        return out
    except Exception:
        return []


def fetch_binance_book(sym: str) -> tuple[float, float, float] | None:
    """Real-time 24/7 Binance Vision public spot bookTicker."""
    try:
        raw = eng.fetch_json(f"https://data-api.binance.vision/api/v3/ticker/bookTicker?symbol={sym}USDT", timeout=3)
        bid = float(raw["bidPrice"])
        ask = float(raw["askPrice"])
        if bid > 0 and ask > 0:
            return ((bid + ask) * 0.5, bid, ask)
    except Exception:
        pass
    return None


def _deribit_reachable(sym: str, timeout: float = 2.5) -> bool:
    """Fast circuit-breaker probe for Deribit so ISP timeouts fail over immediately."""
    global DERIBIT_FAIL_UNTIL
    now_t = time.time()
    with LOCK:
        if now_t < DERIBIT_FAIL_UNTIL:
            return False
    try:
        idx = f"{sym.lower()}_usd"
        eng.fetch_json(f"https://www.deribit.com/api/v2/public/get_index_price?index_name={idx}", timeout=timeout)
        return True
    except Exception:
        with LOCK:
            DERIBIT_FAIL_UNTIL = time.time() + 300.0
        return False


def fetch_tradier_contracts(ticker: str, max_expirations: int = 10) -> tuple[float, list[dict], int] | None:
    """Optional Tradier OPRA/CBOE options chain when TRADIER_API_KEY is configured."""
    key = FEEDS.get("tradier_api_key")
    if not key:
        return None
    hdrs = {"Authorization": f"Bearer {key}", "Accept": "application/json"}
    host = "https://sandbox.tradier.com" if FEEDS.get("tradier_env") == "sandbox" else "https://api.tradier.com"
    try:
        sym = ticker.lstrip("^")
        q_req = urllib.request.Request(f"{host}/v1/markets/quotes?symbols={urllib.parse.quote(sym)}", headers=hdrs)
        with urllib.request.urlopen(q_req, timeout=6) as r:
            qd = json.loads(r.read().decode("utf-8"))
        q_obj = (qd.get("quotes") or {}).get("quote") or {}
        if isinstance(q_obj, list):
            q_obj = q_obj[0] if q_obj else {}
        spot = float(q_obj.get("last") or q_obj.get("close") or 0.0)
        if spot <= 0:
            return None
        e_req = urllib.request.Request(f"{host}/v1/markets/options/expirations?symbol={urllib.parse.quote(sym)}", headers=hdrs)
        with urllib.request.urlopen(e_req, timeout=6) as r:
            ed = json.loads(r.read().decode("utf-8"))
        exp_dates = ((ed.get("expirations") or {}).get("date") or [])[:max_expirations]
        if not exp_dates:
            return None
        now_ts = time.time()
        contracts: list[dict] = []

        def _fetch_one(exp_s: str):
            try:
                c_req = urllib.request.Request(
                    f"{host}/v1/markets/options/chains?symbol={urllib.parse.quote(sym)}&expiration={exp_s}&greeks=true",
                    headers=hdrs,
                )
                with urllib.request.urlopen(c_req, timeout=8) as r:
                    return exp_s, json.loads(r.read().decode("utf-8"))
            except Exception:
                return exp_s, {}

        with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 4)) as ex:
            results = list(ex.map(_fetch_one, exp_dates))
        loaded = 0
        for exp_s, cd in results:
            opts = (cd.get("options") or {}).get("option") or []
            if not opts:
                continue
            exp_close_ts = _us_exp_close_utc(exp_s)
            if exp_close_ts < now_ts - 600.0:
                continue
            exp_ts = int(exp_close_ts)
            t_years = max((exp_close_ts - now_ts) / (365.0 * 86400.0), 1.0 / (365.0 * 24.0))
            dte_days = max((exp_close_ts - now_ts) / 86400.0, 1.0 / 24.0)
            for o in opts:
                oi = float(o.get("open_interest") or 0.0)
                vol = float(o.get("volume") or 0.0)
                strike = float(o.get("strike") or 0.0)
                greeks = o.get("greeks") or {}
                iv = float(greeks.get("mid_iv") or greeks.get("smv_vol") or 0.0)
                if strike <= 0 or (oi <= 0 and vol <= 0) or iv <= 0.005 or iv > 4.0:
                    continue
                if strike < spot * 0.65 or strike > spot * 1.35:
                    continue
                is_call = str(o.get("option_type", "")).lower() == "call"
                bid_p = float(o.get("bid") or 0.0)
                ask_p = float(o.get("ask") or 0.0)
                last_p = float(o.get("last") or 0.0)
                mid_p = (bid_p + ask_p) * 0.5 if (bid_p > 0.0 and ask_p > 0.0) else 0.0
                contracts.append({
                    "strike": strike,
                    "side": "C" if is_call else "P",
                    "sgn": 1.0 if is_call else -1.0,
                    "oi": oi,
                    "volume": vol,
                    "iv": iv,
                    "last": last_p,
                    "bid": bid_p,
                    "ask": ask_p,
                    "mid": mid_p,
                    "t_years": t_years,
                    "dte_days": dte_days,
                    "exp_ts": exp_ts,
                    "contract_mult": 100.0,
                    "is_yahoo": False,
                })
            loaded += 1
        if contracts:
            return spot, contracts, loaded
    except Exception:
        pass
    return None


_CBOE_OPT_SYM_RE = re.compile(r"^([A-Z0-9]+?)(\d{6})([CP])(\d{8})$")


def fetch_cboe_contracts(ticker: str, max_expirations: int = 10) -> tuple[float, list[dict], int] | None:
    """Official Cboe OPRA options chain via global CDN (single-flight cached, bounded RAM, zero 429 on cloud IPs)."""
    raw_t = str(ticker or "").strip().upper()
    idx_map = {
        "^SPX": "_SPX", "^GSPC": "_SPX", "SPX": "_SPX", "SPXW": "_SPX",
        "^NDX": "_NDX", "NDX": "_NDX",
        "^RUT": "_RUT", "RUT": "_RUT",
        "^VIX": "_VIX", "VIX": "_VIX",
    }
    cboe_sym = idx_map.get(raw_t, raw_t.lstrip("^"))
    now_t = time.time()
    cache_ttl = 120.0 if IS_CLOUD else 60.0
    with LOCK:
        hit = _CBOE_RAW_CACHE.get(cboe_sym)
        sym_lock = _CBOE_LOCKS.setdefault(cboe_sym, threading.Lock())
    if hit and (now_t - hit[0]) < cache_ttl:
        spot_c, by_exp_c = hit[1], hit[2]
        chosen_c = sorted(by_exp_c.keys())[:max_expirations]
        out_c = [dict(x) for e_ts in chosen_c for x in by_exp_c[e_ts]]
        if out_c:
            return spot_c, out_c, len(chosen_c)

    with sym_lock:
        if IS_CLOUD:
            _CBOE_CLOUD_LOCK.acquire()
        try:
            now_t = time.time()
            with LOCK:
                hit2 = _CBOE_RAW_CACHE.get(cboe_sym)
            if hit2 and (now_t - hit2[0]) < cache_ttl:
                spot_c, by_exp_c = hit2[1], hit2[2]
                chosen_c = sorted(by_exp_c.keys())[:max_expirations]
                out_c = [dict(x) for e_ts in chosen_c for x in by_exp_c[e_ts]]
                if out_c:
                    return spot_c, out_c, len(chosen_c)

            url = f"https://cdn.cboe.com/api/global/delayed_quotes/options/{urllib.parse.quote(cboe_sym, safe='_')}.json"
            req = urllib.request.Request(url, headers={
                "User-Agent": eng.UA,
                "Accept": "*/*",
                "Referer": "https://www.cboe.com/delayed_quotes/",
                "Origin": "https://www.cboe.com",
                "Accept-Encoding": "gzip",
            })
            try:
                with urllib.request.urlopen(req, timeout=14) as resp:
                    raw = resp.read()
                    if (resp.headers.get("Content-Encoding") or "").lower() == "gzip":
                        raw = gzip.decompress(raw)
                raw_txt = raw.decode("utf-8")
                del raw
                payload = json.loads(raw_txt)
                del raw_txt
                data = payload.get("data") or {}
                spot = float(data.get("current_price") or data.get("last_trade_price") or data.get("close") or data.get("prev_day_close") or 0.0)
                opts = data.get("options") or []
                if spot <= 0.0 or not opts:
                    return None
                now_ts = time.time()
                parsed_by_exp: dict[int, list[dict]] = {}
                for c in opts:
                    opt_s = str(c.get("option") or "").strip().upper()
                    m = _CBOE_OPT_SYM_RE.match(opt_s)
                    if not m:
                        continue
                    root, ymd, cp, strike_raw = m.group(1), m.group(2), m.group(3), m.group(4)
                    if len(root) >= 2 and root[0] == "B" and root[1].isdigit():
                        continue
                    try:
                        yy = 2000 + int(ymd[0:2])
                        mm = int(ymd[2:4])
                        dd = int(ymd[4:6])
                        exp_ts = int(dt.datetime(yy, mm, dd, 0, 0, tzinfo=dt.timezone.utc).timestamp())
                    except Exception:
                        continue
                    exp_close = _us_exp_close_utc(exp_ts)
                    if exp_close < now_ts - 600.0:
                        continue
                    strike = int(strike_raw) / 1000.0
                    if strike <= 0.0 or strike < spot * 0.65 or strike > spot * 1.35:
                        continue
                    oi = float(c.get("open_interest") or 0.0)
                    vol = float(c.get("volume") or 0.0)
                    iv = float(c.get("iv") or 0.0)
                    if (oi <= 0.0 and vol <= 0.0) or iv <= 0.005 or iv > 4.0:
                        continue
                    bid_p = float(c.get("bid") or 0.0)
                    ask_p = float(c.get("ask") or 0.0)
                    last_p = float(c.get("last_trade_price") or c.get("theo") or 0.0)
                    mid_p = (bid_p + ask_p) * 0.5 if (bid_p > 0.0 and ask_p > 0.0) else (last_p if last_p > 0.0 else 0.0)
                    t_years = max((exp_close - now_ts) / (365.0 * 86400.0), 1.0 / (365.0 * 24.0))
                    dte_days = max((exp_close - now_ts) / 86400.0, 1.0 / 24.0)
                    parsed_by_exp.setdefault(exp_ts, []).append({
                        "strike": strike,
                        "side": cp,
                        "sgn": 1.0 if cp == "C" else -1.0,
                        "oi": oi,
                        "volume": vol,
                        "iv": iv,
                        "last": last_p,
                        "bid": bid_p,
                        "ask": ask_p,
                        "mid": mid_p,
                        "t_years": t_years,
                        "dte_days": dte_days,
                        "exp_ts": exp_ts,
                        "contract_mult": 100.0,
                        "is_yahoo": False,
                    })
                if not parsed_by_exp:
                    return None
                keep_n_exps = 5 if IS_CLOUD else 14
                keep_exps = sorted(parsed_by_exp.keys())[:keep_n_exps]
                trimmed_by_exp = {e_ts: parsed_by_exp[e_ts] for e_ts in keep_exps}
                del payload, data, opts, parsed_by_exp
                with LOCK:
                    _CBOE_RAW_CACHE[cboe_sym] = (now_ts, spot, trimmed_by_exp)
                    cap_cboe = 2 if IS_CLOUD else 8
                    if len(_CBOE_RAW_CACHE) > cap_cboe:
                        for old_k in sorted(_CBOE_RAW_CACHE, key=lambda k: _CBOE_RAW_CACHE[k][0])[:-cap_cboe]:
                            _CBOE_RAW_CACHE.pop(old_k, None)
                if IS_CLOUD:
                    _cloud_trim_mem()
                chosen_exps = keep_exps[:max_expirations]
                contracts: list[dict] = [dict(x) for e_ts in chosen_exps for x in trimmed_by_exp[e_ts]]
                if not contracts:
                    return None
                return spot, contracts, len(chosen_exps)
            except Exception:
                return None
        finally:
            if IS_CLOUD:
                _CBOE_CLOUD_LOCK.release()


def fetch_yahoo_contracts_fast(ticker: str, max_expirations: int = 10) -> tuple[float, list[dict], int]:
    """Parallel OPRA options chain fetcher (Tradier -> Cboe CDN on cloud / Yahoo locally -> Cboe fallback)."""
    tradier_res = fetch_tradier_contracts(ticker, max_expirations=max_expirations)
    if tradier_res:
        return tradier_res

    is_cloud = bool(os.environ.get("RENDER") or os.environ.get("SPACE_ID") or os.environ.get("CLOUD_PUBLIC") == "1")
    if is_cloud:
        cboe_res = fetch_cboe_contracts(ticker, max_expirations=max_expirations)
        if cboe_res:
            return cboe_res

    enc = urllib.parse.quote(ticker, safe="")
    first = None
    cookie_hdr = ""
    crumb = ""
    try:
        for attempt in range(2):
            cookie_hdr, crumb = get_yahoo_session(force=(attempt == 1))
            base_url = f"https://query2.finance.yahoo.com/v7/finance/options/{enc}?crumb={urllib.parse.quote(crumb)}"
            try:
                first = _yahoo_get_json(base_url, cookie_hdr, timeout=10)
                break
            except urllib.error.HTTPError as e:
                if e.code in (401, 403) and attempt == 0:
                    continue
                raise
    except Exception:
        cboe_res = fetch_cboe_contracts(ticker, max_expirations=max_expirations)
        if cboe_res:
            return cboe_res
        raise
    if not first:
        cboe_res = fetch_cboe_contracts(ticker, max_expirations=max_expirations)
        if cboe_res:
            return cboe_res
        return eng.fetch_yahoo_contracts(ticker, max_expirations=max_expirations)

    res0 = first["optionChain"]["result"][0]
    spot = float(res0["quote"]["regularMarketPrice"])
    all_exps = list(res0.get("expirationDates", []))
    now_ts = time.time()
    selected_exps = [int(e) for e in all_exps if _us_exp_close_utc(e) >= now_ts - 600.0][:max_expirations]
    if not selected_exps:
        selected_exps = [int(e) for e in all_exps if int(e) >= now_ts - 86400][:max_expirations] or [int(e) for e in all_exps[:max_expirations]]

    contracts: list[dict] = []

    def ingest_chain(opt_block: dict, exp_ts: int) -> None:
        exp_close = _us_exp_close_utc(exp_ts)
        t_years = max((exp_close - now_ts) / (365.0 * 86400.0), 1.0 / (365.0 * 24.0))
        dte_days = max((exp_close - now_ts) / 86400.0, 1.0 / 24.0)
        for side, sgn in (("calls", 1.0), ("puts", -1.0)):
            for c in opt_block.get(side, []):
                oi = float(c.get("openInterest") or 0.0)
                vol = float(c.get("volume") or 0.0)
                iv = float(c.get("impliedVolatility") or 0.0)
                strike = float(c.get("strike") or 0.0)
                if strike <= 0.0 or (oi <= 0.0 and vol <= 0.0):
                    continue
                if iv <= 0.005 or iv > 4.0:
                    continue
                if strike < spot * 0.65 or strike > spot * 1.35:
                    continue
                bid_p = float(c.get("bid") or 0.0)
                ask_p = float(c.get("ask") or 0.0)
                last_p = float(c.get("lastPrice") or c.get("last") or 0.0)
                mid_p = (bid_p + ask_p) * 0.5 if (bid_p > 0.0 and ask_p > 0.0) else 0.0
                contracts.append({
                    "strike": strike,
                    "side": "C" if sgn > 0 else "P",
                    "sgn": sgn,
                    "oi": oi,
                    "volume": vol,
                    "iv": iv,
                    "last": last_p,
                    "bid": bid_p,
                    "ask": ask_p,
                    "mid": mid_p,
                    "t_years": t_years,
                    "dte_days": dte_days,
                    "exp_ts": exp_ts,
                    "contract_mult": 100.0,
                })

    loaded_exps = 0
    if res0.get("options"):
        first_exp = int(res0["options"][0].get("expirationDate", selected_exps[0]))
        if _us_exp_close_utc(first_exp) >= now_ts - 600.0:
            ingest_chain(res0["options"][0], first_exp)
            loaded_exps += 1
        remaining = [e for e in selected_exps if e != first_exp]
    else:
        remaining = selected_exps

    todo = remaining[: max(0, max_expirations - loaded_exps)]
    if todo:
        base_url = f"https://query2.finance.yahoo.com/v7/finance/options/{enc}?crumb={urllib.parse.quote(crumb)}"

        def _fetch_exp(exp_ts: int):
            try:
                d_e = _yahoo_get_json(f"{base_url}&date={exp_ts}", cookie_hdr, timeout=10)
                r_e = d_e["optionChain"]["result"][0]
                if r_e.get("options"):
                    return (exp_ts, r_e["options"][0])
            except Exception:
                return None
            return None

        with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 6)) as ex:
            for item in ex.map(_fetch_exp, todo):
                if item:
                    ingest_chain(item[1], item[0])
                    loaded_exps += 1

    return spot, contracts, loaded_exps


def fetch_realized_vol(under: str, sym: str) -> float:
    """Fetch 20-day annualized realized volatility as clean overnight fallback."""
    cache_key = f"{sym}|{under}"
    now_t = time.time()
    with LOCK:
        hit = RV_CACHE.get(cache_key)
    if hit and now_t - hit[0] < RV_CACHE_TTL:
        return hit[1]
    rv = 0.20
    try:
        closes: list[float] = []
        annualizer = 252.0
        if sym in ("BTC", "ETH"):
            annualizer = 365.0
            url = f"https://data-api.binance.vision/api/v3/klines?symbol={sym}USDT&interval=1d&limit=30"
            raw = eng.fetch_json(url, timeout=10)
            closes = [float(row[4]) for row in raw if row and float(row[4]) > 0]
        else:
            cookie_hdr = get_yahoo_cookie_optional()
            enc = urllib.parse.quote(under, safe="")
            url = f"https://query2.finance.yahoo.com/v8/finance/chart/{enc}?interval=1d&range=2mo"
            data = _yahoo_get_json(url, cookie_hdr, timeout=8)
            res = data["chart"]["result"][0]
            inds = res.get("indicators") or {}
            adj = (inds.get("adjclose") or [{}])[0].get("adjclose")
            raw_c = adj if adj else (inds.get("quote") or [{}])[0].get("close") or []
            closes = [float(x) for x in raw_c if x is not None and float(x) > 0]
        rets = []
        for c0, c1 in zip(closes, closes[1:]):
            r = math.log(c1 / c0)
            if abs(r) <= 0.25:
                rets.append(r)
        rets = rets[-20:]
        if len(rets) >= 5:
            mean = sum(rets) / len(rets)
            var = sum((r - mean) ** 2 for r in rets) / max(len(rets) - 1, 1)
            rv = math.sqrt(var * annualizer)
        rv = min(max(rv, 0.12), 0.90)
    except Exception:
        rv = 0.20
    with LOCK:
        RV_CACHE[cache_key] = (now_t, rv)
    return rv


def fetch_intraday_series(
    under: str,
    sym: str,
    live_spot_u: float,
    scale: float,
    max_bars: int = 34,
    ref: str | None = None,
    interval: str = "5m",
) -> tuple[list[dict], str]:
    """Fetch real recent OHLC bars (5m or 1m) for Interval Map, Surface 2.0 & auction detection."""
    bars: list[dict] = []
    live_spot_disp = live_spot_u * scale
    source_lbl = f"Yahoo {interval} OHLC + Real Options Chain"
    min_ok = 12 if interval == "1m" else 8
    try:
        if sym in ("BTC", "ETH"):
            chain_lbl = "Deribit Chain" if under in ("BTC", "ETH") else f"{under} OPRA Chain"
            source_lbl = f"Binance Vision {interval} OHLC + {chain_lbl}"
            url = f"https://data-api.binance.vision/api/v3/klines?symbol={sym}USDT&interval={interval}&limit={max_bars}"
            raw = eng.fetch_json(url, timeout=8)
            for row in raw:
                ts = float(row[0]) / 1000.0
                op, hi, lo, cl = float(row[1]), float(row[2]), float(row[3]), float(row[4])
                if cl > 0:
                    bars.append({
                        "ts": ts,
                        "open": round(op, 2),
                        "high": round(hi, 2),
                        "low": round(lo, 2),
                        "close": round(cl, 2),
                        "spot_u": cl / max(scale, 1e-6),
                        "spot": round(cl, 2),
                    })
        elif sym in BIQUOTE_MAP or sym in ("SPX", "SPXW"):
            # Priority 0: Live cTrader Trendbars (matches SuperChart & GEX!)
            tf_iv_s = "m1" if interval == "1m" else "m5"
            with LOCK:
                ct_ok_i = bool(WS_STATUS.get("ctrader") and CTRADER_IS_LIVE)
                ct_sym_i = CTRADER_SYM_IDS.get(sym)
            if ct_ok_i and ct_sym_i and tf_iv_s in CTRADER_TF_MAP:
                ct_b_i = fetch_ctrader_trendbars(sym, tf_iv_s, count=max(max_bars + 10, 60))
                if len(ct_b_i) >= min_ok:
                    tmp_ct = ct_b_i[-max_bars:]
                    basis_ct_i = (live_spot_disp - tmp_ct[-1]["c"]) if (sym in ("SPX", "SPXW") and live_spot_disp > 0 and tmp_ct[-1]["c"] > 0 and abs(live_spot_disp - tmp_ct[-1]["c"]) / tmp_ct[-1]["c"] < 0.04) else 0.0
                    for b in tmp_ct:
                        op_f, hi_f, lo_f, cl_f = b["o"] + basis_ct_i, b["h"] + basis_ct_i, b["l"] + basis_ct_i, b["c"] + basis_ct_i
                        bars.append({"ts": float(b["ts"]), "open": round(op_f, 2), "high": round(hi_f, 2), "low": round(lo_f, 2), "close": round(cl_f, 2), "spot_u": cl_f / max(scale, 1e-6), "spot": round(cl_f, 2)})
                    source_lbl = f"cTrader Live {ct_sym_i[1]} {interval} + {under} Chain"
            # Priority 0b: Capital.com Live OHLC (matches SuperChart & GEX!)
            if not bars:
                cap_k_i = "US500" if sym in ("SPX", "SPXW") else sym
                if cap_k_i in CAPITAL_EPIC_MAP and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password") and tf_iv_s in CAPITAL_TF_MAP:
                    cp_b_i = fetch_capital_candles(cap_k_i, tf_iv_s, count=max(max_bars + 10, 60))
                    if len(cp_b_i) >= min_ok:
                        tmp_cp = cp_b_i[-max_bars:]
                        basis_cp_i = (live_spot_disp - tmp_cp[-1]["c"]) if (sym in ("SPX", "SPXW") and live_spot_disp > 0 and tmp_cp[-1]["c"] > 0 and abs(live_spot_disp - tmp_cp[-1]["c"]) / tmp_cp[-1]["c"] < 0.04) else 0.0
                        for b in tmp_cp:
                            op_f, hi_f, lo_f, cl_f = b["o"] + basis_cp_i, b["h"] + basis_cp_i, b["l"] + basis_cp_i, b["c"] + basis_cp_i
                            bars.append({"ts": float(b["ts"]), "open": round(op_f, 2), "high": round(hi_f, 2), "low": round(lo_f, 2), "close": round(cl_f, 2), "spot_u": cl_f / max(scale, 1e-6), "spot": round(cl_f, 2)})
                        cap_env_i = "Demo" if FEEDS.get("capital_env") == "demo" else "Live"
                        source_lbl = f"Capital.com {cap_env_i} {CAPITAL_EPIC_MAP[cap_k_i]} {interval} + {under} Chain"
            # Priority 1: Biquote live bars
            if not bars:
                bq_target = "US500" if sym in ("SPX", "SPXW") else BIQUOTE_MAP[sym]
                bq_bars = fetch_biquote_bars(bq_target, iv=interval, limit=max(max_bars + 10, 60))
                if len(bq_bars) >= min_ok:
                    tmp_bq = bq_bars[-max_bars:]
                    basis = 0.0
                    if sym in ("SPX", "SPXW") and live_spot_disp > 0 and tmp_bq[-1]["c"] > 0:
                        if abs(live_spot_disp - tmp_bq[-1]["c"]) / tmp_bq[-1]["c"] < 0.04:
                            basis = live_spot_disp - tmp_bq[-1]["c"]
                    for b in tmp_bq:
                        op_f = b["o"] + basis
                        hi_f = b["h"] + basis
                        lo_f = b["l"] + basis
                        cl_f = b["c"] + basis
                        bars.append({
                            "ts": float(b["ts"]),
                            "open": round(op_f, 2),
                            "high": round(hi_f, 2),
                            "low": round(lo_f, 2),
                            "close": round(cl_f, 2),
                            "spot_u": cl_f / max(scale, 1e-6),
                            "spot": round(cl_f, 2),
                        })
                    source_lbl = f"Biquote {bq_target} {interval} Live (OANDA-aligned) + {under} Chain"
        if not bars and sym not in ("BTC", "ETH"):
            cookie_hdr = get_yahoo_cookie_optional()
            # Prefer live 23h/day futures 5m OHLC for CME/Gold aliases so auction wicks stay live
            bar_candidates: list[tuple[str, bool]] = []
            if ref in ("NQ=F", "ES=F", "GC=F"):
                bar_candidates.append((ref, True))
            elif ref == "XAUUSD_BBO":
                bar_candidates.append(("GC=F", True))
            bar_candidates.append((under, False))

            for bar_sym, is_fut_disp in bar_candidates:
                enc = urllib.parse.quote(bar_sym, safe="")
                got_bars = False
                for rng in ("1d", "5d"):
                    try:
                        url = f"https://query2.finance.yahoo.com/v8/finance/chart/{enc}?interval={interval}&range={rng}&includePrePost=true"
                        data = _yahoo_get_json(url, cookie_hdr, timeout=8)
                        res = data["chart"]["result"][0]
                        ts_list = res.get("timestamp") or []
                        q0 = (res.get("indicators") or {}).get("quote", [{}])[0]
                        opens = q0.get("open") or []
                        highs = q0.get("high") or []
                        lows = q0.get("low") or []
                        closes = q0.get("close") or []
                        tmp = []
                        for t, op, hi, lo, cl in zip(ts_list, opens, highs, lows, closes):
                            if cl is None or float(cl) <= 0:
                                continue
                            cl_f = float(cl)
                            op_f = float(op) if op is not None and float(op) > 0 else cl_f
                            hi_f = float(hi) if hi is not None and float(hi) > 0 else max(op_f, cl_f)
                            lo_f = float(lo) if lo is not None and float(lo) > 0 else min(op_f, cl_f)
                            if is_fut_disp:
                                tmp.append({
                                    "ts": float(t),
                                    "open": op_f,
                                    "high": hi_f,
                                    "low": lo_f,
                                    "close": cl_f,
                                    "spot_u": cl_f / max(scale, 1e-6),
                                    "spot": round(cl_f, 2),
                                })
                            else:
                                tmp.append({
                                    "ts": float(t),
                                    "open": round(op_f * scale, 2),
                                    "high": round(hi_f * scale, 2),
                                    "low": round(lo_f * scale, 2),
                                    "close": round(cl_f * scale, 2),
                                    "spot_u": cl_f,
                                    "spot": round(cl_f * scale, 2),
                                })
                        if len(tmp) >= min_ok:
                            bars = tmp[-max_bars:]
                            if is_fut_disp:
                                # Remove tiny futures-vs-spot basis (e.g. GC=F vs XAU/USD Interbank BBO)
                                basis = live_spot_disp - bars[-1]["close"]
                                if abs(basis / max(live_spot_disp, 1e-6)) < 0.03:
                                    for b in bars:
                                        b["open"] = round(b["open"] + basis, 2)
                                        b["high"] = round(b["high"] + basis, 2)
                                        b["low"] = round(b["low"] + basis, 2)
                                        b["close"] = round(b["close"] + basis, 2)
                                        b["spot"] = b["close"]
                                        b["spot_u"] = b["close"] / max(scale, 1e-6)
                                source_lbl = f"CME {bar_sym} 5m OHLC + {under} Chain"
                            got_bars = True
                            break
                    except Exception:
                        continue
                if got_bars:
                    break
    except Exception:
        pass
    if len(bars) < 4:
        now_ts = time.time()
        px = round(live_spot_disp, 2)
        bars = [
            {
                "ts": now_ts - (max_bars - 1 - i) * 300.0,
                "open": px,
                "high": px,
                "low": px,
                "close": px,
                "spot_u": live_spot_u,
                "spot": px,
            }
            for i in range(16)
        ]
        source_lbl = "Live Spot Snapshot + Real Options Chain"
    else:
        px = round(live_spot_disp, 2)
        bars[-1]["spot_u"] = live_spot_u
        bars[-1]["spot"] = px
        bars[-1]["close"] = px
        bars[-1]["high"] = max(bars[-1]["high"], px)
        bars[-1]["low"] = min(bars[-1]["low"], px)
    return bars, source_lbl


def fetch_live_tick(sym: str, under: str, ref: str | None, base_spot_u: float, base_scale: float) -> dict:
    """Fetch fast real-time spot tick from CME / Interbank / Binance / Yahoo."""
    now_t = time.time()
    scale = base_scale if base_scale > 0 else 1.0
    fallback = {
        "spot": round(base_spot_u * scale, 2),
        "spot_u": base_spot_u,
        "scale": scale,
        "bid": None,
        "ask": None,
        "feed": f"{under} Chain Snapshot",
        "state": "SNAPSHOT",
        "ts": now_t,
    }

    # Crypto 24/7 live (prefer Binance WS @aggTrade last trade matching klines close; fallback REST bookTicker)
    if sym in ("BTC", "ETH"):
        with LOCK:
            tr_dq = WS_TRADES.get(sym)
            wd_r = WS_DEPTH_RAW.get(sym)
            ws_bn_ok = bool(WS_STATUS.get("binance"))
            last_tr = dict(tr_dq[-1]) if (ws_bn_ok and tr_dq) else None
            bb_w = float(wd_r["bids"][0][0]) if (wd_r and wd_r.get("bids")) else None
            ba_w = float(wd_r["asks"][0][0]) if (wd_r and wd_r.get("asks")) else None
        if last_tr:
            t_ms_l = float(last_tr.get("T") or 0.0)
            px_l = float(last_tr.get("p") or 0.0)
            if px_l > 0 and (now_t - t_ms_l / 1000.0) < 5.0:
                _record_live_tape(sym, round(px_l, 2), now_t)
                spot_u = px_l / scale if scale > 0 else base_spot_u
                chain_lbl = "Deribit Chain" if under in ("BTC", "ETH") else f"{under} OPRA Chain (Deribit unavailable)"
                return {
                    "spot": round(px_l, 2),
                    "spot_u": spot_u,
                    "scale": scale,
                    "bid": round(bb_w, 2) if bb_w else None,
                    "ask": round(ba_w, 2) if ba_w else None,
                    "feed": f"Binance WS @aggTrade Live · {chain_lbl}",
                    "state": "LIVE 24/7",
                    "ts": now_t,
                }
        bk = fetch_binance_book(sym)
        if bk:
            mid, bid, ask = bk
            _record_live_tape(sym, round(mid, 2), now_t)
            spot_u = mid / scale if scale > 0 else base_spot_u
            chain_lbl = "Deribit Chain" if under in ("BTC", "ETH") else f"{under} OPRA Chain (Deribit unavailable)"
            return {
                "spot": round(mid, 2),
                "spot_u": spot_u,
                "scale": scale,
                "bid": round(bid, 2),
                "ask": round(ask, 2),
                "feed": f"Binance 24/7 Live · {chain_lbl}",
                "state": "LIVE 24/7",
                "ts": now_t,
            }
        return fallback

    # Optional OANDA v20 upgrade when keys configured
    oanda_inst = OANDA_MAP.get(sym)
    if oanda_inst:
        oa = fetch_oanda_spot(oanda_inst)
        if oa:
            mid, bid, ask = oa
            _record_live_tape(sym, round(mid, 2), now_t)
            spot_u = mid / scale if scale > 0 else base_spot_u
            return {
                "spot": round(mid, 2),
                "spot_u": spot_u,
                "scale": scale,
                "bid": round(bid, 2),
                "ask": round(ask, 2),
                "feed": f"OANDA v20 {oanda_inst} Live · {under} Chain",
                "state": "OANDA LIVE",
                "ts": now_t,
            }

    # Priority 0: cTrader Open API Live Broker Quote (Single Price Authority matching cTrader Trendbars)
    if sym not in _FUT_OR_IDX_EXCL:
        with LOCK:
            ct_ok_t = bool(WS_STATUS.get("ctrader") and CTRADER_IS_LIVE)
            ct_q_t = dict(CTRADER_QUOTES.get(sym) or {}) if ct_ok_t else {}
        if ct_q_t and float(ct_q_t.get("mid") or 0.0) > 0:
            mkt_open_ct, _ = _is_market_open_now(sym, now_t)
            mid_ct = float(ct_q_t["mid"])
            q_ts_ct = float(ct_q_t.get("ts") or now_t)
            if mkt_open_ct:
                _record_live_tape(sym, mid_ct, q_ts_ct)
            return {
                "spot": round(mid_ct, 2),
                "spot_u": (mid_ct / scale) if scale > 0 else base_spot_u,
                "scale": scale,
                "bid": round(float(ct_q_t.get("bid") or mid_ct), 2),
                "ask": round(float(ct_q_t.get("ask") or mid_ct), 2),
                "feed": f"{ct_q_t.get('source', 'cTrader Live')} · {under} Chain",
                "state": "CTRADER LIVE" if mkt_open_ct else "CLOSED",
                "ts": q_ts_ct if not mkt_open_ct else now_t,
            }

    # Priority 0b: Capital.com Quote (Single Price Authority matching Capital.com SuperChart candles!)
    if sym in CAPITAL_EPIC_MAP and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"):
        cp_q = _fetch_capital_quote(sym)
        if cp_q and float(cp_q.get("mid") or 0.0) > 0:
            mkt_open_cp, _ = _is_market_open_now(sym, now_t)
            mid_cp = float(cp_q["mid"])
            q_ts_cp = float(cp_q.get("ts") or now_t)
            if mkt_open_cp:
                _record_live_tape(sym, mid_cp, q_ts_cp)
            cap_lbl = "Demo" if FEEDS.get("capital_env") == "demo" else "Live"
            return {
                "spot": round(mid_cp, 2),
                "spot_u": (mid_cp / scale) if scale > 0 else base_spot_u,
                "scale": scale,
                "bid": round(float(cp_q.get("bid") or mid_cp), 2),
                "ask": round(float(cp_q.get("ask") or mid_cp), 2),
                "feed": f"{cp_q.get('source', f'Capital.com {cap_lbl}')} · {under} Chain",
                "state": f"CAPITAL {cap_lbl.upper()}" if mkt_open_cp else "CLOSED",
                "ts": q_ts_cp if not mkt_open_cp else now_t,
            }

    # Interbank Spot Gold XAU/USD (OANDA -> Biquote/OANDA-match -> Swissquote BBO -> Gold-API -> GC=F)
    if ref == "XAUUSD_BBO":
        mkt_open_x, _ = _is_market_open_now(sym, now_t)
        bq_x = fetch_biquote_quote("XAUUSD")
        if bq_x and bq_x["mid"] > 0 and (bq_x["ts"] <= 0 or (now_t - bq_x["ts"]) < 4 * 86400.0):
            mid, bid, ask = bq_x["mid"], bq_x["bid"], bq_x["ask"]
            is_live_x = mkt_open_x and bq_x["ts"] > 0 and (now_t - bq_x["ts"]) < 600.0
            q_ts_x = bq_x["ts"] if bq_x["ts"] > 0 else now_t
            if is_live_x:
                _record_live_tape(sym, mid, q_ts_x)
            spot_u = mid / scale if scale > 0 else base_spot_u
            return {
                "spot": round(mid, 2),
                "spot_u": spot_u,
                "scale": scale,
                "bid": round(bid, 2),
                "ask": round(ask, 2),
                "feed": f"{'Live' if is_live_x else 'Last'} XAU/USD BBO ({bq_x['source']} · ≈OANDA) · GLD Chain",
                "state": "OANDA-MATCH LIVE" if is_live_x else "CLOSED",
                "ts": q_ts_x if not is_live_x else now_t,
            }
        if mkt_open_x:
            sq = fetch_swissquote_xau()
            if sq:
                mid, bid, ask = sq
                _record_live_tape(sym, mid, now_t)
                spot_u = mid / scale if scale > 0 else base_spot_u
                return {
                    "spot": round(mid, 2),
                    "spot_u": spot_u,
                    "scale": scale,
                    "bid": round(bid, 2),
                    "ask": round(ask, 2),
                    "feed": "Interbank XAU/USD BBO · GLD Chain",
                    "state": "INTERBANK LIVE",
                    "ts": now_t,
                }
            ga = fetch_gold_api_xau()
            if ga:
                mid = ga[0]
                _record_live_tape(sym, mid, now_t)
                spot_u = mid / scale if scale > 0 else base_spot_u
                return {
                    "spot": round(mid, 2),
                    "spot_u": spot_u,
                    "scale": scale,
                    "bid": None,
                    "ask": None,
                    "feed": "Gold-API Spot XAU/USD · GLD Chain",
                    "state": "SPOT LIVE",
                    "ts": now_t,
                }
        qs = fetch_yahoo_quotes(["GC=F"])
        q = qs.get("GC=F")
        if q and float(q.get("regularMarketPrice") or 0) > 0:
            px = float(q["regularMarketPrice"])
            q_ts_g = float(q.get("regularMarketTime") or 0.0)
            st_g = str(q.get("marketState") or ("LIVE" if mkt_open_x else "CLOSED"))
            if not mkt_open_x:
                st_g = "CLOSED"
            if mkt_open_x and st_g not in ("CLOSED", "POSTPOST"):
                _record_live_tape(sym, px, q_ts_g or now_t)
            spot_u = px / scale if scale > 0 else base_spot_u
            return {
                "spot": round(px, 2),
                "spot_u": spot_u,
                "scale": scale,
                "bid": None,
                "ask": None,
                "feed": "CME COMEX GC=F · GLD Chain",
                "state": st_g,
                "ts": q_ts_g if (not mkt_open_x and q_ts_g > 0) else now_t,
            }
        return fallback

    # Cash CFD indices (USTEC / NAS100 / US500 / SP500) match OANDA/Pepperstone/Exness directly (NQ/ES stay CME Futures!)
    # Keep Biquote cash price even on weekends/holidays (honestly labeled CLOSED) so GEX levels stay locked to chart candles!
    if sym in ("USTEC", "NAS100", "US500", "SP500"):
        mkt_open_i, _ = _is_market_open_now(sym, now_t)
        bq_s = BIQUOTE_MAP.get(sym)
        if bq_s:
            bq = fetch_biquote_quote(bq_s)
            if not bq:
                with LOCK:
                    _bc = _BQ_BARS_CACHE.get((bq_s, "5m")) or _BQ_BARS_CACHE.get((bq_s, "1m"))
                if _bc and _bc[1]:
                    _lb = _bc[1][-1]
                    bq = {"mid": _lb["c"], "bid": _lb["c"], "ask": _lb["c"], "ts": _lb["ts"], "source": "CFD Cache"}
            if bq and bq["mid"] > 0 and (bq["ts"] <= 0 or (now_t - bq["ts"]) < 4 * 86400.0):
                mid, bid, ask = bq["mid"], bq["bid"], bq["ask"]
                is_live_bq = mkt_open_i and bq["ts"] > 0 and (now_t - bq["ts"]) < 600.0
                q_ts_b = bq["ts"] if bq["ts"] > 0 else now_t
                if is_live_bq:
                    _record_live_tape(sym, mid, q_ts_b)
                spot_u = mid / scale if scale > 0 else base_spot_u
                return {
                    "spot": round(mid, 2),
                    "spot_u": spot_u,
                    "scale": scale,
                    "bid": round(bid, 2),
                    "ask": round(ask, 2),
                    "feed": f"{'Live' if is_live_bq else 'Last'} {bq_s} BBO ({bq['source']} · ≈OANDA/Exness) · {under} Chain",
                    "state": "CFD LIVE" if is_live_bq else "CLOSED",
                    "ts": q_ts_b if not is_live_bq else now_t,
                }

    # SPX / SPXW -> CBOE ^SPX live in RTH; outside RTH check ES=F only if CME Globex is genuinely open!
    if sym in ("SPX", "SPXW"):
        mkt_open_s, mkt_lbl_s = _is_market_open_now("SPX", now_t)
        es_open_s, _ = _is_market_open_now("ES", now_t)
        qs = fetch_yahoo_quotes(["^SPX", "ES=F"])
        spx_q = qs.get("^SPX") or {}
        es_q = qs.get("ES=F") or {}
        spx_reg = float(spx_q.get("regularMarketPrice") or base_spot_u)
        spx_t = float(spx_q.get("regularMarketTime") or 0.0)
        spx_state = str(spx_q.get("marketState") or ("REGULAR" if mkt_open_s else "CLOSED"))
        if spx_state == "REGULAR" and spx_reg > 0:
            _record_live_tape(sym, spx_reg, spx_t or now_t)
            return {
                "spot": round(spx_reg, 2),
                "spot_u": spx_reg,
                "scale": 1.0,
                "bid": None,
                "ask": None,
                "feed": "CBOE ^SPX Live",
                "state": "REGULAR",
                "ts": now_t,
            }
        # Only imply live move from ES=F when CME Globex is ACTUALLY open AND ES=F is strictly newer than ^SPX close!
        es_state = str(es_q.get("marketState") or "CLOSED")
        es_px = float(es_q.get("regularMarketPrice") or 0.0)
        es_prev = float(es_q.get("regularMarketPreviousClose") or 0.0)
        es_t = float(es_q.get("regularMarketTime") or 0.0)
        if es_open_s and es_state not in ("CLOSED", "PREPRE", "POSTPOST") and es_t > spx_t + 300.0 and spx_reg > 0 and es_px > 0 and es_prev > 0:
            ratio = es_px / es_prev
            # Exact NY trading-day rollover (18:00 NY): decide whether es_prev is prior session or latest ^SPX close
            spx_prev = float(spx_q.get("regularMarketPreviousClose") or 0.0)
            def _ny_sd(ts_v: float):
                d_n = _ny_dt(ts_v)
                return (d_n + dt.timedelta(days=1)).date() if d_n.hour >= 18 else d_n.date()
            if spx_t > 0 and es_t > 0 and _ny_sd(es_t) == _ny_sd(spx_t) and spx_prev > 0:
                base_spx = spx_prev
            else:
                base_spx = spx_reg
            if 0.85 <= ratio <= 1.15:
                spx_imp = base_spx * ratio
                _record_live_tape(sym, spx_imp, now_t)
                return {
                    "spot": round(spx_imp, 2),
                    "spot_u": spx_imp,
                    "scale": 1.0,
                    "bid": None,
                    "ask": None,
                    "feed": "CBOE ^SPX · CME ES=F Live",
                    "state": "CME FUTURES LIVE",
                    "ts": now_t,
                }
        return {
            "spot": round(spx_reg, 2),
            "spot_u": spx_reg,
            "scale": 1.0,
            "bid": None,
            "ask": None,
            "feed": f"CBOE ^SPX (CLOSED)",
            "state": "CLOSED" if (not es_open_s or es_state == "CLOSED") else spx_state,
            "ts": spx_t if spx_t > 0 else now_t,
        }

    # CME / COMEX Futures-referenced aliases (NQ->NQ=F, ES->ES=F, GOLD->GC=F, or fallback for USTEC/US500)
    if ref:
        mkt_open_r, _ = _is_market_open_now(sym, now_t)
        syms_q = [ref]
        if sym in ("USTEC", "NAS100", "US500", "SP500") and under:
            syms_q.append(under)
        qs = fetch_yahoo_quotes(syms_q)
        q = qs.get(ref)
        if not q or float(q.get("regularMarketPrice") or 0.0) <= 0:
            q = _fetch_yahoo_v8_quote(ref) or q
        qu = qs.get(under) if under in qs else None
        if mkt_open_r and sym in ("NQ", "ES", "GOLD", "GC") and sym in SINA_FUT_MAP:
            s_code_f, s_lbl_f = SINA_FUT_MAP[sym]
            sb_f = _fetch_sina_futures_bbo().get(s_code_f)
            if sb_f and sb_f.get("bid", 0) > 0 and sb_f.get("ask", 0) >= sb_f.get("bid", 0):
                px_s_raw = (float(sb_f["bid"]) + float(sb_f["ask"])) * 0.5
                yh_ref_px = float((q or {}).get("regularMarketPrice") or 0.0)
                if yh_ref_px <= 0 or abs(px_s_raw - yh_ref_px) / yh_ref_px <= 0.02:
                    px_s = _quantize_px(sym, px_s_raw)
                    _record_live_tape(sym, px_s, now_t)
                    return {
                        "spot": px_s,
                        "spot_u": (px_s / scale) if scale > 0 else base_spot_u,
                        "scale": scale,
                        "bid": round(float(sb_f["bid"]), 2),
                        "ask": round(float(sb_f["ask"]), 2),
                        "feed": f"Sina {s_lbl_f} L1 Live · {under} Chain",
                        "state": "LIVE",
                        "ts": now_t,
                    }
        if (not q or float(q.get("regularMarketPrice") or 0.0) <= 0) and sym in SINA_FUT_MAP:
            s_code_f, s_lbl_f = SINA_FUT_MAP[sym]
            sb_f = _fetch_sina_futures_bbo().get(s_code_f)
            if sb_f and sb_f.get("bid", 0) > 0 and sb_f.get("ask", 0) >= sb_f.get("bid", 0):
                px_s = _quantize_px(sym, (float(sb_f["bid"]) + float(sb_f["ask"])) * 0.5)
                return {
                    "spot": px_s,
                    "spot_u": (px_s / scale) if scale > 0 else base_spot_u,
                    "scale": scale,
                    "bid": round(float(sb_f["bid"]), 2),
                    "ask": round(float(sb_f["ask"]), 2),
                    "feed": f"Sina {s_lbl_f} L1 · {under} Chain",
                    "state": "LIVE" if mkt_open_r else "CLOSED",
                    "ts": now_t,
                }
        if q and float(q.get("regularMarketPrice") or 0) > 0:
            px = _quantize_px(sym, float(q["regularMarketPrice"]))
            fut_t = float(q.get("regularMarketTime") or 0)
            exch = "CME COMEX" if q.get("exchange") == "CMX" else str(q.get("exchange") or "CME")
            feed_lbl = f"{exch} {ref} {'Live' if mkt_open_r else 'Last'} · {under} Chain"
            state_lbl = str(q.get("marketState") or ("LIVE" if mkt_open_r else "CLOSED"))
            if not mkt_open_r:
                state_lbl = "CLOSED"
            # Close CME delay using live extended-hours underlying quote & real ratio (Cash CFD only — never taint NQ/ES futures!)
            if mkt_open_r and qu and sym in ("USTEC", "NAS100", "US500", "SP500"):
                u_px, u_t, u_state = _yahoo_eff_quote(qu)
                with LOCK:
                    r_info = LIVE_RT_RATIO.get(sym)
                if r_info and (now_t - r_info[1]) < 3600.0 and u_px > 0 and u_t > fut_t + 60:
                    px_rt = u_px * r_info[0]
                    if abs(px_rt - px) / max(px, 1e-6) < 0.012:
                        px = px_rt
                        feed_lbl = f"{under} {u_state or 'RT'} Live + CME {ref}"
                        state_lbl = f"{u_state or 'LIVE'} RT"
            if mkt_open_r and state_lbl != "CLOSED":
                _record_live_tape(sym, px, fut_t or now_t)
            spot_u = px / scale if scale > 0 else base_spot_u
            return {
                "spot": round(px, 2),
                "spot_u": spot_u,
                "scale": scale,
                "bid": None,
                "ask": None,
                "feed": feed_lbl,
                "state": state_lbl,
                "ts": fut_t if (not mkt_open_r and fut_t > 0) else now_t,
            }
        return fallback

    # Standard US Stocks & ETFs (0ms WS memory check -> Biquote -> Yahoo v7/v8 w/ extended-hours close!)
    mkt_open_e, _ = _is_market_open_now(sym, now_t)
    if mkt_open_e:
        spec_e = TRADFI_TV_SPEC.get(sym)
        tv_k_e = spec_e[0] if spec_e else sym
        with LOCK:
            yw_e = dict(YAHOO_WS_QUOTES.get(sym) or {})
            tq_e = dict(TRADFI_QUOTES.get(tv_k_e) or {})
        if yw_e and float(yw_e.get("mid") or 0.0) > 0 and (now_t - float(yw_e.get("recv_ts") or 0.0)) < 10.0:
            yp_w = float(yw_e["mid"])
            return {
                "spot": round(yp_w * scale, 2),
                "spot_u": yp_w,
                "scale": scale,
                "bid": round(float(yw_e["bid"]), 2) if yw_e.get("bid") else None,
                "ask": round(float(yw_e["ask"]), 2) if yw_e.get("ask") else None,
                "feed": f"{yw_e.get('source', 'Yahoo WS')} · {under} Chain",
                "state": "LIVE",
                "ts": float(yw_e.get("ts") or now_t),
            }
        if tq_e and float(tq_e.get("lp") or 0.0) > 0 and (now_t - float(tq_e.get("ts") or 0.0)) < 10.0:
            tp_w = float(tq_e["lp"])
            return {
                "spot": round(tp_w * scale, 2),
                "spot_u": tp_w,
                "scale": scale,
                "bid": round(float(tq_e["bid"]), 2) if tq_e.get("bid") else None,
                "ask": round(float(tq_e["ask"]), 2) if tq_e.get("ask") else None,
                "feed": f"Live WS {tv_k_e} · {under} Chain",
                "state": "LIVE",
                "ts": float(tq_e.get("ts") or now_t),
            }
    bq_st = fetch_biquote_quote(BIQUOTE_MAP[sym]) if (sym in BIQUOTE_MAP) else None
    qs = {} if IS_CLOUD else fetch_yahoo_quotes([under])
    q = qs.get(under) or _fetch_yahoo_v8_quote(under) or {}
    y_px, y_t, y_state = _yahoo_eff_quote(q)
    if bq_st and bq_st["mid"] > 0 and bq_st["ts"] > 0 and (now_t - bq_st["ts"]) < 600.0 and bq_st["ts"] >= y_t - 60.0 and mkt_open_e:
        mid, bid, ask = bq_st["mid"], bq_st["bid"], bq_st["ask"]
        _record_live_tape(sym, round(mid * scale, 2), bq_st["ts"])
        return {
            "spot": round(mid * scale, 2),
            "spot_u": mid,
            "scale": scale,
            "bid": round(bid, 2),
            "ask": round(ask, 2),
            "feed": f"Live {sym} BBO ({bq_st['source']}) · {under} Chain",
            "state": "LIVE",
            "ts": now_t,
        }
    if y_px > 0:
        exch = str(q.get("exchange") or "US")
        eff_st = str(y_state or "CLOSED")
        if not mkt_open_e:
            eff_st = "CLOSED"
        if mkt_open_e and eff_st not in ("CLOSED", "PREPRE", "POSTPOST"):
            _record_live_tape(sym, round(y_px * scale, 2), y_t or now_t)
        return {
            "spot": round(y_px * scale, 2),
            "spot_u": y_px,
            "scale": scale,
            "bid": None,
            "ask": None,
            "feed": f"{exch} {under} ({eff_st})",
            "state": eff_st,
            "ts": y_t if (not mkt_open_e and y_t > 0) else now_t,
        }
    return fallback


def _tick_poll_interval(sym: str, ref: str | None) -> float:
    if sym in ("BTC", "ETH"):
        return 0.15
    if ref == "XAUUSD_BBO" or sym in ("XAUUSD", "XAU"):
        return 0.20
    return 0.25


def ensure_tick_poller(sym: str, under: str, ref: str | None, base_spot_u: float, base_scale: float) -> None:
    with LOCK:
        LIVE_TICK_SPEC[sym] = {"under": under, "ref": ref, "base_spot_u": base_spot_u, "base_scale": base_scale}
        if sym in LIVE_TICK_POLLERS:
            return
        LIVE_TICK_POLLERS.add(sym)

    base_iv = _tick_poll_interval(sym, ref)

    def _poller() -> None:
        backoff = base_iv
        try:
            while True:
                with LOCK:
                    last_seen = LIVE_TICK_LAST_SEEN.get(sym, 0.0)
                    sp_cfg = dict(LIVE_TICK_SPEC.get(sym) or {"under": under, "ref": ref, "base_spot_u": base_spot_u, "base_scale": base_scale})
                if time.time() - last_seen > 45.0:
                    return
                t0 = time.time()
                try:
                    t_new = fetch_live_tick(sym, sp_cfg["under"], sp_cfg["ref"], sp_cfg["base_spot_u"], sp_cfg["base_scale"])
                    pub_rest = None
                    with LOCK:
                        cur_c = LIVE_TICK_CACHE.get(sym)
                        ws_fresh = bool(cur_c and cur_c.get("ws_pushed") and (time.time() - float(cur_c.get("ts") or 0.0)) < 15.0)
                        if not ws_fresh:
                            prev_sp_r = float(((cur_c or {}).get("tick") or {}).get("spot") or 0.0)
                            LIVE_TICK_CACHE[sym] = {"tick": t_new, "ts": time.time()}
                            TICK_SEQ[sym] += 1
                            tseq_r = TICK_SEQ[sym]
                            TICK_COND.notify_all()
                            sp_r = float(t_new.get("spot") or 0.0)
                            if sp_r > 0:
                                pub_rest = {
                                    "symbol": sym,
                                    "spot": sp_r,
                                    "bid": t_new.get("bid"),
                                    "ask": t_new.get("ask"),
                                    "spot_dir": "up" if (prev_sp_r > 0 and sp_r > prev_sp_r) else ("down" if (prev_sp_r > 0 and sp_r < prev_sp_r) else "flat"),
                                    "tick_seq": tseq_r,
                                    "ts": float(t_new.get("ts") or time.time()),
                                    "srv_ms": int(time.time() * 1000),
                                    "feed_label": str(t_new.get("feed") or ""),
                                    "state": str(t_new.get("state") or ""),
                                }
                    if pub_rest is not None:
                        _ws_fanout_tick(sym, pub_rest, {"symbol": sym, "spot": pub_rest["spot"], "state": pub_rest["state"], "ts": pub_rest["ts"]})
                    backoff = base_iv
                except Exception:
                    backoff = min(0.9, base_iv * 3.0)
                elapsed = time.time() - t0
                time.sleep(max(0.05, backoff - elapsed))
        finally:
            with LOCK:
                LIVE_TICK_POLLERS.discard(sym)

    threading.Thread(target=_poller, daemon=True).start()


def get_fast_live_tick(sym: str, under: str, ref: str | None, base_spot_u: float, base_scale: float) -> dict:
    now_t = time.time()
    with LOCK:
        LIVE_TICK_LAST_SEEN[sym] = now_t
        cached = LIVE_TICK_CACHE.get(sym)
        ws_bn = bool(WS_STATUS.get("binance"))
    if cached and cached.get("tick"):
        c_ts = float(cached.get("ts") or 0.0)
        c_scale = float(cached["tick"].get("scale") or 0.0)
        ws_live_ok = bool(cached.get("ws_pushed") or (sym in ("BTC", "ETH") and ws_bn))
        if ws_live_ok and (now_t - c_ts) < 5.0 and base_scale > 0:
            tk0 = dict(cached["tick"])
            tk0["spot_u"] = tk0["spot"] / base_scale
            tk0["scale"] = base_scale
            return tk0
        if base_scale <= 0 or abs(c_scale - base_scale) / max(base_scale, 1e-6) < 0.01:
            ensure_tick_poller(sym, under, ref, base_spot_u, base_scale)
            tk_ret = dict(cached["tick"])
            if base_scale > 0 and float(tk_ret.get("spot") or 0.0) > 0:
                tk_ret["scale"] = base_scale
                tk_ret["spot_u"] = float(tk_ret["spot"]) / base_scale
            return tk_ret
    t_first = fetch_live_tick(sym, under, ref, base_spot_u, base_scale)
    with LOCK:
        LIVE_TICK_CACHE[sym] = {"tick": t_first, "ts": time.time()}
    ensure_tick_poller(sym, under, ref, base_spot_u, base_scale)
    return t_first


def load_chain_bundle(symbol: str, dte_key: str, force: bool = False) -> dict:
    """Load and cache options chain + base scale + intraday bars with single-flight dedup & bounded RAM."""
    sym = symbol.upper().replace("/", "").strip()
    key = f"{sym}|{dte_key}"
    now_t = time.time()
    if not force:
        with LOCK:
            hit = CHAIN_CACHE.get(key)
        if hit:
            age = now_t - hit["fetched_at"]
            if age < CHAIN_TTL:
                return hit
            if age < CHAIN_MAX_STALE:
                trigger_chain_refresh_async(sym, dte_key)
                return hit

    with LOCK:
        c_lock = _CHAIN_LOCKS.setdefault(key, threading.Lock())
    with c_lock:
        if not force:
            now_t = time.time()
            with LOCK:
                hit2 = CHAIN_CACHE.get(key)
            if hit2 and (now_t - hit2["fetched_at"]) < CHAIN_TTL:
                return hit2
        return _load_chain_bundle_unlocked(sym, dte_key, force=force)


def _load_chain_bundle_unlocked(sym: str, dte_key: str, force: bool = False) -> dict:
    key = f"{sym}|{dte_key}"
    symbol = sym
    now_t = time.time()

    under, ref = ALIASES.get(sym, (sym, None))
    base_scale = 1.0
    crypto_proxy_scaled = False
    if sym in ("BTC", "ETH"):
        deribit_ok = False
        # First check live Deribit WebSocket chain (works even when ISP times out REST!)
        with LOCK:
            ws_ch = WS_DERIBIT_CHAIN.get(sym)
        if ws_ch and (now_t - ws_ch[0]) < 180.0 and len(ws_ch[2]) >= 10 and ws_ch[1] > 0:
            spot_u = ws_ch[1]
            contracts = [dict(c) for c in ws_ch[2]]
            mult_default = 1.0
            under = sym
            deribit_ok = True
        elif _deribit_reachable(sym, timeout=2.5):
            try:
                spot_u, contracts, _ = eng.fetch_deribit_contracts(sym)
                for c_d in contracts:
                    c_d["is_yahoo"] = False
                mult_default = 1.0
                under = sym
                deribit_ok = True
            except Exception:
                global DERIBIT_FAIL_UNTIL
                with LOCK:
                    DERIBIT_FAIL_UNTIL = time.time() + 90.0
        if not deribit_ok:
            # Fallback to institutional BlackRock spot ETF OPRA options (IBIT/ETHA) when Deribit is unreachable
            proxy_etf = CRYPTO_OPRA_PROXY[sym]
            n_exp = 14 if dte_key == "1m" else 10
            spot_u, contracts, _ = fetch_yahoo_contracts_fast(proxy_etf, max_expirations=n_exp)
            under = proxy_etf
            ref = f"{sym}-USD"
            mult_default = 100.0
            bk = fetch_binance_book(sym)
            live_crypto = bk[0] if bk else float((fetch_yahoo_quotes([ref]).get(ref) or {}).get("regularMarketPrice") or 0.0)
            with LOCK:
                prev_sc = LAST_VALID_SCALE.get(f"{sym}|{proxy_etf}", 0.0)
            etf_open = _is_market_open_now(proxy_etf, now_t)[0]
            if (not etf_open) and prev_sc > 0:
                base_scale = prev_sc
                crypto_proxy_scaled = True
            elif live_crypto > 0 and spot_u > 0:
                base_scale = live_crypto / spot_u
                with LOCK:
                    LAST_VALID_SCALE[f"{sym}|{proxy_etf}"] = base_scale
                crypto_proxy_scaled = True
            else:
                raise RuntimeError(f"Could not determine live {sym} spot to scale {proxy_etf} options")
    else:
        n_exp = (8 if IS_CLOUD else 14) if dte_key == "1m" else (6 if IS_CLOUD else 10)
        # Prefetch live cash/CFD reference quote IN PARALLEL with Cboe/Yahoo options chain!
        def _pref_ref_quote():
            # Futures (NQ/ES/GOLD/GC): always fetch real CME/COMEX ref quote, never Cash CFD!
            # During open session, prefer live Sina L1 mid (validated <=2% vs Yahoo) over 10m-delayed Yahoo futures!
            if sym in ("NQ", "ES", "GOLD", "GC") and ref:
                q_f = _fetch_yahoo_v8_quote(ref)
                yh_f_px = float((q_f or {}).get("regularMarketPrice") or 0.0)
                if _is_market_open_now(sym, now_t)[0] and sym in SINA_FUT_MAP:
                    sb_p = _fetch_sina_futures_bbo().get(SINA_FUT_MAP[sym][0])
                    if sb_p and sb_p.get("bid", 0) > 0 and sb_p.get("ask", 0) >= sb_p.get("bid", 0):
                        mid_s = (float(sb_p["bid"]) + float(sb_p["ask"])) * 0.5
                        if yh_f_px <= 0 or abs(mid_s - yh_f_px) / yh_f_px <= 0.02:
                            return ("fut", _quantize_px(sym, mid_s))
                if yh_f_px > 0:
                    return ("fut", yh_f_px)
                return ("fut", 0.0)
            # Cash CFD / Spot Gold: match fetch_live_tick exact priority (cTrader -> Capital -> OANDA -> Biquote -> Swissquote)
            with LOCK:
                ct_ok_p = bool(WS_STATUS.get("ctrader") and CTRADER_IS_LIVE)
                ct_q_p = dict(CTRADER_QUOTES.get(sym) or {}) if ct_ok_p else {}
            if ct_q_p and float(ct_q_p.get("mid") or 0.0) > 0:
                return ("ct", float(ct_q_p["mid"]))
            if sym in CAPITAL_EPIC_MAP and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"):
                cp_p = _fetch_capital_quote(sym)
                if cp_p and float(cp_p.get("mid") or 0.0) > 0:
                    return ("cap", float(cp_p["mid"]))
            if ref == "XAUUSD_BBO":
                oa_x = fetch_oanda_spot("XAU_USD")
                if oa_x and oa_x[0] > 0:
                    return ("xau", oa_x[0])
                bq_x = fetch_biquote_quote("XAUUSD")
                if bq_x and float(bq_x.get("mid") or 0.0) > 0:
                    return ("xau", float(bq_x["mid"]))
                sq_x = fetch_swissquote_xau() or fetch_gold_api_xau()
                return ("xau", float(sq_x[0]) if (sq_x and sq_x[0] > 0) else 0.0)
            if ref:
                oanda_inst = OANDA_MAP.get(sym)
                oa_r = fetch_oanda_spot(oanda_inst) if oanda_inst else None
                if oa_r and oa_r[0] > 0:
                    return ("ref", oa_r[0])
                bq_s = BIQUOTE_MAP.get(sym)
                if bq_s:
                    bq_r = fetch_biquote_quote(bq_s)
                    if bq_r and float(bq_r.get("mid") or 0.0) > 0:
                        return ("ref", float(bq_r["mid"]))
            return ("none", 0.0)

        pref_ref_val = 0.0
        with ThreadPoolExecutor(max_workers=2) as ex_c:
            f_ref = ex_c.submit(_pref_ref_quote) if ref else None
            try:
                spot_u, contracts, _ = fetch_yahoo_contracts_fast(under, max_expirations=n_exp)
            except Exception:
                if sym in ("SPX", "SPXW"):
                    under, ref = "SPY", "^GSPC"
                    spot_u, contracts, _ = fetch_yahoo_contracts_fast(under, max_expirations=n_exp)
                else:
                    raise
            if f_ref is not None:
                try:
                    _, pref_ref_val = f_ref.result()
                except Exception:
                    pref_ref_val = 0.0
        mult_default = 100.0

    if not contracts:
        raise RuntimeError(f"No options data for {symbol}")
    for c in contracts:
        c.setdefault("contract_mult", mult_default)

    # Compute EXACT live scale matching OANDA/Exness/Pepperstone cash CFD price (timestamp-matched RTH & persisted!)
    if crypto_proxy_scaled:
        pass
    elif ref == "XAUUSD_BBO":
        qs = {} if IS_CLOUD else fetch_yahoo_quotes([under, "GC=F"])
        live_u, _, _ = _yahoo_eff_quote(qs.get(under))
        if live_u <= 0:
            live_u, _, _ = _yahoo_eff_quote(_fetch_yahoo_v8_quote(under))
        if live_u > 0:
            spot_u = live_u
        ref_x = pref_ref_val if pref_ref_val > 0 else 0.0
        if not (ref_x > 0):
            oa = fetch_oanda_spot("XAU_USD")
            bq_x = fetch_biquote_quote("XAUUSD")
            ref_x = oa[0] if (oa and oa[0] > 0) else (bq_x["mid"] if bq_x else 0.0)
        if not (ref_x > 0):
            sq = fetch_swissquote_xau() or fetch_gold_api_xau()
            ref_x = sq[0] if (sq and sq[0] > 0) else float((qs.get("GC=F") or {}).get("regularMarketPrice") or 0)
        base_scale = _compute_matched_scale(sym, under, "GC=F", ref_x, spot_u, now_t)
    elif ref:
        under_open = _is_market_open_now(under, now_t)[0]
        qs = {} if IS_CLOUD else fetch_yahoo_quotes([ref, under])
        live_u, _, _ = _yahoo_eff_quote(qs.get(under))
        if live_u <= 0:
            live_u, _, _ = _yahoo_eff_quote(_fetch_yahoo_v8_quote(under))
        if live_u > 0:
            spot_u = live_u
        ref_px_live = pref_ref_val if pref_ref_val > 0 else 0.0
        if ref_px_live <= 0:
            bq_s = BIQUOTE_MAP.get(sym)
            if bq_s:
                with LOCK:
                    _bc = _BQ_BARS_CACHE.get((bq_s, "5m")) or _BQ_BARS_CACHE.get((bq_s, "1m"))
                if _bc and _bc[1]:
                    ref_px_live = float(_bc[1][-1]["c"])
        if ref_px_live <= 0:
            ref_px_live = float((qs.get(ref) or {}).get("regularMarketPrice") or 0)
        if ref_px_live <= 0:
            ref_px_live = float((_fetch_yahoo_v8_quote(ref) or {}).get("regularMarketPrice") or 0)
        base_scale = _compute_matched_scale(sym, under, ref, ref_px_live, spot_u, now_t)
        scale_ok = base_scale > 1.5
        if sym in ("USTEC", "NAS100", "US500", "SP500") and scale_ok:
            with LOCK:
                LIVE_RT_RATIO[sym] = (base_scale, time.time())

    has_broken = any(is_broken_iv(c["iv"], c.get("bid"), c.get("ask"), c.get("is_yahoo", True)) for c in contracts[:250])
    with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 3)) as ex_b:
        f_iv = ex_b.submit(fetch_intraday_series, under, sym, spot_u, base_scale, 34, ref, "5m")
        f_sf = ex_b.submit(fetch_intraday_series, under, sym, spot_u, base_scale, 220, ref, "1m")
        f_rv = ex_b.submit(fetch_realized_vol, under, sym) if has_broken else None
        iv_bars, iv_src = f_iv.result()
        sf_bars, _ = f_sf.result()
        rv_fallback = f_rv.result() if f_rv is not None else 0.20

    bundle = {
        "sym": sym,
        "under": under,
        "ref": ref,
        "base_spot_u": spot_u,
        "base_scale": base_scale,
        "contracts": contracts,
        "iv_bars": iv_bars,
        "sf_bars": sf_bars if len(sf_bars) >= 12 else iv_bars,
        "iv_src": iv_src,
        "rv_fallback": rv_fallback,
        "fetched_at": time.time(),
    }
    with LOCK:
        CHAIN_CACHE[key] = bundle
        cap_ch = 2 if IS_CLOUD else 10
        if len(CHAIN_CACHE) > cap_ch:
            for old_k in sorted(CHAIN_CACHE, key=lambda k: float(CHAIN_CACHE[k].get("fetched_at") or 0.0))[:-cap_ch]:
                CHAIN_CACHE.pop(old_k, None)
    return bundle


def trigger_chain_refresh_async(sym: str, dte_key: str) -> None:
    key = f"{sym}|{dte_key}"
    with LOCK:
        if key in CHAIN_REFRESHING:
            return
        CHAIN_REFRESHING.add(key)

    def _worker():
        try:
            load_chain_bundle(sym, dte_key, force=True)
        except Exception:
            pass
        finally:
            with LOCK:
                CHAIN_REFRESHING.discard(key)

    threading.Thread(target=_worker, daemon=True).start()


def build_gex_levels(
    S: float,
    scale: float,
    spot_disp: float,
    strikes: list[float],
    by_k: dict[float, dict],
    net: dict[float, float],
    call_wall: float,
    put_wall: float,
    flip: float,
    em: float,
    net_total: float,
) -> list[dict]:
    """Classify up to 20 Pure-Gamma GEX levels per asset (zero Vanna/Delta/Charm)."""
    if not strikes:
        return []
    sc = lambda v: round(v * scale, 2)
    max_abs = max((abs(net[k]) for k in strikes), default=1.0) or 1.0
    em_disp = round(em * scale, 2)
    items: list[dict] = []
    used_k: set[float] = set()

    def make_item(
        code: str,
        name: str,
        category: str,
        tier: str,
        price: float,
        net_v: float,
        call_v: float,
        put_v: float,
        role: str,
        strength_override: int | None = None,
    ) -> dict:
        p = round(price, 2)
        dp = round(p - spot_disp, 2)
        pct = round((p - spot_disp) / max(spot_disp, 1e-6) * 100.0, 2)
        if strength_override is not None:
            st = strength_override
        else:
            st = int(min(100, max(5, round(abs(net_v) / max_abs * 100.0))))
        return {
            "code": code,
            "name": name,
            "category": category,
            "tier": tier,
            "price": p,
            "net": net_v,
            "call": call_v,
            "put": put_v,
            "dist_pts": dp,
            "dist_pct": pct,
            "strength": st,
            "testing": abs(pct) <= 0.15,
            "role": role,
        }

    # 1. CORE WALLS & EQUILIBRIUM (5 levels)
    cw_v = by_k[call_wall]
    items.append(make_item(
        "CW", "CALL WALL", "core", "CORE", sc(call_wall),
        net[call_wall], cw_v["call"], cw_v["put"],
        "Trần kháng cự +GEX mạnh nhất — Dealer bán ghìm đà tăng",
    ))
    used_k.add(call_wall)

    pw_v = by_k[put_wall]
    items.append(make_item(
        "PW", "PUT WALL", "core", "CORE", sc(put_wall),
        net[put_wall], pw_v["call"], pw_v["put"],
        "Sàn hỗ trợ -GEX sâu nhất — Giữ thì bật mạnh, thủng sẽ tăng tốc bán",
    ))
    used_k.add(put_wall)

    items.append(make_item(
        "ZG", "ZERO GAMMA", "core", "CORE", sc(flip),
        net_total, 0.0, 0.0,
        "Ranh giới cân bằng Gamma — Trên là +GEX nén biên, dưới là -GEX mở biên",
        strength_override=85,
    ))

    pos_all = sorted([k for k in strikes if net[k] > 0], key=lambda k: net[k], reverse=True)
    if pos_all:
        top_pos = pos_all[0]
        alt_pos = [k for k in pos_all if k not in used_k]
        if alt_pos and net[alt_pos[0]] >= 0.5 * net[top_pos]:
            abs_k = alt_pos[0]
            abs_note = ""
        elif top_pos == call_wall:
            abs_k = top_pos
            abs_note = " (trùng Call Wall)"
        else:
            abs_k = top_pos
            abs_note = ""
        ab_v = by_k[abs_k]
        items.append(make_item(
            "ABS", "ABSORPTION PEAK", "core", "CORE", sc(abs_k),
            net[abs_k], ab_v["call"], ab_v["put"],
            f"Đỉnh hấp thụ dòng lệnh +GEX lớn nhất — Nam châm hút và giữ giá{abs_note}",
        ))
        used_k.add(abs_k)

    near_pin = [k for k in strikes if abs(k - S) / max(S, 1e-6) <= 0.015]
    if len(near_pin) < 3:
        near_pin = sorted(strikes, key=lambda k: abs(k - S))[:5]
    pin_pos_unused = [k for k in near_pin if k not in used_k and abs(k - S) / max(S, 1e-6) <= 0.01 and net[k] > 0]
    pin_pos_any = [k for k in near_pin if net[k] > 0]
    pin_unused = [k for k in near_pin if k not in used_k and abs(k - S) / max(S, 1e-6) <= 0.01]
    if pin_pos_unused:
        pin_k = max(pin_pos_unused, key=lambda k: net[k])
    elif pin_pos_any:
        pin_k = max(pin_pos_any, key=lambda k: net[k])
    elif pin_unused:
        pin_k = max(pin_unused, key=lambda k: abs(net[k]))
    else:
        pin_k = max(near_pin, key=lambda k: abs(net[k]))
    pn_v = by_k[pin_k]
    pin_note = " (trùng Wall)" if pin_k in (call_wall, put_wall) else ""
    pin_desc = (
        f"Điểm ghim giá +GEX gần Spot nhất — Hút giá đi ngang quanh vùng đáo hạn{pin_note}"
        if net[pin_k] > 0
        else f"Vùng nhạy cảm gần Spot (-GEX, không ghim giá){pin_note}"
    )
    items.append(make_item(
        "PIN", "GAMMA PIN", "core", "CORE", sc(pin_k),
        net[pin_k], pn_v["call"], pn_v["put"],
        pin_desc,
    ))
    used_k.add(pin_k)

    # 2. +GEX RESISTANCE / ABSORPTION LADDER (up to 6 strikes)
    win_6 = [k for k in strikes if S * 0.94 <= k <= S * 1.06]
    win_15 = [k for k in strikes if S * 0.85 <= k <= S * 1.15] or strikes
    pos_cands = [k for k in win_6 if k not in used_k and net[k] > 0]
    if len(pos_cands) < 6:
        pos_cands = [k for k in win_15 if k not in used_k and net[k] > 0]
    pos_pick = sorted(pos_cands, key=lambda k: net[k], reverse=True)[:6]
    for idx, k in enumerate(pos_pick, start=1):
        kv = by_k[k]
        tier = "MAJOR" if net[k] >= 0.25 * max_abs else "MINOR"
        role = (
            "Kháng cự / vùng hấp thụ +GEX mạnh (Major)"
            if tier == "MAJOR"
            else "Vùng +GEX phụ (Minor)"
        )
        items.append(make_item(f"CR{idx}", f"+GEX RESIST {idx}", "positive", tier, sc(k), net[k], kv["call"], kv["put"], role))
        used_k.add(k)

    # 3. -GEX SUPPORT / ACCELERATION LADDER (VT + up to 4 strikes)
    neg_all = [k for k in strikes if net[k] < 0]
    neg_unused_for_vt = [k for k in neg_all if k not in used_k]
    vt_pool = neg_unused_for_vt or neg_all
    if vt_pool:
        vt_k = min(vt_pool, key=lambda k: abs(k - flip))
        vv = by_k[vt_k]
        vt_note = " (trùng Put Wall)" if vt_k == put_wall else ""
        items.append(make_item(
            "VT", "VOLATILITY TRIGGER", "negative", "MAJOR", sc(vt_k),
            net[vt_k], vv["call"], vv["put"],
            f"Điểm kích hoạt biến động -GEX gần Zero Gamma — Phá qua dễ mở rộng sóng{vt_note}",
        ))
        used_k.add(vt_k)

    neg_cands = [k for k in win_6 if k not in used_k and net[k] < 0]
    if len(neg_cands) < 4:
        neg_cands = [k for k in win_15 if k not in used_k and net[k] < 0]
    neg_pick = sorted(neg_cands, key=lambda k: abs(net[k]), reverse=True)[:4]
    for idx, k in enumerate(neg_pick, start=1):
        kv = by_k[k]
        tier = "MAJOR" if abs(net[k]) >= 0.25 * max_abs else "MINOR"
        role = (
            "Hỗ trợ / nam châm -GEX mạnh (Major)"
            if tier == "MAJOR"
            else "Vùng -GEX phụ (Minor)"
        )
        items.append(make_item(f"PS{idx}", f"-GEX SUPPORT {idx}", "negative", tier, sc(k), net[k], kv["call"], kv["put"], role))
        used_k.add(k)

    # 4. IMPLIED GAMMA RANGE BOUNDS (4 levels)
    items.append(make_item("1DMAX", "1D IMPLIED MAX (+1σ)", "range", "MAJOR", spot_disp + em_disp, 0.0, 0.0, 0.0, "Biên trên kỳ vọng 1σ theo ATM IV trong phiên", 75))
    items.append(make_item("05HI", "HALF MOVE HIGH (+0.5σ)", "range", "MINOR", spot_disp + 0.5 * em_disp, 0.0, 0.0, 0.0, "Mốc mở rộng nửa biên trên (+0.5σ)", 45))
    items.append(make_item("05LO", "HALF MOVE LOW (-0.5σ)", "range", "MINOR", spot_disp - 0.5 * em_disp, 0.0, 0.0, 0.0, "Mốc mở rộng nửa biên dưới (-0.5σ)", 45))
    items.append(make_item("1DMIN", "1D IMPLIED MIN (-1σ)", "range", "MAJOR", spot_disp - em_disp, 0.0, 0.0, 0.0, "Biên dưới kỳ vọng 1σ theo ATM IV trong phiên", 75))

    # Backfill up to 20 from remaining active real strikes if heavily one-sided
    if len(items) < 20:
        back_pool = sorted(
            [k for k in strikes if k not in used_k and S * 0.90 <= k <= S * 1.10],
            key=lambda k: abs(net[k]),
            reverse=True,
        )
        cr_n = len([x for x in items if x["category"] == "positive"])
        ps_n = len([x for x in items if x["category"] == "negative" and x["code"].startswith("PS")])
        for k in back_pool:
            if len(items) >= 20:
                break
            kv = by_k[k]
            tier = "MAJOR" if abs(net[k]) >= 0.25 * max_abs else "MINOR"
            if net[k] >= 0:
                cr_n += 1
                items.append(make_item(f"CR{cr_n}", f"+GEX RESIST {cr_n}", "positive", tier, sc(k), net[k], kv["call"], kv["put"], "Vùng +GEX bổ sung (tự động từ options chain)"))
            else:
                ps_n += 1
                items.append(make_item(f"PS{ps_n}", f"-GEX SUPPORT {ps_n}", "negative", tier, sc(k), net[k], kv["call"], kv["put"], "Vùng -GEX bổ sung (tự động từ options chain)"))
            used_k.add(k)

    return items


def compute_intraday_flow(
    sel: list[dict],
    S: float,
    scale: float,
    eff_t,
    eff_iv,
    by_k: dict[float, dict],
) -> dict:
    """Pure-Gamma Intraday ΔGEX Flow weighted strictly by contract volume (zero Vanna/Delta/Charm)."""
    sc = lambda v: round(v * scale, 2)
    flow_k: dict[float, dict] = {}
    call_flow = 0.0
    put_flow = 0.0
    total_vol = 0
    for c in sel:
        vol = float(c.get("volume") or 0.0)
        if vol <= 0:
            continue
        k = c["strike"]
        if not (S * 0.94 <= k <= S * 1.06):
            continue
        gv = gamma(S, k, eff_t(c), eff_iv(c)) * vol * c["contract_mult"] * S * S * 0.01
        d = flow_k.setdefault(k, {"vol_call": 0.0, "vol_put": 0.0, "vol_cnt": 0})
        d["vol_cnt"] += int(vol)
        total_vol += int(vol)
        if c["side"] == "C":
            d["vol_call"] += gv
            call_flow += gv
        else:
            d["vol_put"] -= gv
            put_flow -= gv
    net_flow = call_flow + put_flow
    tot_abs = call_flow + abs(put_flow)
    ratio = round(call_flow / max(abs(put_flow), 1.0), 2)
    if tot_abs <= 0:
        bias = "NO VOLUME"
    elif net_flow > 0.15 * tot_abs:
        bias = "BULLISH FLOW"
    elif net_flow < -0.15 * tot_abs:
        bias = "BEARISH FLOW"
    else:
        bias = "BALANCED"

    rows = []
    for k, v in flow_k.items():
        v_net = v["vol_call"] + v["vol_put"]
        oi_obj = by_k.get(k) or {"call": 0.0, "put": 0.0}
        oi_net = oi_obj["call"] + oi_obj["put"]
        if abs(oi_net) > 0 and ((v_net > 0 and oi_net > 0) or (v_net < 0 and oi_net < 0)):
            tag = "WALL REINFORCED"
        elif abs(oi_net) > 0 and ((v_net > 0 and oi_net < 0) or (v_net < 0 and oi_net > 0)):
            tag = "FLOW SHIFT"
        else:
            tag = "NEW CALL BUILD" if v_net >= 0 else "NEW PUT BUILD"
        rows.append({
            "k": sc(k),
            "vol_call": v["vol_call"],
            "vol_put": v["vol_put"],
            "vol_net": v_net,
            "oi_net": oi_net,
            "vol_cnt": v["vol_cnt"],
            "tag": tag,
        })
    top = sorted(rows, key=lambda r: abs(r["vol_net"]), reverse=True)[:12]
    return {
        "call_flow": call_flow,
        "put_flow": put_flow,
        "net_flow": net_flow,
        "total_vol": total_vol,
        "flow_ratio": ratio,
        "bias": bias,
        "top_strikes": top,
    }


def detect_auction_events(iv_bars: list[dict], gex_levels: list[dict], spot_disp: float) -> dict:
    """Detect real 5m OHLC SWEEP / HOLD / BREAK auction events against key Pure-Gamma walls."""
    key_codes = ("CW", "PW", "ZG", "ABS", "PIN", "VT")
    walls = [lv for lv in gex_levels if lv["code"] in key_codes and lv["price"] > 0]
    if not iv_bars or not walls:
        return {"events": [], "latest": None, "active_state": "THEO DÕI (chờ nến M5)"}

    n = len(iv_bars)
    start_idx = max(1, n - 14)
    best_per_key: dict[tuple[int, str], dict] = {}
    prio = {"SWEEP": 3, "BREAK": 2, "HOLD": 1}

    def put_ev(ev: dict) -> None:
        key = (ev["bar_idx"], ev["code"])
        cur = best_per_key.get(key)
        if not cur or prio[ev["kind"]] > prio[cur["kind"]]:
            best_per_key[key] = ev

    for lv in walls:
        p = float(lv["price"])
        code = lv["code"]
        name = lv["name"]
        for i in range(start_idx, n):
            b = iv_bars[i]
            prev_c = float(iv_bars[i - 1].get("close", iv_bars[i - 1]["spot"]))
            op = float(b.get("open", b["spot"]))
            hi = float(b.get("high", b["spot"]))
            lo = float(b.get("low", b["spot"]))
            cl = float(b.get("close", b["spot"]))
            lbl = dt.datetime.fromtimestamp(b["ts"], dt.timezone.utc).strftime("%H:%M")

            # SWEEP (A+ liquidity grab & reclaim)
            if hi > p * 1.00025 and cl < p and op <= p * 1.0005:
                put_ev({
                    "kind": "SWEEP", "dir": "BEAR", "grade": "A+", "code": code, "name": name,
                    "price": round(p, 2), "bar_idx": i, "time": lbl,
                    "summary_vi": f"Quét râu trên {name} ({p:,.2f}) rồi đóng cửa ngược xuống ({cl:,.2f}) lúc {lbl} UTC — tín hiệu từ chối bán A+.",
                })
            elif lo < p * 0.99975 and cl > p and op >= p * 0.9995:
                put_ev({
                    "kind": "SWEEP", "dir": "BULL", "grade": "A+", "code": code, "name": name,
                    "price": round(p, 2), "bar_idx": i, "time": lbl,
                    "summary_vi": f"Quét râu dưới {name} ({p:,.2f}) rồi rút chân đóng trên ({cl:,.2f}) lúc {lbl} UTC — tín hiệu hấp thụ mua A+.",
                })

            # BREAK (A momentum expansion)
            elif prev_c <= p and cl > p * 1.0007:
                put_ev({
                    "kind": "BREAK", "dir": "BULL", "grade": "A", "code": code, "name": name,
                    "price": round(p, 2), "bar_idx": i, "time": lbl,
                    "summary_vi": f"Phá vỡ tăng dứt khoát qua {name} ({p:,.2f}) lên {cl:,.2f} lúc {lbl} UTC — mở rộng biên tăng.",
                })
            elif prev_c >= p and cl < p * 0.9993:
                put_ev({
                    "kind": "BREAK", "dir": "BEAR", "grade": "A", "code": code, "name": name,
                    "price": round(p, 2), "bar_idx": i, "time": lbl,
                    "summary_vi": f"Phá thủng giảm qua {name} ({p:,.2f}) xuống {cl:,.2f} lúc {lbl} UTC — kích hoạt đà bán.",
                })

        # HOLD (A multi-bar defense in last 4 bars)
        if n >= 4:
            tail = iv_bars[-4:]
            touches = []
            closes_above = 0
            closes_below = 0
            for idx_off, b in enumerate(tail):
                hi = float(b.get("high", b["spot"]))
                lo = float(b.get("low", b["spot"]))
                cl = float(b.get("close", b["spot"]))
                if abs(hi - p) / p <= 0.0016 or abs(lo - p) / p <= 0.0016:
                    touches.append(n - 4 + idx_off)
                if cl >= p * 0.9995:
                    closes_above += 1
                if cl <= p * 1.0005:
                    closes_below += 1
            if len(touches) >= 2 and (closes_above == 4 or closes_below == 4):
                last_b = iv_bars[-1]
                lbl = dt.datetime.fromtimestamp(last_b["ts"], dt.timezone.utc).strftime("%H:%M")
                side_dir = "BULL" if closes_above == 4 else "BEAR"
                put_ev({
                    "kind": "HOLD", "dir": side_dir, "grade": "A", "code": code, "name": name,
                    "price": round(p, 2), "bar_idx": n - 1, "time": lbl,
                    "summary_vi": f"Giữ vững {name} ({p:,.2f}) qua {len(touches)} lần test gần nhất (đóng nến bên {'trên' if side_dir == 'BULL' else 'dưới'}).",
                })

    events = sorted(best_per_key.values(), key=lambda e: (e["bar_idx"], prio[e["kind"]]), reverse=True)[:8]
    latest = events[0] if events else None
    if latest:
        sym_map = {"SWEEP": "SWEEP ★", "BREAK": "BREAK ⚡", "HOLD": "HOLD ✓"}
        active_state = f"{sym_map[latest['kind']]} tại {latest['code']} {latest['price']:,.2f}"
    else:
        nearest = min(walls, key=lambda w: abs(w["price"] - spot_disp))
        if abs(nearest["dist_pct"]) <= 0.18:
            active_state = f"TESTING {nearest['code']} {nearest['price']:,.2f}"
        else:
            active_state = f"THEO DÕI (gần {nearest['code']} {nearest['price']:,.2f})"
    return {"events": events, "latest": latest, "active_state": active_state}


def build_trade_planner(
    sym: str,
    spot: float,
    net_total: float,
    call_total: float,
    put_total: float,
    cw: float,
    pw: float,
    flip: float,
    em: float,
    iv_pct: float,
    iv_source: str,
    gex_levels: list[dict],
    intraday_flow: dict,
    auction: dict,
    iv_bars: list[dict],
    surface_levels: dict | None = None,
    feed_label: str = "",
    flip_exists: bool = True,
) -> dict:
    """TrueVision-style Vietnamese quantitative intraday plan + 4 Pure-Gamma setups."""
    def _usd(v: float) -> str:
        a = abs(v)
        s = "-" if v < 0 else ""
        if a >= 1e9:
            return f"{s}${a / 1e9:.2f}B"
        if a >= 1e6:
            return f"{s}${a / 1e6:.2f}M"
        if a >= 1e3:
            return f"{s}${a / 1e3:.0f}K"
        return f"{s}${a:.0f}"

    def _px(v: float) -> str:
        return f"{v:,.1f}" if abs(v) >= 1000 else f"{v:,.2f}"

    lv_map = {x["code"]: x for x in gex_levels}
    abs_lv = lv_map.get("ABS") or lv_map.get("CW") or {"price": cw, "net": 0.0, "name": "ABSORPTION PEAK"}
    pin_lv = lv_map.get("PIN") or {"price": (cw + pw) * 0.5, "net": 0.0, "name": "GAMMA PIN"}
    vt_lv = lv_map.get("VT") or {"price": flip - em * 0.2, "net": 0.0, "name": "VOLATILITY TRIGGER"}
    cr1_lv = lv_map.get("CR1") or {"price": cw, "net": 0.0, "name": "+GEX RESIST 1"}
    ps1_lv = lv_map.get("PS1") or {"price": pw, "net": 0.0, "name": "-GEX SUPPORT 1"}
    dmax = spot + em
    dmin = spot - em
    hi05 = spot + 0.5 * em
    lo05 = spot - 0.5 * em

    is_neg = (net_total < 0) or (flip_exists and spot < flip)
    regime_txt = "Negative Gamma (-GEX)" if is_neg else "Positive Gamma (+GEX)"
    cp_ratio = call_total / max(abs(put_total), 1.0)
    flip_dist = spot - flip
    flip_pct = flip_dist / max(spot, 1e-6) * 100.0
    corridor = abs(cw - pw)

    bar_hi = max((float(b.get("high", b["spot"])) for b in iv_bars), default=spot)
    bar_lo = min((float(b.get("low", b["spot"])) for b in iv_bars), default=spot)
    rng_pos = (spot - bar_lo) / max(bar_hi - bar_lo, 1e-6) * 100.0

    # Prose 1: Market Structure
    structure_prose = (
        f"{sym} đang vận động ở mức {_px(spot)} trong trạng thái {regime_txt} "
        f"(Net GEX {_usd(net_total)} | Call {_usd(call_total)} vs Put {_usd(put_total)} | tỷ lệ Call/Put {cp_ratio:.2f}x). "
        f"Spot đang nằm {'trên' if flip_dist >= 0 else 'dưới'} mốc Zero Gamma {_px(flip)} khoảng {abs(flip_dist):,.2f} điểm ({flip_pct:+.2f}%), "
        f"cho thấy {'phe dealer có xu hướng bán cản nhịp tăng và hấp thụ nhịp giảm (biên dao động bị nén)' if not is_neg else 'dealer phải hedge thuận chiều nên biên độ dễ mở rộng mạnh khi phá mốc cản'}. "
        f"Hành lang tường chính từ Put Wall {_px(pw)} tới Call Wall {_px(cw)} rộng {corridor:,.2f} điểm; "
        f"so với biên độ nến M5 gần nhất ({_px(bar_lo)} – {_px(bar_hi)}), giá hiện nằm ở vùng {rng_pos:.0f}% từ đáy lên đỉnh."
    )

    # Detect real level confluences (within 0.20%)
    confs = []
    for i in range(len(gex_levels)):
        for j in range(i + 1, len(gex_levels)):
            a, b = gex_levels[i], gex_levels[j]
            if a["price"] > 0 and abs(a["price"] - b["price"]) / a["price"] <= 0.002:
                confs.append(f"{a['code']}+{b['code']} (~{_px((a['price'] + b['price']) * 0.5)})")
    conf_txt = ", ".join(confs[:3]) if confs else "các tường phân bố tách biệt — ưu tiên đánh tại từng mốc Core riêng lẻ"

    # Prose 2: Quantitative Estimation & Flow
    top_f = (intraday_flow.get("top_strikes") or [None])[0]
    top_f_txt = (
        f"dòng tiền Volume tập trung mạnh nhất tại strike {_px(top_f['k'])} ({_usd(top_f['vol_net'])}, {top_f['tag']})"
        if top_f
        else "chưa có dòng Volume đột biến trong phiên"
    )
    quant_prose = (
        f"Ước lượng biến động 1σ theo ATM IV {iv_pct:.2f}% ({iv_source}): Expected Move ±{_px(em)} "
        f"(dải kỳ vọng 68% từ {_px(dmin)} đến {_px(dmax)}; vùng 0.5σ ở {_px(lo05)} – {_px(hi05)}). "
        f"Đo lường Intraday ΔGEX Flow ({intraday_flow['total_vol']:,} hợp đồng) ghi nhận Net Flow {_usd(intraday_flow['net_flow'])} "
        f"(Call {_usd(intraday_flow['call_flow'])} | Put {_usd(intraday_flow['put_flow'])}, trạng thái {intraday_flow['bias']}); {top_f_txt}. "
        f"Hội tụ kỹ thuật thuần Gamma đáng chú ý: {conf_txt}."
    )

    # Prose 3: Live Auction Detector Reading
    latest_ev = auction.get("latest")
    if latest_ev:
        auction_prose = (
            f"Trạng thái đấu giá M5 mới nhất: {auction['active_state']}. "
            f"{latest_ev['summary_vi']} "
            f"Ưu tiên khớp lệnh khi nến M5 xác nhận đúng chiều sự kiện (SWEEP ★ hoặc HOLD ✓ cho điểm vào đảo chiều rủi ro thấp; "
            f"BREAK ⚡ chỉ đi theo sóng phá vỡ và tránh bắt dao rơi)."
        )
    else:
        near_wall = min(
            [lv for lv in gex_levels if lv["code"] in ("CW", "PW", "ZG", "ABS", "PIN", "VT")],
            key=lambda w: abs(w["price"] - spot),
            default={"code": "ZG", "price": flip, "dist_pct": 0.0},
        )
        auction_prose = (
            f"Chưa ghi nhận tín hiệu SWEEP/BREAK rõ ràng ở 14 nến M5 vừa qua ({auction['active_state']}). "
            f"Tường gần Spot nhất lúc này là {near_wall['code']} {_px(near_wall['price'])} (cách {near_wall['dist_pct']:+.2f}%). "
            f"Tuyệt đối không đặt limit mù giữa khoảng trống — chờ giá chạm tường và đóng nến M5 xác nhận rút râu hoặc giữ vùng."
        )

    step = max(em * 0.14, spot * 0.0018, 0.5)

    def make_setup(
        sid: int,
        title: str,
        direction: str,
        grade: str,
        e_lo: float,
        e_hi: float,
        sl: float,
        tp1: float,
        tp2: float,
        trigger_vi: str,
        reasoning_vi: str,
        invalidation_vi: str,
    ) -> dict:
        lo_e, hi_e = min(e_lo, e_hi), max(e_lo, e_hi)
        if direction == "LONG":
            if sl >= lo_e:
                sl = lo_e - step
            if tp1 <= hi_e:
                tp1 = hi_e + step * 1.4
            if tp2 <= tp1:
                tp2 = tp1 + step * 1.5
            mid = (lo_e + hi_e) * 0.5
            risk = max(mid - sl, spot * 0.0005)
            rr1 = (tp1 - mid) / risk
            rr2 = (tp2 - mid) / risk
            invalidated = spot <= sl
        else:
            if sl <= hi_e:
                sl = hi_e + step
            if tp1 >= lo_e:
                tp1 = lo_e - step * 1.4
            if tp2 >= tp1:
                tp2 = tp1 - step * 1.5
            mid = (lo_e + hi_e) * 0.5
            risk = max(sl - mid, spot * 0.0005)
            rr1 = (mid - tp1) / risk
            rr2 = (mid - tp2) / risk
            invalidated = spot >= sl

        active = (not invalidated) and (lo_e * 0.9985 <= spot <= hi_e * 1.0015)
        status = "INVALIDATED" if invalidated else ("ACTIVE" if active else "STANDBY")
        return {
            "id": sid,
            "title": title,
            "direction": direction,
            "grade": grade,
            "status": status,
            "entry_lo": round(lo_e, 2),
            "entry_hi": round(hi_e, 2),
            "sl": round(sl, 2),
            "tp1": round(tp1, 2),
            "tp2": round(tp2, 2),
            "rr_tp1": f"1:{rr1:.1f}",
            "rr_tp2": f"1:{rr2:.1f}",
            "trigger_vi": trigger_vi,
            "reasoning_vi": reasoning_vi,
            "invalidation_vi": invalidation_vi,
        }

    if is_neg:
        # Negative Gamma regime playbook
        s1_e = min(cw, max(flip, spot + step * 0.4))
        s1_tp1 = min(pin_lv["price"], vt_lv["price"]) if min(pin_lv["price"], vt_lv["price"]) < s1_e else s1_e - step * 1.6
        setups = [
            make_setup(
                1,
                "SHORT Thuận -GEX · Từ Chối Trần Kháng Cự",
                "SHORT",
                "A+",
                s1_e - step * 0.3,
                s1_e + step * 0.25,
                s1_e + step * 1.1,
                s1_tp1,
                pw,
                f"Nến M5 quét râu trên vùng {_px(s1_e)} rồi đóng ngược xuống (SWEEP ★) hoặc gãy dứt khoát dưới VT {_px(vt_lv['price'])}.",
                f"Thị trường đang ở {regime_txt} (Net GEX {_usd(net_total)}), lực bán từ các vị thế Put ({_usd(put_total)}) chiếm ưu thế. "
                f"Khi giá test vùng cản trên {_px(s1_e)} mà không vượt được, dealer buộc phải hedge bán thuận đà đẩy giá về nam châm Gamma Pin {_px(pin_lv['price'])} và sàn Put Wall {_px(pw)}. "
                f"Dòng Intraday ΔGEX hiện là {intraday_flow['bias']} ({_usd(intraday_flow['net_flow'])}).",
                f"Đóng cửa nến M5 dứt khoát trên {_px(s1_e + step * 1.1)} xác nhận lực mua hấp thụ hết tường bán.",
            ),
            make_setup(
                2,
                "LONG Bắt Đáy Phản Hồi tại Put Wall",
                "LONG",
                "A",
                pw - step * 0.2,
                pw + step * 0.35,
                min(pw, dmin) - step * 0.9,
                max(pin_lv["price"], pw + step * 1.5),
                max(vt_lv["price"], flip, pw + step * 3.0),
                f"Giá quét xuống dưới Put Wall {_px(pw)} (gần biên 1DMIN {_px(dmin)}) rồi nến M5 rút chân đóng ngược lên trên {_px(pw)} (SWEEP ★ / HOLD ✓).",
                f"Put Wall {_px(pw)} ({_usd(lv_map.get('PW', {}).get('net', 0.0))}) là tường phòng thủ -GEX sâu nhất của ngày. "
                f"Nếu xuất hiện pha quét thanh khoản nhanh và giữ được mốc này, áp lực chốt lời Put sẽ kích hoạt nhịp bật hồi kỹ thuật (short-covering bounce) hướng thẳng về Gamma Pin {_px(pin_lv['price'])} và Volatility Trigger {_px(vt_lv['price'])}.",
                f"Nến M5 đóng cửa thủng sâu dưới {_px(min(pw, dmin) - step * 0.9)} mở ra pha xả mở biên — cắt lỗ ngay, không gồng.",
            ),
            make_setup(
                3,
                "SHORT Phá Vỡ Ngã Ba Zero Gamma / VT",
                "SHORT",
                "A",
                vt_lv["price"] - step * 0.25,
                vt_lv["price"] + step * 0.2,
                vt_lv["price"] + step * 1.0,
                ps1_lv["price"],
                pw,
                f"Giá hồi yếu quanh ngã ba ZG {_px(flip)} / ABS {_px(abs_lv['price'])} rồi đóng M5 thủng dưới VT {_px(vt_lv['price'])} (BREAK ⚡).",
                f"Volatility Trigger {_px(vt_lv['price'])} ({_usd(vt_lv['net'])}) là chốt chặn biến động ngay sát Zero Gamma {_px(flip)}. "
                f"Trong môi trường -GEX, mỗi lần mất mốc VT thường kích hoạt gia tốc trượt giá hướng về -GEX Support 1 ({_px(ps1_lv['price'])}) và kiểm tra lại đáy Put Wall {_px(pw)}.",
                f"Giá lấy lại và đóng cửa M5 trên {_px(vt_lv['price'] + step * 1.0)} hủy kịch bản trượt giá.",
            ),
            make_setup(
                4,
                "LONG Đảo Chiều Khi Giành Lại Zero Gamma",
                "LONG",
                "A",
                max(flip, abs_lv["price"]) - step * 0.25,
                max(flip, abs_lv["price"]) + step * 0.35,
                max(flip, abs_lv["price"]) - step * 1.05,
                max(hi05, cr1_lv["price"]),
                max(dmax, cw),
                f"Nến M5 đóng vượt dứt khoát vùng ZG {_px(flip)} & ABS {_px(abs_lv['price'])}, sau đó retest giữ vững bên trên (BREAK ⚡ + HOLD ✓).",
                f"Đây là kèo đảo chiều loại trừ Kèo 1 & Kèo 3. Nếu phe mua giành lại được vùng cân bằng Zero Gamma {_px(flip)} và đỉnh hấp thụ {_px(abs_lv['price'])} ({_usd(abs_lv['net'])}), "
                f"trạng thái thị trường chuyển sang +GEX giúp đỡ giá đi lên vùng 0.5σ ({_px(hi05)}), kháng cự CR1 ({_px(cr1_lv['price'])}) và mục tiêu Call Wall {_px(cw)}.",
                f"Giá tụt trở lại đóng nến M5 dưới {_px(max(flip, abs_lv['price']) - step * 1.05)} — quay về kịch bản giảm.",
            ),
        ]
    else:
        # Positive Gamma regime playbook
        s1_lo = min(pin_lv["price"], flip) if abs(pin_lv["price"] - spot) <= em else spot - step * 0.6
        s2_lo = cw - step * 0.3
        s2_hi = min(max(cw, dmax) + step * 0.15, cw + step * 0.6)
        setups = [
            make_setup(
                1,
                "LONG Thuận +GEX · Hấp Thụ Nhịp Chỉnh",
                "LONG",
                "A+",
                s1_lo - step * 0.25,
                s1_lo + step * 0.35,
                min(flip, s1_lo) - step * 0.9,
                max(abs_lv["price"], s1_lo + step * 1.6),
                cw,
                f"Giá điều chỉnh về vùng {_px(s1_lo)} (quanh PIN {_px(pin_lv['price'])} / ZG {_px(flip)}) xuất hiện râu dưới rút chân (SWEEP ★ hoặc HOLD ✓).",
                f"Thị trường đang ở {regime_txt} (Net GEX {_usd(net_total)}), dealer mua đỡ mỗi khi giá lùi sâu nên biên dao động ưu tiên phục hồi về trung tâm. "
                f"Mua theo lực hấp thụ thuận chiều +GEX mang lại tỷ lệ R:R tối ưu lên đỉnh hấp thụ {_px(abs_lv['price'])} và trần Call Wall {_px(cw)}. "
                f"Intraday ΔGEX Flow hiện: {intraday_flow['bias']} ({_usd(intraday_flow['net_flow'])}).",
                f"Đóng cửa nến M5 thủng sâu xuống dưới {_px(min(flip, s1_lo) - step * 0.9)} làm mất nền +GEX.",
            ),
            make_setup(
                2,
                "SHORT Phản Kháng tại Trần Call Wall",
                "SHORT",
                "A+",
                s2_lo,
                s2_hi,
                s2_hi + step * 0.85,
                min(pin_lv["price"], s2_lo - step * 1.6),
                max(flip, pw),
                f"Giá rướn chạm Call Wall {_px(cw)} (gần biên 1DMAX {_px(dmax)}) rồi đóng M5 rút đầu giảm lại (SWEEP ★).",
                f"Call Wall {_px(cw)} ({_usd(lv_map.get('CW', {}).get('net', 0.0))}) là tường chặn +GEX mạnh nhất ngày. "
                f"Dealer chủ động bán phòng hộ khi giá tiến sát trần này, khiến các cú break giả dễ quay đầu hồi quy về Gamma Pin {_px(pin_lv['price'])} và Zero Gamma {_px(flip)}.",
                f"Nến M5 đóng cửa và giữ vững trên {_px(s2_hi + step * 0.85)} — dừng lỗ, không chặn tàu tăng.",
            ),
            make_setup(
                3,
                "LONG Quét Đáy Phục Hồi tại Put Wall",
                "LONG",
                "A",
                pw - step * 0.2,
                pw + step * 0.35,
                min(pw, dmin) - step * 0.9,
                max(vt_lv["price"], pw + step * 1.6),
                max(pin_lv["price"], flip),
                f"Cú đạp nhanh quét râu dưới Put Wall {_px(pw)} rồi rút chân đóng trên (SWEEP ★).",
                f"Trong ngày +GEX, các nhịp xuyên thủng xuống sát Put Wall {_px(pw)} ({_usd(lv_map.get('PW', {}).get('net', 0.0))}) và biên dưới 1DMIN {_px(dmin)} "
                f"thường bị hấp thụ nhanh do dealer cân bằng lại vị thế, mở ra nhịp quay về cân bằng tại {_px(pin_lv['price'])}.",
                f"Đóng cửa M5 dưới {_px(min(pw, dmin) - step * 0.9)} cho thấy lực bán vượt quá vùng phòng thủ.",
            ),
            make_setup(
                4,
                "SHORT Chuyển Regime Khi Thủng Zero Gamma",
                "SHORT",
                "A",
                flip - step * 0.25,
                flip + step * 0.2,
                flip + step * 0.95,
                min(ps1_lv["price"], vt_lv["price"]),
                pw,
                f"Nến M5 phá thủng dứt khoát Zero Gamma {_px(flip)} (BREAK ⚡) và không lấy lại được ở nhịp retest.",
                f"Nếu giá đánh mất Zero Gamma {_px(flip)}, thị trường lập tức rời vùng ổn định +GEX sang vùng trượt giá -GEX. "
                f"Khi đó lực hedge đảo chiều từ đỡ giá sang bán đuổi, kéo mục tiêu xuống hỗ trợ {_px(ps1_lv['price'])} và Put Wall {_px(pw)}.",
                f"Giá đóng nến M5 ngược lên trên {_px(flip + step * 0.95)} xác nhận cú phá giả.",
            ),
        ]

    # TrueVision-style session metadata, 6 KPI cards, 1. Snapshot & Tape, 2. Bản đồ level
    now_vn = dt.datetime.now(dt.timezone(dt.timedelta(hours=7)))
    now_utc = dt.datetime.now(dt.timezone.utc)
    now_ny = _ny_dt(now_utc.timestamp())
    wd_map = ["Thứ Hai", "Thứ Ba", "Thứ Tư", "Thứ Năm", "Thứ Sáu", "Thứ Bảy", "Chủ Nhật"]
    wd_vn = wd_map[now_vn.weekday()]
    mkt_open_pl, mkt_lbl_pl = _is_market_open_now(sym, now_utc.timestamp())
    hol_pl = _us_market_holiday_name(now_ny.date())
    hm_ny = now_ny.hour * 60 + now_ny.minute
    if sym in ("BTC", "ETH"):
        sess_name = "Crypto 24/7"
        sess_desc = (
            "Thị trường Crypto và quyền chọn Deribit chạy liên tục 24/7 với dòng lệnh trực tiếp. "
            "Theo dõi độ sâu sổ lệnh và biến động OI/Volume quanh Zero Gamma, Call Wall và Put Wall."
        )
    elif not mkt_open_pl:
        sess_name = f"Nghỉ lễ ({hol_pl})" if hol_pl else ("Cuối tuần (Thị trường đóng)" if now_ny.weekday() in (5, 6) else "Thị trường tạm nghỉ")
        sess_desc = (
            "Thị trường quyền chọn và futures hiện đang ĐÓNG CỬA. "
            "Mọi mốc giá và GEX được giữ nguyên theo giá đóng cửa thực tế gần nhất; không tạo tín hiệu mới ngoài phiên."
        )
    elif 570 <= hm_ny < 960:
        sess_name = "Phiên Mỹ (RTH)"
        sess_desc = (
            "Thị trường quyền chọn Mỹ đang mở cửa trực tiếp (09:30–16:00 ET) với thanh khoản cao nhất ngày. "
            "Dòng hedging của market maker phản ứng sát từng nhịp giá quanh Zero Gamma, Call Wall và Put Wall."
        )
    elif 180 <= hm_ny < 570:
        sess_name = "Phiên Âu / Pre-Market"
        sess_desc = (
            "Đang trong khung London trước giờ mở cửa Mỹ (09:30 ET). "
            "Dòng lệnh futures dẫn dắt nhịp kiểm tra các tường GEX đầu ngày; chờ xác nhận M5 rõ ràng trước khi vào lệnh."
        )
    elif 960 <= hm_ny < 1020 or 1080 <= hm_ny < 1440:
        sess_name = "Sau giờ Mỹ (Globex)"
        sess_desc = (
            "Thị trường quyền chọn đã khép phiên chính 16:00 ET; cấu trúc GEX neo theo vị thế OI/Volume mới nhất cuối phiên. "
            "Theo dõi dao động futures/spot để canh nhịp test biên trước phiên kế tiếp."
        )
    else:
        sess_name = "Phiên Á"
        sess_desc = (
            "Thanh khoản quyền chọn ETF/cổ phiếu Mỹ đang tạm đóng ngoài giờ RTH; "
            "giá tham chiếu chạy theo futures/spot trực tiếp với độ sâu sổ lệnh mỏng hơn. "
            "Các mốc GEX đóng vai trò vùng tham chiếu từ tính, tránh chase breakout giả ngoài phiên chính."
        )

    sf = surface_levels or {}
    inter_put = float(sf.get("inter_put", pw))
    inter_call = float(sf.get("inter_call", cw))
    max_pain = float(sf.get("max_pain", flip))
    all_net_gex = float(sf.get("all_net_gex", net_total))
    eq_price = float(sf.get("eq_price", spot))
    dmax_sf = float(sf.get("em_high", dmax))
    dmin_sf = float(sf.get("em_low", dmin))
    hi05_sf = float(sf.get("em_p05", hi05))
    lo05_sf = float(sf.get("em_m05", lo05))

    def _pct_vs(v: float) -> str:
        return f"{((v - spot) / max(spot, 1e-6)) * 100.0:+.2f}% vs {_px(spot)}"

    session_title = f"Kế hoạch phiên — {wd_vn}, {now_vn.strftime('%d/%m/%Y')} · {sym} ({sess_name})"
    session_sub = f"Cập nhật {now_vn.strftime('%H:%M:%S')} (giờ VN) · Spot {_px(spot)} · GEX Levels + Charm/Vanna"

    kpi_cards = [
        {"label": "VOL TRIGGER", "price": round(flip, 2), "pct_vs_spot": _pct_vs(flip), "tone": "amber"},
        {"label": "EM HIGH", "price": round(dmax_sf, 2), "pct_vs_spot": _pct_vs(dmax_sf), "tone": "green"},
        {"label": "CALL WALL", "price": round(cw, 2), "pct_vs_spot": _pct_vs(cw), "tone": "green"},
        {"label": "INTERMEDIATE PUT NODE", "price": round(inter_put, 2), "pct_vs_spot": _pct_vs(inter_put), "tone": "red"},
        {"label": "EM -0.5", "price": round(lo05_sf, 2), "pct_vs_spot": _pct_vs(lo05_sf), "tone": "red"},
        {"label": "PUT WALL", "price": round(pw, 2), "pct_vs_spot": _pct_vs(pw), "tone": "red"},
    ]

    snapshot_bullets = [
        {"label": "Bối cảnh phiên", "text": sess_desc},
        {
            "label": "Giá Spot & biên M5",
            "text": (
                f"Spot live {_px(spot)} (EQ phiên {_px(eq_price)}). Biên độ M5 gần nhất {_px(bar_lo)} – {_px(bar_hi)} "
                f"(giá đang ở {rng_pos:.0f}% biên độ từ đáy lên đỉnh)."
            ),
        },
        {
            "label": "Cấu trúc Pure GEX",
            "text": (
                f"Kỳ hạn hiện tại: Net GEX {_usd(net_total)} (Call {_usd(call_total)} | Put {_usd(put_total)} | C/P {cp_ratio:.2f}x). "
                f"Tổng toàn bộ kỳ hạn (ALL): {_usd(all_net_gex)}. "
                f"Intraday ΔGEX Flow ({intraday_flow['total_vol']:,} hợp đồng): {_usd(intraday_flow['net_flow'])} ({intraday_flow['bias']})."
            ),
        },
        {
            "label": "Trạng thái Vol Trigger",
            "text": (
                f"Vol Trigger (Zero Gamma) tại {_px(flip)}. Spot đang nằm {'TRÊN' if flip_dist >= 0 else 'DƯỚI'} mốc này "
                f"{abs(flip_dist):,.2f} điểm ({flip_pct:+.2f}%) — chế độ {regime_txt} "
                f"({'dealer mua đỡ khi giảm / bán cản khi tăng, ưu tiên hồi quy' if not is_neg else 'dealer hedge thuận đà, biến động dễ mở rộng mạnh khi phá mốc cản'})."
            ),
        },
        {
            "label": "Expected Move (EM)",
            "text": (
                f"Biên 1σ theo ATM IV {iv_pct:.2f}% ({iv_source}): ±{_px(em)} điểm "
                f"(±{em / max(spot, 1e-6) * 100.0:.2f}%). "
                f"Biên ±0.5σ: {_px(lo05_sf)} – {_px(hi05_sf)} | Biên ±1.0σ: {_px(dmin_sf)} – {_px(dmax_sf)}."
            ),
        },
        {
            "label": "Đấu giá M5 & Nguồn dữ liệu",
            "text": (
                f"{auction_prose} Nguồn giá: {feed_label or 'Live Feed'} · "
                f"Hội tụ nổi bật: {conf_txt}."
            ),
        },
    ]

    raw_map = [
        ("Vol Trigger", flip, "Ngưỡng đảo chiều giữa +GEX (nén biến động) và -GEX (mở rộng biến động).", "amber"),
        ("EM High (+1σ)", dmax_sf, "Cận trên Expected Move 68% trong phiên dựa theo ATM IV hiện tại.", "green"),
        ("Call Wall", cw, "Tường kháng cự +GEX mạnh nhất; dealer thường bán phòng hộ khi giá tiếp cận.", "green"),
        ("Intermediate Call Node", inter_call, "Mốc cản +GEX trung gian nằm giữa Spot và Call Wall.", "green"),
        ("Gamma Pin / King", pin_lv["price"], "Vùng hút giá cân bằng trung tâm (pinning magnet) khi biên độ hẹp.", "amber"),
        ("EQ Session", eq_price, "Mốc cân bằng trung vị của khung nến M5 hiện tại trên Gamma Surface.", "amber"),
        ("Intermediate Put Node", inter_put, "Chốt đỡ/nam châm -GEX trung gian giữa Spot và Put Wall.", "red"),
        ("EM -0.5σ", lo05_sf, "Mốc dưới vùng dao động xác suất cao ±0.5σ intraday.", "red"),
        ("Put Wall", pw, "Tường hỗ trợ/hút giá -GEX chính của kỳ hạn đang theo dõi.", "red"),
        ("EM Low (-1σ)", dmin_sf, "Cận dưới Expected Move 68%; phá sâu mở ra nhịp mở rộng ngoài biên.", "red"),
        ("Max Pain", max_pain, "Strike tối thiểu hóa tổng giá trị nội tại phải trả cho người mua options.", "red"),
    ]
    seen_lv: set[str] = set()
    level_map_bullets = []
    for name, price, desc_vi, tone in sorted(raw_map, key=lambda x: x[1], reverse=True):
        sig_k = f"{name}:{round(price, 2)}"
        if sig_k in seen_lv:
            continue
        seen_lv.add(sig_k)
        level_map_bullets.append({
            "name": name,
            "price": round(price, 2),
            "pct": _pct_vs(price),
            "desc_vi": desc_vi,
            "tone": tone,
        })

    return {
        "regime": regime_txt,
        "is_neg": is_neg,
        "confluences": confs[:4],
        "session_title": session_title,
        "session_sub": session_sub,
        "kpi_cards": kpi_cards,
        "snapshot_bullets": snapshot_bullets,
        "level_map_bullets": level_map_bullets,
        "structure_prose": structure_prose,
        "quant_prose": quant_prose,
        "auction_prose": auction_prose,
        "setups": setups,
    }


def update_radar_from_frame(frame: dict) -> None:
    sym = frame.get("symbol")
    if sym not in RADAR_SYMS:
        return
    lvs = frame.get("gex_levels") or []
    walls = [x for x in lvs if x["code"] in ("CW", "PW", "ZG", "ABS", "PIN", "VT")]
    nearest = min(walls, key=lambda w: abs(w["dist_pct"]), default=None)
    auc = frame.get("auction") or {}
    pl = frame.get("trade_planner") or {}
    setups = pl.get("setups") or []
    top_s = next((s for s in setups if s["status"] == "ACTIVE"), setups[0] if setups else None)
    gx = frame.get("greeks_ext") or {}
    with LOCK:
        RADAR_CACHE[sym] = {
            "symbol": sym,
            "spot": frame["spot"],
            "spot_dir": frame.get("spot_dir", "flat"),
            "net_gex": frame["net_gex"],
            "call_wall": frame["call_wall"],
            "put_wall": frame["put_wall"],
            "flip": frame["flip"],
            "net_charm": gx.get("net_charm"),
            "net_vanna": gx.get("net_vanna"),
            "max_pain": gx.get("max_pain"),
            "iv": frame.get("iv"),
            "regime": ("+GEX" if (frame["net_gex"] >= 0 and (not frame.get("flip_exists", True) or frame["spot"] >= frame["flip"])) else "-GEX"),
            "market_state": frame.get("market_state", ""),
            "nearest_code": nearest["code"] if nearest else "—",
            "nearest_price": nearest["price"] if nearest else frame["spot"],
            "nearest_pct": nearest["dist_pct"] if nearest else 0.0,
            "testing": bool(nearest and nearest.get("testing")),
            "auction_state": auc.get("active_state", "THEO DÕI"),
            "auction_kind": (auc.get("latest") or {}).get("kind", "NONE"),
            "top_dir": top_s["direction"] if top_s else "—",
            "top_grade": top_s["grade"] if top_s else "",
            "top_status": top_s["status"] if top_s else "STANDBY",
            "flow_bias": (frame.get("intraday_flow") or {}).get("bias", "BALANCED"),
            "feed_label": frame.get("feed_label", ""),
            "updated_ts": time.time(),
        }


def start_radar_thread() -> None:
    global RADAR_STARTED
    with LOCK:
        if RADAR_STARTED:
            return
        RADAR_STARTED = True

    def _radar_loop() -> None:
        if IS_CLOUD:
            time.sleep(8.0)
        bg_syms = ("XAUUSD", "USTEC", "US500", "BTC", "NVDA") if IS_CLOUD else RADAR_SYMS
        min_age = 120.0 if IS_CLOUD else 15.0
        gap_s = 5.0 if IS_CLOUD else 0.8
        loop_s = 40.0 if IS_CLOUD else 10.0
        while True:
            for sym in bg_syms:
                try:
                    with LOCK:
                        cur = RADAR_CACHE.get(sym)
                    if cur and time.time() - cur["updated_ts"] < min_age:
                        continue
                    frame = compute(sym, "0dte", weight_mode="oi")
                    ts_r = time.time()
                    with LOCK:
                        CACHE[f"{sym}|0dte"] = (ts_r, frame)
                        CACHE[f"{sym}|0dte|oi"] = (ts_r, frame)
                        global WS_WL_SEQ
                        WS_WL_SEQ += 1
                    update_radar_from_frame(frame)
                    record_gex_snapshot(frame, force=False)
                    if IS_CLOUD:
                        _cloud_trim_mem()
                except Exception:
                    pass
                time.sleep(gap_s)
            time.sleep(loop_s)

    threading.Thread(target=_radar_loop, daemon=True, name="radar-gex-loop").start()


# =====================================================================
# Zero-Dependency RFC 6455 TLS WebSocket Hub (Binance + Deribit 100ms)
# =====================================================================
def _ws_connect(host: str, path: str, timeout: float = 8.0) -> tuple[ssl.SSLSocket, bytes]:
    raw_sock = socket.create_connection((host, 443), timeout=timeout)
    try:
        raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass
    try:
        ctx = _SHARED_SSL_CTX
        ssock = ctx.wrap_socket(raw_sock, server_hostname=host)
    except Exception:
        try:
            raw_sock.close()
        except Exception:
            pass
        raise
    ssock.settimeout(timeout)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    req = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "User-Agent: GEX-Terminal/2.0\r\n\r\n"
    ).encode("ascii")
    ssock.sendall(req)
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = ssock.recv(4096)
        if not chunk:
            ssock.close()
            raise RuntimeError(f"WS handshake closed by {host}")
        buf += chunk
        if len(buf) > 16384:
            ssock.close()
            raise RuntimeError(f"WS header overflow from {host}")
    hdr_end = buf.index(b"\r\n\r\n") + 4
    status_line = buf[:buf.index(b"\r\n")]
    if b" 101 " not in status_line and not status_line.endswith(b" 101"):
        ssock.close()
        raise RuntimeError(f"WS handshake rejected by {host}: {status_line!r}")
    return ssock, buf[hdr_end:]


def _ws_recv_exact(sock: ssl.SSLSocket, buf: bytearray, n: int) -> bytes:
    while len(buf) < n:
        chunk = sock.recv(16384)
        if not chunk:
            raise EOFError("WS connection closed")
        buf.extend(chunk)
    out = bytes(buf[:n])
    del buf[:n]
    return out


def _ws_recv_frame(sock: ssl.SSLSocket, buf: bytearray) -> tuple[bool, int, bytes]:
    h = _ws_recv_exact(sock, buf, 2)
    fin = bool(h[0] & 0x80)
    opcode = h[0] & 0x0F
    masked = bool(h[1] & 0x80)
    plen = h[1] & 0x7F
    if plen == 126:
        plen = struct.unpack("!H", _ws_recv_exact(sock, buf, 2))[0]
    elif plen == 127:
        plen = struct.unpack("!Q", _ws_recv_exact(sock, buf, 8))[0]
    mask = _ws_recv_exact(sock, buf, 4) if masked else b""
    payload = _ws_recv_exact(sock, buf, plen) if plen > 0 else b""
    if masked and mask:
        payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
    return fin, opcode, payload


def _ws_send_frame(sock: ssl.SSLSocket, opcode: int, payload: bytes | str) -> None:
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    mask = os.urandom(4)
    hdr = bytearray([0x80 | (opcode & 0x0F)])
    n = len(payload)
    if n < 126:
        hdr.append(0x80 | n)
    elif n < 65536:
        hdr.append(0x80 | 126)
        hdr.extend(struct.pack("!H", n))
    else:
        hdr.append(0x80 | 127)
        hdr.extend(struct.pack("!Q", n))
    hdr.extend(mask)
    hdr.extend(bytes(b ^ mask[i & 3] for i, b in enumerate(payload)))
    sock.sendall(bytes(hdr))


def _ws_seed_rest() -> None:
    for sym_u in ("BTC", "ETH"):
        try:
            rows = eng.fetch_json(f"https://data-api.binance.vision/api/v3/aggTrades?symbol={sym_u}USDT&limit=300", timeout=8)
            if rows:
                with LOCK:
                    dq = WS_TRADES[sym_u]
                    if not dq:
                        dq.extend(rows)
                        WS_TAPE_SEQ[sym_u] += 1
        except Exception:
            pass
        try:
            raw = eng.fetch_json(f"https://data-api.binance.vision/api/v3/depth?symbol={sym_u}USDT&limit=100", timeout=8)
            if raw.get("bids") and raw.get("asks"):
                with LOCK:
                    if sym_u not in WS_DEPTH_RAW:
                        WS_DEPTH_RAW[sym_u] = {"bids": raw["bids"], "asks": raw["asks"], "ts": time.time()}
                        WS_DEPTH_SEQ[sym_u] += 1
        except Exception:
            pass
        try:
            raw_o = eng.fetch_json(f"https://www.deribit.com/api/v2/public/get_last_trades_by_currency?currency={sym_u}&kind=option&count=40", timeout=8)
            trs = (raw_o.get("result") or {}).get("trades") or []
            if trs:
                with LOCK:
                    dq_o = WS_OPT_TRADES[sym_u]
                    seen_o = WS_OPT_IDS[sym_u]
                    if not dq_o:
                        for t in trs:
                            tid = str(t.get("trade_id") or "")
                            if tid:
                                seen_o.add(tid)
                            dq_o.append(t)
                        WS_OPT_SEQ[sym_u] += 1
        except Exception:
            pass


def _parse_deribit_book_summary(sym_u: str, rows: list, now_t: float) -> tuple[float, list[dict]]:
    """Two-pass parser converting Deribit WS public/get_book_summary_by_currency into real GEX contracts."""
    if not rows:
        return 0.0, []
    idx_samples: list[float] = []
    for r in rows:
        up = float(r.get("underlying_price") or r.get("estimated_delivery_price") or 0.0)
        if up > 0:
            idx_samples.append(up)
    if not idx_samples:
        with LOCK:
            tc = LIVE_TICK_CACHE.get(sym_u)
            if tc and tc.get("tick"):
                sp_fb = float(tc["tick"].get("spot") or 0.0)
                if sp_fb > 0:
                    idx_samples.append(sp_fb)
    if not idx_samples:
        return 0.0, []
    idx_samples.sort()
    index_spot = idx_samples[len(idx_samples) // 2]
    contracts: list[dict] = []
    for r in rows:
        try:
            nm = str(r.get("instrument_name") or "")
            parts = nm.split("-")
            if len(parts) < 4:
                continue
            exp_dt = dt.datetime.strptime(parts[1], "%d%b%y").replace(hour=8, minute=0, second=0, tzinfo=dt.timezone.utc)
            exp_ts = int(exp_dt.timestamp())
            if exp_ts < now_t - 600.0:
                continue
            strike = float(parts[2])
            side = parts[3].upper()
            if side not in ("C", "P") or strike <= 0:
                continue
            if strike < index_spot * 0.55 or strike > index_spot * 1.45:
                continue
            oi = float(r.get("open_interest") or 0.0)
            vol = float(r.get("volume") or 0.0)
            iv_pct = float(r.get("mark_iv") or 0.0)
            iv = iv_pct / 100.0
            if (oi <= 0.0 and vol <= 0.0) or iv <= 0.02 or iv > 4.5:
                continue
            up = float(r.get("underlying_price") or index_spot)
            bid_p = float(r.get("bid_price") or 0.0) * up
            ask_p = float(r.get("ask_price") or 0.0) * up
            last_p = float(r.get("last") or 0.0) * up
            mid_raw = float(r.get("mid_price") or 0.0)
            mid_p = (mid_raw * up) if mid_raw > 0 else ((bid_p + ask_p) * 0.5 if (bid_p > 0 and ask_p > 0) else 0.0)
            t_years = max((exp_ts - now_t) / (365.0 * 86400.0), 1.0 / (365.0 * 24.0))
            dte_days = max((exp_ts - now_t) / 86400.0, 1.0 / 24.0)
            contracts.append({
                "strike": strike,
                "side": side,
                "sgn": 1.0 if side == "C" else -1.0,
                "oi": oi,
                "volume": vol,
                "iv": iv,
                "last": last_p,
                "bid": bid_p,
                "ask": ask_p,
                "mid": mid_p,
                "t_years": t_years,
                "dte_days": dte_days,
                "exp_ts": exp_ts,
                "contract_mult": 1.0,
                "is_yahoo": False,
            })
        except Exception:
            continue
    return index_spot, contracts


def _binance_ws_loop() -> None:
    global WS_WL_SEQ, _LAST_WL_BUMP
    path = "/stream?streams=btcusdt@aggTrade/ethusdt@aggTrade/btcusdt@depth20@100ms/ethusdt@depth20@100ms"
    backoff = 0.5
    while True:
        sock = None
        try:
            sock, leftover = _ws_connect("data-stream.binance.vision", path, timeout=10.0)
            sock.settimeout(15.0)
            buf = bytearray(leftover)
            backoff = 0.5
            with LOCK:
                WS_STATUS["binance"] = True
            frag_parts: list[bytes] = []
            while True:
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:  # PING
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:  # CLOSE
                    break
                if op == 10:  # PONG
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    msg = json.loads(b"".join(frag_parts).decode("utf-8"))
                    frag_parts.clear()
                    stream_n = str(msg.get("stream") or "")
                    d = msg.get("data") or {}
                    now_t = time.time()
                    if stream_n.startswith("btcusdt@"):
                        sym_u = "BTC"
                    elif stream_n.startswith("ethusdt@"):
                        sym_u = "ETH"
                    else:
                        continue
                    if "@aggTrade" in stream_n:
                        px = float(d.get("p") or 0.0)
                        if px > 0:
                            px_r = round(px, 2)
                            _record_live_tape(sym_u, px_r, now_t)
                            with LOCK:
                                WS_TRADES[sym_u].append({
                                    "a": d.get("a"),
                                    "p": d.get("p"),
                                    "q": d.get("q"),
                                    "T": d.get("T"),
                                    "m": d.get("m"),
                                })
                                WS_TAPE_SEQ[sym_u] += 1
                                WS_STATUS["binance_last"] = now_t
                                prev_tc = LIVE_TICK_CACHE.get(sym_u)
                                prev_tk_b = (prev_tc or {}).get("tick") or {}
                                prev_sp_b = float(prev_tk_b.get("spot") or 0.0)
                                sc_prev = float(prev_tk_b.get("scale") or 1.0)
                                bid_b = prev_tk_b.get("bid")
                                ask_b = prev_tk_b.get("ask")
                                LIVE_TICK_CACHE[sym_u] = {
                                    "tick": {
                                        "spot": px_r,
                                        "spot_u": round(px_r / max(sc_prev, 1e-6), 6),
                                        "scale": sc_prev,
                                        "bid": bid_b,
                                        "ask": ask_b,
                                        "feed": f"Binance WS {sym_u}USDT (0ms)",
                                        "state": "OPEN",
                                        "ts": now_t,
                                    },
                                    "ts": now_t,
                                    "ws_pushed": True,
                                    "writer": "binance",
                                }
                                rc = RADAR_CACHE.get(sym_u)
                                rc_nw_b = None
                                if rc:
                                    rc["spot"] = px_r
                                    cws_b = [float(x) for x in (rc.get("call_wall"), rc.get("put_wall")) if x and float(x) > 0]
                                    if cws_b:
                                        nw_b = min(cws_b, key=lambda w: abs(w - px_r))
                                        rc_nw_b = round((nw_b - px_r) / px_r * 100.0, 2)
                                        rc["nearest_pct"] = rc_nw_b
                                if now_t - _LAST_WL_BUMP >= 0.25:
                                    WS_WL_SEQ += 1
                                    _LAST_WL_BUMP = now_t
                                pref_b = f"{sym_u}|"
                                for ck_b, hit_b in list(CANDLE_CACHE.items()):
                                    if not ck_b.startswith(pref_b):
                                        continue
                                    bs_b = hit_b[1].get("bars") if isinstance(hit_b[1], dict) else None
                                    if bs_b:
                                        lb_b = bs_b[-1]
                                        if lb_b.get("c", 0) > 0 and abs(px_r - lb_b["c"]) / lb_b["c"] < 0.02:
                                            lb_b["c"] = px_r
                                            if px_r > lb_b["h"]:
                                                lb_b["h"] = px_r
                                            if px_r < lb_b["l"]:
                                                lb_b["l"] = px_r
                                TICK_SEQ[sym_u] += 1
                                tseq_b = TICK_SEQ[sym_u]
                                TICK_COND.notify_all()
                                DESK_COND.notify_all()
                            s_dir_b = "up" if (prev_sp_b > 0 and px_r > prev_sp_b) else ("down" if (prev_sp_b > 0 and px_r < prev_sp_b) else "flat")
                            _ws_fanout_tick(
                                sym_u,
                                {
                                    "symbol": sym_u,
                                    "spot": px_r,
                                    "bid": bid_b,
                                    "ask": ask_b,
                                    "spot_dir": s_dir_b,
                                    "tick_seq": tseq_b,
                                    "ts": (float(d.get("T") or 0.0) / 1000.0) if d.get("T") else now_t,
                                    "srv_ms": int(now_t * 1000),
                                    "feed_label": f"Binance WS {sym_u}USDT (0ms)",
                                    "state": "OPEN",
                                },
                                {"symbol": sym_u, "spot": px_r, "state": "OPEN", "nearest_pct": rc_nw_b, "ts": now_t},
                            )
                    elif "@depth20" in stream_n:
                        bids = d.get("bids") or []
                        asks = d.get("asks") or []
                        if bids and asks:
                            best_bid = float(bids[0][0]) if bids[0] else 0.0
                            best_ask = float(asks[0][0]) if asks[0] else 0.0
                            with LOCK:
                                WS_DEPTH_RAW[sym_u] = {"bids": bids, "asks": asks, "ts": now_t}
                                WS_DEPTH_SEQ[sym_u] += 1
                                WS_STATUS["binance_last"] = now_t
                                prev_tc = LIVE_TICK_CACHE.get(sym_u)
                                if prev_tc and prev_tc.get("tick") and best_bid > 0 and best_ask > 0:
                                    prev_tc["tick"]["bid"] = round(best_bid, 2)
                                    prev_tc["tick"]["ask"] = round(best_ask, 2)
                                DESK_COND.notify_all()
        except Exception:
            pass
        finally:
            with LOCK:
                WS_STATUS["binance"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(3.0, backoff * 1.5)


def _deribit_ws_loop() -> None:
    backoff = 0.8
    while True:
        sock = None
        try:
            sock, leftover = _ws_connect("www.deribit.com", "/ws/api/v2", timeout=10.0)
            sock.settimeout(12.0)
            buf = bytearray(leftover)
            sub_msg = json.dumps({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "public/subscribe",
                "params": {"channels": ["trades.option.BTC.100ms", "trades.option.ETH.100ms"]},
            }).encode("utf-8")
            _ws_send_frame(sock, 1, sub_msg)
            def _req_chains():
                _ws_send_frame(sock, 1, b'{"jsonrpc":"2.0","id":101,"method":"public/get_book_summary_by_currency","params":{"currency":"BTC","kind":"option"}}')
                _ws_send_frame(sock, 1, b'{"jsonrpc":"2.0","id":102,"method":"public/get_book_summary_by_currency","params":{"currency":"ETH","kind":"option"}}')
            _req_chains()
            last_ping = time.time()
            last_chain_req = time.time()
            last_rx = time.time()
            backoff = 0.8
            with LOCK:
                WS_STATUS["deribit"] = True
            frag_parts: list[bytes] = []
            while True:
                now_t = time.time()
                if now_t - last_rx > 35.0:
                    raise TimeoutError("Deribit WS zombie timeout (>35s no frames)")
                if now_t - last_ping >= 15.0:
                    _ws_send_frame(sock, 1, b'{"jsonrpc":"2.0","id":2,"method":"public/test","params":{}}')
                    last_ping = now_t
                if now_t - last_chain_req >= 60.0:
                    _req_chains()
                    last_chain_req = now_t
                if not buf and sock.pending() == 0:
                    ready, _, _ = select.select([sock], [], [], 2.0)
                    if not ready:
                        continue
                fin, op, pl = _ws_recv_frame(sock, buf)
                last_rx = time.time()
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    msg = json.loads(b"".join(frag_parts).decode("utf-8"))
                    frag_parts.clear()
                    req_id = msg.get("id")
                    if req_id in (101, 102) and isinstance(msg.get("result"), list):
                        c_sym = "BTC" if req_id == 101 else "ETH"
                        idx_px, c_list = _parse_deribit_book_summary(c_sym, msg["result"], last_rx)
                        if idx_px > 0 and len(c_list) >= 10:
                            with LOCK:
                                WS_DERIBIT_CHAIN[c_sym] = (last_rx, idx_px, c_list)
                                WS_OPT_CHAIN_SEQ[c_sym] = WS_OPT_CHAIN_SEQ.get(c_sym, 0) + 1
                                WS_STATUS["deribit_last"] = last_rx
                                # Immediately evict any IBIT/ETHA proxy chain cache so BTC/ETH upgrade to real Deribit!
                                for ck_e in [k for k, v in CHAIN_CACHE.items() if k.startswith(f"{c_sym}|") and v.get("under") != c_sym]:
                                    CHAIN_CACHE.pop(ck_e, None)
                                for ck_f in [k for k in list(CACHE.keys()) if k.startswith(f"{c_sym}|") and CACHE[k][1].get("underlying") != c_sym]:
                                    CACHE.pop(ck_f, None)
                        continue
                    if msg.get("method") != "subscription":
                        continue
                    params = msg.get("params") or {}
                    ch = str(params.get("channel") or "")
                    sym_u = "BTC" if ".BTC." in ch else ("ETH" if ".ETH." in ch else "")
                    if not sym_u:
                        continue
                    trs = params.get("data") or []
                    if not trs:
                        continue
                    with LOCK:
                        dq_o = WS_OPT_TRADES[sym_u]
                        seen_o = WS_OPT_IDS[sym_u]
                        added = False
                        for t in trs:
                            tid = str(t.get("trade_id") or "")
                            if tid and tid in seen_o:
                                continue
                            if tid:
                                seen_o.add(tid)
                            dq_o.appendleft(t)
                            added = True
                        if len(seen_o) > 250:
                            seen_o.clear()
                            for x in dq_o:
                                xt = str(x.get("trade_id") or "")
                                if xt:
                                    seen_o.add(xt)
                        if added:
                            WS_OPT_SEQ[sym_u] += 1
                            WS_STATUS["deribit_last"] = last_rx
        except Exception:
            pass
        finally:
            with LOCK:
                WS_STATUS["deribit"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(4.0, backoff * 1.5)


def _radar_spot_feeder_loop() -> None:
    """Refresh non-crypto radar spots using single-authority broker/Biquote quotes (avoids Yahoo v7 429 on Render)."""
    global WS_WL_SEQ
    q_map = [
        ("USTEC", "NQ=F", True),
        ("US500", "ES=F", True),
        ("SPX", "^SPX", False),
        ("XAUUSD", "GC=F", True),
        ("NVDA", "NVDA", False),
    ]
    tickers = [t for _, t, _ in q_map]
    while True:
        try:
            now_t = time.time()
            changed = False
            has_cap = bool(FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password"))
            qs = {} if IS_CLOUD else fetch_yahoo_quotes(tickers)
            for sym_u, tk, is_fut in q_map:
                with LOCK:
                    rc = RADAR_CACHE.get(sym_u)
                    tc_live_r = LIVE_TICK_CACHE.get(sym_u)
                if not rc:
                    continue
                if tc_live_r and tc_live_r.get("ws_pushed") and (now_t - float(tc_live_r.get("ts") or 0.0)) < 15.0:
                    continue
                mkt_o, mkt_st = _is_market_open_now(sym_u, now_t)
                direct_px = 0.0
                if has_cap and sym_u in CAPITAL_EPIC_MAP:
                    cp_r = _fetch_capital_quote(sym_u)
                    if cp_r and float(cp_r.get("mid") or 0.0) > 0:
                        direct_px = round(float(cp_r["mid"]), 2)
                elif sym_u in ("USTEC", "US500", "XAUUSD") and sym_u in BIQUOTE_MAP:
                    bq_r = fetch_biquote_quote(BIQUOTE_MAP[sym_u])
                    if bq_r and float(bq_r.get("mid") or 0.0) > 0:
                        direct_px = round(float(bq_r["mid"]), 2)
                elif IS_CLOUD and sym_u in ("SPX", "NVDA"):
                    yv_r = _fetch_yahoo_v8_quote(tk)
                    px_v, _, _ = _yahoo_eff_quote(yv_r)
                    if px_v > 0:
                        direct_px = round(px_v, 2)
                if direct_px > 0:
                    with LOCK:
                        rc2 = RADAR_CACHE.get(sym_u)
                        if rc2:
                            st_tgt = mkt_st if mkt_o else "CLOSED"
                            if abs(direct_px - float(rc2.get("spot") or 0.0)) >= 0.001 or rc2.get("market_state") != st_tgt:
                                rc2["spot"] = direct_px
                                rc2["market_state"] = st_tgt
                                cws = [float(x) for x in (rc2.get("call_wall"), rc2.get("put_wall")) if x and float(x) > 0]
                                if cws and direct_px > 0:
                                    nw_r = min(cws, key=lambda w: abs(w - direct_px))
                                    rc2["nearest_pct"] = round((nw_r - direct_px) / direct_px * 100.0, 2)
                                changed = True
                    continue
                if sym_u in IDX_SPX_SYMS and not mkt_o and _is_market_open_now("ES", now_t)[0]:
                    q_es = qs.get("ES=F") or _fetch_yahoo_v8_quote("ES=F") or {}
                    q_sx = qs.get("^SPX") or _fetch_yahoo_v8_quote("^SPX") or {}
                    es_px_r = float(q_es.get("regularMarketPrice") or 0.0)
                    es_pr_r = float(q_es.get("regularMarketPreviousClose") or 0.0)
                    sx_pr_r = float(q_sx.get("regularMarketPrice") or 0.0)
                    if es_px_r > 0 and es_pr_r > 0 and sx_pr_r > 0 and 0.85 <= (es_px_r / es_pr_r) <= 1.15:
                        imp_spx = round(sx_pr_r * (es_px_r / es_pr_r), 2)
                        with LOCK:
                            rc2 = RADAR_CACHE.get(sym_u)
                            if rc2 and abs(imp_spx - float(rc2.get("spot") or 0.0)) >= 0.001:
                                rc2["spot"] = imp_spx
                                rc2["market_state"] = "GLOBEX"
                                cws = [float(x) for x in (rc2.get("call_wall"), rc2.get("put_wall")) if x and float(x) > 0]
                                if cws:
                                    nw_s = min(cws, key=lambda w: abs(w - imp_spx))
                                    rc2["nearest_pct"] = round((nw_s - imp_spx) / imp_spx * 100.0, 2)
                                changed = True
                        continue
                if not mkt_o:
                    with LOCK:
                        rc2 = RADAR_CACHE.get(sym_u)
                        if rc2 and rc2.get("market_state") != "CLOSED":
                            rc2["market_state"] = "CLOSED"
                            changed = True
                    continue
                q = qs.get(tk)
                px, _, st = _yahoo_eff_quote(q)
                if px <= 0:
                    continue
                with LOCK:
                    rc2 = RADAR_CACHE.get(sym_u)
                    if not rc2:
                        continue
                    if is_fut:
                        prev_b = RADAR_FUT_BASIS.get(sym_u)
                        if prev_b is None:
                            RADAR_FUT_BASIS[sym_u] = (px, float(rc2.get("spot") or px))
                            continue
                        f0, c0 = prev_b
                        sp_est = round(c0 + (px - f0), 2)
                        if abs(sp_est - c0) / max(c0, 1e-6) > 0.04:
                            RADAR_FUT_BASIS[sym_u] = (px, float(rc2.get("spot") or px))
                            continue
                        if now_t - float(rc2.get("updated_ts") or 0.0) < 3.0:
                            RADAR_FUT_BASIS[sym_u] = (px, float(rc2.get("spot") or sp_est))
                            sp_est = float(rc2.get("spot") or sp_est)
                    else:
                        sp_est = round(px, 2)
                    if abs(sp_est - float(rc2.get("spot") or 0.0)) >= 0.001 or rc2.get("market_state") != (st or mkt_st):
                        rc2["spot"] = sp_est
                        rc2["market_state"] = st or mkt_st
                        changed = True
            if changed:
                with LOCK:
                    WS_WL_SEQ += 1
                    WS_STATUS["spot_feeder_last"] = now_t
        except Exception:
            pass
        time.sleep(1.5 if IS_CLOUD else 1.2)


def _tradfi_ws_loop() -> None:
    """Persistent real-time Traditional-Market WebSocket (OANDA, Pepperstone, S&P/CBOE, NASDAQ, NYSE — zero crypto!)."""
    global TRADFI_NEXT_TID
    backoff = 0.8
    while True:
        sock = None
        try:
            sock, leftover = _tv_ws_connect(timeout=8.0)
            sock.settimeout(25.0)
            buf = bytearray(leftover)
            backoff = 0.8
            _ws_recv_frame(sock, buf)
            _ws_send_frame(sock, 1, _tv_pack_msg({"m": "set_auth_token", "p": ["unauthorized_user_token"]}))
            _ws_send_frame(sock, 1, _tv_pack_msg({"m": "quote_create_session", "p": ["qs_live"]}))
            _ws_send_frame(sock, 1, _tv_pack_msg({
                "m": "quote_set_fields",
                "p": ["qs_live", "lp", "lp_time", "bid", "ask", "bid_size", "ask_size", "volume", "ch", "chp", "current_session"],
            }))
            _ws_send_frame(sock, 1, _tv_pack_msg({"m": "quote_add_symbols", "p": ["qs_live", *TV_LIVE_STREAMS]}))
            with LOCK:
                WS_STATUS["tradfi"] = True
            frag_parts: list[bytes] = []
            while True:
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                else:
                    continue
                now_t = time.time()
                for body in _tv_iter_packets(txt):
                    if body.startswith("~h~"):
                        _ws_send_frame(sock, 1, _tv_pack_msg(body))
                        continue
                    if not body.startswith("{"):
                        continue
                    try:
                        msg = json.loads(body)
                    except Exception:
                        continue
                    if msg.get("m") != "qsd":
                        continue
                    p = msg.get("p") or []
                    if len(p) < 2 or not isinstance(p[1], dict):
                        continue
                    tv_sym = str(p[1].get("n") or "")
                    v = p[1].get("v") or {}
                    if not tv_sym or not isinstance(v, dict):
                        continue
                    tv_owner_sym = next((gs for gs, sp in TRADFI_TV_SPEC.items() if sp[0] == tv_sym and gs not in _FUT_OR_IDX_EXCL), "")
                    if tv_owner_sym and not _ws_owns_tradfi_key("tradfi", tv_owner_sym):
                        continue
                    with LOCK:
                        prev = dict(TRADFI_QUOTES.get(tv_sym) or {})
                        cur = dict(prev)
                        for fk in ("lp", "rtc", "rtc_time", "bid", "ask", "bid_size", "ask_size", "volume", "lp_time", "ch", "chp"):
                            if fk in v and v[fk] is not None:
                                try:
                                    cur[fk] = float(v[fk])
                                except Exception:
                                    pass
                        if "current_session" in v and v["current_session"]:
                            cur["current_session"] = str(v["current_session"])
                        cur["ts"] = now_t
                        TRADFI_QUOTES[tv_sym] = cur
                        WS_STATUS["tradfi_last"] = now_t
                        bbo_chg = any(cur.get(k) != prev.get(k) for k in ("bid", "ask", "bid_size", "ask_size"))
                        if bbo_chg:
                            TRADFI_DEPTH_SEQ[tv_sym] += 1
                        lp = float(cur.get("lp") or 0.0)
                        prev_lp = float(prev.get("lp") or 0.0)
                        vol = float(cur.get("volume") or 0.0)
                        prev_vol = float(prev.get("volume") or 0.0)
                        d_vol = max(0.0, vol - prev_vol) if (prev_vol > 0 and vol >= prev_vol) else 0.0
                        sess_st = str(cur.get("current_session") or "")
                        if lp > 0 and sess_st == "market" and (d_vol > 0 or (prev_lp > 0 and lp != prev_lp)):
                            bid_c = float(cur.get("bid") or 0.0)
                            ask_c = float(cur.get("ask") or 0.0)
                            if ask_c > 0 and lp >= ask_c:
                                is_sell = False
                            elif bid_c > 0 and lp <= bid_c:
                                is_sell = True
                            else:
                                is_sell = (lp < prev_lp) if prev_lp > 0 else False
                            tid = TRADFI_NEXT_TID
                            TRADFI_NEXT_TID += 1
                            TRADFI_TAPE[tv_sym].append({
                                "id": tid,
                                "ts_ms": int(now_t * 1000),
                                "p": lp,
                                "q": max(d_vol, 1.0),
                                "m": is_sell,
                                "real_vol": d_vol > 0,
                            })
                            TRADFI_TAPE_SEQ[tv_sym] += 1
                            DESK_COND.notify_all()
                    if tv_owner_sym and _is_market_open_now(tv_owner_sym, now_t)[0]:
                        rtc_p = float(cur.get("rtc") or 0.0)
                        if sess_st == "market" and lp > 0:
                            eff_tv_px = lp
                            tv_st = "LIVE"
                        elif sess_st in ("pre_market", "post_market") and rtc_p > 0:
                            eff_tv_px = rtc_p
                            tv_st = "PRE" if sess_st == "pre_market" else "POST"
                        else:
                            eff_tv_px = 0.0
                            tv_st = "CLOSED"
                        if eff_tv_px > 0:
                            _publish_ws_tick(
                                tv_owner_sym, eff_tv_px, now_t, f"TV {tv_sym} WS",
                                tv_st, "tradfi",
                                bid=float(cur.get("bid") or 0.0) or None,
                                ask=float(cur.get("ask") or 0.0) or None,
                                is_trade=False,
                            )
        except Exception:
            pass
        finally:
            with LOCK:
                WS_STATUS["tradfi"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(5.0, backoff * 1.5)


def _biquote_ws_loop() -> None:
    """Secondary real-time non-crypto SignalR WebSocket (biquote.io/hubs/tick: XAUUSD, USTEC, US500, US stocks)."""
    global TRADFI_NEXT_TID
    syms_sub = ["XAUUSD", "USTEC", "US500", "XAGUSD", "NVDA", "AAPL", "TSLA", "MSFT", "AMD", "GOOGL", "AMZN", "META", "AVGO"]
    bq_to_tv = {k: TRADFI_TV_SPEC[k][0] for k in syms_sub if k in TRADFI_TV_SPEC}
    backoff = 1.5
    while True:
        sock = None
        try:
            neg_req = urllib.request.Request(
                "https://biquote.io/hubs/tick/negotiate?negotiateVersion=1",
                data=b"",
                method="POST",
                headers={"User-Agent": eng.UA},
            )
            with urllib.request.urlopen(neg_req, timeout=6.0) as r:
                neg = json.loads(r.read().decode("utf-8"))
            tok = neg.get("connectionToken")
            if not tok:
                raise RuntimeError("missing biquote token")
            ctx = _SHARED_SSL_CTX
            raw = socket.create_connection(("biquote.io", 443), timeout=8.0)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            sock = ctx.wrap_socket(raw, server_hostname="biquote.io")
            sock.settimeout(30.0)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            path = f"/hubs/tick?id={urllib.parse.quote(str(tok))}"
            sock.sendall((
                f"GET {path} HTTP/1.1\r\n"
                f"Host: biquote.io\r\n"
                f"Upgrade: websocket\r\n"
                f"Connection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\n"
                f"Sec-WebSocket-Version: 13\r\n"
                f"User-Agent: {eng.UA}\r\n\r\n"
            ).encode("ascii"))
            head = b""
            while b"\r\n\r\n" not in head:
                chunk = sock.recv(4096)
                if not chunk:
                    raise EOFError("biquote handshake EOF")
                head += chunk
            first_ln = head.split(b"\r\n", 1)[0]
            if b"101" not in first_ln:
                raise RuntimeError(f"biquote WS {first_ln!r}")
            buf = bytearray(head.split(b"\r\n\r\n", 1)[1])
            _ws_send_frame(sock, 1, '{"protocol":"json","version":1}\x1e')
            _ws_send_frame(sock, 1, json.dumps({"type": 1, "invocationId": "1", "target": "Subscribe", "arguments": [syms_sub]}) + "\x1e")
            with LOCK:
                WS_STATUS["biquote"] = True
            backoff = 1.5
            frag_parts: list[bytes] = []
            while True:
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                else:
                    continue
                now_t = time.time()
                for seg in txt.split("\x1e"):
                    seg = seg.strip()
                    if not seg or not seg.startswith("{"):
                        continue
                    try:
                        msg = json.loads(seg)
                    except Exception:
                        continue
                    if msg.get("type") == 6:
                        _ws_send_frame(sock, 1, '{"type":6}\x1e')
                        continue
                    if msg.get("type") != 1 or msg.get("target") != "ReceiveTick":
                        continue
                    args = msg.get("arguments") or []
                    if not args or not isinstance(args[0], dict):
                        continue
                    tk = args[0]
                    sym_k = str(tk.get("symbol") or "").upper()
                    bid_v = float(tk.get("bid") or 0.0)
                    ask_v = float(tk.get("ask") or 0.0)
                    if not sym_k or bid_v <= 0 or ask_v < bid_v:
                        continue
                    tv_k = bq_to_tv.get(sym_k, sym_k)
                    mid_v = (bid_v + ask_v) * 0.5
                    ts_tick = _parse_iso_ts(str(tk.get("timestamp") or "")) or now_t
                    is_fresh = abs(now_t - ts_tick) < 120.0
                    is_sell = str(tk.get("direction") or "").upper() == "DOWN"
                    if not _ws_owns_tradfi_key("biquote", sym_k):
                        with LOCK:
                            WS_STATUS["biquote_last"] = now_t
                        continue
                    with LOCK:
                        WS_STATUS["biquote_last"] = now_t
                        if is_fresh:
                            _BQ_QUOTE_CACHE[sym_k] = (now_t, {"mid": mid_v, "bid": bid_v, "ask": ask_v, "ts": ts_tick, "source": str(tk.get("source") or "MT5")})
                    bq_mkt_open = _is_market_open_now(sym_k, now_t)[0]
                    is_bq_cfd = sym_k in SPOT_GOLD_SYMS or sym_k in CASH_CFD_IDX_SYMS or sym_k in ("XAGUSD", "XAG")
                    if is_fresh and (is_bq_cfd or bq_mkt_open):
                        pub_targets = [sym_k] + (["SP500"] if sym_k == "US500" else [])
                        mkt_bq_st = "CFD LIVE" if bq_mkt_open else "CLOSED"
                        for pt_s in pub_targets:
                            _publish_ws_tick(
                                pt_s, mid_v, ts_tick, f"Biquote WS {sym_k} ({str(tk.get('source') or 'MT5')})",
                                mkt_bq_st, "biquote", bid=bid_v, ask=ask_v,
                                is_trade=True, qty=max(float(tk.get("volume") or 0.0), 1.0),
                                is_sell=is_sell, real_vol=float(tk.get("volume") or 0.0) > 0,
                            )
        except Exception:
            pass
        finally:
            with LOCK:
                WS_STATUS["biquote"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(8.0, backoff * 1.5)


def _hyperliquid_ws_loop() -> None:
    """24/7 Keyless Real L2 Order Book WebSocket (wss://api.hyperliquid.xyz/ws — Crypto + HIP-3 TradFi perps)."""
    coins = sorted(set(HL_L2_MAP.values()))
    backoff = 1.0
    while True:
        sock = None
        try:
            ctx = _SHARED_SSL_CTX
            raw = socket.create_connection(("api.hyperliquid.xyz", 443), timeout=8.0)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            sock = ctx.wrap_socket(raw, server_hostname="api.hyperliquid.xyz")
            sock.settimeout(30.0)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            sock.sendall((
                "GET /ws HTTP/1.1\r\n"
                "Host: api.hyperliquid.xyz\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\n"
                "Sec-WebSocket-Version: 13\r\n"
                "Origin: https://app.hyperliquid.xyz\r\n"
                f"User-Agent: {eng.UA}\r\n\r\n"
            ).encode("ascii"))
            head = b""
            while b"\r\n\r\n" not in head:
                ch = sock.recv(4096)
                if not ch:
                    raise EOFError("hl ws EOF")
                head += ch
            if b"101" not in head.split(b"\r\n", 1)[0]:
                raise RuntimeError("hl ws handshake failed")
            buf = bytearray(head.split(b"\r\n\r\n", 1)[1])
            for c in coins:
                _ws_send_frame(sock, 1, json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": c}}))
            for c in HL_CORE_COINS:
                _ws_send_frame(sock, 1, json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": c, "nSigFigs": 4}}))
                _ws_send_frame(sock, 1, json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": c}}))
            with LOCK:
                WS_STATUS["hyperliquid"] = True
            backoff = 1.0
            last_ping = time.time()
            frag_parts: list[bytes] = []
            while True:
                if (time.time() - last_ping) >= 25.0:
                    _ws_send_frame(sock, 1, '{"method":"ping"}')
                    last_ping = time.time()
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                else:
                    continue
                try:
                    msg = json.loads(txt)
                except Exception:
                    continue
                ch_name = msg.get("channel")
                if ch_name == "trades":
                    t_arr = msg.get("data") or []
                    if isinstance(t_arr, list) and t_arr:
                        with LOCK:
                            for tr in t_arr:
                                cn = str(tr.get("coin") or "")
                                px_t = float(tr.get("px") or 0.0)
                                sz_t = float(tr.get("sz") or 0.0)
                                tm_t = int(tr.get("time") or 0)
                                if cn and px_t > 0 and sz_t > 0 and tm_t > 0:
                                    dq_t = HL_TRADES.setdefault(cn, collections.deque(maxlen=250))
                                    dq_t.append([tm_t, round(px_t, 4), round(sz_t, 4), 1 if tr.get("side") == "B" else 0])
                            WS_STATUS["hyperliquid_last"] = time.time()
                    continue
                if ch_name != "l2Book":
                    continue
                data = msg.get("data") or {}
                c_name = str(data.get("coin") or "")
                lv = data.get("levels") or [[], []]
                if c_name and len(lv) >= 2 and lv[0] and lv[1]:
                    now_t = time.time()
                    b_first = float(lv[0][0]["px"])
                    a_first = float(lv[1][0]["px"])
                    b_last = float(lv[0][-1]["px"])
                    a_last = float(lv[1][-1]["px"])
                    mid_c = (b_first + a_first) * 0.5
                    span_pct = (a_last - b_last) / max(mid_c, 1e-9)
                    is_wide = span_pct >= 0.0045
                    with LOCK:
                        if is_wide:
                            HL_L2_WIDE[c_name] = {"coin": c_name, "bids": lv[0][:20], "asks": lv[1][:20], "ts": now_t, "ws": True}
                        else:
                            HL_L2_BOOK[c_name] = {"coin": c_name, "bids": lv[0][:20], "asks": lv[1][:20], "ts": now_t, "ws": True}
                        WS_STATUS["hyperliquid_last"] = now_t
        except Exception as _hl_e:
            print(f"[hl-ws] reconnect: {_hl_e}", flush=True)
        finally:
            with LOCK:
                WS_STATUS["hyperliquid"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(8.0, backoff * 1.5)


def _select_ctrader_account(accs: list[dict], configured_env: str = "live") -> tuple[dict | None, str]:
    """Always prioritize isLive=true broker account; never silently disguise demo/sandbox as live."""
    if not accs:
        return None, "No cTrader trading account linked to cTID yet."
    live_acc = next((a for a in accs if a.get("isLive")), None)
    if live_acc:
        return live_acc, ""
    if str(configured_env or "live").lower() == "demo":
        return accs[0], ""
    return None, "No Live (isLive=true) cTrader broker account linked to cTID — skipping demo/sandbox."


def _decode_ctrader_trendbar(tb: dict, fallback_period: object = 1) -> tuple[str, dict] | None:
    """Decode ProtoOATrendbar (low + deltaOpen/High/Close, scaled 1/100000, utcTimestampInMinutes)."""
    if not isinstance(tb, dict) or tb.get("low") is None:
        return None
    ts_min = tb.get("utcTimestampInMinutes")
    if ts_min is None:
        return None
    p_key = tb.get("period")
    tf_l = CTRADER_PERIOD_TO_TF.get(p_key if p_key is not None else fallback_period)
    if not tf_l:
        return None
    low_i = int(tb["low"])
    op = (low_i + int(tb.get("deltaOpen") or 0)) / 100000.0
    hi = (low_i + int(tb.get("deltaHigh") or 0)) / 100000.0
    lo = low_i / 100000.0
    cl = (low_i + int(tb.get("deltaClose") or 0)) / 100000.0
    if cl <= 0 or hi < lo:
        return None
    hi = max(hi, op, cl)
    lo = min(lo, op, cl)
    return tf_l, {
        "ts": float(int(ts_min) * 60),
        "o": round(op, 5),
        "h": round(hi, 5),
        "l": round(lo, 5),
        "c": round(cl, 5),
        "v": float(tb.get("volume") or 0.0),
    }


def _decode_ctrader_ticks(tick_data: list[dict]) -> list[dict]:
    """Decode ProtoOAGetTickDataRes.tickData (newest-first, delta timestamp ms, tick/100000)."""
    if not tick_data:
        return []
    out: list[dict] = []
    abs_ts = 0
    for i, item in enumerate(tick_data):
        if not isinstance(item, dict) or item.get("timestamp") is None or item.get("tick") is None:
            continue
        raw_ts = int(item["timestamp"])
        if i == 0:
            abs_ts = raw_ts
        else:
            abs_ts = (abs_ts + raw_ts) if raw_ts <= 0 else (abs_ts - raw_ts)
        price = round(float(item["tick"]) / 100000.0, 5)
        if price > 0 and abs_ts > 0:
            out.append({"ts_ms": abs_ts, "price": price})
    out.sort(key=lambda x: x["ts_ms"])
    return out


def _upsert_ctrader_bar(sym_u: str, tf_l: str, bar: dict) -> None:
    key = (sym_u, tf_l)
    cap = 1500 if IS_CLOUD else 3000
    arr = CTRADER_BARS.get(key)
    if arr is None:
        CTRADER_BARS[key] = [bar]
        return
    ts = bar["ts"]
    if arr and ts > arr[-1]["ts"]:
        arr.append(bar)
    elif arr and ts == arr[-1]["ts"]:
        arr[-1] = bar
    else:
        for idx in range(len(arr) - 1, -1, -1):
            if arr[idx]["ts"] == ts:
                arr[idx] = bar
                break
            if arr[idx]["ts"] < ts:
                arr.insert(idx + 1, bar)
                break
        else:
            arr.insert(0, bar)
    if len(arr) > cap:
        del arr[:-cap]


def _ct_rpc(pt_req: int, payload: dict, timeout: float = 8.0) -> tuple[dict | None, str]:
    """Thread-safe RPC over the active authenticated cTrader Open API JSON WebSocket."""
    global CTRADER_MSG_SEQ
    with LOCK:
        send_fn = CTRADER_SEND_FN
        if send_fn is None or not WS_STATUS.get("ctrader"):
            return None, "cTrader WS not connected"
        CTRADER_MSG_SEQ += 1
        mid = f"rpc_{CTRADER_MSG_SEQ}"
        ev = threading.Event()
        slot: dict = {"ev": ev, "res": None, "err": ""}
        CTRADER_PENDING[mid] = slot
    try:
        send_fn(pt_req, payload, mid)
        if not ev.wait(timeout=timeout):
            return None, f"cTrader RPC timeout ({pt_req})"
        if slot["err"]:
            return None, str(slot["err"])
        return slot["res"], ""
    except Exception as exc:
        return None, str(exc)
    finally:
        with LOCK:
            CTRADER_PENDING.pop(mid, None)


def fetch_ctrader_trendbars(sym_u: str, tf_l: str, count: int = 600) -> list[dict]:
    """Fetch historical ProtoOAGetTrendbarsReq (2137) + merge live ProtoOASpotEvent trendbars."""
    if sym_u in ("BTC", "ETH") or tf_l not in CTRADER_TF_MAP:
        return []
    with LOCK:
        sym_meta = CTRADER_SYM_IDS.get(sym_u)
        acc_id = CTRADER_ACC_ID
        ws_ok = bool(WS_STATUS.get("ctrader"))
    if not (ws_ok and sym_meta and acc_id > 0):
        return []
    s_id, _b_nm = sym_meta
    period_id, tf_sec = CTRADER_TF_MAP[tf_l]
    cnt_eff = max(10, min(5000, int(count)))
    to_ms = int(time.time() * 1000)
    span_mult = 3.5 if tf_l in ("m1", "m3", "m5", "m15", "m30") else 1.8
    from_ms = max(0, to_ms - int(tf_sec * max(cnt_eff + 20, 60) * 1000 * span_mult))
    res, _err = _ct_rpc(2137, {
        "ctidTraderAccountId": acc_id,
        "symbolId": s_id,
        "period": period_id,
        "fromTimestamp": from_ms,
        "toTimestamp": to_ms,
        "count": cnt_eff,
    }, timeout=8.0)
    merged: dict[float, dict] = {}
    if isinstance(res, dict):
        for tb in (res.get("trendbar") or []):
            dec = _decode_ctrader_trendbar(tb, fallback_period=period_id)
            if dec and dec[0] == tf_l:
                merged[dec[1]["ts"]] = dec[1]
    with LOCK:
        for lb in (CTRADER_BARS.get((sym_u, tf_l)) or []):
            merged[lb["ts"]] = lb
    out = [merged[k] for k in sorted(merged.keys())]
    if len(out) > cnt_eff:
        out = out[-cnt_eff:]
    return out


def fetch_ctrader_ticks(sym_u: str, from_ms: int, to_ms: int, quote_type: str = "BID") -> dict:
    """Fetch historical ProtoOAGetTickDataReq (2145) ticks (clamped to Spotware's 1-week max)."""
    if sym_u in ("BTC", "ETH"):
        return {"symbol": sym_u, "supported": False, "ticks": [], "reason": "Crypto uses Binance/Hyperliquid trade tape."}
    with LOCK:
        sym_meta = CTRADER_SYM_IDS.get(sym_u)
        acc_id = CTRADER_ACC_ID
        ws_ok = bool(WS_STATUS.get("ctrader"))
        is_live = CTRADER_IS_LIVE
    if not (ws_ok and sym_meta and acc_id > 0):
        return {"symbol": sym_u, "supported": False, "ticks": [], "reason": "cTrader Open API not connected/authenticated."}
    s_id, b_nm = sym_meta
    qt_str = "ASK" if str(quote_type).upper() == "ASK" else "BID"
    qt_code = 2 if qt_str == "ASK" else 1
    end_eff = min(int(to_ms), 2147483646000)
    start_eff = max(0, min(int(from_ms), end_eff - 1000))
    if (end_eff - start_eff) > 604800000:
        start_eff = end_eff - 604800000
    res, err = _ct_rpc(2145, {
        "ctidTraderAccountId": acc_id,
        "symbolId": s_id,
        "type": qt_code,
        "fromTimestamp": start_eff,
        "toTimestamp": end_eff,
    }, timeout=10.0)
    if res is None:
        return {"symbol": sym_u, "supported": False, "ticks": [], "reason": err}
    ticks = _decode_ctrader_ticks(res.get("tickData") or [])
    env_tag = "Live" if is_live else "Demo"
    return {
        "symbol": sym_u,
        "supported": True,
        "is_live": is_live,
        "quote_type": qt_str,
        "has_more": bool(res.get("hasMore")),
        "count": len(ticks),
        "ticks": ticks,
        "source": f"cTrader {env_tag} Historical Ticks ({b_nm}, {qt_str}, no aggressor side)",
    }


def _ctrader_ws_loop() -> None:
    """cTrader Open API 2.0 JSON WS: Live Account priority, L2 DOM (2156/2155), Spots (2127/2131), Trendbars (2135/2137/2138), Ticks (2145/2146)."""
    global TRADFI_NEXT_TID, CTRADER_SEND_FN, CTRADER_ACC_ID, CTRADER_IS_LIVE
    backoff = 2.0
    while True:
        cid = str(FEEDS.get("ctrader_client_id") or "").strip()
        csec = str(FEEDS.get("ctrader_client_secret") or "").strip()
        tok = str(FEEDS.get("ctrader_access_token") or "").strip()
        acc_s = str(FEEDS.get("ctrader_account_id") or "").strip()
        env = str(FEEDS.get("ctrader_env") or "live").lower()
        if not (cid and csec and tok):
            time.sleep(3.0)
            continue
        acc_id = int(acc_s) if acc_s.isdigit() else 0
        host = "live.ctraderapi.com" if env == "live" else "demo.ctraderapi.com"
        sock = None
        ct_sock_lock = threading.Lock()
        try:
            ctx = _SHARED_SSL_CTX
            raw = socket.create_connection((host, 5036), timeout=10.0)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            sock = ctx.wrap_socket(raw, server_hostname=host)
            sock.settimeout(30.0)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            sock.sendall((
                f"GET / HTTP/1.1\r\nHost: {host}:5036\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: {eng.UA}\r\n\r\n"
            ).encode("ascii"))
            head = b""
            while b"\r\n\r\n" not in head:
                ch = sock.recv(4096)
                if not ch:
                    raise EOFError("ctrader EOF")
                head += ch
            if b"101" not in head.split(b"\r\n", 1)[0]:
                raise RuntimeError("ctrader WS failed")
            buf = bytearray(head.split(b"\r\n\r\n", 1)[1])

            def _ct_send(pt: int, payload: dict, mid: str = "1"):
                frame = json.dumps({"clientMsgId": mid, "payloadType": pt, "payload": payload})
                with ct_sock_lock:
                    _ws_send_frame(sock, 1, frame)

            _ct_send(2100, {"clientId": cid, "clientSecret": csec}, "app_auth")
            id_to_syms: dict[int, tuple[str, list[str]]] = {}  # symbolId -> (broker_name, [gex_syms])
            pending_tb_subs: list[int] = []
            last_hb = time.time()
            frag_parts: list[bytes] = []
            while True:
                if (time.time() - last_hb) >= 15.0:
                    with ct_sock_lock:
                        _ws_send_frame(sock, 1, '{"payloadType":51}')
                    last_hb = time.time()
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    with ct_sock_lock:
                        _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                else:
                    continue
                msg = json.loads(txt)
                pt = int(msg.get("payloadType") or 0)
                mid_in = str(msg.get("clientMsgId") or "")
                p = msg.get("payload") or {}
                if pt == 2142:
                    err_desc = f"{p.get('errorCode')}: {p.get('description')}"
                    print(f"[ctrader-ws] OA error: {err_desc}", flush=True)
                    with LOCK:
                        slot_e = CTRADER_PENDING.get(mid_in)
                        if slot_e is not None:
                            slot_e["err"] = err_desc
                            slot_e["ev"].set()
                        else:
                            CTRADER_META["error"] = err_desc
                    if "INVALID_ACCESS_TOKEN" in err_desc or "CH_ACCESS_TOKEN_INVALID" in err_desc:
                        break
                elif pt in (2138, 2146):
                    with LOCK:
                        slot_r = CTRADER_PENDING.get(mid_in)
                        if slot_r is not None:
                            slot_r["res"] = p
                            slot_r["ev"].set()
                elif pt == 2165:
                    continue
                elif pt == 2101:
                    if acc_id > 0:
                        _ct_send(2102, {"ctidTraderAccountId": acc_id, "accessToken": tok}, "acc_auth")
                    else:
                        _ct_send(2149, {"accessToken": tok}, "acc_list")
                elif pt == 2150:
                    accs = p.get("ctidTraderAccount") or []
                    with LOCK:
                        CTRADER_META["accounts"] = len(accs)
                    chosen, sel_err = _select_ctrader_account(accs, configured_env=env)
                    if not chosen:
                        print(f"[ctrader-ws] {sel_err}", flush=True)
                        with LOCK:
                            CTRADER_META["error"] = sel_err
                            CTRADER_META["is_live"] = False
                        time.sleep(30.0)
                        break
                    acc_id = int(chosen.get("ctidTraderAccountId") or 0)
                    want_env = "live" if chosen.get("isLive") else "demo"
                    try:
                        disk = json.loads(FEEDS_PATH.read_text(encoding="utf-8")) if FEEDS_PATH.exists() else {}
                        disk["ctrader_account_id"] = str(acc_id)
                        disk["ctrader_env"] = want_env
                        FEEDS_PATH.write_text(json.dumps(disk, indent=2), encoding="utf-8")
                        FEEDS["ctrader_account_id"] = str(acc_id)
                        FEEDS["ctrader_env"] = want_env
                    except Exception:
                        pass
                    if want_env != env:
                        print(f"[ctrader-ws] Discovered account {acc_id} ({want_env}), switching host...", flush=True)
                        break
                    _ct_send(2102, {"ctidTraderAccountId": acc_id, "accessToken": tok}, "acc_auth")
                elif pt == 2103:
                    is_live_acc = (env == "live")
                    with LOCK:
                        WS_STATUS["ctrader"] = True
                        CTRADER_SEND_FN = _ct_send
                        CTRADER_ACC_ID = acc_id
                        CTRADER_IS_LIVE = is_live_acc
                        CTRADER_META["is_live"] = is_live_acc
                        CTRADER_META["error"] = ""
                    backoff = 2.0
                    print(f"[ctrader-ws] Authenticated {'LIVE' if is_live_acc else 'DEMO'} account {acc_id} on {host}", flush=True)
                    _ct_send(2114, {"ctidTraderAccountId": acc_id}, "syms")
                elif pt == 2115:
                    sub_ids = []
                    matched_names = []
                    sym_id_map: dict[str, tuple[int, str]] = {}
                    for s_obj in (p.get("symbol") or []):
                        s_nm = str(s_obj.get("symbolName") or "").upper().strip()
                        s_id = int(s_obj.get("symbolId") or 0)
                        if s_id <= 0 or not s_nm:
                            continue
                        # Never touch crypto symbols on cTrader
                        if any(k in s_nm for k in ("BTC", "ETH", "SOL", "XRP", "DOGE", "CRYPTO")):
                            continue
                        hits = [g_sym for g_sym, aliases in CTRADER_SYM_ALIASES.items() if s_nm in aliases]
                        if hits:
                            id_to_syms[s_id] = (s_nm, hits)
                            sub_ids.append(s_id)
                            matched_names.append(f"{s_nm}->{hits[0]}")
                            for gs in hits:
                                prev_m = sym_id_map.get(gs)
                                if prev_m is None or s_nm == gs:
                                    sym_id_map[gs] = (s_id, s_nm)
                    pending_tb_subs = list(sub_ids)
                    with LOCK:
                        CTRADER_SYM_IDS.clear()
                        CTRADER_SYM_IDS.update(sym_id_map)
                        CTRADER_META["symbols"] = sorted(set(matched_names))
                        CTRADER_META["trendbars_syms"] = sorted(sym_id_map.keys())
                    print(f"[ctrader-ws] Subscribing {len(sub_ids)} non-crypto symbols (L2+Spot+Trendbars): {matched_names[:12]}", flush=True)
                    if sub_ids:
                        _ct_send(2156, {"ctidTraderAccountId": acc_id, "symbolId": sub_ids}, "depth_sub")
                        _ct_send(2127, {"ctidTraderAccountId": acc_id, "symbolId": sub_ids, "subscribeToSpotTimestamp": True}, "spot_sub")
                elif pt == 2128:
                    # Spot subscription confirmed -> subscribe live M1 & M5 trendbars (2135 requires active 2127 first!)
                    if pending_tb_subs:
                        tb_ids = list(pending_tb_subs)
                        pending_tb_subs.clear()
                        for s_id in tb_ids:
                            _ct_send(2135, {"ctidTraderAccountId": acc_id, "symbolId": s_id, "period": 1}, f"tb_m1_{s_id}")
                            _ct_send(2135, {"ctidTraderAccountId": acc_id, "symbolId": s_id, "period": 5}, f"tb_m5_{s_id}")
                            if len(tb_ids) > 15:
                                time.sleep(0.025)
                elif pt == 2131:
                    s_id = int(p.get("symbolId") or 0)
                    meta = id_to_syms.get(s_id)
                    if not meta:
                        continue
                    b_nm, g_syms = meta
                    bid_r = p.get("bid")
                    ask_r = p.get("ask")
                    tb_list = p.get("trendbar") or []
                    now_t = time.time()
                    bid_v = float(bid_r) / 100000.0 if bid_r is not None else 0.0
                    ask_v = float(ask_r) / 100000.0 if ask_r is not None else 0.0
                    ct_pub_list: list[tuple[str, float, float, str, float, float]] = []
                    with LOCK:
                        WS_STATUS["ctrader_last"] = now_t
                        if tb_list:
                            for tb in tb_list:
                                dec = _decode_ctrader_trendbar(tb)
                                if dec:
                                    tf_tb, bar_tb = dec
                                    for gs in g_syms:
                                        _upsert_ctrader_bar(gs, tf_tb, bar_tb)
                        for gs in g_syms:
                            spec_c = TRADFI_TV_SPEC.get(gs)
                            tv_k = spec_c[0] if spec_c else gs
                            prev_q = dict(TRADFI_QUOTES.get(tv_k) or {})
                            cur_q = dict(prev_q)
                            if bid_v > 0:
                                cur_q["bid"] = bid_v
                            if ask_v > 0:
                                cur_q["ask"] = ask_v
                            b_eff = float(cur_q.get("bid") or 0.0)
                            a_eff = float(cur_q.get("ask") or 0.0)
                            if b_eff > 0 and a_eff >= b_eff:
                                mid_v = (b_eff + a_eff) * 0.5
                                prev_lp = float(prev_q.get("lp") or 0.0)
                                cur_q["lp"] = mid_v
                                cur_q["ts"] = now_t
                                cur_q["ct_src"] = b_nm
                                if CTRADER_IS_LIVE and gs not in _FUT_OR_IDX_EXCL:
                                    CTRADER_QUOTES[gs] = {"bid": b_eff, "ask": a_eff, "mid": mid_v, "ts": now_t, "source": f"cTrader {b_nm}"}
                                if gs in _FUT_OR_IDX_EXCL:
                                    continue
                                TRADFI_QUOTES[tv_k] = cur_q
                                if prev_lp > 0 and mid_v != prev_lp:
                                    tid = TRADFI_NEXT_TID
                                    TRADFI_NEXT_TID += 1
                                    TRADFI_TAPE[tv_k].append({
                                        "id": tid,
                                        "ts_ms": int(p.get("timestamp") or (now_t * 1000)),
                                        "p": mid_v,
                                        "q": 1.0,
                                        "m": (mid_v < prev_lp),
                                        "real_vol": False,
                                    })
                                    TRADFI_TAPE_SEQ[tv_k] += 1
                                    DESK_COND.notify_all()
                                if CTRADER_IS_LIVE:
                                    ct_pub_list.append((gs, mid_v, float(p.get("timestamp") or (now_t * 1000)) / 1000.0, b_nm, b_eff, a_eff))
                    for gs_p, mid_p, ts_p, b_nm_p, b_ef_p, a_ef_p in ct_pub_list:
                        _publish_ws_tick(
                            gs_p, mid_p, ts_p, f"cTrader Live {b_nm_p}",
                            "CTRADER LIVE" if _is_market_open_now(gs_p, now_t)[0] else "CLOSED",
                            "ctrader", bid=b_ef_p, ask=a_ef_p, is_trade=False,
                        )
                elif pt == 2155:
                    s_id = int(p.get("symbolId") or 0)
                    meta = id_to_syms.get(s_id)
                    if not meta:
                        continue
                    b_nm, g_syms = meta
                    now_t = time.time()
                    with LOCK:
                        WS_STATUS["ctrader_last"] = now_t
                        primary_gs = g_syms[0]
                        bk = CTRADER_DEPTH_BOOK.setdefault(primary_gs, {"sym_name": b_nm, "bids": {}, "asks": {}, "ts": now_t})
                        bk["ts"] = now_t
                        for qid in (p.get("deletedQuotes") or []):
                            bk["bids"].pop(qid, None)
                            bk["asks"].pop(qid, None)
                        for nq in (p.get("newQuotes") or []):
                            qid = nq.get("id")
                            raw_sz = float(nq.get("size") or 0.0) / 100.0
                            if nq.get("bid") is not None:
                                bk["bids"][qid] = {"price": float(nq["bid"]) / 100000.0, "size": raw_sz}
                            elif nq.get("ask") is not None:
                                bk["asks"][qid] = {"price": float(nq["ask"]) / 100000.0, "size": raw_sz}
                        for gs in g_syms:
                            CTRADER_DEPTH_BOOK[gs] = bk
                            spec_c = TRADFI_TV_SPEC.get(gs)
                            if spec_c:
                                TRADFI_DEPTH_SEQ[spec_c[0]] += 1
                        ct_b_snap = sorted([(x["price"], x["size"]) for x in bk["bids"].values() if x["size"] > 0], key=lambda r: -r[0])[:20]
                        ct_a_snap = sorted([(x["price"], x["size"]) for x in bk["asks"].values() if x["size"] > 0], key=lambda r: r[0])[:20]
        except Exception as _ct_e:
            print(f"[ctrader-ws] reconnect: {_ct_e}", flush=True)
            with LOCK:
                CTRADER_META["error"] = str(_ct_e)
        finally:
            with LOCK:
                WS_STATUS["ctrader"] = False
                CTRADER_SEND_FN = None
                CTRADER_IS_LIVE = False
                CTRADER_META["is_live"] = False
                for _mid_k, _sl in list(CTRADER_PENDING.items()):
                    _sl["err"] = "cTrader WS disconnected"
                    _sl["ev"].set()
                CTRADER_PENDING.clear()
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(15.0, backoff * 1.5)


def _capital_rest_base(env: str = "live") -> str:
    return "https://demo-api-capital.backend-capital.com" if str(env).lower() == "demo" else "https://api-capital.backend-capital.com"


def _capital_get_session(force: bool = False) -> tuple[str, str, str]:
    """Authenticate POST /api/v1/session -> (CST, X-SECURITY-TOKEN, env), single-flight cached 8 min w/ 403/429 cooldown."""
    global _CAPITAL_AUTH_FAIL_UNTIL
    api_key = str(FEEDS.get("capital_api_key") or "").strip()
    ident = str(FEEDS.get("capital_identifier") or "").strip()
    pwd = str(FEEDS.get("capital_password") or "").strip()
    env = str(FEEDS.get("capital_env") or "live").lower()
    if not (api_key and ident and pwd):
        return "", "", env
    now_t = time.time()
    with LOCK:
        if (not force) and CAPITAL_SESS.get("cst") and CAPITAL_SESS.get("sec") and CAPITAL_SESS.get("env") == env and (now_t - float(CAPITAL_SESS.get("ts") or 0.0)) < 480.0:
            return str(CAPITAL_SESS["cst"]), str(CAPITAL_SESS["sec"]), env
        if now_t < _CAPITAL_AUTH_FAIL_UNTIL:
            return "", "", env
    with _CAPITAL_AUTH_LOCK:
        now_t = time.time()
        with LOCK:
            if (not force) and CAPITAL_SESS.get("cst") and CAPITAL_SESS.get("sec") and CAPITAL_SESS.get("env") == env and (now_t - float(CAPITAL_SESS.get("ts") or 0.0)) < 480.0:
                return str(CAPITAL_SESS["cst"]), str(CAPITAL_SESS["sec"]), env
            if now_t < _CAPITAL_AUTH_FAIL_UNTIL:
                return "", "", env
        base = _capital_rest_base(env)
        payload = json.dumps({"identifier": ident, "password": pwd, "encryptedPassword": False}).encode("utf-8")
        req = urllib.request.Request(
            f"{base}/api/v1/session",
            data=payload,
            method="POST",
            headers={"Content-Type": "application/json", "X-CAP-API-KEY": api_key, "Accept": "application/json", "User-Agent": eng.UA},
        )
        try:
            with urllib.request.urlopen(req, timeout=8.0) as r:
                cst = str(r.headers.get("CST") or "").strip()
                sec = str(r.headers.get("X-SECURITY-TOKEN") or "").strip()
            if not (cst and sec):
                with LOCK:
                    CAPITAL_META["error"] = "Capital.com session missing CST/X-SECURITY-TOKEN"
                return "", "", env
            with LOCK:
                CAPITAL_SESS.update({"cst": cst, "sec": sec, "ts": time.time(), "env": env})
                CAPITAL_META["error"] = ""
                CAPITAL_META["env"] = env
            return cst, sec, env
        except urllib.error.HTTPError as e:
            with LOCK:
                CAPITAL_META["error"] = f"Capital.com auth HTTP {e.code}"
                if e.code in (403, 429):
                    _CAPITAL_AUTH_FAIL_UNTIL = time.time() + 60.0
            return "", "", env
        except Exception as e:
            with LOCK:
                CAPITAL_META["error"] = str(e)
            return "", "", env


def _fetch_capital_quote(sym_u: str) -> dict | None:
    """Single-authority Capital.com quote (WS CAPITAL_QUOTES -> REST /api/v1/markets/{epic} -> CAPITAL_BARS last close)."""
    epic = CAPITAL_EPIC_MAP.get(sym_u)
    if not epic or not (FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password")):
        return None
    now_t = time.time()
    mkt_open = _is_market_open_now(sym_u, now_t)[0]
    cap_env_lbl = "Demo" if FEEDS.get("capital_env") == "demo" else "Live"
    with LOCK:
        ws_q = dict(CAPITAL_QUOTES.get(epic) or {})
        ws_ok = bool(WS_STATUS.get("capital"))
        mc = _CAPITAL_MKT_CACHE.get(epic)
    if ws_q and float(ws_q.get("mid") or 0.0) > 0:
        if (ws_ok and (now_t - float(ws_q.get("ts") or 0.0)) < 30.0) or (not mkt_open and ws_q.get("is_ws")):
            return ws_q
    ttl = 2.0 if mkt_open else 30.0
    if mc and (now_t - mc[0]) < ttl:
        return mc[1]
    cst, sec, env = _capital_get_session(force=False)
    if cst and sec:
        base = _capital_rest_base(env)
        req = urllib.request.Request(
            f"{base}/api/v1/markets/{urllib.parse.quote(epic, safe='')}",
            headers={"CST": cst, "X-SECURITY-TOKEN": sec, "Accept": "application/json", "User-Agent": eng.UA},
        )
        try:
            with urllib.request.urlopen(req, timeout=5.0) as r:
                j = json.loads(r.read().decode("utf-8"))
            snap = j.get("snapshot") or {}
            bid_v = float(snap.get("bid") or 0.0)
            ask_v = float(snap.get("offer") or snap.get("ask") or 0.0)
            if bid_v > 0 and ask_v >= bid_v:
                mid_v = (bid_v + ask_v) * 0.5
                q_ts = _parse_iso_ts(snap.get("updateTimeUTC") or snap.get("updateTime") or "") or now_t
                out = {"bid": bid_v, "ask": ask_v, "mid": mid_v, "ts": q_ts, "source": f"Capital.com {cap_env_lbl} {epic}"}
                with LOCK:
                    _CAPITAL_MKT_CACHE[epic] = (now_t, out)
                    if len(_CAPITAL_MKT_CACHE) > 30:
                        for ok_c in sorted(_CAPITAL_MKT_CACHE, key=lambda k: _CAPITAL_MKT_CACHE[k][0])[:-30]:
                            _CAPITAL_MKT_CACHE.pop(ok_c, None)
                    prev_wq = CAPITAL_QUOTES.get(epic)
                    if not prev_wq or q_ts >= float(prev_wq.get("ts") or 0.0):
                        CAPITAL_QUOTES[epic] = out
                return out
        except Exception:
            pass
    # Fallback to latest Capital.com candle close (keeps spot 100% locked to SuperChart candles!)
    with LOCK:
        cb = list(CAPITAL_BARS.get((epic, "m5")) or CAPITAL_BARS.get((epic, "m1")) or [])
    if cb:
        lb = cb[-1]
        cl_v = float(lb.get("c") or 0.0)
        if cl_v > 0:
            return {"bid": cl_v, "ask": cl_v, "mid": cl_v, "ts": float(lb.get("ts") or now_t), "source": f"Capital.com {cap_env_lbl} {epic} (bar)"}
    return ws_q if (ws_q and float(ws_q.get("mid") or 0.0) > 0) else None


def _decode_capital_price_row(row: dict) -> dict | None:
    """Decode Capital.com REST /api/v1/prices row into canonical mid-OHLC + tick volume bar."""
    if not isinstance(row, dict):
        return None
    ts_s = str(row.get("snapshotTimeUTC") or row.get("snapshotTime") or "").strip()
    if not ts_s:
        return None
    try:
        ts_val = dt.datetime.strptime(ts_s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc).timestamp()
    except Exception:
        return None

    def _mid(obj) -> float:
        if not isinstance(obj, dict):
            return 0.0
        b = float(obj.get("bid") or 0.0)
        a = float(obj.get("ask") or 0.0)
        if b > 0 and a >= b:
            return (b + a) * 0.5
        return b or a

    op = _mid(row.get("openPrice"))
    hi = _mid(row.get("highPrice"))
    lo = _mid(row.get("lowPrice"))
    cl = _mid(row.get("closePrice"))
    if cl <= 0:
        return None
    if op <= 0:
        op = cl
    hi = max(hi if hi > 0 else cl, op, cl)
    lo = min(lo if lo > 0 else cl, op, cl)
    return {"ts": float(ts_val), "o": round(op, 5), "h": round(hi, 5), "l": round(lo, 5), "c": round(cl, 5), "v": float(row.get("lastTradedVolume") or 0.0)}


def _decode_capital_ws_ohlc(p: dict) -> tuple[str, str, dict] | None:
    """Decode Capital.com WS ohlc.event payload -> (epic, tf_l, bar)."""
    if not isinstance(p, dict):
        return None
    epic = str(p.get("epic") or "").upper().strip()
    tf_l = CAPITAL_RES_TO_TF.get(str(p.get("resolution") or "").upper().strip(), "")
    if not (epic and tf_l):
        return None
    t_raw = p.get("t")
    cl = float(p.get("c") or 0.0)
    if t_raw is None or cl <= 0:
        return None
    ts_s = float(t_raw) / 1000.0 if float(t_raw) > 1e12 else float(t_raw)
    op = float(p.get("o") or cl)
    hi = max(float(p.get("h") or cl), op, cl)
    lo = min(float(p.get("l") or cl), op, cl)
    return epic, tf_l, {"ts": ts_s, "o": round(op, 5), "h": round(hi, 5), "l": round(lo, 5), "c": round(cl, 5), "v": float(p.get("volume") or 0.0)}


def _upsert_capital_bar(epic: str, tf_l: str, bar: dict) -> None:
    key = (epic, tf_l)
    cap = 1500 if IS_CLOUD else 3000
    arr = CAPITAL_BARS.get(key)
    if arr is None:
        CAPITAL_BARS[key] = [bar]
        return
    ts = bar["ts"]
    if arr and ts > arr[-1]["ts"]:
        arr.append(bar)
    elif arr and ts == arr[-1]["ts"]:
        arr[-1] = bar
    else:
        for idx in range(len(arr) - 1, -1, -1):
            if arr[idx]["ts"] == ts:
                arr[idx] = bar
                break
            if arr[idx]["ts"] < ts:
                arr.insert(idx + 1, bar)
                break
        else:
            arr.insert(0, bar)
    if len(arr) > cap:
        del arr[:-cap]


def fetch_capital_candles(sym_u: str, tf_l: str, count: int = 500) -> list[dict]:
    """Fetch Capital.com REST historical OHLC + merge live WS ohlc.event bars."""
    epic = CAPITAL_EPIC_MAP.get(sym_u)
    if not epic or tf_l not in CAPITAL_TF_MAP or sym_u in ("BTC", "ETH"):
        return []
    res_nm, tf_sec = CAPITAL_TF_MAP[tf_l]
    cnt_eff = max(1, min(1000, int(count) * (3 if tf_l == "m3" else 1)))
    rows_out: dict[float, dict] = {}
    for attempt in range(2):
        cst, sec, env = _capital_get_session(force=(attempt > 0))
        if not (cst and sec):
            break
        base = _capital_rest_base(env)
        url = f"{base}/api/v1/prices/{urllib.parse.quote(epic, safe='')}?resolution={res_nm}&max={cnt_eff}"
        req = urllib.request.Request(url, headers={"CST": cst, "X-SECURITY-TOKEN": sec, "Accept": "application/json", "User-Agent": eng.UA})
        try:
            with urllib.request.urlopen(req, timeout=8.0) as r:
                data = json.loads(r.read().decode("utf-8"))
            for rw in (data.get("prices") or []):
                dec = _decode_capital_price_row(rw)
                if dec:
                    rows_out[dec["ts"]] = dec
            break
        except urllib.error.HTTPError as e:
            if e.code == 401 and attempt == 0:
                continue
            with LOCK:
                CAPITAL_META["error"] = f"Capital.com prices HTTP {e.code} ({epic})"
            break
        except Exception as e:
            with LOCK:
                CAPITAL_META["error"] = str(e)
            break
    src_tf = "m1" if tf_l == "m3" else tf_l
    with LOCK:
        for lb in (CAPITAL_BARS.get((epic, src_tf)) or []):
            rows_out[lb["ts"]] = lb
    out = [rows_out[k] for k in sorted(rows_out.keys())]
    if out:
        lb_c = out[-1]
        c_mid = float(lb_c.get("c") or 0.0)
        c_ts = float(lb_c.get("ts") or 0.0)
        cap_env_lbl = "Demo" if FEEDS.get("capital_env") == "demo" else "Live"
        with LOCK:
            prev_q = dict(CAPITAL_QUOTES.get(epic) or {})
        q_mid_live = float(prev_q.get("mid") or 0.0)
        if tf_l not in ("m1", "m3", "m5") and q_mid_live > 0 and c_mid > 0 and abs(q_mid_live - c_mid) / c_mid < 0.02:
            if float(prev_q.get("ts") or 0.0) >= c_ts:
                lb_upd = dict(lb_c)
                lb_upd["c"] = round(q_mid_live, 5)
                lb_upd["h"] = max(float(lb_upd["h"]), lb_upd["c"])
                lb_upd["l"] = min(float(lb_upd["l"]), lb_upd["c"])
                out[-1] = lb_upd
                c_mid = lb_upd["c"]
        if c_mid > 0:
            with LOCK:
                prev_q2 = CAPITAL_QUOTES.get(epic)
                if not prev_q2 or (not prev_q2.get("is_ws") and c_ts >= float(prev_q2.get("ts") or 0.0)):
                    CAPITAL_QUOTES[epic] = {"bid": c_mid, "ask": c_mid, "mid": c_mid, "ts": c_ts, "source": f"Capital.com {cap_env_lbl} {epic} (bar)", "is_ws": False}
    if tf_l == "m3" and out:
        out = _aggregate_ohlcv(out, tf_sec)
    if len(out) > count:
        out = out[-count:]
    return out


def _capital_ws_loop() -> None:
    """Capital.com 0ms JSON WebSocket streaming (marketData.subscribe + OHLCMarketData.subscribe for non-crypto CFDs)."""
    global TRADFI_NEXT_TID
    backoff = 3.0
    sub_epics = sorted(CAPITAL_EPIC_TO_SYMS.keys())
    while True:
        if not (FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password")):
            time.sleep(5.0)
            continue
        cst, sec, env = _capital_get_session(force=False)
        if not (cst and sec):
            time.sleep(min(30.0, backoff))
            backoff = min(30.0, backoff * 1.5)
            continue
        sock = None
        try:
            host = "api-streaming-capital.backend-capital.com"
            raw = socket.create_connection((host, 443), timeout=10.0)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            sock = _SHARED_SSL_CTX.wrap_socket(raw, server_hostname=host)
            sock.settimeout(75.0)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            sock.sendall((
                f"GET /connect HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: {eng.UA}\r\n\r\n"
            ).encode("ascii"))
            head = b""
            while b"\r\n\r\n" not in head:
                ch = sock.recv(4096)
                if not ch:
                    raise EOFError("capital EOF")
                head += ch
            if b"101" not in head.split(b"\r\n", 1)[0]:
                raise RuntimeError("capital WS handshake failed")
            buf = bytearray(head.split(b"\r\n\r\n", 1)[1])

            def _cap_send(dest: str, payload: dict, cid: str):
                _ws_send_frame(sock, 1, json.dumps({"destination": dest, "correlationId": cid, "cst": cst, "securityToken": sec, "payload": payload}))

            # Capital.com enforces a strict 40-subscription cap per WS socket:
            # 19 epics * (quote + MINUTE_5) = 38 <= 40 (M1/M5/H1 forming bars update 0ms via quote ticks in _publish_ws_tick!).
            cap_epics = sub_epics[:20]
            _cap_send("marketData.subscribe", {"epics": cap_epics}, "cap_q")
            _cap_send("OHLCMarketData.subscribe", {"epics": cap_epics, "resolutions": ["MINUTE_5"], "type": "classic"}, "cap_o")
            with LOCK:
                WS_STATUS["capital"] = True
                CAPITAL_META["epics"] = len(cap_epics)
                CAPITAL_META["env"] = env
                CAPITAL_META["error"] = ""
            backoff = 3.0
            print(f"[capital-ws] Connected ({env}), subscribed {len(cap_epics)} epics ({len(cap_epics) * 2}/40 subs: quote + M5 OHLC)", flush=True)
            last_hb = time.time()
            frag_parts: list[bytes] = []
            while True:
                if (time.time() - last_hb) >= 55.0:
                    _ws_send_frame(sock, 1, json.dumps({"destination": "ping", "correlationId": "hb", "cst": cst, "securityToken": sec}))
                    last_hb = time.time()
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                else:
                    continue
                msg = json.loads(txt)
                dest = str(msg.get("destination") or "")
                p = msg.get("payload") or {}
                now_t = time.time()
                if dest == "quote":
                    epic = str(p.get("epic") or "").upper().strip()
                    g_syms = CAPITAL_EPIC_TO_SYMS.get(epic)
                    if not g_syms:
                        continue
                    bid_v = float(p.get("bid") or 0.0)
                    ask_v = float(p.get("ofr") or 0.0)
                    if bid_v > 0 and ask_v >= bid_v:
                        mid_v = (bid_v + ask_v) * 0.5
                        cap_env_lbl = "Demo" if env == "demo" else "Live"
                        with LOCK:
                            WS_STATUS["capital_last"] = now_t
                            CAPITAL_QUOTES[epic] = {"bid": bid_v, "ask": ask_v, "mid": mid_v, "ts": now_t, "source": f"Capital.com {cap_env_lbl} {epic}", "is_ws": True}
                        for gs in g_syms:
                            if gs in _FUT_OR_IDX_EXCL:
                                continue
                            mkt_cp_st = f"CAPITAL {cap_env_lbl.upper()}" if _is_market_open_now(gs, now_t)[0] else "CLOSED"
                            _publish_ws_tick(
                                gs, mid_v, now_t, f"Capital.com {cap_env_lbl} {epic}",
                                mkt_cp_st, "capital", bid=bid_v, ask=ask_v, is_trade=False,
                            )
                elif dest == "ohlc.event":
                    dec = _decode_capital_ws_ohlc(p)
                    if dec:
                        ep, tf_ev, bar_ev = dec
                        with LOCK:
                            cq_m = CAPITAL_QUOTES.get(ep) or {}
                            cb_b, cb_a = float(cq_m.get("bid") or 0.0), float(cq_m.get("ask") or 0.0)
                            if cb_b > 0 and cb_a > cb_b:
                                h_sp = (cb_a - cb_b) * 0.5
                                bar_ev = {
                                    "ts": bar_ev["ts"],
                                    "o": round(bar_ev["o"] + h_sp, 5),
                                    "h": round(bar_ev["h"] + h_sp, 5),
                                    "l": round(bar_ev["l"] + h_sp, 5),
                                    "c": round(bar_ev["c"] + h_sp, 5),
                                    "v": bar_ev["v"],
                                }
                            WS_STATUS["capital_last"] = now_t
                            _upsert_capital_bar(ep, tf_ev, bar_ev)
        except Exception as _cap_e:
            print(f"[capital-ws] reconnect: {_cap_e}", flush=True)
            with LOCK:
                CAPITAL_META["error"] = str(_cap_e)
        finally:
            with LOCK:
                WS_STATUS["capital"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(30.0, backoff * 1.5)


def _decode_bybit_trade(row: dict) -> tuple[str, dict] | None:
    """Decode Bybit v5 publicTrade item -> (sym_u, normalized trade). S='Sell' means taker Sell."""
    if not isinstance(row, dict):
        return None
    sym_r = str(row.get("s") or "").upper()
    sym_u = "BTC" if sym_r == "BTCUSDT" else ("ETH" if sym_r == "ETHUSDT" else "")
    if not sym_u:
        return None
    px = float(row.get("p") or 0.0)
    qty = float(row.get("v") or 0.0)
    if px <= 0 or qty <= 0:
        return None
    return sym_u, {"p": px, "q": qty, "T": int(row.get("T") or (time.time() * 1000)), "m": (str(row.get("S") or "") == "Sell")}


def _decode_okx_trade(row: dict) -> tuple[str, dict] | None:
    """Decode OKX v5 trades item -> (sym_u, normalized trade). side='sell' means taker Sell."""
    if not isinstance(row, dict):
        return None
    inst = str(row.get("instId") or "").upper()
    sym_u = "BTC" if inst == "BTC-USDT" else ("ETH" if inst == "ETH-USDT" else "")
    if not sym_u:
        return None
    px = float(row.get("px") or 0.0)
    qty = float(row.get("sz") or 0.0)
    if px <= 0 or qty <= 0:
        return None
    return sym_u, {"p": px, "q": qty, "T": int(row.get("ts") or (time.time() * 1000)), "m": (str(row.get("side") or "").lower() == "sell")}


def _decode_coinbase_match(msg: dict) -> tuple[str, dict] | None:
    """Decode Coinbase WS matches msg -> (sym_u, normalized trade). Maker side='buy' => taker Sell!"""
    if not isinstance(msg, dict) or msg.get("type") not in ("match", "last_match"):
        return None
    pid = str(msg.get("product_id") or "").upper()
    sym_u = "BTC" if pid == "BTC-USD" else ("ETH" if pid == "ETH-USD" else "")
    if not sym_u:
        return None
    px = float(msg.get("price") or 0.0)
    qty = float(msg.get("size") or 0.0)
    if px <= 0 or qty <= 0:
        return None
    t_str = str(msg.get("time") or "")
    try:
        ts_ms = int(dt.datetime.fromisoformat(t_str.replace("Z", "+00:00")).timestamp() * 1000) if t_str else int(time.time() * 1000)
    except Exception:
        ts_ms = int(time.time() * 1000)
    return sym_u, {"p": px, "q": qty, "T": ts_ms, "m": (str(msg.get("side") or "").lower() == "buy")}


def _crypto_multi_venue_stats(sym_u: str) -> list[dict]:
    """Summarize live executed orderflow across Binance, Bybit, OKX, and Coinbase."""
    if sym_u not in ("BTC", "ETH"):
        return []
    out: list[dict] = []
    with LOCK:
        bn_rows = list(WS_TRADES.get(sym_u) or ())[-120:]
        bn_ok = bool(WS_STATUS.get("binance"))
        extra = {v: (list(CRYPTO_EXCH_TRADES.get((sym_u, v)) or ()), bool(WS_STATUS.get(v))) for v in ("bybit", "okx", "coinbase")}
    for code, lbl, rows, ok in (
        ("BN", "Binance", bn_rows, bn_ok),
        ("BY", "Bybit", extra["bybit"][0], extra["bybit"][1]),
        ("OK", "OKX", extra["okx"][0], extra["okx"][1]),
        ("CB", "Coinbase", extra["coinbase"][0], extra["coinbase"][1]),
    ):
        buy_u = 0.0
        sell_u = 0.0
        last_p = 0.0
        for r in rows:
            pr = float(r.get("p") or 0.0)
            qr = float(r.get("q") or 0.0)
            usd = pr * qr
            if pr > 0:
                last_p = pr
            if r.get("m"):
                sell_u += usd
            else:
                buy_u += usd
        out.append({
            "code": code,
            "name": lbl,
            "live": ok,
            "count": len(rows),
            "last_px": round(last_p, 2) if last_p > 0 else None,
            "buy_usd": round(buy_u, 0),
            "sell_usd": round(sell_u, 0),
            "delta_usd": round(buy_u - sell_u, 0),
        })
    return out


def _bybit_ws_loop() -> None:
    """Bybit v5 Spot publicTrade WS (BTCUSDT, ETHUSDT, 0ms keyless)."""
    backoff = 2.0
    while True:
        sock = None
        try:
            sock, leftover = _ws_connect("stream.bybit.com", "/v5/public/spot", timeout=10.0)
            sock.settimeout(30.0)
            buf = bytearray(leftover)
            _ws_send_frame(sock, 1, json.dumps({"op": "subscribe", "args": ["publicTrade.BTCUSDT", "publicTrade.ETHUSDT"]}))
            with LOCK:
                WS_STATUS["bybit"] = True
            backoff = 2.0
            last_hb = time.time()
            frag_parts: list[bytes] = []
            while True:
                if (time.time() - last_hb) >= 20.0:
                    _ws_send_frame(sock, 1, '{"op":"ping"}')
                    last_hb = time.time()
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    msg = json.loads(b"".join(frag_parts).decode("utf-8", "ignore"))
                    frag_parts.clear()
                    data = msg.get("data")
                    if isinstance(data, list) and str(msg.get("topic") or "").startswith("publicTrade."):
                        now_t = time.time()
                        with LOCK:
                            WS_STATUS["bybit_last"] = now_t
                            for row in data:
                                dec = _decode_bybit_trade(row)
                                if dec:
                                    CRYPTO_EXCH_TRADES[(dec[0], "bybit")].append(dec[1])
        except Exception as _e:
            if "403" in str(_e) or "451" in str(_e):
                backoff = max(backoff, 60.0)
        finally:
            with LOCK:
                WS_STATUS["bybit"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(120.0, backoff * 1.6)


def _okx_ws_loop() -> None:
    """OKX v5 Spot public trades + 10ms bbo-tbt WS (port 443, Tokyo DC, 0ms keyless)."""
    backoff = 2.0
    while True:
        sock = None
        try:
            raw = socket.create_connection(("ws.okx.com", 443), timeout=10.0)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            sock = _SHARED_SSL_CTX.wrap_socket(raw, server_hostname="ws.okx.com")
            sock.settimeout(30.0)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            sock.sendall((
                "GET /ws/v5/public HTTP/1.1\r\nHost: ws.okx.com\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: {eng.UA}\r\n\r\n"
            ).encode("ascii"))
            head = b""
            while b"\r\n\r\n" not in head:
                ch = sock.recv(4096)
                if not ch:
                    raise EOFError("okx EOF")
                head += ch
            if b"101" not in head.split(b"\r\n", 1)[0]:
                raise RuntimeError(head.split(b"\r\n", 1)[0].decode("latin1", "ignore"))
            buf = bytearray(head.split(b"\r\n\r\n", 1)[1])
            _ws_send_frame(sock, 1, json.dumps({"op": "subscribe", "args": [
                {"channel": "trades", "instId": "BTC-USDT"},
                {"channel": "trades", "instId": "ETH-USDT"},
                {"channel": "bbo-tbt", "instId": "BTC-USDT"},
                {"channel": "bbo-tbt", "instId": "ETH-USDT"},
            ]}))
            with LOCK:
                WS_STATUS["okx"] = True
            backoff = 2.0
            last_hb = time.time()
            frag_parts: list[bytes] = []
            while True:
                if (time.time() - last_hb) >= 20.0:
                    _ws_send_frame(sock, 1, "ping")
                    last_hb = time.time()
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                    if txt == "pong":
                        continue
                    msg = json.loads(txt)
                    data = msg.get("data")
                    if isinstance(data, list) and (msg.get("arg") or {}).get("channel") == "trades":
                        now_t = time.time()
                        with LOCK:
                            WS_STATUS["okx_last"] = now_t
                            for row in data:
                                dec = _decode_okx_trade(row)
                                if dec:
                                    CRYPTO_EXCH_TRADES[(dec[0], "okx")].append(dec[1])
        except Exception as _e:
            if "403" in str(_e) or "451" in str(_e):
                backoff = max(backoff, 60.0)
        finally:
            with LOCK:
                WS_STATUS["okx"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(120.0, backoff * 1.6)


def _coinbase_ws_loop() -> None:
    """Coinbase Exchange WS matches channel (BTC-USD, ETH-USD, 0ms keyless; maker side inverted to taker)."""
    backoff = 2.0
    while True:
        sock = None
        try:
            sock, leftover = _ws_connect("ws-feed.exchange.coinbase.com", "/", timeout=10.0)
            sock.settimeout(30.0)
            buf = bytearray(leftover)
            _ws_send_frame(sock, 1, json.dumps({"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD"], "channels": ["matches"]}))
            with LOCK:
                WS_STATUS["coinbase"] = True
            backoff = 2.0
            frag_parts: list[bytes] = []
            while True:
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    msg = json.loads(b"".join(frag_parts).decode("utf-8", "ignore"))
                    frag_parts.clear()
                    dec = _decode_coinbase_match(msg)
                    if dec:
                        now_t = time.time()
                        with LOCK:
                            WS_STATUS["coinbase_last"] = now_t
                            CRYPTO_EXCH_TRADES[(dec[0], "coinbase")].append(dec[1])
        except Exception as _e:
            if "403" in str(_e) or "451" in str(_e):
                backoff = max(backoff, 60.0)
        finally:
            with LOCK:
                WS_STATUS["coinbase"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(120.0, backoff * 1.6)


def _read_varint(buf: bytes, pos: int) -> tuple[int, int]:
    res, shift = 0, 0
    ln = len(buf)
    while pos < ln and shift < 70:
        b = buf[pos]
        pos += 1
        res |= (b & 0x7F) << shift
        if not (b & 0x80):
            return res, pos
        shift += 7
    return res, pos


def _decode_yahoo_pricing_pb(raw: bytes) -> dict:
    """Zero-dependency pure-Python decoder for Yahoo Streamer WS v2 PricingData protobuf."""
    out: dict = {}
    pos, ln = 0, len(raw)
    while pos < ln:
        tag, pos = _read_varint(raw, pos)
        fn, wt = tag >> 3, tag & 7
        if wt == 0:
            val, pos = _read_varint(raw, pos)
            if fn == 3:
                out["time"] = (val >> 1) ^ -(val & 1) if val > 10**13 else val
            elif fn == 7:
                out["marketHours"] = val
        elif wt == 2:
            sz, pos = _read_varint(raw, pos)
            seg = raw[pos:pos + sz]
            pos += sz
            if fn == 1:
                out["id"] = seg.decode("utf-8", "ignore")
        elif wt == 5:
            if pos + 4 > ln:
                break
            fv = struct.unpack_from("<f", raw, pos)[0]
            pos += 4
            if math.isfinite(fv):
                if fn == 2:
                    out["price"] = float(fv)
                elif fn == 8:
                    out["changePercent"] = float(fv)
                elif fn == 23:
                    out["bid"] = float(fv)
                elif fn == 25:
                    out["ask"] = float(fv)
        elif wt == 1:
            pos += 8
        else:
            break
    return out


def _yahoo_ws_loop() -> None:
    """Keyless Yahoo Streamer WS v2 real-time push for US stocks/ETFs/indices/futures (0 crumb, works on Render!)."""
    tk_to_sym = {
        "^SPX": "SPX", "NQ=F": "NQ", "ES=F": "ES", "GC=F": "GOLD",
        "QQQ": "QQQ", "SPY": "SPY", "NVDA": "NVDA", "AAPL": "AAPL", "MSFT": "MSFT",
        "GOOGL": "GOOGL", "AMZN": "AMZN", "META": "META", "AVGO": "AVGO", "TSLA": "TSLA",
        "JPM": "JPM", "WMT": "WMT", "V": "V", "XOM": "XOM", "AMD": "AMD",
    }
    sub_list = list(tk_to_sym.keys())
    backoff = 2.0
    while True:
        sock = None
        try:
            raw = socket.create_connection(("streamer.finance.yahoo.com", 443), timeout=8.0)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            sock = _SHARED_SSL_CTX.wrap_socket(raw, server_hostname="streamer.finance.yahoo.com")
            sock.settimeout(45.0)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            sock.sendall((
                "GET /?version=2 HTTP/1.1\r\nHost: streamer.finance.yahoo.com\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nOrigin: https://finance.yahoo.com\r\nUser-Agent: {eng.UA}\r\n\r\n"
            ).encode("ascii"))
            head = b""
            while b"\r\n\r\n" not in head:
                ch = sock.recv(4096)
                if not ch:
                    raise EOFError("yahoo-ws EOF")
                head += ch
            if b"101" not in head.split(b"\r\n", 1)[0]:
                raise RuntimeError("yahoo-ws handshake failed")
            buf = bytearray(head.split(b"\r\n\r\n", 1)[1])
            _ws_send_frame(sock, 1, json.dumps({"subscribe": sub_list}))
            with LOCK:
                WS_STATUS["yahoo_ws"] = True
            backoff = 2.0
            print(f"[yahoo-ws] Connected, subscribed {len(sub_list)} tickers", flush=True)
            frag_parts: list[bytes] = []
            while True:
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                else:
                    continue
                now_t = time.time()
                try:
                    msg = json.loads(txt)
                    b64_pb = msg.get("message")
                except Exception:
                    b64_pb = txt.strip()
                if not b64_pb:
                    continue
                try:
                    pb = _decode_yahoo_pricing_pb(base64.b64decode(b64_pb))
                except Exception:
                    continue
                tid_s = str(pb.get("id") or "")
                sym_u = tk_to_sym.get(tid_s)
                px_v = float(pb.get("price") or 0.0)
                if not sym_u or px_v <= 0:
                    continue
                raw_tm = float(pb.get("time") or 0.0)
                ts_v = (raw_tm / 1000.0) if raw_tm > 1e12 else (raw_tm if raw_tm > 1e9 else now_t)
                bid_v = float(pb.get("bid") or 0.0) or None
                ask_v = float(pb.get("ask") or 0.0) or None
                mkt_o, mkt_s = _is_market_open_now(sym_u, now_t)
                with LOCK:
                    WS_STATUS["yahoo_ws_last"] = now_t
                    YAHOO_WS_QUOTES[sym_u] = {"mid": px_v, "bid": bid_v, "ask": ask_v, "ts": ts_v, "recv_ts": now_t, "source": f"Yahoo WS {tid_s}"}
                if mkt_o:
                    _publish_ws_tick(sym_u, px_v, ts_v, f"Yahoo WS {tid_s}", mkt_s, "yahoo_ws", bid=bid_v, ask=ask_v, is_trade=False)
        except Exception:
            pass
        finally:
            with LOCK:
                WS_STATUS["yahoo_ws"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(30.0, backoff * 1.5)


def _sina_futures_pusher_loop() -> None:
    """True keyless <50ms WebSocket push for CME NQ, CME ES, COMEX GC, London XAU (wss://hq.sinajs.cn/wskt)."""
    s_map = {"hf_NQ": ("NQ", "CME NQ"), "hf_ES": ("ES", "CME ES"), "hf_GC": ("GOLD", "COMEX GC")}
    backoff = 2.0
    while True:
        sock = None
        try:
            raw = socket.create_connection(("hq.sinajs.cn", 443), timeout=8.0)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            sock = _SHARED_SSL_CTX.wrap_socket(raw, server_hostname="hq.sinajs.cn")
            sock.settimeout(45.0)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            sock.sendall((
                "GET /wskt?list=hf_NQ,hf_ES,hf_GC,hf_XAU HTTP/1.1\r\n"
                "Host: hq.sinajs.cn\r\nOrigin: https://finance.sina.com.cn\r\n"
                "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
                f"User-Agent: {eng.UA}\r\n\r\n"
            ).encode("ascii"))
            head = b""
            while b"\r\n\r\n" not in head:
                ch = sock.recv(4096)
                if not ch:
                    raise EOFError("sina-ws EOF")
                head += ch
            if b"101" not in head.split(b"\r\n", 1)[0]:
                raise RuntimeError("sina-ws handshake failed")
            buf = bytearray(head.split(b"\r\n\r\n", 1)[1])
            with LOCK:
                WS_STATUS["sina_fut"] = True
            backoff = 2.0
            print("[sina-ws] Connected (wss://hq.sinajs.cn/wskt: hf_NQ, hf_ES, hf_GC, hf_XAU)", flush=True)
            last_hb = time.time()
            frag_parts: list[bytes] = []
            while True:
                if (time.time() - last_hb) >= 25.0:
                    _ws_send_frame(sock, 1, "")
                    last_hb = time.time()
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                else:
                    continue
                now_t = time.time()
                globex_open = _is_market_open_now("NQ", now_t)[0]
                parsed_updates: dict[str, dict] = {}
                for ln in txt.splitlines():
                    if "=" not in ln:
                        continue
                    code, body = ln.split("=", 1)
                    code = code.strip()
                    parts = body.strip().split(",")
                    if len(parts) < 12:
                        continue
                    try:
                        last_p = float(parts[0] or 0.0)
                        bid_p = float(parts[2] or 0.0)
                        ask_p = float(parts[3] or 0.0)
                        hi_p = float(parts[4] or 0.0)
                        lo_p = float(parts[5] or 0.0)
                        bid_sz = float(parts[10] or 0.0)
                        ask_sz = float(parts[11] or 0.0)
                    except Exception:
                        continue
                    if bid_p > 0 and ask_p >= bid_p:
                        parsed_updates[code] = {
                            "last": last_p or (bid_p + ask_p) * 0.5,
                            "bid": bid_p, "ask": ask_p,
                            "bid_sz": max(bid_sz, 1.0), "ask_sz": max(ask_sz, 1.0),
                            "high": hi_p, "low": lo_p,
                        }
                if parsed_updates:
                    with LOCK:
                        WS_STATUS["sina_fut"] = True
                        WS_STATUS["sina_fut_last"] = now_t
                        cur_bbo = dict((SINA_BBO_CACHE.get("_all") or (0.0, {}))[1])
                        cur_bbo.update(parsed_updates)
                        SINA_BBO_CACHE["_all"] = (now_t, cur_bbo)
                    if globex_open:
                        for scode, row in parsed_updates.items():
                            meta = s_map.get(scode)
                            if not meta:
                                continue
                            gsym, lbl = meta
                            bv, av = row["bid"], row["ask"]
                            mid_v = (bv + av) * 0.5
                            ref_chk = _resolve_authoritative_spot(gsym, allow_network=False)
                            if ref_chk <= 0 or abs(mid_v - ref_chk) / ref_chk <= 0.025:
                                _publish_ws_tick(gsym, mid_v, now_t, f"Sina WS {lbl} L1", "LIVE", "sina_fut", bid=bv, ask=av, is_trade=False)
        except Exception:
            pass
        finally:
            with LOCK:
                WS_STATUS["sina_fut"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(30.0, backoff * 1.5)


def _ostium_ws_loop() -> None:
    """Keyless Ostium Builder real-time TradFi WebSocket (bid/mid/ask + isMarketOpen across 11 pairs)."""
    pair_to_syms = {
        "XAU-USD": ["XAUUSD"],
        "XAG-USD": ["XAGUSD"],
        "US100-USD": ["USTEC"],
        "US500-USD": ["US500", "SP500"],
        "NVDA-USD": ["NVDA"],
        "AAPL-USD": ["AAPL"],
        "MSFT-USD": ["MSFT"],
        "TSLA-USD": ["TSLA"],
        "GOOG-USD": ["GOOGL"],
        "AMZN-USD": ["AMZN"],
        "META-USD": ["META"],
    }
    pairs_q = ",".join(pair_to_syms.keys())
    backoff = 3.0
    while True:
        sock = None
        try:
            host = "builder.prod.bedrock.ostium.io"
            raw = socket.create_connection((host, 443), timeout=8.0)
            try:
                raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except Exception:
                pass
            sock = _SHARED_SSL_CTX.wrap_socket(raw, server_hostname=host)
            sock.settimeout(45.0)
            key = base64.b64encode(os.urandom(16)).decode("ascii")
            sock.sendall((
                f"GET /v1/prices/stream?pairs={pairs_q} HTTP/1.1\r\nHost: {host}\r\n"
                "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
                "User-Agent: Quantira/2.0\r\n\r\n"
            ).encode("ascii"))
            head = b""
            while b"\r\n\r\n" not in head:
                ch = sock.recv(4096)
                if not ch:
                    raise EOFError("ostium-ws EOF")
                head += ch
            if b"101" not in head.split(b"\r\n", 1)[0]:
                raise RuntimeError("ostium-ws handshake failed")
            buf = bytearray(head.split(b"\r\n\r\n", 1)[1])
            with LOCK:
                WS_STATUS["ostium"] = True
            backoff = 3.0
            print(f"[ostium-ws] Connected (keyless, {len(pair_to_syms)} TradFi pairs)", flush=True)
            frag_parts: list[bytes] = []
            while True:
                fin, op, pl = _ws_recv_frame(sock, buf)
                if op == 9:
                    _ws_send_frame(sock, 10, pl)
                    continue
                if op == 8:
                    break
                if op == 10:
                    continue
                if op in (1, 0):
                    frag_parts.append(pl)
                    if not fin:
                        continue
                    txt = b"".join(frag_parts).decode("utf-8", "ignore")
                    frag_parts.clear()
                else:
                    continue
                try:
                    msg = json.loads(txt)
                except Exception:
                    continue
                rows = msg.get("data")
                if isinstance(rows, dict):
                    rows = [rows]
                if not isinstance(rows, list):
                    continue
                now_t = time.time()
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    pair = str(row.get("pair") or "")
                    syms = pair_to_syms.get(pair)
                    if not syms:
                        continue
                    mid_v = float(row.get("mid") or 0.0)
                    bid_v = float(row.get("bid") or 0.0) or None
                    ask_v = float(row.get("ask") or 0.0) or None
                    is_open_o = bool(row.get("isMarketOpen"))
                    ts_v = float(row.get("timestampSeconds") or now_t)
                    if mid_v <= 0:
                        continue
                    with LOCK:
                        WS_STATUS["ostium_last"] = now_t
                        for gs in syms:
                            OSTIUM_QUOTES[gs] = {"mid": mid_v, "bid": bid_v, "ask": ask_v, "open": is_open_o, "ts": ts_v, "recv_ts": now_t}
                    if is_open_o:
                        for gs in syms:
                            if _is_market_open_now(gs, now_t)[0]:
                                _publish_ws_tick(gs, mid_v, ts_v, f"Ostium WS {pair}", "LIVE", "ostium", bid=bid_v, ask=ask_v, is_trade=False)
        except Exception:
            pass
        finally:
            with LOCK:
                WS_STATUS["ostium"] = False
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
        time.sleep(backoff)
        backoff = min(60.0, backoff * 1.5)


def start_realtime_ws_hub() -> None:
    global WS_HUB_STARTED
    with LOCK:
        if WS_HUB_STARTED:
            return
        WS_HUB_STARTED = True
    threading.Thread(target=_ws_seed_rest, daemon=True, name="ws-seed").start()
    threading.Thread(target=_binance_ws_loop, daemon=True, name="binance-ws").start()
    threading.Thread(target=_bybit_ws_loop, daemon=True, name="bybit-ws").start()
    threading.Thread(target=_okx_ws_loop, daemon=True, name="okx-ws").start()
    threading.Thread(target=_coinbase_ws_loop, daemon=True, name="coinbase-ws").start()
    threading.Thread(target=_tradfi_ws_loop, daemon=True, name="tradfi-ws").start()
    threading.Thread(target=_biquote_ws_loop, daemon=True, name="biquote-ws").start()
    threading.Thread(target=_hyperliquid_ws_loop, daemon=True, name="hl-l2-ws").start()
    threading.Thread(target=_ctrader_ws_loop, daemon=True, name="ctrader-ws").start()
    threading.Thread(target=_capital_ws_loop, daemon=True, name="capital-ws").start()
    threading.Thread(target=_yahoo_ws_loop, daemon=True, name="yahoo-ws").start()
    threading.Thread(target=_sina_futures_pusher_loop, daemon=True, name="sina-fut-ws").start()
    threading.Thread(target=_ostium_ws_loop, daemon=True, name="ostium-ws").start()
    threading.Thread(target=_deribit_ws_loop, daemon=True, name="deribit-ws").start()
    threading.Thread(target=_radar_spot_feeder_loop, daemon=True, name="radar-spot-feeder").start()


def compute_frame(
    bundle: dict,
    tick: dict,
    dte_key: str,
    weight_mode: str = "oi",
    prev_hm: dict | None = None,
    prev_hm_spot: float | None = None,
    prev_hm_ts: float | None = None,
    tick_seq: int = 1,
    prev_spot: float | None = None,
    include_heatmap: bool = True,
) -> tuple[dict, dict | None, float | None, float | None]:
    """Compute a complete Pure-Gamma frame in ~10-20ms from cached chain + live spot tick."""
    sym = bundle["sym"]
    under = bundle["under"]
    contracts = bundle["contracts"]
    rv_fallback = float(bundle.get("rv_fallback", 0.20))
    if sym in ("BTC", "ETH"):
        scale = float(bundle["base_scale"]) if float(bundle.get("base_scale") or 0.0) > 0 else 1.0
        S = float(tick["spot"]) / scale
    elif float(bundle.get("base_scale") or 0.0) > 0 and float(tick.get("spot") or 0.0) > 0:
        scale = float(bundle["base_scale"])
        S = float(tick["spot"]) / scale
    else:
        S = float(tick["spot_u"])
        scale = float(tick["scale"])

    w_mode = "vol_oi" if str(weight_mode).lower() in ("vol_oi", "vol", "volume") else "oi"

    def c_weight(c: dict) -> float:
        oi_v = float(c.get("oi") or 0.0)
        if w_mode == "vol_oi":
            return oi_v + float(c.get("volume") or 0.0)
        return oi_v

    exps = sorted({c["exp_ts"] for c in contracts})
    max_days = DTE_DAYS.get(dte_key, 0.0)
    if max_days <= 0:
        sel_exps = exps[:1]
    else:
        sel_exps = [e for e in exps if (e - exps[0]) / 86400.0 <= max_days] or exps[:1]
    sel = [
        c for c in contracts
        if c["exp_ts"] in sel_exps and c_weight(c) > 0 and S * 0.85 <= c["strike"] <= S * 1.15
    ]
    if not sel:
        raise RuntimeError("No contracts with open interest in window")

    now = time.time()

    def eff_exp(ts_raw: float) -> float:
        e_adj = _us_exp_close_utc(ts_raw)
        return max(e_adj, now + 1800.0)

    def _c_broken_iv(c: dict) -> bool:
        return is_broken_iv(c["iv"], c.get("bid"), c.get("ask"), c.get("is_yahoo", True))

    iv_fallback_count = sum(1 for c in sel if _c_broken_iv(c))

    def eff_iv(c: dict) -> float:
        return rv_fallback if _c_broken_iv(c) else c["iv"]

    def eff_t(c: dict, ref_ts: float = now) -> float:
        return max((eff_exp(c["exp_ts"]) - ref_ts) / (365.0 * 86400.0), 1800.0 / (365.0 * 86400.0))

    by_k: dict[float, dict] = {}
    by_k_ext: dict[float, dict] = {}
    cell: dict[tuple, dict] = {}
    tot_charm = tot_vanna = tot_speed = tot_zomma = 0.0
    for c in sel:
        w_eff = c_weight(c) * c["contract_mult"]
        g_u, v_u, ch_u, sp_u, zm_u = bs_greeks_ext(S, c["strike"], eff_t(c), eff_iv(c))
        sgn = 1.0 if c["side"] == "C" else -1.0
        g = g_u * w_eff * S * S * 0.01
        vn = sgn * v_u * w_eff * S
        ch = sgn * ch_u * w_eff * S
        spd = sgn * sp_u * w_eff * S * S * 0.01
        zm = sgn * zm_u * w_eff * S * S * 0.01
        k = c["strike"]
        d = by_k.setdefault(k, {"call": 0.0, "put": 0.0})
        dx = by_k_ext.setdefault(k, {"charm": 0.0, "vanna": 0.0, "speed": 0.0, "zomma": 0.0})
        e = cell.setdefault((k, c["exp_ts"]), {"call": 0.0, "put": 0.0})
        if c["side"] == "C":
            d["call"] += g
            e["call"] += g
        else:
            d["put"] -= g
            e["put"] -= g
        dx["charm"] += ch
        dx["vanna"] += vn
        dx["speed"] += spd
        dx["zomma"] += zm
        tot_charm += ch
        tot_vanna += vn
        tot_speed += spd
        tot_zomma += zm

    strikes = sorted(by_k)
    net = {k: by_k[k]["call"] + by_k[k]["put"] for k in strikes}
    call_total = sum(v["call"] for v in by_k.values())
    put_total = sum(v["put"] for v in by_k.values())
    net_total = call_total + put_total
    # Pick real liquid walls inside ±6% window (prevents -0.00M ghost Put Wall at 6,760 on SPX!)
    wall_win = [k for k in strikes if S * 0.94 <= k <= S * 1.06] or strikes
    call_cands = [k for k in wall_win if k >= S * 0.999] or wall_win
    put_cands = [k for k in wall_win if k <= S * 1.001] or wall_win
    pos_calls = [k for k in call_cands if net[k] > 0]
    call_wall = max(pos_calls, key=lambda k: net[k]) if pos_calls else max(call_cands, key=lambda k: by_k[k]["call"])
    neg_puts = [k for k in put_cands if net[k] < 0]
    if neg_puts:
        max_neg_mag = max(abs(net[k]) for k in neg_puts)
        sig_neg = [k for k in neg_puts if abs(net[k]) >= 0.02 * max_neg_mag] or neg_puts
        put_wall = min(sig_neg, key=lambda k: (net[k], by_k[k]["put"]))
    else:
        put_wall = max(put_cands, key=lambda k: abs(by_k[k]["put"]))
    if put_wall == call_wall and len(wall_win) > 1:
        alt_put = [k for k in put_cands if k != call_wall] or [k for k in wall_win if k != call_wall]
        put_wall = max(alt_put, key=lambda k: abs(by_k[k]["put"]))

    # Net GEX profile vs hypothetical spot -> Gamma Flip (±12% scan; nearest-zero inflection if one-sided)
    lo, hi = S * 0.88, S * 1.12
    sel_fast = []
    for c in sel:
        iv_c = max(eff_iv(c), 0.02)
        t_c = max(eff_t(c), 1.0 / (365.0 * 24.0))
        srt_c = iv_c * math.sqrt(t_c)
        w_s = c_weight(c) * c["contract_mult"] * 0.01 * (1.0 if c["side"] == "C" else -1.0)
        sel_fast.append((math.log(c["strike"]), 0.5 * iv_c * iv_c * t_c, srt_c, 1.0 / srt_c, w_s))
    prof = []
    for i in range(81):
        x = lo + (hi - lo) * i / 80
        lx = math.log(x)
        x_f = x * _INV_SQRT_2PI
        tot = 0.0
        for lk, h2t, srt_c, inv_srt, w_s in sel_fast:
            d1 = (lx - lk + h2t) * inv_srt
            if -5.0 < d1 < 5.0:
                tot += math.exp(-0.5 * d1 * d1) * inv_srt * x_f * w_s
        prof.append((x, tot))
    flip = None
    for (x0, y0), (x1, y1) in zip(prof, prof[1:]):
        if (y0 <= 0 < y1) or (y0 >= 0 > y1):
            cx = x0 + (x1 - x0) * (abs(y0) / (abs(y0) + abs(y1) or 1))
            if flip is None or abs(cx - S) < abs(flip - S):
                flip = cx
    flip_exists = flip is not None
    if flip is None:
        flip = min(prof, key=lambda pt: (abs(pt[1]), abs(pt[0] - S)))[0]

    # Expected move from median REAL non-sentinel ATM IV of front expiry (avoids 4x rv_fallback spike from 1 sentinel!)
    front = [c for c in sel if c["exp_ts"] == sel_exps[0]]
    real_front_atm = sorted(
        c["iv"] for c in front
        if (not _c_broken_iv(c)) and 0.04 <= c["iv"] <= 2.5 and abs(c["strike"] / S - 1.0) <= 0.025
    )
    if not real_front_atm:
        real_front_all = [c for c in front if (not _c_broken_iv(c)) and 0.04 <= c["iv"] <= 2.5]
        if real_front_all:
            real_front_atm = [min(real_front_all, key=lambda c: abs(c["strike"] - S))["iv"]]
    atm = min(front, key=lambda c: abs(c["strike"] - S))
    if real_front_atm:
        nf = len(real_front_atm)
        atm_iv = real_front_atm[nf // 2] if nf % 2 else 0.5 * (real_front_atm[nf // 2 - 1] + real_front_atm[nf // 2])
    else:
        atm_iv = eff_iv(atm)
    t_front = max(eff_t(atm), 1800.0 / (365.0 * 86400.0))
    em = S * atm_iv * math.sqrt(t_front)

    sc = lambda v: round(v * scale, 2)

    # TrueVision-Accurate Black-Scholes Time-Decay Surface 2.0 Grid (40 x 64)
    raw_sf_bars = bundle.get("sf_bars") or bundle.get("iv_bars") or []
    sf_price = [{"ts": float(b["ts"]), "p": float(b.get("close", b["spot"]))} for b in raw_sf_bars]
    with LOCK:
        _tape_sf = [dict(x) for x in LIVE_OHLC_TAPE.get(sym, [])]
    if _tape_sf and sf_price:
        _sf_last_ts = sf_price[-1]["ts"]
        _sf_last_p = sf_price[-1]["p"]
        for _tb in _tape_sf:
            if _tb["c"] > 0 and abs(_tb["c"] - _sf_last_p) / max(_sf_last_p, 1e-6) < 0.03:
                if _tb["ts"] > _sf_last_ts:
                    sf_price.append({"ts": float(_tb["ts"]), "p": float(_tb["c"])})
                    _sf_last_ts = float(_tb["ts"])
                    _sf_last_p = float(_tb["c"])
                elif _tb["ts"] == _sf_last_ts:
                    sf_price[-1]["p"] = float(_tb["c"])
        if len(sf_price) > 220:
            sf_price = sf_price[-220:]
    t_now = float(tick["ts"])
    mkt_open_sf = _is_market_open_now(sym, t_now)[0]
    if sf_price:
        if mkt_open_sf and (t_now - sf_price[-1]["ts"]) <= 1800.0:
            if t_now - sf_price[-1]["ts"] >= 60.0:
                sf_price.append({"ts": t_now, "p": float(tick["spot"])})
                sf_price = sf_price[-220:]
            elif t_now >= sf_price[-1]["ts"]:
                sf_price[-1]["ts"] = t_now
                sf_price[-1]["p"] = float(tick["spot"])
    else:
        sf_price = [
            {"ts": t_now - 3600.0, "p": float(tick["spot"])},
            {"ts": t_now, "p": float(tick["spot"])},
        ]
    sf_t_end = float(sf_price[-1]["ts"]) if sf_price else t_now

    hm_changed = False
    hm_out = prev_hm
    hm_spot_out = prev_hm_spot
    hm_ts_out = prev_hm_ts
    spot_moved = (
        prev_hm_spot is None
        or abs(S - prev_hm_spot) / max(prev_hm_spot, 1e-6) >= (0.0015 if IS_CLOUD else 0.0003)
    )
    time_elapsed = prev_hm_ts is None or (now - prev_hm_ts) >= (20.0 if IS_CLOUD else 2.5)
    if prev_hm is None or include_heatmap or spot_moved or time_elapsed:
        hm_changed = True
        hm_spot_out = S
        hm_ts_out = now
        t_start = float(sf_price[0]["ts"])
        if sf_t_end - t_start < 1800.0:
            t_start = sf_t_end - 4.0 * 3600.0
        hm_lo = max(S * 0.90, min(S * 0.965, S - 2.3 * em, put_wall - 0.5 * em))
        hm_hi = min(S * 1.10, max(S * 1.035, S + 2.3 * em, call_wall + 0.5 * em))
        if hm_hi <= hm_lo:
            hm_lo, hm_hi = S * 0.965, S * 1.035
        n_t, n_p = (24, 42) if IS_CLOUD else (40, 64)
        hm_prices = [hm_lo + (hm_hi - hm_lo) * j / (n_p - 1) for j in range(n_p)]
        near = [c for c in sel if hm_lo * 0.96 <= c["strike"] <= hm_hi * 1.04] or sel
        # Aggregate by (strike, side) so equal Call/Put OI across different expirations do NOT cancel!
        agg_map: dict[tuple[float, str], list[float]] = {}
        for c in near:
            k_c = c["strike"]
            w = c_weight(c) * c["contract_mult"] * 0.01
            if w <= 0:
                continue
            slot = agg_map.setdefault((k_c, c["side"]), [0.0, 0.0])  # [w_abs, iv_w]
            slot[0] += w
            slot[1] += w * eff_iv(c)
        agg_near_fast = [
            (math.log(k_c), max(slot[1] / slot[0], 0.02), 0.5 * (max(slot[1] / slot[0], 0.02) ** 2), slot[0] if side == "C" else -slot[0])
            for (k_c, side), slot in agg_map.items()
            if slot[0] > 0
        ]
        hm_log_p = [(p, math.log(p)) for p in hm_prices]

        # Strike-calibrated Black-Scholes tau decay from left (broad blend) to right (sharp pin hotspots)
        near_ks = sorted(k for k in strikes if S * 0.97 <= k <= S * 1.03)
        diffs = [round(near_ks[i + 1] - near_ks[i], 6) for i in range(len(near_ks) - 1) if near_ks[i + 1] > near_ks[i]]
        if diffs:
            diffs.sort()
            dk = diffs[len(diffs) // 2]
        else:
            dk = max(S * 0.0025, 0.5)
        sig_ref = max(atm_iv, 0.08)
        tau_start = max(4.0 / (365.0 * 24.0), min(4.0 / 365.0, ((4.5 * dk) / max(S * sig_ref, 1e-6)) ** 2))
        tau_end = max(0.04 / (365.0 * 24.0), min(0.35 / (365.0 * 24.0), ((0.48 * dk) / max(S * sig_ref, 1e-6)) ** 2))
        if tau_start < tau_end * 12.0:
            tau_start = tau_end * 12.0
        tau_mid = math.sqrt(tau_start * tau_end)

        hm_cols = []
        hm_charm_cols = []
        hm_vanna_cols = []
        inv_2pi = _INV_SQRT_2PI
        _exp = math.exp
        for ti in range(n_t):
            u = ti / max(n_t - 1, 1)
            ts = t_start + (sf_t_end - t_start) * u
            tau_u = tau_start * ((tau_end / tau_start) ** (u ** 1.25))
            t_eff = max(tau_u, 1.0 / (365.0 * 24.0))
            rt = math.sqrt(t_eff)
            inv_2t_365 = 100.0 / (730.0 * t_eff)
            amp = (tau_u / tau_mid) ** 0.42
            # Precompute per-strike constants for this tau slice
            k_slice = [(lk, h2 * t_eff, iv_a * rt, 1.0 / (iv_a * rt), 1.0 / iv_a, w_net) for lk, iv_a, h2, w_net in agg_near_fast]
            col = []
            col_ch = []
            col_vn = []
            for p, lp in hm_log_p:
                tot = 0.0
                t_ch = 0.0
                t_vn = 0.0
                for lk, h2t, srt, inv_srt, inv_iv, w_net in k_slice:
                    d1 = (lp - lk + h2t) * inv_srt
                    if -4.6 < d1 < 4.6:
                        pdf = _exp(-0.5 * d1 * d1) * inv_2pi
                        d2 = d1 - srt
                        pw = pdf * w_net * p
                        tot += pw * inv_srt
                        t_ch += pw * d2 * inv_2t_365
                        t_vn -= pw * d2 * inv_iv
                col.append(tot * amp)
                col_ch.append(t_ch * amp)
                col_vn.append(t_vn * amp)
            hm_cols.append({"ts": ts, "v": col})
            hm_charm_cols.append({"ts": ts, "v": col_ch})
            hm_vanna_cols.append({"ts": ts, "v": col_vn})
        hm_out = {
            "prices": [sc(p) for p in hm_prices],
            "cols": hm_cols,
            "charm_cols": hm_charm_cols,
            "vanna_cols": hm_vanna_cols,
            "t_start": t_start,
            "t_end": sf_t_end,
        }

    win = [k for k in strikes if S * 0.97 <= k <= S * 1.03]
    heavy = sorted(win, key=lambda k: abs(net[k]), reverse=True)[:4]

    # Multi-expiration matrix & bubble map (up to 10 nearest expirations)
    mx_exps = exps[:10]
    mx_sel = [
        c for c in contracts
        if c["exp_ts"] in mx_exps and c_weight(c) > 0 and S * 0.90 <= c["strike"] <= S * 1.10
    ]
    mx_cell: dict[tuple, dict] = {}
    mx_k_set: set[float] = set()
    for c in mx_sel:
        g = gamma(S, c["strike"], eff_t(c), eff_iv(c)) * c_weight(c) * c["contract_mult"] * S * S * 0.01
        k = c["strike"]
        mx_k_set.add(k)
        e = mx_cell.setdefault((k, c["exp_ts"]), {"call": 0.0, "put": 0.0})
        if c["side"] == "C":
            e["call"] += g
        else:
            e["put"] -= g
    matrix_strikes = [k for k in sorted(mx_k_set) if S * 0.95 <= k <= S * 1.05]
    if len(matrix_strikes) > 60:
        matrix_strikes = sorted(sorted(matrix_strikes, key=lambda k: abs(k - S))[:60])
    matrix_strike_set = set(matrix_strikes)

    # Pure GEX CSV for Charting.com indicator
    top = sorted(win or strikes, key=lambda k: abs(net[k]), reverse=True)[:20]
    mx = max(abs(net[k]) for k in top) or 1
    csv = []
    for k in sorted(top, reverse=True):
        role = "CW" if k == call_wall else "PW" if k == put_wall else ("POS" if net[k] >= 0 else "NEG")
        csv.append(f"{role}:{sc(k)}:{'+' if net[k] >= 0 else '-'}:{int(5 + 94 * abs(net[k]) / mx)}:{net[k] / 1e6:.2f}")
    csv.insert(0, f"ZG:{sc(flip)}:0:90:0.0")

    # Tightly-framed Gamma Cloud (90-row real BS gamma density)
    anchors = [S, call_wall, put_wall, flip, S - 1.4 * em, S + 1.4 * em]
    core_lo, core_hi = min(anchors), max(anchors)
    core_span = max(core_hi - core_lo, em * 2.2, S * 0.008)
    cloud_lo = core_lo - 0.28 * core_span
    cloud_hi = core_hi + 0.28 * core_span
    cloud_strikes = [
        {"k": sc(k), "call": by_k[k]["call"], "put": by_k[k]["put"], "net": net[k]}
        for k in strikes if cloud_lo <= k <= cloud_hi
    ]
    cloud_density = []
    n_cd = 90
    cd_contracts = [c for c in sel if cloud_lo - 0.04 * S <= c["strike"] <= cloud_hi + 0.04 * S] or sel
    cd_agg_map: dict[tuple[float, str], list[float]] = {}
    for c in cd_contracts:
        w = c_weight(c) * c["contract_mult"] * 0.01
        if w <= 0:
            continue
        key_cd = (c["strike"], c["side"])
        slot = cd_agg_map.setdefault(key_cd, [0.0, 0.0, 0.0])  # [w_sum, iv_w, t_w]
        slot[0] += w
        slot[1] += w * eff_iv(c)
        slot[2] += w * eff_t(c)
    cd_agg = [
        (k_c, slot[1] / slot[0], slot[2] / slot[0], slot[0] if side == "C" else -slot[0])
        for (k_c, side), slot in cd_agg_map.items() if slot[0] > 0
    ]
    for j in range(n_cd):
        p = cloud_lo + (cloud_hi - cloud_lo) * j / (n_cd - 1)
        p2 = p * p
        tot = 0.0
        for k_c, iv_a, t_a, sw in cd_agg:
            tot += gamma(p, k_c, t_a, iv_a) * sw * p2
        cloud_density.append({"p": sc(p), "y": tot})

    # Live Intraday Interval Map (GEX) — 1m columns + Black-Scholes Γ(S_t, K, τ_t) + live snapshot history!
    iv_bars = [dict(b) for b in bundle["iv_bars"]]
    if _tape_sf and iv_bars:
        _t5 = _aggregate_ohlcv(_tape_sf, 300)
        _iv_last_ts = float(iv_bars[-1]["ts"])
        _iv_last_c = float(iv_bars[-1].get("close", iv_bars[-1]["spot"]))
        for _tb in _t5:
            if _tb["c"] > 0 and abs(_tb["c"] - _iv_last_c) / max(_iv_last_c, 1e-6) < 0.03:
                if _tb["ts"] > _iv_last_ts:
                    iv_bars.append({
                        "ts": float(_tb["ts"]),
                        "open": float(_tb["o"]),
                        "high": float(_tb["h"]),
                        "low": float(_tb["l"]),
                        "close": float(_tb["c"]),
                        "spot_u": float(_tb["c"]) / max(scale, 1e-6),
                        "spot": float(_tb["c"]),
                    })
                    _iv_last_ts = float(_tb["ts"])
                    _iv_last_c = float(_tb["c"])
                elif _tb["ts"] == _iv_last_ts:
                    _bl = iv_bars[-1]
                    _bl["high"] = max(float(_bl.get("high", _tb["h"])), float(_tb["h"]))
                    _bl["low"] = min(float(_bl.get("low", _tb["l"])), float(_tb["l"]))
                    _bl["close"] = float(_tb["c"])
                    _bl["spot"] = float(_tb["c"])
                    _bl["spot_u"] = float(_tb["c"]) / max(scale, 1e-6)
        iv_bars = iv_bars[-34:]
    if iv_bars:
        if tick["ts"] - iv_bars[-1]["ts"] >= 300.0:
            iv_bars.append({
                "ts": tick["ts"],
                "open": tick["spot"],
                "high": tick["spot"],
                "low": tick["spot"],
                "close": tick["spot"],
                "spot_u": S,
                "spot": tick["spot"],
            })
            iv_bars = iv_bars[-34:]
        else:
            b_last = iv_bars[-1]
            b_last["spot_u"] = S
            b_last["spot"] = tick["spot"]
            b_last["close"] = tick["spot"]
            b_last["high"] = max(float(b_last.get("high", tick["spot"])), tick["spot"])
            b_last["low"] = min(float(b_last.get("low", tick["spot"])), tick["spot"])
            b_last["ts"] = tick["ts"]
    else:
        iv_bars = [{
            "ts": tick["ts"],
            "open": tick["spot"],
            "high": tick["spot"],
            "low": tick["spot"],
            "close": tick["spot"],
            "spot_u": S,
            "spot": tick["spot"],
        }]

    im_bars = [
        {"ts": pt["ts"], "spot": round(pt["p"], 2), "spot_u": pt["p"] / max(scale, 1e-6)}
        for pt in sf_price[-36:]
    ]
    if not im_bars:
        im_bars = [{"ts": tick["ts"], "spot": tick["spot"], "spot_u": S}]

    s_lo = min(b["spot_u"] for b in im_bars)
    s_hi = max(b["spot_u"] for b in im_bars)
    mid_s = (s_lo + s_hi) * 0.5

    # Ensure 16-20 populated real strikes; supplement with nearest 2 expiries when 0DTE is thin
    pop_sel = [k for k in strikes if abs(net.get(k, 0.0)) > 0 and S * 0.965 <= k <= S * 1.035]
    im_contracts = sel
    if len(pop_sel) < 16:
        ex2 = set(exps[:2])
        im_contracts = [c for c in contracts if c["exp_ts"] in ex2 and c_weight(c) > 0]
        pop_map: dict[float, float] = {}
        for c in im_contracts:
            k_c = c["strike"]
            if S * 0.955 <= k_c <= S * 1.045:
                pop_map[k_c] = pop_map.get(k_c, 0.0) + c_weight(c)
        pop_all = sorted(k for k, wv in pop_map.items() if wv > 0)
    else:
        pop_all = sorted(pop_sel)

    if not pop_all:
        pop_all = sorted(strikes, key=lambda k: abs(k - mid_s))[:20]
    iv_k_cands = sorted(sorted(pop_all, key=lambda k: abs(k - mid_s))[:20])
    iv_strikes_u = sorted(iv_k_cands, reverse=True)
    iv_by_k: dict[float, list[dict]] = {k: [] for k in iv_strikes_u}
    for c in im_contracts:
        if c["strike"] in iv_by_k:
            iv_by_k[c["strike"]].append(c)

    eff_t_front = min((eff_t(c) for c in im_contracts), default=4.0 / (365.0 * 24.0))
    if dte_key == "0dte":
        tau_left = max(2.5 / (365.0 * 24.0), min(eff_t_front, 5.5 / (365.0 * 24.0)))
        tau_right = max(tau_left * 0.55, 1.2 / (365.0 * 24.0))
    else:
        # Preserve real multi-day tau for 2d/3d/1w/1m instead of collapsing to intraday 3h!
        tau_left = max(eff_t_front, 4.0 / (365.0 * 24.0))
        tau_right = max(eff_t_front * 0.85, 2.0 / (365.0 * 24.0))
    snap_key = f"{sym}|{dte_key}|{w_mode}"
    cur_min = int(tick["ts"] // 60)

    iv_times = []
    iv_raw_pts = []
    iv_max_abs = 1.0
    cur_min_snap: dict[float, tuple[float, float]] = {}
    with LOCK:
        snap_hist = dict(IV_LIVE_SNAPSHOTS.setdefault(snap_key, {}))
        im_cache = dict(bundle.get("_im_hist_cache") or {})

    n_im = len(im_bars)
    hist_key = (
        dte_key, w_mode, n_im,
        int(im_bars[0]["ts"]),
        int(im_bars[-2]["ts"]) if n_im >= 2 else int(im_bars[0]["ts"]),
        len(iv_strikes_u),
    )
    cached_hist = im_cache.get(hist_key)
    if cached_hist is not None and n_im >= 2:
        iv_times, iv_hist_pts, hist_max_abs = cached_hist
        iv_times = list(iv_times)
        iv_raw_pts = list(iv_hist_pts)
        iv_max_abs = hist_max_abs
    else:
        iv_times = []
        iv_hist_pts = []
        hist_max_abs = 1.0
        for ti in range(max(n_im - 1, 0)):
            b = im_bars[ti]
            ts_b = float(b["ts"])
            sb = float(b["spot_u"])
            min_b = int(ts_b // 60)
            u = ti / max(n_im - 1, 1)
            tau_sess = tau_left + (tau_right - tau_left) * u
            recorded = snap_hist.get(min_b)
            iv_times.append({
                "ts": ts_b,
                "label": dt.datetime.fromtimestamp(ts_b, dt.timezone.utc).strftime("%H:%M"),
                "spot": float(b["spot"]),
            })
            for ki, k_u in enumerate(iv_strikes_u):
                if recorded is not None and k_u in recorded:
                    cg, pg = recorded[k_u]
                else:
                    cg = 0.0
                    pg = 0.0
                    for c in iv_by_k[k_u]:
                        tau_c = min(eff_t(c, ts_b), tau_sess)
                        gv = gamma(sb, k_u, tau_c, eff_iv(c)) * c_weight(c) * c["contract_mult"] * sb * sb * 0.01
                        if c["side"] == "C":
                            cg += gv
                        else:
                            pg -= gv
                nt = cg + pg
                if abs(nt) > hist_max_abs:
                    hist_max_abs = abs(nt)
                iv_hist_pts.append((ti, ki, cg, pg, nt))
        with LOCK:
            ic_live = bundle.setdefault("_im_hist_cache", {})
            ic_live[hist_key] = (list(iv_times), list(iv_hist_pts), hist_max_abs)
            if len(ic_live) > 6:
                bundle["_im_hist_cache"] = {hist_key: ic_live[hist_key]}
        iv_raw_pts = list(iv_hist_pts)
        iv_max_abs = hist_max_abs

    # Always recompute only the rightmost live 1m column (< 2ms!)
    ti_last = n_im - 1
    ts_last = float(im_bars[ti_last]["ts"])
    sb_last = float(im_bars[ti_last]["spot_u"])
    iv_times.append({
        "ts": ts_last,
        "label": dt.datetime.fromtimestamp(ts_last, dt.timezone.utc).strftime("%H:%M"),
        "spot": tick["spot"],
    })
    for ki, k_u in enumerate(iv_strikes_u):
        cg = 0.0
        pg = 0.0
        for c in iv_by_k[k_u]:
            tau_c = min(eff_t(c, ts_last), tau_right)
            gv = gamma(sb_last, k_u, tau_c, eff_iv(c)) * c_weight(c) * c["contract_mult"] * sb_last * sb_last * 0.01
            if c["side"] == "C":
                cg += gv
            else:
                pg -= gv
        cur_min_snap[k_u] = (cg, pg)
        nt = cg + pg
        if abs(nt) > iv_max_abs:
            iv_max_abs = abs(nt)
        iv_raw_pts.append((ti_last, ki, cg, pg, nt))

    with LOCK:
        sh_live = IV_LIVE_SNAPSHOTS.setdefault(snap_key, {})
        sh_live[cur_min] = cur_min_snap
        if len(sh_live) > 90:
            for old_m in sorted(sh_live.keys())[:-90]:
                sh_live.pop(old_m, None)
        live_mins_cnt = len(sh_live)

    iv_points = [
        {"ti": ti, "ki": ki, "call": cg, "put": pg, "net": nt}
        for (ti, ki, cg, pg, nt) in iv_raw_pts if abs(nt) >= iv_max_abs * 0.002
    ]

    spot_dir = "flat"
    if prev_spot is not None:
        if tick["spot"] > prev_spot:
            spot_dir = "up"
        elif tick["spot"] < prev_spot:
            spot_dir = "down"

    # Max Pain (all 4 tiers cached per bundle under LOCK since OI is static between chain refreshes)
    with LOCK:
        mp_cache = dict(bundle.get("_max_pain_cache") or {})
    if dte_key in mp_cache and "_tiers" in mp_cache:
        max_pain_u = mp_cache[dte_key]
        mp_0dte_u, mp_1w_u, mp_all_u = mp_cache["_tiers"]
    else:
        max_pain_u = mp_cache.get(dte_key) or calc_max_pain(sel, 1.0) or S
        mp_0dte_u = calc_max_pain([c for c in contracts if c["exp_ts"] == exps[0]] if exps else [], 1.0)
        mp_1w_u = calc_max_pain([c for c in contracts if exps and (c["exp_ts"] - exps[0]) / 86400.0 <= 7.0], 1.0)
        mp_all_u = calc_max_pain(contracts, 1.0)
        with LOCK:
            mc_live = bundle.setdefault("_max_pain_cache", {})
            mc_live[dte_key] = max_pain_u
            mc_live["_tiers"] = (mp_0dte_u, mp_1w_u, mp_all_u)

    all_net_gex = 0.0
    for c in contracts:
        cw_val = c_weight(c)
        if cw_val <= 0:
            continue
        gv_all = gamma(S, c["strike"], eff_t(c), eff_iv(c)) * cw_val * c["contract_mult"] * S * S * 0.01
        all_net_gex += gv_all if c["side"] == "C" else -gv_all

    mid_puts = [k for k in strikes if put_wall < k < S and net[k] < 0]
    inter_put_u = min(mid_puts, key=lambda k: net[k]) if mid_puts else put_wall
    mid_calls = [k for k in strikes if S < k < call_wall and net[k] > 0]
    inter_call_u = max(mid_calls, key=lambda k: net[k]) if mid_calls else call_wall

    if iv_bars:
        bar_hi_s = max(float(b.get("high", b["spot"])) for b in iv_bars)
        bar_lo_s = min(float(b.get("low", b["spot"])) for b in iv_bars)
        eq_price = (bar_hi_s + bar_lo_s) * 0.5
    else:
        eq_price = tick["spot"]

    surface_levels = {
        "vol_trigger": sc(flip),
        "call_wall": sc(call_wall),
        "put_wall": sc(put_wall),
        "inter_put": sc(inter_put_u),
        "inter_call": sc(inter_call_u),
        "em": round(em * scale, 2),
        "em_high": round(tick["spot"] + em * scale, 2),
        "em_low": round(tick["spot"] - em * scale, 2),
        "em_p05": round(tick["spot"] + 0.5 * em * scale, 2),
        "em_m05": round(tick["spot"] - 0.5 * em * scale, 2),
        "em_p2": round(tick["spot"] + 2.0 * em * scale, 2),
        "em_m2": round(tick["spot"] - 2.0 * em * scale, 2),
        "max_pain": sc(max_pain_u),
        "eq_price": round(eq_price, 2),
        "all_net_gex": all_net_gex,
    }

    gex_levels = build_gex_levels(
        S, scale, tick["spot"], strikes, by_k, net,
        call_wall, put_wall, flip, em, net_total,
    )
    max_abs_all = max((abs(net[x]) for x in strikes), default=1.0) or 1.0
    spot_disp_now = max(float(tick["spot"]), 1e-6)
    dup_eps = max(0.01, spot_disp_now * 0.00015)
    near_pos_cands = [
        k for k in strikes
        if S * 0.975 <= k <= S * 1.025 and net[k] > 0
    ]
    max_pos_near = max((net[x] for x in near_pos_cands), default=1.0) or 1.0
    lad_pos_k = sorted(
        [k for k in near_pos_cands if net[k] >= 0.02 * max_pos_near],
        key=lambda k: net[k],
        reverse=True,
    )[:5]
    near_neg_cands = [
        k for k in strikes
        if S * 0.975 <= k <= S * 1.025 and net[k] < 0
    ]
    max_neg_near = max((abs(net[x]) for x in near_neg_cands), default=1.0) or 1.0
    lad_neg_k = sorted(
        [k for k in near_neg_cands if abs(net[k]) >= 0.02 * max_neg_near],
        key=lambda k: net[k],
    )[:5]
    used_ladder_p: list[float] = [sc(call_wall), sc(put_wall)]
    for lv_u in gex_levels:
        if lv_u["code"] in ("ABS", "PIN") or (
            lv_u["code"] == "VT"
            and abs(lv_u["price"] - spot_disp_now) / spot_disp_now <= 0.035
            and abs(lv_u["net"]) >= 0.01 * max_abs_all
        ):
            used_ladder_p.append(lv_u["price"])
    used_ladder_p.extend(sc(k) for k in lad_pos_k)
    used_ladder_p.extend(sc(k) for k in lad_neg_k)

    def _is_dup_p(pv: float) -> bool:
        return any(abs(pv - up) <= dup_eps for up in used_ladder_p)

    extra_levels: list[dict] = []
    for lv_e in gex_levels:
        cd = lv_e["code"]
        if not (cd.startswith("CR") or cd.startswith("PS")):
            continue
        pv = float(lv_e["price"])
        if abs(pv - spot_disp_now) / spot_disp_now > 0.035:
            continue
        if abs(lv_e["net"]) < 0.01 * max_abs_all:
            continue
        if _is_dup_p(pv):
            continue
        extra_levels.append({
            "code": cd,
            "tier": lv_e["tier"],
            "price": pv,
            "net": lv_e["net"],
            "call": lv_e["call"],
            "put": lv_e["put"],
        })
        used_ladder_p.append(pv)

    # Backfill additional meaningful real strikes within ±3.0% not yet shown
    if len(extra_levels) < 10:
        pos_next_r = len(lad_pos_k) + 1
        neg_next_r = len(lad_neg_k) + 1
        rem_strikes = sorted(
            [
                k for k in strikes
                if S * 0.97 <= k <= S * 1.03 and abs(net[k]) >= 0.02 * max_abs_all
            ],
            key=lambda k: abs(net[k]),
            reverse=True,
        )
        for k in rem_strikes:
            if len(extra_levels) >= 10:
                break
            pv = sc(k)
            if _is_dup_p(pv):
                continue
            if net[k] >= 0:
                code_x = f"GEX +{pos_next_r}"
                pos_next_r += 1
            else:
                code_x = f"GEX -{neg_next_r}"
                neg_next_r += 1
            extra_levels.append({
                "code": code_x,
                "tier": "MAJOR" if abs(net[k]) >= 0.25 * max_abs_all else "MINOR",
                "price": pv,
                "net": net[k],
                "call": by_k[k]["call"],
                "put": by_k[k]["put"],
            })
            used_ladder_p.append(pv)

    hidden_puts_list = [
        {
            "rank": idx + 1,
            "code": f"H-PUT {idx + 1}",
            "price": sc(k),
            "net": net[k],
            "call": by_k[k]["call"],
            "put": by_k[k]["put"],
            "gross": abs(by_k[k]["call"]) + abs(by_k[k]["put"]),
        }
        for idx, k in enumerate(sorted(
            [
                k for k in strikes
                if S * 0.985 <= k <= S * 1.015
                and by_k[k]["put"] < 0 and net[k] >= 0
                and abs(by_k[k]["put"]) >= 0.01 * max_abs_all
            ],
            key=lambda k: abs(by_k[k]["put"]),
            reverse=True,
        )[:3])
    ]
    hidden_calls_list = [
        {
            "rank": idx + 1,
            "code": f"H-CALL {idx + 1}",
            "price": sc(k),
            "net": net[k],
            "call": by_k[k]["call"],
            "put": by_k[k]["put"],
            "gross": abs(by_k[k]["call"]) + abs(by_k[k]["put"]),
        }
        for idx, k in enumerate(sorted(
            [
                k for k in strikes
                if S * 0.985 <= k <= S * 1.015
                and by_k[k]["call"] > 0 and net[k] <= 0
                and by_k[k]["call"] >= 0.01 * max_abs_all
            ],
            key=lambda k: by_k[k]["call"],
            reverse=True,
        )[:3])
    ]
    # --- 6 Pure-Gamma Additions: MTF Walls (1W/ALL), Gross Gamma Peak (G-MAX), Pure C/P Peaks, Local Flips, Air Pockets ---
    mtf_cache_key = (w_mode, dte_key, int(round(S / max(S * 0.002, 0.5))))
    with LOCK:
        mtf_cache = dict(bundle.get("_mtf_cache") or {})
    if mtf_cache_key in mtf_cache:
        mtf_walls = mtf_cache[mtf_cache_key]
    else:
        mtf_walls = []
        tier_defs = [
            ("1W", [e for e in exps if (e - exps[0]) / 86400.0 <= 7.0]),
            ("ALL", exps),
        ]
        seen_exp_cnt = {len(sel_exps)}
        for t_lbl, t_exps in tier_defs:
            if not t_exps or len(t_exps) in seen_exp_cnt or len(t_exps) <= len(sel_exps):
                continue
            seen_exp_cnt.add(len(t_exps))
            t_set = set(t_exps)
            by_km: dict[float, dict] = {}
            agg_m: dict[tuple[float, str], list[float]] = {}
            for c in contracts:
                if c["exp_ts"] not in t_set:
                    continue
                wv = c_weight(c)
                if wv <= 0 or not (S * 0.90 <= c["strike"] <= S * 1.10):
                    continue
                t_c = eff_t(c)
                iv_c = eff_iv(c)
                gm = gamma(S, c["strike"], t_c, iv_c) * wv * c["contract_mult"] * S * S * 0.01
                km = c["strike"]
                sl_m = by_km.setdefault(km, {"call": 0.0, "put": 0.0})
                w_mult = wv * c["contract_mult"] * 0.01
                am = agg_m.setdefault((km, c["side"]), [0.0, 0.0, 0.0])  # [w_abs, iv_w, t_w]
                if c["side"] == "C":
                    sl_m["call"] += gm
                else:
                    sl_m["put"] -= gm
                am[0] += w_mult
                am[1] += w_mult * iv_c
                am[2] += w_mult * t_c
            if not by_km:
                continue
            ks_m = sorted(by_km)
            net_m = {k: by_km[k]["call"] + by_km[k]["put"] for k in ks_m}
            tot_m = sum(net_m.values())
            ww_m = [k for k in ks_m if S * 0.94 <= k <= S * 1.06] or ks_m
            cc_m = [k for k in ww_m if k >= S * 0.999] or ww_m
            pc_m = [k for k in ww_m if k <= S * 1.001] or ww_m
            pos_cm = [k for k in cc_m if net_m[k] > 0]
            cw_m = max(pos_cm, key=lambda k: net_m[k]) if pos_cm else max(cc_m, key=lambda k: by_km[k]["call"])
            neg_pm = [k for k in pc_m if net_m[k] < 0]
            if neg_pm:
                mx_nm = max(abs(net_m[k]) for k in neg_pm)
                sig_nm = [k for k in neg_pm if abs(net_m[k]) >= 0.02 * mx_nm] or neg_pm
                pw_m = min(sig_nm, key=lambda k: (net_m[k], by_km[k]["put"]))
            else:
                pw_m = max(pc_m, key=lambda k: abs(by_km[k]["put"]))
            if pw_m == cw_m and len(ww_m) > 1:
                alt_pm = [k for k in pc_m if k != cw_m] or [k for k in ww_m if k != cw_m]
                pw_m = max(alt_pm, key=lambda k: abs(by_km[k]["put"]))
            # Fast 25-pt spot-gamma flip on (strike, side)-separated nodes so equal Call/Put OI never cancels!
            ag_nodes = [
                (km, v[1] / v[0], v[2] / v[0], v[0] if side == "C" else -v[0])
                for (km, side), v in agg_m.items() if v[0] > 0
            ]
            prof_m = []
            for gi in range(25):
                px = S * 0.94 + (S * 0.12) * gi / 24.0
                px2 = px * px
                gv_m = 0.0
                for km, iv_a, t_a, wn in ag_nodes:
                    gv_m += gamma(px, km, t_a, iv_a) * wn * px2
                prof_m.append((px, gv_m))
            flip_m = None
            for (x0, y0), (x1, y1) in zip(prof_m, prof_m[1:]):
                if (y0 <= 0 < y1) or (y0 >= 0 > y1):
                    cx = x0 + (x1 - x0) * (abs(y0) / (abs(y0) + abs(y1) or 1.0))
                    if flip_m is None or abs(cx - S) < abs(flip_m - S):
                        flip_m = cx
            mtf_walls.append({
                "tier": t_lbl,
                "n_exps": len(t_exps),
                "call_wall": sc(cw_m),
                "call_net": net_m[cw_m],
                "put_wall": sc(pw_m),
                "put_net": net_m[pw_m],
                "flip": sc(flip_m) if flip_m is not None else None,
                "net_gex": tot_m,
            })
        with LOCK:
            mc_m = bundle.setdefault("_mtf_cache", {})
            mc_m[mtf_cache_key] = mtf_walls
            if len(mc_m) > 8:
                bundle["_mtf_cache"] = {mtf_cache_key: mc_m[mtf_cache_key]}

    # Gross Gamma Peaks (G-MAX), Pure Call Peak, Pure Put Peak
    near_35 = [k for k in strikes if S * 0.965 <= k <= S * 1.035]
    near_40 = [k for k in strikes if S * 0.96 <= k <= S * 1.04] or near_35
    gross_sorted = sorted(
        near_35,
        key=lambda k: abs(by_k[k]["call"]) + abs(by_k[k]["put"]),
        reverse=True,
    )
    gross_max = [
        {
            "rank": idx + 1,
            "price": sc(k),
            "gross": abs(by_k[k]["call"]) + abs(by_k[k]["put"]),
            "net": net[k],
            "call": by_k[k]["call"],
            "put": by_k[k]["put"],
        }
        for idx, k in enumerate(gross_sorted[:2])
        if (abs(by_k[k]["call"]) + abs(by_k[k]["put"])) > 0
    ]
    pure_call_k = max(near_40, key=lambda k: by_k[k]["call"]) if near_40 else None
    pure_put_k = min(near_40, key=lambda k: by_k[k]["put"]) if near_40 else None
    pure_call_peak = (
        {"price": sc(pure_call_k), "call": by_k[pure_call_k]["call"], "net": net[pure_call_k]}
        if pure_call_k is not None and by_k[pure_call_k]["call"] > 0 else None
    )
    pure_put_peak = (
        {"price": sc(pure_put_k), "put": by_k[pure_put_k]["put"], "net": net[pure_put_k]}
        if pure_put_k is not None and by_k[pure_put_k]["put"] < 0 else None
    )

    # Local Zero Gamma Flips (strike-to-strike sign crossings inside ±3.5% distinct from main Zero Gamma)
    flip_disp = sc(flip)
    local_flips = []
    for k0, k1 in zip(near_35, near_35[1:]):
        n0, n1 = net[k0], net[k1]
        if (n0 < 0 < n1) or (n0 > 0 > n1):
            frac = abs(n0) / (abs(n0) + abs(n1) or 1.0)
            p_cross = sc(k0 + (k1 - k0) * frac)
            if abs(p_cross - flip_disp) <= max(0.01, spot_disp_now * 0.0012):
                continue
            local_flips.append({
                "price": p_cross,
                "dir": "neg_to_pos" if n0 < 0 else "pos_to_neg",
            })
    local_flips = sorted(local_flips, key=lambda x: abs(x["price"] - spot_disp_now))[:4]

    # Gamma Vacuum / Air Pockets (weak-gamma corridors inside ±3.0% where price slips quickly)
    near_30 = [k for k in strikes if S * 0.97 <= k <= S * 1.03]
    mx_n30 = max((abs(net[k]) for k in near_30), default=1.0) or 1.0
    air_pockets = []
    for k0, k1 in zip(near_30, near_30[1:]):
        width_pct = (k1 - k0) / max(S, 1e-6)
        if width_pct < 0.0018:
            continue
        edge_max = max(abs(net[k0]), abs(net[k1]))
        if edge_max <= 0.14 * mx_n30:
            air_pockets.append({
                "lo": sc(k0),
                "hi": sc(k1),
                "mid": sc((k0 + k1) * 0.5),
                "strength_pct": round(edge_max / mx_n30 * 100.0, 1),
            })
    air_pockets = sorted(air_pockets, key=lambda x: abs(x["mid"] - spot_disp_now))[:3]

    gex_analytics = {
        "mtf_walls": mtf_walls,
        "gross_max": gross_max,
        "pure_call_peak": pure_call_peak,
        "pure_put_peak": pure_put_peak,
        "local_flips": local_flips,
        "air_pockets": air_pockets,
    }

    iv_real_cnt = len(sel) - iv_fallback_count
    iv_source_lbl = (
        "Live Chain IV"
        if iv_fallback_count == 0
        else f"Live IV ({iv_real_cnt}/{len(sel)} real, {iv_fallback_count} RV20-fill)"
    )
    intraday_flow = compute_intraday_flow(sel, S, scale, eff_t, eff_iv, by_k)
    auction = detect_auction_events(iv_bars, gex_levels, tick["spot"])
    trade_planner = build_trade_planner(
        sym, tick["spot"], net_total, call_total, put_total,
        sc(call_wall), sc(put_wall), sc(flip), round(em * scale, 2),
        round(atm_iv * 100, 2), iv_source_lbl, gex_levels, intraday_flow, auction, iv_bars,
        surface_levels=surface_levels,
        feed_label=tick["feed"],
        flip_exists=flip_exists,
    )

    frame = {
        "symbol": sym,
        "underlying": under,
        "scale": round(scale, 6),
        "weight_mode": w_mode,
        "spot": tick["spot"],
        "spot_underlying": round(S, 4),
        "spot_dir": spot_dir,
        "bid": tick["bid"],
        "ask": tick["ask"],
        "feed_label": tick["feed"],
        "market_state": tick["state"],
        "tick_seq": tick_seq,
        "chain_age_sec": round(time.time() - bundle["fetched_at"], 1),
        "heatmap_changed": hm_changed,
        "hm_ts": hm_ts_out,
        "net_gex": net_total,
        "call_gex": call_total,
        "put_gex": put_total,
        "call_wall": sc(call_wall),
        "put_wall": sc(put_wall),
        "flip": sc(flip),
        "flip_exists": flip_exists,
        "em": round(em * scale, 2),
        "iv": round(atm_iv * 100, 2),
        "iv_source": iv_source_lbl,
        "front_exp": dt.datetime.fromtimestamp(sel_exps[0], dt.timezone.utc).strftime("%Y-%m-%d"),
        "last_exp": dt.datetime.fromtimestamp(sel_exps[-1], dt.timezone.utc).strftime("%b %d").upper(),
        "contracts": len(sel),
        "n_strikes": len(strikes),
        "n_exps": len(sel_exps),
        "heavy": [sc(k) for k in heavy],
        "cloud": {"lo": sc(cloud_lo), "hi": sc(cloud_hi), "strikes": cloud_strikes, "density": cloud_density},
        "interval_map": {
            "times": iv_times,
            "strikes": [sc(k) for k in iv_strikes_u],
            "points": iv_points,
            "max_abs": iv_max_abs,
            "weight_mode": w_mode,
            "source_bars": f"{live_mins_cnt}m recorded + BS model (current OI)",
            "live_mins": live_mins_cnt,
        },
        "strikes": [
            {"k": sc(k), "call": by_k[k]["call"], "put": by_k[k]["put"], "net": net[k]}
            for k in strikes if S * 0.94 <= k <= S * 1.06
        ],
        "profile": [{"x": sc(x), "y": y} for x, y in prof],
        "exps": [
            {
                "ts": e,
                "label": dt.datetime.fromtimestamp(e, dt.timezone.utc).strftime("%Y-%m-%d"),
                "short": dt.datetime.fromtimestamp(e, dt.timezone.utc).strftime("%b %d").upper(),
                "net": sum(v["call"] + v["put"] for (k, ee), v in cell.items() if ee == e),
            }
            for e in sel_exps
        ],
        "matrix_exps": [
            {"ts": e, "label": dt.datetime.fromtimestamp(e, dt.timezone.utc).strftime("%b %d").upper()}
            for e in mx_exps
        ],
        "cells": [
            {"k": sc(k), "e": e, "call": v["call"], "put": v["put"]}
            for (k, e), v in mx_cell.items() if k in matrix_strike_set
        ],
        "matrix_strikes": [sc(k) for k in sorted(matrix_strikes, reverse=True)],
        "gex_levels": gex_levels,
        "gex_ladder": {
            "pos": [
                {"rank": idx + 1, "code": f"GEX +{idx + 1}", "price": sc(k), "net": net[k], "call": by_k[k]["call"], "put": by_k[k]["put"]}
                for idx, k in enumerate(lad_pos_k)
            ],
            "neg": [
                {"rank": idx + 1, "code": f"GEX -{idx + 1}", "price": sc(k), "net": net[k], "call": by_k[k]["call"], "put": by_k[k]["put"]}
                for idx, k in enumerate(lad_neg_k)
            ],
            "extra_levels": extra_levels,
            "hidden_puts": hidden_puts_list,
            "hidden_calls": hidden_calls_list,
        },
        "surface_levels": surface_levels,
        "surface_price": sf_price,
        "intraday_flow": intraday_flow,
        "gex_analytics": gex_analytics,
        "greeks_ext": {
            "net_charm": round(tot_charm, 0),
            "net_vanna": round(tot_vanna, 0),
            "net_speed": round(tot_speed, 0),
            "net_zomma": round(tot_zomma, 0),
            "max_pain": sc(max_pain_u),
            "max_pain_0dte": sc(mp_0dte_u) if mp_0dte_u is not None else None,
            "max_pain_1w": sc(mp_1w_u) if mp_1w_u is not None else None,
            "max_pain_all": sc(mp_all_u) if mp_all_u is not None else None,
            "cw_speed": round(by_k_ext.get(call_wall, {}).get("speed", 0.0), 0),
            "pw_speed": round(by_k_ext.get(put_wall, {}).get("speed", 0.0), 0),
            "strikes": [
                {
                    "k": sc(k),
                    "charm": round(by_k_ext[k]["charm"], 0),
                    "vanna": round(by_k_ext[k]["vanna"], 0),
                    "speed": round(by_k_ext[k]["speed"], 0),
                    "zomma": round(by_k_ext[k]["zomma"], 0),
                }
                for k in strikes
                if S * 0.93 <= k <= S * 1.07
            ],
            "note": "Exact Black-Scholes (r=0) on real OI/IV · standard dealer sign (Call=+/Put=-)",
        },
        "auction": auction,
        "trade_planner": trade_planner,
        "csv": ",".join(csv),
        "generated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    }
    if include_heatmap or hm_changed:
        frame["heatmap"] = hm_out
    return frame, hm_out, hm_spot_out, hm_ts_out


def ensure_frame_builder(sym_u: str, dte: str, weight: str) -> None:
    fk = f"{sym_u}|{dte}|{weight}"
    with LOCK:
        if fk in LIVE_FRAME_BUILDERS:
            return
        LIVE_FRAME_BUILDERS.add(fk)

    def _builder() -> None:
        prev_hm = None
        prev_hm_spot = None
        prev_hm_ts = None
        prev_spot = None
        last_build_ts = 0.0
        last_chain_ts = 0.0
        ver = 0
        hm_ver = 0
        bundle_key = f"{sym_u}|{dte}"
        last_b_tseq = -1
        try:
            while True:
                t0 = time.time()
                with LOCK:
                    last_seen = LIVE_FRAME_LAST_SEEN.get(fk, 0.0)
                    cur_b_tseq = TICK_SEQ.get(sym_u, 0)
                if t0 - last_seen > (15.0 if IS_CLOUD else 45.0):
                    return
                last_b_tseq = cur_b_tseq
                try:
                    with LOCK:
                        bundle = CHAIN_CACHE.get(bundle_key)
                    if bundle is None:
                        bundle = load_chain_bundle(sym_u, dte, force=False)
                    elif t0 - bundle["fetched_at"] >= CHAIN_TTL:
                        trigger_chain_refresh_async(sym_u, dte)

                    tick = get_fast_live_tick(
                        bundle["sym"], bundle["under"], bundle["ref"],
                        bundle["base_spot_u"], bundle["base_scale"],
                    )
                    need_build = (
                        ver == 0
                        or prev_spot is None
                        or tick["spot"] != prev_spot
                        or bundle["fetched_at"] != last_chain_ts
                        or (t0 - last_build_ts) >= (2.5 if IS_CLOUD else 0.6)
                    )
                    if need_build:
                        ver += 1
                        frame, prev_hm, prev_hm_spot, prev_hm_ts = compute_frame(
                            bundle,
                            tick,
                            dte,
                            weight_mode=weight,
                            prev_hm=prev_hm,
                            prev_hm_spot=prev_hm_spot,
                            prev_hm_ts=prev_hm_ts,
                            tick_seq=ver,
                            prev_spot=prev_spot,
                            include_heatmap=(ver == 1),
                        )
                        prev_spot = frame["spot"]
                        last_build_ts = time.time()
                        last_chain_ts = bundle["fetched_at"]
                        update_radar_from_frame(frame)
                        if dte == "0dte" and weight in ("oi", ""):
                            record_gex_snapshot(frame, force=False)
                        if frame.get("heatmap_changed") or hm_ver == 0:
                            hm_ver += 1
                        # Always attach latest heatmap inside shared CACHE & bytes_full; keep bytes_slim lightweight for steady ticks
                        if "heatmap" not in frame and prev_hm is not None:
                            frame_full = {**frame, "heatmap": prev_hm}
                            f_bytes_full = json.dumps(frame_full, separators=(",", ":")).encode("utf-8")
                            f_bytes_slim = json.dumps(frame, separators=(",", ":")).encode("utf-8")
                        else:
                            frame_full = frame
                            f_bytes_full = json.dumps(frame, separators=(",", ":")).encode("utf-8")
                            f_bytes_slim = f_bytes_full
                        with LOCK:
                            CACHE[f"{sym_u}|{dte}|{weight}"] = (last_build_ts, frame_full)
                            if weight in ("oi", ""):
                                CACHE[f"{sym_u}|{dte}"] = (last_build_ts, frame_full)
                            if IS_CLOUD and len(CACHE) > 4:
                                for old_ck in sorted(CACHE, key=lambda k: float(CACHE[k][0]))[:-4]:
                                    CACHE.pop(old_ck, None)
                            LIVE_FRAME_CACHE[fk] = {
                                "ver": ver,
                                "hm_ver": hm_ver,
                                "bytes": f_bytes_full,
                                "bytes_slim": f_bytes_slim,
                                "spot": frame["spot"],
                                "bid": frame.get("bid"),
                                "ask": frame.get("ask"),
                                "feed_label": frame["feed_label"],
                                "contracts": frame["contracts"],
                                "chain_age_sec": frame["chain_age_sec"],
                                "ts": last_build_ts,
                            }
                            TICK_COND.notify_all()
                        _ws_fanout_frame(fk, sym_u, ver, hm_ver, f_bytes_full, f_bytes_slim)
                except Exception:
                    time.sleep(0.5)
                    continue
                elapsed = time.time() - t0
                min_gap = 0.25 if IS_CLOUD else 0.05
                if elapsed < min_gap:
                    time.sleep(min_gap - elapsed)
                with LOCK:
                    TICK_COND.wait_for(lambda: TICK_SEQ.get(sym_u, 0) != last_b_tseq, timeout=(1.5 if IS_CLOUD else 0.4))
        finally:
            with LOCK:
                LIVE_FRAME_BUILDERS.discard(fk)
                if time.time() - LIVE_FRAME_LAST_SEEN.get(fk, 0.0) > 40.0:
                    LIVE_FRAME_CACHE.pop(fk, None)

    threading.Thread(target=_builder, daemon=True).start()


def _aggregate_ohlcv(bars: list[dict], bucket_sec: int) -> list[dict]:
    if not bars:
        return []
    b_sec = max(60, int(bucket_sec or 60))
    buckets: dict[int, dict] = {}
    for b in sorted(bars, key=lambda x: float(x.get("ts") or 0.0)):
        ts_raw = float(b.get("ts") or 0.0)
        cl = float(b.get("c") or 0.0)
        if ts_raw <= 0 or cl <= 0:
            continue
        op = float(b.get("o") or cl)
        hi = max(float(b.get("h") or max(op, cl)), op, cl)
        lo = min(float(b.get("l") or min(op, cl)), op, cl)
        is_t = bool(b.get("is_tape", False))
        vl = 0.0 if is_t else max(0.0, float(b.get("v") or 0.0))
        bk = int(ts_raw // b_sec) * b_sec
        cur = buckets.get(bk)
        if cur is None:
            buckets[bk] = {
                "ts": float(bk),
                "o": op,
                "h": hi,
                "l": lo,
                "c": cl,
                "v": vl,
                "is_tape": is_t,
            }
        else:
            if cur["is_tape"] and not is_t:
                cur["o"] = op
                cur["h"] = hi
                cur["l"] = lo
                cur["c"] = cl
                cur["v"] = vl
                cur["is_tape"] = False
            elif not is_t or cur["is_tape"]:
                if hi > cur["h"]:
                    cur["h"] = hi
                if lo < cur["l"]:
                    cur["l"] = lo
                cur["c"] = cl
                if not is_t:
                    cur["v"] += vl
                cur["is_tape"] = bool(cur["is_tape"] and is_t)
    return [buckets[k] for k in sorted(buckets.keys())]


def _fetch_yahoo_hist_prefix(sym_u: str, tf_l: str, tf_sec: int, yh_iv: str) -> tuple[list[dict], str]:
    """Fetch deep multi-year historical OHLCV prefix (cached 30m) from Yahoo Finance."""
    hk = f"{sym_u}|{tf_l}"
    now_t = time.time()
    with LOCK:
        hit = HIST_CACHE.get(hk)
    if hit and (now_t - hit[0]) < HIST_CACHE_TTL:
        return hit[1], hit[2]

    under, _ = ALIASES.get(sym_u, (sym_u, None))
    if tf_l == "d1":
        if sym_u in ("USTEC", "NQ", "NAS100"):
            yh_sym = "^NDX"
        elif sym_u in ("US500", "SP500", "ES", "SPX", "SPXW"):
            yh_sym = "^GSPC"
        elif sym_u in ("XAUUSD", "XAU", "GOLD", "GC"):
            yh_sym = "GC=F"
        else:
            yh_sym = under
    else:
        if sym_u in ("USTEC", "NQ", "NAS100"):
            yh_sym = "NQ=F"
        elif sym_u in ("US500", "SP500", "ES", "SPX", "SPXW"):
            yh_sym = "ES=F"
        elif sym_u in ("XAUUSD", "XAU", "GOLD", "GC"):
            yh_sym = "GC=F"
        else:
            yh_sym = under

    if tf_l == "d1":
        p1 = int(dt.datetime(2006, 1, 1, tzinfo=dt.timezone.utc).timestamp())
        p2 = int(now_t)
        q_str = f"interval=1d&period1={p1}&period2={p2}"
    elif tf_l in ("h4", "h1"):
        q_str = "interval=60m&range=730d&includePrePost=true"
    elif tf_l in ("m30", "m15", "m5"):
        q_str = f"interval={yh_iv}&range={'14d' if (IS_CLOUD and tf_l == 'm5') else '60d'}&includePrePost=true"
    else:
        q_str = "interval=1m&range=7d&includePrePost=true"

    tmp: list[dict] = []
    try:
        cookie_hdr = get_yahoo_cookie_optional()
        enc = urllib.parse.quote(yh_sym, safe="")
        url = f"https://query2.finance.yahoo.com/v8/finance/chart/{enc}?{q_str}"
        data = _yahoo_get_json(url, cookie_hdr, timeout=10)
        res = data["chart"]["result"][0]
        ts_list = res.get("timestamp") or []
        q0 = (res.get("indicators") or {}).get("quote", [{}])[0]
        opens = q0.get("open") or []
        highs = q0.get("high") or []
        lows = q0.get("low") or []
        closes = q0.get("close") or []
        vols = q0.get("volume") or []
        for idx, (t, op, hi, lo, cl) in enumerate(zip(ts_list, opens, highs, lows, closes)):
            if cl is None or float(cl) <= 0:
                continue
            cl_f = float(cl)
            op_f = float(op) if op is not None and float(op) > 0 else cl_f
            hi_f = float(hi) if hi is not None and float(hi) > 0 else max(op_f, cl_f)
            lo_f = float(lo) if lo is not None and float(lo) > 0 else min(op_f, cl_f)
            hi_f = max(hi_f, op_f, cl_f)
            lo_f = min(lo_f, op_f, cl_f)
            vl_f = float(vols[idx]) if idx < len(vols) and vols[idx] is not None and float(vols[idx]) > 0 else 0.0
            ts_f = float(int(float(t) // 86400) * 86400) if tf_l == "d1" else float(t)
            tmp.append({"ts": ts_f, "o": op_f, "h": hi_f, "l": lo_f, "c": cl_f, "v": vl_f})
        if tf_l in ("m3", "h4") and tmp:
            tmp = _aggregate_ohlcv(tmp, tf_sec)
        tmp = _sanitize_bars(tmp, tf_sec, tf_l)
        # Keep payloads snappy while preserving full multi-year D1 & 2Y H4/H1 lookback!
        cap = {"d1": 6000, "h4": 4500, "h1": 5500, "m30": 2600, "m15": 4600, "m5": 4500, "m3": 3000, "m1": 3600}.get(tf_l, 4500)
        if len(tmp) > cap:
            tmp = tmp[-cap:]
    except Exception:
        # Preserve previous good history cache on transient Yahoo timeout instead of poisoning with []!
        if hit and hit[1]:
            return hit[1], hit[2]
        tmp = []

    if tmp:
        with LOCK:
            HIST_CACHE[hk] = (now_t, tmp, yh_sym)
            cap_h = 6 if IS_CLOUD else 24
            if len(HIST_CACHE) > cap_h:
                for ok in sorted(HIST_CACHE, key=lambda k: HIST_CACHE[k][0])[:-cap_h]:
                    HIST_CACHE.pop(ok, None)
    elif hit and hit[1]:
        return hit[1], hit[2]
    return tmp, yh_sym


def _median_ratio(pairs: list[tuple[float, float]]) -> float:
    rats = [a / b for (a, b) in pairs if a > 0 and b > 0]
    if not rats:
        return 1.0
    rats.sort()
    return rats[len(rats) // 2]


def _extract_yh_sub_bars(data: dict | None) -> list[tuple[int, float, float, float, float, float]]:
    if not data:
        return []
    try:
        res = data["chart"]["result"][0]
        ts_l = res.get("timestamp") or []
        q0 = (res.get("indicators") or {}).get("quote", [{}])[0]
        opens = q0.get("open") or []
        highs = q0.get("high") or []
        lows = q0.get("low") or []
        closes = q0.get("close") or []
        vols = q0.get("volume") or []
        out: list[tuple[int, float, float, float, float, float]] = []
        for idx, (t, op, hi, lo, cl) in enumerate(zip(ts_l, opens, highs, lows, closes)):
            if cl is None or float(cl) <= 0:
                continue
            cf = float(cl)
            of = float(op) if op is not None and float(op) > 0 else cf
            hf = max(float(hi) if hi is not None and float(hi) > 0 else cf, of, cf)
            lf = min(float(lo) if lo is not None and float(lo) > 0 else cf, of, cf)
            vf = float(vols[idx]) if idx < len(vols) and vols[idx] is not None and float(vols[idx]) > 0 else 0.0
            out.append((int(float(t)), of, hf, lf, cf, vf))
        return out
    except Exception:
        return []


def _enrich_bars_with_tradfi_subbars(sym_u: str, tf_l: str, tf_sec: int, bars: list[dict], tail_only: bool) -> tuple[list[dict], str]:
    """Attach 100% pure traditional-market real volume & sub-bar VWAP/buy-sell orderflow onto EVERY candle (zero crypto!)."""
    if not bars or sym_u in ("BTC", "ETH"):
        return bars, ""
    b_sec = 86400 if tf_l == "d1" else max(60, tf_sec)
    spec = TRADFI_TV_SPEC.get(sym_u)
    tv_sym, ext_sess, _, unit_lbl = spec if spec else (f"NASDAQ:{sym_u}", True, sym_u, "shares")
    tv_iv = TF_TO_TV_IV.get(tf_l, "5")
    ttl_main = 3.0 if tail_only else (15.0 if tf_l in ("m1", "m3", "m5") else 45.0)
    ttl_1m = 4.0 if tail_only else 25.0

    # Primary CME/COMEX/CBOE/SIP Yahoo ticker for authoritative exchange volume
    if sym_u in ("USTEC", "NAS100", "NQ"):
        yh_vol_sym = "NQ=F"
        of_sym_lbl = "CME:NQ=F"
    elif sym_u in ("US500", "SP500", "ES"):
        yh_vol_sym = "ES=F"
        of_sym_lbl = "CME:ES=F"
    elif sym_u in ("GOLD", "GC"):
        yh_vol_sym = "GC=F"
        of_sym_lbl = "COMEX:GC=F"
    elif sym_u in ("SPX", "SPXW"):
        yh_vol_sym = "^SPX"
        of_sym_lbl = "CBOE:SPX"
    elif sym_u in ("XAUUSD", "XAU", "XAGUSD", "XAG"):
        yh_vol_sym = ""
        of_sym_lbl = tv_sym
    else:
        yh_vol_sym, _ = ALIASES.get(sym_u, (sym_u, None))
        of_sym_lbl = tv_sym

    # Run TradingView WS, Yahoo exchange sub-bars, and Dukascopy Jetta ECN ticks CONCURRENTLY (2.7x faster!)
    tv_reqs: list[tuple[str, str, int, bool, float]] = []
    if spec:
        n_main = 120 if tail_only else (1500 if IS_CLOUD else (2000 if tf_l in ("m5", "d1") else 1200))
        tv_reqs.append((tv_sym, tv_iv, n_main, ext_sess, ttl_main))
        if tf_l in ("m3", "m5", "m15", "m30", "h1"):
            tv_reqs.append((tv_sym, "1", 120 if tail_only else (900 if IS_CLOUD else 1200), ext_sess, ttl_1m))

    def _fetch_yh_pair():
        if not yh_vol_sym:
            return [], []
        if tf_l == "m1" and sym_u in ("NQ", "ES", "GOLD", "GC") and sum(1 for bx in bars[-20:] if float(bx.get("v") or 0.0) > 0) >= 10:
            return [], []
        ym: list[tuple[int, float, float, float, float, float]] = []
        ys: list[tuple[int, float, float, float, float, float]] = []
        try:
            cookie_hdr = get_yahoo_cookie_optional()
            if tf_l in ("m1", "m3", "m5"):
                q_sub = "interval=1m&range=1d&includePrePost=true" if tail_only else "interval=1m&range=5d&includePrePost=true"
                ys = _extract_yh_sub_bars(_yh_fetch_sub(yh_vol_sym, q_sub, cookie_hdr, 8.0 if tail_only else 35.0, 7.0))
                if tf_l == "m1":
                    ym = ys
                elif tf_l == "m5":
                    # Also fetch authoritative 5m exchange volume (CME NQ=F / ES=F / ^SPX / SIP) so CFD bars match exact CME contracts even when Yahoo 1m misses trailing bars!
                    q_m5 = "interval=5m&range=5d&includePrePost=true" if tail_only else "interval=5m&range=30d&includePrePost=true"
                    ym = _extract_yh_sub_bars(_yh_fetch_sub(yh_vol_sym, q_m5, cookie_hdr, 12.0 if tail_only else 90.0, 7.0))
            elif tf_l in ("m15", "m30", "h1"):
                q_sub = "interval=5m&range=5d&includePrePost=true" if tail_only else "interval=1m&range=5d&includePrePost=true"
                ys = _extract_yh_sub_bars(_yh_fetch_sub(yh_vol_sym, q_sub, cookie_hdr, 20.0 if tail_only else 45.0, 7.0))
                if not tail_only:
                    ym = _extract_yh_sub_bars(_yh_fetch_sub(yh_vol_sym, "interval=15m&range=60d&includePrePost=true", cookie_hdr, 300.0, 8.0))
            else:
                ys = _extract_yh_sub_bars(_yh_fetch_sub(yh_vol_sym, "interval=1h&range=730d&includePrePost=true", cookie_hdr, 900.0, 10.0))
        except Exception:
            pass
        return ym, ys

    def _fetch_duka_pre():
        if sym_u in DUKA_JETTA_MAP and tf_l in ("m1", "m3", "m5", "m15", "m30", "h1"):
            last_bar_ts = int(float(bars[-1].get("ts") or 0.0)) if bars else None
            n_hr = 2 if tail_only else (5 if IS_CLOUD else (6 if tf_l in ("m1", "m3", "m5") else 8))
            try:
                return _fetch_duka_jetta_recent_ticks(sym_u, ref_end_ts=last_bar_ts, n_hours=n_hr, max_probe_back=(5 if last_bar_ts else 12))
            except Exception:
                return "", []
        return "", []

    with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 3)) as ex_e:
        f_tv = ex_e.submit(_fetch_tv_bars_batch, tv_reqs, 3.5) if tv_reqs else None
        f_yh = ex_e.submit(_fetch_yh_pair) if yh_vol_sym else None
        f_dk = ex_e.submit(_fetch_duka_pre) if (sym_u in DUKA_JETTA_MAP and tf_l in ("m1", "m3", "m5", "m15", "m30", "h1")) else None
        tv_data = (f_tv.result() or {}) if f_tv is not None else {}
        yh_main, yh_sub = f_yh.result() if f_yh is not None else ([], [])
        duka_sym_used, duka_ticks = f_dk.result() if f_dk is not None else ("", [])

    tv_main = tv_data.get((tv_sym, tv_iv, ext_sess)) or []
    tv_1m = tv_data.get((tv_sym, "1", ext_sess)) or []

    # Build volume-by-bucket dictionaries and compute CME-vs-OANDA scaling ratio when bridging 10m CME delay
    def _bucket_rows(rows_in: list[tuple[int, float, float, float, float, float]]) -> dict[int, list[tuple[int, float, float, float, float, float]]]:
        mp: dict[int, list[tuple[int, float, float, float, float, float]]] = {}
        for r in rows_in:
            if r[5] > 0:
                mp.setdefault((r[0] // b_sec) * b_sec, []).append(r)
        return mp

    tv_main_bk: dict[int, tuple[int, float, float, float, float, float]] = {}
    for r in tv_main:
        if r[5] > 0:
            tv_main_bk[(r[0] // b_sec) * b_sec] = r
    yh_main_bk: dict[int, tuple[int, float, float, float, float, float]] = {}
    for r in yh_main:
        if r[5] > 0:
            yh_main_bk[(r[0] // b_sec) * b_sec] = r

    tv_1m_by_bk = _bucket_rows(tv_1m)
    yh_sub_by_bk = _bucket_rows(yh_sub)

    # Scale OANDA bridge ticks to real CME contracts on overlapping buckets for NQ=F / ES=F / GC=F (require >=3 overlaps + clamp!)
    bridge_scale = 1.0
    bridge_valid = False
    _is_cme_fut_alias = sym_u in ("USTEC", "NAS100", "NQ", "US500", "SP500", "ES", "GOLD", "GC")
    if _is_cme_fut_alias:
        ov_pairs: list[tuple[float, float]] = []
        yh_ref_v: dict[int, float] = {}
        for bk, r in yh_main_bk.items():
            if r[5] > 0:
                yh_ref_v[bk] = r[5]
        for bk, slist in yh_sub_by_bk.items():
            sv_y = sum(x[5] for x in slist)
            if sv_y > 0:
                yh_ref_v[bk] = sv_y
        for bk in sorted(set(yh_ref_v) & set(tv_main_bk))[-30:]:
            yv = yh_ref_v[bk]
            ov = tv_main_bk[bk][5]
            if yv > 0 and ov > 0:
                ov_pairs.append((yv, ov))
        if len(ov_pairs) < 3:
            for bk in sorted(set(yh_ref_v) & set(tv_1m_by_bk))[-30:]:
                yv = yh_ref_v[bk]
                ov = sum(x[5] for x in tv_1m_by_bk[bk])
                if yv > 0 and ov > 0:
                    ov_pairs.append((yv, ov))
        if len(ov_pairs) >= 3:
            bridge_scale = max(0.05, min(500.0, _median_ratio(ov_pairs)))
            bridge_valid = True

    _is_cfd_tick_feed = (
        sym_u in ("USTEC", "NAS100", "US500", "SP500", "SPX", "SPXW", "XAUUSD", "XAU", "XAGUSD", "XAG")
        or (sym_u in CAPITAL_EPIC_MAP and bool(FEEDS.get("capital_api_key")))
    )
    prev_c = 0.0
    enriched = 0
    for b in bars:
        bk = (int(float(b.get("ts") or 0.0)) // b_sec) * b_sec
        bh = float(b.get("h") or 0.0)
        bl = float(b.get("l") or 0.0)
        bo = float(b.get("o") or 0.0)
        bc = float(b.get("c") or 0.0)
        b_rng = bh - bl

        # Priority 1: Real exchange sub-bars (CME 1m / SIP 1m / OANDA 1m)
        sub_list = yh_sub_by_bk.get(bk)
        sub_scale = 1.0
        used_tv_sub = False
        yh_main_row = yh_main_bk.get(bk)
        if not sub_list and tv_1m_by_bk.get(bk):
            sub_list = tv_1m_by_bk[bk]
            sub_scale = bridge_scale if (_is_cme_fut_alias and bridge_valid) else 1.0
            used_tv_sub = True

        # Ensure candle volume b["v"] is real non-zero whenever CME / OANDA / Cboe BZX has real volume
        cur_v = 0.0 if b.get("is_tape") else max(0.0, float(b.get("v") or 0.0))
        if cur_v <= 0:
            if yh_main_row and yh_main_row[5] > 0:
                cur_v = yh_main_row[5]
            elif sub_list:
                cur_v = sum(x[5] for x in sub_list) * sub_scale
            elif bk in tv_main_bk:
                tv_sc = bridge_scale if (_is_cme_fut_alias and bridge_valid) else 1.0
                cur_v = tv_main_bk[bk][5] * tv_sc
            if cur_v > 0:
                b.pop("is_tape", None)
                b["v"] = round(cur_v, 2)
        elif _is_cme_fut_alias and sub_list and not used_tv_sub:
            # Prefer real CME traded contract count over broker tickVolume for index/gold futures display
            cme_v = sum(x[5] for x in sub_list)
            if cme_v > 0:
                cur_v = cme_v
        elif yh_main_row and yh_main_row[5] > 0 and sym_u not in ("SPX", "SPXW", "XAUUSD", "XAU", "XAGUSD", "XAG"):
            cur_v = yh_main_row[5]

        if sub_list:
            tot_v = 0.0
            buy_v = 0.0
            pv_sum = 0.0
            s_lo = min(x[3] for x in sub_list)
            s_hi = max(x[2] for x in sub_list)
            p_c = 0.0
            for _, so, sh, sl, sc, sv in sub_list:
                if sv <= 0:
                    continue
                sv_s = sv * sub_scale
                bf = _ohlc_tick_path_buy_frac(so, sh, sl, sc, p_c)
                p_c = sc
                tot_v += sv_s
                buy_v += sv_s * bf
                pv_sum += sv_s * ((sh + sl + sc) / 3.0)
            if tot_v > 0:
                sub_vwap = pv_sum / tot_v
                if (s_hi - s_lo) > 1e-9 and b_rng > 1e-9:
                    frac = max(0.0, min(1.0, (sub_vwap - s_lo) / (s_hi - s_lo)))
                    vw_px = bl + frac * b_rng
                else:
                    vw_px = (bh + bl + bc) / 3.0
                # If tv_1m provided the buy/sell split & VWAP while Yahoo 5m has exact CME/SIP volume for this exact bucket, anchor volume to Yahoo 5m!
                buy_ratio = max(0.0, min(1.0, buy_v / tot_v))
                anchored_yh = False
                if used_tv_sub and yh_main_row and yh_main_row[5] > 0:
                    tot_v = float(yh_main_row[5])
                    buy_v = tot_v * buy_ratio
                    anchored_yh = True
                eff_unit = unit_lbl
                eff_sym = of_sym_lbl if (not used_tv_sub or anchored_yh) else tv_sym
                if used_tv_sub and (not anchored_yh) and _is_cme_fut_alias and (not bridge_valid):
                    eff_unit = "ticks"
                elif sym_u in ("SPX", "SPXW") and tot_v < 100000:
                    eff_unit = "ticks"
                b["of_v"] = round(tot_v, 2)
                b["of_tbv"] = round(min(tot_v, max(0.0, buy_v)), 2)
                b["of_vwap"] = round(max(bl, min(bh, vw_px)), 4)
                b["of_sym"] = eff_sym
                b["of_unit"] = eff_unit
                b["of_aggr"] = "ohlc_est"
                # Keep canonical candle volume b["v"] aligned with real exchange volume (eliminates Yahoo->Biquote/Capital cliffs in Histogram/RVOL!)
                if (not used_tv_sub or anchored_yh or (_is_cme_fut_alias and bridge_valid)) and sym_u not in ("SPX", "SPXW", "XAUUSD", "XAU", "XAGUSD", "XAG"):
                    b["v"] = round(tot_v, 2)
                    b.pop("is_tape", None)
                enriched += 1
                prev_c = bc
                continue

        # Priority 1.5: Exact Yahoo 5m/15m exchange volume (CME contracts / ^SPX shares / SIP shares) when sub-bars missed this bucket!
        if yh_main_row and yh_main_row[5] > 0:
            _, so, sh, sl, sc, sv = yh_main_row
            bf = _ohlc_tick_path_buy_frac(so, sh, sl, sc, prev_c)
            vw_px = (bh + bl + bc) / 3.0
            b["of_v"] = round(sv, 2)
            b["of_tbv"] = round(min(sv, max(0.0, sv * bf)), 2)
            b["of_vwap"] = round(max(bl, min(bh, vw_px)), 4)
            b["of_sym"] = of_sym_lbl
            b["of_unit"] = "ticks" if (sym_u in ("SPX", "SPXW") and sv < 100000) else unit_lbl
            b["of_aggr"] = "ohlc_est"
            if sym_u not in ("SPX", "SPXW", "XAUUSD", "XAU", "XAGUSD", "XAG"):
                b["v"] = round(sv, 2)
                b.pop("is_tape", None)
            enriched += 1
            prev_c = bc
            continue

        # Priority 2: TV main bar (OANDA:XAUUSD, Cboe BZX extended hours, SP:SPX) or bar's own volume (honestly labeled!)
        eff_v = cur_v
        src_row = tv_main_bk.get(bk) if (eff_v <= 0 or sym_u in ("XAUUSD", "XAU", "XAGUSD", "XAG")) else None
        if src_row and src_row[5] > 0:
            _, so, sh, sl, sc, sv = src_row
            tv_sc = bridge_scale if (_is_cme_fut_alias and bridge_valid) else 1.0
            eff_v = sv * tv_sc
            bf = _ohlc_tick_path_buy_frac(so, sh, sl, sc, prev_c)
            if b.get("is_tape"):
                b.pop("is_tape", None)
                b["v"] = round(eff_v, 2)
            vw_px = ((bh + bl + bc) / 3.0)
            eff_unit_tv = unit_lbl
            if _is_cme_fut_alias and not bridge_valid:
                eff_unit_tv = "ticks"
            elif sym_u in ("SPX", "SPXW") and eff_v < 100000:
                eff_unit_tv = "ticks"
            b["of_v"] = round(eff_v, 2)
            b["of_tbv"] = round(min(eff_v, max(0.0, eff_v * bf)), 2)
            b["of_vwap"] = round(max(bl, min(bh, vw_px)), 4)
            b["of_sym"] = tv_sym
            b["of_unit"] = eff_unit_tv
            b["of_aggr"] = "ohlc_est"
            enriched += 1
        elif eff_v > 0:
            bf = _ohlc_tick_path_buy_frac(bo, bh, bl, bc, prev_c)
            vw_px = (bh + bl + bc) / 3.0
            # Never mislabel raw broker CFD tickVolume (e.g. 73 SPX AH ticks or 55 Capital NVDA ticks) as exchange shares/contracts!
            is_raw_cfd = _is_cfd_tick_feed and (sym_u not in ("NQ", "ES", "GOLD", "GC"))
            b["of_v"] = round(eff_v, 2)
            b["of_tbv"] = round(min(eff_v, max(0.0, eff_v * bf)), 2)
            b["of_vwap"] = round(max(bl, min(bh, vw_px)), 4)
            b["of_sym"] = "CFD:ticks" if is_raw_cfd else of_sym_lbl
            b["of_unit"] = "ticks" if (is_raw_cfd or (sym_u in ("SPX", "SPXW") and eff_v < 100000)) else unit_lbl
            b["of_aggr"] = "ohlc_est"
            enriched += 1
        prev_c = bc

    # Priority 0 (HIGHEST PRECISION): Overlay pre-fetched millisecond Dukascopy Jetta ECN Bid/Ask ticks onto recent candles!
    if duka_ticks:
        if True:
            d_aggs, d_fp = _aggregate_duka_ticks(duka_ticks, b_sec)
            tick_ov = 0
            for b in bars:
                bk = (int(float(b.get("ts") or 0.0)) // b_sec) * b_sec
                sl = d_aggs.get(bk)
                if not sl or sl["ticks"] < 2:
                    continue
                bh = float(b.get("h") or 0.0)
                bl = float(b.get("l") or 0.0)
                b_rng = bh - bl
                buy_frac = max(0.02, min(0.98, sl["buy"] / max(sl["tot"], 1e-9)))
                # Keep real exchange volume (CME contracts / SIP shares / broker ticks) while replacing buy/sell ratio & VWAP with TRUE ECN ticks!
                prev_of_unit = str(b.get("of_unit") or "")
                used_raw_ticks = False
                base_v = float(b.get("of_v") or 0.0)
                if base_v <= 0:
                    base_v = 0.0 if b.get("is_tape") else float(b.get("v") or 0.0)
                    if base_v > 0 and _is_cfd_tick_feed and sym_u not in ("NQ", "ES", "GOLD", "GC"):
                        used_raw_ticks = True
                if base_v <= 0:
                    base_v = float(sl["ticks"])
                    used_raw_ticks = True
                    b.pop("is_tape", None)
                    b["v"] = round(base_v, 2)
                s_lo = sl["lo"]
                s_hi = sl["hi"]
                t_vwap = sl["pv"] / max(sl["tot"], 1e-9)
                if (s_hi - s_lo) > 1e-9 and b_rng > 1e-9:
                    frac = max(0.0, min(1.0, (t_vwap - s_lo) / (s_hi - s_lo)))
                    vw_px = bl + frac * b_rng
                else:
                    vw_px = (bh + bl + float(b.get("c") or 0.0)) / 3.0
                b["of_v"] = round(base_v, 2)
                b["of_tbv"] = round(min(base_v, max(0.0, base_v * buy_frac)), 2)
                b["of_vwap"] = round(max(bl, min(bh, vw_px)), 4)
                b["of_sym"] = f"ECN:{duka_sym_used}"
                # Never upgrade raw tick volumes back into "contracts" or "shares"!
                b["of_unit"] = "ticks" if (used_raw_ticks or prev_of_unit == "ticks" or (sym_u in ("SPX", "SPXW") and base_v < 100000)) else unit_lbl
                b["of_ticks"] = int(sl["ticks"])
                b["of_aggr"] = "quote_rule"
                tick_ov += 1
            if tick_ov > 0:
                enriched += tick_ov

    if enriched > 0:
        sfx = f" · ECN:{duka_sym_used}" if duka_sym_used else ""
        return bars, f" · OF:{of_sym_lbl}{sfx}"
    return bars, ""


def _warm_enriched_candles_async(sym_u: str, tf_l: str) -> None:
    ek = (sym_u, tf_l)
    with LOCK:
        if ek in _CANDLE_ENRICH_INFLIGHT:
            return
        _CANDLE_ENRICH_INFLIGHT.add(ek)

    def _job():
        try:
            fetch_superchart_candles(sym_u, tf_l, tail_only=False, fast_first=False)
        except Exception:
            pass
        finally:
            with LOCK:
                _CANDLE_ENRICH_INFLIGHT.discard(ek)

    threading.Thread(target=_job, daemon=True, name=f"enrich-{sym_u}-{tf_l}").start()


def _stamp_live_spot_on_candle_resp(sym_u: str, tf_l: str, resp: dict) -> dict:
    """Stamp authoritative live/last spot onto the final bar copy so Spot == M1 == M5 == H1 == D1."""
    if not resp or not resp.get("bars"):
        return resp
    sp = _resolve_authoritative_spot(sym_u, allow_network=(sym_u in ("BTC", "ETH") or tf_l == "d1"))
    if sp <= 0:
        return resp
    bars = list(resp["bars"])
    lb = dict(bars[-1])
    cl0 = float(lb.get("c") or 0.0)
    if cl0 <= 0 or abs(sp - cl0) / cl0 >= 0.03:
        return resp
    c_new = _quantize_px(sym_u, sp)
    if c_new == cl0 and float(lb.get("h") or 0.0) >= c_new and float(lb.get("l") or 0.0) <= c_new:
        return resp
    lb["c"] = c_new
    lb["h"] = max(float(lb.get("h") or c_new), c_new)
    lb["l"] = min(float(lb.get("l") or c_new), c_new)
    bars[-1] = lb
    return {**resp, "bars": bars}


def _spx_matched_basis(ref_bars: list[dict], now_t: float, fallback_spot: float = 0.0) -> tuple[float, str]:
    """Compute basis from US500 CFD bars to ^SPX, matching RTH close timestamp when Globex is open after hours."""
    if not ref_bars:
        return 0.0, ""
    rth_open = _is_market_open_now("SPX", now_t)[0]
    es_open = _is_market_open_now("ES", now_t)[0]
    q_sx = _fetch_yahoo_v8_quote("^SPX") or {}
    sx_px = float(q_sx.get("regularMarketPrice") or fallback_spot or 0.0)
    sx_t = float(q_sx.get("regularMarketTime") or 0.0)
    if sx_px <= 0:
        return 0.0, ""
    if (not rth_open) and sx_t > 0:
        best = min(ref_bars, key=lambda b: abs(float(b["ts"]) - sx_t))
        if abs(float(best["ts"]) - sx_t) <= 600.0 and float(best["c"]) > 0 and abs(sx_px - float(best["c"])) / float(best["c"]) < 0.04:
            return sx_px - float(best["c"]), " (basis->^SPX@RTH)"
    last_c = float(ref_bars[-1]["c"])
    if last_c > 0 and abs(sx_px - last_c) / last_c < 0.04:
        return sx_px - last_c, " (basis->^SPX)"
    return 0.0, ""


def fetch_superchart_candles(symbol: str, tf: str = "m5", tail_only: bool = False, fast_first: bool = False) -> dict:
    """Fetch multi-year historical OHLCV + 0s-lag live tail for GEX SuperChart (supports fast_first 2-stage paint!)."""
    sym_u = symbol.upper().replace("/", "").strip()
    tf_l = tf.lower().strip()
    if tf_l not in TF_SPEC:
        tf_l = "m5"
    tf_sec, bn_iv, yh_iv, yh_rng, ttl = TF_SPEC[tf_l]
    ck = f"{sym_u}|{tf_l}|{'tail' if tail_only else 'full'}"
    now_t = time.time()
    with LOCK:
        hit = CANDLE_CACHE.get(ck)
    if hit and (now_t - hit[0]) < ttl:
        return _stamp_live_spot_on_candle_resp(sym_u, tf_l, hit[1])

    bars: list[dict] = []
    src_lbl = ""
    feed_id = ""

    # Determine live Spot reference for basis-aligned aliases (XAUUSD, SPX intraday)
    live_spot = 0.0
    with LOCK:
        tc = LIVE_TICK_CACHE.get(sym_u)
        if tc and tc.get("tick"):
            live_spot = float(tc["tick"].get("spot") or 0.0)
        if live_spot <= 0:
            rc = RADAR_CACHE.get(sym_u)
            if rc:
                live_spot = float(rc.get("spot") or 0.0)

    if sym_u in ("BTC", "ETH"):
        if tail_only:
            try:
                raw = eng.fetch_json(f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval={bn_iv}&limit=30", timeout=8)
            except Exception:
                if hit and hit[1]:
                    return {**hit[1], "stale": True}
                raise
            for row in raw:
                cl = float(row[4])
                if cl > 0:
                    bars.append({
                        "ts": float(row[0]) / 1000.0,
                        "o": round(float(row[1]), 2), "h": round(float(row[2]), 2), "l": round(float(row[3]), 2), "c": round(cl, 2),
                        "v": round(float(row[5]), 4),
                        "tbv": round(float(row[9]), 4) if len(row) > 9 else 0.0,
                        "qv": round(float(row[7]), 2) if len(row) > 7 else 0.0,
                        "tbqv": round(float(row[10]), 2) if len(row) > 10 else 0.0,
                        "tr": int(row[8]) if len(row) > 8 else 0,
                    })
            src_lbl = f"Binance Vision {sym_u}USDT ({tf_l.upper()}, live tail)"
            feed_id = f"binance:{sym_u}USDT"
        elif fast_first:
            # Stage-1 instant crypto paint (~200ms): 300 real Binance OHLCV + taker buy/sell klines immediately!
            raw = eng.fetch_json(f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval={bn_iv}&limit=300", timeout=8)
            for row in raw:
                cl = float(row[4])
                if cl > 0:
                    bars.append({
                        "ts": float(row[0]) / 1000.0,
                        "o": round(float(row[1]), 2), "h": round(float(row[2]), 2), "l": round(float(row[3]), 2), "c": round(cl, 2),
                        "v": round(float(row[5]), 4),
                        "tbv": round(float(row[9]), 4) if len(row) > 9 else 0.0,
                        "qv": round(float(row[7]), 2) if len(row) > 7 else 0.0,
                        "tbqv": round(float(row[10]), 2) if len(row) > 10 else 0.0,
                        "tr": int(row[8]) if len(row) > 8 else 0,
                    })
            return _stamp_live_spot_on_candle_resp(sym_u, tf_l, {
                "symbol": sym_u,
                "tf": tf_l,
                "tf_sec": tf_sec,
                "source": f"Binance Vision {sym_u}USDT ({tf_l.upper()}, live)",
                "feed_id": f"binance:{sym_u}USDT",
                "bars": _sanitize_bars(bars, tf_sec, tf_l),
                "enriched": False,
                "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            })
        else:
            # Paginate backwards on D1/H4/H1 for multi-year real crypto OHLCV history (back to ~2018-2020!)
            pages = 3 if tf_l == "d1" else (2 if tf_l in ("h4", "h1") else 1)
            all_rows: dict[float, dict] = {}
            end_ms: int | None = None
            for _ in range(pages):
                u = f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval={bn_iv}&limit=1000"
                if end_ms is not None:
                    u += f"&endTime={end_ms}"
                try:
                    raw = eng.fetch_json(u, timeout=10)
                except Exception:
                    break
                if not raw:
                    break
                for row in raw:
                    ts = float(row[0]) / 1000.0
                    cl = float(row[4])
                    if cl > 0:
                        all_rows[ts] = {
                            "ts": ts,
                            "o": round(float(row[1]), 2), "h": round(float(row[2]), 2), "l": round(float(row[3]), 2), "c": round(cl, 2),
                            "v": round(float(row[5]), 4),
                            "tbv": round(float(row[9]), 4) if len(row) > 9 else 0.0,
                            "qv": round(float(row[7]), 2) if len(row) > 7 else 0.0,
                            "tbqv": round(float(row[10]), 2) if len(row) > 10 else 0.0,
                            "tr": int(row[8]) if len(row) > 8 else 0,
                        }
                first_ms = int(raw[0][0])
                if len(raw) < 1000:
                    break
                end_ms = first_ms - 1
            bars = [all_rows[k] for k in sorted(all_rows.keys())]
            y0 = dt.datetime.fromtimestamp(bars[0]["ts"], dt.timezone.utc).year if bars else ""
            y1 = dt.datetime.fromtimestamp(bars[-1]["ts"], dt.timezone.utc).year if bars else dt.datetime.now(dt.timezone.utc).year
            src_lbl = f"Binance Vision {sym_u}USDT ({tf_l.upper()}, {y0}-{y1} real OHLCV)"
            feed_id = f"binance:{sym_u}USDT"
    elif sym_u in BIQUOTE_MAP or sym_u in CAPITAL_EPIC_MAP or sym_u in ("SPX", "SPXW"):
        # Priority 0: Live cTrader Open API 2.0 Trendbars (isLive=true broker account only; never crypto/demo!)
        with LOCK:
            ct_ok_sc = bool(WS_STATUS.get("ctrader") and CTRADER_IS_LIVE)
            ct_sym_sc = CTRADER_SYM_IDS.get(sym_u)
        if ct_ok_sc and ct_sym_sc and tf_l in CTRADER_TF_MAP:
            ct_bars = fetch_ctrader_trendbars(sym_u, tf_l, count=40 if tail_only else 1000)
            if len(ct_bars) >= 5:
                b_nm_ct = ct_sym_sc[1]
                basis_ct = 0.0
                b_tag_ct = ""
                if sym_u in ("SPX", "SPXW"):
                    basis_ct, b_tag_ct = _spx_matched_basis(ct_bars, now_t, live_spot)
                norm_ct = [
                    {
                        "ts": float(int((b["ts"] + 14400) // 86400) * 86400) if tf_l == "d1" else float(b["ts"]),
                        "o": round(b["o"] + basis_ct, 4),
                        "h": round(b["h"] + basis_ct, 4),
                        "l": round(b["l"] + basis_ct, 4),
                        "c": round(b["c"] + basis_ct, 4),
                        "v": b["v"],
                    }
                    for b in ct_bars
                ]
                norm_ct = _sanitize_bars(norm_ct, tf_sec, tf_l)
                norm_ct, of_tag_ct = _enrich_bars_with_tradfi_subbars(sym_u, tf_l, tf_sec, norm_ct, tail_only=tail_only)
                out_ct = {
                    "symbol": sym_u,
                    "tf": tf_l,
                    "tf_sec": tf_sec,
                    "source": f"cTrader Live Trendbars {b_nm_ct}{b_tag_ct} ({tf_l.upper()}, tick vol){of_tag_ct}",
                    "feed_id": f"ctrader:{b_nm_ct}",
                    "bars": norm_ct,
                    "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                }
                with LOCK:
                    CANDLE_CACHE[ck] = (now_t, out_ct)
                return _stamp_live_spot_on_candle_resp(sym_u, tf_l, out_ct)
        # Priority 0b: Capital.com 0ms WS + REST OHLC (non-crypto CFDs; SPX/SPXW basis-aligned via US500!)
        cap_sym_key = "US500" if sym_u in ("SPX", "SPXW") else sym_u
        cap_epic = CAPITAL_EPIC_MAP.get(cap_sym_key)
        if cap_epic and FEEDS.get("capital_api_key") and FEEDS.get("capital_identifier") and FEEDS.get("capital_password") and tf_l in CAPITAL_TF_MAP:
            cap_bars = fetch_capital_candles(cap_sym_key, tf_l, count=40 if tail_only else 1000)
            if len(cap_bars) >= 5:
                basis_cp = 0.0
                b_tag_cp = ""
                if sym_u in ("SPX", "SPXW"):
                    basis_cp, b_tag_cp = _spx_matched_basis(cap_bars, now_t, live_spot)
                norm_cp = [
                    {
                        "ts": float(int((b["ts"] + 14400) // 86400) * 86400) if tf_l == "d1" else float(b["ts"]),
                        "o": round(b["o"] + basis_cp, 4),
                        "h": round(b["h"] + basis_cp, 4),
                        "l": round(b["l"] + basis_cp, 4),
                        "c": round(b["c"] + basis_cp, 4),
                        "v": b["v"],
                    }
                    for b in cap_bars
                ]
                norm_cp = _sanitize_bars(norm_cp, tf_sec, tf_l)
                norm_cp, of_tag_cp = _enrich_bars_with_tradfi_subbars(sym_u, tf_l, tf_sec, norm_cp, tail_only=tail_only)
                cap_env_lbl = "Demo" if FEEDS.get("capital_env") == "demo" else "Live"
                out_cp = {
                    "symbol": sym_u,
                    "tf": tf_l,
                    "tf_sec": tf_sec,
                    "source": f"Capital.com {cap_env_lbl} {cap_epic}{b_tag_cp} ({tf_l.upper()}, 0ms WS · CFD tick vol){of_tag_cp}",
                    "feed_id": f"capital:{cap_epic}",
                    "bars": norm_cp,
                    "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                }
                with LOCK:
                    CANDLE_CACHE[ck] = (now_t, out_cp)
                return _stamp_live_spot_on_candle_resp(sym_u, tf_l, out_cp)
        # Direct OANDA v20 candles upgrade when OANDA_API_KEY is configured!
        oa_inst = OANDA_MAP.get("US500" if sym_u in ("SPX", "SPXW") else sym_u)
        if oa_inst and FEEDS.get("oanda_api_key"):
            oa_bars = fetch_oanda_candles(oa_inst, tf_l, count=40 if tail_only else 1000)
            if len(oa_bars) >= 5:
                basis = 0.0
                b_tag = ""
                if sym_u in ("SPX", "SPXW"):
                    basis, b_tag = _spx_matched_basis(oa_bars, now_t, live_spot)
                norm_oa = [
                    {
                        "ts": float(int((b["ts"] + 14400) // 86400) * 86400) if tf_l == "d1" else float(b["ts"]),
                        "o": round(b["o"] + basis, 4),
                        "h": round(b["h"] + basis, 4),
                        "l": round(b["l"] + basis, 4),
                        "c": round(b["c"] + basis, 4),
                        "v": b["v"],
                    }
                    for b in oa_bars
                ]
                norm_oa = _sanitize_bars(norm_oa, tf_sec, tf_l)
                norm_oa, of_tag_oa = _enrich_bars_with_tradfi_subbars(sym_u, tf_l, tf_sec, norm_oa, tail_only=tail_only)
                out = {
                    "symbol": sym_u,
                    "tf": tf_l,
                    "tf_sec": tf_sec,
                    "source": f"OANDA v20 {oa_inst}{b_tag} ({tf_l.upper()}, direct {FEEDS.get('oanda_env', 'practice')}){of_tag_oa}",
                    "feed_id": f"oanda:{oa_inst}",
                    "bars": norm_oa,
                    "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                }
                with LOCK:
                    CANDLE_CACHE[ck] = (now_t, out)
                return _stamp_live_spot_on_candle_resp(sym_u, tf_l, out)
        bq_sym = "US500" if sym_u in ("SPX", "SPXW") else BIQUOTE_MAP.get(sym_u, "")
        is_idx_or_metal = sym_u in ("USTEC", "NQ", "NAS100", "US500", "SP500", "ES", "SPX", "SPXW", "XAUUSD", "XAU")
        if (not bq_sym) or (not is_idx_or_metal):
            # Single source of truth: US equities use Capital.com / Yahoo Exchange (never MT5 CFD Biquote)!
            bq_bars, hist_bars, yh_sym = [], [], ""
        elif tail_only:
            bq_bars = fetch_biquote_bars(bq_sym, iv=tf_l, limit=40)
            hist_bars, yh_sym = [], ""
        elif fast_first:
            if is_idx_or_metal:
                # Stage-1 instant paint (~300ms): 300 live Biquote bars right away while Stage-2 loads multi-week history + orderflow!
                bq_bars = fetch_biquote_bars(bq_sym, iv=tf_l, limit=300, fast_only=True)
                hist_bars, yh_sym = [], ""
            else:
                # US equities (NVDA, AAPL, TSLA...): skip slow Biquote+60d pair on Stage-1, go straight to fast Yahoo 5d chart!
                bq_bars = []
                hist_bars, yh_sym = [], ""
        else:
            # Fetch live Biquote window and multi-year Yahoo history concurrently!
            with ThreadPoolExecutor(max_workers=2) as ex_c:
                f_bq = ex_c.submit(fetch_biquote_bars, bq_sym, tf_l, 500)
                f_yh = ex_c.submit(_fetch_yahoo_hist_prefix, sym_u, tf_l, tf_sec, yh_iv)
                bq_bars = f_bq.result()
                hist_bars, yh_sym = f_yh.result()
        # Skip stale Biquote stock bars (e.g., NVDA frozen before close) when Yahoo Extended Hours is >120s fresher!
        bq_is_stale_stock = (
            len(bq_bars) >= 5
            and (not tail_only)
            and (not is_idx_or_metal)
            and bool(hist_bars)
            and float(hist_bars[-1]["ts"]) > float(bq_bars[-1]["ts"]) + 120.0
        )
        if len(bq_bars) >= 5 and not bq_is_stale_stock:
            basis = 0.0
            basis_tag = ""
            if sym_u in ("SPX", "SPXW"):
                with LOCK:
                    bc = _SPX_BASIS_CACHE.get(sym_u)
                if tail_only and bc and (now_t - bc[0]) < 120.0:
                    basis = bc[1]
                    basis_tag = " (basis->^SPX)"
                else:
                    basis, basis_tag = _spx_matched_basis(bq_bars, now_t, live_spot)
                    if basis_tag:
                        with LOCK:
                            _SPX_BASIS_CACHE[sym_u] = (now_t, basis)
            bq_norm = [
                {
                    "ts": float(int((b["ts"] + 14400) // 86400) * 86400) if tf_l == "d1" else float(b["ts"]),
                    "o": b["o"] + basis,
                    "h": b["h"] + basis,
                    "l": b["l"] + basis,
                    "c": b["c"] + basis,
                    "v": b["v"],
                }
                for b in bq_bars
            ]
            if tail_only:
                bars = _sanitize_bars(bq_norm, tf_sec, tf_l, tail_limit=30)
                last_str = dt.datetime.fromtimestamp(bars[-1]["ts"], dt.timezone.utc).strftime("%H:%M UTC")
                src_lbl = f"Biquote {bq_sym}{basis_tag} ({tf_l.upper()}, live · {last_str})"
                feed_id = f"biquote:{bq_sym}"
            else:
                # Stitch multi-year Yahoo historical prefix seamlessly behind live Biquote window!
                prefix: list[dict] = []
                if hist_bars:
                    cut_ts = bq_norm[0]["ts"]
                    older = [b for b in hist_bars if b["ts"] < cut_ts]
                    if older:
                        ov = min(hist_bars, key=lambda b: abs(b["ts"] - cut_ts))
                        h_rat = 1.0
                        if abs(ov["ts"] - cut_ts) <= max(tf_sec * 12, 172800) and ov["c"] > 0:
                            r_cand = bq_norm[0]["c"] / ov["c"]
                            if 0.96 <= r_cand <= 1.04:
                                h_rat = r_cand
                        v_rat = 1.0
                        ov_vpairs = [
                            (bq_b["v"], yh_b["v"])
                            for bq_b in bq_norm[:40]
                            if bq_b.get("v", 0) > 0
                            for yh_b in (min(hist_bars, key=lambda x: abs(x["ts"] - bq_b["ts"])),)
                            if abs(yh_b["ts"] - bq_b["ts"]) <= max(tf_sec, 300) and yh_b.get("v", 0) > 0
                        ]
                        if len(ov_vpairs) >= 3:
                            v_rat = max(0.00001, min(1000.0, _median_ratio(ov_vpairs)))
                        prefix = [
                            {"ts": b["ts"], "o": b["o"] * h_rat, "h": b["h"] * h_rat, "l": b["l"] * h_rat, "c": b["c"] * h_rat, "v": round(b["v"] * v_rat, 2)}
                            for b in older
                        ]
                combined = prefix + bq_norm
                bars = _sanitize_bars(combined, tf_sec, tf_l)
                first_d = dt.datetime.fromtimestamp(bars[0]["ts"], dt.timezone.utc).strftime("%Y-%m")
                last_str = dt.datetime.fromtimestamp(bars[-1]["ts"], dt.timezone.utc).strftime("%H:%M UTC")
                hist_tag = f"Yahoo {yh_sym} ({first_d}→) + " if prefix else ""
                src_lbl = f"{hist_tag}Biquote {bq_sym}{basis_tag} ({tf_l.upper()}, 0s-lag · {last_str})"
                feed_id = f"biquote:{bq_sym}"
    if not bars and sym_u not in ("BTC", "ETH"):
        under, ref = ALIASES.get(sym_u, (sym_u, None))
        candidates: list[tuple[str, bool]] = []
        if sym_u in ("USTEC", "NQ", "NAS100"):
            candidates.append(("NQ=F", False))
        elif sym_u in ("US500", "SP500", "ES"):
            candidates.append(("ES=F", False))
        elif sym_u in ("XAUUSD", "XAU"):
            candidates.append(("GC=F", True))
        elif sym_u in ("GOLD", "GC"):
            candidates.append(("GC=F", False))
        elif sym_u in ("SPX", "SPXW"):
            if tf_l == "d1":
                candidates.append(("^GSPC", False))
            else:
                candidates.append(("ES=F", True))
                candidates.append(("^GSPC", False))
        else:
            candidates.append((under, False))

        cookie_hdr = get_yahoo_cookie_optional()
        if tf_l == "m1" and sym_u in ("GOLD", "GC", "NQ", "ES"):
            eff_rng = "7d"
        elif tail_only:
            eff_rng = "5d" if tf_l in ("m1", "m3", "m5", "m15", "m30", "h1") else "1mo"
        elif fast_first:
            eff_rng = "5d" if tf_l in ("m1", "m3", "m5") else ("1mo" if tf_l in ("m15", "m30", "h1") else yh_rng)
        else:
            eff_rng = yh_rng
        for yh_sym, need_basis in candidates:
            enc = urllib.parse.quote(yh_sym, safe="")
            try:
                rng_tries = [eff_rng]
                wider_rng = "7d" if tf_l in ("m1", "m3") else yh_rng
                if (fast_first or tail_only) and wider_rng != eff_rng:
                    rng_tries.append(wider_rng)
                tmp: list[dict] = []
                for rng_try in rng_tries:
                    url = f"https://query2.finance.yahoo.com/v8/finance/chart/{enc}?interval={yh_iv}&range={rng_try}&includePrePost=true"
                    data = _yahoo_get_json(url, cookie_hdr, timeout=(6 if (tf_l == "m1" and sym_u in ("GOLD", "GC", "NQ", "ES")) else 12))
                    res = data["chart"]["result"][0]
                    ts_list = res.get("timestamp") or []
                    q0 = (res.get("indicators") or {}).get("quote", [{}])[0]
                    opens = q0.get("open") or []
                    highs = q0.get("high") or []
                    lows = q0.get("low") or []
                    closes = q0.get("close") or []
                    vols = q0.get("volume") or []
                    tmp = []
                    for idx, (t, op, hi, lo, cl) in enumerate(zip(ts_list, opens, highs, lows, closes)):
                        if cl is None or float(cl) <= 0:
                            continue
                        cl_f = float(cl)
                        op_f = float(op) if op is not None and float(op) > 0 else cl_f
                        hi_f = float(hi) if hi is not None and float(hi) > 0 else max(op_f, cl_f)
                        lo_f = float(lo) if lo is not None and float(lo) > 0 else min(op_f, cl_f)
                        vl_f = float(vols[idx]) if idx < len(vols) and vols[idx] is not None and float(vols[idx]) > 0 else 0.0
                        ts_f = float(int(float(t) // 86400) * 86400) if tf_l == "d1" else float(t)
                        tmp.append({
                            "ts": ts_f,
                            "o": op_f,
                            "h": hi_f,
                            "l": lo_f,
                            "c": cl_f,
                            "v": vl_f,
                        })
                    if len(tmp) >= 10:
                        break
                if len(tmp) < 10:
                    continue
                if tf_l in ("m3", "h4"):
                    tmp = _aggregate_ohlcv(tmp, tf_sec)
                if need_basis:
                    if sym_u in ("XAUUSD", "XAU"):
                        sq = fetch_oanda_spot("XAU_USD") or fetch_swissquote_xau() or fetch_gold_api_xau()
                        if sq and sq[0] > 0:
                            live_spot = float(sq[0])
                    elif live_spot <= 0 and sym_u in ("SPX", "SPXW"):
                        qs_s = fetch_yahoo_quotes(["^SPX"])
                        live_spot = float((qs_s.get("^SPX") or {}).get("regularMarketPrice") or 0.0)
                    if live_spot > 0 and tmp[-1]["c"] > 0:
                        last_c = tmp[-1]["c"]
                        diff_pct = abs(live_spot - last_c) / last_c
                        if diff_pct < 0.04:
                            basis = live_spot - last_c
                            for b in tmp:
                                b["o"] += basis
                                b["h"] += basis
                                b["l"] += basis
                                b["c"] += basis
                        elif 0.70 <= (live_spot / last_c) <= 1.30:
                            rat = live_spot / last_c
                            for b in tmp:
                                b["o"] *= rat
                                b["h"] *= rat
                                b["l"] *= rat
                                b["c"] *= rat
                # Stitch real-time ETF bars (QQQ/SPY/GLD) ONLY for cash/CFD fallback symbols while market is open (never taint NQ/ES futures!)
                rt_proxy = {"USTEC": "QQQ", "NAS100": "QQQ", "US500": "SPY", "SP500": "SPY", "SPX": "SPY", "SPXW": "SPY", "XAUUSD": "GLD", "XAU": "GLD"}.get(sym_u)
                stitched_tag = ""
                if rt_proxy and _is_market_open_now(sym_u, now_t)[0] and tf_l in ("m1", "m3", "m5", "m15", "m30") and tmp:
                    try:
                        p_iv = "1m" if tf_l in ("m1", "m3") else ("5m" if tf_l == "m5" else yh_iv)
                        p_url = f"https://query2.finance.yahoo.com/v8/finance/chart/{rt_proxy}?interval={p_iv}&range=1d&includePrePost=true"
                        p_data = _yahoo_get_json(p_url, cookie_hdr, timeout=6)
                        p_res = p_data["chart"]["result"][0]
                        p_ts = p_res.get("timestamp") or []
                        p_q0 = (p_res.get("indicators") or {}).get("quote", [{}])[0]
                        p_bars = []
                        for idx_p, (tp, op, hi, lo, cl) in enumerate(zip(p_ts, p_q0.get("open") or [], p_q0.get("high") or [], p_q0.get("low") or [], p_q0.get("close") or [])):
                            if cl is None or float(cl) <= 0:
                                continue
                            clf = float(cl)
                            opf = float(op) if op is not None and float(op) > 0 else clf
                            hif = float(hi) if hi is not None and float(hi) > 0 else max(opf, clf)
                            lof = float(lo) if lo is not None and float(lo) > 0 else min(opf, clf)
                            vlf = float((p_q0.get("volume") or [])[idx_p] or 0.0) if idx_p < len(p_q0.get("volume") or []) else 0.0
                            p_bars.append({"ts": float(tp), "o": opf, "h": hif, "l": lof, "c": clf, "v": vlf})
                        if p_bars and p_bars[-1]["ts"] > tmp[-1]["ts"] + 90:
                            if tf_l in ("m3", "h4"):
                                p_bars = _aggregate_ohlcv(p_bars, tf_sec)
                            last_fut_ts = tmp[-1]["ts"]
                            ov = min(p_bars, key=lambda b: abs(b["ts"] - last_fut_ts))
                            if abs(ov["ts"] - last_fut_ts) <= max(tf_sec * 3, 900) and ov["c"] > 0:
                                ratio = tmp[-1]["c"] / ov["c"]
                                v_rat = (tmp[-1]["v"] / ov["v"]) if (tmp[-1]["v"] > 0 and ov["v"] > 0) else 1.0
                                fresher = [b for b in p_bars if b["ts"] > last_fut_ts]
                                for b in fresher:
                                    sv = round(b["v"] * v_rat, 2) if b["v"] > 0 else 0.0
                                    row_f = {
                                        "ts": b["ts"],
                                        "o": b["o"] * ratio,
                                        "h": b["h"] * ratio,
                                        "l": b["l"] * ratio,
                                        "c": b["c"] * ratio,
                                        "v": sv,
                                    }
                                    if sv <= 0:
                                        row_f["is_tape"] = True
                                    tmp.append(row_f)
                                if fresher:
                                    stitched_tag = f" + {rt_proxy} RT"
                    except Exception:
                        pass

                last_exch_ts = tmp[-1]["ts"] if tmp else 0.0
                # Append or merge recorded 0s-delay quote-only live tape bars (flagged is_tape=True, v=0.0!)
                with LOCK:
                    tape_raw = [dict(x) for x in LIVE_OHLC_TAPE.get(sym_u, [])]
                if tape_raw and tmp:
                    tape_agg = _aggregate_ohlcv(tape_raw, tf_sec) if tf_sec > 60 else tape_raw
                    ref_last_ts = tmp[-1]["ts"]
                    ref_last_c = tmp[-1]["c"]
                    merged_tape = False
                    for b in tape_agg:
                        if not (b["c"] > 0) or abs(b["c"] - ref_last_c) / max(ref_last_c, 1e-6) >= 0.03:
                            continue
                        if b["ts"] == ref_last_ts:
                            tmp[-1]["h"] = max(tmp[-1]["h"], b["h"])
                            tmp[-1]["l"] = min(tmp[-1]["l"], b["l"])
                            tmp[-1]["c"] = b["c"]
                            ref_last_c = b["c"]
                            merged_tape = True
                        elif b["ts"] > ref_last_ts:
                            tmp.append({
                                "ts": b["ts"],
                                "o": b["o"],
                                "h": b["h"],
                                "l": b["l"],
                                "c": b["c"],
                                "v": 0.0,
                                "is_tape": True,
                            })
                            ref_last_ts = b["ts"]
                            ref_last_c = b["c"]
                            merged_tape = True
                    if merged_tape and not stitched_tag:
                        stitched_tag = " + Quote Tape"

                bars = [
                    {
                        "ts": b["ts"],
                        "o": _quantize_px(sym_u, b["o"]),
                        "h": _quantize_px(sym_u, b["h"]),
                        "l": _quantize_px(sym_u, b["l"]),
                        "c": _quantize_px(sym_u, b["c"]),
                        "v": round(b["v"], 2),
                        **({"is_tape": True} if b.get("is_tape") else {}),
                    }
                    for b in tmp[-1200:]
                ]
                cut_str = dt.datetime.fromtimestamp(last_exch_ts, dt.timezone.utc).strftime("%H:%M UTC") if last_exch_ts > 0 else ""
                gap_warn = ""
                if last_exch_ts > 0 and bars and bars[-1]["ts"] - last_exch_ts > max(tf_sec * 3, 900):
                    gap_h = (bars[-1]["ts"] - last_exch_ts) / 3600.0
                    gap_warn = f" · last exchange bar {cut_str} (gap {gap_h:.1f}h)"
                elif cut_str:
                    gap_warn = f" · last bar {cut_str}"
                src_lbl = f"Yahoo {yh_sym}{stitched_tag}{' (basis->spot)' if need_basis else ''} ({tf_l.upper()}){gap_warn}"
                feed_id = f"yahoo:{yh_sym}"
                break
            except Exception:
                continue

        # Fallback for Futures (GOLD/GC/NQ/ES) via TradingView Futures WS bars (fixes GOLD m1 HTTP 500 on holidays!)
        if not bars and sym_u in ("GOLD", "GC", "NQ", "ES"):
            tv_fut_sym = {"GOLD": "COMEX:GC1!", "GC": "COMEX:GC1!", "NQ": "CME_MINI:NQ1!", "ES": "CME_MINI:ES1!"}[sym_u]
            tv_iv_f = TF_TO_TV_IV.get(tf_l, "5")
            try:
                tv_res_f = _fetch_tv_bars_batch([(tv_fut_sym, tv_iv_f, 40 if tail_only else 500, False, 15.0)], timeout_s=4.0)
                tv_rows_f = tv_res_f.get((tv_fut_sym, tv_iv_f, False)) or []
                if len(tv_rows_f) >= 5:
                    bars = [
                        {"ts": float(r[0]), "o": _quantize_px(sym_u, r[1]), "h": _quantize_px(sym_u, r[2]), "l": _quantize_px(sym_u, r[3]), "c": _quantize_px(sym_u, r[4]), "v": round(r[5], 2)}
                        for r in tv_rows_f
                    ]
                    src_lbl = f"TradingView {tv_fut_sym} ({tf_l.upper()}, futures fallback)"
                    feed_id = f"tv:{tv_fut_sym}"
            except Exception:
                pass

    if not bars:
        if hit and hit[1]:
            return {**hit[1], "stale": True}
        raise RuntimeError(f"No historical OHLCV bars for {sym_u} ({tf_l})")

    # Final canonical sanitization & strict tail_only limit so ALL paths guarantee zero badOHLC/misalign/dup/oversized tail!
    bars = _sanitize_bars(bars, tf_sec, tf_l, tail_limit=30 if tail_only else 0)
    enriched_ok = True
    if sym_u not in ("BTC", "ETH"):
        if fast_first and not tail_only:
            # Stage-1 instant paint: return clean OHLCV right away (<0.5s); client triggers Stage-2 only if user stays on symbol!
            if not IS_CLOUD:
                _warm_enriched_candles_async(sym_u, tf_l)
            return _stamp_live_spot_on_candle_resp(sym_u, tf_l, {
                "symbol": sym_u,
                "tf": tf_l,
                "tf_sec": tf_sec,
                "source": src_lbl,
                "feed_id": feed_id,
                "bars": bars,
                "enriched": False,
                "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            })
        bars, of_tag = _enrich_bars_with_tradfi_subbars(sym_u, tf_l, tf_sec, bars, tail_only=tail_only)
        if of_tag:
            src_lbl = f"{src_lbl}{of_tag}"
    out = {
        "symbol": sym_u,
        "tf": tf_l,
        "tf_sec": tf_sec,
        "source": src_lbl,
        "feed_id": feed_id,
        "bars": bars,
        "enriched": enriched_ok,
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    }
    with LOCK:
        CANDLE_CACHE[ck] = (now_t, out)
        cap_c = 4 if IS_CLOUD else 64
        if len(CANDLE_CACHE) > cap_c:
            for ok in sorted(CANDLE_CACHE, key=lambda k: CANDLE_CACHE[k][0])[:-cap_c]:
                CANDLE_CACHE.pop(ok, None)
    return _stamp_live_spot_on_candle_resp(sym_u, tf_l, out)


def _bn_fetch_pages(sym_u: str, sub_iv: str, sub_sec: int, pages: int, ttl_s: float = 0.0, timeout_s: float = 9.0) -> list:
    """Fetch paginated Binance klines with 5-bar overlap to prevent boundary gaps; cache coarse intervals by >= pages."""
    ck = (f"BN:{sym_u}", sub_iv)
    now_t = time.time()
    if ttl_s > 0:
        with LOCK:
            hit = CVD_SUB_CACHE.get(ck)
        if hit and (now_t - hit[0]) < ttl_s:
            cached_pgs, cached_rows = hit[1]  # type: ignore[misc]
            if cached_pgs >= pages:
                return cached_rows
    now_ms = int(now_t * 1000)
    stride = 995 * sub_sec * 1000

    def _one(p: int):
        if p == 0:
            return eng.fetch_json(f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval={sub_iv}&limit=1000", timeout=timeout_s)
        end_ms = now_ms - p * stride
        return eng.fetch_json(f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval={sub_iv}&limit=1000&endTime={end_ms}", timeout=timeout_s)

    rows: list = []
    if pages == 1:
        try:
            rows.extend(_one(0) or [])
        except Exception:
            pass
    else:
        with ThreadPoolExecutor(max_workers=min(2 if IS_CLOUD else 6, pages)) as ex:
            futs = [ex.submit(_one, p) for p in range(pages)]
            for f in futs:
                try:
                    rows.extend(f.result() or [])
                except Exception:
                    pass
    if rows and ttl_s > 0:
        with LOCK:
            CVD_SUB_CACHE[ck] = (now_t, (pages, rows))
            cap_bn = 6 if IS_CLOUD else 32
            if len(CVD_SUB_CACHE) > cap_bn:
                for ok in sorted(CVD_SUB_CACHE, key=lambda k: CVD_SUB_CACHE[k][0])[:-cap_bn]:
                    CVD_SUB_CACHE.pop(ok, None)
    return rows


def _bn_accum_sub(rows: list, b_sec: int, keep_fp: bool = False) -> tuple[dict[int, list[float]], dict[int, list[float]]]:
    """Accumulate real Binance sub-bars into exact [first_ts, run, hi, lo] excursions per bucket."""
    seen: dict[int, list] = {}
    for r in rows:
        seen[int(r[0])] = r
    sub_agg: dict[int, list[float]] = {}
    fp_sub: dict[int, list[float]] = {}
    for t_ms in sorted(seen):
        r = seen[t_ms]
        t_sec = int(t_ms // 1000)
        bk_i = (t_sec // b_sec) * b_sec
        v1 = float(r[5] or 0.0)
        tbv1 = float(r[9] or 0.0) if len(r) > 9 else 0.0
        d1 = 2.0 * tbv1 - v1
        slot = sub_agg.get(bk_i)
        if slot is None:
            sub_agg[bk_i] = [float(t_sec), d1, max(0.0, d1), min(0.0, d1)]
        else:
            run = slot[1] + d1
            slot[1] = run
            if run > slot[2]:
                slot[2] = run
            if run < slot[3]:
                slot[3] = run
        if keep_fp and v1 > 0 and len(r) > 10:
            hi1, lo1, cl1 = float(r[2] or 0.0), float(r[3] or 0.0), float(r[4] or 0.0)
            qv1 = float(r[7] or 0.0)
            tbqv1 = float(r[10] or 0.0)
            tsqv1 = max(0.0, qv1 - tbqv1)
            p1 = max(lo1, min(hi1, qv1 / v1)) if (lo1 > 0 and hi1 >= lo1 and qv1 > 0) else (hi1 + lo1 + cl1) / 3.0
            abs1 = 2.0 * min(tbqv1, tsqv1)
            fslot = fp_sub.get(bk_i)
            if fslot is None:
                fp_sub[bk_i] = [p1, abs1, p1, qv1, tbqv1, tsqv1]
            else:
                if abs1 > fslot[1]:
                    fslot[0] = p1
                    fslot[1] = abs1
                if qv1 > fslot[3]:
                    fslot[2] = p1
                    fslot[3] = qv1
                fslot[4] += tbqv1
                fslot[5] += tsqv1
    return sub_agg, fp_sub


def _yh_fetch_sub(yh_sym: str, q_str: str, cookie_hdr: str, ttl_s: float = 0.0, timeout_s: float = 12.0) -> dict:
    """Fetch Yahoo futures sub-bar chart JSON with optional caching for coarse multi-month ranges."""
    ck = (f"YH:{yh_sym}", q_str)
    now_t = time.time()
    if ttl_s > 0:
        with LOCK:
            hit = CVD_SUB_CACHE.get(ck)
        if hit and (now_t - hit[0]) < ttl_s:
            return hit[1]  # type: ignore[return-value]
    enc = urllib.parse.quote(yh_sym, safe="")
    data = _yahoo_get_json(f"https://query2.finance.yahoo.com/v8/finance/chart/{enc}?{q_str}", cookie_hdr, timeout=timeout_s)
    if data and ttl_s > 0:
        with LOCK:
            CVD_SUB_CACHE[ck] = (now_t, data)
            cap_cs = 4 if IS_CLOUD else 32
            if len(CVD_SUB_CACHE) > cap_cs:
                for ok in sorted(CVD_SUB_CACHE, key=lambda k: CVD_SUB_CACHE[k][0])[:-cap_cs]:
                    CVD_SUB_CACHE.pop(ok, None)
    return data


def fetch_cvd_series(symbol: str, tf: str = "m5") -> dict:
    """Multi-asset CVD delta series closest to real CBOE/CME/Exchange orderflow."""
    sym_u = symbol.upper().replace("/", "").strip()
    tf_l = tf.lower().strip()
    if tf_l not in TF_SPEC:
        tf_l = "m5"
    tf_sec, bn_iv, _, _, _ = TF_SPEC[tf_l]
    ck = (sym_u, tf_l)
    now_t = time.time()
    ttl = 10.0 if sym_u in ("BTC", "ETH") else 20.0
    with LOCK:
        hit = CVD_CACHE.get(ck)
    if hit and (now_t - hit[0]) < ttl:
        return hit[1]

    deltas: dict[str, float] = {}
    ohlc_off: dict[str, list[float]] = {}
    fp_map: dict[str, list[float]] = {}
    source_tag = ""
    kind = "est"
    paxg_info: dict | None = None

    try:
        if sym_u in ("BTC", "ETH"):
            b_sec = 86400 if tf_l == "d1" else tf_sec
            lim = 1000

            # Layer real Binance sub-bars coarsest -> finest covering ALL 1000 candles on EVERY timeframe!
            bn_layers_map: dict[str, list[tuple[str, int, int, float]]] = {
                "m1":  [("1s", 1, 6, 0.0)],
                "m3":  [("1m", 60, 3, 0.0), ("1s", 1, 3, 0.0)],
                "m5":  [("1m", 60, 5, 0.0), ("1s", 1, 3, 0.0)],
                "m15": [("5m", 300, 3, 180.0), ("1m", 60, 3, 0.0)],
                "m30": [("15m", 900, 2, 300.0), ("5m", 300, 2, 180.0), ("1m", 60, 2, 0.0)],
                "h1":  [("15m", 900, 4, 300.0), ("1m", 60, 2, 0.0)],
                "h4":  [("1h", 3600, 4, 600.0), ("15m", 900, 1, 300.0), ("1m", 60, 1, 0.0)],
                "d1":  [("4h", 14400, 6, 900.0), ("1h", 3600, 2, 300.0)],
            }
            sub_specs = bn_layers_map.get(tf_l, [("1m", 60, 5, 0.0)])

            def _fetch_bn_main():
                return eng.fetch_json(f"https://data-api.binance.vision/api/v3/klines?symbol={sym_u}USDT&interval={bn_iv}&limit={lim}", timeout=9)

            def _fetch_bn_agg():
                # Genuine tick-by-tick buyer/seller-initiated trades (isBuyerMaker) for real intra-second wicks & bin anchors!
                return eng.fetch_json(f"https://data-api.binance.vision/api/v3/aggTrades?symbol={sym_u}USDT&limit=1000", timeout=6)

            with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 6)) as ex:
                f_main = ex.submit(_fetch_bn_main)
                f_layers = [
                    (iv, s_sec, ex.submit(_bn_fetch_pages, sym_u, iv, s_sec, pgs, ttl_l, 9.0))
                    for (iv, s_sec, pgs, ttl_l) in sub_specs
                ]
                f_agg = ex.submit(_fetch_bn_agg) if tf_l in ("m1", "m3", "m5", "m15") else None
                raw = f_main.result()
                layer_rows: list[tuple[str, int, list]] = []
                for iv, s_sec, fl in f_layers:
                    try:
                        layer_rows.append((iv, s_sec, fl.result() or []))
                    except Exception:
                        layer_rows.append((iv, s_sec, []))
                agg_trades = []
                if f_agg is not None:
                    try:
                        agg_trades = f_agg.result() or []
                    except Exception:
                        pass

            for row in raw:
                ts_f = float(row[0]) / 1000.0
                bk = str(int(ts_f // b_sec) * b_sec)
                v = float(row[5] or 0.0)
                tbv = float(row[9] or 0.0) if len(row) > 9 else 0.0
                dv = round(2.0 * tbv - v, 4)
                deltas[bk] = dv
                ohlc_off[bk] = [dv, round(max(0.0, dv), 4), round(min(0.0, dv), 4)]
                # Baseline real exchange VWAP execution price & two-sided absorption from Binance quote USDT
                if v > 0 and len(row) > 10:
                    hi_b, lo_b = float(row[2] or 0.0), float(row[3] or 0.0)
                    qv_b = float(row[7] or 0.0)
                    tbqv_b = float(row[10] or 0.0)
                    tsqv_b = max(0.0, qv_b - tbqv_b)
                    vwap_b = max(lo_b, min(hi_b, qv_b / v)) if (lo_b > 0 and hi_b >= lo_b and qv_b > 0) else (hi_b + lo_b + float(row[4] or 0.0)) / 3.0
                    abs_b = 2.0 * min(tbqv_b, tsqv_b)
                    fp_map[bk] = [round(vwap_b, 2), round(abs_b, 2), round(vwap_b, 2), round(qv_b, 2), round(tbqv_b, 2), round(tsqv_b, 2), 1]

            # Apply cached real 1s excursions first on m1/m3/m5 (both RAM live & disk-persisted exact 1m summaries!)
            complete_sub_bks: set[int] = set()
            if tf_l in ("m1", "m3", "m5"):
                n_mins = b_sec // 60
                with LOCK:
                    min_snap = {ts_i: val for (s_k, ts_i), val in CVD_1S_MIN.items() if s_k == sym_u}
                    hist_snap = {bk_i: val for (s_k, bs_k, bk_i), val in CVD_1S_HIST.items() if s_k == sym_u and bs_k == b_sec}
                for bk_s in deltas:
                    bk_i = int(bk_s)
                    ed = deltas[bk_s]
                    if n_mins == 1:
                        mv = min_snap.get(bk_i)
                        if mv is not None:
                            ohlc_off[bk_s] = [ed, round(max(mv[0], 0.0, ed), 4), round(min(mv[1], 0.0, ed), 4)]
                            complete_sub_bks.add(bk_i)
                            continue
                    elif n_mins in (3, 5):
                        parts = [min_snap.get(bk_i + m * 60) for m in range(n_mins)]
                        if all(p is not None for p in parts):
                            run = 0.0
                            hi_r = 0.0
                            lo_r = 0.0
                            for p in parts:
                                if run + p[0] > hi_r:  # type: ignore[index]
                                    hi_r = run + p[0]  # type: ignore[index]
                                if run + p[1] < lo_r:  # type: ignore[index]
                                    lo_r = run + p[1]  # type: ignore[index]
                                run += p[2]  # type: ignore[index]
                            ohlc_off[bk_s] = [ed, round(max(hi_r, 0.0, ed), 4), round(min(lo_r, 0.0, ed), 4)]
                            complete_sub_bks.add(bk_i)
                            continue
                    hv = hist_snap.get(bk_i)
                    if hv is not None:
                        ohlc_off[bk_s] = [ed, round(max(hv[0], 0.0, ed), 4), round(min(hv[1], 0.0, ed), 4)]
                        complete_sub_bks.add(bk_i)

            # Apply sub-bar layers coarsest -> finest (never let coarser 1m overwrite exact 1s-reconstructed buckets!)
            cached_1s_bks = set(complete_sub_bks)
            covered_sub_tags: list[str] = []
            for iv, s_sec, rows_l in layer_rows:
                if not rows_l:
                    continue
                if iv == "1s":
                    if _record_1s_minutes(sym_u, rows_l) > 0:
                        _save_1s_cache()
                covered_sub_tags.append(iv)
                sub_agg, fp_sub = _bn_accum_sub(rows_l, b_sec, keep_fp=(iv in ("1m", "1s")))
                if not sub_agg:
                    continue
                min_bk = min(sub_agg)
                new_1s_hist: list[tuple[int, float, float]] = []
                for bk_i, slot in sub_agg.items():
                    if iv != "1s" and bk_i in cached_1s_bks:
                        continue
                    bks = str(bk_i)
                    if bks not in deltas:
                        continue
                    first_ts, _, hi_s, lo_s = slot
                    is_complete = (int(first_ts) == bk_i)
                    # Skip partial left-edge bucket so coarser complete layer isn't corrupted (on m1 allow max/min merge!)
                    if not is_complete and bk_i == min_bk and iv != "1s":
                        continue
                    end_d = deltas[bks]
                    if is_complete:
                        ohlc_off[bks] = [end_d, round(max(hi_s, 0.0, end_d), 4), round(min(lo_s, 0.0, end_d), 4)]
                        if iv == "1s":
                            new_1s_hist.append((bk_i, max(hi_s, 0.0, end_d), min(lo_s, 0.0, end_d)))
                            complete_sub_bks.add(bk_i)
                        elif iv == "1m" and b_sec > 60:
                            complete_sub_bks.add(bk_i)
                    else:
                        _, cur_hi, cur_lo = ohlc_off[bks]
                        ohlc_off[bks] = [end_d, round(max(cur_hi, hi_s, 0.0, end_d), 4), round(min(cur_lo, lo_s, 0.0, end_d), 4)]
                if new_1s_hist:
                    with LOCK:
                        cutoff_1s = int(time.time()) - b_sec * 1050
                        for sk in [k for k in CVD_1S_HIST if k[0] == sym_u and k[1] == b_sec and k[2] < cutoff_1s]:
                            CVD_1S_HIST.pop(sk, None)
                        for bk_i, h1s, l1s in new_1s_hist:
                            CVD_1S_HIST[(sym_u, b_sec, bk_i)] = [h1s, l1s]
                if fp_sub:
                    for bk_i, fslot in fp_sub.items():
                        # Skip leftmost partial bucket so partial 1m sub-sum never overwrites a full coarser bar (e.g., h4/h1)
                        if bk_i == min_bk and bk_i in sub_agg and int(sub_agg[bk_i][0]) != bk_i:
                            continue
                        bks = str(bk_i)
                        if bks in deltas:
                            fp_map[bks] = [
                                round(fslot[0], 2), round(fslot[1], 2),
                                round(fslot[2], 2), round(fslot[3], 2),
                                round(fslot[4], 2), round(fslot[5], 2),
                                1,
                            ]

            # Record & cumulatively merge genuine tick-by-tick aggTrades CVD excursions AND exact price-level absorption peak!
            if agg_trades:
                p_step = 10.0 if sym_u == "BTC" else 1.0
                first_agg_ts = float(agg_trades[0].get("T") or 0.0) / 1000.0
                tk_agg: dict[int, list[float]] = {}
                for tr in agg_trades:
                    t_sec = float(tr.get("T") or 0.0) / 1000.0
                    bk_i = int(t_sec // b_sec) * b_sec
                    # Skip partial leading bucket whose start precedes aggTrades window (prevents phantom 0-origin wicks!)
                    if first_agg_ts > bk_i + 5.0:
                        continue
                    q_tr = float(tr.get("q") or 0.0)
                    is_sell = bool(tr.get("m"))
                    d_tr = -q_tr if is_sell else q_tr
                    slot = tk_agg.get(bk_i)
                    if slot is None:
                        tk_agg[bk_i] = [d_tr, max(0.0, d_tr), min(0.0, d_tr)]
                    else:
                        run = slot[0] + d_tr
                        slot[0] = run
                        if run > slot[1]:
                            slot[1] = run
                        if run < slot[2]:
                            slot[2] = run
                with LOCK:
                    # Prune entries older than 120 buckets
                    cutoff = int(time.time()) - b_sec * 120
                    stale_ks = [k for k in CVD_TICK_EX if k[0] == sym_u and k[1] == b_sec and k[2] < cutoff]
                    for sk in stale_ks:
                        CVD_TICK_EX.pop(sk, None)
                    stale_fp = [k for k in CVD_FP_TICK if k[0] == sym_u and k[1] == b_sec and k[2] < cutoff]
                    for sk in stale_fp:
                        CVD_FP_TICK.pop(sk, None)
                    for bk_i, slot in tk_agg.items():
                        ck_t = (sym_u, b_sec, bk_i)
                        prev_t = CVD_TICK_EX.get(ck_t)
                        if prev_t is None:
                            CVD_TICK_EX[ck_t] = [slot[1], slot[2]]
                        else:
                            if slot[1] > prev_t[0]:
                                prev_t[0] = slot[1]
                            if slot[2] < prev_t[1]:
                                prev_t[1] = slot[2]
                    # Deduplicate aggTrades by monotonic trade ID ("a") per bucket so sliding 1000-trade windows never drop or double-count trades
                    touched_bks: set[int] = set()
                    for tr in agg_trades:
                        aid = int(tr.get("a") or 0)
                        t_sec = float(tr.get("T") or 0.0) / 1000.0
                        bk_i = int(t_sec // b_sec) * b_sec
                        p_tr = float(tr.get("p") or 0.0)
                        q_tr = float(tr.get("q") or 0.0)
                        if not (p_tr > 0 and q_tr > 0):
                            continue
                        ck_t = (sym_u, b_sec, bk_i)
                        state = CVD_FP_TICK.get(ck_t)
                        if state is None:
                            state = {"last_aid": -1, "bins": {}, "fp": None}
                            CVD_FP_TICK[ck_t] = state
                        if aid > 0 and aid <= state["last_aid"]:
                            continue
                        if aid > state["last_aid"]:
                            state["last_aid"] = aid
                        pb = round(round(p_tr / p_step) * p_step, 2)
                        usd_tr = p_tr * q_tr
                        bm = state["bins"]
                        bs = bm.get(pb)
                        is_sell = bool(tr.get("m"))
                        if bs is None:
                            bm[pb] = [0.0 if is_sell else usd_tr, usd_tr if is_sell else 0.0]
                        else:
                            if is_sell:
                                bs[1] += usd_tr
                            else:
                                bs[0] += usd_tr
                        touched_bks.add(bk_i)
                    for bk_i in touched_bks:
                        state = CVD_FP_TICK.get((sym_u, b_sec, bk_i))
                        if not state or not state["bins"]:
                            continue
                        bm = state["bins"]
                        b_buy = sum(v[0] for v in bm.values())
                        b_sell = sum(v[1] for v in bm.values())
                        p_abs, (ab_b, ab_s) = max(bm.items(), key=lambda kv: (2.0 * min(kv[1][0], kv[1][1]), kv[1][0] + kv[1][1]))
                        abs_peak = 2.0 * min(ab_b, ab_s)
                        p_vol, (vl_b, vl_s) = max(bm.items(), key=lambda kv: kv[1][0] + kv[1][1])
                        vol_peak = vl_b + vl_s
                        state["fp"] = [round(p_abs, 2), round(abs_peak, 2), round(p_vol, 2), round(vol_peak, 2), round(b_buy, 2), round(b_sell, 2), 2]
            with LOCK:
                for (s_k, bs_k, bk_i), (t_hi, t_lo) in CVD_TICK_EX.items():
                    if s_k != sym_u or bs_k != b_sec or bk_i in complete_sub_bks:
                        continue
                    bks = str(bk_i)
                    if bks in ohlc_off:
                        ed, hi0, lo0 = ohlc_off[bks]
                        ohlc_off[bks] = [ed, round(max(hi0, t_hi, ed, 0.0), 4), round(min(lo0, t_lo, ed, 0.0), 4)]
                for (s_k, bs_k, bk_i), st_fp in CVD_FP_TICK.items():
                    if s_k != sym_u or bs_k != b_sec:
                        continue
                    fp_tk = st_fp.get("fp")
                    if not fp_tk:
                        continue
                    bks = str(bk_i)
                    if bks in deltas and fp_tk[3] > 0:
                        # Prefer true tick-level price bin where real matched Buy+Sell absorption occurred (mode=2),
                        # while preserving full-candle buy/sell USD sums when aggTrades' 1000-trade window missed earlier trades!
                        prev_m = fp_map.get(bks)
                        if prev_m is None or fp_tk[1] > 0 or (fp_tk[4] + fp_tk[5]) >= (prev_m[4] + prev_m[5]) * 0.3:
                            out_fp = list(fp_tk)
                            if prev_m is not None and (prev_m[4] + prev_m[5]) > (out_fp[4] + out_fp[5]):
                                out_fp[4] = prev_m[4]
                                out_fp[5] = prev_m[5]
                            fp_map[bks] = out_fp

            res_lbl = "+".join(reversed(covered_sub_tags))
            if agg_trades:
                res_lbl = f"{res_lbl}+tick" if res_lbl else "tick"
            if tf_l in ("m1", "m3", "m5"):
                _maybe_start_1s_backfill(sym_u)
            cov_1s = _count_1s_cov(sym_u, 1000) if tf_l in ("m1", "m3", "m5") else 0
            source_tag = f"Binance {sym_u}USDT Real Taker Δ ({res_lbl or bn_iv})"
            kind = "real"
        else:
            # Pure Traditional-Market Real Sub-Bar CVD (CME/COMEX/CBOE/OANDA/NASDAQ/NYSE — ZERO crypto exchanges!)
            b_sec = 86400 if tf_l == "d1" else max(60, tf_sec)
            spec = TRADFI_TV_SPEC.get(sym_u)
            tv_sym, ext_sess, _, unit_lbl = spec if spec else (f"NASDAQ:{sym_u}", True, sym_u, "shares")
            tv_iv = TF_TO_TV_IV.get(tf_l, "5")

            if sym_u in ("USTEC", "NQ", "NAS100"):
                yh_sym = "NQ=F"
                src_short = "CME NQ=F"
            elif sym_u in ("US500", "SP500", "ES"):
                yh_sym = "ES=F"
                src_short = "CME ES=F"
            elif sym_u in ("SPX", "SPXW"):
                yh_sym = "^SPX"
                src_short = "CBOE ^SPX"
            elif sym_u in ("GOLD", "GC"):
                yh_sym = "GC=F"
                src_short = "COMEX GC=F"
            elif sym_u in ("XAUUSD", "XAU", "XAGUSD", "XAG"):
                yh_sym = ""
                src_short = tv_sym
            else:
                yh_sym, _ = ALIASES.get(sym_u, (sym_u, None))
                src_short = f"{tv_sym}"

            yh_layers_map: dict[str, list[tuple[str, str, float, float]]] = {
                "m1":  [("1m", "interval=1m&range=5d&includePrePost=true", 15.0, 10.0)],
                "m3":  [("5m", "interval=5m&range=14d&includePrePost=true", 90.0, 10.0), ("1m", "interval=1m&range=5d&includePrePost=true", 20.0, 10.0)],
                "m5":  [("5m", "interval=5m&range=30d&includePrePost=true", 120.0, 12.0), ("1m", "interval=1m&range=5d&includePrePost=true", 20.0, 10.0)],
                "m15": [("5m", "interval=5m&range=60d&includePrePost=true", 300.0, 12.0), ("1m", "interval=1m&range=5d&includePrePost=true", 20.0, 10.0)],
                "m30": [("5m", "interval=5m&range=60d&includePrePost=true", 300.0, 12.0), ("1m", "interval=1m&range=5d&includePrePost=true", 20.0, 10.0)],
                "h1":  [("15m", "interval=15m&range=60d&includePrePost=true", 300.0, 12.0), ("1m", "interval=1m&range=5d&includePrePost=true", 20.0, 10.0)],
                "h4":  [("1h", "interval=1h&range=730d&includePrePost=true", 900.0, 18.0), ("15m", "interval=15m&range=60d&includePrePost=true", 300.0, 12.0), ("1m", "interval=1m&range=5d&includePrePost=true", 25.0, 10.0)],
                "d1":  [("1h", "interval=1h&range=730d&includePrePost=true", 900.0, 18.0)],
            }
            yh_layers = yh_layers_map.get(tf_l, yh_layers_map["m5"])

            # Fetch TradingView real institutional main + 1m series concurrently with Yahoo exchange sub-bars
            tv_reqs: list[tuple[str, str, int, bool, float]] = []
            if spec:
                tv_reqs.append((tv_sym, tv_iv, 1500, ext_sess, 25.0))
                if tf_l in ("m3", "m5", "m15", "m30", "h1"):
                    tv_reqs.append((tv_sym, "1", 1200, ext_sess, 25.0))

            yh_fetched: list[tuple[str, dict | None]] = []
            tv_data: dict[tuple[str, str, bool], list[tuple[int, float, float, float, float, float]]] = {}
            with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else max(2, len(yh_layers) + 1))) as ex:
                f_tv = ex.submit(_fetch_tv_bars_batch, tv_reqs, 4.5) if tv_reqs else None
                cookie_hdr = get_yahoo_cookie_optional() if yh_sym else ""
                f_yh = [
                    (iv_lbl, ex.submit(_yh_fetch_sub, yh_sym, q_str, cookie_hdr, ttl_l, tmo_l))
                    for (iv_lbl, q_str, ttl_l, tmo_l) in yh_layers
                ] if yh_sym else []
                for iv_lbl, fu in f_yh:
                    try:
                        yh_fetched.append((iv_lbl, fu.result()))
                    except Exception:
                        yh_fetched.append((iv_lbl, None))
                if f_tv is not None:
                    try:
                        tv_data = f_tv.result() or {}
                    except Exception:
                        tv_data = {}

            res_tags: list[str] = []

            def _accum_sub_rows(sub_rows: list[tuple[int, float, float, float, float, float]], v_scale: float = 1.0, overwrite_existing: bool = True, skip_bks: set[int] | None = None):
                if not sub_rows:
                    return 0
                prev_c = 0.0
                agg: dict[int, list[float]] = {}
                fp_acc: dict[int, list[float]] = {}
                for ts_i, of, hf, lf, cf, vf in sub_rows:
                    if vf <= 0:
                        prev_c = cf
                        continue
                    vf_s = vf * v_scale
                    bf = _ohlc_tick_path_buy_frac(of, hf, lf, cf, prev_c)
                    prev_c = cf
                    d_bar = vf_s * (2.0 * bf - 1.0)
                    buy_e = vf_s * bf
                    sell_e = max(0.0, vf_s - buy_e)
                    abs_e = 2.0 * min(buy_e, sell_e)
                    p_mid = (hf + lf + cf) / 3.0
                    bk = (ts_i // b_sec) * b_sec
                    slot = agg.get(bk)
                    if slot is None:
                        agg[bk] = [d_bar, max(0.0, d_bar), min(0.0, d_bar)]
                    else:
                        run = slot[0] + d_bar
                        slot[0] = run
                        if run > slot[1]:
                            slot[1] = run
                        if run < slot[2]:
                            slot[2] = run
                    cfp = fp_acc.get(bk)
                    if cfp is None:
                        fp_acc[bk] = [lf, hf, p_mid, abs_e, p_mid, vf_s, buy_e, sell_e]
                    else:
                        if lf < cfp[0]:
                            cfp[0] = lf
                        if hf > cfp[1]:
                            cfp[1] = hf
                        if abs_e > cfp[3]:
                            cfp[2] = p_mid
                            cfp[3] = abs_e
                        if vf_s > cfp[5]:
                            cfp[4] = p_mid
                            cfp[5] = vf_s
                        cfp[6] += buy_e
                        cfp[7] += sell_e
                if not agg:
                    return 0
                min_bk = min(agg)
                written = 0
                for bk_i, v in agg.items():
                    if skip_bks and bk_i in skip_bks:
                        continue
                    bks = str(bk_i)
                    if (not overwrite_existing) and (bks in deltas):
                        continue
                    if overwrite_existing and bk_i == min_bk and (bks in deltas):
                        continue
                    deltas[bks] = round(v[0], 2)
                    ohlc_off[bks] = [round(v[0], 2), round(max(v[1], 0.0, v[0]), 2), round(min(v[2], 0.0, v[0]), 2)]
                    written += 1
                for bk_i, cfp in fp_acc.items():
                    if skip_bks and bk_i in skip_bks:
                        continue
                    bks = str(bk_i)
                    if (not overwrite_existing) and (bks in fp_map):
                        continue
                    if overwrite_existing and bk_i == min_bk and (bks in fp_map):
                        continue
                    span_b = max(cfp[1] - cfp[0], 1e-9)
                    f_abs = max(0.0, min(1.0, (cfp[2] - cfp[0]) / span_b)) if (cfp[1] - cfp[0]) > 1e-9 else 0.5
                    f_vol = max(0.0, min(1.0, (cfp[4] - cfp[0]) / span_b)) if (cfp[1] - cfp[0]) > 1e-9 else 0.5
                    # mode=5: Pure TradFi real exchange 1m/sub-bar VWAP normalized fraction (zero synthetic bin smearing!)
                    fp_map[bks] = [round(f_abs, 4), round(cfp[3], 2), round(f_vol, 4), round(cfp[5], 2), round(cfp[6], 2), round(cfp[7], 2), 5]
                return written

            # 1) Primary Yahoo CME/COMEX/CBOE/SIP multi-res layers (coarsest -> finest)
            yh_1m_rows: list[tuple[int, float, float, float, float, float]] = []
            for li, (iv_lbl, data) in enumerate(yh_fetched):
                rows_y = _extract_yh_sub_bars(data)
                if not rows_y:
                    continue
                if iv_lbl == "1m":
                    yh_1m_rows = rows_y
                if _accum_sub_rows(rows_y, 1.0, overwrite_existing=(li > 0 or not deltas)):
                    res_tags.append(iv_lbl)

            # 2) TradingView real institutional main + 1m sub-bars (OANDA:XAUUSD primary, Cboe BZX extended hours, trailing CME bridge)
            tv_main_rows = tv_data.get((tv_sym, tv_iv, ext_sess)) or []
            tv_1m_rows = tv_data.get((tv_sym, "1", ext_sess)) or []
            bridge_sc = 1.0
            if sym_u in ("USTEC", "NAS100", "NQ", "US500", "SP500", "ES", "GOLD", "GC") and yh_1m_rows and (tv_1m_rows or tv_main_rows):
                yh_b: dict[int, float] = {}
                for r in yh_1m_rows:
                    if r[5] > 0:
                        k = (r[0] // b_sec) * b_sec
                        yh_b[k] = yh_b.get(k, 0.0) + r[5]
                tv_b: dict[int, float] = {}
                for r in (tv_1m_rows or tv_main_rows):
                    if r[5] > 0:
                        k = (r[0] // b_sec) * b_sec
                        tv_b[k] = tv_b.get(k, 0.0) + r[5]
                pairs = [(yh_b[k], tv_b[k]) for k in sorted(set(yh_b) & set(tv_b))[-30:]]
                if len(pairs) >= 3:
                    bridge_sc = max(0.05, min(500.0, _median_ratio(pairs)))

            is_tv_primary = sym_u in ("XAUUSD", "XAU", "XAGUSD", "XAG")
            yh_1m_bks = {(r[0] // b_sec) * b_sec for r in yh_1m_rows} if (yh_1m_rows and not is_tv_primary) else set()
            if tv_main_rows:
                w_m = _accum_sub_rows(tv_main_rows, bridge_sc if not is_tv_primary else 1.0, overwrite_existing=is_tv_primary)
                if w_m and (is_tv_primary or not res_tags):
                    res_tags.append(tv_iv)
            if tv_1m_rows:
                # Always allow finer TV 1m bars to refine coarser TV main bars (while keeping finer Yahoo CME 1m untouched!)
                w_1 = _accum_sub_rows(tv_1m_rows, bridge_sc if not is_tv_primary else 1.0, overwrite_existing=True, skip_bks=yh_1m_bks)
                if w_1 and ("1m" not in res_tags):
                    res_tags.append("1m")

            # 3) HIGHEST RESOLUTION: Dukascopy Jetta real millisecond Bid/Ask ECN ticks (exact tick-level CVD wicks + fp mode=6!)
            duka_tick_bks = 0
            duka_sym_cvd = ""
            if sym_u in DUKA_JETTA_MAP and tf_l in ("m1", "m3", "m5", "m15", "m30", "h1"):
                # Use latest timestamp across Yahoo/TV rows as anchor (handles weekends/holidays automatically!)
                ref_ts_c = 0
                if tv_main_rows:
                    ref_ts_c = max(ref_ts_c, int(tv_main_rows[-1][0]))
                if yh_1m_rows:
                    ref_ts_c = max(ref_ts_c, int(yh_1m_rows[-1][0]))
                n_hr_cvd = (3 if IS_CLOUD else 6) if tf_l in ("m1", "m3", "m5") else (3 if IS_CLOUD else 8)
                duka_sym_cvd, duka_ticks_c = _fetch_duka_jetta_recent_ticks(sym_u, ref_end_ts=(ref_ts_c or None), n_hours=n_hr_cvd, max_probe_back=(6 if IS_CLOUD else 12))
                if duka_ticks_c:
                    d_aggs_c, d_fp_c = _aggregate_duka_ticks(duka_ticks_c, b_sec)
                    _is_tick_native_c = sym_u in ("XAUUSD", "XAU", "XAGUSD", "XAG")
                    for bk_i, sl in d_aggs_c.items():
                        if sl["ticks"] < 2:
                            continue
                        bks = str(bk_i)
                        has_orig_fp = bks in fp_map and sl["tot"] > 0
                        orig_tot = (float(fp_map[bks][4] or 0.0) + float(fp_map[bks][5] or 0.0)) if has_orig_fp else 0.0
                        if orig_tot > 0:
                            scale_c = orig_tot / sl["tot"]
                            d_v = sl["d_run"] * scale_c
                            d_hi = max(sl["d_hi"] * scale_c, 0.0, d_v)
                            d_lo = min(sl["d_lo"] * scale_c, 0.0, d_v)
                            deltas[bks] = round(d_v, 2)
                            ohlc_off[bks] = [round(d_v, 2), round(d_hi, 2), round(d_lo, 2)]
                            if bk_i in d_fp_c:
                                f_r = list(d_fp_c[bk_i])
                                f_r[1] = round(f_r[1] * scale_c, 2)
                                f_r[3] = round(f_r[3] * scale_c, 2)
                                f_r[4] = round(sl["buy"] * scale_c, 2)
                                f_r[5] = round(sl["sell"] * scale_c, 2)
                                fp_map[bks] = f_r
                            duka_tick_bks += 1
                        elif _is_tick_native_c:
                            d_v = sl["d_run"]
                            d_hi = max(sl["d_hi"], 0.0, d_v)
                            d_lo = min(sl["d_lo"], 0.0, d_v)
                            deltas[bks] = round(d_v, 2)
                            ohlc_off[bks] = [round(d_v, 2), round(d_hi, 2), round(d_lo, 2)]
                            if bk_i in d_fp_c:
                                fp_map[bks] = list(d_fp_c[bk_i])
                            duka_tick_bks += 1
                        elif bk_i in d_fp_c:
                            # mode=7: Ratio-only ECN quote-rule (NEVER leaks unscaled raw quote-depth into contracts/shares volume or SPX deltas!)
                            bf_c = max(0.02, min(0.98, sl["buy"] / max(sl["tot"], 1e-9)))
                            f_r = list(d_fp_c[bk_i])
                            fp_map[bks] = [f_r[0], 0.0, f_r[2], 0.0, round(bf_c, 4), round(1.0 - bf_c, 4), 7]
                            duka_tick_bks += 1
                    if duka_tick_bks > 0:
                        res_tags.append(f"ECN-tick({duka_tick_bks})")

            tag_core = "+".join(dict.fromkeys(res_tags)) or tv_iv
            if sym_u in ("XAUUSD", "XAU", "XAGUSD", "XAG"):
                source_tag = f"{tv_sym} + Dukascopy ECN Tick-Rule {tag_core} Δ ({unit_lbl})" if duka_tick_bks else f"{tv_sym} Sub-Bar OHLC {tag_core} Δ ({unit_lbl})"
            elif sym_u in ("USTEC", "NAS100", "NQ", "US500", "SP500", "ES", "GOLD", "GC"):
                source_tag = f"{src_short} + ECN Tick-Rule {tag_core} Δ" if duka_tick_bks else f"{src_short} + OANDA Sub-Bar OHLC {tag_core} Δ"
            elif sym_u in ("SPX", "SPXW"):
                source_tag = f"CBOE ^SPX + ECN Tick-Rule {tag_core} Δ" if duka_tick_bks else f"CBOE ^SPX Sub-Bar OHLC {tag_core} Δ"
            else:
                source_tag = f"{src_short} + ECN Tick-Rule {tag_core} Δ" if duka_tick_bks else f"{src_short} (SIP+BZX) Sub-Bar OHLC {tag_core} Δ"
            kind = "tradfi_real"
            paxg_info = None
    except Exception:
        if hit and hit[1]:
            return {**hit[1], "stale": True}
        return {
            "symbol": sym_u, "tf": tf_l, "kind": "fallback",
            "source_tag": "Bar CLV Est Δ (no L2)", "deltas": {}, "ohlc": {}, "fp": {},
        }

    out = {
        "symbol": sym_u,
        "tf": tf_l,
        "tf_sec": tf_sec,
        "kind": kind,
        "source_tag": source_tag,
        "count": len(deltas),
        "deltas": deltas,
        "ohlc": ohlc_off,
        "fp": fp_map,
        "cvd_1s_cov": cov_1s if sym_u in ("BTC", "ETH") and tf_l in ("m1", "m3", "m5") else None,
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    }
    if deltas:
        with LOCK:
            CVD_CACHE[ck] = (now_t, out)
            cap_cvd = 4 if IS_CLOUD else 48
            if len(CVD_CACHE) > cap_cvd:
                for ok in sorted(CVD_CACHE, key=lambda k: CVD_CACHE[k][0])[:-cap_cvd]:
                    CVD_CACHE.pop(ok, None)
    elif hit and hit[1]:
        return {**hit[1], "stale": True}
    return out


def _overlay_live_corr(resp: dict) -> dict:
    """Stamp fresh LIVE_TICK_CACHE prices onto CORR items on every read (even on cache hit)."""
    if not resp or not isinstance(resp.get("items"), dict):
        return resp
    now_t = time.time()
    src_items = resp["items"]
    out_items = None
    mapping = [("BTC", "BTC"), ("ETH", "ETH"), ("NQ", "NQ"), ("ES", "ES"), ("GC", "GOLD")]
    with LOCK:
        for ck_i, tk_s in mapping:
            if ck_i not in src_items:
                continue
            tc_i = LIVE_TICK_CACHE.get(tk_s)
            if not tc_i or not tc_i.get("tick"):
                continue
            sp_i = float(tc_i["tick"].get("spot") or 0.0)
            age_i = now_t - float(tc_i.get("ts") or 0.0)
            if sp_i > 0 and (age_i < 15.0 or not _is_market_open_now(tk_s, now_t)[0]):
                cur_row = src_items[ck_i]
                sp_r = round(sp_i, 2)
                if sp_r != float(cur_row.get("price") or 0.0):
                    if out_items is None:
                        out_items = dict(src_items)
                    upd_row = {**cur_row, "price": sp_r}
                    pc_i = float(cur_row.get("prev_close") or 0.0)
                    if pc_i > 0:
                        upd_row["chg_pct"] = round((sp_r - pc_i) / pc_i * 100.0, 2)
                    out_items[ck_i] = upd_row
    return {**resp, "items": out_items} if out_items is not None else resp


def fetch_corr_snapshot() -> dict:
    """Fast real-time cross-asset correlation/leader quotes (Yahoo + Binance Vision, cached 20s w/ live WS overlay)."""
    now_t = time.time()
    with LOCK:
        cached = CORR_CACHE.get("data")
        c_ts = float(CORR_CACHE.get("ts") or 0.0)
    if cached and (now_t - c_ts) < 20.0:
        return _overlay_live_corr(cached)

    items: dict[str, dict] = {}
    yh_map = [
        ("DXY", "DX-Y.NYB", "DXY"),
        ("US10Y", "^TNX", "US10Y"),
        ("NQ", "NQ=F", "NQ=F"),
        ("ES", "ES=F", "ES=F"),
        ("GC", "GC=F", "GC=F"),
    ]
    try:
        qs = {} if IS_CLOUD else fetch_yahoo_quotes([t for _, t, _ in yh_map])
        for key, tk, lbl in yh_map:
            q = qs.get(tk) or {}
            px = float(q.get("regularMarketPrice") or 0.0)
            prev = float(q.get("regularMarketPreviousClose") or 0.0)
            pct = float(q.get("regularMarketChangePercent")) if q.get("regularMarketChangePercent") is not None else (
                ((px - prev) / prev * 100.0) if (prev > 0 and px > 0) else 0.0
            )
            if px > 0:
                items[key] = {
                    "sym": key,
                    "label": lbl,
                    "ticker": tk,
                    "price": round(px, 3 if key in ("DXY", "US10Y") else 2),
                    "prev_close": round(prev, 4) if prev > 0 else 0.0,
                    "chg_pct": round(pct, 2),
                    "state": str(q.get("marketState") or ""),
                    "source": "Yahoo",
                }
        missing_yh = [(key, tk, lbl) for key, tk, lbl in yh_map if key not in items]
        if missing_yh:
            def _chart_q(spec_t):
                k_i, tk_i, lb_i = spec_t
                try:
                    enc_i = urllib.parse.quote(tk_i, safe="")
                    d_i = _yahoo_get_json(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc_i}?interval=1d&range=1d", "", timeout=5)
                    res_i = d_i["chart"]["result"][0]
                    meta_i = res_i["meta"]
                    px_i = float(meta_i.get("regularMarketPrice") or 0.0)
                    prev_i = float(meta_i.get("chartPreviousClose") or meta_i.get("previousClose") or meta_i.get("regularMarketPreviousClose") or 0.0)
                    if px_i > 0:
                        pct_i = ((px_i - prev_i) / prev_i * 100.0) if prev_i > 0 else 0.0
                        return k_i, {
                            "sym": k_i, "label": lb_i, "ticker": tk_i,
                            "price": round(px_i, 3 if k_i in ("DXY", "US10Y") else 2),
                            "prev_close": round(prev_i, 4) if prev_i > 0 else 0.0,
                            "chg_pct": round(pct_i, 2),
                            "state": "CLOSED" if not _is_market_open_now(k_i, now_t)[0] else "LIVE", "source": "Yahoo v8",
                        }
                except Exception:
                    return None
                return None
            with ThreadPoolExecutor(max_workers=(min(2, len(missing_yh)) if IS_CLOUD else len(missing_yh))) as ex_q:
                for res_q in ex_q.map(_chart_q, missing_yh):
                    if res_q:
                        items[res_q[0]] = res_q[1]
    except Exception:
        pass

    try:
        syms_enc = urllib.parse.quote('["BTCUSDT","ETHUSDT"]')
        bn = eng.fetch_json(f"https://data-api.binance.vision/api/v3/ticker/24hr?symbols={syms_enc}", timeout=4)
        for row in bn:
            s_raw = str(row.get("symbol") or "")
            key = "BTC" if s_raw == "BTCUSDT" else ("ETH" if s_raw == "ETHUSDT" else "")
            if not key:
                continue
            px = float(row.get("lastPrice") or 0.0)
            with LOCK:
                tc_c = LIVE_TICK_CACHE.get(key)
                if tc_c and tc_c.get("tick") and (now_t - float(tc_c.get("ts") or 0.0)) < 10.0:
                    sp_c = float(tc_c["tick"].get("spot") or 0.0)
                    if sp_c > 0:
                        px = sp_c
            pct = float(row.get("priceChangePercent") or 0.0)
            bn_open = float(row.get("openPrice") or 0.0)
            if px > 0:
                if bn_open > 0:
                    pct = (px - bn_open) / bn_open * 100.0
                items[key] = {
                    "sym": key,
                    "label": key,
                    "ticker": s_raw,
                    "price": round(px, 2),
                    "prev_close": round(bn_open, 4) if bn_open > 0 else 0.0,
                    "chg_pct": round(pct, 2),
                    "state": "24/7",
                    "source": "Binance",
                }
    except Exception:
        pass

    if cached and isinstance(cached.get("items"), dict) and items:
        merged = dict(cached["items"])
        merged.update(items)
        items = merged
    out = {
        "items": items,
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S UTC"),
        "ts": now_t,
    }
    if items:
        with LOCK:
            CORR_CACHE["ts"] = now_t
            CORR_CACHE["data"] = out
        return _overlay_live_corr(out)
    elif cached:
        return _overlay_live_corr({**cached, "stale": True})
    return out


def fetch_skew_data(symbol: str, dte_key: str = "1m") -> dict:
    """Compute real IV Smile / Put-Call Skew + ATM IV Term Structure from cached options chain (zero VEX/Charm/VIX)."""
    sym_u = symbol.upper().replace("/", "").strip()
    sk_key = (sym_u, dte_key)
    now_t = time.time()
    with LOCK:
        hit = SKEW_CACHE.get(sk_key)
    if hit and (now_t - hit[0]) < 30.0:
        return hit[1]

    # Prefer wider chain bundle already cached (1m > 1w > 0dte), else load 1m/0dte
    bundle = None
    for dk in (dte_key, "1m", "1w", "0dte"):
        with LOCK:
            b = CHAIN_CACHE.get(f"{sym_u}|{dk}")
        if b and (now_t - b["fetched_at"]) < 600.0:
            bundle = b
            break
    if bundle is None:
        try:
            bundle = load_chain_bundle(sym_u, dte_key or "1m", force=False)
        except Exception:
            if hit and hit[1]:
                return {**hit[1], "stale": True}
            raise

    contracts = bundle.get("contracts") or []
    scale = float(bundle.get("base_scale") or 1.0)
    under = str(bundle.get("under") or sym_u)
    # Use fresh live spot in underlying strike space
    with LOCK:
        tc = LIVE_TICK_CACHE.get(sym_u)
    if tc and tc.get("tick") and (now_t - float(tc.get("ts") or 0.0)) <= 120.0 and float(tc["tick"].get("spot") or 0) > 0:
        S = float(tc["tick"]["spot"]) / max(scale, 1e-6)
    else:
        S = float(bundle.get("base_spot_u") or 1.0)

    if not contracts or S <= 0:
        raise RuntimeError(f"No options chain available for {sym_u} skew")

    # Filter strictly to real non-sentinel IVs inside ±18% moneyness
    # (Allow smooth 4%–6.5% real short-DTE ATM IVs like SPX holiday vol while still rejecting all Yahoo 1/2^n sentinels!)
    def _is_skew_sentinel(iv: float) -> bool:
        return iv < 0.04 or any(abs(iv - s) < 0.00035 for s in YAHOO_SENTINEL_IVS)

    real_cs = [
        c for c in contracts
        if (not _is_skew_sentinel(float(c.get("iv") or 0.0)))
        and 0.04 <= float(c["iv"]) <= 2.5
        and S * 0.82 <= float(c["strike"]) <= S * 1.18
        and (float(c.get("oi") or 0.0) > 0 or float(c.get("volume") or 0.0) > 0)
    ]
    if not real_cs:
        return {
            "symbol": sym_u, "underlying": under, "spot": round(S * scale, 2),
            "scale": round(scale, 6), "real_iv_count": 0, "total_contracts": len(contracts),
            "smile": [], "next_smile": [], "term": [], "skew_5pct": None, "atm_iv": None,
            "parity_gap": None, "regime": "NO REAL IV", "note": "All quotes currently sentinel/off-hours IV",
        }

    exps = sorted({int(c["exp_ts"]) for c in real_cs})
    front_exp = exps[0]
    next_exp = exps[1] if len(exps) >= 2 else None

    def _med(vals: list[float]) -> float:
        sv = sorted(vals)
        n = len(sv)
        return sv[n // 2] if n % 2 else 0.5 * (sv[n // 2 - 1] + sv[n // 2])

    def _despike_curve(pts: list[dict], key: str) -> list[dict]:
        """Remove stale Yahoo quote spikes & flat 25%/50% dyadic sentinel clusters without mutating mid-loop."""
        active = [p for p in pts if p.get(key) is not None]
        if len(active) < 4:
            return pts
        orig = [float(p[key]) for p in active]
        drop: set[int] = set()
        # Pass 1: catch flat Yahoo dyadic fallback sentinels (0.250007 / 0.500007) even in consecutive runs
        for i, v in enumerate(orig):
            is_flat_sent = (abs(v - 25.0) < 0.05) or (abs(v - 50.0) < 0.05)
            if not is_flat_sent:
                continue
            nbrs = [
                orig[j] for j in range(max(0, i - 8), min(len(orig), i + 9))
                if j != i and abs(orig[j] - 25.0) >= 0.05 and abs(orig[j] - 50.0) >= 0.05
            ]
            if len(nbrs) >= 2:
                med = _med(nbrs)
                if abs(v - med) > max(4.0, med * 0.15):
                    drop.add(i)
        # Pass 2: general local spike removal (> max(7%, 35% of local 4-neighbor median))
        for i, v in enumerate(orig):
            if i in drop:
                continue
            nbrs = [orig[j] for j in range(max(0, i - 2), min(len(orig), i + 3)) if j != i and j not in drop]
            if not nbrs:
                continue
            med = _med(nbrs)
            if abs(v - med) > max(7.0, med * 0.35):
                drop.add(i)
        for i in drop:
            active[i][key] = None
        return pts

    def _smile_for(exp_ts: int) -> tuple[list[dict], float | None]:
        """Build clean institutional OTM IV Smile (Put IV for m<=+0.4%, Call IV for m>=-0.4%) + detect ATM parity gap."""
        by_k: dict[float, dict] = {}
        atm_calls: list[float] = []
        atm_puts: list[float] = []
        for c in real_cs:
            if int(c["exp_ts"]) != exp_ts:
                continue
            k = float(c["strike"])
            m = (k / S - 1.0) * 100.0
            if abs(m) > 15.0:
                continue
            iv_p = round(float(c["iv"]) * 100.0, 2)
            # Track raw ATM call/put parity gap BEFORE OTM filtering (honest off-hours quote quality check!)
            if abs(m) <= 1.8:
                if c["side"] == "C":
                    atm_calls.append(iv_p)
                else:
                    atm_puts.append(iv_p)
            # Institutional volatility smile strictly uses liquid OTM options (eliminates stale deep-ITM & ITM-hook noise!)
            is_otm_put = (c["side"] == "P" and m <= 0.4)
            is_otm_call = (c["side"] == "C" and m >= -0.4)
            if not (is_otm_put or is_otm_call):
                continue
            ent = by_k.setdefault(k, {"k": round(k * scale, 2), "m_pct": round(m, 2), "call_iv": None, "put_iv": None, "oi": 0.0})
            if is_otm_call:
                ent["call_iv"] = iv_p
            else:
                ent["put_iv"] = iv_p
            ent["oi"] += float(c.get("oi") or 0.0)
        pts = [by_k[k] for k in sorted(by_k)]
        pts = _despike_curve(pts, "put_iv")
        pts = _despike_curve(pts, "call_iv")
        pts = [p for p in pts if p["put_iv"] is not None or p["call_iv"] is not None]
        pgap = round(abs(_med(atm_puts) - _med(atm_calls)), 2) if (atm_puts and atm_calls) else None
        return pts, pgap

    front_smile, front_pgap = _smile_for(front_exp)
    next_smile, next_pgap = _smile_for(next_exp) if next_exp else ([], None)

    def _pick_iv(smile: list[dict], target_m: float, side_key: str) -> float | None:
        cands = [p for p in smile if p.get(side_key) is not None and abs(p["m_pct"] - target_m) <= 3.5]
        if not cands:
            return None
        best = min(cands, key=lambda p: abs(p["m_pct"] - target_m))
        return float(best[side_key])

    # Term structure: median OTM/ATM IV within ±3.5% of S per expiration (immune to single-quote spikes & ITM junk!)
    term: list[dict] = []
    for e_ts in exps[:10]:
        e_cs = [
            c for c in real_cs
            if int(c["exp_ts"]) == e_ts
            and abs(float(c["strike"]) / S - 1.0) <= 0.035
            and ((c["side"] == "P" and float(c["strike"]) <= S * 1.01) or (c["side"] == "C" and float(c["strike"]) >= S * 0.99))
        ]
        if not e_cs:
            continue
        e_cs.sort(key=lambda c: abs(float(c["strike"]) - S))
        atm_cs = e_cs[:8]
        atm_iv = _med([float(c["iv"]) * 100.0 for c in atm_cs])
        eff_exp = _us_exp_close_utc(e_ts) if sym_u not in ("BTC", "ETH") else float(e_ts)
        dte_d = max(0.1, (eff_exp - now_t) / 86400.0)
        term.append({
            "exp_ts": e_ts,
            "label": dt.datetime.fromtimestamp(e_ts, dt.timezone.utc).strftime("%b %d").upper(),
            "dte_days": round(dte_d, 1),
            "atm_iv": round(atm_iv, 2),
            "n": len(atm_cs),
        })

    use_next = (len(front_smile) < 5 and len(next_smile) >= 5)
    ref_smile = next_smile if use_next else front_smile
    parity_gap = next_pgap if use_next else front_pgap
    put_m5 = _pick_iv(ref_smile, -5.0, "put_iv")
    call_p5 = _pick_iv(ref_smile, 5.0, "call_iv")
    skew_5 = round(put_m5 - call_p5, 2) if (put_m5 is not None and call_p5 is not None) else None
    atm_front = term[0]["atm_iv"] if term else None
    atm_back = term[-1]["atm_iv"] if len(term) >= 2 else None
    if atm_front is not None and atm_back is not None:
        diff_t = round(atm_front - atm_back, 2)
        if diff_t > 1.5:
            regime = f"BACKWARDATION (+{diff_t:.1f}%)"
        elif diff_t < -1.5:
            regime = f"CONTANGO ({diff_t:.1f}%)"
        else:
            regime = f"FLAT ({diff_t:+.1f}%)"
    else:
        regime = "SINGLE EXP"

    out = {
        "symbol": sym_u,
        "underlying": under,
        "spot": round(S * scale, 2),
        "scale": round(scale, 6),
        "real_iv_count": len(real_cs),
        "total_contracts": len(contracts),
        "front_exp": dt.datetime.fromtimestamp(front_exp, dt.timezone.utc).strftime("%Y-%m-%d"),
        "next_exp": dt.datetime.fromtimestamp(next_exp, dt.timezone.utc).strftime("%Y-%m-%d") if next_exp else None,
        "smile": front_smile,
        "next_smile": next_smile,
        "term": term,
        "put_iv_m5": put_m5,
        "call_iv_p5": call_p5,
        "skew_5pct": skew_5,
        "atm_iv": atm_front,
        "parity_gap": parity_gap,
        "regime": regime,
        "mode": "OTM Smile (despiked)",
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S UTC"),
    }
    with LOCK:
        SKEW_CACHE[sk_key] = (now_t, out)
    return out


_CURR_PREFIX_UNITS = {"$": "$", "£": "£", "€": "€", "¥": "¥", "C$": "C$", "A$": "A$", "NZ$": "NZ$", "CHF": "CHF "}


def _tv_fmt_val(val, unit: str | None, scale: str | None = None, ff_ref: str = "") -> str:
    if val is None or val == "":
        return ""
    try:
        num = float(val)
    except Exception:
        return str(val).strip()
    u = str(unit or "").strip()
    sc = str(scale or "").strip().upper()
    ref_u = str(ff_ref or "").strip().upper()
    ref_sc = ref_u[-1] if ref_u and ref_u[-1] in ("K", "M", "B", "T") else ""
    # Align TradingView scale to Forex Factory's reference unit (e.g. 0.562M -> 562K, 4750 -> 4.75K)
    if sc == "M" and ref_sc == "K":
        num *= 1000.0
        sc = "K"
    elif sc == "B" and ref_sc == "M":
        num *= 1000.0
        sc = "M"
    elif sc == "K" and ref_sc == "M":
        num /= 1000.0
        sc = "M"
    elif not sc and not u and ref_sc == "K" and abs(num) >= 100.0:
        num /= 1000.0
        sc = "K"
    sign = "-" if num < 0 else ""
    anum = abs(num)
    if anum == 0:
        ns = "0"
    elif anum >= 1000.0:
        ns = f"{anum:.1f}".rstrip("0").rstrip(".")
    else:
        ns = f"{anum:.2f}".rstrip("0").rstrip(".")
    if u in _CURR_PREFIX_UNITS:
        return f"{sign}{_CURR_PREFIX_UNITS[u]}{ns}{sc}"
    if u == "%":
        return f"{sign}{ns}%"
    if u:
        return f"{sign}{ns}{sc}{u}"
    return f"{sign}{ns}{sc}"


def _ev_period(title: str) -> str:
    t = f" {title.lower().replace('-', ' ')} "
    if re.search(r"\bytd\s*/\s*y\b|\bytd\b", t):
        return "YTD"
    if re.search(r"\bm\s*/\s*m\b|\bmom\b|\bm/m\b|\bmonthly\b", t):
        return "M"
    if re.search(r"\bq\s*/\s*q\b|\bqoq\b|\bq/q\b|\bquarterly\b", t):
        return "Q"
    if re.search(r"\by\s*/\s*y\b|\byoy\b|\by/y\b|\bannual\b", t):
        return "Y"
    return ""


def _ev_base_tokens(title: str) -> tuple[str, set[str], set[str], set[str]]:
    """Normalize event title into (base_str, core_tokens, tenors, stages) while preserving period safety."""
    s = title.lower()
    s = re.sub(r"\b(\d+)\s*-\s*y\b", r"\1y", s)
    s = re.sub(r"\b(\d+)\s*-\s*year\b", r"\1y", s)
    s = re.sub(r"\b(m/m|q/q|y/y|ytd/y|m/y|mom|qoq|yoy|ytd)\b", " ", s)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    stop = {"the", "of", "in", "and", "s", "rate"}
    stage_words = {"final", "prelim", "preliminary", "flash", "revised"}
    toks = [t for t in s.split() if t and t not in stop]
    stages = {t for t in toks if t in stage_words}
    core = [t for t in toks if t not in stage_words]
    tenors = {t for t in core if re.fullmatch(r"\d+(?:y|m|w)", t)}
    return " ".join(core), set(core), tenors, stages


_FF_TV_ALIASES: dict[tuple[str, str], set[str]] = {
    ("USD", "core pce price index"): {"core pce price index"},
    ("USD", "core durable goods orders"): {"durable goods orders ex transp"},
    ("USD", "durable goods orders"): {"durable goods orders"},
    ("USD", "gdp"): {"gdp growth"},
    ("USD", "gdp price index"): {"gdp price index"},
    ("USD", "unemployment claims"): {"initial jobless claims"},
    ("USD", "crude oil inventories"): {"eia crude oil stocks change"},
    ("USD", "natural gas storage"): {"eia natural gas stocks change"},
    ("USD", "adp weekly employment change"): {"adp employment change weekly"},
    ("USD", "new home sales"): {"new home sales"},
    ("CAD", "gdp"): {"monthly gdp"},
    ("GBP", "gdp"): {"gdp growth"},
    ("GBP", "business investment"): {"business investment"},
    ("GBP", "public sector net borrowing"): {"public sector net borrowing ex banks"},
    ("EUR", "consumer confidence"): {"consumer confidence"},
    ("CNY", "1y loan prime"): {"loan prime 1y"},
    ("CNY", "5y loan prime"): {"loan prime 5y"},
}


def _match_score_ff_tv(fe: dict, te: dict) -> float:
    """Return >0 match score only when period, tenor, and core/ex qualifier all agree."""
    if fe["country"] != te["country"] or abs(fe["ts"] - te["ts"]) > 3600:
        return 0.0
    fp, tp = _ev_period(fe["title"]), _ev_period(te["title"])
    if fp != tp:
        return 0.0
    fb, fw, ften, fstg = _ev_base_tokens(fe["title"])
    tb, tw, tten, tstg = _ev_base_tokens(te["title"])
    if ften != tten:
        return 0.0
    # Check verified alias table first (handles legitimate wording diffs like Core Durable Goods <-> Ex Transp)
    alias_targets = _FF_TV_ALIASES.get((fe["country"], fb))
    is_alias = bool(alias_targets and tb in alias_targets)
    if is_alias:
        score = 2.0
    else:
        # Strict qualifier guard: never cross-match headline vs Core/Ex
        f_qual = bool({"core", "ex"} & fw)
        t_qual = bool({"core", "ex"} & tw)
        if f_qual != t_qual:
            return 0.0
        if fb and fb == tb:
            score = 1.6
        else:
            inter = len(fw & tw)
            union = len(fw | tw)
            jac = inter / max(union, 1)
            if jac < 0.78:
                return 0.0
            score = jac
    # Stage & forecast tie-breakers
    if fstg and tstg and (fstg & tstg):
        score += 0.15
    if te.get("_raw_forecast") is not None:
        score += 0.08
    if te.get("_raw_actual") is not None:
        score += 0.04
    return score


def _fetch_tv_calendar_events() -> list[dict]:
    """Fetch public TradingView Economic Calendar (past 5d -> next 10d, preserves scale & raw values)."""
    now_u = dt.datetime.now(dt.timezone.utc)
    t_from = (now_u - dt.timedelta(days=5)).strftime("%Y-%m-%dT00:00:00.000Z")
    t_to = (now_u + dt.timedelta(days=10)).strftime("%Y-%m-%dT23:59:59.000Z")
    url = (
        "https://economic-calendar.tradingview.com/events"
        f"?from={t_from}&to={t_to}&countries=US,EU,GB,JP,CA,AU,CN,CH,NZ"
    )
    req = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0",
        "Origin": "https://www.tradingview.com",
        "Referer": "https://www.tradingview.com/",
    })
    with urllib.request.urlopen(req, timeout=12) as r:
        rows = (json.loads(r.read().decode("utf-8")) or {}).get("result") or []

    imp_map = {1: ("high", "ĐỎ", "RED"), 0: ("medium", "CAM", "ORANGE"), -1: ("low", "VÀNG", "YELLOW")}
    out: list[dict] = []
    for e in rows:
        title = str(e.get("title") or "").strip()
        ccy = str(e.get("currency") or e.get("country") or "").strip().upper()
        raw_dt = str(e.get("date") or "").strip()
        if not title or not ccy or not raw_dt:
            continue
        try:
            ts_val = dt.datetime.fromisoformat(raw_dt.replace("Z", "+00:00")).timestamp()
        except Exception:
            continue
        raw_imp_v = e.get("importance")
        imp_i = int(raw_imp_v) if raw_imp_v is not None else -1
        imp_key, imp_vi, imp_en = imp_map.get(imp_i, ("low", "VÀNG", "YELLOW"))
        unit = e.get("unit")
        scale = e.get("scale")
        src_url = str(e.get("source_url") or "").strip()
        if not src_url.startswith("http"):
            src_url = "https://www.tradingview.com/economic-calendar/"
        out.append({
            "title": title,
            "country": ccy,
            "date": raw_dt,
            "ts": round(ts_val, 1),
            "impact": imp_key,
            "impact_vi": imp_vi,
            "impact_en": imp_en,
            "actual": _tv_fmt_val(e.get("actual"), unit, scale),
            "forecast": _tv_fmt_val(e.get("forecast"), unit, scale),
            "previous": _tv_fmt_val(e.get("previous"), unit, scale),
            "url": src_url,
            "src": "TV",
            "_raw_actual": e.get("actual"),
            "_raw_forecast": e.get("forecast"),
            "_raw_previous": e.get("previous"),
            "_raw_unit": unit,
            "_raw_scale": scale,
        })
    return out


def _fetch_macro_headlines() -> list[dict]:
    """Fetch balanced Today/recent live macro headlines across 5 fresh RSS sources (per-source quota, <=7d old)."""
    import email.utils
    import xml.etree.ElementTree as ET
    feeds = [
        ("Investing VN FX", "https://www.investing.com/rss/news_1.rss", "vi", 5),
        ("FXStreet", "https://www.fxstreet.com/rss/news", "en", 5),
        ("CNBC Economy", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=20910258", "en", 5),
        ("CNBC Markets", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=15839069", "en", 5),
        ("Yahoo Macro", "https://feeds.finance.yahoo.com/rss/2.0/headline?s=GC%3DF,BTC-USD,DX-Y.NYB,%5ETNX&region=US&lang=en-US", "en", 5),
        ("GNews Macro", "https://news.google.com/rss/search?q=%22Federal+Reserve%22+OR+FOMC+OR+%22CPI+inflation%22+OR+%22gold+price%22+OR+Nasdaq+OR+Bitcoin+when:2d&hl=en-US&gl=US&ceid=US:en", "en", 5),
    ]
    min_ts = time.time() - 7 * 86400.0
    buckets: list[list[dict]] = []
    seen: set[str] = set()

    def _pull(spec):
        src_nm, url, lang, cap = spec
        res_list: list[dict] = []
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; GEX-Terminal/1.0)"})
            with urllib.request.urlopen(req, timeout=6) as r:
                raw_xml = r.read()
            root = ET.fromstring(raw_xml)
            for it in root.findall(".//item"):
                tt = (it.findtext("title") or "").strip()
                lk = (it.findtext("link") or "").strip()
                pd = (it.findtext("pubDate") or "").strip()
                if not tt or not lk.startswith("http"):
                    continue
                if len(tt) < 8 or "META_TITLE_" in tt:
                    continue
                ts_v = 0.0
                if pd:
                    try:
                        if "GMT" in pd or "," in pd or "+" in pd:
                            ts_v = email.utils.parsedate_to_datetime(pd).timestamp()
                        else:
                            ts_v = dt.datetime.fromisoformat(pd.replace(" ", "T") + "+00:00").timestamp()
                    except Exception:
                        ts_v = 0.0
                if ts_v > 0 and ts_v < min_ts:
                    continue
                res_list.append({
                    "title": tt,
                    "source": src_nm,
                    "url": lk,
                    "ts": round(ts_v, 1),
                    "lang": lang,
                })
                if len(res_list) >= cap:
                    break
        except Exception:
            pass
        res_list.sort(key=lambda x: x["ts"], reverse=True)
        return res_list

    with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 6)) as ex:
        for batch in ex.map(_pull, feeds):
            dedup: list[dict] = []
            for h in batch:
                base_t = re.sub(r"\s+-\s+[^-]+$", "", h["title"]).strip().lower()
                k = base_t[:64]
                if k in seen:
                    continue
                seen.add(k)
                dedup.append(h)
            if dedup:
                buckets.append(dedup)

    # Round-robin balance first so every live source appears equally in the top list, then sort display by freshness
    items: list[dict] = []
    max_len = max((len(b) for b in buckets), default=0)
    for i in range(max_len):
        for b in buckets:
            if i < len(b):
                items.append(b[i])
    items = items[:30]
    items.sort(key=lambda x: x["ts"], reverse=True)
    return items


def _ff_actual_tone(title: str, actual: str, forecast: str) -> tuple[str, bool]:
    """Compare numeric Actual vs Forecast with FF suffix/inverse semantics -> ('better'|'worse'|'inline'|'', is_inverse)."""
    t_l = (title or "").lower()
    is_inv = any(k in t_l for k in ("unemployment", "jobless", "claims", "layoff", "bankrupt"))
    def _num(raw: str) -> float | None:
        m = re.match(r"^\s*([+-]?\d+(?:\.\d+)?)\s*([KMBT])?", str(raw or "").replace(",", ""), re.I)
        if not m:
            return None
        v = float(m.group(1))
        mul = {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}.get((m.group(2) or "").upper(), 1.0)
        return v * mul
    av, fv = _num(actual), _num(forecast)
    if av is None or fv is None:
        return "", is_inv
    if abs(av - fv) < 1e-9:
        return "inline", is_inv
    better = (av < fv) if is_inv else (av > fv)
    return ("better" if better else "worse"), is_inv


def fetch_forex_factory_news(force: bool = False) -> dict:
    """100% Pure Forex Factory calendar with ETag/Last-Modified auto-update, nextweek auto-discovery, and change detection."""
    import email.utils
    import xml.etree.ElementTree as ET
    now_t = time.time()
    with LOCK:
        cached = NEWS_CACHE.get("data")
        last_att = float(NEWS_CACHE.get("last_attempt") or 0.0)
        ff_ts = float(NEWS_CACHE.get("ff_ts") or 0.0)
        ff_last_att = float(NEWS_CACHE.get("ff_last_attempt") or 0.0)
        ff_rows = NEWS_CACHE.get("ff_rows")
        ff_urls = NEWS_CACHE.get("ff_urls") or {}
        ff_etag = str(NEWS_CACHE.get("ff_etag") or "")
        ff_last_mod = str(NEWS_CACHE.get("ff_last_mod") or "")
        ff_nw_att = float(NEWS_CACHE.get("ff_nw_last_attempt") or 0.0)
        ff_nw_rows = NEWS_CACHE.get("ff_nw_rows") or []
        ff_nw_urls = NEWS_CACHE.get("ff_nw_urls") or {}
        ff_version = str(NEWS_CACHE.get("ff_version") or "")
        ff_changed_at = str(NEWS_CACHE.get("ff_changed_at") or "")
        ff_new_count = int(NEWS_CACHE.get("ff_new_count") or 0)
        prev_keys = NEWS_CACHE.get("ff_keys")
        tv_ts = float(NEWS_CACHE.get("tv_ts") or 0.0)
        tv_events = NEWS_CACHE.get("tv_events")
        hl_ts = float(NEWS_CACHE.get("hl_ts") or 0.0)
        hl_items = NEWS_CACHE.get("headlines")

    # Tighten Actual lookup to 60s during ±10m window around any FF High/Medium release
    active_window = False
    if cached and isinstance(cached.get("events"), list):
        active_window = any(
            e.get("impact") in ("high", "medium") and -600.0 <= (float(e.get("ts") or 0.0) - now_t) <= 600.0
            for e in cached["events"]
        )
    tv_ttl = 60.0 if active_window else TV_HL_CACHE_TTL

    need_ff = (ff_rows is None and (now_t - ff_last_att) >= 60.0) or (ff_rows is not None and (now_t - ff_ts) >= FF_CACHE_TTL) or (force and (now_t - ff_last_att) >= 60.0)
    need_tv = (tv_events is None and (now_t - last_att) >= 20.0) or (tv_events is not None and (now_t - tv_ts) >= tv_ttl) or (force and (now_t - last_att) >= 20.0)
    # Politely check ff_calendar_nextweek.json (auto-merges pure FF next-week events the instant FF publishes it!)
    need_nw = ((now_t - ff_nw_att) >= FF_NEXTWEEK_TTL) or (force and (now_t - ff_nw_att) >= 120.0)
    need_hl = (hl_items is None and (now_t - last_att) >= 20.0) or (hl_items is not None and (now_t - hl_ts) >= FF_CACHE_TTL) or (force and (now_t - last_att) >= 20.0)

    if cached and (not need_ff) and (not need_tv) and (not need_nw) and (not need_hl):
        return {**cached, "active_window": active_window, "next_refresh_sec": 60 if active_window else int(TV_HL_CACHE_TTL)}

    with LOCK:
        NEWS_CACHE["last_attempt"] = now_t
        if need_ff:
            NEWS_CACHE["ff_last_attempt"] = now_t
        if need_nw:
            NEWS_CACHE["ff_nw_last_attempt"] = now_t

    headers = {"User-Agent": "Mozilla/5.0 (compatible; GEX-Terminal/1.0)"}
    err_notes: list[str] = []
    ff_not_modified = False

    def _pull_ff_xml(url: str) -> dict[tuple[str, str], str]:
        u_map: dict[tuple[str, str], str] = {}
        try:
            rx = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(rx, timeout=6) as r2:
                raw_xml = r2.read()
            try:
                root = ET.fromstring(raw_xml)
            except ET.ParseError:
                root = ET.fromstring(raw_xml.decode("windows-1252", "replace"))
            for ev in root.findall("event"):
                tt = (ev.findtext("title") or "").strip()
                cc = (ev.findtext("country") or "").strip().upper()
                uu = (ev.findtext("url") or "").strip()
                if tt and cc and uu:
                    u_map[(tt.lower(), cc)] = uu
        except Exception:
            pass
        return u_map

    def _parse_ff_xml_rows(raw_xml: bytes) -> tuple[list[dict], dict[tuple[str, str], str]]:
        rows_x: list[dict] = []
        u_map: dict[tuple[str, str], str] = {}
        try:
            root = ET.fromstring(raw_xml)
        except ET.ParseError:
            root = ET.fromstring(raw_xml.decode("windows-1252", "replace"))
        ny_tz = ZoneInfo("America/New_York")
        for ev in root.findall("event"):
            tt = (ev.findtext("title") or "").strip()
            cc = (ev.findtext("country") or "").strip().upper()
            dd = (ev.findtext("date") or "").strip()
            tm = (ev.findtext("time") or "").strip().lower()
            imp = (ev.findtext("impact") or "Low").strip()
            fc = (ev.findtext("forecast") or "").strip()
            pv = (ev.findtext("previous") or "").strip()
            uu = (ev.findtext("url") or "").strip()
            if not tt or not cc or not dd:
                continue
            if uu:
                u_map[(tt.lower(), cc)] = uu
            try:
                base_d = dt.datetime.strptime(dd, "%m-%d-%Y")
                hh, mn = 0, 0
                m_t = re.match(r"^(\d{1,2}):(\d{2})(am|pm)$", tm)
                if m_t:
                    hh = int(m_t.group(1)) % 12 + (12 if m_t.group(3) == "pm" else 0)
                    mn = int(m_t.group(2))
                ev_dt = base_d.replace(hour=hh, minute=mn, tzinfo=ny_tz)
                iso_dt = ev_dt.isoformat()
            except Exception:
                continue
            rows_x.append({
                "title": tt,
                "country": cc,
                "date": iso_dt,
                "impact": imp,
                "forecast": fc,
                "previous": pv,
            })
        return rows_x, u_map

    def _pull_ff():
        req_hdrs = dict(headers)
        if ff_rows is not None:
            if ff_etag:
                req_hdrs["If-None-Match"] = ff_etag
            if ff_last_mod:
                req_hdrs["If-Modified-Since"] = ff_last_mod
        req = urllib.request.Request("https://nfs.faireconomy.media/ff_calendar_thisweek.json", headers=req_hdrs)
        try:
            with urllib.request.urlopen(req, timeout=8) as r:
                rows_j = json.loads(r.read().decode("utf-8"))
                etag = str(r.headers.get("ETag") or "").strip()
                lmod = str(r.headers.get("Last-Modified") or "").strip()
            u_map = _pull_ff_xml("https://nfs.faireconomy.media/ff_calendar_thisweek.xml")
            return False, rows_j, u_map, etag, lmod
        except urllib.error.HTTPError as he:
            if he.code == 304 and ff_rows is not None:
                return True, ff_rows, ff_urls, ff_etag, ff_last_mod
            # Fallback to official Forex Factory XML feed if JSON endpoint rate-limits cloud IP
            try:
                rx = urllib.request.Request("https://nfs.faireconomy.media/ff_calendar_thisweek.xml", headers=headers)
                with urllib.request.urlopen(rx, timeout=8) as r2:
                    raw_xml = r2.read()
                    lmod2 = str(r2.headers.get("Last-Modified") or "").strip()
                rows_x, u_map2 = _parse_ff_xml_rows(raw_xml)
                if rows_x:
                    return False, rows_x, u_map2, "", lmod2
            except Exception:
                pass
            raise

    def _pull_ff_nextweek():
        req = urllib.request.Request("https://nfs.faireconomy.media/ff_calendar_nextweek.json", headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=6) as r:
                rows_n = json.loads(r.read().decode("utf-8"))
            u_n = _pull_ff_xml("https://nfs.faireconomy.media/ff_calendar_nextweek.xml")
            return rows_n, u_n
        except urllib.error.HTTPError as he:
            if he.code == 404:
                return [], {}
            return None, None
        except Exception:
            return None, None

    with ThreadPoolExecutor(max_workers=(2 if IS_CLOUD else 4)) as ex:
        f_ff = ex.submit(_pull_ff) if need_ff else None
        f_tv = ex.submit(_fetch_tv_calendar_events) if need_tv else None
        f_nw = ex.submit(_pull_ff_nextweek) if need_nw else None
        f_hl = ex.submit(_fetch_macro_headlines) if need_hl else None

        if f_ff is not None:
            try:
                not_mod, rows_res, urls_res, etag_res, lmod_res = f_ff.result()
                ff_not_modified = not_mod
                ff_rows, ff_urls = rows_res, urls_res
                ff_etag, ff_last_mod = etag_res, lmod_res
                ff_ts = now_t
                with LOCK:
                    NEWS_CACHE["ff_rows"] = ff_rows
                    NEWS_CACHE["ff_urls"] = ff_urls
                    NEWS_CACHE["ff_etag"] = ff_etag
                    NEWS_CACHE["ff_last_mod"] = ff_last_mod
                    NEWS_CACHE["ff_ts"] = now_t
            except Exception as e:
                err_notes.append(f"FF {type(e).__name__}: {e}")
        if f_nw is not None:
            try:
                nw_r, nw_u = f_nw.result()
                if nw_r is not None:
                    ff_nw_rows, ff_nw_urls = nw_r, nw_u or {}
                    with LOCK:
                        NEWS_CACHE["ff_nw_rows"] = ff_nw_rows
                        NEWS_CACHE["ff_nw_urls"] = ff_nw_urls
            except Exception:
                pass
        if f_tv is not None:
            try:
                tv_events = f_tv.result()
                tv_ts = now_t
                with LOCK:
                    NEWS_CACHE["tv_events"] = tv_events
                    NEWS_CACHE["tv_ts"] = now_t
            except Exception as e:
                err_notes.append(f"TV {type(e).__name__}")
        if f_hl is not None:
            try:
                hl_res = f_hl.result()
                if hl_res:
                    hl_items = hl_res
                    hl_ts = now_t
                    with LOCK:
                        NEWS_CACHE["headlines"] = hl_items
                        NEWS_CACHE["hl_ts"] = now_t
            except Exception as e:
                err_notes.append(f"HL {type(e).__name__}")

    # Seed FF rows cleanly from disk cache during 429 cooldowns (strip stale merged actuals so TV re-matches cleanly!)
    if ff_rows is None and NEWS_DISK_CACHE.exists():
        try:
            disk = json.loads(NEWS_DISK_CACHE.read_text(encoding="utf-8"))
            seeded_rows: list[dict] = []
            seeded_urls: dict[tuple[str, str], str] = {}
            for ev in (disk.get("events") or []):
                if ev.get("src") != "FF":
                    continue
                seeded_rows.append({
                    "title": ev.get("title", ""),
                    "country": ev.get("country", ""),
                    "date": ev.get("date", ""),
                    "impact": ev.get("impact", "low"),
                    "forecast": ev.get("forecast", ""),
                    "previous": ev.get("previous", ""),
                })
                if ev.get("url"):
                    seeded_urls[(str(ev.get("title", "")).lower(), str(ev.get("country", "")).upper())] = str(ev["url"])
            if seeded_rows:
                ff_rows = seeded_rows
                ff_urls = seeded_urls
                if not ff_last_mod:
                    ff_last_mod = str(disk.get("ff_last_mod_raw") or "")
                err_notes.append("FF disk-seeded")
        except Exception:
            pass
    if ff_rows is None:
        # Seamless live fallback to real TradingView Economic Calendar when Forex Factory rate-limits shared cloud IPs
        tv_fb = list(tv_events or [])
        if tv_fb or (hl_items or []):
            events_fb: list[dict] = []
            for te in tv_fb:
                tone, inv = _ff_actual_tone(te["title"], te.get("actual", ""), te.get("forecast", ""))
                events_fb.append({
                    "title": te["title"],
                    "country": te["country"],
                    "date": te["date"],
                    "ts": te["ts"],
                    "impact": te["impact"],
                    "impact_vi": te["impact_vi"],
                    "impact_en": te["impact_en"],
                    "actual": te.get("actual", ""),
                    "forecast": te.get("forecast", ""),
                    "previous": te.get("previous", ""),
                    "url": te.get("url", "https://www.tradingview.com/economic-calendar/"),
                    "src": "TV",
                    "week": "this",
                    "actual_tone": tone,
                    "inverse": inv,
                })
            events_fb.sort(key=lambda x: (x["ts"], {"high": 0, "medium": 1, "low": 2, "holiday": 3}.get(x["impact"], 4)))
            active_now_fb = any(e["impact"] in ("high", "medium") and -600.0 <= (e["ts"] - now_t) <= 600.0 for e in events_fb)
            upcoming_fb = sum(1 for e in events_fb if e["impact"] != "holiday" and e["ts"] >= now_t - 300)
            fmt_hm = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%H:%M UTC") if t > 0 else "--"
            out_fb = {
                "events": events_fb,
                "headlines": list(hl_items or []),
                "counts": {
                    "high": sum(1 for e in events_fb if e["impact"] == "high"),
                    "medium": sum(1 for e in events_fb if e["impact"] == "medium"),
                    "low": sum(1 for e in events_fb if e["impact"] == "low"),
                    "holiday": 0,
                    "total": len(events_fb),
                    "ff": 0,
                    "ff_this": 0,
                    "ff_next": 0,
                    "upcoming": upcoming_fb,
                    "tv_added": len(events_fb),
                    "headlines": len(hl_items or []),
                },
                "source": "TradingView Economic Calendar (Live · FF cloud IP cooldown)",
                "stale": False,
                "note": "; ".join(err_notes),
                "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                "ff_updated": "--",
                "ff_not_modified": False,
                "ff_last_mod_raw": "",
                "ff_last_mod_ts": 0.0,
                "ff_version": "",
                "ff_changed_at": "",
                "ff_new_count": 0,
                "ff_nextweek_available": False,
                "tv_updated": fmt_hm(tv_ts),
                "hl_updated": fmt_hm(hl_ts),
                "active_window": active_now_fb,
                "next_refresh_sec": 60 if active_now_fb else int(TV_HL_CACHE_TTL),
                "updated_ts": now_t,
            }
            with LOCK:
                NEWS_CACHE["ts"] = now_t
                NEWS_CACHE["data"] = out_fb
            return out_fb
        # Never return HTTP 500 on transient cold-start feed hiccups; return clean retrying payload
        return {
            "events": [],
            "headlines": list(hl_items or []),
            "counts": {"high": 0, "medium": 0, "low": 0, "holiday": 0, "total": 0, "ff": 0, "ff_this": 0, "ff_next": 0, "upcoming": 0, "tv_added": 0, "headlines": len(hl_items or [])},
            "source": "Syncing macro calendar…",
            "stale": True,
            "note": "; ".join(err_notes),
            "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "ff_updated": "--",
            "tv_updated": "--",
            "hl_updated": "--",
            "active_window": False,
            "next_refresh_sec": 30,
            "updated_ts": now_t,
        }

    events: list[dict] = []
    seen_ff_ev: set[tuple[float, str, str]] = set()
    imp_map = {
        "high": ("high", "ĐỎ", "RED"),
        "medium": ("medium", "CAM", "ORANGE"),
        "low": ("low", "VÀNG", "YELLOW"),
        "holiday": ("holiday", "LỄ", "HOLIDAY"),
    }
    def _append_ff_batch(rows_in, url_map, week_tag: str) -> int:
        added = 0
        for row in (rows_in or []):
            title = str(row.get("title") or "").strip()
            ccy = str(row.get("country") or "").strip().upper()
            raw_imp = str(row.get("impact") or "Low").strip().lower()
            imp_key, imp_vi, imp_en = imp_map.get(raw_imp, ("low", "VÀNG", "YELLOW"))
            raw_dt = str(row.get("date") or "").strip()
            try:
                ts_val = dt.datetime.fromisoformat(raw_dt).timestamp()
            except Exception:
                continue
            ek = (round(ts_val, 1), ccy, title.lower())
            if ek in seen_ff_ev:
                continue
            seen_ff_ev.add(ek)
            events.append({
                "title": title,
                "country": ccy,
                "date": raw_dt,
                "ts": round(ts_val, 1),
                "impact": imp_key,
                "impact_vi": imp_vi,
                "impact_en": imp_en,
                "actual": "",
                "forecast": str(row.get("forecast") or "").strip(),
                "previous": str(row.get("previous") or "").strip(),
                "url": (url_map or {}).get((title.lower(), ccy), "https://www.forexfactory.com/calendar"),
                "src": "FF",
                "week": week_tag,
            })
            added += 1
        return added

    ff_this_cnt = _append_ff_batch(ff_rows, ff_urls, "this")
    ff_next_cnt = _append_ff_batch(ff_nw_rows, ff_nw_urls, "next")
    ff_count = len(events)

    # Detect genuine Forex Factory updates (new events / revised forecast / Sunday week rollover)
    cur_sig = json.dumps(
        [(e["ts"], e["country"], e["title"], e["impact"], e["forecast"], e["previous"]) for e in sorted(events, key=lambda x: (x["ts"], x["country"], x["title"]))],
        ensure_ascii=False,
    )
    new_ver = hashlib.sha256(cur_sig.encode("utf-8")).hexdigest()[:12]
    cur_keys = {(e["ts"], e["country"], e["title"].lower()) for e in events}
    if new_ver != ff_version:
        if prev_keys is not None:
            ff_new_count = len(cur_keys - prev_keys)
        else:
            ff_new_count = 0
        ff_version = new_ver
        ff_changed_at = dt.datetime.now(dt.timezone.utc).strftime("%H:%M UTC")
        with LOCK:
            NEWS_CACHE["ff_version"] = ff_version
            NEWS_CACHE["ff_changed_at"] = ff_changed_at
            NEWS_CACHE["ff_new_count"] = ff_new_count
            NEWS_CACHE["ff_keys"] = cur_keys
    elif prev_keys is None:
        with LOCK:
            NEWS_CACHE["ff_keys"] = cur_keys

    # Enrich ONLY the `actual` column on exact 1-to-1 verified Forex Factory rows (zero extra non-FF events!)
    tv_list = list(tv_events or [])
    used_tv: set[int] = set()
    for fe in events:
        if fe["impact"] == "holiday":
            continue
        best_idx = -1
        best_sc = 0.0
        for ti, te in enumerate(tv_list):
            if ti in used_tv:
                continue
            sc = _match_score_ff_tv(fe, te)
            if sc > best_sc:
                best_sc = sc
                best_idx = ti
        if best_idx >= 0:
            te = tv_list[best_idx]
            used_tv.add(best_idx)
            tb_key = (te["ts"], te["country"], te["title"].lower())
            for ti2, te2 in enumerate(tv_list):
                if ti2 not in used_tv and (te2["ts"], te2["country"], te2["title"].lower()) == tb_key:
                    used_tv.add(ti2)
            ff_ref = fe["forecast"] or fe["previous"]
            act_s = _tv_fmt_val(te.get("_raw_actual"), te.get("_raw_unit"), te.get("_raw_scale"), ff_ref)
            if act_s:
                fe["actual"] = act_s
        tone, inv = _ff_actual_tone(fe["title"], fe["actual"], fe["forecast"])
        fe["actual_tone"] = tone
        fe["inverse"] = inv

    # Pure Forex Factory order: chronological, exact same rows as Forex Factory
    events.sort(key=lambda x: (x["ts"], {"high": 0, "medium": 1, "low": 2, "holiday": 3}.get(x["impact"], 4)))
    active_now = any(
        e["impact"] in ("high", "medium") and -600.0 <= (e["ts"] - now_t) <= 600.0
        for e in events
    )
    upcoming_cnt = sum(1 for e in events if e["impact"] != "holiday" and e["ts"] >= now_t - 300)
    ff_lmod_ts = 0.0
    if ff_last_mod:
        try:
            ff_lmod_ts = email.utils.parsedate_to_datetime(ff_last_mod).timestamp()
        except Exception:
            ff_lmod_ts = 0.0
    counts = {
        "high": sum(1 for e in events if e["impact"] == "high"),
        "medium": sum(1 for e in events if e["impact"] == "medium"),
        "low": sum(1 for e in events if e["impact"] == "low"),
        "holiday": sum(1 for e in events if e["impact"] == "holiday"),
        "total": len(events),
        "ff": ff_count,
        "ff_this": ff_this_cnt,
        "ff_next": ff_next_cnt,
        "upcoming": upcoming_cnt,
        "tv_added": 0,
        "headlines": len(hl_items or []),
    }
    fmt_hm = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%H:%M UTC") if t > 0 else "--"
    out = {
        "events": events,
        "headlines": list(hl_items or []),
        "counts": counts,
        "source": "Forex Factory (nfs.faireconomy.media)",
        "stale": bool(err_notes),
        "note": "; ".join(err_notes),
        "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "ff_updated": fmt_hm(ff_ts),
        "ff_not_modified": ff_not_modified,
        "ff_last_mod_raw": ff_last_mod,
        "ff_last_mod_ts": round(ff_lmod_ts, 1),
        "ff_version": ff_version,
        "ff_changed_at": ff_changed_at,
        "ff_new_count": ff_new_count,
        "ff_nextweek_available": ff_next_cnt > 0,
        "tv_updated": fmt_hm(tv_ts),
        "hl_updated": fmt_hm(hl_ts),
        "active_window": active_now,
        "next_refresh_sec": 60 if active_now else int(TV_HL_CACHE_TTL),
        "updated_ts": now_t,
    }
    with LOCK:
        NEWS_CACHE["ts"] = now_t
        NEWS_CACHE["data"] = out
    try:
        _atomic_write_text(NEWS_DISK_CACHE, json.dumps(out, ensure_ascii=False))
    except Exception:
        pass
    return out


def compute(symbol: str, dte_key: str, weight_mode: str = "oi") -> dict:
    bundle = load_chain_bundle(symbol, dte_key, force=False)
    tick = fetch_live_tick(bundle["sym"], bundle["under"], bundle["ref"], bundle["base_spot_u"], bundle["base_scale"])
    frame, _, _, _ = compute_frame(bundle, tick, dte_key, weight_mode=weight_mode, include_heatmap=True)
    update_radar_from_frame(frame)
    return frame


def ollama_health() -> dict:
    if IS_CLOUD:
        return {"ollama": False, "cloud": True, "models": []}
    try:
        with urllib.request.urlopen(f"{OLLAMA}/api/tags", timeout=3) as r:
            models = [m["name"] for m in json.loads(r.read().decode()).get("models", [])]
        return {"ollama": True, "cloud": False, "models": models}
    except Exception as e:
        return {"ollama": False, "cloud": False, "models": [], "error": str(e)}


def _deterministic_quant_brief(d: dict, lang: str = "vi") -> str:
    sym = str(d.get("symbol") or "")
    spot = float(d.get("spot") or 0.0)
    ng = float(d.get("net_gex") or 0.0)
    cg = float(d.get("call_gex") or 0.0)
    pg = float(d.get("put_gex") or 0.0)
    cw = float(d.get("call_wall") or 0.0)
    pw = float(d.get("put_wall") or 0.0)
    fl = float(d.get("flip") or 0.0)
    em = float(d.get("em") or 0.0)
    iv = float(d.get("iv") or 0.0)
    gx = d.get("greeks_ext") or {}
    chm = float(gx.get("net_charm") or 0.0) / 1e6
    van = float(gx.get("net_vanna") or 0.0) / 1e6
    mp = gx.get("max_pain")
    pos_gex = (ng >= 0.0) and (not d.get("flip_exists", True) or spot >= fl)
    fp = lambda v: f"{v:,.2f}" if abs(v) < 10000 else f"{v:,.1f}"
    if lang == "en":
        reg = "+GEX (Dealer Long Gamma — mean-reverting, dampened volatility)" if pos_gex else "-GEX (Dealer Short Gamma — trend-amplifying, expanded range)"
        lines = [
            f"- **Regime ({sym} @ {fp(spot)})**: {reg}. Net GEX **{ng/1e9:+.2f}B** (Call +{cg/1e9:.2f}B / Put {pg/1e9:.2f}B).",
            f"- **Core Structural Walls**: Call Wall **{fp(cw)}** ({(cw-spot)/max(spot,1e-6)*100:+.2f}%) caps upside pin; Put Wall **{fp(pw)}** ({(pw-spot)/max(spot,1e-6)*100:+.2f}%) anchors downside support.",
            f"- **Zero Gamma Flip ({fp(fl)})**: Above Flip favors fade-extremes & dip absorption; sustained break below Flip flips dealer hedging into momentum selling.",
            f"- **Expected Move & Pin**: 1D Expected Move **±{fp(em)}** (ATM IV **{iv:.1f}%**)" + (f" · Max Pain **{fp(float(mp))}**." if mp else "."),
            f"- **Charm & Vanna Drift**: Net Charm **{chm:+.1f}M/day** · Net Vanna **{van:+.1f}M/1% IV** — watch time-decay support into close and IV compression/expansion reactions.",
            "- **Desk Caveat**: OI positioning updates EOD while intraday tape/DOM shifts dynamically — confirm wall reactions with live Order Flow & CVD absorption.",
        ]
        return "\n".join(lines)
    reg_vi = "+GEX (Dealer Long Gamma — nén biên độ, ưu tiên hồi về vùng cân bằng)" if pos_gex else "-GEX (Dealer Short Gamma — khuếch đại xu hướng, dễ trượt giá mạnh)"
    lines_vi = [
        f"- **Trạng thái Regime ({sym} @ {fp(spot)})**: {reg_vi}. Net GEX **{ng/1e9:+.2f}B** (Call +{cg/1e9:.2f}B / Put {pg/1e9:.2f}B).",
        f"- **Tường Call / Put Wall**: Call Wall **{fp(cw)}** ({(cw-spot)/max(spot,1e-6)*100:+.2f}%) là kháng cự ghim đỉnh chính; Put Wall **{fp(pw)}** ({(pw-spot)/max(spot,1e-6)*100:+.2f}%) là vùng đỡ chủ chốt.",
        f"- **Mốc chuyển pha Zero Gamma ({fp(fl)})**: Giá giữ trên Flip ưu tiên chiến lược hấp thụ tại biên; phá thủng bền dưới Flip sẽ kích hoạt phòng vệ cùng chiều làm biên độ mở rộng.",
        f"- **Biên độ kỳ vọng & Max Pain**: 1D Expected Move **±{fp(em)}** (ATM IV **{iv:.1f}%**)" + (f" · Max Pain **{fp(float(mp))}**." if mp else "."),
        f"- **Dòng chảy Charm & Vanna**: Net Charm **{chm:+.1f}M/ngày** · Net Vanna **{van:+.1f}M/1% IV** — chú ý lực kéo theo thời gian về cuối phiên và phản ứng khi IV co giãn.",
        "- **Lưu ý rủi ro**: Open Interest cập nhật theo chu kỳ sàn; luôn xác nhận điểm vào tại Wall/Flip bằng lực hấp thụ Order Flow, Tape và CVD thực tế.",
    ]
    return "\n".join(lines_vi)


def ollama_brief(d: dict, model: str = "qwen3:4b", lang: str = "vi") -> str:
    gx = d.get("greeks_ext") or {}
    gx_line = ""
    if gx:
        gx_line = (
            f", Net Charm {float(gx.get('net_charm') or 0)/1e6:+.1f}M/d, "
            f"Net Vanna {float(gx.get('net_vanna') or 0)/1e6:+.1f}M/1%, Max Pain {gx.get('max_pain')}"
        )
    if lang == "en":
        prompt = (
            "You are an institutional options dealer positioning (GEX/Charm/Vanna) desk strategist. "
            "Write a sharp 6-bullet analysis in English covering: regime (+GEX vs -GEX), Call/Put Wall structure, "
            "Zero Gamma flip behavior, hold vs break setups, Charm/Vanna drift context, and key risks/OI caveats.\n"
            f"Symbol {d['symbol']} Spot {d['spot']}, Net GEX {d['net_gex']/1e9:.2f}B "
            f"(Call +{d['call_gex']/1e9:.2f}B / Put {d['put_gex']/1e9:.2f}B), "
            f"Call Wall {d['call_wall']}, Put Wall {d['put_wall']}, Gamma Flip {d['flip']}, "
            f"Expected Move ±{d['em']} (IV {d['iv']}%){gx_line}, heaviest strikes near spot: {d['heavy']}."
        )
    else:
        prompt = (
            "Bạn là chuyên gia bàn giao dịch cấu trúc Gamma/Charm/Vanna (GEX). "
            "Viết nhận định sắc nét bằng tiếng Việt (tối đa 6 gạch đầu dòng ngắn gọn): "
            "regime (+GEX/-GEX), vùng Call/Put Wall, vai trò Zero Gamma Flip, kịch bản giữ/phá, "
            "bối cảnh Charm/Vanna, và rủi ro OI tĩnh.\n"
            f"Mã {d['symbol']} spot {d['spot']}, Net GEX {d['net_gex']/1e9:.2f}B "
            f"(Call +{d['call_gex']/1e9:.2f}B / Put {d['put_gex']/1e9:.2f}B), "
            f"Call Wall {d['call_wall']}, Put Wall {d['put_wall']}, Gamma Flip {d['flip']}, "
            f"Expected move ±{d['em']} (IV {d['iv']}%){gx_line}, strike nặng nhất gần spot: {d['heavy']}."
        )
    body = json.dumps({"model": model, "prompt": prompt, "stream": False, "think": False,
                       "options": {"temperature": 0.3, "num_predict": 680}}).encode()
    req = urllib.request.Request(f"{OLLAMA}/api/generate", data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=180) as r:
        txt = json.loads(r.read().decode()).get("response", "")
    if "</think>" in txt:
        txt = txt.split("</think>", 1)[1]
    elif "<think>" in txt:
        txt = txt.split("<think>", 1)[0]
    return txt.strip()


class LiveHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def handle_error(self, request, client_address):
        _, exc, _ = sys.exc_info()
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError, OSError)):
            return
        super().handle_error(request, client_address)


class LiveHTTPServerV6(LiveHTTPServer):
    address_family = socket.AF_INET6


def _get_index_html_cached() -> tuple[bytes, bytes]:
    p = ROOT / "index.html"
    mt = p.stat().st_mtime_ns
    with LOCK:
        if _HTML_CACHE["mtime"] == mt and _HTML_CACHE["bytes"]:
            return _HTML_CACHE["bytes"], _HTML_CACHE["gz"]  # type: ignore[return-value]
    raw = p.read_bytes()
    gz = gzip.compress(raw, compresslevel=5)
    with LOCK:
        _HTML_CACHE["mtime"] = mt
        _HTML_CACHE["bytes"] = raw
        _HTML_CACHE["gz"] = gz
    return raw, gz


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception:
            pass
        super().setup()

    def _handle_ws(self, sym: str, dte: str, weight: str):
        """Zero-dependency RFC 6455 native WebSocket multiplexed stream (<5ms local, <35ms cloud)."""
        global _WS_SUB_SEQ
        ws_key = (self.headers.get("Sec-WebSocket-Key") or "").strip()
        if not ws_key:
            return self._send(400, b'{"error":"Missing Sec-WebSocket-Key"}')
        accept = base64.b64encode(
            hashlib.sha1((ws_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()
        ).decode("ascii")
        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except Exception:
            pass
        resp = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n"
            "X-Accel-Buffering: no\r\n\r\n"
        ).encode("ascii")
        sock = self.connection
        try:
            sock.sendall(resp)
        except OSError:
            return
        self.close_connection = True

        sym_u = sym.upper().replace("/", "").strip() or "USTEC"
        dte_s = (dte or "all").lower().strip()
        w_s = (weight or "oi").lower().strip()
        fk = f"{sym_u}|{dte_s}|{w_s}"
        sub_q: queue.Queue = queue.Queue(maxsize=96)
        stop_ev = threading.Event()
        sub_state = {"sym": sym_u, "dte": dte_s, "weight": w_s, "fk": fk, "q": sub_q, "gen": 1}
        with _WS_SUB_LOCK:
            _WS_SUB_SEQ += 1
            sub_id = _WS_SUB_SEQ
            _WS_SUBS[sub_id] = sub_state

        def _bootstrap_sub(gen_id: int, s_sym: str, s_dte: str, s_w: str) -> None:
            s_fk = f"{s_sym}|{s_dte}|{s_w}"
            now_b = time.time()
            # 1) Push cached live tick immediately (0ms) before chain even loads!
            with LOCK:
                LIVE_FRAME_LAST_SEEN[s_fk] = now_b
                LIVE_TICK_LAST_SEEN[s_sym] = now_b
                tc0 = LIVE_TICK_CACHE.get(s_sym)
                fc0 = LIVE_FRAME_CACHE.get(s_fk)
                c0 = CACHE.get(s_fk)
                rc0 = RADAR_CACHE.get(s_sym)
                cp_ep0 = CAPITAL_EPIC_MAP.get(s_sym)
                cp_q0 = CAPITAL_QUOTES.get(cp_ep0) if cp_ep0 else None
                yw_q0 = YAHOO_WS_QUOTES.get(s_sym)
            init_sp = 0.0
            init_bid = None
            init_ask = None
            init_feed = s_sym
            init_st = ""
            init_ts = now_b
            if tc0 and tc0.get("tick") and float(tc0["tick"].get("spot") or 0.0) > 0:
                tk_b = tc0["tick"]
                init_sp = float(tk_b["spot"])
                init_bid, init_ask = tk_b.get("bid"), tk_b.get("ask")
                init_feed = str(tk_b.get("feed") or s_sym)
                init_st = str(tk_b.get("state") or "")
                init_ts = float(tk_b.get("ts") or now_b)
            elif cp_q0 and float(cp_q0.get("mid") or 0.0) > 0:
                init_sp = round(float(cp_q0["mid"]), 2)
                init_bid, init_ask = cp_q0.get("bid"), cp_q0.get("ask")
                init_feed = str(cp_q0.get("source") or f"Capital.com {cp_ep0}")
                init_st = "LIVE" if _is_market_open_now(s_sym, now_b)[0] else "CLOSED"
            elif rc0 and float(rc0.get("spot") or 0.0) > 0:
                init_sp = float(rc0["spot"])
                init_feed = f"Quantira {s_sym}"
                init_st = str(rc0.get("market_state") or "")
            elif yw_q0 and float(yw_q0.get("mid") or 0.0) > 0 and _is_market_open_now(s_sym, now_b)[0]:
                init_sp = round(float(yw_q0["mid"]), 2)
                init_bid, init_ask = yw_q0.get("bid"), yw_q0.get("ask")
                init_feed = str(yw_q0.get("source") or f"Yahoo WS {s_sym}")
                init_st = "LIVE"
            if init_sp > 0:
                _ws_q_put(sub_q, ("raw", _ws_server_build_frame(1, json.dumps({
                    "type": "tick",
                    "symbol": s_sym,
                    "spot": init_sp,
                    "bid": init_bid,
                    "ask": init_ask,
                    "spot_dir": "flat",
                    "tick_seq": TICK_SEQ.get(s_sym, 1),
                    "ts": init_ts,
                    "srv_ms": int(now_b * 1000),
                    "feed_label": init_feed,
                    "state": init_st,
                }, separators=(",", ":")))))
            else:
                def _fast_cold_spot(g_id: int, sym_c: str) -> None:
                    try:
                        sp_c = _resolve_authoritative_spot(sym_c, allow_network=True)
                        if sp_c > 0 and sub_state["gen"] == g_id and not stop_ev.is_set():
                            now_c = time.time()
                            _ws_q_put(sub_q, ("raw", _ws_server_build_frame(1, json.dumps({
                                "type": "tick",
                                "symbol": sym_c,
                                "spot": sp_c,
                                "bid": None,
                                "ask": None,
                                "spot_dir": "flat",
                                "tick_seq": TICK_SEQ.get(sym_c, 1),
                                "ts": now_c,
                                "srv_ms": int(now_c * 1000),
                                "feed_label": f"{sym_c} Live",
                                "state": "LIVE" if _is_market_open_now(sym_c, now_c)[0] else "CLOSED",
                            }, separators=(",", ":")))))
                    except Exception:
                        pass
                threading.Thread(target=_fast_cold_spot, args=(gen_id, s_sym), daemon=True).start()
            if sub_state["gen"] != gen_id or stop_ev.is_set():
                return
            # 2) Ensure chain bundle + Frame #1
            try:
                bundle = load_chain_bundle(s_sym, s_dte, force=False)
                if sub_state["gen"] != gen_id or stop_ev.is_set():
                    return
                with LOCK:
                    fc_now = LIVE_FRAME_CACHE.get(s_fk)
                if fc_now:
                    _ws_q_put(sub_q, ("frame", fc_now["ver"], int(fc_now.get("hm_ver") or 1), fc_now["bytes"], fc_now.get("bytes_slim", fc_now["bytes"])))
                elif c0:
                    _cb = json.dumps(c0[1], separators=(",", ":")).encode("utf-8")
                    _ws_q_put(sub_q, ("frame", 0, 1, _cb, _cb))
                else:
                    _tk0 = get_fast_live_tick(bundle["sym"], bundle["under"], bundle["ref"], bundle["base_spot_u"], bundle["base_scale"])
                    _f0, _hm0, _, _ = compute_frame(bundle, _tk0, s_dte, weight_mode=s_w, tick_seq=1, include_heatmap=True)
                    _fb0 = json.dumps(_f0, separators=(",", ":")).encode("utf-8")
                    now_f0 = time.time()
                    with LOCK:
                        CACHE[s_fk] = (now_f0, _f0)
                        if s_w in ("oi", ""):
                            CACHE[f"{s_sym}|{s_dte}"] = (now_f0, _f0)
                        LIVE_FRAME_CACHE[s_fk] = {
                            "ver": 0, "hm_ver": 1, "ts": now_f0, "bytes": _fb0, "bytes_slim": _fb0,
                            "spot": _f0.get("spot"), "bid": _f0.get("bid"), "ask": _f0.get("ask"),
                            "feed_label": _f0.get("feed_label", ""), "contracts": _f0.get("contracts", 0),
                            "chain_age_sec": _f0.get("chain_age_sec", 0),
                        }
                    _ws_q_put(sub_q, ("frame", 0, 1, _fb0, _fb0))
                ensure_frame_builder(s_sym, s_dte, s_w)
            except Exception as e:
                _ws_q_put(sub_q, ("raw", _ws_server_build_frame(1, json.dumps({"type": "err", "symbol": s_sym, "error": str(e)}, separators=(",", ":")))))

        def _desk_worker() -> None:
            last_gen = -1
            last_tape_seq = -1
            last_depth_seq = -1
            last_opt_seq = -1
            last_wl_seq = -1
            last_opt_poll = 0.0
            last_depth_poll = 0.0
            last_tape_poll = 0.0
            last_wl_push = 0.0
            last_corr_push = 0.0
            while not stop_ev.is_set():
                cur_gen = sub_state["gen"]
                s_sym = sub_state["sym"]
                s_fk = sub_state["fk"]
                if cur_gen != last_gen:
                    last_gen = cur_gen
                    last_tape_seq = -1
                    last_depth_seq = -1
                    last_opt_seq = -1
                    last_wl_seq = -1
                    last_opt_poll = 0.0
                    last_depth_poll = 0.0
                    last_tape_poll = 0.0
                t0 = time.time()
                is_cry = s_sym in ("BTC", "ETH")
                spec_d = TRADFI_TV_SPEC.get(s_sym)
                tv_sym_d = spec_d[0] if spec_d else ""
                with LOCK:
                    LIVE_FRAME_LAST_SEEN[s_fk] = t0
                    LIVE_TICK_LAST_SEEN[s_sym] = t0
                    cur_tape_seq = WS_TAPE_SEQ.get(s_sym, 0) if is_cry else TRADFI_TAPE_SEQ.get(tv_sym_d, 0)
                    cur_depth_seq = WS_DEPTH_SEQ.get(s_sym, 0) if is_cry else TRADFI_DEPTH_SEQ.get(tv_sym_d, 0)
                    cur_opt_seq = WS_OPT_SEQ.get(s_sym, 0) if is_cry else 0
                    cur_wl_seq = WS_WL_SEQ
                    ws_bn = bool(WS_STATUS.get("binance"))
                    ws_tf = bool(WS_STATUS.get("tradfi") or WS_STATUS.get("biquote") or WS_STATUS.get("capital") or WS_STATUS.get("ctrader") or WS_STATUS.get("yahoo_ws") or WS_STATUS.get("sina_fut"))
                    ws_bq = bool(WS_STATUS.get("biquote"))
                    ws_db = bool(WS_STATUS.get("deribit"))
                patch: dict[str, object] = {}
                try:
                    if is_cry:
                        if cur_tape_seq != last_tape_seq:
                            patch["tape"] = fetch_orderflow_desk(s_sym)
                            last_tape_seq = cur_tape_seq
                        if cur_depth_seq != last_depth_seq:
                            patch["depth"] = fetch_orderbook_walls(s_sym)
                            last_depth_seq = cur_depth_seq
                        if cur_opt_seq != last_opt_seq:
                            patch["option_flow"] = fetch_option_flow(s_sym)
                            last_opt_seq = cur_opt_seq
                    else:
                        if cur_tape_seq != last_tape_seq or (t0 - last_tape_poll) >= 15.0:
                            patch["tape"] = fetch_orderflow_desk(s_sym)
                            last_tape_seq = cur_tape_seq
                            last_tape_poll = t0
                        if (t0 - last_opt_poll) >= 6.0 or last_opt_seq == -1:
                            patch["option_flow"] = fetch_option_flow(s_sym)
                            last_opt_seq = 0
                            last_opt_poll = t0
                        if cur_depth_seq != last_depth_seq or (t0 - last_depth_poll) >= 5.0:
                            patch["depth"] = fetch_orderbook_walls(s_sym)
                            last_depth_seq = cur_depth_seq
                            last_depth_poll = t0
                    if (cur_wl_seq != last_wl_seq and (t0 - last_wl_push) >= (1.0 if IS_CLOUD else 0.35)) or last_wl_seq == -1:
                        patch["watchlist"] = get_watchlist_snapshot()
                        last_wl_seq = cur_wl_seq
                        last_wl_push = t0
                    if patch and sub_state["gen"] == cur_gen:
                        patch["type"] = "desk"
                        patch["symbol"] = s_sym
                        patch["ts_ms"] = int(time.time() * 1000)
                        patch["ws_binance"] = ws_bn
                        patch["ws_bybit"] = bool(WS_STATUS.get("bybit"))
                        patch["ws_okx"] = bool(WS_STATUS.get("okx"))
                        patch["ws_coinbase"] = bool(WS_STATUS.get("coinbase"))
                        patch["ws_tradfi"] = ws_tf
                        patch["ws_biquote"] = ws_bq
                        patch["ws_deribit"] = ws_db
                        patch["of_venue"] = f"{s_sym}USDT" if is_cry else (tv_sym_d or s_sym)
                        _ws_q_put(sub_q, ("raw", _ws_server_build_frame(1, json.dumps(patch, separators=(",", ":")))))
                    if (t0 - last_corr_push) >= (10.0 if IS_CLOUD else 5.0):
                        last_corr_push = t0
                        with LOCK:
                            c_cached = CORR_CACHE.get("data")
                        if c_cached:
                            c_live = _overlay_live_corr(c_cached)
                            _ws_q_put(sub_q, ("raw", _ws_server_build_frame(1, json.dumps({"type": "corr", **c_live}, separators=(",", ":")))))
                except Exception:
                    pass
                d_el = time.time() - t0
                d_fl = 0.25 if IS_CLOUD else 0.12
                if d_el < d_fl:
                    stop_ev.wait(d_fl - d_el)
                with LOCK:
                    DESK_COND.wait_for(
                        lambda: stop_ev.is_set()
                        or sub_state["gen"] != cur_gen
                        or WS_WL_SEQ != last_wl_seq
                        or (WS_TAPE_SEQ.get(s_sym, 0) if is_cry else TRADFI_TAPE_SEQ.get(tv_sym_d, 0)) != last_tape_seq
                        or (WS_DEPTH_SEQ.get(s_sym, 0) if is_cry else TRADFI_DEPTH_SEQ.get(tv_sym_d, 0)) != last_depth_seq,
                        timeout=0.5,
                    )

        def _reader_worker() -> None:
            buf = bytearray()
            try:
                sock.settimeout(30.0)
                while not stop_ev.is_set():
                    try:
                        fin, op, pl = _ws_recv_frame(sock, buf)
                    except socket.timeout:
                        continue
                    if op == 8:
                        break
                    if op == 9:
                        _ws_q_put(sub_q, ("raw", _ws_server_build_frame(10, pl)))
                        continue
                    if op == 10:
                        continue
                    if op == 1 and fin:
                        try:
                            cmd = json.loads(pl.decode("utf-8", "ignore"))
                        except Exception:
                            continue
                        if isinstance(cmd, dict) and cmd.get("op") == "sub":
                            ns = str(cmd.get("symbol") or "").upper().replace("/", "").strip()
                            nd = str(cmd.get("dte") or sub_state["dte"]).lower().strip()
                            nw = str(cmd.get("weight") or sub_state["weight"]).lower().strip()
                            if ns:
                                with _WS_SUB_LOCK:
                                    sub_state["sym"] = ns
                                    sub_state["dte"] = nd
                                    sub_state["weight"] = nw
                                    sub_state["fk"] = f"{ns}|{nd}|{nw}"
                                    sub_state["gen"] += 1
                                    ng = sub_state["gen"]
                                with LOCK:
                                    DESK_COND.notify_all()
                                threading.Thread(target=_bootstrap_sub, args=(ng, ns, nd, nw), daemon=True).start()
                        elif isinstance(cmd, dict) and cmd.get("op") == "ping":
                            _ws_q_put(sub_q, ("raw", _ws_server_build_frame(1, json.dumps({"type": "pong", "t": cmd.get("t"), "srv_ms": int(time.time() * 1000)}, separators=(",", ":")))))
            except Exception:
                pass
            finally:
                stop_ev.set()
                with LOCK:
                    DESK_COND.notify_all()
                _ws_q_put(sub_q, ("stop",))

        threading.Thread(target=_bootstrap_sub, args=(1, sym_u, dte_s, w_s), daemon=True).start()
        threading.Thread(target=_desk_worker, daemon=True).start()
        threading.Thread(target=_reader_worker, daemon=True).start()

        last_sent_ver = -1
        last_sent_hm_ver = 0
        last_gen_w = 1
        last_ping = time.time()
        try:
            while not stop_ev.is_set():
                try:
                    item = sub_q.get(timeout=15.0)
                except queue.Empty:
                    if time.time() - last_ping >= 20.0:
                        sock.sendall(_ws_server_build_frame(9, b"hb"))
                        last_ping = time.time()
                    continue
                kind = item[0]
                if kind == "stop":
                    break
                if sub_state["gen"] != last_gen_w:
                    last_gen_w = sub_state["gen"]
                    last_sent_ver = -1
                    last_sent_hm_ver = 0
                if kind == "raw":
                    sock.sendall(item[1])
                elif kind == "frame":
                    _, f_ver, f_hm_ver, b_full, b_slim = item
                    need_full = (last_sent_ver < 0) or (f_hm_ver != last_sent_hm_ver)
                    last_sent_ver = f_ver
                    last_sent_hm_ver = f_hm_ver
                    fb = b_full if need_full else b_slim
                    # Wrap pre-serialized JSON object directly as {"type":"frame","data":<fb>} without re-parsing!
                    sock.sendall(_ws_server_build_frame(1, b'{"type":"frame","data":' + fb + b"}"))
                    # Immediately append latest live tick if LIVE_TICK_CACHE moved ahead of frame spot!
                    with LOCK:
                        tc_af = LIVE_TICK_CACHE.get(sub_state["sym"])
                    if tc_af and tc_af.get("tick"):
                        tk_af = tc_af["tick"]
                        _ws_q_put(sub_q, ("raw", _ws_server_build_frame(1, json.dumps({
                            "type": "tick",
                            "symbol": sub_state["sym"],
                            "spot": tk_af["spot"],
                            "bid": tk_af.get("bid"),
                            "ask": tk_af.get("ask"),
                            "spot_dir": "flat",
                            "tick_seq": TICK_SEQ.get(sub_state["sym"], 1),
                            "ts": float(tk_af.get("ts") or time.time()),
                            "srv_ms": int(time.time() * 1000),
                            "feed_label": tk_af.get("feed", ""),
                            "state": tk_af.get("state", ""),
                        }, separators=(",", ":")))))
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            stop_ev.set()
            with _WS_SUB_LOCK:
                _WS_SUBS.pop(sub_id, None)
            with LOCK:
                DESK_COND.notify_all()
            try:
                sock.sendall(_ws_server_build_frame(8, b""))
            except Exception:
                pass

    def _send(self, code: int, body: bytes, ctype: str = "application/json", extra_headers: list[tuple[str, str]] | None = None, pre_gz: bytes | None = None):
        ae = self.headers.get("Accept-Encoding", "")
        use_gz = ("gzip" in ae.lower()) and (len(body) >= 4096)
        payload = (pre_gz if pre_gz is not None else gzip.compress(body, compresslevel=5)) if use_gz else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(payload)))
        if use_gz:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("X-Robots-Tag", "noindex, nofollow, noarchive, nosnippet")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Cache-Control", "private, no-store")
        self.send_header("Connection", "close")
        if extra_headers:
            for hk, hv in extra_headers:
                self.send_header(hk, hv)
        self.end_headers()
        self.wfile.write(payload)
        self.close_connection = True

    def _is_authed(self) -> bool:
        # Public mode enabled: no login/password wall for market data & terminal UI.
        return True

    def _is_local_owner(self) -> bool:
        if os.environ.get("SPACE_ID") or os.environ.get("RENDER") or os.environ.get("CLOUD_PUBLIC") == "1":
            return False
        ip = str((self.client_address or ("", 0))[0] or "")
        if ip not in ("127.0.0.1", "::1", "::ffff:127.0.0.1"):
            return False
        for hdr in ("CF-Connecting-IP", "X-Forwarded-For", "X-Real-IP", "True-Client-IP"):
            if self.headers.get(hdr):
                return False
        return True

    def _session_cookie_header(self, clear: bool = False) -> tuple[str, str]:
        if clear:
            return ("Set-Cookie", f"{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0")
        tok = make_session_token()
        ttl = int(AUTH.get("session_ttl_sec", 315360000))
        return ("Set-Cookie", f"{COOKIE_NAME}={tok}; Path=/; HttpOnly; SameSite=Lax; Max-Age={ttl}")

    def log_message(self, *a):
        pass

    def _handle_stream(self, sym: str, dte: str, weight: str):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-transform")
        self.send_header("Connection", "close")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("X-Robots-Tag", "noindex, nofollow, noarchive, nosnippet")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()

        sym_u = sym.upper().replace("/", "").strip()
        fk = f"{sym_u}|{dte}|{weight}"

        try:
            bundle = load_chain_bundle(sym_u, dte, force=False)
        except Exception as e:
            err_payload = json.dumps({"error": str(e)}).encode("utf-8")
            try:
                self.wfile.write(b"event: err\ndata: " + err_payload + b"\n\n")
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                pass
            return

        now_init = time.time()
        with LOCK:
            LIVE_FRAME_LAST_SEEN[fk] = now_init
            LIVE_TICK_LAST_SEEN[sym_u] = now_init
        # Pre-seed Frame #1 from CACHE if available so SSE clients render immediately (<50ms)!
        with LOCK:
            _fc_exist = fk in LIVE_FRAME_CACHE
            _c_hit = CACHE.get(fk)
        if (not _fc_exist) and _c_hit:
            try:
                _cd = _c_hit[1]
                _cb = json.dumps(_cd, separators=(",", ":")).encode("utf-8")
                with LOCK:
                    LIVE_FRAME_CACHE[fk] = {
                        "ver": 0,
                        "hm_ver": 1,
                        "ts": now_init,
                        "bytes": _cb,
                        "bytes_slim": _cb,
                        "spot": _cd.get("spot"),
                        "bid": _cd.get("bid"),
                        "ask": _cd.get("ask"),
                        "feed_label": _cd.get("feed_label", ""),
                        "contracts": _cd.get("contracts", 0),
                        "chain_age_sec": _cd.get("chain_age_sec", 0),
                    }
            except Exception:
                pass
        elif not _fc_exist:
            # Compute Frame #1 inline (~20-60ms) so SSE delivers the very first frame immediately with zero polling delay!
            try:
                _tk0 = get_fast_live_tick(bundle["sym"], bundle["under"], bundle["ref"], bundle["base_spot_u"], bundle["base_scale"])
                _f0, _hm0, _, _ = compute_frame(bundle, _tk0, dte, weight_mode=weight, tick_seq=1, include_heatmap=True)
                _fb0 = json.dumps(_f0, separators=(",", ":")).encode("utf-8")
                with LOCK:
                    CACHE[fk] = (now_init, _f0)
                    if weight in ("oi", ""):
                        CACHE[f"{sym_u}|{dte}"] = (now_init, _f0)
                    LIVE_FRAME_CACHE[fk] = {
                        "ver": 0,
                        "hm_ver": 1,
                        "ts": now_init,
                        "bytes": _fb0,
                        "bytes_slim": _fb0,
                        "spot": _f0.get("spot"),
                        "bid": _f0.get("bid"),
                        "ask": _f0.get("ask"),
                        "feed_label": _f0.get("feed_label", ""),
                        "contracts": _f0.get("contracts", 0),
                        "chain_age_sec": _f0.get("chain_age_sec", 0),
                    }
            except Exception:
                pass
        ensure_frame_builder(sym_u, dte, weight)

        # Wait briefly for initial complete frame (with heatmap)
        for _ in range(100):
            with LOCK:
                if fk in LIVE_FRAME_CACHE:
                    break
            time.sleep(0.05)

        last_sent_ver = -1
        last_sent_hm_ver = 0
        last_t_seq = -1
        last_spot = None
        tick_seq = 0

        while True:
            t_start = time.time()
            try:
                with LOCK:
                    LIVE_FRAME_LAST_SEEN[fk] = t_start
                    LIVE_TICK_LAST_SEEN[sym_u] = t_start
                    fc = LIVE_FRAME_CACHE.get(fk)
                    tc = LIVE_TICK_CACHE.get(sym_u)
                    cur_t_seq = TICK_SEQ.get(sym_u, 0)
                    b_alive = fk in LIVE_FRAME_BUILDERS
                if not b_alive:
                    ensure_frame_builder(sym_u, dte, weight)
                if not fc:
                    time.sleep(0.05)
                    continue
                last_t_seq = cur_t_seq
                tick_seq += 1
                if fc["ver"] != last_sent_ver:
                    cur_hm_ver = int(fc.get("hm_ver") or 1)
                    need_full = (last_sent_ver < 0) or (cur_hm_ver != last_sent_hm_ver)
                    last_sent_ver = fc["ver"]
                    last_sent_hm_ver = cur_hm_ver
                    last_spot = fc["spot"]
                    frame_bytes = fc["bytes"] if need_full else fc.get("bytes_slim", fc["bytes"])
                    self.wfile.write(b"event: frame\ndata: " + frame_bytes + b"\n\n")
                    tk_af = tc["tick"] if tc else None
                    if tk_af and tk_af.get("spot") is not None and tk_af["spot"] != fc["spot"]:
                        s_dir_af = "up" if tk_af["spot"] > fc["spot"] else "down"
                        last_spot = tk_af["spot"]
                        tiny_af = {
                            "symbol": bundle["sym"],
                            "spot": tk_af["spot"],
                            "bid": tk_af.get("bid"),
                            "ask": tk_af.get("ask"),
                            "spot_dir": s_dir_af,
                            "tick_seq": tick_seq,
                            "ts": tk_af.get("ts") or t_start,
                            "feed_label": tk_af.get("feed") or fc["feed_label"],
                            "contracts": fc["contracts"],
                            "chain_age_sec": fc["chain_age_sec"],
                        }
                        self.wfile.write(b"event: tick\ndata: " + json.dumps(tiny_af, separators=(",", ":")).encode("utf-8") + b"\n\n")
                    self.wfile.flush()
                else:
                    tk = tc["tick"] if tc else None
                    cur_spot = tk["spot"] if tk else fc["spot"]
                    s_dir = "flat"
                    if last_spot is not None:
                        if cur_spot > last_spot:
                            s_dir = "up"
                        elif cur_spot < last_spot:
                            s_dir = "down"
                    last_spot = cur_spot
                    tiny = {
                        "symbol": bundle["sym"],
                        "spot": cur_spot,
                        "bid": tk["bid"] if tk else fc["bid"],
                        "ask": tk["ask"] if tk else fc["ask"],
                        "spot_dir": s_dir,
                        "tick_seq": tick_seq,
                        "ts": tk["ts"] if tk else t_start,
                        "feed_label": tk["feed"] if tk else fc["feed_label"],
                        "contracts": fc["contracts"],
                        "chain_age_sec": fc["chain_age_sec"],
                    }
                    payload = json.dumps(tiny, separators=(",", ":")).encode("utf-8")
                    self.wfile.write(b"event: tick\ndata: " + payload + b"\n\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                return
            except Exception as e:
                err_payload = json.dumps({"error": str(e)}).encode("utf-8")
                try:
                    self.wfile.write(b"event: err\ndata: " + err_payload + b"\n\n")
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                    return
                time.sleep(1.0)
                continue

            elapsed = time.time() - t_start
            min_floor = 0.015 if IS_CLOUD else 0.004
            if elapsed < min_floor:
                time.sleep(min_floor - elapsed)
            with LOCK:
                TICK_COND.wait_for(
                    lambda: TICK_SEQ.get(sym_u, 0) != last_t_seq or (LIVE_FRAME_CACHE.get(fk) or {}).get("ver", -1) != last_sent_ver,
                    timeout=(1.0 if IS_CLOUD else 0.5),
                )

    def _handle_desk_stream(self, sym: str):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-transform")
        self.send_header("Connection", "close")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("X-Robots-Tag", "noindex, nofollow, noarchive, nosnippet")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()

        sym_u = sym.upper().replace("/", "").strip()
        is_cry = sym_u in ("BTC", "ETH")
        spec_d = TRADFI_TV_SPEC.get(sym_u)
        tv_sym_d = spec_d[0] if spec_d else ""
        has_live_tradfi = bool(
            (tv_sym_d and tv_sym_d in TV_LIVE_STREAMS)
            or (sym_u in CAPITAL_EPIC_MAP)
            or (sym_u in BIQUOTE_MAP)
            or (sym_u in CTRADER_SYM_IDS)
            or (sym_u in SINA_FUT_MAP)
            or (sym_u in YAHOO_WS_QUOTES)
        )
        last_tape_seq = -1
        last_depth_seq = -1
        last_opt_seq = -1
        last_wl_seq = -1
        last_d_tseq = -1
        last_wl_push = 0.0
        last_opt_poll = 0.0
        last_depth_poll = 0.0
        last_tradfi_desk_poll = 0.0
        last_beat = 0.0

        while True:
            t0 = time.time()
            try:
                with LOCK:
                    cur_d_tseq = TICK_SEQ.get(sym_u, 0)
                    cur_tape_seq = WS_TAPE_SEQ.get(sym_u, 0) if is_cry else (TRADFI_TAPE_SEQ.get(tv_sym_d, 0) if has_live_tradfi else 0)
                    cur_depth_seq = WS_DEPTH_SEQ.get(sym_u, 0) if is_cry else (TRADFI_DEPTH_SEQ.get(tv_sym_d, 0) if has_live_tradfi else 0)
                    cur_opt_seq = WS_OPT_SEQ.get(sym_u, 0) if is_cry else 0
                    cur_wl_seq = WS_WL_SEQ
                    ws_bn = bool(WS_STATUS.get("binance"))
                    ws_tf = bool(WS_STATUS.get("tradfi") or WS_STATUS.get("biquote") or WS_STATUS.get("capital") or WS_STATUS.get("ctrader") or WS_STATUS.get("yahoo_ws") or WS_STATUS.get("sina_fut"))
                    ws_bq = bool(WS_STATUS.get("biquote"))
                    ws_db = bool(WS_STATUS.get("deribit"))
                last_d_tseq = cur_d_tseq

                patch: dict[str, object] = {}
                if is_cry:
                    if cur_tape_seq != last_tape_seq:
                        patch["tape"] = fetch_orderflow_desk(sym_u)
                        last_tape_seq = cur_tape_seq
                    if cur_depth_seq != last_depth_seq:
                        patch["depth"] = fetch_orderbook_walls(sym_u)
                        last_depth_seq = cur_depth_seq
                    if cur_opt_seq != last_opt_seq:
                        patch["option_flow"] = fetch_option_flow(sym_u)
                        last_opt_seq = cur_opt_seq
                else:
                    # Stagger initial heavy polls on 0.15 vCPU cloud so desk_stream never starves SuperChart candles!
                    did_heavy_init = False
                    if cur_tape_seq != last_tape_seq or (t0 - last_tradfi_desk_poll) >= 15.0:
                        patch["tape"] = fetch_orderflow_desk(sym_u)
                        last_tape_seq = cur_tape_seq
                        last_tradfi_desk_poll = t0
                        did_heavy_init = IS_CLOUD and last_opt_seq == -1
                    if (t0 - last_opt_poll) >= 5.0 or last_opt_seq == -1:
                        patch["option_flow"] = fetch_option_flow(sym_u)
                        last_opt_seq = 0
                        last_opt_poll = t0
                    if not did_heavy_init:
                        if cur_depth_seq != last_depth_seq or (t0 - last_depth_poll) >= 5.0:
                            patch["depth"] = fetch_orderbook_walls(sym_u)
                            last_depth_seq = cur_depth_seq
                            last_depth_poll = t0

                if (cur_wl_seq != last_wl_seq and (t0 - last_wl_push) >= (2.0 if IS_CLOUD else 0.5)) or last_wl_seq == -1:
                    patch["watchlist"] = get_watchlist_snapshot()
                    last_wl_seq = cur_wl_seq
                    last_wl_push = t0

                if patch:
                    patch["symbol"] = sym_u
                    patch["ts_ms"] = int(t0 * 1000)
                    patch["ws_binance"] = ws_bn
                    patch["ws_bybit"] = bool(WS_STATUS.get("bybit"))
                    patch["ws_okx"] = bool(WS_STATUS.get("okx"))
                    patch["ws_coinbase"] = bool(WS_STATUS.get("coinbase"))
                    patch["ws_tradfi"] = ws_tf
                    patch["ws_biquote"] = ws_bq
                    patch["ws_deribit"] = ws_db
                    patch["of_venue"] = f"{sym_u}USDT" if is_cry else (tv_sym_d or sym_u)
                    payload = json.dumps(patch, separators=(",", ":")).encode("utf-8")
                    self.wfile.write(b"event: desk\ndata: " + payload + b"\n\n")
                    self.wfile.flush()
                    last_beat = t0
                elif (t0 - last_beat) >= 0.45:
                    beat = json.dumps({
                        "ts_ms": int(t0 * 1000),
                        "ws_binance": ws_bn,
                        "ws_tradfi": ws_tf,
                        "ws_biquote": ws_bq,
                        "ws_deribit": ws_db,
                        "of_venue": f"{sym_u}USDT" if is_cry else (tv_sym_d or sym_u),
                        "symbol": sym_u,
                    }, separators=(",", ":")).encode("utf-8")
                    self.wfile.write(b"event: beat\ndata: " + beat + b"\n\n")
                    self.wfile.flush()
                    last_beat = t0
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                return
            except Exception:
                time.sleep(0.5)
                continue
            elapsed = time.time() - t0
            desk_floor = 0.05 if IS_CLOUD else 0.015
            if elapsed < desk_floor:
                time.sleep(desk_floor - elapsed)
            with LOCK:
                DESK_COND.wait_for(
                    lambda: TICK_SEQ.get(sym_u, 0) != last_d_tseq or WS_WL_SEQ != last_wl_seq or (WS_TAPE_SEQ.get(sym_u, 0) if is_cry else TRADFI_TAPE_SEQ.get(tv_sym_d, 0)) != last_tape_seq or (WS_DEPTH_SEQ.get(sym_u, 0) if is_cry else TRADFI_DEPTH_SEQ.get(tv_sym_d, 0)) != last_depth_seq,
                    timeout=0.45,
                )

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        if u.path == "/api/login":
            return self._send(200, b'{"ok":true,"public":true}')
        if u.path == "/api/logout":
            return self._send(200, b'{"ok":true}')
        if u.path == "/api/feeds":
            if not self._is_local_owner():
                return self._send(403, b'{"ok":false,"error":"Feed configuration is restricted to localhost owner only"}')
            try:
                length = max(0, int(self.headers.get("Content-Length", "0") or 0))
            except ValueError:
                length = 0
            if length == 0 or length > 8192:
                return self._send(400, b'{"ok":false,"error":"Invalid payload length"}')
            raw = self.rfile.read(length)
            try:
                body = json.loads(raw.decode("utf-8"))
                if not isinstance(body, dict):
                    raise ValueError("not dict")
            except Exception:
                return self._send(400, b'{"ok":false,"error":"Invalid JSON"}')
            disk: dict = {}
            if FEEDS_PATH.exists():
                try:
                    loaded = json.loads(FEEDS_PATH.read_text(encoding="utf-8"))
                    if isinstance(loaded, dict):
                        disk = loaded
                except Exception:
                    disk = {}
            changed = False
            if body.get("clear_oanda"):
                disk["oanda_api_key"] = ""
                disk["oanda_account_id"] = ""
                changed = True
            else:
                if str(body.get("oanda_api_key") or "").strip():
                    disk["oanda_api_key"] = str(body["oanda_api_key"]).strip()
                    changed = True
                if str(body.get("oanda_account_id") or "").strip():
                    disk["oanda_account_id"] = str(body["oanda_account_id"]).strip()
                    changed = True
                if body.get("oanda_env") in ("practice", "live") and disk.get("oanda_env") != body["oanda_env"]:
                    disk["oanda_env"] = body["oanda_env"]
                    changed = True
            if body.get("clear_tradier"):
                disk["tradier_api_key"] = ""
                changed = True
            else:
                if str(body.get("tradier_api_key") or "").strip():
                    disk["tradier_api_key"] = str(body["tradier_api_key"]).strip()
                    changed = True
                if body.get("tradier_env") in ("live", "sandbox") and disk.get("tradier_env") != body["tradier_env"]:
                    disk["tradier_env"] = body["tradier_env"]
                    changed = True
            if body.get("clear_capital"):
                disk["capital_api_key"] = ""
                disk["capital_identifier"] = ""
                disk["capital_password"] = ""
                changed = True
            else:
                if str(body.get("capital_api_key") or "").strip():
                    disk["capital_api_key"] = str(body["capital_api_key"]).strip()
                    changed = True
                if str(body.get("capital_identifier") or "").strip():
                    disk["capital_identifier"] = str(body["capital_identifier"]).strip()
                    changed = True
                if str(body.get("capital_password") or "").strip():
                    disk["capital_password"] = str(body["capital_password"]).strip()
                    changed = True
                if body.get("capital_env") in ("live", "demo") and disk.get("capital_env") != body["capital_env"]:
                    disk["capital_env"] = body["capital_env"]
                    changed = True
            if changed:
                CAPITAL_SESS["ts"] = 0.0
                _atomic_write_text(FEEDS_PATH, json.dumps(disk, indent=2))
                new_feeds = _load_feeds()
                with LOCK:
                    FEEDS.update(new_feeds)
                    CACHE.clear()
                    CANDLE_CACHE.clear()
                    CHAIN_CACHE.clear()
                    LIVE_FRAME_CACHE.clear()
                    LIVE_TICK_CACHE.clear()
                    VP_REFS_CACHE.clear()
                    SKEW_CACHE.clear()
                    EM_STATS_CACHE.clear()
                    OPT_FLOW_CACHE.clear()
                    TAPE_CACHE.clear()
                    RADAR_CACHE.clear()
                    CVD_CACHE.clear()
                    CVD_SUB_CACHE.clear()
                    HIST_CACHE.clear()
                    _BQ_QUOTE_CACHE.clear()
                    _BQ_BARS_CACHE.clear()
                    _SPX_BASIS_CACHE.clear()
                    LAST_VALID_SCALE.clear()
            tests = _test_feeds_live() if body.get("test", True) else {}
            return self._send(200, json.dumps({"ok": True, **_feeds_public_status(), "tests": tests}).encode("utf-8"))
        if u.path == "/api/snapshots":
            if not self._is_authed():
                return self._send(401, b'{"error":"Unauthorized"}')
            q = urllib.parse.parse_qs(u.query)
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"ok":false,"error":"Invalid symbol"}')
            try:
                frame = compute(sym, "0dte", weight_mode="oi")
                snap = record_gex_snapshot(frame, force=True)
                return self._send(200, json.dumps({"ok": True, "taken": snap, **get_gex_snapshots(sym)}).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"ok": False, "error": str(e)}).encode("utf-8"))
        return self._send(404, b'{"error":"not found"}')

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        clean_path = u.path.rstrip("/") or "/"

        if clean_path == "/ws" and "websocket" in (self.headers.get("Upgrade") or "").lower():
            sym_w = (q.get("symbol") or ["USTEC"])[0]
            dte_w = (q.get("dte") or ["all"])[0]
            wt_w = (q.get("weight") or ["oi"])[0]
            return self._handle_ws(sym_w, dte_w, wt_w)

        if clean_path == "/robots.txt":
            return self._send(200, b"User-agent: *\nDisallow: /\n", "text/plain; charset=utf-8")

        if clean_path in ("/favicon.ico", "/logo.svg"):
            p_svg = ROOT / "logo.svg"
            if p_svg.exists():
                return self._send(200, p_svg.read_bytes(), "image/svg+xml; charset=utf-8")
            svg_ic = b'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32"><rect width="32" height="32" rx="7" fill="#f8fafc"/><circle cx="15" cy="15" r="8" fill="none" stroke="#0f172a" stroke-width="2.8"/><path d="M19 19 L25 25" stroke="#059669" stroke-width="2.8" stroke-linecap="round"/></svg>'
            return self._send(200, svg_ic, "image/svg+xml; charset=utf-8")

        if clean_path == "/logo.png":
            p_png = ROOT / "logo.png"
            if p_png.exists():
                return self._send(200, p_png.read_bytes(), "image/png")
            return self._send(404, b"Not found", "text/plain; charset=utf-8")

        if clean_path == "/ctrader/auth":
            if not self._is_local_owner():
                return self._send(403, b"<h2>Forbidden</h2><p>cTrader OAuth setup is restricted to localhost owner only.</p>", "text/html; charset=utf-8")
            cid = str(FEEDS.get("ctrader_client_id") or "").strip()
            if not cid:
                return self._send(400, b"<h2>Quantira Terminal</h2><p>ctrader_client_id not configured yet.</p>", "text/html; charset=utf-8")
            auth_url = (
                "https://openapi.ctrader.com/apps/auth"
                f"?client_id={urllib.parse.quote(cid)}"
                f"&redirect_uri={urllib.parse.quote('http://localhost:8765/ctrader/callback')}"
                "&scope=accounts&product=web"
            )
            self.send_response(302)
            self.send_header("Location", auth_url)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        if clean_path == "/ctrader/callback":
            if not self._is_local_owner():
                return self._send(403, b"<h2>Forbidden</h2><p>cTrader OAuth callback is restricted to localhost owner only.</p>", "text/html; charset=utf-8")
            code = (q.get("code") or [""])[0].strip()
            if not code:
                return self._send(400, b"<h2>Quantira Terminal</h2><p>Missing OAuth code parameter.</p>", "text/html; charset=utf-8")
            cid = str(FEEDS.get("ctrader_client_id") or "").strip()
            csec = str(FEEDS.get("ctrader_client_secret") or "").strip()
            if cid and csec:
                try:
                    tok_url = (
                        "https://openapi.ctrader.com/apps/token?grant_type=authorization_code"
                        f"&code={urllib.parse.quote(code)}"
                        f"&redirect_uri={urllib.parse.quote('http://localhost:8765/ctrader/callback')}"
                        f"&client_id={urllib.parse.quote(cid)}"
                        f"&client_secret={urllib.parse.quote(csec)}"
                    )
                    req = urllib.request.Request(tok_url, headers={"User-Agent": eng.UA, "Accept": "application/json"})
                    with urllib.request.urlopen(req, timeout=10.0) as r:
                        tj = json.loads(r.read().decode("utf-8"))
                    acc_tok = str(tj.get("accessToken") or "").strip()
                    if acc_tok:
                        disk = json.loads(FEEDS_PATH.read_text(encoding="utf-8")) if FEEDS_PATH.exists() else {}
                        disk["ctrader_access_token"] = acc_tok
                        if tj.get("refreshToken"):
                            disk["ctrader_refresh_token"] = str(tj["refreshToken"])
                        FEEDS_PATH.write_text(json.dumps(disk, indent=2), encoding="utf-8")
                        FEEDS.update(_load_feeds())
                        return self._send(200, b"<h2>Quantira Terminal &mdash; cTrader Connected!</h2><p>Access token saved to feeds_config.json. Auto-discovering your cTrader account &amp; streaming Level 2 DOM now. Return to <a href='/'>Quantira Terminal</a>.</p>", "text/html; charset=utf-8")
                    return self._send(502, f"<h2>cTrader Token Exchange Error</h2><pre>{tj}</pre>".encode("utf-8"), "text/html; charset=utf-8")
                except Exception as exc:
                    return self._send(502, f"<h2>cTrader Token Exchange Failed</h2><pre>{exc}</pre>".encode("utf-8"), "text/html; charset=utf-8")
            return self._send(200, b"<h2>Quantira Terminal &mdash; cTrader OAuth Code Received</h2><p>Code captured. Save <code>ctrader_client_id</code> and <code>ctrader_client_secret</code> in <code>feeds_config.json</code> first.</p>", "text/html; charset=utf-8")

        if u.path == "/enter":
            self.send_response(302)
            self.send_header("Location", "/")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        if u.path in ("/", "/index.html"):
            raw_h, gz_h = _get_index_html_cached()
            return self._send(200, raw_h, "text/html; charset=utf-8", pre_gz=gz_h)

        if u.path == "/api/feeds":
            is_loc = self._is_local_owner()
            run_test = is_loc and ((q.get("test") or ["0"])[0] == "1")
            out = {**_feeds_public_status(), "is_local": is_loc}
            if is_loc:
                out["config_file"] = str(FEEDS_PATH)
            if run_test:
                out["tests"] = _test_feeds_live()
            return self._send(200, json.dumps(out).encode("utf-8"))

        if u.path == "/api/ctrader_ticks":
            sym = _clean_symbol((q.get("symbol") or ["XAUUSD"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            q_type = "ASK" if (q.get("type") or ["BID"])[0].upper() == "ASK" else "BID"
            try:
                mins = max(1, min(10080, int((q.get("minutes") or ["15"])[0])))
            except Exception:
                mins = 15
            to_ms = int(time.time() * 1000)
            from_ms = to_ms - mins * 60000
            if not _HEAVY_REQ_SEM.acquire(timeout=12.0 if IS_CLOUD else 20.0):
                return self._send(503, b'{"error":"Server busy, retry"}')
            try:
                out_tk = fetch_ctrader_ticks(sym, from_ms, to_ms, quote_type=q_type)
                return self._send(200, json.dumps(out_tk, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))
            finally:
                _HEAVY_REQ_SEM.release()

        if u.path == "/api/depth":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            if not _HEAVY_REQ_SEM.acquire(timeout=12.0 if IS_CLOUD else 20.0):
                return self._send(503, b'{"error":"Server busy, retry"}')
            try:
                out_d = fetch_orderbook_walls(sym)
                return self._send(200, json.dumps(out_d).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))
            finally:
                _HEAVY_REQ_SEM.release()

        if u.path == "/api/hl_l2":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            try:
                return self._send(200, json.dumps(fetch_hyperliquid_l2(sym)).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))

        if u.path == "/api/futures_metrics":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            try:
                return self._send(200, json.dumps(fetch_futures_metrics(sym)).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))

        if u.path == "/api/snapshots":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            return self._send(200, json.dumps(get_gex_snapshots(sym)).encode("utf-8"))

        if u.path == "/api/watchlist":
            return self._send(200, json.dumps(get_watchlist_snapshot()).encode("utf-8"))

        if u.path == "/api/tape":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            if not _HEAVY_REQ_SEM.acquire(timeout=12.0 if IS_CLOUD else 20.0):
                return self._send(503, b'{"error":"Server busy, retry"}')
            try:
                out_t = fetch_orderflow_desk(sym)
                return self._send(200, json.dumps(out_t, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))
            finally:
                _HEAVY_REQ_SEM.release()

        if u.path == "/api/option_flow":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            try:
                return self._send(200, json.dumps(fetch_option_flow(sym), separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))

        if u.path == "/api/vp_refs":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            if not _HEAVY_REQ_SEM.acquire(timeout=12.0 if IS_CLOUD else 20.0):
                return self._send(503, b'{"error":"Server busy, retry"}')
            try:
                out_v = fetch_vp_refs(sym)
                return self._send(200, json.dumps(out_v, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))
            finally:
                _HEAVY_REQ_SEM.release()

        if u.path == "/api/em_stats":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            try:
                return self._send(200, json.dumps(compute_em_stats(sym)).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))

        if u.path == "/api/health":
            d_lvl = (q.get("diag") or ["0"])[0]
            payload_h = {
                "ok": True,
                "rss_mb": _proc_rss_mb(),
                "oanda_configured": bool(FEEDS.get("oanda_api_key") and FEEDS.get("oanda_account_id")),
                "tradier_configured": bool(FEEDS.get("tradier_api_key")),
                **ollama_health(),
            }
            if d_lvl in ("1", "2"):
                payload_h["diag"] = _proc_mem_diag(deep=(d_lvl == "2"))
            return self._send(200, json.dumps(payload_h).encode())

        if u.path == "/api/radar":
            with LOCK:
                items = [dict(RADAR_CACHE[s]) for s in RADAR_SYMS if s in RADAR_CACHE]
            return self._send(200, json.dumps({
                "items": items,
                "symbols": list(RADAR_SYMS),
                "updated": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            }).encode())

        if u.path == "/api/stream":
            sym = _clean_symbol((q.get("symbol") or ["USTEC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            dte = (q.get("dte") or ["0dte"])[0].lower()
            if dte not in DTE_DAYS:
                dte = "0dte"
            weight = "vol_oi" if (q.get("weight") or ["oi"])[0].lower() in ("vol_oi", "vol", "volume") else "oi"
            return self._handle_stream(sym, dte, weight)

        if u.path == "/api/desk_stream":
            sym = _clean_symbol((q.get("symbol") or ["BTC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            return self._handle_desk_stream(sym)

        if u.path == "/api/candles":
            sym = _clean_symbol((q.get("symbol") or ["USTEC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            tf = (q.get("tf") or ["m5"])[0]
            tail_only = (q.get("tail") or ["0"])[0] == "1"
            fast_first = (q.get("fast") or ["0"])[0] == "1"
            if not _HEAVY_REQ_SEM.acquire(timeout=12.0 if IS_CLOUD else 20.0):
                return self._send(503, b'{"error":"Server busy, retry"}')
            try:
                out = fetch_superchart_candles(sym, tf, tail_only=tail_only, fast_first=fast_first)
                return self._send(200, json.dumps(out, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))
            finally:
                _HEAVY_REQ_SEM.release()

        if u.path == "/api/cvd":
            sym = _clean_symbol((q.get("symbol") or ["USTEC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            tf = (q.get("tf") or ["m5"])[0]
            if not _HEAVY_REQ_SEM.acquire(timeout=12.0 if IS_CLOUD else 20.0):
                return self._send(503, b'{"error":"Server busy, retry"}')
            try:
                out = fetch_cvd_series(sym, tf)
                return self._send(200, json.dumps(out, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))
            finally:
                _HEAVY_REQ_SEM.release()

        if u.path == "/api/corr":
            try:
                out = fetch_corr_snapshot()
                return self._send(200, json.dumps(out, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))

        if u.path == "/api/skew":
            sym = _clean_symbol((q.get("symbol") or ["USTEC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            dte = (q.get("dte") or ["1m"])[0].lower()
            if dte not in DTE_DAYS:
                dte = "1m"
            try:
                out = fetch_skew_data(sym, dte_key=dte)
                return self._send(200, json.dumps(out, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))

        if u.path == "/api/news":
            force = (q.get("force") or ["0"])[0] == "1"
            try:
                out = fetch_forex_factory_news(force=force)
                return self._send(200, json.dumps(out, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}).encode("utf-8"))

        if u.path == "/api/gex":
            sym = _clean_symbol((q.get("symbol") or ["USTEC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            dte = (q.get("dte") or ["0dte"])[0].lower()
            if dte not in DTE_DAYS:
                dte = "0dte"
            weight = "vol_oi" if (q.get("weight") or ["oi"])[0].lower() in ("vol_oi", "vol", "volume") else "oi"
            force = (q.get("force") or ["0"])[0] == "1"
            key = f"{sym}|{dte}|{weight}"
            hit = None
            try:
                with LOCK:
                    hit = CACHE.get(key)
                if (not force) and hit and time.time() - hit[0] < CACHE_TTL:
                    data = hit[1]
                else:
                    if force:
                        load_chain_bundle(sym, dte, force=True)
                    data = compute(sym, dte, weight_mode=weight)
                    with LOCK:
                        CACHE[key] = (time.time(), data)
                        if weight in ("oi", ""):
                            CACHE[f"{sym}|{dte}"] = (time.time(), data)
                return self._send(200, json.dumps(data, separators=(",", ":")).encode("utf-8"))
            except Exception as e:
                if hit and hit[1]:
                    return self._send(200, json.dumps({**hit[1], "stale": True}, separators=(",", ":")).encode("utf-8"))
                return self._send(500, json.dumps({"error": str(e)}).encode())

        if u.path == "/api/ai":
            sym = _clean_symbol((q.get("symbol") or ["USTEC"])[0])
            if not sym:
                return self._send(400, b'{"error":"Invalid symbol"}')
            dte = (q.get("dte") or ["0dte"])[0].lower()
            if dte not in DTE_DAYS:
                dte = "0dte"
            weight = "vol_oi" if (q.get("weight") or ["oi"])[0].lower() in ("vol_oi", "vol", "volume") else "oi"
            model = (q.get("model") or ["qwen3:4b"])[0]
            lang = (q.get("lang") or ["vi"])[0]
            key = f"{sym}|{dte}|{weight}"
            with LOCK:
                hit = CACHE.get(key) or (CACHE.get(f"{sym}|{dte}") if weight in ("oi", "") else None)
            if not hit:
                try:
                    data = compute(sym, dte, weight_mode=weight)
                    with LOCK:
                        CACHE[key] = (time.time(), data)
                        if weight in ("oi", ""):
                            CACHE[f"{sym}|{dte}"] = (time.time(), data)
                except Exception as e:
                    return self._send(500, json.dumps({"error": str(e)}).encode())
            else:
                data = hit[1]
            try:
                if IS_CLOUD:
                    return self._send(200, json.dumps({"text": _deterministic_quant_brief(data, lang=lang), "model": "quant-desk-engine"}).encode("utf-8"))
                return self._send(200, json.dumps({"text": ollama_brief(data, model=model, lang=lang), "model": model}).encode("utf-8"))
            except Exception:
                return self._send(200, json.dumps({"text": _deterministic_quant_brief(data, lang=lang), "model": "quant-desk-engine"}).encode("utf-8"))

        self._send(404, b'{"error":"not found"}')


if __name__ == "__main__":
    print(f"Quantira Terminal (Public Mode · Live SSE Flow + Radar + Planner) running at http://0.0.0.0:{PORT}")
    print(f"Local URL: http://localhost:{PORT}/")
    print(f"Optional keys: OANDA={'ON' if FEEDS['oanda_api_key'] and FEEDS['oanda_account_id'] else 'OFF'}, TRADIER={'ON' if FEEDS['tradier_api_key'] else 'OFF'}, CTRADER={'ON' if FEEDS['ctrader_access_token'] else 'OFF'}")
    start_realtime_ws_hub()
    start_radar_thread()

    def _startup_prewarm():
        time.sleep(2.0 if IS_CLOUD else 0.4)
        warm_syms = ("USTEC", "US500", "XAUUSD") if IS_CLOUD else ("USTEC", "US500", "XAUUSD", "BTC")
        for s_w in warm_syms:
            if IS_CLOUD and s_w in BIQUOTE_MAP:
                try:
                    fetch_biquote_bars(BIQUOTE_MAP[s_w], "m5", 300, fast_only=True)
                except Exception:
                    pass
            if not IS_CLOUD:
                try:
                    load_chain_bundle(s_w, "0dte", force=False)
                except Exception:
                    pass
                try:
                    fetch_superchart_candles(s_w, "m5", tail_only=False, fast_first=False)
                except Exception:
                    pass
            time.sleep(0.8 if IS_CLOUD else 0.1)
        if IS_CLOUD:
            _cloud_trim_mem()

    threading.Thread(target=_startup_prewarm, daemon=True, name="startup-prewarm").start()
    if not IS_CLOUD:
        # Bind IPv6 loopback (::1) alongside IPv4 so Windows `localhost` resolves in ~7ms instead of timing out 2.2s!
        try:
            srv_v6 = LiveHTTPServerV6(("::1", PORT), H)
            threading.Thread(target=srv_v6.serve_forever, daemon=True).start()
            print(f"IPv6 loopback listener enabled at http://[::1]:{PORT} (fast localhost!)")
        except Exception as _e:
            print(f"IPv6 loopback unavailable ({_e}); continuing on IPv4 0.0.0.0:{PORT}")
    LiveHTTPServer(("0.0.0.0", PORT), H).serve_forever()
