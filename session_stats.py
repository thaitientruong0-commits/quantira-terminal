"""Multi-asset real-data Session Stats engine (IB, ORB, Gap Fill, Overnight, CBMOR).

Zero fabricated or hardcoded probabilities: every metric and chart example is
computed strictly from live OHLCV data fetched from Binance Vision / Yahoo Finance.
Pure-Python US Eastern DST rule (no zoneinfo / tzdata dependency).
"""
from __future__ import annotations

import datetime as dt
import json
import math
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any

USER_AGENT = "Mozilla/5.0"
SESSION_STATS_TTL_SEC = 1800.0
SESSION_STATS_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
LOCK = threading.Lock()

_CRYPTO_ALIASES: dict[str, str] = {
    "BTC": "BTC",
    "BTCUSD": "BTC",
    "BTCUSDT": "BTC",
    "ETH": "ETH",
    "ETHUSD": "ETH",
    "ETHUSDT": "ETH",
}

_TRADFI_MAP: dict[str, str] = {
    "USTEC": "NQ=F",
    "NQ": "NQ=F",
    "NAS100": "NQ=F",
    "NDX": "NQ=F",
    "US500": "ES=F",
    "ES": "ES=F",
    "SPX": "ES=F",
    "SPXW": "ES=F",
    "XAUUSD": "GC=F",
    "XAU": "GC=F",
    "GOLD": "GC=F",
    "GC": "GC=F",
    "XAGUSD": "SI=F",
    "XAG": "SI=F",
}

_CBMOR_WINDOWS: list[tuple[str, str, int, int]] = [
    ("00-03", "00–03", 0, 180),
    ("03-07", "03–07", 180, 420),
    ("07-0930", "07–09:30", 420, 540),
    ("0930-10", "09:30–10", 540, 600),
    ("10-11", "10–11", 600, 660),
    ("11-17", "11–17", 660, 961),
]


# ---------------------------------------------------------------------------
# Timezone helpers (pure Python, exact match to server.py._is_us_dst_utc)
# ---------------------------------------------------------------------------

def _is_us_dst_utc(ts_sec: float) -> bool:
    """Exact US Eastern DST rule (2nd Sunday Mar 07:00 UTC to 1st Sunday Nov 06:00 UTC)."""
    d_utc = dt.datetime.fromtimestamp(ts_sec, dt.timezone.utc)
    yr = d_utc.year
    mar1 = dt.datetime(yr, 3, 1, 7, 0, tzinfo=dt.timezone.utc)
    dst_start = mar1 + dt.timedelta(days=(6 - mar1.weekday()) % 7 + 7)
    nov1 = dt.datetime(yr, 11, 1, 6, 0, tzinfo=dt.timezone.utc)
    dst_end = nov1 + dt.timedelta(days=(6 - nov1.weekday()) % 7)
    return dst_start <= d_utc < dst_end


def _ny_dt(ts_sec: float) -> dt.datetime:
    off_h = -4 if _is_us_dst_utc(ts_sec) else -5
    return dt.datetime.fromtimestamp(ts_sec, dt.timezone(dt.timedelta(hours=off_h)))


def _utc_dt(ts_sec: float) -> dt.datetime:
    return dt.datetime.fromtimestamp(ts_sec, dt.timezone.utc)


def _hm_str(minutes: float) -> str:
    m = max(0, min(1439, int(round(minutes))))
    return f"{m // 60:02d}:{m % 60:02d}"


def _short_date(iso: str) -> str:
    # "YYYY-MM-DD" -> "MM/DD"
    return f"{iso[5:7]}/{iso[8:10]}"


# ---------------------------------------------------------------------------
# Numeric helpers
# ---------------------------------------------------------------------------

def _pct(num: int, den: int) -> float:
    if not den or den <= 0:
        return 0.0
    val = round((float(num) / float(den)) * 100.0, 1)
    if not math.isfinite(val):
        return 0.0
    return max(0.0, min(100.0, val))


def _sround(val: float, dec: int = 2) -> float:
    if not math.isfinite(val):
        return 0.0
    return round(float(val), dec)


def _price_dec(price: float) -> int:
    p = abs(price)
    if p <= 0:
        return 2
    if p < 1:
        return 5
    if p < 10:
        return 4
    if p < 100:
        return 3
    return 2


def _percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    k = (len(sorted_vals) - 1) * p
    lo = int(math.floor(k))
    hi = min(len(sorted_vals) - 1, lo + 1)
    frac = k - lo
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * frac


def _median(vals: list[float]) -> float:
    if not vals:
        return 0.0
    return _percentile(sorted(vals), 0.5)


def _finite_pos(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f) or f <= 0:
        return None
    return f


# ---------------------------------------------------------------------------
# Cache management
# ---------------------------------------------------------------------------

def trim_session_stats_cache(cap: int = 3) -> None:
    """Thread-safely evict oldest cached entries when cache size exceeds cap."""
    limit = max(0, int(cap))
    with LOCK:
        while len(SESSION_STATS_CACHE) > limit:
            oldest_key = min(SESSION_STATS_CACHE.items(), key=lambda kv: kv[1][0])[0]
            SESSION_STATS_CACHE.pop(oldest_key, None)


# ---------------------------------------------------------------------------
# HTTP & OHLCV fetchers
# ---------------------------------------------------------------------------

def _http_get_json(url: str, timeout: float = 10.0) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


# Each bar is a tuple: (ts_sec, open, high, low, close)
Bar = tuple[int, float, float, float, float]


def _normalize_bars(raw: list[Bar]) -> list[Bar]:
    by_ts: dict[int, Bar] = {}
    for ts, o, h, l, c in raw:
        if o <= 0 or h <= 0 or l <= 0 or c <= 0:
            continue
        if not (math.isfinite(o) and math.isfinite(h) and math.isfinite(l) and math.isfinite(c)):
            continue
        if h < l:
            h, l = l, h
        by_ts[int(ts)] = (int(ts), o, h, l, c)
    return [by_ts[k] for k in sorted(by_ts.keys())]


def _fetch_yahoo_chart(
    ticker: str,
    interval: str,
    rng: str,
    include_prepost: bool = True,
    timeout: float = 10.0,
) -> list[Bar]:
    enc = urllib.parse.quote(ticker, safe="")
    pp = "true" if include_prepost else "false"
    url = (
        f"https://query2.finance.yahoo.com/v8/finance/chart/{enc}"
        f"?interval={interval}&range={rng}&includePrePost={pp}"
    )
    data = _http_get_json(url, timeout=timeout)
    results = (data.get("chart") or {}).get("result") or []
    if not results:
        return []
    res = results[0]
    ts_list = res.get("timestamp") or []
    quotes = ((res.get("indicators") or {}).get("quote") or [{}])[0]
    opens = quotes.get("open") or []
    highs = quotes.get("high") or []
    lows = quotes.get("low") or []
    closes = quotes.get("close") or []
    n = min(len(ts_list), len(opens), len(highs), len(lows), len(closes))
    out: list[Bar] = []
    for i in range(n):
        ts = ts_list[i]
        o = _finite_pos(opens[i])
        h = _finite_pos(highs[i])
        l = _finite_pos(lows[i])
        c = _finite_pos(closes[i])
        if ts is None or o is None or h is None or l is None or c is None:
            continue
        out.append((int(ts), o, h, l, c))
    return _normalize_bars(out)


def _fetch_binance_klines(
    pair: str,
    interval: str,
    pages: int,
    timeout: float = 10.0,
) -> list[Bar]:
    all_bars: list[Bar] = []
    end_time_ms: int | None = None
    for _ in range(max(1, pages)):
        url = f"https://data-api.binance.vision/api/v3/klines?symbol={pair}&interval={interval}&limit=1000"
        if end_time_ms is not None:
            url += f"&endTime={end_time_ms}"
        rows = _http_get_json(url, timeout=timeout)
        if not isinstance(rows, list) or not rows:
            break
        earliest_ms: int | None = None
        for row in rows:
            if not isinstance(row, list) or len(row) < 5:
                continue
            try:
                open_ms = int(row[0])
            except (TypeError, ValueError):
                continue
            o = _finite_pos(row[1])
            h = _finite_pos(row[2])
            l = _finite_pos(row[3])
            c = _finite_pos(row[4])
            if o is None or h is None or l is None or c is None:
                continue
            all_bars.append((open_ms // 1000, o, h, l, c))
            if earliest_ms is None or open_ms < earliest_ms:
                earliest_ms = open_ms
        if len(rows) < 1000 or earliest_ms is None:
            break
        end_time_ms = earliest_ms - 1
    return _normalize_bars(all_bars)


def _fetch_tf_m5(sym_crypto: str | None, data_sym: str, is_cloud: bool, timeout: float) -> tuple[list[Bar], str]:
    if sym_crypto:
        pair = f"{sym_crypto}USDT"
        pages = 6 if is_cloud else 10
        try:
            bars = _fetch_binance_klines(pair, "5m", pages=pages, timeout=timeout)
            if bars:
                return bars, f"Binance {pair} 5m"
        except Exception:
            pass
        y_sym = f"{sym_crypto}-USD"
        try:
            bars = _fetch_yahoo_chart(y_sym, "5m", "60d", include_prepost=True, timeout=timeout)
            if bars:
                return bars, f"Yahoo {y_sym} 5m (60d)"
        except Exception:
            pass
        return [], f"Binance {pair} 5m (unavailable)"
    try:
        bars = _fetch_yahoo_chart(data_sym, "5m", "60d", include_prepost=True, timeout=timeout)
        if bars:
            return bars, f"Yahoo {data_sym} 5m (60d)"
    except Exception:
        pass
    return [], f"Yahoo {data_sym} 5m (unavailable)"


def _fetch_tf_h1(sym_crypto: str | None, data_sym: str, is_cloud: bool, timeout: float) -> tuple[list[Bar], str]:
    if sym_crypto:
        pair = f"{sym_crypto}USDT"
        pages = 4 if is_cloud else 8
        try:
            bars = _fetch_binance_klines(pair, "1h", pages=pages, timeout=timeout)
            if bars:
                return bars, f"Binance {pair} 1h"
        except Exception:
            pass
        y_sym = f"{sym_crypto}-USD"
        try:
            bars = _fetch_yahoo_chart(y_sym, "60m", "730d", include_prepost=True, timeout=timeout)
            if bars:
                return bars, f"Yahoo {y_sym} 60m (730d)"
        except Exception:
            pass
        return [], f"Binance {pair} 1h (unavailable)"
    try:
        bars = _fetch_yahoo_chart(data_sym, "60m", "730d", include_prepost=True, timeout=timeout)
        if bars:
            return bars, f"Yahoo {data_sym} 60m (730d)"
    except Exception:
        pass
    return [], f"Yahoo {data_sym} 60m (unavailable)"


def _fetch_tf_d1(sym_crypto: str | None, data_sym: str, timeout: float) -> tuple[list[Bar], str]:
    if sym_crypto:
        y_sym = f"{sym_crypto}-USD"
        try:
            bars = _fetch_yahoo_chart(y_sym, "1d", "5y", include_prepost=False, timeout=timeout)
            if bars:
                return bars, f"Yahoo {y_sym} 1d (5y)"
        except Exception:
            pass
        pair = f"{sym_crypto}USDT"
        try:
            bars = _fetch_binance_klines(pair, "1d", pages=2, timeout=timeout)
            if bars:
                return bars, f"Binance {pair} 1d"
        except Exception:
            pass
        return [], f"Yahoo {y_sym} 1d (unavailable)"
    try:
        bars = _fetch_yahoo_chart(data_sym, "1d", "5y", include_prepost=False, timeout=timeout)
        if bars:
            return bars, f"Yahoo {data_sym} 1d (5y)"
    except Exception:
        pass
    return [], f"Yahoo {data_sym} 1d (unavailable)"


# ---------------------------------------------------------------------------
# Indexing helpers
# ---------------------------------------------------------------------------

# Annotated NY bar: (ts, hm, o, h, l, c, hhmm_str)
NyBar = tuple[int, int, float, float, float, float, str]


def _group_by_ny_date(bars: list[Bar]) -> dict[str, list[NyBar]]:
    out: dict[str, list[NyBar]] = {}
    for ts, o, h, l, c in bars:
        d = _ny_dt(ts)
        iso = d.strftime("%Y-%m-%d")
        hm = d.hour * 60 + d.minute
        out.setdefault(iso, []).append((ts, hm, o, h, l, c, d.strftime("%H:%M")))
    return out


def _group_d1(bars: list[Bar], is_crypto: bool) -> list[tuple[str, float, float, float, float]]:
    by_iso: dict[str, tuple[str, float, float, float, float]] = {}
    for ts, o, h, l, c in bars:
        d = _utc_dt(ts) if is_crypto else _ny_dt(ts)
        iso = d.strftime("%Y-%m-%d")
        by_iso[iso] = (iso, o, h, l, c)
    return [by_iso[k] for k in sorted(by_iso.keys())]


def _filter_sessions_days(sessions: list[dict[str, Any]], days: int | None) -> list[dict[str, Any]]:
    if not sessions or days is None:
        return sessions
    max_d = dt.date.fromisoformat(sessions[-1]["iso"])
    cutoff = max_d - dt.timedelta(days=days)
    return [s for s in sessions if dt.date.fromisoformat(s["iso"]) >= cutoff]


def _range_bounds(items: list[dict[str, Any]]) -> tuple[int, str, str]:
    if not items:
        return 0, "", ""
    return len(items), items[0]["iso"], items[-1]["iso"]


def _fmt_bars(bars: list[NyBar], tags: list[str], dec: int, max_bars: int = 90) -> list[list[Any]]:
    out: list[list[Any]] = []
    for i, b in enumerate(bars[:max_bars]):
        out.append([b[6], _sround(b[2], dec), _sround(b[3], dec), _sround(b[4], dec), _sround(b[5], dec), tags[i]])
    return out


# ---------------------------------------------------------------------------
# IB (Initial Balance 30m, 5m bars)
# ---------------------------------------------------------------------------

def _compute_ib(
    m5_by_day: dict[str, list[NyBar]],
    d1_rows: list[tuple[str, float, float, float, float]],
    today_iso: str,
    now_hm: int,
) -> dict[str, Any]:
    d1_dates = [r[0] for r in d1_rows]
    d1_highs = [r[2] for r in d1_rows]
    d1_lows = [r[3] for r in d1_rows]
    import bisect

    sessions: list[dict[str, Any]] = []
    for iso in sorted(m5_by_day.keys()):
        if iso == today_iso and now_hm < 960:
            continue
        rth = [b for b in m5_by_day[iso] if 570 <= b[1] <= 955]
        ib_bars = [b for b in rth if 570 <= b[1] <= 595]
        post = [b for b in rth if 600 <= b[1] <= 955]
        if len(ib_bars) < 6 or len(post) < 36:
            continue
        ib_hi = max(b[3] for b in ib_bars)
        ib_lo = min(b[4] for b in ib_bars)
        ib_rng = ib_hi - ib_lo
        if ib_rng <= 0:
            continue
        ib_mid = (ib_hi + ib_lo) * 0.5
        ib_close = ib_bars[-1][5]
        rth_open = ib_bars[0][2]
        rth_hi = max(b[3] for b in rth)
        rth_lo = min(b[4] for b in rth)
        post_hi = max(b[3] for b in post)
        post_lo = min(b[4] for b in post)

        first_up_idx: int | None = None
        first_dn_idx: int | None = None
        for idx, b in enumerate(post):
            if first_up_idx is None and b[3] > ib_hi:
                first_up_idx = idx
            if first_dn_idx is None and b[4] < ib_lo:
                first_dn_idx = idx

        broke_up = first_up_idx is not None
        broke_dn = first_dn_idx is not None
        if broke_up and broke_dn:
            outcome = "both_sides"
            if first_up_idx < first_dn_idx:
                first_side = "up"
            elif first_dn_idx < first_up_idx:
                first_side = "down"
            else:
                b0 = post[first_up_idx]
                first_side = "up" if abs(b0[2] - ib_hi) <= abs(b0[2] - ib_lo) else "down"
        elif broke_up:
            outcome = "one_side"
            first_side = "up"
        elif broke_dn:
            outcome = "one_side"
            first_side = "down"
        else:
            outcome = "neither"
            first_side = None

        retest_after_morning_up = False
        if first_up_idx is not None and post[first_up_idx][1] < 720:
            for b in post[first_up_idx + 1:]:
                if b[4] <= ib_hi:
                    retest_after_morning_up = True
                    break

        ext_hit = ((post_hi - ib_hi) >= ib_rng) or ((ib_lo - post_lo) >= ib_rng)

        # 13-day prior range midpoint bias
        r13_match: bool | None = None
        if first_side is not None:
            pos = bisect.bisect_left(d1_dates, iso)
            if pos >= 13:
                hi13 = max(d1_highs[pos - 13:pos])
                lo13 = min(d1_lows[pos - 13:pos])
                mid13 = (hi13 + lo13) * 0.5
                if rth_open > mid13:
                    r13_match = (first_side == "up")
                elif rth_open < mid13:
                    r13_match = (first_side == "down")

        sessions.append({
            "iso": iso,
            "ib_hi": ib_hi,
            "ib_lo": ib_lo,
            "ib_mid": ib_mid,
            "ib_rng": ib_rng,
            "ib_close": ib_close,
            "rth_hi": rth_hi,
            "rth_lo": rth_lo,
            "broke_up": broke_up,
            "broke_dn": broke_dn,
            "first_side": first_side,
            "first_up_idx": first_up_idx,
            "first_dn_idx": first_dn_idx,
            "morning_up": (first_up_idx is not None and post[first_up_idx][1] < 720),
            "morning_retest": retest_after_morning_up,
            "ext_hit": ext_hit,
            "r13_match": r13_match,
            "outcome": outcome,
            "rth": rth,
        })

    def _pack_range(items: list[dict[str, Any]]) -> dict[str, Any]:
        n, f_iso, t_iso = _range_bounds(items)
        one_n = sum(1 for s in items if s["outcome"] == "one_side")
        both_n = sum(1 for s in items if s["outcome"] == "both_sides")
        nei_n = sum(1 for s in items if s["outcome"] == "neither")
        return {
            "sessions": n,
            "from": f_iso,
            "to": t_iso,
            "one_side_pct": _pct(one_n, n),
            "one_side_n": one_n,
            "both_sides_pct": _pct(both_n, n),
            "both_sides_n": both_n,
            "neither_pct": _pct(nei_n, n),
            "neither_n": nei_n,
        }

    # Comparison stats
    up_cls = [s for s in sessions if s["ib_close"] > s["ib_mid"]]
    dn_cls = [s for s in sessions if s["ib_close"] < s["ib_mid"]]

    low_brk = [(i, s) for i, s in enumerate(sessions) if s["broke_dn"]]
    low_brk_same = sum(1 for _, s in low_brk if s["broke_up"])
    low_brk_next_elig = [(i, s) for i, s in low_brk if i + 1 < len(sessions)]
    low_brk_next = sum(1 for i, s in low_brk_next_elig if sessions[i + 1]["rth_hi"] > s["ib_hi"])

    hi_brk = [(i, s) for i, s in enumerate(sessions) if s["broke_up"]]
    hi_brk_same = sum(1 for _, s in hi_brk if s["broke_dn"])
    hi_brk_next_elig = [(i, s) for i, s in hi_brk if i + 1 < len(sessions)]
    hi_brk_next = sum(1 for i, s in hi_brk_next_elig if sessions[i + 1]["rth_lo"] < s["ib_lo"])

    # Insights
    med_ib = _median([s["ib_rng"] for s in sessions])
    narrow = [s for s in sessions if s["ib_rng"] < med_ib]
    wide = [s for s in sessions if s["ib_rng"] >= med_ib]
    morn_up = [s for s in sessions if s["morning_up"]]
    r13_items = [s for s in sessions if s["r13_match"] is not None]

    def _build_ib_example(ex_id: str, s: dict[str, Any] | None) -> dict[str, Any] | None:
        if s is None:
            return None
        rth = s["rth"][:78]
        dec = _price_dec(s["ib_hi"])
        ib_end = sum(1 for b in rth if b[1] <= 595)
        tags = ["ib" if b[1] <= 595 else "rth" for b in rth]
        marks: list[dict[str, Any]] = []
        if s["first_up_idx"] is not None:
            idx = ib_end + s["first_up_idx"]
            if idx < len(rth):
                marks.append({
                    "idx": idx,
                    "key": "brk",
                    "price": _sround(s["ib_hi"], dec),
                    "above": True,
                    "time": rth[idx][6],
                })
        if s["first_dn_idx"] is not None:
            idx = ib_end + s["first_dn_idx"]
            if idx < len(rth):
                marks.append({
                    "idx": idx,
                    "key": "brk",
                    "price": _sround(s["ib_lo"], dec),
                    "above": False,
                    "time": rth[idx][6],
                })
        marks.sort(key=lambda m: m["idx"])
        return {
            "id": ex_id,
            "date": s["iso"],
            "interval": "5m",
            "hi": _sround(s["ib_hi"], dec),
            "lo": _sround(s["ib_lo"], dec),
            "range": _sround(s["ib_rng"], dec),
            "bars": _fmt_bars(rth, tags, dec, max_bars=78),
            "zone": {"from": 0, "to": max(0, ib_end - 1), "hi": _sround(s["ib_hi"], dec), "lo": _sround(s["ib_lo"], dec)},
            "levels": [
                {"key": "ibHigh", "price": _sround(s["ib_hi"], dec)},
                {"key": "ibLow", "price": _sround(s["ib_lo"], dec)},
            ],
            "marks": marks,
        }

    ex_up = next((s for s in reversed(sessions) if s["broke_up"] and not s["broke_dn"]), None)
    ex_dn = next((s for s in reversed(sessions) if s["broke_dn"] and not s["broke_up"]), None)
    ex_both = next((s for s in reversed(sessions) if s["broke_up"] and s["broke_dn"]), None)

    n_all, f_all, t_all = _range_bounds(sessions)
    return {
        "sessions": n_all,
        "from": f_all,
        "to": t_all,
        "resolution": "5m",
        "ranges": {
            "1m": _pack_range(_filter_sessions_days(sessions, 30)),
            "all": _pack_range(sessions),
        },
        "last5": [
            {
                "date": _short_date(s["iso"]),
                "iso": s["iso"],
                "outcome": s["outcome"],
                "hit": s["outcome"] == "one_side",
            }
            for s in sessions[-5:]
        ],
        "comparison": {
            "ib_close_upper": {
                "n": len(up_cls),
                "a_pct": _pct(sum(1 for s in up_cls if s["first_side"] == "up"), len(up_cls)),
                "b_pct": _pct(sum(1 for s in up_cls if s["first_side"] == "down"), len(up_cls)),
            },
            "ib_close_lower": {
                "n": len(dn_cls),
                "a_pct": _pct(sum(1 for s in dn_cls if s["first_side"] == "down"), len(dn_cls)),
                "b_pct": _pct(sum(1 for s in dn_cls if s["first_side"] == "up"), len(dn_cls)),
            },
            "ib_low_broken": {
                "n": len(low_brk),
                "a_pct": _pct(low_brk_same, len(low_brk)),
                "b_pct": _pct(low_brk_next, len(low_brk_next_elig)),
            },
            "ib_high_broken": {
                "n": len(hi_brk),
                "a_pct": _pct(hi_brk_same, len(hi_brk)),
                "b_pct": _pct(hi_brk_next, len(hi_brk_next_elig)),
            },
        },
        "insights": {
            "narrow_ext_pct": _pct(sum(1 for s in narrow if s["ext_hit"]), len(narrow)),
            "wide_ext_pct": _pct(sum(1 for s in wide if s["ext_hit"]), len(wide)),
            "narrow_n": len(narrow),
            "wide_n": len(wide),
            "morning_retest_pct": _pct(sum(1 for s in morn_up if s["morning_retest"]), len(morn_up)),
            "morning_retest_n": len(morn_up),
            "range13_match_pct": _pct(sum(1 for s in r13_items if s["r13_match"]), len(r13_items)),
            "range13_n": len(r13_items),
        },
        "examples": {
            "up_only": _build_ib_example("up_only", ex_up),
            "down_only": _build_ib_example("down_only", ex_dn),
            "both_sides": _build_ib_example("both_sides", ex_both),
        },
    }


# ---------------------------------------------------------------------------
# ORB (Opening Range Breakout 15m, 5m bars)
# ---------------------------------------------------------------------------

def _compute_orb(m5_by_day: dict[str, list[NyBar]], today_iso: str, now_hm: int) -> dict[str, Any]:
    sessions: list[dict[str, Any]] = []
    for iso in sorted(m5_by_day.keys()):
        if iso == today_iso and now_hm < 960:
            continue
        rth = [b for b in m5_by_day[iso] if 570 <= b[1] <= 955]
        or_bars = [b for b in rth if 570 <= b[1] <= 580]
        post = [b for b in rth if 585 <= b[1] <= 955]
        if len(or_bars) < 3 or len(post) < 36:
            continue
        or_hi = max(b[3] for b in or_bars)
        or_lo = min(b[4] for b in or_bars)
        if or_hi <= or_lo:
            continue

        outcome = "neither"
        brk_idx: int | None = None
        for idx, b in enumerate(post):
            up = b[3] > or_hi
            dn = b[4] < or_lo
            if up and dn:
                outcome = "up_first" if abs(b[2] - or_hi) <= abs(b[2] - or_lo) else "down_first"
                brk_idx = idx
                break
            if up:
                outcome = "up_first"
                brk_idx = idx
                break
            if dn:
                outcome = "down_first"
                brk_idx = idx
                break

        sessions.append({
            "iso": iso,
            "or_hi": or_hi,
            "or_lo": or_lo,
            "outcome": outcome,
            "brk_idx": brk_idx,
            "rth": rth,
        })

    def _pack_range(items: list[dict[str, Any]]) -> dict[str, Any]:
        n, f_iso, t_iso = _range_bounds(items)
        up_n = sum(1 for s in items if s["outcome"] == "up_first")
        dn_n = sum(1 for s in items if s["outcome"] == "down_first")
        nei_n = sum(1 for s in items if s["outcome"] == "neither")
        return {
            "sessions": n,
            "from": f_iso,
            "to": t_iso,
            "up_first_pct": _pct(up_n, n),
            "up_first_n": up_n,
            "down_first_pct": _pct(dn_n, n),
            "down_first_n": dn_n,
            "neither_pct": _pct(nei_n, n),
            "neither_n": nei_n,
        }

    def _build_orb_example(ex_id: str, s: dict[str, Any] | None) -> dict[str, Any] | None:
        if s is None:
            return None
        rth = s["rth"][:78]
        dec = _price_dec(s["or_hi"])
        or_end = sum(1 for b in rth if b[1] <= 580)
        tags = ["or" if b[1] <= 580 else "rth" for b in rth]
        marks: list[dict[str, Any]] = []
        if s["brk_idx"] is not None:
            idx = or_end + s["brk_idx"]
            if idx < len(rth):
                above = s["outcome"] == "up_first"
                marks.append({
                    "idx": idx,
                    "key": "brk",
                    "price": _sround(s["or_hi"] if above else s["or_lo"], dec),
                    "above": above,
                    "time": rth[idx][6],
                })
        return {
            "id": ex_id,
            "date": s["iso"],
            "interval": "5m",
            "hi": _sround(s["or_hi"], dec),
            "lo": _sround(s["or_lo"], dec),
            "range": _sround(s["or_hi"] - s["or_lo"], dec),
            "bars": _fmt_bars(rth, tags, dec, max_bars=78),
            "zone": {"from": 0, "to": max(0, or_end - 1), "hi": _sround(s["or_hi"], dec), "lo": _sround(s["or_lo"], dec)},
            "levels": [
                {"key": "orHigh", "price": _sround(s["or_hi"], dec)},
                {"key": "orLow", "price": _sround(s["or_lo"], dec)},
            ],
            "marks": marks,
        }

    ex_up = next((s for s in reversed(sessions) if s["outcome"] == "up_first"), None)
    ex_dn = next((s for s in reversed(sessions) if s["outcome"] == "down_first"), None)
    n_all, f_all, t_all = _range_bounds(sessions)
    return {
        "sessions": n_all,
        "from": f_all,
        "to": t_all,
        "resolution": "5m",
        "ranges": {
            "1m": _pack_range(_filter_sessions_days(sessions, 30)),
            "all": _pack_range(sessions),
        },
        "last5": [
            {
                "date": _short_date(s["iso"]),
                "iso": s["iso"],
                "outcome": s["outcome"],
                "hit": s["outcome"] != "neither",
            }
            for s in sessions[-5:]
        ],
        "examples": {
            "up_first": _build_orb_example("up_first", ex_up),
            "down_first": _build_orb_example("down_first", ex_dn),
        },
    }


# ---------------------------------------------------------------------------
# GAP (Daily gap fill, 1d bars + 5m RTH SVG examples)
# ---------------------------------------------------------------------------

def _compute_gap(
    d1_rows: list[tuple[str, float, float, float, float]],
    m5_by_day: dict[str, list[NyBar]],
) -> dict[str, Any]:
    items: list[dict[str, Any]] = []
    for i in range(1, len(d1_rows)):
        _, _, _, _, prev_c = d1_rows[i - 1]
        iso, cur_o, cur_h, cur_l, _ = d1_rows[i]
        if prev_c <= 0:
            continue
        gap_abs = cur_o - prev_c
        rel = abs(gap_abs) / prev_c
        if rel > 0.0001:
            if gap_abs > 0:
                direction = "up"
                filled = cur_l <= prev_c
            else:
                direction = "down"
                filled = cur_h >= prev_c
        else:
            direction = "flat"
            filled = False
        items.append({
            "iso": iso,
            "prev_c": prev_c,
            "open": cur_o,
            "direction": direction,
            "filled": filled,
        })

    def _pack_dir(sub: list[dict[str, Any]], total: int) -> dict[str, Any]:
        dn = len(sub)
        f_n = sum(1 for x in sub if x["filled"])
        u_n = dn - f_n
        return {
            "n": dn,
            "freq_pct": _pct(dn, total),
            "filled_pct": _pct(f_n, dn),
            "filled_n": f_n,
            "unfilled_pct": _pct(u_n, dn),
            "unfilled_n": u_n,
        }

    def _pack_range(sub: list[dict[str, Any]]) -> dict[str, Any]:
        n, f_iso, t_iso = _range_bounds(sub)
        ups = [x for x in sub if x["direction"] == "up"]
        dns = [x for x in sub if x["direction"] == "down"]
        return {
            "sessions": n,
            "from": f_iso,
            "to": t_iso,
            "up": _pack_dir(ups, n),
            "down": _pack_dir(dns, n),
        }

    ups_all = [x for x in items if x["direction"] == "up"]
    dns_all = [x for x in items if x["direction"] == "down"]

    def _find_gap_example(ex_id: str, direction: str, want_filled: bool) -> dict[str, Any] | None:
        candidates = [x for x in reversed(items) if x["direction"] == direction and x["filled"] == want_filled]
        fallback: tuple[dict[str, Any], list[NyBar]] | None = None
        chosen: tuple[dict[str, Any], list[NyBar]] | None = None
        for x in candidates:
            day_bars = m5_by_day.get(x["iso"])
            if not day_bars:
                continue
            rth = [b for b in day_bars if 570 <= b[1] <= 955]
            if len(rth) < 20:
                continue
            if fallback is None:
                fallback = (x, rth)
            # Prefer a 5m RTH session that visually matches the 1d gap outcome
            rth_open = rth[0][2]
            prev_c = x["prev_c"]
            same_dir = (rth_open > prev_c) if direction == "up" else (rth_open < prev_c)
            vis_fill = (
                any(b[4] <= prev_c for b in rth)
                if direction == "up"
                else any(b[3] >= prev_c for b in rth)
            )
            if same_dir and (vis_fill == want_filled):
                chosen = (x, rth)
                break
        pair = chosen or fallback
        if pair is None:
            return None
        x, rth_full = pair
        rth = rth_full[:78]
        prev_c = x["prev_c"]
        rth_open = rth[0][2]
        dec = _price_dec(prev_c)
        marks: list[dict[str, Any]] = []
        if want_filled:
            fill_idx = next(
                (i for i, b in enumerate(rth) if (b[4] <= prev_c if direction == "up" else b[3] >= prev_c)),
                None,
            )
            if fill_idx is not None:
                marks.append({
                    "idx": fill_idx,
                    "key": "fill",
                    "price": _sround(prev_c, dec),
                    "above": direction == "down",
                    "time": rth[fill_idx][6],
                })
        gap_hi = max(prev_c, rth_open)
        gap_lo = min(prev_c, rth_open)
        return {
            "id": ex_id,
            "date": x["iso"],
            "interval": "5m",
            "hi": _sround(gap_hi, dec),
            "lo": _sround(gap_lo, dec),
            "range": _sround(gap_hi - gap_lo, dec),
            "bars": _fmt_bars(rth, ["rth"] * len(rth), dec, max_bars=78),
            "zone": {"from": 0, "to": min(5, len(rth) - 1), "hi": _sround(gap_hi, dec), "lo": _sround(gap_lo, dec)},
            "levels": [
                {"key": "prevClose", "price": _sround(prev_c, dec)},
                {"key": "open", "price": _sround(rth_open, dec)},
            ],
            "marks": marks,
        }

    n_all, f_all, t_all = _range_bounds(items)
    return {
        "sessions": n_all,
        "from": f_all,
        "to": t_all,
        "resolution": "1d",
        "ranges": {
            "3m": _pack_range(_filter_sessions_days(items, 91)),
            "6m": _pack_range(_filter_sessions_days(items, 182)),
            "1y": _pack_range(_filter_sessions_days(items, 365)),
            "3y": _pack_range(_filter_sessions_days(items, 1095)),
            "all": _pack_range(items),
        },
        "last5_up": [
            {"date": _short_date(x["iso"]), "iso": x["iso"], "hit": x["filled"]}
            for x in ups_all[-5:]
        ],
        "last5_down": [
            {"date": _short_date(x["iso"]), "iso": x["iso"], "hit": x["filled"]}
            for x in dns_all[-5:]
        ],
        "examples": {
            "up_filled": _find_gap_example("up_filled", "up", True),
            "up_unfilled": _find_gap_example("up_unfilled", "up", False),
            "down_filled": _find_gap_example("down_filled", "down", True),
            "down_unfilled": _find_gap_example("down_unfilled", "down", False),
        },
    }


# ---------------------------------------------------------------------------
# Overnight High/Low Break (60m stats, 5m preferred SVG examples)
# ---------------------------------------------------------------------------

def _eval_overnight_day(
    iso: str,
    by_day: dict[str, list[NyBar]],
    rth_start_hm: int,
    rth_end_hm: int,
    min_on: int,
    min_rth: int,
) -> dict[str, Any] | None:
    d_obj = dt.date.fromisoformat(iso)
    prev_iso = (d_obj - dt.timedelta(days=1)).isoformat()
    on_prev = [b for b in by_day.get(prev_iso, []) if b[1] >= 1080]  # >= 18:00
    on_cur = [b for b in by_day.get(iso, []) if b[1] < rth_start_hm]
    on_bars = on_prev + on_cur
    rth_bars = [b for b in by_day.get(iso, []) if rth_start_hm <= b[1] <= rth_end_hm]
    if len(on_bars) < min_on or len(rth_bars) < min_rth:
        return None
    on_hi = max(b[3] for b in on_bars)
    on_lo = min(b[4] for b in on_bars)
    if on_hi <= on_lo:
        return None

    outcome = "inside"
    brk_idx: int | None = None
    for idx, b in enumerate(rth_bars):
        up = b[3] > on_hi
        dn = b[4] < on_lo
        if up and dn:
            outcome = "high_first" if abs(b[2] - on_hi) <= abs(b[2] - on_lo) else "low_first"
            brk_idx = idx
            break
        if up:
            outcome = "high_first"
            brk_idx = idx
            break
        if dn:
            outcome = "low_first"
            brk_idx = idx
            break

    return {
        "iso": iso,
        "on_hi": on_hi,
        "on_lo": on_lo,
        "outcome": outcome,
        "brk_idx": brk_idx,
        "on_bars": on_bars,
        "rth_bars": rth_bars,
    }


def _compute_overnight(
    h1_by_day: dict[str, list[NyBar]],
    m5_by_day: dict[str, list[NyBar]],
    today_iso: str,
    now_hm: int,
) -> dict[str, Any]:
    sessions: list[dict[str, Any]] = []
    for iso in sorted(h1_by_day.keys()):
        if iso == today_iso and now_hm < 960:
            continue
        # 60m bars start on the hour: 09:00..15:00 covers 09:00..15:59
        res = _eval_overnight_day(iso, h1_by_day, rth_start_hm=540, rth_end_hm=900, min_on=3, min_rth=4)
        if res is not None:
            sessions.append(res)

    def _pack_range(items: list[dict[str, Any]]) -> dict[str, Any]:
        n, f_iso, t_iso = _range_bounds(items)
        hi_n = sum(1 for s in items if s["outcome"] == "high_first")
        lo_n = sum(1 for s in items if s["outcome"] == "low_first")
        in_n = sum(1 for s in items if s["outcome"] == "inside")
        return {
            "sessions": n,
            "from": f_iso,
            "to": t_iso,
            "high_first_pct": _pct(hi_n, n),
            "high_first_n": hi_n,
            "low_first_pct": _pct(lo_n, n),
            "low_first_n": lo_n,
            "inside_pct": _pct(in_n, n),
            "inside_n": in_n,
        }

    # Build crisp 5m overnight examples first, falling back to 60m
    m5_candidates: dict[str, dict[str, Any]] = {}
    for iso in reversed(sorted(m5_by_day.keys())):
        if iso == today_iso and now_hm < 960:
            continue
        r5 = _eval_overnight_day(iso, m5_by_day, rth_start_hm=570, rth_end_hm=955, min_on=6, min_rth=36)
        if r5 is not None and r5["outcome"] not in m5_candidates:
            m5_candidates[r5["outcome"]] = r5
        if len(m5_candidates) == 3:
            break

    def _build_on_example(ex_id: str) -> dict[str, Any] | None:
        r5 = m5_candidates.get(ex_id)
        if r5 is not None:
            # Show tail of overnight (09:00..09:25 = 6 bars) + RTH (<=78 bars) => <=84 bars
            on_tail = [b for b in r5["on_bars"] if b[1] >= 540][-6:]
            if not on_tail:
                on_tail = r5["on_bars"][-6:]
            rth_slice = r5["rth_bars"][:78]
            combined = on_tail + rth_slice
            tags = ["on"] * len(on_tail) + ["rth"] * len(rth_slice)
            dec = _price_dec(r5["on_hi"])
            marks: list[dict[str, Any]] = []
            if r5["brk_idx"] is not None:
                idx = len(on_tail) + r5["brk_idx"]
                if idx < len(combined):
                    above = r5["outcome"] == "high_first"
                    marks.append({
                        "idx": idx,
                        "key": "brk",
                        "price": _sround(r5["on_hi"] if above else r5["on_lo"], dec),
                        "above": above,
                        "time": combined[idx][6],
                    })
            return {
                "id": ex_id,
                "date": r5["iso"],
                "interval": "5m",
                "hi": _sround(r5["on_hi"], dec),
                "lo": _sround(r5["on_lo"], dec),
                "range": _sround(r5["on_hi"] - r5["on_lo"], dec),
                "bars": _fmt_bars(combined, tags, dec, max_bars=84),
                "zone": {"from": 0, "to": max(0, len(on_tail) - 1), "hi": _sround(r5["on_hi"], dec), "lo": _sround(r5["on_lo"], dec)},
                "levels": [
                    {"key": "onHigh", "price": _sround(r5["on_hi"], dec)},
                    {"key": "onLow", "price": _sround(r5["on_lo"], dec)},
                ],
                "marks": marks,
            }

        s = next((x for x in reversed(sessions) if x["outcome"] == ex_id), None)
        if s is None:
            return None
        on_b = s["on_bars"][-16:]
        rth_b = s["rth_bars"][:8]
        combined = on_b + rth_b
        tags = ["on"] * len(on_b) + ["rth"] * len(rth_b)
        dec = _price_dec(s["on_hi"])
        marks = []
        if s["brk_idx"] is not None:
            idx = len(on_b) + s["brk_idx"]
            if idx < len(combined):
                above = s["outcome"] == "high_first"
                marks.append({
                    "idx": idx,
                    "key": "brk",
                    "price": _sround(s["on_hi"] if above else s["on_lo"], dec),
                    "above": above,
                    "time": combined[idx][6],
                })
        return {
            "id": ex_id,
            "date": s["iso"],
            "interval": "60m",
            "hi": _sround(s["on_hi"], dec),
            "lo": _sround(s["on_lo"], dec),
            "range": _sround(s["on_hi"] - s["on_lo"], dec),
            "bars": _fmt_bars(combined, tags, dec, max_bars=24),
            "zone": {"from": 0, "to": max(0, len(on_b) - 1), "hi": _sround(s["on_hi"], dec), "lo": _sround(s["on_lo"], dec)},
            "levels": [
                {"key": "onHigh", "price": _sround(s["on_hi"], dec)},
                {"key": "onLow", "price": _sround(s["on_lo"], dec)},
            ],
            "marks": marks,
        }

    n_all, f_all, t_all = _range_bounds(sessions)
    return {
        "sessions": n_all,
        "from": f_all,
        "to": t_all,
        "resolution": "60m",
        "ranges": {
            "3m": _pack_range(_filter_sessions_days(sessions, 91)),
            "6m": _pack_range(_filter_sessions_days(sessions, 182)),
            "1y": _pack_range(_filter_sessions_days(sessions, 365)),
            "all": _pack_range(sessions),
        },
        "last5": [
            {
                "date": _short_date(s["iso"]),
                "iso": s["iso"],
                "outcome": s["outcome"],
                "hit": s["outcome"] != "inside",
            }
            for s in sessions[-5:]
        ],
        "examples": {
            "high_first": _build_on_example("high_first"),
            "low_first": _build_on_example("low_first"),
            "inside": _build_on_example("inside"),
        },
    }


# ---------------------------------------------------------------------------
# CBMOR (Midnight Open R-Multiple Study, 60m bars)
# ---------------------------------------------------------------------------

def _compute_cbmor(
    h1_by_day: dict[str, list[NyBar]],
    d1_rows: list[tuple[str, float, float, float, float]],
    today_iso: str,
    now_hm: int,
) -> dict[str, Any]:
    import bisect

    d1_dates = [r[0] for r in d1_rows]
    d1_ranges = [max(0.0, r[2] - r[3]) for r in d1_rows]

    h1_daily_history: list[float] = []
    sessions: list[dict[str, Any]] = []

    for iso in sorted(h1_by_day.keys()):
        day_bars = [b for b in h1_by_day[iso] if 0 <= b[1] <= 960]
        if not day_bars:
            continue
        day_hi = max(b[3] for b in day_bars)
        day_lo = min(b[4] for b in day_bars)
        day_rng = max(0.0, day_hi - day_lo)

        # Require an exact 00:00 NY anchor bar and at least 12 bars reaching >= 15:00
        has_open = day_bars[0][1] == 0
        is_complete = (len(day_bars) >= 12 and day_bars[-1][1] >= 900) and not (iso == today_iso and now_hm < 1020)

        if has_open and is_complete:
            # 1R = rolling 20-day median(0.5 * prior daily range)
            prior_r: list[float] = []
            pos = bisect.bisect_left(d1_dates, iso)
            if pos >= 5:
                prior_r = [0.5 * x for x in d1_ranges[max(0, pos - 20):pos] if x > 0]
            elif len(h1_daily_history) >= 5:
                prior_r = [0.5 * x for x in h1_daily_history[-20:] if x > 0]

            if len(prior_r) >= 5:
                r_unit = _median(prior_r)
                if r_unit > 0:
                    open_px = day_bars[0][2]
                    norm_bars: list[tuple[int, str, float, float, float, float]] = []
                    for b in day_bars:
                        norm_bars.append((
                            b[1],
                            b[6],
                            (b[2] - open_px) / r_unit,
                            (b[3] - open_px) / r_unit,
                            (b[4] - open_px) / r_unit,
                            (b[5] - open_px) / r_unit,
                        ))
                    close_r = norm_bars[-1][5]
                    max_abs_r = max(max(abs(nb[3]), abs(nb[4])) for nb in norm_bars)

                    r1_idx: int | None = None
                    r1_dir = 0
                    r2_idx: int | None = None
                    r2_dir = 0
                    r3_idx: int | None = None
                    r3_dir = 0
                    hod_val = -1e18
                    hod_hm = 0
                    lod_val = 1e18
                    lod_hm = 0

                    for idx, (hm, _, _, rh, rl, _) in enumerate(norm_bars):
                        if rh > hod_val:
                            hod_val = rh
                            hod_hm = hm
                        if rl < lod_val:
                            lod_val = rl
                            lod_hm = hm
                        if r1_idx is None:
                            u1, d1 = rh >= 1.0, rl <= -1.0
                            if u1 and d1:
                                r1_idx, r1_dir = idx, (1 if abs(rh) >= abs(rl) else -1)
                            elif u1:
                                r1_idx, r1_dir = idx, 1
                            elif d1:
                                r1_idx, r1_dir = idx, -1
                        if r2_idx is None:
                            u2, d2 = rh >= 2.0, rl <= -2.0
                            if u2 and d2:
                                r2_idx, r2_dir = idx, (1 if abs(rh) >= abs(rl) else -1)
                            elif u2:
                                r2_idx, r2_dir = idx, 1
                            elif d2:
                                r2_idx, r2_dir = idx, -1
                        if r3_idx is None:
                            u3, d3 = rh >= 3.0, rl <= -3.0
                            if u3 and d3:
                                r3_idx, r3_dir = idx, (1 if abs(rh) >= abs(rl) else -1)
                            elif u3:
                                r3_idx, r3_dir = idx, 1
                            elif d3:
                                r3_idx, r3_dir = idx, -1

                    # Post-R1 outcomes
                    r1_hm = norm_bars[r1_idx][0] if r1_idx is not None else None
                    r1_close_same = False
                    r1_to_r2 = False
                    r1_to_open = False
                    r1_opp_r1 = False
                    r1_r2_vs_open = "neither"
                    r1_open_before_09 = False
                    r1_first_open_idx: int | None = None

                    if r1_idx is not None:
                        d = r1_dir
                        r1_close_same = (d * close_r) > 0.0
                        if (d * norm_bars[r1_idx][3 if d == 1 else 4]) >= 2.0:
                            r1_to_r2 = True
                        for j in range(r1_idx + 1, len(norm_bars)):
                            hm_j, _, _, rh_j, rl_j, rc_j = norm_bars[j]
                            fav_j = rh_j if d == 1 else -rl_j
                            adv_j = rl_j if d == 1 else -rh_j
                            if fav_j >= 2.0:
                                r1_to_r2 = True
                            if adv_j <= 0.0:
                                if not r1_to_open:
                                    r1_first_open_idx = j
                                r1_to_open = True
                                if hm_j < 540:
                                    r1_open_before_09 = True
                            if adv_j <= -1.0:
                                r1_opp_r1 = True
                            if r1_r2_vs_open == "neither":
                                hit_r2_j = fav_j >= 2.0
                                hit_op_j = adv_j <= 0.0
                                if hit_r2_j and hit_op_j:
                                    r1_r2_vs_open = "r2_first" if (d * rc_j) >= 1.0 else "open_first"
                                elif hit_r2_j:
                                    r1_r2_vs_open = "r2_first"
                                elif hit_op_j:
                                    r1_r2_vs_open = "open_first"

                    # Post-R2 outcomes
                    r2_hm = norm_bars[r2_idx][0] if r2_idx is not None else None
                    r2_pull_r1 = False
                    r2_to_open = False
                    r2_to_r3 = False
                    r2_close_beyond = False
                    r2_pull_open_idx: int | None = None
                    if r2_idx is not None:
                        d2 = r2_dir
                        r2_close_beyond = (d2 * close_r) >= 2.0
                        if (d2 * norm_bars[r2_idx][3 if d2 == 1 else 4]) >= 3.0:
                            r2_to_r3 = True
                        for j in range(r2_idx + 1, len(norm_bars)):
                            _, _, _, rh_j, rl_j, _ = norm_bars[j]
                            fav_j = rh_j if d2 == 1 else -rl_j
                            adv_j = rl_j if d2 == 1 else -rh_j
                            if fav_j >= 3.0:
                                r2_to_r3 = True
                            if adv_j <= 1.0:
                                r2_pull_r1 = True
                            if adv_j <= 0.0:
                                if r2_pull_open_idx is None:
                                    r2_pull_open_idx = j
                                r2_to_open = True

                    sessions.append({
                        "iso": iso,
                        "norm_bars": norm_bars,
                        "close_r": close_r,
                        "max_abs_r": max_abs_r,
                        "r1_idx": r1_idx,
                        "r1_dir": r1_dir,
                        "r1_hm": r1_hm,
                        "r1_close_same": r1_close_same,
                        "r1_to_r2": r1_to_r2,
                        "r1_to_open": r1_to_open,
                        "r1_opp_r1": r1_opp_r1,
                        "r1_r2_vs_open": r1_r2_vs_open,
                        "r1_open_before_09": r1_open_before_09,
                        "r1_first_open_idx": r1_first_open_idx,
                        "r2_idx": r2_idx,
                        "r2_dir": r2_dir,
                        "r2_hm": r2_hm,
                        "r2_pull_r1": r2_pull_r1,
                        "r2_to_open": r2_to_open,
                        "r2_to_r3": r2_to_r3,
                        "r2_close_beyond": r2_close_beyond,
                        "r2_pull_open_idx": r2_pull_open_idx,
                        "r3_idx": r3_idx,
                        "hod_hm": hod_hm,
                        "lod_hm": lod_hm,
                    })

        if is_complete and day_rng > 0:
            h1_daily_history.append(day_rng)

    n, f_iso, t_iso = _range_bounds(sessions)
    r1_sess = [s for s in sessions if s["r1_idx"] is not None]
    r2_sess = [s for s in sessions if s["r2_idx"] is not None]
    r3_sess = [s for s in sessions if s["r3_idx"] is not None]

    # Wait decay: P(still returns to Open | touched R1 and untouched after wait W)
    def _wait_decay_pct(wait_min: int) -> float:
        elig = 0
        hits = 0
        for s in r1_sess:
            nb = s["norm_bars"]
            t0 = s["r1_hm"]
            d = s["r1_dir"]
            if t0 is None or t0 + wait_min >= nb[-1][0]:
                continue
            cutoff_hm = t0 + wait_min
            touched_during_wait = False
            touched_after_wait = False
            for j in range(s["r1_idx"] + 1, len(nb)):
                hm_j, _, _, rh_j, rl_j, _ = nb[j]
                adv_j = rl_j if d == 1 else -rh_j
                if hm_j <= cutoff_hm:
                    if adv_j <= 0.0:
                        touched_during_wait = True
                        break
                else:
                    if adv_j <= 0.0:
                        touched_after_wait = True
                        break
            if not touched_during_wait:
                elig += 1
                if touched_after_wait:
                    hits += 1
        return _pct(hits, elig)

    # by_hour buckets
    r1_by_hour: list[dict[str, Any]] = []
    r2_by_hour: list[dict[str, Any]] = []
    for win_key, label, lo_hm, hi_hm in _CBMOR_WINDOWS:
        sub1 = [s for s in r1_sess if lo_hm <= s["r1_hm"] < hi_hm]
        r1_by_hour.append({
            "win": win_key,
            "label": label,
            "n": len(sub1),
            "close_same_pct": _pct(sum(1 for s in sub1 if s["r1_close_same"]), len(sub1)),
            "opp_r1_pct": _pct(sum(1 for s in sub1 if s["r1_opp_r1"]), len(sub1)),
        })
        sub2 = [s for s in r2_sess if lo_hm <= s["r2_hm"] < hi_hm]
        r2_by_hour.append({
            "win": win_key,
            "label": label,
            "n": len(sub2),
            "close_beyond_pct": _pct(sum(1 for s in sub2 if s["r2_close_beyond"]), len(sub2)),
            "pull_r1_pct": _pct(sum(1 for s in sub2 if s["r2_pull_r1"]), len(sub2)),
            "to_open_pct": _pct(sum(1 for s in sub2 if s["r2_to_open"]), len(sub2)),
            "to_r3_pct": _pct(sum(1 for s in sub2 if s["r2_to_r3"]), len(sub2)),
        })

    # Clock medians (60m midpoint = bar_start + 30m)
    r1_mids = sorted([s["r1_hm"] + 30 for s in r1_sess])
    r2_mids = sorted([s["r2_hm"] + 30 for s in r2_sess])
    r1_to_r2_diffs = [
        s["r2_hm"] - s["r1_hm"]
        for s in sessions
        if s["r1_idx"] is not None and s["r2_idx"] is not None and s["r2_hm"] >= s["r1_hm"]
    ]

    # Pre-NY summary (bars starting < 09:00)
    r1_pre = [s for s in r1_sess if s["r1_hm"] < 540]
    reopen_pre = [s for s in r1_pre if s["r1_open_before_09"]]

    # Build unitless R-multiple SVG examples
    def _build_cbmor_example(s: dict[str, Any] | None) -> dict[str, Any] | None:
        if s is None:
            return None
        nb = s["norm_bars"][:24]
        bars_out = [
            [hhmm, _sround(ro, 2), _sround(rh, 2), _sround(rl, 2), _sround(rc, 2), "pre" if hm < 540 else "rth"]
            for hm, hhmm, ro, rh, rl, rc in nb
        ]
        levels = [
            {"key": "+R2", "price": 2.0},
            {"key": "+R1", "price": 1.0},
            {"key": "Open", "price": 0.0},
            {"key": "-R1", "price": -1.0},
            {"key": "-R2", "price": -2.0},
        ]
        if s["max_abs_r"] >= 2.2:
            levels.insert(0, {"key": "+R3", "price": 3.0})
            levels.append({"key": "-R3", "price": -3.0})
        marks: list[dict[str, Any]] = []
        if s["r1_idx"] is not None and s["r1_idx"] < len(nb):
            marks.append({
                "idx": s["r1_idx"],
                "key": "+R1" if s["r1_dir"] == 1 else "-R1",
                "price": float(s["r1_dir"]),
                "above": s["r1_dir"] == 1,
                "time": nb[s["r1_idx"]][1],
            })
        if s["r2_idx"] is not None and s["r2_idx"] < len(nb):
            marks.append({
                "idx": s["r2_idx"],
                "key": "+R2" if s["r2_dir"] == 1 else "-R2",
                "price": float(2 * s["r2_dir"]),
                "above": s["r2_dir"] == 1,
                "time": nb[s["r2_idx"]][1],
            })
        if s["r2_pull_open_idx"] is not None and s["r2_pull_open_idx"] < len(nb):
            marks.append({
                "idx": s["r2_pull_open_idx"],
                "key": "Open",
                "price": 0.0,
                "above": s["r2_dir"] == -1,
                "time": nb[s["r2_pull_open_idx"]][1],
            })
        return {
            "unitless": True,
            "date": s["iso"],
            "interval": "60m",
            "bars": bars_out,
            "zone": {"from": 0, "to": max(0, len(bars_out) - 1), "hi": 1.0, "lo": -1.0},
            "levels": levels,
            "marks": marks,
        }

    ex_r1_ny = next((s for s in reversed(r1_sess) if s["r1_hm"] >= 540), None)
    ex_r1_early = next((s for s in reversed(r1_sess) if s["r1_hm"] < 420), None)
    ex_r2_hold = next((s for s in reversed(r2_sess) if s["r2_close_beyond"]), None)
    if ex_r2_hold is None:
        ex_r2_hold = next((s for s in reversed(r2_sess) if (s["r2_dir"] * s["close_r"]) >= 1.0), None)
    ex_r2_rev = next((s for s in reversed(r2_sess) if s["r2_to_open"]), None)
    if ex_r2_rev is None:
        ex_r2_rev = next((s for s in reversed(r2_sess) if s["r2_pull_r1"] and not s["r2_close_beyond"]), None)

    return {
        "sessions": n,
        "from": f_iso,
        "to": t_iso,
        "resolution": "60m",
        "r_formula": "1R = rolling 20-day median(0.5 × prior daily range) from 00:00 NY Open",
        "hero": {
            "r1_pct": _pct(len(r1_sess), n),
            "r2_pct": _pct(len(r2_sess), n),
            "r3_pct": _pct(len(r3_sess), n),
        },
        "by_hour": {
            "r1_first": r1_by_hour,
            "r2_first": r2_by_hour,
        },
        "cards": {
            "max_excursion": {
                "under_r1_pct": _pct(sum(1 for s in sessions if s["max_abs_r"] < 1.0), n),
                "r1_r2_pct": _pct(sum(1 for s in sessions if 1.0 <= s["max_abs_r"] < 2.0), n),
                "r2_r3_pct": _pct(sum(1 for s in sessions if 2.0 <= s["max_abs_r"] < 3.0), n),
                "over_r3_pct": _pct(sum(1 for s in sessions if s["max_abs_r"] >= 3.0), n),
            },
            "r2_vs_open": {
                "r2_first_pct": _pct(sum(1 for s in r1_sess if s["r1_r2_vs_open"] == "r2_first"), len(r1_sess)),
                "open_first_pct": _pct(sum(1 for s in r1_sess if s["r1_r2_vs_open"] == "open_first"), len(r1_sess)),
                "neither_pct": _pct(sum(1 for s in r1_sess if s["r1_r2_vs_open"] == "neither"), len(r1_sess)),
            },
            "after_r1": {
                "close_same_pct": _pct(sum(1 for s in r1_sess if s["r1_close_same"]), len(r1_sess)),
                "to_r2_pct": _pct(sum(1 for s in r1_sess if s["r1_to_r2"]), len(r1_sess)),
                "to_open_pct": _pct(sum(1 for s in r1_sess if s["r1_to_open"]), len(r1_sess)),
                "opp_r1_pct": _pct(sum(1 for s in r1_sess if s["r1_opp_r1"]), len(r1_sess)),
                "n": len(r1_sess),
            },
            "after_r2": {
                "pull_r1_pct": _pct(sum(1 for s in r2_sess if s["r2_pull_r1"]), len(r2_sess)),
                "to_open_pct": _pct(sum(1 for s in r2_sess if s["r2_to_open"]), len(r2_sess)),
                "to_r3_pct": _pct(sum(1 for s in r2_sess if s["r2_to_r3"]), len(r2_sess)),
                "close_beyond_pct": _pct(sum(1 for s in r2_sess if s["r2_close_beyond"]), len(r2_sess)),
                "n": len(r2_sess),
            },
            "wait_decay": {
                "m60_pct": _wait_decay_pct(60),
                "h2_pct": _wait_decay_pct(120),
                "h4_pct": _wait_decay_pct(240),
            },
            "untouched_by": {
                "t0930_pct": _pct(sum(1 for s in sessions if s["r1_hm"] is None or s["r1_hm"] >= 540), n),
                "t1100_pct": _pct(sum(1 for s in sessions if s["r1_hm"] is None or s["r1_hm"] >= 660), n),
                "t1300_pct": _pct(sum(1 for s in sessions if s["r1_hm"] is None or s["r1_hm"] >= 780), n),
            },
        },
        "clock": {
            "r1_med": _hm_str(_percentile(r1_mids, 0.5)) if r1_mids else "",
            "r1_iqr": f"{_hm_str(_percentile(r1_mids, 0.25))} – {_hm_str(_percentile(r1_mids, 0.75))}" if r1_mids else "",
            "r2_med": _hm_str(_percentile(r2_mids, 0.5)) if r2_mids else "",
            "r2_iqr": f"{_hm_str(_percentile(r2_mids, 0.25))} – {_hm_str(_percentile(r2_mids, 0.75))}" if r2_mids else "",
            "r1_to_r2_med_min": int(round(_median(r1_to_r2_diffs))) if r1_to_r2_diffs else 0,
        },
        "pre_ny": {
            "r1_pre_n": len(r1_pre),
            "r1_pre_open_first_pct": _pct(sum(1 for s in r1_pre if s["r1_r2_vs_open"] == "open_first"), len(r1_pre)),
            "r1_pre_r2_first_pct": _pct(sum(1 for s in r1_pre if s["r1_r2_vs_open"] == "r2_first"), len(r1_pre)),
            "r1_pre_close_same_pct": _pct(sum(1 for s in r1_pre if s["r1_close_same"]), len(r1_pre)),
            "reopen_pre_n": len(reopen_pre),
            "reopen_pre_close_same_pct": _pct(sum(1 for s in reopen_pre if s["r1_close_same"]), len(reopen_pre)),
            "reopen_pre_opp_r1_pct": _pct(sum(1 for s in reopen_pre if s["r1_opp_r1"]), len(reopen_pre)),
            "hod_after11_pct": _pct(sum(1 for s in sessions if s["hod_hm"] >= 660), n),
            "lod_after11_pct": _pct(sum(1 for s in sessions if s["lod_hm"] >= 660), n),
            "hod_pre_pct": _pct(sum(1 for s in sessions if s["hod_hm"] < 540), n),
            "lod_pre_pct": _pct(sum(1 for s in sessions if s["lod_hm"] < 540), n),
        },
        "examples": {
            "r1_ny": _build_cbmor_example(ex_r1_ny),
            "r1_early": _build_cbmor_example(ex_r1_early),
            "r2_hold": _build_cbmor_example(ex_r2_hold),
            "r2_rev": _build_cbmor_example(ex_r2_rev),
        },
    }


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def compute_session_stats(symbol: str, is_cloud: bool = False) -> dict[str, Any]:
    """Fetch real OHLCV data (with 30-min TTL cache) and compute full Session Stats payload."""
    sym_u = (symbol or "NQ").strip().upper()
    now_mono = time.time()
    with LOCK:
        cached = SESSION_STATS_CACHE.get(sym_u)
        if cached is not None and (now_mono - cached[0]) < SESSION_STATS_TTL_SEC:
            return cached[1]

    sym_crypto = _CRYPTO_ALIASES.get(sym_u)
    if sym_crypto:
        data_sym = f"{sym_crypto}-USD"
    else:
        data_sym = _TRADFI_MAP.get(sym_u, sym_u)

    timeout = 8.0 if is_cloud else 10.0
    max_workers = 2 if is_cloud else 3
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        f_m5 = pool.submit(_fetch_tf_m5, sym_crypto, data_sym, is_cloud, timeout)
        f_h1 = pool.submit(_fetch_tf_h1, sym_crypto, data_sym, is_cloud, timeout)
        f_d1 = pool.submit(_fetch_tf_d1, sym_crypto, data_sym, timeout)
        m5_bars, src_m5 = f_m5.result()
        h1_bars, src_h1 = f_h1.result()
        d1_bars, src_d1 = f_d1.result()

    if sym_crypto and src_m5.startswith("Binance"):
        data_sym = f"{sym_crypto}USDT"

    now_utc = dt.datetime.fromtimestamp(now_mono, dt.timezone.utc)
    now_ny = _ny_dt(now_mono)
    today_iso = now_ny.strftime("%Y-%m-%d")
    now_hm = now_ny.hour * 60 + now_ny.minute

    m5_by_day = _group_by_ny_date(m5_bars)
    h1_by_day = _group_by_ny_date(h1_bars)
    d1_rows = _group_d1(d1_bars, is_crypto=bool(sym_crypto))

    payload: dict[str, Any] = {
        "symbol": sym_u,
        "data_symbol": data_sym,
        "sources": {
            "m5": src_m5,
            "h1": src_h1,
            "d1": src_d1,
        },
        "tz": "America/New_York",
        "updated": now_utc.strftime("%H:%M:%S UTC"),
        "generated_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ib": _compute_ib(m5_by_day, d1_rows, today_iso, now_hm),
        "orb": _compute_orb(m5_by_day, today_iso, now_hm),
        "gap": _compute_gap(d1_rows, m5_by_day),
        "overnight": _compute_overnight(h1_by_day, m5_by_day, today_iso, now_hm),
        "cbmor": _compute_cbmor(h1_by_day, d1_rows, today_iso, now_hm),
    }

    with LOCK:
        SESSION_STATS_CACHE[sym_u] = (now_mono, payload)
    trim_session_stats_cache(3)
    return payload
