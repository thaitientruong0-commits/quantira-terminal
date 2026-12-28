"""Real Options-Chain Gamma Exposure (GEX) Engine (Pure Python stdlib).

Supports:
  - XAUUSD (Gold): Fetches real multi-expiration GLD ETF options chain from Yahoo Finance
                   and scales strikes cleanly to XAU/USD spot price.
  - BTC / ETH:     Fetches real-time options chain from Deribit Public API.
  - Any US stock / ETF ticker (SPY, QQQ, NVDA, TSLA, IWM, ...): Yahoo Finance options chain.

Outputs:
  - real_gex_latest.json (structured breakdown, real OI, Greeks, 20 levels, metadata)
  - Exact 1-line manual_csv string ready for gex_20_levels_pro.indie.py
"""
from __future__ import annotations

import argparse
import datetime
import http.cookiejar
import json
import math
import pathlib
import time
import urllib.parse
import urllib.request
from typing import Any

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

LEVEL_KEYS = [
    "CW", "1DMAX", "CR2", "CR1", "CR0",
    "GP1", "KING", "AGS", "PIN", "COMBO",
    "ZG", "VT", "HVL0", "HW", "BL1",
    "GN1", "PS0", "PS1", "1DMIN", "PW",
]

DEFAULT_OUT = pathlib.Path(__file__).resolve().parent / "real_gex_latest.json"


# ---------------------------------------------------------------------------
# Black-Scholes-Merton Greeks (exact analytical formulas)
# ---------------------------------------------------------------------------

def norm_pdf(x: float) -> float:
    x = max(-8.0, min(8.0, x))
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def bsm_greeks(
    spot: float,
    strike: float,
    t_years: float,
    sigma: float,
    r: float = 0.045,
) -> dict[str, float]:
    s = max(spot, 1e-6)
    k = max(strike, 1e-6)
    t = max(t_years, 1e-4)
    sig = max(0.03, min(sigma, 4.0))
    sqrt_t = math.sqrt(t)
    sig_rt = sig * sqrt_t
    d1 = (math.log(s / k) + (r + 0.5 * sig * sig) * t) / sig_rt
    d2 = d1 - sig_rt
    pdf = norm_pdf(d1)
    gamma = pdf / (s * sig_rt)
    delta_c = norm_cdf(d1)
    vega_raw = s * pdf * sqrt_t
    vanna = -pdf * d2 / sig
    charm_day = (-pdf * (2.0 * r * t - d2 * sig_rt) / (2.0 * t * sig_rt)) / 365.0
    vomma = vega_raw * d1 * d2 / sig
    speed = -(gamma / s) * (d1 / sig_rt + 1.0)
    zomma = gamma * (d1 * d2 - 1.0) / sig
    color_day = (-(gamma / (2.0 * t)) * (1.0 + (2.0 * r * t - d2 * sig_rt) * d1 / sig_rt)) / 365.0
    return {
        "delta_c": delta_c,
        "gamma": gamma,
        "vega_1pct": vega_raw * 0.01,
        "vanna": vanna,
        "charm_day": charm_day,
        "vomma": vomma,
        "speed": speed,
        "zomma": zomma,
        "color_day": color_day,
    }


# ---------------------------------------------------------------------------
# Yahoo Finance Session + Options Chain Fetcher
# ---------------------------------------------------------------------------

def make_yahoo_session() -> tuple[urllib.request.OpenerDirector, str]:
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    opener.addheaders = [("User-Agent", UA)]
    try:
        opener.open("https://fc.yahoo.com", timeout=8).read()
    except Exception:
        pass
    crumb = opener.open("https://query2.finance.yahoo.com/v1/test/getcrumb", timeout=10).read().decode("utf-8").strip()
    if not crumb:
        raise RuntimeError("Failed to obtain Yahoo Finance crumb.")
    return opener, crumb


def fetch_json(url: str, opener: urllib.request.OpenerDirector | None = None, timeout: int = 12) -> Any:
    if opener is not None:
        raw = opener.open(url, timeout=timeout).read().decode("utf-8")
    else:
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
    return json.loads(raw)


def fetch_live_price_yahoo(ticker: str, opener: urllib.request.OpenerDirector) -> float:
    url = f"https://query2.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(ticker)}?interval=1m&range=1d"
    data = fetch_json(url, opener=opener, timeout=10)
    meta = data["chart"]["result"][0]["meta"]
    return float(meta.get("regularMarketPrice") or meta.get("previousClose"))


def fetch_live_price_binance(symbol: str) -> float:
    data = fetch_json(f"https://api.binance.com/api/v3/ticker/price?symbol={symbol}", timeout=8)
    return float(data["price"])


def fetch_live_spot(asset: str) -> float:
    a = asset.upper()
    if a in ("XAUUSD", "XAU/USD", "GOLD"):
        # Prefer GC=F (gold futures) or PAXGUSDT as real-time proxy when --spot omitted
        try:
            opener, _ = make_yahoo_session()
            return fetch_live_price_yahoo("GC=F", opener)
        except Exception:
            return fetch_live_price_binance("PAXGUSDT")
    if a in ("BTC", "BTCUSD", "BTCUSDT"):
        return fetch_live_price_binance("BTCUSDT")
    if a in ("ETH", "ETHUSD", "ETHUSDT"):
        return fetch_live_price_binance("ETHUSDT")
    opener, _ = make_yahoo_session()
    return fetch_live_price_yahoo(a, opener)


def fetch_yahoo_contracts(ticker: str, max_expirations: int = 6) -> tuple[float, list[dict[str, Any]], int]:
    opener, crumb = make_yahoo_session()
    base_url = f"https://query2.finance.yahoo.com/v7/finance/options/{urllib.parse.quote(ticker)}?crumb={urllib.parse.quote(crumb)}"
    first = fetch_json(base_url, opener=opener, timeout=12)
    res0 = first["optionChain"]["result"][0]
    spot = float(res0["quote"]["regularMarketPrice"])
    all_exps = list(res0.get("expirationDates", []))
    now_ts = time.time()
    selected_exps = [int(e) for e in all_exps if e >= now_ts - 3600][:max_expirations]
    if not selected_exps:
        selected_exps = [int(e) for e in all_exps[:max_expirations]]

    contracts: list[dict[str, Any]] = []
    # Process first response if it matches selected_exps[0]
    def ingest_chain(opt_block: dict[str, Any], exp_ts: int) -> None:
        t_years = max((exp_ts - now_ts) / (365.0 * 86400.0), 1.0 / (365.0 * 24.0))
        dte_days = max((exp_ts - now_ts) / 86400.0, 1.0 / 24.0)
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
                # Filter out deep illiquid noise far outside +-35% of spot
                if strike < spot * 0.65 or strike > spot * 1.35:
                    continue
                contracts.append({
                    "strike": strike,
                    "side": "C" if sgn > 0 else "P",
                    "sgn": sgn,
                    "oi": oi,
                    "volume": vol,
                    "iv": iv,
                    "t_years": t_years,
                    "dte_days": dte_days,
                    "exp_ts": exp_ts,
                    "contract_mult": 100.0,
                })

    loaded_exps = 0
    if res0.get("options"):
        first_exp = int(res0["options"][0].get("expirationDate", selected_exps[0]))
        ingest_chain(res0["options"][0], first_exp)
        loaded_exps += 1
        remaining = [e for e in selected_exps if e != first_exp]
    else:
        remaining = selected_exps

    for exp_ts in remaining[: max(0, max_expirations - loaded_exps)]:
        try:
            url_e = f"{base_url}&date={exp_ts}"
            d_e = fetch_json(url_e, opener=opener, timeout=12)
            r_e = d_e["optionChain"]["result"][0]
            if r_e.get("options"):
                ingest_chain(r_e["options"][0], exp_ts)
                loaded_exps += 1
        except Exception:
            continue

    return spot, contracts, loaded_exps


def fetch_deribit_contracts(currency: str) -> tuple[float, list[dict[str, Any]], int]:
    cur = currency.upper()
    url = f"https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency={cur}&kind=option"
    data = fetch_json(url, timeout=15)
    rows = data.get("result", [])
    if not rows:
        raise RuntimeError(f"Empty Deribit option chain for {cur}")
    spot = 0.0
    nearest_dte = 1e9
    contracts: list[dict[str, Any]] = []
    exps_seen: set[str] = set()
    now = datetime.datetime.now(datetime.timezone.utc)
    month_map = {
        "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
        "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
    }
    for row in rows:
        up = float(row.get("underlying_price") or 0.0)
        oi = float(row.get("open_interest") or 0.0)
        vol = float(row.get("volume") or 0.0)
        iv_pct = float(row.get("mark_iv") or 0.0)
        name = str(row.get("instrument_name") or "")
        parts = name.split("-")
        if len(parts) != 4:
            continue
        exp_str, strike_s, cp = parts[1], parts[2], parts[3]
        try:
            strike = float(strike_s)
            day = int(exp_str[:-5])
            mon = month_map[exp_str[-5:-2].upper()]
            yr = 2000 + int(exp_str[-2:])
            exp_dt = datetime.datetime(yr, mon, day, 8, 0, tzinfo=datetime.timezone.utc)
        except Exception:
            continue
        dte_days = (exp_dt - now).total_seconds() / 86400.0
        if dte_days <= 0.0 or dte_days > 90.0:
            continue
        if up > 0.0 and dte_days < nearest_dte:
            nearest_dte = dte_days
            spot = up
        iv = iv_pct / 100.0
        if strike <= 0.0 or (oi <= 0.0 and vol <= 0.0) or iv <= 0.02 or iv > 4.0:
            continue
        if spot > 0.0 and (strike < spot * 0.60 or strike > spot * 1.40):
            continue
        sgn = 1.0 if cp.upper() == "C" else -1.0
        exps_seen.add(exp_str)
        contracts.append({
            "strike": strike,
            "side": cp.upper(),
            "sgn": sgn,
            "oi": oi,
            "volume": vol,
            "iv": iv,
            "t_years": max(dte_days / 365.0, 1.0 / (365.0 * 24.0)),
            "dte_days": dte_days,
            "exp_ts": int(exp_dt.timestamp()),
            "contract_mult": 1.0,  # Deribit BTC/ETH options are 1 coin per contract
        })
    if spot <= 0.0:
        raise RuntimeError(f"Could not determine Deribit spot price for {cur}")
    return spot, contracts, len(exps_seen)


# ---------------------------------------------------------------------------
# Compute Exact 20 Structural GEX Levels & Aggregate Greeks
# ---------------------------------------------------------------------------

def aggregate_net_gex_at_spot(contracts: list[dict[str, Any]], test_spot: float) -> float:
    total = 0.0
    for c in contracts:
        g = bsm_greeks(test_spot, c["strike"], c["t_years"], c["iv"])["gamma"]
        total += g * c["oi"] * c["contract_mult"] * test_spot * test_spot * 0.01 * c["sgn"]
    return total


def compute_real_gex_profile(
    asset: str,
    target_spot_override: float | None = None,
    max_expirations: int = 6,
) -> dict[str, Any]:
    a = asset.upper()
    source_name = ""
    underlying_ticker = ""
    if a in ("XAUUSD", "XAU/USD", "GOLD"):
        underlying_ticker = "GLD"
        source_name = "Yahoo Finance Real GLD Options Chain -> Scaled to XAU/USD"
        opt_spot, contracts, n_exps = fetch_yahoo_contracts("GLD", max_expirations=max_expirations)
        if target_spot_override and target_spot_override > 0.0:
            target_spot = target_spot_override
            spot_basis_note = "User/Chart XAU/USD spot"
        else:
            try:
                opener, _ = make_yahoo_session()
                target_spot = fetch_live_price_yahoo("GC=F", opener)
                spot_basis_note = "Live Yahoo GC=F Gold Futures"
            except Exception:
                target_spot = fetch_live_price_binance("PAXGUSDT")
                spot_basis_note = "Live Binance PAXGUSDT Gold Proxy"
    elif a in ("USTEC", "NAS100", "NQ", "NDX"):
        underlying_ticker = "QQQ"
        source_name = "Yahoo Finance Real QQQ Options Chain -> Scaled to USTEC"
        opt_spot, contracts, n_exps = fetch_yahoo_contracts("QQQ", max_expirations=max_expirations)
        if target_spot_override and target_spot_override > 0.0:
            target_spot = target_spot_override
            spot_basis_note = "User/Chart USTEC spot"
        else:
            try:
                opener, _ = make_yahoo_session()
                target_spot = fetch_live_price_yahoo("NQ=F", opener)
                spot_basis_note = "Live Yahoo NQ=F Nasdaq-100 Futures"
            except Exception:
                target_spot = opt_spot * 41.2
                spot_basis_note = "QQQ * 41.2 fallback proxy"
    elif a in ("BTC", "BTCUSD", "BTCUSDT"):
        underlying_ticker = "BTC"
        source_name = "Deribit Real-Time BTC Options Chain"
        opt_spot, contracts, n_exps = fetch_deribit_contracts("BTC")
        target_spot = target_spot_override if (target_spot_override and target_spot_override > 0.0) else opt_spot
        spot_basis_note = "Deribit BTC underlying"
    elif a in ("ETH", "ETHUSD", "ETHUSDT"):
        underlying_ticker = "ETH"
        source_name = "Deribit Real-Time ETH Options Chain"
        opt_spot, contracts, n_exps = fetch_deribit_contracts("ETH")
        target_spot = target_spot_override if (target_spot_override and target_spot_override > 0.0) else opt_spot
        spot_basis_note = "Deribit ETH underlying"
    else:
        underlying_ticker = a
        source_name = f"Yahoo Finance Real {a} Options Chain"
        opt_spot, contracts, n_exps = fetch_yahoo_contracts(a, max_expirations=max_expirations)
        target_spot = target_spot_override if (target_spot_override and target_spot_override > 0.0) else opt_spot
        spot_basis_note = f"{a} regularMarketPrice"

    if not contracts:
        raise RuntimeError(f"No valid options contracts retrieved for {underlying_ticker}")

    scale = target_spot / opt_spot
    min_exp_ts = min(c["exp_ts"] for c in contracts)
    front_contracts = [c for c in contracts if c["exp_ts"] == min_exp_ts]

    # Per-strike aggregation (all expirations + front-expiry 0DTE/nearest)
    call_gex_by_k: dict[float, float] = {}
    put_gex_by_k: dict[float, float] = {}
    net_gex_by_k: dict[float, float] = {}
    abs_gex_by_k: dict[float, float] = {}
    vex_by_k: dict[float, float] = {}
    front_call_by_k: dict[float, float] = {}
    front_put_by_k: dict[float, float] = {}

    total_call_oi = 0.0
    total_put_oi = 0.0
    total_call_gex = 0.0
    total_put_gex = 0.0
    total_dex = 0.0
    total_vex = 0.0
    total_cex = 0.0
    total_vomma = 0.0
    total_speed = 0.0
    total_zomma = 0.0
    total_color = 0.0
    atm_ivs: list[tuple[float, float]] = []

    for c in contracts:
        k = c["strike"]
        oi = c["oi"]
        sgn = c["sgn"]
        mult = c["contract_mult"]
        gks = bsm_greeks(opt_spot, k, c["t_years"], c["iv"])
        dollar_gex = gks["gamma"] * oi * mult * opt_spot * opt_spot * 0.01 * sgn
        eff_delta = gks["delta_c"] if sgn > 0 else (gks["delta_c"] - 1.0)
        dex_i = eff_delta * oi * mult * opt_spot
        vex_i = gks["vanna"] * oi * mult * opt_spot * 0.01 * sgn
        cex_i = gks["charm_day"] * oi * mult * opt_spot * sgn

        if sgn > 0:
            total_call_oi += oi
            total_call_gex += dollar_gex
            call_gex_by_k[k] = call_gex_by_k.get(k, 0.0) + dollar_gex
        else:
            total_put_oi += oi
            total_put_gex += dollar_gex
            put_gex_by_k[k] = put_gex_by_k.get(k, 0.0) + dollar_gex

        net_gex_by_k[k] = net_gex_by_k.get(k, 0.0) + dollar_gex
        abs_gex_by_k[k] = abs_gex_by_k.get(k, 0.0) + abs(dollar_gex)
        vex_by_k[k] = vex_by_k.get(k, 0.0) + abs(vex_i)

        if c["exp_ts"] == min_exp_ts:
            if sgn > 0:
                front_call_by_k[k] = front_call_by_k.get(k, 0.0) + dollar_gex
            else:
                front_put_by_k[k] = front_put_by_k.get(k, 0.0) + dollar_gex

        total_dex += dex_i
        total_vex += vex_i
        total_cex += cex_i
        total_vomma += gks["vomma"] * oi * 0.01 * sgn
        total_speed += gks["speed"] * oi * sgn
        total_zomma += gks["zomma"] * oi * sgn
        total_color += gks["color_day"] * oi * sgn

        if abs(k - opt_spot) / opt_spot <= 0.03 and oi > 10 and c["dte_days"] >= 1.5:
            atm_ivs.append((c["iv"], oi))

    net_gex_total = total_call_gex + total_put_gex
    abs_gex_total = total_call_gex + abs(total_put_gex)

    # Real ATM Implied Volatility -> exact 1D Expected Move
    if atm_ivs:
        w_sum = sum(w for _, w in atm_ivs)
        atm_iv = sum(iv * w for iv, w in atm_ivs) / max(w_sum, 1.0)
    else:
        atm_iv = 0.16
    em_1d_opt = opt_spot * atm_iv / math.sqrt(252.0)

    # Find exact Zero Gamma / Gamma Flip (HVL) by sweeping spot grid around opt_spot
    def find_zero_flip(chain: list[dict[str, Any]], fallback: float) -> float:
        lo = opt_spot * 0.88
        hi = opt_spot * 1.12
        steps = 120
        prev_s = lo
        prev_g = aggregate_net_gex_at_spot(chain, lo)
        best_s = fallback
        best_abs = abs(prev_g)
        for idx in range(1, steps + 1):
            s_i = lo + (hi - lo) * (idx / steps)
            g_i = aggregate_net_gex_at_spot(chain, s_i)
            if abs(g_i) < best_abs:
                best_abs = abs(g_i)
                best_s = s_i
            if (prev_g < 0.0 and g_i >= 0.0) or (prev_g > 0.0 and g_i <= 0.0):
                # Linear interpolation for sub-grid precision
                frac = abs(prev_g) / max(abs(prev_g) + abs(g_i), 1e-12)
                return prev_s + (s_i - prev_s) * frac
            prev_s, prev_g = s_i, g_i
        return best_s

    zg_opt = find_zero_flip(contracts, opt_spot)
    hvl0_opt = find_zero_flip(front_contracts, zg_opt)

    # Helper to pick distinct top-N strikes from a score dict
    used_k: set[float] = set()

    def pick_top(
        score_map: dict[float, float],
        reverse: bool = True,
        min_k: float | None = None,
        max_k: float | None = None,
        allow_reuse: bool = False,
        fallback: float = opt_spot,
    ) -> float:
        items = list(score_map.items())
        if min_k is not None:
            items = [it for it in items if it[0] >= min_k]
        if max_k is not None:
            items = [it for it in items if it[0] <= max_k]
        items.sort(key=lambda kv: kv[1], reverse=reverse)
        for k_val, _ in items:
            if allow_reuse or k_val not in used_k:
                if not allow_reuse:
                    used_k.add(k_val)
                return k_val
        if items:
            return items[0][0]
        return fallback

    # Derive all 20 REAL distinct structural strikes (computed in opt_spot space, then scaled)
    cw_opt = pick_top(call_gex_by_k, True, min_k=opt_spot * 0.995, fallback=opt_spot + em_1d_opt * 1.4)
    cr1_opt = pick_top(call_gex_by_k, True, min_k=opt_spot * 0.995, max_k=opt_spot * 1.12, fallback=cw_opt)
    cr2_opt = pick_top(call_gex_by_k, True, min_k=opt_spot * 1.005, max_k=opt_spot * 1.18, fallback=cw_opt)
    cr0_opt = pick_top(front_call_by_k, True, min_k=opt_spot * 0.99, max_k=opt_spot * 1.12, fallback=cr1_opt)
    gp1_opt = pick_top(net_gex_by_k, True, min_k=opt_spot * 0.96, max_k=opt_spot * 1.12, fallback=cr1_opt)

    pw_opt = pick_top(put_gex_by_k, False, max_k=opt_spot * 1.005, fallback=opt_spot - em_1d_opt * 1.4)
    ps1_opt = pick_top(put_gex_by_k, False, min_k=opt_spot * 0.88, max_k=opt_spot * 1.005, fallback=pw_opt)
    ps0_opt = pick_top(front_put_by_k, False, min_k=opt_spot * 0.90, max_k=opt_spot * 1.01, fallback=ps1_opt)
    gn1_opt = pick_top(net_gex_by_k, False, min_k=opt_spot * 0.88, max_k=opt_spot * 1.02, fallback=ps1_opt)

    # Order Call cluster (CW >= CR2 >= CR1) and Put cluster (PW <= PS1) cleanly with real strikes
    call_trio = sorted([cw_opt, cr1_opt, cr2_opt], reverse=True)
    cw_opt, cr2_opt, cr1_opt = call_trio[0], call_trio[1], call_trio[2]
    put_duo = sorted([pw_opt, ps1_opt])
    pw_opt, ps1_opt = put_duo[0], put_duo[1]

    # Magnet / Pin / King / Abs / Combo / Transition Nodes
    # King Node = highest combined |GEX| + 0.5*|VEX| near spot (+-6%)
    king_scores = {
        k: abs_gex_by_k.get(k, 0.0) + 0.5 * vex_by_k.get(k, 0.0)
        for k in abs_gex_by_k
        if opt_spot * 0.94 <= k <= opt_spot * 1.06
    }
    king_opt = pick_top(king_scores, True, fallback=opt_spot)
    ags_opt = pick_top(abs_gex_by_k, True, min_k=opt_spot * 0.92, max_k=opt_spot * 1.08, fallback=king_opt)
    pin_opt = pick_top(
        {k: front_call_by_k.get(k, 0.0) + abs(front_put_by_k.get(k, 0.0)) for k in set(front_call_by_k) | set(front_put_by_k)},
        True,
        min_k=opt_spot * 0.96,
        max_k=opt_spot * 1.04,
        fallback=opt_spot,
    )
    combo_opt = pick_top(abs_gex_by_k, True, min_k=opt_spot * 0.93, max_k=opt_spot * 1.07, fallback=ags_opt)

    # Volatility Trigger = weighted midpoint between ZG and spot/nearest negative cliff
    vt_opt = (zg_opt * 0.65 + gn1_opt * 0.35)
    # Hedge Wall = strongest |GEX| strike on the opposite side of ZG
    hw_opt = pick_top(abs_gex_by_k, True, min_k=opt_spot * 0.90, max_k=opt_spot * 1.02, fallback=zg_opt)
    # Blind Spot = strike inside +-5% with lowest |GEX| (liquidity void between two heavy nodes)
    nearby_sorted = sorted([k for k in abs_gex_by_k if opt_spot * 0.95 <= k <= opt_spot * 1.05])
    if len(nearby_sorted) >= 3:
        inner = nearby_sorted[1:-1]
        bl1_opt = min(inner, key=lambda k: abs_gex_by_k[k])
    else:
        bl1_opt = (pw_opt + zg_opt) * 0.5

    em_max_opt = opt_spot + em_1d_opt
    em_min_opt = opt_spot - em_1d_opt

    raw_levels_opt: dict[str, float] = {
        "CW": cw_opt,
        "1DMAX": em_max_opt,
        "CR2": cr2_opt,
        "CR1": cr1_opt,
        "CR0": cr0_opt,
        "GP1": gp1_opt,
        "KING": king_opt,
        "AGS": ags_opt,
        "PIN": pin_opt,
        "COMBO": combo_opt,
        "ZG": zg_opt,
        "VT": vt_opt,
        "HVL0": hvl0_opt,
        "HW": hw_opt,
        "BL1": bl1_opt,
        "GN1": gn1_opt,
        "PS0": ps0_opt,
        "PS1": ps1_opt,
        "1DMIN": em_min_opt,
        "PW": pw_opt,
    }

    dec = 2 if target_spot < 10000 else 1
    levels_scaled: dict[str, float] = {
        k: round(raw_levels_opt[k] * scale, dec) for k in LEVEL_KEYS
    }
    manual_csv = ",".join(f"{k}={levels_scaled[k]}" for k in LEVEL_KEYS)

    # Pure GEX 20 real strikes (centered around live spot, strictly sorted HIGH -> LOW)
    def build_pure_gex_20_levels() -> tuple[list[dict[str, Any]], str]:
        all_strikes = sorted(abs_gex_by_k.keys())
        # Keep liquid strikes near live spot (+-10%) first, then take closest 20 distinct real strikes
        ranked_by_dist = sorted(all_strikes, key=lambda k: abs(k - opt_spot))
        selected = sorted(ranked_by_dist[:20], reverse=True)
        # Ensure Call Wall & Put Wall are inside the 20 strikes if reasonably close (+-15%)
        def ensure_strike(target_k: float) -> None:
            if target_k in abs_gex_by_k and target_k not in selected and abs(target_k - opt_spot) <= opt_spot * 0.15:
                # Replace farthest strike on the same side (or farthest overall)
                worst_k = max(selected, key=lambda k: abs(k - opt_spot))
                selected.remove(worst_k)
                selected.append(target_k)
                selected.sort(reverse=True)
        ensure_strike(cw_opt)
        ensure_strike(pw_opt)
        if not selected:
            return [], ""

        max_ag_sel = max((abs_gex_by_k.get(k, 0.0) for k in selected), default=1.0)
        max_ag_sel = max(max_ag_sel, 1e-9)
        min_ag_sel = min((abs_gex_by_k.get(k, 0.0) for k in selected), default=0.0)
        log_max = math.log1p(max_ag_sel)
        log_min = math.log1p(max(min_ag_sel, 0.0))
        log_span = max(log_max - log_min, 1e-9)

        # Find pure-GEX roles strictly among the 20 selected REAL strikes
        zg_k = min(selected, key=lambda k: abs(k - zg_opt))
        above_zg = [k for k in selected if k >= zg_k]
        below_zg = [k for k in selected if k <= zg_k]
        cw_k = max(above_zg, key=lambda k: call_gex_by_k.get(k, 0.0)) if above_zg else selected[0]
        pw_k = min(below_zg, key=lambda k: put_gex_by_k.get(k, 0.0)) if below_zg else selected[-1]
        if cw_k == zg_k and len(selected) > 1 and selected[0] > zg_k:
            cw_k = selected[0]
        if pw_k == zg_k and len(selected) > 1 and selected[-1] < zg_k:
            pw_k = selected[-1]

        vt_cands = [k for k in below_zg if k not in (pw_k, zg_k)]
        vt_k = min(vt_cands, key=lambda k: net_gex_by_k.get(k, 0.0)) if vt_cands else None

        pin_cands = [k for k in selected if k not in (cw_k, pw_k, zg_k, vt_k)]
        pin_k = max(
            pin_cands,
            key=lambda k: max(front_call_by_k.get(k, 0.0) + abs(front_put_by_k.get(k, 0.0)), 0.0),
        ) if pin_cands else None

        ags_cands = [k for k in selected if k not in (cw_k, pw_k, zg_k, vt_k, pin_k)]
        ags_k = max(ags_cands, key=lambda k: abs_gex_by_k.get(k, 0.0)) if ags_cands else None

        out_rows: list[dict[str, Any]] = []
        csv_parts: list[str] = []
        for k in selected:
            ng_k = net_gex_by_k.get(k, 0.0)
            ag_k = abs_gex_by_k.get(k, 0.0)
            # Log-compressed relative GEX strength so $58M PW doesn't drown out $13M CW / $8M AGS / $6M VT
            norm_log = (math.log1p(max(ag_k, 0.0)) - log_min) / log_span
            sc = int(round(max(5.0, min(99.0, 5.0 + norm_log * 94.0))))
            if k == cw_k:
                role, sgn_ch = "CW", "+"
            elif k == pw_k:
                role, sgn_ch = "PW", "-"
            elif k == zg_k:
                role, sgn_ch = "ZG", "0"
            elif k == vt_k:
                role, sgn_ch = "VT", "-"
            elif k == pin_k:
                role, sgn_ch = "PIN", ("+" if ng_k >= 0.0 else "-")
            elif k == ags_k:
                role, sgn_ch = "AGS", ("+" if ng_k >= 0.0 else "-")
            elif ng_k >= 0.0:
                role, sgn_ch = "POS", "+"
            else:
                role, sgn_ch = "NEG", "-"
            price_s = round(k * scale, dec)
            gex_m = round(ng_k / 1e6, 2)
            out_rows.append({
                "role": role,
                "strike_opt": k,
                "price": price_s,
                "sign": sgn_ch,
                "score": sc,
                "gex_m": gex_m,
                "call_gex": round(call_gex_by_k.get(k, 0.0), 2),
                "put_gex": round(put_gex_by_k.get(k, 0.0), 2),
                "net_gex": round(ng_k, 2),
            })
            csv_parts.append(f"{role}:{price_s}:{sgn_ch}:{sc}:{gex_m}")
        return out_rows, ",".join(csv_parts)

    pure_gex_levels, pure_gex_csv = build_pure_gex_20_levels()

    # Regime determination on real spot vs real Zero Gamma
    if opt_spot > zg_opt * 1.0015:
        regime = "POSITIVE GAMMA (+GEX)"
    elif opt_spot < zg_opt * 0.9985:
        regime = "NEGATIVE GAMMA (-GEX)"
    else:
        regime = "TRANSITION ZONE (ZG/HVL)"

    front_exp_date = datetime.datetime.fromtimestamp(min_exp_ts, tz=datetime.timezone.utc).strftime("%Y-%m-%d")

    return {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "asset": a,
        "underlying_options_ticker": underlying_ticker,
        "source": source_name,
        "spot_basis_note": spot_basis_note,
        "options_underlying_spot": round(opt_spot, 4),
        "target_spot": round(target_spot, 4),
        "scale_ratio": round(scale, 6),
        "expirations_loaded": n_exps,
        "front_expiration": front_exp_date,
        "contracts_analyzed": len(contracts),
        "total_call_oi": round(total_call_oi, 1),
        "total_put_oi": round(total_put_oi, 1),
        "atm_iv_pct": round(atm_iv * 100.0, 2),
        "em_1d_points": round(em_1d_opt * scale, 2),
        "net_gex_usd_per_1pct": round(net_gex_total, 2),
        "call_gex_usd_per_1pct": round(total_call_gex, 2),
        "put_gex_usd_per_1pct": round(total_put_gex, 2),
        "abs_gex_usd_per_1pct": round(abs_gex_total, 2),
        "call_put_gex_ratio": round(total_call_gex / max(abs(total_put_gex), 1.0), 3),
        "gamma_tilt_pct": round((net_gex_total / max(abs_gex_total, 1.0)) * 100.0, 2),
        "dex_usd": round(total_dex, 2),
        "vex_usd_per_1pct_iv": round(total_vex, 2),
        "cex_usd_per_day": round(total_cex, 2),
        "vomma": round(total_vomma, 2),
        "speed": round(total_speed, 6),
        "zomma": round(total_zomma, 4),
        "color_day": round(total_color, 4),
        "regime": regime,
        "levels": levels_scaled,
        "manual_csv": manual_csv,
        "pure_gex_levels": pure_gex_levels,
        "pure_gex_csv": pure_gex_csv,
    }


def fmt_usd_compact(v: float) -> str:
    sign = "+" if v > 0 else ("-" if v < 0 else "")
    a = abs(v)
    if a >= 1e9:
        return f"{sign}${a / 1e9:.2f}B"
    if a >= 1e6:
        return f"{sign}${a / 1e6:.2f}M"
    if a >= 1e3:
        return f"{sign}${a / 1e3:.1f}K"
    return f"{sign}${a:.2f}"


def print_summary(rep: dict[str, Any]) -> None:
    print("=" * 72)
    print(f"REAL GEX REPORT | {rep['asset']} (Options: {rep['underlying_options_ticker']}) | {rep['timestamp_utc']}")
    print(f"Source        : {rep['source']}")
    print(f"Spot Mapping  : {rep['underlying_options_ticker']}={rep['options_underlying_spot']} -> {rep['asset']}={rep['target_spot']} (ratio={rep['scale_ratio']}x, {rep['spot_basis_note']})")
    print(f"Data Coverage : {rep['contracts_analyzed']} contracts | {rep['expirations_loaded']} expirations | Front Exp: {rep['front_expiration']}")
    print(f"Real OI       : Call OI = {rep['total_call_oi']:,.0f} | Put OI = {rep['total_put_oi']:,.0f}")
    print(f"ATM IV / 1D EM: {rep['atm_iv_pct']:.2f}% | ±{rep['em_1d_points']} pts")
    print(f"Regime        : {rep['regime']}")
    print(f"Net GEX       : {fmt_usd_compact(rep['net_gex_usd_per_1pct'])} (Call: {fmt_usd_compact(rep['call_gex_usd_per_1pct'])} | Put: {fmt_usd_compact(rep['put_gex_usd_per_1pct'])})")
    print(f"Ratio / Tilt  : {rep['call_put_gex_ratio']:.2f}x | Tilt: {rep['gamma_tilt_pct']:+.1f}%")
    print(f"DEX / VEX/CEX : {fmt_usd_compact(rep['dex_usd'])} | {fmt_usd_compact(rep['vex_usd_per_1pct_iv'])} | {fmt_usd_compact(rep['cex_usd_per_day'])}")
    print("-" * 72)
    print("20 REAL GEX LEVELS:")
    for k in LEVEL_KEYS:
        print(f"  {k:6s} = {rep['levels'][k]}")
    print("-" * 72)
    print("MANUAL_CSV:")
    print(rep["manual_csv"])
    print("-" * 72)
    print(f"PURE_GEX_20_STRIKES ({len(rep.get('pure_gex_levels', []))} REAL strikes HIGH -> LOW):")
    for row in rep.get("pure_gex_levels", []):
        print(f"  {row['role']:4s} | {row['price']:9.2f} | {row['sign']} | score={row['score']:2d} | Net={fmt_usd_compact(row['net_gex'])} (Opt K={row['strike_opt']})")
    print("PURE_GEX_CSV:")
    print(rep.get("pure_gex_csv", ""))
    print("=" * 72)


def main() -> None:
    ap = argparse.ArgumentParser(description="Fetch real options-chain GEX levels.")
    ap.add_argument("--asset", default="XAUUSD", help="XAUUSD, BTC, ETH, SPY, QQQ, NVDA, ...")
    ap.add_argument("--spot", type=float, default=None, help="Override target spot price (e.g. Exness XAU/USD)")
    ap.add_argument("--expirations", type=int, default=8, help="Number of nearest expirations for Yahoo tickers")
    ap.add_argument("--out", default=str(DEFAULT_OUT), help="Output JSON path")
    ap.add_argument("--copy", action="store_true", help="Copy PURE_GEX_CSV straight to Windows clipboard")
    args = ap.parse_args()

    rep = compute_real_gex_profile(args.asset, target_spot_override=args.spot, max_expirations=args.expirations)
    out_path = pathlib.Path(args.out)
    out_path.write_text(json.dumps(rep, indent=2), encoding="utf-8")
    print_summary(rep)
    if args.copy and rep.get("pure_gex_csv"):
        import subprocess
        try:
            subprocess.run(["clip"], input=rep["pure_gex_csv"].encode("utf-8"), check=True)
            print("[OK] PURE_GEX_CSV copied to Windows clipboard!")
        except Exception as exc:
            print(f"[WARN] Clipboard copy failed: {exc}")
    print(f"Saved: {out_path}")


if __name__ == "__main__":
    main()
