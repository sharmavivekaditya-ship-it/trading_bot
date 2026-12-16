"""
First-Orbit Trader PRO — Historical Backtester
================================================
Runs the EXACT strategy logic from bot.py over historical data, walking
bar-by-bar (no look-ahead bias), and compares it against a simple
Daily+Weekly+Monthly RSI>60 baseline over the same period and universe.

RUN THIS WHERE YAHOO FINANCE IS REACHABLE (your machine or Railway):
    pip install yfinance curl_cffi pandas numpy
    python3 backtest.py

It cannot run in Claude's sandbox (Yahoo is not in the network allowlist),
which is why it's a standalone script you run yourself.

IMPORTANT HONESTY NOTE: A backtest cannot prove future performance. Its job
is to (a) CHEAPLY REJECT a broken strategy, (b) reveal the STRUCTURE of the
risk (drawdown, realized R:R), and (c) expose whether exits fire before the
target is reached. Treat a good result as "not yet falsified," not "proven."
"""

import sys, time
import numpy as np
import pandas as pd

try:
    from curl_cffi import requests as cr
    SESSION = cr.Session(impersonate="chrome110")
except Exception:
    SESSION = None
import yfinance as yf

# ── COSTS ─────────────────────────────────────────────────────────────────────
# Costs — realistic NSE delivery round-trip (brokerage + STT + charges + slippage)
COST_PCT        = 0.0015   # ~0.15% per side ≈ 0.3% round trip (conservative)

# Backtest window
YEARS           = 3

# ── UNIVERSE: full Nifty 500, fetched live from NSE (same source as bot.py) ────
import io, urllib.request
NIFTY500_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv"
FALLBACK_UNIVERSE = [
    "RELIANCE","TCS","HDFCBANK","INFY","ICICIBANK","HINDUNILVR","ITC","SBIN",
    "BHARTIARTL","KOTAKBANK","LT","AXISBANK","ASIANPAINT","MARUTI","TITAN",
    "SUNPHARMA","ULTRACEMCO","WIPRO","NESTLEIND","BAJFINANCE","HCLTECH","NTPC",
    "POWERGRID","TATAMOTORS","TATASTEEL","ADANIENT","ADANIGREEN","ADANIENSOL",
    "JSWSTEEL","GRASIM","HINDALCO","CIPLA","DRREDDY","BAJAJFINSV","COALINDIA",
    "BPCL","DIVISLAB","BRITANNIA","EICHERMOT","HEROMOTOCO","SHYAMMETL","POLYCAB",
    "MOTHERSON","KPRMILL","LAURUSLABS","TATACOMM","APOLLOHOSP","ZYDUSLIFE",
    "TORNTPHARM","SAILIFE","CGPOWER","KIMS","ACMESOLAR","TATATECH","EXIDEIND",
]

def get_universe():
    try:
        import ssl
        # macOS Python often lacks a cert bundle → NSE fetch fails with
        # CERTIFICATE_VERIFY_FAILED. Try certifi; if absent, fall back to an
        # unverified context (this is a public CSV, no sensitive data).
        try:
            import certifi
            ctx = ssl.create_default_context(cafile=certifi.where())
        except Exception:
            ctx = ssl._create_unverified_context()
        req = urllib.request.Request(
            NIFTY500_URL,
            headers={"User-Agent": "Mozilla/5.0", "Referer": "https://nseindia.com"})
        with urllib.request.urlopen(req, timeout=15, context=ctx) as r:
            df = pd.read_csv(io.StringIO(r.read().decode("latin-1")))
        col = next(c for c in df.columns if "symbol" in c.lower())
        syms = [s for s in df[col].dropna().str.strip()
                if s and not s.upper().startswith("DUMMY") and len(s) <= 20]
        print(f"Universe: {len(syms)} Nifty 500 symbols (live from NSE)")
        return syms
    except Exception as e:
        print(f"NSE fetch failed ({e}) — using {len(FALLBACK_UNIVERSE)}-stock fallback")
        return FALLBACK_UNIVERSE


# ── STRATEGY PARAMETERS (defaults; grid search overrides these) ───────────────
# Bundled in a dict so the optimizer can swap them cleanly.
DEFAULT_PARAMS = {
    "MIN_ADX":         20.0,
    "ATR_STOP_MULT":   1.0,
    "ATR_TARGET_MULT": 2.0,
    "WEEKLY_RSI_MIN":  60,
    "DAILY_RSI_EXIT":  52,
    "WEEKLY_RSI_EXIT": 52,
}
ATR_PERIOD     = 14
MIN_DAYS_DIV   = 2
SQZ_SCORE_BONUS = 10.0  # ranking bonus for compressed-and-expanding setups
RISK_PER_TRADE = 800
MAX_OPEN       = 5
CAPITAL        = 100_000


# ── INDICATORS (identical to bot.py) ──────────────────────────────────────────
def rsi_series(close, period=14):
    close = np.asarray(close, float)
    d = np.diff(close)
    g = np.where(d > 0, d, 0.0)
    l = np.where(d < 0, -d, 0.0)
    if len(g) < period:
        return []
    ag, al = g[:period].mean(), l[:period].mean()
    vals = [np.nan] * period
    for i in range(period, len(g)):
        ag = (ag * (period - 1) + g[i]) / period
        al = (al * (period - 1) + l[i]) / period
        vals.append(100.0 - 100.0 / (1.0 + ag / al) if al > 0 else 100.0)
    return [np.nan] + vals  # align to close length


def atr_at(high, low, close, i, period=14):
    if i < period + 1:
        return None
    h = high[i - period + 1:i + 1]
    l = low[i - period + 1:i + 1]
    cprev = close[i - period:i]
    tr = np.maximum(h - l, np.maximum(np.abs(h - cprev), np.abs(l - cprev)))
    return float(tr.mean())


def adx_at(high, low, close, i, period=14):
    if i < period * 2:
        return 0.0
    h = high[:i + 1]; l = low[:i + 1]; c = close[:i + 1]
    up = h[1:] - h[:-1]; down = l[:-1] - l[1:]
    plus_dm = np.where((up > down) & (up > 0), up, 0.0)
    minus_dm = np.where((down > up) & (down > 0), down, 0.0)
    tr = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
    atr_s = pd.Series(tr).rolling(period).mean()
    pdi = 100 * pd.Series(plus_dm).rolling(period).mean() / atr_s
    mdi = 100 * pd.Series(minus_dm).rolling(period).mean() / atr_s
    dx = 100 * (pdi - mdi).abs() / (pdi + mdi).replace(0, np.nan)
    v = dx.rolling(period).mean().iloc[-1]
    return float(v) if pd.notna(v) else 0.0


def ema_at(close, span, i):
    return float(pd.Series(close[:i + 1]).ewm(span=span, adjust=False).mean().iloc[-1])


# ── DATA ──────────────────────────────────────────────────────────────────────
def fetch(sym):
    try:
        kw = dict(period=f"{YEARS}y", interval="1d", auto_adjust=True, timeout=15)
        if SESSION:
            df = yf.Ticker(sym + ".NS", session=SESSION).history(**kw)
        else:
            df = yf.Ticker(sym + ".NS").history(**kw)
        if df is None or len(df) < 260:
            return None
        df = df.dropna()
        return df
    except Exception as e:
        print(f"  {sym}: fetch failed ({e})")
        return None


def _align_rsi(values, idx, df_index):
    """Build an RSI series aligned to df_index, safe when rsi_series returns
    fewer points than the index (recent listings with little history)."""
    r = rsi_series(values, 14)
    if not r or len(r) == 0:
        # Not enough data for RSI — return all-NaN aligned to daily index
        return pd.Series(np.nan, index=df_index)
    # rsi_series may be shorter/longer than idx; trim/pad to match idx length
    if len(r) < len(idx):
        r = [np.nan] * (len(idx) - len(r)) + list(r)
    elif len(r) > len(idx):
        r = r[-len(idx):]
    s = pd.Series(r, index=idx)
    return s.reindex(df_index, method="ffill")


def weekly_rsi_aligned(df):
    """Weekly RSI resampled, forward-filled to daily index (completed weeks)."""
    wk = df["Close"].resample("W").last().dropna()
    return _align_rsi(wk.values, wk.index, df.index)


def monthly_rsi_aligned(df):
    mo = df["Close"].resample("ME").last().dropna()
    return _align_rsi(mo.values, mo.index, df.index)


# ── BACKTEST ENGINES ──────────────────────────────────────────────────────────
def backtest_strategy(data, ind, strategy="discount", params=None,
                      date_from=None, date_to=None, exit_mode="atr",
                      trail_mode="none", use_target=True,
                      stall_exit=False, pos_slope_entry=False,
                      market_regime=None, stall_ema_key="ema5",
                      stall_gate_atr=0.75, squeeze_entry=False,
                      sqz_max=0.03, sqz_lookback=3, entry_mode="discount",
                      sqz_tight=True, sqz_score_bonus=False, min_adr=0.0,
                      max_ext=0.0, stall_mode="ema", stall_move_atr=1.0,
                      stall_bars=3, stall_giveback=0.5, rsi_exit=True,
                      ema_set=(9, 21, 50), ext_ema_key="ema21"):
    """
    Walk every trading day. Portfolio-level: max MAX_OPEN concurrent positions.
    strategy='discount' → buy strength on prior-week-midline pullback + resumption
    strategy='rsi'      → simple Daily+Weekly+Monthly RSI>60 baseline
    params: dict overriding strategy thresholds (for grid search)
    date_from/date_to: restrict the trading window (for in/out-of-sample split)
    exit_mode: 'atr' | 'levels' | 'hybrid' (target/stop placement, see below)
    trail_mode: how the stop moves as the trade goes green (attacks give-back):
       'none'      → static stop (current)
       'breakeven' → once +1xATR in profit, move stop to entry (can't lose)
       'trail'     → breakeven at +1xATR, then trail stop 1xATR below the peak
       'atr_trail' → pure Chandelier: stop = peak - 2xATR, ratcheting up only
    """
    P = params or DEFAULT_PARAMS
    MIN_ADX_P    = P["MIN_ADX"]
    STOP_P       = P["ATR_STOP_MULT"]
    TGT_P        = P["ATR_TARGET_MULT"]
    WK_MIN_P     = P["WEEKLY_RSI_MIN"]
    D_EXIT_P     = P["DAILY_RSI_EXIT"]
    W_EXIT_P     = P["WEEKLY_RSI_EXIT"]

    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    if date_from: all_dates = [d for d in all_dates if d >= date_from]
    if date_to:   all_dates = [d for d in all_dates if d <= date_to]

    open_pos, closed, equity, equity_curve = {}, [], CAPITAL, []

    for date in all_dates:
        # 1) Manage open positions (exits)
        for sym in list(open_pos.keys()):
            if date not in ind[sym]["idx"]:
                continue
            i = ind[sym]["idx"][date]
            p = open_pos[sym]
            px = ind[sym]["close"][i]; hi = ind[sym]["high"][i]; lo = ind[sym]["low"][i]
            days_held = p["days"]; reason = None

            # ── Update trailing stop as the trade goes green (attacks give-back) ──
            if hi > p["peak"]:
                p["peak"] = hi; p["since_peak"] = 0
            else:
                p["since_peak"] = p.get("since_peak", 0) + 1
            a = p["atr"]; entry = p["entry"]
            eff_sl = p["sl"]   # effective stop for this bar
            if trail_mode == "breakeven":
                if p["peak"] >= entry + 1.0 * a:
                    eff_sl = max(eff_sl, entry)                  # lock to breakeven
            elif trail_mode == "trail":
                if p["peak"] >= entry + 1.0 * a:
                    eff_sl = max(eff_sl, entry)                  # first to breakeven
                    eff_sl = max(eff_sl, p["peak"] - 1.0 * a)    # then trail 1xATR
            elif trail_mode == "atr_trail":
                eff_sl = max(eff_sl, p["peak"] - 2.0 * a)        # chandelier 2xATR
            p["sl"] = eff_sl   # ratchet only upward (max() guarantees this)

            if lo <= p["sl"]:
                # If the (possibly trailed) stop is above entry, this is a WIN
                reason = "TRAIL_STOP" if p["sl"] > entry else "HARD_STOP"
                exit_px = p["sl"]
            elif use_target and hi >= p["target"]:
                reason, exit_px = "TARGET_HIT", p["target"]
            elif stall_exit:
                # Momentum-stall profit-take: once up >= gate*ATR, exit when price
                # loses the fast EMA ("growth is slowing"). No RSI exit here.
                efast = (ind[sym][stall_ema_key][i]
                         if i < len(ind[sym][stall_ema_key]) else np.nan)
                below_fast = (not np.isnan(efast)) and px < efast
                moved = (p["peak"] - entry) >= stall_move_atr * a
                quiet = p.get("since_peak", 0) >= stall_bars
                fire = False
                if stall_mode == "ema":          # in profit now, lost the fast EMA
                    fire = (px - entry) >= stall_gate_atr * a and below_fast
                elif stall_mode == "ema_moved":  # HAS moved (by peak), lost fast EMA
                    fire = moved and below_fast
                elif stall_mode == "nohigh":     # moved, then no new high for N bars
                    fire = moved and quiet
                elif stall_mode == "nohigh_ema": # moved, no new high, and lost EMA
                    fire = moved and quiet and below_fast
                elif stall_mode == "giveback":   # moved, gave back a share of the run
                    fire = moved and (p["peak"] - px) >= stall_giveback * (p["peak"] - entry)
                if stall_mode == "ema_intraday" and days_held >= 1 and i >= 1:
                    # Intraday version: the line is YESTERDAY's fast EMA; if price trades
                    # below it during the day (and that level is >= gate*ATR in profit),
                    # sell there - or at the open if the stock gaps below the line.
                    line_ = ind[sym][stall_ema_key][i-1]
                    if (not np.isnan(line_)) and (line_ - entry) >= stall_gate_atr * a and lo < line_:
                        reason, exit_px = "STALL", min(ind[sym]["open"][i], line_)
                elif days_held >= 1 and fire:
                    reason, exit_px = "STALL", px
            elif rsi_exit:
                dr = ind[sym]["drsi"][i] if i < len(ind[sym]["drsi"]) else np.nan
                wr = ind[sym]["wrsi"].iloc[i] if i < len(ind[sym]["wrsi"]) else np.nan
                if days_held >= 1 and not np.isnan(dr) and dr < D_EXIT_P:
                    reason, exit_px = "DAILY_RSI", px
                elif days_held >= 1 and not np.isnan(wr) and 0 < wr < W_EXIT_P:
                    reason, exit_px = "WEEKLY_RSI", px
            if reason:
                gross = (exit_px - p["entry"]) * p["qty"]
                cost = (p["entry"] + exit_px) * p["qty"] * COST_PCT
                pnl = gross - cost
                equity += pnl
                closed.append({"sym": sym, "entry": p["entry"], "exit": exit_px,
                               "qty": p["qty"], "pnl": pnl, "reason": reason,
                               "days": days_held, "score": p["score"]})
                del open_pos[sym]
            else:
                p["days"] += 1

        # 2) Entries
        slots = MAX_OPEN - len(open_pos)
        if market_regime is None:
            regime_ok = True
        else:
            regime_ok = market_regime.get((date.year, date.month, date.day), True)
        if slots > 0 and regime_ok:
            candidates = []
            for sym, df in data.items():
                if sym in open_pos or date not in ind[sym]["idx"]:
                    continue
                i = ind[sym]["idx"][date]
                if i < 60:
                    continue
                c = ind[sym]["close"]; h = ind[sym]["high"]; l = ind[sym]["low"]
                drsi = ind[sym]["drsi"][i] if i < len(ind[sym]["drsi"]) else np.nan
                wrsi = ind[sym]["wrsi"].iloc[i]; mrsi = ind[sym]["mrsi"].iloc[i]
                price = c[i]
                if np.isnan(drsi) or np.isnan(wrsi):
                    continue

                if strategy == "discount":
                    if wrsi < WK_MIN_P: continue
                    # ema_set = (fast, mid, slow): the stack and the squeeze spread
                    # both use it. Default (9, 21, 50) is the live bot.
                    _f, _m, _s = ema_set
                    e9, e21, e50 = (ind[sym]["ema%d" % _f][i], ind[sym]["ema%d" % _m][i],
                                    ind[sym]["ema%d" % _s][i])
                    if not (e9 > e21 > e50): continue
                    adxv = adx_at(h, l, c, i, ATR_PERIOD)
                    if adxv < MIN_ADX_P: continue
                    if min_adr > 0:
                        adr_i = ind[sym]["adr"][i] if i < len(ind[sym]["adr"]) else np.nan
                        if np.isnan(adr_i) or adr_i < min_adr:
                            continue
                    mid = ind[sym]["midline"].iloc[i]
                    if np.isnan(mid): continue
                    prev_close = c[i-1]
                    pullback_ok = (prev_close < mid and price > prev_close and price >= mid)
                    # Squeeze trigger: 9-vs-50 spread positive, wider than sqz_lookback
                    # bars ago (compression now expanding), and <= sqz_max if tight.
                    e9a = ind[sym]["ema%d" % _f]; e50a = ind[sym]["ema%d" % _s]
                    k = sqz_lookback; sqz_ok = False
                    if i >= k and e50a[i] > 0 and e50a[i-k] > 0:
                        sqz_now  = (e9a[i]   - e50a[i])   / e50a[i]
                        sqz_prev = (e9a[i-k] - e50a[i-k]) / e50a[i-k]
                        tight = (sqz_now <= sqz_max) if sqz_tight else True
                        sqz_ok = (sqz_now > 0 and sqz_now > sqz_prev and tight)
                    if entry_mode == "squeeze":
                        if not sqz_ok: continue
                    elif entry_mode == "either":
                        if not (pullback_ok or sqz_ok): continue
                    else:  # "discount" (default)
                        if not pullback_ok: continue
                        if squeeze_entry and not sqz_ok: continue
                    if pos_slope_entry:
                        e5s = ind[sym]["ema5"]
                        if not (i >= 1 and e5s[i] > e5s[i-1]):
                            continue
                    if max_ext > 0:
                        e21v = ind[sym][ext_ema_key][i]
                        if e21v > 0 and (price - e21v) / e21v * 100.0 > max_ext:
                            continue   # already ran - too far above its base
                    atr_val = atr_at(h, l, c, i, ATR_PERIOD)
                    if not atr_val or atr_val <= 0: continue
                    score = adxv
                    if sqz_score_bonus and sqz_ok:
                        score += SQZ_SCORE_BONUS
                    candidates.append((score, sym, i, price, atr_val))
                else:  # rsi baseline
                    if np.isnan(mrsi): continue
                    if drsi > 60 and wrsi > 60 and mrsi > 60:
                        atr_val = atr_at(h, l, c, i, ATR_PERIOD)
                        if not atr_val or atr_val <= 0: continue
                        candidates.append((drsi, sym, i, price, atr_val))

            candidates.sort(reverse=True)
            for score, sym, i, price, atr_val in candidates[:slots]:
                atr_sl  = price - STOP_P * atr_val
                atr_tgt = price + TGT_P * atr_val
                if exit_mode == "atr":
                    sl, target = atr_sl, atr_tgt
                else:
                    pw_hi = ind[sym]["prev_hi"].iloc[i]
                    pw_lo = ind[sym]["prev_lo"].iloc[i]
                    # Need valid levels that bracket entry sensibly
                    valid = (not np.isnan(pw_hi) and not np.isnan(pw_lo)
                             and pw_lo < price < pw_hi)
                    if exit_mode == "levels":
                        if not valid:
                            continue   # skip: levels don't frame a trade
                        sl, target = pw_lo, pw_hi
                    elif exit_mode == "hybrid":
                        # Stop at support (prior low) if it's below entry, else ATR stop
                        sl = pw_lo if (not np.isnan(pw_lo) and pw_lo < price) else atr_sl
                        risk = price - sl
                        # Target at resistance (prior high) only if >=2R, else ATR target
                        if (not np.isnan(pw_hi) and pw_hi > price
                                and (pw_hi - price) >= 2 * risk):
                            target = pw_hi
                        else:
                            target = atr_tgt
                    else:
                        sl, target = atr_sl, atr_tgt
                if (price - sl) <= 0:
                    continue
                qty = max(1, int(RISK_PER_TRADE / (price - sl)))
                open_pos[sym] = {"entry": price, "sl": sl, "target": target,
                                 "qty": qty, "days": 0, "score": round(score, 1),
                                 "atr": atr_val, "peak": price}

        equity_curve.append((date, equity + sum(
            (ind[s]["close"][ind[s]["idx"][date]] - p["entry"]) * p["qty"]
            for s, p in open_pos.items() if date in ind[s]["idx"]
        )))

    return closed, equity_curve


def build_indicators(data):
    """Precompute per-symbol indicators ONCE so the grid search can reuse them
    across dozens of parameter combos without recomputing (huge speedup)."""
    ind = {}
    for sym, df in data.items():
        c = df["Close"].values; h = df["High"].values; l = df["Low"].values
        wk_hi = df["High"].resample("W").max()
        wk_lo = df["Low"].resample("W").min()
        prev_hi = wk_hi.shift(1).reindex(df.index, method="ffill")
        prev_lo = wk_lo.shift(1).reindex(df.index, method="ffill")
        ind[sym] = {
            "close": c, "high": h, "low": l, "open": df["Open"].values,
            "ema3": pd.Series(c).ewm(span=3, adjust=False).mean().values,
            "ema5": pd.Series(c).ewm(span=5, adjust=False).mean().values,
            "ema8": pd.Series(c).ewm(span=8, adjust=False).mean().values,
            "ema10": pd.Series(c).ewm(span=10, adjust=False).mean().values,
            "ema9": pd.Series(c).ewm(span=9, adjust=False).mean().values,
            "ema21": pd.Series(c).ewm(span=21, adjust=False).mean().values,
            "ema50": pd.Series(c).ewm(span=50, adjust=False).mean().values,
            "adr": (((df["High"] / df["Low"]).rolling(20).mean() - 1.0) * 100.0).values,
            "drsi": rsi_series(c, 14),
            "wrsi": weekly_rsi_aligned(df),
            "mrsi": monthly_rsi_aligned(df),
            "midline": (prev_hi + prev_lo) / 2.0,
            "prev_hi": prev_hi,
            "prev_lo": prev_lo,
            "idx": {d: k for k, d in enumerate(df.index)},
        }
    return ind


def metrics(closed, equity_curve):
    """Compute the summary metrics dict for a run."""
    if not closed:
        return None
    pnls = np.array([t["pnl"] for t in closed])
    wins = pnls[pnls > 0]; losses = pnls[pnls <= 0]
    eq = np.array([e for _, e in equity_curve])
    peak = np.maximum.accumulate(eq)
    dd = ((eq - peak) / peak * 100).min() if len(eq) else 0
    pf = wins.sum() / abs(losses.sum()) if losses.sum() != 0 else float("inf")
    th = sum(1 for t in closed if t["reason"] == "TARGET_HIT")
    return {
        "trades": len(closed),
        "win_rate": len(wins) / len(pnls) * 100,
        "total_pnl": pnls.sum(),
        "ret_pct": (eq[-1] - CAPITAL) / CAPITAL * 100 if len(eq) else 0,
        "avg_win": wins.mean() if len(wins) else 0,
        "avg_loss": losses.mean() if len(losses) else 0,
        "pf": pf,
        "max_dd": dd,
        "target_hit_rate": th / len(closed) * 100,
    }


def report(name, closed, equity_curve):
    m = metrics(closed, equity_curve)
    if not m:
        print(f"\n{name}: no trades.")
        return
    reasons = {}
    for t in closed:
        reasons[t["reason"]] = reasons.get(t["reason"], 0) + 1
    rr = abs(m["avg_win"]/m["avg_loss"]) if m["avg_loss"] else 0
    print(f"\n{'='*64}\n{name}\n{'='*64}")
    print(f"  Trades            : {m['trades']}")
    print(f"  Win rate          : {m['win_rate']:.1f}%")
    print(f"  Total P&L         : Rs.{m['total_pnl']:,.0f}")
    print(f"  Return on capital : {m['ret_pct']:+.1f}%")
    print(f"  Avg win / loss    : +Rs.{m['avg_win']:,.0f} / Rs.{m['avg_loss']:,.0f}")
    print(f"  Realized R:R      : {rr:.2f}")
    print(f"  Profit factor     : {m['pf']:.2f}")
    print(f"  Max drawdown      : {m['max_dd']:.1f}%")
    print(f"  TARGET_HIT rate   : {m['target_hit_rate']:.1f}%")
    print(f"  Exit breakdown    : {reasons}")


def main():
    import itertools
    data = _load_or_fetch()
    print(f"\nUsable symbols: {len(data)}")
    if len(data) < 30:
        print("Not enough data — aborting.")
        sys.exit(1)

    print("Precomputing indicators (once, reused across all grid runs)...")
    ind = build_indicators(data)

    # ── IN-SAMPLE / OUT-OF-SAMPLE SPLIT ───────────────────────────────────────
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]   # first 2/3 train, last 1/3 test
    print(f"\nSplit date: {split.date()}  "
          f"(in-sample {all_dates[0].date()}→{split.date()}, "
          f"out-of-sample {split.date()}→{all_dates[-1].date()})")

    # ── GRID: 3 key parameters, coarse values (54 combos) ─────────────────────
    grid = {
        "MIN_ADX":         [15.0, 20.0, 25.0],
        "ATR_STOP_MULT":   [1.0, 1.5],
        "ATR_TARGET_MULT": [2.0, 2.5, 3.0],
    }
    fixed = {"WEEKLY_RSI_MIN": 60, "DAILY_RSI_EXIT": 52, "WEEKLY_RSI_EXIT": 52}
    combos = list(itertools.product(*grid.values()))
    print(f"\nGrid-searching {len(combos)} parameter combos on IN-SAMPLE data...")

    results = []
    for vals in combos:
        params = dict(zip(grid.keys(), vals)); params.update(fixed)
        closed_is, eq_is = backtest_strategy(data, ind, "discount", params,
                                             date_to=split)
        m_is = metrics(closed_is, eq_is)
        if m_is and m_is["trades"] >= 20:
            results.append((params, m_is))

    if not results:
        print("No combo produced enough in-sample trades. Aborting.")
        sys.exit(1)

    # Rank by in-sample profit factor (robust metric, not raw return)
    results.sort(key=lambda x: x[1]["pf"], reverse=True)

    print(f"\n{'='*64}\nTOP 5 IN-SAMPLE (ranked by profit factor)\n{'='*64}")
    print(f"  {'ADX':>4} {'Stop':>5} {'Tgt':>4} | {'Trades':>6} {'Win%':>5} {'PF':>5} {'Ret%':>7} {'MaxDD':>6}")
    for params, m in results[:5]:
        print(f"  {params['MIN_ADX']:>4.0f} {params['ATR_STOP_MULT']:>5.1f} "
              f"{params['ATR_TARGET_MULT']:>4.1f} | {m['trades']:>6} "
              f"{m['win_rate']:>5.1f} {m['pf']:>5.2f} {m['ret_pct']:>+7.1f} {m['max_dd']:>6.1f}")

    # ── OUT-OF-SAMPLE VALIDATION of the best in-sample combo ──────────────────
    best_params = results[0][0]
    print(f"\n{'='*64}\nOUT-OF-SAMPLE TEST of best in-sample params\n{'='*64}")
    print(f"  Params: ADX>{best_params['MIN_ADX']:.0f}, "
          f"stop {best_params['ATR_STOP_MULT']}xATR, "
          f"target {best_params['ATR_TARGET_MULT']}xATR")
    closed_oos, eq_oos = backtest_strategy(data, ind, "discount", best_params,
                                           date_from=split)
    report("BEST PARAMS — OUT-OF-SAMPLE (data optimizer never saw)",
           closed_oos, eq_oos)

    # Also show DEFAULT params out-of-sample, for honest comparison
    closed_def, eq_def = backtest_strategy(data, ind, "discount", DEFAULT_PARAMS,
                                           date_from=split)
    report("DEFAULT PARAMS — OUT-OF-SAMPLE (current bot settings)",
           closed_def, eq_def)

    # ── Baseline over the FULL period for reference ───────────────────────────
    closed_b, eq_b = backtest_strategy(data, ind, "rsi", DEFAULT_PARAMS)
    report("SIMPLE BASELINE (RSI>60) — full period", closed_b, eq_b)

    # ── Discount with DEFAULT params over FULL period ─────────────────────────
    closed_full, eq_full = backtest_strategy(data, ind, "discount", DEFAULT_PARAMS)
    report("DISCOUNT (default params) — full period", closed_full, eq_full)

    # ── EXIT-MODE COMPARISON — Vivek's idea: TP/SL at prior-week levels ───────
    # Tests ATR exits (current) vs support/resistance levels vs hybrid, all
    # OUT-OF-SAMPLE so we judge on data the choice wasn't fit to.
    print(f"\n{'#'*64}\nEXIT-MODE TEST: ATR vs prior-week LEVELS vs HYBRID (out-of-sample)\n{'#'*64}")
    for mode in ["atr", "levels", "hybrid"]:
        c_m, e_m = backtest_strategy(data, ind, "discount", DEFAULT_PARAMS,
                                     date_from=split, exit_mode=mode)
        report(f"EXIT={mode.upper()} — out-of-sample", c_m, e_m)

    # ── TRAIL-MODE TEST — attacks the "gives back gains to stop" problem ──────
    # Uses the validated 1.5/2.5 ATR exit; varies only how the stop trails.
    P25 = dict(DEFAULT_PARAMS); P25["ATR_STOP_MULT"] = 1.5; P25["ATR_TARGET_MULT"] = 2.5
    print(f"\n{'#'*64}\nTRAIL-MODE TEST: static vs breakeven vs trail vs chandelier (out-of-sample)\n{'#'*64}")
    trail_results = {}
    for tm in ["none", "breakeven", "trail", "atr_trail"]:
        c_t, e_t = backtest_strategy(data, ind, "discount", P25,
                                     date_from=split, exit_mode="atr", trail_mode=tm)
        report(f"TRAIL={tm.upper()} — out-of-sample (1.5/2.5 exits)", c_t, e_t)
        trail_results[tm] = metrics(c_t, e_t)

    # ── VERDICT ───────────────────────────────────────────────────────────────
    m_oos = metrics(closed_oos, eq_oos)
    m_def_oos = metrics(closed_def, eq_def)
    print(f"\n{'='*64}\nVERDICT\n{'='*64}")
    if m_oos and m_def_oos:
        print(f"  Best-params out-of-sample PF : {m_oos['pf']:.2f}  "
              f"(win {m_oos['win_rate']:.1f}%, ret {m_oos['ret_pct']:+.1f}%)")
        print(f"  Default-params out-of-sample : {m_def_oos['pf']:.2f}  "
              f"(win {m_def_oos['win_rate']:.1f}%, ret {m_def_oos['ret_pct']:+.1f}%)")
        if m_oos["pf"] > m_def_oos["pf"] * 1.1:
            print("  → Optimized params held up out-of-sample AND beat defaults.")
            print("    Worth adopting — but still paper-trade before live.")
        elif m_oos["pf"] < 1.0:
            print("  → Best in-sample params FAILED out-of-sample (PF < 1).")
            print("    This is overfitting. Keep DEFAULT params, do NOT adopt.")
        else:
            print("  → Optimized params did not clearly beat defaults out-of-sample.")
            print("    Keep defaults — the 'improvement' was likely in-sample noise.")

    # Trail-mode verdict — which stop-trailing method wins out-of-sample?
    if trail_results:
        print(f"\n  TRAIL-MODE ranking (out-of-sample, 1.5/2.5 exits):")
        ranked = sorted([(m["pf"], tm, m) for tm, m in trail_results.items()
                         if m], reverse=True)
        for pf, tm, m in ranked:
            print(f"    {tm:10s}: PF {pf:.2f}  win {m['win_rate']:.1f}%  "
                  f"ret {m['ret_pct']:+.1f}%  maxDD {m['max_dd']:.1f}%")
        best_tm = ranked[0][1] if ranked else "none"
        base_pf = trail_results.get("none", {}).get("pf", 0) if trail_results.get("none") else 0
        if ranked and ranked[0][0] > base_pf * 1.05 and best_tm != "none":
            print(f"  → '{best_tm}' trailing beat the static stop out-of-sample.")
            print(f"    Worth adopting into the live exit logic (then paper-trade).")
        else:
            print("  → No trail mode clearly beat the static stop. Keep static.")

    print(f"\n{'='*64}\nHONEST CAVEATS\n{'='*64}")
    print("  - The out-of-sample number is what matters. In-sample is fittable.")
    print("  - Survivorship: today's Nifty 500 excludes delisted losers — optimistic.")
    print("  - One regime (mostly bullish). Bear/sideways behavior unknown.")
    print("  - Even an out-of-sample win = 'not falsified', not 'proven'. Paper-trade next.")


def _load_or_fetch(cache="bt_cache.pkl", force=False):
    """Fetch the universe once and cache to disk so re-runs are instant."""
    import pickle, os
    if (not force) and os.path.exists(cache):
        try:
            data = pickle.load(open(cache, "rb"))
            print(f"Loaded {len(data)} symbols from cache ({cache}). "
                  f"Pass 'fresh' to refetch.")
            return data
        except Exception as e:
            print(f"Cache load failed ({e}) - refetching.")
    universe = get_universe()
    print(f"Fetching {len(universe)} symbols (several minutes)...")
    data = {}
    for k, sym in enumerate(universe):
        df = fetch(sym)
        if df is not None and len(df) > 260:
            data[sym] = df
        if (k + 1) % 25 == 0:
            print(f"  ...{k+1}/{len(universe)} ({len(data)} usable)")
        time.sleep(0.25)
    try:
        pickle.dump(data, open(cache, "wb"))
        print(f"Cached {len(data)} symbols to {cache}.")
    except Exception as e:
        print(f"Cache write failed ({e}).")
    return data


def _rstats(closed):
    """Big-winner capture stats. R = RISK_PER_TRADE (~Rs.800 risked/trade)."""
    if not closed:
        return {}
    pnls = np.array([t["pnl"] for t in closed])
    rmult = pnls / RISK_PER_TRADE
    wins = pnls[pnls > 0]
    return {
        "max_win": float(pnls.max()),
        "max_R": float(rmult.max()),
        "n_ge_3R": int((rmult >= 3).sum()),
        "n_ge_5R": int((rmult >= 5).sum()),
        "n_target": sum(1 for t in closed if t["reason"] == "TARGET_HIT"),
    }


def trail_focus():
    """Focused out-of-sample test of letting winners run vs the static target.
    Run: python3 backtest.py trail   (add 'fresh' to force a refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators...")
    ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    print(f"Out-of-sample: {split.date()} -> {all_dates[-1].date()}  "
          f"({len(data)} symbols)\n")

    P = dict(DEFAULT_PARAMS); P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 2.5
    modes = [
        ("STATIC target 2.5R (current live logic)", "none",      True),
        ("Breakeven stop + target",                 "breakeven", True),
        ("Trail 1xATR + target",                    "trail",     True),
        ("Chandelier 2xATR + target",               "atr_trail", True),
        ("Trail 1xATR, NO target (ride)",           "trail",     False),
        ("Chandelier 2xATR, NO target (ride)",      "atr_trail", False),
    ]
    rows = []
    for label, tm, ut in modes:
        closed, eq = backtest_strategy(data, ind, "discount", P,
                                       date_from=split, exit_mode="atr",
                                       trail_mode=tm, use_target=ut)
        m = metrics(closed, eq); rs = _rstats(closed)
        rows.append((label, m, rs))
        report(label, closed, eq)
        if rs:
            print(f"  Biggest winner    : Rs.{rs['max_win']:,.0f} "
                  f"({rs['max_R']:.1f}R)   winners>=3R: {rs['n_ge_3R']}  "
                  f">=5R: {rs['n_ge_5R']}  (open runners not counted here)")

    print(f"\n{'='*74}\nTRAIL / RIDE COMPARISON - out-of-sample\n{'='*74}")
    print(f"  {'mode':43s} {'PF':>5} {'win%':>5} {'ret%':>7} "
          f"{'maxDD':>6} {'maxR':>5} {'>=5R':>4}")
    for label, m, rs in rows:
        if not m:
            print(f"  {label:43s}   (no closed trades)"); continue
        print(f"  {label:43s} {m['pf']:>5.2f} {m['win_rate']:>5.1f} "
              f"{m['ret_pct']:>+7.1f} {m['max_dd']:>6.1f} "
              f"{rs.get('max_R',0):>5.1f} {rs.get('n_ge_5R',0):>4}")

    base = rows[0][1]
    print(f"\n{'='*74}\nVERDICT\n{'='*74}")
    if base:
        best = max((r for r in rows if r[1]), key=lambda r: r[1]["pf"])
        print(f"  Static baseline : PF {base['pf']:.2f}, ret {base['ret_pct']:+.1f}%, "
              f"maxDD {base['max_dd']:.1f}%")
        print(f"  Best by PF      : '{best[0]}' PF {best[1]['pf']:.2f}, "
              f"ret {best[1]['ret_pct']:+.1f}%, maxDD {best[1]['max_dd']:.1f}%")
        if best[0] != rows[0][0] and best[1]["pf"] > base["pf"] * 1.05:
            print("  -> A trailing/ride mode beat static out-of-sample. "
                  "Candidate to adopt (paper-trade first).")
        else:
            print("  -> Static target still wins or ties. Letting winners run did "
                  "NOT improve risk-adjusted return here.")
    print("\n  Caveats: daily-bar fills; 0.3% round-trip cost; survivorship-biased "
          "(current Nifty 500); one mostly-bullish regime. PF/win% count CLOSED "
          "trades only - open runners show up in ret% via mark-to-market.")


def _market_regime(ma=50, cache="regime_cache.pkl", force=False):
    """Risk-on map keyed by (y,m,d): True when the Nifty 50 index closes above its
    `ma`-day SMA. Used to block NEW entries when the broad market is weak."""
    import pickle, os
    key = "nifty_ma%d" % ma
    if (not force) and os.path.exists(cache):
        try:
            d = pickle.load(open(cache, "rb"))
            if key in d:
                print("Loaded market regime from cache (%s)." % cache)
                return d[key]
        except Exception:
            pass
    idx = None
    for tk in ["^NSEI", "^CRSLDX", "^BSESN"]:
        try:
            kw = dict(period="%dy" % YEARS, interval="1d", auto_adjust=True, timeout=15)
            df = (yf.Ticker(tk, session=SESSION).history(**kw) if SESSION
                  else yf.Ticker(tk).history(**kw))
            if df is not None and len(df) > ma + 20:
                idx = df; print("Market index: %s (%d bars)" % (tk, len(df))); break
        except Exception:
            continue
    if idx is None:
        print("Could not fetch a market index - regime filter disabled for this run.")
        return None
    sma = idx["Close"].rolling(ma).mean()
    regime = {}
    for d in idx.index:
        v = sma.loc[d]
        if not np.isnan(v):
            regime[(d.year, d.month, d.day)] = bool(idx["Close"].loc[d] > v)
    try:
        store = {}
        if os.path.exists(cache):
            try: store = pickle.load(open(cache, "rb"))
            except Exception: store = {}
        store[key] = regime
        pickle.dump(store, open(cache, "wb"))
    except Exception:
        pass
    return regime


def stall_focus():
    """Test stall exit + positive-slope entry + a market-regime filter, out of
    sample. Run: python3 backtest.py stall   (add 'fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators...")
    ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    print("Out-of-sample: %s -> %s  (%d symbols)" % (
        split.date(), all_dates[-1].date(), len(data)))
    regime = _market_regime(ma=50, force=force)
    if regime is not None:
        oos = [d for d in all_dates if d >= split]
        on = sum(1 for d in oos if regime.get((d.year, d.month, d.day), True))
        print("Regime (Nifty50 > 50DMA): risk-on %d/%d OOS days (%.0f%%)" % (
            on, len(oos), 100.0 * on / max(1, len(oos))))
    print()
    P = dict(DEFAULT_PARAMS); P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 2.5
    configs = [
        ("Baseline: current bot (no regime)",            False, False, False),
        ("Stall + slope (best so far, no regime)",       True,  True,  False),
        ("Stall + slope + regime (Nifty>50DMA)",         True,  True,  True),
        ("Baseline + regime only",                       False, False, True),
    ]
    rows = []
    for label, stall, slope, use_reg in configs:
        mr = regime if use_reg else None
        closed, eq = backtest_strategy(data, ind, "discount", P,
                                       date_from=split, exit_mode="atr",
                                       trail_mode="none", use_target=True,
                                       stall_exit=stall, pos_slope_entry=slope,
                                       market_regime=mr)
        m = metrics(closed, eq); rs = _rstats(closed)
        rows.append((label, m, rs))
        report(label, closed, eq)
        if rs:
            print("  Biggest winner    : Rs.{:,} ({:.1f}R)".format(
                int(rs["max_win"]), rs["max_R"]))
    print()
    print("=" * 80)
    print("STALL / SLOPE / REGIME COMPARISON - out-of-sample")
    print("=" * 80)
    print("  %-44s %5s %5s %7s %6s %6s" % (
        "config", "PF", "win%", "ret%", "maxDD", "trades"))
    for label, m, rs in rows:
        if not m:
            print("  %-44s   (no trades)" % label); continue
        print("  %-44s %5.2f %5.1f %+7.1f %6.1f %6d" % (
            label, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))
    print()
    print("=" * 80)
    print("VERDICT")
    print("=" * 80)
    base = rows[0][1]
    if base:
        best = max((r for r in rows if r[1]), key=lambda r: r[1]["pf"])
        print("  Baseline (current)  : PF %.2f, ret %+.1f%%, win %.1f%%, maxDD %.1f%%" % (
            base["pf"], base["ret_pct"], base["win_rate"], base["max_dd"]))
        print("  Best config         : %s" % best[0])
        print("                        PF %.2f, ret %+.1f%%, win %.1f%%, maxDD %.1f%%" % (
            best[1]["pf"], best[1]["ret_pct"], best[1]["win_rate"], best[1]["max_dd"]))
        if best[1]["pf"] >= 1.0:
            print("  -> Best config is profitable out-of-sample (PF >= 1.0). Real candidate -")
            print("     wire into the live bot and paper-forward before any real money.")
        elif best[0] != rows[0][0] and best[1]["pf"] > base["pf"] * 1.05:
            print("  -> Best config beat the baseline but is still PF < 1 (less-bad loser).")
            print("     Keep iterating; do not go live yet.")
        else:
            print("  -> Nothing meaningfully beat the baseline out-of-sample. Likely intraday")
            print("     edge - forward-test in paper instead of trusting this.")
    print()
    print("  Caveats: stall = price losing the 5-day EMA after +0.75xATR profit (daily-bar")
    print("  proxy of your intraday feel; takes profits early but does NOT cut losers early).")
    print("  Regime blocks NEW entries when Nifty50 < 50DMA. OOS window is mostly bullish, so")
    print("  the regime filter may change little here - its value is in bear/chop not sampled.")


def _fetch_index_close(cache="index_cache.pkl", force=False):
    import pickle, os
    if (not force) and os.path.exists(cache):
        try:
            sr = pickle.load(open(cache, "rb"))
            print("Loaded index from cache (%s)." % cache); return sr
        except Exception:
            pass
    for tk in ["^NSEI", "^CRSLDX", "^BSESN"]:
        try:
            kw = dict(period="%dy" % YEARS, interval="1d", auto_adjust=True, timeout=15)
            df = (yf.Ticker(tk, session=SESSION).history(**kw) if SESSION
                  else yf.Ticker(tk).history(**kw))
            if df is not None and len(df) > 220:
                print("Market index: %s (%d bars)" % (tk, len(df)))
                sr = df["Close"]
                try: pickle.dump(sr, open(cache, "wb"))
                except Exception: pass
                return sr
        except Exception:
            continue
    print("Could not fetch a market index.")
    return None


def _regime_map(idx_close, ma):
    sma = idx_close.rolling(ma).mean()
    out = {}
    for d in idx_close.index:
        v = sma.loc[d]
        if not np.isnan(v):
            out[(d.year, d.month, d.day)] = bool(idx_close.loc[d] > v)
    return out


def robustness():
    """Stress every knob we introduced, out-of-sample, to tell a real edge from a
    lucky single setting. Run: python3 backtest.py robust  (add 'fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators..."); ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    idx_close = _fetch_index_close(force=force)
    P = dict(DEFAULT_PARAMS); P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 2.5
    print()
    print("OOS %s -> %s, %d symbols" % (split.date(), all_dates[-1].date(), len(data)))

    def run(stall=True, slope=True, ma=50, ema="ema5", gate=0.75):
        mr = _regime_map(idx_close, ma) if (ma and idx_close is not None) else None
        closed, eq = backtest_strategy(
            data, ind, "discount", P, date_from=split, exit_mode="atr",
            trail_mode="none", use_target=True, stall_exit=stall,
            pos_slope_entry=slope, market_regime=mr,
            stall_ema_key=ema, stall_gate_atr=gate)
        return metrics(closed, eq)

    def line(tag, m):
        if not m:
            print("  %-26s   (no trades)" % tag); return
        print("  %-26s PF %5.2f  win %5.1f  ret %+7.1f  maxDD %6.1f  n %4d" % (
            tag, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))

    print()
    print("=" * 78)
    print("1) REGIME MA SWEEP  (stall+slope on; is 50 special or does a band hold?)")
    print("=" * 78)
    for ma in [0, 30, 40, 50, 60, 100, 200]:
        line("no regime" if ma == 0 else "Nifty > %dDMA" % ma, run(ma=ma))

    print()
    print("=" * 78)
    print("2) STALL FAST-EMA SWEEP  (regime=50DMA, slope on)")
    print("=" * 78)
    for ema in ["ema3", "ema5", "ema8", "ema10"]:
        line("stall on %s" % ema, run(ema=ema))

    print()
    print("=" * 78)
    print("3) STALL PROFIT-GATE SWEEP  (regime=50DMA, slope on, EMA5)")
    print("=" * 78)
    for g in [0.5, 0.75, 1.0, 1.5]:
        line("gate %.2fxATR" % g, run(gate=g))

    print()
    print("=" * 78)
    print("4) COMPONENT CHECK  (regime=50DMA)")
    print("=" * 78)
    line("stall + slope", run(stall=True, slope=True))
    line("stall only (no slope)", run(stall=True, slope=False))
    line("slope only (no stall)", run(stall=False, slope=True))
    line("neither (regime only)", run(stall=False, slope=False))

    print()
    print("=" * 78)
    print("READ")
    print("=" * 78)
    print("  Robust = PF stays above ~1.0 across a BAND of settings, not one lucky cell.")
    print("  If only a single MA/EMA/gate works and its neighbours fail, it is a fit - drop it.")
    print("  ~60-100 trades per cell: wide error bars. Survivorship-biased, one regime.")


def squeeze_focus():
    """Test an EMA-compression/expansion entry filter on top of the live config
    (stall+slope+regime). Run: python3 backtest.py squeeze  ('fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators..."); ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    idx_close = _fetch_index_close(force=force)
    regime = _regime_map(idx_close, 50) if idx_close is not None else None
    P = dict(DEFAULT_PARAMS); P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 2.5
    print()
    print("OOS %s -> %s, %d symbols" % (split.date(), all_dates[-1].date(), len(data)))

    def run(sqz=False, smax=0.03, lb=3):
        closed, eq = backtest_strategy(
            data, ind, "discount", P, date_from=split, exit_mode="atr",
            trail_mode="none", use_target=True, stall_exit=True,
            pos_slope_entry=True, market_regime=regime,
            squeeze_entry=sqz, sqz_max=smax, sqz_lookback=lb)
        return metrics(closed, eq)

    def line(tag, m):
        if not m:
            print("  %-30s   (no trades)" % tag); return
        print("  %-30s PF %5.2f  win %5.1f  ret %+7.1f  maxDD %6.1f  n %4d" % (
            tag, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))

    print()
    print("=" * 78)
    print("EMA-SQUEEZE ENTRY on top of live config (stall + slope + regime)")
    print("=" * 78)
    line("live config (no squeeze)", run(sqz=False))
    line("+ squeeze 3%/lb3", run(sqz=True, smax=0.03, lb=3))

    print()
    print("=" * 78)
    print("SQZ_MAX SWEEP (how 'close' the EMAs must be; lookback=3)")
    print("=" * 78)
    for smax in [0.02, 0.03, 0.04, 0.05]:
        line("sqz_max %.0f%%" % (smax * 100), run(sqz=True, smax=smax, lb=3))

    print()
    print("=" * 78)
    print("LOOKBACK SWEEP (bars to measure divergence; sqz_max=3%)")
    print("=" * 78)
    for lb in [1, 3, 5]:
        line("lookback %d bars" % lb, run(sqz=True, smax=0.03, lb=lb))

    print()
    print("=" * 78); print("READ"); print("=" * 78)
    print("  Squeeze = EMAs stacked, still within sqz_max of each other, and the")
    print("  9-vs-50 spread WIDER than 'lookback' bars ago (compression now expanding).")
    print("  It is an extra filter so it CUTS trade count - watch n. Fewer trades = wider")
    print("  error bars. Judge each line against 'live config (no squeeze)', not alone.")


def squeeze2_focus():
    """Make the EMA-compression idea LESS selective: test it as the entry TRIGGER
    (not a filter on the pullback), expansion-only, as a union, and as a ranking
    bonus. Run: python3 backtest.py squeeze2  ('fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators..."); ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    idx_close = _fetch_index_close(force=force)
    regime = _regime_map(idx_close, 50) if idx_close is not None else None
    P = dict(DEFAULT_PARAMS); P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 2.5
    print()
    print("OOS %s -> %s, %d symbols" % (split.date(), all_dates[-1].date(), len(data)))

    def run(mode="discount", sqz=False, smax=0.03, lb=3, tight=True, bonus=False):
        closed, eq = backtest_strategy(
            data, ind, "discount", P, date_from=split, exit_mode="atr",
            trail_mode="none", use_target=True, stall_exit=True,
            pos_slope_entry=True, market_regime=regime,
            squeeze_entry=sqz, sqz_max=smax, sqz_lookback=lb,
            entry_mode=mode, sqz_tight=tight, sqz_score_bonus=bonus)
        return metrics(closed, eq)

    def line(tag, m):
        if not m:
            print("  %-40s   (no trades)" % tag); return
        print("  %-40s PF %5.2f  win %5.1f  ret %+7.1f  maxDD %6.1f  n %4d" % (
            tag, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))

    print(); print("=" * 84)
    print("MAKING THE COMPRESSION IDEA LESS SELECTIVE (all on stall + slope + regime)")
    print("=" * 84)
    line("baseline: discount entry", run())
    print("  -- squeeze AS the entry trigger (drops the pullback requirement) --")
    for smax in [0.03, 0.05, 0.08]:
        line("squeeze-trigger tight %.0f%%" % (smax * 100), run(mode="squeeze", sqz=True, smax=smax))
    line("squeeze-trigger expansion-only", run(mode="squeeze", sqz=True, tight=False))
    print("  -- union: take EITHER a pullback OR a squeeze --")
    for smax in [0.04, 0.06]:
        line("discount OR squeeze %.0f%%" % (smax * 100), run(mode="either", sqz=True, smax=smax))
    print("  -- squeeze as a ranking BONUS (keeps all discount trades) --")
    line("discount + squeeze score-bonus", run(bonus=True))

    print(); print("=" * 84); print("READ"); print("=" * 84)
    print("  Compare every line to 'baseline: discount entry'. A real win must beat its")
    print("  PF AND its return WITHOUT collapsing n - high PF at tiny n is still noise.")
    print("  squeeze-trigger = enter on compression->expansion instead of the pullback.")
    print("  OR = widest net (most trades). score-bonus = same trades, squeeze ranked first.")


def sqzrobust_focus():
    """Full robustness gauntlet for the squeeze-TRIGGER entry (compression ->
    expansion replacing the pullback) - the candidate that beat baseline. Sweeps
    lookback, sqz_max, regime MA, in- vs out-of-sample, and components.
    Run: python3 backtest.py sqzrobust  ('fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators..."); ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    idx_close = _fetch_index_close(force=force)
    P = dict(DEFAULT_PARAMS); P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 2.5
    print()
    print("Split %s | in-sample %s->%s | OOS %s->%s | %d symbols" % (
        split.date(), all_dates[0].date(), split.date(),
        split.date(), all_dates[-1].date(), len(data)))

    def run(ma=50, smax=0.05, lb=3, stall=True, slope=True, d_from="OOS", d_to=None):
        df_ = split if d_from == "OOS" else d_from
        mr = _regime_map(idx_close, ma) if (ma and idx_close is not None) else None
        closed, eq = backtest_strategy(
            data, ind, "discount", P, date_from=df_, date_to=d_to,
            exit_mode="atr", trail_mode="none", use_target=True,
            stall_exit=stall, pos_slope_entry=slope, market_regime=mr,
            squeeze_entry=True, sqz_max=smax, sqz_lookback=lb,
            entry_mode="squeeze", sqz_tight=True)
        return metrics(closed, eq)

    def line(tag, m):
        if not m:
            print("  %-32s   (no trades)" % tag); return
        print("  %-32s PF %5.2f  win %5.1f  ret %+7.1f  maxDD %6.1f  n %4d" % (
            tag, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))

    print(); print("=" * 82)
    print("1) LOOKBACK SWEEP  (squeeze-trigger, sqz_max=5%, regime=50, OOS)")
    print("=" * 82)
    for lb in [1, 2, 3, 5, 8]:
        line("lookback %d" % lb, run(lb=lb))

    print(); print("=" * 82)
    print("2) SQZ_MAX SWEEP  (squeeze-trigger, lookback=3, regime=50, OOS)")
    print("=" * 82)
    for smax in [0.03, 0.04, 0.05, 0.06, 0.08]:
        line("sqz_max %.0f%%" % (smax * 100), run(smax=smax))

    print(); print("=" * 82)
    print("3) REGIME MA BAND  (squeeze-trigger 5%/lb3; is 50 special?)")
    print("=" * 82)
    for ma in [0, 40, 50, 60, 100, 200]:
        line("no regime" if ma == 0 else "Nifty > %dDMA" % ma, run(ma=ma))

    print(); print("=" * 82)
    print("4) IN-SAMPLE vs OUT-OF-SAMPLE  (squeeze-trigger 5%/lb3/regime50)")
    print("=" * 82)
    line("in-sample (train half)", run(d_from=None, d_to=split))
    line("out-of-sample (test half)", run(d_from="OOS"))

    print(); print("=" * 82)
    print("5) COMPONENT CHECK  (squeeze-trigger 5%/lb3, OOS)")
    print("=" * 82)
    line("squeeze + stall + slope + regime", run())
    line("  drop regime", run(ma=0))
    line("  drop stall (RSI exit back)", run(stall=False))
    line("  drop slope", run(slope=False))

    print(); print("=" * 82); print("READ"); print("=" * 82)
    print("  To wire it in, I want: PF > ~1.2 across the lookback AND sqz_max bands (not")
    print("  one cell), the regime band holding, and IN-SAMPLE and OOS BOTH green. If")
    print("  in-sample is strong but OOS weak -> overfit. ~80 trades: error bars are real.")


def sqzexit_focus():
    """Design the EXIT for the squeeze-trigger entry: fixed TP/SL grid, stall, and
    trailing variants, OOS + in-sample, to pick the full strategy's exits.
    Run: python3 backtest.py sqzexit  ('fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators..."); ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    idx_close = _fetch_index_close(force=force)
    regime = _regime_map(idx_close, 50) if idx_close is not None else None
    print()
    print("Squeeze entry (5%%/lb3) + regime50, no slope. OOS %s -> %s, %d symbols" % (
        split.date(), all_dates[-1].date(), len(data)))

    def run(stop=1.5, tgt=2.5, stall=True, trail="none", use_tgt=True,
            d_from="OOS", d_to=None):
        df_ = split if d_from == "OOS" else d_from
        P2 = dict(DEFAULT_PARAMS); P2["ATR_STOP_MULT"] = stop; P2["ATR_TARGET_MULT"] = tgt
        closed, eq = backtest_strategy(
            data, ind, "discount", P2, date_from=df_, date_to=d_to,
            exit_mode="atr", trail_mode=trail, use_target=use_tgt,
            stall_exit=stall, pos_slope_entry=False, market_regime=regime,
            squeeze_entry=True, sqz_max=0.05, sqz_lookback=3,
            entry_mode="squeeze", sqz_tight=True)
        return metrics(closed, eq)

    def line(tag, m):
        if not m:
            print("  %-34s   (no trades)" % tag); return
        print("  %-34s PF %5.2f  win %5.1f  ret %+7.1f  maxDD %6.1f  n %4d" % (
            tag, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))

    print(); print("=" * 82)
    print("1) EXIT TYPE  (stop 1.5 / target 2.5 base)")
    print("=" * 82)
    line("stall + target (current)", run(stall=True, trail="none", use_tgt=True))
    line("target only (no stall)", run(stall=False, trail="none", use_tgt=True))
    line("trail 1xATR, no target", run(stall=False, trail="trail", use_tgt=False))
    line("chandelier 2xATR, no target", run(stall=False, trail="atr_trail", use_tgt=False))
    line("breakeven + target", run(stall=False, trail="breakeven", use_tgt=True))
    line("stall + trail 1xATR + target", run(stall=True, trail="trail", use_tgt=True))

    print(); print("=" * 82)
    print("2) TARGET WIDTH  (stop 1.5, target only, no stall)")
    print("=" * 82)
    for tgt in [2.0, 2.5, 3.0, 3.5]:
        line("target %.1fxATR" % tgt, run(stop=1.5, tgt=tgt, stall=False, use_tgt=True))

    print(); print("=" * 82)
    print("3) STOP WIDTH  (target 2.5, target only, no stall)")
    print("=" * 82)
    for stop in [1.0, 1.5, 2.0]:
        line("stop %.1fxATR" % stop, run(stop=stop, tgt=2.5, stall=False, use_tgt=True))

    print(); print("=" * 82)
    print("4) STALL + wider target  (stop 1.5)")
    print("=" * 82)
    for tgt in [2.5, 3.0, 3.5]:
        line("stall + target %.1f" % tgt, run(stop=1.5, tgt=tgt, stall=True))

    print(); print("=" * 82)
    print("5) IN-SAMPLE vs OOS  (stall + 1.5/2.5 - the current pick)")
    print("=" * 82)
    line("in-sample (train half)", run(stall=True, d_from=None, d_to=split))
    line("out-of-sample (test half)", run(stall=True, d_from="OOS"))

    print(); print("=" * 82); print("READ"); print("=" * 82)
    print("  Pick the exit by: good PF/return with LOW drawdown across a BAND (not one")
    print("  cell), in-sample and OOS both green. Trailing failed for the pullback entry -")
    print("  this checks whether the momentum (squeeze) entry likes it better.")


def adr_focus():
    """Test an ADR% (avg daily range) >= threshold filter on the squeeze strategy -
    'only high-movement stocks'. Run: python3 backtest.py adr  ('fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators..."); ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    idx_close = _fetch_index_close(force=force)
    regime = _regime_map(idx_close, 50) if idx_close is not None else None
    P = dict(DEFAULT_PARAMS); P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 3.0
    print()
    print("Squeeze 5%%/lb3 + regime50, stop1.5/tgt3.0. OOS %s -> %s, %d symbols" % (
        split.date(), all_dates[-1].date(), len(data)))

    def run(adr=0.0, d_from="OOS", d_to=None):
        df_ = split if d_from == "OOS" else d_from
        closed, eq = backtest_strategy(
            data, ind, "discount", P, date_from=df_, date_to=d_to,
            exit_mode="atr", trail_mode="none", use_target=True,
            stall_exit=False, pos_slope_entry=False, market_regime=regime,
            squeeze_entry=True, sqz_max=0.05, sqz_lookback=3,
            entry_mode="squeeze", sqz_tight=True, min_adr=adr)
        return metrics(closed, eq)

    def line(tag, m):
        if not m:
            print("  %-22s   (no trades)" % tag); return
        print("  %-22s PF %5.2f  win %5.1f  ret %+7.1f  maxDD %6.1f  n %4d" % (
            tag, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))

    print(); print("=" * 78)
    print("ADR% FILTER SWEEP (high-movement stocks only), OOS")
    print("=" * 78)
    for a in [0.0, 2.0, 3.0, 3.5, 4.0, 5.0]:
        line(("no ADR filter" if a == 0 else "ADR >= %.1f%%" % a), run(adr=a))

    print(); print("=" * 78)
    print("IN-SAMPLE vs OOS at ADR >= 3.5%")
    print("=" * 78)
    line("in-sample (train)", run(adr=3.5, d_from=None, d_to=split))
    line("out-of-sample (test)", run(adr=3.5, d_from="OOS"))

    print(); print("=" * 78); print("READ"); print("=" * 78)
    print("  ADR% = avg daily High/Low range over 20 days. Higher threshold = fewer,")
    print("  higher-movement stocks. Want better PF/return WITHOUT collapsing n, holding")
    print("  across the sweep and in BOTH samples. Compare each line to 'no ADR filter'.")


def tight_focus():
    """Test a TIGHT squeeze (EMAs within ~1%) with relaxed momentum context so it
    still gets trades. A real coil is low-ADX, so strict ADX>20 fights it.
    Run: python3 backtest.py tight  ('fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators..."); ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    idx_close = _fetch_index_close(force=force)
    regime = _regime_map(idx_close, 50) if idx_close is not None else None
    print()
    print("Tight-squeeze test, squeeze entry + regime50, stop1.5/tgt3.0.")
    print("OOS %s -> %s, %d symbols" % (split.date(), all_dates[-1].date(), len(data)))

    def run(smax, wkrsi, adx):
        P = dict(DEFAULT_PARAMS)
        P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 3.0
        P["WEEKLY_RSI_MIN"] = wkrsi; P["MIN_ADX"] = adx
        closed, eq = backtest_strategy(
            data, ind, "discount", P, date_from=split, exit_mode="atr",
            trail_mode="none", use_target=True, stall_exit=False,
            pos_slope_entry=False, market_regime=regime,
            squeeze_entry=True, sqz_max=smax, sqz_lookback=3,
            entry_mode="squeeze", sqz_tight=True, min_adr=2.0)
        return metrics(closed, eq)

    def line(tag, m):
        if not m:
            print("  %-30s   (no trades)" % tag); return
        print("  %-30s PF %5.2f  win %5.1f  ret %+7.1f  maxDD %6.1f  n %4d" % (
            tag, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))

    for smax in [0.005, 0.01, 0.015, 0.02]:
        print(); print("=" * 80)
        print("SQUEEZE <= %.1f%% (relax context to keep trades)" % (smax * 100))
        print("=" * 80)
        line("strict  (wRSI>60, ADX>20)", run(smax, 60, 20))
        line("relaxed (wRSI>50, ADX>15)", run(smax, 50, 15))
        line("loose   (wRSI>45, ADX>10)", run(smax, 45, 10))
        line("coil    (wRSI>45, ADX>0)",  run(smax, 45, 0))

    print(); print("=" * 80); print("READ"); print("=" * 80)
    print("  Tighter squeeze = fewer setups (watch n). Relaxing wRSI/ADX adds trades.")
    print("  A true coil has LOW ADX, so 'loose'/'coil' rows matter most at <=1%.")
    print("  Need PF > ~1.1 AND enough n (~40+) to trust. If even the loosest 1% row")
    print("  can't clear ~30 trades, 1% is too tight for the Nifty 500 - I'll say so.")



def ext_focus():
    """Test an EXTENSION cap: reject entries where price has already run too far
    above its EMA21 (the move already happened). On the live squeeze config.
    Run: python3 backtest.py ext  ('fresh' to refetch)."""
    force = len(sys.argv) > 2 and sys.argv[2] == "fresh"
    data = _load_or_fetch(force=force)
    if len(data) < 30:
        print("Not enough data - aborting."); sys.exit(1)
    print("Building indicators..."); ind = build_indicators(data)
    all_dates = sorted(set().union(*[set(df.index) for df in data.values()]))
    split = all_dates[int(len(all_dates) * 0.66)]
    idx_close = _fetch_index_close(force=force)
    regime = _regime_map(idx_close, 50) if idx_close is not None else None
    P = dict(DEFAULT_PARAMS); P["ATR_STOP_MULT"] = 1.5; P["ATR_TARGET_MULT"] = 3.0
    print()
    print("Live squeeze (5%/lb3) + regime50 + ADR2, stop1.5/tgt3.0.")
    print("OOS %s -> %s, %d symbols" % (split.date(), all_dates[-1].date(), len(data)))

    def run(mx, d_from="OOS", d_to=None):
        df_ = split if d_from == "OOS" else d_from
        closed, eq = backtest_strategy(
            data, ind, "discount", P, date_from=df_, date_to=d_to,
            exit_mode="atr", trail_mode="none", use_target=True, stall_exit=False,
            pos_slope_entry=False, market_regime=regime, squeeze_entry=True,
            sqz_max=0.05, sqz_lookback=3, entry_mode="squeeze", sqz_tight=True,
            min_adr=2.0, max_ext=mx)
        return metrics(closed, eq)

    def line(tag, m):
        if not m:
            print("  %-26s   (no trades)" % tag); return
        print("  %-26s PF %5.2f  win %5.1f  ret %+7.1f  maxDD %6.1f  n %4d" % (
            tag, m["pf"], m["win_rate"], m["ret_pct"], m["max_dd"], m["trades"]))

    print(); print("=" * 80)
    print("EXTENSION CAP SWEEP (reject if price already > X%% above EMA21), OOS")
    print("=" * 80)
    for mx in [0.0, 4.0, 6.0, 8.0, 10.0, 12.0]:
        line(("no cap" if mx == 0 else "price <= EMA21 +%.0f%%" % mx), run(mx))

    print(); print("=" * 80)
    print("IN-SAMPLE vs OOS at the tightest cap that keeps trades")
    print("=" * 80)
    line("in-sample +6%", run(6.0, d_from=None, d_to=split))
    line("out-of-sample +6%", run(6.0, d_from="OOS"))

    print(); print("=" * 80); print("READ"); print("=" * 80)
    print("  Lower cap = only buy stocks still near their base (not yet run).")
    print("  Want higher win-rate/PF than 'no cap' WITHOUT gutting n, holding in both")
    print("  samples. This is the right fix for 'already ran' - not a tighter EMA spread.")



if __name__ == "__main__":
    arg = sys.argv[1] if len(sys.argv) > 1 else ""
    if arg == "trail":
        trail_focus()
    elif arg == "stall":
        stall_focus()
    elif arg == "robust":
        robustness()
    elif arg == "squeeze":
        squeeze_focus()
    elif arg == "squeeze2":
        squeeze2_focus()
    elif arg == "sqzrobust":
        sqzrobust_focus()
    elif arg == "sqzexit":
        sqzexit_focus()
    elif arg == "adr":
        adr_focus()
    elif arg == "tight":
        tight_focus()
    elif arg == "ext":
        ext_focus()
    else:
        main()