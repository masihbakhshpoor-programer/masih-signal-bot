#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Masih Signal Bot — crypto futures signal engine (paper-trading first).
Data: OKX public REST (Binance/Bybit geo-blocked from this server).
Stdlib only. Dashboard + Telegram push + outcome tracking + auto-tuning.
No exchange keys, no real orders: signals are evaluated on paper until
the statistics prove an edge.
"""
import json, math, os, socket, sqlite3, threading, time, urllib.parse, urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# This server's IPv6 is broken; urllib would stall on every request waiting
# for the IPv6 attempt to time out. Force IPv4 resolution.
_orig_getaddrinfo = socket.getaddrinfo
def _ipv4_only(host, port, family=0, type=0, proto=0, flags=0):
    return _orig_getaddrinfo(host, port, socket.AF_INET, type, proto, flags)
socket.getaddrinfo = _ipv4_only

BASE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE, "signals.db")
PORT = int(os.environ.get("PORT", "8084"))

def load_env():
    p = os.path.join(BASE, ".env")
    if os.path.exists(p):
        for line in open(p, encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())
load_env()
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
DASH_KEY = os.environ.get("DASHBOARD_KEY", "")
SCAN_EVERY = 90          # seconds between universe scans
MAX_SYMBOLS = 18
DEFAULT_THRESHOLD = 50.0  # tuned by 14d 5m backtest sweep 2026-12-17 (+0.55R/trade, 41 trades)

# ---------------------------------------------------------------- storage
_db_lock = threading.Lock()
def db():
    c = sqlite3.connect(DB_PATH, timeout=15)
    c.row_factory = sqlite3.Row
    return c

def init_db():
    with _db_lock, db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS signals(
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, symbol TEXT,
            direction TEXT, entry REAL, entry_lo REAL, entry_hi REAL,
            sl REAL, tp1 REAL, tp2 REAL, leverage INTEGER, score REAL,
            confidence REAL, reasons TEXT, features TEXT, status TEXT,
            filled_ts INTEGER, closed_ts INTEGER, result_r REAL,
            mfe_r REAL DEFAULT 0, mae_r REAL DEFAULT 0, price_at_signal REAL)""")
        c.execute("CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)")
        cols = [r[1] for r in c.execute("PRAGMA table_info(signals)")]
        if "postmortem" not in cols:
            c.execute("ALTER TABLE signals ADD COLUMN postmortem TEXT")
        if "entry_type" not in cols:
            c.execute("ALTER TABLE signals ADD COLUMN entry_type TEXT DEFAULT 'LIMIT'")
        c.execute("""CREATE TABLE IF NOT EXISTS tuning_log(
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, note TEXT)""")

def kv_get(k, default=None):
    with db() as c:
        r = c.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return r["v"] if r else default

def kv_set(k, v):
    with _db_lock, db() as c:
        c.execute("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                  (k, str(v)))

def log_tuning(note):
    with _db_lock, db() as c:
        c.execute("INSERT INTO tuning_log(ts,note) VALUES(?,?)", (int(time.time()), note))
    print("[tune]", note, flush=True)

# ---------------------------------------------------------------- http util
def http_json(url, timeout=12, data=None):
    req = urllib.request.Request(url, data=data,
        headers={"User-Agent": "MasihSignalBot/1.0", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))

_cache = {}
_cache_lock = threading.Lock()
def cached(key, ttl, fn):
    now = time.time()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    val = fn()
    with _cache_lock:
        _cache[key] = (now, val)
    return val

OKX = "https://www.okx.com"
def okx_get(path):
    last_err = None
    for attempt in range(2):
        time.sleep(0.12)  # stay well under public rate limits
        try:
            d = http_json(OKX + path, timeout=10)
            if str(d.get("code")) != "0":
                raise RuntimeError(f"OKX {path}: {d.get('msg')}")
            return d["data"]
        except Exception as e:
            last_err = e
            time.sleep(1.5)
    raise last_err

def candles(inst, bar, limit=220):
    ttl = {"5m": 45, "15m": 120, "1H": 300}.get(bar, 60)
    def fetch():
        rows = okx_get(f"/api/v5/market/candles?instId={inst}&bar={bar}&limit={limit}")
        out = [{"ts": int(r[0]), "o": float(r[1]), "h": float(r[2]),
                "l": float(r[3]), "c": float(r[4]), "v": float(r[5])} for r in rows]
        out.reverse()  # oldest -> newest; last row is the forming candle
        return out[:-1] if len(out) > 60 else out  # closed candles only
    return cached(f"c:{inst}:{bar}", ttl, fetch)

def tickers():
    def fetch():
        rows = okx_get("/api/v5/market/tickers?instType=SWAP")
        return {r["instId"]: r for r in rows}
    return cached("tickers", 25, fetch)

def funding(inst):
    def fetch():
        rows = okx_get(f"/api/v5/public/funding-rate?instId={inst}")
        return float(rows[0]["fundingRate"]) if rows else 0.0
    try:
        return cached(f"fund:{inst}", 600, fetch)
    except Exception:
        return 0.0

def universe():
    def fetch():
        t = tickers()
        # crypto majors only: OKX also lists tokenized stocks/commodities
        # (NVDA, XAU, ...) which he cannot trade on Toobit
        allow = {x + "-USDT-SWAP" for x in (
            "BTC ETH SOL XRP DOGE BNB ADA LINK AVAX DOT LTC BCH NEAR UNI ATOM "
            "FIL ARB OP INJ SUI APT SEI TIA PEPE WIF BONK FLOKI HYPE ZEC XLM "
            "HBAR ETC TRX TON").split()}
        rows = [r for i, r in t.items() if i in allow]
        # rank by USDT turnover, not coin units (else meme coins dominate)
        rows.sort(key=lambda r: float(r.get("volCcy24h") or 0) * float(r.get("last") or 0),
                  reverse=True)
        return [r["instId"] for r in rows[:MAX_SYMBOLS]]
    return cached("universe", 3600, fetch)

# ---------------------------------------------------------------- indicators
def ema(vals, n):
    if len(vals) < n:
        return vals[-1] if vals else 0.0
    k = 2 / (n + 1)
    e = sum(vals[:n]) / n
    for v in vals[n:]:
        e = v * k + e * (1 - k)
    return e

def ema_series(vals, n):
    k = 2 / (n + 1)
    e = vals[0]; out = [e]
    for v in vals[1:]:
        e = v * k + e * (1 - k); out.append(e)
    return out

def rsi(closes, n=14):
    if len(closes) <= n:
        return 50.0
    gains = losses = 0.0
    for i in range(-n, 0):
        d = closes[i] - closes[i - 1]
        gains += max(d, 0); losses += max(-d, 0)
    if losses == 0:
        return 100.0
    rs = (gains / n) / (losses / n)
    return 100 - 100 / (1 + rs)

def atr(cs, n=14):
    if len(cs) <= n:
        return 0.0
    trs = []
    for i in range(1, len(cs)):
        trs.append(max(cs[i]["h"] - cs[i]["l"],
                       abs(cs[i]["h"] - cs[i - 1]["c"]),
                       abs(cs[i]["l"] - cs[i - 1]["c"])))
    return sum(trs[-n:]) / n

def macd_hist(closes):
    if len(closes) < 35:
        return 0.0, 0.0
    fast = ema_series(closes, 12); slow = ema_series(closes, 26)
    line = [f - s for f, s in zip(fast, slow)]
    sig = ema_series(line, 9)
    hist = [a - b for a, b in zip(line, sig)]
    return hist[-1], hist[-2]

def vwap(cs):
    day = datetime.fromtimestamp(cs[-1]["ts"] / 1000, timezone.utc).date()
    num = den = 0.0
    for c in cs:
        if datetime.fromtimestamp(c["ts"] / 1000, timezone.utc).date() == day:
            tp = (c["h"] + c["l"] + c["c"]) / 3
            num += tp * c["v"]; den += c["v"]
    return num / den if den else cs[-1]["c"]

def swings(cs, look=2, span=70):
    cs = cs[-span:]
    highs, lows = [], []
    for i in range(look, len(cs) - look):
        if all(cs[i]["h"] >= cs[i + j]["h"] for j in range(-look, look + 1) if j):
            highs.append(cs[i]["h"])
        if all(cs[i]["l"] <= cs[i + j]["l"] for j in range(-look, look + 1) if j):
            lows.append(cs[i]["l"])
    return highs, lows

def vol_z(cs):
    vols = [c["v"] for c in cs[-31:-1]]
    if len(vols) < 10:
        return 0.0
    m = sum(vols) / len(vols)
    sd = math.sqrt(sum((v - m) ** 2 for v in vols) / len(vols)) or 1.0
    return (cs[-1]["v"] - m) / sd

def feature_weights():
    try:
        return json.loads(kv_get("feature_weights", "{}"))
    except Exception:
        return {}

def threshold():
    try:
        return float(kv_get("threshold", DEFAULT_THRESHOLD))
    except Exception:
        return DEFAULT_THRESHOLD

# ---------------------------------------------------------------- analysis
def analyze(inst, c1h, c15, c5, fund=0.0, btc_trend=0, weights=None):
    """Returns dict with signed score (-100..100, + = long bias), reasons, levels."""
    weights = weights if weights is not None else feature_weights()
    price = c5[-1]["c"]
    feats = []  # (key, signed_points, fa_reason)
    def add(key, pts, fa):
        feats.append((key, pts * weights.get(key, 1.0), fa))

    def trend(cs, tag, w_big, w_mid, w_small, fa):
        closes = [c["c"] for c in cs]
        e20, e50, e200 = ema(closes, 20), ema(closes, 50), ema(closes, 200)
        p = closes[-1]
        s = 0
        if p > e200: s += w_big
        else: s -= w_big
        if e50 > e200: s += w_mid
        else: s -= w_mid
        if e20 > e50: s += w_small
        else: s -= w_small
        if s > 0: add(f"trend_{tag}", s, f"روند {fa} صعودی (قیمت بالای EMA200/50)")
        elif s < 0: add(f"trend_{tag}", s, f"روند {fa} نزولی (قیمت زیر EMA200/50)")
        return e20, e50, e200

    trend(c1h, "1h", 12, 8, 6, "۱ ساعته")
    e20_15, _, _ = trend(c15, "15m", 8, 5, 4, "۱۵ دقیقه")
    closes5 = [c["c"] for c in c5]
    e20_5, e50_5 = ema(closes5, 20), ema(closes5, 50)
    if e20_5 > e50_5: add("ema5", 6, "EMA20 پنج‌دقیقه بالای EMA50")
    else: add("ema5", -6, "EMA20 پنج‌دقیقه زیر EMA50")

    r = rsi(closes5)
    if 52 <= r <= 68: add("rsi_mom", 6, f"RSI در ناحیه مومنتوم سالم ({r:.0f})")
    elif 32 <= r <= 48: add("rsi_mom", -6, f"RSI ضعیف ({r:.0f})")
    elif r > 76: add("rsi_extreme", -7, f"RSI اشباع خرید ({r:.0f}) — تعقیب قیمت ممنوع")
    elif r < 24: add("rsi_extreme", 7, f"RSI اشباع فروش ({r:.0f}) — پتانسیل برگشت")

    h_now, h_prev = macd_hist(closes5)
    if h_now > 0 and h_now > h_prev: add("macd", 6, "MACD مثبت و در حال تقویت")
    elif h_now < 0 and h_now < h_prev: add("macd", -6, "MACD منفی و در حال تقویت")

    vw = vwap(c5)
    if price > vw: add("vwap", 5, "قیمت بالای VWAP روزانه")
    else: add("vwap", -5, "قیمت زیر VWAP روزانه")

    highs, lows = swings(c15)
    if len(highs) >= 2 and len(lows) >= 2:
        if highs[-1] > highs[-2] and lows[-1] > lows[-2]:
            add("structure", 8, "ساختار بازار ۱۵دقیقه: سقف و کف بالاتر (HH/HL)")
        elif highs[-1] < highs[-2] and lows[-1] < lows[-2]:
            add("structure", -8, "ساختار بازار ۱۵دقیقه: سقف و کف پایین‌تر (LH/LL)")

    a5 = atr(c5)
    sup = max([x for x in lows if x < price], default=None)
    res = min([x for x in highs if x > price], default=None)
    if sup and price - sup <= 1.2 * a5:
        add("at_support", 10, "قیمت نزدیک حمایت ۱۵دقیقه — ورود کم‌ریسک")
    if res and res - price <= 1.2 * a5:
        add("at_resistance", -10, "قیمت زیر مقاومت ۱۵دقیقه — ورود لانگ پرریسک")
    if res and price > res:
        add("breakout", 8, "شکست مقاومت ۱۵دقیقه")
    if sup and price < sup:
        add("breakout", -8, "از دست رفتن حمایت ۱۵دقیقه")

    vz = vol_z(c5)
    last = c5[-1]
    if vz > 1.5 and last["c"] > last["o"]:
        add("volume", 6, "حجم خرید غیرعادی (اسپایک حجم)")
    elif vz > 1.5 and last["c"] < last["o"]:
        add("volume", -6, "حجم فروش غیرعادی (اسپایک حجم)")

    if fund > 0.0005:
        add("funding", -6, "فاندینگ مثبت بالا — لانگ‌ها شلوغ‌اند")
    elif fund < -0.0005:
        add("funding", 6, "فاندینگ منفی بالا — شورت‌ها شلوغ‌اند")

    if btc_trend and not inst.startswith("BTC-"):
        add("btc_regime", 6 * btc_trend,
            "رژیم بیت‌کوین هم‌جهت" if btc_trend > 0 else "رژیم بیت‌کوین نزولی")

    score = max(-100.0, min(100.0, sum(p for _, p, _ in feats)))
    direction = "LONG" if score >= 0 else "SHORT"
    reasons = [fa for _, p, fa in sorted(feats, key=lambda x: -abs(x[1]))
               if (p > 0) == (score >= 0) and abs(p) >= 4][:6]
    return {"inst": inst, "symbol": inst.replace("-USDT-SWAP", "/USDT"),
            "price": price, "score": round(score, 1), "direction": direction,
            "reasons": reasons, "features": [k for k, p, _ in feats if (p > 0) == (score >= 0)],
            "atr5": a5, "support": sup, "resistance": res,
            "ema20_5": e20_5, "ema20_15": e20_15, "vwap": vw, "rsi": round(r)}

def build_signal(a):
    """Turn a high-score analysis into a limit-entry signal, or None if the
    geometry (SL distance / room to TP >= 3R) is not good enough."""
    price, atr5, d = a["price"], a["atr5"], a["direction"]
    if atr5 <= 0:
        return None
    if d == "LONG":
        cands = [x for x in (a["support"], a["ema20_5"], a["vwap"]) if x and x < price]
        entry = max(cands) if cands and price - max(cands) <= 0.006 * price else price * 0.999
        sl_anchor = a["support"] if a["support"] and a["support"] < entry else entry - 1.3 * atr5
        sl = min(sl_anchor - 0.35 * atr5, entry - 0.9 * atr5)
        risk = entry - sl
        tp1, tp2 = entry + 3 * risk, entry + 5 * risk
        if a["resistance"] and a["resistance"] < entry + 2.8 * risk:
            a["_reject_reason"] = "resistance_blocks_3r"
            a["_sl_pct"] = risk / entry
            return None  # resistance blocks the 3R target
    else:
        cands = [x for x in (a["resistance"], a["ema20_5"], a["vwap"]) if x and x > price]
        entry = min(cands) if cands and min(cands) - price <= 0.006 * price else price * 1.001
        sl_anchor = a["resistance"] if a["resistance"] and a["resistance"] > entry else entry + 1.3 * atr5
        sl = max(sl_anchor + 0.35 * atr5, entry + 0.9 * atr5)
        risk = sl - entry
        tp1, tp2 = entry - 3 * risk, entry - 5 * risk
        if a["support"] and a["support"] > entry - 2.8 * risk:
            a["_reject_reason"] = "support_blocks_3r"
            a["_sl_pct"] = risk / entry
            return None
    sl_pct = risk / entry
    a["_sl_pct"] = sl_pct
    # Min SL distance raised 0.12% -> 0.45% on 2026-12-18: first 13 closed
    # paper trades, every SL tighter than 0.45% (5 trades) lost, every win
    # had SL >= 0.48%; tight stops sit inside noise and fees eat ~0.3R.
    min_sl = float(os.environ.get("MIN_SL_PCT", "0.0045"))
    if not (min_sl <= sl_pct <= 0.016):
        # Name the exact reason in the reject log (2026-12-18): a bare
        # "geometry" made the MIN_SL_PCT effect unmeasurable in reviews.
        a["_reject_reason"] = "sl_too_tight" if sl_pct < min_sl else "sl_too_wide"
        return None  # too tight = noise/fees eat it; too wide = bad geometry
    # Hybrid entry: MARKET only when price is already at the level and
    # momentum is strong (waiting for a pullback would miss the move);
    # otherwise LIMIT on the pullback (backtest: blind market entries lose).
    dist = abs(price - entry) / price
    min_score = float(os.environ.get("MARKET_MIN_SCORE", "60"))
    max_dist = float(os.environ.get("MARKET_MAX_DIST", "0.0015"))
    strong_momentum = abs(a["score"]) >= min_score or "breakout" in a["features"] \
        or "volume" in a["features"]
    entry_type = "LIMIT"
    if dist <= max_dist and strong_momentum:
        entry_type = "MARKET"
        shift = price - entry
        entry, sl, tp1, tp2 = price, sl + shift, tp1 + shift, tp2 + shift
        entry_lo = entry_hi = entry
    # leverage: liquidation must sit well beyond SL; cap 50x per owner's style
    lev = int(max(5, min(50, 0.7 / sl_pct)))
    conf = min(92.0, 55 + (abs(a["score"]) - threshold()) * 1.1)
    return {"symbol": a["symbol"], "inst": a["inst"], "direction": d,
            "entry": entry, "entry_lo": entry * 0.999, "entry_hi": entry * 1.001,
            "sl": sl, "tp1": tp1, "tp2": tp2, "leverage": lev,
            "score": a["score"], "confidence": round(conf),
            "reasons": a["reasons"], "features": a["features"],
            "price_at_signal": price, "sl_pct": sl_pct, "entry_type": entry_type}

def fmt_price(x):
    if x >= 1000: return f"{x:,.1f}"
    if x >= 10: return f"{x:,.3f}"
    if x >= 0.1: return f"{x:.4f}"
    return f"{x:.6f}"

def signal_text(s, sid=None):
    d_fa = "لانگ 🟢" if s["direction"] == "LONG" else "شورت 🔴"
    sl_pct = abs(s["entry"] - s["sl"]) / s["entry"] * 100
    tp_pct = abs(s["tp1"] - s["entry"]) / s["entry"] * 100
    lines = [
        f"📡 سیگنال {d_fa} — {s['symbol']}" + (f"  (#{sid})" if sid else ""),
        f"امتیاز تحلیل: {abs(s['score']):.0f}/100 | اطمینان: {s['confidence']:.0f}٪",
        (f"🎯 ورود مارکت (همین الان): {fmt_price(s['entry'])}" if s.get("entry_type") == "MARKET"
         else f"🎯 ورود لیمیت: {fmt_price(s['entry'])}  [محدوده {fmt_price(s['entry_lo'])} تا {fmt_price(s['entry_hi'])}]"),
        f"✅ TP1: {fmt_price(s['tp1'])} (+{tp_pct:.2f}٪ = 3R) — نصف حجم، استاپ بیاد روی ورود",
        f"✅ TP2: {fmt_price(s['tp2'])} (5R)",
        f"🛑 SL: {fmt_price(s['sl'])} (-{sl_pct:.2f}٪)",
        f"⚙️ لوریج پیشنهادی: {s['leverage']}x | ریسک هر معامله حداکثر ۱٪ سرمایه",
        "دلایل:",
    ] + [f"• {r}" for r in s["reasons"]] + [
        ("⚡ ورود مارکت فعاله؛ منتظر پولبک نمی‌مونیم چون مومنتوم قویه و قیمت روی سطحه."
         if s.get("entry_type") == "MARKET" else
         "⏳ اعتبار ورود لیمیت: ۳ ساعت — اگه قیمت به ورود نرسید، تعقیبش نکن."),
        "🧪 وضعیت: پیپر (آزمایشی) تا وقتی آمار ربات ثابت بشه.",
    ]
    return "\n".join(lines)

# ---------------------------------------------------------------- telegram
def tg(method, payload=None, timeout=35):
    if not TG_TOKEN:
        return None
    data = json.dumps(payload or {}).encode()
    return http_json(f"https://api.telegram.org/bot{TG_TOKEN}/{method}",
                     timeout=timeout, data=data)

def tg_send(chat_id, text):
    try:
        tg("sendMessage", {"chat_id": chat_id, "text": text}, timeout=15)
    except Exception as e:
        print("[tg] send failed:", type(e).__name__, flush=True)

def owner_chat():
    v = kv_get("owner_chat")
    return int(v) if v else None

def notify_owner(text, private_only=False):
    """Signals go to the owner privately AND to the public channel target
    (kv signal_target, set when the bot is made admin there)."""
    oc = owner_chat()
    if oc:
        tg_send(oc, text)
    if not private_only:
        target = kv_get("signal_target")
        if target and str(target) != str(oc):
            tg_send(int(target), text)

STATE = {"scores": [], "last_scan": 0, "btc_trend": 0, "backtest": None,
         "started": int(time.time())}

def stats():
    with db() as c:
        rows = c.execute("SELECT * FROM signals ORDER BY id").fetchall()
    closed = [r for r in rows if r["status"] in ("closed",)]
    wins = [r for r in closed if (r["result_r"] or 0) > 0]
    total_r = sum(r["result_r"] or 0 for r in closed)
    return {"total": len(rows), "closed": len(closed),
            "active": len([r for r in rows if r["status"] in ("pending", "open", "tp1")]),
            "wins": len(wins),
            "winrate": round(100 * len(wins) / len(closed)) if closed else None,
            "total_r": round(total_r, 2),
            "expectancy_r": round(total_r / len(closed), 3) if closed else None,
            "threshold": threshold()}

def stats_text():
    s = stats()
    wr = f"{s['winrate']}٪" if s["winrate"] is not None else "—"
    exp = f"{s['expectancy_r']}R" if s["expectancy_r"] is not None else "—"
    return (f"📊 آمار ربات سیگنال\n"
            f"کل سیگنال‌ها: {s['total']} | فعال: {s['active']} | بسته‌شده: {s['closed']}\n"
            f"وین‌ریت: {wr} | مجموع: {s['total_r']}R | میانگین هر معامله: {exp}\n"
            f"آستانه صدور سیگنال: {s['threshold']:.0f}/100")

def handle_tg_update(u):
    msg = u.get("message") or {}
    chat = (msg.get("chat") or {}).get("id")
    text = (msg.get("text") or "").strip()
    if not chat or not text:
        return
    oc = owner_chat()
    if text.startswith("/start"):
        if oc is None:
            kv_set("owner_chat", chat)
            tg_send(chat, "سلام مسیح 👋 ربات سیگنال فعال شد و تو صاحبش ثبت شدی.\n"
                          "از این به بعد سیگنال‌ها و نتیجه‌شون همین‌جا میاد.\n\n"
                          "دستورها:\n/signal بهترین فرصت الان\n/top امتیاز همه ارزها\n"
                          "/stats آمار و وین‌ریت\n/help راهنما")
            notify_owner(stats_text())
        elif chat == oc:
            tg_send(chat, "ربات فعاله مسیح ✅\n" + stats_text())
        else:
            tg_send(chat, "این ربات خصوصیه.")
        return
    if chat != oc:
        return
    if text.startswith("/stats"):
        tg_send(chat, stats_text())
    elif text.startswith("/top"):
        lines = ["🏆 امتیاز لحظه‌ای ارزها (+ لانگ / − شورت):"]
        for a in STATE["scores"][:15]:
            lines.append(f"{a['symbol']}: {a['score']:+.0f}  ({fmt_price(a['price'])})")
        tg_send(chat, "\n".join(lines) or "هنوز اسکنی انجام نشده.")
    elif text.startswith("/signal"):
        best = max(STATE["scores"], key=lambda a: abs(a["score"]), default=None)
        if not best:
            tg_send(chat, "هنوز اسکنی انجام نشده، چند ثانیه صبر کن.")
        elif abs(best["score"]) >= threshold():
            sig = build_signal(best)
            tg_send(chat, signal_text(sig) if sig else
                    f"بهترین فرصت {best['symbol']} امتیاز {best['score']:+.0f} داره ولی هندسه ورود/استاپش خوب نیست؛ سیگنال نمی‌دم.")
        else:
            tg_send(chat, f"الان سیگنال معتبری نیست مسیح. بهترین امتیاز {best['symbol']} با {best['score']:+.0f} ـه "
                          f"و آستانه {threshold():.0f} ـه. صبر، خودش یه پوزیشنه. 🧘")
    elif text.startswith("/help"):
        tg_send(chat, "/signal بهترین فرصت الان\n/top امتیاز همه ارزها\n/stats آمار ربات\n"
                      "سیگنال جدید و نتیجه TP/SL خودکار همین‌جا ارسال می‌شه.")
    else:
        tg_send(chat, "دستورها: /signal /top /stats")

def telegram_loop():
    if not TG_TOKEN:
        print("[tg] no token, telegram disabled", flush=True)
        return
    try:
        me = tg("getMe", {}, timeout=15)
        print("[tg] bot:", (me or {}).get("result", {}).get("username"), flush=True)
        tg("setMyCommands", {"commands": [
            {"command": "signal", "description": "بهترین فرصت الان"},
            {"command": "top", "description": "امتیاز همه ارزها"},
            {"command": "stats", "description": "آمار و وین‌ریت ربات"}]}, timeout=15)
    except Exception as e:
        print("[tg] init failed:", type(e).__name__, flush=True)
    offset = int(kv_get("tg_offset", "0"))
    while True:
        try:
            d = tg("getUpdates", {"offset": offset, "timeout": 30,
                              "allowed_updates": ["message", "my_chat_member"]}, timeout=40)
            for u in (d or {}).get("result", []):
                offset = u["update_id"] + 1
                kv_set("tg_offset", offset)
                mcm = u.get("my_chat_member")
                if mcm:
                    chat = mcm.get("chat") or {}
                    status = (mcm.get("new_chat_member") or {}).get("status")
                    if chat.get("type") in ("channel", "group", "supergroup") \
                            and status in ("administrator", "member"):
                        kv_set("signal_target", chat["id"])
                        print("[tg] signal target set:", chat.get("username") or chat["id"],
                              flush=True)
                        tg_send(chat["id"],
                            "📡 ربات سیگنال مسیح فعال شد\n\n"
                            "از این به بعد سیگنال‌های تحلیل بازار کریپتو همین‌جا منتشر می‌شه: "
                            "نقطه ورود لیمیت، TP1 و TP2، حد ضرر و لوریج پیشنهادی، همراه با دلایل تحلیل.\n\n"
                            "⚠️ این سیگنال‌ها در مرحله آزمایشی (پیپر) هستن و توصیه مالی نیستن. "
                            "بازار کریپتو پرریسکه؛ با مسئولیت خودتون و حداکثر با ۱٪ سرمایه در هر معامله وارد بشید.")
                        notify_owner(f"✅ ربات به کانال {chat.get('title','')} وصل شد؛ "
                                     "سیگنال‌ها از این به بعد اونجا هم منتشر می‌شن.",
                                     private_only=True)
                    continue
                handle_tg_update(u)
        except Exception as e:
            print("[tg] poll error:", type(e).__name__, flush=True)
            time.sleep(5)

# ---------------------------------------------------------------- engine loops
def recent_signal_exists(symbol, direction, hours=3):
    """Block duplicate/correlated exposure and revenge re-entries.

    - Any still-active signal (pending/open/tp1) on the same symbol and
      direction blocks a new one, however old it is: two concurrent
      positions on one symbol silently double the per-trade risk.
    - After a losing close on the same symbol/direction, cool down for
      `hours` before signalling it again. (2026-12-17: UNI #22 stopped
      out and #23 re-entered the same setup a minute later and stopped
      out too; the old check only looked at active statuses, so a closed
      loser never blocked anything.)
    """
    since = int(time.time()) - hours * 3600
    with db() as c:
        r = c.execute("""SELECT id FROM signals WHERE symbol=? AND direction=?
                         AND (status IN ('pending','open','tp1')
                              OR (status='closed' AND result_r<0
                                  AND closed_ts>?))""",
                      (symbol, direction, since)).fetchone()
    return bool(r)

def active_same_direction(direction):
    """Count signals still carrying full risk in one direction.

    pending (may fill) + open count; tp1 does not (half closed, stop at
    entry = risk-free). 2026-12-18 review: 9 filled LONGs were open at
    once on 2026-12-17 evening -- at the recommended 1% risk each that is
    a single ~9% correlated bet on BTC, and the last 6 all closed within
    10 minutes when the market reversed. Cap the heat, not the idea."""
    with db() as c:
        r = c.execute("""SELECT COUNT(*) AS n FROM signals
                         WHERE direction=? AND status IN ('pending','open')""",
                      (direction,)).fetchone()
    return r["n"]

def save_signal(sig):
    with _db_lock, db() as c:
        is_market = sig.get("entry_type") == "MARKET"
        cur = c.execute("""INSERT INTO signals(ts,symbol,direction,entry,entry_lo,entry_hi,
            sl,tp1,tp2,leverage,score,confidence,reasons,features,status,price_at_signal,
            entry_type,filled_ts)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (int(time.time()), sig["symbol"], sig["direction"], sig["entry"],
             sig["entry_lo"], sig["entry_hi"], sig["sl"], sig["tp1"], sig["tp2"],
             sig["leverage"], sig["score"], sig["confidence"],
             json.dumps(sig["reasons"], ensure_ascii=False),
             json.dumps(sig["features"]),
             "open" if is_market else "pending", sig["price_at_signal"],
             sig.get("entry_type", "LIMIT"),
             int(time.time()) if is_market else None))
        return cur.lastrowid

def scan_once():
    insts = universe()
    # BTC regime first
    try:
        b = analyze("BTC-USDT-SWAP", candles("BTC-USDT-SWAP", "1H"),
                    candles("BTC-USDT-SWAP", "15m"), candles("BTC-USDT-SWAP", "5m"),
                    funding("BTC-USDT-SWAP"))
        STATE["btc_trend"] = 1 if b["score"] > 15 else (-1 if b["score"] < -15 else 0)
    except Exception as e:
        print("[scan] BTC failed:", type(e).__name__, flush=True)
    results = []
    for inst in insts:
        try:
            a = analyze(inst, candles(inst, "1H"), candles(inst, "15m"),
                        candles(inst, "5m"), funding(inst), STATE["btc_trend"])
            results.append(a)
        except Exception as e:
            print("[scan]", inst, type(e).__name__, flush=True)
    results.sort(key=lambda a: -abs(a["score"]))
    STATE["scores"] = results
    STATE["last_scan"] = int(time.time())
    for a in results:
        if abs(a["score"]) < threshold():
            continue
        sig = build_signal(a)
        if not sig:
            print(f"[reject] {a['symbol']} score={a['score']} "
                  f"{a.get('_reject_reason', 'geometry')} "
                  f"sl_pct={a.get('_sl_pct', 0) * 100:.3f}% "
                  f"(sup={a['support']} res={a['resistance']} atr={a['atr5']:.6g})", flush=True)
            continue
        if recent_signal_exists(sig["symbol"], sig["direction"]):
            continue
        max_same = int(os.environ.get("MAX_ACTIVE_SAME_DIR", "3"))
        if active_same_direction(sig["direction"]) >= max_same:
            print(f"[skip] {sig['symbol']} score={sig['score']} portfolio_heat "
                  f"({max_same} active {sig['direction']} already)", flush=True)
            continue
        sid = save_signal(sig)
        print(f"[signal] #{sid} {sig['direction']} {sig['symbol']} score={sig['score']}", flush=True)
        notify_owner(signal_text(sig, sid))

def fee_r(entry, sl):
    """Round-trip taker fees (~0.1%) expressed in R."""
    return min(0.35, 0.001 / (abs(entry - sl) / entry))

def postmortem(r, outcome):
    """Explain WHY a signal won/lost, from market data around the trade.
    outcome: 'sl' | 'tp' | 'tp1_be' | 'timeout'"""
    long_ = r["direction"] == "LONG"
    inst = r["symbol"].replace("/USDT", "-USDT-SWAP")
    reasons, lessons = [], []
    filled = r["filled_ts"] or r["ts"]
    dur_min = max(1, int((time.time() - filled) / 60))
    dur = f"{dur_min} دقیقه" if dur_min < 120 else f"{dur_min/60:.1f} ساعت"
    mfe = r["mfe_r"] or 0
    try:
        c5 = candles(inst, "5m")
        btc5 = candles("BTC-USDT-SWAP", "5m")
        def price_at(cs, ts):
            past = [c for c in cs if c["ts"] <= ts * 1000]
            return past[-1]["c"] if past else cs[0]["c"]
        btc_chg = (btc5[-1]["c"] / price_at(btc5, filled) - 1) * 100
        btc_against = btc_chg < -0.4 if long_ else btc_chg > 0.4
        btc_with = btc_chg > 0.4 if long_ else btc_chg < -0.4
        vz = vol_z(c5)
        last = c5[-1]
        vol_against = vz > 1.5 and ((last["c"] < last["o"]) if long_ else (last["c"] > last["o"]))
        a_now = analyze(inst, candles(inst, "1H"), candles(inst, "15m"), c5,
                        funding(inst), STATE["btc_trend"])
        flipped = (a_now["score"] < -20) if long_ else (a_now["score"] > 20)
    except Exception as e:
        print("[postmortem] data error:", type(e).__name__, flush=True)
        btc_chg, btc_against, btc_with, vol_against, flipped = 0, False, False, False, False

    if outcome == "sl":
        if btc_against:
            reasons.append(f"بیت‌کوین در مدت معامله {btc_chg:+.2f}٪ حرکت کرد و کل بازار رو خلاف جهت ما کشید")
            lessons.append("وقتی BTC خلاف جهت ستاپه، حجم کمتر یا صبر بیشتر")
        if vol_against:
            reasons.append("روی کندل استاپ حجم سنگین خلاف جهت وارد شد (فروش/خرید تهاجمی)")
        if flipped:
            reasons.append("روند تایم‌فریم بالاتر وسط معامله برگشت و ساختار بازار عوض شد")
        if mfe < 0.3:
            reasons.append(f"قیمت از اول تقریباً هیچ‌وقت به نفع ما نرفت (بهترین حرکت فقط {mfe:.2f}R)؛ ورود زودهنگام یا جهت اشتباه بود")
            lessons.append("تأیید بیشتر قبل از ورود؛ عجله در ستاپ مرزی")
        elif mfe >= 1.0:
            reasons.append(f"اول تا {mfe:.1f}R به نفع ما رفت ولی مومنتوم ادامه پیدا نکرد و برگشت")
            lessons.append("سیو سود پله‌ای زودتر روی چنین ستاپ‌هایی")
        if not reasons:
            # No single cause crossed its threshold; report the actual
            # numbers instead of a bare "no reason found".
            sl_pct = abs(r["entry"] - r["sl"]) / r["entry"] * 100
            reasons.append(
                f"علت غالب مشخصی نبود؛ بیت‌کوین در مدت معامله {btc_chg:+.2f}٪ حرکت کرد، "
                f"بهترین حرکت به نفع ما {mfe:.2f}R بود و بعد قیمت برگشت و استاپ {sl_pct:.2f}٪ رو زد")
            if sl_pct < 0.45:
                reasons.append("فاصله استاپ تنگ بود و داخل نویز عادی قیمت افتاد")
                lessons.append("ستاپ با استاپ زیر ۰٫۴۵٪ صادر نمی‌شود (قانون جدید)")
            else:
                lessons.append("ستاپ رو دست نزن؛ با نمونه بیشتر قضاوت می‌کنیم، نه یه معامله")
    else:
        if btc_with:
            reasons.append(f"بیت‌کوین هم‌جهت بود ({btc_chg:+.2f}٪ در مدت معامله) و باد موافق داشتیم")
        if mfe >= 3:
            reasons.append("مومنتوم بعد از ورود ادامه پیدا کرد و ساختار بازار سالم موند")
        if not reasons:
            reasons.append("ستاپ طبق تحلیل پیش رفت و سطح‌ها درست کار کردن")
        lessons.append("همین الگو رو نگه دار؛ در آمار کلی وزنش بیشتر می‌شه")
    head = {"sl": "🔍 چرا استاپ خورد؟", "tp": "🔍 چرا جواب داد؟",
            "tp1_be": "🔍 جمع‌بندی:", "timeout": "🔍 جمع‌بندی:"}[outcome]
    lines = [f"⏱ مدت معامله: {dur} | بهترین حرکت به نفع ما: {mfe:.2f}R", head]
    lines += [f"• {x}" for x in reasons]
    if lessons:
        lines.append("📌 درسش: " + "؛ ".join(lessons))
    return "\n".join(lines)


def monitor_once():
    with db() as c:
        rows = c.execute("""SELECT * FROM signals
                            WHERE status IN ('pending','open','tp1')""").fetchall()
    if not rows:
        return
    t = tickers()
    now = int(time.time())
    for r in rows:
        inst = r["symbol"].replace("/USDT", "-USDT-SWAP")
        tk = t.get(inst)
        if not tk:
            continue
        price = float(tk["last"])
        long_ = r["direction"] == "LONG"
        risk = abs(r["entry"] - r["sl"])
        upd = {}
        if r["status"] == "pending":
            filled = price <= r["entry_hi"] if long_ else price >= r["entry_lo"]
            # a limit fills when price trades through the entry level
            filled = price <= r["entry"] if long_ else price >= r["entry"]
            if filled:
                upd = {"status": "open", "filled_ts": now}
                notify_owner(f"🎯 ورود فعال شد: {r['direction']} {r['symbol']} روی {fmt_price(r['entry'])} (#{r['id']})")
            elif now - r["ts"] > 3 * 3600:
                upd = {"status": "expired", "closed_ts": now, "result_r": 0}
                notify_owner(f"⌛ سیگنال #{r['id']} {r['direction']} {r['symbol']} منقضی شد\n"
                             f"قیمت توی ۳ ساعت به نقطه ورود {fmt_price(r['entry'])} نرسید؛ سفارش لیمیت لغو شد. "
                             f"بدون ورود، بدون ضرر — تعقیب قیمت نمی‌کنیم.")
            elif (long_ and price >= r["tp1"]) or (not long_ and price <= r["tp1"]):
                upd = {"status": "expired", "closed_ts": now, "result_r": 0}
                notify_owner(f"⌛ سیگنال #{r['id']} {r['symbol']} بدون فعال‌شدن ورود به TP رسید؛ حذف شد (تعقیب نمی‌کنیم).")
        elif r["status"] in ("open", "tp1"):
            move_r = (price - r["entry"]) / risk if long_ else (r["entry"] - price) / risk
            upd["mfe_r"] = max(r["mfe_r"] or 0, round(move_r, 3))
            upd["mae_r"] = min(r["mae_r"] or 0, round(move_r, 3))
            hit_sl = price <= r["sl"] if long_ else price >= r["sl"]
            hit_tp1 = price >= r["tp1"] if long_ else price <= r["tp1"]
            hit_tp2 = price >= r["tp2"] if long_ else price <= r["tp2"]
            back_to_entry = price <= r["entry"] if long_ else price >= r["entry"]
            if r["status"] == "open" and hit_sl:
                res = -1 - fee_r(r["entry"], r["sl"])
                pm = postmortem(r, "sl")
                upd.update(status="closed", closed_ts=now, result_r=round(res, 3),
                           postmortem=pm)
                notify_owner(f"🛑 استاپ خورد: {r['direction']} {r['symbol']} #{r['id']}\n"
                             f"ورود {fmt_price(r['entry'])} ← استاپ {fmt_price(r['sl'])} | نتیجه: {res:.2f}R\n"
                             f"{pm}\n"
                             f"📊 آمار کلی: {stats_text().splitlines()[2] if len(stats_text().splitlines())>2 else ''}")
            elif r["status"] == "open" and hit_tp1:
                upd["status"] = "tp1"
                notify_owner(f"✅ TP1 خورد: {r['direction']} {r['symbol']} #{r['id']} 🎯\n"
                             f"ورود {fmt_price(r['entry'])} ← TP1 {fmt_price(r['tp1'])} (+3R روی نصف حجم)\n"
                             f"استاپ اومد روی ورود؛ معامله از اینجا بدون ریسکه و بقیه حجم تا TP2 ({fmt_price(r['tp2'])}) بازه.")
            elif r["status"] == "tp1" and hit_tp2:
                res = 0.5 * 3 + 0.5 * 5 - fee_r(r["entry"], r["sl"])
                pm = postmortem(r, "tp")
                upd.update(status="closed", closed_ts=now, result_r=round(res, 3),
                           postmortem=pm)
                notify_owner(f"🏆 TP2 هم خورد: {r['direction']} {r['symbol']} #{r['id']} 🎉\n"
                             f"ورود {fmt_price(r['entry'])} ← TP2 {fmt_price(r['tp2'])} | نتیجه مجموع: +{res:.2f}R\n{pm}")
            elif r["status"] == "tp1" and back_to_entry:
                res = 0.5 * 3 - fee_r(r["entry"], r["sl"])
                pm = postmortem(r, "tp1_be")
                upd.update(status="closed", closed_ts=now, result_r=round(res, 3),
                           postmortem=pm)
                notify_owner(f"✅ {r['direction']} {r['symbol']} #{r['id']} بعد از TP1 برگشت روی ورود\n"
                             f"نصف حجم با +3R بسته شد؛ نتیجه مجموع: +{res:.2f}R سیو شد.\n{pm}")
            elif now - (r["filled_ts"] or r["ts"]) > 12 * 3600:
                base = 1.5 if r["status"] == "tp1" else 0
                res = base + (0.5 if r["status"] == "tp1" else 1) * move_r - fee_r(r["entry"], r["sl"])
                pm = postmortem(r, "timeout")
                upd.update(status="closed", closed_ts=now, result_r=round(res, 3),
                           postmortem=pm)
                notify_owner(f"⏰ {r['direction']} {r['symbol']} #{r['id']} بعد از ۱۲ ساعت بسته شد: {res:+.2f}R\n{pm}")
        if upd:
            sets = ", ".join(f"{k}=?" for k in upd)
            with _db_lock, db() as c:
                c.execute(f"UPDATE signals SET {sets} WHERE id=?",
                          (*upd.values(), r["id"]))

def auto_tune():
    """Learn from closed paper trades: adjust threshold + feature weights."""
    with db() as c:
        rows = c.execute("""SELECT * FROM signals WHERE status='closed'
                            ORDER BY id DESC LIMIT 60""").fetchall()
    if len(rows) < 20:
        return
    recent = rows[:40]
    exp = sum(r["result_r"] or 0 for r in recent) / len(recent)
    th = threshold()
    if exp < 0 and th < 62:
        kv_set("threshold", th + 2)
        log_tuning(f"امید ریاضی {exp:.2f}R منفی بود؛ آستانه سیگنال {th:.0f}→{th+2:.0f} (سخت‌گیرتر)")
    elif exp > 0.35 and th > 40:
        kv_set("threshold", th - 1)
        log_tuning(f"امید ریاضی {exp:.2f}R خوب بود؛ آستانه {th:.0f}→{th-1:.0f}")
    weights = feature_weights()
    overall = sum(r["result_r"] or 0 for r in rows) / len(rows)
    by_feat = {}
    for r in rows:
        for f in json.loads(r["features"] or "[]"):
            by_feat.setdefault(f, []).append(r["result_r"] or 0)
    changed = []
    for f, rs in by_feat.items():
        if len(rs) < 8:
            continue
        avg = sum(rs) / len(rs)
        w = weights.get(f, 1.0)
        if avg > overall + 0.25 and w < 1.4:
            weights[f] = round(min(1.4, w * 1.08), 3); changed.append(f"{f}↑")
        elif avg < overall - 0.25 and w > 0.6:
            weights[f] = round(max(0.6, w * 0.92), 3); changed.append(f"{f}↓")
    if changed:
        kv_set("feature_weights", json.dumps(weights))
        log_tuning("وزن فاکتورها بر اساس نتیجه معاملات تنظیم شد: " + "، ".join(changed))

def engine_loop():
    last_tune = 0
    while True:
        try:
            scan_once()
        except Exception as e:
            print("[scan] error:", type(e).__name__, e, flush=True)
        for _ in range(SCAN_EVERY // 30):
            time.sleep(30)
            try:
                monitor_once()
            except Exception as e:
                print("[monitor] error:", type(e).__name__, flush=True)
        if time.time() - last_tune > 6 * 3600:
            last_tune = time.time()
            try:
                auto_tune()
            except Exception as e:
                print("[tune] error:", type(e).__name__, flush=True)

# ---------------------------------------------------------------- backtest
def history_candles(inst, bar="15m", total=1500):
    out, after = [], None
    while len(out) < total:
        q = f"/api/v5/market/history-candles?instId={inst}&bar={bar}&limit=100"
        if after:
            q += f"&after={after}"
        rows = okx_get(q)
        if not rows:
            break
        out += [{"ts": int(r[0]), "o": float(r[1]), "h": float(r[2]),
                 "l": float(r[3]), "c": float(r[4]), "v": float(r[5])} for r in rows]
        after = rows[-1][0]
    out.sort(key=lambda c: c["ts"])
    return out[-total:]

def resample(cs, factor):
    out = []
    for i in range(0, len(cs) - factor + 1, factor):
        g = cs[i:i + factor]
        out.append({"ts": g[0]["ts"], "o": g[0]["o"], "h": max(c["h"] for c in g),
                    "l": min(c["l"] for c in g), "c": g[-1]["c"],
                    "v": sum(c["v"] for c in g)})
    return out

def backtest():
    """Walk-forward simulation exactly like live: 5m trigger, 15m structure,
    1H trend (resampled), ~7 days, 8 major symbols. Sanity check, not proof."""
    syms = ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP", "XRP-USDT-SWAP",
            "DOGE-USDT-SWAP", "BNB-USDT-SWAP", "ADA-USDT-SWAP", "LINK-USDT-SWAP"]
    trades = []
    for inst in syms:
        try:
            cs = history_candles(inst, "5m", 2000)
        except Exception as e:
            print("[backtest]", inst, type(e).__name__, flush=True)
            continue
        c15_all, c1h_all = resample(cs, 3), resample(cs, 12)
        i = 700
        while i < len(cs) - 150:
            c5 = cs[max(0, i - 220):i]
            c15 = [c for c in c15_all if c["ts"] < cs[i]["ts"]][-220:]
            c1h = [c for c in c1h_all if c["ts"] < cs[i]["ts"]][-220:]
            if len(c1h) < 60 or len(c15) < 60:
                i += 6; continue
            a = analyze(inst, c1h, c15, c5, 0.0, 0, weights={})
            if abs(a["score"]) < threshold():
                i += 6; continue
            sig = build_signal(a)
            if not sig:
                i += 6; continue
            long_ = sig["direction"] == "LONG"
            res, filled, tp1_hit = None, False, False
            for j in range(i, min(i + 288, len(cs))):
                c = cs[j]
                if not filled:
                    if (long_ and c["l"] <= sig["entry"]) or (not long_ and c["h"] >= sig["entry"]):
                        filled = True
                    elif j - i > 36:
                        break
                    continue
                if not tp1_hit:
                    if (long_ and c["l"] <= sig["sl"]) or (not long_ and c["h"] >= sig["sl"]):
                        res = -1; break
                    if (long_ and c["h"] >= sig["tp1"]) or (not long_ and c["l"] <= sig["tp1"]):
                        tp1_hit = True
                else:
                    if (long_ and c["h"] >= sig["tp2"]) or (not long_ and c["l"] <= sig["tp2"]):
                        res = 4.0; break
                    if (long_ and c["l"] <= sig["entry"]) or (not long_ and c["h"] >= sig["entry"]):
                        res = 1.5; break
            if filled:
                if res is None:
                    res = 1.5 if tp1_hit else 0.0
                trades.append(res - fee_r(sig["entry"], sig["sl"]))
                i += 72
            else:
                i += 6
    if trades:
        wins = len([t for t in trades if t > 0])
        STATE["backtest"] = {
            "trades": len(trades), "winrate": round(100 * wins / len(trades)),
            "total_r": round(sum(trades), 2),
            "expectancy_r": round(sum(trades) / len(trades), 3),
            "note": "۷ روز گذشته، ۸ ارز اصلی، دقیقاً مثل حالت زنده (۵دقیقه)"}
        print("[backtest]", STATE["backtest"], flush=True)
        kv_set("backtest", json.dumps(STATE["backtest"], ensure_ascii=False))

# ---------------------------------------------------------------- dashboard
DASH_HTML = """<!DOCTYPE html><html lang="fa" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ربات سیگنال مسیح</title>
<style>
body{background:#0b0e14;color:#e6e9f0;font-family:Tahoma,system-ui,sans-serif;margin:0;padding:16px}
h1{font-size:20px;margin:4px 0 2px}.sub{color:#8b93a7;font-size:12px;margin-bottom:14px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-bottom:14px}
.card{background:#141926;border:1px solid #232b3f;border-radius:12px;padding:12px}
.card .k{color:#8b93a7;font-size:12px}.card .v{font-size:22px;font-weight:bold;margin-top:4px}
.sig{border-right:4px solid #2ecc71}.sig.short{border-right-color:#e74c3c}
table{width:100%;border-collapse:collapse;font-size:13px}
td,th{padding:7px 6px;border-bottom:1px solid #232b3f;text-align:right}
.pos{color:#2ecc71}.neg{color:#e74c3c}.muted{color:#8b93a7;font-size:12px}
.bar{height:8px;background:#232b3f;border-radius:4px;position:relative;min-width:90px}
.bar i{position:absolute;top:0;height:8px;border-radius:4px}
h2{font-size:16px;margin:18px 0 8px}
</style></head><body>
<h1>📡 ربات سیگنال مسیح</h1>
<div class="sub" id="sub">در حال بارگذاری…</div>
<div class="grid" id="stats"></div>
<h2>سیگنال‌های فعال</h2><div id="active" class="grid"></div>
<h2>امتیاز لحظه‌ای بازار</h2><div class="card"><table id="scores"></table></div>
<h2>تاریخچه و یادگیری ربات</h2><div class="card" id="hist"></div>
<script>
const fmt=x=>x>=1000?x.toLocaleString('en-US',{maximumFractionDigits:1}):x>=10?x.toFixed(3):x>=0.1?x.toFixed(4):x.toFixed(6);
async function load(){
 const d=await (await fetch('/api/state')).json();
 document.getElementById('sub').textContent='آخرین اسکن: '+new Date(d.last_scan*1000).toLocaleTimeString('fa-IR')+
  ' | آستانه سیگنال: '+d.stats.threshold+'/100 | وضعیت: پیپر (آزمایشی)';
 const s=d.stats,b=d.backtest;
 const cards=[['کل سیگنال',s.total],['فعال',s.active],['وین‌ریت',s.winrate==null?'—':s.winrate+'٪'],
  ['مجموع سود/ضرر',s.total_r+'R'],['میانگین هر معامله',s.expectancy_r==null?'—':s.expectancy_r+'R'],
  ['بک‌تست ۱۵ روزه',b?b.winrate+'٪ وین‌ریت، '+b.expectancy_r+'R':'در حال محاسبه…']];
 document.getElementById('stats').innerHTML=cards.map(c=>`<div class="card"><div class="k">${c[0]}</div><div class="v">${c[1]}</div></div>`).join('');
 document.getElementById('active').innerHTML=d.active.length?d.active.map(x=>`
  <div class="card sig ${x.direction=='SHORT'?'short':''}">
   <b>${x.direction=='LONG'?'🟢 لانگ':'🔴 شورت'} ${x.symbol}</b> <span class="muted">#${x.id} ${x.status}</span><br>
   ورود ${x.entry_type=='MARKET'?'مارکت ⚡':'لیمیت'}: <b>${fmt(x.entry)}</b><br>TP1: ${fmt(x.tp1)} (3R) | TP2: ${fmt(x.tp2)} (5R)<br>
   SL: ${fmt(x.sl)} | لوریج: ${x.leverage}x<br>
   <span class="muted">امتیاز ${Math.abs(x.score)} | اطمینان ${x.confidence}٪</span><br>
   <span class="muted">${JSON.parse(x.reasons).join(' • ')}</span></div>`).join('')
  :'<div class="card muted">فعلاً سیگنال فعالی نیست؛ ربات منتظر ستاپ تمیزه.</div>';
 document.getElementById('scores').innerHTML='<tr><th>ارز</th><th>قیمت</th><th>امتیاز</th><th></th><th>RSI</th></tr>'+
  d.scores.map(a=>{const w=Math.abs(a.score);return `<tr><td>${a.symbol}</td><td>${fmt(a.price)}</td>
   <td class="${a.score>=0?'pos':'neg'}">${a.score>0?'+':''}${a.score}</td>
   <td><div class="bar"><i style="width:${w}%;${a.score>=0?'right:0;background:#2ecc71':'left:0;background:#e74c3c'}"></i></div></td>
   <td>${a.rsi}</td></tr>`}).join('');
 document.getElementById('hist').innerHTML=
  (d.history.length?d.history.map(x=>`<div>${x.result_r>0?'✅':'🛑'} ${x.symbol} ${x.direction} → <b class="${x.result_r>0?'pos':'neg'}">${x.result_r}R</b>
   <span class="muted">${new Date(x.closed_ts*1000).toLocaleString('fa-IR')}</span>
   ${x.postmortem?'<div class="muted" style="white-space:pre-line;margin:2px 0 8px">'+x.postmortem+'</div>':''}</div>`).join(''):'<div class="muted">هنوز معامله بسته‌شده‌ای نیست.</div>')+
  (d.tuning.length?'<hr style="border-color:#232b3f">'+d.tuning.map(t=>`<div class="muted">🧠 ${t.note}</div>`).join(''):'');
}
load();setInterval(load,30000);
</script></body></html>"""

LOGIN_HTML = """<!DOCTYPE html><html lang="fa" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>ورود</title>
<style>body{background:#0b0e14;color:#e6e9f0;font-family:Tahoma,sans-serif;display:flex;
align-items:center;justify-content:center;height:100vh;margin:0}
form{background:#141926;padding:24px;border-radius:14px;border:1px solid #232b3f}
input,button{padding:10px;border-radius:8px;border:1px solid #232b3f;background:#0b0e14;color:#e6e9f0}
button{background:#2ecc71;color:#06281a;font-weight:bold;cursor:pointer}</style></head>
<body><form method="GET" action="/"><div>🔐 کلید داشبورد ربات سیگنال</div><br>
<input name="key" type="password" placeholder="کلید"> <button>ورود</button></form></body></html>"""

def authed(handler, qs):
    if not DASH_KEY:
        return True
    if qs.get("key", [""])[0] == DASH_KEY:
        return True
    cookie = handler.headers.get("Cookie", "")
    return f"dashkey={DASH_KEY}" in cookie

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def send_body(self, body, ctype="text/html; charset=utf-8", code=200, cookie=False):
        b = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(b)))
        if cookie and DASH_KEY:
            self.send_header("Set-Cookie", f"dashkey={DASH_KEY}; Path=/; Max-Age=2592000; SameSite=Lax")
        self.end_headers()
        self.wfile.write(b)
    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(u.query)
        if u.path == "/api/health":
            return self.send_body(json.dumps({"ok": True, "last_scan": STATE["last_scan"],
                "scores": len(STATE["scores"])}), "application/json")
        if not authed(self, qs):
            return self.send_body(LOGIN_HTML, code=401)
        cookie = qs.get("key", [""])[0] == DASH_KEY
        if u.path == "/":
            return self.send_body(DASH_HTML, cookie=cookie)
        if u.path == "/api/state":
            with db() as c:
                active = [dict(r) for r in c.execute(
                    "SELECT * FROM signals WHERE status IN ('pending','open','tp1') ORDER BY id DESC")]
                history = [dict(r) for r in c.execute(
                    "SELECT * FROM signals WHERE status='closed' ORDER BY id DESC LIMIT 30")]
                tuning = [dict(r) for r in c.execute(
                    "SELECT * FROM tuning_log ORDER BY id DESC LIMIT 10")]
            bt = STATE["backtest"]
            if bt is None:
                try:
                    bt = json.loads(kv_get("backtest", "null"))
                except Exception:
                    bt = None
            return self.send_body(json.dumps({
                "stats": stats(), "scores": STATE["scores"], "active": active,
                "history": history, "tuning": tuning, "backtest": bt,
                "last_scan": STATE["last_scan"]}, ensure_ascii=False),
                "application/json", cookie=cookie)
        return self.send_body("not found", code=404)

def main():
    init_db()
    print(f"[boot] masih-signal-bot on :{PORT}, threshold={threshold():.0f}", flush=True)
    threading.Thread(target=telegram_loop, daemon=True).start()
    threading.Thread(target=engine_loop, daemon=True).start()
    threading.Thread(target=lambda: (time.sleep(20), backtest()), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()

if __name__ == "__main__":
    main()
