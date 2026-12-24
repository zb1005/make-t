"""
A股 ETF 盘中纯高信号异动雷达后端引擎（100%免API密钥 · 去噪状态机 + S2 ORB + 日/周/月K多源聚合）

仅盯 5 类高辨识度信号，彻底剔除低胜率杂波（已砍掉易卖飞的纯横盘滞涨）：
  1. ⚡ 急拉 (SURGE_SPIKE)：3分钟/5分钟快速脉冲拉升 + 放量或显著偏离均价线
  2. 🔻 急跌 (PLUNGE_DROP)：3分钟/5分钟放量急杀（区分垂直下杀禁接飞刀与有承接回勾）
  3. ⚠️ 放量滞涨 (HIGH_STALL)：高位 5m+ 不创新高，且必须伴随放量不涨或五档重卖压（委比 ≤ -20%）
  4. 🛡️ 首次破均线 (VWAP_BREAKDOWN)：日内曾走强后，从均价线上方首次有效跌破 VWAP -0.25%（站回均线才重新武装，绝不重复刷屏）
  5. 📈/📉 S2 ORB 突破 (ORB_LONG / ORB_SHORT)：09:45 后放量突破前 15 分钟高低点且顺 VWAP 方向（回测全正收益核心框架）
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import deque
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import httpx

from config import TZ_NAME

logger = logging.getLogger("radar")

SCHEME = "https"
QUOTE_HOST = "qt.gtimg.cn"
TX_WEB_MINUTE_HOST = "web.ifzq.gtimg.cn"
TX_IFZQ_HOST = "ifzq.gtimg.cn"
EM_TRENDS_HOST = "push2his.eastmoney.com"
SINA_CN_HOST = "quotes.sina.cn"
REFERER_TX = "gu.qq.com"
REFERER_EM = "quote.eastmoney.com"
REFERER_SINA = "finance.sina.com.cn"

DEFAULT_WATCHLIST = [
    {"code": "159558", "name": "半导体设备ETF"},
    {"code": "159530", "name": "机器人ETF易方达"},
    {"code": "562500", "name": "机器人ETF"},
    {"code": "588000", "name": "科创50ETF"},
    {"code": "510300", "name": "沪深300ETF"},
]

OVERSEAS_SYMBOLS = [
    ("usSOXX.OQ", "费城半导体ETF(SOXX)"),
    ("usQQQ.OQ", "纳指100(QQQ)"),
    ("usEWY.N", "韩国ETF(EWY)"),
    ("hkHSTECH", "恒生科技"),
    ("sh000300", "沪深300"),
]

# 内存缓存（支持前端 2 秒高频轮询，多人各自本地运行互不限流）
_QUOTE_CACHE: dict[str, tuple[float, dict]] = {}
_MINUTE_CACHE: dict[str, tuple[float, list[dict], str, int, str, str]] = {}
_DAILY_KLINE_CACHE: dict[str, tuple[float, list[dict], str]] = {}
_OVERSEAS_CACHE: dict = {"ts": 0.0, "data": []}
_TICK_BUFFERS: dict[str, deque] = {}
_FALLBACK_MIN_HISTORY: dict[str, dict[str, dict]] = {}
_BAD_SOURCE_UNTIL: dict[str, float] = {}


def infer_market(code: str) -> str:
    c = code.strip()
    return "sh" if c.startswith(("5", "6")) else "sz"


def _f(val, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(str(val).strip())
    except Exception:
        return default


def _parse_qt_line(line: str) -> tuple[str, list[str]] | None:
    if "=" not in line:
        return None
    left, right = line.split("=", 1)
    key = left.replace("v_", "").strip()
    body = right.strip().strip('"')
    if not body:
        return None
    return key, body.split("~")


def _fmt_iso_date_compact(s: str) -> str:
    digits = "".join(ch for ch in str(s) if ch.isdigit())
    if len(digits) >= 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return ""


async def fetch_quotes_batch(symbols: list[str]) -> dict[str, dict]:
    """一次异步请求批量拉取 A股ETF（含五档盘口）或外围指数实时快照。"""
    if not symbols:
        return {}
    url = f"{SCHEME}://{QUOTE_HOST}/q={','.join(symbols)}"
    headers = {"Referer": f"{SCHEME}://{REFERER_TX}/", "User-Agent": "Mozilla/5.0"}
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(url, headers=headers)
        resp.raise_for_status()
        text = resp.content.decode("gbk", errors="ignore")

    out: dict[str, dict] = {}
    for line in text.strip().split(";"):
        parsed = _parse_qt_line(line)
        if not parsed:
            continue
        key, f = parsed
        if len(f) < 35:
            continue
        price = _f(f[3])
        prev_close = _f(f[4])
        pct = _f(f[32])
        if pct == 0.0 and price > 0 and prev_close > 0:
            pct = round((price - prev_close) / prev_close * 100.0, 2)

        bids = []
        asks = []
        if len(f) >= 29 and (key.startswith("sh") or key.startswith("sz")):
            for idx in range(5):
                bp = _f(f[9 + idx * 2])
                bv = int(_f(f[10 + idx * 2]))
                ap = _f(f[19 + idx * 2])
                av = int(_f(f[20 + idx * 2]))
                if bp > 0:
                    bids.append({"price": bp, "vol": bv})
                if ap > 0:
                    asks.append({"price": ap, "vol": av})

        bid_sum = sum(x["vol"] for x in bids)
        ask_sum = sum(x["vol"] for x in asks)
        imbalance = round((bid_sum - ask_sum) / (bid_sum + ask_sum) * 100.0, 1) if (bid_sum + ask_sum) > 0 else 0.0

        out[key] = {
            "symbol": key,
            "code": f[2],
            "name": f[1],
            "price": price,
            "prev_close": prev_close,
            "open": _f(f[5]),
            "high": _f(f[33]),
            "low": _f(f[34]),
            "chg": _f(f[31]),
            "pct_chg": pct,
            "volume": _f(f[6]),
            "amount_yi": round(_f(f[37]) / 10000.0, 3) if len(f) > 37 else 0.0,
            "quote_time": f[30] if len(f) > 30 else "",
            "quote_date": _fmt_iso_date_compact(f[30]) if len(f) > 30 else "",
            "bids": bids,
            "asks": asks,
            "imbalance": imbalance,
        }
    return out


async def fetch_overseas_strip() -> dict:
    """获取美股半导体(SOXX)、纳指(QQQ)、韩股(EWY)、恒生科技与沪深300实时上下文（60秒缓存）。"""
    now_ts = time.time()
    if _OVERSEAS_CACHE["data"] and (now_ts - _OVERSEAS_CACHE["ts"] < 60.0):
        items = _OVERSEAS_CACHE["data"]
    else:
        syms = [s for s, _ in OVERSEAS_SYMBOLS]
        try:
            raw = await fetch_quotes_batch(syms)
        except Exception as exc:
            logger.warning("外围快照拉取异常: %s", exc)
            raw = {}
        items = []
        for sym, label in OVERSEAS_SYMBOLS:
            q = raw.get(sym)
            if q and q["price"] > 0:
                items.append({
                    "symbol": sym,
                    "label": label,
                    "price": q["price"],
                    "pct_chg": q["pct_chg"],
                })
            else:
                items.append({"symbol": sym, "label": label, "price": None, "pct_chg": None})
        _OVERSEAS_CACHE["ts"] = now_ts
        _OVERSEAS_CACHE["data"] = items

    by_sym = {x["symbol"]: x["pct_chg"] for x in items if x["pct_chg"] is not None}
    soxx = by_sym.get("usSOXX.OQ", by_sym.get("usQQQ.OQ", 0.0))
    ewy = by_sym.get("usEWY.N", 0.0)
    hstech = by_sym.get("hkHSTECH", 0.0)
    score = round(0.45 * soxx + 0.25 * ewy + 0.30 * hstech, 2)

    if score <= -0.8:
        regime = "WEAK"
        hint = "外围/港科偏弱：急拉优先高抛减0.5成，急跌切忌急着接飞刀"
    elif score >= 0.8:
        regime = "STRONG"
        hint = "外围/港科偏强：初段急拉慎卖飞，重点盯「ORB突破」与「首次破均线」"
    else:
        regime = "NEUTRAL"
        hint = "外围中性（A股常规弱势震荡）：放量滞涨与急拉偏离果断落袋，顺势 ORB 控损执行"

    return {"items": items, "score": score, "regime": regime, "hint": hint}


def _build_cum_vwap_bars(raw_bars: list[dict], is_cum_vol: bool = False) -> list[dict]:
    """统一归一化分钟序列，计算增量成交量与当日累计成交量加权均价(VWAP)。"""
    bars: list[dict] = []
    prev_cum_vol = 0.0
    cum_pv = 0.0
    cum_v = 0.0

    for item in raw_bars:
        hhmm = str(item.get("time", "")).strip()
        px = _f(item.get("price"))
        hi = _f(item.get("high"), px)
        lo = _f(item.get("low"), px)
        typ = _f(item.get("typical"), px)
        v_raw = _f(item.get("vol"))
        preset_vwap = _f(item.get("vwap"))
        if not hhmm or px <= 0:
            continue

        if is_cum_vol:
            inc_vol = max(0.0, v_raw - prev_cum_vol) if bars and v_raw >= prev_cum_vol else max(0.0, v_raw)
            prev_cum_vol = v_raw
        else:
            inc_vol = max(0.0, v_raw)

        w = inc_vol if inc_vol > 0 else 1.0
        cum_pv += (typ if typ > 0 else px) * w
        cum_v += w
        vwap = round(preset_vwap, 4) if preset_vwap > 0 else round(cum_pv / cum_v, 4)

        bars.append({
            "time": hhmm,
            "price": px,
            "high": hi if hi > 0 else px,
            "low": lo if lo > 0 else px,
            "vol": round(inc_vol, 1),
            "vwap": vwap,
        })
    return bars


def _extract_json_maybe_jsonp(text: str) -> dict | list:
    s = text.strip()
    if s.startswith("{") or s.startswith("["):
        return json.loads(s)
    l_obj = s.find("{")
    r_obj = s.rfind("}")
    if l_obj != -1 and r_obj > l_obj:
        return json.loads(s[l_obj:r_obj + 1])
    l_arr = s.find("[")
    r_arr = s.rfind("]")
    if l_arr != -1 and r_arr > l_arr:
        return json.loads(s[l_arr:r_arr + 1])
    raise ValueError("响应不是合法 JSON")


async def _src_tx_minute_query(client: httpx.AsyncClient, host: str, symbol: str) -> tuple[list[dict], str]:
    url = f"{SCHEME}://{host}/appstock/app/minute/query"
    headers = {"Referer": f"{SCHEME}://{REFERER_TX}/", "User-Agent": "Mozilla/5.0"}
    resp = await client.get(url, params={"code": symbol}, headers=headers, timeout=4.0)
    resp.raise_for_status()
    payload = _extract_json_maybe_jsonp(resp.text)
    if not isinstance(payload, dict):
        return [], ""
    sym_node = ((payload.get("data") or {}).get(symbol) or {}).get("data") or {}
    raw_list = sym_node.get("data") or []
    bar_date = _fmt_iso_date_compact(sym_node.get("date", ""))
    parsed = []
    for line in raw_list:
        parts = str(line).strip().split()
        if len(parts) < 3:
            continue
        t_raw = parts[0]
        hhmm = f"{t_raw[:2]}:{t_raw[2:4]}" if len(t_raw) >= 4 and ":" not in t_raw else t_raw[:5]
        parsed.append({"time": hhmm, "price": _f(parts[1]), "vol": _f(parts[2])})
    return _build_cum_vwap_bars(parsed, is_cum_vol=True), bar_date


async def _src_tx_mkline_m1(client: httpx.AsyncClient, symbol: str) -> tuple[list[dict], str]:
    url = f"{SCHEME}://{TX_IFZQ_HOST}/appstock/app/kline/mkline"
    headers = {"Referer": f"{SCHEME}://{REFERER_TX}/", "User-Agent": "Mozilla/5.0"}
    resp = await client.get(url, params={"param": f"{symbol},m1,,250"}, headers=headers, timeout=4.0)
    resp.raise_for_status()
    payload = _extract_json_maybe_jsonp(resp.text)
    raw_bars = ((payload.get("data") or {}).get(symbol) or {}).get("m1") or [] if isinstance(payload, dict) else []
    if not raw_bars:
        return [], ""
    dated = []
    for b in raw_bars:
        if not isinstance(b, (list, tuple)) or len(b) < 6:
            continue
        ts = str(b[0]).strip()
        if len(ts) < 12:
            continue
        d_iso = f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}"
        hhmm = f"{ts[8:10]}:{ts[10:12]}"
        c, h, l, v = _f(b[2]), _f(b[3]), _f(b[4]), _f(b[5])
        if c > 0:
            dated.append((d_iso, {"time": hhmm, "price": c, "high": h, "low": l, "typical": (h + l + c) / 3.0, "vol": v}))
    if not dated:
        return [], ""
    latest_date = max(d for d, _ in dated)
    day_items = [item for d, item in dated if d == latest_date]
    return _build_cum_vwap_bars(day_items, is_cum_vol=False), latest_date


async def _src_em_trends(client: httpx.AsyncClient, symbol: str) -> tuple[list[dict], str]:
    code = symbol[2:]
    secid = f"{'1' if symbol.startswith('sh') else '0'}.{code}"
    url = f"{SCHEME}://{EM_TRENDS_HOST}/api/qt/stock/trends2/get"
    params = {
        "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "secid": secid,
        "ndays": "1",
    }
    headers = {"Referer": f"{SCHEME}://{REFERER_EM}/", "User-Agent": "Mozilla/5.0"}
    resp = await client.get(url, params=params, headers=headers, timeout=4.0)
    resp.raise_for_status()
    payload = resp.json()
    trends = ((payload.get("data") or {}).get("trends")) or []
    dated = []
    for line in trends:
        parts = str(line).split(",")
        if len(parts) < 8:
            continue
        dt_str = parts[0].strip()
        if len(dt_str) < 16:
            continue
        d_iso = dt_str[:10]
        hhmm = dt_str[11:16]
        c, h, l, v, avg = _f(parts[2]), _f(parts[3]), _f(parts[4]), _f(parts[5]), _f(parts[7])
        if c > 0:
            dated.append((d_iso, {"time": hhmm, "price": c, "high": h, "low": l, "typical": (h + l + c) / 3.0, "vol": v, "vwap": avg}))
    if not dated:
        return [], ""
    latest_date = max(d for d, _ in dated)
    day_items = [item for d, item in dated if d == latest_date]
    return _build_cum_vwap_bars(day_items, is_cum_vol=False), latest_date


async def _src_sina_5m(client: httpx.AsyncClient, symbol: str) -> tuple[list[dict], str]:
    url = f"{SCHEME}://{SINA_CN_HOST}/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
    params = {"symbol": symbol, "scale": "5", "ma": "no", "datalen": "80"}
    headers = {"Referer": f"{SCHEME}://{REFERER_SINA}/", "User-Agent": "Mozilla/5.0"}
    resp = await client.get(url, params=params, headers=headers, timeout=5.0)
    resp.raise_for_status()
    raw = _extract_json_maybe_jsonp(resp.text)
    if not isinstance(raw, list) or not raw:
        return [], ""
    dated = []
    for item in raw:
        dt_str = str(item.get("day", "")).strip()
        if len(dt_str) < 16:
            continue
        d_iso = dt_str[:10]
        hhmm = dt_str[11:16]
        h, l, c, v = _f(item.get("high")), _f(item.get("low")), _f(item.get("close")), _f(item.get("volume"))
        if c > 0:
            dated.append((d_iso, {"time": hhmm, "price": c, "high": h, "low": l, "typical": (h + l + c) / 3.0, "vol": v}))
    if not dated:
        return [], ""
    latest_date = max(d for d, _ in dated)
    day_items = [item for d, item in dated if d == latest_date]
    return _build_cum_vwap_bars(day_items, is_cum_vol=False), latest_date


async def _fetch_single_minute_bars(
    client: httpx.AsyncClient,
    symbol: str,
) -> tuple[list[dict], str, int, str, str]:
    now_ts = time.time()
    cached = _MINUTE_CACHE.get(symbol)
    if cached:
        age = now_ts - cached[0]
        if (len(cached[1]) >= 2 and age < 15.0) or (not cached[1] and age < 10.0):
            return cached[1], cached[2], cached[3], cached[4], cached[5]

    sources = [
        ("tx_web_min", "腾讯1m", 1, lambda: _src_tx_minute_query(client, TX_WEB_MINUTE_HOST, symbol)),
        ("tx_ifzq_min", "腾讯1m(备)", 1, lambda: _src_tx_minute_query(client, TX_IFZQ_HOST, symbol)),
        ("tx_m1", "腾讯m1", 1, lambda: _src_tx_mkline_m1(client, symbol)),
        ("em_trends", "东财1m", 1, lambda: _src_em_trends(client, symbol)),
        ("sina_5m", "新浪5m", 5, lambda: _src_sina_5m(client, symbol)),
    ]

    errs: list[str] = []
    for src_key, src_label, bar_mins, fn in sources:
        if now_ts < _BAD_SOURCE_UNTIL.get(src_key, 0.0):
            errs.append(f"{src_label}:熔断中")
            continue
        try:
            bars, bar_date = await fn()
            if len(bars) >= 2:
                _MINUTE_CACHE[symbol] = (now_ts, bars, src_label, bar_mins, bar_date, "")
                return bars, src_label, bar_mins, bar_date, ""
            errs.append(f"{src_label}:空")
        except Exception as exc:
            errs.append(f"{src_label}:{type(exc).__name__}")
            _BAD_SOURCE_UNTIL[src_key] = now_ts + 180.0
            logger.warning("分时源 %s (%s) 异常，已熔断 3 分钟: %s", src_label, symbol, exc)

    if cached and len(cached[1]) >= 2:
        return cached[1], f"{cached[2]}(缓存)", cached[3], cached[4], " / ".join(errs)

    err_hint = " / ".join(errs)
    _MINUTE_CACHE[symbol] = (now_ts, [], "仅实时快照", 1, "", err_hint)
    return [], "仅实时快照", 1, "", err_hint


# ============================================================
# 免 API 密钥历史 K 线（日K / 周K / 月K）多源拉取与本地聚合
# ============================================================

async def _fetch_daily_kline_raw(symbol: str) -> tuple[list[dict], str]:
    """3 层免费多源拉取近 4 年前复权/不复权日K（10 分钟本地缓存，多人运行零限流）。"""
    now_ts = time.time()
    cached = _DAILY_KLINE_CACHE.get(symbol)
    if cached and (now_ts - cached[0] < 600.0) and cached[1]:
        return cached[1], cached[2]

    now_dt = datetime.now(ZoneInfo(TZ_NAME))
    start_compact = (now_dt - timedelta(days=1500)).strftime("%Y%m%d")
    end_compact = now_dt.strftime("%Y%m%d")

    async def _from_sina() -> list[dict]:
        url = f"{SCHEME}://{SINA_CN_HOST}/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
        params = {"symbol": symbol, "scale": "240", "ma": "no", "datalen": "1023"}
        headers = {"Referer": f"{SCHEME}://{REFERER_SINA}/", "User-Agent": "Mozilla/5.0"}
        async with httpx.AsyncClient(timeout=7.0) as client:
            resp = await client.get(url, params=params, headers=headers)
            resp.raise_for_status()
            raw = _extract_json_maybe_jsonp(resp.text)
        if not isinstance(raw, list):
            return []
        rows = []
        for it in raw:
            d = str(it.get("day", ""))[:10]
            o, h, l, c, v = _f(it.get("open")), _f(it.get("high")), _f(it.get("low")), _f(it.get("close")), _f(it.get("volume"))
            if len(d) == 10 and c > 0:
                rows.append({"date": d, "open": o or c, "high": h or c, "low": l or c, "close": c, "vol": v})
        return rows

    async def _from_em() -> list[dict]:
        secid = f"{'1' if symbol.startswith('sh') else '0'}.{symbol[2:]}"
        url = f"{SCHEME}://{EM_TRENDS_HOST}/api/qt/stock/kline/get"
        params = {
            "secid": secid,
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
            "klt": "101", "fqt": "1", "beg": start_compact, "end": end_compact,
        }
        headers = {"Referer": f"{SCHEME}://{REFERER_EM}/", "User-Agent": "Mozilla/5.0"}
        async with httpx.AsyncClient(timeout=7.0) as client:
            resp = await client.get(url, params=params, headers=headers)
            resp.raise_for_status()
            payload = resp.json()
        klines = ((payload.get("data") or {}).get("klines")) or []
        rows = []
        for line in klines:
            p = str(line).split(",")
            if len(p) < 6:
                continue
            d = p[0][:10]
            o, c, h, l, v = _f(p[1]), _f(p[2]), _f(p[3]), _f(p[4]), _f(p[5])
            if len(d) == 10 and c > 0:
                rows.append({"date": d, "open": o or c, "high": h or c, "low": l or c, "close": c, "vol": v})
        return rows

    async def _from_tx() -> list[dict]:
        url = f"{SCHEME}://{TX_WEB_MINUTE_HOST}/appstock/app/fqkline/get"
        headers = {"Referer": f"{SCHEME}://{REFERER_TX}/", "User-Agent": "Mozilla/5.0"}
        async with httpx.AsyncClient(timeout=7.0) as client:
            resp = await client.get(url, params={"param": f"{symbol},day,,,640,qfq"}, headers=headers)
            resp.raise_for_status()
            payload = resp.json()
        sym_obj = (payload.get("data") or {}).get(symbol) or {}
        bars = sym_obj.get("qfqday") or sym_obj.get("day") or []
        rows = []
        for b in bars:
            if not isinstance(b, (list, tuple)) or len(b) < 6:
                continue
            d = str(b[0])[:10]
            o, c, h, l, v = _f(b[1]), _f(b[2]), _f(b[3]), _f(b[4]), _f(b[5])
            if len(d) == 10 and c > 0:
                rows.append({"date": d, "open": o or c, "high": h or c, "low": l or c, "close": c, "vol": v})
        return rows

    for label, fn in [("新浪日K", _from_sina), ("东财日K", _from_em), ("腾讯日K", _from_tx)]:
        try:
            rows = await fn()
            if len(rows) >= 5:
                rows.sort(key=lambda x: x["date"])
                _DAILY_KLINE_CACHE[symbol] = (now_ts, rows, label)
                return rows, label
        except Exception as exc:
            logger.warning("日K源 %s (%s) 失败: %s", label, symbol, exc)

    if cached and cached[1]:
        return cached[1], f"{cached[2]}(缓存)"
    return [], "无数据"


def _aggregate_daily_bars(daily_bars: list[dict], period: str) -> list[dict]:
    """将真实日K在本地严格按自然周(ISO周)或自然月(YYYY-MM)聚合，零额外外部请求。"""
    if period == "day":
        return daily_bars
    buckets: dict[str, list[dict]] = {}
    order: list[str] = []
    for b in daily_bars:
        d_str = b["date"]
        if period == "week":
            dt = datetime.strptime(d_str, "%Y-%m-%d")
            iso = dt.isocalendar()
            key = f"{iso[0]}-W{iso[1]:02d}"
        else:
            key = d_str[:7]
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append(b)

    out = []
    for k in order:
        grp = buckets[k]
        out.append({
            "date": grp[-1]["date"],
            "open": grp[0]["open"],
            "high": max(x["high"] for x in grp),
            "low": min(x["low"] for x in grp),
            "close": grp[-1]["close"],
            "vol": round(sum(x["vol"] for x in grp), 1),
        })
    return out


async def build_kline_payload(code: str, period: str = "day") -> dict:
    """获取单只 ETF 的日K / 周K / 月K（自动融合盘中最新实时价，最后一根K线实时跳动）。"""
    c6 = "".join(ch for ch in str(code) if ch.isdigit())[:6]
    if len(c6) != 6:
        return {"code": code, "period": period, "dates": [], "ohlc": [], "closes": [], "vols": [], "source": "无效代码"}
    sym = f"{infer_market(c6)}{c6}"
    raw_daily, src = await _fetch_daily_kline_raw(sym)
    bars = [dict(b) for b in raw_daily]

    # 融合盘中实时价到当日日K，保证周K/月K也能实时反映盘中高低点
    live_name = c6
    try:
        quotes = await fetch_quotes_batch([sym])
        q = quotes.get(sym)
        if q and q["price"] > 0:
            live_name = q["name"] or c6
            q_date = q.get("quote_date") or datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d")
            o_px = q["open"] if q["open"] > 0 else q["price"]
            h_px = max(q["high"], q["price"], o_px) if q["high"] > 0 else max(q["price"], o_px)
            l_px = min(q["low"], q["price"], o_px) if q["low"] > 0 else min(q["price"], o_px)
            live_bar = {"date": q_date, "open": o_px, "high": h_px, "low": l_px, "close": q["price"], "vol": q["volume"]}
            if bars and bars[-1]["date"] == q_date:
                bars[-1] = live_bar
            elif not bars or q_date > bars[-1]["date"]:
                bars.append(live_bar)
    except Exception:
        pass

    agg = _aggregate_daily_bars(bars, period)
    return {
        "code": c6,
        "name": live_name,
        "period": period,
        "source": src,
        "count": len(agg),
        "dates": [x["date"] for x in agg],
        # ECharts candlestick 数据顺序: [open, close, lowest, highest]
        "ohlc": [[round(x["open"], 4), round(x["close"], 4), round(x["low"], 4), round(x["high"], 4)] for x in agg],
        "closes": [round(x["close"], 4) for x in agg],
        "vols": [round(x["vol"], 1) for x in agg],
    }


# ============================================================
# 盘中去噪高信号扫描（含 S2 ORB 突破 + 首次破均线状态机）
# ============================================================

def _detect_signals_for_etf(
    code: str,
    name: str,
    quote: dict,
    bars: list[dict],
    source_name: str,
    bar_mins: int,
    bar_date: str,
    err_hint: str,
    cfg: dict,
    overseas_regime: str,
) -> tuple[list[dict], dict]:
    prev_close = quote["prev_close"] or (bars[0]["price"] if bars else quote["price"])
    if prev_close <= 0:
        return [], {}

    merged = [dict(b) for b in bars]
    live_px = quote["price"]
    now_dt = datetime.now(ZoneInfo(TZ_NAME))
    now_hhmm = now_dt.strftime("%H:%M")
    today_iso = quote.get("quote_date") or now_dt.strftime("%Y-%m-%d")

    if not merged and live_px > 0:
        hist_map = _FALLBACK_MIN_HISTORY.setdefault(f"{code}_{today_iso}", {})
        if "09:30" <= now_hhmm <= "15:00" and not ("11:31" <= now_hhmm <= "12:59"):
            hist_map[now_hhmm] = {"time": now_hhmm, "price": live_px, "high": live_px, "low": live_px, "vol": 0.0, "vwap": live_px}
        elif not hist_map:
            hist_map[now_hhmm] = {"time": now_hhmm, "price": live_px, "high": live_px, "low": live_px, "vol": 0.0, "vwap": live_px}
        merged = [dict(hist_map[t]) for t in sorted(hist_map.keys())]
    elif live_px > 0 and merged:
        same_day = (not bar_date) or (bar_date == today_iso)
        if same_day:
            last_b = merged[-1]
            if last_b["time"] == now_hhmm:
                last_b["price"] = live_px
                last_b["high"] = max(last_b.get("high", live_px), live_px)
                last_b["low"] = min(last_b.get("low", live_px), live_px)
            elif "09:30" <= now_hhmm <= "15:00" and not ("11:31" <= now_hhmm <= "12:59"):
                if now_hhmm > last_b["time"]:
                    merged.append({
                        "time": now_hhmm, "price": live_px, "high": live_px, "low": live_px,
                        "vol": last_b["vol"], "vwap": last_b["vwap"],
                    })

    if not merged:
        return [], {}

    now_ts = time.time()
    buf = _TICK_BUFFERS.setdefault(code, deque(maxlen=120))
    if live_px > 0:
        buf.append((now_ts, live_px))

    surge_pct = float(cfg.get("surge_pct", 0.65))
    drop_pct = float(cfg.get("drop_pct", 0.65))
    stall_gain = float(cfg.get("stall_gain", 0.80))
    vol_mult = float(cfg.get("vol_mult", 1.8))
    cooldown_min = int(cfg.get("cooldown_min", 8))

    b3 = max(1, round(3 / bar_mins))
    b5 = max(1, round(5 / bar_mins))
    b15 = max(3, round(15 / bar_mins))
    age_stall_bars = max(1, round(5 / bar_mins))
    min_start_bar = 4 if bar_mins == 1 else 1
    min_stall_bar = max(2, round(10 / bar_mins))

    # 计算前 15 分钟 ORB 区间（09:30 ~ 09:45）
    orb_slice = [x for x in merged if x["time"] <= "09:45"]
    orb_ready = len(orb_slice) >= (10 if bar_mins == 1 else 3)
    orb_high = max(x.get("high", x["price"]) for x in orb_slice) if orb_ready else None
    orb_low = min(x.get("low", x["price"]) for x in orb_slice) if orb_ready else None
    orb_triggers = 0
    orb_last_dir = 0  # +1 / -1

    # 首次破均线状态机：只有在均价线上方武装后，首次跌破才触发，站回均价线才重新武装
    vwap_armed = False

    signals: list[dict] = []
    last_fired_idx: dict[str, int] = {}

    running_high = merged[0]["price"]
    running_high_idx = 0
    max_vwap_dev = 0.0
    cum_vol_sum = 0.0

    for i, b in enumerate(merged):
        px = b["price"]
        vwap = b["vwap"] or px
        vol = b["vol"]
        t_str = b["time"]
        cum_vol_sum += vol

        if px > running_high:
            running_high = px
            running_high_idx = i

        pct_chg = (px - prev_close) / prev_close * 100.0
        vwap_dev = (px - vwap) / vwap * 100.0 if vwap > 0 else 0.0
        if vwap_dev > max_vwap_dev:
            max_vwap_dev = vwap_dev

        # 状态机武装：站回均价线上方 (+0.05%) 且日内曾走强
        day_high_pct = (running_high - prev_close) / prev_close * 100.0
        was_strong = (day_high_pct >= max(0.85, stall_gain)) or (max_vwap_dev >= 0.55)
        if was_strong and vwap_dev >= 0.05:
            vwap_armed = True

        if i < min_start_bar or t_str < "09:34":
            continue

        p3 = merged[max(0, i - b3)]["price"]
        p5 = merged[max(0, i - b5)]["price"]
        ret_3m = (px - p3) / p3 * 100.0 if p3 > 0 else 0.0
        ret_5m = (px - p5) / p5 * 100.0 if p5 > 0 else 0.0

        hist_slice = merged[max(0, i - b15):i]
        avg_vol_15 = sum(x["vol"] for x in hist_slice) / len(hist_slice) if hist_slice else 0.0
        recent_vol = max(vol, merged[i - 1]["vol"] if (bar_mins == 1 and i > 0) else 0.0)
        v_ratio = round(recent_vol / avg_vol_15, 2) if avg_vol_15 > 0 else 1.0

        day_avg_vol = cum_vol_sum / (i + 1)
        is_latest = (i == len(merged) - 1)
        imbalance = quote["imbalance"] if is_latest else 0.0

        def can_fire(sig_type: str) -> bool:
            return (i - last_fired_idx.get(sig_type, -999)) * bar_mins >= cooldown_min

        # ---------- 信号 1：⚡ 急拉 (SURGE_SPIKE) ----------
        is_surge_speed = (ret_3m >= surge_pct or ret_5m >= surge_pct * 1.35) if bar_mins == 1 else (ret_5m >= surge_pct * 1.35)
        if is_surge_speed and (v_ratio >= vol_mult or vwap_dev >= 0.65) and can_fire("SURGE_SPIKE"):
            last_fired_idx["SURGE_SPIKE"] = i
            overextended = (vwap_dev >= 0.80) or (pct_chg >= 2.0) or (overseas_regime == "WEAK" and vwap_dev >= 0.50)
            action = "远离均线急拉冲顶 · 结合MACD红柱缩头可减0.5成" if overextended else "放量急拉异动 · 切勿追高，观察能否站稳"
            signals.append({
                "id": f"{code}_{t_str}_SURGE",
                "code": code, "name": name, "time": t_str,
                "type": "SURGE_SPIKE", "tag": "⚡急拉",
                "level": "SELL_OPPORTUNITY" if overextended else "WATCH_SURGE",
                "price": px, "pct_chg": round(pct_chg, 2), "vwap_dev": round(vwap_dev, 2),
                "action": action,
                "reason": f"3m {ret_3m:+.2f}% / 5m {ret_5m:+.2f}% · 量比 {v_ratio:.1f}x · 偏离均线 {vwap_dev:+.2f}%",
            })

        # ---------- 信号 2：🔻 急跌 (PLUNGE_DROP) ----------
        is_drop_speed = (ret_3m <= -drop_pct or ret_5m <= -drop_pct * 1.35) if bar_mins == 1 else (ret_5m <= -drop_pct * 1.35)
        if is_drop_speed and (v_ratio >= vol_mult or vwap_dev <= -0.60) and can_fire("PLUNGE_DROP"):
            last_fired_idx["PLUNGE_DROP"] = i
            recent_low_3 = min(merged[k]["price"] for k in range(max(0, i - 2), i + 1))
            rebound_bps = (px - recent_low_3) / recent_low_3 * 100.0 if recent_low_3 > 0 else 0.0
            has_support = (rebound_bps >= 0.15) or (is_latest and imbalance >= 20.0)
            action = "急跌现承接回勾 · 仅作15-30m短反抽参考(0.5成)" if (has_support and overseas_regime != "WEAK") else "放量急跌风险 · 禁接飞刀，等企稳再看"
            signals.append({
                "id": f"{code}_{t_str}_DROP",
                "code": code, "name": name, "time": t_str,
                "type": "PLUNGE_DROP", "tag": "🔻急跌",
                "level": "BUY_OPPORTUNITY" if (has_support and overseas_regime != "WEAK") else "RISK_DROP",
                "price": px, "pct_chg": round(pct_chg, 2), "vwap_dev": round(vwap_dev, 2),
                "action": action,
                "reason": f"3m {ret_3m:+.2f}% / 5m {ret_5m:+.2f}% · 量比 {v_ratio:.1f}x · 偏离均线 {vwap_dev:+.2f}%",
            })

        # ---------- 信号 3：⚠️ 高位放量滞涨 (已砍掉易卖飞的纯横盘分支) ----------
        pullback_from_high = (running_high - px) / running_high * 100.0 if running_high > 0 else 0.0
        high_age_bars = i - running_high_idx
        in_high_zone = (pct_chg >= stall_gain or vwap_dev >= 0.55) and (pullback_from_high <= 0.45)
        if in_high_zone and high_age_bars >= age_stall_bars and i >= min_stall_bar and can_fire("HIGH_STALL"):
            w_slice = merged[max(0, i - b5 + 1):i + 1]
            avg_vol_5 = sum(x["vol"] for x in w_slice) / len(w_slice)
            vol_churn = day_avg_vol > 0 and (avg_vol_5 >= day_avg_vol * 1.25)
            heavy_ask = is_latest and (imbalance <= -20.0)
            flat_or_fade = (ret_5m <= 0.12) and (px < running_high * 0.9992)
            # 严格要求必须有放量不涨或五档重卖压，绝不对无量空中加油误报
            if flat_or_fade and (vol_churn or heavy_ask):
                last_fired_idx["HIGH_STALL"] = i
                extra = f" · 卖压委比 {imbalance:+.0f}%" if heavy_ask else f" · 5m均量 {avg_vol_5 / max(day_avg_vol, 1):.1f}x"
                signals.append({
                    "id": f"{code}_{t_str}_STALL",
                    "code": code, "name": name, "time": t_str,
                    "type": "HIGH_STALL", "tag": "⚠️放量滞涨",
                    "level": "RISK_STALL",
                    "price": px, "pct_chg": round(pct_chg, 2), "vwap_dev": round(vwap_dev, 2),
                    "action": "高位放量/重压滞涨 · 建议先减0.5成落袋",
                    "reason": f"已 {high_age_bars * bar_mins} 分钟未创新高(回撤 {pullback_from_high:.2f}%) · 涨幅 {pct_chg:+.2f}%{extra}",
                })

        # ---------- 信号 4：🛡️ 首次冲高破均线 (状态机去重，绝不每8分钟刷屏) ----------
        if vwap_armed and vwap_dev <= -0.25 and ret_3m <= -0.15:
            vwap_armed = False
            last_fired_idx["VWAP_BREAKDOWN"] = i
            ov_tag = "外围共振高危" if overseas_regime in ("WEAK", "STRONG") else "外围中性观察"
            signals.append({
                "id": f"{code}_{t_str}_VWAP_BRK",
                "code": code, "name": name, "time": t_str,
                "type": "VWAP_BREAKDOWN", "tag": "🛡️首次破均线",
                "level": "RISK_BREAK",
                "price": px, "pct_chg": round(pct_chg, 2), "vwap_dev": round(vwap_dev, 2),
                "action": f"冲高后首次砸穿均价线({ov_tag}) · 防阴跌，慎低吸",
                "reason": f"日内曾冲至 {day_high_pct:+.2f}%，首次破VWAP({vwap_dev:+.2f}%) · 站回均线前不再重复提示",
            })

        # ---------- 信号 5：📈/📉 S2 开盘15m ORB 顺势突破（回测全正收益核心引擎） ----------
        if orb_ready and orb_high and orb_low and orb_triggers < 2 and "09:46" <= t_str <= "14:15":
            if px > orb_high * 1.0015 and px > vwap and v_ratio >= 1.1 and orb_last_dir != 1 and can_fire("ORB_BREAK"):
                orb_triggers += 1
                orb_last_dir = 1
                last_fired_idx["ORB_BREAK"] = i
                signals.append({
                    "id": f"{code}_{t_str}_ORB_LONG",
                    "code": code, "name": name, "time": t_str,
                    "type": "ORB_LONG", "tag": "📈ORB突破",
                    "level": "ORB_LONG",
                    "price": px, "pct_chg": round(pct_chg, 2), "vwap_dev": round(vwap_dev, 2),
                    "action": f"S2放量突破15m高点({orb_high:.3f}) · 顺势正T参考0.5成，破VWAP止损",
                    "reason": f"前15m区间 [{orb_low:.3f}, {orb_high:.3f}] · 量比 {v_ratio:.1f}x · 站稳均线 {vwap_dev:+.2f}%",
                })
            elif px < orb_low * 0.9985 and px < vwap and v_ratio >= 1.1 and orb_last_dir != -1 and can_fire("ORB_BREAK"):
                orb_triggers += 1
                orb_last_dir = -1
                last_fired_idx["ORB_BREAK"] = i
                signals.append({
                    "id": f"{code}_{t_str}_ORB_SHORT",
                    "code": code, "name": name, "time": t_str,
                    "type": "ORB_SHORT", "tag": "📉ORB破位",
                    "level": "ORB_SHORT",
                    "price": px, "pct_chg": round(pct_chg, 2), "vwap_dev": round(vwap_dev, 2),
                    "action": f"S2放量跌破15m低点({orb_low:.3f}) · 顺势反T参考0.5成，站回VWAP止损",
                    "reason": f"前15m区间 [{orb_low:.3f}, {orb_high:.3f}] · 量比 {v_ratio:.1f}x · 压在均线下 {vwap_dev:+.2f}%",
                })

    last = merged[-1]
    last_px = last["price"]
    last_vwap = last["vwap"] or last_px
    p3_now = merged[max(0, len(merged) - 1 - b3)]["price"]
    ret_3m_now = round((last_px - p3_now) / p3_now * 100.0, 2) if p3_now > 0 else 0.0

    ret_60s = 0.0
    if len(buf) >= 2:
        ref_px = buf[0][1]
        for ts_b, px_b in buf:
            if now_ts - ts_b <= 65.0:
                ref_px = px_b
                break
        if ref_px > 0:
            ret_60s = round((last_px - ref_px) / ref_px * 100.0, 2)

    recent_15 = merged[max(0, len(merged) - 1 - b15):-1]
    avg15 = sum(x["vol"] for x in recent_15) / len(recent_15) if recent_15 else 0.0
    vol_ratio_now = round(last["vol"] / avg15, 2) if avg15 > 0 else 1.0

    active_badge = None
    if signals:
        latest_sig = signals[-1]
        sig_idx = next((idx for idx in range(len(merged) - 1, -1, -1) if merged[idx]["time"] == latest_sig["time"]), -1)
        if sig_idx >= 0 and (len(merged) - 1 - sig_idx) * bar_mins <= 6:
            active_badge = latest_sig

    pct_series = [round((b["price"] - prev_close) / prev_close * 100.0, 2) for b in merged]
    vwap_pct_series = [round((b["vwap"] - prev_close) / prev_close * 100.0, 2) for b in merged]

    metrics = {
        "code": code,
        "symbol": f"{infer_market(code)}{code}",
        "name": quote["name"] or name,
        "price": last_px,
        "prev_close": prev_close,
        "pct_chg": round((last_px - prev_close) / prev_close * 100.0, 2),
        "high": max(quote["high"], running_high),
        "low": quote["low"],
        "amount_yi": quote["amount_yi"],
        "vwap": last_vwap,
        "vwap_dev": round((last_px - last_vwap) / last_vwap * 100.0, 2) if last_vwap > 0 else 0.0,
        "orb_high": round(orb_high, 4) if orb_high else None,
        "orb_low": round(orb_low, 4) if orb_low else None,
        "ret_60s": ret_60s,
        "ret_3m": ret_3m_now,
        "vol_ratio": vol_ratio_now,
        "high_age_min": (len(merged) - 1 - running_high_idx) * bar_mins,
        "imbalance": quote["imbalance"],
        "bids": quote["bids"],
        "asks": quote["asks"],
        "active_signal": active_badge,
        "data_source": source_name,
        "bar_mins": bar_mins,
        "bar_count": len(merged),
        "bar_date": bar_date or today_iso,
        "fetch_error": err_hint,
        "times": [b["time"] for b in merged],
        "prices": [b["price"] for b in merged],
        "vwaps": [b["vwap"] for b in merged],
        "vols": [b["vol"] for b in merged],
        "pct_series": pct_series,
        "vwap_pct_series": vwap_pct_series,
        "signals": signals,
    }
    return signals, metrics


async def build_radar_snapshot(
    codes: list[str],
    surge_pct: float = 0.65,
    drop_pct: float = 0.65,
    stall_gain: float = 0.80,
    vol_mult: float = 1.8,
    cooldown_min: int = 8,
) -> dict:
    clean_codes = []
    seen = set()
    for c in codes:
        c6 = "".join(ch for ch in str(c) if ch.isdigit())[:6]
        if len(c6) == 6 and c6 not in seen:
            seen.add(c6)
            clean_codes.append(c6)
    if not clean_codes:
        clean_codes = [x["code"] for x in DEFAULT_WATCHLIST]

    symbols = [f"{infer_market(c)}{c}" for c in clean_codes]
    now_dt = datetime.now(ZoneInfo(TZ_NAME))
    now_ts = time.time()

    cache_key = ",".join(symbols)
    cached_q = _QUOTE_CACHE.get(cache_key)
    if cached_q and (now_ts - cached_q[0] < 1.5):
        quotes = cached_q[1]
    else:
        quotes = await fetch_quotes_batch(symbols)
        _QUOTE_CACHE[cache_key] = (now_ts, quotes)

    async with httpx.AsyncClient(timeout=5.0) as client:
        minute_tasks = [_fetch_single_minute_bars(client, sym) for sym in symbols]
        overseas_task = fetch_overseas_strip()
        results = await asyncio.gather(overseas_task, *minute_tasks, return_exceptions=True)

    overseas = results[0] if isinstance(results[0], dict) else {"items": [], "score": 0.0, "regime": "NEUTRAL", "hint": ""}
    minute_map = {}
    for sym, res in zip(symbols, results[1:]):
        if isinstance(res, tuple) and len(res) == 5:
            minute_map[sym] = res
        else:
            minute_map[sym] = ([], "仅实时快照", 1, "", str(res))

    cfg = {
        "surge_pct": surge_pct,
        "drop_pct": drop_pct,
        "stall_gain": stall_gain,
        "vol_mult": vol_mult,
        "cooldown_min": cooldown_min,
    }

    default_name_map = {x["code"]: x["name"] for x in DEFAULT_WATCHLIST}
    etf_items = []
    all_signals = []
    sources_used = set()

    for code, sym in zip(clean_codes, symbols):
        q = quotes.get(sym)
        if not q:
            continue
        bars, src_label, bar_mins, bar_date, err_hint = minute_map.get(sym, ([], "仅实时快照", 1, "", ""))
        sources_used.add(src_label)
        sigs, metrics = _detect_signals_for_etf(
            code=code,
            name=default_name_map.get(code, code),
            quote=q,
            bars=bars,
            source_name=src_label,
            bar_mins=bar_mins,
            bar_date=bar_date,
            err_hint=err_hint,
            cfg=cfg,
            overseas_regime=overseas.get("regime", "NEUTRAL"),
        )
        if metrics:
            etf_items.append(metrics)
            all_signals.extend(sigs)

    all_signals.sort(key=lambda x: (x["time"], x["code"]), reverse=True)

    hhmm = now_dt.strftime("%H:%M")
    is_weekday = now_dt.weekday() < 5
    if not is_weekday or hhmm < "09:15" or hhmm > "15:02":
        session = {"code": "CLOSED", "label": "非交易时段（展示最近交易日异动回溯）"}
    elif "09:15" <= hhmm < "09:30":
        session = {"code": "AUCTION", "label": "集合竞价观察期"}
    elif "09:30" <= hhmm < "09:35":
        session = {"code": "PROTECT", "label": "开盘前5分钟波动过滤期"}
    elif "09:35" <= hhmm <= "10:30":
        session = {"code": "PRIME_AM", "label": "早盘高波动异动窗"}
    elif "10:30" < hhmm <= "11:30":
        session = {"code": "MID_AM", "label": "上午盘中盯盘"}
    elif "11:30" < hhmm < "13:00":
        session = {"code": "LUNCH", "label": "午间休市"}
    elif "13:00" <= hhmm <= "14:35":
        session = {"code": "PM", "label": "午后盘中盯盘"}
    elif "14:35" < hhmm <= "14:55":
        session = {"code": "TAIL", "label": "尾盘调仓 / 核对过夜仓位窗口"}
    else:
        session = {"code": "CLOSE_AUC", "label": "收盘集合竞价（锁单）"}

    return {
        "fetched_at": now_dt.strftime("%H:%M:%S"),
        "date": now_dt.strftime("%Y-%m-%d"),
        "session": session,
        "overseas": overseas,
        "minute_sources": sorted(sources_used),
        "etfs": etf_items,
        "signals": all_signals[:60],
    }
