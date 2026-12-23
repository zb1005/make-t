"""
A股 ETF 盘中纯高信号异动雷达后端引擎（极简去噪版）

仅盯 4 类高辨识度、明显风险或机会的异动信号，彻底剔除低胜率震荡噪音：
  1. ⚡ 急拉 (SURGE_SPIKE)：3分钟/5分钟快速脉冲拉升 + 放量或显著偏离均价线（区分初段突破与远离均线冲顶）
  2. 🔻 急跌 (PLUNGE_DROP)：3分钟/5分钟放量急杀（严格区分“垂直下杀禁接飞刀”与“放量承接企稳机会”）
  3. ⚠️ 高位滞涨 (HIGH_STALL)：高位横盘5分钟以上不创新高 + 放量不涨或五档卖压沉重（明显派发风险）
  4. 🛡️ 冲高破均线 (VWAP_BREAKDOWN)：日内曾冲高走强后放量砸穿分时均价线（A股典型利好兑现转弱风险）
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx

from config import TZ_NAME

logger = logging.getLogger("radar")

SCHEME = "https"
QUOTE_HOST = "qt.gtimg.cn"
MINUTE_HOST = "web.ifzq.gtimg.cn"
REFERER_HOST = "gu.qq.com"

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

# 内存缓存（支持前端 2 秒高频轮询，不打爆行情源）
_QUOTE_CACHE: dict[str, tuple[float, dict]] = {}
_MINUTE_CACHE: dict[str, tuple[float, list[dict]]] = {}
_OVERSEAS_CACHE: dict = {"ts": 0.0, "data": []}
# 2秒级内存滚动 tick 缓冲，捕捉分钟内的极速拉砸
_TICK_BUFFERS: dict[str, deque] = {}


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


async def fetch_quotes_batch(symbols: list[str]) -> dict[str, dict]:
    """一次异步请求批量拉取 A股ETF（含五档盘口）或外围指数实时快照。"""
    if not symbols:
        return {}
    url = f"{SCHEME}://{QUOTE_HOST}/q={','.join(symbols)}"
    headers = {"Referer": f"{SCHEME}://{REFERER_HOST}/", "User-Agent": "Mozilla/5.0"}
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
        hint = "外围/港科偏强：初段急拉慎卖飞，重点盯「高位滞涨」与「冲高破均线」"
    else:
        regime = "NEUTRAL"
        hint = "外围中性（A股常规弱势震荡）：冲高滞涨与急拉偏离果断落袋，急跌等放量承接再看"

    return {"items": items, "score": score, "regime": regime, "hint": hint}


async def _fetch_single_minute_bars(client: httpx.AsyncClient, symbol: str) -> list[dict]:
    """拉取单只ETF当日1分钟分时数据（15秒缓存）。"""
    now_ts = time.time()
    cached = _MINUTE_CACHE.get(symbol)
    if cached and (now_ts - cached[0] < 15.0):
        return cached[1]

    url = f"{SCHEME}://{MINUTE_HOST}/appstock/app/minute/query"
    headers = {"Referer": f"{SCHEME}://{REFERER_HOST}/", "User-Agent": "Mozilla/5.0"}
    try:
        resp = await client.get(url, params={"code": symbol}, headers=headers)
        resp.raise_for_status()
        payload = resp.json()
        raw_list = (((payload.get("data") or {}).get(symbol) or {}).get("data") or {}).get("data") or []
    except Exception as exc:
        logger.warning("分时拉取失败 %s: %s", symbol, exc)
        return cached[1] if cached else []

    bars: list[dict] = []
    prev_cum_vol = 0.0
    cum_pv = 0.0
    cum_v = 0.0

    for line in raw_list:
        parts = str(line).strip().split()
        if len(parts) < 3:
            continue
        hhmm_raw = parts[0]
        if len(hhmm_raw) == 4:
            hhmm = f"{hhmm_raw[:2]}:{hhmm_raw[2:]}"
        else:
            hhmm = hhmm_raw
        px = _f(parts[1])
        v_raw = _f(parts[2])
        if px <= 0:
            continue

        # 腾讯分时成交量为当日累计值，差分化为每分钟增量成交量
        inc_vol = max(0.0, v_raw - prev_cum_vol) if bars and v_raw >= prev_cum_vol else max(0.0, v_raw)
        prev_cum_vol = v_raw

        w = inc_vol if inc_vol > 0 else 1.0
        cum_pv += px * w
        cum_v += w
        vwap = round(cum_pv / cum_v, 4)

        bars.append({
            "time": hhmm,
            "price": px,
            "vol": round(inc_vol, 1),
            "vwap": vwap,
        })

    _MINUTE_CACHE[symbol] = (now_ts, bars)
    return bars


def _detect_signals_for_etf(
    code: str,
    name: str,
    quote: dict,
    bars: list[dict],
    cfg: dict,
    overseas_regime: str,
) -> tuple[list[dict], dict]:
    """
    对单只 ETF 当日 1 分钟分时序列（融合最新 2 秒实时价）执行严格高信号异动扫描。
    返回: (今日异动信号列表, 实时盘面指标摘要)
    """
    prev_close = quote["prev_close"] or (bars[0]["price"] if bars else quote["price"])
    if prev_close <= 0:
        return [], {}

    # 融合最新实时价到最后一分钟，确保 2 秒级别响应
    merged = [dict(b) for b in bars]
    live_px = quote["price"]
    now_hhmm = datetime.now(ZoneInfo(TZ_NAME)).strftime("%H:%M")
    if live_px > 0:
        if merged:
            last_b = merged[-1]
            if last_b["time"] == now_hhmm:
                last_b["price"] = live_px
            elif "09:30" <= now_hhmm <= "15:00" and not ("11:31" <= now_hhmm <= "12:59"):
                if now_hhmm > last_b["time"]:
                    merged.append({
                        "time": now_hhmm,
                        "price": live_px,
                        "vol": last_b["vol"],
                        "vwap": last_b["vwap"],
                    })
        else:
            merged.append({"time": now_hhmm, "price": live_px, "vol": 0.0, "vwap": live_px})

    if not merged:
        return [], {}

    # 更新 2 秒滚动 tick 缓冲，用于捕捉 60~180 秒极速脉冲
    now_ts = time.time()
    buf = _TICK_BUFFERS.setdefault(code, deque(maxlen=120))
    if live_px > 0:
        buf.append((now_ts, live_px))

    surge_pct = float(cfg.get("surge_pct", 0.65))
    drop_pct = float(cfg.get("drop_pct", 0.65))
    stall_gain = float(cfg.get("stall_gain", 0.80))
    vol_mult = float(cfg.get("vol_mult", 1.8))
    cooldown_min = int(cfg.get("cooldown_min", 8))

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

        # 开盘前 4 分钟集合竞价消化期不做误报
        if i < 4 or t_str < "09:34":
            continue

        # 3分钟、5分钟涨跌速度
        p3 = merged[max(0, i - 3)]["price"]
        p5 = merged[max(0, i - 5)]["price"]
        ret_3m = (px - p3) / p3 * 100.0 if p3 > 0 else 0.0
        ret_5m = (px - p5) / p5 * 100.0 if p5 > 0 else 0.0

        # 相对近15分钟均量倍率
        hist_slice = merged[max(0, i - 15):i]
        avg_vol_15 = sum(x["vol"] for x in hist_slice) / len(hist_slice) if hist_slice else 0.0
        recent_vol = max(vol, merged[i - 1]["vol"] if i > 0 else 0.0)
        v_ratio = round(recent_vol / avg_vol_15, 2) if avg_vol_15 > 0 else 1.0

        day_avg_vol = cum_vol_sum / (i + 1)
        is_latest = (i == len(merged) - 1)
        imbalance = quote["imbalance"] if is_latest else 0.0

        def can_fire(sig_type: str) -> bool:
            return (i - last_fired_idx.get(sig_type, -999)) >= cooldown_min

        # ---------- 信号 1：⚡ 急拉 (SURGE_SPIKE) ----------
        is_surge_speed = (ret_3m >= surge_pct) or (ret_5m >= surge_pct * 1.35)
        if is_surge_speed and (v_ratio >= vol_mult or vwap_dev >= 0.65) and can_fire("SURGE_SPIKE"):
            last_fired_idx["SURGE_SPIKE"] = i
            overextended = (vwap_dev >= 0.80) or (pct_chg >= 2.0) or (overseas_regime == "WEAK" and vwap_dev >= 0.50)
            if overextended:
                action = "远离均线急拉冲顶 · 建议反T先减0.5成"
                level = "SELL_OPPORTUNITY"
            else:
                action = "放量急拉异动 · 切勿追高，观察能否站稳"
                level = "WATCH_SURGE"
            signals.append({
                "id": f"{code}_{t_str}_SURGE",
                "code": code,
                "name": name,
                "time": t_str,
                "type": "SURGE_SPIKE",
                "tag": "⚡急拉",
                "level": level,
                "price": px,
                "pct_chg": round(pct_chg, 2),
                "vwap_dev": round(vwap_dev, 2),
                "action": action,
                "reason": f"3m {ret_3m:+.2f}% / 5m {ret_5m:+.2f}% · 量比 {v_ratio:.1f}x · 偏离均线 {vwap_dev:+.2f}%",
            })

        # ---------- 信号 2：🔻 急跌 (PLUNGE_DROP) ----------
        is_drop_speed = (ret_3m <= -drop_pct) or (ret_5m <= -drop_pct * 1.35)
        if is_drop_speed and (v_ratio >= vol_mult or vwap_dev <= -0.60) and can_fire("PLUNGE_DROP"):
            last_fired_idx["PLUNGE_DROP"] = i
            # 严格防接飞刀：判断是否止跌回勾或盘口有明显买盘承接
            recent_low_3 = min(merged[k]["price"] for k in range(max(0, i - 2), i + 1))
            rebound_bps = (px - recent_low_3) / recent_low_3 * 100.0 if recent_low_3 > 0 else 0.0
            has_support = (rebound_bps >= 0.15) or (is_latest and imbalance >= 20.0)
            if has_support and overseas_regime != "WEAK":
                action = "急跌后现承接回勾 · 可轻仓试接0.5成"
                level = "BUY_OPPORTUNITY"
            else:
                action = "放量急跌风险 · 禁接飞刀，等企稳再看"
                level = "RISK_DROP"
            signals.append({
                "id": f"{code}_{t_str}_DROP",
                "code": code,
                "name": name,
                "time": t_str,
                "type": "PLUNGE_DROP",
                "tag": "🔻急跌",
                "level": level,
                "price": px,
                "pct_chg": round(pct_chg, 2),
                "vwap_dev": round(vwap_dev, 2),
                "action": action,
                "reason": f"3m {ret_3m:+.2f}% / 5m {ret_5m:+.2f}% · 量比 {v_ratio:.1f}x · 偏离均线 {vwap_dev:+.2f}%",
            })

        # ---------- 信号 3：⚠️ 高位滞涨 (HIGH_STALL) ----------
        pullback_from_high = (running_high - px) / running_high * 100.0 if running_high > 0 else 0.0
        high_age = i - running_high_idx
        in_high_zone = (pct_chg >= stall_gain or vwap_dev >= 0.55) and (pullback_from_high <= 0.45)
        if in_high_zone and high_age >= 5 and i >= 10 and can_fire("HIGH_STALL"):
            avg_vol_5 = sum(merged[k]["vol"] for k in range(i - 4, i + 1)) / 5.0
            vol_churn = day_avg_vol > 0 and (avg_vol_5 >= day_avg_vol * 1.25)
            heavy_ask = is_latest and (imbalance <= -20.0)
            flat_or_fade = (ret_5m <= 0.12) and (px < running_high * 0.9992)
            if flat_or_fade and (vol_churn or heavy_ask or high_age >= 10):
                last_fired_idx["HIGH_STALL"] = i
                extra = f" · 卖压委比 {imbalance:+.0f}%" if heavy_ask else (f" · 5m均量 {avg_vol_5 / max(day_avg_vol, 1):.1f}x" if vol_churn else "")
                signals.append({
                    "id": f"{code}_{t_str}_STALL",
                    "code": code,
                    "name": name,
                    "time": t_str,
                    "type": "HIGH_STALL",
                    "tag": "⚠️高位滞涨",
                    "level": "RISK_STALL",
                    "price": px,
                    "pct_chg": round(pct_chg, 2),
                    "vwap_dev": round(vwap_dev, 2),
                    "action": "高位放量滞涨风险 · 建议先减0.5成落袋",
                    "reason": f"已 {high_age} 分钟未创新高(回撤 {pullback_from_high:.2f}%) · 涨幅 {pct_chg:+.2f}%{extra}",
                })

        # ---------- 信号 4：🛡️ 冲高破均线 (VWAP_BREAKDOWN) ----------
        day_high_pct = (running_high - prev_close) / prev_close * 100.0
        was_strong = (day_high_pct >= max(0.85, stall_gain)) or (max_vwap_dev >= 0.55)
        if was_strong and vwap_dev <= -0.25 and ret_3m <= -0.18 and can_fire("VWAP_BREAKDOWN"):
            last_fired_idx["VWAP_BREAKDOWN"] = i
            signals.append({
                "id": f"{code}_{t_str}_VWAP_BRK",
                "code": code,
                "name": name,
                "time": t_str,
                "type": "VWAP_BREAKDOWN",
                "tag": "🛡️破均线",
                "level": "RISK_BREAK",
                "price": px,
                "pct_chg": round(pct_chg, 2),
                "vwap_dev": round(vwap_dev, 2),
                "action": "冲高回落砸穿均价线 · 防弱势阴跌，慎低吸",
                "reason": f"日内曾冲至 {day_high_pct:+.2f}%，现跌破VWAP({vwap_dev:+.2f}%) · 3m {ret_3m:+.2f}%",
            })

    # 汇总最新状态指标
    last = merged[-1]
    last_px = last["price"]
    last_vwap = last["vwap"] or last_px
    p3_now = merged[max(0, len(merged) - 4)]["price"]
    ret_3m_now = round((last_px - p3_now) / p3_now * 100.0, 2) if p3_now > 0 else 0.0

    # 结合内存 tick 缓冲计算 60 秒极速变动
    ret_60s = 0.0
    if len(buf) >= 2:
        ref_px = buf[0][1]
        for ts_b, px_b in buf:
            if now_ts - ts_b <= 65.0:
                ref_px = px_b
                break
        if ref_px > 0:
            ret_60s = round((last_px - ref_px) / ref_px * 100.0, 2)

    recent_15 = merged[max(0, len(merged) - 16):-1]
    avg15 = sum(x["vol"] for x in recent_15) / len(recent_15) if recent_15 else 0.0
    vol_ratio_now = round(last["vol"] / avg15, 2) if avg15 > 0 else 1.0

    # 判定当前 5 分钟内是否有活跃异动徽章
    active_badge = None
    if signals:
        latest_sig = signals[-1]
        # 如果最新异动发生在最后 6 根 1 分钟 K 线内，标为当前活跃状态
        sig_idx = next((idx for idx in range(len(merged) - 1, -1, -1) if merged[idx]["time"] == latest_sig["time"]), -1)
        if sig_idx >= len(merged) - 6:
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
        "ret_60s": ret_60s,
        "ret_3m": ret_3m_now,
        "vol_ratio": vol_ratio_now,
        "high_age_min": len(merged) - 1 - running_high_idx,
        "imbalance": quote["imbalance"],
        "bids": quote["bids"],
        "asks": quote["asks"],
        "active_signal": active_badge,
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
    """构建多只自选 ETF 的完整高信号异动雷达快照（2秒级无阻塞）。"""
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

    # 1.5 秒级实时盘口去重缓存
    cache_key = ",".join(symbols)
    cached_q = _QUOTE_CACHE.get(cache_key)
    if cached_q and (now_ts - cached_q[0] < 1.5):
        quotes = cached_q[1]
    else:
        quotes = await fetch_quotes_batch(symbols)
        _QUOTE_CACHE[cache_key] = (now_ts, quotes)

    # 并发拉取外围上下文 + 全部自选 ETF 1 分钟分时
    async with httpx.AsyncClient(timeout=6.0) as client:
        minute_tasks = [_fetch_single_minute_bars(client, sym) for sym in symbols]
        overseas_task = fetch_overseas_strip()
        results = await asyncio.gather(overseas_task, *minute_tasks, return_exceptions=True)

    overseas = results[0] if isinstance(results[0], dict) else {"items": [], "score": 0.0, "regime": "NEUTRAL", "hint": ""}
    minute_map = {}
    for sym, res in zip(symbols, results[1:]):
        minute_map[sym] = res if isinstance(res, list) else []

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

    for code, sym in zip(clean_codes, symbols):
        q = quotes.get(sym)
        if not q:
            continue
        bars = minute_map.get(sym, [])
        sigs, metrics = _detect_signals_for_etf(
            code=code,
            name=default_name_map.get(code, code),
            quote=q,
            bars=bars,
            cfg=cfg,
            overseas_regime=overseas.get("regime", "NEUTRAL"),
        )
        if metrics:
            etf_items.append(metrics)
            all_signals.extend(sigs)

    # 警报流按时间倒序排列（最新异动置顶）
    all_signals.sort(key=lambda x: (x["time"], x["code"]), reverse=True)

    # A股时段判定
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
        "etfs": etf_items,
        "signals": all_signals[:60],
    }
