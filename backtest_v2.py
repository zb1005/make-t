"""
A股 ETF 盘中做 T v2 诊断与重构回测（严格零未来函数 + 真实外围多源修复）

基于 v1 回测暴露的三大死穴（逆势网格加层 + 单边涨日无止损 + 14:50 硬平暴击），
本脚本在同一批真实 5 分钟 K 线上横向对比 4 套完全不同范式的做 T 策略：

  S1. 顺势回踩/反抽 T（VWAP 方向锁 + EMA/MACD顺势 + 硬止损，绝不逆势摸顶/接飞刀）
  S2. 开盘 15 分钟 ORB 突破顺势 T（专吃单边涨日/跌日大波段，震荡日空仓不磨损）
  S3. 带硬止损的均值回归 + 美/韩外围方向门控（保留震荡日胜率，单向封顶 0.5 成 + 0.6% 止损）
  S4. 跨日滚动 0.5 成波段反 T（不强制 14:50 追高认亏，允许留现金等 1~3 日回踩配对，全程市值透明盯市）

用法：
  py backtest_v2.py
  py backtest_v2.py --codes 159558,159530,562500,588000,510300 --export
"""

from __future__ import annotations

import argparse
import json
import math
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

import akshare as ak
import httpx
import numpy as np
import pandas as pd

SCHEME = "https"
SINA_CN_HOST = "quotes.sina.cn"
SINA_US_HOST = "stock.finance.sina.com.cn"
TX_MKLINE_HOST = "ifzq.gtimg.cn"
TX_KLINE_HOST = "web.ifzq.gtimg.cn"
REFERER_HOST = "gu.qq.com"

DEFAULT_CODES = [
    ("159558", "半导体设备ETF"),
    ("159530", "机器人ETF易方达"),
    ("562500", "机器人ETF"),
    ("588000", "科创50ETF"),
    ("510300", "沪深300ETF"),
]


def infer_market(code: str) -> str:
    return "sh" if code.strip().startswith(("5", "6")) else "sz"


def _safe_float(val, default: float = 0.0) -> float:
    try:
        if val is None or val == "" or pd.isna(val):
            return default
        return float(str(val).replace(",", "").strip())
    except Exception:
        return default


# ============================================================
# 1. 真实 5 分钟 K 线获取（新浪 1023 根优先）
# ============================================================

def fetch_5m_from_sina(code: str, datalen: int = 1023) -> pd.DataFrame:
    sym = f"{infer_market(code)}{code}"
    url = f"{SCHEME}://{SINA_CN_HOST}/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
    params = {"symbol": sym, "scale": "5", "ma": "no", "datalen": str(datalen)}
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"})
        resp.raise_for_status()
        text = resp.text.strip()
    if not text or text == "null":
        return pd.DataFrame()
    raw = json.loads(text)
    rows = []
    for item in raw:
        dt_str = str(item.get("day", "")).strip()
        c = _safe_float(item.get("close"))
        if len(dt_str) < 16 or c <= 0:
            continue
        rows.append({
            "dt": pd.to_datetime(dt_str),
            "open": _safe_float(item.get("open")),
            "high": _safe_float(item.get("high")),
            "low": _safe_float(item.get("low")),
            "close": c,
            "volume": _safe_float(item.get("volume")),
        })
    return pd.DataFrame(rows)


def fetch_5m_from_tencent(code: str, count: int = 320) -> pd.DataFrame:
    sym = f"{infer_market(code)}{code}"
    url = f"{SCHEME}://{TX_MKLINE_HOST}/appstock/app/kline/mkline"
    params = {"param": f"{sym},m5,,{count}"}
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers={"Referer": f"{SCHEME}://{REFERER_HOST}/"})
        resp.raise_for_status()
        payload = resp.json()
    bars = ((payload.get("data") or {}).get(sym) or {}).get("m5") or []
    rows = []
    for b in bars:
        if not isinstance(b, (list, tuple)) or len(b) < 6:
            continue
        t_raw = str(b[0]).strip()
        dt_val = datetime.strptime(t_raw, "%Y%m%d%H%M") if len(t_raw) == 12 else pd.to_datetime(t_raw)
        c = _safe_float(b[2])
        if c > 0:
            rows.append({
                "dt": dt_val,
                "open": _safe_float(b[1]),
                "close": c,
                "high": _safe_float(b[3]),
                "low": _safe_float(b[4]),
                "volume": _safe_float(b[5]),
            })
    return pd.DataFrame(rows)


def load_5m_bars(code: str) -> tuple[pd.DataFrame, str]:
    for name, fn in [
        ("新浪5m", lambda: fetch_5m_from_sina(code, 1023)),
        ("腾讯5m", lambda: fetch_5m_from_tencent(code, 320)),
    ]:
        try:
            df = fn()
            if df is not None and len(df) >= 96:
                return df.sort_values("dt").drop_duplicates(subset=["dt"]).reset_index(drop=True), name
        except Exception:
            continue
    return pd.DataFrame(), "无"


# ============================================================
# 2. 修复后的外围隔夜数据获取（新浪美股日K + 腾讯带后缀 + AKShare新浪）
# ============================================================

def _fetch_sina_us_daily(symbol: str) -> pd.Series:
    """直连新浪美股日K（支持 soxx / qqq / ewy / nvda，大陆直连稳定）。"""
    url = f"{SCHEME}://{SINA_US_HOST}/usstock/api/jsonp_v2.php/var%20_x=/US_MinKService.getDailyK"
    params = {"symbol": symbol.lower()}
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"})
        resp.raise_for_status()
        text = resp.text
    l_idx = text.find("[")
    r_idx = text.rfind("]")
    if l_idx == -1 or r_idx == -1 or r_idx <= l_idx:
        return pd.Series(dtype=float)
    raw = json.loads(text[l_idx:r_idx + 1])
    rec = {}
    for item in raw[-180:]:
        d_str = str(item.get("d", ""))[:10]
        c = _safe_float(item.get("c"))
        if len(d_str) == 10 and c > 0:
            rec[d_str] = c
    if not rec:
        return pd.Series(dtype=float)
    return pd.Series(rec).sort_index().pct_change() * 100.0


def _fetch_tx_us_daily_v2(symbol_with_suffix: str, days: int = 180) -> pd.Series:
    """腾讯美股日K（必须带交易所后缀，如 usSOXX.OQ / usQQQ.OQ / usEWY.N）。"""
    end_dt = datetime.now()
    start_dt = end_dt - timedelta(days=days)
    url = f"{SCHEME}://{TX_KLINE_HOST}/appstock/app/fqkline/get"
    params = {
        "param": f"{symbol_with_suffix},day,{start_dt.strftime('%Y-%m-%d')},{end_dt.strftime('%Y-%m-%d')},200"
    }
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers={"Referer": f"{SCHEME}://{REFERER_HOST}/"})
        resp.raise_for_status()
        payload = resp.json()
    sym_obj = (payload.get("data") or {}).get(symbol_with_suffix) or {}
    bars = sym_obj.get("day") or sym_obj.get("qfqday") or []
    rec = {}
    for b in bars:
        if isinstance(b, (list, tuple)) and len(b) >= 3:
            c = _safe_float(b[2])
            if c > 0:
                rec[str(b[0])[:10]] = c
    if not rec:
        return pd.Series(dtype=float)
    return pd.Series(rec).sort_index().pct_change() * 100.0


def _fetch_ak_us_daily(symbol: str) -> pd.Series:
    if not hasattr(ak, "stock_us_daily"):
        return pd.Series(dtype=float)
    df = ak.stock_us_daily(symbol=symbol, adjust="")
    if df is None or df.empty:
        return pd.Series(dtype=float)
    sub = df.tail(180)
    s = pd.Series(sub["close"].astype(float).values, index=sub["date"].astype(str).str.slice(0, 10).values)
    return s.sort_index().pct_change() * 100.0


def load_overseas_cues() -> tuple[pd.Series, pd.Series, str]:
    """
    拉取美股科技/半导体（SOXX 优先，降级 QQQ）与韩国市场（EWY 韩国MSCI ETF，
    在美股时段收盘，A股次日开盘前 100% 落地，严格无未来函数）。
    """
    us_pct = pd.Series(dtype=float)
    kr_pct = pd.Series(dtype=float)
    notes = []

    for label, fn in [
        ("新浪美股SOXX", lambda: _fetch_sina_us_daily("soxx")),
        ("腾讯美股SOXX.OQ", lambda: _fetch_tx_us_daily_v2("usSOXX.OQ")),
        ("新浪美股QQQ", lambda: _fetch_sina_us_daily("qqq")),
        ("腾讯美股QQQ.OQ", lambda: _fetch_tx_us_daily_v2("usQQQ.OQ")),
        ("AK新浪SOXX", lambda: _fetch_ak_us_daily("SOXX")),
    ]:
        try:
            s = fn().dropna()
            if len(s) >= 20:
                us_pct = s
                notes.append(f"美股科技={label}({len(s)}日)")
                break
        except Exception:
            continue

    for label, fn in [
        ("新浪韩股ETF(EWY)", lambda: _fetch_sina_us_daily("ewy")),
        ("腾讯韩股ETF(EWY.N)", lambda: _fetch_tx_us_daily_v2("usEWY.N")),
        ("AK新浪EWY", lambda: _fetch_ak_us_daily("EWY")),
    ]:
        try:
            s = fn().dropna()
            if len(s) >= 20:
                kr_pct = s
                notes.append(f"韩股代理={label}({len(s)}日)")
                break
        except Exception:
            continue

    status = " | ".join(notes) if notes else "外围接口全部失败（仅用盘内信号）"
    return us_pct, kr_pct, status


def get_prior_return(series: pd.Series, trade_date_str: str) -> Optional[float]:
    if series.empty:
        return None
    sub = series[series.index < trade_date_str]
    if sub.empty:
        return None
    val = float(sub.iloc[-1])
    return None if math.isnan(val) else val


# ============================================================
# 3. 指标计算
# ============================================================

def enrich_indicators(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    d["date"] = d["dt"].dt.strftime("%Y-%m-%d")
    d["hhmm"] = d["dt"].dt.strftime("%H:%M")

    typical = (d["high"] + d["low"] + d["close"]) / 3.0
    d["_pv"] = typical * d["volume"].clip(lower=1.0)
    d["_vol"] = d["volume"].clip(lower=1.0)
    d["vwap"] = d.groupby("date")["_pv"].cumsum() / d.groupby("date")["_vol"].cumsum()
    d["vwap_dev"] = (d["close"] - d["vwap"]) / d["vwap"] * 100.0

    day_close = d.groupby("date")["close"].last().shift(1)
    d["prev_close"] = d["date"].map(day_close)
    day_open = d.groupby("date")["open"].first()
    d["day_open"] = d["date"].map(day_open)
    d["open_gap_pct"] = (d["day_open"] - d["prev_close"]) / d["prev_close"] * 100.0
    d["intraday_pct"] = (d["close"] - d["prev_close"]) / d["prev_close"] * 100.0

    d["ema5"] = d["close"].ewm(span=5, adjust=False).mean()
    d["ema15"] = d["close"].ewm(span=15, adjust=False).mean()
    ema12 = d["close"].ewm(span=12, adjust=False).mean()
    ema26 = d["close"].ewm(span=26, adjust=False).mean()
    d["dif"] = ema12 - ema26
    d["dea"] = d["dif"].ewm(span=9, adjust=False).mean()
    d["macd_hist"] = (d["dif"] - d["dea"]) * 2.0

    delta = d["close"].diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta).clip(lower=0.0)
    rs = gain.ewm(alpha=1 / 6, adjust=False).mean() / loss.ewm(alpha=1 / 6, adjust=False).mean().replace(0.0, np.nan)
    d["rsi6"] = (100.0 - 100.0 / (1.0 + rs)).fillna(50.0)

    vol_ma12 = d["volume"].rolling(12, min_periods=3).mean().replace(0.0, np.nan)
    d["vol_ratio"] = (d["volume"] / vol_ma12).fillna(1.0)

    return d


# ============================================================
# 4. 4 套重构策略回测引擎（全透明、零未来函数）
# ============================================================

@dataclass
class BacktestStats:
    strategy: str
    code: str
    name: str
    days: int
    total_trades: int
    stop_losses: int
    eod_flats: int
    cum_alpha_pct: float
    annualized_pct: float
    win_rate_pct: float
    profit_factor: float
    max_single_day_loss_pct: float
    up_day_pnl: float
    flat_day_pnl: float
    down_day_pnl: float
    trade_log: list[dict]


def _summarize_intraday(
    strategy: str, code: str, name: str,
    daily_records: list[dict], total_trades: int, stop_losses: int, eod_flats: int,
    trade_log: list[dict],
) -> BacktestStats:
    rec = pd.DataFrame(daily_records)
    if rec.empty:
        return BacktestStats(strategy, code, name, 0, 0, 0, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, [])
    n_days = len(rec)
    act = rec[rec["trades"] > 0]
    cum = float(rec["pnl"].sum())
    ann = cum * (242.0 / max(n_days, 1))
    wins = act[act["pnl"] > 0]
    losses = act[act["pnl"] < 0]
    wr = (len(wins) / len(act) * 100.0) if len(act) > 0 else 0.0
    gw = float(wins["pnl"].sum())
    gl = abs(float(losses["pnl"].sum()))
    pf = (gw / gl) if gl > 1e-9 else (9.99 if gw > 0 else 0.0)
    return BacktestStats(
        strategy=strategy,
        code=code,
        name=name,
        days=n_days,
        total_trades=total_trades,
        stop_losses=stop_losses,
        eod_flats=eod_flats,
        cum_alpha_pct=round(cum, 4),
        annualized_pct=round(ann, 2),
        win_rate_pct=round(wr, 1),
        profit_factor=round(pf, 2),
        max_single_day_loss_pct=round(float(rec["pnl"].min()), 4),
        up_day_pnl=round(float(rec.loc[rec["regime"] == "UP", "pnl"].sum()), 4),
        flat_day_pnl=round(float(rec.loc[rec["regime"] == "FLAT", "pnl"].sum()), 4),
        down_day_pnl=round(float(rec.loc[rec["regime"] == "DOWN", "pnl"].sum()), 4),
        trade_log=trade_log,
    )


def run_s1_trend_pullback(df: pd.DataFrame, code: str, name: str, fee: float, tier_w: float = 0.05) -> BacktestStats:
    """
    S1: 顺势回踩/反抽 T（VWAP 方向锁 + 禁止逆势加层 + 0.55% 硬止损）
    - 均价线上方 + 多头排列：只做正T（回踩VWAP附近企稳买，拉升>=0.60%或红柱缩头卖，跌破VWAP-0.35%立刻止损）
    - 均价线下方 + 空头排列：只做反T（反抽VWAP受阻卖，回落>=0.60%或绿柱缩脚买回，站上VWAP+0.35%立刻止损）
    - 同一时间最多持 1 层（0.5成）未配对仓位，绝不逆势摊平！
    """
    daily_records, trade_log = [], []
    total_trades = stop_losses = eod_flats = 0
    dates = [d for d in sorted(df["date"].unique()) if pd.notna(df.loc[df["date"] == d, "prev_close"].iloc[0])]

    for dt in dates:
        day_df = df[df["date"] == dt].reset_index(drop=True)
        if len(day_df) < 20:
            continue
        prev_close = float(day_df["prev_close"].iloc[0])
        day_ret = (float(day_df["close"].iloc[-1]) - prev_close) / prev_close * 100.0

        pos = 0          # -1, 0, +1 (每单位 = 0.5成)
        entry_px = 0.0
        cf = 0.0
        day_trades = 0
        cooldown_until = -1

        for i in range(3, len(day_df) - 1):
            row = day_df.iloc[i]
            prev = day_df.iloc[i - 1]
            hhmm = row["hhmm"]
            exec_px = float(day_df.iloc[i + 1]["open"])

            if i == len(day_df) - 2 or hhmm >= "14:50":
                if pos != 0:
                    cf += exec_px * (1 - fee) if pos > 0 else -exec_px * (1 + fee)
                    eod_flats += 1
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S1", "code": code, "date": dt, "time": hhmm, "act": "EOD", "px": exec_px})
                    pos = 0
                break

            c = float(row["close"])
            vdev = float(row["vwap_dev"])
            bull_trend = (row["ema5"] > row["ema15"]) and (row["dif"] > 0)
            bear_trend = (row["ema5"] < row["ema15"]) and (row["dif"] < 0)

            # 1) 持仓管理（优先止盈 / 硬止损）
            if pos == 1:
                ret_from_entry = (c - entry_px) / entry_px * 100.0
                take_profit = (ret_from_entry >= 0.65) or (vdev >= 0.85 and row["macd_hist"] < prev["macd_hist"])
                stop_loss = (vdev <= -0.35) or (ret_from_entry <= -0.55)
                if take_profit or stop_loss:
                    cf += exec_px * (1 - fee)
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    cooldown_until = i + 2
                    if stop_loss and not take_profit:
                        stop_losses += 1
                    trade_log.append({
                        "s": "S1", "code": code, "date": dt, "time": hhmm,
                        "act": "TP_SELL" if take_profit else "SL_SELL", "px": exec_px,
                    })
                    continue

            elif pos == -1:
                ret_from_entry = (entry_px - c) / entry_px * 100.0
                take_profit = (ret_from_entry >= 0.65) or (vdev <= -0.85 and row["macd_hist"] > prev["macd_hist"])
                stop_loss = (vdev >= 0.35) or (ret_from_entry <= -0.55)
                if take_profit or stop_loss:
                    cf -= exec_px * (1 + fee)
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    cooldown_until = i + 2
                    if stop_loss and not take_profit:
                        stop_losses += 1
                    trade_log.append({
                        "s": "S1", "code": code, "date": dt, "time": hhmm,
                        "act": "TP_BUY" if take_profit else "SL_BUY", "px": exec_px,
                    })
                    continue

            # 2) 空仓开单（仅在 09:45 ~ 14:25 开新仓）
            if pos == 0 and i >= cooldown_until and "09:45" <= hhmm <= "14:25":
                # 顺势正T：多头趋势 + 回踩 VWAP 附近 + 收阳止跌
                if bull_trend and (-0.25 <= vdev <= 0.25) and (c > float(row["open"])) and (c >= float(prev["close"])):
                    pos = 1
                    entry_px = exec_px
                    cf -= exec_px * (1 + fee)
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S1", "code": code, "date": dt, "time": hhmm, "act": "OPEN_LONG_T", "px": exec_px})
                # 顺势反T：空头趋势 + 反抽 VWAP 附近受阻 + 收阴转弱
                elif bear_trend and (-0.25 <= vdev <= 0.25) and (c < float(row["open"])) and (c <= float(prev["close"])):
                    pos = -1
                    entry_px = exec_px
                    cf += exec_px * (1 - fee)
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S1", "code": code, "date": dt, "time": hhmm, "act": "OPEN_SHORT_T", "px": exec_px})

        pnl = (cf / prev_close) * tier_w * 100.0
        regime = "UP" if day_ret >= 0.8 else ("DOWN" if day_ret <= -0.8 else "FLAT")
        daily_records.append({"date": dt, "regime": regime, "pnl": pnl, "trades": day_trades})

    return _summarize_intraday("S1", code, name, daily_records, total_trades, stop_losses, eod_flats, trade_log)


def run_s2_orb_momentum(df: pd.DataFrame, code: str, name: str, fee: float, tier_w: float = 0.05) -> BacktestStats:
    """
    S2: 开盘 15 分钟 ORB 突破顺势 T（专吃单边趋势日，移动止盈 + VWAP 防护）
    - 突破前 15 分钟高点 + 站稳 VWAP + 放量 -> 顺势买 0.5成正T，最高点回撤 0.55% 或破 VWAP 退出
    - 跌破前 15 分钟低点 + 压在 VWAP 下方 -> 顺势卖 0.5成反T，最低点反弹 0.55% 或站上 VWAP 接回
    - 每天最多做 2 次方向尝试，避免震荡日来回打脸
    """
    daily_records, trade_log = [], []
    total_trades = stop_losses = eod_flats = 0
    dates = [d for d in sorted(df["date"].unique()) if pd.notna(df.loc[df["date"] == d, "prev_close"].iloc[0])]

    for dt in dates:
        day_df = df[df["date"] == dt].reset_index(drop=True)
        if len(day_df) < 20:
            continue
        prev_close = float(day_df["prev_close"].iloc[0])
        day_ret = (float(day_df["close"].iloc[-1]) - prev_close) / prev_close * 100.0

        orb_high = float(day_df.iloc[:3]["high"].max())
        orb_low = float(day_df.iloc[:3]["low"].min())
        pos = 0
        entry_px = peak_px = trough_px = 0.0
        cf = 0.0
        day_trades = 0
        entries_today = 0

        for i in range(3, len(day_df) - 1):
            row = day_df.iloc[i]
            hhmm = row["hhmm"]
            exec_px = float(day_df.iloc[i + 1]["open"])

            if i == len(day_df) - 2 or hhmm >= "14:50":
                if pos != 0:
                    cf += exec_px * (1 - fee) if pos > 0 else -exec_px * (1 + fee)
                    eod_flats += 1
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S2", "code": code, "date": dt, "time": hhmm, "act": "EOD", "px": exec_px})
                    pos = 0
                break

            c = float(row["close"])
            vwap = float(row["vwap"])

            if pos == 1:
                peak_px = max(peak_px, float(row["high"]))
                drawdown_from_peak = (c - peak_px) / peak_px * 100.0
                ret = (c - entry_px) / entry_px * 100.0
                if (ret >= 0.40 and drawdown_from_peak <= -0.45) or (c < vwap * 0.9975) or (ret <= -0.60):
                    cf += exec_px * (1 - fee)
                    if exec_px < entry_px:
                        stop_losses += 1
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S2", "code": code, "date": dt, "time": hhmm, "act": "EXIT_LONG", "px": exec_px})
                    continue

            elif pos == -1:
                trough_px = min(trough_px, float(row["low"]))
                rebound_from_low = (c - trough_px) / trough_px * 100.0
                ret = (entry_px - c) / entry_px * 100.0
                if (ret >= 0.40 and rebound_from_low >= 0.45) or (c > vwap * 1.0025) or (ret <= -0.60):
                    cf -= exec_px * (1 + fee)
                    if exec_px > entry_px:
                        stop_losses += 1
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S2", "code": code, "date": dt, "time": hhmm, "act": "EXIT_SHORT", "px": exec_px})
                    continue

            if pos == 0 and entries_today < 2 and "09:45" <= hhmm <= "14:15":
                if c > orb_high * 1.0015 and c > vwap and float(row["vol_ratio"]) >= 1.1:
                    pos = 1
                    entry_px = peak_px = exec_px
                    cf -= exec_px * (1 + fee)
                    entries_today += 1
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S2", "code": code, "date": dt, "time": hhmm, "act": "ORB_LONG", "px": exec_px})
                elif c < orb_low * 0.9985 and c < vwap and float(row["vol_ratio"]) >= 1.1:
                    pos = -1
                    entry_px = trough_px = exec_px
                    cf += exec_px * (1 - fee)
                    entries_today += 1
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S2", "code": code, "date": dt, "time": hhmm, "act": "ORB_SHORT", "px": exec_px})

        pnl = (cf / prev_close) * tier_w * 100.0
        regime = "UP" if day_ret >= 0.8 else ("DOWN" if day_ret <= -0.8 else "FLAT")
        daily_records.append({"date": dt, "regime": regime, "pnl": pnl, "trades": day_trades})

    return _summarize_intraday("S2", code, name, daily_records, total_trades, stop_losses, eod_flats, trade_log)


def run_s3_capped_reversion_overseas(
    df: pd.DataFrame, code: str, name: str,
    us_pct: pd.Series, kr_pct: pd.Series,
    fee: float, tier_w: float = 0.05,
) -> BacktestStats:
    """
    S3: 带硬止损的均值回归 + 美/韩外围方向门控
    - 修复 v1 的两大致命伤：1）单向永远最多 1 层（0.5成），绝不逆势摊平；2）反向亏损 0.60% 盘中立刻止损
    - 美股科技(SOXX/QQQ)+韩股(EWY) 共振大涨且高开站稳均价线 -> 屏蔽反T摸顶
    - 美/韩共振大跌 -> 屏蔽早盘正T接飞刀
    """
    daily_records, trade_log = [], []
    total_trades = stop_losses = eod_flats = 0
    dates = [d for d in sorted(df["date"].unique()) if pd.notna(df.loc[df["date"] == d, "prev_close"].iloc[0])]

    for dt in dates:
        day_df = df[df["date"] == dt].reset_index(drop=True)
        if len(day_df) < 20:
            continue
        prev_close = float(day_df["prev_close"].iloc[0])
        day_ret = (float(day_df["close"].iloc[-1]) - prev_close) / prev_close * 100.0
        open_gap = float(day_df["open_gap_pct"].iloc[0])

        us_r = get_prior_return(us_pct, dt)
        kr_r = get_prior_return(kr_pct, dt)
        ov_score = (0.65 * us_r if us_r is not None else 0.0) + (0.35 * kr_r if kr_r is not None else 0.0)

        allow_short_t = True
        allow_long_t = True
        # 外围强势 + A股高开且未破位 -> 防卖飞，先锁死早盘反T
        if ov_score >= 0.8 and open_gap >= 0.3:
            allow_short_t = False
        # 外围大跌 -> 防接飞刀，锁死早盘正T
        if ov_score <= -0.8:
            allow_long_t = False

        pos = 0
        entry_px = 0.0
        cf = 0.0
        day_trades = 0
        cooldown_until = -1

        for i in range(2, len(day_df) - 1):
            row = day_df.iloc[i]
            prev = day_df.iloc[i - 1]
            hhmm = row["hhmm"]
            exec_px = float(day_df.iloc[i + 1]["open"])

            if i == len(day_df) - 2 or hhmm >= "14:50":
                if pos != 0:
                    cf += exec_px * (1 - fee) if pos > 0 else -exec_px * (1 + fee)
                    eod_flats += 1
                    total_trades += 1
                    day_trades += 1
                    pos = 0
                break

            c = float(row["close"])
            vdev = float(row["vwap_dev"])
            rsi6 = float(row["rsi6"])

            # 如果高开后跌破 VWAP 说明利好兑现，立刻放开反T
            if not allow_short_t and vdev < -0.15:
                allow_short_t = True
            # 13:30 后外围冲击消化完毕，放开低吸
            if not allow_long_t and hhmm >= "13:30":
                allow_long_t = True

            if pos == 1:
                ret = (c - entry_px) / entry_px * 100.0
                if vdev >= -0.05 or ret >= 0.55 or ret <= -0.60:
                    cf += exec_px * (1 - fee)
                    if exec_px < entry_px:
                        stop_losses += 1
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    cooldown_until = i + 2
                    continue

            elif pos == -1:
                ret = (entry_px - c) / entry_px * 100.0
                if vdev <= 0.05 or ret >= 0.55 or ret <= -0.60:
                    cf -= exec_px * (1 + fee)
                    if exec_px > entry_px:
                        stop_losses += 1
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    cooldown_until = i + 2
                    continue

            if pos == 0 and i >= cooldown_until and "09:40" <= hhmm <= "14:25":
                if allow_long_t and vdev <= -0.65 and rsi6 <= 28 and c >= float(prev["close"]):
                    pos = 1
                    entry_px = exec_px
                    cf -= exec_px * (1 + fee)
                    total_trades += 1
                    day_trades += 1
                elif allow_short_t and vdev >= 0.65 and rsi6 >= 72 and c <= float(prev["close"]):
                    pos = -1
                    entry_px = exec_px
                    cf += exec_px * (1 - fee)
                    total_trades += 1
                    day_trades += 1

        pnl = (cf / prev_close) * tier_w * 100.0
        regime = "UP" if day_ret >= 0.8 else ("DOWN" if day_ret <= -0.8 else "FLAT")
        daily_records.append({"date": dt, "regime": regime, "pnl": pnl, "trades": day_trades})

    return _summarize_intraday("S3", code, name, daily_records, total_trades, stop_losses, eod_flats, trade_log)


def run_s4_swing_t_rollover(
    df: pd.DataFrame, code: str, name: str,
    us_pct: pd.Series, kr_pct: pd.Series,
    fee: float, tier_w: float = 0.05, max_cash_layers: int = 4,
) -> BacktestStats:
    """
    S4: 跨日滚动 0.5 成波段反 T（贴合全仓无融资账户：仓位在 80%~100% 之间滚动）
    - 不强制 14:50 追高买回！
    - 冲高偏离卖 0.5 成留现金（最多留 2.0 成现金，即 4 批独立待买回队列）；
    - 只要后续（当日或次日/隔日）价格相对某批卖出价回落 >= 1.10%，立刻买回配对落袋；
    - 全程按最终收盘价透明盯市（Alpha = 策略总收益率 - 纯持有底仓收益率），绝不隐藏浮亏或卖飞踏空！
    """
    dates = [d for d in sorted(df["date"].unique()) if pd.notna(df.loc[df["date"] == d, "prev_close"].iloc[0])]
    if not dates:
        return BacktestStats("S4", code, name, 0, 0, 0, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, [])

    sub = df[df["date"].isin(dates)].reset_index(drop=True)
    p_start = float(sub["prev_close"].iloc[0])
    shares = 1.0           # 初始 100% 底仓
    cash = 0.0             # 初始 0 现金
    sold_lots: list[float] = []  # 待买回的卖出价队列（每笔 0.5 成）
    total_trades = 0
    trade_log = []
    daily_records = []
    last_sell_idx = -99

    prev_eq = p_start
    prev_bh = p_start

    for dt in dates:
        day_df = sub[sub["date"] == dt].reset_index(drop=True)
        prev_close = float(day_df["prev_close"].iloc[0])
        day_close = float(day_df["close"].iloc[-1])
        day_ret = (day_close - prev_close) / prev_close * 100.0
        day_trades = 0

        for i in range(2, len(day_df) - 1):
            row = day_df.iloc[i]
            prev = day_df.iloc[i - 1]
            hhmm = row["hhmm"]
            if hhmm <= "09:35" or hhmm >= "14:52":
                continue

            c = float(row["close"])
            vdev = float(row["vwap_dev"])
            rsi6 = float(row["rsi6"])
            exec_px = float(day_df.iloc[i + 1]["open"])

            # 1) 检查是否有已卖出的 0.5 成批次跌出 >= 1.15% 的降本空间（且出现止跌迹象）
            if sold_lots:
                highest_sold = max(sold_lots)
                drop_pct = (c - highest_sold) / highest_sold * 100.0
                if drop_pct <= -1.15 and (c >= float(prev["close"]) or rsi6 <= 26):
                    sold_lots.remove(highest_sold)
                    shares += tier_w
                    cash -= tier_w * exec_px * (1 + fee)
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S4", "code": code, "date": dt, "time": hhmm, "act": "SWING_BUYBACK", "px": exec_px})
                    continue

            # 2) 检查是否触发新的 0.5 成高抛（冲高偏离 + 距上一笔卖价再涨 >= 0.85% 或空队列）
            if len(sold_lots) < max_cash_layers and (i - last_sell_idx >= 3):
                step_ok = (not sold_lots) or ((c - max(sold_lots)) / max(sold_lots) * 100.0 >= 0.85)
                if step_ok and vdev >= 0.65 and rsi6 >= 70 and row["macd_hist"] < prev["macd_hist"]:
                    sold_lots.append(exec_px)
                    shares -= tier_w
                    cash += tier_w * exec_px * (1 - fee)
                    last_sell_idx = i
                    total_trades += 1
                    day_trades += 1
                    trade_log.append({"s": "S4", "code": code, "date": dt, "time": hhmm, "act": "SWING_SELL", "px": exec_px})

        # 当日收盘按市值结算相对 Buy-and-Hold 的当日超额 Alpha
        cur_eq = shares * day_close + cash
        cur_bh = day_close
        day_alpha = ((cur_eq - prev_eq) / p_start - (cur_bh - prev_bh) / p_start) * 100.0
        prev_eq, prev_bh = cur_eq, cur_bh

        regime = "UP" if day_ret >= 0.8 else ("DOWN" if day_ret <= -0.8 else "FLAT")
        daily_records.append({"date": dt, "regime": regime, "pnl": day_alpha, "trades": day_trades})

    return _summarize_intraday("S4", code, name, daily_records, total_trades, 0, 0, trade_log)


def main():
    parser = argparse.ArgumentParser(description="A股 ETF 做T v2：4大范式真实历史对比回测")
    parser.add_argument("--codes", type=str, default="", help="逗号分隔的ETF代码")
    parser.add_argument("--fee", type=float, default=0.00015, help="单边佣金+滑点（默认万1.5）")
    parser.add_argument("--export", action="store_true", help="导出逐笔明细 backtest_v2_trades.csv")
    args = parser.parse_args()

    targets = [(c.strip(), c.strip()) for c in args.codes.split(",") if c.strip()] if args.codes.strip() else DEFAULT_CODES

    print("=" * 108)
    print("A股 ETF 0.5 成做 T v2 —— 4 种不同范式真实 5 分钟 K 线横向对比（含真实外围 + 止损 + 跨日波段T）")
    print("=" * 108)

    us_pct, kr_pct, ov_note = load_overseas_cues()
    print(f"[外围数据源] {ov_note}")
    print(f"[交易成本] 单边 {args.fee * 10000:.1f} 万 | 单笔 0.5 成 | 严格次根开盘成交\n")

    labels = {
        "S1": "S1.顺势回踩/反抽T(VWAP锁+止损)",
        "S2": "S2.开盘15m ORB突破顺势T",
        "S3": "S3.单层反转+硬止损+美韩门控",
        "S4": "S4.跨日滚动0.5成波段反T(盯市)",
    }

    all_res: list[BacktestStats] = []
    all_trades: list[dict] = []

    for code, name in targets:
        raw, src = load_5m_bars(code)
        if raw.empty or len(raw) < 96:
            print(f"[跳过] {code} {name}: K线不足")
            continue
        df = enrich_indicators(raw)
        valid = df[df["prev_close"].notna()]
        bh_ret = (float(valid["close"].iloc[-1]) - float(valid["prev_close"].iloc[0])) / float(valid["prev_close"].iloc[0]) * 100.0
        print(f"▶ {code} ({name}) | {src} | {valid['date'].min()} ~ {valid['date'].max()} | 标的同期涨跌: {bh_ret:+.2f}%")
        print(f"  {'策略范式':<30} {'纯T增厚':>9} {'年化估算':>9} {'胜率':>7} {'盈亏比':>7} {'笔/止损/尾平':>14} {'最差日':>8} | {'涨日':>7} {'震日':>7} {'跌日':>7}")
        print("  " + "-" * 116)

        for res in [
            run_s1_trend_pullback(df, code, name, args.fee),
            run_s2_orb_momentum(df, code, name, args.fee),
            run_s3_capped_reversion_overseas(df, code, name, us_pct, kr_pct, args.fee),
            run_s4_swing_t_rollover(df, code, name, us_pct, kr_pct, args.fee),
        ]:
            all_res.append(res)
            all_trades.extend(res.trade_log)
            tri = f"{res.total_trades}/{res.stop_losses}/{res.eod_flats}"
            print(
                f"  {labels[res.strategy]:<28} "
                f"{res.cum_alpha_pct:>+8.3f}% "
                f"{res.annualized_pct:>+8.1f}% "
                f"{res.win_rate_pct:>6.1f}% "
                f"{res.profit_factor:>7.2f} "
                f"{tri:>14} "
                f"{res.max_single_day_loss_pct:>+7.3f}% | "
                f"{res.up_day_pnl:>+6.2f}% "
                f"{res.flat_day_pnl:>+6.2f}% "
                f"{res.down_day_pnl:>+6.2f}%"
            )
        print()
        time.sleep(0.15)

    if not all_res:
        return

    rdf = pd.DataFrame([vars(r) for r in all_res])
    print("=" * 108)
    print("4 大范式跨标的综合横向排名（纯做T超额增厚）：")
    print("=" * 108)
    summary = (
        rdf.groupby("strategy", as_index=False)
        .agg(
            avg_alpha=("cum_alpha_pct", "mean"),
            avg_ann=("annualized_pct", "mean"),
            avg_wr=("win_rate_pct", "mean"),
            avg_pf=("profit_factor", "mean"),
            up_avg=("up_day_pnl", "mean"),
            flat_avg=("flat_day_pnl", "mean"),
            down_avg=("down_day_pnl", "mean"),
        )
        .sort_values("avg_alpha", ascending=False)
    )
    for _, r in summary.iterrows():
        s = r["strategy"]
        print(
            f"  {labels[s]:<30} | 平均增厚: {r['avg_alpha']:>+7.3f}% (年化 {r['avg_ann']:>+6.1f}%) "
            f"| 胜率: {r['avg_wr']:>5.1f}% | 盈亏比: {r['avg_pf']:>4.2f} "
            f"| 涨/震/跌: {r['up_avg']:>+.2f}% / {r['flat_avg']:>+.2f}% / {r['down_avg']:>+.2f}%"
        )

    if args.export and all_trades:
        pd.DataFrame(all_trades).to_csv("backtest_v2_trades.csv", index=False, encoding="utf-8-sig")
        print(f"\n已导出 {len(all_trades)} 条明细至 backtest_v2_trades.csv")


if __name__ == "__main__":
    main()
