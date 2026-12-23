"""
A股 ETF 盘中异动雷达 (radar.py) 实盘历史回测与事件研究脚本（严格零未来函数）

同时回答两个核心问题：
  1. 【事件研究】当 radar.py 发出 ⚡急拉 / 🔻急跌 / ⚠️高位滞涨 / 🛡️破均线 后，
     未来 +5m / +15m / +30m / 至收盘 的真实涨跌幅、方向胜率、顺向最大空间(MFE)与逆向最大回撤(MAE)是多少？
     （细分：放量滞涨 vs 纯横盘滞涨、有承接急跌 vs 垂直急跌、过热急拉 vs 初段急拉，并按美/韩外围强弱分组）
  2. 【可交易回测】若把异动信号真按 0.5 成下单（严格次根开盘成交、万1.5单边、0.55%硬止损、14:50强平）：
     - R1. 只卖警报反 T（急拉过热 / 高位滞涨 / 破均线高抛）
     - R2. 双向异动 T（R1 + 急跌现承接试接）
     - R3. S2(ORB) + 雷达逃顶增强（用滞涨/破均线/过热急拉提前止盈 S2 多单，用承接急跌提前止盈 S2 空单）
     - S2. 基准对照（与 backtest_v2.py 完全一致的 S2 开盘 15m ORB）

注意限制（透明披露）：
  公开历史 K 线接口不提供历史五档盘口快照（imbalance），故回测中委比固定为 0，
  急跌承接仅检验价格回勾分支，高位滞涨仅检验放量滞涨与横盘超时分支。

用法示例（在 make-t 目录下运行）：
  py backtest_radar.py
  py backtest_radar.py --mode 1m
  py backtest_radar.py --codes 159558,159530,562500,588000,510300 --export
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
# 1. 行情数据拉取（5m 主力新浪 1023 根；可选 1m 东财约 5 日）
# ============================================================

def fetch_bars_sina(code: str, scale: int = 5, datalen: int = 1023) -> pd.DataFrame:
    sym = f"{infer_market(code)}{code}"
    url = f"{SCHEME}://{SINA_CN_HOST}/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
    params = {"symbol": sym, "scale": str(scale), "ma": "no", "datalen": str(datalen)}
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"})
        resp.raise_for_status()
        text = resp.text.strip()
    if not text or text == "null":
        return pd.DataFrame()
    raw = json.loads(text)
    if not isinstance(raw, list):
        return pd.DataFrame()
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


def fetch_bars_tencent_5m(code: str, count: int = 320) -> pd.DataFrame:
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


def fetch_bars_em(code: str, period: str = "1") -> pd.DataFrame:
    df = ak.fund_etf_hist_min_em(symbol=code, period=period, adjust="")
    if df is None or df.empty:
        return pd.DataFrame()
    out = pd.DataFrame({
        "dt": pd.to_datetime(df["时间"]),
        "open": df["开盘"].astype(float),
        "high": df["最高"].astype(float),
        "low": df["最低"].astype(float),
        "close": df["收盘"].astype(float),
        "volume": df["成交量"].astype(float),
    })
    return out[out["close"] > 0].reset_index(drop=True)


def load_bars(code: str, mode: str) -> tuple[pd.DataFrame, str, int]:
    """返回 (df, 数据源名称, 实际bar分钟数)。"""
    if mode == "1m":
        for label, fn, mins in [
            ("东财1m", lambda: fetch_bars_em(code, "1"), 1),
            ("新浪5m(降级)", lambda: fetch_bars_sina(code, 5, 1023), 5),
            ("腾讯5m(降级)", lambda: fetch_bars_tencent_5m(code, 320), 5),
        ]:
            try:
                df = fn()
                if df is not None and len(df) >= 60:
                    return df.sort_values("dt").drop_duplicates(subset=["dt"]).reset_index(drop=True), label, mins
            except Exception:
                continue
        return pd.DataFrame(), "无", 5

    for label, fn, mins in [
        ("新浪5m", lambda: fetch_bars_sina(code, 5, 1023), 5),
        ("腾讯5m", lambda: fetch_bars_tencent_5m(code, 320), 5),
        ("东财5m", lambda: fetch_bars_em(code, "5"), 5),
    ]:
        try:
            df = fn()
            if df is not None and len(df) >= 96:
                return df.sort_values("dt").drop_duplicates(subset=["dt"]).reset_index(drop=True), label, mins
        except Exception:
            continue
    return pd.DataFrame(), "无", 5


# ============================================================
# 2. 外围美股 SOXX / 韩股 EWY 日线（严格滞后 T-1，零未来函数）
# ============================================================

def _fetch_sina_us_daily(symbol: str) -> pd.Series:
    url = f"{SCHEME}://{SINA_US_HOST}/usstock/api/jsonp_v2.php/var%20_x=/US_MinKService.getDailyK"
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params={"symbol": symbol.lower()}, headers={"User-Agent": "Mozilla/5.0"})
        resp.raise_for_status()
        text = resp.text
    l_idx = text.find("[")
    r_idx = text.rfind("]")
    if l_idx == -1 or r_idx <= l_idx:
        return pd.Series(dtype=float)
    raw = json.loads(text[l_idx:r_idx + 1])
    rec = {}
    for item in raw[-180:]:
        d_str = str(item.get("d", ""))[:10]
        c = _safe_float(item.get("c"))
        if len(d_str) == 10 and c > 0:
            rec[d_str] = c
    return pd.Series(rec).sort_index().pct_change() * 100.0 if rec else pd.Series(dtype=float)


def _fetch_tx_us_daily(symbol_with_suffix: str, days: int = 180) -> pd.Series:
    end_dt = datetime.now()
    start_dt = end_dt - timedelta(days=days)
    url = f"{SCHEME}://{TX_KLINE_HOST}/appstock/app/fqkline/get"
    params = {"param": f"{symbol_with_suffix},day,{start_dt.strftime('%Y-%m-%d')},{end_dt.strftime('%Y-%m-%d')},200"}
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers={"Referer": f"{SCHEME}://{REFERER_HOST}/"})
        resp.raise_for_status()
        payload = resp.json()
    bars = ((payload.get("data") or {}).get(symbol_with_suffix) or {}).get("day") or []
    rec = {str(b[0])[:10]: _safe_float(b[2]) for b in bars if isinstance(b, (list, tuple)) and len(b) >= 3 and _safe_float(b[2]) > 0}
    return pd.Series(rec).sort_index().pct_change() * 100.0 if rec else pd.Series(dtype=float)


def load_overseas_cues() -> tuple[pd.Series, pd.Series, str]:
    us_pct = pd.Series(dtype=float)
    kr_pct = pd.Series(dtype=float)
    notes = []
    for label, fn in [
        ("新浪SOXX", lambda: _fetch_sina_us_daily("soxx")),
        ("腾讯SOXX.OQ", lambda: _fetch_tx_us_daily("usSOXX.OQ")),
        ("新浪QQQ", lambda: _fetch_sina_us_daily("qqq")),
    ]:
        try:
            s = fn().dropna()
            if len(s) >= 20:
                us_pct = s
                notes.append(f"美股={label}({len(s)}日)")
                break
        except Exception:
            continue
    for label, fn in [
        ("新浪EWY", lambda: _fetch_sina_us_daily("ewy")),
        ("腾讯EWY.N", lambda: _fetch_tx_us_daily("usEWY.N")),
    ]:
        try:
            s = fn().dropna()
            if len(s) >= 20:
                kr_pct = s
                notes.append(f"韩股={label}({len(s)}日)")
                break
        except Exception:
            continue
    return us_pct, kr_pct, (" | ".join(notes) if notes else "外围接口不可用（按中性处理）")


def get_prior_return(series: pd.Series, trade_date_str: str) -> Optional[float]:
    if series.empty:
        return None
    sub = series[series.index < trade_date_str]
    if sub.empty:
        return None
    val = float(sub.iloc[-1])
    return None if math.isnan(val) else val


# ============================================================
# 3. 指标预处理 & 严格复刻 radar.py 的 4 类异动检测
# ============================================================

def enrich_df(df: pd.DataFrame) -> pd.DataFrame:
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

    # S2 ORB 使用的 12 根均量比
    vol_ma12 = d["volume"].rolling(12, min_periods=3).mean().replace(0.0, np.nan)
    d["vol_ratio_12"] = (d["volume"] / vol_ma12).fillna(1.0)
    return d


def detect_day_radar_events(
    day_df: pd.DataFrame,
    code: str,
    name: str,
    bar_mins: int,
    overseas_regime: str,
    surge_pct: float,
    drop_pct: float,
    stall_gain: float,
    vol_mult: float,
    cooldown_min: int,
) -> list[dict]:
    """
    严格按当日逐根已收盘 K 线扫描 radar.py 的 4 类信号（及子类型）。
    成交与前瞻收益统一以 i+1 根 open 为入场基准，零未来函数。
    """
    n = len(day_df)
    if n < (20 if bar_mins == 5 else 45):
        return []

    prev_close = float(day_df["prev_close"].iloc[0])
    if prev_close <= 0 or math.isnan(prev_close):
        return []

    b3 = max(1, round(3 / bar_mins))        # 1m=3根, 5m=1根
    b5 = max(1, round(5 / bar_mins))        # 1m=5根, 5m=1根
    b15 = max(3, round(15 / bar_mins))      # 1m=15根, 5m=3根
    age_stall_min = max(1, round(5 / bar_mins))   # 至少5分钟不创新高
    age_stall_long = max(2, round(10 / bar_mins)) # 纯横盘10分钟
    cool_bars = max(1, math.ceil(cooldown_min / bar_mins))
    start_bar = 4 if bar_mins == 1 else 1
    end_limit = n - 2

    last_fired: dict[str, int] = {}
    events: list[dict] = []

    running_high = float(day_df["high"].iloc[0])
    running_high_idx = 0
    max_vwap_dev = 0.0
    cum_vol = 0.0

    # 子类型方向定义：+1 表示看涨/买入方向，-1 表示看跌/卖出或避险方向
    dir_map = {
        "SURGE_SELL": -1,    # 远离均线急拉 -> 反T卖
        "SURGE_WATCH": -1,   # 初段急拉 -> 检验“不追高/是否续涨”
        "DROP_BUY": +1,      # 急跌后有回勾承接 -> 试接买
        "DROP_RISK": -1,     # 垂直急跌无承接 -> 检验是否真的继续跌（禁接飞刀）
        "STALL_VOL": -1,     # 高位放量滞涨 -> 卖
        "STALL_TIME": -1,    # 高位纯横盘≥10m -> 卖
        "VWAP_BREAK": -1,    # 冲高破均线 -> 防阴跌/卖
    }

    for i in range(n):
        row = day_df.iloc[i]
        px = float(row["close"])
        hi = float(row["high"])
        lo = float(row["low"])
        vwap = float(row["vwap"]) or px
        vol = float(row["volume"])
        hhmm = str(row["hhmm"])
        cum_vol += vol

        if hi > running_high:
            running_high = hi
            running_high_idx = i

        pct_chg = (px - prev_close) / prev_close * 100.0
        vwap_dev = (px - vwap) / vwap * 100.0
        if vwap_dev > max_vwap_dev:
            max_vwap_dev = vwap_dev

        if i < start_bar or i >= end_limit or hhmm < "09:34" or hhmm >= "14:50":
            continue

        p3 = float(day_df["close"].iloc[max(0, i - b3)])
        p5 = float(day_df["close"].iloc[max(0, i - b5)])
        ret_3m = (px - p3) / p3 * 100.0 if p3 > 0 else 0.0
        ret_5m = (px - p5) / p5 * 100.0 if p5 > 0 else 0.0

        # 对 5m K 线，同时考虑当根 5m 涨跌（open->close 与 prev_close->close）
        hist_vols = day_df["volume"].iloc[max(0, i - b15):i]
        avg_vol_15 = float(hist_vols.mean()) if len(hist_vols) > 0 else 0.0
        if bar_mins == 1:
            recent_vol = max(vol, float(day_df["volume"].iloc[i - 1]))
        else:
            recent_vol = vol
        v_ratio = (recent_vol / avg_vol_15) if avg_vol_15 > 0 else 1.0
        day_avg_vol = cum_vol / (i + 1)

        def can_fire(sig_key: str) -> bool:
            return (i - last_fired.get(sig_key, -999)) >= cool_bars

        fired_here: list[tuple[str, str]] = []

        # 1) ⚡ 急拉 (SURGE_SPIKE)
        if bar_mins == 1:
            is_surge = (ret_3m >= surge_pct) or (ret_5m >= surge_pct * 1.35)
        else:
            is_surge = (ret_5m >= surge_pct * 1.35) or ((px - float(row["open"])) / float(row["open"]) * 100.0 >= surge_pct * 1.35)
        if is_surge and (v_ratio >= vol_mult or vwap_dev >= 0.65) and can_fire("SURGE_SPIKE"):
            last_fired["SURGE_SPIKE"] = i
            overext = (vwap_dev >= 0.80) or (pct_chg >= 2.0) or (overseas_regime == "WEAK" and vwap_dev >= 0.50)
            fired_here.append(("SURGE_SPIKE", "SURGE_SELL" if overext else "SURGE_WATCH"))

        # 2) 🔻 急跌 (PLUNGE_DROP)
        if bar_mins == 1:
            is_drop = (ret_3m <= -drop_pct) or (ret_5m <= -drop_pct * 1.35)
        else:
            is_drop = (ret_5m <= -drop_pct * 1.35) or ((px - float(row["open"])) / float(row["open"]) * 100.0 <= -drop_pct * 1.35)
        if is_drop and (v_ratio >= vol_mult or vwap_dev <= -0.60) and can_fire("PLUNGE_DROP"):
            last_fired["PLUNGE_DROP"] = i
            if bar_mins == 1:
                recent_low = float(day_df["close"].iloc[max(0, i - 2):i + 1].min())
            else:
                recent_low = min(lo, float(day_df["low"].iloc[i - 1]))
            rebound_pct = (px - recent_low) / recent_low * 100.0 if recent_low > 0 else 0.0
            has_support = (rebound_pct >= 0.15) and (overseas_regime != "WEAK")
            fired_here.append(("PLUNGE_DROP", "DROP_BUY" if has_support else "DROP_RISK"))

        # 3) ⚠️ 高位滞涨 (HIGH_STALL)
        pullback = (running_high - px) / running_high * 100.0 if running_high > 0 else 0.0
        high_age = i - running_high_idx
        in_high = (pct_chg >= stall_gain or vwap_dev >= 0.55) and (pullback <= 0.45)
        if in_high and high_age >= age_stall_min and i >= max(2, round(10 / bar_mins)) and can_fire("HIGH_STALL"):
            w5 = day_df["volume"].iloc[max(0, i - b5 + 1):i + 1]
            avg_vol_5 = float(w5.mean())
            vol_churn = day_avg_vol > 0 and (avg_vol_5 >= day_avg_vol * 1.25)
            flat_or_fade = (ret_5m <= 0.12) and (px < running_high * 0.9992)
            if flat_or_fade and (vol_churn or high_age >= age_stall_long):
                last_fired["HIGH_STALL"] = i
                fired_here.append(("HIGH_STALL", "STALL_VOL" if vol_churn else "STALL_TIME"))

        # 4) 🛡️ 冲高破均线 (VWAP_BREAKDOWN)
        day_high_pct = (running_high - prev_close) / prev_close * 100.0
        was_strong = (day_high_pct >= max(0.85, stall_gain)) or (max_vwap_dev >= 0.55)
        if was_strong and vwap_dev <= -0.25 and ret_3m <= -0.18 and can_fire("VWAP_BREAKDOWN"):
            last_fired["VWAP_BREAKDOWN"] = i
            fired_here.append(("VWAP_BREAKDOWN", "VWAP_BREAK"))

        if not fired_here:
            continue

        # 计算严格前瞻收益（以 i+1 根 open 为基准成交价）
        entry_idx = i + 1
        entry_px = float(day_df["open"].iloc[entry_idx])
        if entry_px <= 0:
            continue

        def fwd_ret(mins_ahead: int) -> Optional[float]:
            steps = max(1, round(mins_ahead / bar_mins))
            target_idx = i + steps
            if target_idx >= n:
                return None
            return (float(day_df["close"].iloc[target_idx]) - entry_px) / entry_px * 100.0

        # 未来 30 分钟窗口内的最大顺向/逆向波动（相对入场价）
        end_30 = min(n, i + max(1, round(30 / bar_mins)) + 1)
        win_slice = day_df.iloc[entry_idx:end_30]
        raw_hi_30 = (float(win_slice["high"].max()) - entry_px) / entry_px * 100.0 if len(win_slice) else 0.0
        raw_lo_30 = (float(win_slice["low"].min()) - entry_px) / entry_px * 100.0 if len(win_slice) else 0.0
        eod_ret = (float(day_df["close"].iloc[-1]) - entry_px) / entry_px * 100.0

        for main_type, sub_type in fired_here:
            d_sign = dir_map[sub_type]
            mfe_30 = raw_hi_30 if d_sign > 0 else -raw_lo_30
            mae_30 = raw_lo_30 if d_sign > 0 else -raw_hi_30
            events.append({
                "code": code,
                "name": name,
                "date": str(row["date"]),
                "time": hhmm,
                "bar_idx": i,
                "main_type": main_type,
                "sub_type": sub_type,
                "dir": d_sign,
                "overseas_regime": overseas_regime,
                "entry_px": entry_px,
                "pct_chg": round(pct_chg, 2),
                "vwap_dev": round(vwap_dev, 2),
                "v_ratio": round(v_ratio, 2),
                "ret_5m_fwd": fwd_ret(5),
                "ret_15m_fwd": fwd_ret(15),
                "ret_30m_fwd": fwd_ret(30),
                "ret_eod_fwd": eod_ret,
                "mfe_30": mfe_30,
                "mae_30": mae_30,
            })

    return events


# ============================================================
# 4. 可交易回测引擎（R1/R2 独立交易 + R3 S2+雷达逃顶 + S2基准）
# ============================================================

@dataclass
class TradeResult:
    strategy: str
    code: str
    days: int
    trades: int
    stops: int
    eod_flats: int
    cum_pct: float
    ann_pct: float
    win_rate: float
    pf: float
    worst_day: float
    up_pnl: float
    flat_pnl: float
    down_pnl: float


def _pack(strategy: str, code: str, records: list[dict], trades: int, stops: int, eod_flats: int) -> TradeResult:
    if not records:
        return TradeResult(strategy, code, 0, 0, 0, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    rdf = pd.DataFrame(records)
    n_days = len(rdf)
    act = rdf[rdf["trades"] > 0]
    cum = float(rdf["pnl"].sum())
    ann = cum * (242.0 / max(n_days, 1))
    wins = act[act["pnl"] > 0]
    losses = act[act["pnl"] < 0]
    wr = (len(wins) / len(act) * 100.0) if len(act) > 0 else 0.0
    gw = float(wins["pnl"].sum())
    gl = abs(float(losses["pnl"].sum()))
    pf = (gw / gl) if gl > 1e-9 else (9.99 if gw > 0 else 0.0)
    return TradeResult(
        strategy=strategy,
        code=code,
        days=n_days,
        trades=trades,
        stops=stops,
        eod_flats=eod_flats,
        cum_pct=round(cum, 4),
        ann_pct=round(ann, 2),
        win_rate=round(wr, 1),
        pf=round(pf, 2),
        worst_day=round(float(rdf["pnl"].min()), 4),
        up_pnl=round(float(rdf.loc[rdf["regime"] == "UP", "pnl"].sum()), 4),
        flat_pnl=round(float(rdf.loc[rdf["regime"] == "FLAT", "pnl"].sum()), 4),
        down_pnl=round(float(rdf.loc[rdf["regime"] == "DOWN", "pnl"].sum()), 4),
    )


def backtest_radar_trades(
    day_bundles: list[tuple[str, pd.DataFrame, list[dict]]],
    code: str,
    allow_buy: bool,
    strategy_id: str,
    fee: float,
    tier_w: float = 0.05,
) -> TradeResult:
    """
    R1 (allow_buy=False): 只在 SURGE_SELL / STALL_VOL / STALL_TIME / VWAP_BREAK 时卖出 0.5 成反 T
    R2 (allow_buy=True) : R1 + DROP_BUY 时试接 0.5 成正 T
    严格单向最多 1 层（0.5成），止盈 +0.60%（高抛单回落至 VWAP 亦可止盈），硬止损 -0.55%，14:50 强平。
    """
    records = []
    total_trades = stops = eod_flats = 0

    for dt, day_df, events in day_bundles:
        prev_close = float(day_df["prev_close"].iloc[0])
        day_ret = (float(day_df["close"].iloc[-1]) - prev_close) / prev_close * 100.0
        sig_by_bar: dict[int, list[str]] = {}
        for ev in events:
            sig_by_bar.setdefault(ev["bar_idx"], []).append(ev["sub_type"])

        pos = 0
        entry_px = 0.0
        entry_vdev = 0.0
        cf = 0.0
        day_trades = 0

        for i in range(1, len(day_df) - 1):
            row = day_df.iloc[i]
            hhmm = str(row["hhmm"])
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
            sigs = sig_by_bar.get(i, [])

            if pos == -1:
                ret = (entry_px - c) / entry_px * 100.0
                tp = (ret >= 0.60) or (entry_vdev >= 0.40 and vdev <= 0.05 and ret > 0.15)
                sl = (ret <= -0.55) or (entry_vdev < 0.0 and vdev >= 0.30 and ret < 0.0)
                if tp or sl:
                    cf -= exec_px * (1 + fee)
                    if exec_px > entry_px:
                        stops += 1
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    continue

            elif pos == 1:
                ret = (c - entry_px) / entry_px * 100.0
                tp = (ret >= 0.60) or (entry_vdev <= -0.40 and vdev >= -0.05 and ret > 0.15)
                sl = (ret <= -0.55) or any(s in ("VWAP_BREAK", "DROP_RISK") for s in sigs)
                if tp or sl:
                    cf += exec_px * (1 - fee)
                    if exec_px < entry_px:
                        stops += 1
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    continue

            if pos == 0 and "09:35" <= hhmm <= "14:25" and sigs:
                if any(s in ("SURGE_SELL", "STALL_VOL", "STALL_TIME", "VWAP_BREAK") for s in sigs):
                    pos = -1
                    entry_px = exec_px
                    entry_vdev = vdev
                    cf += exec_px * (1 - fee)
                    total_trades += 1
                    day_trades += 1
                elif allow_buy and ("DROP_BUY" in sigs):
                    pos = 1
                    entry_px = exec_px
                    entry_vdev = vdev
                    cf -= exec_px * (1 + fee)
                    total_trades += 1
                    day_trades += 1

        pnl = (cf / prev_close) * tier_w * 100.0
        regime = "UP" if day_ret >= 0.8 else ("DOWN" if day_ret <= -0.8 else "FLAT")
        records.append({"date": dt, "regime": regime, "pnl": pnl, "trades": day_trades})

    return _pack(strategy_id, code, records, total_trades, stops, eod_flats)


def backtest_s2_with_optional_radar(
    day_bundles: list[tuple[str, pd.DataFrame, list[dict]]],
    code: str,
    use_radar_exit: bool,
    bar_mins: int,
    strategy_id: str,
    fee: float,
    tier_w: float = 0.05,
) -> TradeResult:
    """对照基准：backtest_v2.py 的开盘 15 分钟 ORB 顺势 T（可选叠加雷达风控提前止盈）。"""
    orb_bars = max(3, round(15 / bar_mins))
    records = []
    total_trades = stops = eod_flats = 0

    for dt, day_df, events in day_bundles:
        if len(day_df) <= orb_bars + 5:
            continue
        prev_close = float(day_df["prev_close"].iloc[0])
        day_ret = (float(day_df["close"].iloc[-1]) - prev_close) / prev_close * 100.0

        sig_by_bar: dict[int, list[str]] = {}
        for ev in events:
            sig_by_bar.setdefault(ev["bar_idx"], []).append(ev["sub_type"])

        orb_high = float(day_df.iloc[:orb_bars]["high"].max())
        orb_low = float(day_df.iloc[:orb_bars]["low"].min())
        pos = 0
        entry_px = peak_px = trough_px = 0.0
        cf = 0.0
        day_trades = entries_today = 0

        for i in range(orb_bars, len(day_df) - 1):
            row = day_df.iloc[i]
            hhmm = str(row["hhmm"])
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
            vwap = float(row["vwap"])
            sigs = sig_by_bar.get(i, []) if use_radar_exit else []

            if pos == 1:
                peak_px = max(peak_px, float(row["high"]))
                dd = (c - peak_px) / peak_px * 100.0
                ret = (c - entry_px) / entry_px * 100.0
                radar_exit = any(s in ("SURGE_SELL", "STALL_VOL", "STALL_TIME", "VWAP_BREAK") for s in sigs)
                if radar_exit or (ret >= 0.40 and dd <= -0.45) or (c < vwap * 0.9975) or (ret <= -0.60):
                    cf += exec_px * (1 - fee)
                    if exec_px < entry_px:
                        stops += 1
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    continue

            elif pos == -1:
                trough_px = min(trough_px, float(row["low"]))
                rb = (c - trough_px) / trough_px * 100.0
                ret = (entry_px - c) / entry_px * 100.0
                radar_exit = ("DROP_BUY" in sigs)
                if radar_exit or (ret >= 0.40 and rb >= 0.45) or (c > vwap * 1.0025) or (ret <= -0.60):
                    cf -= exec_px * (1 + fee)
                    if exec_px > entry_px:
                        stops += 1
                    pos = 0
                    total_trades += 1
                    day_trades += 1
                    continue

            if pos == 0 and entries_today < 2 and "09:45" <= hhmm <= "14:15":
                if c > orb_high * 1.0015 and c > vwap and float(row["vol_ratio_12"]) >= 1.1:
                    pos = 1
                    entry_px = peak_px = exec_px
                    cf -= exec_px * (1 + fee)
                    entries_today += 1
                    total_trades += 1
                    day_trades += 1
                elif c < orb_low * 0.9985 and c < vwap and float(row["vol_ratio_12"]) >= 1.1:
                    pos = -1
                    entry_px = trough_px = exec_px
                    cf += exec_px * (1 - fee)
                    entries_today += 1
                    total_trades += 1
                    day_trades += 1

        pnl = (cf / prev_close) * tier_w * 100.0
        regime = "UP" if day_ret >= 0.8 else ("DOWN" if day_ret <= -0.8 else "FLAT")
        records.append({"date": dt, "regime": regime, "pnl": pnl, "trades": day_trades})

    return _pack(strategy_id, code, records, total_trades, stops, eod_flats)


def _fmt_num(val: Optional[float], signed: bool = True) -> str:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return "   --  "
    return f"{val:>+6.2f}%" if signed else f"{val:>6.1f}%"


def print_event_study(events_df: pd.DataFrame) -> None:
    print("=" * 116)
    print("一、【事件研究】radar.py 4 类异动信号（及子类型）触发后真实前瞻走势（入场价 = 次根开盘价）")
    print("=" * 116)
    print("注：方向胜率均以“按提示方向做对”统计 —— 卖/避险信号(↓)看价格下跌比例，买/试接信号(↑)看价格上涨比例。")
    print(f"{'信号子类型(方向)':<26} {'次数':>4} | {'+5m均':>7} {'+15m均':>7} {'+30m均':>7} {'收盘均':>7} | {'30m胜率':>7} {'收盘胜率':>8} | {'30m MFE':>7} {'30m MAE':>7}")
    print("-" * 116)

    order = [
        ("SURGE_SELL",  "⚡急拉·过热建议卖(↓)"),
        ("SURGE_WATCH", "⚡急拉·初段勿追高(↓)"),
        ("DROP_BUY",    "🔻急跌·有承接试接(↑)"),
        ("DROP_RISK",   "🔻急跌·无承接禁刀(↓)"),
        ("STALL_VOL",   "⚠️高位放量滞涨(↓)"),
        ("STALL_TIME",  "⚠️高位纯横盘≥10m(↓)"),
        ("VWAP_BREAK",  "🛡️冲高破均线(↓)"),
    ]
    for key, label in order:
        sub = events_df[events_df["sub_type"] == key]
        if sub.empty:
            print(f"{label:<24} {0:>4} |    (无样本触发)")
            continue
        d_sign = int(sub["dir"].iloc[0])
        m5 = sub["ret_5m_fwd"].dropna().mean()
        m15 = sub["ret_15m_fwd"].dropna().mean()
        m30 = sub["ret_30m_fwd"].dropna().mean()
        meod = sub["ret_eod_fwd"].dropna().mean()

        s30 = sub["ret_30m_fwd"].dropna()
        wr30 = ((s30 * d_sign > 0).mean() * 100.0) if len(s30) else float("nan")
        seod = sub["ret_eod_fwd"].dropna()
        wreod = ((seod * d_sign > 0).mean() * 100.0) if len(seod) else float("nan")

        mfe = sub["mfe_30"].mean()
        mae = sub["mae_30"].mean()
        print(
            f"{label:<24} {len(sub):>4} | "
            f"{_fmt_num(m5)} {_fmt_num(m15)} {_fmt_num(m30)} {_fmt_num(meod)} | "
            f"{_fmt_num(wr30, False)} {_fmt_num(wreod, False):>8} | "
            f"{_fmt_num(mfe)} {_fmt_num(mae)}"
        )

    # 按外围 (SOXX+EWY) 强弱拆解全部看空/风控信号
    print("\n" + "-" * 116)
    print("外围隔夜(SOXX+EWY)分层验证（全部看空/风险提示信号：SURGE_SELL / STALL / VWAP_BREAK / DROP_RISK）：")
    risk_sub = events_df[events_df["sub_type"].isin(["SURGE_SELL", "STALL_VOL", "STALL_TIME", "VWAP_BREAK", "DROP_RISK"])]
    for reg, rlabel in [("WEAK", "外围偏弱(≤-0.8%)"), ("NEUTRAL", "外围中性"), ("STRONG", "外围偏强(≥+0.8%)")]:
        g = risk_sub[risk_sub["overseas_regime"] == reg]
        if g.empty:
            print(f"  {rlabel:<18}: 0 次")
            continue
        s30 = g["ret_30m_fwd"].dropna()
        seod = g["ret_eod_fwd"].dropna()
        print(
            f"  {rlabel:<18}: {len(g):>3} 次 | 随后+30m均值 {s30.mean():>+.2f}% (真跌胜率 {(s30 < 0).mean()*100:>5.1f}%) "
            f"| 至收盘均值 {seod.mean():>+.2f}% (真跌胜率 {(seod < 0).mean()*100:>5.1f}%)"
        )
    print()


def main():
    parser = argparse.ArgumentParser(description="radar.py 盘中异动雷达回测与事件研究")
    parser.add_argument("--mode", choices=["5m", "1m"], default="5m", help="5m(新浪约21日,默认稳定) 或 1m(东财约5日)")
    parser.add_argument("--codes", type=str, default="", help="逗号分隔的ETF代码")
    parser.add_argument("--fee", type=float, default=0.00015, help="单边佣金+滑点（默认万1.5）")
    parser.add_argument("--surge-pct", type=float, default=0.65)
    parser.add_argument("--drop-pct", type=float, default=0.65)
    parser.add_argument("--stall-gain", type=float, default=0.80)
    parser.add_argument("--vol-mult", type=float, default=1.8)
    parser.add_argument("--cooldown-min", type=int, default=8)
    parser.add_argument("--export", action="store_true", help="导出全部触发事件到 backtest_radar_events.csv")
    args = parser.parse_args()

    targets = [(c.strip(), c.strip()) for c in args.codes.split(",") if c.strip()] if args.codes.strip() else DEFAULT_CODES

    print("=" * 116)
    print(f"A股 ETF 盘中异动雷达 (radar.py) 真实历史回测 | 模式: {args.mode} | 单边成本: {args.fee*10000:.1f} 万 | 0.5成单层")
    print("=" * 116)
    print(
        f"[当前阈值] surge={args.surge_pct}% | drop={args.drop_pct}% | stall_gain={args.stall_gain}% "
        f"| vol_mult={args.vol_mult}x | cooldown={args.cooldown_min}m"
    )
    print("[透明提示] 公开历史 K 线不含历史五档盘口快照(imbalance)，回测中委比记为 0，仅检验量价分支。")

    us_pct, kr_pct, ov_note = load_overseas_cues()
    print(f"[外围数据] {ov_note}\n")

    all_events: list[dict] = []
    all_trade_res: list[TradeResult] = []
    strat_labels = {
        "R1": "R1.只卖警报反T(急拉/滞涨/破线)",
        "R2": "R2.双向异动T(R1+急跌试接)",
        "R3": "R3.S2(ORB)+雷达提前止盈",
        "S2": "S2.基准ORB(无雷达对照)",
    }

    for code, name in targets:
        raw, src, bar_mins = load_bars(code, args.mode)
        if raw.empty:
            print(f"[跳过] {code} {name}: 无法拉取 K 线")
            continue
        df = enrich_df(raw)
        valid_dates = [d for d in sorted(df["date"].unique()) if pd.notna(df.loc[df["date"] == d, "prev_close"].iloc[0])]
        day_bundles = []
        code_events = []

        for dt in valid_dates:
            day_df = df[df["date"] == dt].reset_index(drop=True)
            us_r = get_prior_return(us_pct, dt)
            kr_r = get_prior_return(kr_pct, dt)
            score = (0.65 * us_r if us_r is not None else 0.0) + (0.35 * kr_r if kr_r is not None else 0.0)
            ov_reg = "WEAK" if score <= -0.8 else ("STRONG" if score >= 0.8 else "NEUTRAL")
            evs = detect_day_radar_events(
                day_df, code, name, bar_mins, ov_reg,
                args.surge_pct, args.drop_pct, args.stall_gain, args.vol_mult, args.cooldown_min,
            )
            day_bundles.append((dt, day_df, evs))
            code_events.extend(evs)

        all_events.extend(code_events)
        print(f"▶ {code} ({name}) | {src} ({bar_mins}m) | {valid_dates[0]} ~ {valid_dates[-1]} ({len(valid_dates)}日) | 触发 {len(code_events)} 次")

        for res in [
            backtest_radar_trades(day_bundles, code, False, "R1", args.fee),
            backtest_radar_trades(day_bundles, code, True, "R2", args.fee),
            backtest_s2_with_optional_radar(day_bundles, code, True, bar_mins, "R3", args.fee),
            backtest_s2_with_optional_radar(day_bundles, code, False, bar_mins, "S2", args.fee),
        ]:
            all_trade_res.append(res)
            print(
                f"   {strat_labels[res.strategy]:<28} 累计 {res.cum_pct:>+7.3f}% (年化 {res.ann_pct:>+6.1f}%) "
                f"| 胜率 {res.win_rate:>5.1f}% | 盈亏比 {res.pf:>4.2f} | 笔/损/尾 {res.trades:>2}/{res.stops:>2}/{res.eod_flats:>2} "
                f"| 涨/震/跌 {res.up_pnl:>+.2f}/{res.flat_pnl:>+.2f}/{res.down_pnl:>+.2f}%"
            )
        print()
        time.sleep(0.15)

    if not all_events:
        print("未触发任何异动事件，可尝试放宽 --surge-pct / --drop-pct / --vol-mult。")
        return

    events_df = pd.DataFrame(all_events)
    print_event_study(events_df)

    print("=" * 116)
    print("二、【可交易模拟】4 套方案跨标的等权平均排名（验证 radar 是“独立策略”还是“S2 逃顶辅助”）")
    print("=" * 116)
    rdf = pd.DataFrame([vars(r) for r in all_trade_res])
    summary = (
        rdf.groupby("strategy", as_index=False)
        .agg(
            avg_cum=("cum_pct", "mean"),
            avg_ann=("ann_pct", "mean"),
            avg_wr=("win_rate", "mean"),
            avg_pf=("pf", "mean"),
            avg_trades=("trades", "mean"),
            up_avg=("up_pnl", "mean"),
            flat_avg=("flat_pnl", "mean"),
            down_avg=("down_pnl", "mean"),
        )
        .sort_values("avg_cum", ascending=False)
    )
    for _, r in summary.iterrows():
        s = r["strategy"]
        print(
            f"  {strat_labels[s]:<28} | 平均累计: {r['avg_cum']:>+7.3f}% (年化 {r['avg_ann']:>+6.1f}%) "
            f"| 胜率: {r['avg_wr']:>5.1f}% | 盈亏比: {r['avg_pf']:>4.2f} | 平均笔数: {r['avg_trades']:>4.1f} "
            f"| 涨/震/跌: {r['up_avg']:>+.2f}% / {r['flat_avg']:>+.2f}% / {r['down_avg']:>+.2f}%"
        )

    if args.export:
        out_path = "backtest_radar_events.csv"
        events_df.to_csv(out_path, index=False, encoding="utf-8-sig")
        print(f"\n已导出 {len(events_df)} 条异动触发事件与前瞻收益至 {out_path}")


if __name__ == "__main__":
    main()
