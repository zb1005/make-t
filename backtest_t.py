"""
A股 ETF 盘中多频次 0.5 成做 T 策略实盘历史回测脚本（严格无未来函数）

对比 4 套核心做 T 逻辑在同一批真实 5 分钟 K 线上的纯做 T 降本表现：
  A. 基准对称多频版（VWAP偏离 + 动态锚点步长 + RSI6/斜率）
  B. A股弱势非对称 + 美股/韩股外围联动版（易卖难买 + 外围高开兑现/跟跌防飞刀）
  C. 基准多频 + 5分钟 MACD 滤网版（绿柱缩脚才买 + 红柱缩头早卖 + 零轴定势 + 背离）
  D. 完整融合版（A股弱势非对称 + 美/韩外围联动 + 5分钟 MACD 滤网）

用法示例（在 make-t 目录下运行）：
  py backtest_t.py
  py backtest_t.py --codes 159558,159530,562500,588000,510300 --fee 0.00015 --export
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
SINA_HOST = "quotes.sina.cn"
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
    c = code.strip()
    return "sh" if c.startswith(("5", "6")) else "sz"


def _safe_float(val, default: float = 0.0) -> float:
    try:
        if val is None or val == "" or pd.isna(val):
            return default
        return float(str(val).replace(",", "").strip())
    except Exception:
        return default


# ============================================================
# 1. 多源真实 5 分钟 K 线获取（新浪 1023根 -> 东财 -> 腾讯 320根）
# ============================================================

def fetch_5m_from_sina(code: str, datalen: int = 1023) -> pd.DataFrame:
    sym = f"{infer_market(code)}{code}"
    url = f"{SCHEME}://{SINA_HOST}/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
    params = {"symbol": sym, "scale": "5", "ma": "no", "datalen": str(datalen)}
    headers = {"User-Agent": "Mozilla/5.0"}
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers=headers)
        resp.raise_for_status()
        text = resp.text.strip()
    if not text or text == "null":
        return pd.DataFrame()
    raw = json.loads(text)
    if not isinstance(raw, list) or not raw:
        return pd.DataFrame()
    rows = []
    for item in raw:
        dt_str = str(item.get("day", "")).strip()
        if len(dt_str) < 16:
            continue
        o = _safe_float(item.get("open"))
        h = _safe_float(item.get("high"))
        l = _safe_float(item.get("low"))
        c = _safe_float(item.get("close"))
        v = _safe_float(item.get("volume"))
        if c <= 0:
            continue
        rows.append({
            "dt": pd.to_datetime(dt_str),
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": v,
        })
    return pd.DataFrame(rows)


def fetch_5m_from_em(code: str) -> pd.DataFrame:
    df = ak.fund_etf_hist_min_em(symbol=code, period="5", adjust="")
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


def fetch_5m_from_tencent(code: str, count: int = 320) -> pd.DataFrame:
    sym = f"{infer_market(code)}{code}"
    url = f"{SCHEME}://{TX_MKLINE_HOST}/appstock/app/kline/mkline"
    params = {"param": f"{sym},m5,,{count}"}
    headers = {"Referer": f"{SCHEME}://{REFERER_HOST}/"}
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers=headers)
        resp.raise_for_status()
        payload = resp.json()
    bars = ((payload.get("data") or {}).get(sym) or {}).get("m5") or []
    rows = []
    for b in bars:
        if not isinstance(b, (list, tuple)) or len(b) < 6:
            continue
        t_raw = str(b[0]).strip()
        if len(t_raw) == 12:
            dt_val = datetime.strptime(t_raw, "%Y%m%d%H%M")
        else:
            dt_val = pd.to_datetime(t_raw)
        rows.append({
            "dt": dt_val,
            "open": _safe_float(b[1]),
            "close": _safe_float(b[2]),
            "high": _safe_float(b[3]),
            "low": _safe_float(b[4]),
            "volume": _safe_float(b[5]),
        })
    df = pd.DataFrame(rows)
    return df[df["close"] > 0].reset_index(drop=True) if not df.empty else df


def load_5m_bars(code: str) -> tuple[pd.DataFrame, str]:
    """按样本量与稳定性依次尝试：新浪(~21交易日) -> 东财 -> 腾讯(~6.5交易日)。"""
    sources = [
        ("新浪5m", lambda: fetch_5m_from_sina(code, 1023)),
        ("东财5m", lambda: fetch_5m_from_em(code)),
        ("腾讯5m", lambda: fetch_5m_from_tencent(code, 320)),
    ]
    best_df = pd.DataFrame()
    best_src = "无"
    for name, fn in sources:
        try:
            df = fn()
            if df is not None and len(df) >= 96:
                df = df.sort_values("dt").drop_duplicates(subset=["dt"]).reset_index(drop=True)
                return df, name
            if df is not None and len(df) > len(best_df):
                best_df = df
                best_src = name
        except Exception:
            continue
    if not best_df.empty:
        best_df = best_df.sort_values("dt").drop_duplicates(subset=["dt"]).reset_index(drop=True)
    return best_df, best_src


# ============================================================
# 2. 外围（美股纳指 + 韩国 KOSPI）日线隔夜涨跌幅拉取
# ============================================================

def _fetch_tx_us_daily(symbol: str, days: int = 120) -> pd.Series:
    end_dt = datetime.now()
    start_dt = end_dt - timedelta(days=days)
    url = f"{SCHEME}://{TX_KLINE_HOST}/appstock/app/fqkline/get"
    params = {
        "param": f"{symbol},day,{start_dt.strftime('%Y-%m-%d')},{end_dt.strftime('%Y-%m-%d')},200"
    }
    headers = {"Referer": f"{SCHEME}://{REFERER_HOST}/"}
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(url, params=params, headers=headers)
        resp.raise_for_status()
        payload = resp.json()
    sym_obj = (payload.get("data") or {}).get(symbol) or {}
    bars = sym_obj.get("day") or sym_obj.get("qfqday") or []
    records = {}
    for b in bars:
        if isinstance(b, (list, tuple)) and len(b) >= 3:
            c = _safe_float(b[2])
            if c > 0:
                records[str(b[0])[:10]] = c
    if not records:
        return pd.Series(dtype=float)
    s = pd.Series(records).sort_index()
    return s.pct_change() * 100.0


def _fetch_global_em_daily(symbol_cn: str) -> pd.Series:
    if not hasattr(ak, "index_global_hist_em"):
        return pd.Series(dtype=float)
    df = ak.index_global_hist_em(symbol=symbol_cn)
    if df is None or df.empty:
        return pd.Series(dtype=float)
    date_col = next((c for c in df.columns if "日期" in str(c)), None)
    close_col = next((c for c in df.columns if "最新价" in str(c) or "收盘" in str(c)), None)
    if not date_col or not close_col:
        return pd.Series(dtype=float)
    s = pd.Series(
        df[close_col].astype(float).values,
        index=df[date_col].astype(str).str.slice(0, 10).values,
    ).sort_index()
    return s.pct_change() * 100.0


def load_overseas_cues() -> tuple[pd.Series, pd.Series, str]:
    """
    获取美股科技（纳斯达克/QQQ）与韩国 KOSPI 每日涨跌幅(%)。
    注意时间对齐：A股 T 日开盘前已知的是美股 (T-1) 日收盘涨跌幅，以及韩国 (T-1) 日收盘趋势
    （为严防未来函数，回测中绝不使用 T 日韩国收盘价，只用 T 日开盘前已落地的隔夜/前日信号）。
    """
    us_pct = pd.Series(dtype=float)
    kr_pct = pd.Series(dtype=float)
    notes = []

    for label, fn in [
        ("腾讯美股QQQ", lambda: _fetch_tx_us_daily("usQQQ")),
        ("腾讯纳指IXIC", lambda: _fetch_tx_us_daily("usIXIC")),
        ("东财纳斯达克", lambda: _fetch_global_em_daily("纳斯达克")),
    ]:
        try:
            s = fn()
            if len(s.dropna()) >= 20:
                us_pct = s.dropna()
                notes.append(f"美股={label}")
                break
        except Exception:
            continue

    for label, fn in [
        ("东财韩国KOSPI", lambda: _fetch_global_em_daily("韩国KOSPI")),
        ("腾讯韩股ETF(EWY)", lambda: _fetch_tx_us_daily("usEWY")),
    ]:
        try:
            s = fn()
            if len(s.dropna()) >= 20:
                kr_pct = s.dropna()
                notes.append(f"韩股={label}")
                break
        except Exception:
            continue

    status = " / ".join(notes) if notes else "外围接口暂不可用（回退为纯A股弱势非对称模式）"
    return us_pct, kr_pct, status


def get_prior_return(series: pd.Series, trade_date_str: str) -> Optional[float]:
    """严格只取严格早于 trade_date_str 的最近一个外围交易日涨跌幅（零未来函数）。"""
    if series.empty:
        return None
    sub = series[series.index < trade_date_str]
    if sub.empty:
        return None
    val = float(sub.iloc[-1])
    return None if math.isnan(val) else val


# ============================================================
# 3. 技术指标计算（5分钟级 VWAP / RSI6 / BOLL20 / MACD(12,26,9)）
# ============================================================

def enrich_indicators(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    d["date"] = d["dt"].dt.strftime("%Y-%m-%d")
    d["hhmm"] = d["dt"].dt.strftime("%H:%M")

    # 按日重置计算分时 VWAP（使用典型价 (H+L+C)/3 加权成交量）
    typical = (d["high"] + d["low"] + d["close"]) / 3.0
    d["_pv"] = typical * d["volume"].clip(lower=1.0)
    d["_vol"] = d["volume"].clip(lower=1.0)
    d["vwap"] = d.groupby("date")["_pv"].cumsum() / d.groupby("date")["_vol"].cumsum()
    d["vwap_dev"] = (d["close"] - d["vwap"]) / d["vwap"] * 100.0

    # 昨收与当日开盘跳空（用前一个交易日最后一根5m收盘价）
    day_close = d.groupby("date")["close"].last().shift(1)
    d["prev_close"] = d["date"].map(day_close)
    day_open = d.groupby("date")["open"].first()
    d["day_open"] = d["date"].map(day_open)
    d["open_gap_pct"] = (d["day_open"] - d["prev_close"]) / d["prev_close"] * 100.0
    d["intraday_pct"] = (d["close"] - d["prev_close"]) / d["prev_close"] * 100.0

    # RSI(6)
    delta = d["close"].diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta).clip(lower=0.0)
    avg_gain = gain.ewm(alpha=1 / 6, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / 6, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    d["rsi6"] = (100.0 - 100.0 / (1.0 + rs)).fillna(50.0)

    # BOLL(20, 2)
    ma20 = d["close"].rolling(20, min_periods=5).mean()
    std20 = d["close"].rolling(20, min_periods=5).std().fillna(0.0)
    d["boll_up"] = ma20 + 2.0 * std20
    d["boll_dn"] = ma20 - 2.0 * std20

    # 5分钟 MACD(12, 26, 9) — 跨日连续计算，与真实看盘软件一致
    ema12 = d["close"].ewm(span=12, adjust=False).mean()
    ema26 = d["close"].ewm(span=26, adjust=False).mean()
    d["dif"] = ema12 - ema26
    d["dea"] = d["dif"].ewm(span=9, adjust=False).mean()
    d["macd_hist"] = (d["dif"] - d["dea"]) * 2.0

    # 相对量比（当前5m量 / 近12根5m均量）
    d["vol_ma12"] = d["volume"].rolling(12, min_periods=3).mean().replace(0.0, np.nan)
    d["vol_ratio"] = (d["volume"] / d["vol_ma12"]).fillna(1.0)

    return d


# ============================================================
# 4. 4 套策略单标的严谨回测引擎（0.5成滚动 + 尾盘强制还仓 + 下一根开盘成交）
# ============================================================

@dataclass
class StrategyResult:
    strategy: str
    code: str
    name: str
    days: int
    active_days: int
    total_trades: int
    paired_cycles: int
    eod_forced_days: int
    cum_t_return_pct: float
    annualized_pct: float
    day_win_rate_pct: float
    profit_factor: float
    max_single_day_loss_pct: float
    up_day_pnl: float
    flat_day_pnl: float
    down_day_pnl: float
    trade_log: list[dict]


def run_backtest_for_strategy(
    df: pd.DataFrame,
    code: str,
    name: str,
    strategy_id: str,
    us_pct: pd.Series,
    kr_pct: pd.Series,
    fee_per_side: float = 0.00015,
    tier_weight: float = 0.05,
    max_layers: int = 4,
) -> StrategyResult:
    use_overseas_asym = strategy_id in ("B", "D")
    use_macd = strategy_id in ("C", "D")

    daily_records = []
    trade_log = []
    total_trades = 0
    paired_cycles = 0
    eod_forced_days = 0

    dates = sorted(df["date"].unique())
    valid_dates = [dt for dt in dates if pd.notna(df.loc[df["date"] == dt, "prev_close"].iloc[0])]

    for dt in valid_dates:
        day_df = df[df["date"] == dt].reset_index(drop=True)
        if len(day_df) < 20:
            continue

        prev_close = float(day_df["prev_close"].iloc[0])
        day_close = float(day_df["close"].iloc[-1])
        day_ret_pct = (day_close - prev_close) / prev_close * 100.0
        open_gap = float(day_df["open_gap_pct"].iloc[0])

        us_prev = get_prior_return(us_pct, dt)
        kr_prev = get_prior_return(kr_pct, dt)
        overseas_score = 0.0
        if us_prev is not None:
            overseas_score += 0.65 * us_prev
        if kr_prev is not None:
            overseas_score += 0.35 * kr_prev

        if not use_overseas_asym:
            buy_vwap_th = -0.45
            sell_vwap_th = 0.45
            buy_step = 0.45
            sell_step = 0.45
            block_morning_buy = False
            block_morning_sell = False
        else:
            buy_vwap_th = -0.60
            sell_vwap_th = 0.35
            buy_step = 0.60
            sell_step = 0.40
            block_morning_buy = False
            block_morning_sell = False

            if overseas_score >= 0.7 and open_gap >= 0.45:
                sell_vwap_th = 0.22
                sell_step = 0.35
                block_morning_buy = True
            elif overseas_score <= -0.7:
                buy_vwap_th = -0.85
                buy_step = 0.85
                sell_vwap_th = 0.30
                block_morning_buy = True
            elif overseas_score >= 0.7 and open_gap <= -0.25:
                buy_vwap_th = -0.80
                sell_vwap_th = 0.28
                block_morning_buy = True

        net_layers = 0
        anchor_price = float(day_df["open"].iloc[0])
        cash_flow_units = 0.0
        day_trade_cnt = 0
        last_action_bar = -99

        n_bars = len(day_df)
        for i in range(1, n_bars - 1):
            row = day_df.iloc[i]
            prev = day_df.iloc[i - 1]
            hhmm = row["hhmm"]

            if hhmm <= "09:35":
                continue

            if i == n_bars - 2 or hhmm >= "14:50":
                if net_layers != 0:
                    exec_px = float(day_df.iloc[i + 1]["open"])
                    if net_layers > 0:
                        cash_flow_units += net_layers * exec_px * (1.0 - fee_per_side)
                    else:
                        cash_flow_units -= abs(net_layers) * exec_px * (1.0 + fee_per_side)
                    eod_forced_days += 1
                    total_trades += 1
                    day_trade_cnt += 1
                    trade_log.append({
                        "strategy": strategy_id, "code": code, "date": dt, "time": hhmm,
                        "action": "EOD_FLAT", "layers": -net_layers, "price": exec_px,
                    })
                    net_layers = 0
                break

            eff_buy_th = buy_vwap_th
            eff_sell_th = sell_vwap_th
            eff_buy_step = buy_step
            eff_sell_step = sell_step
            if use_overseas_asym and overseas_score <= -0.5 and hhmm >= "10:00":
                if row["intraday_pct"] > 0.35 and row["vwap_dev"] > 0.15:
                    eff_sell_th = 0.55
                    eff_buy_th = -0.35
                    block_morning_sell = True
                    block_morning_buy = False

            hist_now = float(row["macd_hist"])
            hist_prev = float(prev["macd_hist"])
            dif_now = float(row["dif"])
            dea_now = float(row["dea"])
            macd_below_zero = (dif_now < 0.0 and dea_now < 0.0)
            if use_macd and macd_below_zero:
                eff_buy_th -= 0.12
                eff_sell_th = max(0.20, eff_sell_th - 0.08)

            if i - last_action_bar < 2:
                continue

            close_px = float(row["close"])
            vwap_dev = float(row["vwap_dev"])
            rsi6 = float(row["rsi6"])
            pct_from_anchor = (close_px - anchor_price) / anchor_price * 100.0
            slope_up = close_px > float(prev["close"]) or float(row["low"]) >= float(prev["low"])
            slope_dn = close_px < float(prev["close"]) or float(row["high"]) <= float(prev["high"])

            win_start = max(0, i - 6)
            sub_win = day_df.iloc[win_start:i]
            bull_div = (
                len(sub_win) >= 3
                and close_px <= float(sub_win["close"].min()) * 1.001
                and hist_now > float(sub_win["macd_hist"].min())
                and hist_now > hist_prev
            )
            bear_div = (
                len(sub_win) >= 3
                and close_px >= float(sub_win["close"].max()) * 0.999
                and hist_now < float(sub_win["macd_hist"].max())
                and hist_now < hist_prev
            )

            buy_signal = False
            if net_layers < max_layers:
                if not (block_morning_buy and hhmm < "10:15"):
                    is_pair_cover = (net_layers < 0 and pct_from_anchor <= -eff_buy_step)
                    is_fresh_buy = (
                        vwap_dev <= eff_buy_th
                        and pct_from_anchor <= -eff_buy_step
                        and (rsi6 <= 34.0 or close_px <= float(row["boll_dn"]) * 1.002)
                    )
                    if is_pair_cover or is_fresh_buy:
                        if use_macd:
                            buy_signal = (hist_now > hist_prev) or (hist_now > 0) or bull_div
                        else:
                            buy_signal = slope_up or rsi6 <= 24.0

            sell_signal = False
            if net_layers > -max_layers and not buy_signal:
                if not (block_morning_sell and hhmm < "10:15"):
                    is_pair_take = (net_layers > 0 and pct_from_anchor >= eff_sell_step)
                    is_fresh_sell = (
                        vwap_dev >= eff_sell_th
                        and pct_from_anchor >= eff_sell_step
                        and (rsi6 >= 66.0 or close_px >= float(row["boll_up"]) * 0.998)
                    )
                    if is_pair_take or is_fresh_sell:
                        if use_macd:
                            sell_signal = (hist_now < hist_prev) or (hist_now < 0) or bear_div
                        else:
                            sell_signal = slope_dn or rsi6 >= 76.0

            if buy_signal:
                exec_px = float(day_df.iloc[i + 1]["open"])
                was_short = net_layers < 0
                net_layers += 1
                cash_flow_units -= exec_px * (1.0 + fee_per_side)
                anchor_price = exec_px
                last_action_bar = i
                total_trades += 1
                day_trade_cnt += 1
                if was_short:
                    paired_cycles += 1
                trade_log.append({
                    "strategy": strategy_id, "code": code, "date": dt, "time": hhmm,
                    "action": "BUY_0.5", "layers": 1, "price": exec_px,
                    "vwap_dev": round(vwap_dev, 2), "macd_hist": round(hist_now, 5),
                })

            elif sell_signal:
                exec_px = float(day_df.iloc[i + 1]["open"])
                was_long = net_layers > 0
                net_layers -= 1
                cash_flow_units += exec_px * (1.0 - fee_per_side)
                anchor_price = exec_px
                last_action_bar = i
                total_trades += 1
                day_trade_cnt += 1
                if was_long:
                    paired_cycles += 1
                trade_log.append({
                    "strategy": strategy_id, "code": code, "date": dt, "time": hhmm,
                    "action": "SELL_0.5", "layers": -1, "price": exec_px,
                    "vwap_dev": round(vwap_dev, 2), "macd_hist": round(hist_now, 5),
                })

        day_t_pnl_pct = (cash_flow_units / prev_close) * tier_weight * 100.0
        regime = "UP" if day_ret_pct >= 0.8 else ("DOWN" if day_ret_pct <= -0.8 else "FLAT")
        daily_records.append({
            "date": dt,
            "day_ret_pct": day_ret_pct,
            "regime": regime,
            "t_pnl_pct": day_t_pnl_pct,
            "trades": day_trade_cnt,
        })

    rec_df = pd.DataFrame(daily_records)
    if rec_df.empty:
        return StrategyResult(strategy_id, code, name, 0, 0, 0, 0, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, [])

    n_days = len(rec_df)
    active_df = rec_df[rec_df["trades"] > 0]
    active_days = len(active_df)
    cum_ret = float(rec_df["t_pnl_pct"].sum())
    ann_ret = cum_ret * (242.0 / max(n_days, 1))

    win_days = active_df[active_df["t_pnl_pct"] > 0]
    loss_days = active_df[active_df["t_pnl_pct"] < 0]
    win_rate = (len(win_days) / active_days * 100.0) if active_days > 0 else 0.0
    gross_win = float(win_days["t_pnl_pct"].sum())
    gross_loss = abs(float(loss_days["t_pnl_pct"].sum()))
    pf = (gross_win / gross_loss) if gross_loss > 1e-9 else (9.99 if gross_win > 0 else 0.0)
    max_loss = float(rec_df["t_pnl_pct"].min())

    up_pnl = float(rec_df.loc[rec_df["regime"] == "UP", "t_pnl_pct"].sum())
    flat_pnl = float(rec_df.loc[rec_df["regime"] == "FLAT", "t_pnl_pct"].sum())
    down_pnl = float(rec_df.loc[rec_df["regime"] == "DOWN", "t_pnl_pct"].sum())

    return StrategyResult(
        strategy=strategy_id,
        code=code,
        name=name,
        days=n_days,
        active_days=active_days,
        total_trades=total_trades,
        paired_cycles=paired_cycles,
        eod_forced_days=eod_forced_days,
        cum_t_return_pct=round(cum_ret, 4),
        annualized_pct=round(ann_ret, 2),
        day_win_rate_pct=round(win_rate, 1),
        profit_factor=round(pf, 2),
        max_single_day_loss_pct=round(max_loss, 4),
        up_day_pnl=round(up_pnl, 4),
        flat_day_pnl=round(flat_pnl, 4),
        down_day_pnl=round(down_pnl, 4),
        trade_log=trade_log,
    )


def main():
    parser = argparse.ArgumentParser(description="A股 ETF 0.5成多频做T 4策略真实历史回测")
    parser.add_argument("--codes", type=str, default="", help="逗号分隔的ETF代码，留空跑默认5只")
    parser.add_argument("--fee", type=float, default=0.00015, help="单边佣金+滑点（默认 0.00015 即万1.5）")
    parser.add_argument("--export", action="store_true", help="导出全部模拟成交明细到 backtest_trades.csv")
    args = parser.parse_args()

    if args.codes.strip():
        targets = [(c.strip(), c.strip()) for c in args.codes.split(",") if c.strip()]
    else:
        targets = DEFAULT_CODES

    print("=" * 100)
    print("A股 ETF 盘中多频 0.5 成做 T —— 4 策略真实 5 分钟 K 线对比回测（严格次根开盘成交、尾盘还仓）")
    print("=" * 100)

    us_pct, kr_pct, overseas_note = load_overseas_cues()
    print(f"[外围数据源] {overseas_note}")
    print(f"[交易成本设定] 单边 {args.fee * 10000:.1f} 万（双边 {args.fee * 20000:.1f} 万，含滑点） | 单笔 0.5 成 | 单向封顶 2.0 成\n")

    strat_labels = {
        "A": "A.基准对称多频(无外围/无MACD)",
        "B": "B.弱势非对称+美韩外围",
        "C": "C.基准+5mMACD缩脚缩头",
        "D": "D.完整融合(弱势+外围+MACD)",
    }

    all_results: list[StrategyResult] = []
    all_trades: list[dict] = []

    for code, name in targets:
        raw_df, src_name = load_5m_bars(code)
        if raw_df.empty or len(raw_df) < 48:
            print(f"[跳过] {code} {name}: 未能拉取到足够 5 分钟 K 线")
            continue

        df = enrich_indicators(raw_df)
        d_min = df["date"].min()
        d_max = df["date"].max()
        print(f"▶ 标的: {code} ({name}) | 数据源: {src_name} | 区间: {d_min} ~ {d_max} | 5m根数: {len(df)}")
        print(f"  {'策略':<28} {'累计降本':>9} {'年化估算':>9} {'胜率':>7} {'盈亏比':>7} {'笔/配对/尾平':>14} {'最差单日':>9} | {'涨日':>7} {'震日':>7} {'跌日':>7}")
        print("  " + "-" * 112)

        for sid in ["A", "B", "C", "D"]:
            res = run_backtest_for_strategy(df, code, name, sid, us_pct, kr_pct, fee_per_side=args.fee)
            all_results.append(res)
            all_trades.extend(res.trade_log)
            tri = f"{res.total_trades}/{res.paired_cycles}/{res.eod_forced_days}"
            print(
                f"  {strat_labels[sid]:<26} "
                f"{res.cum_t_return_pct:>+8.3f}% "
                f"{res.annualized_pct:>+8.1f}% "
                f"{res.day_win_rate_pct:>6.1f}% "
                f"{res.profit_factor:>7.2f} "
                f"{tri:>14} "
                f"{res.max_single_day_loss_pct:>+8.3f}% | "
                f"{res.up_day_pnl:>+6.2f}% "
                f"{res.flat_day_pnl:>+6.2f}% "
                f"{res.down_day_pnl:>+6.2f}%"
            )
        print()
        time.sleep(0.2)

    if not all_results:
        print("未获取到有效回测数据，请检查网络连接。")
        return

    res_df = pd.DataFrame([vars(r) for r in all_results])
    print("=" * 100)
    print("综合横向排名（跨标的等权平均）：")
    print("=" * 100)
    summary = (
        res_df.groupby("strategy", as_index=False)
        .agg(
            avg_cum_pct=("cum_t_return_pct", "mean"),
            avg_ann_pct=("annualized_pct", "mean"),
            avg_win_rate=("day_win_rate_pct", "mean"),
            avg_pf=("profit_factor", "mean"),
            avg_eod_forced=("eod_forced_days", "mean"),
            worst_day=("max_single_day_loss_pct", "min"),
            up_avg=("up_day_pnl", "mean"),
            flat_avg=("flat_day_pnl", "mean"),
            down_avg=("down_day_pnl", "mean"),
        )
        .sort_values("avg_cum_pct", ascending=False)
    )
    for _, r in summary.iterrows():
        sid = r["strategy"]
        print(
            f"  {strat_labels[sid]:<28} | 平均累计降本: {r['avg_cum_pct']:>+7.3f}% "
            f"(年化约 {r['avg_ann_pct']:>+6.1f}%) | 胜率: {r['avg_win_rate']:>5.1f}% "
            f"| 盈亏比: {r['avg_pf']:>4.2f} | 平均尾盘被迫还仓: {r['avg_eod_forced']:>4.1f}天 "
            f"| 下跌日贡献: {r['down_avg']:>+6.3f}%"
        )

    best_sid = summary.iloc[0]["strategy"]
    print(f"\n★ 当前样本窗口胜出策略：{strat_labels[best_sid]}")
    print("  提示：若需排查某只ETF具体买卖点，加参数 --export 即可生成 backtest_trades.csv 逐笔复核。")

    if args.export and all_trades:
        out_path = "backtest_trades.csv"
        pd.DataFrame(all_trades).to_csv(out_path, index=False, encoding="utf-8-sig")
        print(f"已导出 {len(all_trades)} 条逐笔成交明细至 {out_path}")


if __name__ == "__main__":
    main()
