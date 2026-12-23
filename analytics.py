from datetime import datetime, time as dt_time
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from config import (
    ETF_MAP,
    ETF_POOL,
    INTRADAY_SURGE_RATIO,
    TZ_NAME,
    ZSCORE_INFLOW_THRESH,
    ZSCORE_OUTFLOW_THRESH,
)
from database import get_avg_amount_20d, get_conn, get_latest_shares_map

INDEX_SYMBOLS = ["sh000300", "sz399006", "sh000688"]


def _trading_progress_ratio(now: datetime) -> tuple[float, bool, bool]:
    """
    计算 A 股当日已交易时间占比 (0.04 ~ 1.0)，并返回 (progress, is_trading, is_tail_session)。
    A 股交易时段：09:30-11:30 (120分钟) + 13:00-15:00 (120分钟) = 240分钟。
    """
    t = now.time()
    if now.weekday() >= 5:
        return 1.0, False, False

    if dt_time(9, 30) <= t <= dt_time(11, 30):
        elapsed = (t.hour - 9) * 60 + (t.minute - 30) + t.second / 60.0
        return max(elapsed / 240.0, 10.0 / 240.0), True, False
    if dt_time(11, 30) < t < dt_time(13, 0):
        return 0.5, False, False
    if dt_time(13, 0) <= t <= dt_time(15, 0):
        elapsed = 120.0 + (t.hour - 13) * 60 + t.minute + t.second / 60.0
        is_tail = t >= dt_time(14, 30)
        return min(elapsed / 240.0, 1.0), True, is_tail
    return 1.0, False, False


def build_intraday_analysis(snapshot: dict) -> dict:
    """结合 SQLite 20日均额基准，生成盘中实时成交额异动与护盘雷达数据。"""
    now = datetime.now(ZoneInfo(TZ_NAME))
    progress, is_trading, is_tail = _trading_progress_ratio(now)
    avg_20d = get_avg_amount_20d()
    latest_shares = get_latest_shares_map()

    etf_items = []
    surge_count = 0
    total_live_amt = 0.0
    total_projected_amt = 0.0
    total_avg_20d = 0.0

    for meta in ETF_POOL:
        code = meta["code"]
        q = snapshot["etfs"].get(code, {})
        amt_yi = q.get("amount_yi", 0.0)
        avg_amt = avg_20d.get(code, 0.0)
        projected_yi = round(amt_yi / progress, 3) if progress > 0 else amt_yi
        surge_ratio = round(projected_yi / avg_amt, 2) if avg_amt > 0 else 1.0

        is_surge = surge_ratio >= INTRADAY_SURGE_RATIO
        if is_surge:
            surge_count += 1

        last_share = latest_shares.get(code, {}).get("shares_yi")
        est_ratio = None
        if last_share and last_share > 0:
            est_ratio = round(min(98.0, (meta["huijin_anchor_yi"] / last_share) * 100.0), 1)

        total_live_amt += amt_yi
        total_projected_amt += projected_yi
        total_avg_20d += avg_amt

        etf_items.append({
            "code": code,
            "name": meta["name"],
            "group": meta["group"],
            "price": q.get("price", 0.0),
            "pct_chg": q.get("pct_chg", 0.0),
            "amount_yi": amt_yi,
            "projected_amount_yi": projected_yi,
            "avg_20d_amount_yi": avg_amt,
            "surge_ratio": surge_ratio,
            "is_surge": is_surge,
            "latest_shares_yi": last_share,
            "est_huijin_pct": est_ratio,
        })

    agg_ratio = round(total_projected_amt / total_avg_20d, 2) if total_avg_20d > 0 else 1.0
    if surge_count >= 5 and agg_ratio >= 2.0:
        alert_level = "STRONG_SUPPORT" if is_tail else "HIGH_SURGE"
        alert_msg = f"检测到 {surge_count}/9 只核心宽基同步大幅放量（整体 {agg_ratio}x），高度疑似大资金/国家队护盘介入"
    elif surge_count >= 3 or agg_ratio >= 1.5:
        alert_level = "WATCH"
        alert_msg = f"{surge_count}/9 只核心宽基出现放量异动（整体 {agg_ratio}x），建议重点观察尾盘承接力度"
    else:
        alert_level = "NORMAL"
        alert_msg = f"9只宽基整体量能平稳（折算 {agg_ratio}x），暂未出现明显大资金脉冲"

    return {
        "fetched_at": snapshot["fetched_at"],
        "is_trading": is_trading,
        "is_tail_session": is_tail,
        "trading_progress_pct": round(progress * 100, 1),
        "alert_level": alert_level,
        "alert_msg": alert_msg,
        "surge_count": surge_count,
        "total_live_amount_yi": round(total_live_amt, 2),
        "aggregate_surge_ratio": agg_ratio,
        "indices": list(snapshot["indices"].values()),
        "etfs": etf_items,
    }


def build_history_payload(
    range_key: str = "2y",
    focus_code: str = "ALL",
    fallback_rows: list[dict] | None = None,
) -> dict:
    """
    从 SQLite 构建近两年走势数据：
    - 国家队综合控盘水位(%) 与 合计份额(亿份)
    - 每日估算净申赎金额(亿元) 与 滚动 20 日 Z-Score
    - 自动识别并标注的大流入托举点 / 异常减持点
    - 沪深300 / 创业板指 / 科创50 同步收盘价序列（支持内存兜底合并）
    """
    days_map = {"6m": 185, "1y": 370, "2y": 740, "all": 3650}
    lookback = days_map.get(range_key, 740)

    with get_conn() as conn:
        etf_df = pd.read_sql_query(
            f"""
            SELECT trade_date, code, shares_yi, close_price, amount_yi
            FROM etf_daily
            WHERE trade_date >= date('now', '-{lookback} days')
            ORDER BY trade_date ASC
            """,
            conn,
        )
        idx_df = pd.read_sql_query(
            f"""
            SELECT trade_date, symbol, close_price, pct_chg
            FROM index_daily
            WHERE trade_date >= date('now', '-{lookback + 30} days')
            ORDER BY trade_date ASC
            """,
            conn,
        )

    if etf_df.empty or etf_df["shares_yi"].dropna().empty:
        return {
            "dates": [], "water_level": [], "total_shares_yi": [], "net_flow_yi": [],
            "indices": {}, "index_counts": {}, "signals": [], "empty": True,
        }

    share_piv = etf_df.pivot(index="trade_date", columns="code", values="shares_yi").sort_index().ffill().dropna(how="all")
    price_piv = etf_df.pivot(index="trade_date", columns="code", values="close_price").sort_index().ffill()

    dates = [str(d)[:10] for d in share_piv.index.tolist()]
    share_piv.index = dates
    price_piv.index = [str(d)[:10] for d in price_piv.index.tolist()]

    delta_shares = share_piv.diff().fillna(0.0)
    daily_flow_df = delta_shares * price_piv.reindex(dates).ffill().fillna(0.0)

    if focus_code != "ALL" and focus_code in share_piv.columns:
        total_shares = share_piv[focus_code].fillna(0.0)
        net_flow = daily_flow_df[focus_code].fillna(0.0)
        anchor = ETF_MAP[focus_code]["huijin_anchor_yi"]
        water_level = np.clip((total_shares / max(anchor * 1.25, 1.0)) * 100.0, 5.0, 95.0)
    else:
        total_shares = share_piv.sum(axis=1)
        net_flow = daily_flow_df.sum(axis=1)
        anchor_sum = sum(e["huijin_anchor_yi"] for e in ETF_POOL if e["code"] in share_piv.columns)
        water_level = np.clip((total_shares / max(anchor_sum * 1.28, 1.0)) * 100.0, 5.0, 96.0)

    roll_mean = net_flow.rolling(20, min_periods=5).mean()
    roll_std = net_flow.rolling(20, min_periods=5).std().replace(0, np.nan)
    z_scores = ((net_flow - roll_mean) / roll_std).fillna(0.0)
    breadth = (delta_shares > 0.05).sum(axis=1)

    signals = []
    for d in dates:
        z = float(z_scores.loc[d])
        flow = float(net_flow.loc[d])
        b = int(breadth.loc[d])
        if z >= ZSCORE_INFLOW_THRESH and flow >= 30.0 and (focus_code != "ALL" or b >= 4):
            signals.append({
                "date": d,
                "type": "inflow",
                "label": f"托举 +{round(flow, 1)}亿",
                "net_flow_yi": round(flow, 2),
                "z_score": round(z, 2),
                "breadth": b,
            })
        elif z <= ZSCORE_OUTFLOW_THRESH and flow <= -30.0:
            signals.append({
                "date": d,
                "type": "outflow",
                "label": f"赎回 {round(flow, 1)}亿",
                "net_flow_yi": round(flow, 2),
                "z_score": round(z, 2),
                "breadth": b,
            })

    # 若 SQLite 中有缺失指数且传入了内存兜底行，自动合并
    if fallback_rows:
        present_syms = set(idx_df["symbol"].astype(str).unique()) if not idx_df.empty else set()
        missing_syms = [s for s in INDEX_SYMBOLS if s not in present_syms]
        if missing_syms:
            extra_df = pd.DataFrame([r for r in fallback_rows if r.get("symbol") in missing_syms])
            if not extra_df.empty:
                idx_df = pd.concat([idx_df, extra_df], ignore_index=True)

    idx_series: dict[str, list[float | None]] = {}
    idx_counts: dict[str, int] = {}
    if not idx_df.empty:
        idx_df = idx_df.copy()
        idx_df["trade_date"] = idx_df["trade_date"].astype(str).str.slice(0, 10)
        idx_df["close_price"] = pd.to_numeric(idx_df["close_price"], errors="coerce")
        idx_df = idx_df[idx_df["close_price"].notna() & (idx_df["close_price"] > 0)]
        if not idx_df.empty:
            idx_piv = idx_df.pivot_table(
                index="trade_date",
                columns="symbol",
                values="close_price",
                aggfunc="last",
            ).sort_index()
            union_dates = sorted(set(idx_piv.index.tolist()) | set(dates))
            idx_aligned = idx_piv.reindex(union_dates).ffill().reindex(dates).bfill()
            for sym in INDEX_SYMBOLS:
                if sym in idx_aligned.columns and idx_aligned[sym].notna().any():
                    vals = [round(float(x), 2) if pd.notna(x) else None for x in idx_aligned[sym]]
                    idx_series[sym] = vals
                    idx_counts[sym] = sum(1 for v in vals if v is not None)

    return {
        "empty": False,
        "focus_code": focus_code,
        "dates": dates,
        "water_level": [round(float(x), 2) for x in water_level],
        "total_shares_yi": [round(float(x), 2) for x in total_shares],
        "net_flow_yi": [round(float(x), 2) for x in net_flow],
        "indices": idx_series,
        "index_counts": idx_counts,
        "signals": signals[-20:],
    }
