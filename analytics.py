from datetime import datetime, time as dt_time, timedelta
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
DAILY_SOURCE_TAGS = {"sse_daily", "szse_daily", "tushare_daily", "szse_snapshot", "legacy_unknown"}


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


def _load_source_df(since_iso: str) -> pd.DataFrame:
    """安全读取 etf_share_source 元数据侧表；表不存在时返回空表。"""
    try:
        with get_conn() as conn:
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='etf_share_source'"
            ).fetchone()
            if not exists:
                return pd.DataFrame(columns=["trade_date", "code", "source"])
            return pd.read_sql_query(
                "SELECT trade_date, code, source FROM etf_share_source WHERE trade_date >= ?",
                conn,
                params=(since_iso,),
            )
    except Exception:
        return pd.DataFrame(columns=["trade_date", "code", "source"])


def _compute_code_dq(
    code: str,
    meta: dict,
    ref_dates: list[str],
    share_dates: list[str],
    source_map: dict[str, str],
    kline_count: int,
) -> dict:
    """计算单只 ETF 的数据完整性与来源评级。"""
    total_days = len(ref_dates)
    ref_start = ref_dates[0] if ref_dates else ""
    ref_end = ref_dates[-1] if ref_dates else ""
    ref_span = (
        (datetime.strptime(ref_end, "%Y-%m-%d") - datetime.strptime(ref_start, "%Y-%m-%d")).days
        if (ref_start and ref_end) else 0
    )

    s_dates = sorted(set(share_dates))
    share_cnt = len(s_dates)
    q_cnt = sum(1 for d in s_dates if source_map.get(d) == "em_quarterly_anchor")
    daily_dates = [d for d in s_dates if source_map.get(d, "legacy_unknown") in DAILY_SOURCE_TAGS]
    daily_cnt = len(daily_dates)

    if share_cnt == 0:
        return {
            "code": code,
            "name": meta["name"],
            "market": meta["market"],
            "status": "MISSING",
            "label": "同步中",
            "share_days": 0,
            "daily_days": 0,
            "quarterly_anchors": 0,
            "kline_days": kline_count,
            "total_trading_days": total_days,
            "first_date": "",
            "last_date": "",
            "max_gap_days": 0,
            "span_ratio_pct": 0.0,
            "include_in_all_daily": False,
        }

    first_d, last_d = s_dates[0], s_dates[-1]
    span_days = (datetime.strptime(last_d, "%Y-%m-%d") - datetime.strptime(first_d, "%Y-%m-%d")).days
    span_ratio = round(min(100.0, (span_days / max(ref_span, 1)) * 100.0), 1) if ref_span > 0 else 100.0

    max_gap = 0
    for i in range(1, len(s_dates)):
        gap = (datetime.strptime(s_dates[i], "%Y-%m-%d") - datetime.strptime(s_dates[i - 1], "%Y-%m-%d")).days
        if gap > max_gap:
            max_gap = gap

    daily_span = (
        (datetime.strptime(daily_dates[-1], "%Y-%m-%d") - datetime.strptime(daily_dates[0], "%Y-%m-%d")).days
        if len(daily_dates) >= 2 else 0
    )
    daily_span_ratio = (daily_span / max(ref_span, 1)) if ref_span > 0 else 1.0

    if daily_cnt >= 15 and daily_span_ratio >= 0.65:
        if max_gap <= 20:
            status, label = "COMPLETE", f"日频完整 ({daily_cnt}日)"
        else:
            status, label = "PARTIAL", f"日频 ({daily_cnt}日)"
        include_all = True
    elif q_cnt >= 2:
        status, label = "QUARTERLY_PLUS_DAILY", f"季报{q_cnt}期+快照{daily_cnt}日"
        include_all = False
    elif daily_cnt >= 1:
        status, label = "SNAPSHOT_ONLY", f"已留存{daily_cnt}日快照"
        include_all = False
    else:
        status, label = "MISSING", "同步中"
        include_all = False

    return {
        "code": code,
        "name": meta["name"],
        "market": meta["market"],
        "status": status,
        "label": label,
        "share_days": share_cnt,
        "daily_days": daily_cnt,
        "quarterly_anchors": q_cnt,
        "kline_days": kline_count,
        "total_trading_days": total_days,
        "first_date": first_d,
        "last_date": last_d,
        "max_gap_days": max_gap,
        "span_ratio_pct": span_ratio,
        "include_in_all_daily": include_all,
    }


def audit_data_quality(range_key: str = "2y") -> dict:
    """体检 9 只 ETF 的份额完整度、K 线完整度与数据源构成。"""
    days_map = {"6m": 185, "1y": 366, "2y": 732, "all": 3650}
    lookback = days_map.get(range_key, 732)
    since_iso = (datetime.now(ZoneInfo(TZ_NAME)) - timedelta(days=lookback)).strftime("%Y-%m-%d")

    with get_conn() as conn:
        etf_df = pd.read_sql_query(
            """
            SELECT trade_date, code, shares_yi, close_price
            FROM etf_daily
            WHERE trade_date >= ?
            ORDER BY trade_date ASC
            """,
            conn,
            params=(since_iso,),
        )
        idx_dates_df = pd.read_sql_query(
            """
            SELECT DISTINCT trade_date
            FROM index_daily
            WHERE trade_date >= ?
            ORDER BY trade_date ASC
            """,
            conn,
            params=(since_iso,),
        )

    src_df = _load_source_df(since_iso)
    src_by_code: dict[str, dict[str, str]] = {}
    if not src_df.empty:
        for _, r in src_df.iterrows():
            c = str(r["code"]).zfill(6)
            d = str(r["trade_date"])[:10]
            src_by_code.setdefault(c, {})[d] = str(r["source"])

    if not idx_dates_df.empty:
        ref_dates = [str(d)[:10] for d in idx_dates_df["trade_date"].tolist()]
    elif not etf_df.empty:
        ref_dates = sorted({str(d)[:10] for d in etf_df["trade_date"].tolist()})
    else:
        ref_dates = []

    items = []
    for meta in ETF_POOL:
        code = meta["code"]
        sub = etf_df[etf_df["code"].astype(str).str.zfill(6) == code] if not etf_df.empty else pd.DataFrame()
        share_dates = (
            [str(d)[:10] for d in sub.loc[sub["shares_yi"].notna() & (sub["shares_yi"] > 0), "trade_date"].tolist()]
            if not sub.empty else []
        )
        kline_cnt = int((sub["close_price"].notna() & (sub["close_price"] > 0)).sum()) if not sub.empty else 0
        items.append(_compute_code_dq(code, meta, ref_dates, share_dates, src_by_code.get(code, {}), kline_cnt))

    complete_cnt = sum(1 for x in items if x["status"] == "COMPLETE")
    included_cnt = sum(1 for x in items if x["include_in_all_daily"])
    return {
        "range_key": range_key,
        "total_etfs": len(items),
        "complete_daily_etfs": complete_cnt,
        "included_in_all_count": included_cnt,
        "trading_days_in_range": len(ref_dates),
        "items": items,
    }


def build_intraday_analysis(snapshot: dict) -> dict:
    """结合 SQLite 20日均额基准与份额完整度体检，生成盘中实时雷达数据。"""
    now = datetime.now(ZoneInfo(TZ_NAME))
    progress, is_trading, is_tail = _trading_progress_ratio(now)
    avg_20d = get_avg_amount_20d()
    latest_shares = get_latest_shares_map()
    dq_report = audit_data_quality("2y")
    dq_map = {x["code"]: x for x in dq_report["items"]}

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

        dq = dq_map.get(code, {})
        total_live_amt += amt_yi
        total_projected_amt += projected_yi
        total_avg_20d += avg_amt

        etf_items.append({
            "code": code,
            "name": meta["name"],
            "group": meta["group"],
            "market": meta["market"],
            "price": q.get("price", 0.0),
            "pct_chg": q.get("pct_chg", 0.0),
            "amount_yi": amt_yi,
            "projected_amount_yi": projected_yi,
            "avg_20d_amount_yi": avg_amt,
            "surge_ratio": surge_ratio,
            "is_surge": is_surge,
            "latest_shares_yi": last_share,
            "est_huijin_pct": est_ratio,
            "dq_status": dq.get("status", "UNKNOWN"),
            "dq_label": dq.get("label", "--"),
            "dq_first_date": dq.get("first_date", ""),
            "dq_last_date": dq.get("last_date", ""),
            "include_in_all_daily": dq.get("include_in_all_daily", True),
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
        "dq_summary": {
            "complete_daily_etfs": dq_report["complete_daily_etfs"],
            "included_in_all_count": dq_report["included_in_all_count"],
            "total_etfs": dq_report["total_etfs"],
        },
        "indices": list(snapshot["indices"].values()),
        "etfs": etf_items,
    }


def _safe_diff_series(raw_col: pd.Series, max_gap_days: int = 16, source_map: dict[str, str] | None = None) -> tuple[pd.Series, int]:
    """严格只在相邻两个真实日频观测点之间计算份额变化，跳过缺口与季报跨期跳变。"""
    valid = raw_col.dropna()
    out = pd.Series(0.0, index=raw_col.index, dtype=float)
    suppressed = 0
    if len(valid) < 2:
        return out, suppressed

    v_dates = valid.index.tolist()
    v_vals = valid.values
    for i in range(1, len(v_dates)):
        d_prev, d_cur = str(v_dates[i - 1])[:10], str(v_dates[i])[:10]
        gap = (datetime.strptime(d_cur, "%Y-%m-%d") - datetime.strptime(d_prev, "%Y-%m-%d")).days
        prev_src = source_map.get(d_prev, "legacy_unknown") if source_map else "legacy_unknown"
        cur_src = source_map.get(d_cur, "legacy_unknown") if source_map else "legacy_unknown"
        is_quarterly_jump = (prev_src == "em_quarterly_anchor" or cur_src == "em_quarterly_anchor")
        if gap > max_gap_days or is_quarterly_jump:
            suppressed += 1
            out.loc[d_cur] = 0.0
        else:
            out.loc[d_cur] = float(v_vals[i] - v_vals[i - 1])
    return out, suppressed


def build_history_payload(
    range_key: str = "2y",
    focus_code: str = "ALL",
    fallback_rows: list[dict] | None = None,
) -> dict:
    """
    严格按选定日期区间 (6m / 1y / 2y / all) 构建无伪造阶跃的历史走势：
    - 使用 Asia/Shanghai 时区严格计算 cutoff_iso，并同步切片主图、净申赎、三大指数与拐点标注
    - 单只 ETF 保留真实 null 断点（绝不补 0 或压至 5% 地板）
    - 综合视图自动按完整日频标的聚合，杜绝深交所快照突然介入拉偏曲线
    """
    days_map = {"6m": 185, "1y": 366, "2y": 732, "all": 3650}
    lookback = days_map.get(range_key, 732)
    now = datetime.now(ZoneInfo(TZ_NAME))
    cutoff_iso = (now - timedelta(days=lookback)).strftime("%Y-%m-%d")
    etf_query_since = (now - timedelta(days=lookback + 120)).strftime("%Y-%m-%d")
    idx_query_since = (now - timedelta(days=lookback + 45)).strftime("%Y-%m-%d")

    with get_conn() as conn:
        etf_df = pd.read_sql_query(
            """
            SELECT trade_date, code, shares_yi, close_price, amount_yi
            FROM etf_daily
            WHERE trade_date >= ?
            ORDER BY trade_date ASC
            """,
            conn,
            params=(etf_query_since,),
        )
        idx_df = pd.read_sql_query(
            """
            SELECT trade_date, symbol, close_price, pct_chg
            FROM index_daily
            WHERE trade_date >= ?
            ORDER BY trade_date ASC
            """,
            conn,
            params=(idx_query_since,),
        )

    if etf_df.empty or etf_df["shares_yi"].dropna().empty:
        return {
            "dates": [], "water_level": [], "total_shares_yi": [], "net_flow_yi": [],
            "indices": {}, "index_counts": {}, "signals": [], "empty": True,
            "range_key": range_key, "focus_code": focus_code,
        }

    etf_df = etf_df.copy()
    etf_df["trade_date"] = etf_df["trade_date"].astype(str).str.slice(0, 10)
    etf_df["code"] = etf_df["code"].astype(str).str.zfill(6)
    etf_df["shares_yi"] = pd.to_numeric(etf_df["shares_yi"], errors="coerce")
    etf_df.loc[(etf_df["shares_yi"] <= 0) | (etf_df["shares_yi"] > 4000), "shares_yi"] = np.nan

    src_df = _load_source_df(etf_query_since)
    src_by_code: dict[str, dict[str, str]] = {}
    if not src_df.empty:
        for _, r in src_df.iterrows():
            src_by_code.setdefault(str(r["code"]).zfill(6), {})[str(r["trade_date"])[:10]] = str(r["source"])

    raw_share_piv = etf_df.pivot_table(index="trade_date", columns="code", values="shares_yi", aggfunc="last").sort_index()
    price_piv = etf_df.pivot_table(index="trade_date", columns="code", values="close_price", aggfunc="last").sort_index().ffill()

    # 结合份额日期与有效收盘价交易日，确保区间内交易日历连续完整
    all_trading_dates = sorted(set(raw_share_piv.index.tolist()) | set(price_piv.index.tolist()))
    last_share_date = raw_share_piv.index.max() if not raw_share_piv.empty else ""
    in_range_dates = [
        d for d in all_trading_dates
        if d >= cutoff_iso and (not last_share_date or d <= last_share_date)
    ]
    if not in_range_dates:
        return {
            "dates": [], "water_level": [], "total_shares_yi": [], "net_flow_yi": [],
            "indices": {}, "index_counts": {}, "signals": [], "empty": True,
            "range_key": range_key, "focus_code": focus_code,
        }

    # 为每只 ETF 做区间内完整性评级
    dq_map: dict[str, dict] = {}
    for meta in ETF_POOL:
        c = meta["code"]
        s_dates = (
            raw_share_piv[c].dropna().loc[lambda s: s.index >= cutoff_iso].index.tolist()
            if c in raw_share_piv.columns else []
        )
        k_cnt = int(price_piv[c].dropna().loc[lambda s: s.index >= cutoff_iso].shape[0]) if c in price_piv.columns else 0
        dq_map[c] = _compute_code_dq(c, meta, in_range_dates, s_dates, src_by_code.get(c, {}), k_cnt)

    # 先按全量交易日展开再 ffill（绝不把缺失头部填成 0），最后精确切片回选中区间
    ffill_share_piv = raw_share_piv.reindex(all_trading_dates).ffill().reindex(in_range_dates)
    price_in_range = price_piv.reindex(all_trading_dates).ffill().reindex(in_range_dates)

    dates = in_range_dates
    included_codes: list[str] = []
    excluded_codes: list[dict] = []
    flow_suppressed_cnt = 0
    wl_capped = False
    anchor_used = 0.0
    focus_dq = None

    if focus_code != "ALL" and focus_code in ETF_MAP:
        focus_dq = dq_map.get(focus_code)
        if focus_code in ffill_share_piv.columns and ffill_share_piv[focus_code].notna().any():
            included_codes = [focus_code]
            total_shares = ffill_share_piv[focus_code]
            raw_full_col = raw_share_piv[focus_code]
            delta_full, flow_suppressed_cnt = _safe_diff_series(
                raw_full_col, max_gap_days=16, source_map=src_by_code.get(focus_code, {})
            )
            delta_col = delta_full.reindex(dates).fillna(0.0)
            px_col = price_in_range[focus_code].fillna(0.0) if focus_code in price_in_range.columns else 0.0
            net_flow = (delta_col * px_col).fillna(0.0)
            anchor_used = float(ETF_MAP[focus_code]["huijin_anchor_yi"])
            raw_wl = (total_shares / max(anchor_used * 1.25, 1.0)) * 100.0
            wl_capped = bool((raw_wl.dropna() > 99.5).any())
            water_level = raw_wl.clip(lower=0.0, upper=100.0)
            breadth = (delta_col > 0.05).astype(int)
        else:
            total_shares = pd.Series(np.nan, index=dates)
            net_flow = pd.Series(0.0, index=dates)
            water_level = pd.Series(np.nan, index=dates)
            breadth = pd.Series(0, index=dates)
    else:
        for meta in ETF_POOL:
            c = meta["code"]
            dq = dq_map[c]
            if dq["include_in_all_daily"] and c in ffill_share_piv.columns:
                included_codes.append(c)
            else:
                excluded_codes.append({
                    "code": c,
                    "name": meta["name"],
                    "status": dq["status"],
                    "label": dq["label"],
                })
        if not included_codes:
            included_codes = [c for c in ffill_share_piv.columns if ffill_share_piv[c].notna().any()]

        sub_shares = ffill_share_piv[included_codes]
        flow_df = pd.DataFrame(0.0, index=dates, columns=included_codes)
        delta_df = pd.DataFrame(0.0, index=dates, columns=included_codes)
        for c in included_codes:
            d_full, sup = _safe_diff_series(
                raw_share_piv[c], max_gap_days=16, source_map=src_by_code.get(c, {})
            )
            flow_suppressed_cnt += sup
            d_col = d_full.reindex(dates).fillna(0.0)
            delta_df[c] = d_col
            px = price_in_range[c].fillna(0.0) if c in price_in_range.columns else 0.0
            flow_df[c] = d_col * px

        total_shares = sub_shares.sum(axis=1, min_count=len(included_codes))
        if total_shares.dropna().empty:
            total_shares = sub_shares.sum(axis=1, min_count=1)
        net_flow = flow_df.sum(axis=1)
        anchor_used = sum(float(ETF_MAP[c]["huijin_anchor_yi"]) for c in included_codes if c in ETF_MAP)
        raw_wl = (total_shares / max(anchor_used * 1.28, 1.0)) * 100.0
        wl_capped = bool((raw_wl.dropna() > 99.5).any())
        water_level = raw_wl.clip(lower=0.0, upper=100.0)
        breadth = (delta_df > 0.05).sum(axis=1)

    roll_mean = net_flow.rolling(20, min_periods=5).mean()
    roll_std = net_flow.rolling(20, min_periods=5).std().replace(0, np.nan)
    z_scores = ((net_flow - roll_mean) / roll_std).fillna(0.0)
    breadth_total = max(len(included_codes), 1)
    min_breadth_for_all = max(2, int(round(breadth_total * 0.45)))

    signals = []
    for d in dates:
        z = float(z_scores.loc[d])
        flow = float(net_flow.loc[d])
        b = int(breadth.loc[d])
        if z >= ZSCORE_INFLOW_THRESH and flow >= 30.0 and (focus_code != "ALL" or b >= min_breadth_for_all):
            signals.append({
                "date": d,
                "type": "inflow",
                "label": f"托举 +{round(flow, 1)}亿",
                "net_flow_yi": round(flow, 2),
                "z_score": round(z, 2),
                "breadth": b,
                "breadth_total": breadth_total,
            })
        elif z <= ZSCORE_OUTFLOW_THRESH and flow <= -30.0:
            signals.append({
                "date": d,
                "type": "outflow",
                "label": f"赎回 {round(flow, 1)}亿",
                "net_flow_yi": round(flow, 2),
                "z_score": round(z, 2),
                "breadth": b,
                "breadth_total": breadth_total,
            })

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
                index="trade_date", columns="symbol", values="close_price", aggfunc="last",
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
        "range_key": range_key,
        "focus_code": focus_code,
        "dates": dates,
        "water_level": [round(float(x), 2) if pd.notna(x) else None for x in water_level],
        "total_shares_yi": [round(float(x), 2) if pd.notna(x) else None for x in total_shares],
        "net_flow_yi": [round(float(x), 2) for x in net_flow],
        "indices": idx_series,
        "index_counts": idx_counts,
        "signals": signals[-20:],
        "included_codes": included_codes,
        "excluded_codes": excluded_codes,
        "breadth_total": breadth_total,
        "focus_dq": focus_dq,
        "wl_capped": wl_capped,
        "anchor_yi_used": round(anchor_used, 2),
        "flow_suppressed_cnt": flow_suppressed_cnt,
    }
