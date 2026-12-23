import logging
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import akshare as ak
import httpx
import pandas as pd

from config import ETF_POOL, INDEX_POOL, TZ_NAME
from database import upsert_etf_rows, upsert_index_rows

logger = logging.getLogger("fetcher")

QUOTE_SCHEME = "https"
QUOTE_HOST = "qt.gtimg.cn"
REFERER_HOST = "gu.qq.com"


def _safe_float(val, default=0.0):
    try:
        if val is None or val == "" or pd.isna(val):
            return default
        return float(str(val).replace(",", "").strip())
    except Exception:
        return default


def _normalize_shares_to_yi(raw_val: float) -> float:
    """
    AKShare 1.20+ 已将部分接口统一为“份”，旧版或部分接口为“万份”。
    核心宽基ETF份额量级通常在 20亿~1500亿份之间，按量级自适应归一化为“亿份”。
    """
    if raw_val <= 0:
        return 0.0
    if raw_val > 1e8:      # 单位为“份”
        return round(raw_val / 1e8, 4)
    if raw_val > 1e4:      # 单位为“万份”
        return round(raw_val / 1e4, 4)
    return round(raw_val, 4)


async def fetch_intraday_snapshot() -> dict:
    """
    异步直连腾讯行情接口获取 9 只 ETF + 3 大指数盘中实时快照。
    字段规范：f[1]=名称, f[3]=现价, f[4]=昨收, f[31]=涨跌额, f[32]=涨跌幅%, f[37]=成交额(万元), f[49]=量比
    """
    etf_keys = [f"{e['market']}{e['code']}" for e in ETF_POOL]
    idx_keys = [i["symbol"] for i in INDEX_POOL]
    query_str = ",".join(etf_keys + idx_keys)
    url = f"{QUOTE_SCHEME}://{QUOTE_HOST}/q={query_str}"
    referer = f"{QUOTE_SCHEME}://{REFERER_HOST}/"

    async with httpx.AsyncClient(timeout=6.0) as client:
        resp = await client.get(url, headers={"Referer": referer})
        resp.raise_for_status()
        text = resp.content.decode("gbk", errors="ignore")

    etfs, indices = {}, {}
    for line in text.strip().split(";"):
        if "=" not in line:
            continue
        left, right = line.split("=", 1)
        key = left.replace("v_", "").strip()
        fields = right.strip().strip('"').split("~")
        if len(fields) < 40:
            continue

        item = {
            "symbol": key,
            "code": fields[2],
            "name": fields[1],
            "price": _safe_float(fields[3]),
            "prev_close": _safe_float(fields[4]),
            "chg": _safe_float(fields[31]),
            "pct_chg": _safe_float(fields[32]),
            "amount_yi": round(_safe_float(fields[37]) / 10000.0, 3),  # 万元 -> 亿元
            "vol_ratio_raw": _safe_float(fields[49], default=None) if len(fields) > 49 else None,
            "quote_time": fields[30] if len(fields) > 30 else "",
        }
        if key in idx_keys:
            indices[key] = item
        else:
            etfs[item["code"]] = item

    return {
        "fetched_at": datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M:%S"),
        "etfs": etfs,
        "indices": indices,
    }


def _find_col(df: pd.DataFrame, candidates: list[str]) -> str | None:
    for c in candidates:
        for col in df.columns:
            if c in str(col):
                return col
    return None


def sync_sse_shares_for_date(trade_date_yyyymmdd: str) -> list[dict]:
    """拉取指定日期上交所全部ETF份额，并过滤出监控池中的上交所ETF。"""
    sse_codes = {e["code"] for e in ETF_POOL if e["market"] == "sh"}
    rows = []
    try:
        df = ak.fund_etf_scale_sse(date=trade_date_yyyymmdd)
        if df is None or df.empty:
            return []
        code_col = _find_col(df, ["基金代码", "证券代码", "代码", "FUNDID"])
        share_col = _find_col(df, ["基金份额", "总份额", "份额"])
        if not code_col or not share_col:
            return []
        date_fmt = f"{trade_date_yyyymmdd[:4]}-{trade_date_yyyymmdd[4:6]}-{trade_date_yyyymmdd[6:]}"
        df[code_col] = df[code_col].astype(str).str.zfill(6)
        sub = df[df[code_col].isin(sse_codes)]
        for _, r in sub.iterrows():
            rows.append({
                "trade_date": date_fmt,
                "code": r[code_col],
                "shares_yi": _normalize_shares_to_yi(_safe_float(r[share_col])),
            })
    except Exception as exc:
        logger.warning("SSE份额拉取失败 (%s): %s", trade_date_yyyymmdd, exc)
    return rows


def sync_szse_shares_range(start_yyyymmdd: str, end_yyyymmdd: str) -> list[dict]:
    """拉取深交所ETF份额历史区间（兼容 fund_scale_daily_szse 与当日快照降级）。"""
    sz_codes = {e["code"] for e in ETF_POOL if e["market"] == "sz"}
    rows = []
    if hasattr(ak, "fund_scale_daily_szse"):
        try:
            df = ak.fund_scale_daily_szse(start_date=start_yyyymmdd, end_date=end_yyyymmdd)
            if df is not None and not df.empty:
                code_col = _find_col(df, ["基金代码", "证券代码", "代码"])
                date_col = _find_col(df, ["日期", "交易日期"])
                share_col = _find_col(df, ["基金份额", "总份额", "份额", "规模"])
                if code_col and share_col:
                    df[code_col] = df[code_col].astype(str).str.zfill(6)
                    sub = df[df[code_col].isin(sz_codes)]
                    for _, r in sub.iterrows():
                        d_str = str(r[date_col])[:10] if date_col else f"{end_yyyymmdd[:4]}-{end_yyyymmdd[4:6]}-{end_yyyymmdd[6:]}"
                        if len(d_str) == 8 and "-" not in d_str:
                            d_str = f"{d_str[:4]}-{d_str[4:6]}-{d_str[6:]}"
                        rows.append({
                            "trade_date": d_str,
                            "code": r[code_col],
                            "shares_yi": _normalize_shares_to_yi(_safe_float(r[share_col])),
                        })
                    if rows:
                        return rows
        except Exception as exc:
            logger.warning("SZSE历史份额接口异常，降级为当日快照: %s", exc)

    if hasattr(ak, "fund_etf_scale_szse"):
        try:
            df = ak.fund_etf_scale_szse()
            if df is not None and not df.empty:
                code_col = _find_col(df, ["基金代码", "证券代码", "代码"])
                share_col = _find_col(df, ["基金份额", "总份额", "份额"])
                date_col = _find_col(df, ["日期", "统计日期"])
                fallback_date = f"{end_yyyymmdd[:4]}-{end_yyyymmdd[4:6]}-{end_yyyymmdd[6:]}"
                if code_col and share_col:
                    df[code_col] = df[code_col].astype(str).str.zfill(6)
                    for _, r in df[df[code_col].isin(sz_codes)].iterrows():
                        d_str = str(r[date_col])[:10] if date_col and pd.notna(r[date_col]) else fallback_date
                        rows.append({
                            "trade_date": d_str,
                            "code": r[code_col],
                            "shares_yi": _normalize_shares_to_yi(_safe_float(r[share_col])),
                        })
        except Exception as exc:
            logger.warning("SZSE当日份额快照失败: %s", exc)
    return rows


def sync_etf_klines(start_yyyymmdd: str, end_yyyymmdd: str) -> int:
    """拉取 9 只 ETF 的收盘价与日成交额（用于 20 日均额基准及净申赎金额折算）。"""
    all_rows = []
    for e in ETF_POOL:
        try:
            df = ak.fund_etf_hist_em(
                symbol=e["code"],
                period="daily",
                start_date=start_yyyymmdd,
                end_date=end_yyyymmdd,
                adjust="",
            )
            if df is None or df.empty:
                continue
            for _, r in df.iterrows():
                all_rows.append({
                    "trade_date": str(r["日期"])[:10],
                    "code": e["code"],
                    "close_price": _safe_float(r["收盘"]),
                    "amount_yi": round(_safe_float(r["成交额"]) / 1e8, 4),
                })
            time.sleep(0.25)
        except Exception as exc:
            logger.warning("ETF日线拉取失败 %s: %s", e["code"], exc)
    return upsert_etf_rows(all_rows)


def sync_indices_daily(start_yyyymmdd: str, end_yyyymmdd: str) -> int:
    """拉取沪深300、创业板指、科创50日线行情。"""
    all_rows = []
    for idx in INDEX_POOL:
        try:
            df = ak.index_zh_a_hist(
                symbol=idx["ak_code"],
                period="daily",
                start_date=start_yyyymmdd,
                end_date=end_yyyymmdd,
            )
            if df is None or df.empty:
                continue
            for _, r in df.iterrows():
                all_rows.append({
                    "trade_date": str(r["日期"])[:10],
                    "symbol": idx["symbol"],
                    "close_price": _safe_float(r["收盘"]),
                    "pct_chg": _safe_float(r["涨跌幅"]),
                })
            time.sleep(0.25)
        except Exception as exc:
            logger.warning("指数日线拉取失败 %s: %s", idx["symbol"], exc)
    return upsert_index_rows(all_rows)


def run_daily_after_hours_sync(lookback_days: int = 7) -> dict:
    """盘后增量同步任务：补齐近 N 天 ETF 份额、ETF 日线成交额与三大指数收盘价。"""
    now = datetime.now(ZoneInfo(TZ_NAME))
    start_dt = now - timedelta(days=lookback_days)
    start_str = start_dt.strftime("%Y%m%d")
    end_str = now.strftime("%Y%m%d")

    kline_cnt = sync_etf_klines(start_str, end_str)
    idx_cnt = sync_indices_daily(start_str, end_str)

    sse_rows = []
    cur = start_dt
    while cur <= now:
        if cur.weekday() < 5:
            sse_rows.extend(sync_sse_shares_for_date(cur.strftime("%Y%m%d")))
            time.sleep(0.35)
        cur += timedelta(days=1)

    sz_rows = sync_szse_shares_range(start_str, end_str)
    share_cnt = upsert_etf_rows(sse_rows + sz_rows)

    return {
        "status": "ok",
        "range": f"{start_str}~{end_str}",
        "kline_rows": kline_cnt,
        "index_rows": idx_cnt,
        "share_rows": share_cnt,
        "synced_at": now.strftime("%Y-%m-%d %H:%M:%S"),
    }


def run_historical_backfill(days: int = 730, sample_weekly_before_days: int = 120) -> dict:
    """
    冷启动 2 年历史回填：
    - 全部日线 K 线与三大指数全量日频回填
    - 近 120 天上交所份额逐日回填；更早区间按每周五采样回填（防止上交所限频）
    """
    now = datetime.now(ZoneInfo(TZ_NAME))
    start_dt = now - timedelta(days=days)
    start_str, end_str = start_dt.strftime("%Y%m%d"), now.strftime("%Y%m%d")

    kline_cnt = sync_etf_klines(start_str, end_str)
    idx_cnt = sync_indices_daily(start_str, end_str)

    sse_rows = []
    cutoff = now - timedelta(days=sample_weekly_before_days)
    cur = start_dt
    while cur <= now:
        is_weekday = cur.weekday() < 5
        should_fetch = is_weekday and (cur >= cutoff or cur.weekday() == 4)
        if should_fetch:
            sse_rows.extend(sync_sse_shares_for_date(cur.strftime("%Y%m%d")))
            time.sleep(0.45)
        cur += timedelta(days=1)

    sz_rows = sync_szse_shares_range(start_str, end_str)
    share_cnt = upsert_etf_rows(sse_rows + sz_rows)

    return {
        "status": "backfill_complete",
        "kline_rows": kline_cnt,
        "index_rows": idx_cnt,
        "share_rows": share_cnt,
        "synced_at": now.strftime("%Y-%m-%d %H:%M:%S"),
    }
