import json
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
KLINE_HOST = "web.ifzq.gtimg.cn"
TX_IFZQ_HOST = "ifzq.gtimg.cn"
SINA_CN_HOST = "quotes.sina.cn"
EM_KLINE_HOST = "push2his.eastmoney.com"
REFERER_HOST = "gu.qq.com"

# 内存兜底缓存：即便 SQLite 写入异常，也能保证主图实时绘制三大指数曲线
_INDEX_MEMORY_FALLBACK: list[dict] = []


def get_memory_index_rows() -> list[dict]:
    return list(_INDEX_MEMORY_FALLBACK)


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
            if c.lower() in str(col).lower():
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


def _fmt_iso_date(yyyymmdd: str) -> str:
    s = str(yyyymmdd).replace("-", "").strip()
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}"


def _fetch_index_from_sina(symbol: str, start_iso: str, end_iso: str) -> list[dict]:
    """主力源：直连新浪日K接口 (scale=240, 1023根)，本机实测高速稳定、无限流。"""
    url = f"{QUOTE_SCHEME}://{SINA_CN_HOST}/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
    params = {"symbol": symbol, "scale": "240", "ma": "no", "datalen": "1023"}
    headers = {"Referer": f"{QUOTE_SCHEME}://finance.sina.com.cn/", "User-Agent": "Mozilla/5.0"}
    with httpx.Client(timeout=8.0) as client:
        resp = client.get(url, params=params, headers=headers)
        resp.raise_for_status()
        text = resp.text.strip()
    if not text or text == "null":
        return []
    raw = json.loads(text)
    if not isinstance(raw, list) or not raw:
        return []
    rows = []
    prev_close = None
    for item in raw:
        d_str = str(item.get("day", "")).strip()[:10]
        close_px = _safe_float(item.get("close"))
        if len(d_str) != 10 or close_px <= 0:
            continue
        pct = round(((close_px - prev_close) / prev_close) * 100.0, 2) if prev_close else 0.0
        prev_close = close_px
        if start_iso <= d_str <= end_iso:
            rows.append({
                "trade_date": d_str,
                "symbol": symbol,
                "close_price": close_px,
                "pct_chg": pct,
            })
    return rows


def _fetch_index_from_tencent(symbol: str, start_iso: str, end_iso: str) -> list[dict]:
    """备用源：直连腾讯日K接口（修正单次 bar 数上限为 640，兼容双域名）。"""
    referer = f"{QUOTE_SCHEME}://{REFERER_HOST}/"
    headers = {"Referer": referer, "User-Agent": "Mozilla/5.0"}
    candidates = [
        f"{symbol},day,{start_iso},{end_iso},640",
        f"{symbol},day,,,640",
    ]
    for host in (KLINE_HOST, TX_IFZQ_HOST):
        url = f"{QUOTE_SCHEME}://{host}/appstock/app/fqkline/get"
        for param_str in candidates:
            try:
                with httpx.Client(timeout=8.0) as client:
                    resp = client.get(url, params={"param": param_str}, headers=headers)
                    resp.raise_for_status()
                    payload = resp.json()
                sym_obj = (payload.get("data") or {}).get(symbol) or {}
                bars = sym_obj.get("day") or sym_obj.get("qfqday") or []
                if not bars:
                    continue
                rows = []
                prev_close = None
                for bar in bars:
                    if not isinstance(bar, (list, tuple)) or len(bar) < 3:
                        continue
                    d_str = str(bar[0])[:10]
                    close_px = _safe_float(bar[2])
                    if close_px <= 0:
                        continue
                    pct = round(((close_px - prev_close) / prev_close) * 100.0, 2) if prev_close else 0.0
                    prev_close = close_px
                    if start_iso <= d_str <= end_iso:
                        rows.append({
                            "trade_date": d_str,
                            "symbol": symbol,
                            "close_price": close_px,
                            "pct_chg": pct,
                        })
                if rows:
                    return rows
            except Exception:
                continue
    return []


def _fetch_index_from_em_http(symbol: str, start_yyyymmdd: str, end_yyyymmdd: str) -> list[dict]:
    """备用源：直连东方财富 push2his 日K接口。"""
    market_num = "1" if symbol.startswith("sh") else "0"
    secid = f"{market_num}.{symbol[2:]}"
    url = f"{QUOTE_SCHEME}://{EM_KLINE_HOST}/api/qt/stock/kline/get"
    params = {
        "secid": secid,
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "klt": "101",
        "fqt": "0",
        "beg": start_yyyymmdd,
        "end": end_yyyymmdd,
    }
    headers = {"Referer": f"{QUOTE_SCHEME}://quote.eastmoney.com/", "User-Agent": "Mozilla/5.0"}
    with httpx.Client(timeout=8.0) as client:
        resp = client.get(url, params=params, headers=headers)
        resp.raise_for_status()
        payload = resp.json()
    klines = ((payload.get("data") or {}).get("klines")) or []
    rows = []
    prev_close = None
    for line in klines:
        parts = str(line).split(",")
        if len(parts) < 3:
            continue
        d_str = parts[0][:10]
        close_px = _safe_float(parts[2])
        if len(d_str) != 10 or close_px <= 0:
            continue
        pct = round(((close_px - prev_close) / prev_close) * 100.0, 2) if prev_close else 0.0
        prev_close = close_px
        rows.append({
            "trade_date": d_str,
            "symbol": symbol,
            "close_price": close_px,
            "pct_chg": pct,
        })
    return rows


def _extract_index_df(df: pd.DataFrame, symbol: str, start_iso: str, end_iso: str) -> list[dict]:
    if df is None or df.empty:
        return []
    date_col = _find_col(df, ["日期", "date"])
    close_col = _find_col(df, ["收盘", "close"])
    pct_col = _find_col(df, ["涨跌幅", "pct_chg"])
    if not date_col or not close_col:
        return []

    temp = df.copy()
    temp["_d"] = temp[date_col].astype(str).str.slice(0, 10)
    temp = temp.sort_values("_d")
    temp = temp[(temp["_d"] >= start_iso) & (temp["_d"] <= end_iso)]

    rows = []
    prev_close = None
    for _, r in temp.iterrows():
        close_px = _safe_float(r[close_col])
        if close_px <= 0:
            continue
        if pct_col and pd.notna(r[pct_col]):
            pct = _safe_float(r[pct_col])
        else:
            pct = round(((close_px - prev_close) / prev_close) * 100.0, 2) if prev_close else 0.0
        prev_close = close_px
        rows.append({
            "trade_date": r["_d"],
            "symbol": symbol,
            "close_price": close_px,
            "pct_chg": pct,
        })
    return rows


def sync_indices_daily_verbose(start_yyyymmdd: str, end_yyyymmdd: str) -> dict:
    """
    拉取沪深300、创业板指、科创50日线行情（多源容错 + 诊断输出 + 内存兜底）：
    1. 新浪直连日K (quotes.sina.cn scale=240, 主力)
    2. 腾讯直连日K (web.ifzq / ifzq, 640根)
    3. 东方财富直连日K (push2his.eastmoney.com)
    4. AKShare 新浪/腾讯/东财指数日线接口
    """
    global _INDEX_MEMORY_FALLBACK
    start_iso = _fmt_iso_date(start_yyyymmdd)
    end_iso = _fmt_iso_date(end_yyyymmdd)
    all_rows: list[dict] = []
    sources: dict[str, str] = {}
    errors: dict[str, str] = {}

    for idx in INDEX_POOL:
        sym = idx["symbol"]
        ak_code = idx.get("ak_code") or sym[2:]
        rows: list[dict] = []
        sym_errs: list[str] = []

        pipeline = [
            ("新浪直连日K", lambda s=sym: _fetch_index_from_sina(s, start_iso, end_iso)),
            ("腾讯直连日K", lambda s=sym: _fetch_index_from_tencent(s, start_iso, end_iso)),
            ("东财直连日K", lambda s=sym: _fetch_index_from_em_http(s, start_yyyymmdd, end_yyyymmdd)),
            ("AK新浪指数", lambda s=sym: _extract_index_df(ak.stock_zh_index_daily(symbol=s), s, start_iso, end_iso) if hasattr(ak, "stock_zh_index_daily") else []),
            ("AK腾讯指数", lambda s=sym: _extract_index_df(ak.stock_zh_index_daily_tx(symbol=s), s, start_iso, end_iso) if hasattr(ak, "stock_zh_index_daily_tx") else []),
            ("AK东财指数", lambda s=sym, a=ak_code: _extract_index_df(ak.index_zh_a_hist(symbol=a, period="daily", start_date=start_yyyymmdd, end_date=end_yyyymmdd), s, start_iso, end_iso) if hasattr(ak, "index_zh_a_hist") else []),
        ]

        for label, fn in pipeline:
            try:
                rows = fn()
                if rows:
                    sources[sym] = f"{label}({len(rows)}条)"
                    logger.info("指数 %s 通过 %s 拉取成功：%d 条", sym, label, len(rows))
                    break
                sym_errs.append(f"{label}:空")
            except Exception as exc:
                sym_errs.append(f"{label}:{type(exc).__name__}({exc})")
                logger.warning("指数 %s %s 失败: %s", sym, label, exc)

        if not rows:
            errors[sym] = " | ".join(sym_errs)
        all_rows.extend(rows)
        time.sleep(0.1)

    if all_rows:
        _INDEX_MEMORY_FALLBACK = list(all_rows)

    written = 0
    db_error = ""
    if all_rows:
        try:
            written = upsert_index_rows(all_rows)
        except Exception as exc:
            db_error = f"{type(exc).__name__}: {exc}"
            logger.exception("index_daily 写入 SQLite 失败（已启用内存兜底绘制）: %s", exc)

    return {
        "written": written,
        "fetched_rows": len(all_rows),
        "sources": sources,
        "errors": errors,
        "db_error": db_error,
        "range": f"{start_iso}~{end_iso}",
    }


def sync_indices_daily(start_yyyymmdd: str, end_yyyymmdd: str) -> int:
    return int(sync_indices_daily_verbose(start_yyyymmdd, end_yyyymmdd)["written"])


def run_daily_after_hours_sync(lookback_days: int = 7) -> dict:
    """盘后增量同步任务：补齐近 N 天 ETF 份额、ETF 日线成交额与三大指数收盘价。"""
    now = datetime.now(ZoneInfo(TZ_NAME))
    start_dt = now - timedelta(days=lookback_days)
    start_str = start_dt.strftime("%Y%m%d")
    end_str = now.strftime("%Y%m%d")

    kline_cnt = sync_etf_klines(start_str, end_str)
    idx_res = sync_indices_daily_verbose(start_str, end_str)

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
        "index_rows": idx_res["written"],
        "index_sources": idx_res["sources"],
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
    idx_res = sync_indices_daily_verbose(start_str, end_str)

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
        "index_rows": idx_res["written"],
        "index_sources": idx_res["sources"],
        "share_rows": share_cnt,
        "synced_at": now.strftime("%Y-%m-%d %H:%M:%S"),
    }
