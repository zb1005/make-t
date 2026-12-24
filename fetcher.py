import html
import json
import logging
import os
import re
import time
from datetime import datetime, timedelta
from typing import Callable
from zoneinfo import ZoneInfo

import akshare as ak
import httpx
import pandas as pd

from config import ETF_POOL, INDEX_POOL, TZ_NAME
from database import get_conn, upsert_etf_rows, upsert_index_rows

logger = logging.getLogger("fetcher")

QUOTE_SCHEME = "https"
QUOTE_HOST = "qt.gtimg.cn"
KLINE_HOST = "web.ifzq.gtimg.cn"
TX_IFZQ_HOST = "ifzq.gtimg.cn"
SINA_CN_HOST = "quotes.sina.cn"
EM_KLINE_HOST = "push2his.eastmoney.com"
EM_F10_HOST = "fundf10.eastmoney.com"
TUSHARE_API_URL = "https://api.tushare.pro"
REFERER_HOST = "gu.qq.com"

# 内存兜底缓存：即便 SQLite 写入异常，也能保证主图实时绘制三大指数曲线
_INDEX_MEMORY_FALLBACK: list[dict] = []

# 数据源优先级（高优先级真实日频不会被低优先级季报锚点覆盖）
SOURCE_PRIORITY = {
    "tushare_daily": 4,
    "sse_daily": 4,
    "szse_daily": 4,
    "szse_snapshot": 3,
    "legacy_unknown": 2,
    "em_quarterly_anchor": 1,
}

MIN_VALID_SHARES_YI = 0.05
MAX_VALID_SHARES_YI = 4000.0

# 同日内已知交易所返回空数据的日期缓存（避免反复无意义请求）
_SSE_EMPTY_DATE_CACHE: dict[str, float] = {}


def get_memory_index_rows() -> list[dict]:
    return list(_INDEX_MEMORY_FALLBACK)


def _safe_float(val, default=0.0):
    try:
        if val is None or val == "" or pd.isna(val):
            return default
        s = str(val).replace(",", "").replace(" ", "").strip()
        if s in ("--", "-", "null", "None"):
            return default
        return float(s)
    except Exception:
        return default


def _ensure_source_table() -> None:
    """启用 SQLite WAL 模式并创建份额来源元数据侧表，确保历史与增量数据安全留存。"""
    with get_conn() as conn:
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
        except Exception:
            pass
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS etf_share_source (
                trade_date TEXT NOT NULL,
                code TEXT NOT NULL,
                source TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (trade_date, code)
            )
            """
        )
        conn.commit()


def _latest_expected_market_date(now: datetime, after_hour: int = 15, after_minute: int = 10) -> str:
    """估算当前应已落地的最新 A 股收盘交易日（粗略按工作日回退，用于判断是否需要增量拉取）。"""
    d = now.date()
    if now.weekday() >= 5:
        d -= timedelta(days=now.weekday() - 4)
    elif (now.hour, now.minute) < (after_hour, after_minute):
        d -= timedelta(days=1)
        while d.weekday() >= 5:
            d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def _normalize_shares_to_yi(raw_val: float, unit_hint: str = "", default_unit: str = "") -> float:
    """结合列名单位提示与量级安全归一化为“亿份”，并过滤越界脏值。"""
    if raw_val <= 0:
        return 0.0
    hint = str(unit_hint or default_unit or "")
    if "亿" in hint:
        val = raw_val
    elif "万" in hint:
        val = raw_val / 1e4
    elif "份" in hint:
        val = raw_val / 1e8
    elif raw_val > 5e7:
        val = raw_val / 1e8
    elif raw_val > 5e3:
        val = raw_val / 1e4
    else:
        val = raw_val

    val = round(val, 4)
    if not (MIN_VALID_SHARES_YI <= val <= MAX_VALID_SHARES_YI):
        logger.warning(
            "份额归一化超出合理区间 [%.2f, %.2f] 亿份，已丢弃: raw=%s unit=%s -> %s",
            MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI, raw_val, hint, val,
        )
        return 0.0
    return val


def _record_share_rows_with_source(rows: list[dict], source_tag: str) -> int:
    """带来源优先级保护的份额落库：低优先级锚点绝不覆盖高优先级真实日频，已有数据永久留存。"""
    if not rows:
        return 0
    _ensure_source_table()
    new_prio = SOURCE_PRIORITY.get(source_tag, 2)
    now_str = datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M:%S")

    with get_conn() as conn:
        existing_rows = conn.execute("SELECT trade_date, code, source FROM etf_share_source").fetchall()
    existing_map = {(str(r[0])[:10], str(r[1]).zfill(6)): str(r[2]) for r in existing_rows}

    accepted: list[dict] = []
    meta_records: list[tuple[str, str, str, str]] = []
    for r in rows:
        d_str = str(r.get("trade_date", ""))[:10]
        code = str(r.get("code", "")).zfill(6)
        shares_yi = _safe_float(r.get("shares_yi"))
        if len(d_str) != 10 or not (MIN_VALID_SHARES_YI <= shares_yi <= MAX_VALID_SHARES_YI):
            continue
        cur_src = existing_map.get((d_str, code))
        if cur_src and SOURCE_PRIORITY.get(cur_src, 2) > new_prio:
            continue
        accepted.append({"trade_date": d_str, "code": code, "shares_yi": round(shares_yi, 4)})
        meta_records.append((d_str, code, source_tag, now_str))

    if not accepted:
        return 0

    written = upsert_etf_rows(accepted)
    with get_conn() as conn:
        conn.executemany(
            """
            INSERT INTO etf_share_source (trade_date, code, source, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(trade_date, code) DO UPDATE SET
                source = excluded.source,
                updated_at = excluded.updated_at
            """,
            meta_records,
        )
        conn.commit()
    return written


def cleanup_invalid_share_rows() -> int:
    """清理历史遗留的 <=0 或越界异常 shares_yi。"""
    _ensure_source_table()
    with get_conn() as conn:
        bad = conn.execute(
            """
            SELECT trade_date, code FROM etf_daily
            WHERE shares_yi IS NOT NULL AND (shares_yi <= 0 OR shares_yi < ? OR shares_yi > ?)
            """,
            (MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI),
        ).fetchall()
        if not bad:
            return 0
        conn.execute(
            """
            UPDATE etf_daily SET shares_yi = NULL
            WHERE shares_yi IS NOT NULL AND (shares_yi <= 0 OR shares_yi < ? OR shares_yi > ?)
            """,
            (MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI),
        )
        conn.executemany(
            "DELETE FROM etf_share_source WHERE trade_date = ? AND code = ?",
            [(str(r[0])[:10], str(r[1]).zfill(6)) for r in bad],
        )
        conn.commit()
    logger.info("已清理 %d 条异常份额记录。", len(bad))
    return len(bad)


async def fetch_intraday_snapshot() -> dict:
    """异步直连腾讯行情接口获取 9 只 ETF + 3 大指数盘中实时快照。"""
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
            "amount_yi": round(_safe_float(fields[37]) / 10000.0, 3),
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


def _fmt_iso_date(yyyymmdd: str) -> str:
    s = str(yyyymmdd).replace("-", "").strip()
    if len(s) >= 8:
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s


def _get_reference_trading_dates(start_iso: str, end_iso: str) -> list[str]:
    """从 SQLite 真实交易日历（index_daily / etf_daily）提取交易日列表，自动避开节假日。"""
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT DISTINCT trade_date FROM index_daily
            WHERE trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date ASC
            """,
            (start_iso, end_iso),
        ).fetchall()
        if not rows:
            rows = conn.execute(
                """
                SELECT DISTINCT trade_date FROM etf_daily
                WHERE close_price > 0 AND trade_date >= ? AND trade_date <= ?
                ORDER BY trade_date ASC
                """,
                (start_iso, end_iso),
            ).fetchall()
    return [str(r[0])[:10] for r in rows if r[0]]


# ============================================================
# 上交所 ETF 份额：仅拉取本地缺失日期（已留存日期零重复请求）
# ============================================================

def sync_sse_shares_for_date(trade_date_yyyymmdd: str, retries: int = 2) -> list[dict]:
    sse_codes = {e["code"] for e in ETF_POOL if e["market"] == "sh"}
    date_fmt = _fmt_iso_date(trade_date_yyyymmdd)

    for attempt in range(retries + 1):
        try:
            df = ak.fund_etf_scale_sse(date=trade_date_yyyymmdd)
            if df is None or df.empty:
                if attempt < retries:
                    time.sleep(0.5)
                    continue
                return []
            code_col = _find_col(df, ["基金代码", "证券代码", "代码", "FUNDID"])
            share_col = _find_col(df, ["基金份额", "总份额", "份额"])
            if not code_col or not share_col:
                return []
            rows = []
            df = df.copy()
            df[code_col] = df[code_col].astype(str).str.zfill(6)
            sub = df[df[code_col].isin(sse_codes)]
            for _, r in sub.iterrows():
                val = _normalize_shares_to_yi(_safe_float(r[share_col]), unit_hint=str(share_col), default_unit="万份")
                if val > 0:
                    rows.append({"trade_date": date_fmt, "code": r[code_col], "shares_yi": val})
            return rows
        except Exception as exc:
            if attempt < retries:
                time.sleep(0.7 * (attempt + 1))
            else:
                logger.warning("SSE份额拉取失败 (%s): %s", trade_date_yyyymmdd, exc)
    return []


def repair_missing_sse_dates(start_iso: str, end_iso: str, daily_recent_days: int = 120) -> dict:
    """增量补齐上交所缺失交易日份额；已入库日期绝不重复请求，当日未到19:00跳过当日空查。"""
    sse_codes = [e["code"] for e in ETF_POOL if e["market"] == "sh"]
    if not sse_codes:
        return {"fetched_dates": 0, "written_rows": 0}

    now = datetime.now(ZoneInfo(TZ_NAME))
    today_iso = now.strftime("%Y-%m-%d")
    effective_end = end_iso
    if effective_end >= today_iso and now.hour < 19:
        effective_end = (now - timedelta(days=1)).strftime("%Y-%m-%d")

    trading_dates = _get_reference_trading_dates(start_iso, effective_end)
    if not trading_dates:
        return {"fetched_dates": 0, "written_rows": 0}

    cutoff_iso = (now - timedelta(days=daily_recent_days)).strftime("%Y-%m-%d")
    target_dates: list[str] = []
    weekly_last: dict[tuple[int, int], str] = {}
    for d in trading_dates:
        if d >= cutoff_iso:
            target_dates.append(d)
        else:
            iso_cal = datetime.strptime(d, "%Y-%m-%d").isocalendar()
            weekly_last[(iso_cal[0], iso_cal[1])] = d
    target_dates = sorted(set(list(weekly_last.values()) + target_dates))

    with get_conn() as conn:
        existing = conn.execute(
            """
            SELECT trade_date, code FROM etf_daily
            WHERE shares_yi >= ? AND shares_yi <= ? AND trade_date >= ? AND trade_date <= ?
            """,
            (MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI, start_iso, effective_end),
        ).fetchall()
    has_map: dict[str, set[str]] = {}
    for d, c in existing:
        has_map.setdefault(str(d)[:10], set()).add(str(c).zfill(6))

    now_ts = time.time()
    missing_dates = [
        d for d in target_dates
        if not all(c in has_map.get(d, set()) for c in sse_codes)
        and now_ts >= _SSE_EMPTY_DATE_CACHE.get(d, 0.0)
    ]

    total_written = 0
    for d in missing_dates:
        rows = sync_sse_shares_for_date(d.replace("-", ""), retries=1)
        if rows:
            total_written += _record_share_rows_with_source(rows, "sse_daily")
        else:
            # 某日确实无数据，缓存 6 小时跳过重复查询
            _SSE_EMPTY_DATE_CACHE[d] = now_ts + 21600.0
        time.sleep(0.3)

    return {"fetched_dates": len(missing_dates), "written_rows": total_written}


# ============================================================
# 深交所 ETF 份额：增量快照每日累积 + 官方季报锚点一次性留存 + 可选 Tushare 全量日频
# ============================================================

def _fetch_shares_from_tushare(code: str, market: str, start_yyyymmdd: str, end_yyyymmdd: str, token: str) -> list[dict]:
    ts_code = f"{code}.{'SH' if market == 'sh' else 'SZ'}"
    payload = {
        "api_name": "fund_share",
        "token": token,
        "params": {"ts_code": ts_code, "start_date": start_yyyymmdd, "end_date": end_yyyymmdd},
        "fields": "ts_code,trade_date,fd_share",
    }
    with httpx.Client(timeout=10.0) as client:
        resp = client.post(TUSHARE_API_URL, json=payload)
        resp.raise_for_status()
        body = resp.json()
    if body.get("code") != 0:
        raise RuntimeError(f"Tushare返回异常: {body.get('msg')}")
    data = body.get("data") or {}
    fields = data.get("fields") or []
    items = data.get("items") or []
    if not items or "trade_date" not in fields or "fd_share" not in fields:
        return []
    i_dt, i_sh = fields.index("trade_date"), fields.index("fd_share")
    rows = []
    for it in items:
        d_raw = str(it[i_dt])
        val = _normalize_shares_to_yi(_safe_float(it[i_sh]), unit_hint="万份")
        if val > 0 and len(d_raw) == 8:
            rows.append({"trade_date": _fmt_iso_date(d_raw), "code": code, "shares_yi": val})
    return rows


def _fetch_szse_quarterly_em(code: str, start_iso: str, end_iso: str) -> list[dict]:
    """拉取东方财富官方定期报告《规模变动》季报期末总份额（仅写入真实报告日，不伪造每日插值）。"""
    headers = {"Referer": f"{QUOTE_SCHEME}://{EM_F10_HOST}/gmbd_{code}.html", "User-Agent": "Mozilla/5.0"}
    urls = [
        f"{QUOTE_SCHEME}://{EM_F10_HOST}/FundArchivesDatas.aspx?type=gmbd&code={code}",
        f"{QUOTE_SCHEME}://{EM_F10_HOST}/gmbd_{code}.html",
    ]
    raw_html = ""
    for url in urls:
        try:
            with httpx.Client(timeout=8.0) as client:
                resp = client.get(url, headers=headers)
                resp.raise_for_status()
                text = resp.text
            if "总份额" in text and "<tr" in text:
                raw_html = text
                break
        except Exception as exc:
            logger.warning("东财季报规模变动拉取失败 %s: %s", code, exc)

    if not raw_html:
        return []

    tables = re.findall(r"<table[^>]*>.*?</table>", raw_html, flags=re.S | re.I)
    target_tbl = next((t for t in tables if "总份额" in t), "")
    if not target_tbl:
        return []

    def _strip(s: str) -> str:
        return html.unescape(re.sub(r"<[^>]+>", "", s)).strip()

    th_cells = [_strip(x) for x in re.findall(r"<th[^>]*>(.*?)</th>", target_tbl, flags=re.S | re.I)]
    date_idx = next((i for i, h in enumerate(th_cells) if "日期" in h), 0)
    share_idx = next((i for i, h in enumerate(th_cells) if "期末总份额" in h or "总份额" in h), 3)
    share_unit = th_cells[share_idx] if share_idx < len(th_cells) else "亿份"

    parsed: list[dict] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", target_tbl, flags=re.S | re.I):
        tds = [_strip(x) for x in re.findall(r"<td[^>]*>(.*?)</td>", tr, flags=re.S | re.I)]
        if len(tds) <= max(date_idx, share_idx):
            continue
        m_date = re.search(r"(\d{4}-\d{2}-\d{2})", tds[date_idx])
        if not m_date:
            continue
        d_str = m_date.group(1)
        val = _normalize_shares_to_yi(_safe_float(tds[share_idx]), unit_hint=share_unit, default_unit="亿份")
        if val > 0:
            parsed.append({"trade_date": d_str, "code": code, "shares_yi": val})

    if not parsed:
        return []
    parsed.sort(key=lambda x: x["trade_date"])
    before = [x for x in parsed if x["trade_date"] < start_iso]
    in_range = [x for x in parsed if start_iso <= x["trade_date"] <= end_iso]
    return (before[-1:] if before else []) + in_range


def sync_szse_shares_smart(start_yyyymmdd: str, end_yyyymmdd: str) -> dict:
    """
    深交所 ETF 份额智能留存同步：
    - 已有数据完全保留；每日启动/盘后自动把当日快照写入 SQLite 长期沉淀
    - 缺失历史锚点的深交所 ETF 自动补齐东财官方季报期末份额（已补齐过的不再重复拉取）
    - 若配置 TUSHARE_TOKEN，自动补齐全量真实日频
    """
    sz_etfs = [e for e in ETF_POOL if e["market"] == "sz"]
    sz_codes = {e["code"] for e in sz_etfs}
    start_iso, end_iso = _fmt_iso_date(start_yyyymmdd), _fmt_iso_date(end_yyyymmdd)
    stats = {"tushare_rows": 0, "daily_rows": 0, "snapshot_rows": 0, "quarterly_rows": 0, "notes": []}
    if not sz_codes:
        return stats

    _ensure_source_table()
    now = datetime.now(ZoneInfo(TZ_NAME))
    expected_latest = _latest_expected_market_date(now, after_hour=16, after_minute=0)

    with get_conn() as conn:
        existing_stat = conn.execute(
            """
            SELECT code, COUNT(*), MAX(trade_date)
            FROM etf_daily
            WHERE shares_yi >= ? AND shares_yi <= ? AND trade_date >= ?
            GROUP BY code
            """,
            (MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI, start_iso),
        ).fetchall()
        q_stat = conn.execute(
            """
            SELECT code, COUNT(*) FROM etf_share_source
            WHERE source = 'em_quarterly_anchor'
            GROUP BY code
            """
        ).fetchall()
    ex_map = {str(r[0]).zfill(6): (int(r[1]), str(r[2])[:10]) for r in existing_stat}
    q_map = {str(r[0]).zfill(6): int(r[1]) for r in q_stat}

    # 1) Tushare Pro（如已配置 Token）
    ts_token = os.getenv("TUSHARE_TOKEN", "").strip()
    if ts_token:
        ts_rows = []
        for e in sz_etfs:
            cnt, max_d = ex_map.get(e["code"], (0, ""))
            if cnt >= 300 and max_d >= expected_latest:
                continue
            fetch_start = (
                (datetime.strptime(max_d, "%Y-%m-%d") - timedelta(days=7)).strftime("%Y%m%d")
                if cnt >= 300 and max_d else start_yyyymmdd
            )
            try:
                ts_rows.extend(_fetch_shares_from_tushare(e["code"], "sz", fetch_start, end_yyyymmdd, ts_token))
            except Exception as exc:
                logger.warning("Tushare 深交所 %s 失败: %s", e["code"], exc)
        if ts_rows:
            stats["tushare_rows"] = _record_share_rows_with_source(ts_rows, "tushare_daily")
            stats["notes"].append(f"Tushare深交所 {stats['tushare_rows']} 条")

    # 2) 当日最新官方快照（若最新交易日未留存则抓取并永久入库）
    need_snapshot = any(ex_map.get(c, (0, ""))[1] < expected_latest for c in sz_codes)
    if need_snapshot and hasattr(ak, "fund_etf_scale_szse"):
        try:
            df = ak.fund_etf_scale_szse()
            if df is not None and not df.empty:
                code_col = _find_col(df, ["基金代码", "证券代码", "代码"])
                share_col = _find_col(df, ["基金份额", "总份额", "份额"])
                date_col = _find_col(df, ["日期", "统计日期"])
                fallback_date = expected_latest
                if code_col and share_col:
                    df = df.copy()
                    df[code_col] = df[code_col].astype(str).str.zfill(6)
                    snap_rows = []
                    for _, r in df[df[code_col].isin(sz_codes)].iterrows():
                        d_raw = str(r[date_col])[:10] if date_col and pd.notna(r[date_col]) else fallback_date
                        d_str = _fmt_iso_date(d_raw)
                        val = _normalize_shares_to_yi(_safe_float(r[share_col]), unit_hint=str(share_col), default_unit="份")
                        if val > 0:
                            snap_rows.append({"trade_date": d_str, "code": r[code_col], "shares_yi": val})
                    if snap_rows:
                        stats["snapshot_rows"] = _record_share_rows_with_source(snap_rows, "szse_snapshot")
                        stats["notes"].append(f"深交所快照留存 {stats['snapshot_rows']} 条")
        except Exception as exc:
            logger.warning("SZSE当日份额快照失败: %s", exc)

    # 3) 官方季报锚点（仅对尚无足够日频且尚未留存季报锚点的深交所ETF抓取一次）
    q_rows = []
    for e in sz_etfs:
        code = e["code"]
        cnt, _ = ex_map.get(code, (0, ""))
        if cnt >= 60 or q_map.get(code, 0) >= 4:
            continue
        q_rows.extend(_fetch_szse_quarterly_em(code, start_iso, end_iso))
        time.sleep(0.15)
    if q_rows:
        stats["quarterly_rows"] = _record_share_rows_with_source(q_rows, "em_quarterly_anchor")
        stats["notes"].append(f"官方季报锚点 {stats['quarterly_rows']} 条")

    return stats


# ============================================================
# ETF 日线 K 线：智能增量留存（已留存历史不重复拉取）
# ============================================================

def _fetch_etf_kline_em_http(symbol_code: str, market: str, start_yyyymmdd: str, end_yyyymmdd: str) -> list[dict]:
    secid = f"{'1' if market == 'sh' else '0'}.{symbol_code}"
    url = f"{QUOTE_SCHEME}://{EM_KLINE_HOST}/api/qt/stock/kline/get"
    params = {
        "secid": secid,
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "klt": "101", "fqt": "0", "beg": start_yyyymmdd, "end": end_yyyymmdd,
    }
    headers = {"Referer": f"{QUOTE_SCHEME}://quote.eastmoney.com/", "User-Agent": "Mozilla/5.0"}
    with httpx.Client(timeout=8.0) as client:
        resp = client.get(url, params=params, headers=headers)
        resp.raise_for_status()
        payload = resp.json()
    klines = ((payload.get("data") or {}).get("klines")) or []
    rows = []
    for line in klines:
        parts = str(line).split(",")
        if len(parts) < 7:
            continue
        d_str = parts[0][:10]
        close_px = _safe_float(parts[2])
        amt_yi = round(_safe_float(parts[6]) / 1e8, 4)
        if len(d_str) == 10 and close_px > 0:
            rows.append({"trade_date": d_str, "code": symbol_code, "close_price": close_px, "amount_yi": amt_yi})
    return rows


def _fetch_etf_close_sina(symbol_code: str, market: str, start_iso: str, end_iso: str) -> list[dict]:
    url = f"{QUOTE_SCHEME}://{SINA_CN_HOST}/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
    params = {"symbol": f"{market}{symbol_code}", "scale": "240", "ma": "no", "datalen": "1023"}
    headers = {"Referer": f"{QUOTE_SCHEME}://finance.sina.com.cn/", "User-Agent": "Mozilla/5.0"}
    with httpx.Client(timeout=8.0) as client:
        resp = client.get(url, params=params, headers=headers)
        resp.raise_for_status()
        raw = json.loads(resp.text.strip())
    if not isinstance(raw, list):
        return []
    rows = []
    for item in raw:
        d_str = str(item.get("day", ""))[:10]
        close_px = _safe_float(item.get("close"))
        if start_iso <= d_str <= end_iso and close_px > 0:
            rows.append({"trade_date": d_str, "code": symbol_code, "close_price": close_px})
    return rows


def sync_etf_klines_smart(days: int = 730) -> int:
    """智能增量同步 ETF 日线：本地已留存满近 2 年且最新日期已到位的直接跳过，仅补增量缺口。"""
    now = datetime.now(ZoneInfo(TZ_NAME))
    full_start_str = (now - timedelta(days=days)).strftime("%Y%m%d")
    end_str = now.strftime("%Y%m%d")
    expected_latest = _latest_expected_market_date(now, after_hour=15, after_minute=10)

    with get_conn() as conn:
        ex_rows = conn.execute(
            """
            SELECT code, COUNT(*), MAX(trade_date)
            FROM etf_daily
            WHERE close_price > 0
            GROUP BY code
            """
        ).fetchall()
    ex_map = {str(r[0]).zfill(6): (int(r[1]), str(r[2])[:10]) for r in ex_rows}

    all_rows = []
    for e in ETF_POOL:
        code, market = e["code"], e["market"]
        cnt, max_d = ex_map.get(code, (0, ""))
        if cnt >= 350 and max_d >= expected_latest:
            continue
        req_start = (
            (datetime.strptime(max_d, "%Y-%m-%d") - timedelta(days=5)).strftime("%Y%m%d")
            if cnt >= 350 and max_d else full_start_str
        )
        req_start_iso, end_iso = _fmt_iso_date(req_start), _fmt_iso_date(end_str)

        rows = []
        try:
            df = ak.fund_etf_hist_em(symbol=code, period="daily", start_date=req_start, end_date=end_str, adjust="")
            if df is not None and not df.empty:
                for _, r in df.iterrows():
                    rows.append({
                        "trade_date": str(r["日期"])[:10],
                        "code": code,
                        "close_price": _safe_float(r["收盘"]),
                        "amount_yi": round(_safe_float(r["成交额"]) / 1e8, 4),
                    })
        except Exception as exc:
            logger.warning("AKShare ETF日线失败 %s: %s", code, exc)

        if not rows:
            try:
                rows = _fetch_etf_kline_em_http(code, market, req_start, end_str)
            except Exception as exc:
                logger.warning("东财HTTP ETF日线失败 %s: %s", code, exc)

        if not rows:
            try:
                rows = _fetch_etf_close_sina(code, market, req_start_iso, end_iso)
            except Exception as exc:
                logger.warning("新浪 ETF日线兜底失败 %s: %s", code, exc)

        all_rows.extend(rows)
        time.sleep(0.15)
    return upsert_etf_rows(all_rows)


def sync_etf_klines(start_yyyymmdd: str, end_yyyymmdd: str) -> int:
    return sync_etf_klines_smart(days=730)


# ============================================================
# 三大指数日线：多源容错 + 智能增量留存
# ============================================================

def _fetch_index_from_sina(symbol: str, start_iso: str, end_iso: str) -> list[dict]:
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
            rows.append({"trade_date": d_str, "symbol": symbol, "close_price": close_px, "pct_chg": pct})
    return rows


def _fetch_index_from_tencent(symbol: str, start_iso: str, end_iso: str) -> list[dict]:
    headers = {"Referer": f"{QUOTE_SCHEME}://{REFERER_HOST}/", "User-Agent": "Mozilla/5.0"}
    for host in (KLINE_HOST, TX_IFZQ_HOST):
        url = f"{QUOTE_SCHEME}://{host}/appstock/app/fqkline/get"
        for param_str in (f"{symbol},day,{start_iso},{end_iso},640", f"{symbol},day,,,640"):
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
                        rows.append({"trade_date": d_str, "symbol": symbol, "close_price": close_px, "pct_chg": pct})
                if rows:
                    return rows
            except Exception:
                continue
    return []


def _fetch_index_from_em_http(symbol: str, start_yyyymmdd: str, end_yyyymmdd: str) -> list[dict]:
    secid = f"{'1' if symbol.startswith('sh') else '0'}.{symbol[2:]}"
    url = f"{QUOTE_SCHEME}://{EM_KLINE_HOST}/api/qt/stock/kline/get"
    params = {
        "secid": secid,
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "klt": "101", "fqt": "0", "beg": start_yyyymmdd, "end": end_yyyymmdd,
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
        rows.append({"trade_date": d_str, "symbol": symbol, "close_price": close_px, "pct_chg": pct})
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
        pct = _safe_float(r[pct_col]) if (pct_col and pd.notna(r[pct_col])) else (
            round(((close_px - prev_close) / prev_close) * 100.0, 2) if prev_close else 0.0
        )
        prev_close = close_px
        rows.append({"trade_date": r["_d"], "symbol": symbol, "close_price": close_px, "pct_chg": pct})
    return rows


def sync_indices_daily_verbose(start_yyyymmdd: str, end_yyyymmdd: str, only_missing: bool = False) -> dict:
    """多源容错拉取三大指数日线；开启 only_missing 时，已存满且更新至最新交易日的指数直接跳过。"""
    global _INDEX_MEMORY_FALLBACK
    start_iso = _fmt_iso_date(start_yyyymmdd)
    end_iso = _fmt_iso_date(end_yyyymmdd)
    now = datetime.now(ZoneInfo(TZ_NAME))
    expected_latest = _latest_expected_market_date(now, after_hour=15, after_minute=10)

    ex_map: dict[str, tuple[int, str]] = {}
    if only_missing:
        with get_conn() as conn:
            ex_rows = conn.execute(
                "SELECT symbol, COUNT(*), MAX(trade_date) FROM index_daily GROUP BY symbol"
            ).fetchall()
        ex_map = {str(r[0]): (int(r[1]), str(r[2])[:10]) for r in ex_rows}

    all_rows: list[dict] = []
    sources: dict[str, str] = {}
    errors: dict[str, str] = {}

    for idx in INDEX_POOL:
        sym = idx["symbol"]
        ak_code = idx.get("ak_code") or sym[2:]

        req_start_iso, req_start_compact = start_iso, start_yyyymmdd
        if only_missing:
            cnt, max_d = ex_map.get(sym, (0, ""))
            if cnt >= 350 and max_d >= expected_latest:
                sources[sym] = f"本地已最新({cnt}条)"
                continue
            if cnt >= 350 and max_d:
                dt_delta = datetime.strptime(max_d, "%Y-%m-%d") - timedelta(days=7)
                req_start_iso = dt_delta.strftime("%Y-%m-%d")
                req_start_compact = dt_delta.strftime("%Y%m%d")

        rows: list[dict] = []
        sym_errs: list[str] = []
        pipeline = [
            ("新浪直连日K", lambda s=sym, si=req_start_iso: _fetch_index_from_sina(s, si, end_iso)),
            ("腾讯直连日K", lambda s=sym, si=req_start_iso: _fetch_index_from_tencent(s, si, end_iso)),
            ("东财直连日K", lambda s=sym, sc=req_start_compact: _fetch_index_from_em_http(s, sc, end_yyyymmdd)),
            ("AK新浪指数", lambda s=sym, si=req_start_iso: _extract_index_df(ak.stock_zh_index_daily(symbol=s), s, si, end_iso) if hasattr(ak, "stock_zh_index_daily") else []),
            ("AK腾讯指数", lambda s=sym, si=req_start_iso: _extract_index_df(ak.stock_zh_index_daily_tx(symbol=s), s, si, end_iso) if hasattr(ak, "stock_zh_index_daily_tx") else []),
            ("AK东财指数", lambda s=sym, a=ak_code, sc=req_start_compact, si=req_start_iso: _extract_index_df(ak.index_zh_a_hist(symbol=a, period="daily", start_date=sc, end_date=end_yyyymmdd), s, si, end_iso) if hasattr(ak, "index_zh_a_hist") else []),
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
                sym_errs.append(f"{label}:{type(exc).__name__}")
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
            logger.exception("index_daily 写入 SQLite 失败: %s", exc)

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


# ============================================================
# 统一自动化数据管家：启动自检 + 增量留存 + 缺口自愈（零手动点击）
# ============================================================

def run_smart_auto_sync(
    days: int = 730,
    progress_cb: Callable[[str, int], None] | None = None,
) -> dict:
    """
    面向终端产品的一站式全自动数据管家：
    1. 永久留存历史数据，绝不重复拉取本地已完备的日期
    2. 自动检测并补齐三大指数缺失/增量日线
    3. 自动检测并补齐 9 只 ETF 缺失/增量 K 线
    4. 自动定向补齐上交所缺失交易日份额，并为深交所自动留存当日快照 + 官方季报锚点（或 Tushare 全量日频）
    """
    def _emit(stage: str, pct: int):
        if progress_cb:
            try:
                progress_cb(stage, pct)
            except Exception:
                pass

    _emit("正在校验本地数据库与留存记录...", 5)
    _ensure_source_table()
    cleaned = cleanup_invalid_share_rows()

    now = datetime.now(ZoneInfo(TZ_NAME))
    start_dt = now - timedelta(days=days)
    idx_start_str = (now - timedelta(days=days + 180)).strftime("%Y%m%d")
    start_str, end_str = start_dt.strftime("%Y%m%d"), now.strftime("%Y%m%d")
    start_iso, end_iso = start_dt.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")

    _emit("正在检查并增量同步三大指数...", 20)
    idx_res = sync_indices_daily_verbose(idx_start_str, end_str, only_missing=True)

    _emit("正在检查并增量同步 ETF 日线成交额...", 42)
    kline_cnt = sync_etf_klines_smart(days=days)

    _emit("正在定向补齐上交所 ETF 缺失份额...", 68)
    sse_cnt = 0
    ts_token = os.getenv("TUSHARE_TOKEN", "").strip()
    if ts_token:
        with get_conn() as conn:
            sse_ex = dict(
                conn.execute(
                    "SELECT code, COUNT(*) FROM etf_daily WHERE shares_yi >= ? AND trade_date >= ? GROUP BY code",
                    (MIN_VALID_SHARES_YI, start_iso),
                ).fetchall()
            )
        ts_sse_rows = []
        for e in ETF_POOL:
            if e["market"] == "sh" and int(sse_ex.get(e["code"], 0)) < 350:
                try:
                    ts_sse_rows.extend(_fetch_shares_from_tushare(e["code"], "sh", start_str, end_str, ts_token))
                except Exception as exc:
                    logger.warning("Tushare 上交所 %s 失败: %s", e["code"], exc)
        if ts_sse_rows:
            sse_cnt = _record_share_rows_with_source(ts_sse_rows, "tushare_daily")

    sse_rep = repair_missing_sse_dates(start_iso, end_iso, daily_recent_days=120)
    sse_cnt += sse_rep["written_rows"]

    _emit("正在留存深交所 ETF 份额与官方锚点...", 88)
    sz_stats = sync_szse_shares_smart(start_str, end_str)
    share_cnt = sse_cnt + sz_stats["tushare_rows"] + sz_stats["daily_rows"] + sz_stats["snapshot_rows"] + sz_stats["quarterly_rows"]

    _emit("全部数据已同步并留存", 100)
    return {
        "status": "ok",
        "cleaned_bad_rows": cleaned,
        "index_rows": idx_res["written"],
        "kline_rows": kline_cnt,
        "share_rows": share_cnt,
        "sse_fetched_dates": sse_rep["fetched_dates"],
        "szse_notes": sz_stats["notes"],
        "synced_at": now.strftime("%Y-%m-%d %H:%M:%S"),
    }


def run_daily_after_hours_sync(lookback_days: int = 7) -> dict:
    return run_smart_auto_sync(days=730)


def run_historical_backfill(days: int = 730, sample_weekly_before_days: int = 120) -> dict:
    return run_smart_auto_sync(days=days)


def run_data_repair(days: int = 730) -> dict:
    return run_smart_auto_sync(days=days)
