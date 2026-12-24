import html
import json
import logging
import os
import re
import threading
import time
from datetime import datetime, timedelta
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
SZSE_HOST = "www.szse.cn"
TUSHARE_API_URL = "https://api.tushare.pro"
REFERER_HOST = "gu.qq.com"

# 内存兜底缓存：即便 SQLite 短暂锁表，也能保证主图实时绘制三大指数曲线
_INDEX_MEMORY_FALLBACK: list[dict] = []
_DB_WRITE_LOCK = threading.RLock()

# 数据源优先级（高优先级真实日频不会被低优先级季报锚点覆盖）
SOURCE_PRIORITY = {
    "tushare_daily": 4,
    "sse_daily": 4,
    "szse_daily": 4,
    "szse_snapshot": 3,
    "legacy_unknown": 2,
    "em_quarterly_anchor": 1,
}

# 单只宽基 ETF 总份额合理区间（亿份）
MIN_VALID_SHARES_YI = 0.05
MAX_VALID_SHARES_YI = 4000.0


def get_memory_index_rows() -> list[dict]:
    return list(_INDEX_MEMORY_FALLBACK)


def _conn():
    """获取带 busy_timeout 的 SQLite 连接，降低并发读写锁冲突。"""
    conn = get_conn()
    try:
        conn.execute("PRAGMA busy_timeout = 10000")
    except Exception:
        pass
    return conn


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


def _fmt_iso_date(yyyymmdd: str) -> str:
    s = str(yyyymmdd).replace("-", "").strip()
    if len(s) >= 8 and s[:8].isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s[:10] if len(s) >= 10 else s


def ensure_meta_tables() -> None:
    """确保持久化元数据表就绪（不改动既有 etf_daily / index_daily，完整保留历史数据）。"""
    with _DB_WRITE_LOCK:
        with _conn() as conn:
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
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sync_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS share_fetch_misses (
                    trade_date TEXT NOT NULL,
                    market TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 1,
                    last_tried_at TEXT NOT NULL,
                    PRIMARY KEY (trade_date, market)
                )
                """
            )
            conn.commit()


def get_sync_state(key: str, default: str = "") -> str:
    try:
        ensure_meta_tables()
        with _conn() as conn:
            row = conn.execute("SELECT value FROM sync_state WHERE key = ?", (key,)).fetchone()
        return str(row[0]) if row and row[0] is not None else default
    except Exception:
        return default


def set_sync_state(key: str, value: str) -> None:
    try:
        ensure_meta_tables()
        now_str = datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M:%S")
        with _DB_WRITE_LOCK:
            with _conn() as conn:
                conn.execute(
                    """
                    INSERT INTO sync_state (key, value, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(key) DO UPDATE SET
                        value = excluded.value,
                        updated_at = excluded.updated_at
                    """,
                    (key, str(value), now_str),
                )
                conn.commit()
    except Exception as exc:
        logger.warning("写入 sync_state(%s) 失败: %s", key, exc)


def save_last_intraday_snapshot(snapshot: dict) -> None:
    """持久化最新一次盘中实时快照，重启或短暂断网时可直接回显。"""
    try:
        set_sync_state("last_intraday_snapshot", json.dumps(snapshot, ensure_ascii=False))
    except Exception:
        pass


def load_last_intraday_snapshot() -> dict | None:
    raw = get_sync_state("last_intraday_snapshot", "")
    if not raw:
        return None
    try:
        obj = json.loads(raw)
        return obj if isinstance(obj, dict) and obj.get("etfs") else None
    except Exception:
        return None


def _expected_latest_weekday(now_dt: datetime, cutoff_hour: int, cutoff_minute: int) -> str:
    """估算当前时刻理论上已收盘落地的最近工作日日期 YYYY-MM-DD。"""
    d = now_dt.date()
    if d.weekday() < 5:
        if (now_dt.hour, now_dt.minute) < (cutoff_hour, cutoff_minute):
            d = d - timedelta(days=1)
    while d.weekday() >= 5:
        d = d - timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def _normalize_shares_to_yi(raw_val: float, unit_hint: str = "") -> float:
    """
    安全归一化 ETF 总份额为“亿份”：
    - 仅当列名包含明确单位标识（“亿份”/“(亿)”/“万份”/“(万)”/“(份)”/“（份”）时直接按列名换算；
    - 对于仅写“基金份额”“总份额”等泛化列名，按数量级安全推断（0.5~4000亿份三档无重叠），
      彻底修复把“万份”误按“份”除以 1e8 的 Bug。
    """
    if raw_val <= 0:
        return 0.0
    h = str(unit_hint or "").replace(" ", "").lower()
    if "亿份" in h or "(亿" in h or "（亿" in h:
        val = raw_val
    elif "万份" in h or "(万" in h or "（万" in h:
        val = raw_val / 1e4
    elif "(份" in h or "（份" in h or "单位:份" in h or "单位：份" in h:
        val = raw_val / 1e8
    else:
        if raw_val >= 1e8:      # 份
            val = raw_val / 1e8
        elif raw_val >= 1e4:    # 万份
            val = raw_val / 1e4
        else:                   # 亿份
            val = raw_val

    val = round(val, 4)
    if not (MIN_VALID_SHARES_YI <= val <= MAX_VALID_SHARES_YI):
        logger.warning(
            "份额归一化超出合理区间 [%.2f, %.2f] 亿份，已丢弃: raw=%s unit_hint=%s -> %s",
            MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI, raw_val, unit_hint, val,
        )
        return 0.0
    return val


def _record_share_rows_with_source(rows: list[dict], source_tag: str) -> int:
    """带来源优先级保护与合理性校验的份额落库函数。"""
    if not rows:
        return 0
    ensure_meta_tables()
    new_prio = SOURCE_PRIORITY.get(source_tag, 2)
    now_str = datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M:%S")

    with _conn() as conn:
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

    with _DB_WRITE_LOCK:
        written = upsert_etf_rows(accepted)
        with _conn() as conn:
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
    """清理历史遗留的 0/负值或明显单位错位 (>4000亿份 / <0.05亿份) 的 shares_yi。"""
    ensure_meta_tables()
    with _DB_WRITE_LOCK:
        with _conn() as conn:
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
    logger.info("已清理 %d 条异常份额记录 (<=0 或越界)。", len(bad))
    return len(bad)


def _record_share_miss(trade_date_iso: str, market: str) -> None:
    now_str = datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M:%S")
    with _DB_WRITE_LOCK:
        with _conn() as conn:
            conn.execute(
                """
                INSERT INTO share_fetch_misses (trade_date, market, attempts, last_tried_at)
                VALUES (?, ?, 1, ?)
                ON CONFLICT(trade_date, market) DO UPDATE SET
                    attempts = share_fetch_misses.attempts + 1,
                    last_tried_at = excluded.last_tried_at
                """,
                (trade_date_iso, market, now_str),
            )
            conn.commit()


def _load_share_misses(market: str) -> dict[str, int]:
    ensure_meta_tables()
    with _conn() as conn:
        rows = conn.execute(
            "SELECT trade_date, attempts FROM share_fetch_misses WHERE market = ?",
            (market,),
        ).fetchall()
    return {str(r[0])[:10]: int(r[1]) for r in rows}


async def fetch_intraday_snapshot() -> dict:
    """异步直连腾讯行情接口获取 9 只 ETF + 3 大指数盘中实时快照，并持久化最新快照。"""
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

    snap = {
        "fetched_at": datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M:%S"),
        "etfs": etfs,
        "indices": indices,
    }
    if etfs or indices:
        save_last_intraday_snapshot(snap)
    return snap


def _find_col(df: pd.DataFrame, candidates: list[str]) -> str | None:
    for c in candidates:
        for col in df.columns:
            if c.lower() in str(col).lower():
                return col
    return None


def _get_reference_trading_dates(start_iso: str, end_iso: str) -> list[str]:
    """从 index_daily（或 etf_daily 收盘价）提取真实交易日历，避开节假日无效请求。"""
    with _conn() as conn:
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
# 上交所 ETF 份额增量同步与定向补洞
# ============================================================

def sync_sse_shares_for_date(trade_date_yyyymmdd: str, retries: int = 2) -> list[dict]:
    sse_codes = {e["code"] for e in ETF_POOL if e["market"] == "sh"}
    date_fmt = _fmt_iso_date(trade_date_yyyymmdd)

    for attempt in range(retries + 1):
        try:
            df = ak.fund_etf_scale_sse(date=trade_date_yyyymmdd)
            if df is None or df.empty:
                if attempt < retries:
                    time.sleep(0.6)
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
                val = _normalize_shares_to_yi(_safe_float(r[share_col]), unit_hint=str(share_col))
                if val > 0:
                    rows.append({"trade_date": date_fmt, "code": r[code_col], "shares_yi": val})
            return rows
        except Exception as exc:
            if attempt < retries:
                time.sleep(0.8 * (attempt + 1))
            else:
                logger.warning("SSE份额拉取失败 (%s, 已重试%d次): %s", trade_date_yyyymmdd, retries, exc)
    return []


def repair_missing_sse_dates(start_iso: str, end_iso: str, daily_recent_days: int = 120) -> dict:
    """
    仅补齐 SQLite 中真正缺失的上交所 ETF 份额日期；
    已入库数据绝不重复抓取，历史无数据的休市/接口空返回日记录 miss 避免反复空查。
    """
    sse_codes = [e["code"] for e in ETF_POOL if e["market"] == "sh"]
    if not sse_codes:
        return {"fetched_dates": 0, "written_rows": 0}

    trading_dates = _get_reference_trading_dates(start_iso, end_iso)
    if not trading_dates:
        return {"fetched_dates": 0, "written_rows": 0}

    now_dt = datetime.now(ZoneInfo(TZ_NAME))
    cutoff_iso = (now_dt - timedelta(days=daily_recent_days)).strftime("%Y-%m-%d")
    recent_retry_floor = (now_dt - timedelta(days=3)).strftime("%Y-%m-%d")

    target_dates: list[str] = []
    weekly_last: dict[tuple[int, int], str] = {}
    for d in trading_dates:
        if d >= cutoff_iso:
            target_dates.append(d)
        else:
            dt_obj = datetime.strptime(d, "%Y-%m-%d")
            iso_cal = dt_obj.isocalendar()
            weekly_last[(iso_cal[0], iso_cal[1])] = d
    target_dates = sorted(set(list(weekly_last.values()) + target_dates))

    with _conn() as conn:
        existing = conn.execute(
            """
            SELECT trade_date, code FROM etf_daily
            WHERE shares_yi >= ? AND shares_yi <= ? AND trade_date >= ? AND trade_date <= ?
            """,
            (MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI, start_iso, end_iso),
        ).fetchall()
    has_map: dict[str, set[str]] = {}
    for d, c in existing:
        has_map.setdefault(str(d)[:10], set()).add(str(c).zfill(6))

    misses = _load_share_misses("sh")
    missing_dates = []
    for d in target_dates:
        if all(c in has_map.get(d, set()) for c in sse_codes):
            continue
        # 超过 3 天前且连续 2 次抓取为空的日期跳过，不再每次启动重复打请求
        if d < recent_retry_floor and misses.get(d, 0) >= 2:
            continue
        missing_dates.append(d)

    # 单次增量补洞上限，避免首跑阻塞太久（下次调度会自动接续）
    total_written = 0
    for d in missing_dates:
        rows = sync_sse_shares_for_date(d.replace("-", ""), retries=2)
        if rows:
            total_written += _record_share_rows_with_source(rows, "sse_daily")
        else:
            if d < recent_retry_floor:
                _record_share_miss(d, "sh")
        time.sleep(0.3)

    return {"fetched_dates": len(missing_dates), "written_rows": total_written}


# ============================================================
# 深交所 ETF 份额分层同步（Tushare全量 / SZSE增量快照 / 东财官方季报锚点）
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
    """东方财富官方定期报告《规模变动》季报期末总份额锚点（零密钥兜底）。"""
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
            logger.warning("东财季报规模变动拉取失败 %s (%s): %s", code, url, exc)

    if not raw_html:
        return []

    tables = re.findall(r"<table[^>]*>.*?</table>", raw_html, flags=re.S | re.I)
    target_tbl = next((t for t in tables if "总份额" in t), "")
    if not target_tbl:
        return []

    def _strip_tags(s: str) -> str:
        return html.unescape(re.sub(r"<[^>]+>", "", s)).strip()

    th_cells = [_strip_tags(x) for x in re.findall(r"<th[^>]*>(.*?)</th>", target_tbl, flags=re.S | re.I)]
    date_idx = next((i for i, h in enumerate(th_cells) if "日期" in h), 0)
    share_idx = next((i for i, h in enumerate(th_cells) if "期末总份额" in h or "总份额" in h), 3)
    share_unit = th_cells[share_idx] if share_idx < len(th_cells) else "亿份"

    parsed: list[dict] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", target_tbl, flags=re.S | re.I):
        tds = [_strip_tags(x) for x in re.findall(r"<td[^>]*>(.*?)</td>", tr, flags=re.S | re.I)]
        if len(tds) <= max(date_idx, share_idx):
            continue
        m_date = re.search(r"(\d{4}-\d{2}-\d{2})", tds[date_idx])
        if not m_date:
            continue
        d_str = m_date.group(1)
        val = _normalize_shares_to_yi(_safe_float(tds[share_idx]), unit_hint=share_unit)
        if val > 0:
            parsed.append({"trade_date": d_str, "code": code, "shares_yi": val})

    if not parsed:
        return []
    parsed.sort(key=lambda x: x["trade_date"])
    before = [x for x in parsed if x["trade_date"] < start_iso]
    in_range = [x for x in parsed if start_iso <= x["trade_date"] <= end_iso]
    return (before[-1:] if before else []) + in_range


def sync_szse_shares_incremental(start_yyyymmdd: str, end_yyyymmdd: str, expected_latest_iso: str) -> dict:
    """
    深交所 ETF 增量持久化同步：
    - 若已配置 TUSHARE_TOKEN：自动按缺口增量或全量拉取真实日频份额
    - 若无 Token：每日仅抓取一次当日最新快照持续累积，季报锚点每 7 天仅检查一次，绝不反复重拉
    """
    sz_etfs = [e for e in ETF_POOL if e["market"] == "sz"]
    sz_codes = {e["code"] for e in sz_etfs}
    start_iso, end_iso = _fmt_iso_date(start_yyyymmdd), _fmt_iso_date(end_yyyymmdd)
    stats = {"tushare_rows": 0, "daily_rows": 0, "snapshot_rows": 0, "quarterly_rows": 0, "notes": []}
    if not sz_codes:
        return stats

    ensure_meta_tables()
    with _conn() as conn:
        per_code_rows = conn.execute(
            """
            SELECT code, COUNT(CASE WHEN source IN ('tushare_daily','szse_daily') THEN 1 END),
                   COUNT(CASE WHEN source = 'em_quarterly_anchor' THEN 1 END),
                   MAX(trade_date)
            FROM etf_share_source
            GROUP BY code
            """
        ).fetchall()
    src_stat = {str(r[0]).zfill(6): {"daily_cnt": int(r[1]), "q_cnt": int(r[2]), "max_d": str(r[3] or "")[:10]} for r in per_code_rows}

    # 1) Tushare Pro（如配置 Token，仅补缺失区间）
    ts_token = os.getenv("TUSHARE_TOKEN", "").strip()
    if ts_token:
        ts_rows = []
        for e in sz_etfs:
            st = src_stat.get(e["code"], {"daily_cnt": 0, "max_d": ""})
            if st["daily_cnt"] >= 300 and st["max_d"] >= expected_latest_iso:
                continue
            fetch_start = start_yyyymmdd
            if st["daily_cnt"] >= 300 and st["max_d"]:
                fetch_start = (datetime.strptime(st["max_d"], "%Y-%m-%d") - timedelta(days=5)).strftime("%Y%m%d")
            try:
                ts_rows.extend(_fetch_shares_from_tushare(e["code"], "sz", fetch_start, end_yyyymmdd, ts_token))
            except Exception as exc:
                logger.warning("Tushare 拉取 %s 失败: %s", e["code"], exc)
        if ts_rows:
            stats["tushare_rows"] = _record_share_rows_with_source(ts_rows, "tushare_daily")
            stats["notes"].append(f"Tushare深交所日频 +{stats['tushare_rows']} 条")

    # 2) AKShare fund_scale_daily_szse（仅当版本支持且尚缺日频）
    need_daily = any(src_stat.get(e["code"], {}).get("daily_cnt", 0) < 300 for e in sz_etfs)
    if need_daily and stats["tushare_rows"] == 0 and hasattr(ak, "fund_scale_daily_szse"):
        try:
            df = ak.fund_scale_daily_szse(start_date=start_yyyymmdd, end_date=end_yyyymmdd)
            if df is not None and not df.empty:
                code_col = _find_col(df, ["基金代码", "证券代码", "代码"])
                date_col = _find_col(df, ["日期", "交易日期"])
                share_col = _find_col(df, ["基金份额", "总份额", "份额", "规模"])
                if code_col and share_col and date_col:
                    df = df.copy()
                    df[code_col] = df[code_col].astype(str).str.zfill(6)
                    rows = []
                    for _, r in df[df[code_col].isin(sz_codes)].iterrows():
                        d_str = _fmt_iso_date(str(r[date_col])[:10])
                        val = _normalize_shares_to_yi(_safe_float(r[share_col]), unit_hint=str(share_col))
                        if val > 0 and len(d_str) == 10:
                            rows.append({"trade_date": d_str, "code": r[code_col], "shares_yi": val})
                    if len({x["trade_date"] for x in rows}) >= 5:
                        stats["daily_rows"] = _record_share_rows_with_source(rows, "szse_daily")
                        stats["notes"].append(f"SZSE历史日频 +{stats['daily_rows']} 条")
                        need_daily = False
        except Exception as exc:
            logger.warning("SZSE历史份额接口异常，降级为快照+季报锚点: %s", exc)

    # 3) 当日最新官方快照（如今日/最新交易日尚未存库则拉一次）
    with _conn() as conn:
        snap_max_rows = conn.execute(
            "SELECT code, MAX(trade_date) FROM etf_daily WHERE shares_yi >= ? AND shares_yi <= ? GROUP BY code",
            (MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI),
        ).fetchall()
    max_share_map = {str(r[0]).zfill(6): str(r[1] or "")[:10] for r in snap_max_rows}
    need_snapshot = any(max_share_map.get(e["code"], "") < expected_latest_iso for e in sz_etfs)
    if need_snapshot and hasattr(ak, "fund_etf_scale_szse"):
        try:
            df = ak.fund_etf_scale_szse()
            if df is not None and not df.empty:
                code_col = _find_col(df, ["基金代码", "证券代码", "代码"])
                share_col = _find_col(df, ["基金份额", "总份额", "份额"])
                date_col = _find_col(df, ["日期", "统计日期"])
                fallback_date = _fmt_iso_date(end_yyyymmdd)
                if code_col and share_col:
                    df = df.copy()
                    df[code_col] = df[code_col].astype(str).str.zfill(6)
                    snap_rows = []
                    for _, r in df[df[code_col].isin(sz_codes)].iterrows():
                        d_raw = str(r[date_col])[:10] if date_col and pd.notna(r[date_col]) else fallback_date
                        d_str = _fmt_iso_date(d_raw)
                        val = _normalize_shares_to_yi(_safe_float(r[share_col]), unit_hint=str(share_col))
                        if val > 0:
                            snap_rows.append({"trade_date": d_str, "code": r[code_col], "shares_yi": val})
                    if snap_rows:
                        stats["snapshot_rows"] = _record_share_rows_with_source(snap_rows, "szse_snapshot")
                        stats["notes"].append(f"SZSE快照 +{stats['snapshot_rows']} 条")
        except Exception as exc:
            logger.warning("SZSE当日份额快照失败: %s", exc)

    # 4) 东财官方季报锚点（已存满 >= 4 期且 7 天内已刷新过 -> 直接跳过！）
    if need_daily and stats["tushare_rows"] == 0:
        last_q_ts = get_sync_state("last_szse_quarterly_at", "")
        q_fresh = False
        if last_q_ts:
            try:
                q_dt = datetime.strptime(last_q_ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=ZoneInfo(TZ_NAME))
                if (datetime.now(ZoneInfo(TZ_NAME)) - q_dt).days < 7:
                    q_fresh = True
            except Exception:
                q_fresh = False
        missing_q_codes = [e["code"] for e in sz_etfs if src_stat.get(e["code"], {}).get("q_cnt", 0) < 4]
        if missing_q_codes or not q_fresh:
            q_rows = []
            targets = sz_etfs if not q_fresh else [e for e in sz_etfs if e["code"] in missing_q_codes]
            for e in targets:
                q_rows.extend(_fetch_szse_quarterly_em(e["code"], start_iso, end_iso))
                time.sleep(0.15)
            if q_rows:
                stats["quarterly_rows"] = _record_share_rows_with_source(q_rows, "em_quarterly_anchor")
                stats["notes"].append(f"季报锚点 +{stats['quarterly_rows']} 条")
                set_sync_state("last_szse_quarterly_at", datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M:%S"))

    return stats


# ============================================================
# ETF 日线 K 线增量同步（3 层容错）
# ============================================================

def _fetch_etf_kline_em_http(symbol_code: str, market: str, start_yyyymmdd: str, end_yyyymmdd: str) -> list[dict]:
    secid = f"{'1' if market == 'sh' else '0'}.{symbol_code}"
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


def sync_etf_klines_incremental(full_start_yyyymmdd: str, end_yyyymmdd: str, expected_latest_iso: str) -> int:
    """增量同步 9 只 ETF 日线：已落库且最新的标的自动跳过，缺口仅补尾巴。"""
    with _conn() as conn:
        cov_rows = conn.execute(
            """
            SELECT code, COUNT(CASE WHEN close_price > 0 THEN 1 END), MAX(CASE WHEN close_price > 0 THEN trade_date END)
            FROM etf_daily
            GROUP BY code
            """
        ).fetchall()
    cov = {str(r[0]).zfill(6): {"cnt": int(r[1]), "max_d": str(r[2] or "")[:10]} for r in cov_rows}

    all_rows = []
    for e in ETF_POOL:
        code, market = e["code"], e["market"]
        st = cov.get(code, {"cnt": 0, "max_d": ""})
        if st["cnt"] >= 350 and st["max_d"] >= expected_latest_iso:
            continue
        start_str = full_start_yyyymmdd
        if st["cnt"] >= 350 and st["max_d"]:
            start_str = (datetime.strptime(st["max_d"], "%Y-%m-%d") - timedelta(days=5)).strftime("%Y%m%d")
        start_iso, end_iso = _fmt_iso_date(start_str), _fmt_iso_date(end_yyyymmdd)

        rows = []
        try:
            df = ak.fund_etf_hist_em(
                symbol=code, period="daily", start_date=start_str, end_date=end_yyyymmdd, adjust="",
            )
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
                rows = _fetch_etf_kline_em_http(code, market, start_str, end_yyyymmdd)
            except Exception as exc:
                logger.warning("东财HTTP ETF日线失败 %s: %s", code, exc)

        if not rows:
            try:
                rows = _fetch_etf_close_sina(code, market, start_iso, end_iso)
            except Exception as exc:
                logger.warning("新浪 ETF日线兜底失败 %s: %s", code, exc)

        all_rows.extend(rows)
        time.sleep(0.15)

    if not all_rows:
        return 0
    with _DB_WRITE_LOCK:
        return upsert_etf_rows(all_rows)


# ============================================================
# 三大指数日线增量同步（4 层多源容错 + 内存兜底）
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
    referer = f"{QUOTE_SCHEME}://{REFERER_HOST}/"
    headers = {"Referer": referer, "User-Agent": "Mozilla/5.0"}
    candidates = [f"{symbol},day,{start_iso},{end_iso},640", f"{symbol},day,,,640"]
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
                        rows.append({"trade_date": d_str, "symbol": symbol, "close_price": close_px, "pct_chg": pct})
                if rows:
                    return rows
            except Exception:
                continue
    return []


def _fetch_index_from_em_http(symbol: str, start_yyyymmdd: str, end_yyyymmdd: str) -> list[dict]:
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


def sync_indices_daily_verbose(start_yyyymmdd: str, end_yyyymmdd: str, incremental: bool = False, expected_latest_iso: str = "") -> dict:
    global _INDEX_MEMORY_FALLBACK
    full_start_iso = _fmt_iso_date(start_yyyymmdd)
    end_iso = _fmt_iso_date(end_yyyymmdd)
    all_rows: list[dict] = []
    sources: dict[str, str] = {}
    errors: dict[str, str] = {}

    cov: dict[str, dict] = {}
    if incremental:
        with _conn() as conn:
            cov_rows = conn.execute(
                "SELECT symbol, COUNT(*), MAX(trade_date) FROM index_daily GROUP BY symbol"
            ).fetchall()
        cov = {str(r[0]): {"cnt": int(r[1]), "max_d": str(r[2] or "")[:10]} for r in cov_rows}

    for idx in INDEX_POOL:
        sym = idx["symbol"]
        ak_code = idx.get("ak_code") or sym[2:]
        start_str = start_yyyymmdd
        start_iso = full_start_iso
        if incremental:
            st = cov.get(sym, {"cnt": 0, "max_d": ""})
            if st["cnt"] >= 350 and expected_latest_iso and st["max_d"] >= expected_latest_iso:
                sources[sym] = f"已最新({st['cnt']}条)"
                continue
            if st["cnt"] >= 350 and st["max_d"]:
                start_str = (datetime.strptime(st["max_d"], "%Y-%m-%d") - timedelta(days=5)).strftime("%Y%m%d")
                start_iso = _fmt_iso_date(start_str)

        rows: list[dict] = []
        sym_errs: list[str] = []
        pipeline = [
            ("新浪直连日K", lambda s=sym, a=start_iso: _fetch_index_from_sina(s, a, end_iso)),
            ("腾讯直连日K", lambda s=sym, a=start_iso: _fetch_index_from_tencent(s, a, end_iso)),
            ("东财直连日K", lambda s=sym, a=start_str: _fetch_index_from_em_http(s, a, end_yyyymmdd)),
            ("AK新浪指数", lambda s=sym, a=start_iso: _extract_index_df(ak.stock_zh_index_daily(symbol=s), s, a, end_iso) if hasattr(ak, "stock_zh_index_daily") else []),
            ("AK腾讯指数", lambda s=sym, a=start_iso: _extract_index_df(ak.stock_zh_index_daily_tx(symbol=s), s, a, end_iso) if hasattr(ak, "stock_zh_index_daily_tx") else []),
            ("AK东财指数", lambda s=sym, a=ak_code, st_d=start_str: _extract_index_df(ak.index_zh_a_hist(symbol=a, period="daily", start_date=st_d, end_date=end_yyyymmdd), s, _fmt_iso_date(st_d), end_iso) if hasattr(ak, "index_zh_a_hist") else []),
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
        time.sleep(0.08)

    if all_rows:
        _INDEX_MEMORY_FALLBACK = list(all_rows)

    written = 0
    db_error = ""
    if all_rows:
        try:
            with _DB_WRITE_LOCK:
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
        "range": f"{full_start_iso}~{end_iso}",
    }


def sync_indices_daily(start_yyyymmdd: str, end_yyyymmdd: str) -> int:
    return int(sync_indices_daily_verbose(start_yyyymmdd, end_yyyymmdd)["written"])


# ============================================================
# 全自动增量留存与自愈编排器（免用户手动点击）
# ============================================================

def run_auto_sync_pipeline(days: int = 730, progress_cb=None) -> dict:
    """
    全自动端到端数据保障流水线（幂等、持久化、增量更新、绝不重复重拉）：
    1. 清理历史异常/越界份额脏值
    2. 三大指数自动补齐或增量更新（已最新直接跳过）
    3. 9 只 ETF 日线 K 线自动补齐或增量更新（已最新直接跳过）
    4. 上交所 ETF 份额自动按交易日历补洞或增量更新（已入库绝不重拉）
    5. 深交所 ETF 份额自动拉取 Tushare 全量 / 当日快照 / 官方季报锚点（7 天缓存）
    """
    def _emit(pct: int, stage: str, msg: str):
        if progress_cb:
            progress_cb(pct, stage, msg)

    ensure_meta_tables()
    now_dt = datetime.now(ZoneInfo(TZ_NAME))
    expected_price_date = _expected_latest_weekday(now_dt, 15, 25)
    expected_share_date = _expected_latest_weekday(now_dt, 19, 30)
    full_start_dt = now_dt - timedelta(days=days)
    idx_start_str = (now_dt - timedelta(days=max(days, 1100))).strftime("%Y%m%d")
    start_str, end_str = full_start_dt.strftime("%Y%m%d"), now_dt.strftime("%Y%m%d")
    start_iso, end_iso = full_start_dt.strftime("%Y-%m-%d"), now_dt.strftime("%Y-%m-%d")

    _emit(8, "cleanup", "正在校验本地历史库完整性...")
    cleaned = cleanup_invalid_share_rows()

    _emit(22, "indices", "正在自动校验/增量补齐三大指数日线...")
    idx_res = sync_indices_daily_verbose(
        idx_start_str, end_str, incremental=True, expected_latest_iso=expected_price_date,
    )

    _emit(42, "klines", "正在自动校验/增量更新 9 只 ETF 日线...")
    kline_cnt = sync_etf_klines_incremental(start_str, end_str, expected_latest_iso=expected_price_date)

    _emit(65, "sse_shares", "正在自动补齐上交所 ETF 缺失份额...")
    sse_cnt = 0
    sse_repaired_dates = 0
    ts_token = os.getenv("TUSHARE_TOKEN", "").strip()
    if ts_token:
        with _conn() as conn:
            sh_cov = conn.execute(
                "SELECT code, COUNT(CASE WHEN source='tushare_daily' THEN 1 END), MAX(trade_date) FROM etf_share_source GROUP BY code"
            ).fetchall()
        sh_map = {str(r[0]).zfill(6): {"cnt": int(r[1]), "max_d": str(r[2] or "")[:10]} for r in sh_cov}
        ts_sse_rows = []
        for e in ETF_POOL:
            if e["market"] != "sh":
                continue
            st = sh_map.get(e["code"], {"cnt": 0, "max_d": ""})
            if st["cnt"] >= 300 and st["max_d"] >= expected_share_date:
                continue
            s_d = start_str if st["cnt"] < 300 or not st["max_d"] else (datetime.strptime(st["max_d"], "%Y-%m-%d") - timedelta(days=5)).strftime("%Y%m%d")
            try:
                ts_sse_rows.extend(_fetch_shares_from_tushare(e["code"], "sh", s_d, end_str, ts_token))
            except Exception as exc:
                logger.warning("Tushare 上交所 %s 失败: %s", e["code"], exc)
        if ts_sse_rows:
            sse_cnt = _record_share_rows_with_source(ts_sse_rows, "tushare_daily")

    if sse_cnt == 0:
        sse_rep = repair_missing_sse_dates(start_iso, end_iso, daily_recent_days=120)
        sse_cnt = sse_rep["written_rows"]
        sse_repaired_dates = sse_rep["fetched_dates"]

    _emit(85, "szse_shares", "正在自动增量更新深交所 ETF 份额...")
    sz_stats = sync_szse_shares_incremental(start_str, end_str, expected_latest_iso=expected_share_date)
    sz_cnt = sz_stats["tushare_rows"] + sz_stats["daily_rows"] + sz_stats["snapshot_rows"] + sz_stats["quarterly_rows"]

    now_str = datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d %H:%M:%S")
    set_sync_state("last_auto_sync_at", now_str)
    if not get_sync_state("backfill_completed_at", ""):
        set_sync_state("backfill_completed_at", now_str)

    _emit(100, "done", "本地数据已就绪")
    return {
        "status": "ok",
        "cleaned_bad_rows": cleaned,
        "index_rows": idx_res["written"],
        "index_sources": idx_res["sources"],
        "index_errors": idx_res["errors"],
        "kline_rows": kline_cnt,
        "share_rows": sse_cnt + sz_cnt,
        "sse_repaired_dates": sse_repaired_dates,
        "szse_notes": sz_stats["notes"],
        "has_tushare_token": bool(ts_token),
        "expected_price_date": expected_price_date,
        "expected_share_date": expected_share_date,
        "synced_at": now_str,
    }


def run_daily_after_hours_sync(lookback_days: int = 7) -> dict:
    return run_auto_sync_pipeline(days=max(730, lookback_days))


def run_historical_backfill(days: int = 730, sample_weekly_before_days: int = 120) -> dict:
    return run_auto_sync_pipeline(days=days)


def run_data_repair(days: int = 730) -> dict:
    return run_auto_sync_pipeline(days=days)
