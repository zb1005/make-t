import html
import json
import logging
import os
import re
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

# 单只宽基 ETF 总份额合理区间（亿份），防止单位误判把 100 亿写成 100万亿
MIN_VALID_SHARES_YI = 0.05
MAX_VALID_SHARES_YI = 4000.0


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
    """创建份额来源元数据侧表（不改动既有 database.py / etf_daily 表结构）。"""
    with get_conn() as conn:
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


def _normalize_shares_to_yi(raw_val: float, unit_hint: str = "", default_unit: str = "") -> float:
    """
    结合列名单位提示与量级安全归一化为“亿份”。
    优先信任 unit_hint（如 “总份额(份)” / “基金份额(万份)” / “期末总份额（亿份）”），
    仅在列名未携带单位时才按默认单位或量级推断，并对异常量级直接返回 0 以防污染。
    """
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
            "份额归一化结果超出合理区间 [%.2f, %.2f] 亿份，已丢弃: raw=%s unit=%s -> %s",
            MIN_VALID_SHARES_YI, MAX_VALID_SHARES_YI, raw_val, hint, val,
        )
        return 0.0
    return val


def _record_share_rows_with_source(rows: list[dict], source_tag: str) -> int:
    """
    带来源优先级保护与合理性校验的份额落库函数：
    - 拦截 0 / 负值 / 疑似单位错位 (>4000亿份或 <0.05亿份)
    - 低优先级数据源（如季报锚点）不会覆盖同日高优先级真实日频数据
    """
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
    """清理历史遗留的 0/负值或明显单位错误 (>4000亿份) 的 shares_yi，避免污染图表。"""
    _ensure_source_table()
    with get_conn() as conn:
        bad = conn.execute(
            """
            SELECT trade_date, code, shares_yi FROM etf_daily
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


def _fmt_iso_date(yyyymmdd: str) -> str:
    s = str(yyyymmdd).replace("-", "").strip()
    if len(s) >= 8:
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s


def _get_reference_trading_dates(start_iso: str, end_iso: str) -> list[str]:
    """从 index_daily（或 etf_daily 收盘价）提取真实交易日历，避开法定节假日空查。"""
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
# 上交所 ETF 份额拉取（带重试 + 列名单位识别 + 缺失日补洞）
# ============================================================

def sync_sse_shares_for_date(trade_date_yyyymmdd: str, retries: int = 2) -> list[dict]:
    """拉取指定日期上交所全部 ETF 份额，并过滤出监控池中的上交所 ETF。"""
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
                val = _normalize_shares_to_yi(_safe_float(r[share_col]), unit_hint=str(share_col), default_unit="万份")
                if val > 0:
                    rows.append({
                        "trade_date": date_fmt,
                        "code": r[code_col],
                        "shares_yi": val,
                    })
            return rows
        except Exception as exc:
            if attempt < retries:
                time.sleep(0.8 * (attempt + 1))
            else:
                logger.warning("SSE份额拉取失败 (%s, 已重试%d次): %s", trade_date_yyyymmdd, retries, exc)
    return []


def repair_missing_sse_dates(start_iso: str, end_iso: str, daily_recent_days: int = 120) -> dict:
    """按真实交易日历定向补齐上交所 ETF 缺失份额日期（避免节假日盲查，并补齐漏抓周五）。"""
    sse_codes = [e["code"] for e in ETF_POOL if e["market"] == "sh"]
    if not sse_codes:
        return {"fetched_dates": 0, "written_rows": 0}

    trading_dates = _get_reference_trading_dates(start_iso, end_iso)
    if not trading_dates:
        return {"fetched_dates": 0, "written_rows": 0}

    cutoff_iso = (datetime.now(ZoneInfo(TZ_NAME)) - timedelta(days=daily_recent_days)).strftime("%Y-%m-%d")

    # 近 daily_recent_days 逐日检查；更早区间按每个 ISO 周选取最后一个交易日（自动兼容长假）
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

    # 查询已有有效日频记录的 (date, code)
    with get_conn() as conn:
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

    missing_dates = [d for d in target_dates if not all(c in has_map.get(d, set()) for c in sse_codes)]
    total_written = 0
    for d in missing_dates:
        rows = sync_sse_shares_for_date(d.replace("-", ""), retries=2)
        if rows:
            total_written += _record_share_rows_with_source(rows, "sse_daily")
        time.sleep(0.35)

    return {"fetched_dates": len(missing_dates), "written_rows": total_written}


# ============================================================
# 深交所 ETF 份额拉取（Tushare全量日频 / SZSE严格验真 / 东财官方季报锚点 + 当日快照）
# ============================================================

def _fetch_shares_from_tushare(code: str, market: str, start_yyyymmdd: str, end_yyyymmdd: str, token: str) -> list[dict]:
    """若配置了环境变量 TUSHARE_TOKEN，直连 Tushare Pro fund_share 获取交易所级全量历史日频份额。"""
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
    i_dt = fields.index("trade_date")
    i_sh = fields.index("fd_share")
    rows = []
    for it in items:
        d_raw = str(it[i_dt])
        val = _normalize_shares_to_yi(_safe_float(it[i_sh]), unit_hint="万份")
        if val > 0 and len(d_raw) == 8:
            rows.append({"trade_date": _fmt_iso_date(d_raw), "code": code, "shares_yi": val})
    return rows


def _fetch_szse_quarterly_em(code: str, start_iso: str, end_iso: str) -> list[dict]:
    """
    零密钥兜底：拉取东方财富天天基金官方定期报告披露的《规模变动》表（季报期末总份额，100%官方公告数据）。
    注意：仅写入真实报告期期末日期并标记为 em_quarterly_anchor，绝不伪造每日插值流水！
    """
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

    # 定位包含“期末总份额”或“总份额”的表格
    tables = re.findall(r"<table[^>]*>.*?</table>", raw_html, flags=re.S | re.I)
    target_tbl = next((t for t in tables if "总份额" in t), "")
    if not target_tbl:
        return []

    def _strip_tags(s: str) -> str:
        txt = re.sub(r"<[^>]+>", "", s)
        return html.unescape(txt).strip()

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
        val = _normalize_shares_to_yi(_safe_float(tds[share_idx]), unit_hint=share_unit, default_unit="亿份")
        if val > 0:
            parsed.append({"trade_date": d_str, "code": code, "shares_yi": val})

    if not parsed:
        return []
    parsed.sort(key=lambda x: x["trade_date"])

    # 保留区间内全部季报点，并额外保留区间起点前最近 1 个季报锚点以便图表首部对齐
    before = [x for x in parsed if x["trade_date"] < start_iso]
    in_range = [x for x in parsed if start_iso <= x["trade_date"] <= end_iso]
    result = (before[-1:] if before else []) + in_range
    return result


def _parse_szse_json_payload(payload: list | dict, sz_codes: set[str], fallback_date: str) -> tuple[list[dict], str]:
    """解析深交所 ShowReport JSON，返回 (rows, detected_date_iso)。"""
    blocks = payload if isinstance(payload, list) else [payload]
    rows = []
    detected_date = ""
    for block in blocks:
        if not isinstance(block, dict):
            continue
        meta = block.get("metadata") or {}
        subname = str(meta.get("subname", ""))
        m_sub = re.search(r"(\d{4}-\d{2}-\d{2})", subname)
        if m_sub:
            detected_date = m_sub.group(1)
        cols_map = meta.get("cols") or {}
        share_key = next((k for k, v in cols_map.items() if "份额" in str(v)), None)
        code_key = next((k for k, v in cols_map.items() if "代码" in str(v)), None)
        date_key = next((k for k, v in cols_map.items() if "日期" in str(v)), None)
        unit_hint = str(cols_map.get(share_key, "")) if share_key else ""
        if not code_key or not share_key:
            continue
        for item in (block.get("data") or []):
            raw_code = re.sub(r"<[^>]+>", "", str(item.get(code_key, ""))).strip().zfill(6)
            if raw_code not in sz_codes:
                continue
            d_raw = re.sub(r"<[^>]+>", "", str(item.get(date_key, ""))).strip() if date_key else ""
            d_str = d_raw[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", d_raw) else (detected_date or fallback_date)
            val = _normalize_shares_to_yi(_safe_float(item.get(share_key)), unit_hint=unit_hint, default_unit="份")
            if val > 0:
                rows.append({"trade_date": d_str, "code": raw_code, "shares_yi": val})
    return rows, detected_date


def _probe_szse_history_date_support(sz_codes: set[str], sample_past_iso: str, today_snapshot_map: dict[str, float]) -> bool:
    """
    严格验证深交所 CATALOGID=1945 是否真的返回指定历史日期数据（绝不把当日快照误标为历史日期！）。
    """
    url = f"{QUOTE_SCHEME}://{SZSE_HOST}/api/report/ShowReport/data"
    headers = {"Referer": f"{QUOTE_SCHEME}://{SZSE_HOST}/market/fund/list/etfList/index.html", "User-Agent": "Mozilla/5.0"}
    params = {"SHOWTYPE": "JSON", "CATALOGID": "1945", "TABKEY": "tab1", "txtQueryDate": sample_past_iso, "PAGENO": "1"}
    try:
        with httpx.Client(timeout=8.0) as client:
            resp = client.get(url, params=params, headers=headers)
            resp.raise_for_status()
            payload = resp.json()
        rows, detected_date = _parse_szse_json_payload(payload, sz_codes, fallback_date="")
        if detected_date == sample_past_iso:
            return True
        # 如果返回数据里份额与今日完全相同，则说明接口忽略了历史日期参数，只返回最新快照
        if rows and today_snapshot_map:
            diffs = [
                abs(r["shares_yi"] - today_snapshot_map[r["code"]])
                for r in rows if r["code"] in today_snapshot_map
            ]
            if diffs and max(diffs) > 0.05 and detected_date != datetime.now(ZoneInfo(TZ_NAME)).strftime("%Y-%m-%d"):
                return True
    except Exception as exc:
        logger.warning("SZSE 历史日期探测失败: %s", exc)
    return False


def sync_szse_shares_range(start_yyyymmdd: str, end_yyyymmdd: str, enable_quarterly_fallback: bool = True) -> dict:
    """
    深交所 ETF 份额分层同步（严禁把当日快照冒充历史日期）：
    1. 若配置 TUSHARE_TOKEN -> 拉取 Tushare Pro fund_share 全量真实日频
    2. 尝试 AKShare fund_scale_daily_szse（仅当函数存在且返回多日数据）
    3. 始终拉取 AKShare fund_etf_scale_szse() 当日最新官方快照（随每日调度自然积累日频）
    4. 若历史日频仍缺失且开启兜底 -> 拉取东方财富官方季报《规模变动》锚点（标记为 em_quarterly_anchor）
    """
    sz_etfs = [e for e in ETF_POOL if e["market"] == "sz"]
    sz_codes = {e["code"] for e in sz_etfs}
    start_iso = _fmt_iso_date(start_yyyymmdd)
    end_iso = _fmt_iso_date(end_yyyymmdd)
    stats = {"tushare_rows": 0, "daily_rows": 0, "snapshot_rows": 0, "quarterly_rows": 0, "notes": []}

    if not sz_codes:
        return stats

    # 1) Tushare Pro（若用户配置了 Token）
    ts_token = os.getenv("TUSHARE_TOKEN", "").strip()
    if ts_token:
        ts_rows = []
        for e in sz_etfs:
            try:
                ts_rows.extend(_fetch_shares_from_tushare(e["code"], "sz", start_yyyymmdd, end_yyyymmdd, ts_token))
            except Exception as exc:
                logger.warning("Tushare 拉取 %s 失败: %s", e["code"], exc)
        if ts_rows:
            stats["tushare_rows"] = _record_share_rows_with_source(ts_rows, "tushare_daily")
            stats["notes"].append(f"Tushare深交所全量日频 {stats['tushare_rows']} 条")

    # 2) AKShare fund_scale_daily_szse（如果用户环境版本支持）
    if stats["tushare_rows"] == 0 and hasattr(ak, "fund_scale_daily_szse"):
        try:
            df = ak.fund_scale_daily_szse(start_date=start_yyyymmdd, end_date=end_yyyymmdd)
            if df is not None and not df.empty:
                code_col = _find_col(df, ["基金代码", "证券代码", "代码"])
                date_col = _find_col(df, ["日期", "交易日期"])
                share_col = _find_col(df, ["基金份额", "总份额", "份额", "规模"])
                if code_col and share_col and date_col:
                    df = df.copy()
                    df[code_col] = df[code_col].astype(str).str.zfill(6)
                    sub = df[df[code_col].isin(sz_codes)]
                    rows = []
                    for _, r in sub.iterrows():
                        d_str = _fmt_iso_date(str(r[date_col])[:10])
                        val = _normalize_shares_to_yi(_safe_float(r[share_col]), unit_hint=str(share_col), default_unit="份")
                        if val > 0 and len(d_str) == 10:
                            rows.append({"trade_date": d_str, "code": r[code_col], "shares_yi": val})
                    distinct_dates = {x["trade_date"] for x in rows}
                    if len(distinct_dates) >= 5:
                        stats["daily_rows"] = _record_share_rows_with_source(rows, "szse_daily")
                        stats["notes"].append(f"SZSE历史日频 {stats['daily_rows']} 条")
        except Exception as exc:
            logger.warning("SZSE历史份额接口异常，转入快照+官方季报锚点策略: %s", exc)

    # 3) 当日最新官方快照（fund_etf_scale_szse）
    snap_map: dict[str, float] = {}
    if hasattr(ak, "fund_etf_scale_szse"):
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
                        val = _normalize_shares_to_yi(_safe_float(r[share_col]), unit_hint=str(share_col), default_unit="份")
                        if val > 0:
                            snap_map[r[code_col]] = val
                            snap_rows.append({"trade_date": d_str, "code": r[code_col], "shares_yi": val})
                    if snap_rows:
                        stats["snapshot_rows"] = _record_share_rows_with_source(snap_rows, "szse_snapshot")
                        stats["notes"].append(f"SZSE最新快照 {stats['snapshot_rows']} 条")
        except Exception as exc:
            logger.warning("SZSE当日份额快照失败: %s", exc)

    # 4) 深交所历史接口验真（仅在尚未拉到日频时探测一次）
    if stats["tushare_rows"] == 0 and stats["daily_rows"] == 0:
        ref_dates = _get_reference_trading_dates(start_iso, end_iso)
        if len(ref_dates) >= 20:
            probe_iso = ref_dates[-15]
            supports_hist = _probe_szse_history_date_support(sz_codes, probe_iso, snap_map)
            if not supports_hist:
                stats["notes"].append("SZSE公开接口仅提供当日快照（未开放历史日期回溯）")

    # 5) 东财官方定期报告季报锚点（让深交所ETF历史不再空白/触底，同时不伪造虚假日内申赎）
    if enable_quarterly_fallback and stats["tushare_rows"] == 0 and stats["daily_rows"] == 0:
        q_rows = []
        for e in sz_etfs:
            q_rows.extend(_fetch_szse_quarterly_em(e["code"], start_iso, end_iso))
            time.sleep(0.15)
        if q_rows:
            stats["quarterly_rows"] = _record_share_rows_with_source(q_rows, "em_quarterly_anchor")
            stats["notes"].append(f"东财官方季报总份额锚点 {stats['quarterly_rows']} 条")

    return stats


# ============================================================
# ETF 日线 K 线（3 层容错：AKShare东财 -> 东财HTTP -> 新浪收盘价兜底）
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


def sync_etf_klines(start_yyyymmdd: str, end_yyyymmdd: str) -> int:
    """拉取 9 只 ETF 的收盘价与日成交额（多源容错，防东财限流导致缺 K 线）。"""
    start_iso = _fmt_iso_date(start_yyyymmdd)
    end_iso = _fmt_iso_date(end_yyyymmdd)
    all_rows = []
    for e in ETF_POOL:
        code, market = e["code"], e["market"]
        rows = []
        try:
            df = ak.fund_etf_hist_em(
                symbol=code, period="daily", start_date=start_yyyymmdd, end_date=end_yyyymmdd, adjust="",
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
                rows = _fetch_etf_kline_em_http(code, market, start_yyyymmdd, end_yyyymmdd)
            except Exception as exc:
                logger.warning("东财HTTP ETF日线失败 %s: %s", code, exc)

        if not rows:
            try:
                rows = _fetch_etf_close_sina(code, market, start_iso, end_iso)
                logger.info("ETF %s 已降级使用新浪收盘价补齐 %d 条", code, len(rows))
            except Exception as exc:
                logger.warning("新浪 ETF日线兜底失败 %s: %s", code, exc)

        all_rows.extend(rows)
        time.sleep(0.18)
    return upsert_etf_rows(all_rows)


# ============================================================
# 三大指数日线拉取（4层多源容错 + 诊断输出 + 内存兜底）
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


def sync_indices_daily_verbose(start_yyyymmdd: str, end_yyyymmdd: str) -> dict:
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


# ============================================================
# 综合同步 / 历史回填 / 数据体检定向修复任务
# ============================================================

def run_daily_after_hours_sync(lookback_days: int = 7) -> dict:
    """盘后增量同步任务：补齐近 N 天 ETF 份额、ETF 日线成交额与三大指数收盘价。"""
    _ensure_source_table()
    now = datetime.now(ZoneInfo(TZ_NAME))
    start_dt = now - timedelta(days=lookback_days)
    start_str, end_str = start_dt.strftime("%Y%m%d"), now.strftime("%Y%m%d")

    kline_cnt = sync_etf_klines(start_str, end_str)
    idx_res = sync_indices_daily_verbose(start_str, end_str)

    sse_rows = []
    cur = start_dt
    while cur <= now:
        if cur.weekday() < 5:
            sse_rows.extend(sync_sse_shares_for_date(cur.strftime("%Y%m%d"), retries=1))
            time.sleep(0.3)
        cur += timedelta(days=1)
    sse_cnt = _record_share_rows_with_source(sse_rows, "sse_daily")

    sz_stats = sync_szse_shares_range(start_str, end_str, enable_quarterly_fallback=False)
    sz_cnt = sz_stats["tushare_rows"] + sz_stats["daily_rows"] + sz_stats["snapshot_rows"]

    return {
        "status": "ok",
        "range": f"{start_str}~{end_str}",
        "kline_rows": kline_cnt,
        "index_rows": idx_res["written"],
        "index_sources": idx_res["sources"],
        "share_rows": sse_cnt + sz_cnt,
        "szse_notes": sz_stats["notes"],
        "synced_at": now.strftime("%Y-%m-%d %H:%M:%S"),
    }


def run_historical_backfill(days: int = 730, sample_weekly_before_days: int = 120) -> dict:
    """
    冷启动 2 年历史回填：
    - 全部日线 K 线与三大指数全量日频回填（多源容错）
    - 若配置 TUSHARE_TOKEN -> 一次性补齐全部 9 只 ETF 真日频
    - 否则上交所按真实交易日历补齐（近120天逐日、更早按每周最后交易日）
    - 深交所自动拉取最新快照 + 东方财富官方季报总份额锚点（严禁拿当日快照冒充历史）
    """
    _ensure_source_table()
    cleaned = cleanup_invalid_share_rows()
    now = datetime.now(ZoneInfo(TZ_NAME))
    start_dt = now - timedelta(days=days)
    start_str, end_str = start_dt.strftime("%Y%m%d"), now.strftime("%Y%m%d")
    start_iso, end_iso = start_dt.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")

    idx_res = sync_indices_daily_verbose(start_str, end_str)
    kline_cnt = sync_etf_klines(start_str, end_str)

    sse_cnt = 0
    ts_token = os.getenv("TUSHARE_TOKEN", "").strip()
    if ts_token:
        sse_ts_rows = []
        for e in ETF_POOL:
            if e["market"] == "sh":
                try:
                    sse_ts_rows.extend(_fetch_shares_from_tushare(e["code"], "sh", start_str, end_str, ts_token))
                except Exception as exc:
                    logger.warning("Tushare 上交所 %s 失败: %s", e["code"], exc)
        if sse_ts_rows:
            sse_cnt = _record_share_rows_with_source(sse_ts_rows, "tushare_daily")

    if sse_cnt == 0:
        sse_rep = repair_missing_sse_dates(start_iso, end_iso, daily_recent_days=sample_weekly_before_days)
        sse_cnt = sse_rep["written_rows"]

    sz_stats = sync_szse_shares_range(start_str, end_str, enable_quarterly_fallback=True)
    share_cnt = sse_cnt + sz_stats["tushare_rows"] + sz_stats["daily_rows"] + sz_stats["snapshot_rows"] + sz_stats["quarterly_rows"]

    return {
        "status": "backfill_complete",
        "cleaned_bad_rows": cleaned,
        "kline_rows": kline_cnt,
        "index_rows": idx_res["written"],
        "index_sources": idx_res["sources"],
        "share_rows": share_cnt,
        "szse_notes": sz_stats["notes"],
        "synced_at": now.strftime("%Y-%m-%d %H:%M:%S"),
    }


def run_data_repair(days: int = 730) -> dict:
    """一键数据体检与定向修复（不重抓已完整的日期，仅补缺失 K 线、SSE 漏抓交易日、SZSE 官方季报锚点或 Tushare 全量日频）。"""
    _ensure_source_table()
    cleaned = cleanup_invalid_share_rows()
    now = datetime.now(ZoneInfo(TZ_NAME))
    start_dt = now - timedelta(days=days)
    start_str, end_str = start_dt.strftime("%Y%m%d"), now.strftime("%Y%m%d")
    start_iso, end_iso = start_dt.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")

    idx_res = sync_indices_daily_verbose(start_str, end_str)
    kline_cnt = sync_etf_klines(start_str, end_str)

    sse_rep = {"fetched_dates": 0, "written_rows": 0}
    ts_token = os.getenv("TUSHARE_TOKEN", "").strip()
    if ts_token:
        ts_all = []
        for e in ETF_POOL:
            if e["market"] == "sh":
                try:
                    ts_all.extend(_fetch_shares_from_tushare(e["code"], "sh", start_str, end_str, ts_token))
                except Exception as exc:
                    logger.warning("Tushare 修复 %s 失败: %s", e["code"], exc)
        if ts_all:
            sse_rep["written_rows"] = _record_share_rows_with_source(ts_all, "tushare_daily")
    if sse_rep["written_rows"] == 0:
        sse_rep = repair_missing_sse_dates(start_iso, end_iso, daily_recent_days=120)

    sz_stats = sync_szse_shares_range(start_str, end_str, enable_quarterly_fallback=True)
    total_shares = sse_rep["written_rows"] + sz_stats["tushare_rows"] + sz_stats["daily_rows"] + sz_stats["snapshot_rows"] + sz_stats["quarterly_rows"]

    return {
        "status": "repair_complete",
        "cleaned_bad_rows": cleaned,
        "kline_rows": kline_cnt,
        "index_rows": idx_res["written"],
        "sse_repaired_dates": sse_rep["fetched_dates"],
        "sse_written_rows": sse_rep["written_rows"],
        "szse_notes": sz_stats["notes"],
        "share_rows": total_shares,
        "has_tushare_token": bool(ts_token),
        "synced_at": now.strftime("%Y-%m-%d %H:%M:%S"),
    }
