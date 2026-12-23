import sqlite3
from contextlib import contextmanager
from datetime import datetime
from typing import Iterable
from zoneinfo import ZoneInfo

from config import DB_PATH, TZ_NAME


@contextmanager
def get_conn():
    conn = sqlite3.connect(str(DB_PATH), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def init_db() -> None:
    with get_conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS etf_daily (
                trade_date   TEXT NOT NULL,
                code         TEXT NOT NULL,
                shares_yi    REAL,          -- 基金总份额（亿份）
                close_price  REAL,          -- 收盘价（元）
                amount_yi    REAL,          -- 日成交额（亿元）
                updated_at   TEXT NOT NULL,
                PRIMARY KEY (trade_date, code)
            );

            CREATE TABLE IF NOT EXISTS index_daily (
                trade_date   TEXT NOT NULL,
                symbol       TEXT NOT NULL, -- sh000300 / sz399006 / sh000688
                close_price  REAL NOT NULL,
                pct_chg      REAL,
                updated_at   TEXT NOT NULL,
                PRIMARY KEY (trade_date, symbol)
            );

            CREATE INDEX IF NOT EXISTS idx_etf_date ON etf_daily (trade_date);
            CREATE INDEX IF NOT EXISTS idx_index_date ON index_daily (trade_date);
            """
        )


def upsert_etf_rows(rows: Iterable[dict]) -> int:
    now = datetime.now(ZoneInfo(TZ_NAME)).isoformat(timespec="seconds")
    payload = [
        (
            r["trade_date"],
            r["code"],
            r.get("shares_yi"),
            r.get("close_price"),
            r.get("amount_yi"),
            now,
        )
        for r in rows
    ]
    if not payload:
        return 0
    with get_conn() as conn:
        conn.executemany(
            """
            INSERT INTO etf_daily (trade_date, code, shares_yi, close_price, amount_yi, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(trade_date, code) DO UPDATE SET
                shares_yi   = COALESCE(excluded.shares_yi, etf_daily.shares_yi),
                close_price = COALESCE(excluded.close_price, etf_daily.close_price),
                amount_yi   = COALESCE(excluded.amount_yi, etf_daily.amount_yi),
                updated_at  = excluded.updated_at;
            """,
            payload,
        )
    return len(payload)


def upsert_index_rows(rows: Iterable[dict]) -> int:
    now = datetime.now(ZoneInfo(TZ_NAME)).isoformat(timespec="seconds")
    payload = [
        (r["trade_date"], r["symbol"], r["close_price"], r.get("pct_chg"), now)
        for r in rows
    ]
    if not payload:
        return 0
    with get_conn() as conn:
        conn.executemany(
            """
            INSERT INTO index_daily (trade_date, symbol, close_price, pct_chg, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(trade_date, symbol) DO UPDATE SET
                close_price = excluded.close_price,
                pct_chg     = excluded.pct_chg,
                updated_at  = excluded.updated_at;
            """,
            payload,
        )
    return len(payload)


def get_avg_amount_20d() -> dict[str, float]:
    """获取每只ETF近20个交易日的日均成交额（亿元），作为盘中放量基准。"""
    with get_conn() as conn:
        rows = conn.execute(
            """
            WITH ranked AS (
                SELECT code, amount_yi,
                       ROW_NUMBER() OVER (PARTITION BY code ORDER BY trade_date DESC) AS rn
                FROM etf_daily
                WHERE amount_yi IS NOT NULL AND amount_yi > 0
            )
            SELECT code, AVG(amount_yi) AS avg_amt
            FROM ranked
            WHERE rn <= 20
            GROUP BY code;
            """
        ).fetchall()
    return {r["code"]: round(float(r["avg_amt"]), 3) for r in rows}


def get_latest_shares_map() -> dict[str, dict]:
    """获取每只ETF最新一天的份额与收盘价。"""
    with get_conn() as conn:
        rows = conn.execute(
            """
            WITH ranked AS (
                SELECT trade_date, code, shares_yi, close_price, amount_yi,
                       ROW_NUMBER() OVER (PARTITION BY code ORDER BY trade_date DESC) AS rn
                FROM etf_daily
                WHERE shares_yi IS NOT NULL
            )
            SELECT trade_date, code, shares_yi, close_price, amount_yi
            FROM ranked WHERE rn = 1;
            """
        ).fetchall()
    return {r["code"]: dict(r) for r in rows}
