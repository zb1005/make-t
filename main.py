import logging
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import BackgroundTasks, FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from analytics import audit_data_quality, build_history_payload, build_intraday_analysis
from config import BASE_DIR, INDEX_POOL, TZ_NAME
from database import get_conn, init_db
from fetcher import (
    fetch_intraday_snapshot,
    get_memory_index_rows,
    run_daily_after_hours_sync,
    run_data_repair,
    run_historical_backfill,
    sync_indices_daily_verbose,
)
from radar import build_radar_snapshot

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("main")

scheduler = BackgroundScheduler(timezone=ZoneInfo(TZ_NAME))
_intraday_cache = {"ts": 0.0, "data": None}
_sync_lock = {"running": False, "last_result": None, "task_type": None}
_idx_repair_mutex = threading.Lock()
_idx_repair_state = {
    "last_attempt_ts": 0.0,
    "last_written": 0,
    "last_fetched": 0,
    "sources": {},
    "errors": {},
    "db_error": "",
}


def _scheduled_daily_job():
    if _sync_lock["running"]:
        return
    _sync_lock["running"] = True
    _sync_lock["task_type"] = "daily"
    try:
        logger.info("定时任务触发：开始盘后份额与指数落库...")
        _sync_lock["last_result"] = run_daily_after_hours_sync(lookback_days=5)
        logger.info("盘后同步完成：%s", _sync_lock["last_result"])
    except Exception as exc:
        logger.exception("盘后同步异常: %s", exc)
        _sync_lock["last_result"] = {"status": "error", "error": str(exc)}
    finally:
        _sync_lock["running"] = False


def _run_index_repair(days: int = 1100, force: bool = False) -> dict:
    """线程安全地补齐三大指数历史日线（带 20 秒防抖），确保刷新页面即可自愈。"""
    with _idx_repair_mutex:
        now_ts = time.time()
        if not force and (now_ts - _idx_repair_state["last_attempt_ts"] < 20.0):
            return dict(_idx_repair_state)
        _idx_repair_state["last_attempt_ts"] = now_ts
        now = datetime.now(ZoneInfo(TZ_NAME))
        start_str = (now - timedelta(days=days)).strftime("%Y%m%d")
        end_str = now.strftime("%Y%m%d")
        res = sync_indices_daily_verbose(start_str, end_str)
        _idx_repair_state.update({
            "last_written": res["written"],
            "last_fetched": res["fetched_rows"],
            "sources": res["sources"],
            "errors": res["errors"],
            "db_error": res["db_error"],
        })
        return res


def _auto_repair_missing_indices():
    """启动自检：若三大指数历史数据缺失，自动在后台补齐近 3 年指数日线。"""
    try:
        with get_conn() as conn:
            sym_cnt = conn.execute("SELECT COUNT(DISTINCT symbol) FROM index_daily").fetchone()[0]
            row_cnt = conn.execute("SELECT COUNT(*) FROM index_daily").fetchone()[0]
        if sym_cnt < len(INDEX_POOL) or row_cnt < 300:
            res = _run_index_repair(days=1100, force=True)
            logger.info(
                "启动自检：三大指数补齐结果 written=%d fetched=%d sources=%s errors=%s db_error=%s",
                res["written"], res["fetched_rows"], res["sources"], res["errors"], res["db_error"],
            )
    except Exception as exc:
        logger.warning("启动自检补齐三大指数失败: %s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    threading.Thread(target=_auto_repair_missing_indices, daemon=True).start()
    scheduler.add_job(_scheduled_daily_job, CronTrigger(day_of_week="mon-fri", hour=19, minute=30))
    scheduler.add_job(_scheduled_daily_job, CronTrigger(day_of_week="mon-fri", hour=8, minute=40))
    scheduler.start()
    logger.info("FastAPI 本地监控服务启动，APScheduler 定时调度已就绪。")
    yield
    scheduler.shutdown()


app = FastAPI(title="A股国家队ETF实时监控与盘中异动雷达", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

static_dir = BASE_DIR / "static"
static_dir.mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/")
def serve_frontend():
    index_file = static_dir / "index.html"
    if index_file.exists():
        return FileResponse(index_file)
    return {"message": "未找到 static/index.html，请确认前端文件已就位"}


@app.get("/radar")
def serve_radar():
    radar_file = static_dir / "radar.html"
    if radar_file.exists():
        return FileResponse(radar_file)
    return {"message": "未找到 static/radar.html"}


@app.get("/api/radar/snapshot")
async def api_radar_snapshot(
    codes: str = Query("159558,159530,562500,588000,510300"),
    surge_pct: float = Query(0.65, ge=0.2, le=5.0),
    drop_pct: float = Query(0.65, ge=0.2, le=5.0),
    stall_gain: float = Query(0.80, ge=0.2, le=8.0),
    vol_mult: float = Query(1.8, ge=1.0, le=10.0),
    cooldown_min: int = Query(8, ge=1, le=60),
):
    code_list = [c.strip() for c in codes.split(",") if c.strip()]
    return await build_radar_snapshot(
        codes=code_list,
        surge_pct=surge_pct,
        drop_pct=drop_pct,
        stall_gain=stall_gain,
        vol_mult=vol_mult,
        cooldown_min=cooldown_min,
    )


@app.get("/api/intraday")
async def api_intraday():
    now_ts = time.time()
    if _intraday_cache["data"] and (now_ts - _intraday_cache["ts"] < 5.0):
        return _intraday_cache["data"]

    snapshot = await fetch_intraday_snapshot()
    result = build_intraday_analysis(snapshot)
    _intraday_cache["ts"] = now_ts
    _intraday_cache["data"] = result
    return result


@app.get("/api/data-quality")
def api_data_quality(range_key: str = Query("2y", pattern="^(6m|1y|2y|all)$")):
    """返回 9 只国家队核心 ETF 的份额完整度、K 线完整度与数据源体检报告。"""
    return audit_data_quality(range_key=range_key)


@app.get("/api/history")
def api_history(
    range_key: str = Query("2y", pattern="^(6m|1y|2y|all)$"),
    code: str = Query("ALL"),
):
    payload = build_history_payload(
        range_key=range_key,
        focus_code=code,
        fallback_rows=get_memory_index_rows(),
    )
    if not payload.get("empty") and len(payload.get("indices", {})) < len(INDEX_POOL):
        _run_index_repair(days=1100, force=False)
        payload = build_history_payload(
            range_key=range_key,
            focus_code=code,
            fallback_rows=get_memory_index_rows(),
        )
    payload["index_debug"] = {
        "counts": payload.get("index_counts", {}),
        "sources": _idx_repair_state["sources"],
        "errors": _idx_repair_state["errors"],
        "db_error": _idx_repair_state["db_error"],
    }
    return payload


@app.post("/api/sync/indices")
def api_sync_indices(days: int = 1100):
    res = _run_index_repair(days=days, force=True)
    return {
        "status": "ok" if res.get("fetched_rows", 0) > 0 else "error",
        "index_rows": res.get("written", 0),
        "fetched_rows": res.get("fetched_rows", 0),
        "sources": res.get("sources", {}),
        "errors": res.get("errors", {}),
        "db_error": res.get("db_error", ""),
        "range": res.get("range", ""),
    }


@app.post("/api/sync/repair-etfs")
def api_sync_repair_etfs(background_tasks: BackgroundTasks, days: int = 730):
    """定向体检修复：清理异常值、补齐上交所漏抓日、为深交所拉取官方季报锚点（或 Tushare 全量日频）。"""
    if _sync_lock["running"]:
        return {"status": "already_running", "task_type": _sync_lock["task_type"]}

    def _task():
        _sync_lock["running"] = True
        _sync_lock["task_type"] = "repair"
        try:
            _sync_lock["last_result"] = run_data_repair(days=days)
        except Exception as exc:
            logger.exception("ETF 数据体检修复异常: %s", exc)
            _sync_lock["last_result"] = {"status": "error", "error": str(exc)}
        finally:
            _sync_lock["running"] = False

    background_tasks.add_task(_task)
    return {"status": "started", "message": "正在后台执行 ETF 数据体检与定向修复（约 15-45 秒）..."}


@app.post("/api/sync/daily")
def api_sync_daily(background_tasks: BackgroundTasks):
    if _sync_lock["running"]:
        return {"status": "already_running", "task_type": _sync_lock["task_type"]}
    background_tasks.add_task(_scheduled_daily_job)
    return {"status": "started", "message": "盘后份额与指数同步已在后台启动"}


@app.post("/api/sync/backfill")
def api_sync_backfill(background_tasks: BackgroundTasks, days: int = 730):
    if _sync_lock["running"]:
        return {"status": "already_running", "task_type": _sync_lock["task_type"]}

    def _task():
        _sync_lock["running"] = True
        _sync_lock["task_type"] = "backfill"
        try:
            _sync_lock["last_result"] = run_historical_backfill(days=days)
        except Exception as exc:
            logger.exception("历史回填异常: %s", exc)
            _sync_lock["last_result"] = {"status": "error", "error": str(exc)}
        finally:
            _sync_lock["running"] = False

    background_tasks.add_task(_task)
    return {"status": "started", "message": f"正在后台回填近 {days} 天历史数据，可通过 /api/sync/status 查看进度"}


@app.get("/api/sync/status")
def api_sync_status():
    return _sync_lock
