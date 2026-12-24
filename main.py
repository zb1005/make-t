import logging
import os
import sys
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import BackgroundTasks, FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from analytics import audit_data_quality, build_history_payload, build_intraday_analysis
from config import BASE_DIR, INDEX_POOL, TZ_NAME
from database import init_db
from fetcher import (
    fetch_intraday_snapshot,
    get_memory_index_rows,
    run_smart_auto_sync,
)
from radar import build_kline_payload, build_radar_snapshot

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("main")

scheduler = BackgroundScheduler(timezone=ZoneInfo(TZ_NAME))
_intraday_cache = {"ts": 0.0, "data": None}
_sync_mutex = threading.Lock()
_sync_state = {
    "running": False,
    "task_type": None,
    "stage": "",
    "progress_pct": 100,
    "last_started_ts": 0.0,
    "last_completed_at": "",
    "last_result": None,
}

_desktop_mutex = threading.Lock()
_desktop_state: dict = {
    "enabled": False,
    "active_wids": set(),
    "ever_connected": False,
    "last_closed_ts": 0.0,
    "on_shutdown": None,
}


def enable_desktop_lifecycle(on_shutdown: Callable[[], None]) -> None:
    with _desktop_mutex:
        _desktop_state["enabled"] = True
        _desktop_state["on_shutdown"] = on_shutdown


def get_desktop_lifecycle_snapshot() -> dict:
    with _desktop_mutex:
        return {
            "enabled": _desktop_state["enabled"],
            "active_count": len(_desktop_state["active_wids"]),
            "ever_connected": _desktop_state["ever_connected"],
            "last_closed_ts": _desktop_state["last_closed_ts"],
        }


def _execute_auto_sync(reason: str = "auto", days: int = 730) -> None:
    def _on_progress(stage: str, pct: int):
        _sync_state["stage"] = stage
        _sync_state["progress_pct"] = pct

    try:
        logger.info("自动数据管家启动 (reason=%s)...", reason)
        result = run_smart_auto_sync(days=days, progress_cb=_on_progress)
        _sync_state["last_result"] = result
        _sync_state["last_completed_at"] = result.get("synced_at", "")
        logger.info("自动数据管家完成 (reason=%s): %s", reason, result)
    except Exception as exc:
        logger.exception("自动数据管家异常 (reason=%s): %s", reason, exc)
        _sync_state["last_result"] = {"status": "error", "error": str(exc)}
        _sync_state["stage"] = "同步遇到短暂网络异常，稍后自动重试"
    finally:
        with _sync_mutex:
            _sync_state["running"] = False


def trigger_auto_sync_async(reason: str = "auto", days: int = 730, min_cooldown_sec: float = 0.0) -> bool:
    with _sync_mutex:
        now_ts = time.time()
        if _sync_state["running"]:
            return False
        if min_cooldown_sec > 0 and (now_ts - _sync_state["last_started_ts"] < min_cooldown_sec):
            return False
        _sync_state["running"] = True
        _sync_state["task_type"] = reason
        _sync_state["stage"] = "正在检查本地历史数据..."
        _sync_state["progress_pct"] = 2
        _sync_state["last_started_ts"] = now_ts

    t = threading.Thread(target=_execute_auto_sync, args=(reason, days), daemon=True)
    t.start()
    return True


def _scheduled_sync_job():
    trigger_auto_sync_async(reason="scheduled", days=730, min_cooldown_sec=300.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    trigger_auto_sync_async(reason="startup", days=730, min_cooldown_sec=0.0)

    scheduler.add_job(_scheduled_sync_job, CronTrigger(day_of_week="mon-fri", hour=8, minute=45))
    scheduler.add_job(_scheduled_sync_job, CronTrigger(day_of_week="mon-fri", hour=15, minute=15))
    scheduler.add_job(_scheduled_sync_job, CronTrigger(day_of_week="mon-fri", hour=19, minute=35))
    scheduler.add_job(_scheduled_sync_job, CronTrigger(day_of_week="mon-fri", hour=21, minute=15))
    scheduler.start()
    logger.info("FastAPI 本地监控服务启动，全自动后台数据同步与定时留存已开启。")
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(title="A股国家队ETF持仓水位与盘中异动雷达", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def _resolve_static_dir() -> Path:
    meipass = getattr(sys, "_MEIPASS", None)
    if meipass:
        bundled = Path(meipass) / "static"
        if bundled.exists():
            return bundled
    local = BASE_DIR / "static"
    local.mkdir(exist_ok=True)
    return local


static_dir = _resolve_static_dir()
app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/")
def serve_frontend():
    index_file = static_dir / "index.html"
    if index_file.exists():
        return FileResponse(index_file)
    return {"message": "未找到 static/index.html"}


@app.get("/radar")
def serve_radar():
    radar_file = static_dir / "radar.html"
    if radar_file.exists():
        return FileResponse(radar_file)
    return {"message": "未找到 static/radar.html"}


@app.get("/api/health")
def api_health():
    return {"status": "ok", "app": "make-t", "pid": os.getpid()}


@app.post("/api/app/window-opened")
def api_window_opened(wid: str = Query(..., min_length=1, max_length=64)):
    with _desktop_mutex:
        _desktop_state["active_wids"].add(wid)
        _desktop_state["ever_connected"] = True
        _desktop_state["last_closed_ts"] = 0.0
        cnt = len(_desktop_state["active_wids"])
    return {"status": "ok", "active_windows": cnt}


@app.post("/api/app/window-closed")
def api_window_closed(wid: str = Query(..., min_length=1, max_length=64)):
    with _desktop_mutex:
        _desktop_state["active_wids"].discard(wid)
        if not _desktop_state["active_wids"]:
            _desktop_state["last_closed_ts"] = time.time()
        cnt = len(_desktop_state["active_wids"])
    return {"status": "ok", "active_windows": cnt}


@app.post("/api/app/shutdown")
def api_app_shutdown():
    cb = None
    with _desktop_mutex:
        cb = _desktop_state.get("on_shutdown")
    if cb:
        threading.Timer(0.2, cb).start()
        return {"status": "shutting_down"}
    return {"status": "ignored"}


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


@app.get("/api/radar/kline")
async def api_radar_kline(
    code: str = Query("159558"),
    period: str = Query("day", pattern="^(day|week|month)$"),
):
    """免 API 密钥历史 K 线接口（日K / 周K / 月K），自动融合盘中最新价。"""
    return await build_kline_payload(code=code, period=period)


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
    need_heal = payload.get("empty") or len(payload.get("indices", {})) < len(INDEX_POOL)
    if need_heal:
        trigger_auto_sync_async(reason="auto_heal", days=730, min_cooldown_sec=180.0)

    payload["sync_running"] = _sync_state["running"]
    payload["sync_stage"] = _sync_state["stage"]
    payload["sync_progress_pct"] = _sync_state["progress_pct"]
    return payload


@app.get("/api/sync/status")
def api_sync_status():
    return {
        "running": _sync_state["running"],
        "task_type": _sync_state["task_type"],
        "stage": _sync_state["stage"],
        "progress_pct": _sync_state["progress_pct"],
        "last_completed_at": _sync_state["last_completed_at"],
        "last_result": _sync_state["last_result"],
    }


@app.post("/api/sync/auto")
@app.post("/api/sync/repair-etfs")
@app.post("/api/sync/daily")
@app.post("/api/sync/backfill")
@app.post("/api/sync/indices")
def api_sync_trigger(background_tasks: BackgroundTasks, days: int = 730):
    started = trigger_auto_sync_async(reason="manual_api", days=days, min_cooldown_sec=0.0)
    return {
        "status": "started" if started else "already_running",
        "stage": _sync_state["stage"],
        "progress_pct": _sync_state["progress_pct"],
    }
