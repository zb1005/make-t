import logging
import threading
import time
from contextlib import asynccontextmanager
from zoneinfo import ZoneInfo

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from fastapi import BackgroundTasks, FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from analytics import audit_data_quality, build_history_payload, build_intraday_analysis
from config import BASE_DIR, INDEX_POOL, TZ_NAME
from database import init_db
from fetcher import (
    ensure_meta_tables,
    fetch_intraday_snapshot,
    get_memory_index_rows,
    get_sync_state,
    load_last_intraday_snapshot,
    run_auto_sync_pipeline,
)
from radar import build_radar_snapshot

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("main")

scheduler = BackgroundScheduler(timezone=ZoneInfo(TZ_NAME))
_intraday_cache = {"ts": 0.0, "data": None}
_sync_mutex = threading.Lock()
_sync_state = {
    "running": False,
    "task_type": None,
    "stage": "idle",
    "progress_pct": 0,
    "message": "就绪",
    "last_completed_at": "",
    "last_attempt_ts": 0.0,
    "last_result": None,
    "last_error": "",
}


def _update_progress(pct: int, stage: str, msg: str) -> None:
    _sync_state["progress_pct"] = int(pct)
    _sync_state["stage"] = stage
    _sync_state["message"] = msg


def _execute_auto_sync(trigger: str = "auto", days: int = 730) -> None:
    """单实例并发锁保护的全自动增量留存流水线（不会重复并发抓取）。"""
    with _sync_mutex:
        if _sync_state["running"]:
            return
        _sync_state["running"] = True
        _sync_state["task_type"] = trigger
        _sync_state["stage"] = "starting"
        _sync_state["progress_pct"] = 2
        _sync_state["message"] = "正在启动自动数据校验与增量同步..."
        _sync_state["last_attempt_ts"] = time.time()
        _sync_state["last_error"] = ""

    try:
        logger.info("自动同步启动 (trigger=%s, days=%d)", trigger, days)
        result = run_auto_sync_pipeline(days=days, progress_cb=_update_progress)
        _sync_state["last_result"] = result
        _sync_state["last_completed_at"] = result.get("synced_at", "")
        _sync_state["stage"] = "done"
        _sync_state["progress_pct"] = 100
        _sync_state["message"] = "本地数据已自动更新并留存"
        logger.info("自动同步完成: %s", result)
    except Exception as exc:
        logger.exception("自动同步异常 (%s): %s", trigger, exc)
        _sync_state["last_error"] = str(exc)
        _sync_state["last_result"] = {"status": "error", "error": str(exc)}
        _sync_state["stage"] = "error"
        _sync_state["message"] = f"自动更新遇到波动：{exc}"
    finally:
        with _sync_mutex:
            _sync_state["running"] = False


def _trigger_auto_sync_async(trigger: str = "auto", cooldown_sec: int = 600, force: bool = False) -> bool:
    """非阻塞触发后台全自动补齐/增量更新（带防抖冷却，避免重复请求外部接口）。"""
    if _sync_state["running"]:
        return False
    if not force and (time.time() - _sync_state["last_attempt_ts"] < cooldown_sec):
        return False
    threading.Thread(target=_execute_auto_sync, args=(trigger, 730), daemon=True).start()
    return True


def _scheduled_auto_job() -> None:
    _trigger_auto_sync_async(trigger="schedule", cooldown_sec=60, force=True)


def _scheduled_gentle_catchup() -> None:
    """后台静默补漏：若电脑此前休眠错过定时任务，每 30 分钟轻检查一次增量。"""
    _trigger_auto_sync_async(trigger="catchup", cooldown_sec=1500, force=False)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    ensure_meta_tables()
    _sync_state["last_completed_at"] = get_sync_state("last_auto_sync_at", "")
    # 启动即全自动执行：清理脏值 -> 校验/补齐三大指数 -> ETF K线增量 -> SSE补洞 -> SZSE快照+季报锚点
    _trigger_auto_sync_async(trigger="startup", cooldown_sec=0, force=True)
    # 自动定时任务：开盘前查漏补缺 + 收盘后 K 线/指数 + 晚间份额披露 + 每 30 分钟休眠恢复轻巡检
    scheduler.add_job(_scheduled_auto_job, CronTrigger(day_of_week="mon-fri", hour=8, minute=40))
    scheduler.add_job(_scheduled_auto_job, CronTrigger(day_of_week="mon-fri", hour=15, minute=15))
    scheduler.add_job(_scheduled_auto_job, CronTrigger(day_of_week="mon-fri", hour=19, minute=30))
    scheduler.add_job(_scheduled_gentle_catchup, IntervalTrigger(minutes=30))
    scheduler.start()
    logger.info("FastAPI 本地监控服务启动，全自动持久化留存调度已就绪。")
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

    try:
        snapshot = await fetch_intraday_snapshot()
    except Exception as exc:
        logger.warning("实时快照抓取失败，回退至本地已留存快照: %s", exc)
        snapshot = load_last_intraday_snapshot()
        if not snapshot:
            raise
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
    """历史走势接口：直接读取本地 SQLite 已留存数据；如检测到缺失则后台静默自动补齐，绝不阻塞页面。"""
    payload = build_history_payload(
        range_key=range_key,
        focus_code=code,
        fallback_rows=get_memory_index_rows(),
    )
    if payload.get("empty") or len(payload.get("indices", {})) < len(INDEX_POOL):
        _trigger_auto_sync_async(trigger="auto_heal", cooldown_sec=300, force=False)
    payload["sync_state"] = {
        "running": _sync_state["running"],
        "stage": _sync_state["stage"],
        "progress_pct": _sync_state["progress_pct"],
        "message": _sync_state["message"],
        "last_completed_at": _sync_state["last_completed_at"] or get_sync_state("last_auto_sync_at", ""),
        "last_error": _sync_state["last_error"],
    }
    return payload


@app.post("/api/sync/indices")
def api_sync_indices(days: int = 1100):
    started = _trigger_auto_sync_async(trigger="manual_check", cooldown_sec=0, force=True)
    return {"status": "started" if started else "already_running", "message": "已转交后台自动增量检查"}


@app.post("/api/sync/repair-etfs")
def api_sync_repair_etfs(background_tasks: BackgroundTasks, days: int = 730):
    started = _trigger_auto_sync_async(trigger="manual_check", cooldown_sec=0, force=True)
    return {"status": "started" if started else "already_running", "message": "后台自动体检与补齐中"}


@app.post("/api/sync/daily")
def api_sync_daily(background_tasks: BackgroundTasks):
    started = _trigger_auto_sync_async(trigger="manual_check", cooldown_sec=0, force=True)
    return {"status": "started" if started else "already_running", "message": "后台自动增量同步中"}


@app.post("/api/sync/backfill")
def api_sync_backfill(background_tasks: BackgroundTasks, days: int = 730):
    started = _trigger_auto_sync_async(trigger="manual_check", cooldown_sec=0, force=True)
    return {"status": "started" if started else "already_running", "message": "后台自动校验回填中"}


@app.get("/api/sync/status")
def api_sync_status():
    return {
        **_sync_state,
        "last_completed_at": _sync_state["last_completed_at"] or get_sync_state("last_auto_sync_at", ""),
    }
