import logging
import time
from contextlib import asynccontextmanager
from zoneinfo import ZoneInfo

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import BackgroundTasks, FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from analytics import build_history_payload, build_intraday_analysis
from config import BASE_DIR, TZ_NAME
from database import init_db
from fetcher import (
    fetch_intraday_snapshot,
    run_daily_after_hours_sync,
    run_historical_backfill,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("main")

scheduler = BackgroundScheduler(timezone=ZoneInfo(TZ_NAME))
_intraday_cache = {"ts": 0.0, "data": None}
_sync_lock = {"running": False, "last_result": None, "task_type": None}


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


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    # 周一至周五 19:30（首轮盘后更新）与 08:40（次日盘前查漏补缺）
    scheduler.add_job(_scheduled_daily_job, CronTrigger(day_of_week="mon-fri", hour=19, minute=30))
    scheduler.add_job(_scheduled_daily_job, CronTrigger(day_of_week="mon-fri", hour=8, minute=40))
    scheduler.start()
    logger.info("FastAPI 本地监控服务启动，APScheduler 定时调度已就绪。")
    yield
    scheduler.shutdown()


app = FastAPI(title="A股国家队ETF实时监控后端", lifespan=lifespan)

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


@app.get("/api/intraday")
async def api_intraday():
    """盘中实时接口（5秒内存缓存）：返回9只ETF折算放量倍率、护盘告警与3大指数快照。"""
    now_ts = time.time()
    if _intraday_cache["data"] and (now_ts - _intraday_cache["ts"] < 5.0):
        return _intraday_cache["data"]

    snapshot = await fetch_intraday_snapshot()
    result = build_intraday_analysis(snapshot)
    _intraday_cache["ts"] = now_ts
    _intraday_cache["data"] = result
    return result


@app.get("/api/history")
def api_history(
    range_key: str = Query("2y", pattern="^(6m|1y|2y|all)$"),
    code: str = Query("ALL"),
):
    """历史走势接口：返回控盘水位、份额、净申赎、3大指数与自动标注的大流入托举点。"""
    return build_history_payload(range_key=range_key, focus_code=code)


@app.post("/api/sync/daily")
def api_sync_daily(background_tasks: BackgroundTasks):
    """手动触发盘后增量同步。"""
    if _sync_lock["running"]:
        return {"status": "already_running", "task_type": _sync_lock["task_type"]}
    background_tasks.add_task(_scheduled_daily_job)
    return {"status": "started", "message": "盘后份额与指数同步已在后台启动"}


@app.post("/api/sync/backfill")
def api_sync_backfill(background_tasks: BackgroundTasks, days: int = 730):
    """冷启动：后台回填近 2 年历史数据（约需 1-2 分钟）。"""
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
