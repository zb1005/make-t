import sys
from pathlib import Path

# PyInstaller 单文件/目录打包后，数据库固定留存在 .exe 同级目录，不落入临时解压目录
if getattr(sys, "frozen", False):
    BASE_DIR = Path(sys.executable).resolve().parent
else:
    BASE_DIR = Path(__file__).resolve().parent

DB_PATH = BASE_DIR / "national_team.db"
TZ_NAME = "Asia/Shanghai"

# 9只国家队核心宽基ETF监控池
# huijin_anchor_yi: 最近一期定期报告披露的汇金系基准持股份额（亿份），用于水位锚定与真减持破线监控
ETF_POOL = [
    {"code": "510300", "market": "sh", "name": "华泰柏瑞沪深300ETF", "group": "沪深300", "huijin_anchor_yi": 736.0, "weight": 0.22},
    {"code": "510310", "market": "sh", "name": "易方达沪深300ETF",   "group": "沪深300", "huijin_anchor_yi": 612.0, "weight": 0.16},
    {"code": "510330", "market": "sh", "name": "华夏沪深300ETF",     "group": "沪深300", "huijin_anchor_yi": 415.0, "weight": 0.12},
    {"code": "159919", "market": "sz", "name": "嘉实沪深300ETF",     "group": "沪深300", "huijin_anchor_yi": 348.0, "weight": 0.10},
    {"code": "510050", "market": "sh", "name": "华夏上证50ETF",      "group": "上证50",  "huijin_anchor_yi": 475.0, "weight": 0.10},
    {"code": "510500", "market": "sh", "name": "南方中证500ETF",     "group": "中证500", "huijin_anchor_yi": 148.0, "weight": 0.10},
    {"code": "512100", "market": "sh", "name": "南方中证1000ETF",    "group": "中证1000","huijin_anchor_yi": 165.0, "weight": 0.06},
    {"code": "159915", "market": "sz", "name": "易方达创业板ETF",    "group": "创业板",  "huijin_anchor_yi": 235.0, "weight": 0.07},
    {"code": "588000", "market": "sh", "name": "华夏科创50ETF",      "group": "科创50",  "huijin_anchor_yi": 320.0, "weight": 0.07},
]

ETF_MAP = {item["code"]: item for item in ETF_POOL}

# 3大核心叠加指数
INDEX_POOL = [
    {"symbol": "sh000300", "ak_code": "000300", "name": "沪深300"},
    {"symbol": "sz399006", "ak_code": "399006", "name": "创业板指"},
    {"symbol": "sh000688", "ak_code": "000688", "name": "科创50"},
]

# 异动检测阈值
INTRADAY_SURGE_RATIO = 1.8     # 折算全天成交额 >= 20日均额的 1.8 倍判定为放量异动
ZSCORE_INFLOW_THRESH = 2.0     # 单日净申购额 Z-Score >= 2.0 判定为大流入托举点
ZSCORE_OUTFLOW_THRESH = -2.0   # 单日净赎回额 Z-Score <= -2.0 判定为异常减持点
