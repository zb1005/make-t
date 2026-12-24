@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo ============================================================
echo   正在安装「ETF监控终端」电脑桌面版（免黑框、点开即用）
echo ============================================================
echo.

where py >nul 2>nul
if %errorlevel%==0 (
    py setup_desktop.py
) else (
    python setup_desktop.py
)

if %errorlevel% neq 0 (
    echo.
    echo [安装失败] 请确认已安装 Python 并执行过依赖安装：
    echo   py -m pip install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple
    pause
    exit /b 1
)

echo.
timeout /t 3 /nobreak >nul
