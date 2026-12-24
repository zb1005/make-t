@echo off
chcp 65001 >nul
cd /d "%~dp0"

echo ============================================================
echo   一键生成 Android 固定签名证书（免装 JDK / 25 年有效）
echo ============================================================
echo.

where py >nul 2>&1
if %errorlevel%==0 (
    py gen_keystore.py
) else (
    python gen_keystore.py
)

if %errorlevel% neq 0 (
    echo.
    echo [提示] 生成失败，请检查是否已安装 Python 与 Git。
    pause
    exit /b 1
)

if exist "signing\github-secrets.txt" (
    echo.
    echo 正在用记事本打开配置清单：android\signing\github-secrets.txt
    start notepad.exe "signing\github-secrets.txt"
)

echo.
pause
