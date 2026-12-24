@echo off
chcp 65001 >nul
cd /d "%~dp0"

echo ============================================================
echo   一键开启云端自动构建并发布 EXE + APK 到 GitHub Releases
echo ============================================================
echo.

if not exist ".github\workflows" mkdir ".github\workflows"
copy /Y "release-all.workflow.yml" ".github\workflows\release-all.yml" >nul

git add .github/workflows/release-all.yml
git commit -m "ci: enable unified cloud build and release for Windows EXE and Android APK"
git push

if %errorlevel% neq 0 (
    echo.
    echo [提示] 推送未完成，请检查终端报错或手动执行 git push。
    pause
    exit /b 1
)

echo.
echo ============================================================
echo   已触发云端同步打包（Windows EXE + Android APK）！
echo   约 3~5 分钟后，打开以下页面即可同时下载 EXE 和 APK：
echo   https://github.com/zb1005/make-t/releases
echo ============================================================
pause
