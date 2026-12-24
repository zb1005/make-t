@echo off
chcp 65001 >nul
cd /d "%~dp0"

echo ============================================================
echo   同步最新打包流水线并触发云端发布 EXE + APK 到 GitHub Releases
echo ============================================================
echo.

git pull --ff-only
if %errorlevel% neq 0 (
    echo [提示] git pull 遇到冲突或网络异常，请先检查本地 git 状态。
    pause
    exit /b 1
)

if not exist ".github\workflows" mkdir ".github\workflows"
copy /Y "release-all.workflow.yml" ".github\workflows\release-all.yml" >nul

git add .github/workflows/release-all.yml
git diff --cached --quiet
if %errorlevel%==0 (
    echo.
    echo [提示] 流水线配置已是最新，无需重复提交。
    echo 如需手动重新打包，请打开 Actions 页面点 Run workflow。
    pause
    exit /b 0
)

git commit -m "ci: fix workflow yaml indentation and add --repo for GitHub Releases"
git push

if %errorlevel% neq 0 (
    echo.
    echo [提示] 推送未完成，请检查终端报错或手动执行 git push。
    pause
    exit /b 1
)

echo.
echo ============================================================
echo   修复后的云端流水线已推送并自动开始打包！
echo   约 3~5 分钟后打开以下页面即可同时下载 EXE 和 APK：
echo   https://github.com/zb1005/make-t/releases
echo ============================================================
pause
