@echo off
chcp 65001 >nul
cd /d "%~dp0\.."

echo ============================================================
echo   一键开启 GitHub Actions 云端自动编译 Android APK（免装 Android Studio）
echo ============================================================
echo.

if not exist ".github\workflows" mkdir ".github\workflows"
copy /Y "android\github-workflow-build-apk.yml" ".github\workflows\build-android-apk.yml" >nul

git add .github/workflows/build-android-apk.yml
git commit -m "ci: enable GitHub Actions cloud build for Android APK"
git push

if %errorlevel% neq 0 (
    echo.
    echo [提示] 如果 git push 失败，请检查网络连接或手动在终端运行 git push。
    pause
    exit /b 1
)

echo.
echo ============================================================
echo   已触发云端打包！约 2 分钟后打开以下地址下载 APK 即可安装：
echo   https://github.com/zb1005/make-t/releases
echo   (或在 GitHub 仓库 Actions -^> Build Android APK 中下载)
echo ============================================================
pause
