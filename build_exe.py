"""
将 ETF 监控终端打包为 Windows 单文件可执行程序 (.exe) —— 点开即用、免装 Python

用法（在 make-t 目录运行）：
  py -m pip install pyinstaller -i https://pypi.tuna.tsinghua.edu.cn/simple
  py build_exe.py

产物位置：
  dist\\ETF-Monitor-Windows.exe
  （单个 .exe 文件拷贝到任意 Windows 10/11 电脑双击即用，SQLite 历史库自动保存在 .exe 同目录）
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

from setup_desktop import create_app_icon


def _ensure_utf8_stdio() -> None:
    """防止英文版 Windows CI（默认 cp1252）输出非 ASCII 字符时抛出 UnicodeEncodeError。"""
    for stream in (sys.stdout, sys.stderr):
        if stream is not None and hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass


def main() -> None:
    _ensure_utf8_stdio()

    parser = argparse.ArgumentParser(description="Build ETF Monitor Windows EXE")
    parser.add_argument("--onedir", action="store_true", help="Build as directory bundle (default: --onefile)")
    parser.add_argument("--name", default="ETF-Monitor-Windows", help="Output EXE name")
    args = parser.parse_args()

    project_dir = Path(__file__).resolve().parent
    ico_path = create_app_icon(project_dir / "assets" / "app_icon.ico")
    sep = ";" if sys.platform == "win32" else ":"

    mode_flag = "--onedir" if args.onedir else "--onefile"
    cmd = [
        sys.executable, "-m", "PyInstaller",
        "--noconfirm",
        "--clean",
        mode_flag,
        "--noconsole",
        "--name", args.name,
        "--icon", str(ico_path),
        "--add-data", f"{project_dir / 'static'}{sep}static",
        "--collect-data", "akshare",
        "--collect-data", "tzdata",
        "--hidden-import", "tzdata",
        "--hidden-import", "main",
        "--hidden-import", "radar",
        "--hidden-import", "fetcher",
        "--hidden-import", "analytics",
        "--hidden-import", "database",
        "--hidden-import", "config",
        "--hidden-import", "uvicorn.logging",
        "--hidden-import", "uvicorn.loops",
        "--hidden-import", "uvicorn.loops.auto",
        "--hidden-import", "uvicorn.protocols",
        "--hidden-import", "uvicorn.protocols.http",
        "--hidden-import", "uvicorn.protocols.http.auto",
        "--hidden-import", "uvicorn.protocols.websockets",
        "--hidden-import", "uvicorn.protocols.websockets.auto",
        "--hidden-import", "uvicorn.lifespan",
        "--hidden-import", "uvicorn.lifespan.on",
        "--hidden-import", "apscheduler.triggers.cron",
        "--hidden-import", "apscheduler.schedulers.background",
        str(project_dir / "desktop_app.py"),
    ]

    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"

    print(f"Building Windows client ({mode_flag} --noconsole)...", flush=True)
    subprocess.run(cmd, cwd=str(project_dir), env=env, check=True)
    out = project_dir / "dist" / (f"{args.name}/{args.name}.exe" if args.onedir else f"{args.name}.exe")
    print("\n" + "=" * 64)
    print(f"Build complete: {out}")
    print("=" * 64)


if __name__ == "__main__":
    main()
