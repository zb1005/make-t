"""
可选：将 ETF 监控终端打包为可拷贝到其他无 Python 电脑运行的独立 Windows 绿色版 (.exe)

用法（在 make-t 目录运行）：
  py -m pip install pyinstaller -i https://pypi.tuna.tsinghua.edu.cn/simple
  py build_exe.py

产物位置：
  dist\\ETF监控终端\\ETF监控终端.exe
  （将整个 dist\\ETF监控终端 文件夹拷贝到任意 Windows 10/11 电脑即可双击直接运行，SQLite 数据随文件夹留存）
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from setup_desktop import create_app_icon


def main() -> None:
    project_dir = Path(__file__).resolve().parent
    ico_path = create_app_icon(project_dir / "assets" / "app_icon.ico")

    cmd = [
        sys.executable, "-m", "PyInstaller",
        "--noconfirm",
        "--clean",
        "--onedir",
        "--noconsole",
        "--name", "ETF监控终端",
        "--icon", str(ico_path),
        "--add-data", f"{project_dir / 'static'};static",
        "--collect-data", "akshare",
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

    print("开始打包独立桌面客户端 (PyInstaller --onedir --noconsole)...")
    subprocess.run(cmd, cwd=str(project_dir), check=True)
    exe_path = project_dir / "dist" / "ETF监控终端" / "ETF监控终端.exe"
    print("\n" + "=" * 64)
    print(f"打包完成！可执行程序：{exe_path}")
    print("可将整个 dist\\ETF监控终端 文件夹拷贝到其他 Windows 电脑直接双击运行。")
    print("=" * 64)


if __name__ == "__main__":
    main()
