"""
ETF 监控终端 — Windows 电脑版点开即用启动器（零黑框、独立软件窗口、自动回收后台）

特点：
  1. 支持 pythonw.exe 无黑框后台运行，日志自动落盘至 %LOCALAPPDATA%\\ETFMonitorDesktop\\logs
  2. 自动检测已有运行实例（重复点击图标直接唤起窗口，不重复启动服务或锁库）
  3. 自动选择空闲端口（优先 18080，不与开发调试 8000 冲突）
  4. 优先以 Edge / Chrome 独立桌面应用窗口模式（无地址栏、无标签页、原生语音播报）打开
  5. 窗口关闭后等待 5 秒确认非页面切换，自动优雅关闭后端服务并退出进程
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser
from pathlib import Path

APP_DIR_NAME = "ETFMonitorDesktop"
DEFAULT_PORT_START = 18080
DEFAULT_PORT_END = 18110


def _get_runtime_root() -> Path:
    base = Path(os.environ.get("LOCALAPPDATA") or Path.home())
    root = base / APP_DIR_NAME
    root.mkdir(parents=True, exist_ok=True)
    return root


def _setup_windowless_io_and_logging() -> logging.Logger:
    """在 pythonw.exe / PyInstaller --noconsole 下重定向 None 的 stdout/stderr，防止 uvicorn 日志崩溃。"""
    runtime_root = _get_runtime_root()
    log_dir = runtime_root / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / "desktop_app.log"

    if sys.stdout is None or sys.stderr is None:
        stream = open(log_file, "a", encoding="utf-8", buffering=1)
        if sys.stdout is None:
            sys.stdout = stream
        if sys.stderr is None:
            sys.stderr = stream

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[logging.FileHandler(log_file, encoding="utf-8")],
        force=True,
    )
    return logging.getLogger("desktop_app")


def _show_error_dialog(title: str, message: str) -> None:
    if sys.platform == "win32":
        try:
            import ctypes
            ctypes.windll.user32.MessageBoxW(0, message, title, 0x10)
            return
        except Exception:
            pass
    print(f"[{title}] {message}", file=sys.stderr)


def _check_health(port: int, timeout: float = 0.8) -> bool:
    url = f"http://127.0.0.1:{port}/api/health"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            if resp.status == 200:
                payload = json.loads(resp.read().decode("utf-8", errors="ignore"))
                return payload.get("app") == "make-t"
    except Exception:
        return False
    return False


def _pick_free_port() -> int:
    for port in range(DEFAULT_PORT_START, DEFAULT_PORT_END + 1):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _find_chromium_app_browser() -> str | None:
    """优先查找 Windows 自带 Microsoft Edge，其次 Google Chrome。"""
    candidates: list[str] = []
    if sys.platform == "win32":
        pf = os.environ.get("PROGRAMFILES", r"C:\Program Files")
        pf86 = os.environ.get("PROGRAMFILES(X86)", r"C:\Program Files (x86)")
        local_app = os.environ.get("LOCALAPPDATA", "")
        candidates.extend([
            os.path.join(pf86, "Microsoft", "Edge", "Application", "msedge.exe"),
            os.path.join(pf, "Microsoft", "Edge", "Application", "msedge.exe"),
            os.path.join(local_app, "Microsoft", "Edge", "Application", "msedge.exe"),
            os.path.join(pf, "Google", "Chrome", "Application", "chrome.exe"),
            os.path.join(pf86, "Google", "Chrome", "Application", "chrome.exe"),
            os.path.join(local_app, "Google", "Chrome", "Application", "chrome.exe"),
        ])
    for cmd in ("msedge", "chrome", "google-chrome", "chromium"):
        found = shutil.which(cmd)
        if found:
            candidates.append(found)
    for path in candidates:
        if path and os.path.isfile(path):
            return path
    return None


def _launch_app_window(url: str, logger: logging.Logger) -> subprocess.Popen | None:
    """以独立应用窗口模式启动（无地址栏、无标签页，自带持久配置目录）。"""
    browser_exe = _find_chromium_app_browser()
    if browser_exe:
        profile_dir = _get_runtime_root() / "edge_profile"
        profile_dir.mkdir(parents=True, exist_ok=True)
        args = [
            browser_exe,
            f"--app={url}",
            f"--user-data-dir={str(profile_dir)}",
            "--window-size=1480,920",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-background-mode",
            "--disable-features=msEdgeSidebarV2",
        ]
        logger.info("使用独立应用窗口启动: %s -> %s", browser_exe, url)
        creationflags = 0x08000000 if sys.platform == "win32" else 0
        return subprocess.Popen(args, creationflags=creationflags)

    logger.info("未找到 Edge/Chrome，回退至系统默认浏览器: %s", url)
    webbrowser.open(url)
    return None


def _build_target_url(port: int, page: str) -> str:
    route = "/radar" if page == "radar" else "/"
    return f"http://127.0.0.1:{port}{route}?desktop=1"


def main() -> None:
    parser = argparse.ArgumentParser(description="ETF 监控终端桌面版")
    parser.add_argument("--page", choices=["home", "radar"], default="home", help="默认打开页面")
    args, _ = parser.parse_known_args()

    logger = _setup_windowless_io_and_logging()
    runtime_root = _get_runtime_root()
    state_file = runtime_root / "runtime.json"

    # 1. 检测是否已有运行中的实例：若有则直接复用并唤起窗口
    if state_file.exists():
        try:
            saved = json.loads(state_file.read_text(encoding="utf-8"))
            existing_port = int(saved.get("port", 0))
            if existing_port > 0 and _check_health(existing_port, timeout=0.6):
                url = _build_target_url(existing_port, args.page)
                logger.info("检测到实例已在端口 %d 运行，直接打开新窗口: %s", existing_port, url)
                _launch_app_window(url, logger)
                return
        except Exception:
            pass

    # 2. 切换工作目录至项目目录，确保相对导入与 SQLite 路径一致
    if not getattr(sys, "frozen", False):
        project_dir = Path(__file__).resolve().parent
        os.chdir(project_dir)
        if str(project_dir) not in sys.path:
            sys.path.insert(0, str(project_dir))

    try:
        import uvicorn
        import main as app_module
    except Exception as exc:
        logger.exception("加载后端模块失败: %s", exc)
        _show_error_dialog(
            "ETF 监控终端启动失败",
            f"加载运行环境失败：{exc}\n\n请先运行「安装桌面版.bat」检查依赖是否完整。",
        )
        return

    port = _pick_free_port()
    server_config = uvicorn.Config(
        app=app_module.app,
        host="127.0.0.1",
        port=port,
        log_config=None,
        access_log=False,
    )
    server = uvicorn.Server(server_config)

    stop_event = threading.Event()

    def _request_shutdown() -> None:
        server.should_exit = True
        stop_event.set()

    app_module.enable_desktop_lifecycle(_request_shutdown)

    server_thread = threading.Thread(target=server.run, name="uvicorn-desktop", daemon=True)
    server_thread.start()

    # 3. 等待本地后端就绪（通常 < 0.8 秒）
    ready = False
    for _ in range(120):
        if _check_health(port, timeout=0.35):
            ready = True
            break
        if not server_thread.is_alive():
            break
        time.sleep(0.15)

    if not ready:
        logger.error("本地服务在端口 %d 启动超时。", port)
        _show_error_dialog(
            "ETF 监控终端启动超时",
            f"本地行情服务未能成功就绪。\n请查看日志：{runtime_root / 'logs' / 'desktop_app.log'}",
        )
        return

    try:
        state_file.write_text(
            json.dumps({"port": port, "pid": os.getpid(), "started_at": time.time()}, ensure_ascii=False),
            encoding="utf-8",
        )
    except Exception:
        pass

    # 4. 弹出独立桌面应用窗口
    url = _build_target_url(port, args.page)
    browser_proc = _launch_app_window(url, logger)

    # 5. 守护循环：当最后一个桌面窗口关闭超过 5 秒（排除页面跳转/刷新）后自动优雅退出
    boot_ts = time.time()
    try:
        while server_thread.is_alive() and not stop_event.is_set():
            life = app_module.get_desktop_lifecycle_snapshot()
            now_ts = time.time()

            if life["ever_connected"]:
                if life["active_count"] == 0 and life["last_closed_ts"] > 0:
                    if now_ts - life["last_closed_ts"] >= 5.0:
                        logger.info("所有桌面窗口已关闭，优雅退出本地服务。")
                        break
            else:
                # 兼容极少数窗口未上报连接的场景
                if browser_proc is not None and browser_proc.poll() is not None and (now_ts - boot_ts) > 25.0:
                    logger.info("应用窗口进程已退出且无活跃连接，关闭本地服务。")
                    break

            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        server.should_exit = True
        server_thread.join(timeout=4.0)
        try:
            if state_file.exists():
                saved = json.loads(state_file.read_text(encoding="utf-8"))
                if int(saved.get("pid", 0)) == os.getpid():
                    state_file.unlink(missing_ok=True)
        except Exception:
            pass
        logger.info("ETF 监控终端已退出。")


if __name__ == "__main__":
    main()
