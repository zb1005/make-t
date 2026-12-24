"""
ETF 监控终端 — Windows 电脑版一键桌面安装脚本（零编译、零黑框）

功能：
  1. 纯 Python 生成高清晰度专属软件图标 (assets/app_icon.ico)
  2. 自动检测当前环境的 pythonw.exe，确保双击图标完全无黑色命令行窗口
  3. 在 Windows 桌面与项目目录自动创建「ETF监控终端.lnk」快捷方式
  4. 可选立即启动桌面版客户端
"""

from __future__ import annotations

import base64
import os
import shutil
import struct
import subprocess
import sys
import zlib
from pathlib import Path


def _png_chunk(tag: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(tag + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)


def _generate_png_bytes(size: int = 64) -> bytes:
    """用纯 Python 绘制 64x64 金融终端风格图标（深蓝圆角底 + 红色/绿色柱状趋势 + 亮青折线）。"""
    rows = []
    cx, cy = size / 2.0, size / 2.0
    radius = size * 0.19

    # K线/趋势柱坐标定义 (x0, x1, y_top, y_bot, rgba)
    bars = [
        (0.18, 0.28, 0.56, 0.78, (16, 185, 129, 255)),   # 绿柱
        (0.34, 0.44, 0.44, 0.78, (239, 68, 68, 255)),    # 红柱
        (0.50, 0.60, 0.34, 0.78, (239, 68, 68, 255)),    # 高红柱
        (0.66, 0.76, 0.22, 0.78, (245, 158, 11, 255)),   # 琥珀雷达脉冲柱
    ]
    # 折线关键点 (归一化坐标)
    line_pts = [(0.16, 0.66), (0.38, 0.50), (0.55, 0.40), (0.72, 0.22), (0.85, 0.18)]

    def dist_to_segment(px: float, py: float, ax: float, ay: float, bx: float, by: float) -> float:
        vx, vy = bx - ax, by - ay
        wx, wy = px - ax, py - ay
        c1 = vx * wx + vy * wy
        if c1 <= 0:
            return ((px - ax) ** 2 + (py - ay) ** 2) ** 0.5
        c2 = vx * vx + vy * vy
        if c2 <= c1:
            return ((px - bx) ** 2 + (py - by) ** 2) ** 0.5
        t = c1 / c2
        proj_x, proj_y = ax + t * vx, ay + t * vy
        return ((px - proj_x) ** 2 + (py - proj_y) ** 2) ** 0.5

    for y in range(size):
        row = bytearray([0])  # PNG filter type 0
        ny = (y + 0.5) / size
        for x in range(size):
            nx = (x + 0.5) / size

            # 圆角矩形判定
            dx = max(abs(x + 0.5 - cx) - (size / 2.0 - radius), 0.0)
            dy = max(abs(y + 0.5 - cy) - (size / 2.0 - radius), 0.0)
            corner_dist = (dx * dx + dy * dy) ** 0.5
            if corner_dist > radius:
                row.extend((0, 0, 0, 0))
                continue

            # 深海蓝渐变底色 + 细腻外描边
            r = int(11 + 14 * (1 - ny))
            g = int(19 + 26 * (1 - ny))
            b = int(38 + 38 * (1 - ny))
            a = 255
            if corner_dist > radius - 1.6 or x < 2 or x >= size - 2 or y < 2 or y >= size - 2:
                r, g, b = 56, 189, 248

            # 绘制趋势柱
            for x0, x1, yt, yb, col in bars:
                if x0 <= nx <= x1 and yt <= ny <= yb:
                    r, g, b, a = col
                    break

            # 绘制亮青趋势折线与顶部信号脉冲点
            for i in range(len(line_pts) - 1):
                d = dist_to_segment(nx, ny, line_pts[i][0], line_pts[i][1], line_pts[i + 1][0], line_pts[i + 1][1])
                if d <= 0.026:
                    r, g, b, a = 56, 189, 248, 255
                    break

            tip_d = ((nx - 0.84) ** 2 + (ny - 0.19) ** 2) ** 0.5
            if tip_d <= 0.055:
                r, g, b, a = 248, 113, 113, 255

            row.extend((r, g, b, a))
        rows.append(bytes(row))

    raw_img = b"".join(rows)
    ihdr = struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0)
    idat = zlib.compress(raw_img, level=9)
    return b"\x89PNG\r\n\x1a\n" + _png_chunk(b"IHDR", ihdr) + _png_chunk(b"IDAT", idat) + _png_chunk(b"IEND", b"")


def create_app_icon(ico_path: Path) -> Path:
    """将 64x64 PNG 打包为标准 Windows .ico 图标文件。"""
    ico_path.parent.mkdir(parents=True, exist_ok=True)
    png_data = _generate_png_bytes(64)
    # ICONDIR (6 bytes) + ICONDIRENTRY (16 bytes) + PNG payload
    header = struct.pack("<HHH", 0, 1, 1)
    entry = struct.pack("<BBBBHHII", 64, 64, 0, 0, 1, 32, len(png_data), 6 + 16)
    ico_path.write_bytes(header + entry + png_data)
    return ico_path


def _find_pythonw() -> str:
    cur = Path(sys.executable)
    sibling = cur.with_name("pythonw.exe")
    if sibling.exists():
        return str(sibling)
    pyw = shutil.which("pyw")
    if pyw:
        return pyw
    return str(cur)


def _run_ps_encoded(script: str) -> str:
    encoded = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
    proc = subprocess.run(
        ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-EncodedCommand", encoded],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _create_windows_shortcut(
    lnk_path: Path,
    target_exe: str,
    arguments: str,
    working_dir: Path,
    icon_path: Path,
    description: str,
) -> None:
    def _esc(s: str) -> str:
        return s.replace("'", "''")

    ps_script = f"""
$ws = New-Object -ComObject WScript.Shell
$sc = $ws.CreateShortcut('{_esc(str(lnk_path))}')
$sc.TargetPath = '{_esc(target_exe)}'
$sc.Arguments = '{_esc(arguments)}'
$sc.WorkingDirectory = '{_esc(str(working_dir))}'
$sc.IconLocation = '{_esc(str(icon_path))},0'
$sc.Description = '{_esc(description)}'
$sc.Save()
"""
    _run_ps_encoded(ps_script)


def _get_windows_desktop_dir() -> Path:
    try:
        out = _run_ps_encoded("[Environment]::GetFolderPath('Desktop')")
        if out and Path(out).exists():
            return Path(out)
    except Exception:
        pass
    return Path.home() / "Desktop"


def main() -> None:
    if sys.platform != "win32":
        print("当前脚本用于创建 Windows 桌面快捷方式。非 Windows 系统可直接运行：python desktop_app.py")
        return

    project_dir = Path(__file__).resolve().parent
    launcher_py = project_dir / "desktop_app.py"
    if not launcher_py.exists():
        print(f"未找到 {launcher_py}，请确认在 make-t 项目目录下运行。")
        sys.exit(1)

    ico_path = create_app_icon(project_dir / "assets" / "app_icon.ico")
    pythonw_exe = _find_pythonw()
    desktop_dir = _get_windows_desktop_dir()

    # 1. 创建主快捷方式（桌面 + 项目目录）
    desktop_lnk = desktop_dir / "ETF监控终端.lnk"
    local_lnk = project_dir / "ETF监控终端.lnk"
    for lnk in (desktop_lnk, local_lnk):
        _create_windows_shortcut(
            lnk_path=lnk,
            target_exe=pythonw_exe,
            arguments=f'"{launcher_py}"',
            working_dir=project_dir,
            icon_path=ico_path,
            description="A股国家队ETF持仓水位与盘中异动雷达（点开即用）",
        )

    print("=" * 64)
    print("  ETF 监控终端（电脑版）安装成功！")
    print("=" * 64)
    print(f"  桌面图标位置: {desktop_lnk}")
    print(f"  无黑框运行器: {pythonw_exe}")
    print(f"  专属软件图标: {ico_path}")
    print("\n  以后只需双击桌面上的「ETF监控终端」即可直接打开，关闭窗口自动退出。")

    if "--no-launch" not in sys.argv:
        print("\n  正在为你自动启动 ETF 监控终端...")
        subprocess.Popen([pythonw_exe, str(launcher_py)], cwd=str(project_dir))


if __name__ == "__main__":
    main()
