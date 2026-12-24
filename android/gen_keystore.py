"""
一键生成 Android 固定签名证书（支持免装 JDK：优先使用 keytool，未装 Java 时自动调用 Git 自带 OpenSSL）。

生成产物保存在 android/signing/（已在 .gitignore 中彻底忽略，绝不会误传到 GitHub）：
  1. etf-release.keystore  —— 25 年有效期的固定签名证书（请本地妥善备份，不要删除）
  2. github-secrets.txt    —— 要粘贴进 GitHub Repository Secrets 的 4 项配置值
"""

from __future__ import annotations

import argparse
import base64
import os
import secrets
import shutil
import string
import subprocess
import sys
import tempfile
from pathlib import Path

ALIAS = "etfmonitor"
VALIDITY_DAYS = "9125"  # 25 年


def _gen_password(length: int = 20) -> str:
    alphabet = string.ascii_letters + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(length))


def _find_keytool() -> str | None:
    found = shutil.which("keytool")
    if found:
        return found
    java_home = os.environ.get("JAVA_HOME", "")
    if java_home:
        cand = Path(java_home) / "bin" / ("keytool.exe" if os.name == "nt" else "keytool")
        if cand.exists():
            return str(cand)
    return None


def _find_openssl() -> str | None:
    found = shutil.which("openssl")
    if found:
        return found
    git_exe = shutil.which("git")
    candidates: list[Path] = []
    if git_exe:
        git_root = Path(git_exe).resolve().parent.parent
        candidates.extend([
            git_root / "usr" / "bin" / "openssl.exe",
            git_root / "mingw64" / "bin" / "openssl.exe",
            git_root.parent / "usr" / "bin" / "openssl.exe",
        ])
    candidates.extend([
        Path(r"C:\Program Files\Git\usr\bin\openssl.exe"),
        Path(r"C:\Program Files\Git\mingw64\bin\openssl.exe"),
        Path(r"C:\Program Files (x86)\Git\usr\bin\openssl.exe"),
    ])
    for c in candidates:
        if c.exists():
            return str(c)
    return None


def _create_with_keytool(keytool: str, ks_path: Path, password: str) -> None:
    cmd = [
        keytool,
        "-genkeypair",
        "-v",
        "-storetype", "PKCS12",
        "-keystore", str(ks_path),
        "-alias", ALIAS,
        "-keyalg", "RSA",
        "-keysize", "2048",
        "-validity", VALIDITY_DAYS,
        "-storepass", password,
        "-keypass", password,
        "-dname", "CN=ETFMonitor, OU=Personal, O=MakeT, L=Suzhou, ST=Jiangsu, C=CN",
    ]
    subprocess.run(cmd, check=True)


def _create_with_openssl(openssl: str, ks_path: Path, password: str) -> None:
    env = os.environ.copy()
    env["MSYS_NO_PATHCONV"] = "1"
    env["MSYS2_ARG_CONV_EXCL"] = "*"

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        key_pem = tmp_dir / "key.pem"
        cert_pem = tmp_dir / "cert.pem"

        subprocess.run(
            [
                openssl, "req", "-x509",
                "-newkey", "rsa:2048",
                "-nodes",
                "-keyout", str(key_pem),
                "-out", str(cert_pem),
                "-days", VALIDITY_DAYS,
                "-subj", "/CN=ETFMonitor/OU=Personal/O=MakeT/L=Suzhou/ST=Jiangsu/C=CN",
            ],
            env=env,
            check=True,
        )

        subprocess.run(
            [
                openssl, "pkcs12", "-export",
                "-inkey", str(key_pem),
                "-in", str(cert_pem),
                "-name", ALIAS,
                "-out", str(ks_path),
                "-passout", f"pass:{password}",
            ],
            env=env,
            check=True,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="生成 Android 固定签名 Keystore 与 GitHub Secrets")
    parser.add_argument("--force", action="store_true", help="强制覆盖已有证书（警告：覆盖后旧版 App 无法覆盖安装）")
    args = parser.parse_args()

    script_dir = Path(__file__).resolve().parent
    signing_dir = script_dir / "signing"
    signing_dir.mkdir(parents=True, exist_ok=True)

    ks_path = signing_dir / "etf-release.keystore"
    secrets_txt = signing_dir / "github-secrets.txt"

    if ks_path.exists() and not args.force:
        print("=" * 64)
        print(f"[保护提示] 已存在固定签名证书：{ks_path}")
        print("为防止误覆盖导致手机无法覆盖安装，本次未重新生成。")
        if secrets_txt.exists():
            print(f"请直接查看已有配置：{secrets_txt}")
        print("如确实需要重置证书，请加参数 --force 运行。")
        print("=" * 64)
        return

    if ks_path.exists() and args.force:
        ks_path.unlink()

    password = _gen_password(20)
    keytool = _find_keytool()
    openssl = _find_openssl()

    if keytool:
        print(f"检测到 keytool：{keytool}")
        _create_with_keytool(keytool, ks_path, password)
        tool_used = "keytool"
    elif openssl:
        print(f"未检测到 JDK，自动使用 Git 自带 OpenSSL：{openssl}")
        _create_with_openssl(openssl, ks_path, password)
        tool_used = "openssl"
    else:
        print("[错误] 未找到 keytool 或 openssl。请安装 Git for Windows 或 JDK 17 后重试。")
        sys.exit(1)

    b64_str = base64.b64encode(ks_path.read_bytes()).decode("ascii")

    content = (
        "================================================================\n"
        "  ETF监控终端 Android 固定签名 —— GitHub Secrets 配置清单\n"
        "  （此文件仅保存在本地 android/signing/，已被 .gitignore 忽略）\n"
        "================================================================\n\n"
        "打开 GitHub 仓库页面：\n"
        "  Settings -> Secrets and variables -> Actions -> New repository secret\n\n"
        "依次添加下面 4 个 Secret（Name 必须完全一致，Value 复制整行不要多空格）：\n\n"
        f"1. Name:  ANDROID_KEY_ALIAS\n"
        f"   Value: {ALIAS}\n\n"
        f"2. Name:  ANDROID_KEYSTORE_PASSWORD\n"
        f"   Value: {password}\n\n"
        f"3. Name:  ANDROID_KEY_PASSWORD\n"
        f"   Value: {password}\n\n"
        f"4. Name:  ANDROID_KEYSTORE_BASE64\n"
        f"   Value:\n{b64_str}\n\n"
        "================================================================\n"
        f"证书路径：{ks_path}\n"
        f"生成工具：{tool_used}  |  有效期：25 年（9125 天）\n"
        "提示：请备份 android/signing/etf-release.keystore，切勿上传到公开仓库！\n"
        "================================================================\n"
    )
    secrets_txt.write_text(content, encoding="utf-8")

    print("\n" + "=" * 64)
    print("  固定签名证书已生成完毕！")
    print(f"  证书文件：{ks_path}")
    print(f"  配置清单：{secrets_txt}")
    print("=" * 64)
    print("接下来只需 2 步：")
    print("  1. 打开自动弹出的 github-secrets.txt，把 4 个 Secret 填进 GitHub 仓库 Settings；")
    print("  2. 双击项目根目录的「一键发布EXE和APK到Releases.bat」同步流水线即可。")


if __name__ == "__main__":
    main()
