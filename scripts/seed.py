#!/usr/bin/env python3
"""重新生成两份盘镜像并重置演练状态（容器内或本地均可运行）。

优先通过正在运行的服务的 ``POST /api/reseed`` 重新播种，避免直接改盘文件导致
服务内存中的挂载/备用块映射与磁盘状态不一致；服务未启动时才退化为本地播种。
"""

import json
import os
import sys
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.disk_manager import DiskManager  # noqa: E402

SEED_URL = os.environ.get("SEED_URL", "http://127.0.0.1:8080/api/reseed").rstrip("/")


def reseed_via_http() -> bool:
    req = urllib.request.Request(
        SEED_URL,
        data=b"{}",
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
    except (urllib.error.URLError, OSError, ValueError):
        return False
    if not body.get("ok"):
        return False
    state = body.get("state", {})
    print(
        "reseed via HTTP done: "
        f"gate_open={state.get('gate_open')} "
        f"spare={[(d['name'], d['spare_occupied'], d['spare_block']) for d in state.get('disks', [])]}"
    )
    return True


def reseed_locally() -> None:
    data_dir = os.environ.get(
        "DISK_DATA_DIR",
        os.path.join(os.path.dirname(os.path.dirname(__file__)), "data"),
    )
    manager = DiskManager(data_dir)
    manager.reseed()
    print(f"reseed done locally in {data_dir}: {sorted(os.listdir(data_dir))}")


def main() -> None:
    if reseed_via_http():
        return
    print(f"service not reachable at {SEED_URL}, reseeding on disk directly")
    reseed_locally()


if __name__ == "__main__":
    main()
