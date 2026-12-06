#!/usr/bin/env python3
"""receiver 容器的 Compose healthcheck（仅用标准库）。

判定「接收进程已发布首份完整状态且仍存活」，三个条件同时满足才退出 0：

1. ``$STATUS_FILE`` 存在且是可解析的完整 JSON，并带 ``boot_id/pid/status_writes``
   等新代次字段（旧进程强停后留在共享卷里的最后一份状态也能解析，所以还要看 2、3）；
2. 状态文件 mtime 足够新 —— 接收主循环空闲时每 ``HEARTBEAT_INTERVAL``（默认 0.5s）
   用 utime 刷新一次 mtime 作为轻量心跳（不重写整份 JSON）；
   阈值由 ``HEALTH_FRESH_S`` 控制（默认 3s）；
3. 状态里的 ``pid`` 在本容器 PID 命名空间内仍存活（``os.kill(pid, 0)``）。

典型重启序列（沿用同一命名卷）：旧进程被 SIGKILL → 卷上留下旧 boot_id 的完整状态、
mtime 停止前进、pid 消失 → healthcheck 失败；新进程启动 → 截断并发布首份
``status_writes=1`` 的新状态、心跳开始 → healthcheck 通过，Compose 才把 web
（``depends_on: condition: service_healthy``）判为可启动。
"""

from __future__ import annotations

import json
import os
import sys
import time

STATUS_PATH = os.environ.get("STATUS_FILE", "/shared/status.json")
FRESH_S = float(os.environ.get("HEALTH_FRESH_S", "3.0"))
REQUIRED_KEYS = ("boot_id", "pid", "status_writes", "started_at_ms")


def main() -> int:
    try:
        with open(STATUS_PATH, "rb") as f:
            st = json.loads(f.read().decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as e:
        print(f"healthcheck: 状态文件尚不可读或不是完整 JSON: {e}", file=sys.stderr)
        return 1

    if not isinstance(st, dict):
        print("healthcheck: 状态 JSON 顶层不是对象", file=sys.stderr)
        return 1
    missing = [k for k in REQUIRED_KEYS if k not in st]
    if missing:
        print(f"healthcheck: 状态缺少代次字段 {missing}（可能是旧版本进程发布的状态）",
              file=sys.stderr)
        return 1
    if int(st.get("status_writes", 0)) < 1:
        print("healthcheck: 尚未发布首份完整状态（status_writes<1）", file=sys.stderr)
        return 1

    try:
        mtime_age = time.time() - os.stat(STATUS_PATH).st_mtime
    except OSError as e:
        print(f"healthcheck: 无法 stat 状态文件: {e}", file=sys.stderr)
        return 1
    if mtime_age > FRESH_S:
        print(f"healthcheck: 心跳过期 {mtime_age:.2f}s > {FRESH_S:.1f}s"
              f"（接收进程可能已强停/卡死）", file=sys.stderr)
        return 1

    pid = int(st["pid"])
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        print(f"healthcheck: 状态中的接收进程 pid={pid} 已不存在", file=sys.stderr)
        return 1
    except PermissionError:
        # 进程存在但无权发信号（同容器内一般不会），视为存活
        pass
    except OSError as e:
        print(f"healthcheck: 探测 pid={pid} 失败: {e}", file=sys.stderr)
        return 1

    print(f"healthcheck ok: boot={str(st.get('boot_id'))[:8]} pid={pid} "
          f"writes={st.get('status_writes')} hb_age={mtime_age:.2f}s "
          f"fds={st.get('open_fds')}/{st.get('fd_limit')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
