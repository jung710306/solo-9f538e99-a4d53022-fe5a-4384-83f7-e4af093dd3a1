#!/usr/bin/env python3
"""生命周期验收（任务指定的三项自测，自包含、不依赖 Docker 守护进程）：

  A. 空闲写入纪律：receiver 启动发布首份完整状态（status_writes=1）后，
     4 秒纯安静窗口内 status_writes 不变、status.json 字节完全不变
     （没有周期性整份重写），而 mtime 心跳照常推进；网页 API 显示在线。
  B. 满额下的状态变化：用真实 TCP 连接 + 诊断文件把 fd 占满到 24/24，
     分别触发「设备退出」「诊断文件关闭」「新设备接入」，每次变化后
     1 秒内 status_writes 推进且新字段落盘（写盘走常驻 fd，满额也成功）；
     receiver 日志里的整份写入条数与 status_writes 完全一致。
  C. 强停重启：kill -9 接收进程 A 后，真实 Flask 网页的 /api/status
     在 3 秒内返回 stale=true，且最后一份完整状态的全部字段仍可读取；
     用同一共享卷（同一 status.json/control.fifo 路径）启动新进程 B，
     healthcheck.py（即 docker-compose healthcheck 原样命令）在 B 发布
     首份完整状态后退出 0、在 A 已死时退出非 0；网页随后恢复在线并
     能继续响应状态变化。

脚本自行拉起 receiver 与 web（web 用普通模式启动以加载 Flask），
报告写入 test-results/lifecycle.json。
"""

from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

RECV_HOST = "127.0.0.1"
RECV_PORT = int(os.environ.get("LIFECYCLE_RECV_PORT", "19010"))
WEB_PORT = int(os.environ.get("LIFECYCLE_WEB_PORT", "8011"))
FD_LIMIT = int(os.environ.get("LIFECYCLE_FD_LIMIT", "24"))
DIAG_INIT = int(os.environ.get("LIFECYCLE_DIAG_INIT", "4"))
CHANGE_LIMIT_S = 1.0
STALE_LIMIT_S = 3.0

results: list[dict] = []
log_handles: list = []


def check(name: str, ok: bool, detail: dict) -> bool:
    results.append({"check": name, "ok": bool(ok), "detail": detail})
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: "
          f"{json.dumps(detail, ensure_ascii=False)[:400]}", flush=True)
    return bool(ok)


# ---------------------------------------------------------------------------
# 通用小工具
# ---------------------------------------------------------------------------
def http_json(path: str, timeout: float = 5.0) -> dict:
    with urllib.request.urlopen(f"http://{RECV_HOST}:{WEB_PORT}{path}", timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def http_text(path: str, timeout: float = 5.0) -> str:
    with urllib.request.urlopen(f"http://{RECV_HOST}:{WEB_PORT}{path}", timeout=timeout) as r:
        return r.read().decode("utf-8", errors="replace")


def status_path(vol: str) -> str:
    return os.path.join(vol, "status.json")


def fifo_path(vol: str) -> str:
    return os.path.join(vol, "control.fifo")


def try_read_status(vol: str) -> dict | None:
    """容错读取：重写瞬间半包/截断时返回 None，由调用方轮询。"""
    try:
        with open(status_path(vol), "rb") as f:
            return json.loads(f.read().decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def read_status_strict(vol: str, tries: int = 50) -> dict:
    for _ in range(tries):
        st = try_read_status(vol)
        if st is not None:
            return st
        time.sleep(0.1)
    raise RuntimeError(f"无法读取完整状态: {status_path(vol)}")


def wait_until(predicate, timeout: float, interval: float = 0.02, vol: str | None = None):
    """轮询 status.json 直到 predicate(st) 为真；返回 (ok, last_st, elapsed_s)。"""
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = try_read_status(vol) if vol is not None else None
        if last is not None:
            try:
                if predicate(last):
                    return True, last, time.time() - t0
            except Exception:
                pass
        time.sleep(interval)
    return False, last, time.time() - t0


def write_fifo(vol: str, action: str) -> None:
    payload = (json.dumps({"action": action, "ts": int(time.time() * 1000)}) + "\n").encode()
    fd = os.open(fifo_path(vol), os.O_WRONLY | os.O_NONBLOCK)
    try:
        os.write(fd, payload)
    finally:
        os.close(fd)


def spawn_receiver(vol: str, tag: str) -> subprocess.Popen:
    log_path = os.path.join(vol, f"receiver-{tag}.log")
    lf = open(log_path, "wb")
    log_handles.append(lf)
    env = dict(os.environ)
    env.update({
        "RECV_HOST": RECV_HOST,
        "RECV_PORT": str(RECV_PORT),
        "FD_LIMIT": str(FD_LIMIT),
        "DIAG_INIT": str(DIAG_INIT),
        "CONTROL_FIFO": fifo_path(vol),
        "STATUS_FILE": status_path(vol),
        "SHARED_DIR": vol,
        "HEARTBEAT_INTERVAL": "0.5",
    })
    return subprocess.Popen(
        [sys.executable, "-I", os.path.join(ROOT, "receiver", "receiver.py")],
        cwd=ROOT, env=env, stdout=lf, stderr=subprocess.STDOUT,
    )


def spawn_web(vol: str) -> subprocess.Popen:
    log_path = os.path.join(vol, "web.log")
    lf = open(log_path, "wb")
    log_handles.append(lf)
    env = dict(os.environ)
    env.update({
        "RECV_HOST": RECV_HOST,
        "RECV_PORT": str(RECV_PORT),
        "CONTROL_FIFO": fifo_path(vol),
        "STATUS_FILE": status_path(vol),
        "WEB_PORT": str(WEB_PORT),
        "STATUS_STALE_MS": "1500",
    })
    # 注意：web 不带 -I，以便加载用户站点/镜像里安装的 Flask
    return subprocess.Popen(
        [sys.executable, os.path.join(ROOT, "web", "app.py")],
        cwd=ROOT, env=env, stdout=lf, stderr=subprocess.STDOUT,
    )


def wait_web_up(timeout: float = 15.0) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            http_text("/", timeout=2)
            return True
        except Exception:
            time.sleep(0.2)
    return False


def send_reading_and_ack(sock: socket.socket, timeout: float = 3.0):
    fid = uuid.uuid4().hex
    frame = {"type": "reading", "id": fid, "device": "lc-device",
             "voltage": 220.0, "ts": int(time.time() * 1000)}
    sock.sendall((json.dumps(frame) + "\n").encode())
    sock.settimeout(timeout)
    buf = bytearray()
    while b"\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("对端关闭连接")
        buf.extend(chunk)
    reply = json.loads(buf.split(b"\n", 1)[0].decode("utf-8"))
    return reply, fid


def healthcheck(vol: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env.update({"STATUS_FILE": status_path(vol), "HEALTH_FRESH_S": "3"})
    return subprocess.run(
        [sys.executable, os.path.join(ROOT, "receiver", "healthcheck.py")],
        cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, timeout=8,
    )


def port_free(port: int) -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        s.close()


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def main() -> int:
    if not port_free(RECV_PORT) or not port_free(WEB_PORT):
        print(f"端口占用：RECV_PORT={RECV_PORT} WEB_PORT={WEB_PORT}，请用环境变量换端口")
        return 2

    vol = tempfile.mkdtemp(prefix="ups-fd-lifecycle-")
    print(f"共享卷（临时目录，模拟 Docker named volume）: {vol}", flush=True)

    proc_a = proc_b = web = None
    fill_socks: list[socket.socket] = []
    failures = 0
    try:
        # ---- 启动接收进程 A，等首份完整状态 --------------------------------
        t_start = time.time()
        proc_a = spawn_receiver(vol, "a")
        ok, st_a0, pub_s = wait_until(
            lambda s: s.get("status_writes") == 1 and s.get("boot_id"),
            timeout=10, interval=0.05, vol=vol)
        if not check("A0-接收进程 A 启动并发布首份完整状态（writes=1）",
                     ok and st_a0 is not None and st_a0.get("fd_limit") == FD_LIMIT
                     and st_a0.get("diag_open") == DIAG_INIT,
                     {"first_publish_s": round(pub_s, 3),
                      "status": st_a0}):
            return 1
        boot_a = st_a0["boot_id"]
        pid_a = st_a0["pid"]
        first_publish_after_spawn = round(time.time() - t_start, 3)

        # ---- 启动真实 Flask 值班页 ----------------------------------------
        web = spawn_web(vol)
        if not wait_web_up():
            print(open(os.path.join(vol, "web.log"), "rb").read().decode(errors="replace"))
            check("A1-Flask 网页启动", False, {})
            return 1
        page_html = http_text("/")
        check("A1-值班页包含写入次数/过期提示等新元素",
              "整份状态实际写入" in page_html and "st-stale-banner" in page_html
              and "refreshStatus" in page_html,
              {"html_bytes": len(page_html)})

        ws_st = http_json("/api/status")
        check("A2-网页 API 初始在线且带新字段",
              ws_st.get("stale") is False and ws_st.get("boot_id") == boot_a
              and ws_st.get("status_writes") == 1
              and isinstance(ws_st.get("heartbeat_age_ms"), int),
              {k: ws_st.get(k) for k in ("stale", "boot_id", "status_writes",
                                         "heartbeat_age_ms", "pid")})

        # ---- 场景 1：空闲 4s 不整份重写 -----------------------------------
        st_idle0 = read_status_strict(vol)
        raw0 = open(status_path(vol), "rb").read()
        mt0 = os.stat(status_path(vol)).st_mtime_ns
        time.sleep(4.0)
        st_idle1 = read_status_strict(vol)
        raw1 = open(status_path(vol), "rb").read()
        mt1 = os.stat(status_path(vol)).st_mtime_ns
        ws_idle = http_json("/api/status")
        idle_ok = (st_idle1["status_writes"] == 1 and raw0 == raw1
                   and mt1 > mt0 and ws_idle.get("stale") is False
                   and ws_idle.get("status_writes") == 1)
        if not check("B1-空闲 4s：整份 JSON 零重写（计数=1、字节不变），mtime 心跳推进、网页在线",
                     idle_ok,
                     {"writes": st_idle1["status_writes"],
                      "raw_bytes_identical": raw0 == raw1,
                      "mtime_advanced_ms": round((mt1 - mt0) / 1e6, 1),
                      "web_heartbeat_age_ms": ws_idle.get("heartbeat_age_ms"),
                      "web_stale": ws_idle.get("stale"),
                      "uptime_s_in_snapshot": st_idle1.get("uptime_s")}):
            failures += 1

        # ---- 准备：真实连接 + 诊断文件把 fd 占满到 24/24 -------------------
        busy_seen = False
        fill_deadline = time.time() + 25
        while time.time() < fill_deadline:
            st = try_read_status(vol)
            if st is not None and st.get("spare_slots", 1) == 0:
                break
            try:
                s = socket.create_connection((RECV_HOST, RECV_PORT), timeout=3)
                reply, fid = send_reading_and_ack(s, timeout=2.5)
            except (OSError, socket.timeout, ConnectionError):
                time.sleep(0.2)
                continue
            if reply.get("type") == "busy":
                busy_seen = True
                s.close()
                continue
            if reply.get("type") == "ack" and reply.get("id") == fid:
                fill_socks.append(s)
            else:
                s.close()
            time.sleep(0.02)

        guard = 0
        while guard < FD_LIMIT + 8:
            st = try_read_status(vol)
            if st is None or st.get("spare_slots", 0) <= 0:
                break
            write_fifo(vol, "diag_open")
            guard += 1
            time.sleep(0.12)

        ok_full, st_full, _ = wait_until(
            lambda s: s.get("spare_slots") == 0 and s.get("open_fds") == FD_LIMIT,
            timeout= 6, interval=0.05, vol=vol)
        if not check("B2-已用真实连接+诊断文件把 fd 占满 24/24（过程中见过 busy=%s）" % busy_seen,
                     ok_full, {k: st_full.get(k) if st_full else None
                               for k in ("open_fds", "fd_limit", "spare_slots",
                                         "devices", "diag_open", "reserve_held",
                                         "busy_sent", "status_writes")}):
            failures += 1
            # 满额失败则后续满额变化断言无意义，直接跳到强停/重启段
            raise RuntimeError("未能占满 fd，终止满额变化测试")

        w_full = st_full["status_writes"]
        devices_full = st_full["devices"]
        diag_full = st_full["diag_open"]

        # ---- 场景 2a：满额下设备退出，1s 内发布 ---------------------------
        victim = fill_socks.pop(0)
        base = read_status_strict(vol)
        w_base = base["status_writes"]
        t0 = time.time()
        victim.close()
        ok_e1, st_e1, elapsed_e1 = wait_until(
            lambda s: s["status_writes"] > w_base and s["devices"] == base["devices"] - 1,
            timeout=CHANGE_LIMIT_S, interval=0.02, vol=vol)
        lat_e1_ms = round((time.time() - t0) * 1000)
        e1_ok = ok_e1 and lat_e1_ms <= CHANGE_LIMIT_S * 1000 and \
            st_e1.get("last_write_reason") == "device_disconnect"
        if not check("B3-满额下设备退出：1s 内整份状态发布（devices-1，reason=device_disconnect）",
                     e1_ok,
                     {"latency_ms": lat_e1_ms, "poll_elapsed_ms": round(elapsed_e1 * 1000),
                      "writes": st_e1.get("status_writes") if st_e1 else None,
                      "reason": st_e1.get("last_write_reason") if st_e1 else None,
                      "open_fds": st_e1.get("open_fds") if st_e1 else None,
                      "spare": st_e1.get("spare_slots") if st_e1 else None}):
            failures += 1

        # 用一个诊断文件吃掉退出腾出的名额，重新回到满额
        write_fifo(vol, "diag_open")
        ok_refill1, st_refill1, _ = wait_until(
            lambda s: s.get("spare_slots") == 0, timeout=3, interval=0.02, vol=vol)
        if not ok_refill1:
            check("B3-回填至满额（diag_open）", False,
                  {"st": st_refill1})
            failures += 1

        # ---- 场景 2b：满额下诊断文件关闭，1s 内发布 -----------------------
        base = read_status_strict(vol)
        w_base = base["status_writes"]
        diag_base = base["diag_open"]
        t0 = time.time()
        write_fifo(vol, "diag_close")
        ok_e2, st_e2, elapsed_e2 = wait_until(
            lambda s: s["status_writes"] > w_base and s["diag_open"] == diag_base - 1,
            timeout=CHANGE_LIMIT_S, interval=0.02, vol=vol)
        lat_e2_ms = round((time.time() - t0) * 1000)
        e2_ok = ok_e2 and lat_e2_ms <= CHANGE_LIMIT_S * 1000 and \
            st_e2.get("last_write_reason") == "diag_close"
        if not check("B4-满额下关闭诊断文件：1s 内整份状态发布（diag-1，reason=diag_close）",
                     e2_ok,
                     {"latency_ms": lat_e2_ms, "poll_elapsed_ms": round(elapsed_e2 * 1000),
                      "writes": st_e2.get("status_writes") if st_e2 else None,
                      "reason": st_e2.get("last_write_reason") if st_e2 else None,
                      "diag_open": st_e2.get("diag_open") if st_e2 else None,
                      "spare": st_e2.get("spare_slots") if st_e2 else None}):
            failures += 1

        # ---- 场景 2c：刚腾出名额，新设备接入，1s 内发布且握手 ACK ---------
        base = read_status_strict(vol)
        w_base = base["status_writes"]
        devices_base = base["devices"]
        t0 = time.time()
        new_sock = socket.create_connection((RECV_HOST, RECV_PORT), timeout=3)
        reply_new, fid_new = send_reading_and_ack(new_sock, timeout=3.0)
        handshake_ok = reply_new.get("type") == "ack" and reply_new.get("id") == fid_new
        ok_e3, st_e3, elapsed_e3 = wait_until(
            lambda s: s["status_writes"] > w_base and s["devices"] == devices_base + 1,
            timeout=CHANGE_LIMIT_S, interval=0.02, vol=vol)
        lat_e3_ms = round((time.time() - t0) * 1000)
        e3_ok = handshake_ok and ok_e3 and lat_e3_ms <= CHANGE_LIMIT_S * 1000 and \
            st_e3.get("last_write_reason") == "device_connect"
        if e3_ok:
            fill_socks.append(new_sock)
        else:
            new_sock.close()
        if not check("B5-空位出现后新设备接入：握手 ACK 且 1s 内发布（devices+1）",
                     e3_ok,
                     {"latency_ms": lat_e3_ms, "poll_elapsed_ms": round(elapsed_e3 * 1000),
                      "handshake": reply_new.get("type"),
                      "writes": st_e3.get("status_writes") if st_e3 else None,
                      "reason": st_e3.get("last_write_reason") if st_e3 else None,
                      "devices": st_e3.get("devices") if st_e3 else None}):
            failures += 1

        time.sleep(0.6)  # 让最后一批日志 flush
        st_a_final = read_status_strict(vol)
        # 独立核对：receiver 日志中每条「状态整份写入」计数应与 status_writes 一致
        log_text = open(os.path.join(vol, "receiver-a.log"), "rb").read().decode(
            "utf-8", errors="replace")
        write_lines = re.findall(r"状态整份写入 #(\d+) reason=(\S+)", log_text)
        log_write_count = len(write_lines)
        log_max_seq = max((int(n) for n, _ in write_lines), default=0)
        reasons_seen = [r for _, r in write_lines]
        log_count_ok = (log_write_count == st_a_final["status_writes"]
                        and log_max_seq == st_a_final["status_writes"])
        if not check("B6-写入计数与 receiver 日志逐条一致（页面数字=真实整份写入次数）",
                     log_count_ok,
                     {"status_writes": st_a_final["status_writes"],
                      "log_write_lines": log_write_count,
                      "log_max_seq": log_max_seq,
                      "reasons": reasons_seen}):
            failures += 1

        # ---- 场景 3a：强停 A，网页 3s 内标过期且最后完整状态仍可查看 ------
        last_complete = dict(st_a_final)
        raw_last = open(status_path(vol), "rb").read()
        proc_a.kill()  # SIGKILL，不走优雅退出、不删 status.json
        proc_a.wait(timeout=5)
        t_kill = time.time()
        stale_at = None
        stale_payload = None
        web_poll_errors = 0
        while time.time() - t_kill < STALE_LIMIT_S:
            try:
                ws = http_json("/api/status", timeout=2)
            except Exception:
                web_poll_errors += 1
                time.sleep(0.05)
                continue
            if ws.get("stale") is True:
                stale_at = time.time() - t_kill
                stale_payload = ws
                break
            time.sleep(0.05)
        stale_ok = (stale_at is not None and stale_at <= STALE_LIMIT_S
                    and stale_payload is not None
                    and stale_payload.get("boot_id") == boot_a
                    and stale_payload.get("pid") == pid_a
                    and stale_payload.get("status_writes") == last_complete["status_writes"]
                    and all(k in stale_payload for k in
                            ("open_fds", "fd_limit", "devices", "diag_open",
                             "accept_failures", "busy_sent", "started_at_ms")))
        file_intact = False
        try:
            after_kill = open(status_path(vol), "rb").read()
            json.loads(after_kill.decode())
            file_intact = after_kill == raw_last
        except Exception:
            file_intact = False
        if not check("C1-强停 receiver A 后网页 3s 内把最后完整状态标过期且仍可查看",
                     stale_ok and file_intact,
                     {"stale_detect_s": round(stale_at, 3) if stale_at is not None else None,
                      "limit_s": STALE_LIMIT_S,
                      "web_stale": stale_payload.get("stale") if stale_payload else None,
                      "web_heartbeat_age_ms": stale_payload.get("heartbeat_age_ms")
                      if stale_payload else None,
                      "returned_boot": stale_payload.get("boot_id") if stale_payload else None,
                      "returned_writes": stale_payload.get("status_writes") if stale_payload else None,
                      "last_file_bytes_intact": file_intact,
                      "web_poll_errors": web_poll_errors}):
            failures += 1

        # healthcheck 对已死的 A 必须失败（pid 消失 / 心跳过期）
        hc_dead = healthcheck(vol)
        check("C2-compose healthcheck 对强停后的旧状态判定不健康（rc!=0）",
              hc_dead.returncode != 0,
              {"rc": hc_dead.returncode, "output": hc_dead.stdout.strip()[-300:]})

        # ---- 场景 3b：沿用同一卷重启 B，等首份完整状态才就绪 --------------
        t_restart = time.time()
        proc_b = spawn_receiver(vol, "b")
        ok_b, st_b, first_b_elapsed = wait_until(
            lambda s: s.get("boot_id") != boot_a and s.get("status_writes") == 1,
            timeout=10, interval=0.05, vol=vol)
        b_first_pub_s = round(time.time() - t_restart, 3)
        if not check("C3-同卷重启的新进程 B 发布首份完整状态（新 boot_id，writes 重新从 1 起）",
                     ok_b and st_b is not None,
                     {"first_publish_after_restart_s": b_first_pub_s,
                      "poll_elapsed_s": round(first_b_elapsed, 3),
                      "boot_b": st_b.get("boot_id") if st_b else None,
                      "pid_b": st_b.get("pid") if st_b else None,
                      "diag_init": st_b.get("diag_open") if st_b else None}):
            failures += 1
            raise RuntimeError("B 未发布首份状态")
        boot_b = st_b["boot_id"]
        pid_b = st_b["pid"]

        # 原样执行 compose healthcheck 命令（python receiver/healthcheck.py）
        hc_b = None
        hc_out = ""
        for _ in range(6):
            hc_b = healthcheck(vol)
            hc_out = hc_b.stdout.strip()
            if hc_b.returncode == 0:
                break
            time.sleep(0.5)
        check("C4-新进程首份状态后 healthcheck 通过（等同 Compose service_healthy 门槛）",
              hc_b is not None and hc_b.returncode == 0,
              {"rc": hc_b.returncode if hc_b else None, "output": hc_out[-300:]})

        # 网页自动恢复在线（mtime 心跳重新新鲜 + 新 boot_id），直接轮询网页 API
        t_w = time.time()
        ws_b = None
        web_recover_s = None
        while time.time() - t_w < 6:
            try:
                cand = http_json("/api/status")
            except Exception:
                time.sleep(0.1)
                continue
            if cand.get("stale") is False and cand.get("boot_id") == boot_b:
                ws_b = cand
                web_recover_s = time.time() - t_w
                break
            time.sleep(0.1)
        check("C5-网页随新进程恢复在线并显示新代次",
              ws_b is not None and ws_b.get("pid") == pid_b and ws_b.get("status_writes") == 1,
              {"web_recover_after_poll_s": round(web_recover_s, 3) if ws_b else None,
               "web": {k: ws_b.get(k) for k in ("stale", "boot_id", "pid", "status_writes",
                                                 "heartbeat_age_ms")} if ws_b else None})

        # 恢复后事件驱动仍然工作：B 上开一个诊断文件 -> writes 1→2，网页可见
        w_b_base = ws_b["status_writes"] if ws_b else 1
        write_fifo(vol, "diag_open")
        ok_chg, st_chg, _ = wait_until(
            lambda s: s.get("boot_id") == boot_b and s.get("status_writes") == w_b_base + 1
            and s.get("diag_open") == DIAG_INIT + 1,
            timeout=2, interval=0.02, vol=vol)
        ws_after = http_json("/api/status")
        check("C6-重启恢复后状态变化仍事件驱动发布且网页同步",
              ok_chg and ws_after.get("boot_id") == boot_b
              and ws_after.get("status_writes") == w_b_base + 1
              and ws_after.get("stale") is False,
              {"file": {"writes": st_chg.get("status_writes") if st_chg else None,
                        "diag_open": st_chg.get("diag_open") if st_chg else None,
                        "reason": st_chg.get("last_write_reason") if st_chg else None},
               "web_writes": ws_after.get("status_writes"),
               "web_stale": ws_after.get("stale")})

    except Exception as e:
        print(f"[ERROR] 生命周期测试异常: {type(e).__name__}: {e}", flush=True)
        results.append({"check": "TEST_EXCEPTION", "ok": False,
                        "detail": {"error": f"{type(e).__name__}: {e}"}})
        failures += 1
    finally:
        # 清理连接与子进程
        for s in fill_socks:
            try:
                s.close()
            except OSError:
                pass
        for p in (proc_b, proc_a):
            if p is not None and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=5)
        if web is not None and web.poll() is None:
            web.terminate()
            try:
                web.wait(timeout=5)
            except subprocess.TimeoutExpired:
                web.kill()
        for lf in log_handles:
            try:
                lf.close()
            except OSError:
                pass

    out_dir = os.path.join(ROOT, "test-results")
    os.makedirs(out_dir, exist_ok=True)
    report = {
        "ts": int(time.time()),
        "volume": vol,
        "ports": {"receiver": RECV_PORT, "web": WEB_PORT},
        "total": len(results),
        "passed": sum(1 for r in results if r["ok"]),
        "failed": sum(1 for r in results if not r["ok"]),
        "checks": results,
    }
    with open(os.path.join(out_dir, "lifecycle.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print("\n==== 生命周期自测汇总 ====")
    print(json.dumps({k: report[k] for k in ("total", "passed", "failed", "volume")},
                     ensure_ascii=False))
    print("明细已写入 test-results/lifecycle.json；进程日志在", vol)
    return 1 if failures or report["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
