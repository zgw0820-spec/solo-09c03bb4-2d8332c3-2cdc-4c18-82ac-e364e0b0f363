"""模拟 docker-compose 拓扑的本地冒烟演练（三真实进程）。

启动：
  进程A 交换机1 gNMI:50051 control:8081
  进程B 交换机2 gNMI:50052 control:8082
  进程C 网管 web:8000，通过 gNMI 订阅两台交换机
然后通过网管 HTTP API 走查全部需求场景，逐项打印 PASS/FAIL。
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

import httpx

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable
ENV = dict(os.environ, PYTHONPATH=ROOT)

procs: list[subprocess.Popen] = []


def start(name, env_extra, logfile):
    env = dict(ENV, **env_extra)
    log = open(logfile, "w")
    p = subprocess.Popen(
        [PY, "-m", "app.run_switch" if env_extra.get("ROLE") == "switch"
         else "app.run_nms"],
        cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    procs.append(p)
    print(f"[start] {name} pid={p.pid} log={logfile}")
    return p


def wait_state(url, timeout=15.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            r = httpx.get(url, timeout=2.0)
            if r.status_code == 200:
                return r.json()
        except httpx.HTTPError as exc:
            last = exc
        time.sleep(0.4)
    raise RuntimeError(f"等待 {url} 就绪超时：{last}")


def wait_until(predicate, desc, timeout=12.0, interval=0.3):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            print(f"  PASS: {desc}")
            return True
        time.sleep(interval)
    print(f"  FAIL: {desc}")
    return False


results: list[bool] = []


def check(cond, desc):
    results.append(bool(cond))
    print(f"  {'PASS' if cond else 'FAIL'}: {desc}")


def main() -> int:
    start("switch1", {
        "ROLE": "switch", "SWITCH_NAME": "SW1", "GNMI_PORT": "50051",
        "CONTROL_PORT": "8081", "SYNC_DELAY": "0.4",
        "INITIAL_PORTS": "Ethernet1:UP,Ethernet2:UP,Ethernet3:DOWN,Ethernet4:UP",
    }, "/tmp/smoke_sw1.log")
    start("switch2", {
        "ROLE": "switch", "SWITCH_NAME": "SW2", "GNMI_PORT": "50052",
        "CONTROL_PORT": "8082", "SYNC_DELAY": "0.4",
        "INITIAL_PORTS": "Ethernet1:UP,Ethernet2:UP,Ethernet3:UP,Ethernet4:DOWN",
    }, "/tmp/smoke_sw2.log")
    start("nms", {
        "ROLE": "nms", "WEB_PORT": "8000",
        "SW1_GNMI": "127.0.0.1:50051", "SW2_GNMI": "127.0.0.1:50052",
        "SW1_CONTROL": "http://127.0.0.1:8081", "SW2_CONTROL": "http://127.0.0.1:8082",
        "RECONNECT_DELAY": "1.5",
    }, "/tmp/smoke_nms.log")

    base = "http://127.0.0.1:8000"
    try:
        # ---------- 1) 首次同步 ----------
        print("\n[1] 首次 gNMI 同步")
        ok = wait_until(
            lambda: all(d["sync"] == "SYNCHRONIZED"
                        for d in wait_state(f"{base}/api/devices")),
            "两台设备均完成首次同步")
        check(ok, "前置就绪")
        if not ok:
            return 1

        state = httpx.get(f"{base}/api/state").json()
        sw1_ports = {p["name"]: p for p in state["ports"] if p["device_id"] == "sw1"}
        check(sw1_ports["Ethernet3"]["oper_status"] == "DOWN", "SW1 Ethernet3 初始 DOWN")
        down_alarms = [a for a in state["alarms"]
                       if a["device_id"] == "sw1" and a["port"] == "Ethernet3"]
        check(len(down_alarms) == 1 and down_alarms[0]["status"] == "OPEN",
              "初始 DOWN 口自动开启告警")

        # ---------- 2) 实时 DOWN 开告警 / UP 结清 ----------
        print("\n[2] ON_CHANGE 实时更新与告警生命周期")
        httpx.put(f"{base}/api/devices/sw1/ports/Ethernet1/status", json={"status": "DOWN"})
        wait_until(lambda: any(a["device_id"] == "sw1" and a["port"] == "Ethernet1"
                               and a["status"] == "OPEN"
                               for a in httpx.get(f"{base}/api/alarms").json()),
                   "Ethernet1 DOWN 后开启告警")
        alarm_id = next(a["id"] for a in httpx.get(f"{base}/api/alarms").json()
                        if a["device_id"] == "sw1" and a["port"] == "Ethernet1")
        httpx.put(f"{base}/api/devices/sw1/ports/Ethernet1/status", json={"status": "UP"})
        wait_until(lambda: next(a for a in httpx.get(f"{base}/api/alarms").json()
                                if a["id"] == alarm_id)["status"] == "CLEARED",
                   "Ethernet1 UP 后同一告警结清")
        cleared = next(a for a in httpx.get(f"{base}/api/alarms").json()
                       if a["id"] == alarm_id)
        check(cleared["close_reason"] == "RECOVERED" and not cleared["recovery_unknown"],
              "实时恢复：RECOVERED 且恢复时间已知")

        # ---------- 3) 断流：旧表/告警待确认并沿用 ----------
        print("\n[3] 断流后旧数据待确认、继续沿用")
        httpx.post(f"{base}/api/devices/sw1/disconnect")
        wait_until(lambda: next(d for d in httpx.get(f"{base}/api/devices").json()
                                if d["id"] == "sw1")["conn"] == "DISCONNECTED",
                   "SW1 进入 DISCONNECTED")
        s = httpx.get(f"{base}/api/state").json()
        sw1 = next(d for d in s["devices"] if d["id"] == "sw1")
        check(sw1["stale"] is True, "设备标记待确认")
        check(all(p["stale"] for p in s["ports"] if p["device_id"] == "sw1"),
              "旧端口表全部待确认且仍展示")
        check(all(a["stale"] for a in s["alarms"] if a["device_id"] == "sw1"),
              "告警全部待确认且继续沿用")

        # ---------- 4) 一台断流，另一台照常更新 ----------
        print("\n[4] 一台断流期间另一台独立更新")
        httpx.put(f"{base}/api/devices/sw2/ports/Ethernet1/status", json={"status": "DOWN"})
        wait_until(lambda: any(a["device_id"] == "sw2" and a["port"] == "Ethernet1"
                               and a["status"] == "OPEN"
                               for a in httpx.get(f"{base}/api/alarms").json()),
                   "SW2 照常产生 DOWN 告警")
        httpx.put(f"{base}/api/devices/sw2/ports/Ethernet1/status", json={"status": "UP"})
        wait_until(lambda: any(a["device_id"] == "sw2" and a["port"] == "Ethernet1"
                               and a["status"] == "CLEARED"
                               for a in httpx.get(f"{base}/api/alarms").json()),
                   "SW2 照常结清告警")

        # ---------- 5) 同步中途再次断开 ----------
        print("\n[5] 重连同步中途再次断开，旧数据继续沿用")
        httpx.post(f"{base}/api/devices/sw1/arm-mid-sync-break")
        wait_until(lambda: any("同步中途再次断开" in e["message"]
                               for e in httpx.get(f"{base}/api/events?limit=100").json()
                               if e["device"] == "sw1"),
                   "发生同步中途再次断开")
        s = httpx.get(f"{base}/api/state").json()
        sw1 = next(d for d in s["devices"] if d["id"] == "sw1")
        ports1 = {p["name"]: p for p in s["ports"] if p["device_id"] == "sw1"}
        check(sw1["stale"] is True, "设备保持待确认")
        check(len(ports1) == 4 and all(p["stale"] for p in ports1.values()),
              "部分快照未生效，旧端口表原样沿用")

        # ---------- 6) 再次重连完成同步：恢复时间未知 / 沿用告警 ----------
        print("\n[6] 完整重连同步，端口表与告警一起更新")
        # 断流期间把原 DOWN 口 Ethernet3 恢复为 UP
        httpx.put(f"{base}/api/devices/sw1/ports/Ethernet3/status", json={"status": "UP"})
        wait_until(lambda: next(d for d in httpx.get(f"{base}/api/devices").json()
                                if d["id"] == "sw1")["sync"] == "SYNCHRONIZED",
                   "SW1 重新完成同步")
        s = httpx.get(f"{base}/api/state").json()
        sw1 = next(d for d in s["devices"] if d["id"] == "sw1")
        check(sw1["stale"] is False, "同步后待确认解除")
        e3 = next(a for a in s["alarms"]
                  if a["device_id"] == "sw1" and a["port"] == "Ethernet3")
        check(e3["status"] == "CLEARED" and e3["close_reason"] == "RECOVERED"
              and e3["recovery_unknown"] is True,
              "断流期间恢复 UP：结清并注明恢复时间未知")

        # ---------- 7) 快照缺失端口：移除并 REMOVED 结清 ----------
        print("\n[7] 快照缺失端口的移除结清")
        httpx.put(f"{base}/api/devices/sw1/ports/Ethernet2/status", json={"status": "DOWN"})
        wait_until(lambda: any(a["device_id"] == "sw1" and a["port"] == "Ethernet2"
                               and a["status"] == "OPEN"
                               for a in httpx.get(f"{base}/api/alarms").json()),
                   "Ethernet2 产生 OPEN 告警")
        httpx.post(f"{base}/api/devices/sw1/disconnect")
        wait_until(lambda: next(d for d in httpx.get(f"{base}/api/devices").json()
                                if d["id"] == "sw1")["conn"] == "DISCONNECTED",
                   "SW1 再次断流")
        httpx.delete(f"{base}/api/devices/sw1/ports/Ethernet2")
        wait_until(lambda: next(d for d in httpx.get(f"{base}/api/devices").json()
                                if d["id"] == "sw1")["sync"] == "SYNCHRONIZED",
                   "SW1 重连并完成同步")
        s = httpx.get(f"{base}/api/state").json()
        ports1 = {p["name"]: p for p in s["ports"] if p["device_id"] == "sw1"}
        check("Ethernet2" not in ports1, "缺失端口已从端口表移除")
        e2 = next(a for a in s["alarms"]
                  if a["device_id"] == "sw1" and a["port"] == "Ethernet2")
        check(e2["status"] == "CLEARED" and e2["close_reason"] == "REMOVED",
              "缺失端口告警以 REMOVED 结清")

        # ---------- 8) 手动重连 + 首页可访问 ----------
        print("\n[8] 手动重连与静态页面")
        r = httpx.post(f"{base}/api/devices/sw1/reconnect")
        check(r.status_code == 200, "手动重连接口可用")
        page = httpx.get(f"{base}/", timeout=5.0)
        check(page.status_code == 200 and "上联故障演示网管" in page.text,
              "网管首页可访问")

        # SSE 首帧
        with httpx.stream("GET", f"{base}/api/stream", timeout=10.0) as resp:
            first = next(resp.iter_lines())
            check(first.startswith("event: state"), "SSE 推送状态帧")

    finally:
        print("\n[teardown] 停止三个进程")
        for p in reversed(procs):
            p.send_signal(signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()

    print("\n================ 结果汇总 ================")
    print(f"共 {len(results)} 项，通过 {sum(results)} 项，失败 {results.count(False)} 项")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
