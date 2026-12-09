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
        "MIRROR_ENABLED": "true", "MIRROR_INGRESS": "Ethernet1",
        "MIRROR_EGRESS": "Ethernet2", "MIRROR_QUEUE_CAPACITY": "8",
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

        # ---------- 9) 上联端口镜像演练 ----------
        print("\n[9] 上联端口镜像演练：换口 / 队满 / 名额释放")
        murl = f"{base}/api/devices/sw1/mirror"
        # 第 7 段把 Ethernet2（镜像业务出口）移除过，先恢复并等待 ON_CHANGE 生效
        httpx.put(f"{base}/api/devices/sw1/ports/Ethernet2/status",
                  json={"status": "UP"})
        # 镜像段需要一个确定的 DOWN 镜像口，把 Ethernet3 置回 DOWN
        httpx.put(f"{base}/api/devices/sw1/ports/Ethernet3/status",
                  json={"status": "DOWN"})
        wait_until(lambda: next(
            p for p in httpx.get(f"{base}/api/state").json()["ports"]
            if p["device_id"] == "sw1" and p["name"] == "Ethernet2"
        )["oper_status"] == "UP", "恢复镜像业务出口 Ethernet2=UP")
        wait_until(lambda: next(
            p for p in httpx.get(f"{base}/api/state").json()["ports"]
            if p["device_id"] == "sw1" and p["name"] == "Ethernet3"
        )["oper_status"] == "DOWN", "预置镜像口 Ethernet3=DOWN")
        msnap = httpx.get(murl).json()
        check(msnap["ingress_port"] == "Ethernet1" and msnap["egress_port"] == "Ethernet2",
              "SW1 镜像演练已启用，业务入口/出口预置正确")
        check(msnap["capacity"] == 8 and msnap["pending_used"] == 0,
              "所有会话共用 8 个待领名额，初始全空闲")

        # 未选镜像口试发：原帧送达出口，但不产生副本
        r = httpx.post(f"{murl}/frames?count=1").json()
        check(r["frames"][0]["delivered"] is True
              and r["frames"][0]["mirror_result"] == "NO_SESSION",
              "未选镜像口：原帧送达，镜像结果 NO_SESSION")

        # 选 DOWN 口 Ethernet3：副本只丢并给会话记一次丢弃
        r = httpx.post(f"{murl}/sessions", json={"mirror_port": "Ethernet3"})
        check(r.status_code == 200, "DOWN 口也可被选为镜像口（试发时才判状态）")
        sid_down = r.json()["session"]["id"]
        f = httpx.post(f"{murl}/frames").json()["frames"][0]
        check(f["mirror_result"] == "PORT_DOWN" and f["session_id"] == sid_down,
              "镜像口 DOWN：只丢副本，丢弃归属当前会话")
        check(httpx.get(murl).json()["active_session"]["dropped"] == 1,
              "所属会话丢弃计数 +1")

        # 换 UP 口 Ethernet4，连试 8 帧灌满名额
        r = httpx.post(f"{murl}/sessions", json={"mirror_port": "Ethernet4"})
        sid1 = r.json()["session"]["id"]
        check(sid1 != sid_down, "换镜像口立即建立新会话")
        httpx.post(f"{murl}/frames?count=8")
        msnap = httpx.get(murl).json()
        check(msnap["pending_used"] == 8 and msnap["pending_free"] == 0,
              "8 个共用名额全部占满")

        # 队满再发：只丢副本，原帧仍送达
        f = httpx.post(f"{murl}/frames").json()["frames"][0]
        check(f["delivered"] is True and f["mirror_result"] == "QUEUE_FULL"
              and f["session_id"] == sid1, "名额满：丢弃并计入所属会话，原帧不受影响")

        # 队列满也能立即换口；旧会话副本保留
        r = httpx.post(f"{murl}/sessions", json={"mirror_port": "Ethernet3"})
        sid2 = r.json()["session"]["id"]
        check(sid2 != sid1 and httpx.get(murl).json()["pending_used"] == 8,
              "队满时换口不阻塞，旧会话 8 份副本仍占名额")

        # 换回同一口必须再建新会话
        r = httpx.post(f"{murl}/sessions", json={"mirror_port": "Ethernet3"})
        sid3 = r.json()["session"]["id"]
        check(sid3 != sid2, "换回同一口也建立新会话")

        # 按旧会话领取：逐份释放名额，且只领到旧会话的帧
        r = httpx.post(f"{murl}/sessions/{sid1}/claim")
        check(r.status_code == 200 and r.json()["copy"]["session_id"] == sid1
              and r.json()["state"]["pending_used"] == 7,
              "按会话领取一份，立即释放一个共用名额")
        for _ in range(7):
            rr = httpx.post(f"{murl}/sessions/{sid1}/claim")
            check(rr.status_code == 200, "旧会话剩余副本逐份领取成功")
        msnap = httpx.get(murl).json()
        check(msnap["pending_used"] == 0 and msnap["pending_free"] == 8,
              "旧会话 8 份全部领完，名额全部释放")
        check(httpx.post(f"{murl}/sessions/{sid1}/claim").status_code == 409,
              "会话无副本可领返回 409")
        check(httpx.post(f"{murl}/sessions/ghost/claim").status_code == 404,
              "未知会话领取返回 404")

        # 入口 DOWN 时试发：原帧不送达，也不产生镜像
        httpx.put(f"{base}/api/devices/sw1/ports/Ethernet1/status",
                  json={"status": "DOWN"})
        f = httpx.post(f"{murl}/frames").json()["frames"][0]
        check(f["delivered"] is False and f["delivery_result"] == "INGRESS_DOWN"
              and f["mirror_result"] is None, "业务入口 DOWN：原帧不送达、无镜像副本")
        httpx.put(f"{base}/api/devices/sw1/ports/Ethernet1/status",
                  json={"status": "UP"})
        f = httpx.post(f"{murl}/frames").json()["frames"][0]
        check(f["delivered"] is True and f["session_id"] == sid3,
              "端口恢复后试发恢复，镜像归属当前会话")

        # SW2 未启用镜像演练 -> 404
        check(httpx.get(f"{base}/api/devices/sw2/mirror").status_code == 404,
              "未启用镜像演练的交换机返回 404")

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
