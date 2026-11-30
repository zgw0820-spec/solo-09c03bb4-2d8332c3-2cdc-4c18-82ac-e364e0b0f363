"""端到端集成测试：真实 gNMI gRPC 模拟器 + 订阅线程 + 网管 HTTP API。

直接启动两个 SwitchState 的 gRPC 服务（不经过 uvicorn 的控制面，
控制操作用 SwitchState 方法 + 交换机控制 API（httpx）分别覆盖），
再启动两个 GnmiSubscriber，演练完整故障场景。
"""
import os
import sys
import threading
import time

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.switch_target import SwitchState, build_control_app, serve_grpc  # noqa: E402
from app.subscriber import GnmiSubscriber  # noqa: E402
from app.store import Store, ConnState, SyncState  # noqa: E402


PORTS_INIT = {"Ethernet1": "UP", "Ethernet2": "UP",
              "Ethernet3": "DOWN", "Ethernet4": "UP"}


class Harness:
    def __init__(self, grpc_port, control_port):
        self.grpc_port = grpc_port
        self.control_port = control_port
        self.state = SwitchState(f"sw-{grpc_port}", dict(PORTS_INIT), sync_delay=0.05)
        self.grpc_server = serve_grpc(self.state, grpc_port)
        self.control_app = build_control_app(self.state)
        # 控制面启动真实 HTTP 服务，供网管应用的 httpx 转发访问
        config = uvicorn.Config(self.control_app, host="127.0.0.1",
                                port=control_port, log_level="error")
        self.http_server = uvicorn.Server(config)
        self.http_thread = threading.Thread(
            target=self.http_server.run, name=f"ctrl-{control_port}", daemon=True)
        self.http_thread.start()
        self.client = TestClient(self.control_app)
        self._wait_http_ready()

    def _wait_http_ready(self, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                httpx.get(f"http://127.0.0.1:{self.control_port}/control/state",
                          timeout=1.0)
                return
            except httpx.HTTPError:
                time.sleep(0.05)
        raise RuntimeError(f"control server on {self.control_port} not ready")

    def stop(self):
        self.grpc_server.stop(grace=0)
        self.http_server.should_exit = True
        self.http_thread.join(timeout=5)
        self.client.close()


@pytest.fixture
def harnesses():
    h1 = Harness(50061, 18081)
    h2 = Harness(50062, 18082)
    store = Store()
    store.register_device("sw1", "SW1", "127.0.0.1:50061")
    store.register_device("sw2", "SW2", "127.0.0.1:50062")
    subs = [
        GnmiSubscriber("sw1", "127.0.0.1:50061", store,
                       reconnect_delay=0.3, max_backoff=2.0),
        GnmiSubscriber("sw2", "127.0.0.1:50062", store,
                       reconnect_delay=0.3, max_backoff=2.0),
    ]
    for s in subs:
        s.start()
    yield h1, h2, store, subs
    for s in subs:
        s.stop()
    for s in subs:
        s.join(timeout=3)
    h1.stop()
    h2.stop()


def _wait(predicate, timeout=8.0, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def _dev(store, dev_id):
    return next(d for d in store.snapshot()["devices"] if d["id"] == dev_id)


def _ports(store, dev_id):
    return {p["name"]: p for p in store.snapshot()["ports"] if p["device_id"] == dev_id}


def _alarms(store, dev_id):
    return [a for a in store.snapshot()["alarms"] if a["device_id"] == dev_id]


def test_full_lifecycle(harnesses):
    h1, h2, store, subs = harnesses

    # ---------- 1) 首次同步 ----------
    assert _wait(lambda: all(
        _dev(store, d)["sync"] == SyncState.SYNCHRONIZED.value for d in ("sw1", "sw2")
    )), "两台设备均应完成首次同步"
    assert _ports(store, "sw1")["Ethernet3"]["oper_status"] == "DOWN"
    open_a = [a for a in _alarms(store, "sw1") if a["status"] == "OPEN"]
    assert len(open_a) == 1 and open_a[0]["port"] == "Ethernet3"
    assert open_a[0]["stale"] is False

    # ---------- 2) 实时 ON_CHANGE：DOWN 开告警，UP 结清同一告警 ----------
    h1.client.put("/control/ports/Ethernet1/status", json={"status": "DOWN"})
    assert _wait(lambda: any(
        a["port"] == "Ethernet1" and a["status"] == "OPEN" for a in _alarms(store, "sw1")))
    e1_alarm_id = next(a["id"] for a in _alarms(store, "sw1") if a["port"] == "Ethernet1")

    h1.client.put("/control/ports/Ethernet1/status", json={"status": "UP"})
    assert _wait(lambda: next(
        a for a in _alarms(store, "sw1") if a["id"] == e1_alarm_id
    )["status"] == "CLEARED")
    cleared = next(a for a in _alarms(store, "sw1") if a["id"] == e1_alarm_id)
    assert cleared["close_reason"] == "RECOVERED" and cleared["recovery_unknown"] is False

    # ---------- 3) 制造断流：旧表与告警标待确认并沿用 ----------
    h1.client.post("/control/disconnect")
    assert _wait(lambda: _dev(store, "sw1")["conn"] == ConnState.DISCONNECTED.value)
    assert _dev(store, "sw1")["stale"] is True
    assert all(p["stale"] for p in _ports(store, "sw1").values())
    assert all(a["stale"] for a in _alarms(store, "sw1"))
    # 数据仍在
    assert _ports(store, "sw1")["Ethernet1"]["oper_status"] == "UP"

    # ---------- 4) 一台断流时另一台照常更新 ----------
    h2.client.put("/control/ports/Ethernet1/status", json={"status": "DOWN"})
    assert _wait(lambda: any(
        a["port"] == "Ethernet1" and a["status"] == "OPEN" for a in _alarms(store, "sw2")))
    h2.client.put("/control/ports/Ethernet1/status", json={"status": "UP"})
    assert _wait(lambda: next(
        a for a in _alarms(store, "sw2") if a["port"] == "Ethernet1"
    )["status"] == "CLEARED")
    assert _ports(store, "sw2")["Ethernet1"]["stale"] is False

    # ---------- 5) 同步中途再次断开：部分快照不得生效 ----------
    h1.client.post("/control/arm-mid-sync-break")
    # 事件日志只增不丢，等待“同步中途再次断开”事件，避免轮询瞬时状态的竞态
    assert _wait(lambda: any(
        "同步中途再次断开" in e["message"] for e in store.snapshot()["events"]
        if e["device"] == "sw1"
    )), "应发生同步中途再次断开"
    # 旧数据继续沿用、待确认，部分快照没有被提交
    assert _ports(store, "sw1")["Ethernet1"]["oper_status"] == "UP"
    assert _ports(store, "sw1")["Ethernet1"]["stale"] is True
    assert _dev(store, "sw1")["stale"] is True
    assert len(_ports(store, "sw1")) == len(PORTS_INIT)

    # ---------- 6) 断流期间端口恢复 UP，重连同步后结清且恢复时间未知 ----------
    # Ethernet3 原本 DOWN 且有 OPEN 告警
    e3_alarm = next(a for a in _alarms(store, "sw1")
                    if a["port"] == "Ethernet3" and a["status"] == "OPEN")
    h1.client.put("/control/ports/Ethernet3/status", json={"status": "UP"})
    assert _wait(lambda: _dev(store, "sw1")["sync"] == SyncState.SYNCHRONIZED.value)
    assert _dev(store, "sw1")["stale"] is False
    e3_after = next(a for a in _alarms(store, "sw1") if a["id"] == e3_alarm["id"])
    assert e3_after["status"] == "CLEARED"
    assert e3_after["close_reason"] == "RECOVERED"
    assert e3_after["recovery_unknown"] is True
    assert _ports(store, "sw1")["Ethernet3"]["oper_status"] == "UP"

    # ---------- 7) 快照缺失端口：移除并 REMOVED 结清 ----------
    h1.client.put("/control/ports/Ethernet2/status", json={"status": "DOWN"})
    assert _wait(lambda: any(
        a["port"] == "Ethernet2" and a["status"] == "OPEN" for a in _alarms(store, "sw1")))
    h1.client.post("/control/disconnect")
    assert _wait(lambda: _dev(store, "sw1")["conn"] == ConnState.DISCONNECTED.value)
    h1.client.delete("/control/ports/Ethernet2")
    assert _wait(lambda: _dev(store, "sw1")["sync"] == SyncState.SYNCHRONIZED.value)
    assert "Ethernet2" not in _ports(store, "sw1")
    e2_alarm = next(a for a in _alarms(store, "sw1") if a["port"] == "Ethernet2")
    assert e2_alarm["status"] == "CLEARED" and e2_alarm["close_reason"] == "REMOVED"

    # ---------- 8) 恢复后实时更新恢复正常 ----------
    h1.client.put("/control/ports/Ethernet4/status", json={"status": "DOWN"})
    assert _wait(lambda: any(
        a["port"] == "Ethernet4" and a["status"] == "OPEN" for a in _alarms(store, "sw1")))
    assert _ports(store, "sw1")["Ethernet4"]["stale"] is False


def test_web_api_and_sse(harnesses, monkeypatch):
    """网管 FastAPI 层：API 转发、静态页、SSE 都可用。"""
    h1, h2, store, subs = harnesses
    assert _wait(lambda: all(
        _dev(store, d)["sync"] == SyncState.SYNCHRONIZED.value for d in ("sw1", "sw2")
    ))

    # 直接把模块内设备配置指向测试交换机，避免 reload 产生游离线程
    from app import main as main_mod
    monkeypatch.setattr(main_mod, "DEVICES", [
        {"id": "sw1", "name": "SW1",
         "gnmi_address": "127.0.0.1:50061", "control_url": "http://127.0.0.1:18081"},
        {"id": "sw2", "name": "SW2",
         "gnmi_address": "127.0.0.1:50062", "control_url": "http://127.0.0.1:18082"},
    ])

    with TestClient(main_mod.app) as web:
        # 网管应用拥有独立 store，等待它自己的订阅完成首次同步
        assert _wait(lambda: all(
            d["sync"] == SyncState.SYNCHRONIZED.value for d in web.get("/api/devices").json()
        )), "网管应用自身的订阅应完成首次同步"

        r = web.get("/api/state")
        assert r.status_code == 200
        data = r.json()
        assert {d["id"] for d in data["devices"]} == {"sw1", "sw2"}
        assert all(d["sync"] == SyncState.SYNCHRONIZED.value for d in data["devices"])

        # 页面通过网管 API 改端口
        r = web.put("/api/devices/sw2/ports/Ethernet2/status", json={"status": "DOWN"})
        assert r.status_code == 200 and r.json()["status"] == "DOWN"

        def _alarm_open():
            return any(a["port"] == "Ethernet2" and a["status"] == "OPEN"
                       for a in web.get("/api/alarms").json()
                       if a["device_id"] == "sw2")
        assert _wait(_alarm_open)

        # 断流/重连接口
        assert web.post("/api/devices/sw2/disconnect").status_code == 200
        assert web.post("/api/devices/sw2/reconnect").status_code == 200

        # 静态首页
        assert web.get("/").status_code == 200
        assert "上联故障演示网管" in web.get("/").text

        # SSE 取到首帧后立即关闭，无限生成器随响应取消
        with web.stream("GET", "/api/stream") as resp:
            assert resp.status_code == 200
            first = next(resp.iter_lines())
            assert first.startswith("event: state")
