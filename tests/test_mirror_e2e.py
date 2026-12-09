"""镜像演练端到端测试：真实交换机控制 API（uvicorn）+ 网管 FastAPI 代理。

启动一台启用镜像演练的样例交换机，验证：
- 控制 API 的换口/试发/领取全链路与端口实际状态联动；
- 队列满丢弃、换口不阻塞、旧会话副本保留、领取释放名额；
- 网管 REST 代理透传成功与 4xx 错误，静态页含镜像演练面板；
- 未启用镜像的交换机访问镜像 API 返回 404。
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


PORTS_INIT = {"Ethernet1": "UP", "Ethernet2": "UP",
              "Ethernet3": "UP", "Ethernet4": "DOWN"}


class MirrorHarness:
    def __init__(self, grpc_port, control_port, mirror_enabled=True):
        mirror_conf = (
            {"ingress_port": "Ethernet1", "egress_port": "Ethernet2", "capacity": 8}
            if mirror_enabled else None
        )
        self.state = SwitchState(
            f"mirror-sw-{grpc_port}", dict(PORTS_INIT), sync_delay=0.0,
            mirror_conf=mirror_conf,
        )
        self.grpc_server = serve_grpc(self.state, grpc_port)
        self.control_app = build_control_app(self.state)
        config = uvicorn.Config(self.control_app, host="127.0.0.1",
                                port=control_port, log_level="error")
        self.http_server = uvicorn.Server(config)
        self.http_thread = threading.Thread(
            target=self.http_server.run, name=f"mirror-ctrl-{control_port}",
            daemon=True)
        self.http_thread.start()
        self.client = TestClient(self.control_app)
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                httpx.get(f"http://127.0.0.1:{control_port}/control/state", timeout=1.0)
                break
            except httpx.HTTPError:
                time.sleep(0.05)

    def stop(self):
        self.grpc_server.stop(grace=0)
        self.http_server.should_exit = True
        self.http_thread.join(timeout=5)
        self.client.close()


@pytest.fixture
def mirror_harness():
    h = MirrorHarness(50071, 18091, mirror_enabled=True)
    yield h
    h.stop()


def test_switch_control_full_mirror_flow(mirror_harness):
    c = mirror_harness.client

    # 初始：未建会话，试发只送达原帧
    r = c.post("/control/mirror/frames?count=1")
    assert r.status_code == 200
    frame = r.json()["frames"][0]
    assert frame["delivered"] is True
    assert frame["mirror_result"] == "NO_SESSION"

    # 选 DOWN 口 Ethernet4 为镜像口：原帧送达，副本因口 DOWN 丢弃并记账
    r = c.post("/control/mirror/sessions", json={"mirror_port": "Ethernet4"})
    assert r.status_code == 200
    s_down = r.json()["session"]
    r = c.post("/control/mirror/frames")
    f = r.json()["frames"][0]
    assert f["delivered"] is True and f["mirror_result"] == "PORT_DOWN"
    assert f["session_id"] == s_down["id"]
    snap = c.get("/control/mirror").json()
    assert snap["pending_used"] == 0
    assert snap["active_session"]["dropped"] == 1

    # 不存在的镜像口 -> 404
    r = c.post("/control/mirror/sessions", json={"mirror_port": "EthX"})
    assert r.status_code == 404

    # 换 UP 口 Ethernet3：立即建新会话，副本开始入队
    r = c.post("/control/mirror/sessions", json={"mirror_port": "Ethernet3"})
    s1 = r.json()["session"]
    assert s1["id"] != s_down["id"]
    r = c.post("/control/mirror/frames?count=8")
    assert all(f["mirror_result"] == "QUEUED" for f in r.json()["frames"])
    snap = c.get("/control/mirror").json()
    assert snap["pending_used"] == 8 and snap["pending_free"] == 0

    # 队满：再发只丢副本，丢弃记在当前会话
    r = c.post("/control/mirror/frames")
    f = r.json()["frames"][0]
    assert f["mirror_result"] == "QUEUE_FULL" and f["session_id"] == s1["id"]
    assert c.get("/control/mirror").json()["pending_used"] == 8

    # 队列满也能立即换口（换 Ethernet4，当前 DOWN），新会话独立计数
    r = c.post("/control/mirror/sessions", json={"mirror_port": "Ethernet4"})
    s2 = r.json()["session"]
    assert s2["id"] != s1["id"]
    r = c.post("/control/mirror/frames")
    f = r.json()["frames"][0]
    assert f["session_id"] == s2["id"] and f["mirror_result"] == "PORT_DOWN"

    # 换回同一口 Ethernet4 必须又是新会话
    r = c.post("/control/mirror/sessions", json={"mirror_port": "Ethernet4"})
    s3 = r.json()["session"]
    assert s3["id"] not in (s1["id"], s2["id"])

    # 旧会话 s1 的 8 份副本仍可按会话领取，逐份释放名额
    first = c.post(f"/control/mirror/sessions/{s1['id']}/claim")
    assert first.status_code == 200
    assert first.json()["copy"]["session_id"] == s1["id"]
    assert first.json()["state"]["pending_used"] == 7
    for _ in range(7):
        rr = c.post(f"/control/mirror/sessions/{s1['id']}/claim")
        assert rr.status_code == 200
    snap = c.get("/control/mirror").json()
    assert snap["pending_used"] == 0 and snap["pending_free"] == 8
    s1_view = next(s for s in snap["sessions"] if s["id"] == s1["id"])
    assert s1_view["claimed"] == 8 and s1_view["queued"] == 8

    # 旧会话已无副本 -> 409；未知会话 -> 404
    assert c.post(f"/control/mirror/sessions/{s1['id']}/claim").status_code == 409
    assert c.post("/control/mirror/sessions/ghost/claim").status_code == 404


def test_mirror_follows_real_port_status(mirror_harness):
    c = mirror_harness.client
    c.put("/control/ports/Ethernet1/status", json={"status": "DOWN"})
    c.post("/control/mirror/sessions", json={"mirror_port": "Ethernet3"})
    f = c.post("/control/mirror/frames").json()["frames"][0]
    assert f["delivered"] is False and f["delivery_result"] == "INGRESS_DOWN"
    assert f["mirror_result"] is None
    assert c.get("/control/mirror").json()["pending_used"] == 0

    # 入口恢复、出口置 DOWN
    c.put("/control/ports/Ethernet1/status", json={"status": "UP"})
    c.put("/control/ports/Ethernet2/status", json={"status": "DOWN"})
    f = c.post("/control/mirror/frames").json()["frames"][0]
    assert f["delivery_result"] == "EGRESS_DOWN" and f["delivered"] is False

    # 全恢复后镜像恢复入队
    c.put("/control/ports/Ethernet2/status", json={"status": "UP"})
    f = c.post("/control/mirror/frames").json()["frames"][0]
    assert f["delivered"] is True and f["mirror_result"] == "QUEUED"

    # 镜像口被移除：视为 DOWN，副本丢弃且不能再选为镜像口
    c.delete("/control/ports/Ethernet3")
    f = c.post("/control/mirror/frames").json()["frames"][0]
    assert f["mirror_result"] == "PORT_DOWN"
    assert c.post("/control/mirror/sessions",
                  json={"mirror_port": "Ethernet3"}).status_code == 404


def test_nms_proxy_and_disabled_switch(mirror_harness):
    from app import main as main_mod

    # 第二台交换机不启用镜像演练
    plain = MirrorHarness(50072, 18092, mirror_enabled=False)
    try:
        main_mod.DEVICES = [
            {"id": "sw1", "name": "SW1",
             "gnmi_address": "127.0.0.1:50071", "control_url": "http://127.0.0.1:18091"},
            {"id": "sw2", "name": "SW2",
             "gnmi_address": "127.0.0.1:50072", "control_url": "http://127.0.0.1:18092"},
        ]
        with TestClient(main_mod.app) as web:
            # 代理：换口 + 试发 + 状态查询
            r = web.post("/api/devices/sw1/mirror/sessions",
                         json={"mirror_port": "Ethernet3"})
            assert r.status_code == 200 and r.json()["session"]["mirror_port"] == "Ethernet3"
            r = web.post("/api/devices/sw1/mirror/frames?count=2")
            assert r.status_code == 200 and r.json()["count"] == 2
            snap = web.get("/api/devices/sw1/mirror").json()
            assert snap["pending_used"] == 2

            # 代理透传交换机 4xx
            r = web.post("/api/devices/sw1/mirror/sessions",
                         json={"mirror_port": "NoSuchPort"})
            assert r.status_code == 404

            # 未启用镜像演练的交换机 -> 404
            r = web.get("/api/devices/sw2/mirror")
            assert r.status_code == 404

            # 页面包含镜像演练面板
            page = web.get("/").text
            assert "上联端口镜像演练" in page
    finally:
        plain.stop()
