"""网管 Web 主应用（FastAPI）。

职责：
- 启动两台样例交换机的 gNMI ON_CHANGE 订阅线程；
- 对页面提供设备/端口/告警/事件的只读查询与 SSE 推送；
- 把页面上的控制操作（改端口状态、断流、重连、同步中断、移除端口）
  转发给对应交换机的控制 API。
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from typing import Dict

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .store import Store
from .subscriber import GnmiSubscriber

logger = logging.getLogger("nms")

# 两台本地样例交换机（与 docker-compose 服务名一致，可用环境变量覆盖）
DEVICES = [
    {
        "id": "sw1",
        "name": "样例交换机 SW1",
        "gnmi_address": os.getenv("SW1_GNMI", "127.0.0.1:50051"),
        "control_url": os.getenv("SW1_CONTROL", "http://127.0.0.1:8081"),
    },
    {
        "id": "sw2",
        "name": "样例交换机 SW2",
        "gnmi_address": os.getenv("SW2_GNMI", "127.0.0.1:50052"),
        "control_url": os.getenv("SW2_CONTROL", "http://127.0.0.1:8082"),
    },
]

RECONNECT_DELAY = float(os.getenv("RECONNECT_DELAY", "2.0"))


class PortControlBody(BaseModel):
    status: str = Field(..., pattern="^(UP|DOWN)$")


class NmsApp:
    def __init__(self) -> None:
        self.store = Store()
        self.subscribers: Dict[str, GnmiSubscriber] = {}
        self.client: httpx.AsyncClient | None = None

    async def control(self, device_id: str, method: str, path: str,
                      json_body=None, params=None):
        dev = self._device_conf(device_id)
        url = f"{dev['control_url']}{path}"
        try:
            resp = await self.client.request(method, url, json=json_body,
                                             params=params, timeout=5.0)
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPStatusError as exc:
            # 透传交换机侧业务错误（如镜像口不存在、会话无副本可领）
            detail = exc.response.text
            try:
                detail = exc.response.json().get("detail", detail)
            except ValueError:
                pass
            raise HTTPException(status_code=exc.response.status_code, detail=detail) from exc
        except httpx.HTTPError as exc:
            raise HTTPException(status_code=502,
                                detail=f"交换机控制 API 调用失败：{exc}") from exc

    def _device_conf(self, device_id: str) -> dict:
        for dev in DEVICES:
            if dev["id"] == device_id:
                return dev
        raise HTTPException(status_code=404, detail=f"未知设备 {device_id}")


nms = NmsApp()


@asynccontextmanager
async def lifespan(app: FastAPI):
    nms.client = httpx.AsyncClient()
    for dev in DEVICES:
        nms.store.register_device(
            dev["id"], dev["name"], dev["gnmi_address"], dev["control_url"]
        )
        sub = GnmiSubscriber(
            dev["id"], dev["gnmi_address"], nms.store,
            reconnect_delay=RECONNECT_DELAY,
        )
        nms.subscribers[dev["id"]] = sub
        sub.start()
    logger.info("网管启动，%d 台设备订阅线程已运行", len(DEVICES))
    yield
    for sub in nms.subscribers.values():
        sub.stop()
    for sub in nms.subscribers.values():
        sub.join(timeout=3)
    await nms.client.aclose()


app = FastAPI(title="上联故障演示网管", lifespan=lifespan)


# ---------------------------------------------------------------------- #
# 只读查询
# ---------------------------------------------------------------------- #
@app.get("/api/state")
def get_state():
    return nms.store.snapshot()


@app.get("/api/devices")
def get_devices():
    return nms.store.snapshot()["devices"]


@app.get("/api/alarms")
def get_alarms():
    return nms.store.snapshot()["alarms"]


@app.get("/api/events")
def get_events(limit: int = 50):
    return nms.store.snapshot()["events"][:limit]


# ---------------------------------------------------------------------- #
# SSE：每 1.5s 推一次全量快照（轮询式，简单可靠，自动随页面关闭结束）
# ---------------------------------------------------------------------- #
@app.get("/api/stream")
async def stream():
    async def event_generator():
        last_payload = None
        while True:
            payload = json.dumps(nms.store.snapshot(), ensure_ascii=False)
            if payload != last_payload:
                yield f"event: state\ndata: {payload}\n\n"
                last_payload = payload
            await asyncio.sleep(1.5)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ---------------------------------------------------------------------- #
# 控制操作（转发给交换机控制 API / 订阅线程）
# ---------------------------------------------------------------------- #
@app.put("/api/devices/{device_id}/ports/{port}/status")
async def set_port_status(device_id: str, port: str, body: PortControlBody):
    return await nms.control(
        device_id, "PUT", f"/control/ports/{port}/status", {"status": body.status}
    )


@app.delete("/api/devices/{device_id}/ports/{port}")
async def remove_port(device_id: str, port: str):
    return await nms.control(device_id, "DELETE", f"/control/ports/{port}")


@app.post("/api/devices/{device_id}/disconnect")
async def disconnect(device_id: str):
    return await nms.control(device_id, "POST", "/control/disconnect")


@app.post("/api/devices/{device_id}/arm-mid-sync-break")
async def arm_mid_sync_break(device_id: str):
    return await nms.control(device_id, "POST", "/control/arm-mid-sync-break")


@app.post("/api/devices/{device_id}/reconnect")
def reconnect(device_id: str):
    sub = nms.subscribers.get(device_id)
    if sub is None:
        raise HTTPException(status_code=404, detail=f"未知设备 {device_id}")
    sub.trigger_reconnect()
    return {"ok": True, "device": device_id, "reconnect_requested": True}


# ---------------------------------------------------------------------- #
# 上联端口镜像演练（转发给交换机控制 API；未启用演练的交换机返回 404）
# ---------------------------------------------------------------------- #
@app.get("/api/devices/{device_id}/mirror")
async def mirror_state(device_id: str):
    return await nms.control(device_id, "GET", "/control/mirror")


@app.post("/api/devices/{device_id}/mirror/sessions")
async def mirror_switch(device_id: str, body: dict):
    mirror_port = (body or {}).get("mirror_port")
    if not mirror_port:
        raise HTTPException(status_code=400, detail="缺少 mirror_port")
    return await nms.control(
        device_id, "POST", "/control/mirror/sessions",
        json_body={"mirror_port": mirror_port},
    )


@app.post("/api/devices/{device_id}/mirror/frames")
async def mirror_send(device_id: str, count: int = 1):
    count = max(1, min(count, 200))
    return await nms.control(
        device_id, "POST", "/control/mirror/frames", params={"count": count},
    )


@app.post("/api/devices/{device_id}/mirror/sessions/{session_id}/claim")
async def mirror_claim(device_id: str, session_id: str):
    return await nms.control(
        device_id, "POST", f"/control/mirror/sessions/{session_id}/claim",
    )


# 静态前端（放在最后，避免覆盖 API 路由）
app.mount("/", StaticFiles(directory=os.path.join(os.path.dirname(__file__),
                                                  "static"), html=True), name="static")
