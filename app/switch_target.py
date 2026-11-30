"""本地样例交换机：gNMI 模拟器 + 网管控制 API。

- gNMI 侧实现 gNMI.Subscribe（STREAM / ON_CHANGE）与 Get：
  新订阅先推全量快照，最后发 sync_response=true；之后只推变化的端口。
- 控制侧是一个轻量 FastAPI（/control/*），供网管页面修改端口状态、
  制造断流、模拟“重连后同步中途再次断开”以及端口移除。
"""
from __future__ import annotations

import logging
import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Optional, Set

import grpc
from fastapi import FastAPI
from pydantic import BaseModel, Field

from gen.gnmi import gnmi_pb2, gnmi_pb2_grpc
from . import gnmi_codec

logger = logging.getLogger("switch")


class SwitchState:
    def __init__(self, name: str, initial: Dict[str, str],
                 sync_delay: float, mid_sync_break: bool = False) -> None:
        self.name = name
        self._lock = threading.RLock()
        self._statuses: Dict[str, str] = dict(initial)
        # 每个活跃订阅一个有界队列；断流时直接关闭队列
        self._subscribers: Set["queue.Queue[gnmi_pb2.SubscribeResponse]"] = set()
        self._sync_delay = sync_delay
        # 由“同步中途断开”按钮置位，下一次订阅在推送快照途中被掐断
        self._mid_sync_break = mid_sync_break
        # 已被移除的端口：快照中不再出现
        self._removed: Set[str] = set()
        # 必须持久持有 grpc server，否则被 GC 回收会静默关闭监听套接字
        self.grpc_server: Optional[grpc.Server] = None

    # ------------------------------------------------------------------ #
    def add_subscriber(self) -> "queue.Queue[gnmi_pb2.SubscribeResponse]":
        q: "queue.Queue[gnmi_pb2.SubscribeResponse]" = queue.Queue(maxsize=1000)
        with self._lock:
            self._subscribers.add(q)
        return q

    def drop_subscriber(self, q: "queue.Queue[gnmi_pb2.SubscribeResponse]") -> None:
        with self._lock:
            self._subscribers.discard(q)

    def drop_all(self, reason: str) -> None:
        """模拟链路中断：通知全部订阅在各自 RPC 线程内中止流。

        不能跨线程调用 context.abort（grpc-python 非线程安全，会打挂整个
        server）；改为投递断流哨兵，由 Subscribe 生成器所在线程自行 abort，
        客户端收到 UNAVAILABLE。
        """
        with self._lock:
            subs = list(self._subscribers)
            self._subscribers.clear()
        for q in subs:
            q.put(_SENTINEL_ERROR(reason))
        logger.warning("[%s] 全部订阅已被要求断开：%s", self.name, reason)

    def snapshot(self) -> Dict[str, str]:
        with self._lock:
            return {n: s for n, s in self._statuses.items() if n not in self._removed}

    def set_status(self, port: str, status: str) -> None:
        with self._lock:
            self._removed.discard(port)
            old = self._statuses.get(port)
            self._statuses[port] = status
            if old == status:
                return
            notification = gnmi_codec.make_update(port, status, _now_ns())
        self._fanout(gnmi_pb2.SubscribeResponse(update=notification))

    def remove_port(self, port: str) -> None:
        with self._lock:
            if port not in self._statuses:
                return
            self._removed.add(port)
            notification = gnmi_codec.make_delete(port)
        self._fanout(gnmi_pb2.SubscribeResponse(update=notification))

    def arm_mid_sync_break(self) -> None:
        with self._lock:
            self._mid_sync_break = True

    def consume_mid_sync_break(self) -> bool:
        with self._lock:
            armed = self._mid_sync_break
            self._mid_sync_break = False
            return armed

    @property
    def sync_delay(self) -> float:
        return self._sync_delay

    def _fanout(self, response: gnmi_pb2.SubscribeResponse) -> None:
        with self._lock:
            subs = list(self._subscribers)
        for q in subs:
            try:
                q.put_nowait(response)
            except queue.Full:
                logger.error("[%s] 订阅队列已满，丢弃更新", self.name)


class _SENTINEL_ERROR:  # 队列中的断流标记
    def __init__(self, reason: str) -> None:
        self.reason = reason


def _now_ns() -> int:
    return time.time_ns()


# ---------------------------------------------------------------------- #
# gNMI 服务
# ---------------------------------------------------------------------- #
class GNMIServicer(gnmi_pb2_grpc.gNMIServicer):
    def __init__(self, state: SwitchState) -> None:
        self.state = state

    def Subscribe(self, request_iterator, context: grpc.ServicerContext):
        first = next(request_iterator)
        if not gnmi_codec.is_oper_status_subscription(first):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                          "仅支持 oper-status 的 STREAM/ON_CHANGE 订阅")

        q = self.state.add_subscriber()
        logger.info("[%s] 新订阅建立，推送全量快照", self.state.name)
        try:
            snapshot = self.state.snapshot()
            break_in_middle = self.state.consume_mid_sync_break()
            items = sorted(snapshot.items())
            for idx, (port, status) in enumerate(items):
                if break_in_middle and idx >= max(1, len(items) // 2):
                    # 快照只推一半，且不发 sync_response，直接掐流
                    self.state.drop_subscriber(q)
                    context.abort(grpc.StatusCode.UNAVAILABLE,
                                  "同步中途再次断开（模拟）")
                yield gnmi_pb2.SubscribeResponse(
                    update=gnmi_codec.make_update(port, status, _now_ns())
                )
                # 让“同步中”窗口可被观察到
                if self.state.sync_delay:
                    time.sleep(self.state.sync_delay)

            yield gnmi_codec.make_sync_response()
            logger.info("[%s] 快照推送完成，sync_response=true，转入 ON_CHANGE",
                        self.state.name)

            # 带超时等待，保证 RPC 被取消 / server.stop() 时线程能及时退出，
            # 同时由本线程处理断流哨兵（context.abort 只能在 RPC 线程调用）
            while True:
                try:
                    item = q.get(timeout=0.5)
                except queue.Empty:
                    if not context.is_active():
                        return
                    continue
                if isinstance(item, _SENTINEL_ERROR):
                    context.abort(grpc.StatusCode.UNAVAILABLE, item.reason)
                yield item
        finally:
            self.state.drop_subscriber(q)

    def Get(self, request: gnmi_pb2.GetRequest, context: grpc.ServicerContext):
        snapshot = self.state.snapshot()
        notification = gnmi_pb2.Notification(
            timestamp=_now_ns(),
            prefix=gnmi_pb2.Path(origin="openconfig"),
            update=[
                gnmi_pb2.Update(
                    path=gnmi_codec.make_oper_status_path(port),
                    val=gnmi_pb2.TypedValue(string_val=status),
                )
                for port, status in sorted(snapshot.items())
            ],
        )
        return gnmi_pb2.GetResponse(notification=[notification])

    def Capabilities(self, request, context):
        return gnmi_pb2.CapabilityResponse(
            supported_encodings=[gnmi_pb2.Encoding.JSON],
            gNMI_version="0.10.0",
            supported_models=[
                gnmi_pb2.ModelData(
                    name="openconfig-interfaces",
                    organization="OpenConfig working group",
                    version="3.1.0",
                )
            ],
        )


# ---------------------------------------------------------------------- #
# 控制 API
# ---------------------------------------------------------------------- #
class PortControl(BaseModel):
    status: str = Field(..., pattern="^(UP|DOWN)$")


def build_control_app(state: SwitchState) -> FastAPI:
    app = FastAPI(title=f"样例交换机控制 API - {state.name}")

    @app.get("/control/state")
    def get_state():
        return {"name": state.name, "statuses": state.snapshot()}

    @app.put("/control/ports/{port}/status")
    def set_port(port: str, body: PortControl):
        state.set_status(port, body.status)
        return {"ok": True, "port": port, "status": body.status}

    @app.delete("/control/ports/{port}")
    def delete_port(port: str):
        state.remove_port(port)
        return {"ok": True, "port": port, "removed": True}

    @app.post("/control/disconnect")
    def disconnect():
        state.drop_all("网管触发的断流演示")
        return {"ok": True, "disconnected": True}

    @app.post("/control/arm-mid-sync-break")
    def arm_mid_sync_break():
        state.arm_mid_sync_break()
        state.drop_all("为演示同步中途断开，先踢掉现有订阅")
        return {"ok": True, "armed": True}

    return app


def serve_grpc(state: SwitchState, grpc_port: int) -> grpc.Server:
    server = grpc.server(
        ThreadPoolExecutor(max_workers=8),
        options=[
            ("grpc.keepalive_time_ms", 10000),
            ("grpc.keepalive_timeout_ms", 5000),
        ],
    )
    gnmi_pb2_grpc.add_gNMIServicer_to_server(GNMIServicer(state), server)
    server.add_insecure_port(f"0.0.0.0:{grpc_port}")
    server.start()
    # 挂到 state 上保持强引用，防止 GC 回收导致监听被关闭
    state.grpc_server = server
    logger.info("[%s] gNMI 服务监听 :%d", state.name, grpc_port)
    return server
