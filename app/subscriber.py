"""gNMI ON_CHANGE 订阅线程。

每台设备一个线程：
- 订阅 STREAM/ON_CHANGE oper-status，带退避自动重连，也支持页面手动重连。
- sync_response 之前收到的 Notification 只做快照缓冲，不改动现有端口表/告警；
  收到 sync_response=true 才调用 store.commit_sync 原子生效。
- 同步完成后进入 live 模式，逐更新调用 store.live_update / live_delete。
- 流异常（UNAVAILABLE 等）调用 store.mark_disconnected，旧数据保留并标待确认。
"""
from __future__ import annotations

import logging
import threading
from typing import Dict, Optional

import grpc

from gen.gnmi import gnmi_pb2_grpc
from . import gnmi_codec
from .store import Store

logger = logging.getLogger("subscriber")


class GnmiSubscriber(threading.Thread):
    def __init__(self, device_id: str, address: str, store: Store,
                 reconnect_delay: float = 2.0, max_backoff: float = 15.0,
                 channel_options: Optional[dict] = None) -> None:
        super().__init__(name=f"gnmi-sub-{device_id}", daemon=True)
        self.device_id = device_id
        self.address = address
        self.store = store
        self.reconnect_delay = reconnect_delay
        self.max_backoff = max_backoff
        self.channel_options = channel_options or {}
        self._stop = threading.Event()
        self._wake = threading.Event()
        # 手动重连：立刻触发一次连接尝试
        self._force_reconnect = threading.Event()
        self._backoff = reconnect_delay

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()

    def trigger_reconnect(self) -> None:
        """页面点击“立即重连”。"""
        self._force_reconnect.set()
        self._wake.set()

    # ------------------------------------------------------------------ #
    def run(self) -> None:
        while not self._stop.is_set():
            self._wake.clear()
            self.store.mark_connecting(self.device_id)
            try:
                self._run_stream()
            except Exception as exc:  # 通道级失败一律走断流处理
                reason = self._describe(exc)
                self.store.mark_disconnected(self.device_id, reason)
                logger.warning("[%s] 订阅结束：%s", self.device_id, reason)

            if self._stop.is_set():
                break
            self._backoff = min(self.max_backoff, self._backoff * 2)
            if self._wait_backoff():
                # 被手动重连唤醒
                self._backoff = self.reconnect_delay
                self._force_reconnect.clear()

    def _wait_backoff(self) -> bool:
        """等待退避时间；被手动重连唤醒返回 True。"""
        if self._force_reconnect.is_set():
            return True
        return self._wake.wait(timeout=self._backoff)

    # ------------------------------------------------------------------ #
    def _build_channel(self) -> grpc.Channel:
        options = [
            ("grpc.keepalive_time_ms", 10000),
            ("grpc.keepalive_timeout_ms", 5000),
            ("grpc.keepalive_permit_without_calls", 1),
        ]
        options.extend(self.channel_options.items())
        return grpc.insecure_channel(self.address, options=options)

    def _run_stream(self) -> None:
        channel = self._build_channel()
        stub = gnmi_pb2_grpc.gNMIStub(channel)
        try:
            stream = stub.Subscribe(
                iter([gnmi_codec.make_subscribe_request()]),
            )
            self.store.mark_connected(self.device_id)

            in_sync = False
            sync_started = False
            snapshot: Dict[str, str] = {}

            for response in stream:
                kind = response.WhichOneof("response")
                if kind == "sync_response":
                    if not in_sync:
                        # 端口表与告警在此一次性原子提交
                        self.store.commit_sync(self.device_id, snapshot)
                        in_sync = True
                        self._backoff = self.reconnect_delay
                    continue
                if kind == "error":
                    raise RuntimeError(f"gNMI error: {response.error.message}")
                if kind != "update":
                    continue

                notification = response.update
                if not in_sync:
                    if not sync_started and (notification.update or notification.delete):
                        self.store.begin_sync(self.device_id)
                        sync_started = True
                    for name, status in gnmi_codec.extract_update(notification):
                        snapshot[name] = status
                    for name in gnmi_codec.extract_deletes(notification):
                        snapshot.pop(name, None)
                    # 同步中途断流：直接抛出，由上层 mark_disconnected，
                    # snapshot 直接丢弃，旧数据保持 stale
                    continue

                # 实时 ON_CHANGE
                for name, status in gnmi_codec.extract_update(notification):
                    self.store.live_update(self.device_id, name, status)
                for name in gnmi_codec.extract_deletes(notification):
                    self.store.live_delete(self.device_id, name)
        finally:
            channel.close()

    @staticmethod
    def _describe(exc: Exception) -> str:
        if isinstance(exc, grpc.RpcError):
            code = exc.code() if hasattr(exc, "code") else "UNKNOWN"
            details = exc.details() if hasattr(exc, "details") else str(exc)
            return f"{code.name if hasattr(code, 'name') else code}: {details}"
        return f"{type(exc).__name__}: {exc}"
