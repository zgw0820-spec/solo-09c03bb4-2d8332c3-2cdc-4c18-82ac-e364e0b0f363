"""线程安全的设备状态 / 告警存储。

核心语义（对应需求）：
- 端口 DOWN 开告警，UP 结清同一告警。
- 断流后旧端口表与告警全部标记 stale=True（待确认），重连未同步完再次断开时继续沿用。
- 收到 sync_response=true 后，端口表与告警在同一把锁内一起原子更新。
- 同步快照中原故障口仍 DOWN：沿用同一告警；变 UP：结清并注明恢复时间未知；
  快照中缺失：按端口移除并结清（REMOVED）。
- 各设备独立维护，一台断流/重连不影响另一台继续实时更新。
"""
from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Dict, List, Optional


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class ConnState(str, Enum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    CONNECTED = "CONNECTED"


class SyncState(str, Enum):
    IDLE = "IDLE"                      # 尚未完成过首次同步
    SYNCING = "SYNCING"                # 已连上，正在接收快照，未收到 sync_response
    SYNCHRONIZED = "SYNCHRONIZED"      # 已收到 sync_response=true


class AlarmStatus(str, Enum):
    OPEN = "OPEN"
    CLEARED = "CLEARED"


CLOSE_RECOVERED = "RECOVERED"
CLOSE_REMOVED = "REMOVED"


@dataclass
class Port:
    device_id: str
    name: str
    oper_status: str
    changed_at: str
    stale: bool = False

    def to_dict(self) -> dict:
        return {
            "device_id": self.device_id,
            "name": self.name,
            "oper_status": self.oper_status,
            "changed_at": self.changed_at,
            "stale": self.stale,
        }


@dataclass
class Alarm:
    id: str
    device_id: str
    port: str
    status: str = AlarmStatus.OPEN.value
    opened_at: str = ""
    cleared_at: Optional[str] = None
    close_reason: Optional[str] = None
    recovery_unknown: bool = False
    stale: bool = False

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "device_id": self.device_id,
            "port": self.port,
            "status": self.status,
            "opened_at": self.opened_at,
            "cleared_at": self.cleared_at,
            "close_reason": self.close_reason,
            "recovery_unknown": self.recovery_unknown,
            "stale": self.stale,
        }


@dataclass
class DeviceRuntime:
    id: str
    name: str
    gnmi_address: str
    control_url: str = ""
    conn: ConnState = ConnState.DISCONNECTED
    sync: SyncState = SyncState.IDLE
    stale: bool = False
    state_since: str = field(default_factory=utcnow_iso)
    attempts: int = 0
    last_error: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "gnmi_address": self.gnmi_address,
            "control_url": self.control_url,
            "conn": self.conn.value,
            "sync": self.sync.value,
            "stale": self.stale,
            "state_since": self.state_since,
            "attempts": self.attempts,
            "last_error": self.last_error,
        }


class DeviceNotFound(KeyError):
    pass


class Store:
    """所有公开方法都在同一把锁内完成，保证端口表与告警的原子性。"""

    def __init__(self, max_events: int = 200) -> None:
        self._lock = threading.RLock()
        self._devices: Dict[str, DeviceRuntime] = {}
        self._ports: Dict[str, Dict[str, Port]] = {}
        self._alarms: Dict[str, List[Alarm]] = {}
        self._events: List[dict] = []
        self._max_events = max_events

    # ------------------------------------------------------------------ #
    # 基础工具
    # ------------------------------------------------------------------ #
    def _device(self, device_id: str) -> DeviceRuntime:
        dev = self._devices.get(device_id)
        if dev is None:
            raise DeviceNotFound(device_id)
        return dev

    def _log(self, device_id: str, level: str, message: str) -> None:
        self._events.append(
            {"ts": utcnow_iso(), "device": device_id, "level": level, "message": message}
        )
        if len(self._events) > self._max_events:
            del self._events[: len(self._events) - self._max_events]

    def register_device(self, device_id: str, name: str, gnmi_address: str,
                        control_url: str = "") -> None:
        with self._lock:
            self._devices[device_id] = DeviceRuntime(
                id=device_id, name=name, gnmi_address=gnmi_address, control_url=control_url
            )
            self._ports[device_id] = {}
            self._alarms[device_id] = []
            self._log(device_id, "INFO", f"注册设备 {name}（gNMI {gnmi_address}）")

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "generated_at": utcnow_iso(),
                "devices": [d.to_dict() for d in self._devices.values()],
                "ports": [
                    p.to_dict()
                    for dev_ports in self._ports.values()
                    for p in dev_ports.values()
                ],
                "alarms": [
                    a.to_dict()
                    for dev_alarms in self._alarms.values()
                    for a in dev_alarms
                ],
                "events": list(reversed(self._events)),
            }

    # ------------------------------------------------------------------ #
    # 连接状态机
    # ------------------------------------------------------------------ #
    def mark_connecting(self, device_id: str) -> None:
        with self._lock:
            dev = self._device(device_id)
            dev.attempts += 1
            dev.conn = ConnState.CONNECTING
            dev.state_since = utcnow_iso()
            self._log(device_id, "INFO", f"正在建立 gNMI 订阅（第 {dev.attempts} 次尝试）")

    def mark_connected(self, device_id: str) -> None:
        with self._lock:
            dev = self._device(device_id)
            if dev.conn != ConnState.CONNECTED:
                dev.conn = ConnState.CONNECTED
                dev.sync = SyncState.IDLE
                dev.state_since = utcnow_iso()
                dev.last_error = None
                self._log(device_id, "INFO", "gNMI 通道已建立，等待快照同步")

    def begin_sync(self, device_id: str) -> None:
        """收到快照首个 Notification：进入同步中。旧数据保持待确认。"""
        with self._lock:
            dev = self._device(device_id)
            dev.conn = ConnState.CONNECTED
            dev.sync = SyncState.SYNCING
            dev.state_since = utcnow_iso()
            self._log(device_id, "INFO", "开始接收同步快照，旧数据保持待确认")

    def mark_disconnected(self, device_id: str, reason: str) -> None:
        """断流：连接断开，旧端口表与告警标为待确认并继续沿用。"""
        with self._lock:
            dev = self._device(device_id)
            was_offline = dev.conn == ConnState.DISCONNECTED
            dev.conn = ConnState.DISCONNECTED
            # 同步中途断开：不丢弃任何数据，回到 IDLE，stale 继续保留
            dev.sync = SyncState.IDLE
            dev.stale = True
            dev.state_since = utcnow_iso()
            dev.last_error = reason
            for port in self._ports[device_id].values():
                port.stale = True
            for alarm in self._alarms[device_id]:
                alarm.stale = True
            level = "WARN" if was_offline else "ERROR"
            self._log(device_id, level, f"订阅断流：{reason}；旧端口表与告警标记为待确认")

    # ------------------------------------------------------------------ #
    # 告警引擎
    # ------------------------------------------------------------------ #
    def _open_alarm(self, device_id: str, port: str, ts: str, during_sync: bool) -> Alarm:
        alarms = self._alarms[device_id]
        for alarm in alarms:
            if alarm.port == port and alarm.status == AlarmStatus.OPEN.value:
                return alarm  # 幂等：同一故障口沿用同一告警
        alarm = Alarm(
            id=uuid.uuid4().hex[:12],
            device_id=device_id,
            port=port,
            opened_at=ts,
            stale=during_sync,  # 同步提交前仍属待确认数据
        )
        alarms.append(alarm)
        note = "（同步快照发现，事件时间未知）" if during_sync else ""
        self._log(device_id, "WARN", f"端口 {port} 报告 DOWN，开启告警 {alarm.id}{note}")
        return alarm

    def _close_alarm(self, device_id: str, port: str, ts: str,
                     reason: str, recovery_unknown: bool) -> Optional[Alarm]:
        for alarm in self._alarms[device_id]:
            if alarm.port == port and alarm.status == AlarmStatus.OPEN.value:
                alarm.status = AlarmStatus.CLEARED.value
                alarm.cleared_at = ts
                alarm.close_reason = reason
                alarm.recovery_unknown = recovery_unknown
                unknown_note = "，恢复时间未知" if recovery_unknown else ""
                self._log(
                    device_id, "INFO",
                    f"端口 {port} 告警 {alarm.id} 结清（{reason}{unknown_note}）",
                )
                return alarm
        return None

    def _apply_transition(self, device_id: str, port: str, old_status: Optional[str],
                          new_status: str, ts: str, during_sync: bool) -> None:
        if old_status == new_status:
            return
        if new_status == "DOWN":
            self._open_alarm(device_id, port, ts, during_sync)
        elif new_status == "UP":
            if old_status == "DOWN":
                self._close_alarm(
                    device_id, port, ts,
                    reason=CLOSE_RECOVERED,
                    # 同步快照只能看到当前是 UP，DOWN->UP 的确切时刻未知
                    recovery_unknown=during_sync,
                )

    # ------------------------------------------------------------------ #
    # 同步提交（sync_response=true 后一次性原子生效）
    # ------------------------------------------------------------------ #
    def commit_sync(self, device_id: str, snapshot: Dict[str, str], ts: Optional[str] = None) -> None:
        ts = ts or utcnow_iso()
        with self._lock:
            dev = self._device(device_id)
            ports = self._ports[device_id]

            # 1) 快照中缺失的端口：移除端口并结清其未结告警
            for name in list(ports.keys()):
                if name not in snapshot:
                    removed = ports.pop(name)
                    self._close_alarm(device_id, name, ts, CLOSE_REMOVED, False)
                    self._log(device_id, "INFO",
                              f"快照中缺失端口 {removed.name}，按端口移除并结清告警")

            # 2) 快照中的端口：比对旧状态，沿用/新开/结清告警
            for name, status in snapshot.items():
                old = ports.get(name)
                old_status = old.oper_status if old else None
                if old is None:
                    ports[name] = Port(device_id, name, status, ts, stale=False)
                    self._log(device_id, "INFO", f"同步新增端口 {name}={status}")
                else:
                    old.oper_status = status
                    old.changed_at = ts
                    old.stale = False
                self._apply_transition(device_id, name, old_status, status, ts, during_sync=True)

            # 3) 保留下来的告警全部解除待确认（含历史已结清告警）
            for alarm in self._alarms[device_id]:
                if alarm.close_reason != CLOSE_REMOVED:
                    alarm.stale = False

            dev.conn = ConnState.CONNECTED
            dev.sync = SyncState.SYNCHRONIZED
            dev.stale = False
            dev.state_since = utcnow_iso()
            dev.last_error = None
            self._log(device_id, "INFO",
                      f"收到 sync_response=true，端口表与告警已一起更新（{len(snapshot)} 个端口）")

    # ------------------------------------------------------------------ #
    # 实时 ON_CHANGE 更新（仅同步完成后调用）
    # ------------------------------------------------------------------ #
    def live_update(self, device_id: str, port: str, status: str,
                    ts: Optional[str] = None) -> None:
        ts = ts or utcnow_iso()
        with self._lock:
            ports = self._ports[device_id]
            old = ports.get(port)
            old_status = old.oper_status if old else None
            if old is None:
                ports[port] = Port(device_id, port, status, ts, stale=False)
            else:
                old.oper_status = status
                old.changed_at = ts
                old.stale = False
            self._apply_transition(device_id, port, old_status, status, ts, during_sync=False)
            self._log(device_id, "INFO", f"ON_CHANGE：端口 {port} {old_status} -> {status}")

    def live_delete(self, device_id: str, port: str, ts: Optional[str] = None) -> None:
        """实时删除通知（快照缺失规则的实时版本）。"""
        ts = ts or utcnow_iso()
        with self._lock:
            if self._ports[device_id].pop(port, None) is not None:
                self._close_alarm(device_id, port, ts, CLOSE_REMOVED, False)
                self._log(device_id, "INFO", f"收到删除通知，端口 {port} 已移除并结清告警")

    # ------------------------------------------------------------------ #
    # 供测试 / 诊断使用的只读辅助
    # ------------------------------------------------------------------ #
    def get_port(self, device_id: str, port: str) -> Optional[Port]:
        with self._lock:
            return self._ports[device_id].get(port)

    def open_alarms(self, device_id: str) -> List[Alarm]:
        with self._lock:
            return [a for a in self._alarms[device_id]
                    if a.status == AlarmStatus.OPEN.value]
