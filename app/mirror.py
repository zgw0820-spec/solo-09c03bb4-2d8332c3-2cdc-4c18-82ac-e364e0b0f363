"""上联端口镜像演练引擎（线程安全，纯内存）。

语义（与演练需求逐条对应）：
- 试发一帧：按交换机**实际**端口状态判断，业务入口与业务出口均 UP 才向出口
  送达一份原帧，并在同一把锁内尝试投递镜像副本；否则原帧不送达，也不产生副本。
- 镜像会话：每次换镜像口（即便换回同一口）都建立一个新会话；旧会话立即停用，
  其待领副本仍归原会话、可继续按会话领取。
- 待领名额：所有会话**共用** `MIRROR_QUEUE_CAPACITY`（默认 8）个名额；
  领取一份即释放一个名额。
- 副本丢弃：镜像口 DOWN（含端口已移除）或名额已满时，只丢该副本，
  并给所属会话累计一次丢弃（dropped 计数 + drop_reason）。
- 并发：试发与换口共用交换机同一把 RLock，每帧的镜像去向（会话 id）、
  入队或丢弃结果在同一次加锁内确定，归同一会话；队列满不会阻塞换口。
"""
from __future__ import annotations

import threading
import uuid
from collections import deque
from dataclasses import dataclass
from typing import Deque, Dict, List, Optional

# 所有会话共用的待领名额上限
MIRROR_QUEUE_CAPACITY = 8
# 内存中保留的帧历史记录条数
HISTORY_LIMIT = 200


def utcnow_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# 原帧送达结果
DELIVERY_DELIVERED = "DELIVERED"            # 入口/出口均 UP，出口实收一份
DELIVERY_INGRESS_DOWN = "INGRESS_DOWN"      # 业务入口 DOWN/已移除
DELIVERY_EGRESS_DOWN = "EGRESS_DOWN"        # 业务出口 DOWN/已移除

# 镜像副本结果
MIRROR_QUEUED = "QUEUED"                    # 已入待领队列，占用一个名额
MIRROR_DROPPED_PORT_DOWN = "PORT_DOWN"      # 镜像口 DOWN/已移除，只丢副本
MIRROR_DROPPED_QUEUE_FULL = "QUEUE_FULL"    # 8 个名额已满，只丢副本
MIRROR_NO_SESSION = "NO_SESSION"            # 尚未选择镜像口，无会话可投递


@dataclass
class FrameRecord:
    """一次试发的完整记录（含原帧与镜像副本的去向）。"""
    seq: int
    frame_id: str
    sent_at: str
    ingress_port: str
    egress_port: str
    ingress_up: bool
    egress_up: bool
    delivered: bool
    delivery_result: str
    mirrored: bool
    mirror_result: Optional[str]
    session_id: Optional[str]
    mirror_port: Optional[str]

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "frame_id": self.frame_id,
            "sent_at": self.sent_at,
            "ingress_port": self.ingress_port,
            "egress_port": self.egress_port,
            "ingress_up": self.ingress_up,
            "egress_up": self.egress_up,
            "delivered": self.delivered,
            "delivery_result": self.delivery_result,
            "mirrored": self.mirrored,
            "mirror_result": self.mirror_result,
            "session_id": self.session_id,
            "mirror_port": self.mirror_port,
        }


@dataclass
class PendingCopy:
    """待领取的镜像副本（归属某个镜像会话）。"""
    frame_id: str
    seq: int
    session_id: str
    mirror_port: str
    enqueued_at: str

    def to_dict(self) -> dict:
        return {
            "frame_id": self.frame_id,
            "seq": self.seq,
            "session_id": self.session_id,
            "mirror_port": self.mirror_port,
            "enqueued_at": self.enqueued_at,
        }


@dataclass
class MirrorSession:
    """一次镜像口选择对应一个会话；换口（含换回同一口）必建新会话。"""
    id: str
    mirror_port: str
    created_at: str
    active: bool = True
    closed_at: Optional[str] = None
    queued: int = 0          # 本会话累计入队份数
    claimed: int = 0         # 本会话已领取份数
    dropped: int = 0         # 本会话副本丢弃份数（口 DOWN / 名额满）
    last_drop_reason: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "mirror_port": self.mirror_port,
            "created_at": self.created_at,
            "active": self.active,
            "closed_at": self.closed_at,
            "queued": self.queued,
            "claimed": self.claimed,
            "dropped": self.dropped,
            "last_drop_reason": self.last_drop_reason,
        }


class MirrorError(Exception):
    """镜像演练业务错误（由控制 API 映射为 HTTP 4xx）。"""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class MirrorEngine:
    """镜像演练核心。

    所有公开方法都在交换机的同一把锁内执行（试发与换口互斥），
    端口状态通过传入的 SwitchState 实时读取，保证“按交换机实际端口状态判断”。
    """

    def __init__(
        self,
        state,
        ingress_port: str,
        egress_port: str,
        capacity: int = MIRROR_QUEUE_CAPACITY,
        lock: Optional[threading.RLock] = None,
    ) -> None:
        self._state = state
        self.ingress_port = ingress_port
        self.egress_port = egress_port
        self.capacity = capacity
        # 与 SwitchState 共用同一把 RLock：换口/试发/领取的原子性由它保证
        self._lock = lock or threading.RLock()

        self._seq = 0
        self._frames: Deque[FrameRecord] = deque(maxlen=HISTORY_LIMIT)
        # 全局待领队列：所有会话共用 capacity 个名额
        self._pending: Deque[PendingCopy] = deque()
        # 会话按建立顺序全量保留：只要会话可能仍持有待领副本，就必须能被
        # 页面按会话领取；镜像会话对象很轻量，演练规模下不做淘汰
        self._sessions: Dict[str, MirrorSession] = {}
        self._session_order: Deque[str] = deque()
        self._active_session_id: Optional[str] = None

    # ------------------------------------------------------------------ #
    # 镜像会话（换口）
    # ------------------------------------------------------------------ #
    def switch_port(self, mirror_port: str) -> MirrorSession:
        """换镜像口：立即建立新会话，队列满也不阻塞。

        换回同一口同样建立新会话；旧会话停用但其待领副本仍归原会话。
        """
        with self._lock:
            if not self._state.has_port(mirror_port):
                raise MirrorError(404, f"交换机上不存在端口 {mirror_port}，无法选为镜像口")
            now = utcnow_iso()
            if self._active_session_id is not None:
                old = self._sessions.get(self._active_session_id)
                if old is not None:
                    old.active = False
                    old.closed_at = now
            session = MirrorSession(
                id=uuid.uuid4().hex[:12],
                mirror_port=mirror_port,
                created_at=now,
            )
            self._sessions[session.id] = session
            self._session_order.append(session.id)
            self._active_session_id = session.id
            return session

    def active_session(self) -> Optional[MirrorSession]:
        with self._lock:
            if self._active_session_id is None:
                return None
            return self._sessions[self._active_session_id]

    # ------------------------------------------------------------------ #
    # 试发带编号的帧
    # ------------------------------------------------------------------ #
    def send_frame(self) -> FrameRecord:
        """试发一帧：原帧送达判断与镜像副本投递在同一把锁内原子完成。"""
        with self._lock:
            self._seq += 1
            seq = self._seq
            now = utcnow_iso()
            frame_id = f"F-{seq:06d}"

            ingress_up = self._state.is_port_up(self.ingress_port)
            egress_up = self._state.is_port_up(self.egress_port)

            if not ingress_up:
                delivery_result = DELIVERY_INGRESS_DOWN
            elif not egress_up:
                delivery_result = DELIVERY_EGRESS_DOWN
            else:
                delivery_result = DELIVERY_DELIVERED
            delivered = delivery_result == DELIVERY_DELIVERED

            session = self.active_session()
            mirror_result: Optional[str] = None
            mirrored = False
            session_id: Optional[str] = None
            mirror_port: Optional[str] = None

            # 只有原帧实际送达才尝试镜像（入口/出口均 UP 的同一帧）
            if delivered:
                if session is None:
                    mirror_result = MIRROR_NO_SESSION
                else:
                    session_id = session.id
                    mirror_port = session.mirror_port
                    mirror_up = self._state.is_port_up(mirror_port)
                    if not mirror_up:
                        # 镜像口 DOWN（含端口被移除）：只丢副本，记一次丢弃
                        mirror_result = MIRROR_DROPPED_PORT_DOWN
                        session.dropped += 1
                        session.last_drop_reason = MIRROR_DROPPED_PORT_DOWN
                    elif len(self._pending) >= self.capacity:
                        # 名额已满：只丢副本，记一次丢弃；不影响后续立即换口
                        mirror_result = MIRROR_DROPPED_QUEUE_FULL
                        session.dropped += 1
                        session.last_drop_reason = MIRROR_DROPPED_QUEUE_FULL
                    else:
                        copy = PendingCopy(
                            frame_id=frame_id,
                            seq=seq,
                            session_id=session.id,
                            mirror_port=mirror_port,
                            enqueued_at=now,
                        )
                        self._pending.append(copy)
                        session.queued += 1
                        mirror_result = MIRROR_QUEUED
                        mirrored = True

            record = FrameRecord(
                seq=seq,
                frame_id=frame_id,
                sent_at=now,
                ingress_port=self.ingress_port,
                egress_port=self.egress_port,
                ingress_up=ingress_up,
                egress_up=egress_up,
                delivered=delivered,
                delivery_result=delivery_result,
                mirrored=mirrored,
                mirror_result=mirror_result,
                session_id=session_id,
                mirror_port=mirror_port,
            )
            self._frames.append(record)
            return record

    def send_frames(self, count: int) -> List[FrameRecord]:
        """连续试发 count 帧（逐帧加锁，期间允许其它线程换口）。"""
        count = max(1, min(int(count), 200))
        return [self.send_frame() for _ in range(count)]

    # ------------------------------------------------------------------ #
    # 按镜像会话领取副本
    # ------------------------------------------------------------------ #
    def claim_copy(self, session_id: str) -> PendingCopy:
        """领取指定会话最早一份待领副本；领取后立即释放一个共用名额。"""
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                raise MirrorError(404, f"镜像会话 {session_id} 不存在")
            for idx, copy in enumerate(self._pending):
                if copy.session_id == session_id:
                    del self._pending[idx]  # 全局队列中移除即释放名额
                    session.claimed += 1
                    return copy
            raise MirrorError(409, f"会话 {session_id} 没有待领取的镜像副本")

    # ------------------------------------------------------------------ #
    # 只读快照（供页面 / API）
    # ------------------------------------------------------------------ #
    def snapshot(self) -> dict:
        with self._lock:
            active = self.active_session()
            return {
                "ingress_port": self.ingress_port,
                "egress_port": self.egress_port,
                "ingress_up": self._state.is_port_up(self.ingress_port),
                "egress_up": self._state.is_port_up(self.egress_port),
                "capacity": self.capacity,
                "pending_used": len(self._pending),
                "pending_free": self.capacity - len(self._pending),
                "next_seq": self._seq + 1,
                "total_sent": self._seq,
                "active_session": active.to_dict() if active else None,
                "sessions": [
                    self._sessions[sid].to_dict()
                    for sid in reversed(self._session_order)
                    if sid in self._sessions
                ],
                "pending_copies": [c.to_dict() for c in self._pending],
                "egress_received": [
                    f.to_dict() for f in reversed(self._frames) if f.delivered
                ][:50],
                "frames": [f.to_dict() for f in reversed(self._frames)][:50],
            }
