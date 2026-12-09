"""上联端口镜像演练引擎的单元测试与并发测试。

覆盖需求要点：
- 业务入口/出口均 UP 才送达原帧并尝试镜像；任一 DOWN 原帧不送达、无副本；
- 镜像口 DOWN 或名额满：只丢副本并给所属会话记一次丢弃；
- 所有会话共用 8 个待领名额，领取一份释放一个；
- 队列满也能立即换口；换回同一口必须建新会话；旧会话副本仍归原会话；
- 试发与换口并发：每帧的镜像去向/入队或丢弃归同一会话，无悬空名额。
"""
import os
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.mirror import (  # noqa: E402
    MirrorEngine, MirrorError,
    DELIVERY_DELIVERED, DELIVERY_INGRESS_DOWN, DELIVERY_EGRESS_DOWN,
    MIRROR_QUEUED, MIRROR_DROPPED_PORT_DOWN, MIRROR_DROPPED_QUEUE_FULL,
    MIRROR_NO_SESSION,
)


class FakeState:
    """最小化交换机状态：与引擎共用一把 RLock，端口可置 UP/DOWN/移除。"""

    def __init__(self, ports):
        self._lock = threading.RLock()
        self._ports = dict(ports)
        self._removed = set()

    def has_port(self, port):
        with self._lock:
            return port in self._ports and port not in self._removed

    def is_port_up(self, port):
        with self._lock:
            return port not in self._removed and self._ports.get(port) == "UP"

    def set_status(self, port, status):
        with self._lock:
            self._ports[port] = status

    def remove(self, port):
        with self._lock:
            self._removed.add(port)


def _engine(ports=None, capacity=8):
    state = FakeState(ports or {
        "Ethernet1": "UP", "Ethernet2": "UP",
        "Ethernet3": "UP", "Ethernet4": "DOWN",
    })
    eng = MirrorEngine(state, ingress_port="Ethernet1", egress_port="Ethernet2",
                       capacity=capacity, lock=state._lock)
    return eng, state


def test_frame_delivered_and_mirrored_when_all_up():
    eng, _ = _engine()
    # 未选镜像口：原帧照常送达，但镜像结果为 NO_SESSION
    r0 = eng.send_frame()
    assert r0.delivered and r0.delivery_result == DELIVERY_DELIVERED
    assert r0.mirror_result == MIRROR_NO_SESSION and r0.session_id is None

    s1 = eng.switch_port("Ethernet3")
    r1 = eng.send_frame()
    assert r1.delivered and r1.mirrored and r1.mirror_result == MIRROR_QUEUED
    assert r1.session_id == s1.id and r1.mirror_port == "Ethernet3"
    snap = eng.snapshot()
    assert snap["pending_used"] == 1 and snap["pending_free"] == 7
    assert snap["egress_received"][0]["frame_id"] == r1.frame_id
    # 出口实收记录只包含实际送达的帧（F-000001 也送达了）
    assert {f["frame_id"] for f in snap["egress_received"]} == {"F-000001", "F-000002"}


def test_ingress_or_egress_down_blocks_frame_and_mirror():
    eng, state = _engine()
    eng.switch_port("Ethernet3")

    state.set_status("Ethernet1", "DOWN")
    r = eng.send_frame()
    assert not r.delivered and r.delivery_result == DELIVERY_INGRESS_DOWN
    assert r.mirror_result is None and r.session_id is None
    assert eng.snapshot()["pending_used"] == 0

    state.set_status("Ethernet1", "UP")
    state.set_status("Ethernet2", "DOWN")
    r = eng.send_frame()
    assert not r.delivered and r.delivery_result == DELIVERY_EGRESS_DOWN
    assert eng.snapshot()["pending_used"] == 0

    # 恢复后原帧与副本都恢复
    state.set_status("Ethernet2", "UP")
    r = eng.send_frame()
    assert r.delivered and r.mirror_result == MIRROR_QUEUED


def test_mirror_port_down_drops_copy_and_counts_on_session():
    eng, state = _engine()
    s1 = eng.switch_port("Ethernet4")  # Ethernet4 初始 DOWN
    r = eng.send_frame()
    assert r.delivered and not r.mirrored
    assert r.mirror_result == MIRROR_DROPPED_PORT_DOWN
    assert r.session_id == s1.id  # 丢弃也归所属会话
    snap = eng.snapshot()
    assert snap["pending_used"] == 0
    assert snap["sessions"][0]["dropped"] == 1
    assert snap["sessions"][0]["last_drop_reason"] == MIRROR_DROPPED_PORT_DOWN

    # 镜像口恢复 UP 后副本可入队
    state.set_status("Ethernet4", "UP")
    r = eng.send_frame()
    assert r.mirror_result == MIRROR_QUEUED
    assert eng.snapshot()["active_session"]["queued"] == 1


def test_queue_full_drops_and_switch_port_never_blocks():
    eng, state = _engine(capacity=8)
    state.set_status("Ethernet4", "UP")
    s1 = eng.switch_port("Ethernet3")

    # 灌满 8 个共用名额
    records = eng.send_frames(8)
    assert all(r.mirror_result == MIRROR_QUEUED for r in records)
    snap = eng.snapshot()
    assert snap["pending_used"] == 8 and snap["pending_free"] == 0

    # 第 9 帧：名额满，只丢副本并记账，原帧仍送达出口
    r9 = eng.send_frame()
    assert r9.delivered and r9.mirror_result == MIRROR_DROPPED_QUEUE_FULL
    assert r9.session_id == s1.id
    assert eng.snapshot()["active_session"]["dropped"] == 1
    assert eng.snapshot()["pending_used"] == 8  # 名额不变化

    # 队列满时立即换口不阻塞，并拿到新会话
    s2 = eng.switch_port("Ethernet4")
    assert s2.id != s1.id
    snap = eng.snapshot()
    assert snap["active_session"]["id"] == s2.id
    assert snap["pending_used"] == 8  # 旧副本仍占名额

    # 名额仍满，新会话也只丢副本，丢弃记在新会话上
    r10 = eng.send_frame()
    assert r10.session_id == s2.id and r10.mirror_result == MIRROR_DROPPED_QUEUE_FULL
    by_id = {s["id"]: s for s in snap["sessions"]}
    assert eng.snapshot()["sessions"][0]["id"] == s2.id
    assert eng.snapshot()["sessions"][0]["dropped"] == 1


def test_claim_releases_shared_slot_and_old_session_copies_kept():
    eng, state = _engine(capacity=8)
    state.set_status("Ethernet4", "UP")
    s1 = eng.switch_port("Ethernet3")
    eng.send_frames(3)
    assert eng.snapshot()["pending_used"] == 3

    # 换口（不同口）：旧会话停用，副本仍归旧会话
    s2 = eng.switch_port("Ethernet4")
    eng.send_frames(2)  # Ethernet4 UP（本用例端口表里它是 UP）
    snap = eng.snapshot()
    assert snap["pending_used"] == 5
    old = next(s for s in snap["sessions"] if s["id"] == s1.id)
    new = next(s for s in snap["sessions"] if s["id"] == s2.id)
    assert old["active"] is False and new["active"] is True

    # 按旧会话领取：拿到的是旧会话帧，名额释放
    copy = eng.claim_copy(s1.id)
    assert copy.session_id == s1.id and copy.frame_id == "F-000001"
    snap = eng.snapshot()
    assert snap["pending_used"] == 4 and snap["pending_free"] == 4

    # 继续领完旧会话剩余 2 份
    c2 = eng.claim_copy(s1.id)
    c3 = eng.claim_copy(s1.id)
    assert [c.frame_id for c in (copy, c2, c3)] == [
        "F-000001", "F-000002", "F-000003"]
    assert eng.snapshot()["pending_used"] == 2

    # 旧会话已无副本可领 -> 409
    try:
        eng.claim_copy(s1.id)
        assert False, "应当报无副本可领"
    except MirrorError as exc:
        assert exc.status_code == 409

    # 释放出的名额可被新会话继续使用
    eng.send_frames(3)
    assert eng.snapshot()["pending_used"] == 5
    copy = eng.claim_copy(s2.id)
    assert copy.session_id == s2.id


def test_switch_back_to_same_port_creates_new_session():
    eng, _ = _engine()
    s1 = eng.switch_port("Ethernet3")
    eng.send_frames(2)
    s2 = eng.switch_port("Ethernet4")
    s3 = eng.switch_port("Ethernet3")  # 换回同一口
    ids = {s1.id, s2.id, s3.id}
    assert len(ids) == 3
    snap = eng.snapshot()
    assert snap["active_session"]["id"] == s3.id
    assert snap["active_session"]["mirror_port"] == "Ethernet3"
    # 历史会话按新到旧排列
    assert [s["id"] for s in snap["sessions"]] == [s3.id, s2.id, s1.id]
    # 旧会话副本仍可领取
    copy = eng.claim_copy(s1.id)
    assert copy.session_id == s1.id


def test_unknown_port_and_session_rejected():
    eng, _ = _engine()
    try:
        eng.switch_port("Ethernet9")
        assert False
    except MirrorError as exc:
        assert exc.status_code == 404

    eng.switch_port("Ethernet3")
    try:
        eng.claim_copy("nope-session")
        assert False
    except MirrorError as exc:
        assert exc.status_code == 404


def test_removed_mirror_port_treated_as_down():
    eng, state = _engine()
    s1 = eng.switch_port("Ethernet3")
    state.remove("Ethernet3")
    r = eng.send_frame()
    assert r.delivered and r.mirror_result == MIRROR_DROPPED_PORT_DOWN
    assert r.session_id == s1.id
    # 已移除的端口不能再被选为镜像口
    try:
        eng.switch_port("Ethernet3")
        assert False
    except MirrorError as exc:
        assert exc.status_code == 404


def test_concurrent_send_and_switch_keeps_invariants():
    """并发压测：试发与换口同时进行，校验名额/归属/记账全程自洽。"""
    eng, state = _engine(capacity=8)
    eng.switch_port("Ethernet3")
    errors = []

    def sender():
        try:
            for _ in range(300):
                eng.send_frame()
        except Exception as exc:  # pragma: no cover - 失败时留痕
            errors.append(exc)

    def switcher():
        try:
            for _ in range(120):
                eng.switch_port("Ethernet3" if _ % 2 == 0 else "Ethernet4")
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    def toggler():
        import itertools
        try:
            for i in itertools.count():
                if i >= 120:
                    break
                state.set_status("Ethernet4", "DOWN" if i % 2 == 0 else "UP")
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=sender) for _ in range(3)]
    threads += [threading.Thread(target=switcher), threading.Thread(target=toggler)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert not errors and all(not t.is_alive() for t in threads)

    snap = eng.snapshot()
    # 不变量 1：全局待领队列永不超名额
    assert 0 <= snap["pending_used"] <= snap["capacity"]
    # 不变量 2：队列里每份副本都归一个真实存在的会话，且镜像口与会话记录一致
    session_ids = {s["id"] for s in snap["sessions"]}
    for copy in snap["pending_copies"]:
        assert copy["session_id"] in session_ids
    # 不变量 3：每个会话 入队 = 已领取 + 队列中归属该会话的份数
    pending_per_session = {}
    for copy in snap["pending_copies"]:
        pending_per_session[copy["session_id"]] = \
            pending_per_session.get(copy["session_id"], 0) + 1
    for s in snap["sessions"]:
        assert s["queued"] == s["claimed"] + pending_per_session.get(s["id"], 0)
    # 不变量 4：只有一个当前会话
    active = [s for s in snap["sessions"] if s["active"]]
    assert len(active) == 1
    # 不变量 5：帧编号全局连续唯一（快照只留最近 200 条，校验窗口内连续）
    seqs = sorted(f["seq"] for f in snap["frames"])
    assert len(seqs) == len(set(seqs))
    assert seqs == list(range(seqs[0], seqs[0] + len(seqs)))
    assert snap["total_sent"] == 900 and snap["next_seq"] == 901

    # 领取直到全部领空，名额必须全部释放
    for sid in list(session_ids):
        while True:
            try:
                eng.claim_copy(sid)
            except MirrorError:
                break
    assert eng.snapshot()["pending_used"] == 0
    assert eng.snapshot()["pending_free"] == snap["capacity"]
