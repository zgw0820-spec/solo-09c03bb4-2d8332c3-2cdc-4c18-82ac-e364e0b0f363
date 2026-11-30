"""Store 状态机与告警规则的单元测试。"""
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.store import (  # noqa: E402
    Store, ConnState, SyncState, AlarmStatus,
    CLOSE_RECOVERED, CLOSE_REMOVED,
)


def _store_with_two_devices():
    store = Store()
    store.register_device("sw1", "SW1", "127.0.0.1:50051")
    store.register_device("sw2", "SW2", "127.0.0.1:50052")
    return store


def test_initial_sync_opens_alarm_for_down_only():
    store = _store_with_two_devices()
    store.mark_connected("sw1")
    store.commit_sync("sw1", {"E1": "UP", "E2": "DOWN", "E3": "UP"})

    snap = store.snapshot()
    dev = next(d for d in snap["devices"] if d["id"] == "sw1")
    assert dev["conn"] == ConnState.CONNECTED.value
    assert dev["sync"] == SyncState.SYNCHRONIZED.value
    assert not dev["stale"]

    open_alarms = store.open_alarms("sw1")
    assert len(open_alarms) == 1
    assert open_alarms[0].port == "E2"
    assert not open_alarms[0].stale
    assert {p["name"]: p["oper_status"] for p in snap["ports"] if p["device_id"] == "sw1"} == {
        "E1": "UP", "E2": "DOWN", "E3": "UP",
    }


def test_live_down_up_reuses_same_alarm_and_clears():
    store = _store_with_two_devices()
    store.commit_sync("sw1", {"E1": "UP"})
    assert store.open_alarms("sw1") == []

    store.live_update("sw1", "E1", "DOWN")
    alarms = store.open_alarms("sw1")
    assert len(alarms) == 1
    alarm_id = alarms[0].id

    # 重复 DOWN 幂等，不产生第二条告警
    store.live_update("sw1", "E1", "DOWN")
    assert len(store.open_alarms("sw1")) == 1

    store.live_update("sw1", "E1", "UP")
    assert store.open_alarms("sw1") == []
    cleared = store.snapshot()["alarms"][0]
    assert cleared["id"] == alarm_id
    assert cleared["status"] == AlarmStatus.CLEARED.value
    assert cleared["close_reason"] == CLOSE_RECOVERED
    assert cleared["recovery_unknown"] is False


def test_disconnect_marks_stale_and_reconnect_sync_keeps_alarm():
    store = _store_with_two_devices()
    store.commit_sync("sw1", {"E1": "DOWN"})
    alarm_id = store.open_alarms("sw1")[0].id

    store.mark_disconnected("sw1", "UNAVAILABLE: test")
    snap = store.snapshot()
    dev = next(d for d in snap["devices"] if d["id"] == "sw1")
    assert dev["conn"] == ConnState.DISCONNECTED.value
    assert dev["stale"] is True
    assert all(p["stale"] for p in snap["ports"] if p["device_id"] == "sw1")
    assert all(a["stale"] for a in snap["alarms"] if a["device_id"] == "sw1")
    # 旧端口表与告警继续沿用
    assert store.get_port("sw1", "E1").oper_status == "DOWN"
    assert len(store.open_alarms("sw1")) == 1

    # 重连：同步中途再次断开 —— 数据继续保持 stale，不被部分快照污染
    store.mark_connected("sw1")
    store.begin_sync("sw1")
    store.mark_disconnected("sw1", "UNAVAILABLE: mid sync")
    assert store.get_port("sw1", "E1").stale is True
    assert store.open_alarms("sw1")[0].id == alarm_id
    assert store.open_alarms("sw1")[0].stale is True

    # 再次重连并完整同步：故障口仍 DOWN，沿用同一告警，stale 解除
    store.mark_connected("sw1")
    store.commit_sync("sw1", {"E1": "DOWN", "E2": "UP"})
    alarms = store.snapshot()["alarms"]
    e1_alarm = next(a for a in alarms if a["port"] == "E1")
    assert e1_alarm["id"] == alarm_id
    assert e1_alarm["status"] == AlarmStatus.OPEN.value
    assert e1_alarm["stale"] is False
    assert store.get_port("sw1", "E1").stale is False
    assert store.get_port("sw1", "E2").stale is False


def test_sync_recovery_up_marks_unknown_time():
    store = _store_with_two_devices()
    store.commit_sync("sw1", {"E1": "DOWN"})
    alarm_id = store.open_alarms("sw1")[0].id

    store.mark_disconnected("sw1", "UNAVAILABLE")
    # 断流期间端口恢复 UP，重连快照显示 UP
    store.commit_sync("sw1", {"E1": "UP"})

    alarm = next(a for a in store.snapshot()["alarms"] if a["id"] == alarm_id)
    assert alarm["status"] == AlarmStatus.CLEARED.value
    assert alarm["close_reason"] == CLOSE_RECOVERED
    assert alarm["recovery_unknown"] is True
    assert store.open_alarms("sw1") == []


def test_sync_missing_port_removes_and_closes_alarm():
    store = _store_with_two_devices()
    store.commit_sync("sw1", {"E1": "DOWN", "E2": "UP"})
    assert len(store.open_alarms("sw1")) == 1

    # 重连快照中 E1 缺失
    store.mark_disconnected("sw1", "UNAVAILABLE")
    store.commit_sync("sw1", {"E2": "UP"})

    assert store.get_port("sw1", "E1") is None
    alarm = next(a for a in store.snapshot()["alarms"] if a["port"] == "E1")
    assert alarm["status"] == AlarmStatus.CLEARED.value
    assert alarm["close_reason"] == CLOSE_REMOVED
    assert store.open_alarms("sw1") == []


def test_new_fault_seen_only_in_snapshot_opens_alarm():
    store = _store_with_two_devices()
    store.commit_sync("sw1", {"E1": "UP", "E2": "UP"})
    store.mark_disconnected("sw1", "UNAVAILABLE")
    # 断流期间 E2 变 DOWN
    store.commit_sync("sw1", {"E1": "UP", "E2": "DOWN"})

    alarms = store.open_alarms("sw1")
    assert len(alarms) == 1 and alarms[0].port == "E2"
    assert alarms[0].stale is False


def test_devices_are_independent_while_one_is_down():
    store = _store_with_two_devices()
    store.commit_sync("sw1", {"E1": "UP"})
    store.commit_sync("sw2", {"E1": "UP"})

    store.mark_disconnected("sw1", "UNAVAILABLE")

    # sw2 照常实时更新
    store.live_update("sw2", "E1", "DOWN")
    store.live_update("sw2", "E1", "UP")

    sw2_port = store.get_port("sw2", "E1")
    assert sw2_port.oper_status == "UP"
    assert sw2_port.stale is False
    sw2_alarm = next(a for a in store.snapshot()["alarms"] if a["device_id"] == "sw2")
    assert sw2_alarm["status"] == AlarmStatus.CLEARED.value
    assert sw2_alarm["stale"] is False
    # sw1 数据不受影响，仍待确认
    assert store.get_port("sw1", "E1").stale is True


def test_live_delete_closes_open_alarm():
    store = _store_with_two_devices()
    store.commit_sync("sw1", {"E1": "DOWN"})
    store.live_delete("sw1", "E1")
    assert store.get_port("sw1", "E1") is None
    alarm = store.snapshot()["alarms"][0]
    assert alarm["close_reason"] == CLOSE_REMOVED
    assert store.open_alarms("sw1") == []
