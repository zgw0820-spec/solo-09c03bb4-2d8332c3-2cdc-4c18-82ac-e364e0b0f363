"""gNMI 路径 / 通知的编解码辅助。

订阅路径采用 OpenConfig 标准：
  /interfaces/interface[name=...]/state/oper-status
oper-status 取值为字符串 UP / DOWN（TypedValue.string_val）。
"""
from __future__ import annotations

from typing import Dict, Iterable, Optional, Tuple

from gen.gnmi import gnmi_pb2

OPER_STATUS_PATH = (
    "interfaces",
    "interface",
    "state",
    "oper-status",
)


def make_oper_status_path(name: Optional[str] = None) -> gnmi_pb2.Path:
    elems = [
        gnmi_pb2.PathElem(name="interfaces"),
        gnmi_pb2.PathElem(name="interface", key=(
            {"name": name} if name is not None else {}
        )),
        gnmi_pb2.PathElem(name="state"),
        gnmi_pb2.PathElem(name="oper-status"),
    ]
    return gnmi_pb2.Path(elem=elems, origin="openconfig")


def parse_oper_status_path(path: gnmi_pb2.Path) -> Optional[str]:
    """匹配 oper-status 叶子路径，返回接口名；不匹配返回 None。"""
    names = [e.name for e in path.elem]
    if names != list(OPER_STATUS_PATH):
        return None
    return path.elem[1].key.get("name", "")


def make_update(interface: str, status: str,
                timestamp_ns: Optional[int] = None) -> gnmi_pb2.Notification:
    update = gnmi_pb2.Update(
        path=make_oper_status_path(interface),
        val=gnmi_pb2.TypedValue(string_val=status),
    )
    return gnmi_pb2.Notification(
        timestamp=timestamp_ns or 0,
        prefix=gnmi_pb2.Path(origin="openconfig"),
        update=[update],
    )


def make_delete(interface: str) -> gnmi_pb2.Notification:
    return gnmi_pb2.Notification(
        prefix=gnmi_pb2.Path(origin="openconfig"),
        delete=[make_oper_status_path(interface)],
    )


def make_sync_response() -> gnmi_pb2.SubscribeResponse:
    return gnmi_pb2.SubscribeResponse(sync_response=True)


def extract_update(notification: gnmi_pb2.Notification) -> Iterable[Tuple[str, str]]:
    for update in notification.update:
        name = parse_oper_status_path(update.path)
        if name is None:
            continue
        value = update.val
        kind = value.WhichOneof("value")
        if kind == "string_val":
            yield name, value.string_val
        elif kind == "json_val":
            # 兼容 JSON 编码
            import json
            yield name, json.loads(value.json_val.decode("utf-8"))
        elif kind == "json_ietf_val":
            import json
            yield name, json.loads(value.json_ietf_val.decode("utf-8"))
        else:
            yield name, str(getattr(value, kind))


def extract_deletes(notification: gnmi_pb2.Notification) -> Iterable[str]:
    for path in notification.delete:
        name = parse_oper_status_path(path)
        if name is not None:
            yield name


def make_subscribe_request() -> gnmi_pb2.SubscribeRequest:
    sub_list = gnmi_pb2.SubscriptionList(
        prefix=gnmi_pb2.Path(origin="openconfig"),
        mode=gnmi_pb2.SubscriptionList.STREAM,
        encoding=gnmi_pb2.Encoding.JSON,
        subscription=[
            gnmi_pb2.Subscription(
                path=make_oper_status_path(),
                mode=gnmi_pb2.SubscriptionMode.ON_CHANGE,
            )
        ],
        updates_only=False,
    )
    return gnmi_pb2.SubscribeRequest(subscribe=sub_list)


def is_oper_status_subscription(request: gnmi_pb2.SubscribeRequest) -> bool:
    if request.WhichOneof("request") != "subscribe":
        return False
    sub_list = request.subscribe
    if sub_list.mode != gnmi_pb2.SubscriptionList.STREAM:
        return False
    for sub in sub_list.subscription:
        names = [e.name for e in sub.path.elem]
        # 允许精确叶子或 interfaces 通配
        if names == list(OPER_STATUS_PATH) or names == ["interfaces", "interface"]:
            return True
    return False


def statuses_to_notifications(statuses: Dict[str, str]) -> list:
    return [make_update(name, status) for name, status in sorted(statuses.items())]
