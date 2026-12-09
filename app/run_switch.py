"""样例交换机进程入口：gNMI gRPC 服务 + 控制 API（同进程两个监听端口）。"""
from __future__ import annotations

import logging
import os

import uvicorn

from .switch_target import SwitchState, build_control_app, serve_grpc

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)


def _parse_ports(raw: str) -> dict:
    ports = {}
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        name, status = item.split(":", 1)
        ports[name.strip()] = status.strip().upper()
    return ports


def main() -> None:
    name = os.getenv("SWITCH_NAME", "switch")
    grpc_port = int(os.getenv("GNMI_PORT", "50051"))
    control_port = int(os.getenv("CONTROL_PORT", "8081"))
    initial = _parse_ports(
        os.getenv("INITIAL_PORTS", "Ethernet1:UP,Ethernet2:UP,Ethernet3:DOWN,Ethernet4:UP")
    )
    sync_delay = float(os.getenv("SYNC_DELAY", "0.4"))
    mid_sync_break = os.getenv("MID_SYNC_BREAK", "false").lower() == "true"

    # 端口镜像演练：MIRROR_ENABLED=true 时启用，业务入口/出口与名额可配置
    mirror_conf = None
    if os.getenv("MIRROR_ENABLED", "false").lower() == "true":
        mirror_conf = {
            "ingress_port": os.getenv("MIRROR_INGRESS", "Ethernet1"),
            "egress_port": os.getenv("MIRROR_EGRESS", "Ethernet2"),
            "capacity": int(os.getenv("MIRROR_QUEUE_CAPACITY", "8")),
        }
        logging.getLogger("switch").info(
            "端口镜像演练已启用：业务入口 %s / 业务出口 %s / 共用待领名额 %s",
            mirror_conf["ingress_port"], mirror_conf["egress_port"],
            mirror_conf["capacity"],
        )

    state = SwitchState(name, initial, sync_delay,
                        mid_sync_break=mid_sync_break, mirror_conf=mirror_conf)
    serve_grpc(state, grpc_port)

    control_app = build_control_app(state)
    uvicorn.run(control_app, host="0.0.0.0", port=control_port, log_level="warning")


if __name__ == "__main__":
    main()
