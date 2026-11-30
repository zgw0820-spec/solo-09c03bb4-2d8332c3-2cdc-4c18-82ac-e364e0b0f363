# 上联故障演示网管（FastAPI + gNMI ON_CHANGE）

通过 gNMI `STREAM / ON_CHANGE` 订阅 OpenConfig
`interfaces/interface/state/oper-status`，在网页上管理两台本地样例交换机，
演示**断流、重连、同步中途再次断开**场景下端口表与告警的一致性处理。

## 一、架构

```
┌──────────────────────────┐        gNMI gRPC (STREM/ON_CHANGE)      ┌──────────────┐
│                          │ ──────────────────────────────────────▶ │ switch1 容器  │
│        nms 容器           │   /interfaces/interface/state/          │ gNMI:50051   │
│  FastAPI + 订阅线程 ×2    │   oper-status                           │ 控制API:8081 │
│  静态页面 + SSE + 告警引擎 │ ◀────────────────────────────────────── │              │
│                          │         控制 API (HTTP 转发)             └──────────────┘
│                          │ ──────────────────────────────────────▶ ┌──────────────┐
└──────────────────────────┘                                          │ switch2 容器  │
                                                                      │ gNMI:50052   │
                                                                      │ 控制API:8082 │
                                                                      └──────────────┘
```

- `app/switch_target.py`：样例交换机。gNMI 服务端（`Subscribe/Get/Capabilities`）
  新订阅先推全量快照再发 `sync_response=true`，之后只推变化的端口；
  另有独立控制 API 用于改端口状态、制造断流、同步中断、移除端口。
- `app/subscriber.py`：每台设备一个订阅线程，带指数退避自动重连与手动重连。
  `sync_response` 之前的 Notification 只做缓冲，绝不提前改数据。
- `app/store.py`：线程安全的状态/告警核心，所有变更在同一把锁内原子完成。
- `app/main.py`：网管 Web，提供查询/控制 REST API、SSE 实时推送、静态页面。
- `app/gnmi_codec.py`：OpenConfig 路径与 gNMI 通知编解码。
- `app/gen/`：由官方 gNMI proto（`app/proto/`）预生成的 gRPC stub，
  重新生成见 `scripts/regen_proto.sh`，镜像构建无需 protoc。

## 二、状态与告警语义（与需求逐条对应）

| 需求 | 实现位置与行为 |
| --- | --- |
| 端口 DOWN 开告警，UP 结清 | `Store._apply_transition`：DOWN 幂等开一条 OPEN 告警；UP 结清同一告警 |
| 断流后旧端口表和告警标为待确认 | `Store.mark_disconnected`：全部端口/告警 `stale=True`，数据保留沿用 |
| 重连没同步完又断，继续沿用 | 同步期数据只在订阅线程内缓冲；再次断流时缓冲丢弃，旧数据保持 `stale` |
| 收到 `sync_response=true` 后一起更新 | `Store.commit_sync` 在同一把锁内完成端口表增删改 + 告警开/结清 |
| 一台重连时另一台照常更新 | 每台设备独立线程、独立状态字典，互不持锁阻塞 |
| 原故障口仍 DOWN 沿用同一告警 | 快照比对时 OPEN 告警按端口复用，不新建 |
| 变 UP 结清并注明恢复时间未知 | 快照只能确认当前 UP，置 `recovery_unknown=True`，原因 `RECOVERED` |
| 快照缺失则按端口移除结清 | `commit_sync` 先处理缺失端口，移除端口并以 `REMOVED` 结清告警 |

设备连接状态机：`DISCONNECTED → CONNECTING → CONNECTED`，
同步状态机：`IDLE → SYNCING（收到首条快照）→ SYNCHRONIZED（收到 sync_response）`。

## 三、启动方式

### Docker Compose（交付方式）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

三个服务：`switch1`、`switch2`（gNMI + 控制 API）、`nms`（网页，映射 8000）。
交换机初始端口、同步推送间隔、重连退避等均可用环境变量调整，见
`docker-compose.yml` 与 `app/run_switch.py`。

### 本地无容器运行（自测用）

```bash
pip install -r requirements.txt
# 终端1 / 终端2
GNMI_PORT=50051 CONTROL_PORT=8081 SWITCH_NAME=SW1 python -m app.run_switch
GNMI_PORT=50052 CONTROL_PORT=8082 SWITCH_NAME=SW2 python -m app.run_switch
# 终端3
SW1_GNMI=127.0.0.1:50051 SW2_GNMI=127.0.0.1:50052 \
SW1_CONTROL=http://127.0.0.1:8081 SW2_CONTROL=http://127.0.0.1:8082 \
python -m app.run_nms
```

## 四、页面演示路径

1. 首屏两台设备完成首次同步，初始 DOWN 口（SW1 Ethernet3、SW2 Ethernet4）自动出现 OPEN 告警。
2. 端口行内「置 UP / 置 DOWN」：观察 ON_CHANGE 实时更新与告警开/结清（同一告警 ID）。
3. 「制造断流」：设备变红 DISCONNECTED，端口表与告警整体变紫（待确认 stale）但仍展示。
4. 此时在另一台设备上改端口：另一台照常实时更新，不受影响。
5. 「模拟同步中途再次断开」：重连后快照只推一半即掐流，页面保持旧数据待确认，部分快照不会生效。
6. 断流期间把原 DOWN 口改 UP，等自动重连同步完成：告警结清，标注「恢复时间未知」。
7. 断流后「移除端口」再重连：快照缺失端口被移除，告警以 REMOVED 结清。
8. 「立即重连」可跳过退避立刻发起重连。

## 五、API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 设备/端口/告警/事件全量快照 |
| GET | `/api/stream` | SSE，状态变化时推送全量快照 |
| PUT | `/api/devices/{id}/ports/{port}/status` | 改端口 UP/DOWN（转发交换机控制 API） |
| DELETE | `/api/devices/{id}/ports/{port}` | 移除端口（后续快照缺失） |
| POST | `/api/devices/{id}/disconnect` | 制造断流 |
| POST | `/api/devices/{id}/arm-mid-sync-break` | 预置下一次订阅同步中途断开 |
| POST | `/api/devices/{id}/reconnect` | 立即重连 |

## 六、自测

```bash
pip install -r requirements.txt pytest pytest-timeout
python -m pytest tests/ -q          # 8 个状态机单测 + 2 个端到端用例
python scripts/smoke_compose_topology.py   # 三真实进程全场景冒烟（16 项断言）
```

- `tests/test_store.py`：纯状态机单测，覆盖告警复用/结清、stale 标记、
  同步中途再断沿用、恢复时间未知、缺失端口 REMOVED、双机独立性。
- `tests/test_e2e.py`：真实 gRPC 交换机 + 真实订阅线程 + 真实 uvicorn 控制面，
  走查完整故障生命周期，并验证网管 REST/SSE/静态页。

## 七、已知余项

1. 当前环境未提供 Docker daemon，`docker compose build/up` 仅做了 compose YAML
   与 entrypoint 语法校验，未实际构建镜像；容器内启动方式（`python -m app.*`、
   镜像内相对导入）已在等价的本地三进程拓扑下验证。
2. gNMI 使用明文 insecure 通道（本地演示），未做 TLS/证书与鉴权。
3. 状态保存在内存，重启网管进程后端口表/告警历史清空；交换机状态由各交换机进程持有。
4. SSE 采用 1.5s 增量全量快照轮询推送，未做细粒度事件差分。
5. gNMI 订阅路径固定为 OpenConfig oper-status 叶子，未覆盖其他 YANG 节点。
