# 上联故障演示网管（FastAPI + gNMI ON_CHANGE）

通过 gNMI `STREAM / ON_CHANGE` 订阅 OpenConfig
`interfaces/interface/state/oper-status`，在网页上管理两台本地样例交换机，
演示**断流、重连、同步中途再次断开**场景下端口表与告警的一致性处理；
并在 SW1 上提供**上联端口镜像演练**（换镜像口、试发带编号帧、按会话领取副本）。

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

## 三、上联端口镜像演练（SW1）

在 `switch1` 上启用（`MIRROR_ENABLED=true`，docker-compose 已默认开启），
预置**业务入口 Ethernet1 → 业务出口 Ethernet2**，值班员在网页「上联端口镜像演练」
面板选择镜像口、试发带编号帧、查看业务出口实收记录并按镜像会话领取副本。
核心实现为 `app/mirror.py` 的 `MirrorEngine`，与交换机 `SwitchState`
**共用同一把 RLock**，保证试发与换口并发时的原子语义。

### 语义（与演练需求逐条对应）

| 需求 | 实现行为 |
| --- | --- |
| 按实际端口状态判断，入口/出口均 UP 才送达一份原帧 | `MirrorEngine.send_frame` 在锁内实时读 `SwitchState.is_port_up`：任一 DOWN/已移除则原帧不送达（`INGRESS_DOWN`/`EGRESS_DOWN`），也不产生镜像副本 |
| 原帧送达的同时尝试投递镜像副本 | 同一临界区内完成原帧判定与副本投递；未选镜像口时记 `NO_SESSION` |
| 队列已满也能立即换镜像口 | `switch_port` 只做会话切换，不等待队列名额，任何时刻可立即换口 |
| 换回同一口必须建立新会话 | 每次 `switch_port` 无条件新建会话（会话 id 唯一），旧会话置 `active=false` |
| 待领副本仍归原会话 | 每份 `PendingCopy` 带 `session_id`；旧会话停用后仍可按原会话领取，页面保留「领取旧会话副本」按钮 |
| 所有会话共用 8 个待领名额 | 单一全局 `deque`，容量 `MIRROR_QUEUE_CAPACITY=8`（可用环境变量调整） |
| 领取一份就释放一个名额 | `claim_copy` 从全局队列移除即释放，随后新副本可入队 |
| 镜像口 DOWN 或没名额，只丢该副本并给所属会话记一次丢弃 | 分别记 `PORT_DOWN` / `QUEUE_FULL`，会话 `dropped += 1` 并记录 `last_drop_reason`；原帧不受影响 |
| 试发与换口并发时，每帧的镜像去向、入队或丢弃归同一会话 | 整帧处理（读端口状态、定位当前会话、入队/丢弃记账）在同一次加锁内完成，不存在半帧状态；并发不变量由 `tests/test_mirror.py` 压测守护 |

### 镜像相关 API（网管代理 → 交换机 `/control/mirror/*`）

| 方法 | 网管路径 | 说明 |
| --- | --- | --- |
| GET | `/api/devices/{id}/mirror` | 镜像演练全量状态（会话、待领副本、出口实收、试发明细、名额占用） |
| POST | `/api/devices/{id}/mirror/sessions` | 选/换镜像口，body `{"mirror_port": "Ethernet3"}`，返回新会话 |
| POST | `/api/devices/{id}/mirror/frames?count=N` | 试发 N 帧（默认 1，上限 200），逐帧编号 `F-000001…` |
| POST | `/api/devices/{id}/mirror/sessions/{sid}/claim` | 按会话领取一份待领副本并释放名额 |

未启用演练的交换机（如 SW2）访问上述接口返回 404；镜像口不存在返回 404；
会话无副本可领返回 409，错误由交换机控制 API 透传到网页。

## 四、启动方式

### Docker Compose（交付方式）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

三个服务：`switch1`、`switch2`（gNMI + 控制 API）、`nms`（网页，映射 8000）。
`switch1` 默认启用镜像演练（环境变量 `MIRROR_ENABLED/MIRROR_INGRESS/
MIRROR_EGRESS/MIRROR_QUEUE_CAPACITY`）。交换机初始端口、同步推送间隔、
重连退避等均可用环境变量调整，见 `docker-compose.yml` 与 `app/run_switch.py`。

### 本地无容器运行（自测用）

```bash
pip install -r requirements.txt
# 终端1 / 终端2
GNMI_PORT=50051 CONTROL_PORT=8081 SWITCH_NAME=SW1 \
MIRROR_ENABLED=true MIRROR_INGRESS=Ethernet1 MIRROR_EGRESS=Ethernet2 \
python -m app.run_switch
GNMI_PORT=50052 CONTROL_PORT=8082 SWITCH_NAME=SW2 python -m app.run_switch
# 终端3
SW1_GNMI=127.0.0.1:50051 SW2_GNMI=127.0.0.1:50052 \
SW1_CONTROL=http://127.0.0.1:8081 SW2_CONTROL=http://127.0.0.1:8082 \
python -m app.run_nms
```

## 五、页面演示路径

1. 首屏两台设备完成首次同步，初始 DOWN 口（SW1 Ethernet3、SW2 Ethernet4）自动出现 OPEN 告警。
2. 端口行内「置 UP / 置 DOWN」：观察 ON_CHANGE 实时更新与告警开/结清（同一告警 ID）。
3. 「制造断流」：设备变红 DISCONNECTED，端口表与告警整体变紫（待确认 stale）但仍展示。
4. 此时在另一台设备上改端口：另一台照常实时更新，不受影响。
5. 「模拟同步中途再次断开」：重连后快照只推一半即掐流，页面保持旧数据待确认，部分快照不会生效。
6. 断流期间把原 DOWN 口改 UP，等自动重连同步完成：告警结清，标注「恢复时间未知」。
7. 断流后「移除端口」再重连：快照缺失端口被移除，告警以 REMOVED 结清。
8. 「立即重连」可跳过退避立刻发起重连。
9. 「上联端口镜像演练」面板（SW1）：
   - 选 DOWN 口（Ethernet3）为镜像口后试发：业务出口实收原帧，镜像副本被丢弃，会话丢弃数 +1；
   - 换 UP 口（Ethernet4）连试 10 帧：前 8 份入待领队列（名额 8/8 满），之后只丢副本并记账；
   - 队满时立即换镜像口不阻塞；换回同一口会得到新会话 id；
   - 在会话表「按会话领取一份」：旧会话副本逐份领出，名额同步释放，领完再领返回 409；
   - 把业务入口/出口置 DOWN 后试发：原帧不送达、无镜像；恢复后立即恢复正常。

## 六、API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 设备/端口/告警/事件全量快照 |
| GET | `/api/stream` | SSE，状态变化时推送全量快照 |
| PUT | `/api/devices/{id}/ports/{port}/status` | 改端口 UP/DOWN（转发交换机控制 API） |
| DELETE | `/api/devices/{id}/ports/{port}` | 移除端口（后续快照缺失） |
| POST | `/api/devices/{id}/disconnect` | 制造断流 |
| POST | `/api/devices/{id}/arm-mid-sync-break` | 预置下一次订阅同步中途断开 |
| POST | `/api/devices/{id}/reconnect` | 立即重连 |
| GET/POST | `/api/devices/{id}/mirror/*` | 端口镜像演练（详见第三节，仅启用演练的交换机） |

## 七、自测

```bash
pip install -r requirements.txt pytest pytest-timeout
python -m pytest tests/ -q          # 10 个原有用例 + 9 个镜像引擎单测 + 3 个镜像端到端用例
python scripts/smoke_compose_topology.py   # 三真实进程全场景冒烟（41 项断言，含镜像 22 项）
```

- `tests/test_store.py`：纯状态机单测，覆盖告警复用/结清、stale 标记、
  同步中途再断沿用、恢复时间未知、缺失端口 REMOVED、双机独立性。
- `tests/test_e2e.py`：真实 gRPC 交换机 + 真实订阅线程 + 真实 uvicorn 控制面，
  走查完整故障生命周期，并验证网管 REST/SSE/静态页。
- `tests/test_mirror.py`：镜像引擎单测与并发压测（3 线程试发 + 换口 +
  端口翻转同时进行），校验名额不超卖、副本归属真实会话、
  `入队=已领+待领`、仅一个当前会话、帧编号连续等不变量。
- `tests/test_mirror_e2e.py`：启用镜像的真实交换机控制 API + 网管 FastAPI
  代理，覆盖 DOWN 口丢弃、队满丢弃、换口建新会话、旧会话领取释放名额、
  404/409 错误透传、未启用交换机 404、静态页面板。

## 八、已知余项

1. 当前环境未提供 Docker daemon，`docker compose build/up` 仅做了 compose YAML
   与 entrypoint 语法校验，未实际构建镜像；容器内启动方式（`python -m app.*`、
   镜像内相对导入）已在等价的本地三进程拓扑下验证（含镜像演练全流程）。
2. gNMI 使用明文 insecure 通道（本地演示），未做 TLS/证书与鉴权。
3. 状态保存在内存，重启网管进程后端口表/告警历史清空；交换机状态（含镜像
   会话、待领副本、试发记录）由各交换机进程持有，重启同样清空。
4. SSE 采用 1.5s 增量全量快照轮询推送，未做细粒度事件差分；镜像面板独立轮询
   `/api/devices/sw1/mirror`（同为 1.5s，操作后立即刷新）。
5. gNMI 订阅路径固定为 OpenConfig oper-status 叶子，未覆盖其他 YANG 节点。
6. 镜像演练当前只在 SW1 启用；如需多台，给对应交换机设置 `MIRROR_ENABLED=true`
   即可，前端面板固定展示 SW1。
