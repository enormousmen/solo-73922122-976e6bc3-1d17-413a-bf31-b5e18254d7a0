# CI 构建 OOM 查询 / 内存回收 API（cgroup v2）

CI 构建异常退出后，值班员需要确认作业组内是否有进程被 OOM 杀死；CI 宿主机
内存吃紧时，值班员还可以为**仍在运行的构建**按“请求号”申请一次内存回收，
服务把目标字节数写入该构建**原 cgroup 组**的 `memory.reclaim`，并支持按
请求号查询结果、同号幂等重送与重启后的“结果未知”恢复。

本服务用 FastAPI 接收运行器在**进程启动前**与**退出后**发来的通知，
围绕每个构建独占的 Linux cgroup v2 组，采样 `memory.events.local` 中的
`oom_kill` 计数，给出可追溯的 OOM 判定结论。

## 判定规则（与需求逐条对应）

1. **开工建基线**：收到 `start` 通知时读取同组 `memory.events.local` 的
   `oom_kill` 作为基线；构建期间后台循环采样，读数只追加、永不覆盖。
2. **重复通知不重置**：重复的 `start`/`finish` 通知只追加读数与审计事件，
   生命周期首达时间、基线、结论均不会被重置（数据库层 `COALESCE` + append-only 读数表）。
3. **确认增长即留证**：同一 cgroup 组（按 cgroup ID 识别，而非路径字符串）
   任一读数的 `oom_kill` 高于基线，判定 `oom_occurred`，
   并把原始 `memory.events.local` 快照落盘到证据目录。
4. **未发生的严格条件**：没有增长证据时，**只有**当存在与开工组同 ID 的
   `finish` 读数、且其值与基线完全相同，才判定 `no_oom`；否则一律
   `unknown`（读数不足，无法判断），绝不凭路径猜测。
5. **换组隔离**：采样时若原路径上的组已被删除并重建（cgroup ID 变化），
   只记录 `sample_group_replaced` 事件，新组读数**绝不**计入旧构建；
   组被删除则记录 `sample_group_deleted`，历史读数与证据继续保留。
6. **删组/重启可查**：全部读数、事件、结论落 SQLite（WAL），证据文件落盘；
   进程重启后从数据库重算结论，构建记录依旧可查。

### cgroup 身份为什么不能只看路径

cgroup v2 上组身份是内核分配的 cgroup ID（即组目录 inode 号，运行期不复用）。
同一路径的组被删除重建后路径不变、身份已变。服务端每次读取都实测组身份，
运行器也可在通知里携带 `cgroup_id` 做交叉核对，不一致直接拒绝读数并记录事件。

> 本地无 root、无法操作真实 cgroup，样例组用普通目录模拟。普通文件系统
> （overlay/tmpfs）删除目录后会立即复用 inode，因此样例组在创建时写入
> `.cgroup_id` 代际标识文件承担“cgroup ID”角色；真实环境无此文件时，
> 读取层自动回退到目录 inode（即真实 cgroup ID），生产逻辑不受影响。

## 结论状态

| status | 含义 | 触发条件 |
| --- | --- | --- |
| `oom_occurred` | 确认发生 OOM 杀进程 | 同组读数出现 `oom_kill > 基线` |
| `no_oom` | 未发生 | 同组 `finish` 读数存在且等于基线，且全程无增长 |
| `unknown` | 无法判断 | 缺开工基线 / 缺同组退出读数 / 组被删或被换导致读数不足 |
| `in_progress` | 构建进行中 | 尚未收到退出通知，持续采样 |

## 内存回收（memory.reclaim + 请求号幂等）

`POST /api/v1/reclaims` 接收 `build_id`（构建号）、`target_bytes`（目标字节数）、
`request_id`（请求号，也可用 `Idempotency-Key` / `X-Request-Id` 头携带），
并把目标字节数写入该构建**原组**的 `memory.reclaim`。随后可用
`GET /api/v1/reclaims/{request_id}` 按请求号查询最终结果。

### 需求逐条落地

1. **只写原组**：原组路径与 cgroup 代际 ID 来自开工通知落库的身份；写入前
   重新实测同路径组身份。同路径换组（cgroup ID 变化）时返回
   `group_replaced`，绝不写新组。写入层还会 `open` 组目录得到 `dirfd`、
   用 `openat` 在被 fd 固定的旧目录内打开 `memory.reclaim`，并在写前最后
   核对一次代际，堵住“检查后、打开前被换组”的窗口。
2. **退出即取消**：写入前（含身份检查后的最后一次复查）若已登记
   `finish_notified/finished_at`，请求置为 `cancelled`，不发生写入。
3. **慢写入不阻塞**：阻塞式文件 IO 经 `asyncio.to_thread` 放到工作线程，
   服务不持有跨写入的全局锁；回收写入再慢，退出通知与 OOM 采样照常处理，
   在途期间 GET 请求号可查到 `writing`。
4. **EAGAIN 如实告知**：内核返回 `EAGAIN`（errno 11）时状态为
   `target_not_reached`、`error_code=EAGAIN`，消息明确“**回收未达目标，
   此前可能已释放部分内存**”。
5. **同号一次写入 + 改参冲突**：`reclaim_requests.request_id` 主键 +
   每请求号一把 asyncio 锁，保证同号并发/重送只有一个写入者；同号同参重放
   首次结果，同号但改了 `build_id`/`target_bytes` 返回 `409 Conflict`。
6. **重启后结果未知**：真正写文件前先把 `accepted -> writing` 标记持久化
   并提交。重启时所有 `accepted/writing` 行一律恢复为 `unknown`
   （`error_code=result_unknown_write_in_doubt` 或
   `result_unknown_interrupted`），表示“写入可能已发生但结果未保存”；
   该状态是终态，**同号重送只返回 unknown，绝不会再次写入**，改参仍 409。
   需要重新回收请使用新请求号。

### 回收请求状态

| status | 含义 | 是否写过 memory.reclaim |
| --- | --- | --- |
| `accepted` / `writing` | 仅在进程内在途可见；GET 时 `writing` 表示正在写 | 尚未 / 可能正在写 |
| `completed` | 写入成功，内核未返回 EAGAIN | 是 |
| `target_not_reached` | 内核返回 EAGAIN，未达目标，可能已部分回收 | 是（内核侧可能部分生效） |
| `cancelled` | 写入前已登记构建退出 | 否 |
| `group_replaced` | 同路径已换组 / 写前代际核对失败 | 否（新组绝不被写） |
| `group_not_found` | 原组已删除 | 否 |
| `identity_missing` | 构建没有已确认的 cgroup 身份 | 否 |
| `failed` | 其他 IO / 检查错误（带 `errno`/`error_code`） | 不确定时按错误语义处理 |
| `unknown` | 重启/任务中断后写入存疑 | **可能已写，禁止同号再写** |

> 服务以单 worker 运行（见 Dockerfile/Compose）。多副本部署时 request_id
> 主键仍是最终幂等防线，但“本进程在途集合”不跨实例共享，跨实例的在途行
> 会按存疑处理为 `unknown`。

## 目录结构

```
app/
  config.py     环境变量配置
  schemas.py    Pydantic 模型与状态常量（OOM 结论 + 回收状态机）
  cgroup.py     cgroup v2 读取层（身份识别、events 解析、路径穿越防护）
  reclaim.py    memory.reclaim 写入层（dirfd 固定原组、代际核对、EAGAIN/慢写钩子）
  database.py   SQLite 持久化（builds/readings/events/reclaim_requests）
  service.py    判定核心 + 回收幂等状态机、通知处理、采样循环、重启恢复
  main.py       FastAPI 路由与生命周期
scripts/
  cgroup_ctl.py 本地样例组管理（create/ensure/set/recreate/remove/stat/eagain/delay）
  demo.py       端到端演示脚本（11 个场景，含回收幂等/并发/重启未知）
tests/          pytest 用例（读取层、判定状态机、回收状态机、HTTP API）
examples/
  requests.http 手工 API 请求样例（含回收/幂等/EAGAIN）
docker-compose.yml / Dockerfile
```

## 用 Docker Compose 启动

```bash
# 1. 构建并启动：init-groups 会幂等创建 ./sample-cgroups 下的模拟组
#    （ci/runner-main 与 ci/reclaim-demo），随后启动 API
docker compose up -d --build

# 2. 一键跑演示（OOM 5 场景 + 回收 6 场景：同号重试/409/EAGAIN/取消/换组/慢写入）
docker compose --profile demo run --rm demo

# 3. 手工触发一次回收（先按 examples/requests.http 给构建发 start 通知）
curl -s -X POST http://localhost:8000/api/v1/reclaims \
  -H 'Content-Type: application/json' \
  -d '{"build_id":"build-demo-2002","target_bytes":268435456,"request_id":"req-0001"}'
curl -s http://localhost:8000/api/v1/reclaims/req-0001 | python -m json.tool

# 4. 日常查询
curl -s http://localhost:8000/api/v1/builds | python -m json.tool
curl -s http://localhost:8000/api/v1/builds/<build_id> | python -m json.tool
```

不想用 `init-groups` 时，也可以手工准备模拟组（普通目录，仅用标准库）：

```bash
mkdir -p sample-cgroups
python -m scripts.cgroup_ctl ensure ./sample-cgroups ci/runner-main 0
python -m scripts.cgroup_ctl stat   ./sample-cgroups ci/reclaim-demo
# 模拟内核 EAGAIN / 慢回收写入：
python -m scripts.cgroup_ctl eagain ./sample-cgroups ci/reclaim-demo on
python -m scripts.cgroup_ctl delay  ./sample-cgroups ci/reclaim-demo 2
```

### 接入真实 cgroup v2

编辑 `docker-compose.yml`：把 `CGROUP_ROOT` 改为 `/sys/fs/cgroup`，
把 cgroup 挂载改为**可写**（回收要写 `memory.reclaim`）：
`/sys/fs/cgroup:/sys/fs/cgroup`（或按 agent/sidecar 模式只挂构建父组），
并让运行器直接以真实相对路径（如 `ci.runner/build-xxx` 对应的挂载路径）发通知。
OOM 判定只读控制文件；内存回收需要对目标组 `memory.reclaim` 的写权限。

## 本地裸机运行（无 Docker 时）

```bash
python -m venv --without-pip .venv   # 若发行版缺 ensurepip，先 bootstrap pip
.venv/bin/python -m pip install -r requirements-dev.txt

# 一条命令完成全部场景（自动拉起/重启 uvicorn，使用临时样例目录）
.venv/bin/python -m scripts.demo --spawn-server --port 8011
```

## API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/notifications` | 运行器开工/退出通知 |
| GET  | `/api/v1/builds` | 全部构建结论 |
| GET  | `/api/v1/builds/{build_id}` | 单构建完整证据链（读数+事件+证据文件名） |
| POST | `/api/v1/admin/sample-now` | 立即采样一次（演示/排障） |
| POST | `/api/v1/reclaims` | 按请求号申请回收（`build_id`/`target_bytes`/`request_id`） |
| POST | `/api/v1/builds/{build_id}/reclaim` | 同上，构建号取自路径，请求号可用 `Idempotency-Key` |
| GET  | `/api/v1/reclaims/{request_id}` | 按请求号查回收结果（兼容 `/api/v1/reclaim/{id}` 等别名） |
| GET  | `/api/v1/reclaims` | 回收请求列表 |
| GET  | `/health` | 健康检查 |

通知体：

```json
{
  "build_id": "build-123",
  "lifecycle": "start",
  "cgroup_path": "ci/runner-main",
  "cgroup_id": 10000
}
```

回收请求体：

```json
{
  "build_id": "build-123",
  "target_bytes": 268435456,
  "request_id": "req-uuid-or-operator-ticket"
}
```

## 测试

```bash
.venv/bin/python -m pytest -q
```

覆盖：events 解析、换组身份变化、路径穿越、四种判定结论、重复通知不重置、
运行器谎报 cgroup ID 拒绝、删组保留证据、重启后从 DB 重算结论、HTTP 全链路；

以及内存回收：目标字节数确实写入原组 `memory.reclaim`、同号串行/并发只写一次、
同号改参 409、退出后 `cancelled` 不写、同路径换组 `group_replaced` 不写新组、
dirfd 代际核对、EAGAIN 映射与“未达目标/可能部分回收”提示、慢写入期间退出通知
与 OOM 采样及时完成、重启后 `writing/accepted` 恢复为 `unknown` 且同号不再写、
HTTP 幂等头与重启恢复全链路。共 41 个用例（其中 25 个直接覆盖内存回收）。
