# CI 构建 OOM 查询 API（cgroup v2）

CI 构建异常退出后，值班员需要确认作业组内是否有进程被 OOM 杀死。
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

## 目录结构

```
app/
  config.py     环境变量配置
  schemas.py    Pydantic 模型与状态常量
  cgroup.py     cgroup v2 读取层（身份识别、events 解析、路径穿越防护）
  database.py   SQLite 持久化（builds/readings/events，读数 append-only）
  service.py    判定核心：通知处理、采样循环、换组隔离、证据留存、结论重算
  main.py       FastAPI 路由与生命周期
scripts/
  cgroup_ctl.py 本地样例组管理（create/set/recreate/remove/stat）
  demo.py       端到端演示脚本（5 个场景，含重启持久化）
tests/          pytest 用例（读取层、判定状态机、HTTP API）
examples/
  requests.http 手工 API 请求样例
docker-compose.yml / Dockerfile
```

## 用 Docker Compose 启动

```bash
# 1. 准备本地样例 cgroup 组（普通目录模拟）
mkdir -p sample-cgroups
python -m scripts.cgroup_ctl create ./sample-cgroups ci/runner-main 0

# 2. 启动 API（数据与证据保存在命名卷 oom-data）
docker compose up -d --build

# 3. 一键跑演示（含换组后查旧构建的场景，跑完即退出）
docker compose --profile demo run --rm demo

# 4. 日常查询
curl -s http://localhost:8000/api/v1/builds | python -m json.tool
curl -s http://localhost:8000/api/v1/builds/<build_id> | python -m json.tool
```

### 接入真实 cgroup v2

编辑 `docker-compose.yml`：把 `CGROUP_ROOT` 改为 `/sys/fs/cgroup`，
放开只读挂载 `/sys/fs/cgroup:/sys/fs/cgroup:ro`，并让运行器直接以
真实相对路径（如 `ci.runner/build-xxx` 对应的挂载路径）发通知。
服务只读控制文件，不需要写 cgroup 的权限。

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

## 测试

```bash
.venv/bin/python -m pytest -q
```

覆盖：events 解析、换组身份变化、路径穿越、四种判定结论、重复通知不重置、
运行器谎报 cgroup ID 拒绝、删组保留证据、重启后从 DB 重算结论、HTTP 全链路。
