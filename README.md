# Deployment 接管演练（Flask + SQLite）

模拟**发布流水线**把单个 Kubernetes Deployment 的副本伸缩权交接给**自动扩缩容器**的演练页面，并内置一套
**滚动换镜像（Rolling Update）演练**：流水线标签页里填新镜像、Pod 总量上限与最低就绪数，逐个推进
「建新 Pod / 终止旧 Pod」并手动回报就绪与退出，全程守住容量与就绪两条红线。
两个角色用两个浏览器标签页同时操作，页面每 2 秒轮询共享状态，可直接看到交接结果与操作审计日志。

## 业务规则

| 阶段 | 发布流水线 pipeline | 扩缩容器 autoscaler |
| --- | --- | --- |
| 交接前（管理方=pipeline） | 可发镜像、可改副本数，发布照常 | 只能读取并认领；此时伸缩会被拒绝 |
| 认领期间 | 改副本数 → 认领立即失效（**改回原值也失效，必须重新读取认领**）；只换镜像 → 认领继续有效 | 持有效认领等待交接 |
| 交接 | 凭有效认领确认交接；**保留现有镜像与副本数**，管理方切给扩缩容器 | 交接后成为管理方，独占副本伸缩权 |
| 交接后（管理方=autoscaler） | 只换镜像 → 照常发布；发布单**一旦带副本数，整单退回、镜像保持原样**（HTTP 409） | 唯一可伸缩副本数的角色 |

### 认领有效性的实现：副本代次 `replica_gen`

- 每次成功的副本数写入（流水线发布带 `replicas`，或扩缩容器伸缩）都会令 `replica_gen += 1`，
  与数值是否变化无关——因此「3→4→3」之后旧认领照样失效。
- 只换镜像不推进代次，认领快照 `(replicas, replica_gen)` 仍与当前状态匹配，认领继续有效。
- 认领快照与当前状态同时满足 `replicas 相等` 且 `gen 相等` 才判定为有效。

## 滚动换镜像演练规则

在发布流水线标签页（`/pipeline`）开局，总览页（`/`）只读围观。开局沿用**当前镜像与副本数 R**
（支持 1～20 个副本），R 个旧 Pod 开局全部视为已就绪；填写三项参数：

| 参数 | 含义 | 约束 |
| --- | --- | --- |
| 新镜像 `image` | 滚动完成后要落到 Deployment 的镜像 | 非空，且不能与当前镜像相同 |
| Pod 总量上限 `max_pods` | 任意时刻存活 Pod（含待就绪/终止中）的硬上限 | 整数，必须 ≥ R+1 且 ≥ min_ready+1，否则预算无解拒绝开局 |
| 最低就绪数 `min_ready` | 任意时刻就绪 Pod 的硬底线 | 1 ≤ min_ready ≤ R |

推进与回报规则：

- 每次「推进一步」**只做一件事**：创建一个新 Pod（进入待就绪 pending）或让一个已就绪旧 Pod
  开始终止（terminating）。服务端按红线推导出唯一安全动作，优先建新 Pod；没有安全动作时推进被拒，
  页面横幅明确显示在等哪类回报（新 Pod 就绪 / 旧 Pod 确认退出）。
- 两条红线全程守死：`占用数 ≤ max_pods`、`就绪数 ≥ min_ready`。
  **待就绪与终止中的 Pod 都占名额**；旧 Pod 一开始终止就不计入就绪，**确认退出才腾出名额**。
- 新 Pod 最多建到开局副本数 R 个。
- 回报只能逐个进行：pending 的新 Pod 才能「回报就绪」，terminating 的旧 Pod 才能「确认退出」。
  重复回报、非法状态回报、属于已结束或已重置演练（`run_id` 不匹配）的回报一律 HTTP 409 忽略，不推进当前演练。
- **新版就绪数达到 R 且旧 Pod 全部退出后**，才把 Deployment 镜像更新为新镜像；只写镜像、
  不动副本数与 `replica_gen`，因此扩缩容器的认领不受影响。
- 演练进行期间，普通发布（`/api/pipeline/release`）与伸缩（`/api/scaler/scale`）一律冻结（409）；
  读取认领、确认交接不受影响。演练结束或重置后自动恢复。
- 演练状态（含每个 Pod 的状态）持久化在 SQLite，**服务重启后刷新页面即可继续**。

## 目录结构

```
.
├── docker-compose.yml          # 一键启动（命名卷持久化 SQLite）
├── app/
│   ├── Dockerfile              # python:3.11-slim + gunicorn
│   ├── requirements.txt
│   ├── server.py               # Flask 应用 + 状态机 + SQLite
│   ├── templates/              # 总览页 / 扩缩容器页 / 流水线页 / 滚动演练面板片段
│   └── static/                 # 轮询与交互 JS（含演练面板）、样式
└── tests/
    └── selftest.py             # 端到端自测（仅标准库）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开：
#   http://localhost:8000/          总览（规则 + 全局状态 + 日志 + 重置）
#   http://localhost:8000/scaler    扩缩容器标签页
#   http://localhost:8000/pipeline  发布流水线标签页
```

SQLite 文件位于容器内 `/data/deploy.db`，挂载在命名卷 `drill-data` 上；
`docker compose restart` / 容器重建后，当前镜像、副本数、管理方、代次与日志均保留。

## 不用 Docker 的本地启动

```bash
python3 -m venv .venv
.venv/bin/pip install -r app/requirements.txt
DB_PATH=./deploy.db PORT=8000 .venv/bin/python app/server.py
```

## 建议的双标签页演练路径

1. 分别在两个标签页打开 `/scaler` 与 `/pipeline`。
2. 扩缩容器点「读取副本数并认领」→ 两页均显示认领**有效**。
3. 流水线只换镜像提交 → 认领仍有效；再提交一次带副本数的发布 → 认领变**失效**（可再改回原值观察同样失效）。
4. 扩缩容器重新读取认领 → 流水线点「确认交接」→ 两页管理方均变为扩缩容器，镜像与副本数不变。
5. 流水线提交带副本数的发布单（哪怕同时换镜像）→ 整单 409 退回，镜像保持原样；只换镜像则成功。
6. 扩缩容器伸缩副本数成功；重启服务后刷新两页，状态保持。
7. 在 `/pipeline` 页底部「滚动换镜像演练」填新镜像、`max_pods=4`、`min_ready=3` 开局：
   推进→建新 Pod 到顶后等待就绪回报→就绪后推进→旧 Pod 终止→故意不确认退出，
   观察页面提示「等待终止中的旧 Pod 确认退出」且推进按钮禁用；确认退出后名额腾出、可继续推进，
   直到三个旧 Pod 全部退出，Deployment 镜像才更新。重启服务后演练可接着跑。

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | Deployment 状态 + 当前滚动演练（无则 `rollout: null`）+ 最近 30 条事件 |
| POST | `/api/reset` | 重置演练到初始状态（同时清空滚动演练与 Pod） |
| POST | `/api/scaler/read` | 扩缩容器读取副本数并认领 |
| POST | `/api/scaler/scale` | 扩缩容器伸缩（交接前或滚动演练进行中返回 409） |
| POST | `/api/handover` | 流水线确认交接（无有效认领返回 409） |
| POST | `/api/pipeline/release` | 流水线发布，body：`{"image": "..."}` 和/或 `{"replicas": n}`（滚动演练进行中 409） |
| POST | `/api/rollout/start` | 滚动演练开局，body：`{"image", "max_pods", "min_ready"}`；预算无解 409，参数错误 400 |
| POST | `/api/rollout/step` | 推进一步（建一个新 Pod 或终止一个旧 Pod）；无安全动作时 409 并返回等待原因 |
| POST | `/api/rollout/report` | 逐个回报，body：`{"run_id", "name", "result"}`，result 为 `ready` 或 `exited`；重复/陈旧回报 409 忽略 |

所有退回均为 HTTP 409 且返回 JSON `{"ok": false, "error": "..."}`，参数错误为 400；
被退回的操作也会写入事件日志，便于在页面上复盘。`/api/state` 返回的 `rollout` 视图含
`usage`（占用）、`ready_count`（就绪）、`safe_action`（`create`/`terminate`/`null`）、
`wait_reason` 以及每个 Pod 的 `name/generation/state`，前端据此渲染并禁用按钮。

## 自测

```bash
# 先启动服务，然后：
python3 tests/selftest.py            # 默认 http://127.0.0.1:8000
python3 tests/selftest.py http://127.0.0.1:8011
```

覆盖 143 项断言：初始状态、交接前越权伸缩、认领、改副本（含改回原值）失效、
只换镜像认领保留、无认领交接拒绝、交接保留状态、迟到发布整单退回且镜像不变、
交接后独占伸缩、参数校验、页面可访问性，以及滚动换镜像演练的开局参数与预算无解拒绝、
单步推进与两条红线、逐个回报、重复/陈旧回报忽略、普通发布与伸缩冻结、完成后才更新镜像、
重置清理与重启后续跑。
