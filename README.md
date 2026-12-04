# Deployment SSA 接管演练（ssa-handover-drill）

旧 GitOps 控制器继续负责发镜像，Deployment 的副本数（`spec.replicas`）要移交给新控制器。
本服务用 FastAPI 对**单个 Deployment** 做 Server-Side Apply（SSA）字段所有权演练：
逐轮推进交接，模拟共管、冲突原子拒绝、强制接管与逾期回滚。

镜像写进 Deployment 后，值班员还要知道 **Pod 何时换完、需要留多少容量**。因此每一轮
在 SSA 推进之后再加一步**滚动更新**：可设 Pod 总量上限与就绪下限，逐轮按生效值推进，
并给出各镜像的 Pod 总数/就绪数、该轮总量峰值、完成轮次或受阻原因。

## 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

### 本地运行

```bash
pip install -r requirements-dev.txt
uvicorn app.main:app --reload        # http://localhost:8000/docs
python -m pytest tests/ -v           # 自测
```

## 实现

```
app/ssa.py      极简 SSA 字段所有权引擎（单 Deployment）
app/drill.py    交接编排：每轮五个 SSA 阶段 + 一步滚动更新
app/rollout.py  Pod 机群模拟：总量上限、就绪下限、两轮就绪、按镜像计数、换完判定
app/main.py     FastAPI 路由与请求模型（全部可在 /docs 操作）
tests/          pytest：引擎语义 + 交接/冲突/逾期三条主线 + 滚动更新 + API 端到端
```

### SSA 引擎语义（app/ssa.py）

- 每个字段记录一组管理方（manager）；**两方声明同值时共管**，值不同即冲突。
- apply 以 manager 的全量 manifest 为单位，**原子**：任一字段与他方管理的值冲突且未
  force，整次 apply 拒绝（旧端一次发布同时声明镜像和副本数时，副本数冲突则镜像也不生效）。
- **force apply 转移冲突字段**的所有权给新管理方。
- manager 的新 manifest 不再包含某字段即放弃管理；字段无人在管时被移除，有效值回落到
  apiserver 默认值（`spec.replicas` 默认为 **1**）——演练层负责防住这种情况。

### 每轮的五个阶段（app/drill.py）

1. **新端 reconcile**：apply 目标副本数（是否 force 由配置决定）。逾期后新端退出交接，不再 apply。
2. **旧端发布**（可选）：一次发布可同时声明镜像和副本数；省略副本数表示沿用旧端当前声明（只发镜像）。
3. **旧端退出副本数管理**：到达“最早退出轮次”后，仅当新端已在管副本数才退出，否则**顺延**——
   保证副本数字段始终有人在管，不会回落到默认值 1。
4. **接管判定**：新端**独管** `spec.replicas` 且**目标值生效**，记接管完成轮次。
5. **逾期处理**：到“最晚接管轮次”仍未完成，则**撤掉新端在交接中取得的共有权**，
   旧端恢复独管，**旧端已生效的发布（镜像、副本数）保留**；每轮结束做不变量检查
   （`spec.replicas` 必须有人在管）。

### 滚动更新（app/rollout.py，每轮第 6 步）

**目标**：本轮 SSA 的**生效镜像与生效副本数**。被原子拒绝的发布不改变生效值，
因此不会成为滚更目标；旧端发布被拒的一轮沿用上一轮的目标。

**规则**：

- 初始副本全部就绪；`max_pods` 必须至少覆盖初始副本数（否则 reset 返回 422）。
- 任意时刻 Pod 总量 ≤ `max_pods`，**启动中的 Pod 也占容量**。
- 新建 Pod 在创建后**两轮**才就绪（第 r 轮创建 → 第 r+2 轮开始就绪），期间可被计数但不算就绪。
- 摘除就绪 Pod 后，就绪数必须仍 ≥ **下限** = `min(min_ready, 目标副本数)`（目标更低时按目标算）。
- 每个 Pod 记录自己的镜像；滚更途中改镜像/副本数时，仍在场的 Pod 按各自镜像计数。
- `rollout_order`：`surge_first` 先启动新版（峰值可高于目标，直到上限）；`scale_down_first`
  先缩减旧版（先腾容量，峰值更低）。
- **换完**才算完成：所有 Pod 都是生效镜像、全部就绪，且总数恰好等于目标副本数。
  目标从生效值变化时（含滚更途中改镜像/副本数），完成轮次清空、重新开始判定。

**每轮记录**：`rollout.by_image`（按镜像的 `{total, ready}`）、`created`/`deleted`/`steps`（
本轮动作及先后顺序）、`round_peak`（该轮总量峰值）、`total_peak`（累计峰值）、
`complete` 与 `completed_round`、未完成时的 `blocked_reason`。初始状态若已满足条件，
`completed_round` 记为 0。

### API（/docs 可视化操作）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| PUT | `/config` | 设置当前/目标副本数、旧端最早退出轮次、最晚接管轮次、能否强制接管、初始镜像、Pod 上限/就绪下限/滚更顺序（重置演练） |
| POST | `/rounds/advance` | 推进一轮；可附带旧端发布 `{"old_release":{"image":"app:v2","replicas":5}}` |
| GET | `/state` | 当前字段值、各字段管理方、双方 manifest、退出/接管/逾期状态、滚更汇总 |
| GET | `/rounds`、`/rounds/{n}` | 各轮字段值、管理方、发版结果、接管轮次、各镜像 Pod 总数/就绪数与峰值 |
| GET | `/takeover` | 接管是否完成、接管轮次、是否逾期 |
| GET | `/rollout` | 滚更汇总：目标、峰值、完成轮次或受阻原因、各轮按镜像统计、最近一轮动作 |
| POST | `/reset` | 按当前配置重置 |

旧端退出副本数管理后，发布中再声明副本数会返回 **409**；`max_pods < current_replicas`、
`min_ready < 0`、非法 `rollout_order` 时 `/config` 返回 **422**。

### 典型演练脚本（curl）

```bash
B=http://localhost:8000
# 1) 设置：当前2 目标5，旧端最早第2轮退出，最晚第6轮接管，不允许强制
curl -X PUT $B/config -H 'Content-Type: application/json' -d \
  '{"current_replicas":2,"target_replicas":5,"old_exit_round":2,"takeover_deadline_round":6,"force_allowed":false}'
# 2) 第1轮：新端申请5，与旧端在管的2冲突被拒
curl -X POST $B/rounds/advance -H 'Content-Type: application/json' -d '{}'
# 3) 第2轮：旧端发布 app:v2 并同值声明副本数5（为共管创造条件）
curl -X POST $B/rounds/advance -H 'Content-Type: application/json' -d \
  '{"old_release":{"image":"app:v2","replicas":5}}'
# 4) 第3轮：新端同值共管 -> 旧端安全退出 -> 新端独管，接管完成
curl -X POST $B/rounds/advance -H 'Content-Type: application/json' -d '{}'
curl $B/takeover
```

滚动更新演练（场景 A，见“实测”）：

```bash
B=http://localhost:8000
curl -X PUT $B/config -H 'Content-Type: application/json' -d \
  '{"current_replicas":3,"target_replicas":3,"old_exit_round":2,"takeover_deadline_round":6,
    "force_allowed":false,"initial_image":"app:v1","max_pods":4,"min_ready":2,
    "rollout_order":"surge_first"}'
curl -X POST $B/rounds/advance -H 'Content-Type: application/json' -d \
  '{"old_release":{"image":"app:v2"}}'                      # 第1轮：峰值 4
for i in 2 3 4 5; do curl -s -X POST $B/rounds/advance \
  -H 'Content-Type: application/json' -d '{}' > /dev/null; done
curl $B/rollout                                             # completed_round=5, total_peak=4
```

## 实测

### pytest（31 passed）

```
tests/test_drill.py::test_engine_shared_ownership_on_same_value PASSED
tests/test_drill.py::test_engine_conflict_rejects_whole_apply_atomically PASSED
tests/test_drill.py::test_engine_force_transfers_conflicting_field PASSED
tests/test_drill.py::test_engine_unmanaged_field_falls_back_to_default PASSED
tests/test_drill.py::test_graceful_handover_via_comanagement PASSED
tests/test_drill.py::test_exit_deferred_until_new_owns_replicas PASSED
tests/test_drill.py::test_force_takeover_then_old_release_conflict_rejected_atomically PASSED
tests/test_drill.py::test_old_release_with_replicas_after_exit_rejected PASSED
tests/test_drill.py::test_timeout_revokes_shared_ownership_and_keeps_old_releases PASSED
tests/test_drill.py::test_timeout_without_shared_ownership_never_falls_back_to_default PASSED
tests/test_drill.py::test_docs_available PASSED
tests/test_drill.py::test_full_graceful_flow_via_api PASSED
tests/test_drill.py::test_api_conflict_and_timeout_flow PASSED
tests/test_drill.py::test_api_release_with_replicas_after_exit_returns_409 PASSED
tests/test_rollout.py::test_max_pods_must_cover_initial_replicas PASSED
tests/test_rollout.py::test_new_pods_ready_after_two_rounds_and_occupy_capacity PASSED
tests/test_rollout.py::test_ready_floor_uses_target_when_target_is_lower PASSED
tests/test_rollout.py::test_removing_ready_pods_never_goes_below_floor PASSED
tests/test_rollout.py::test_by_image_counts_each_pod_by_its_own_image PASSED
tests/test_rollout.py::test_complete_requires_effective_image_ready_and_exact_target PASSED
tests/test_rollout.py::test_orders_are_distinguishable_when_both_actions_fit PASSED
tests/test_rollout.py::test_drill_rollout_target_uses_effective_values_not_rejected_ones PASSED
tests/test_rollout.py::test_drill_blocked_release_keeps_previous_target PASSED
tests/test_rollout.py::test_drill_mid_rollout_new_release_and_replica_change PASSED
tests/test_rollout.py::test_drill_reports_per_round_by_image_and_peak PASSED
tests/test_rollout.py::test_drill_rollout_order_changes_steps PASSED
tests/test_rollout.py::test_drill_blocked_reason_reported PASSED
tests/test_rollout.py::test_drill_ready_delay_exactly_two_rounds PASSED
tests/test_rollout.py::test_api_rollout_endpoint_and_docs PASSED
tests/test_rollout.py::test_api_rollout_rounds_and_completion PASSED
tests/test_rollout.py::test_api_invalid_rollout_config_returns_422 PASSED
======================== 31 passed, 2 warnings in 0.48s =========================
```

### 滚动更新实测：初始 3 个就绪、上限 4、下限 2

**场景 A（要求的核对场景）**：初始 `app:v1` 3 个就绪，`max_pods=4`，`min_ready=2`，
生效副本数 3，第 1 轮旧端发布 `app:v2`（surge_first）：

| 轮 | 目标 | 本轮动作 | 按镜像 总数/就绪 | 总量 | 本轮峰值 | 换完 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | v2×3 | 建 4、5；摘 1 | v1 2/2；v2 2/0 | 4 | **4** | 否 |
| 2 | v2×3 | 无（等就绪） | v1 2/2；v2 2/0 | 4 | 4 | 否 |
| 3 | v2×3 | 摘 2；建 6；摘 3 | v2 3/2 | 3 | 4 | 否 |
| 4 | v2×3 | 无（等就绪） | v2 3/2 | 3 | 3 | 否 |
| 5 | v2×3 | 无 | v2 3/3 | 3 | 3 | **是（第 5 轮）** |

- **总量峰值 4**（上限正好用满，未超限）；**完成轮次 5**；最终 `by_image = {v2: 3/3}`。
- 第 1 轮在 `min_ready=2` 的约束下只能摘 1 个已就绪旧 Pod（3→2）来腾容量；
  第 3 轮旧版已摘到 2 个后，再摘一个会跌破下限，所以先等两个新版 Pod 在第 3 轮就绪才继续。
- `scale_down_first` 在同样参数下峰值也是 4（初始 3、上限 4 时无论顺序都会先占满容量）；
  顺序差异用“目标 2、初始 3、上限 4、下限 1”验证：surge 峰值 4，scale-down 峰值 3。

**场景 B（滚更中续发）**：初始 3、上限 5、下限 2，force 接管；第 1 轮 force 接管，
第 2 轮发 v2，第 4 轮 v2 已换成，第 5 轮再发 v3（v2 的 Pod 仍在场）：

| 轮 | 目标 | 按镜像 总数/就绪 | 本轮峰值 | 换完 |
| --- | --- | --- | --- | --- |
| 1 | v1×3 | v1 3/3 | 3 | 是（0） |
| 2 | v2×3 | v1 2/2；v2 3/0 | 5 | 否 |
| 3 | v2×3 | v1 2/2；v2 3/0 | 5 | 否 |
| 4 | v2×3 | v2 3/3 | 5 | 是（4） |
| 5 | v3×3 | v2 2/2；v3 3/0（**v2 仍在场，按 v2 计数**） | 5 | 否（目标变化，清空完成轮次） |
| 7 | v3×3 | v3 3/3 | 5 | **是（7 轮）** |

**场景 C（发布被拒不成为滚更目标）**：第 1 轮 force 接管（生效 `app:v1`, 副本 5，建 2 个 Pod），
第 2 轮旧端一次发布同时声明 `app:v2` + 副本 3，副本数冲突 → 整次**原子拒绝**：

- 该轮 release `result=rejected`、`conflicts=[spec.replicas]`；生效值仍是 `app:v1`/5。
- 滚更目标仍是 `app:v1`/5（**不是**被拒的 v2/3），该轮 `created=[]`，只等已建的 2 个 Pod 就绪；
- 第 3 轮 5 个 `app:v1` 全部就绪，`complete=true`、`completed_round=3`。

**容量不足与受阻**：目标 5、上限 4、初始 3 时，第 1 轮建满 4 个后无法再建，
`blocked_reason` 明确给出“总量 4 已达上限 4，小于目标副本数 5：容量不足，需提高 max_pods 才能换完”。

### 本地 uvicorn + curl 冒烟（滚动更新部分）

在 8000 端口以 `uvicorn app.main:app` 启动，按场景 A 实际请求：

```
PUT /config  {"current_replicas":3,"target_replicas":3,"max_pods":4,"min_ready":2,...}
  -> initial rollout: complete=true, completed_round=0, by_image={app:v1: 3/3}
POST /rounds/advance {"old_release":{"image":"app:v2"}}
  -> r1 create=4 delete=1 create=5; by_image={v1:2/2, v2:2/0}; total=4 ready=2 peak=4
POST /rounds/advance (×4)
  -> r5 complete=true completed_round=5 total_peak=4 by_image={v2:3/3}
GET /rollout
  -> total_peak=4, completed_round=5, rounds_by_image[0]={v1:2/2, v2:2/0}, ...
```

（同一套请求也经 FastAPI TestClient 固化为 `tests/test_rollout.py` 的 API 用例。）

### 本地 uvicorn + curl 冒烟（三个场景）

**场景一：平滑交接（不允许强制）** —— 当前2/目标5，最早第2轮退出，最晚第6轮接管：

- 第1轮：新端 apply 5 与旧端在管的 2 冲突，整次拒绝；副本数保持 2。
- 第2轮：旧端发布 `app:v2` 并同值声明副本数 5，发布生效；新端尚未在管，旧端退出**顺延**
  （事件：`新端尚未在管副本数，旧端退出顺延；否则 spec.replicas 将无人管理并回落到默认值 1`）。
- 第3轮：新端同值 apply → 共管（`co_managed: ["spec.replicas"]`）→ 旧端安全退出 →
  `takeover-complete`，`takeover_round=3`，`owners: {"spec.replicas": ["new-replicas-controller"]}`。
- 全程副本数 2→5→5，从未回落到 1。

**场景二：强制接管 + 旧端发版冲突** —— 允许强制：

- 第1轮：新端 force apply，`transferred: ["spec.replicas"]`，第1轮即完成接管。
- 第2轮：旧端发布 `app:v2` + 副本数 2 → 副本数与新端管理的 5 冲突，**整次拒绝**，
  镜像保持 `app:v1`；本轮旧端安全退出。
- 第3轮：旧端只发镜像 `app:v2` → 成功；退出后再声明副本数 → **409**。

**场景三：逾期回滚** —— 不允许强制，最晚第4轮接管，旧端第10轮才退出：

- 第3轮进入共管（`owners: [new-replicas-controller, old-gitops]`）。
- 第4轮到最晚轮次仍未独管 → `takeover-timeout`，`revoked_shared_ownership: true`，
  新端共有权被撤、退出交接；旧端恢复独管；`spec` 保持 `{image: app:v2, replicas: 5}`
  （旧端已生效的发布保留）。
- 逾期后旧端照常发版 `app:v3` 成功；`/takeover` 显示 `timed_out: true`、
  `note: 已逾期：接管失败并回滚，旧端恢复独管副本数`。

### Docker 验证说明

本开发沙箱内没有 Docker 且无权限安装（`docker`/`podman` 均不可用），
**`docker compose up` 未实际执行**；已做的替代验证：

- `docker-compose.yml` 通过 YAML 解析与结构检查（服务、构建、端口、健康检查）；
- `Dockerfile` 静态检查（基础镜像、依赖安装、启动命令）；
- 以 `.dockerignore` 过滤后的镜像内容（仅 `app/` + `requirements.txt`）在干净 venv
  中安装**运行时**依赖并以 `uvicorn app.main:app` 启动：`/healthz` 200、`/docs` 200，
  OpenAPI 含 `/config`、`/rounds/advance`、`/rollout` 等 10 条路由；
- 以与容器内相同的方式在本机 8000 端口完成上述冒烟。

## 待补事项

- [ ] 在有 Docker 的环境实际执行 `docker compose up --build` 做一次端到端验证。
- [ ] 状态仅存内存，重启即丢；需要时可加持久化（JSON 快照 / volume）。
- [ ] 仅建模 `spec.image` 与 `spec.replicas` 两个字段；未覆盖嵌套列表按 key 合并
      （如 `containers` 按 name）、更多字段与多 Deployment。
- [ ] 未建模 apiserver 的 dry-run、admission webhook、RBAC；force 仅由配置开关模拟。
- [ ] 旧端发布沿用“上次成功 apply 的声明”，未模拟旧端 git 仓库中声明的持续重试。
- [ ] 单线程逐轮推进，未模拟并发 reconcile 与冲突竞态。
- [ ] 逾期回滚只处理副本数共有权；更复杂的部分回滚策略（如镜像一并回滚）未实现。
- [ ] 未接 CI（建议把 `pytest` 与 `docker compose config` 加入流水线）。
- [ ] Pod 模型简化：没有独立的终止/优雅退出阶段，摘除即时生效；未模拟 PDB、maxUnavailable/maxSurge 百分比、亲和性与调度失败。
- [ ] 就绪固定“创建后两轮”，未模拟 readinessProbe 的失败与重试、镜像拉取失败。
- [ ] 滚更与 SSA 同轮串行；未模拟真实 Deployment 控制器逐 Pod 异步推进与 requeue。
