# 本地合并队列（Merge Queue）

一个面向小团队的代码托管合并队列：请求进入队列后**按顺序**尝试合入目标分支，每项都必须通过仓库预设的受控测试。全部操作都直接作用于**本地真实 Git 仓库**，不调用任何远端托管平台；提交、树、ref 全部是真实 Git 对象，没有用内存字符串替代。

- Python 3.11 · FastAPI · SQLite · 真实 Git CLI
- API 服务与测试器是**两个独立进程**；测试器只运行仓库预设的测试命令
- 演示与测试均使用临时 Git 仓库，逐步覆盖冲突、撤回重测、同树复用、外部推进、中断恢复

---

## 快速开始

```bash
python3 -m pip install -r requirements.txt

# 1) 用临时仓库跑一遍完整演示（会打印每一步的真实 Git 状态）
python3 examples/demo.py

# 2) 跑测试
python3 -m pytest -q

# 3) 启动 API（对已有仓库）
MQ_REPO=/path/to/repo python3 -m uvicorn merge_queue.api:app_factory --factory --port 8768
```

数据默认写入 `$MQ_REPO/.mq.sqlite3`，运行状态（锁、测试进程日志）写入仓库同级目录，可用 `state_dir` 或 `MQ_STATE_DIR` 指定。**仓库必须提供 `.merge-queue.json`**（见下），否则 API 启动即报错，不会执行未预设的命令。

---

## 核心模型

### 一个请求 = 一个提交

- 入队时解析提交；**merge 提交被拒绝**（它捆绑了多个变更）。
- 同一个提交在队内或已合入时不可重复入队；作者更新内容必须**撤回旧请求、重新入队新提交**。
- 队列从不改写请求提交，测试时每个请求的提交保持不变。

### 候选树 = 与前面仍有效请求逐项合并后的完整树

活跃请求按入队顺序形成一条真实合并提交链：

```
C0 = 目标分支 tip
Ck = merge commit(树 = merge(C(k-1) 的完整树, 请求 k), 父提交 = C(k-1), 请求 k)
```

合并使用 `git read-tree -m -i --aggressive` 的三方合并（以请求自身的父提交为祖先、以累积完整树为 ours），因此**只重放当前请求的补丁**，不会重复叠加前面的补丁。测试针对的是 `Ck` 的**完整树**，而不是单个补丁。

- 每个请求的候选提交都是仓库里**真实存在**的提交，挂在 `refs/merge-queue/candidate/<id>` 下，可随时用 `git show` 检查。
- 如果某个请求与当前累积树**内容冲突**：该请求标记为 `conflict`（阻塞），**跳过它继续评估后项**——后续候选树不包含冲突补丁，它们只在“不含该补丁的完整树”上取得结论。后项不会因为自己曾单独通过就被视为对当前目标有效。

### 测试与结果

- 测试器 `merge_queue/tester.py` 是**独立进程**。它按 `attempt` 的提交在临时目录里物化出精确的树，只执行 `.merge-queue.json` 中预设的 `test_cmd`，并回传**尝试号、被测提交、完整树 ID、退出码**。
- 每次执行都写入 `attempts` 与 `test_results`，带尝试号与树身份。测试器返回的树/尝试号与候选不符时，结果被拒绝且不会批准该候选。
- **相同完整树**允许复用成功结果（键 = 完整树 + 补丁集 + 命令）；**补丁相同而基线不同**会得到不同树，因此不会复用。
- 前项失败/撤回/阻塞或目标被管理员外部推进后，等待中的请求会基于新 tip 重建候选树并重新测试；只有**真实树身份未变**的成功结果才会被保留复用。
- **迟到结果**（候选已被替换、尝试已被 retire）只写入结果/尝试历史，绝不用于批准另一棵树。

### 推进（合入目标分支）

- 只有**队首**候选可以推进，且必须同时满足：`tested_tree == candidate_tree`，并且**当前目标 tip 恰好等于它组装/测试时的父提交**。
- 推进是单个原子 `git update-ref` 事务（分支 CAS + 候选 ref + reflog 一次写入）。CAS 失败说明目标被并发推进，候选作废重建，分支不变。
- 推进前先在数据库写入 `advancing` 意图；**先改 Git，再写数据库**。

### 中断恢复（Git 是事实来源）

- Git 已推进、SQLite 未记录（进程在两步之间崩溃）：重启/下一轮会从真实 ref 发现候选已在目标历史中，**采纳**这次合入，**绝不重复合并**。
- SQLite 记录了“已合入”但 Git 实际没有：该记录被撤回，请求标记 `failed`（`db_git_divergence`），**不会对外报已合入**。
- 撤回一个正在推进的请求：若实际已合入，撤回返回 `merged` 与实际合入 SHA；否则正常撤回。

---

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | 服务信息 |
| POST | `/requests` | 入队 `{"commit": "<oid 或 ref>", "title": "...", "base_branch": "main"}` |
| GET | `/requests/{id}` | 单个请求：状态、候选、测试依据、合入 SHA |
| POST | `/requests/{id}/withdraw` | 撤回；已合入则返回 `merged` |
| GET | `/queue?settle=1` | 全队列快照；`settle=1` 会等到跑完 |
| POST | `/queue/settle` | 等待队列跑完 |
| GET | `/attempts` | 全部测试尝试与结果历史（含迟到结果、retire 标记） |
| GET | `/events` | 审计事件流 |

状态词汇（查询中区分）：

| 状态 | 含义 |
|---|---|
| `waiting-test` / `queued` | 候测（尚未开始测试） |
| `testing` | 正在测试中 |
| `test-passed` | 已通过测试，等待队首/被复用 |
| `conflict` | 内容冲突，阻塞并跳过 |
| `failed` | 测试失败 / 测试器丢失 / 过期 / DB-Git 分歧 |
| `withdrawn` | 已被作者撤回 |
| `merged` | 已合入，附**实际合入提交 SHA** 与**测试依据**（尝试号、树 ID、命令、退出码、retire 状态） |

请求还会包含 `candidate`（候选提交/完整树/组装说明）、`test_evidence`（测试依据）等字段。

---

## 仓库约定 `.merge-queue.json`

```json
{
  "test_cmd": "python3 verify.py",
  "timeout": 30,
  "env": { "PYTHONHASHSEED": "0" }
}
```

- `test_cmd` 是**唯一**会被执行的命令；调用方无法提交任意命令。
- 测试器在隔离环境中运行：最小 `PATH`、临时 `HOME`/`TMPDIR`、`PYTHONNOUSERSITE`、无网络假定、不继承故障注入环境变量。

---

## 目录

```
merge_queue/
  gitops.py      Git CLI 封装（合并/ref 事务/reflog/检出）
  db.py          SQLite 模式（requests, queue_entries, attempts, test_results, events）
  engine.py      队列引擎：候选链、调度、测试、原子推进、恢复、查询
  tester.py      独立测试器进程（受控命令 + 完整树身份回传）
  api.py         FastAPI 应用
  demo_repo.py   临时真实仓库构造器（含预设 test_cmd）
release/                    分批发布（在合并队列之上）
  db.py          发布 SQLite 模式（environments, releases, instance_tasks, reports, instance_versions, instance_traffic, packages, events）
  engine.py      发布编排：批次门控、流量保护（min_serving 容量下限/排空/恢复）、回滚、幂等键、崩溃恢复、查询、统一入口选路
  agent.py       独立服务实例进程（真实切换版本、健康检查、回报、重启读回、drain/resume/recheck 闸门命令）
  bizserver.py   实例进程内嵌的本地业务 HTTP 服务（可控耗时请求 + 原子 admit/drain 闸门）
  supervisor.py  实例进程监管（启动/kill/重启、进程组、心跳）
  api.py         发布 FastAPI 路由（/release/... 管理 API + /release/traffic/... 统一业务入口 + 后台 pump）
  harness.py     测试/演示用装配（真实 HTTP API、流量辅助）
tests/
  test_demo.py   冲突、撤回重测、同树复用、外部推进、中断恢复、迟到结果、身份校验等
  test_api.py    合并队列 HTTP 层
tests_release/
  test_engine.py 批次门控、失联+不健康回滚、迟到切换拒绝、幂等键、取消、服务/进程重启恢复等
  test_api.py    发布 HTTP 层
  test_packages.py 包托管/流式上传下载/包模式发布与回滚
  test_traffic.py 流量保护并发测试：跨边界慢请求、容量下限等待、503、取消后排空回退、重启栅栏
examples/
  demo.py          合并队列分场景演示（真实 Git，打印每一步状态）
  release_demo.py  分批发布演示（批次门控 + 失联/不健康恢复）
  traffic_release_demo.py 流量保护演示（跨排空边界慢请求 + 取消后候选先排空再回退）
```

---

# 分批发布（Rolling Release）

合并队列把代码送进目标分支后，发布人员还要在**少量服务实例上先试跑**，失败时把环境恢复到发布前的版本。`release/` 子系统在合并队列之上实现分批发布，沿用同一技术栈：Python 3.11 · FastAPI · SQLite · 真实 Git CLI；版本切换由**独立本地进程**执行，发布服务本身从不替实例切换版本。

## 核心模型

### 环境与固定版本

- 每个环境有一组**固定实例**和一个**初始稳定版本**（`provision_environment`）。稳定版本只有在一次发布的全部批次通过后才会改变；回滚不会移动它。
- 每个实例是一个长生命周期的独立 OS 进程（`release/agent.py`），其真实版本落在自己目录的 `current.json` 里——由该进程实际写入，进程重启后读回。

### 发布请求的固定要素

发起发布（`POST /release/releases`）必须指定：环境、合入提交、**按顺序覆盖全部实例且互不重叠**的批次、用于重试的请求键。

- **同一环境同时只允许一次发布**：存在 `pending/running` 发布时，新发布被 `release_in_progress` 拒绝。
- **请求键幂等**：相同请求键 + 相同内容（环境/提交/批次的规范化哈希）重试，返回原发布；相同键 + 不同内容被 `request_key_conflict` 拒绝。
- **候选版本校验**：候选必须是本仓库中由合并队列确认已合入（`queue_entries.merge_sha` 命中）的**确切提交**，且发起时仍在目标分支历史中（`git merge-base --is-ancestor`）。否则分别报 `not_queue_merged` / `no_longer_on_target`。
- 发布一旦开始，**候选版本与发布前稳定版本（baseline）都固定下来**，之后不再随环境变化。

### 批次门控

- 每一批都必须等本批**所有实例**确认已切到候选版本、且通过**本次切换之后**的健康检查，才能开启下一批。
- 任一实例报告不健康，立即停止开启新批次并进入回滚；尚未轮到的实例始终留在 baseline。
- 全部批次通过后，候选才成为环境的稳定版本（仅在终态 `succeeded` 时写 `environments.stable_version`）。

### 回滚（失败或取消）

当前批次有实例不健康，或发布尚未完成时被取消：

1. 停止开启新批次；
2. 对**所有已获准切换的实例**恢复到发布前版本，**包括切换请求已发出却未收到回报的实例**——恢复命令拿到严格更大的单调 epoch，实例要么直接回到 baseline（从未应用切换），要么在切换之后再恢复；
3. 只有这些实例**都确认恢复**后，发布才结束（`failed` / `cancelled`）；失联期间该实例持续出现在 `awaiting_restore`，发布保持 `running / rolling-back` 不会提前结束。

### 重复、乱序与崩溃恢复

- 实例进程按每实例单调 **epoch** 拒绝旧命令：epoch 不大于已应用值的命令回 `stale` 且绝不执行。因此实例确认恢复后，迟到的旧切换**不能再把它切回候选版本**。
- 切换与回报可能重复或乱序：回报按 `(token, phase)` 去重；只有 token 命中当前发布的存活任务、且任务处于期望状态时才生效。旧批次/旧发布的回报只入历史，**不能让当前批次过关**。
- 发布服务或实例进程可能在版本切换生效后、回报前退出：
  - 实例重启时从 `current.json` 读回真实版本，并对丢失回报的已应用命令**补发**确认；
  - 发布服务重启后从 SQLite 重新驱动未完成的发布/回滚，并重新收取邮箱里的全部回报；任务已落库而命令文件缺失时会补写命令。
- 数据库只存事实与意图，实例真实版本以实例自己的状态文件为准。

## 发布 API（前缀 `/release`）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/release/health` | 服务信息 |
| POST | `/release/environments` | 建环境：`{name, instances[], stable_version}` |
| GET | `/release/environments` | 环境列表（含当前活跃发布 id） |
| GET | `/release/environments/{name}` | 单个环境 |
| GET | `/release/environments/{name}/instances` | 各实例**最近确认版本**、观测版本、可达性 |
| POST | `/release/releases` | 发起发布 `{environment, commit, batches[][], request_key}` |
| GET | `/release/releases?environment=` | 发布列表 |
| GET | `/release/releases/{id}` | 发布结果、各批次/实例状态、等待项 |
| POST | `/release/releases/{id}/cancel` | 取消（未完成则触发回滚） |

发布详情中的可观测字段：

- `state`：`pending|running|succeeded|failed|cancelled`；`phase`：`starting|batch-N|rolling-back`
- `awaiting_switch` / `awaiting_health_check` / `awaiting_restore`：仍在等哪些实例完成切换、检查或恢复（仅统计当前批次/存活回滚任务）
- `batch_status`：逐实例状态（回滚期间显示 `restore:pending|restored`）
- `candidate` / `baseline`：固定下来的候选与发布前版本

## 本地运行

```bash
python3 -m pip install -r requirements.txt

# 分批发布端到端演示（真实 Git + 真实实例进程，打印每一步）
python3 examples/release_demo.py

# 带流量保护的发布演示（统一 HTTP 入口 + 跨排空边界慢请求 + 取消回退）
python3 examples/traffic_release_demo.py

# 全部测试（合并队列 + 分批发布 + 流量保护并发测试）
python3 -m pytest -q

# 只跑流量保护并发测试
python3 -m pytest tests_release/test_traffic.py -q

# 启动发布 API（与合并队列 API 并列，共用同一 Git 仓库与队列数据库）
RL_REPO=/path/to/repo RL_DB=/path/rl.sqlite3 \
RL_INSTANCES_ROOT=/path/to/instances MQ_DB=/path/to/repo/.mq.sqlite3 \
python3 -m uvicorn release.api:app_factory --factory --port 8769
```

## 带流量保护的发布（Traffic-Protected Release）

在普通分批发布之上，`release/` 还提供**带最低接流量实例数（`min_serving`）的流量保护发布**，并新增一个统一 HTTP 入口，让业务请求真正落到独立的实例进程上处理。未设置 `min_serving` 的环境行为与上面的原流程完全一致。

### 数据面：统一入口 + 独立实例业务进程

- 每个实例进程（`release/agent.py`，仍由 `release/supervisor.py` 监管）除邮箱循环外，还在本机回环端口运行一个**纯标准库的多线程业务 HTTP 服务**（`release/bizserver.py`）：
  - `GET /biz?delay=<秒>&request_id=<id>&instance=<id>` 是可控耗时的本地业务请求；响应体直接给出处理它的 `instance`、请求被受理时锁定的 `version`（以及 `pid`、`boot_id`、耗时、请求 id）。
  - `GET /__traffic` 返回该实例闸门状态（`gate=open|closed`）、在途请求数与累计受理/拒绝计数；`GET /__requests` 与 `<instance>/requests/<request_id>.json` 留存每个请求的起止事实。
  - 闸门 `TrafficGate` 的 `admit()` 与 `close()` 共用同一把条件锁：受理与停接并发时，一个请求要么被计入在途（闸门开），要么收到 `503 gate_closed` 且**从未进入业务处理**——每个请求只落在边界一边。业务处理器在受理瞬间捕获版本，之后即使切换发生，慢请求仍在原版本上跑完。
- 发布服务新增统一入口 `GET /release/traffic/{environment}/biz`（查询参数原样转发，`instance=<id>` 可钉选实例，主要用于演示/测试）：
  - 引擎依据**持久化的 `instance_traffic` 状态 + 新鲜心跳里的闸门观测 + `biz-endpoint.json`** 选择当前确实能接新请求的实例（优先在途最少、轮询平局），再用 httpx 反代到该实例的 `/biz`；响应附加 `gateway` 路由元数据。
  - 仅当实例在受理竞态中明确回 `503 gate_closed`（说明请求未被处理）时才换下一候选；连接失败/进程退出/5xx **不自动转交**（实例进程退出时允许它正在处理的请求失败，符合要求）。
  - 没有任何可接流量实例时返回 `503 no_serving_instance`（钉选实例不可用时为 `503 pinned_instance_not_serving`），`detail.traffic.waiting` 说明正在等什么。
  - 未启用流量保护的环境调用该入口返回 `409 traffic_protection_disabled`，原 `/release/...` 管理入口与原批次驱动不变。
- API 进程的 lifespan 启动一个后台 pump 线程（`RL_PUMP_INTERVAL`，默认 0.05s），即使没有客户端轮询，发布也会持续推进、排空、切换与回退；请求触发的 pump 与它共用引擎锁和重入保护。

### 容量下限与排空顺序

- 建环境时可带 `min_serving`（`POST /release/environments`），或随时 `PUT /release/environments/{name}/traffic-policy` 设置/清除（`{"min_serving": 3}` / `{"min_serving": null}`）。发起发布时该值**快照进 releases 行**，在途发布不受后续改策略影响。校验 `1 <= min_serving <= 实例数`。
- 受保护发布为每个实例走一条幂等流水线：`serving → drain → drained → switch(+本次健康检查) → resume → serving(候选)`。
  1. **切换前先停接新请求**：引擎创建 `drain` 命令（带当前进程 `boot_id` 栅栏）；agent 原子关闭闸门并等待所有已受理请求结束（排空期间持续写心跳），然后回 `drained`。
  2. 容量检查以“持久化流量行状态 + 新鲜闸门观测”为台账：发出 drain 的同一 pump 内立即把该实例记为 `draining`，因此同一批里连续放行两个 drain 也不会重复使用同一份余量。`当前可服务数 - 1 < min_serving` 时**不发命令、原地等待**，查询的 `waiting` 给出 `capacity_headroom`（`min_serving/serving_now/would_leave/message`）以及各实例 `instance_busy` 原因。
  3. 只有 drain 完成才发 `switch`；候选装好且**本次切换后的健康检查通过**（task `healthy`）后才发 `resume`；agent 打开闸门并回 `resumed`，引擎才把流量行置回 `serving` 并记录开放闸门的 `gate_boot_id`。
- **同一批可以分次腾出实例**：驱动每轮只推进当前批次的成员，容量不足的成员留在 `serving` 等待，已有实例走完“切换+健康+恢复接流量”后余量回来再放行下一个；**下一批仍须等整批全部 healthy+resumed**（与原批次门控一致）。
- 实例失联（心跳超时/进程被杀）不计入可服务数；若因此没有余量就等待，恢复后继续。

### 失败、取消与回退

- 候选切换出现 `unhealthy/failed`、重启后复检 `recheck` 不健康，或发布被取消：立即把 release 置 `traffic_phase=rollback`，停止一切新的候选切换。
- 回退对**所有实际收到过命令的实例**执行同一条 `drain → restore(基线) → 恢复后健康检查 → resume` 流水线，并遵守同一个 `min_serving` 下限：
  - 已经暂停接流量的实例（处于 draining/drained/switching 等）直接 restore，**不额外占用一份容量**；
  - 已在候选上接流量的实例（含 resume 已发但回报未收的竞态）先 drain；
  - restore 后 agent 也会跑一次针对基线的健康检查（`health` 报告），只有 `healthy` 后才发新的 resume；基线健康失败会按冷却重发 restore，绝不在不健康时重新接流量。
  - 发布在所有受影响实例都回到 `serving`（基线生效+健康通过+新 resume 确认）后才以 `failed/cancelled` 结束；稳定版本始终不移动。
- 取消后“已经接过候选流量”的实例：其在途慢请求在候选版本上跨过回退排空边界并返回候选版本，之后才排空、回退。

### 重启与栅栏

- 流量状态（`instance_traffic`）、任务、报告、命令文件全部持久化；发布服务重启后从 SQLite + 邮箱重新驱动，未完成的 drain（任务仍 `pending`、流量行 `draining`）不会被当成结束。
- 每个实例进程启动生成新的 `boot_id`；业务闸门**进程启动时一律关闭**，只有 pristine 引导（从未应用过版本命令的新环境）首次启动会自行打开。`drain/resume` 命令携带引擎观测到的 `boot_id`，重启后的进程拒绝发给旧 boot 的闸门命令（回 `stale`），引擎据此补发带新栅栏的命令。
- 已 `serving` 的实例若心跳里的 `boot_id` 与 `gate_boot_id` 不一致（进程重启过），引擎自动发起 `recheck` 健康命令，通过后再发**新的** fenced `resume`；旧的健康结果/接流量确认/切换指令都不能让重启后尚未就绪的实例重新接流量。失联实例不出现在候选列表，查询中明确区分 `serving / draining / rechecking / switching / resuming / rollback_draining / restoring / restore_resuming / blocked / starting / unavailable`。

### 流量保护 API

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/release/environments` | 建环境，可选 `min_serving` |
| `PUT` | `/release/environments/{name}/traffic-policy` | 设置/更改/清除 `min_serving` |
| `GET` | `/release/traffic/{name}` | 容量策略、`serving_count/headroom/can_drain_one`、逐实例流量状态与 `waiting` 解释 |
| `GET` | `/release/traffic/{name}/biz` | **统一业务入口**：反代到可服务实例的 `/biz`，响应确认实例与版本；无可用实例返回 503 |

### 复跑演示与并发测试

```bash
# 端到端演示：慢请求跨过停接边界仍在原版本完成；
# 取消后已接过候选流量的实例先排空（慢请求在候选上完成）再回退。
python3 examples/traffic_release_demo.py

# 新增的本地并发/恢复测试（真实进程 + 真实 loopback HTTP）
python3 -m pytest tests_release/test_traffic.py -q

# 全量测试
python3 -m pytest -q
```

`tests_release/test_traffic.py`（12 个测试）覆盖：闸门 admit/close 线性化压力、慢请求跨前向排空边界返回基线并核对完成时间早于切换任务、容量下限因失联实例等待并在恢复后放行、全部实例失联时统一入口 503、实例处理请求时进程退出返回 502 且不转交另一实例、排空闸门并发突发全部 `gate_closed`、取消后候选排空+回退+排序证据（重复复跑稳定）、候选不健康时同样排空回退到基线、发布服务在 drain 中途重启不把未完成排空当结束、实例+服务重启后 recheck→fenced resume 才恢复流量、无活跃发布时的稳态重启恢复、未启用策略时入口 409 且原发布流程照旧。

## 设计取舍说明

- 候选是“真实合并提交”：既可 `git show` 审计，又让“测试的是完整树”这件事在对象库里有据可查。
- 池内候选会并行测试，但只有队首能推进；未被复用且重建的候选会被 supersede，其测试进程标记 `retired`，迟到结果只入历史。
- SQLite 只存事实与索引，从不代替 Git；每次调度前都对照真实 ref 做一次对账。
