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
  db.py          发布 SQLite 模式（environments, releases, instance_tasks, reports, instance_versions, events）
  engine.py      发布编排：批次门控、回滚、幂等键、崩溃恢复、查询
  agent.py       独立服务实例进程（真实切换版本、健康检查、回报、重启读回）
  supervisor.py  实例进程监管（启动/kill/重启、心跳）
  api.py         发布 FastAPI 路由（/release/...）
  harness.py     测试/演示用装配
tests/
  test_demo.py   冲突、撤回重测、同树复用、外部推进、中断恢复、迟到结果、身份校验等
  test_api.py    合并队列 HTTP 层
tests_release/
  test_engine.py 批次门控、失联+不健康回滚、迟到切换拒绝、幂等键、取消、服务/进程重启恢复等
  test_api.py    发布 HTTP 层
examples/
  demo.py          合并队列分场景演示（真实 Git，打印每一步状态）
  release_demo.py  分批发布演示（批次门控 + 失联/不健康恢复）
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

# 全部测试（合并队列 17 + 分批发布 19）
python3 -m pytest -q

# 启动发布 API（与合并队列 API 并列，共用同一 Git 仓库与队列数据库）
RL_REPO=/path/to/repo RL_DB=/path/rl.sqlite3 \
RL_INSTANCES_ROOT=/path/to/instances MQ_DB=/path/to/repo/.mq.sqlite3 \
python3 -m uvicorn release.api:app_factory --factory --port 8769
```

## 设计取舍说明

- 候选是“真实合并提交”：既可 `git show` 审计，又让“测试的是完整树”这件事在对象库里有据可查。
- 池内候选会并行测试，但只有队首能推进；未被复用且重建的候选会被 supersede，其测试进程标记 `retired`，迟到结果只入历史。
- SQLite 只存事实与索引，从不代替 Git；每次调度前都对照真实 ref 做一次对账。
