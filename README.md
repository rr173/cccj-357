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
tests/
  test_demo.py   冲突、撤回重测、同树复用、外部推进、中断恢复、迟到结果、身份校验等
  test_api.py    HTTP 层
examples/
  demo.py        分场景演示（真实 Git，打印每一步状态）
```

## 设计取舍说明

- 候选是“真实合并提交”：既可 `git show` 审计，又让“测试的是完整树”这件事在对象库里有据可查。
- 池内候选会并行测试，但只有队首能推进；未被复用且重建的候选会被 supersede，其测试进程标记 `retired`，迟到结果只入历史。
- SQLite 只存事实与索引，从不代替 Git；每次调度前都对照真实 ref 做一次对账。
