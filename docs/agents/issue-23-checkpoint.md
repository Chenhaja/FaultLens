# Issue #23 历史 checkpoint / implementation audit

**重要：本文件只保留历史票据验收、部署和操作审计。新 ticket 的进度真源是实际 Git history/status 与 GitHub issue state/body/dependencies；不得把本文件当作当前实施票、canonical HEAD、active ticket worktree 身份或继续执行门禁。Ticket worktree 可有独立局部执行记录；主流程在票据集成及验收后，可更新本档案。**
## 身份
- GitHub repository：`Chenhaja/FaultLens`；本地没有配置 Git remote，`gh` 命令始终传 `--repo Chenhaja/FaultLens`。
- 父规格：#18；#24 Prometheus、#25 Loki 已 CLOSED。当前按 GitHub blocker 正文核实可并行票为 #26 Tempo、#27 补充/等待、#28 取消竞态、#29 崩溃恢复、#31 上下文续接、#32 历史引用。其他依赖链仍按各 issue Blocked by 栏计算。
- Integration branch：`integration/first-release`。
- 最近核验 canonical root `D:/Repo/FaultLens`、branch `integration/first-release`、HEAD `72bf961baba3809bd7899d39ffe5f5b703bedc26`。恢复时始终读取实际 Git tip/status；已有用户未提交研究/部署/原型改动需保留。
- 预期 canonical checkout：`D:/Repo/FaultLens`。通过 `git rev-parse --show-toplevel` 核对；不要把任意 `.claude/worktrees/agent-*` 当作 canonical。
- #19–#23 基线已由用户授权提交；其余 research、deploy、prototype 及工作辅助文件仍保持未提交/未跟踪，不纳入 #24 ticket worktree。不得 reset、clean、批量覆盖或删除。
## 并行实施恢复规则（2026-12-10）

- 用户提出每个 subagent 可保留局部执行日志，票据实现并行本身允许，只有真实代码冲突才需要协调。现将既有恢复规则澄清：ticket implementer 必须从 canonical 绝对路径读取 tracker/checkpoint、核验 canonical identity，并核对自己的 worktree HEAD 基于当前 integration tip；worktree path/branch 不同、clone checkpoint 陈旧不构成冲突。
- Worktree 内的临时记录、测试输出用于执行调试；必须标明 branch/base HEAD、命令和结果，清楚区分替身/真实依赖及 ticket-tree/canonical 结果。它们不是第二个进度真源，不要求 agent 修改 canonical checkpoint。
- 阻塞只在 canonical GitHub issue state/body 与 canonical checkpoint 确实冲突、核心 issue 不可读、或 ticket branch 未基于 integration tip 且无法安全同步时触发。Dependency API 单独 404 不等于无权限；前置 issue CLOSED 即满足正文 blocker。
- 当前 ready frontier #26/#27/#28/#29/#31/#32 已按各 issue 正文 blockers 与前置 CLOSED 状态确认。#30 仍等待 #27/#28/#29；#33 等待 #32；#34 等待 #27/#28；#35 等待 #34；#36 等待后续验收票。每位实现者从 canonical integration tip 派生独立 ticket worktree；其局部执行记录不替代本 checkpoint。

- 历史真实 smoke 首次尝试（已 supersede）：旧模型响应在 `invalid_model_response` 被拒；原响应未留存，不能断言字段根因。离线协议兼容补丁及后续有效 CNB 调查结果见后续验收记录。该次真实请求已计入后续模型调用次数。
**状态：#24/#25 已完成并关闭；父规格 #18 仍 OPEN。当前 ready frontier（按 GitHub issue blockers 和状态核验）为 #26/#27/#28/#29/#31/#32。#30 等待 #27/#28/#29，#33 等待 #32，#34 等待 #27/#28，#35 等待 #34，#36 等待 #20/#25/#26/#30/#31/#33/#35。**
- 当前最近验证的 canonical root/branch/HEAD 见“身份”节；不要用本节下方的历史记录推断当前 tip。
- #19–#23 产品基线为 `ce66442880a1e026e7ebec98e632491495b39386`。#24 代码合并链：`1c3f8c2`、`6bbf2bf`、`7b31ff3`/`6fb23d1`、`d6771ed`；canonical #24 最终验收见下文。
- #24/#25 已 CLOSED；#26/#27/#28/#29/#31/#32 已满足正文所列 blockers，为当前 ready frontier。#30 等待 #27/#28/#29；#33 等待 #32；#34 等待 #27/#28；#35 等待 #34；#36 等待 #20/#25/#26/#30/#31/#33/#35。#18 仍 OPEN。
- 对依赖的规则：`blocked_by` 关系说明依赖边；前置 issue 已 CLOSED 即满足该依赖，即使 GitHub 残留 edge/summary 暂未更新也不应将其视为未满足。发现 body/edge 与状态不一致时核验 issue state 和 dependency API，清理 stale edge 并同步 body，不因此阻塞合法前沿票。#24 的历史 stale #23 edge 已按授权删除；#25 当前 dependency endpoint 为空，正文已改为 None。
- Ticket实现流程纠偏：isolated ticket worktree root/branch与canonical不同是预期，不应要求身份相同。所有进度必须读取 canonical 绝对路径；ticket clone的checkpoint副本可能陈旧，不能作为当前进度真源。只校验 ticket HEAD基于 canonical 当前tip，必要时同步 tip。此前 #26/#27/#28/#29/#31/#32 多个agent仅因陈旧副本/错判checkout身份停止，未改产品代码。GitHub `issue view` 可读，而dependency API 404是该endpoint请求失败，不代表账号权限；按正文 `Blocked by` 及前置issue状态判定closed依赖已满足。
恢复时逐条检查当前代码，不能默认已经修复：
1. 调查工具 `call_id` 曾可能被当作全局 `request_id`；它们作用域不同，UUID 工具调用 ID 可在不同轮/会话复用。确认 source/main 的最新处理和跨会话唯一身份测试。
2. 调查 Worker 在数据库完成事务异常后的失败收敛曾有疑问。确认异常是否有堆栈日志、可见状态，且不会永久 `running`。
3. schema 5 的复合 FK 与不可变触发器用于确保 source message/turn/conversation/handed-off turn 归属一致。确认主迁移已整合且有真实 PG 负例测试。
4. 报告章节完整性须要求 Agent 提交有效 alternatives、gaps、recommendations、risks；不得由代码生成补充内容。`evidence` 在当前无观测 slice 下允许空。
5. 只允许已授权的 `create_investigation` / `submit_report` 路径；参数必须完整且拒绝额外字段。报告修正最多一次，不增加观测。
## 明确的产品边界
- 调查队列 worker 崩溃恢复没有被本票验收或实现；这是后续 #29 范围。普通会话 #22 恢复不能代表调查任务可恢复，不得宣称支持。
- 当前没有接入观测/遥测材料工具（后续 #24 范围）。报告是 Agent 基于用户/会话输入生成的有限 slice，不等于执行了现场取证。
- 真实 DeepSeek 调查决策、工具协议兼容与诊断质量尚未验证。V4.1 是 tokenizer/serializer 的本地 token 估算，不是供应商 usage 或硬上界。
## 下一步

- 当前 ready frontier #26/#27/#28/#29/#31/#32 已重新通过新 worktree启动；先前因 clone 内 checkpoint 快照陈旧而停止的尝试均未修改产品代码。ticket worktree branch/root不同于canonical是预期；实施者应读canonical绝对 tracker/checkpoint，仅比较base ancestry/合入tip，不因工作树身份路径不同而停。
- 按票测试与实现→review→本地commit→合并integration；共享 Worker/API/调查模块有竞争，因此一票一票序列化集成并先看所有票实际 diff，解决代码冲突而不丢改动。DB测试不得并发运行，真实模型调用禁用，Tempo/Loki fixture和HTTP模型替身。
- 每个里程碑后更新本唯一checkpoint，以 canonical commands/interpreter/stub-vs-live依赖记录结果；按用户授权验收完成后评论/关闭 issue。不开PR、不push。
- 处理所有剩余 ready 票后按用户需求做全量 canonical suite和 code review，再遵从父规格 #18 与 GitHub graph继续。保留全部工作树与用户未提交文件。

1. 继续 #25 Loki 工具/证据实现；从已保留草稿 worktree `D:/Repo/FaultLens/.claude/worktrees/agent-adda2850` 选择性继承 Loki adapter/config/migration/tool/UI/test 变更，不整文件覆盖、不清理旧 worktree。
2. #25 ticket 实现完成后先 merge current integration tip，再于 canonical `D:/Repo/FaultLens` 跑完整 backend、browser、mypy、pip、frontend build 和 wheel/migration 验收；记录真实 PostgreSQL/API/Worker 与 Loki/model substitute 边界。
3. 全部验收通过后更新本 checkpoint/README，发布已授权 GitHub 评论并关闭 #25；任一缺口保留 OPEN 并明确记录。#26/#27/#28/#29/#30/#31/#32/#33/#34/#35/#36 继续按 GitHub dependency graph 推进，不抢未解除阻塞票。
## GitHub 同步状态
- #19 已关闭，评论状态/产品验收见此前记录；#20/#21/#22 已关闭并分别发布验收评论。
- #23 已在 2026-12-07 发布 canonical 验收评论 https://github.com/Chenhaja/FaultLens/issues/23#issuecomment-7484768370，并通过 REST PATCH 关闭；`gh issue view` 复核 CLOSED，关闭时间 2026-12-07 14:15:16Z。
- #24 已按用户授权发布验收评论 https://github.com/Chenhaja/FaultLens/issues/24#issuecomment-7515721036 并通过 REST PATCH 关闭；`gh issue view` 复核 `CLOSED`，关闭时间 2026-12-08 11:39:25Z。#25/#26/#27/#31/#32 因 #24 关闭进入候选前沿；#18 仍 OPEN，#36 仍受后续票据阻塞。
- 本会话授权范围：逐票验收后发布评论及关闭对应 subissue；未授权创建 PR、push。提交仅有用户后来明确授权的 #19–#23 产品基线 commit `ce66442`。
## 验收记录
- canonical 主工作区 #23 验收：**尚无可确认结果**。
- 隔离 source 记录：171 pytest / 35 browser / 22 HTTP model stubs / 0 paid calls（见“当前进度”；新会话如继续使用这些数字，需先确认对应 source 工作树仍是同一快照）。
- 最后更新：2026-12-07。每次阶段推进后追加精确命令与来源，不只更新摘要数字。
## 2026-12-07 会话恢复核验
- canonical 复核：`git rev-parse --show-toplevel`=`D:/Repo/FaultLens`；branch=`integration/first-release`；HEAD=`ebfbc753959bb540167cfe8e235c6bc4a957b3cb`；大量既有未提交改动仍在，未覆盖、提交或清理。
- GitHub 只读复核：通过 `gh issue view 18/19/23 --repo Chenhaja/FaultLens`；#18 OPEN，#19 OPEN（无前置票），#23 OPEN 且 `Blocked by #19`。GitHub 写操作仍未授权，未修改任何 issue。
- #19 本地验收尚未执行：指定解释器 `D:/app/Anaconda3/envs/faultlens/python.exe -s`，Python 3.12.16，`PYTHONNOUSERSITE=1`；安全前置探查确认测试 DSN 库名 `faultlens_test`，但 `FAULTLENS_TEST_TOKENIZER_PATH` 未设置且默认 `.local/deepseek-v41` 不存在。当前仅找到 `.local/deepseek-v4/tokenizer.json`，不将 V4 工件替代 V4.1；未运行 pytest、未连接数据库、未启动 API/Worker、未调用模型（付费调用 0）。
- #19 本地实现验收进展：在获用户授权后，复用已存在于 agent worktree 的 V4.1 官方 JSON（revision `314113f8a7dadb388215396ba5fbee2c610a04d6`，SHA256 `c90dfa01249db1be4245780a052ede752e1361c612ac6d08e2bdada7d599476b`，6,367,257 bytes），通过 `python -s -m faultlens.prepare_tokenizer --source D:/Repo/FaultLens/.claude/worktrees/agent-ac7443dd/.local/deepseek-v41 --destination D:/Repo/FaultLens/.local/deepseek-v41` 显式校验并准备；数据在忽略目录，不进入 Git。原 V4 工件未使用。
- 首次 canonical 全套 pytest 实测 `89 failed, 73 passed`：迁移已到 schema 5 但 `db.create_pool()` 仍要求 4，且 Worker / supervisor / 恢复测试仍按旧二元组解包 `create_queue()`。依据已失败的真实 API/Worker 集成用例修复门禁为 schema 5，并同步三元组调用点；未改写整文件。
- 修复后 `PYTHONNOUSERSITE=1 FAULTLENS_TEST_TOKENIZER_PATH=D:/Repo/FaultLens/.local/deepseek-v41 D:/app/Anaconda3/envs/faultlens/python.exe -s -m pytest -q`：**162 passed in 727.69s**。实际 PostgreSQL 测试库 `faultlens_test`、隔离 schema、真实 API/Worker 进程；模型依赖为本地 HTTP 替身，未调用付费 API。独立 #19 主路径 `tests/test_conversation_http.py::test_worker_answer_context_and_refresh`：1 passed in 7.47s。
- 同一 Conda 环境：`mypy src/faultlens` 16 个源文件通过；`pip check` 无冲突。`npm --prefix frontend run typecheck` 与 `npm --prefix frontend run build` 均通过。`python -s frontend/tests/run_browser.py`：34 次浏览器执行通过，20 次本地模型 HTTP 替身调用，付费模型调用 **0**。
- #19 已关闭：首次 GraphQL close 遇 EOF，后经 REST PATCH 成功，`gh issue view` 复核 CLOSED；URL：https://github.com/Chenhaja/FaultLens/issues/19。
- #20/#21/#22 均已发布验收证据评论并通过 REST PATCH 关闭，`gh issue view` 复核 CLOSED。评论链接分别为：https://github.com/Chenhaja/FaultLens/issues/20#issuecomment-7480479994、https://github.com/Chenhaja/FaultLens/issues/21#issuecomment-7480485211、https://github.com/Chenhaja/FaultLens/issues/22#issuecomment-7480491095。#22 首次 PATCH 遇 EOF，状态复核仍 OPEN 后再次 PATCH 成功。
- 初始恢复时记录的远端状态（#19 OPEN、#23 被阻塞）已由后续核验更新：#19–#22 均 CLOSED；#23 阻塞已解除，当前仍 OPEN。上述关闭只代表各票验收，不代表父规格 #18 完成。
## 2026-12-07 #23 canonical 集成与验收
- canonical 复核（2026-12-08）：root `D:/Repo/FaultLens`，branch `integration/first-release`，HEAD `ce66442880a1e026e7ebec98e632491495b39386`。#19–#23 基线已提交；研究文档、`deploy/`、`prototype/`、临时工具和 `.claude/` 仍留在原工作区未提交/未跟踪，后续 ticket worktree 不携带这些差异，禁止清理或覆盖。
- GitHub 只读复核：#18 OPEN；#23 CLOSED；#24 OPEN，前置 #23 CLOSED。#24 为当前唯一无阻塞实施票。
- 复用已校验 V4.1 tokenizer：revision `314113f8a7dadb388215396ba5fbee2c610a04d6`、SHA256 `c90dfa01249db1be4245780a052ede752e1361c612ac6d08e2bdada7d599476b`；目标 `.local/deepseek-v41` 为忽略目录。保持本地估算保护，不宣称供应商实际 usage 或硬上界。
- 修复 schema 5 连接池版本门禁及 queue 三返回值调用；实现流式 tool call 拼装、受控调查交接和报告 worker、历史报告关联、独立调查幂等 API/UI、报告单次 Agent 修正/失败收敛、调查报告导航和独立调查可选快捷入口。`call_id` 不再复用全局 `request_id`；历史旧工具调用按当前完整上下文计量但不重新暴露旧工具 schema；调查失败草稿在一次修正前持久保存。
- 最终后端命令 `PYTHONNOUSERSITE=1 FAULTLENS_TEST_TOKENIZER_PATH=D:/Repo/FaultLens/.local/deepseek-v41 D:/app/Anaconda3/envs/faultlens/python.exe -s -m pytest -q`：**169 passed, 1 warning, 607.51s**。使用真实 `faultlens_test` PostgreSQL、API 与原生 Worker，模型端为本地 HTTP 替身，付费模型调用 0。
- 浏览器命令 `PYTHONNOUSERSITE=1 FAULTLENS_TEST_TOKENIZER_PATH=D:/Repo/FaultLens/.local/deepseek-v41 D:/app/Anaconda3/envs/faultlens/python.exe -s frontend/tests/run_browser.py`：**36 场景执行通过，23 次 HTTP 模型替身调用，0 次付费调用**；覆盖直接独立调查及会话自然语言交接并查看报告。
- 同一 Conda 环境：mypy 16 个源文件通过；`pip check` 无冲突；前端 typecheck/build 通过；`git diff --check` 无空白错误（仅提示 CRLF 转换）。最终 wheel `.scratch/issue23-final-wheel/faultlens-0.1.0-py3-none-any.whl` 已核对迁移 001–005 各一份且与源码逐字节相同。
- review：Standards 发现一次报告修正前草稿仅在内存中；已在 correction attempt 前保存草稿。Spec 发现独立调查 API 缺少 UI 创建入口；已加入非必选快捷入口，普通会话自然语言自动路由仍可用。对“元数据校验”意见：报告精确字段集、确定度/终态映射和材料引用检查已覆盖当前无观测 slice；证据集合为空，任何非空引用 fail-fast；未宣称存在现场材料。
- 意外临时产物记录：为检查 wheel 误将 `.scratch/review22-wheel/faultlens-0.1.0-py3-none-any.whl` 作为输出目录构建，覆盖了原 38,921-byte 临时 wheel；现有目录内容已变为 #23 wheel。未覆盖源码或业务数据。最终 #23 wheel 放在新的 `.scratch/issue23-final-wheel/`。此前 wheel 无副本可恢复，本 checkpoint 明确记录此事。
- 父规格任务图同步：通过 `gh api repos/Chenhaja/FaultLens/issues?state=all&per_page=100` 读到 #19–#23 已 CLOSED；#24–#36 OPEN；#24「Prometheus 指标调查与证据回查」`Blocked by #23` 已解除，是当前唯一无阻塞的实施票。#25/#27/#31/#32 依赖 #24；#28/#29 还依赖已关闭的 #21/#22 及 #24；其余继续按各票依赖链推进。#18 和设计地图 #2 仍 OPEN。
- #24 远端依赖同步：implementer 只读发现 #24 `dependencies/blocked_by` 仍含已关闭 #23，故先暂停。经用户明确授权后，REST DELETE `repos/Chenhaja/FaultLens/issues/24/dependencies/blocked_by/6805698481` 成功，依赖摘要复核 `blocked_by=0`；随后 PATCH issue body 移除陈旧 blocker 文本并改为 `None — issue #23 is complete`，`gh issue view` 复核 #24 OPEN、文本一致。错误地先用 issue number `23` 而非数据库 issue ID 请求返回 404，未产生副作用；后续以正确 ID 成功。
- #24 首次 implementer worktree `D:/Repo/FaultLens/.claude/worktrees/agent-ad9a4e4d` 只读发现 issue body 仍有 stale blocker 后暂停，未改代码；第二次 `D:/Repo/FaultLens/.claude/worktrees/agent-a683d1f0` 也未改代码，因 ticket worktree 中 checkpoint 是 HEAD 旧版本、仍显示 #23 active，且读取 ADR 时遇到异常而暂停；其 `.claude/settings.local.json` 保持未动。
- 用户已确认测试 seam：测试内 Prometheus HTTP API 替身使用标准 API 响应 fixture；不安装/依赖本地 Prometheus，测试仍走真实 PG/API/Worker；真实 CNB/Prometheus smoke 留到 #36/有环境时执行；其他中间件各按自己的 API 合同使用小型 fixture，不建设通用 fake service。
- 当前 #24 continuation 因实现代理上游账户额度不足中断：API 返回 403 `insufficient_user_quota`（request id `202612080249119919068328268d9d6HtVz5WuC`）；不是产品测试失败。中断 worktree `D:/Repo/FaultLens/.claude/worktrees/agent-ac01df00` 仍基于 `53dc3e0b786d1869e9e2935d1cdeba74a1221c1a`，只含未提交的首片 `src/faultlens/prometheus.py`、`tests/test_prometheus.py` 和 worktree `.claude/` 状态；未完成 Worker dispatch、证据持久化/回查、UI/API 接入及 canonical 验收。未清理/未合入/未关闭 #24。额度恢复后从该状态继续，不需重建首片。
## 2026-12-08 #24 continuation implementation
- 新 ticket worktree：`D:/Repo/FaultLens/.claude/worktrees/issue-24-resume`，branch `ticket/issue-24-prometheus-resume`，基于并已 `git merge --ff-only integration/first-release`；HEAD/integration tip 均为 `53dc3e0b786d1869e9e2935d1cdeba74a1221c1a`。未提交、未 push、未创建 PR 或 GitHub 写操作。
- 代码来源：从 `agent-ac01df00` 复核并重写 adapter/test 首片；新增 `src/faultlens/prometheus.py`、`migrations/006_prometheus_evidence.sql`、Prometheus 配置、受控 Worker 工具 dispatch、证据/工具调用事务持久化、历史 evidence API、取消门禁和 UI 调用/证据链展示。保留 #19–#23 原有路径；未安装本地 Prometheus。
- 实际测试解释器：`D:/app/Anaconda3/envs/faultlens/python.exe -s`，`PYTHONNOUSERSITE=1`，`FAULTLENS_TEST_TOKENIZER_PATH=D:/Repo/FaultLens/.local/deepseek-v41`；数据库为测试专用 `faultlens_test`，测试按隔离 schema 执行；模型为本地 HTTP 替身，Prometheus 为测试内标准 HTTP API fixture，付费模型调用 0。
- #25 implementation attempts: `agent-a6b3767c` stopped pre-edit after proxy 422; `agent-adda2850` left a substantial uncommitted Loki adapter/config/migration/Worker/API/UI/test draft before rate-limit 500; `agent-a7acbb7d`, `agent-aebacaa7`, `agent-a6e455df`, `agent-a9570dbf` stopped pre-edit because ticket-local checkpoint snapshots were stale. `agent-ab64dc04` ported draft to `agent-issue-25-loki-b905f4a` but its product test used a missing pytest app fixture; no full acceptance. All worktrees preserved.
- Loki SQL 参数修复在保留 worktree `agent-a942bb00`：证据 INSERT 绑定 tuple 改正；产品路径 `test_agent_loki_logs_and_stats_persist_history_without_requery` 通过（1 passed），并调整该产品测试使 Agent 报告真实引用日志与统计返回的 evidence IDs；focused Loki HTTP tests 通过。Adapter 增加 query hit limit 时显式 `truncated` / `entry_count`，4 个 Loki adapter tests 通过。mypy 18 files、pip check、Loki schema 007 wheel packaging 通过。以上均为未提交 ticket worktree 成绩，不是 canonical integration 结果。
- Loki SQL 参数修复后，单独的 Loki product test 在 `agent-a942bb00` 曾通过 1 次；候选 `issue-25-loki-final` 的测试输入现已检查为 logs、stats 连续工具轮次，并报告中引用从工具结果动态取得的 evidence IDs，没有放松 Worker 的单调用/轮规则。今日对该候选复跑单例时，在 `Harness` 初始化连接真实 `faultlens_test` 数据库前再次收到 PostgreSQL `too many clients`；测试未进入业务路径。未尝试终止任何外部进程、未继续启动并行 DB 测试。#25 仍 OPEN，完整产品验收与 canonical 集成尚未通过。
- Canonical #24 final backend `PYTHONPATH=src PYTHONNOUSERSITE=1 FAULTLENS_TEST_TOKENIZER_PATH=D:/Repo/FaultLens/.local/deepseek-v41 D:/app/Anaconda3/envs/faultlens/python.exe -s -m pytest -q`: **180 passed, 1 warning, 668.73s**. Real dedicated `faultlens_test` PostgreSQL with isolated schemas, API/Worker; model is local HTTP substitute, Prometheus is test-local standard HTTP fixture, paid calls 0.
- Canonical #24 final frontend/browser: typecheck/build passed; `frontend/tests/run_browser.py`: **37 scenarios passed, 25 model HTTP substitute calls, 0 paid calls**. Includes Prometheus evidence report links, capability view, dynamic evidence, cancellation/revision boundaries. `mypy` 17 files passed; `pip check` and `git diff --check` passed; wheel migrations 001–006 verified.
- 离线协议修复（真实响应原文未保留，故不能认定是实测根因）：在 `src/faultlens/model.py` 仅允许 `finish_reason=tool_calls` 消息的 content 为 None 或字符串，同时保留严格 tool_calls 校验。TDD SSE 测试覆盖混合正文+工具调用和非法变体；Loki API/Worker 产品测试覆盖往返/报告 evidence 引用。review：Spec 轴无发现；Standards 轴无 hard breach，指出 assistant commentary 后续以 assistant-role context 重放的 judgement concern，此行为符合原有工具消息配对但应作为风险注意。离线验证 Conda +本地模型/Loki替身：61 tests passed，再跑聚焦 17 passed；canonical 全后端 207 passed/1 warning/912.99s、browser 40场景/25 model stub/paid0、mypy18、pip check均通过。提交 `b92ad54`，checkpoint `75d29d2`；已推到 CNB `faultlens-source` revision `75d29d26a75f60af7964888044e048f31f13c973`。未再次调用模型。
- 历史失败（已由新测试覆盖）：早期 CNB smoke 在输入 token 门禁失败，之后一次协议错误因旧响应格式校验失败；离线兼容修复提交 b92ad54 并发布到 faultlens-source 75d29d2。原始供应商响应未保留，无法证明确切根因。
- #25 成功验收：canonical backend **207 passed/1 warning/912.99s**，browser **40 scenarios**（25 本地模型替身请求，paid0），mypy18/pip check/frontend typecheck+build/wheel001–007 通过。CNB 实际产品调查 `e66134bc-e9e3-4aa7-b8e4-7c443c456b5b`=`completed_inconclusive`：仅一条 Loki `{service_name="quickpizza"}` 5分钟 limit1；工具 `loki_query_logs` 成功；证据 `bc7a17cd-f4ba-4f4c-9903-81b25d2016e3` 经 API 历史回查并被报告 `ca70c609-55a2-4c4c-a689-71c175ed0d6b` 引用，completeness partial/warning `loki_log_entry_limit_reached`。未调用 stats/Prometheus、未输出日志正文/凭据。此次真实调查使用两次模型 HTTP 请求（工具选择+报告），无重试；provider billing usage unavailable，费用不宣称为零。该 smoke 验证连接/查询/存储/引用与限制，不代表诊断准确率。source含离线 mixed-content 协议修复`b92ad54`，CNB source `75d29d2`；原失败响应未保留，确切根因未证实。
- GitHub #25 was commented with the evidence summary and closed per `issue-tracker.md` authorization; verified remote state CLOSED. Parent #18 remains OPEN. Do not mark parent spec complete; continue only from the issue graph/checkpoint, preserving the user's unrelated uncommitted deploy/research/prototype files.
