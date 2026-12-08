# Issue #23 跨会话 checkpoint

## 身份

- GitHub repository：`Chenhaja/FaultLens`；本地没有配置 Git remote，`gh` 命令始终传 `--repo Chenhaja/FaultLens`。
- 父规格：#18。当前票：#23，自然语言发起调查并交付首份报告。
- Integration branch：`integration/first-release`。
- 最近已记录的共同基线 HEAD：`ebfbc753959bb540167cfe8e235c6bc4a957b3cb`。每次恢复都要重新读取 HEAD、分支、checkout 根和工作树状态；这个值不是之后会话的保证。
- 预期 canonical checkout：`D:/Repo/FaultLens`。通过 `git rev-parse --show-toplevel` 核对；不要把任意 `.claude/worktrees/agent-*` 当作 canonical。
- 当前代码尚未形成提交；保留所有用户已有未提交文件。不得 reset、clean、批量覆盖、提交或推送。

## 当前进度

**状态：`in_progress`，主集成验收未完成。**

- 隔离实现来源：`D:/Repo/FaultLens/.claude/worktrees/agent-a014e7df`。
- 主工作区有 #20–#22 与 V4.1 的未提交基底；已经出现部分 #23 文件，但共享 API、worker、App、测试等文件不是源快照的完整增量。上一轮合并代理停止时主目录不完整，之后一度出现 schema 5 migration/调查模块而没有完整 Worker/前端/测试。恢复时必须先跑 `git status` 和针对性文件检查，不能沿用本段的旧快照判断，也不能部署。
- 源 worktree 最近记录：完整后端 suite **171 passed**；浏览器 **35 scenarios passed / 22 model HTTP stub calls / 0 paid calls**；mypy、pip、frontend typecheck/build、wheel 包含 `investigations.py` 和 migrations 001–005 通过。所有结果只属于源 worktree；绝不能据此声称主集成分支通过。
- 主工作区的 README 现有 #20–#23 描述与代码工作树曾不一致。恢复后先审定并更新 README，使其准确分开 source 验收和 main 验收。

## 先前已知实现/审查问题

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

## 下一步（必须按顺序）

1. 读取根 `CLAUDE.md`、本 tracker 和本 checkpoint；核对 checkout root、branch、HEAD、status，以及 GH #18/#23 当前只读状态。若 GH 读取失败，记 `sync_status: unavailable` 并暂停远端判断；不发评论。
2. 逐文件比较主工作区与隔离 source 的调查增量，移植 `investigations.py`、005 migration 和 worker/API/queue/DB/history/frontend/test 增量；保留 main 特有的 #20–#22 SSE、worker admission/finally、token计量、敏感处理和竞态测试。不能直接覆盖共享整文件。
3. 修复/确认上列已知问题；数据库 ownership 要有复合约束与真实负例测试；报告异常要有安全日志及显式终态。
4. 在 canonical 主工作区运行完整 pytest、浏览器 runner、mypy、pip check、frontend typecheck/build、diff check 和 wheel migration inclusion。报告准确 interpreter/环境、真实 PG/API/Worker、model stub 数、paid calls=0；不得复制源 worktree 成绩冒充 main 成绩。
5. 只读独立 review 后更新本 checkpoint 和 README；若没有全部完成，保持 `in_progress`。没有用户授权时不写 GH issue、不关票、不 commit/push。

## GitHub 同步状态

- 本次 `/implement-spec` 恢复核验：2026-12-07，canonical root `D:/Repo/FaultLens`、branch `integration/first-release`、HEAD `ebfbc753959bb540167cfe8e235c6bc4a957b3cb`，工作树仍有大量未提交文件。刚刚并行只读请求 GitHub REST #18 与 #23 均遇到 TLS handshake timeout；因此当前远端 issue 状态无法核实。按 `CLAUDE.md` 暂停整个 #18 task graph 的 implement-spec，不猜测当前 frontier，也不启动 implementer。
- GitHub 写入：`sync_status: not-authorized`。不自动发布评论、改写 issue、关闭票或建 PR。
- 主工作区仍未整合 #23；现有文件状态与下文此前记录一致，任何后续 session 仍须重新运行 `git status`。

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

- canonical 身份仍为 `D:/Repo/FaultLens` / `integration/first-release` / HEAD `ebfbc753959bb540167cfe8e235c6bc4a957b3cb`；用户既有未提交改动保留，未提交/推送代码。
- 复用已校验 V4.1 tokenizer：revision `314113f8a7dadb388215396ba5fbee2c610a04d6`、SHA256 `c90dfa01249db1be4245780a052ede752e1361c612ac6d08e2bdada7d599476b`；目标 `.local/deepseek-v41` 为忽略目录。保持本地估算保护，不宣称供应商实际 usage 或硬上界。
- 修复 schema 5 连接池版本门禁及 queue 三返回值调用；实现流式 tool call 拼装、受控调查交接和报告 worker、历史报告关联、独立调查幂等 API/UI、报告单次 Agent 修正/失败收敛、调查报告导航和独立调查可选快捷入口。`call_id` 不再复用全局 `request_id`；历史旧工具调用按当前完整上下文计量但不重新暴露旧工具 schema；调查失败草稿在一次修正前持久保存。
- 最终后端命令 `PYTHONNOUSERSITE=1 FAULTLENS_TEST_TOKENIZER_PATH=D:/Repo/FaultLens/.local/deepseek-v41 D:/app/Anaconda3/envs/faultlens/python.exe -s -m pytest -q`：**169 passed, 1 warning, 607.51s**。使用真实 `faultlens_test` PostgreSQL、API 与原生 Worker，模型端为本地 HTTP 替身，付费模型调用 0。
- 浏览器命令 `PYTHONNOUSERSITE=1 FAULTLENS_TEST_TOKENIZER_PATH=D:/Repo/FaultLens/.local/deepseek-v41 D:/app/Anaconda3/envs/faultlens/python.exe -s frontend/tests/run_browser.py`：**36 场景执行通过，23 次 HTTP 模型替身调用，0 次付费调用**；覆盖直接独立调查及会话自然语言交接并查看报告。
- 同一 Conda 环境：mypy 16 个源文件通过；`pip check` 无冲突；前端 typecheck/build 通过；`git diff --check` 无空白错误（仅提示 CRLF 转换）。最终 wheel `.scratch/issue23-final-wheel/faultlens-0.1.0-py3-none-any.whl` 已核对迁移 001–005 各一份且与源码逐字节相同。
- review：Standards 发现一次报告修正前草稿仅在内存中；已在 correction attempt 前保存草稿。Spec 发现独立调查 API 缺少 UI 创建入口；已加入非必选快捷入口，普通会话自然语言自动路由仍可用。对“元数据校验”意见：报告精确字段集、确定度/终态映射和材料引用检查已覆盖当前无观测 slice；证据集合为空，任何非空引用 fail-fast；未宣称存在现场材料。
- 意外临时产物记录：为检查 wheel 误将 `.scratch/review22-wheel/faultlens-0.1.0-py3-none-any.whl` 作为输出目录构建，覆盖了原 38,921-byte 临时 wheel；现有目录内容已变为 #23 wheel。未覆盖源码或业务数据。最终 #23 wheel 放在新的 `.scratch/issue23-final-wheel/`。此前 wheel 无副本可恢复，本 checkpoint 明确记录此事。
- 父规格任务图同步：通过 `gh api repos/Chenhaja/FaultLens/issues?state=all&per_page=100` 读到 #19–#23 已 CLOSED；#24–#36 OPEN；#24「Prometheus 指标调查与证据回查」`Blocked by #23` 已解除，是当前唯一无阻塞的实施票。#25/#27/#31/#32 依赖 #24；#28/#29 还依赖已关闭的 #21/#22 及 #24；其余继续按各票依赖链推进。#18 和设计地图 #2 仍 OPEN。
- `/implement-spec` 下一票 #24 前的工作树限制：canonical 现有 #19–#23 基线以及研究/部署/配置等内容均未提交，而标准 ticket worktree 只从 HEAD 创建，不含这些变化。未经用户明确授权，不提交共享基线；未经批准也不把当前 worktree 补丁猜测性复制到 ticket worktree。暂停 implementer，先请用户决定是否允许将选定的已验收产品基线提交到 `integration/first-release`（仅暂存 #19–#23 相关文件，保留其余未提交工作），再按 ticket worktree 流程处理 #24。
