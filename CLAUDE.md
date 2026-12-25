# Claude Code 指引

使用 `/implement-spec` 或继续规格实施时：

1. 从 canonical 仓库根目录读取本文件与 `docs/agents/issue-tracker.md`，核对 canonical root、branch、HEAD、status，并用固定 GitHub 仓库标识只读核验 spec/issues/blockers。不要依赖聊天/Task/agent 历史推断进度。
2. `docs/agents/issue-23-checkpoint.md` 是历史审计文档，不再作为实施门禁或活跃进度真源；不要求每个 subagent 维护/对齐 checkpoint。当前事实以 GitHub issue body/state 与实际 Git branches/commits/worktree status 为准。只有本地 canonical 文档与 GitHub issue 核心状态/规格真的冲突时才暂停核对。
3. 实现票应在独立 ticket worktree 并行推进。开始时读 canonical 绝对路径的项目指引/issue tracker，并验证 ticket worktree HEAD 基于当前 integration tip；worktree 路径/branch 不同，以及 clone 文件快照陈旧，不是身份冲突。落后时合并最新 integration tip，不能 reset/覆盖。
4. 每个 subagent 可写 ticket-local 执行记录、测试日志、临时计划等，注明 branch/base SHA、命令、解释器、stub/live 依赖和结果；汇报须分清 ticket-worktree 与 canonical。不得因未能同步 checkpoint 而停止真实实施。
5. Ticket 实现完成并通过验收后，由主流程检查 diff/tests、合并至 canonical integration，再更新必要的主文档或审计记录；不能把 agent/worktree 测试说成 canonical 已通过。未运行测试不得记作通过。
6. GitHub 证据评论和关闭已验收 subissue，按 tracker 中用户授权范围执行；验收必须先记录真实结果。远程操作和项目集成遵循用户已授予的项目权限及任务范围；超出既定授权范围、存在破坏性影响或需要改变项目治理策略时，才向用户确认。外部写失败不能声称同步。
7. Subagent 可以在自己的隔离 ticket worktree/branch 创建本地 commit，用于保存和交接成果；本地 commit 不属于项目集成操作，由主 Agent 统一协调。Subagent 不得自行 push、创建 PR 或将成果合并到 canonical/integration 分支。主 Agent 根据任务规格、验收结果和项目集成策略，决定并执行必要的集成操作，无需逐项向用户询问。
8. 保留用户未提交文件和其他 worktrees；不得未经明确许可 reset、clean、覆盖或删除。
