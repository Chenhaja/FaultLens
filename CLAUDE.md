# Claude Code 指引

## Best-effort 约定

- 用户或规格明确将某项操作定为 **best-effort** 时，只尝试一次；失败记录日志，主流程沿原路径继续。未经明确同意，不加重试、补写、补偿结算、outbox、失败提示或改变业务结果的兜底。Best-effort 只适用于指定操作，不放宽正常的授权、取消和执行权检查。
- **Turn 结束后的结果持久化**：Harness 先更新内存 Session，再尝试保存最终回复、轨迹和压缩状态。保存失败只记日志，不回滚 Session、不改判 Turn、不额外通知用户。接受后续重建可能缺失未保存的状态；用户消息的入队写入不属于此规则。

## 规格实施

使用 `/implement-spec` 或继续规格实施时：

1. 从 canonical 仓库根目录读取本文件与 `docs/agents/issue-tracker.md`，核对 canonical root、branch、HEAD、status，并用固定 GitHub 仓库标识只读核验 spec/issues/blockers。不要依赖聊天/Task/agent 历史推断进度。
2. `docs/agents/issue-23-checkpoint.md` 是历史审计文档，不再作为实施门禁或活跃进度真源；不要求每个 subagent 维护/对齐 checkpoint。当前事实以 GitHub issue body/state 与实际 Git branches/commits/worktree status 为准。只有本地 canonical 文档与 GitHub issue 核心状态/规格真的冲突时才暂停核对。
3. 实现票应在独立 ticket worktree 并行推进。开始时读 canonical 绝对路径的项目指引/issue tracker，并验证 ticket worktree HEAD 基于当前 integration tip；worktree 路径/branch 不同，以及 clone 文件快照陈旧，不是身份冲突。落后时合并最新 integration tip，不能 reset/覆盖。
4. 每个 subagent 可写 ticket-local 执行记录、测试日志、临时计划等，注明 branch/base SHA、命令、解释器、stub/live 依赖和结果；汇报须分清 ticket-worktree 与 canonical。不得因未能同步 checkpoint 而停止真实实施。
5. Ticket 实现完成并通过验收后，由主流程检查 diff/tests、合并至 canonical integration，再更新必要的主文档或审计记录；不能把 agent/worktree 测试说成 canonical 已通过。未运行测试不得记作通过。
6. GitHub 证据评论和关闭已验收 subissue，按 tracker 中用户授权范围执行；验收必须先记录真实结果。远程操作和项目集成遵循用户已授予的项目权限及任务范围；超出既定授权范围、存在破坏性影响或需要改变项目治理策略时，才向用户确认。外部写失败不能声称同步。
7. Subagent 可以在自己的隔离 ticket worktree/branch 创建本地 commit，用于保存和交接成果；本地 commit 不属于项目集成操作，由主 Agent 统一协调。Subagent 不得自行 push、创建 PR 或将成果合并到 canonical/integration 分支。主 Agent 根据任务规格、验收结果和项目集成策略，决定并执行必要的集成操作，无需逐项向用户询问。
8. 保留用户未提交文件和其他 worktrees；不得未经明确许可 reset、clean、覆盖或删除。

### 压缩后恢复与 PR 收尾

- **压缩后恢复**：执行 `/implement-spec` 期间，每次上下文压缩后，在继续实施、委派或集成前，重新读取当前规格原文和 `implement-spec` 的 `SKILL.md`。再按第 1 条核对 GitHub 票据、阻塞关系及实际工作树；不以压缩摘要代替原文，也不因重读而重跑已完成的步骤。
- **PR 收尾授权**：`/implement-spec` 的主 Agent 在完成实施、验收及最终审查后，可按该技能流程将集成分支提交为 PR（包括为该 PR 所需的集成分支推送），无需另行确认。授权仅限该次规格实施的 PR 收尾，不包含合并 PR、推送其他分支或更改仓库保护；当次任务另有明确限制时，以该限制为准。Subagent 仍不得推送或创建 PR。
