# Claude Code 指引

使用 `/implement-spec` 或继续规格实施时：

1. 先读 `docs/agents/issue-tracker.md` 指向的唯一 checkpoint，再核对当前仓库根路径、branch、HEAD 和工作树状态。
2. 使用 tracker 中固定的 GitHub 仓库标识只读核验 spec / issue 状态；不要依赖未配置的 Git remote，也不要从聊天历史、Task 或 agent 记录推断当前进度。
3. 只要 ticket implementer 已从 canonical 当前 integration tip 创建/更新自己的隔离 worktree，便可以在该 worktree 并行实施；worktree 的路径/branch 不必等于 canonical。若偏离超过新提交，先将最新 integration tip 合入自己的 ticket branch，不要 cherry-pick/覆盖其他工作。GitHub 票据状态仍按 tracker 显式只读核验。
4. canonical issue 状态与 canonical checkpoint 存在真正冲突、核心 GitHub issue 不可读，或无法证明 ticket branch 以当前 integration tip 为基线时才暂停；ticket clone 内的旧 checkpoint、checkout 根路径不同、dependency API 单独 404 均不是暂停条件。始终通过 canonical 绝对路径读取进度真源。
5. Ticket/agent worktree 可维护本地执行记录、测试日志与临时 Task，明确标注工作树、branch、base HEAD、命令和 stub/live 依赖；它们仅辅助执行，不是 canonical 进度真源，也不要求复制/更新 canonical checkpoint。Agent 汇报必须区分 ticket-worktree 与 canonical 验收成绩。
6. 每个已验证里程碑、票据集成后及结束会话前，由主流程更新唯一 canonical checkpoint：记录实际代码来源、worktree、命令、解释器、真实/替身依赖、结果和失败。未运行的测试不能记作通过，ticket worktree 的成绩不能算成 canonical 成绩。
7. GitHub 评论、修改/关闭 issue、PR、提交和推送按 tracker 的用户授权范围执行；本地进度与远端状态分别记录，写失败不得声称已同步。
8. 保留用户未提交改动和所有 worktree；未经明确授权不得 reset、clean、覆盖或删除。

Claude session Task 和后台 agent 仅是临时执行辅助，不是持久进度真源。
