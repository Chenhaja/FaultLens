# Claude Code 指引

使用 `/implement-spec` 或继续规格实施时：

1. 先读 `docs/agents/issue-tracker.md` 指向的唯一 checkpoint，再核对当前仓库根路径、branch、HEAD 和工作树状态。
2. 使用 tracker 中固定的 GitHub 仓库标识只读核验 spec / issue 状态；不要依赖未配置的 Git remote，也不要从聊天历史、Task 或 agent 记录推断当前进度。
3. GitHub issue 状态与本地 checkpoint 描述不同、远端不可读取、或 checkpoint 的 checkout 身份不匹配时，先停止并向用户报告；不得猜测或静默继续。
4. 每个已验证里程碑和结束会话前，更新唯一 checkpoint：记录实际代码来源、worktree、命令、解释器、真实/替身依赖和结果。未运行的测试不能记作通过，agent worktree 的成绩不能算作集成分支成绩。
5. GitHub 评论、修改/关闭 issue、PR、提交和推送均属外部或共享写操作，需要用户明确授权；本地进度与远端状态分别记录，写失败不得声称已同步。
6. 保留用户的未提交改动和其他 worktree；未经明确授权不得 reset、clean、覆盖或删除。

Claude session Task 和后台 agent 仅是临时执行辅助，不是持久进度真源。
