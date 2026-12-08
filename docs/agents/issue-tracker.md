# FaultLens issue tracker

## 固定定位

- GitHub 仓库：`Chenhaja/FaultLens`。当前 checkout 没有配置 Git remote；所有 `gh` 命令必须显式指定 `--repo Chenhaja/FaultLens`。
- 父规格：[#18](https://github.com/Chenhaja/FaultLens/issues/18)。
- 当前 checkpoint：[`issue-23-checkpoint.md`](issue-23-checkpoint.md)。这是唯一活动进度记录。
- 当前票：[#25 — Loki 日志与统计参与调查](https://github.com/Chenhaja/FaultLens/issues/25)，其前置 #24 已关闭；#26/#27/#31/#32 同样因 #24 关闭而进入候选前沿。

GitHub 负责远端 issue 状态和依赖；checkpoint 负责本地 checkout/branch/HEAD、未提交实现、证据和下一步。二者记录的是不同状态，不相互代替。

## 新会话恢复

1. 从仓库根目录开始，读取根 `CLAUDE.md` 和本 tracker。
2. 读取唯一 checkpoint，检查当前 `git rev-parse --show-toplevel`、`git branch --show-current`、`git rev-parse HEAD` 和 `git status --short`。checkpoint 中绝对路径只是 locator，必须核对实际 checkout；agent worktree 不是 integration 分支。
3. 用 `gh issue view 18 --repo Chenhaja/FaultLens ...` 和当前票据（现为 #24）显式只读核验 GitHub 状态、依赖和标题；GitHub 请求失败时停止并报告，不能把 checkpoint 中旧状态当现状。
4. 如果 issue 与 checkpoint 冲突、HEAD/branch/root 不匹配或有无法说明的本地改动，先在 checkpoint 记核验差异并暂停，不猜测当前票据、不启动 implementer。
5. 只有核验后，才从 checkpoint 的“下一步”继续。完成真实命令后更新 checkpoint 中的命令、解释器、工作树、依赖类型、结果与失败；不得把替身测试说成供应商兼容测试。

## 外部同步规则

- 当前用户授权本次 `/implement-spec` 对每张验收完成的 subissue 发布证据评论并关闭该 issue；只在对应里程碑已通过且 checkpoint 先记录后执行。该授权不包括创建 PR、提交或推送。
- 不把聊天记录、session Task 或 agent metadata 当作当前进度，也不维护第二份“最新状态”清单。
