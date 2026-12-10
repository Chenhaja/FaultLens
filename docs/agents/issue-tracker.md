# FaultLens issue tracker

## 固定定位

- GitHub 仓库：`Chenhaja/FaultLens`。当前 checkout 没有配置 Git remote；所有 `gh` 命令必须显式指定 `--repo Chenhaja/FaultLens`。
- 父规格：[#18](https://github.com/Chenhaja/FaultLens/issues/18)。
- 当前 checkpoint：[`issue-23-checkpoint.md`](issue-23-checkpoint.md)。这是唯一活动进度记录。
- 当前实施票与 ready frontier：以唯一 checkpoint 和 GitHub dependency API 为准；#25 已 CLOSED，随后按依赖图推进开放票。

GitHub 负责远端 issue 状态和依赖；checkpoint 负责本地 checkout/branch/HEAD、未提交实现、证据和下一步。二者记录的是不同状态，不相互代替。

## 新会话恢复

1. 从 canonical 仓库根目录开始，读取根 `CLAUDE.md` 和本 tracker。
2. 读取唯一 checkpoint，检查 canonical `git rev-parse --show-toplevel`、branch、HEAD 和 `git status --short`。checkpoint 中的绝对路径是 canonical locator。ticket implementer 使用独立 worktree 是正常流程；worktree 的 branch/root 不同不是身份冲突。必须比较其 HEAD/base 与 canonical 当前 tip，并使用 canonical 绝对路径中的最新 tracker/checkpoint；不要依据 ticket worktree 内随 base clone 下来的旧 checkpoint 判定项目进度。
3. 用 `gh issue view 18 --repo Chenhaja/FaultLens ...` 及当前 open/ready 前沿票显式只读核验标题、状态和正文 blockers；再用 dependency API 尽力核对。若 dependency endpoint 单独 404/超时但 `gh issue view` 可读，不能误判为权限不足或仓库冲突；依据 blocker issue state 和 issue body（前置 CLOSED 即满足）计算 readiness，并记录 endpoint 异常。只有核心 issue state/body 本身不可读或与 canonical checkpoint 无法协调时才暂停。
4. 如果 canonical issue 状态与 canonical 唯一 checkpoint 存在真正冲突，或核心 GitHub issue 不可读，先在 canonical checkpoint 记录差异并暂停；ticket worktree 内陈旧 checkpoint 不构成冲突。实现票在 assigned worktree 中执行，必要时先将最新 canonical tip 合入 ticket 分支；不要把本地 issue/checkpoint 只读 404 等同于权限不足。
5. 只有核验后，才从 checkpoint 的“下一步”继续。完成真实命令后更新 checkpoint 中的命令、解释器、工作树、依赖类型、结果与失败；不得把替身测试说成供应商兼容测试。

## 外部同步规则

- 当前用户授权本次 `/implement-spec` 对每张验收完成的 subissue 发布证据评论并关闭该 issue；只在对应里程碑已通过且 checkpoint 先记录后执行。该授权不包括创建 PR、提交或推送。
- 不把聊天记录、session Task 或 agent metadata 当作当前进度，也不维护第二份“最新状态”清单。
