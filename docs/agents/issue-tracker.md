# FaultLens issue tracker

## 固定定位

- GitHub 仓库：`Chenhaja/FaultLens`。当前 checkout 没有配置 Git remote；所有 `gh` 命令必须显式指定 `--repo Chenhaja/FaultLens`。
- 父规格：[#18](https://github.com/Chenhaja/FaultLens/issues/18)。
- 当前 checkpoint：[`issue-23-checkpoint.md`](issue-23-checkpoint.md)。这是唯一活动进度记录。
- 当前实施票与 ready frontier：以唯一 checkpoint 和 GitHub dependency API 为准；#25 已 CLOSED，后续按依赖图推进。

GitHub 负责远端 issue 状态和依赖；checkpoint 负责本地 checkout/branch/HEAD、未提交实现、证据和下一步。二者记录的是不同状态，不相互代替。

## 新会话恢复

1. 从 canonical 仓库根目录开始，读取根 `CLAUDE.md` 和本 tracker。
2. 读取唯一 checkpoint，检查 canonical `git rev-parse --show-toplevel`、branch、HEAD 和 `git status --short`。checkpoint 中的绝对路径是 canonical locator。ticket implementer 使用独立 worktree 是正常流程；worktree 的 branch/root 不同不是身份冲突。必须比较其 HEAD/base 与 canonical 当前 tip，并使用 canonical 绝对路径中的最新 tracker/checkpoint；不要依据 ticket worktree 内随 base clone 下来的旧 checkpoint 判定项目进度。
3. 用 `gh issue view 18 --repo Chenhaja/FaultLens ...` 及当前 open/ready 前沿票显式只读核验标题、状态和正文 blockers；再用 dependency API 尽力核对。若 dependency endpoint 单独 404/超时但 `gh issue view` 可读，不得误判为权限不足或阻塞；依据 issue body blockers 和前置 issue state（CLOSED 即满足）计算 readiness。
4. Implementer 在每张票的隔离 worktree 中工作是标准流程。开始时必须从 canonical 绝对路径读取 tracker/checkpoint、核验 canonical root/branch/HEAD/status；ticket worktree 的 root/branch 不同及其中 checkpoint 副本陈旧均属预期。确认 ticket branch HEAD 基于当前 integration tip；若落后，只将当前 integration tip 合入该 branch 后继续。不得从 clone 中 checkpoint 副本推断进度。仅当 canonical issue 与 canonical checkpoint 真冲突、核心 issue state/body 不可读取或 ticket branch 无法基于当前 integration 时暂停。
5. Ticket/agent worktree 可写本地执行日志和临时记录（branch/base/commands/interpreter/dependencies/results），这些仅为局部辅助，不是第二进度真源；不得因为无法写 canonical checkpoint 而停止实现或声称已同步。向主流程汇报时区分 ticket-worktree 与 canonical 验收结果。
6. 每票合并 integration 或完成 canonical 验收里程碑后，由主流程集中更新唯一 canonical checkpoint；记录实际来源、worktree、命令、解释器、替身/真实依赖和结果。未运行测试不能记通过，worktree 测试不能算 canonical 通过。

## 外部同步规则

- 当前用户授权本次 `/implement-spec` 对每张验收完成的 subissue 发布证据评论并关闭该 issue；只在对应里程碑已通过且 checkpoint 先记录后执行。该授权不包括创建 PR、提交或推送。
- 不把聊天记录、session Task 或 agent metadata 当作当前进度，也不维护第二份“最新状态”清单。
