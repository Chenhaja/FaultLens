# FaultLens issue tracker

## 固定定位

- GitHub 仓库：`Chenhaja/FaultLens`。当前 checkout 没有配置 Git remote；所有 `gh` 命令必须显式指定 `--repo Chenhaja/FaultLens`。
- 父规格：[#18](https://github.com/Chenhaja/FaultLens/issues/18)。
- 历史 checkpoint：[`issue-23-checkpoint.md`](issue-23-checkpoint.md)，保留旧票据审计记录，不再要求每个后续 ticket 以它作为实施门禁。
- 当前实施票与 ready frontier：以唯一 checkpoint 和 GitHub dependency API 为准；#25 已 CLOSED，后续按依赖图推进。

GitHub 负责远端 issue 状态和依赖；checkpoint 负责本地 checkout/branch/HEAD、未提交实现、证据和下一步。二者记录的是不同状态，不相互代替。

## 新会话恢复

1. 从 canonical 根目录读取 `CLAUDE.md` 与本 tracker，检查 canonical checkout 身份/工作树；历史 #23 checkpoint 是审计档案，不作为后续 ticket 的恢复门禁。
2. 使用 Git history/`git status` 与 tracker 固定 GitHub 仓库只读核验当前 integration branch、issue state/body 和 blockers；ready 票依据 issue body blockers 与前置 issue state 确认。dependency API 单独 404 不阻塞状态判断，记录 endpoint 结果即可。
3. Implementers 并行于 assigned worktree 工作，验证其基于当前 integration tip（必要时 merge tip）；worktree branch/root 不同正常，clone 内历史文档不作为当前状态。遇到真正代码冲突才协调，不因局部日志或旧 checkpoint 停止。
4. 只有核心 GitHub issue 状态/body 不可读、与已审阅规格真冲突、或 ticket branch 无法安全基于最新 integration 时才暂停并报告。前置 issue CLOSED 即满足 blocker。
5. Ticket 验收后由主流程审核/集成本地提交，并验证 integration branch。checkpoint/README 是审计更新，不是并行 implementer 的开始/继续门禁。
6. Ticket-local 执行记录应区分 worktree branch/base、命令、解释器、stub/live 依赖与结果；ticket-worktree 测试不能冒称 canonical 通过。
7. GitHub subissue 对应验收全部满足且本地结果已记录后，按 tracker 的自动授权发布证据评论并关闭；无需再次询问。`/implement-spec` 主 Agent 的 PR 收尾按根目录 `CLAUDE.md` 授权执行；其他推送或 PR 需要明确授权。
8. 外部评论/关闭失败需复核远端状态，不能声称同步；保留用户未提交文件/worktrees，未经明确允许不得 reset/clean/覆盖/删除。

## 实施授权

- 对 GitHub subissue：对应票的验收标准全部满足、结果先记录后，自动发布简洁证据评论并关闭该 issue；无需另行询问。
- 上一条自动授权只覆盖证据评论和关闭票据。`/implement-spec` 主 Agent 的 PR 收尾另按根目录 `CLAUDE.md` 授权执行；其他推送、PR、远程合并、改 branch protection 或其他项目集成操作需要明确授权。Subagent 可以在自己的隔离 ticket worktree/branch 创建本地 commit，用于保存和交接成果；本地 commit 不属于项目集成操作，由主 Agent 统一协调。
- Subagent 不得自行 push、创建 PR 或将成果合并到 canonical/integration 分支。主 Agent 根据任务规格、验收结果和项目集成策略，决定并执行必要的集成操作，无需逐项向用户询问。
- 远程操作和项目集成应遵循用户已经授予的项目权限及任务范围；超出既定授权范围、存在破坏性影响或需要改变项目治理策略时，才向用户确认。
- 评论/关闭失败时核验远端状态；如状态未变，在 canonical 本地记录失败，不能声称已同步或关闭。

- 不把聊天记录、session Task 或 agent metadata 当作当前进度，也不维护第二份“最新状态”清单。
