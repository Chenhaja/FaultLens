---
status: superseded
superseded_by: 0007
---

# 使用 PostgreSQL 队列与 LangGraph 检查点分层执行调查

> 历史决策。后续生产执行、恢复和 WAL 合同见 [ADR 0007](0007-session-and-turn-execution.md)。本文保留旧实现和验证依据，不作为新路径的实施要求。

调查是长链路后台任务，需要持久化排队、有限并发、取消、分类重试和 Worker 中断后的有限恢复，因此 API 与 Worker 在同一 Python 工程内分进程运行。首期选择 LangGraph Python 库维护调查检查点、Procrastinate 提供 PostgreSQL 任务队列、PostgreSQL 保存业务记录和有界证据，而不自建通用执行引擎；此选择已确认，指定版本组合的局部可行性已有实测，完整产品可靠性仍须验收。

## 考虑过的替代方案

- 自建数据库任务表：组件少，但需要自行维护更多领取、心跳与恢复机制。
- LangGraph＋Celery/RabbitMQ：提供成熟消息分发，但增加代理部署与跨系统交接，也不能替代 Agent 检查点。
- Temporal：更统一的持久化编排，但引入独立服务、确定性重放及历史兼容约束，首期暂不采用。

## 后果与演进

- 首期单调查 Worker 内部有限并发，复用 Procrastinate Worker 的调查 job 并发配置，不另建调查名额表；工具并发另行限制。以入队且符合执行条件的顺序安排，不承诺完成顺序。多 Worker 与未来独立消息代理是演进方向，增加 Worker 本身不强制更换队列；跨进程全局并发与接管须另行落实。
- 调查任务、执行尝试、队列 job 和检查点标识分别管理；一个 job 承载一次执行尝试，领取后仍检查调查当前状态，重复、过期或取消后的唤醒不能启动调查。分发只驱动开始或续跑，不在队列层再编排调查步骤，也不预先实现第二套队列或插件框架。
- 工具执行采用 LangGraph 原生独立持久化 task，不拆为队列 job。保存完整模型响应与各工具完整结果，不保存半段流式输出或工具内部现场；模型响应轮不等于框架 super-step。默认 ToolNode 的同批并发不直接保证逐工具结果复用，但跨轮工具依赖不是弃用它的理由；调查路径仍由 Agent 决定，不固化工具先后步骤。
- 工具结果、允许留存且经必要敏感内容处理的证据及调用完成记录，先在同一业务数据库事务中保存；成功后 task 返回结果及引用，再交给 LangGraph 持久化。允许材料已保存而执行尚未确认采用，不允许可靠检查点引用未可靠保存的材料；不据此声称业务记录与图保存属于同一事务。
- 完整会话原文和执行材料与模型输入视图分离；摘要及其覆盖范围、来源引用随调查持久检查点保存，但压缩不改写原文、完整模型响应或工具调用/结果配对，不用摘要弥补缺失执行事实，也不增加跨业务记录与图检查点的原子提交承诺。具体上下文组织及压缩失败边界见 [ADR 0006](0006-investigation-context-and-report-validation.md)。
- 每次逻辑工具调用具有稳定身份：恢复同一调用沿用身份，Agent 新发起的调用使用新身份。相同工具及参数可能表示新观测，不能据参数复用旧结果。优先复用已有工具调用标识并明确唯一范围，不先建设另一套 ID 系统。业务完成记录已提交而 task 结果未保存时，恢复按调用身份核对并复用已保存结果，避免再次请求数据源；不存在完整记录则按完成情况未知处理。
- LangGraph 检查点不负责唤醒执行，队列重试不等于调查恢复。首期确认旧执行进程退出后，由系统自动检查其遗留执行中调查并进入 `recovering`；可靠续跑位置及依赖材料匹配时转 `queued`，无需用户逐次确认。无可靠位置或无法可靠恢复时进入 `failed`，保留材料与原因，不从头重跑、不无限重新安排。`waiting_user` 继续等待，已接受取消的收敛为取消，终态不重新启动。
- 首期不要求旧执行者可能仍活着时的超时自动接管；心跳超时不作为进程退出证明。持久状态不绑定原 Worker，为以后其他 Worker 续跑保留基础，不承诺无成本迁移。旧进程退出的确认依据、重复领取防护及恢复时序仍须验证。
- 暂时性调用错误有限重试；未保存结果不等于未执行，未确认操作仅在允许重复且通过当前授权及适用局部／专项限制检查时有界重做，新结果不能冒充旧观测。有限错误重试和恢复次数不等于调查总请求配额；不建设通用额度账本或恢复额度对账。失败明确可见，不用程序兜底生成 Agent 结论。
- 业务取消与浏览器连接独立。接受取消后不启动新模型或工具调用；在途返回的合规结果可以留存，标明取消后返回且未用于后续分析，但不得推进调查或正常完成。本地执行停止并完成必要清理后进入 `cancelled`，不等待远端停止证明；未取得结果保留中断或未知记录。主动探测专项限制不能因重试、恢复或重新授权而重置。

补充采纳、等待与回答、正式报告交付的事务交接见 ADR 0004。同一调查记录行锁负责协调竞争，短事务负责相关业务变更原子提交，不在模型或工具调用期间持锁。以上是设计合同，不代表跨保存点中断与取消竞争已验证。

资源及安全边界以 2026-12-03 的 [issue #8 最终决议](https://github.com/Chenhaja/FaultLens/issues/8#issuecomment-7371107127)及 ADR 0001 为准，不设调查总时长、总请求数或费用上限；此决议不取消检查点一致性、取消门禁及旧执行者隔离要求。

评估依据：`docs/research/durable-investigation-execution-options.md`；组件事实核查见 `docs/research/langgraph-procrastinate-recovery-contract.md`。前者原研究未运行候选组合，不能作为实现证明。后续 `prototype/recovery_probe.py` 在 SQLite、模拟调用及指定进程退出窗口下验证独立 task 的单工具结果复用，该实验自身未覆盖 PostgreSQL 或业务交接。2026-12-04 新增 PostgreSQL 四组局部探针，两轮各 61 条断言通过，覆盖部分工具恢复、材料提交窗口、业务与真实队列同事务及最小竞争门禁，版本与未覆盖范围见[恢复能力核查 §8](../research/langgraph-procrastinate-recovery-contract.md#8-postgresql-四组可行性实验实测2026-12-04)。完整产品恢复、等待、取消及报告交接仍须验收，不将局部通过当作整体通过；两道门与产品验收依据见[首期设计用什么验收合同判断可以进入实施](https://github.com/Chenhaja/FaultLens/issues/10#issuecomment-7406784467)。

具体应用框架、共享业务 Module、普通会话 job、数据访问及跨进程 SSE 传输见 [ADR 0005](0005-application-frameworks-and-module-seams.md)。其为本执行架构的补充，不改变本 ADR 的调查执行尝试与工具独立 task 合同。

## Issue #64 当前重构补充（2026-12-28）

本节记录当前重构对本 ADR 执行边界的收窄；与本节冲突的旧有“调查专用队列、LangGraph 运行时真源、工具结果必须阻塞交付”表述不再作为新路径合同。历史实验和已有数据兼容仍保留。

- ReAct Turn 由 Harness 创建并交给 ReAct Loop；Investigation 不是 ReAct 执行前必须存在的队列任务。Harness 持有当前 Turn 的内存 `messages`，checkpoint 仅在恢复时读取；Turn 结束后才把 `AgentRunResult` 纳入 `messages` 并委托持久化组件保存。
- Tool Pipeline 负责逐工具 WAL，发送一次批次 `Start`、逐调用 `Running` 和 `End` 事件。事件由 Harness 通过同步回调交给持久化组件；回调必须返回，但写入异常只记日志，不阻止工具或当前 Turn。End 写入失败不补写、不重跑，当前 Turn 可继续使用内存结果。WAL 定位为 `conversation_id + turn_id + model_turn + call_id`；`worker_run_id` 只作执行权围栏。
- Tool WAL 是工具恢复依据，不是工具执行成功门禁，也不声称覆盖所有执行窗口。checkpoint 保存会话/Turn 交付材料；恢复时读取 checkpoint，再结合 WAL 与工具领域记录判断。探测无法确认时不重复发出，返回未知结果说明；只读查询按集成规则有限重查。
- Harness 在 ReAct Loop 返回后调用一个面向结果的持久化交付接口。接口按 `none/report/handoff/failed` 处理 Turn、Investigation、`investigation_turns` 和 `active_investigation_id`。在一个交付事务中有业务必要性的写入必须整体成功或回滚；事务提交后事件发布失败不回滚已提交数据。持久化组件不管理 Harness 内存状态、执行控制流或能力装配。
- 取消采用条件更新和执行权围栏：单独取消 Turn 不改变 Investigation；显式取消 Investigation 可同时取消当前 Turn，但两类状态分别记录。取消后的 Investigation 不接受新 Turn，迟到结果可以保留在 Turn 历史但不能恢复或完成该 Investigation。
- 生产 Worker 只消费会话 Turn，不加载旧 LangGraph 调查执行器。旧调查的报告、问题、证据和历史回执保留读取；不再接收绑定旧问题的回答或重新排队。切换时先按受监督退出合同确认旧执行者已退出；未完成旧调查明确结算，不尝试重做。RCAEval 仍在隔离数据库使用独立 Worker 和报告合同。

本轮生产工具迁移覆盖 Tempo、Prometheus 和 Loki。TCP/TLS 与 HTTP health 的生产接入及对应的生产恢复场景暂缓，不作为本轮交付门槛；保留既有历史读取和审批记录，这不代表新生产 Tool Set 支持主动探测。上述其他恢复规则仍适用。

本节不宣称上述重构已运行验收；验收以 Issue #64 的测试决议为准。

本次协议决议见[方案 A 如何交接执行权并保持检查点与业务一致](https://github.com/Chenhaja/FaultLens/issues/7)；原型证据及选择见[验证 ToolNode 与独立任务的部分工具结果恢复粒度](https://github.com/Chenhaja/FaultLens/issues/13#issuecomment-7372446504)。
