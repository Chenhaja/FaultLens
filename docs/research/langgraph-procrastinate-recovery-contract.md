# FaultLens 检查点恢复与队列事务交接能力核查

核查日期：2026-12-03。性质：官方文档与固定源码研究，不是实现说明、版本锁定或运行验收。研究由后台代理完成，主会话依据其返回的核查结果整理落盘；未安装组件、运行实验、提交或推送。

关联研究票：[查证 LangGraph 与 Procrastinate 的持久恢复和事务交接能力](https://github.com/Chenhaja/FaultLens/issues/12)。支持决策：[方案 A 如何交接执行权并保持检查点与业务一致](https://github.com/Chenhaja/FaultLens/issues/7)。

标记：**【事实】**为一手资料支持的行为；**【项目责任】**为不能从组件能力直接推导的要求；**【候选方向】**为研究时的讨论方向；**【待验证】**不能视为已满足。后续用户已批准原生独立 task、先业务保存再图引用及有限自动恢复等协议，当前设计以 ADR 0002、ADR 0004 和[执行协议决议](https://github.com/Chenhaja/FaultLens/issues/7)为准；下文候选与未决项保留研究时的事实背景，不据批准宣称验证通过。

后续一次性原型已在用户授权下运行，独立于本文的只读研究阶段：[验证 ToolNode 与独立任务的部分工具结果恢复粒度](https://github.com/Chenhaja/FaultLens/issues/13)。本地代码为 `prototype/recovery_probe.py`，首轮原始记录为 `.scratch/PROTOTYPE-recovery-yrlv1axg/result.json`。该实验仅覆盖 SQLite、模拟工具及指定进程退出窗口，不覆盖 PostgreSQL、队列交接或完整可靠性验收；实验细节和结果以原型票为准。

## 1. 结论

- 【事实】LangGraph 提供 checkpoint 与 pending writes；成功的独立图任务的已持久结果可以在恢复时复用。但默认 ToolNode 内部的普通并发工具调用，不能直接视为独立的持久化任务。[L1][L2][L3]
- 【事实】Python `durability="sync"` 在下一执行步开始前等待检查点保存；这不消除外部调用完成到结果持久保存之间的未知窗口。[L1][L3]
- 【事实】Procrastinate 支持通过显式外部连接，使业务写入与 defer 入队进入同一事务；同库、同连接池本身不具备此保证。[P1]
- 【项目责任】尚无依据宣称 LangGraph checkpoint、业务证据、补充采纳位置及队列操作自动联合提交。需要明确可恢复交接协议并运行验证。[L4][P1]
- 【事实】Procrastinate stalled job 需要显式维护与重排；heartbeat 超时不证明旧执行进程已经退出。队列领取互斥不能替代旧执行者对业务和检查点写入的隔离。[P2][P3]
- 【事实】取消是合作式机制，不保证撤回外部已发出的请求；业务取消终态和取消后不复活仍由项目保证。[P4]

## 2. 查证基线

| 对象 | 本次核查版本或固定点 |
| --- | --- |
| LangGraph Python | `1.2.25`；源码 `c8a9bdda08070810f3f138f7d8f86236adc9a3bd` |
| langgraph-prebuilt | 同仓固定点中的 `1.1.3` |
| langgraph-checkpoint-postgres | 同仓固定点中的 `3.2.1` |
| LangGraph 官方文档 | `fd3000646c9a1b1372629d57790f372f4aad31b0` |
| Procrastinate | `3.12.0`；源码 `0a47a4c1a6b56161cabef6d44cbe15d401f2fb58` |

以上是研究快照，不代表项目已经选择、锁定或安装这些版本，也不构成兼容性验证。

## 3. LangGraph：模型响应轮不等于检查点粒度

### 3.1 checkpoint 与 pending writes

【事实】检查点记录图执行状态；pending writes 支持保留同一 super-step 中已成功任务的写入，在其他任务失败后的恢复中复用。Functional API 中明确包装的 task 也具备结果恢复机制。适用前提是相应结果已被可靠持久化；不能仅凭函数已经返回就断言数据库已经提交。[L1][L3]

【项目责任】FaultLens 的“模型响应轮”是业务术语，包含一次模型响应及其整批工具调用。它与图的 super-step、节点或 task 不是天然一一对应。必须根据实际图结构确定恢复粒度，不能将业务轮次直接等同于框架检查点。[L1][L3]

### 3.2 默认 ToolNode 的部分结果限制

【事实】核查版本的默认 ToolNode 在内部使用 `executor.map` 或 `asyncio.gather` 收集工具调用结果，然后整体返回节点输出。内部并发不等于独立图任务；不能据 pending writes 文档推导“同一 ToolNode 中每个已完成工具都可单独恢复”。[L2]

【候选方向】优先让每次工具调用具有框架可识别的独立持久化任务身份，验证一批调用中部分完成后的结果复用；不先自建逐工具恢复引擎。具体如何组合图 API、task 与工具执行，需要做结构和版本适用性核查及实验，不认为加一个装饰器就已经解决全部交接问题。[L1][L3]

【设计澄清】持久化粒度与工具依赖顺序是两个问题。默认同批并发执行不能仅靠调用列表排列来保证依赖顺序；“先取得结果，再由 Agent 决定下一调用”可以跨模型响应轮表达。采用独立持久化任务也不会自动建立依赖，不能因此把自主调查路线固化为预写的业务步骤。[L2][L3]

### 3.3 durability 与未知结果窗口

【事实】`sync` 在下一 step 开始前等待 checkpoint 持久化；`async` 在执行下一步时异步保存，存在崩溃丢失最近进展的窗口；`exit` 不提供运行中每一步的持久恢复保证，不适合作为本项目轮内崩溃恢复的依据。[L1]

【事实】task 的执行和结果记录仍有持久化间隙；耐久执行不保证外部副作用恰好执行一次。恢复和重放须注意 task 划分、序列化、调用顺序及幂等要求。[L3]

【项目责任】外部已完成但结果未保存时，标记为完成情况未知，不视为未执行，也不伪造成功。只有明确允许重复的调用才能按适用规则有界重做。新查询不能冒充上次未保存的观测。[L3]

## 4. Procrastinate：入队事务、领取与失联处理

### 4.1 业务写入与入队

【事实】官方外部连接接口允许通过 `configure(connection=conn)` 在指定连接上执行 defer，由调用方负责事务提交，文档包含同步与异步使用方式。必须使用所选 connector 支持的实际连接类型与对应调用路径。[P1]

【项目责任】业务状态与入队若需要原子提交，必须显式落入同一事务。共享 PostgreSQL 实例或 pool 不是同事务的替代证明；连接作用域和失败回滚都应验收。[P1]

### 4.2 Worker 崩溃与重复领取

【事实】Worker 崩溃可能让 job 停留在 `doing`；官方提供查询 stalled jobs 并调用 `retry_job` 的维护方式，而非仅因存在 heartbeat 就自动完成调查恢复。[P2]

【事实】领取 SQL 提供正常竞争下的领取保护，但心跳过期不是进程死亡证明，也不为项目业务写入和 checkpoint 自动提供旧尝试隔离。[P2][P3]

【候选方向】首期单 Worker，仅在确认旧执行进程退出后安排恢复；不要求旧进程可能仍活着时自动接管。确认依据、启动时如何识别待恢复调查、重排责任与失败可见性仍待设计。未来多 Worker 必须重新落实跨进程领取、并发与接管保证，不宣称直接扩容即可成立。

### 4.3 取消与 abort

【事实】abort 依赖执行配合；同步任务可能不合作，异步取消也可能被屏蔽或捕获。队列取消不等于撤回远端请求或已经达到调查业务终态。[P4]

【项目责任】接受取消后不能启动新的模型或工具调用；晚到结果不能使调查正常完成或复活。业务状态门禁、执行交接及取消竞争需要项目验证，不能只看 job 状态。[P3][P4]

## 5. 检查点、证据与业务状态的交接缺口

【事实】PostgreSQL saver 有其写入与连接接口；Procrastinate 有外部连接事务接口。这些接口分别存在，不足以证明完整图执行、业务证据和入队操作具有统一事务合同。[L4][P1]

【项目责任】后续协议至少需回答：

1. 哪个检查点可以作为原调查继续执行的可靠依据？
2. 该检查点依赖的证据、工具结果和补充采纳位置是否完整且相互匹配？
3. 工具已完成但 checkpoint 未推进时，如何复用保存结果并避免重复采纳？
4. 等待问题已发布、回答到达、重新入队之间如何避免漏唤醒？
5. 完成提交与补充接收如何建立一致先后边界？
6. 接受取消与正在保存结果、重新入队、恢复之间如何协调？

这些是待决协议问题，本文不预先指定跨组件大事务或另建通用执行引擎。

## 6. 与最新资源及安全决议保持一致

依据[调查预算与数据安全如何成为程序强制边界](https://github.com/Chenhaja/FaultLens/issues/8#issuecomment-7371107127)，首期不建设通用调查总时长、总请求次数、总费用或累计数据量预算，也不建设恢复额度账本。

恢复与重做仍须检查当前授权，遵守单次超时、返回量和并发等局部保护；主动探测的每目标／每调查次数与频率等专项限制不能因重试或恢复重置。取得且允许留存的证据经过必要敏感内容处理后完整保存，不为节省存储再次截断。“有界结果”首先指获取有界，不意味着对已取得的合规数据二次丢弃。

## 7. 建议的一次性验证，不在本次执行

| 实验 | 应核对的结果 |
| --- | --- |
| 默认 ToolNode 与独立持久化任务结构对照 | 同批工具部分完成后中断，哪些结果确实已提交，恢复时实际重做哪些调用 |
| 业务写入与 defer 同事务 | 提交与回滚分别验证状态和队列 job 同时存在或同时不存在，排除只共享 pool |
| 崩溃窗口 | 模型返回未保存、部分工具完成、证据已保存但 checkpoint 未推进、等待或完成交接时中断，均能识别可靠位置与未知结果 |
| 取消与输入竞争 | 覆盖取消／恢复、回答／重新入队、完成／补充；接受取消后不能继续正常推进 |

实验需要另行明确授权、版本和最小范围。本次仅研究，不声称上述实验已经通过。

## 8. PostgreSQL 四组可行性实验实测（2026-12-04）

本节为用户授权后新增的本地运行证据，不改变上文只读研究的历史性质。代码：`prototype/postgres_feasibility_probe.py`；顶层版本约束：`prototype/requirements-postgres-probe.txt`。使用 Conda `faultlens` 环境并通过 `python -s` 禁用用户级包，模型与工具均为模拟，不调用真实 LLM。

### 实测环境与隔离

- PostgreSQL 18.3；LangGraph 1.2.25、checkpoint 4.3.2、Postgres saver 3.2.1、langchain-core 1.8.5、Procrastinate 3.12.0、psycopg/binary 3.3.9、pool 3.3.3，Python 3.12.16。
- 专用数据库 `faultlens_feasibility`；每轮独立业务、checkpoint 和队列 schema，真实运行 saver setup 与 Procrastinate 初始化，不写入其他数据库业务对象。schema 和原始记录均保留，不自动清理。
- 凭证只从临时进程环境读取，不保存在代码或产物中。测试子进程自行退出，仅管理本次启动的进程，不停止 PostgreSQL 或其他程序。
- 发现原环境可读取用户级 checkpoint 4.0.3，与 LangGraph 依赖要求不符；新环境隔离用户包并固定 4.3.2 后，两轮 `pip check` 均通过。研究快照、历史结果和当前解释器版本不可互相替代。

### 两轮结果

两轮均完成四组，每轮 **61 条自动断言通过**、父进程退出码 0。预设崩溃退出码 73 和材料缺失失败码 1 也属于必须匹配的断言，不能将其解释为所有子进程都正常结束。

| 组 | 实际核对内容 | 结果 |
| --- | --- | --- |
| A | 正常对照；独立连接确认 fast 完整 pending write 已提交后退出，恢复原 thread；模型和 fast 各 1 次，slow 启动 2 次，完整工具消息及调用身份匹配 | 两轮通过 |
| B | 材料与完成记录先提交、task 返回前退出；恢复精确复用原材料且不再次观测；相同参数新调用 ID 新观测；材料缺失明确失败且不观测 | 两轮通过 |
| C | 回答、queued 与真实 defer 绑定显式同连接事务；提交前独立观察不可见，全部提交及两种回滚正确；真实 worker 仅执行提交案例 | 两轮通过 |
| D | `pg_blocking_pids` 确认真行锁等待；回答/取消、补充/完成两种顺序；真实 worker 收到 9 次投递，只有有效唤醒启动一次模拟模型/工具，重复、旧身份及非可运行状态不复活 | 两轮通过 |

D 组使用最小状态协议：取消动作直接模拟已收敛的取消状态；完成动作模拟正式完成门禁；完成后的补充以空调查归属留存。它不实现完整 cancelling 清理、报告交付或普通会话接收。worker 的模型/工具是独立审计事件计数，不代表实际 LLM/工具集成。

原始产物位于：

- `.scratch/postgres-feasibility/20261204T084713_de13341af7/`
- `.scratch/postgres-feasibility/20261204T084920_539a177a8d/`

每个目录保留 `result.json`、`assertions.json`、完整版本、子进程输出/退出码、完整工具消息、pending writes、锁屏障与数据库审计。数据库 schema 以前缀 `fl_20261204t084713_de13341af7_` 和 `fl_20261204t084920_539a177a8d_` 加 `biz` / `cp` / `queue` 区分。此前缺少凭证的初始化失败另留在 `.scratch/postgres-feasibility/20261204T084022_c366ba57b1/`，不计为成功轮次。

### 结论边界

这些证据解除本次四组最小探针针对的组件组合与短事务门禁疑点，**不等于整个首期设计已收口或产品可靠性已通过**。尚未覆盖完整生命周期、模型响应保存与补充采纳标记修复、快速回答/等待交接、worker 领取后崩溃及 stalled job 回收、数据库故障、取消后的在途结果、完整报告发布、HTTP/SSE、真实诊断质量、多 Worker 活执行者接管或外部副作用恰好一次。checkpoint 与业务数据仍为分开提交，不因同处 PostgreSQL 而宣称联合事务。

开工前与实现后两道门、产品必验范围及安全硬门槛以[最终验收决议](https://github.com/Chenhaja/FaultLens/issues/10#issuecomment-7406784467)为准，本文只保存组件研究和局部实测依据，不另维护一份验收合同。

重跑时从环境提供 PostgreSQL 凭证后执行：

```bash
conda activate faultlens
python -s prototype/postgres_feasibility_probe.py
```

每次新建 schema 并保留数据；仅适用于已授权的本地专用实验库。

## 9. 一手来源

- [L1] [LangGraph 官方：checkpoints、pending writes 与 Python durability](https://github.com/langchain-ai/docs/blob/fd3000646c9a1b1372629d57790f372f4aad31b0/src/oss/langgraph/checkpointers.mdx)
- [L2] [ToolNode 固定源码：内部并发与整体返回](https://github.com/langchain-ai/langgraph/blob/c8a9bdda08070810f3f138f7d8f86236adc9a3bd/libs/prebuilt/langgraph/prebuilt/tool_node.py#L815-L882)
- [L3] [LangGraph 官方：Functional API、task 恢复及幂等限制](https://github.com/langchain-ai/docs/blob/fd3000646c9a1b1372629d57790f372f4aad31b0/src/oss/langgraph/functional-api.mdx)
- [L4] [AsyncPostgresSaver 固定源码：写入与连接接口](https://github.com/langchain-ai/langgraph/blob/c8a9bdda08070810f3f138f7d8f86236adc9a3bd/libs/checkpoint-postgres/langgraph/checkpoint/postgres/aio.py)
- [P1] [Procrastinate 官方：外部连接及同事务入队](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/production/external_connection.md)
- [P2] [Procrastinate 官方：stalled jobs 与显式重排](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/production/retry_stalled_jobs.md)
- [P3] [Procrastinate 固定源码：领取、重试与取消 SQL](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/procrastinate/sql/schema.sql)
- [P4] [Procrastinate 官方：cancel／abort 语义](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/advanced/cancellation.md)
