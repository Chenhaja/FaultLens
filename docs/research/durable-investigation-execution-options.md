# FaultLens 调查任务持久化执行方案评估

评估日期：2026-12-02。性质：前台研究和方案建议，不是已批准架构、实现说明或性能测试报告。

2026-12-03 决议同步：首期架构已由 ADR 0002 确认；资源及安全边界以 [issue #8 最终决议](https://github.com/Chenhaja/FaultLens/issues/8#issuecomment-7371107127)、主报告 §3.1 及 ADR 0001 为准。本文撤回此前针对 FaultLens 的通用预算账本、费用预留、总时长／总请求数／费用门禁建议，保留有限错误重试与恢复次数、局部调用保护及主动探测专项限制；第三方超时、重试和历史容量事实不变。下文仍是路线比较，不代表已实施或验收。

2026-12-03 执行协议后续决议：以 ADR 0002、ADR 0004 和[方案 A 如何交接执行权并保持检查点与业务一致](https://github.com/Chenhaja/FaultLens/issues/7)为当前合同。已确认单 Worker，确认旧执行进程退出后自动核对恢复，无可靠位置则失败，不从头重跑，不要求活执行者超时接管；一 job 一执行尝试，领取后检查业务状态，复用 Worker 调查并发配置，工具并发另限，不另建名额表。工具选原生独立持久化 task；先同业务事务保存结果、合规证据及调用完成记录，再交给图保存，按稳定逻辑调用身份恢复复用；未知完成情况不视为未执行。补充绑定冻结请求并在完整响应可靠保存后确认纳入；先保存问题与续跑位置再发布等待，回答/排队/入队同事务；同调查行锁加短事务协调补充、取消和最终报告登记，取消后在途合规材料可存但不推进。具体细节以决议及 ADR 为准。

以上覆盖本文 §4.3 的节点/task 备选、§4.5 的历史事务/发件箱备选、§13 E5 中超出首期的活执行者接管实验要求及 §14 的单 Worker 待确认表述；不要求实现额外发件箱或完整多 Worker fencing。后续 `prototype/recovery_probe.py` 在 SQLite、模拟调用及指定进程退出窗口验证了独立 task 的单工具结果复用，见[原型决议与证据](https://github.com/Chenhaja/FaultLens/issues/13#issuecomment-7372446504)。该实验不改变本文原研究未运行的历史事实，也未验证 PostgreSQL、业务/检查点/队列交接或完整恢复协议。

本次读取了《FaultLens调研报告》§3.1（并参考其相邻已确认要求）和根目录 `GLOSSARY.md`。下文沿用调查任务、证据、处置建议、恢复判据与恢复验证等术语。没有安装依赖、运行项目、执行验收实验或提交代码；没有修改上述输入文件。本文是本次唯一业务成果。

标记约定：**【事实】**是已读官方资料或固定源码支持的能力；**【建议】**是针对 FaultLens 的设计选择；**【缺口】**是组合后仍须实现或验证的部分；**【未核查】**不视为具备保证。来源编号见文末。

## 1. 结论先行

### 1.1 有条件优先建议

**【建议 A】先对 LangGraph Python 库＋Procrastinate＋PostgreSQL 做最小验收，而不是立即实施整套平台。** 前提是首期接受：一个实际领取调查工作的 Worker 进程，在其中设置调查并发 C；故障后允许短暂停顿和有限恢复，不要求多 Worker 实时接管。API 与 Worker 仍然来自同一 Python 工程、分进程运行。这样不需要独立消息代理，队列的入库、领取、延时再安排、通知和心跳复用成熟组件；LangGraph 只负责 Agent 执行状态。其代价不是“零恢复代码”，而是仍要补齐有限的失联任务再安排、业务取消与局部调用门禁，以及业务记录和检查点之间的一致性。[P1–P6][L1–L3]

**这不是无条件选型通过。** 特别是：

- Procrastinate 心跳能帮助发现失联 Worker，但失联任务不会只因存在心跳就自动继续；官方提供的是查询 stalled jobs 后由周期任务安排重试的做法。[P3]
- LangGraph 检查点不会主动找 Worker 执行；必须由队列重新调用同一调查对应的图。[L1][L2]
- 单 Worker 的并发参数不等于可任意扩容后的全局上限；故障切换期间出现两个活进程、旧进程恢复、检查点陈旧写入，必须作为阻断验收项，不能靠“通常只有一个”掩盖。
- 首期 FIFO 指“按已入队且符合执行条件的顺序安排”，不是 HTTP 请求到达顺序、第一条外部 HTTP 实际发出顺序或完成顺序。严格跨 Worker FIFO 不能从 `ORDER BY ... SKIP LOCKED` 推导出来。[P5][P6]

**【建议 C，条件升级】若用户不接受上述单执行单元边界，或后续需要多 Worker 故障接管、长时间等待人工确认和持久化编排，优先重新评估 Temporal Python。** 它把任务唤醒、历史恢复、Activity 超时和重试放在一个执行系统中，减少手工恢复机制；但要多维护一个 Temporal 服务，并学习确定性重放、Activity 边界和历史兼容。仍须为“调查级全局 C＋FIFO 准入”设计业务策略，不能把 Activity Worker 的并发参数当作调查并发。[T1–T9]

**【建议 B，已有基础时采用】LangGraph＋Celery/RabbitMQ 不作为没有既有运维基础的默认首选。** 它具备成熟分发能力，但比 A 增加消息代理、跨系统交接和确认参数；也没有替代 LangGraph 检查点或消除重复执行。若团队已有 RabbitMQ/Celery 的部署、告警、死信与排错经验，B 才更有吸引力。[C1–C5][R1–R3]

没有必要再扩大候选清单；本次三条均有可表达需求的路径，但没有一条仅靠默认参数覆盖全部要求。

### 1.2 三条路线的直观取舍

| 路线 | 成熟组件真正接管的部分 | FaultLens 仍须负责 | 不适合选它的反例 |
| --- | --- | --- | --- |
| A：LangGraph＋Procrastinate | PostgreSQL 队列领取、排队/延时、通知/轮询、Worker 心跳、队列取消机制；图检查点 | 分类调用重试和局部资源保护；失联任务的有限再安排；业务取消和证据；陈旧执行隔离；多实例全局准入若未来需要 | 把 heartbeat 超时当作“原进程已死”的证明；计划直接加多个 Worker，却声称全局 C 与严格 FIFO 不变 |
| B：LangGraph＋Celery/RabbitMQ | 消息分发、确认/重投；Celery 调用重试及部分进程丢失重试；图检查点 | 业务状态与发消息交接；重复领取保护；局部限制/取消/证据；调查级全局限制 | 只开 `acks_late` 就声称不丢且只执行一次；把 revoke 当作已取消远程 HTTP；重投时从图入口重新调查 |
| C：Temporal Python | 持久化工作流历史、任务唤醒、定时器、Workflow 重放、Activity 超时/重试/心跳与取消请求 | 单逻辑 Agent 决策、工具权限、局部资源与安全规则、证据、外部调用幂等/不确定性；调查准入策略 | 在 Workflow 内直接访问模型和数据库；每个 Activity 内再跑整条可恢复 LangGraph，再叠 Celery；把历史当日志仓库存原始遥测 |

表中组件能力依据 [P1–P6][L1–L3][C1–C5][R1–R3][T1–T10]；适配判断与反例均为本次建议，不代表已测结果。

## 2. 先把三层状态分清

**【建议，共同原则】这三层可以共用一个 PostgreSQL 实例，但不能混成一个状态字段，也不能声称某个库自动拥有另外两层。**

| 状态层 | 需要回答的问题 | A 的权威记录 | B 的权威记录 | C 的权威记录 |
| --- | --- | --- | --- | --- |
| 任务分发/领取 | 谁负责唤醒？消息或 job 是否已领取？是否需要再次安排？ | Procrastinate jobs/workers/events，配合有限的失联恢复策略 | RabbitMQ 消息和 ack；Celery 请求/重试状态；业务库另存交接记录 | Temporal Service 的任务、历史、计时与 Activity 状态 |
| Agent 可恢复执行状态 | 下一步在哪里？哪些调用结果已确认？还有哪些工作未完成？ | LangGraph 持久化 checkpoint/pending writes，绑定稳定 thread_id | 同 A；Celery result backend 不能替代 | Workflow history 重放恢复出的业务执行状态；Activity 完成结果和心跳 details；不需要另加 LangGraph checkpoint |
| 业务事件/证据 | 用户看到什么？何时取消？用了哪些证据？谁确认判据？ | FaultLens 业务表/有界快照 | 同左，非 Celery events/结果后端 | 同左，非把 Temporal history 直接当产品数据库 |

【事实】LangGraph 的 checkpointer 持久化线程图状态；Store 是另一种应用数据存储，不等于业务证据模型。Procrastinate events 记录其 job 状态变化。Temporal history 用于执行恢复，包含输入、结果等执行记录。这些均不自动成为 FaultLens 的故障事件、证据或恢复判据。[L1][L2][P5][T2]

【建议】业务层至少独立表达调查状态、取消请求/完成时间、调用记录、证据元数据、报告、处置记录和判据确认版本。保存 `task_id` 到 `job_id/thread_id` 或 `workflow_id/run_id` 的映射。浏览器只订阅或查询业务进度，不拥有后台任务生命周期。

【建议】业务事件提供可解释摘要和引用，不保存模型内部思维链。图状态和工作流输入同样应排除内部思维链、连接密钥和无限增长的遥测内容。

## 3. 核查基线与证据强弱

### 3.1 版本快照

以下为 2026-12-02 通过官方 GitHub Release API 实际查到的 latest 发布标签；“latest”仅指当次 API 返回，不保证文档 main 与每个发布包完全同版，也不等于已经确定可共同安装。

| 组件 | 当次 Release API 返回 | 必要源码固定点 | 本次使用方式 |
| --- | --- | --- | --- |
| LangGraph | `1.2.25`，2026-12-01 发布 | `c8a9bdda08070810f3f138f7d8f86236adc9a3bd` | Python 库；该标签的核心包 pyproject 版本为 1.2.25 |
| langgraph-checkpoint-postgres | 未单独查询其 latest | 同上单仓标签中的包版本 `3.2.1` | 独立适配包，不把 LangGraph 版本当作适配包版本 |
| Procrastinate | `3.12.0`，2026-11-19 发布 | `0a47a4c1a6b56161cabef6d44cbe15d401f2fb58` | 读取固定版本文档、SQL 与 Worker 源码 |
| Celery | `v5.7.0`，2026-11-05 发布 | `6fcdbf904d410749ad7676d8ff6b1b25d6e19675` | 注意 5.7 新增配置，不把旧版行为照搬过来 |
| RabbitMQ | `v4.4.1`，2026-11-16 发布 | 本次没有逐条核对 broker 实现 | 队列和确认语义主要依据官方文档固定修订；未做与该版本的配置兼容实测 |
| Temporal Python SDK | `1.37.0`，2026-11-24 发布 | `83f91fdfc1a08279f7298788ea15617374a43989` | 读取 README、Worker 与 Activity API 源码 |
| Temporal Server | `v1.32.2`，2026-11-02 发布 | 未审计 Server 全部实现 | 自托管部署候选；未做 SDK/Server 组合兼容实验 |

版本和固定点来源：[V1–V6]。核心 LangGraph 要求 Python ≥3.10；本次 Procrastinate 与 Temporal SDK 标签要求 ≥3.11，故**【建议】如开始验收，使用统一且满足各包约束的 Python ≥3.11 环境，再锁依赖**；不是本次已安装或已验证的兼容矩阵。[V1][V2][V4]

### 3.2 官方文档来源与访问限制

已读官方 GitHub 文档固定修订：

- LangChain 文档：`fd3000646c9a1b1372629d57790f372f4aad31b0`。
- Temporal 文档：`ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1`。
- RabbitMQ 文档：`111f01627efeabe1566c1e45fc25be7bd4824557`。
- Procrastinate 和 Celery 文档与上述固定发布标签一同读取。

本次直接访问 Procrastinate Read the Docs、LangChain 文档站和 Celery 文档站时遇到访问安全验证失败，未绕过访问限制；改用可正常读取的官方 GitHub 仓库作为独立来源。网页搜索没有提供可用于论证的正文。没有引用第三方博客替代关键保证。固定文档修订反映评估时可读内容，不意味着文档中新功能必然存在于任意旧包；关键 API 尽可能另查固定版本源码。

## 4. 路线 A：LangGraph 持久化＋Procrastinate/PostgreSQL

### 4.1 部署单元与组合必要性

**【建议 A】首期结构如下。框中是进程或持久化服务；同一个 PostgreSQL 实例内按组件隔离表、迁移与权限，不表示同一事务。**

```text
浏览器 ──HTTP/可重连进度──> [FaultLens API 进程]
                                  │ 创建任务/请求取消/读取结果
                                  ▼
                         [PostgreSQL 持久化服务]
                         ├─ FaultLens 业务/证据表
                         ├─ Procrastinate 队列/心跳表
                         └─ LangGraph checkpoint 表
                                  ▲
                                  │ 原子领取/通知+轮询/读写检查点
                         [调查 Worker 进程，唯一领取者]
                         ├─ Procrastinate 并发 C
                         ├─ LangGraph 单逻辑 Agent 循环
                         └─ 受控模型/工具适配器 ──> 模型、已有观测系统

                         [轻量维护进程，独立维护队列]
                         └─ 用 Procrastinate 周期任务 API
                            发现失联、核查终态/执行权/恢复次数、有限再安排
```

【建议】维护进程复用同一工程与 Procrastinate，不自建通用定时/恢复引擎；它不执行调查，也不占用调查并发 C。若只在满载调查 Worker 内跑维护任务，维护可能被长调查饿死；若全部 Worker 停掉，必须由部署管理重新拉起相应进程，库不会凭空启动操作系统进程。可以在调查 Worker 启动时做同样的有限核查，不等于保证进程零停机。

【事实】Procrastinate 负责 job 交接；LangGraph 负责图状态检查点。因此两者不是两套调查工作流：队列任务只做“按调查 ID 驱动一次开始/恢复”，不在 Procrastinate 再把指标、日志、分析等拆成另一套 chain。LangGraph 不承担进程外唤醒，Procrastinate 不理解图中哪个工具已完成。[P1][P5][L1][L2]

### 4.2 领取、通知、锁与 FIFO

【事实】3.12.0 的 `procrastinate_fetch_job_v2` 使用 `FOR UPDATE ... SKIP LOCKED`，按 `priority DESC, id ASC` 选取到期且符合队列/锁条件的 job，并更新为 `doing`、记录 `worker_id`。SQL 中有同锁处于 doing 的唯一约束。Worker 通过通知和轮询获取工作；其 `_fetch_and_process_jobs` 循环先等待本地信号量，再 await 一次领取，然后启动执行。[P5][P6]

【建议】首期只设一种调查优先级、一个调查队列、一个实际领取者、并发 C，不对每条调查使用共同的全局 lock（那会把所有调查压成串行）。同调查去重可以使用独立的锁/业务唯一约束，但需理解 queueing lock 只约束特定排队状态，不能代替全生命周期幂等。[P4][P5]

【缺口】`id` 是分配顺序，不天然等于并发提交事务的确认顺序。若严格要求 API 已接受顺序成为 FIFO，以明确的事务内入队序号/序列化接受点定义顺序，并验证队列实际排序与它一致；不能把请求到达时间直接当库保证。单领取者、相同优先级、无额外阻塞的首期配置最接近当前要求。多领取者会跳过被锁行，严格跨 Worker 顺序仍需额外准入设计，不能在未验证前启用横向调查副本。

### 4.3 LangGraph 的可靠边界

【事实】使用持久化 checkpointer 编译图，并传稳定 `configurable.thread_id`。Python 的 `durability="sync"` 在后续步骤开始前提交检查点；`"async"` 在崩溃窗口可能丢最近写入；`"exit"` 不适合中途进程崩溃恢复。成功节点的 pending writes 有助于避免同一 super-step 内已成功工作重跑，但不是外部 HTTP exactly-once。[L1][L2][L3]

**【建议】每次模型调用和每次工具执行形成可单独确认的节点/任务边界。** 不要把完整动态 while 循环塞进一个巨大节点，否则只能恢复到这个节点之前。一个逻辑 Agent 可以反复执行“读取状态→模型选择工具/修订假设→校验→有限工具调用→记录结果→下一轮”，不需要多 Agent，也不需要按故障类型硬编码流程。

【事实】官方 Python 文档区分：`graph.invoke(input, config)` 是向线程提交新输入；错误后继续用 `graph.invoke(None, config)`；`interrupt()` 的人工回答用 `Command(resume=...)`；显式指定旧 checkpoint 回放会重新执行该点之后的节点。仅复用 thread_id 并不意味着恢复。[L2]

【建议】异步 Worker 使用对应 `ainvoke`/异步 Postgres saver，开始和恢复走不同分支；自动恢复从最新可靠状态继续，不带旧 checkpoint 做 time travel。图已结束则读取既有结果并补齐业务投影，不能因为队列重投再新增一轮调查。必须在接入时验证异步 API 与本次锁定版本的实参行为。

### 4.4 心跳、死 Worker 恢复与取消

【事实】Procrastinate 默认 Worker 心跳间隔为 10 秒；官方失联查询示例按最后心跳超过 30 秒判断，可配置。异常停止可能把 job 留在 `doing`，如果不采取动作可能永久停留。`get_stalled_jobs()` 发现候选后，由周期任务调用 `retry_job()` 再安排。官方警告不要使用仅按 job 已运行时长判断的旧式 `nb_seconds` 来误伤正常长任务。[P3][P6]

【建议】不要原封不动采用官方“所有 stalled job 都 retry”的演示。只对未取消、未终结、恢复次数未耗尽、当前授权及适用局部／专项限制允许、上次不确定调用允许重复的调查，增加恢复计数后安排恢复。恢复扫表/周期间隔和失联阈值需通过实验确定；心跳超时只是疑似失联，不是原进程已死亡的证据。

【事实】排队任务可 `cancel_job_by_id_async(...)`；对运行任务 `abort=True` 设置中止请求并通知/轮询 Worker。同步任务需合作检查 `context.should_abort()` 并抛 `JobAborted`；异步任务依赖 asyncio 取消。中止请求后的失败不会按原重试策略继续重试，但任意业务重发路径仍需自己的取消终态校验。[P1][P5]

【建议】优先异步 HTTP 适配器，保留异常并关闭在途连接；这不证明模型供应商/远端观测系统已经停止处理或计费。不能吞掉 `CancelledError` 后把调查写成正常成功。

### 4.5 不是“成熟队列已经解决”的地方

- **【缺口 A：陈旧执行隔离】** 固定 SQL 的 finish/retry 操作以 job ID/状态为主要条件，没有把本次尝试的 ownership token 作为业务写入的通用 fencing 条件。队列 lock 也不能取消一个已经在外部执行的 HTTP。心跳误判后重派，旧执行者可能继续写业务结果或图检查点；LangGraph Postgres saver 不能被假定替我们提供此类业务租约。[P5][L2]
- **【建议 A】** 首期把自动接管限制在能确认旧调查进程已退出的崩溃场景；不能确认的分区/假死先进入明确的“恢复受阻”，而不是盲目并行续跑。若验收要求这些场景自动接管，则须核实/实现 attempt epoch 对业务写入、调用许可及 checkpoint 写入的完整 fencing，或转向 C。只给业务结果表加版本号、却允许旧图继续写 checkpoint，不算解决。持有数据库会话锁也是选择之一，但旧连接未释放时就不得接管，不能同时声称立即恢复。
- **【缺口 A：事务】** 业务建单、队列 defer、checkpoint、证据提交不会因为使用同一数据库就自动原子化。官方 connector 文档仅说明连接方式和部分连接池复用；SQLAlchemy contrib 示例基于同步 Psycopg2，仅用于入队，不证明任意异步 ORM 与 defer 共用事务。[P7]
- **【建议 A】** 验收优先证明“业务建单＋入队”能使用选定 connector 的同一事务；否则采用有记录、可重发且幂等的业务交接/发件箱，并把待派发暴露给用户。checkpoint 与证据使用调用 ID/提交状态对账，不宣称跨组件一次提交。交接机制只解决提交缺口，不再扩展成自建任务调度器。

## 5. 路线 B：LangGraph＋Celery/RabbitMQ

### 5.1 部署与组合理由

**【建议 B】保留一个 Celery task 作为调查开始/恢复的适配入口；不再用 Celery Canvas 编一遍 Agent 工作流。**

```text
浏览器 → [FaultLens API 进程] → [PostgreSQL：业务/证据/发件箱]
                    │                     ▲
                    │ 或由轻量投递进程发布  │ LangGraph checkpoints
                    ▼                     │
              [RabbitMQ 持久队列] → [Celery Worker 进程/子进程池]
                                          └─ LangGraph → 受控模型/工具

可选：Celery 结果后端，仅服务任务诊断；不是调查状态或证据真源
```

【建议】没有必要为此默认再加 Redis。使用持久队列、持久消息与发布确认；按需配置死信及监控。API 业务事务和 broker 发布不是同一事务，发件箱/幂等交接不能省略。发布确认说明 broker 接受，不说明调查成功；消费者 ack 也不是业务数据与图检查点的联合提交。[R1][R2][C3]

### 5.2 ack、重投与有限恢复

【事实】默认提前 ack；`task_acks_late=True` 才把确认移到任务执行后。但即使 late ack，执行子进程被杀等场景默认仍可能确认；`task_reject_on_worker_lost=True` 可请求重新入队，官方明确警告可能形成消息循环。普通异常、超时和 Worker 丢失不是同一种路径。[C1][C3][C5]

【事实，5.7 特别注意】新增 `task_retry_on_worker_lost`：父 Worker 仍活着而池子进程死亡时，用类似 `Task.retry()` 的重新发送，适用 `max_retries/default_retry_delay`；优先于 `task_reject_on_worker_lost`，发送失败会退回后者的行为。它不覆盖整个 Worker/容器被杀，因为没有父进程留下来重发。[C3][C5]

【建议】验收两个明确场景，而不是混用名称：

1. **子进程丢失**：5.7 可优先验证 `task_retry_on_worker_lost` 的有限重试路径，并明确 reject 回退策略；不要无意把“重发失败”变成无限 requeue。
2. **整个 Worker/连接丢失**：依赖未 ack 消息重投；broker 的 redelivery 不一定增长 Celery 的 `request.retries`，所以有限恢复计数必须有持久业务约束，与总请求配额无关。RabbitMQ quorum delivery-limit 是最后的队列保护，不是调查恢复次数限制，命中后要能从死信/状态中明确失败。[C3][R1][R2]

【事实】5.7 的 `task_acks_on_failure`、`task_acks_on_timeout` 把旧的 `task_acks_on_failure_or_timeout` 拆开；关闭 failure ack 的语义与 timeout 的 requeue 行为不同，不能简单概括为“失败不 ack 就都会重试”。[C3]

【建议】消息只带调查 ID 与必要版本。task 领取后先检查业务取消/终态和执行权，再加载 LangGraph 最新状态。图已完成而 ack 丢失时，只补齐/读取已有结果然后确认消息；图未完成才恢复，不能重新传初始输入从入口再跑。工具调用重试由单调用策略处理，Celery 重试只表达调查驱动入口的暂时性失败/有限恢复，避免三层指数重试相乘。

【事实】RabbitMQ 对长时间未确认消费有确认超时机制；不能假设晚确认允许任意长调查占据 channel。实际 broker 配置、长调查的交接方式、单次调用超时和取消等待时间必须相容；FaultLens 不设整场调查总时限，不能靠虚构的总时限掩盖确认超时冲突，详见官方消费者文档；本次未以某个默认超时作为设计常量。[R3]

### 5.3 并发、FIFO 与取消

【事实】Celery Worker 的 concurrency 是该 Worker 池的并发，task rate limit 也是每 Worker 实例，不是集群总并发。预取数量通常是 `worker_prefetch_multiplier × concurrency`；late ack 配合 multiplier=1 可减少长任务提前预留，但不提供全局调查上限。文档中的 `worker_disable_prefetch` 有 broker 支持范围，不能直接假定适用于 RabbitMQ。[C1–C4]

【建议】如走 B，首期同样使用一个专用调查 Worker、固定池容量 C、不自动扩容，设置和验证低预取；只消费一种等优先级调查队列。多个 Worker 的容量相加，扩容和滚动重启可突破 C，必须另设全局准入或明确禁止重叠。

【事实】RabbitMQ 队列的 FIFO 是消息入队/投递层面的顺序；优先级、多个消费者和重投会影响观察到的顺序，不能保证调查完成顺序。Single Active Consumer 只约束消费者，不能自动把其内部 C 个执行槽变成严格的调查开始顺序。[R1]

【事实】`revoke` 向 Worker 广播撤销 ID，主要阻止未开始任务。运行中的任务默认不会因此停止；撤销列表在内存中，`--statedb` 可持久化但仍有过期和作用范围。`terminate=True` 是终止执行进程的最后运维手段，官方明确警告不应作为业务程序的常规取消接口。[C2]

【建议】业务库保存持久取消标记，工具门禁与所有恢复路径都检查它；revoke 仅作加速。同步阻塞 HTTP 不会被 revoke 神奇中断，应使用可合作取消的 HTTP/进程通信机制，设置短而明确的请求超时。若选 prefork，同一工程仍可以 API/Worker 分开，但 Worker 内的 HTTP 取消通知路径必须另验收，不能照搬 asyncio 单进程假设。

## 6. 路线 C：Temporal Python Workflow＋Activity

### 6.1 部署单元：开源自托管和 Cloud 是两种运营方式

**【建议 C】若采用本路线，Temporal 是唯一持久化编排引擎，不叠加 Procrastinate、Celery 或一整条 LangGraph 持久化图。**

```text
浏览器 → [FaultLens API 进程] ──SDK──> [Temporal Service]
                 │                          │ 持久任务/历史/定时器
                 ▼                          ▼
 [FaultLens PostgreSQL：业务/证据] ← [Python Worker 进程]
                                      ├─ Workflow：单逻辑 Agent 执行骨架
                                      └─ Activity：模型/工具/业务写入

自托管 Service：Temporal Server + 自有持久化数据库 + 可选 Web UI
Cloud：由 Temporal 托管 Service；API、Worker、证据存储仍由 FaultLens 运营
```

【事实】官方当前小型自托管文档允许一个 Server 进程同时运行内部 Frontend/History/Matching/Worker 服务，使用 PostgreSQL 保存执行与 Visibility 数据，不要求一开始就上 Kubernetes、Elasticsearch 或 Cassandra。这种单节点不高可用，停机时工作流等待服务恢复。开发用 `start-dev`/SQLite 不应被当作需要可靠保留任务的生产部署。[T8]

【建议】可以在物理上共享 PostgreSQL 实例，但 Temporal 管理自己的数据库/Schema，不能直接写其内部表，也不能假设与 FaultLens 业务事务原子提交。备份、恢复演练、容量监控、TLS/认证和版本升级仍有成本。Cloud 减少服务端运维，不消除 Python Worker 部署、证据治理、费用和数据出境/驻留评估。本次未核查 Cloud 具体套餐、报价、地区或 SLA，不据此作付费承诺。[T8][T10]

### 6.2 动态 Agent 循环与确定性并不冲突

【事实】Workflow 要可确定性重放：不能直接作普通网络 I/O、读取系统时钟、任意随机数或外部进程；使用 SDK 的重放安全时钟/随机接口。外部工作放在 Activity。Activity 参数和结果记录在执行历史中，恢复时重放已有结果而不是每次重新询问模型。[T1][T2][T9]

**【建议】表达方式如下，仅为结构，不是要实现代码：**

1. Workflow 保存调查上下文引用、已确认调用 ID、可解释决策摘要、有限重试／恢复次数和取消状态。
2. 调用“模型决策”Activity，返回结构化下一步（受控工具名称/参数、继续或结束、摘要）；模型在这个 Activity 内作非确定性调用。
3. Workflow 按已记录决策作权限/局部限制/状态判断，启动一个或少量受限并行工具 Activity；等待结果，记录证据引用，再发起下一轮模型 Activity。
4. 决策来自当前调查证据，不是按故障类别的固定分支。Workflow 是通用受控执行骨架；不会替 Agent 写根因或兜底报告。对未知工具、越权参数和结果缺失明确失败或有限反馈重试。

【建议】不建设通用预算查询、费用预留或账本 Activity。若模型结果未被 Temporal 确认、但供应商可能已经完成，仍然是未确认调用，不是确定性重放自动解决的事情；重做前检查当前授权、可重复性与适用局部／专项限制。

### 6.3 持久化、重试、心跳与取消的范围

【事实】Activity 需设置 `start_to_close_timeout` 或 `schedule_to_close_timeout`；前者约束单次 attempt，后者约束该 Activity 的总体时间。`RetryPolicy` 可配置 `maximum_attempts`、退避和不重试错误类别。心跳 timeout 可用于发现长 Activity 失联并按策略重试；heartbeats 可能节流，details 只保留已发送给服务端的进度，不是任意 Python 栈快照。[T3][T9]

【建议】显式设有限错误重试 attempts 和单次调用超时；取消、权限和配置错误不原样重试。不依赖默认重试上限。Workflow Task 的恢复/重放不应被当成新的收费模型调用；Activity 重试才可能重发外部请求。不设置整条调查总截止时间、调用／费用预算或收尾预留；无法继续且未交付完整报告时显式失败。

【事实】远程 Activity 要及时收到取消请求，需要配置 heartbeat timeout 并在执行期间调用 `activity.heartbeat()`。Python 支持 async、线程等 Activity 模式，各自取消行为不同。`ActivityCancellationType` 包含 `TRY_CANCEL`、`WAIT_CANCELLATION_COMPLETED` 和 `ABANDON`，固定 SDK 中默认是 TRY_CANCEL；默认不能被解释成已等待远端调用停止。[T3][T4][T9]

【建议】HTTP 密集型受控工具优先验收 async Activity，持续心跳和有限 HTTP 超时。业务取消先持久接受，再通过 Workflow 取消或有确认语义的消息停止后续调度；对在途 Activity 请求取消并等待有限的清理/超时。需要跟踪取消完成时，显式选择合适的等待策略，不用 terminate 代替正常取消。即使 Workflow 已取消，第三方服务仍可能继续处理已发请求；保留调用不确定性，不承诺远端停止或不再计费，不作费用预留。

【事实】Temporal 负责自己历史和任务状态的一致性；Activity 外部副作用仍应幂等。服务端不接受过期 Activity 完成结果，不代表外部 HTTP 已撤回。因此不能说“Temporal 保证工具实际只执行一次”，也不能反过来说“Temporal 跟普通队列一样必须手写一套 Workflow 租约恢复”。[T2][T3][T9]

### 6.4 全局调查 C 与 FIFO 不是默认能力

【事实】`max_concurrent_activities` 限制某 Activity Worker 收到的并发活动任务；`max_task_queue_activities_per_second` 是队列调度速率，不是调查并发。一个调查可含多次 Activity，等待中的 Workflow 也不一直占着 Worker 槽位。Temporal Task Queue 还可能多分区，官方明确其任务排序不等于 Workflow Executions 的排序。[T7][T9]

**【建议 C】如必须有跨 Worker 的调查级 C 和可审计 FIFO，可用一个持久化“调查准入 Workflow”保存待执行调查引用与已准入集合，通过受控消息接收入队/取消，最多启动 C 个调查 Child Workflow，并在孩子结束后释放名额。** 这只表达 FaultLens 的准入政策；持久消息、计时、崩溃恢复、取消传播交给 Temporal，不另写 SQL 租约引擎。不要让 API 分别同时写两份互不一致的队列；接受点以准入消息的有序持久化/确认约定为准，业务列表只是投影。[T4][T5][T6][T7]

**【缺口 C】该准入 Workflow 不是本次已查到的开箱即用全局信号量 API，更不是已验证模板。** 需验证消息接受顺序、重复提交去重、Child 结束通知幂等、取消释放名额、Continue-As-New、历史长度和版本升级。为了保持 C，不可因一个 Activity 暂时重试就释放整条调查名额；人工等待阶段建议退出活跃调查集合，确认后创建关联验证执行。此方案比“在任意 Worker 上设置 C”正确，但确实多了一段业务编排，不能包装成零开发成本。

### 6.5 History 负载、敏感数据与升级

【事实】Activity 输入/结果进入 history；恢复时历史传给 Workflow Worker，大历史会影响恢复。官方文档列出的保护上限是 51,200 events 或 50 MB，并在更早阈值警告；这些是文档默认保护值，不是 FaultLens 可用预算或吞吐承诺，实际服务配置与 Cloud 限制需分别确认。[T2][T10]

【建议】模型消息传有限上下文引用/必要内容，Activity 返回有界结构化决策、证据 ID/摘要；不把完整日志、完整时序库、密钥和长提示词历史不断复制进 history。快照留在业务证据存储中，history 只保留恢复需要的引用和最少数据。外置数据的保留期至少覆盖运行中 Workflow 的恢复需要。

【事实】Python SDK 支持 DataConverter/PayloadCodec 等机制；加密要由客户端/Worker 端配置，服务端并不会替所有 payload 做应用层脱敏。元数据、标识、搜索字段、错误和日志需另行治理，不能声称设置 codec 就隐藏了一切。SDK 1.37 README 已出现外置 payload 能力，但本次不把它当作已验证的证据库。[T9][T10]

【建议】不以通用调查预算限制历史长度；持续执行时评估 Continue-As-New，显式传递取消／终态防护、有限重试／恢复次数、仍适用的主动探测专项限制和未处理消息，不能因新 run 重置专项限制。工作流代码升级必须考虑重放，按官方 Worker Versioning/patching 方案验收；不是普通 Python 热更新即可。[T5][T6]

## 7. 各项要求的归属与缺口总表

下表中“业务”均指 FaultLens 应用职责，不是建议自建通用基础引擎。组件事实依据前述章节来源；具体落地方式均为本次建议。

| 已确认要求 | A：LangGraph＋PG 队列 | B：LangGraph＋Celery | C：Temporal | 所有路线都不能忽略的业务边界 |
| --- | --- | --- | --- | --- |
| Python 同工程，API/Worker 分进程 | API＋Procrastinate Worker | API＋Celery Worker/池 | API＋Temporal Python Worker，另有 Service | 工程共用模型/工具和校验，进程独立 |
| 单逻辑 Agent 动态循环 | 图条件路由＋模型节点＋工具节点 | 同 A；Celery 只驱动 | Workflow 循环＋模型/工具 Activities | 不按故障类型预编整条排查；不加多 Agent |
| 有限并发/超限持久排队 | 单调查 Worker C＋PG jobs | 单调查 Worker C＋RabbitMQ | 调查准入 Workflow/另验收的业务准入政策 | 单工具并发另设上限；API 无无限 create_task |
| 按入队顺序安排 | 等优先级＋单领取循环；多领取不保证严格 FIFO | 同队列/低预取近似；重投与池调度影响 | Task Queue 不保证调查 FIFO；需准入序列 | 定义接受点、符合执行条件与重试再次就绪顺序 |
| 页面断连继续 | 队列 Worker 与连接无关 | 同左 | Service/Worker 与页面无关 | 重连按持久事件游标读，不把 SSE 关闭当取消 |
| 排队取消＋运行取消 | cancel/abort＋业务标记 | revoke 加速＋持久业务标记＋合作中断 | Workflow/Activity cancel＋心跳/消息 | 分取消请求/完成，不正常成功；在途 HTTP 尽力而为 |
| 分类有限调用重试 | 单调用节点策略，队列只有限恢复 | 单调用策略，Celery 不叠整图业务重试 | Activity RetryPolicy 为调用重试主入口 | 关闭/约束 HTTP/模型 SDK 内建重试，避免放大 |
| 局部资源保护 | 单次超时、查询返回量、有界模型输入与工具并发 | 同 A；重投仍检查当前授权 | 单次 Activity／HTTP 超时及有界输入输出；并发另验收 | 不设调查总时长、总请求数、费用或累计数据量上限，无通用账本／预留；主动探测专项限制继续有效 |
| Worker 中断有限恢复 | stalled 检测＋有限再安排＋最新 checkpoint | ack/重投＋有限恢复计数＋checkpoint | Service 持久任务/历史＋Activity timeout/retry | 确认边界、允许重做和不能继续时明确失败 |
| 未确认调用允许重做才重做 | 调用记录＋checkpoint 对账 | 同左 | Activity 仍存在外部已完成但未确认窗口 | 只读也会重复收费／改变观测时间；检查当前授权和适用局部／专项限制，不建费用恢复对账 |
| 已取消不复活 | 恢复入口/调用/提交统一终态校验 | 不能只信 revoke/statedb | 不自动 retry 整个已取消 Workflow；新启动需业务校验 | 旧 ID 不重开；条件修复后关联新任务 |
| 有界证据和来源 | 业务证据表/快照；图中引用 | 同左，非 Celery events | 业务证据表/快照；history 引用 | 保留单位、截断、脱敏、时间、查询和目标 |
| 完整可恢复状态 | LangGraph checkpoint＋业务调用元数据 | 同左 | history＋Workflow 状态＋Activity 确认 | 证据/页面进度本身不能替代执行状态 |
| 人工外部处置后验证 | 业务记录＋新验证任务；可复用图 | 同左 | 业务记录＋关联验证 Workflow | 用户确认/修改判据后才验证；不是处置授权 |
| 不任意 shell、不自动处置 | 业务工具白名单 | 同左 | Activity 白名单，不把任意函数暴露给模型 | 参数/权限校验，副作用诊断转人工建议 |
| 告警与可选巡检演进 | 入口变为通知/API，周期任务可后评估 | 可接已有 broker，但不必遥测总线 | API/消息、必要时 Schedules | 不预设 Kafka，不摄取全部原始遥测 |

## 8. 执行、重试、恢复、取消：关键故障时序

### 8.1 正常执行：先持久接受，再异步推进

**【建议，共同】**

```text
用户提交
 → API 生成稳定 task_id，校验目标/映射/权限
 → 持久化 accepted/queued 与可靠交接记录
 → 返回 task_id（不能先返回“已入队”再丢掉交接）
 → 组件安排执行；Worker 获取执行权
 → 检查取消/当前授权/参数/局部及专项限制；不作通用额度预留
 → 保存 call_id、参数摘要/查询时间窗、attempt、开始状态
 → 模型决定下一步或受控工具取证
 → 证据快照与调用结果提交，保存来源
 → 检查点/Activity 完成被确认
 → 下一轮；结束时校验报告及证据引用
 → 持久化业务终态与可重连进度
```

【建议】A/B 在“证据已提交、checkpoint 未提交”之间用 call_id 对账，复用明确已确认结果，不能伪造一个成功 checkpoint。C 在“业务结果已写、Activity completion 未确认”之间也可能再次调用 Activity，利用同一逻辑 call_id 查到已确认结果后返回；不会因为选 Temporal 就原子提交外部业务库。

### 8.2 分类调用重试：不要把 Agent 换路当程序兜底

**【建议，共同】**

| 结果/异常 | 是否原调用重试 | 下一步与调用记录 |
| --- | --- | --- |
| 明确限流、暂时连接失败 | 分类有限退避，遵守适用 Retry-After | 保存尝试及错误，不扣通用调用配额或预留费用 |
| 超时/连接断开，远端是否已处理不确定 | 仅当工具可重复且通过当前授权和适用限制检查 | 固定原查询目标/时间窗，保留 unknown 状态和新 attempt；不把未知写成未执行 |
| 认证/权限错误、连接配置缺失、工具不支持 | 不原样重复 | 明确拒绝原因；Agent 可在原权限内调整策略、使用已有证据或提问 |
| 查询语法不合适、证据不足 | 不是机械重试 | 反馈给 Agent 动态修正或换路径，仍受授权及局部／专项限制 |
| 用户取消或恢复次数耗尽 | 禁止后续推进或自动恢复 | 写出取消或明确失败与已保存证据；不由确定性代码补根因 |
| Agent 必需结果/证据引用缺失 | 校验失败；仅可有限反馈重试 | 仍缺失则 fail-fast；不得程序拼一份假报告作为成功 |

【建议】调用重试只设一个主负责层：A/B 的单调用适配/图节点，C 的 Activity RetryPolicy。HTTP SDK 自动重试、图节点重试、队列重试和 Workflow 整体 retry 不可各自无约束地叠加。有限错误重试次数与恢复次数分别管理，不等于调查总请求配额。

【建议】不实现通用额度扣除、费用预留、总截止时间或跨恢复额度对账。重试与恢复继续经过当前授权、单次超时、返回量和并发等检查；主动探测专项次数／频率／并发／响应限制不能因重试、恢复或重新申请同一授权重置。人工等待释放执行名额，不调用模型或工具；无法继续且未交付完整报告则 `failed`，不由程序补写报告。

### 8.3 Worker 异常中断：三个路线不能写成同一故事

| 故障点 | A 的时序 | B 的时序 | C 的时序 |
| --- | --- | --- | --- |
| 领取后、第一次外部调用前进程死亡 | job 可能 doing；启动核查/维护发现失联→核实终态/旧执行者/恢复次数→retry→同 thread 最新 checkpoint | 未 ack 消息重投；子进程死亡另看 5.7 配置→业务有限恢复入口→同 thread 最新 checkpoint | Workflow Task 重放并继续；已持久安排的 Activity 由服务端继续交接 |
| 工具结果已确认，下一步前死亡 | 最新 checkpoint 应复用结果；若只在业务表确认则对账补齐图状态 | 同 A，重复 task 不从图入口重来 | 重放已记录 Activity 结果；不再次调用模型/工具 |
| 远端已处理，但本地未确认 | 调用 unknown→允许重复且通过当前授权和适用限制才重做；否则停止待核查 | 同左；消息重投不是重复许可 | Activity timeout/retry 仍可能重发；同样检查工具可重复性、当前授权与适用局部／专项限制 |
| 全部 Worker 都停了 | 没有进程就没有执行；拉起 Worker/维护后恢复 | broker 可排队，但无人消费；拉起 Worker 后继续 | Service 保留历史/任务，客户 Worker 回来继续；Service 自身停机还需其持久库可恢复 |
| 旧执行者恢复或晚返回 | 拒绝旧 attempt 对业务和 checkpoint 的写入；做不到则不得自动接管该场景 | 同左，并考虑 broker 重投造成重叠 | Temporal 管历史完成有效性；外部数据写入仍需逻辑调用幂等和终态保护 |
| 恢复后再次失败直至恢复次数耗尽 | 不再 retry；保留证据与错误，显式失败 | 不再 Task.retry/requeue；死信等运维状态必须落为可见业务失败 | Activity/调查有限策略耗尽后 Workflow 明确失败/业务失败；不无限重启整个 Workflow |

事实边界来源：[P3][P5][L2][C1][C3][C5][R2][T2][T3][T9]。表内具体门禁和终态处理是建议，不是现成组件已经替 FaultLens 实现。

### 8.4 显式取消：请求与完成必须分开

**【建议，共同业务语义】**

```text
用户明确取消
 → API 持久接受 cancel_requested（可审计、幂等）
 → 关闭后续调用许可；向对应执行系统发取消请求
 → 排队任务：不再被有效安排执行
 → 运行任务：尽力取消在途请求/等待有限超时
 → 结果即使晚到，也不能推进下一轮或写正常成功终态
 → 记录取消完成，保留既有证据及未确认调用说明
 → 任意重投/失联恢复/重复消息均先检查终态，不复活
```

【建议】业务任务锁/版本条件串行化“发放调用许可”与“接受取消”，并给许可稳定 ID；已经获准、已发出的调用视为在途，尽力停止。**一次读 cancel 标记后直接发 HTTP 并不能消除读后竞态；数据库提交与远端 HTTP 发出也没有共同原子事务。** 验收要明确取消接受点、许可先后及最坏竞态，不应承诺“用户点击瞬间远端绝对不会收到任何字节”。若需求严格到取消确认后不得实际发送一条此前已预留但未发送的请求，需要统一调用网关/本地同步门禁及故障测试，在本次选库阶段仍视为未证实。

【建议】取消与完成并发时用有条件的终态迁移：已正常完成的任务再取消应反馈已结束；取消先被有效接受的执行不能随后变成正常完成。A/B 不依赖旧 job/revoke 的状态覆盖业务终态；C 不依赖简单地再 start 相同 workflow_id 来“恢复”已取消业务任务。

### 8.5 人工外部处置后恢复验证

**【建议，共同】** 调查结束生成证据、假设与处置建议，不运行处置。用户在平台外操作后记录操作内容、完成时间；Agent 建议恢复判据，用户确认或修改明确的目标、指标/测试、阈值、观察窗口及请求量/覆盖要求。缺依据就请求补充，不能编阈值。

随后创建与原调查/故障事件关联的恢复验证执行，保存判据版本和新证据；返回“满足判据／未满足／证据不足”，再由 Agent 解释。新证据不覆盖原调查快照。满足判据不证明根因和处置因果；确认判据不是自动处置授权。验证同样排队、可取消并遵循同一局部／专项资源与安全边界，不将已取消的原调查重新改回 running。

【建议】首期不为了等用户处置而无限占 Worker。A/B 使用业务等待状态和新验证 job；C 也可使用关联验证 Workflow，若改用持久 Signal/Update 等待，仍应释放活跃调查名额并明确定义等待及唤醒的生命周期与有限恢复次数，不设通用调查总时限或预算。[T4][T6]

## 9. 全局并发与 FIFO：可实现到哪一步

此处“全局”指 FaultLens 所有调查 Worker 合计，不是部署地理区域。**【建议】严格区分四种顺序：API 接受、持久入队、准入安排、执行完成。只承诺已约定入队序列中符合执行条件者的安排顺序。** 重试退避中的任务、等待用户的任务和已取消任务不阻塞后面的可运行任务；重试再次就绪后的顺序必须明确并测试，不要悄悄用优先级插队。

| 部署方式 | 全局 C | FIFO 安排可说什么 | 不能说什么 |
| --- | --- | --- | --- |
| A 单调查领取者、并发 C | 该进程内部可界定；所有调查入口必须走它 | 等优先级、无额外锁阻塞时按 SQL 序领取；单 fetch loop 降低并发领取乱序 | 不能承诺请求到达顺序/完成顺序；两个实例重叠或旧执行者仍活着时不再自然成立 |
| A 多调查 Worker | 每 Worker 并发相加，不是全局 C | 有序候选扫描＋SKIP LOCKED，不是严格跨 Worker FIFO | 不能靠共同 lock 同时得到 C>1 和全部顺序；把任务按 C 个锁分组也可能破坏统一 FIFO |
| B 单调查 Worker/固定池 | 池容量界定本 Worker；整个平台只有这个消费者时才对应全局 | broker 投递顺序＋低预取是基础，池中实际开始时间仍有调度差异 | 不保证重投顺序、不保证完成顺序；不把 rate_limit 当 global C |
| B 多 Worker | 需独立准入约束或固定总容量且避免切换重叠 | broker 顺序不能替代调查准入顺序 | 不能把多个 `--concurrency=C` 当整个集群 C |
| C 默认 Task Queue/Worker 参数 | 限 Workflow/Activity Task 的处理资源，不限整条调查数量 | 分区任务队列不保证调查顺序 | 不以 `max_concurrent_activities=C` 宣称调查 C |
| C 单持久准入 Workflow＋子调查 | 持久已准入集合可表达 C，需验收取消/结束释放 | 以准入消息确认序列为准，顺序启动允许并行的孩子 | 不是 API 原始到达顺序；不是完成顺序；不是无需编排和去重的开箱参数 |

组件排序/并发事实来源：[P5][P6][C1–C4][R1][T7][T9]。上表可实现路径是建议，均未运行验证。

**【建议】不要为了争取“全局严格 FIFO”先写一套通用租约/任务调度框架。** 若单调查 Worker＋C 满足首期，就以此做验收；若必须多 Worker，则把新增准入策略的成本显式比较，Temporal 由它自己的持久化执行机制托底，A/B 则需要更多外围协调。若连少量业务准入代码也不接受，这三条都不能被宣称默认完整满足严格跨实例 FIFO。

## 10. 证据、局部资源保护与业务一致性应怎样保留

### 10.1 有界证据不等于完整执行状态

**【建议，共同】** 每条证据保存：调查/验证 ID、目标和已确认映射版本、数据源引用、查询参数与原时间窗、获取时间、有限原始片段或聚合数据、单位、脱敏/处理方式、截断信息、可回查来源，以及关联 call_id。查询实际获取有界并标明未获取部分；已取得且允许留存的数据经敏感处理后完整保存，不为节省存储再次截断，不增加单任务累计数据／存储预算，存储失败必须可见。模型按需有界读取；保留期另行设计，外部链接过期后仍能回查当时取得的证据。

**【建议】** 执行状态另外保存：下一步/待处理工具调用、已确认决策和结果引用、尝试与恢复计数、适用主动探测专项限制、取消/终态及必要版本。不是只存一份最终报告、链接清单或页面百分比。运行中恢复必须用得到的执行状态和证据引用不能先于任务过期；删除、脱敏和保留策略应覆盖 checkpoint/history 内可能重复保存的片段。

### 10.2 成熟组件减少的工作与仍需要的工作

| 问题 | A/B | C | 建议的边界 |
| --- | --- | --- | --- |
| 基础队列的持久交接/领取 | 使用成熟队列，不重写 | Service 提供 | 不另造一套消息队列 |
| Agent 恢复机制 | LangGraph checkpoint；外围负责再唤醒 | history 重放与持久任务 | 不把 Temporal 再包进完整 LangGraph 恢复循环 |
| 失联检测/再次执行 | A 需接入 stalled 再安排；B 有 broker 重投及特定丢进程策略 | Activity timeout/heartbeat/retry 为内置主路径 | C 不需仿造 A 的全量失联 job 扫描器 |
| 旧执行对引擎状态写入 | A/B 要特别验证图 checkpoint 和业务写入隔离 | Temporal 自己管理历史完成有效性 | 不能要求所有路线都手写相同租约引擎 |
| 外部调用副作用/重复收费 | 无法与本地 checkpoint 原子提交 | 无法与 Activity 完成原子提交 | 全部仍需逻辑 call_id、可重复声明、适用局部／专项限制和幂等/去重能力 |
| API 业务记录与执行系统交接 | 同库未必同事务；跨 broker 更需可靠交接 | API DB 与 Service 也不是同事务 | 用有记录的幂等交接/对账，不把“发出请求”当可靠接受 |
| 取消和证据的业务一致性 | 业务所有 | 业务所有，执行顺序可由 Workflow 托底 | 终态门禁、可审计操作、敏感数据治理不可推给框架 |

组件事实依据 [P3][P5][L2][C3][R2][T2][T3][T9]。这里的幂等不是要求所有第三方 API 都支持幂等键；若不支持且不允许安全重复，必须保留未知并停止，而不是假装有幂等保证。

## 11. Python 数据存储与迁移绑定代价

**【建议】业务领域对象保持独立的版本化结构，不让前端直接依赖 LangGraph StateSnapshot、Celery AsyncResult 或 Temporal history event。** 这不是建议先建大而全的抽象层；仅把工具输入/输出、证据、局部资源保护和业务事件的语义留在同工程共享代码中，框架适配只处理执行生命周期。

| 项目 | A | B | C |
| --- | --- | --- | --- |
| Python 工程形态 | API 与 async Procrastinate Worker 共用工具/领域代码，LangGraph 负责状态图 | API 与 Celery Worker 共用代码；prefork/async HTTP 的接缝需明确 | API 用 client，Worker 注册 Workflow/Activities；Workflow 文件避免导入有副作用的应用代码 |
| 必需持久化服务 | PostgreSQL；队列、图 checkpoint、业务分别管理表和迁移 | PostgreSQL＋RabbitMQ；可不启 Celery 结果后端，不默认加 Redis | Temporal Service 的持久库＋FaultLens 业务库；Cloud 时 Service 库由托管方运营 |
| 队列绑定 | job/task 名称、kwargs、锁与重试状态 | task 名称/序列化、消息确认、路由、broker 和结果后端配置 | Workflow/Activity 名称、ID、历史/消息协议、SDK API |
| 恢复数据绑定 | LangGraph 节点名、state/reducer、序列化与 checkpoint schema；图升级也要处理旧运行 | 同 A，另加消息版本兼容 | 历史重放兼容约束更强；要用版本化/patching 并保留运行兼容路径 |
| 更换队列 | 保留 LangGraph 和业务数据，改驱动入口/交接/取消；待跑 jobs 需排空或显式迁移 | 同左，另处理 broker 未 ack/死信消息 | 不适用简单换 broker；Service 的持久工作流语义是核心绑定 |
| 从 A/B 迁 C | 可复用工具、校验、证据和局部资源保护代码；重写循环编排 | 同左 | 不保证把 LangGraph checkpoint 导入 Temporal 直接续跑 |
| 从 C 迁出 | — | — | 业务证据可独立保留；活跃 history 不是通用 checkpoint，不宜直接转换 |

框架机制事实：[L2][P5][P7][C1–C3][T1][T2][T6][T9]；迁移成本是结构推断，没有估算工期或费用。**【建议】初次选型和以后迁移都优先排空旧任务/维持旧版本直到结束；修正条件后发起关联新任务，而不是覆盖原任务或不透明转换活跃执行状态。**

## 12. LangGraph 库、Agent Server、Temporal Cloud 的边界

- **【事实】LangGraph Python 库＋checkpointer** 供进程内编排与状态持久化；不能据此宣称有完整后台 run queue、服务级取消和自动 Worker 唤醒。[L1–L3]
- **【事实】LangSmith Agent Server** 是独立的 Agent 执行运行时，官方文档明确它有 persistence、task queue、API/queue worker 部署和取消/流式信号等能力，并使用 PostgreSQL/Redis。不能把其中的租约、每 thread 排他或 `N_JOBS_PER_WORKER` 等配置算到开源库上。[L4]
- **【建议】本次 A/B 不引入 Agent Server**，因为会改变部署、运行时与授权评估边界；否则应重新比较它是否已替代外部队列，而不是再叠 Procrastinate/Celery。该产品的付费/许可、自托管权益与当日套餐没有完成核查，不宣称所有部署方式免费或全部收费。
- **【事实】Temporal 开源自托管 Service 与 Temporal Cloud 不同**；自托管需要自己运营持久服务，Cloud 是托管服务，Worker 仍在应用侧。开发单机演示不能代替生产高可用承诺。[T8][T9]
- **【建议】未来告警只是一种启动调查的入口，可选巡检是定期有界任务**。两者不意味着持续摄入全部遥测，更不自动要求 Kafka；先以相同 task_id/事件关联和可靠入队能力接入，避免为“将来有告警”预建流平台。

## 13. 建议的最小验收实验清单（本次不执行）

**【建议】先只验证 A 的正确性关键路径，失败再决定是否转 C；不同时搭三套完整业务。** 不测试虚构吞吐。用可记录 request_id、接收时间、响应与取消的模拟模型/HTTP 工具，外加真正持久化组件；这需要后续单独授权安装/运行。

测试用 C、单次超时、返回量和模型输入上限仅为实验参数，不是生产承诺。每例验证预期执行路径及失败出口，记录 call_id、attempt、recovery、取消时间、checkpoint/Activity 确认点、证据引用与适用专项限制。

| 编号 | 最小实验 | 必须看到的结果/失败条件 | 针对路线 |
| --- | --- | --- | --- |
| E1 | 提交超过 C 个独立调查，工具响应时间故意不同；断开页面再连 | 超限持久 queued；活跃调查不超过 C；符合定义的 FIFO 安排可审计；完成顺序允许不同；进度/证据可回读 | 全部，A 优先 |
| E2 | 并发提交事务，其中较早获得序号的事务延迟提交 | 报告真实入队/接受序；不能以数据库自增 ID 冒充提交先后；明确通过或不满足的 FIFO 定义 | A/B；C 测消息接受确认 |
| E3 | 在调用前、结果持久化后、checkpoint/Activity 确认前后分别强制中断当前实验 Worker | 已确认结果不重复调用；unknown 仅可重复且当前授权及适用限制允许才重做；不可重做明确失败；绝不补造结果 | 全部 |
| E4 | 杀掉唯一调查 Worker，再恢复进程；另测所有维护进程停止 | 持久队列不丢；恢复唤醒有实际执行者；恢复次数不重置；次数耗尽失败而非永远 doing，不要求总截止或通用额度对账 | A 优先；B/C 对应执行系统 |
| E5 | 暂停旧 Worker/中断其数据库连接但保留远程请求，诱发失联后让其恢复 | A/B 不能出现旧 attempt 覆盖 checkpoint/新结果或双重推进；不能证明安全就不允许该类自动接管；C 验证晚 completion 与外部幂等边界 | 全部，A 的阻断项 |
| E6 | 排队时取消、HTTP 运行时取消、取消与完成竞态；随后重启/重投 | 已接受取消不启动后续调用、不正常完成、不复活；展示取消请求/完成；无法取消的请求保留未知/晚返回信息 | 全部 |
| E7 | 依次注入限流、暂时网络错、认证失败、能力缺失、未知结果超时 | 仅规定错误有限重试；权限错误不原样循环；并发和单次超时有效，恢复前检查当前授权；主动探测专项次数／频率等限制不重置，不断言通用调用／费用／时间配额 | 全部 |
| E8 | 模型输出非法工具、缺失报告字段、无效证据引用/产物缺失 | mock 断言模型和工具确实走预期路径；越权不执行；必要产物缺失 fail-fast；有限反馈后仍失败不生成确定性兜底报告 | 全部 |
| E9 | 同一业务提交/调用结果重复写，模拟建单成功但入队失败、证据成功但 checkpoint 失败 | 对外不能误报已入队/已完成；可靠交接可对账；同逻辑调用结果去重；错误可见，重试有界 | 全部 |
| E10 | 超长日志/模型上下文、证据被截断、原始链接过期、保留期边界 | 查询获取有界并标记未取得部分，已取得允许留存数据经敏感处理完整保存；模型读取有界；存储失败可见，来源/截断/单位仍在；执行恢复引用不悬空；无内部思维链或密钥进入状态/日志 | 全部 |
| E11 | 外部人工处置后，未确认判据就请求验证，再确认/修改判据执行 | 未确认不验证；三态结果；新旧证据分开，原任务不复活；不能从健康推导处置因果 | 全部 |
| E12 | 运行中升级节点/Workflow 代码；重复启动第二个调查 Worker | A/B 暴露旧 checkpoint 兼容和 C 被突破风险，未设计则禁止上线；C 重放/版本策略验证，调查准入 C 不受 Worker 数量影响 | 全部 |
| E13 | B：分别杀池子进程、整个 Worker、broker 连接，模拟 retry 发布失败及重投次数耗尽 | 区分 5.7 retry_on_worker_lost 和 broker 重投；不靠 Celery max_retries 限制所有 redelivery；死信或失败业务可见 | 仅 B，选它时再做 |
| E14 | C：长 Activity 不心跳/正常心跳、取消类型差异、history 增长/Continue-As-New | 超时/取消和重试符合设定；重放不重新收费调用；状态与仍适用的主动探测专项限制跨新 run 不丢；准入释放不超 C | 仅 C，选它时再做 |

【建议】A 的继续条件：E1–E12 的适用项通过，尤其 E3/E5/E6/E9 不能靠补结果、忽略异常或“正好没复现”通过。若唯一办法变成手写通用租约回收、任务编排、检查点迁移与大规模调度，应停止扩大 A 的外围代码，重新比较 C 的总成本。

## 14. 一个值得继续确认的决策

**【待用户确认】首期是否接受“一个实际领取调查的 Worker，内部有限并发 C；进程崩溃后允许短暂停顿并有限恢复，暂不承诺多 Worker 自动接管”？**

- **接受**：有条件优先 A，先以最小验收证明队列、checkpoint、取消、局部资源保护和证据闭环，不扩建通用调度系统。维护进程可以独立，但不能额外执行调查。
- **不接受，首期就要多 Worker 故障接管/滚动更新不突破上限**：优先做 C 的小型自托管/Cloud 运营取舍及持久准入实验；不先把 A/B 补成自研工作流引擎。

这是建议确认的下一步，不是本次擅自批准的架构变更。无需现在就决定 Kafka、复杂优先级或多 Agent。

## 15. 未核查项与结论适用范围

1. 未执行依赖解析、安装、源码运行、数据库迁移、故障注入或性能/成本实验。没有吞吐、延迟、成功率或运维工时数字可报告。
2. 未锁定 FaultLens 的 Web 框架/ORM/connector；A 的“建单与 defer 同事务”、图 checkpoint fencing 和严格入队接受顺序仍是关键验证点，不算已解决。
3. RabbitMQ 发布版本已查询，但本次未逐行审计 broker 实现、quorum queue 配置/集群故障、确认超时和 Celery 5.7 的全部兼容组合；不能直接给出可投产配置。
4. Temporal SDK 固定版本 API 已核查，Server latest 已查；未做 SDK/Server 配对、Cloud 可用性/报价/授权和数据地区核查。自托管单节点可行不等于具备高可用。
5. Agent Server 的运行时能力已读，但许可证、收费及自托管权益未核查；没有把它隐含纳入 A/B。
6. 未验证任何真实模型/观测 API 的取消、幂等键、计费/限流保证与受控工具集合；在途 HTTP 不能立即停止是明确风险，不作强于远端能力的承诺。
7. 官方文档站访问限制见 §3.2；本次采用可访问的官方 GitHub 文档与必要固定源码，没有绕过认证或访问拒绝。版本快照不能代替以后实施时的再次核验。

## 16. 已读官方来源

以下链接均对应本次通过官方 GitHub API 读取的内容，或用于核查版本的 Release/commit API。正文按编号引用；同一编号含多个文件时，分别给出核实用途。固定源码链接使用不可变 commit，文档链接使用本次实际读取的固定修订。没有将仅找到但未读正文的资料列作保证来源。

### LangGraph / LangSmith

- **[L1] 持久化系统的职责；checkpointer 与 Store；Agent Server 区别**：[Persistence，固定文档](https://github.com/langchain-ai/docs/blob/fd3000646c9a1b1372629d57790f372f4aad31b0/src/oss/langgraph/persistence.mdx)。
- **[L2] checkpoints、pending writes、开始/恢复/回放、Python durability 模式与 saver 接口**：[Checkpointers，固定文档](https://github.com/langchain-ai/docs/blob/fd3000646c9a1b1372629d57790f372f4aad31b0/src/oss/langgraph/checkpointers.mdx)。
- **[L3] Python 图调用/异步调用与 durability 接口核对**：[Pregel main.py，1.2.25 固定源码](https://github.com/langchain-ai/langgraph/blob/c8a9bdda08070810f3f138f7d8f86236adc9a3bd/libs/langgraph/langgraph/pregel/main.py)。
- **[L4] 独立运行时、task queue、API/queue workers、PostgreSQL/Redis 与租约职责**：[LangSmith Agent Server，固定文档](https://github.com/langchain-ai/docs/blob/fd3000646c9a1b1372629d57790f372f4aad31b0/src/langsmith/agent-server.mdx)。本次不以此证明许可或免费权益。

### Procrastinate 3.12.0

- **[P1] 排队取消、abort、同步合作取消、异步取消**：[cancellation.md](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/advanced/cancellation.md)。
- **[P2] 重试次数、退避、异常分类及默认可能无限重试的风险**：[retry.md](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/advanced/retry.md)。
- **[P3] 心跳、stalled jobs、必须安排 retry 的官方示例与旧参数警告**：[retry_stalled_jobs.md](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/production/retry_stalled_jobs.md)。
- **[P4] lock、ordered/mutex 与 priority/id 顺序**：[locks.md](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/advanced/locks.md)。
- **[P5] 领取 SQL、锁约束、finish/retry/cancel 条件、队列事件与 heartbeat 查询**：[schema.sql](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/procrastinate/sql/schema.sql)；[queries.sql](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/procrastinate/sql/queries.sql)。
- **[P6] Worker 本地信号量、领取循环、轮询和心跳参数**：[worker.py](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/procrastinate/worker.py)；[Worker 官方用法](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/basics/worker.md)。
- **[P7] Connector 与 SQLAlchemy contrib 的实际适用范围，非异步 ORM 联合事务保证**：[connector.md](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/docs/howto/basics/connector.md)；[SQLAlchemy contrib README](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/procrastinate/contrib/sqlalchemy/README.md)。

### Celery 5.7.0 / RabbitMQ

- **[C1] late ack、Worker 丢失、调用重试和每 Worker rate limit**：[tasks.rst](https://github.com/celery/celery/blob/6fcdbf904d410749ad7676d8ff6b1b25d6e19675/docs/userguide/tasks.rst)。
- **[C2] revoke、持久撤销、terminate 警告、Worker 并发**：[workers.rst](https://github.com/celery/celery/blob/6fcdbf904d410749ad7676d8ff6b1b25d6e19675/docs/userguide/workers.rst)。
- **[C3] ack 配置、5.7 retry_on_worker_lost、新 failure/timeout 配置及预取范围**：[configuration.rst](https://github.com/celery/celery/blob/6fcdbf904d410749ad7676d8ff6b1b25d6e19675/docs/userguide/configuration.rst)。
- **[C4] 预取、late ack 与长任务建议**：[optimizing.rst](https://github.com/celery/celery/blob/6fcdbf904d410749ad7676d8ff6b1b25d6e19675/docs/userguide/optimizing.rst)。
- **[C5] 5.7 丢子进程的 on_failure/_retry_worker_lost 与 reject 分支**：[request.py](https://github.com/celery/celery/blob/6fcdbf904d410749ad7676d8ff6b1b25d6e19675/celery/worker/request.py)。
- **[R1] FIFO 的范围、多消费者/重投影响、持久队列与持久消息**：[RabbitMQ queues.md，固定官方文档](https://github.com/rabbitmq/rabbitmq-website/blob/111f01627efeabe1566c1e45fc25be7bd4824557/docs/queues.md)。
- **[R2] 发布确认、消费确认与重投边界**：[RabbitMQ confirms.md，固定官方文档](https://github.com/rabbitmq/rabbitmq-website/blob/111f01627efeabe1566c1e45fc25be7bd4824557/docs/confirms.md)。
- **[R3] 消费者、单活消费者与 delivery acknowledgement timeout**：[RabbitMQ consumers.md，固定官方文档](https://github.com/rabbitmq/rabbitmq-website/blob/111f01627efeabe1566c1e45fc25be7bd4824557/docs/consumers.md)。

### Temporal Python / Service

- **[T1] Workflow 定义与确定性要求，重放安全 API**：[Python Workflow basics](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/develop/python/workflows/basics.mdx)。
- **[T2] Activity 调用、幂等、参数/结果历史与恢复负载**：[Python Activity execution](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/develop/python/activities/execution.mdx)。
- **[T3] Activity timeout、RetryPolicy、心跳与取消交付**：[Python Activity timeouts](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/develop/python/activities/timeouts.mdx)。
- **[T4] 取消/终止与消息交互**：[Python cancellation](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/develop/python/workflows/cancellation.mdx)；[Python message passing](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/develop/python/workflows/message-passing.mdx)。
- **[T5] Continue-As-New 与状态延续**：[Python continue-as-new](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/develop/python/workflows/continue-as-new.mdx)。
- **[T6] Worker Versioning/patching 与重放兼容**：[Python versioning](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/develop/python/workflows/versioning.mdx)。
- **[T7] Task Queue 分区、任务顺序与 Workflow 顺序之别**：[task-queues.mdx](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/encyclopedia/workers/task-queues.mdx)。
- **[T8] 开源自托管及小型部署边界**：[self-hosted guide](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/production-deployment/self-hosted-guide/index.mdx)；[small-deployment.mdx](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/production-deployment/self-hosted-guide/small-deployment.mdx)。
- **[T9] SDK 1.37.0 固定说明与 API：Worker/Activity 模式、取消/心跳、DataConverter 与并发参数**：[README](https://github.com/temporalio/sdk-python/blob/83f91fdfc1a08279f7298788ea15617374a43989/README.md)；[worker/_worker.py](https://github.com/temporalio/sdk-python/blob/83f91fdfc1a08279f7298788ea15617374a43989/temporalio/worker/_worker.py)；[workflow/_activities.py](https://github.com/temporalio/sdk-python/blob/83f91fdfc1a08279f7298788ea15617374a43989/temporalio/workflow/_activities.py)。
- **[T10] 历史保护限制与应用侧数据加密**：[Workflow Execution limits](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/encyclopedia/workflow/workflow-execution/limits.mdx)；[Python data encryption](https://github.com/temporalio/documentation/blob/ce77b8d4ea775e09e3a1c8409c1b99eb9ed523e1/docs/develop/python/best-practices/data-handling/data-encryption.mdx)。本次不以这些文档证明具体 Cloud 套餐、费用或 SLA。

### 版本核查入口

- **[V1] LangGraph Release、固定包版本**：[Release 1.2.25](https://github.com/langchain-ai/langgraph/releases/tag/1.2.25)；[核心 pyproject](https://github.com/langchain-ai/langgraph/blob/c8a9bdda08070810f3f138f7d8f86236adc9a3bd/libs/langgraph/pyproject.toml)；[checkpoint-postgres pyproject](https://github.com/langchain-ai/langgraph/blob/c8a9bdda08070810f3f138f7d8f86236adc9a3bd/libs/checkpoint-postgres/pyproject.toml)。
- **[V2] Procrastinate**：[Release 3.12.0](https://github.com/procrastinate-org/procrastinate/releases/tag/3.12.0)；[pyproject](https://github.com/procrastinate-org/procrastinate/blob/0a47a4c1a6b56161cabef6d44cbe15d401f2fb58/pyproject.toml)。
- **[V3] Celery**：[Release v5.7.0](https://github.com/celery/celery/releases/tag/v5.7.0)。
- **[V4] Temporal Python SDK**：[Release 1.37.0](https://github.com/temporalio/sdk-python/releases/tag/1.37.0)；[pyproject](https://github.com/temporalio/sdk-python/blob/83f91fdfc1a08279f7298788ea15617374a43989/pyproject.toml)。
- **[V5] Temporal Server**：[Release v1.32.2](https://github.com/temporalio/temporal/releases/tag/v1.32.2)。
- **[V6] RabbitMQ Server**：[Release v4.4.1](https://github.com/rabbitmq/rabbitmq-server/releases/tag/v4.4.1)。
