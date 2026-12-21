# Pi Agent 的 turn 边界与运行中用户补充输入

调研日期：2026-12-02。性质：一手文档、源码和测试的只读研究；不是新输入行为的批准记录，也不是实现设计。

2026-12-03 决议同步：当前输入与生命周期合同见 ADR 0004；资源及安全边界见 [issue #8 最终决议](https://github.com/Chenhaja/FaultLens/issues/8#issuecomment-7371107127)及 ADR 0001。本文 FaultLens 协议建议不再要求共享通用预算或额度恢复对账；补充、重试、恢复及重新申请同一授权均不得重置主动探测专项限制。Pi 的源码事实与历史版本比较不变。

## 1. 结论与适用范围

1. **项目身份已确认。** 用户所指对应历史上的 `badlogic/pi-mono`：历史官方 README 明确列出 Pi coding agent 与 `@mariozechner/pi-agent-core`。本次通过 GitHub API 请求旧仓库名时，返回的规范仓库名已为 `earendil-works/pi`；当前官方 README 仍列出 coding-agent 与 agent-core，包作用域已为 `@earendil-works`。这是官方仓库迁移后的同一项目脉络，不是第三方同名项目。[S1][S2]
2. **Pi 的一个 turn 是一次助手模型响应及该响应提出的整批工具执行，不是一次完整用户—助手对话，也不是整个 Agent run。** 一个 run 可有多个 turn，工具结果后的下一次模型响应是下一 turn；同一 run 内可以纳入新的用户消息。[S3][S4]
3. **当前源码中的 steering 不会中止正在 streaming 的响应，也不会因补充输入跳过当前响应剩下的工具。** 当前工具批次全部完成后，在下一次模型请求前注入。历史 v0.55.4 确实曾在单个工具完成后检查 steering，并为剩余工具生成 skipped 错误结果；官方 changelog 明确记录 v0.58.4 改为等待整批工具结束。不能混用新旧解释。[S4][S8][S9]
4. **follow-up 不是“必须等 `agent_end` 之后”。** 正常循环在本来可以停止、且没有工具后续与 steering 时取 follow-up，继续同一个低层 run。coding-agent 又在外层处理结束监听器中到达的消息，必要时启动新的低层 run，最终还有 session 层的 `agent_settled`。[S4][S5]
5. **agent-core/coding-agent 的未消费输入队列是内存数组，不是 durable mailbox。** coding-agent 保存已交付的消息与会话树，不自动持久化这两个未消费队列。当前仓库另有实验性 `pi-durable`，其独立持久化承诺不可移植到本次研究的两个组件上。[S5][S6][S7][S15]
6. **对 FaultLens 的最小借鉴是“同调查内、持久化接收、在明确边界按序采纳”，而不是引入 Pi 或复制双队列。** 建议首期仅一个补充输入通道，在当前模型响应及其工具批次完成后、下一模型请求冻结前采纳；不修改已发出请求、不回写历史、不扩权、不重置主动探测专项限制。该建议尚待确认。

### 已批准边界与本次讨论的位置

已读取原目录的 `GLOSSARY.md`、调研报告 §3.1、ADR 0002 与 0003。沿用以下既有决定：

- Incident 包含多次 Investigation Task；同一调查可有多次 Execution Attempt，自动恢复不新建调查。
- Python 工程内 API/Worker 分进程；LangGraph＋Procrastinate＋PostgreSQL，单逻辑调查 Agent 动态选受控工具，多调查有限并发。
- 取消后不得复活、检查点有限恢复、局部资源与安全边界、权限由程序强制；队列重试不能冒充调查恢复。
- 用户明确重新调查保留旧结果并创建关联任务；这不等于“运行中补充也必须新建任务”。

**用户不接受把运行中补充统一推迟到新调查；“补充不进入当前调查”只是此前未被接受的建议，不是批准的边界。** 本研究支持继续讨论同调查内的安全采纳。已完成后收到输入如何归属仍未决定；本文不把它自动等同重新调查，也不据此修改原报告、术语表或 ADR。

## 2. 证据快照与版本警告

所有 GitHub 材料均经只读 `gh api` 获取；未使用博客、镜像或第三方归纳。

| 标记 | 固定提交 | 用途 |
|---|---|---|
| 当前快照 C | `cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf`，提交时间 2026-12-02 06:49:28 UTC | 本文当前源码、文档与测试的主要依据 |
| 历史快照 H | v0.55.4 → `9a53d950c4fee96b16444eec56020884ac3dffb6` | 核对旧项目身份、逐工具 steering 与 skipped 行为 |
| 发行版参照 | 查询时 latest 为 v1.7.0，2026-11-27 发布；标签解析为 `fb0fe823539f6d04850f6e34748c01f01f212e1f` | 只作版本定位，不宣称 C 与该发行版逐文件相同 |

下文未特别注明时均指 C，不把 `main` 当作永久固定来源。changelog 是 C 中的历史记录；本次没有把每个中间版本均检出复核。[S8]

主要变化：

- v0.32.0：从 `queueMessage()` 分成 `steer()` / `followUp()`；当时 steering 的文字确为“当前工具后注入，跳过剩余工具”。
- v0.58.0：新增 `parallel` / `sequential` 工具执行配置，默认 parallel。
- v0.58.4：steering 改成等当前助手消息的工具批次全部结束，不再跳过 pending tools。
- v0.68.1：修复并行顺序，`tool_execution_end` 按完成顺序、持久化 toolResult 按助手声明顺序。更早的 v0.68.0 文档措辞不能覆盖当前实现。
- v0.65.0：core 的队列模式 getter/setter 方法改为属性；coding-agent 的会话包装仍可提供自身的设置方法。
- v0.87.0：`shouldStopAfterTurn` 被 `finishTurn` 替换，并新增 `prepareRequest` 等生命周期能力。不能把旧停止 hook 名字套到当前 API。

## 3. 层次、turn 与事件

### 3.1 不覆盖现有业务术语的候选命名

下表只是本研究的区分方式，**不修改唯一业务词汇表，也不新增已批准业务概念**。

| 层次 | 本文用语/命名候选 | 含义及与其他层次的关系 |
|---|---|---|
| 故障事件 | 故障事件 / Incident，已有 | 组织调查、处置与验证，不等于 Pi session |
| 业务排查过程 | 调查任务 / Investigation Task，已有 | 运行中补充仍可属于它；不是一条聊天消息 |
| 开始或恢复执行 | 执行尝试 / Execution Attempt，已有 | Worker 恢复可以形成新尝试；不是每条补充都产生新尝试 |
| 低层执行循环 | Agent 运行段 / Agent Run Segment，候选 | 本文按 `agent_start` 到 `agent_end` 界定；不是调查任务或恢复次数 |
| 一次推理与工具批 | 模型响应轮 / Model-response Turn，候选 | Pi turn：一个助手模型响应＋该响应的工具批次；不建议单独称“用户轮次” |
| 外部模型请求 | 模型请求 / Model Request，候选 | 以冻结的上下文发出一次请求；底层传输重试、压缩请求不应无条件算新 Pi turn |
| 单个外部取证动作 | 工具调用 / Tool Call，候选 | 具有 toolCallId；同一模型响应可以提出多个调用，串行或并行 |
| 人机交互描述 | 用户—助手对话轮次，描述性用语 | 用户输入及围绕它的回应，可能跨多个模型响应轮，也可能被新的补充插入 |

如果采用其他命名，至少保留上述层次区分。尤其不要将 run、turn、一次调查、执行尝试四者全部翻译成“运行一轮”。

### 3.2 Pi 事件的具体边界

官方 core README 的事件表直接定义 `turn_start` 为 “one LLM call + tool executions”，源码也按这个顺序推进。[S3][S4]

- `agent_start`：开始一个低层 run；`agent_end`：该 run 的最后一个循环事件，**不等于业务调查完成**。
- `turn_start`：即将处理本轮选中的消息并请求助手响应；第一轮在初始用户消息事件之前发出。
- 用户消息 `message_start` / `message_end`：选中输入被交付到本轮；不是接收 API 的原始入队时刻。
- 助手消息 `message_start` / 多个 `message_update` / `message_end`：模型响应流。一次响应可以包含文本及多个 toolCall；文本 delta 不是新的 turn。
- `tool_execution_start/update/end`：工具生命周期。start 并不保证外部工具真的执行过：preflight 阻止、abort 占位也会有 start/end。
- 每个工具结果还有 `message_start/end`；它们属于消息历史，不等于一次新的模型响应。
- `turn_end { message, toolResults }`：助手消息及本轮全部工具结果完成。即使还没有人类新消息，只要要解释工具结果，接下来的模型请求也是下一 turn。
- 无工具后续、无 steering、无 follow-up，且没有强制继续的决定时，才自然结束 run。

简化时序：

```text
agent_start
  turn_start T1
    message_start/end U0
    assistant message_start → updates → message_end A1(toolCall X,Y)
    tool execution X,Y + toolResult message events
  turn_end T1(A1, [RX, RY])
  turn_start T2
    [可交付已选中的用户补充 U1]
    assistant message_start → updates → message_end A2
  turn_end T2(A2, [])
agent_end
[AgentSession 可能重试/压缩/处理晚到队列，再产生另一个低层 run]
agent_settled（coding-agent 会话层，不是 core 事件）
```

`Agent.subscribe()` 的异步监听器在 C 中按注册顺序被等待；core `agent_end` 的监听器未完成时 `waitForIdle()` 仍未结算。直接使用低层 `agentLoop()` 的观察流则不能假定消费者的异步处理形成生产侧 barrier。不要把同名事件当作数据库 checkpoint 的自动提交点。[S3][S5]

## 4. steering / follow-up 的公开接口与队列

### 4.1 分清 core 与 coding-agent 包装

| 层 | 相关接口 | 行为 |
|---|---|---|
| core `Agent` | `steer(AgentMessage)`、`followUp(AgentMessage)` | 同步将消息追加到各自内存队列；本身不 abort，也不启动 idle run |
| core `Agent` | `steeringMode`、`followUpMode` | 分别为 `one-at-a-time` 或 `all`，默认均为前者 |
| core `Agent` | `clearSteeringQueue()`、`clearFollowUpQueue()`、`clearAllQueues()` | 丢弃未消费队列；不撤销已发出的模型请求 |
| core `Agent` | `hasQueuedMessages()`、`peekQueuedMessages()` | 预览与检查队列；peek 遵循模式，优先 steering，不消费 |
| core `Agent` | `prompt()`、`continue()`、`abort()`、`waitForIdle()` | 启动、继续、发出取消信号、等待结算，各自职责不同 |
| `AgentSession` | `prompt(text, { streamingBehavior: 'steer' / 'followUp' })` | 忙时按指定行为排队；忙时未指定则报错。idle 时正常启动会话执行 |
| `AgentSession` | `steer(text, images?, options?)`、`followUp(...)` | 经过 input handler、skill/template 展开后入队；handler 可 transform 或 handled |
| `AgentSession` | `getSteeringMessages()`、`getFollowUpMessages()`、`pendingMessageCount`、`clearQueue()`、`queue_update` | 为交互层提供 pending 展示；clearQueue 返回可恢复到编辑器的文本 |

core 直接传 AgentMessage 不代表 coding-agent 包装不加工输入；反过来，包装层能处理扩展命令也不代表任意命令都是排队消息。`prompt()` 的已注册扩展命令可以立即处理；直接 steer/followUp 排入扩展命令会报错。本研究的输入语义指普通用户补充，不把命令系统搬到 FaultLens。[S3][S5]

### 4.2 实际注入点、顺序与公平性

C 的循环顺序如下。[S4]

1. run 启动时先取一次 steering；初始 prompt 仍然存在，选中的 steering 追加到本次请求的上下文。
2. 选中输入发出 message 事件并追加到上下文，调用 `prepareRequest`，转换上下文，然后请求模型。
3. 等助手响应结束；若有工具，先完成本响应的整个工具批次。
4. 调用 `finishTurn`，再发 `turn_end`。正常调度随后取 steering；工具后续或 steering 使内层循环继续。
5. 下一轮准备可调用 `prepareNextTurn`。如果此前没有选中 pending 消息，准备结束后会再取 steering，接住准备期间到达的消息；已有 pending 批次时不再额外取，避免 one-at-a-time 一轮交付两条。
6. 内层循环本来要停止时才取 follow-up；取到后作为下一轮 pending 消息继续，并非先发 `agent_end`。
7. 两队列均无待续工作时才结束。`finishTurn: { action: 'end' }`、错误或 aborted 响应是特殊早退出路径，不承诺消费队列。

队列内部 FIFO。`one-at-a-time` 是**每个选择点只取一条**，通常使两条 steering 分别进入两次模型响应；`all` 是取当时该队列的快照，逐条作为消息加入同一次请求，不是把文本改成一条，不包括之后才到达的消息。

**跨队列不是全局 FIFO。** 先入队的 follow-up 可以被后到的 steering 超过；持续工具循环或 steering 会推迟 follow-up。已经选中的 follow-up/pending 批次通常不会因准备期间新到 steering 而被重排。因此“steering 优先”是选择时的优先级，而不是随时抢占已冻结请求。

### 4.3 按到达时点核对行为与竞态

| 到达时点 | 当前 C 的实际语义 | 不可作出的保证 |
|---|---|---|
| 助手响应 streaming 中 | 只入队；当前响应继续，其提出的工具批次也先执行完，再取 steering | 不能改写已发出的 prompt，也不能保证用户纠正能阻止本响应中的工具 |
| 串行工具 X 执行中或 X/Y 之间 | steering 不在工具间检查；Y 仍执行，整批后才纳入下一轮 | 不能沿用旧版“跳过 Y” |
| 并行工具仍有在途调用 | 等整批完成；steer 不发送 abort signal | 不能中断兄弟工具，也不能把最快工具完成当成采纳点 |
| 工具批完成、`turn_end` 监听器内 | core Agent 等待监听器后再进行正常队列选择；此时入队的 steering 可进入下一轮 | 原始低层观察流消费者不具同样的等待保证 |
| `prepareNextTurn` 期间 | 只有此前 pending 为空才补取 steering | 不是每个 await 后都无限补取，也不保证最新消息总赶上当前待发请求 |
| `prepareRequest` 期间 | 这个 hook 后不再取 steering；晚到消息等下一个正常选择点 | “HTTP 尚未发出”不等于必定纳入本次请求，源码已有选择截止点 |
| 无工具的最后响应结束 | 正常先查 steering，再查 follow-up；任一取到可继续同一 run | 最后一次检查以后到达的消息不能倒流回已结束循环 |
| `finishTurn` 决定 end，或响应 error/aborted | core 结束，已排队消息留在内存中，不消费为下一轮 | 不应将“队列非空”理解为必定自动继续 |
| `agent_end` 监听器中 | core 本次循环已结束；AgentSession 外层检查队列，未请求 abort 时可 `continue()` 形成新 core run | 不能把外层行为归到 core；也不意味着新调查 |
| 完全 idle 后 | 直接 `steer()`/`followUp()` 仅排队；显式 `continue()` 或后续 `prompt()` 才推动。交互 UI 的普通提交走 `prompt()` | 没有 durable worker 自动唤醒承诺；普通提交也不代表产品自动创建新调查 |

`continue()` 也不是“任意状态下重跑”：运行中报错；空/仅 system 历史报错且不消费队列。若末尾是 assistant，不能直接拿它请求模型，转而先取一批 steering，再考虑 follow-up；都没有则报错。末尾为已有 user/toolResult 时继续现有上下文，steering 启动时可纳入，follow-up 等自然停止。[S3][S5][S11]

AgentSession 针对并发 prompt 有二次忙状态检查，针对 `agent_end` 后排队有外层循环与 before-settle 边界。这说明结束竞态需要显式处理；不是事件名字就能使所有晚到消息自动不丢失。[S5]

## 5. pending tools、取消与并行顺序

### 5.1 历史 H：为什么有人会说 steering 跳过工具

H 的工具执行是按声明顺序逐个 await。在一个工具执行、产生结果后，调用 `getSteeringMessages()`；如果取到：

- 当前工具已经执行完，不是被 steering 打断。
- 剩余未执行调用通过 `skipToolCall()` 补齐结果，文本为 `Skipped due to queued user message.`，`isError: true`。
- 被跳过调用也发 `tool_execution_start/end` 与 toolResult 消息，避免历史出现 toolCall 没有对应结果。
- 之后交付 steering，下一模型响应基于该用户消息与跳过结果继续。

历史测试明确断言只执行 first，第二个有错误结果，下一模型请求看见 interrupt。**这是旧版事实，不是当前可选配置。** 当前设置 sequential 也不会恢复旧 steering 语义。[S9][S13]

### 5.2 当前 C：steer 不等于 abort

C 不在工具批内部读取 steering，因此没有“因 steer 而跳过 pending tool”的路径。要讨论取消，必须另看 `abort()` 与 signal：[S4]

- `Agent.abort()` 对当前 run 的 AbortController 发信号；`AgentSession.abort()` 还阻止外层后续推进、取消其重试/压缩等，并等待 idle。
- 未执行工具在 preparation 中看到 aborted，会返回 `Operation aborted` 的错误结果，仍为每个声明调用留下对应结果。
- 并行路径在实际执行前也检查 signal；preflight 期间取消可以使先前已准备、尚未执行的工具也不再启动。
- 在途工具收到传入的 AbortSignal，但能否及时停止取决于工具及其下游 API。核心不是强杀线程/远端操作；忽略 signal 的工具可能仍运行到结束，其真实结果不能伪造成“从未执行”。
- `tool_execution_start` 在参数验证和 preflight 之前发出；只凭 start 图标不能证明已有外部副作用。

C 的测试分别覆盖 sequential 中第一个工具取消并抛错、后两项返回 `Operation aborted`；以及 parallel preparation 时取消导致 execute 列表为空、所有调用仍有结果。它们不是“所有远端工具均可中断”的证明。[S10]

### 5.3 当前并行工具的实际次序

源码不是简单的“并行就按完成顺序把所有消息写进去”：[S4][S10]

1. 按助手声明顺序，为每个工具发 start，依次做 preparation / `beforeToolCall`。
2. 允许执行的调用收集为延迟执行函数；全部 preflight 后通过 `Promise.all` 并发执行。
3. 每个工具 finalize 后即可发自己的 `tool_execution_end`；这些事件可按完成顺序出现。preflight 立即阻止的结果还可能更早发 end。
4. `Promise.all` 汇总后，toolResult 消息与 `turn_end.toolResults` **按原助手声明顺序**输出。
5. 若批次中任一工具的 `executionMode` 为 sequential，整个批次串行，不是只把那个工具单独排到后面。

测试让第二个先结束，断言 end IDs 为 `[tool-2, tool-1]`，toolResult 和 turn results 为 `[tool-1, tool-2]`。用户补充只在此后进入下一模型响应；UI 完成顺序与模型历史顺序不能混为一谈。

## 6. 具体时序案例

### 案例 A：streaming 中纠正时间范围，仍属同一调查

```text
调查 I，执行尝试 A；core run R，turn T1 的模型请求 M1 已发出（上下文 v7）
用户提交 U18：“不是 10:00，是 10:15 开始”
Pi 当前事实：U18 入 steering 内存队列，不修改 M1
M1 完成，提出查询 X、Y；X、Y 仍按当前批次执行并产出结果
T1 turn_end → 选择 U18 → T2 message events → M2 看见 U18
```

Pi 不保证 U18 能阻止旧范围查询；它保证的是正常调度时在后续模型响应前交付。FaultLens 建议将 U18 在接收时先持久化，保持旧查询与旧范围记录，新增上下文 v8 供 M2 使用。不是把历史查询条件从 10:00 改成 10:15，不因 U18 创建新调查，也不宣称 M1 已看见它。

### 案例 B：同为两个串行工具，新旧版本行为不同

```text
助手声明 X、Y；用户在 X 运行时提交 U
H/v0.55.4：X 完成 → 检出 U → Y 不执行但补 skipped 错误结果 → 下一 turn 使用 U
C/当前： X 完成 → Y 仍执行完 → turn_end → 下一 turn 使用 U
```

H 的 steer 也没把 X 从中间打断。C 设为 sequential 不等于 H；这是版本差异，不是顺序模式的选择效果。

### 案例 C：并行批次与队列模式

```text
助手声明 X、Y；preflight X、Y 完成后同时执行
Y 先结束，UI 先收到 end(Y)；X 后结束，收到 end(X)
模型历史随后按 RX、RY 写入
运行期间入队 steering S1、S2，以及更早的 follow-up F1
one-at-a-time：下一 turn 纳入 S1，再下一 turn 纳入 S2；自然停止条件下才纳入 F1
all：下一 turn 同时纳入 S1、S2；F1 仍等自然停止条件
```

两种模式都不会修改正在跑的 X/Y。若 S1 触发更多工具与更多 turn，F1 会继续等，不能承诺固定延迟或跨队列到达顺序。

### 案例 D：本来要结束、已经结束与取消

```text
最后无工具响应结束
  取到 steering/follow-up → 同一 core run 内继续
  最后检查为空 → core agent_end
    agent_end handler 加入消息 → AgentSession 外层可能新建 core run
    完全 idle 后 direct steer → 仅排队，需新的驱动
```

如果响应 error/aborted，或者 `finishTurn` 强制 end，core 不走正常消费队列路径。AgentSession 还有自己的重试与继续政策，不能用 core 的早退出推断整个 UI 活动一定结束。用户取消时也不能以“还有消息”自动绕过取消。

FaultLens 中“输入提交”与“调查完成提交”必须由持久化状态确定先后：若补充在完成门禁前已接收，它应阻止正常完成直接越过未处理输入；若完成已提交，则明确显示未纳入该调查，不偷偷改结果。后者应如何成为后续工作仍待产品确认，本文不替用户决定。

### 案例 E：排队后 Worker/进程崩溃

Pi core 的 steer 返回后，消息尚未产生 message_end；这时进程死亡，内存队列消失。coding-agent 即使已有可恢复的历史会话文件，也不等于保存了这条 U。不能告诉用户“已排队所以重启一定会处理”。

FaultLens 的建议是接收成功必须指 PostgreSQL 已提交原始补充；崩溃后可依据待采纳记录及可靠 checkpoint 再安排，使用原 ID 去重。是否自动唤醒、恢复时重复取证如何处理仍需本项目验收，而不是 Pi 或 LangGraph 自动赋予。

## 7. 持久化、UI 与“等待用户”

### 7.1 哪些被保存，哪些没有

C 中 `PendingMessageQueue` 内部为 `AgentMessage[]`；AgentSession 另有 `_steeringMessages: string[]` 与 `_followUpMessages: string[]` 给 UI 显示。入队不调用会话保存，core 测试明确断言排队消息尚不在 `state.messages`。[S5][S7][S11]

被交付后，用户消息产生 message events。AgentSession 在 `message_end` 调用 `SessionManager.appendMessage()`。会话 JSONL 记录消息、分支 parentId、压缩等；普通会话恢复重建活动分支上下文，**不是恢复两个 pending 队列或在途远端调用**。[S6][S14]

源码的边界也值得保留：

- 开启 session 持久化时，首次有 user/assistant 对话即创建文件并写入，后续同步 append；`--no-session` 没有恢复承诺。
- `_appendEntry` 写失败会回滚该 entry 的内存索引并抛错，这是局部一致性措施。
- `_persist` 所读路径使用同步文件写入，不构成“队列消费＋远端调用＋上下文版本”的数据库事务；没有依据声称断电不丢、exactly-once、Worker 接管或自动执行恢复。
- 会话支持树、上下文投影/编辑与压缩，不等于 FaultLens 应允许回写已用于判断的历史；本项目应保留原始依据与版本。

**新包的限定说明：** C 的根 README 也列出实验性 `@earendil-works/pi-durable`。其 README 描述 commit-before-display、存储恢复与 `pi.inbox`，是不同 harness；示例也包括 MemoryStorage。这里只核对它确实存在并明确隔离，不深入验证其生产保障、不将其承诺当作 coding-agent/core 的性质，更不建议增加这一 TypeScript/Chord 依赖。[S15]

### 7.2 UI 如何显示排队和交付

当前交互文档：[S12]

- Enter：调整当前任务；等当前响应及工具调用完成，再引导下一响应。
- Alt+Enter：follow-up，等当前工作自然做完。
- Alt+Up：将排队文本取回编辑器。
- Escape：停止当前工作，并把排队文本取回编辑器。

源码以 `Steering: ...` / `Follow-up: ...` 展示 pending，`queue_update` 触发刷新。交付用户消息的 `message_start` 时，会话先从 UI 队列删除匹配文本，再对外通知。清队列/恢复编辑器是 UI 行为；不要说 `core.abort()` 自己会清队列或把文字取回。[S5][S16]

这只足以区分“排队”和“消息已交付”，**不证明模型接受了补充内容的事实判断，更不证明已写入可靠 checkpoint**。该包装使用文本 `indexOf` 匹配移除项，不是业务级有序 ID 或重复投递保护；相同文本、不同原始附件/变换、重发不能照搬这一做法。

### 7.3 Agent 问问题不等于 durable 人工等待

core AgentEvent 只有运行、turn、message、工具等生命周期，没有通用 `input_required` / durable human-wait 状态。普通助手问“请补充日志”且没有工具或队列时，也会自然到 `agent_end`；不能从问句自动推断已建立持久化等待点。[S3][S4]

Pi 扩展 UI 对话或外层边界是另外机制；本研究没有证明任意扩展都具有崩溃后恢复人工等待的能力。

FaultLens 应分别表达以下含义（建议而非已批准状态机）：

- **自动继续/技术恢复**：已有输入，只因暂时调用错误、Worker 中断等继续，仍受当前授权、适用局部／专项限制与取消门禁；不是等待用户。
- **需要人工补充**：Agent 明确产出可展示的缺口/问题，程序保存该状态及问题来源；普通文本问句不应由关键词规则擅自判定。
- **人工回答后继续**：答案持久化后，在可靠边界恢复同调查；这是用户驱动继续，不应伪称自动故障恢复，也不得重置主动探测专项限制。

是否纳入首期人工等待能力不在本次决定范围内；没有该能力时应明确停止/证据不足，不由确定性程序替 Agent 编造回答或结论。

## 8. FaultLens 最小建议与验收边界

本节全为 **FaultLens 建议**，不是 Pi 已实现的持久化协议，也不是新的批准记录；不提供实现代码。

### 8.1 首期只需要一个安全边界输入通道

建议先采用“补充到当前调查”，不要求用户学习 steering 与 follow-up 两种产品语义：

1. 运行中接收并持久化原始补充，前端显示“已保存，待采纳”，而非立即显示“Agent 已使用”。
2. 唯一正常采纳边界：**当前助手模型响应和它的全部工具结果已可靠保存之后、下一模型请求上下文冻结之前**；无工具响应也要经过该边界，包括准备正常完成之前。
3. 同一调查的补充按服务端确定的顺序纳入下一请求，可在边界选择一个有界 FIFO 前缀；单项/批量均沿用同一语义。迟于冻结点的输入等下一边界，不无限追赶，避免模型永远无法发出请求。
4. 已发出请求不修改，原始输入、既有模型响应、工具条件与结果不回写。用户修正只能产生新上下文版本，旧事实与被纠正的假设保留出处。
5. 补充不扩展连接权限、不授权处置、不重置主动探测专项限制、不绕过已请求取消。取消独立于补充，不能靠“停止”文本替代取消 API。
6. 当前批次可能继续使用较早上下文，UI 明示延迟；工具本身必须受限、超时、有界，避免一个挂住的工具把边界无限推后。不先增加“抢占剩余工具”的第二套语义。
7. 正常完成前检查持久化待采纳输入并确定可重复的截止点；无法处理或取消时明确记录未采纳原因，不靠补充无限延长或复活调查。

这比复制 Pi 双队列更贴近当前需求：运行中补充及时在同调查下一次模型请求中体现；“等自然结束后再做另一件事”不是首期已确认需求。将来如确需此能力，再明确其与新调查、适用安全／资源边界和完成状态的关系。

### 8.2 可追溯性与一致性：必须解决，但不先定表结构

至少能回答下列审计问题，字段名仅作语义示例：

| 关注点 | 最小可验证性质 |
|---|---|
| 原始输入 | 可回查调查 ID、稳定消息 ID、提交者、服务端顺序、接收时间、原始内容/有界附件引用；重试不能制造两条业务输入 |
| 原始与投影 | 若内容经规范化、摘要或转换，保存原始来源到实际入模内容的关联，不用转换结果覆盖原文；不保存模型内部思维链 |
| 已采纳上下文版本 | 可回查某次模型请求关联的上下文版本及有序输入 ID；“已选中/已保存入上下文”与“请求已发出/响应已产生”应有事实依据 |
| 去重和有序 | 客户端幂等标识与服务器调查内顺序各司其职；不用文本内容或客户端时钟作唯一去重/排序依据 |
| checkpoint | 采纳标识与可恢复消息状态相符；不能先 ack 为已采纳却未写入恢复状态，也不能恢复后把相同输入重复追加 |
| 请求与结果 | 网络超时/崩溃可能使远端是否执行未知；不宣称 exactly-once。保存调用身份与已确认结果，只有可重复且通过当前授权和适用限制检查时重试 |
| 执行隔离 | 新尝试接管后旧执行者不得提交采纳、结论或发起新调用；调查/attempt/job/checkpoint 身份不互相替代 |
| 完成/取消 | 输入接收、完成提交、取消请求存在明确排序；已取消不因新输入或自动恢复复活，取消请求与取消完成分开 |

“选中消息”可以先形成可恢复的下一请求状态，但不能仅从队列取出即宣称成功。若存储故障导致采纳记录或产物缺失，应失败可见；不得静默丢弃输入、伪造 checkpoint，或用程序补出 Agent 结论。

### 8.3 映射到现有架构时的待验证项

- **PostgreSQL 业务层**：原始补充与调查状态的持久化入口，负责可追溯顺序、幂等接收与结束/取消门禁；不把 Procrastinate 的 job payload 当长期对话记录。
- **LangGraph 状态**：承载已确认上下文、待发请求对应版本、有序采纳信息、工具结果与适用主动探测专项限制引用，不增加通用预算字段。安全边界应落在实际 graph 步骤/检查点提交之间，而不是 UI 的 turn 名称上。
- **LangGraph 恢复**：必须针对选定版本验证消息合并/reducer 的去重行为、checkpoint 提交点、节点重放、工具批次恢复、interrupt/resume 语义及故障窗口。仅凭使用 checkpointer 不能保证输入采纳与业务 PostgreSQL 事务原子一致。
- **Procrastinate**：安排开始或恢复；输入到达运行中调查不应无条件派出第二个并发执行者。等待/中断调查如何被唤醒要验证可靠交接，不预设任务队列就是输入邮箱。
- **共享数据库也不等于共享事务**：业务写入、checkpoint saver、队列入队是否可用同一事务/连接须实际验证；如果跨提交，要证明中断后的对账/再安排不会漏处理或重复推进。
- **上下文/权限**：新的用户线索可以影响 Agent 下一步调查选择，但不可通过消息改工具权限或恢复已取消任务；外部日志与文档仍为不可信数据。

本次没有阅读选定版本的 LangGraph/Procrastinate 源码或运行组合，因此上述映射全部是待验收要求，不是库能力证明，也不建议新增框架。

### 8.4 建议验收案例（没有执行）

1. mock 模型断言：补充在 T1 streaming 中到达，T1 请求不可见、T2 请求按序可见，且不新建调查。
2. 两工具串行/并行：补充不修改在途调用；整批结果可靠后再交付，结果有 toolCallId 且无缺失。
3. 两条补充＋重复网络提交：原始记录幂等、顺序稳定、下一请求不重复追加，不以文本相同误删合法消息。
4. 接收已提交后进程死亡：补充仍可追溯；采纳提交前后分别故障，恢复的上下文版本与 ack 一致。
5. checkpoint 失败、模型结果缺失：直接失败或有限重试，无静默降级、无程序生成结论；正常产物断言来自预期 Agent/工具路径。
6. 最后一响应结束与补充并发：在完成门禁前接收的消息不被正常完成跳过；门禁后到达明确未纳入，不覆盖旧结论。
7. 取消请求、在途工具结果、补充与旧 Worker 返回并发：不启动新调用、不错误标为正常完成、不被恢复或补充复活。
8. 用户回答补充问题与技术恢复分开；主动探测专项限制不因回答或恢复重置，当前授权须重新检查；有限错误重试／恢复次数不等于总请求配额；人工等待的恢复不能靠自然语言猜测。

## 9. 已读测试、证据强度与受限项

**以下是阅读源码与断言，不是运行测试；没有安装依赖、启动 Pi 或调用模型。**

| 测试文件 | 实际读到的关键内容 | 能支持什么 |
|---|---|---|
| C `packages/agent/test/agent-loop.test.ts` | 721–917：并行完成/历史顺序、顺序执行两个工具都成功后才注入；1003–1069：取消补齐结果；1581–1623：prepareRequest 后不再取队列；1703–1753：prepareNextTurn 期间补取 | 当前批次边界、并行顺序、特定 abort 与准备竞态 |
| C `packages/agent/test/agent.test.ts` | 649–666：入队尚不在消息状态；1043–1152：steering 优先、error/aborted/end 保留队列、peek 不消费 | core 队列性质及早退出路径，不证明持久性 |
| C `packages/coding-agent/test/suite/agent-session-queue.test.ts` | 完整读取：one-at-a-time/all 的 user/assistant 序列、input handler 变换、pending 数量在 message_start 前减少、agent_end 中排入 follow-up 后被外层处理 | 会话包装与核心区别、交付和 UI pending 行为 |
| H `packages/agent/test/agent-loop.test.ts` | 旧 skip 用例的工具执行与错误结果断言，尤其 388–413 | 旧版确实只执行第一个工具，且下一请求看见补充 |

特别限制：会话测试有 “after the current run finishes” 的名称，但不能仅凭测试名推断已经发生低层 `agent_end`；应结合 runLoop 的实际 follow-up 选择点判断。没有检查所有扩展、RPC 客户端或第三方集成，更没有验证其断电持久性或多进程接管。未完整审计实验性 pi-durable，未进行性能、安全或取消延迟测试。

## 10. 唯一建议继续对齐的决策

**首期是否只提供一种“补充到当前调查”的输入语义：补充先持久化，统一等当前模型响应及整批工具完成后，在下一模型请求前按序采纳，不先提供 Pi 式 steering / follow-up 双模式？**

本次不把“调查已完成后的输入如何归属”扩展成第二个待选方案；该项保持未决定，不能默认新建调查或修改已完成结果。

## 11. 一手来源索引

以下除 H 外均固定到 C；行号对应 GitHub 文件本身，不引用本地抓取输出的拼接行号。

- **[S1] 历史官方根 README / 项目身份**：<https://github.com/earendil-works/pi/blob/9a53d950c4fee96b16444eec56020884ac3dffb6/README.md#L16-L32>。明确 Pi Monorepo、coding-agent、agent-core 及旧 npm scope。
- **[S2] 当前官方根 README**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/README.md>。确认当前 Pi harness、包列表和新 scope。旧名解析使用 `gh api repos/badlogic/pi-mono`；快照元数据为 <https://github.com/earendil-works/pi/commit/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf>。
- **[S3] core 官方 README**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/agent/README.md>。Event Flow、Request preparation、continue、Steering and Follow-up、低层流限制。
- **[S4] 当前循环源码**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/agent/src/agent-loop.ts#L172-L330>；工具批与并行实现 <https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/agent/src/agent-loop.ts#L518-L723>。
- **[S5] 当前 AgentSession 源码**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/coding-agent/src/core/agent-session.ts>。重点 1207–1287（交付/保存）、1980–2144（外层运行与 settle）、2190–2477（prompt、输入加工与队列）、2632–2673（清队列/abort）。
- **[S6] SessionManager 源码**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/coding-agent/src/core/session-manager.ts#L1190-L1252>。首次写入条件、append 与写失败回滚；entry 类型见同文件 183–194。
- **[S7] 当前 Agent 源码**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/agent/src/agent.ts>。PendingMessageQueue 149–179，以及 steer/followUp、continue、生命周期与 loop config。
- **[S8] core changelog**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/agent/CHANGELOG.md>。重点 v0.32.0、0.58.0、0.58.4、0.65.0、0.68.1、0.87.0。
- **[S9] H 旧循环源码**：<https://github.com/earendil-works/pi/blob/9a53d950c4fee96b16444eec56020884ac3dffb6/packages/agent/src/agent-loop.ts#L363-L416>。逐工具 steering 检查、skipToolCall 及错误结果。
- **[S10] C core loop 测试**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/agent/test/agent-loop.test.ts>。本文 §9 列出已读断言范围。
- **[S11] C Agent 测试**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/agent/test/agent.test.ts#L1043-L1152>；内存入队断言见同文件 649–666。
- **[S12] 当前官方交互说明**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/coding-agent/docs/usage.md#L31-L40>。
- **[S13] H 旧 loop 测试**：<https://github.com/earendil-works/pi/blob/9a53d950c4fee96b16444eec56020884ac3dffb6/packages/agent/test/agent-loop.test.ts#L310-L414>。
- **[S14] 当前会话文档与格式**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/coding-agent/docs/sessions.md>；<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/coding-agent/docs/session-format.md>。
- **[S15] 独立实验性 durable 包说明（仅划分范围）**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/durable/README.md#L1-L100>。
- **[S16] 当前交互 UI 源码**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L5043-L5084>；queue_update、agent_end、agent_settled 的处理见同文件。
- **[S17] 当前会话排队测试**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/coding-agent/test/suite/agent-session-queue.test.ts>。
- **[S18] core 事件/模式类型**：<https://github.com/earendil-works/pi/blob/cf8c2dc0fd0e23303cdd435ab603a97f6edf2daf/packages/agent/src/types.ts>。QueueMode、ToolExecutionMode、AgentEvent。
- **[S19] 已查询发行版参照**：<https://github.com/earendil-works/pi/releases/tag/v1.7.0>；固定标签提交 <https://github.com/earendil-works/pi/commit/fb0fe823539f6d04850f6e34748c01f01f212e1f>。本次没有以该版本替代 C 逐文件论证。

本地约束依据（只读，未修改）：

- `D:/Repo/FaultLens/GLOSSARY.md`
- `D:/Repo/FaultLens/docs/research/FaultLens调研报告.md` §3.1
- `D:/Repo/FaultLens/docs/adr/0002-durable-investigation-execution.md`
- `D:/Repo/FaultLens/docs/adr/0003-incident-centered-evidence-model.md`
