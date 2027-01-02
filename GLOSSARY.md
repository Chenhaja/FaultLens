# FaultLens 业务术语

用于阅读本次调研与后续讨论。中英文名称共同作为统一业务用语，后续数据模型和接口命名以英文术语为依据；这里不规定数据库结构、具体类名、框架或已批准功能。

本文是本仓库唯一的业务词汇表，不另建内容重复的 `CONTEXT.md`。定义保持一至两句；仅在存在容易混用的别称时添加 `_Avoid_（避免代称）`，其中列出的词不用于替代当前术语，不表示对应概念不能独立存在。

## 调查对象与数据接入

**FaultLens**：本次讨论中的智能故障调查平台工作名称，候选用途是通过工具收集运行证据，辅助判断原因并提出建议。

**调查目标（Investigation Target）**：被观察的主机、进程、容器、服务或其他明确对象；不默认等于访问Web页面的用户电脑。

**观测数据源（Observability Data Source）**：提供指标、日志或调用链等观测数据查询的系统；与负责收集、转发数据的采集器相区分。

**告警来源（Alert Source）**：向平台提供告警通知的系统；通知提供调查线索，不等于完整观测数据或已证实的根因。同一产品可以同时承担告警来源与观测数据源的角色。

**数据源连接（Data Source Connection）**：访问某个观测数据源所需的地址、认证及访问范围；解决去哪里查询、是否有权限的问题，不代表已确定目标对应的数据。

**数据源映射（Data Source Mapping）**：调查目标与各观测数据源中查询标识之间的对应关系；由 Agent 在调查中按需解析、验证和修正，并留存使用依据、适用范围及不确定性，不依赖用户逐项批准，也不视为永久正确的固定配置。

**映射候选（Mapping Candidate）**：从授权范围内的观测数据源发现、供 Agent 判断是否对应调查目标的查询标识或其组合；候选可以先于目标发现，但其存在不表示已确定与目标的对应关系。

## 调查与恢复过程

**运行观测（Operational Monitoring）**：对目标日常运行状态及其变化的持续观察，为异常发现、故障调查和恢复验证提供依据。

**故障现象（Fault Symptom）**：观察到的不符合预期的行为，例如卡顿、接口超时、错误率升高；它不是已经证实的根因。

**异常检测（Anomaly Detection）**：依据规则、统计基线或学习模型，识别观测数据中值得关注的异常候选；检测结果不等于已经定位根因，也不必自动产生告警。

**周期巡检（Scheduled Health Check）**：按计划对已登记目标执行有界健康检查，识别值得进一步调查的问题或风险；不等于持续检测全部遥测，也不保证覆盖所有故障。

**告警（Alert）**：由规则或检测方法发出的异常信号；多条告警可能来自同一事件，一条告警也不必代表已经确定故障。

**故障事件（Incident）**：组织相关现象、告警、影响、调查、处置记录及恢复验证的业务单元；一次事件可以包含多次调查，不等于一次任务执行。
_Avoid_（避免代称）：告警（Alert）、调查任务（Investigation Task）。

**会话（Chat Session）**：用户与助手连续交流的空间，可包含普通问答、多个 ReAct Turn、调查展示、补充及结果解释；同一会话不代表同一调查，会话继续不等于恢复或重开某次调查。

**会话处理（Conversation Processing）**：针对用户消息理解意图、直接回答、澄清或发起调查的处理过程；与实际调查执行区分，处理失败不等于已经创建或执行了调查。

**消息重试（Message Retry）**：用户对已明确处理失败的原消息主动再次请求处理，不重复追加用户消息；与网络重传、发送新消息和重新发起调查区分。

**调查（Investigation）**：会话中围绕一个排查问题形成的展示和结果聚合，与 ReAct Turn 是一对多关系；一个调查可包含多个 ReAct Turn，每个关联 Turn 保留其报告正文、工具调用和证据关联。调查不是工具执行、证据或 WAL 的唯一归属。调查由 Harness 在需要正式展示或结果交付时创建或更新，状态可为 `running`、`completed`、`failed` 或 `cancelled`；`cancelled` 只由显式取消调查产生。取消调查操作同时取消当前 ReAct Turn（若有）；单独取消 ReAct Turn 不改变 Investigation。取消后的 Investigation 不再接受新 Turn，迟到的 Turn 结果不得改变 Investigation 终态；它仍可展示。UI 分别提供“取消本轮”和“取消调查”操作，前者只改变 Turn，后者改变 Investigation，并可同时取消当前 Turn。
_Avoid_（避免代称）：调查任务（Investigation Task）、故障事件（Incident）。

**调查展示名（Investigation Display Name）**：调查首次物化时的用户可见短标题；优先从首个 `report` 或 `handoff` 正文的第一行提取，只有调查尚无可用名称时才使用，提取失败或没有正文时回退到创建该调查的首条用户消息。展示名是展示字段，不是模型协议、恢复门禁或完成条件，后续 ReAct Turn 不覆盖它。

**会话上下文（Conversation Context）**：由 Harness 管理的一次 ReAct Turn 运行时视图，包含当前会话的 `messages`、`active_investigation` 选择、可用工具以及按授权可见的历史工具结果和证据。当前 Turn 执行期间，`messages` 是 Harness 的内存运行状态；checkpoint 是恢复时读取的持久化材料，不是每个模型响应轮都重新读取的运行时真源。Harness 在 Turn 执行前可委托 Context Manager 生成压缩快照；Turn 结束后才把 `AgentRunResult` 纳入 `messages` 并委托持久化组件保存。Context Manager 只组织模型可见的请求上下文，不负责拼接用户调查时间线或决定哪些 Turn 出现在调查展示中。会话上下文可以在 Turn 启动时提供已有 Investigation 的材料，但不预先决定该 Turn 是否写入 `investigation_turns`；结果交付时再按执行轨迹和 `AgentRunResult` 决定持久关联。

**调查关联 Turn（Investigation Turn Link）**：连接 Investigation 与 ReAct Turn 的持久关系；一个 Investigation 可以关联多个 ReAct Turn，一个 ReAct Turn 最多关联一个 Investigation。工具调用、WAL、证据和报告先归属于 conversation/Turn，只有建立该关系后才进入 Investigation 的聚合展示。

**调查上下文（Active Investigation Context）**：当前会话选定的调查及其展示状态；`active` 表示会话上下文中的当前调查，不表示当前存在运行中的 Worker 或调查可继续。能否继续必须结合 `active_investigation_id` 对应 Investigation 的状态判断；仅 `running` 可作为后续 ReAct Turn 的调查上下文选择。它不是 Context Manager 的独立模型视图，也不负责组织用户调查展示；`active_investigation_id` 在显式取消调查或 `react_loop` 结束并导致调查状态变化时随会话状态持久化；切换到新调查时更新为新调查，不自动关联旧调查。

**调查引用（Investigation Reference）**：在消息中指向已完成且已交付报告的调查成果，供阅读、解释或后续调查参考；不改变消息的调查归属，也不自动重跑或推进被引用调查。

**执行尝试（Execution Attempt）**：同一 ReAct Turn 的一次实际运行或崩溃恢复代次；由 ReAct Turn 与恢复次数确定，Worker 进程身份只用于执行权围栏。自动恢复不产生新的 ReAct Turn。

**调查补充（Investigation Supplement）**：用户针对调查提供的新增现象、背景或纠正信息；平台已接收不等于 Agent 已纳入判断，且不等于现场观测证据。

**模型响应轮（model_turn）**：一次模型响应及其提出的整批工具调用；不等于一次完整 ReAct Turn，也不等于完整用户—助手对话。
_Avoid_（避免代称）：对话轮次、一次调查。

**ReAct Turn**：一次由 Harness 创建并交给 `react_loop` 运行的完整 Agent 执行单元；包含一个或多个 `model_turn`，可因用户提问、报告交付、调查交接、普通回答或失败返回结果。`react_loop` 是实现，不是另一个生命周期实体。Worker 崩溃恢复沿用同一 ReAct Turn，并通过恢复次数区分执行代次。

**AgentRunResult**：一次 ReAct Turn 的最终运行结果，区分 `report`（正式调查正文）、`handoff`（模型在未发起工具调用时开始输出报告但未形成可交付正文，ReAct Loop 再额外请求一次无工具模型响应，以较低要求生成供后续处理者接续的内容；该补偿请求不受正常 `model_turn` 上限限制，仍无正文时使用固定 fallback）、`failed`（该 Turn 未能交付），以及 `none`（未形成调查性结果，例如普通会话回答）。该结果用于 Harness 交付，不等同于 Investigation 状态；`none` 不创建 Investigation。

**Turn 交付（Turn Result Delivery）**：ReAct Turn 结束后，Harness 将 `AgentRunResult` 纳入当前 `messages`，再委托持久化组件保存会话、Turn、Investigation 及其关联的业务结果。它是正式会话结果的交付边界，不等同于工具 WAL 事件的即时记录。

**调查展示（Investigation View）**：面向用户组合展示 Investigation、关联 ReAct Turn、报告或交接正文、工具调用和证据的查询结果；不参与 ReAct Loop、工具执行、恢复或模型可见上下文组织。

**Tool Execution Pipeline（工具执行管线）**：协调 Agent 工具从请求校验、执行身份与状态管理，到领域执行、结果交付及恢复的通用生命周期；不取代领域执行器的操作语义、授权和业务校验。

**Agent 工具（Agent Tool）**：Agent 可在处理过程中请求执行的一种能力，通过明确的输入契约返回结果；工具可用于读取信息、查询观测或执行受限操作，工具可用不代表权限已授予或操作已经发生。

**工具集（Tool Set）**：某类 Agent 处理过程中可供调用的一组 Agent 工具；工具集限定可调用范围，不替代单个工具执行时所需的授权与校验。

**逻辑工具调用（Logical Tool Call）**：Agent 在某个模型响应轮中提出的一次工具调用，恢复时沿用其身份；与参数相同但重新发起的新观测相区分。

**AgentToolContext**：一次 Agent 工具调用获得的专用执行资源，由 Tool Pipeline 按工具创建；包含该工具所需的连接字典、集成配置和专用能力。它不包含完整 Harness、`messages`、WAL、checkpoint、Investigation 展示或会话交付，不是通用 Service Locator。具体集成负责解析自己的连接配置，工具返回领域结果，Tool Pipeline 负责调用生命周期和结果归集。

**工具结果（Tool Result）**：**Agent 工具**为一次**逻辑工具调用**返回、供模型理解本次调用的结果，包含工具报告的成功、失败或结果未知等情况。后续交付保留工具给出的业务状态、错误原因及限制。

**工具执行记录（Tool Execution Record）**：记录一次逻辑工具调用的实际执行或重试的请求、执行情况、结果状态及限制，同一逻辑调用可有多条执行记录；执行成功不代表某个业务判断成立，也不等于取得了现场证据。

**用户陈述（User Statement）**：用户提供的现象、背景或判断，保留用户来源，不自动视为现场观测证据；调查补充可包含用户陈述，但用户陈述不限于补充阶段。

**证据（Evidence）**：实际取得、带有来源、目标、时间范围和可回查引用的观测结果，用于支持或反对某个判断；与工具执行记录、用户陈述及 Agent 的解释相区分。

**证据快照（Evidence Snapshot）**：当时取得并保存的有界观测结果，连同来源、查询条件、时间及处理和完整性限制，用于核对历史判断的依据；不等于全量遥测或重新查询所得的新结果，保留到期后可能不可回查。

**调查报告（Investigation Report）**：汇总一次调查的范围、结论及确定程度、关键依据与原因解释、局限和下一步的完整结果；不确定结论也是有效结果，报告交付不等于故障恢复。

**主动探测（Active Probe）**：从明确执行位置向独立明确授权的目标发起受限检查，获得当时的响应或可达性观测；不同于查询已有遥测，其结果不代表其他位置或历史时刻的情况。

**主动探测授权（Active Probe Authorization）**：对明确目标和检查行为的独立许可，不由观测查询权限或发现的地址自动推导；可预先配置，也可在调查内明确确认，后者仅对当前调查有效、可撤销，不自动成为长期授权。

**排查手册（Runbook）**：描述某类问题如何检查和处理的知识材料，提供排查指导，不限定为固定执行流程；它不是当前目标的现场证据。

**根因假设（Root Cause Hypothesis）**：待验证的原因解释；在排除替代原因并获得足够证据前，不作为确定根因陈述。

**处置建议（Remediation Recommendation）**：针对故障提出的候选处理方案，说明适用条件、预期效果及风险；提出建议不表示已经执行处置。

**处置（Remediation）**：对目标采取的操作，例如修改配置、回滚或重启；执行处置不代表故障已经恢复。

**恢复判据（Recovery Criteria）**：判断受影响目标是否恢复预期行为的约定条件，包括观察范围、指标或测试要求及持续时间。

**恢复验证（Recovery Verification）**：使用约定的外部指标、负载或测试请求，检查目标是否重新满足预期行为。

## 实验与成果

**故障注入真值（Fault Injection Ground Truth）**：实验者记录的实际注入原因、对象和时间，只供评估使用，应与待测调查过程隔离。

**离线调查（Offline Investigation）**：在固定观测数据上执行的取证和判断，目标系统不会因调查动作而改变。

**在线故障实验（Online Fault Experiment）**：在运行环境中施加负载、注入故障、调查并验证结果的可重复实验。

**检测效果（Detection Performance）**：发现异常的表现，例如误报、漏报和检测延迟；与根因定位及恢复结果分别评价。

**根因定位效果（Root Cause Localization Performance）**：对候选原因进行判断或排序的表现；不能由异常检测分数直接替代。

**独立实现经历（Independent Implementation Experience）**：本人负责关键取舍、核心开发和验证，并能修改与排错；允许使用开源组件、文档和AI辅助。
