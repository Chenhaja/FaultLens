# AIOps 检测与调查的产品边界研究

> 日期：2026-12-02（环境日期）。
> 状态：前台研究；官方仓库固定提交文档与实现已读；未安装、部署、运行、评测或压测被研究项目，不是实施批准。
> 变更范围：仅新建本文，不修改既有报告或已确认的 FaultLens 范围，不提交 Git。
> 证据等级：**事实**＝本次实际通过只读 `gh api` 阅读的一手文档/实现；**推断/建议**＝基于这些事实的产品或工程判断；**未核查**＝不可据此断言具备或不具备。

## 1. 直接回答：只做智能调查，仍有合理的 AIOps 价值

**判断：有，而且可合理定位为 AIOps 中的智能事件调查/根因分析子域；不能因此宣称覆盖持续异常发现、自动处置和自治运维全流程。** 这不是用名称证明价值，而是需要用调查质量、证据和成本证明价值。

实际样本支持职责拆分：HolmesGPT 有外部告警调查和 Agent 工具查询；Robusta Classic 有告警接收、规则富化和原生事件触发；Netdata Agent 有持续 ML 检测；OpenSearch AD 有 RCF 检测并把通知交给独立 Alerting。另一方面，HolmesGPT 还存在开源周期健康检查，Netdata 商业/试用产品还提供人工触发和定时 AI 调查。因此，市场样本并非“全都被动调查”，也不是“有 AIOps 就必须自建检测”。详细事实和限制见第 3 节。[H1][H2][H3][R1][R2][N1][N2][N6][O1]

FaultLens 的价值可来自：在对象、时间和权限约束下按需取证；根据中间证据改变下一步查询；比较故障与正常区间；关联指标、日志、trace、变更及运行状态；形成带支持/反对证据与不确定性的原因假设；提出建议并验证平台外人工处理后的恢复。这与“收到一条告警后让 LLM 改写告警文本”不同。**以上是产品价值主张，不是已实现或已测得收益。**

相应责任限制也必须明确：若外部检测没有覆盖、没有通知到达、用户没有提出问题，纯事件触发的 FaultLens 就不会自动启动调查。它可能在已启动的调查中发现未被告警的异常，但这不等于对全部目标提供持续漏报兜底。

**不能由此推出“数据库任务表足够”。** 是否自建检测决定产品职责；任务表/消息代理/事件日志由事件量、调查到达率、时长、并发、突发背压、故障恢复和重放等要求决定。两类决定必须解耦，见第 5 节。

### 1.1 现有范围不在本研究中被改写

已读原目录三份指定报告的相关上下文及 `GLOSSARY.md`。以《FaultLens调研报告》§3.1 的后续确认项为准：首期前端手动发起，API 与调查 Worker 同工程分进程；后续接外部告警；查询已有观测系统，不管理采集器，不持续摄取/存储全部遥测并自建实时检测；不开放任意 shell、不自动执行处置；授权范围内受控取证免逐次审批；由人在平台外处理并记录，再验证恢复。

原报告 §4.2 流程图后仍有“首期告警触发”的较早表述，与后续确认项不同；本研究不据此恢复旧范围，也不修改原报告。下面三条路线是供比较的候选，不是重新批准扩围。

## 2. 概念层次：不要把“没有静态规则”说成“没有阈值/假设”

以下是本文的工作定义，目的在于分别设计和评价，不是行业统一认证标准。

| 层次 | 负责什么 | 不应混同什么 |
| --- | --- | --- |
| 持续观测 | 持续采集/接收、保存和观察指标、日志、trace、资源状态 | 数据存在不代表已经检测；FaultLens 按需查询不等于自身管理采集器 |
| 静态规则告警 | 评估人工/预置表达式、阈值、事件状态及持续时间 | 规则也可很复杂；Kubernetes 原生事件触发不等于 ML |
| 动态基线/统计检测 | 根据参考时段、趋势、季节性或统计分布计算偏离 | 仍有窗口、分数界限、数据质量和分布假设；不是无阈值 |
| ML 异常检测 | 在特征上训练/更新模型并评分或分类 | 无监督不等于无配置、无冷启动、无模型假设或无误报 |
| 主动周期健康调查 | 定时对登记目标执行有界检查/Agent 调查，也可用于发布回归 | 周期任务不是每秒检测全部遥测；空档可能漏掉短暂异常 |
| 外部告警触发调查 | 接收通知，关联事件并决定是否启动调查 | 外部告警源可以是静态规则、统计、ML；集成不等于实现其算法 |
| 人工发起调查/人工调查 | 用户描述启动 Agent，或人自己按证据排查 | 人工启动不等于后续必须人工选择每个查询 |
| 根因定位 | 对原因候选排序，解释机制及支持/反对证据 | 异常分数、特征贡献或时间相关性都不是已证明的根因 |
| 处置建议 | 给出候选措施、条件、风险及验证办法 | 不是已经执行 |
| 处置执行 | 修改配置、回滚、重启等改变目标状态 | 动作成功不等于业务恢复 |
| 恢复验证 | 按约定业务测试/指标、负载和持续窗口确认恢复 | 不是“模型说好了”或“告警 resolved”就必然成立 |

**面向设计的推论：**不需要在“静态规则 + 事后问答”和“LLM 永久读取全部遥测”之间二选一。可以由专门的监控/检测器以受控周期处理指标或聚合特征，再筛选为调查候选；Agent 仅对候选和按需取证负责。下面 Netdata 与 OpenSearch 的实际实现说明，持续检测可以由非 LLM 算法完成。[N2][N3][O2]

## 3. 跨产品证据比较

### 3.1 样本、固定版本及证据口径

| 项目 | 本次固定提交 | 证据口径 |
| --- | --- | --- |
| HolmesGPT | `5fda3d9d05276ad83de3be9639cf67073025d68e` | 沿用原调研固定 SHA，本次重新读 README、Alertmanager source、Operator 调度/执行与 checks 实现 |
| Robusta Classic | `a9499042b9ed108180d6dd9b7caff90630bd3bd8` | 本次 `commits/HEAD` 返回后固定；读 README、Webhook、触发器、富化动作、Holmes-only 文档、LICENSE |
| Netdata | `4ca8ebf9c40a2e36b42b0255269a2a97948c752b` | 本次 `commits/HEAD` 返回后固定；读 README、ML 官方文档/实现/配置、AI 调查可用性文档、LICENSE |
| OpenSearch AD | `b45174b9b2506ff1e8ad6ebf58d678feb7320dda` | 本次 `commits/HEAD` 返回后固定；读 README、AD 调度/单流模型/冷启动/特征查询实现、LICENSE |

这是版本快照，不是 release 推荐、全市场调查、部署成功记录或生产效果背书。README/产品文档中的效果、耗时和资源宣传不作为本研究实测结论。每行的来源编号对应 §8 的已读固定链接。

### 3.2 核心证据表

| 项目/层次 | 触发方式 | 自己持续检测吗；算法证据 | 与调查的关系 | 开源、部署和数据前提 |
| --- | --- | --- | --- | --- |
| **HolmesGPT 普通调查** | README 提供人工交互、外部告警/工单入口；`AlertManagerSource` 拉取 `/api/v2/alerts` 或读取文件，将已存在告警变为 `Issue` | **该入口不负责检测**；读取外部 active 且未静默/抑制的告警，不是模型扫描遥测发现告警 | Agent 按需查询现有观测数据，告警是起点而非根因；不能把 Alertmanager/Prometheus 算法算为 Holmes 内建 | Apache-2.0；CLI/服务、LLM 和对应数据源权限；普通使用不以 Kubernetes 为必要条件。接入商用 backend 不代表 backend 免费或开源。[H1][H2][L1] |
| **HolmesGPT Operator/健康检查** | cron 创建 `HealthCheck`；创建处理器调用 Holmes `/api/checks/execute`；README 另列发布验证 | **有主动周期检查，但不等于通用时序 ML 检测**。已读 `checks.py` 将自然语言问题交给工具调用 LLM，返回 `passed/rationale` | 同一调查/取证能力也可主动运行；不是只有收到告警才运行，也不需要 LLM 常驻读取全部遥测 | 调度与检查源码在同一 Apache-2.0 仓库；Operator 需 Kubernetes/CRD、Holmes API、LLM 和已授权数据源；每次计划运行会消耗模型资源。[H3][H4][H5][L1] |
| **Robusta Classic** | `POST /api/alerts` 接收 Alertmanager payload；`/api/handle` 接收 K8s 事件；原生 trigger 判断 Pod 更新 | **有持续事件处理/规则触发证据，未核实通用自适应/ML 检测器**。`PodCrashLoopTrigger` 检查等待状态、重启次数、原因和限流；Prometheus trigger 匹配标签/状态 | 开源规则富化与 HolmesGPT 可选 AI 调查职责分离；确定性 `pod_issue_investigator` 检查已知 Pod 状态，不等于自主 LLM 调查 | Classic MIT；主要为 Helm/Kubernetes，Prometheus 可接已有或捆绑。Robusta 平台 UI/工作流不能只因开源 chart 能接入，就算为 Classic 开源内建。[R1][R2][R3][R4][R5][R6][L2] |
| **Netdata Agent 的 ML/告警** | 持续采集时预测；训练后台更新模型；告警由健康规则和通知机制处理 | **是**。`ml_kmeans_train` 调用 dlib 两中心 k-means；预测比较距离归一化分数与配置阈值、遍历可用模型 | anomaly bit/rate 和相关性排序可辅助人工调查；**ML 异常位不自动等于通知或已证明根因**。另有商业 AI 调查，见下一行 | Agent 核心 GPLv3+，节点/父节点需采集或接收指标、保留足够训练历史，ML 编译/配置需可用。Cloud 可选；当前 UI/Cloud 许可不能混称 Agent 开源。[N1][N2][N3][N4][N5][L3] |
| **Netdata Cloud/AI 调查（商业/试用，不归入开源 Agent）** | 手工点击告警 Ask AI/邮件链接，或输入问题；另有 daily/weekly/monthly scheduled investigations | 调查启动与 Agent ML 检测是不同层次；**AI 帮生成告警定义也不等于无规则检测** | 官方产品文档列出告警分析、相关性发现、原因假设，以及用户问题/周期调查；属于市场存在“检测 + 调查但分模块”的例子 | 固定提交文档明确 Business 或 Free Trial，消耗 AI credits；Cloud 为闭源产品。仓库里有文档不等于其服务实现开源。本次不核实价格、当前套餐变更或 SaaS 效果。[N1][N6][N7][N8] |
| **OpenSearch AD** | detector 由 job-scheduler 调度；另由 Alerting scheduled monitor 读取异常结果，按自定义条件通知 | **是**，但不是每份文档摄入就必然立即调查。`ADJobProcessor` 创建时间窗结果请求；`ADColdStart` 构造 `ThresholdedRandomCutForest`，配置 sample、trees、shingle、衰减和 anomalyRate | AD 评分、特征归因/预期值和发送通知是不同环节；不能据此推定已实现跨系统 Agent 根因调查、处置和恢复验证 | Apache-2.0 插件；需要 OpenSearch 索引、时间字段、过滤/聚合特征与模型历史。通知需 Alerting；依赖版本需匹配，不能把托管 OpenSearch 的商业功能当开源插件。[O1][O2][O3][O4][L4] |

### 3.3 HolmesGPT：外部调查入口和主动检查并存，有实际执行链

**事实。**`AlertManagerSource.__fetch_issues_from_api` L61–87 查询 Alertmanager 已产生的告警；`fetch_issues` L95–117 构造 `Issue`。它没有在这段入口实现动态异常算法，拉告警也不等于接收所有遥测。[H2]

**事实。**主动路径可追到：`SchedulerManager` 使用 `CronTrigger`/`add_job` → `execute_scheduled_check` 创建 Kubernetes `HealthCheck` → `on_healthcheck_create` L78–87 调 `execute_check` 客户端 → HTTP `POST /api/checks/execute` → `checks.py` 的 `_execute_ai_check`/`execute_check` 让工具调用 LLM 回答健康问题，并解析 `passed/rationale`。普通模型与 Gemini 的调用组织不同，不能保证每次只有一次模型调用。[H3][H4]

**事实与限制。**计划检查官方文档明确提示成本，支持 cron、启停、timeout、monitor/alert 模式；monitor 只记结果，alert 才向配置目的地发送失败通知。`checks.py` L179–186 对解析异常返回不通过和解析失败说明，故“不通过”不一定等于已证实业务故障。不能把这一信号直接等同根因或恢复判据。[H4][H5]

**推断。**可以借鉴“触发器 → 有界检查对象 → 调查执行”的分层；不能据此说 Holmes 没有主动性，也不能说其 Operator 已经实现 Netdata/OpenSearch 那样的通用统计/ML 时序检测。README 的 24/7 是服务运行/调度定位，不是 LLM 持续读取全部遥测的实证。[H1][H3][H4]

**未核查。**未全面追踪所有部署触发器、API 到 LLM 的每个中间分支、全部工具权限、实际准确率、调度高可用和计费。README 同时列只读设计与可选 remediation/MCP，不能用默认宣传覆盖所有工具/模式。[H1]

### 3.4 Robusta：告警富化不等于 ML；与平台和 Holmes 也不能混为一体

**事实。**`web.py` L91–114 解析 `AlertManagerEvent`，使用 fingerprint/status/起止时间组成哈希在进程缓存去重，再向 `alerts_queue` 添加触发处理。L124–130 另有 K8s 事件入口。这证明其有事件接收与任务分发，不证明其缓存/队列具备持久化或集群级 exactly-once。[R2]

**事实。**`PrometheusAlertTrigger.should_fire` 按 alertname、firing/resolved 状态、对象/namespace 前缀与 scope 过滤。`PodCrashLoopTrigger` 则在 Pod 更新中判断等待状态、`restartCount >= restart_count`（默认 2）、可选原因和频率限制。这里的“不用 PromQL”是**直接检查 Kubernetes 对象状态**，不是“无规则”“没有阈值”或 ML。[R3][R4]

**事实。**`pod_issue_investigator` 根据 ImagePull、CrashLoop、近期崩溃和 Pending 等确定性检查做富化；其函数名含 investigator，也不能据名称当成自主 AI 分析。[R5]

**事实。**README 明确把仓库称为 Robusta Classic 规则富化引擎，并指向 HolmesGPT 做 AI RCA；`holmes-only.rst` 进一步允许 chart 在不部署 runner/kubewatch 时只装 Holmes，直接连 Robusta platform，接平台事件与定时 prompt。这说明开源组件的可选部署组合和平台后台是不同职责。[R1][R6]

**未核查。**没有全面追踪 Classic 的 AI 动作调用链/定时引擎，也未审计平台后台或当前商业套餐；所以不声称其所有 AI/工作流都开源免费，更不从已读规则触发器推定全仓绝无其他算法。Classic MIT、Holmes Apache-2.0 与商业平台须分别看待。[L1][L2][R6]

### 3.5 Netdata：持续非静态规则检测确实存在，但仍有阈值、数据前提和产品层次

**事实（实现）。**`ml_kmeans_train` 使用 `pick_initial_centers(2, ...)` 与 `find_clusters_using_kmeans`；`ml_kmeans_anomaly_score` 按到各中心的平均距离，用训练最小/最大距离归一化并封顶为 100。`ml_dimension_predict` L744–839 做特征预处理，对可用模型逐个比较阈值，遇到正常分数即退出；缺失数据、样本不足、未启用/受抑制等情形会返回非异常。因此“没有异常位”不能一律解释为已有充分证据证明健康。[N2][N3]

**事实（配置）。**固定源码默认训练窗口 6 小时、最小窗口 15 分钟、每 3 小时训练、每维最多 18 个模型、dimension anomaly score threshold 为 0.99；实际受版本、运行 profile、配置、训练完成量与过滤影响。它不用人为为每条业务指标写 CPU>80% 一类静态阈值，**但仍有分数阈值、模型数量、历史窗口和预处理假设**。[N4]

**文档/源码差异。**同提交 ML 文档称“99th percentile”并宣传共识消除误报、10 分钟冷启动；已读实现却展示 min/max 距离归一化比较，配置默认最小训练窗口为 15 分钟。本文不把文档的百分位说法当源码已证实算法，不承诺 10 分钟可用、99% 误报下降、所有指标覆盖或固定检测延迟，也不把尚未凑齐 18 个模型误称为已经使用完整模型集。[N2][N3][N4][N5]

**事实（检测不等于通知）。**ML 官方文档把其定位为调查辅助而非直接告警来源；同仓库另有 anomaly flags 告警指南，说明可对异常数量另设告警条件。二者不矛盾：ML 产生异常位/率，是否通知还要看规则及部署。不能保证所有 ML 异常默认都会推给 FaultLens。[N5]

**事实（商业调查）。**官方文档另有 AI Investigations、Scheduled Investigations、Alert Troubleshooting，明确 Business/Free Trial、AI credits，触发包含人点告警、输入问题和定时执行。AI Alerts Automation 还可用自然语言生成待人审核的规则定义；这不意味着运行时已经不依赖规则。**这些产品文档公开不代表 Cloud/AI 服务源码开源。** Agent GPLv3+、闭源 UI 与闭源 Cloud 要分开。[N1][N6][N7][N8]

**未核查。**没有审计 Cloud/AI 服务实现、MCP 全部能力或商用服务实际表现；没有运行验证模型训练、缺失数据和规则通知；没有读取每个采集器或所有特征提取算法。

### 3.6 OpenSearch AD：RCF、计划检测与通知条件是三个层次

**事实。**README 明确 RCF、Job Scheduler 和独立 OpenSearch Alerting；Alerting monitor 另按自定义条件检查 AD 结果。源码 `ADJobProcessor.createResultRequest` 创建配置 ID 和开始/结束时间的请求；`ADSingleStreamResultTransportAction` 接入 `ADRealTimeInferencer` 和结果写请求，说明不是只在 README 宣称“AI”。[O1][O2]

**事实。**`ADColdStart.trainModelFromDataSegments` L164–226 从样本建立 `ThresholdedRandomCutForest`：维数与 feature 数、shingle 相关，配置 sample size、tree 数、time decay、最低输出样本、anomalyRate、normalize，按 shingle 选择插补/标准模式。`SearchFeatureDao` 从配置索引、时间字段、过滤条件和聚合构造输入。因此它检测的是配置的数据/特征，不是自动理解全业务语义；学习型检测仍有阈值与数据前提。[O3][O4]

**证据边界。**`ADModelManager` 内已读 `getTRcfResult` 显式为 deprecated，故不能拿旧方法当当前单流完整执行链；其模型构建/评分片段只作为辅助证据。本文以当前单流 action、冷启动实现与调度 README/processor 支持 RCF 和模块边界，不声称已走完所有实时/历史、多实体推断分支。[O2][O3][O5]

**推断。**即使产品展示 attribution/异常特征，也不自动证明故障机制。用 AD 结果触发 FaultLens 是一种可行集成候选，不代表 FaultLens 内建 RCF，也未验证 webhook、字段映射或版本兼容。

**未核查。**未逐个审计历史/高基数检测、额外 Insights 模块和 Alerting 当前源码，也没有核实所有部署上限、异常漏报和各托管服务套餐。不能把本节理解为 OpenSearch 生态“不具备任何调查/解释功能”。

### 3.7 样本比较能支持什么，不能支持什么

**支持的判断：**告警产生、告警运营、调查入口、调查推理、通知和处置可以拆成不同组件/产品；同一产品族也可以再组合。Holmes 的周期检查与 Netdata 的商业周期调查还说明，“没有外部告警也能主动启动”是另一条独立路线，不必默认变成全遥测 ML 检测平台。[H3][N6][R1][O1]

**不支持的判断：**所有市场产品都这样拆、只调查必然有商业竞争力、功能多就效果好、全部集成都免费开源，或任务表/某消息中间件有确定容量。

## 4. FaultLens 三条可选范围：价值、复杂度、漏报与维护

全部为建议；相对复杂度不是工期估计或已验证难度。**A 是当前已确认边界的解释；B/C 是若用户日后明确要求才考虑的扩围。**

| 路线 | 真正负责的事与价值 | 复杂度/维护负担 | 漏报和其他盲区 |
| --- | --- | --- | --- |
| **A. 外部检测 + 智能调查**（首期人工，后续接告警） | 检测可在外部使用静态规则、统计或 ML；FaultLens 把告警/描述变为有证据、可追踪、可重试的调查；做原因假设、建议、平台外人工处置记录及恢复验证 | 不承担检测器生命周期，但仍有数据接入/映射、单次查询与并发限制、调查可靠性、证据保留、模型使用成本和评测；首期不建设通用调查预算；不是只有 CRUD | 上游漏检/静默/传输失败、人工未察觉时没有调查；调查召回率不能冒充端到端故障发现率 |
| **B. 外部或内置自适应检测 + 调查** | 若使用外部 ML 结果，可扩充触发覆盖而不自研算法；若内置，应先限定目标/指标/窗口，检测产生候选后走同一调查流程 | **外部检测**仍需分数/版本/字段契约和误报治理；**内置检测**额外承担训练/冷启动/漂移、特征、高基数、缺失数据、基线、模型存储、回放和告警策略。两者不能写成同等工作量 | 低流量、无历史、模型学入异常、季节/版本变化、未建模业务语义；自适应会误报也会漏报，不是无规则万能发现 |
| **C. 周期健康检查/主动有界调查 + A** | 对登记目标定期检查服务/依赖、发布回归或风险，补充无告警入口；可以仅生成报告或筛选问题再建事件 | 额外计划/目标清单、频率、错峰、跳过重叠、租户配额、权限、成本、错误状态、去重和升级策略；每次都调 LLM 会形成固定预算负担 | 检查间隔内短暂故障、未覆盖业务路径、采样/数据缺口、检查自身不可用；周期正常不等于真实流量均正常 |

### 4.1 不靠不现实的“LLM 看全量遥测”换主动性

**建议分层：**已有观测后端保存数据 → 有界指标/特征检测或登记计划生成候选 → 抑制/去重/优先级 → 调查 Worker 按需查询 → 证据与假设 → 建议 → 人工处理 → 约定窗口恢复验证。周期调查可以在没有告警时取证，查询/样本缺失必须显式标记，不能用确定性 fallback 伪造 Agent 的结论。

内置检测不是“LLM 每秒扫全量日志/trace”；使用成熟外部检测也不意味着 FaultLens 不处理时序、原始日志片段和 trace。主路径应以最少的有界查询得到足够证据，同时保留采样、截断和覆盖率信息。

C 的“周期健康检查”也不能偷换成已否定的定时映射扫描。现阶段映射候选仍由首次配置、调查中疑似失效提示或用户主动刷新生成，经用户确认保存；自动周期映射维护如有需要必须单独确认，不在本文批准。

### 4.2 如何证明价值，而不让 AIOps 名称替代结果

**建议分别评价：**

- 检测侧（自有或外部）：检测覆盖、误报/漏报、检测延迟；模型/规则/目标与数据集版本。
- 调查侧：有正确根因候选的比例、错误确信率、证据可回查率、工具执行正确性、缺失证据时是否明确失败/不确定、时间/token/查询成本。对比人工/固定手册或固定流程/不同 Agent 策略，不能只比报告长度。
- 端到端：从故障发生到触发、排队、完成调查、人工处理、恢复确认分别计时；外部没有触发的案例仍记为检测缺口，不能从分母删除后声称端到端高召回。
- 恢复：使用独立约定的业务请求/指标、负载与持续窗口；不得以处置按钮完成或 LLM 断言替代。

本文没有执行上述评测；收益仍待实验。

## 5. 把触发方式与任务分发解耦：不能简单判定任务表足够

以下均为工程分析/建议，不是外部项目容量事实或选型结论。

### 5.1 至少区分三种负载

1. **遥测数据流**：指标样本、日志、span 的持续量；当前由外部后端承担，不通过调查任务系统逐条搬运。
2. **事件/告警入口流**：重复通知、resolved 更新、告警风暴、人工描述、计划运行。规则告警也可能有巨大突发，ML 检测也可能只输出少量候选。
3. **实际调查任务流**：经过路由/关联/去重/限流后真正派发的任务；同一事件可有初查、补查和恢复验证，不与告警一对一。

因此，“不摄入全量遥测”只是减少一类负载，不证明剩下的调查负载低或简单；“接收告警”也不自动要求 Kafka。

### 5.2 调查容量由什么决定

- 到达率 `λ`、峰值/突发持续时间、每事件调查次数与扇出；去重后仍有多少任务。
- 平均及 p95/p99 调查时长 `T`；LLM/后端查询长尾、重试、等待配额都会占用时间。`λ × E[T]` 可作为稳定状态平均在途工作量的粗略估算，**不是吞吐保证**，更不是突发容量证明。
- Worker 并发上限、每调查并行取证数、模型 token/RPM/TPM 限额、数据源并发、数据库连接/锁竞争、证据写入量和租户公平性。
- 排队时延目标、优先级、公平性、超时、取消与过期任务；下游故障后的背压/熔断和积压可见性。
- 任务持久化、崩溃恢复、重复投递、租约/fencing、重试/死信、重放、审计保留；同一个任务执行一次和产生一次业务结果是不同语义。
- 一个消费者组的横向竞争消费，与多个独立消费者各收一份事件的 fan-out 是不同要求；工作队列也不自动提供任意历史重放。

### 5.3 任务表和独立消息代理，都是有条件候选

| 选择 | 必须具体验证的点 | 不能据名称默认获得的性质 |
| --- | --- | --- |
| 数据库任务表/数据库队列 | 事务创建、竞争领取、索引/锁、租约、心跳、过期恢复、幂等、轮询/通知、重试退避、积压治理、归档；API/Worker 分进程可共享此机制 | “在数据库里”不等于无重复、不丢任务、不会热点争抢或天然易扩容；也不能不测就断言只能小规模 |
| 独立消息代理/任务队列 | ack/visibility、重投/重试、并发、公平性、背压、DLQ、保留期、顺序与消费者组语义；数据库写任务与发消息的交接一致性 | 不等于端到端 exactly-once、自动解决幂等、模型额度或后端慢查询；入队和数据库提交可能有一致性缺口 |
| 可重放事件日志（仅需求成立时） | 保留/分区、消费位点、独立订阅者、重放隔离、schema 版本与隐私删除 | 不等于长任务执行器或调度器；需要另处理任务状态和超时 |

若有数据库→代理双写，可以评估事务 outbox 等可靠交接；这是针对具体一致性需求的候选，不是本研究要求新增组件。独立代理不必然降低维护成本，数据库任务表也不必然足够。

**选型门槛：**在约定部署/数据源和模型配额下，测峰值到达、长尾调查、worker/数据库重启、重复通知、下游超时/429、积压恢复、取消和重放。记录 `queue_wait`、`backlog_age`、完成率、重复业务结果、恢复耗时、查询/token/费用及数据库负载，再决定。本文没有压测，不能承诺任何 QPS、并发或“一个任务表够用”的容量。

## 6. 建议用户先确认的单个产品职责问题

> **既有“外部观测/检测 + FaultLens 智能调查”的职责边界是否继续成立，还是现在明确要把“无人报告、上游未告警时也主动发现问题”纳入 FaultLens 自身承诺？**

这是确认是否变更职责，而不是把已确认范围重新置为未定。若继续既有边界，保持首期人工入口、后续接告警，先证明调查闭环；若改变，应在 B 的外部/内置检测与 C 的周期健康检查中再细化，不自动承诺全量实时检测。无论答案是什么，任务表/消息系统仍须单独按第 5 节验证。

## 7. 核查限制、访问记录与未运行项

### 本次实际完成

- 在原目录读取指定三份文档必要上下文及术语表，而非仅在工作树副本里推断。
- GitHub 全部通过只读 Bash `gh api`；读取固定 tree、文件正文/选定行和许可证开头；未 clone、安装依赖、运行项目或测试、执行处置、提交 Git。
- Robusta/Netdata/OpenSearch SHA 来自本轮 `commits/HEAD`；Holmes 固定于原研究 SHA，不宣称它是当日最新 release。
- 只将实际读到的文档/源码列为实证；原调研里的历史日期、性能或能力声明不替代本轮外部证据。

### 访问限制

- 最初 Robusta `commits/HEAD` 请求出现 **TLS handshake timeout**，同批其他调用被取消；这不是权限拒绝。之后只读 `gh` 请求成功，才取得本文所用内容。
- OpenSearch 官方网页 `https://docs.opensearch.org/latest/observing-your-data/ad/index/` 的 WebFetch 返回域名安全检查/网络策略错误，没有正文；没有改用其他 HTTP 客户端、镜像、代理或替代域名绕过。该网页不作为已读证据；本研究继续使用原先已成功授权的官方 GitHub 仓库路径核查实现。
- 官方仓库自带文档是已读一手资料，但不等于访问了所有线上文档站或商业产品。当前定价、套餐、托管 SLA 与商业服务实现未全面核查。

### 未运行与不可宣称

- 没有检测精确率/召回率、根因准确率、成本、容量、延迟、故障恢复或生产安全的实测结果。
- 没有证明所有 trigger、模型、数据源、部署模式或商业/开源目录的完整能力，也没有核查全部上限和安全机制；“未查到/未核查”不等于不存在。
- 没有调用 LLM 运行案例、验证 token/费用、触发告警、探测业务系统或恢复实验。没有将模型输出存在视为预期路径已执行。
- 来源只证明所引版本文档声明和已读实现；商业 AI 效果描述、Netdata 的误报降低/耗时宣传及 Holmes 24/7 宣传不作为实测收益。
- 唯一新成果为本文；A/B/C 与分发机制均非批准实施，其他既有文件不修改。

## 8. 一手来源索引（均固定 commit，均经本轮 `gh api` 实际读取）

编号在正文就近标注；实现用文件和函数/行号定位。许可证仅核对正文/开头及相关文件标记，不构成整个依赖树的许可审计。

### HolmesGPT

- **H1**：[README](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/README.md)：人工/外部入口、Operator、安装、工具集、可选 remediation、许可声明。
- **H2**：[AlertManagerSource](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/sources/prometheus/plugin.py#L61-L117)：外部告警获取与 Issue 构造。
- **H3**：[scheduler/manager.py](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes_operator/scheduler/manager.py)、[job_executor.py](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes_operator/scheduler/job_executor.py)：cron 调度、HealthCheck 创建。
- **H4**：[healthcheck.py](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes_operator/handlers/healthcheck.py#L28-L104)、[holmes_api_client.py](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes_operator/client/holmes_api_client.py#L48-L116)、[checks.py](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/checks/checks.py#L39-L265)：HTTP/LLM 健康检查调用与结果解释。
- **H5**：[Scheduled Health Checks 官方文档](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/docs/operator/scheduled-health-checks.md)：cron、成本、monitor/alert、配置字段。
- **L1**：[LICENSE](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/LICENSE)：Apache-2.0 开头。

### Robusta Classic

- **R1**：[README](https://github.com/robusta-dev/robusta/blob/a9499042b9ed108180d6dd9b7caff90630bd3bd8/README.md)：Classic、Holmes、告警运营、Helm 与 SaaS UI。
- **R2**：[web.py L91–130](https://github.com/robusta-dev/robusta/blob/a9499042b9ed108180d6dd9b7caff90630bd3bd8/src/robusta/runner/web.py#L91-L130)：告警/K8s 事件接收与队列交接。
- **R3**：[PrometheusAlertTrigger](https://github.com/robusta-dev/robusta/blob/a9499042b9ed108180d6dd9b7caff90630bd3bd8/src/robusta/integrations/prometheus/trigger.py)：告警标签、状态和 scope 过滤。
- **R4**：[PodCrashLoopTrigger](https://github.com/robusta-dev/robusta/blob/a9499042b9ed108180d6dd9b7caff90630bd3bd8/src/robusta/core/triggers/pod_crash_loop_trigger.py)：原生事件条件和限流。
- **R5**：[pod_investigator_enricher.py](https://github.com/robusta-dev/robusta/blob/a9499042b9ed108180d6dd9b7caff90630bd3bd8/playbooks/robusta_playbooks/pod_investigator_enricher.py)：已知 Pod 状态的确定性富化。
- **R6**：[Holmes-only install 官方文档](https://github.com/robusta-dev/robusta/blob/a9499042b9ed108180d6dd9b7caff90630bd3bd8/docs/setup-robusta/holmes-only.rst)：可不装 runner 的平台连接与 Alertmanager 前提。
- **L2**：[LICENSE](https://github.com/robusta-dev/robusta/blob/a9499042b9ed108180d6dd9b7caff90630bd3bd8/LICENSE)：MIT 正文。

### Netdata

- **N1**：[README](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/README.md)：Agent、UI、Cloud、数据流水线和许可/产品边界。
- **N2**：[ml_kmeans.cc](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/src/ml/ml_kmeans.cc)：两中心训练、距离分数与 SPDX。
- **N3**：[ml.cc L744–839](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/src/ml/ml.cc#L744-L839)：预测阈值、可用模型与缺失/抑制条件；另阅读了训练/模型维护定位行。
- **N4**：[ml_config.cc L121–241](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/src/ml/ml_config.cc#L121-L241)：训练窗口、模型数量、阈值配置及边界。
- **N5**：[ML 官方说明](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/docs/ml-ai/ml-anomaly-detection/ml-anomaly-detection.md)、[anomaly flags 告警指南](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/src/health/guides/anomalies/anomalies_anomaly_flags.md)：辅助调查定位、宣传与实现差异、另设告警条件。
- **N6**：[AI Investigations](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/docs/netdata-ai/investigations/index.md)、[Scheduled Investigations](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/docs/netdata-ai/investigations/scheduled-investigations.md)：人工/周期入口、Business/Free Trial 与 credits。
- **N7**：[AI Alert Troubleshooting](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/docs/troubleshooting/troubleshoot.md)：告警按钮/邮件入口、原因假设、Cloud 可用性。
- **N8**：[Alerts Automation](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/docs/netdata-ai/alerts-automation/alerts-automation.md)：自然语言生成规则与审核、订阅/账户要求。
- **L3**：[LICENSE](https://github.com/netdata/netdata/blob/4ca8ebf9c40a2e36b42b0255269a2a97948c752b/LICENSE)：GPL v3 正文开头；v3-or-later 依据 README 和已读 ML 文件 SPDX，非据 GPL 文本本身推断。

### OpenSearch Anomaly Detection

- **O1**：[README](https://github.com/opensearch-project/anomaly-detection/blob/b45174b9b2506ff1e8ad6ebf58d678feb7320dda/README.md)：RCF、Job Scheduler、独立 Alerting 和版本关系。
- **O2**：[ADJobProcessor.java](https://github.com/opensearch-project/anomaly-detection/blob/b45174b9b2506ff1e8ad6ebf58d678feb7320dda/src/main/java/org/opensearch/ad/ADJobProcessor.java)、[ADSingleStreamResultTransportAction.java](https://github.com/opensearch-project/anomaly-detection/blob/b45174b9b2506ff1e8ad6ebf58d678feb7320dda/src/main/java/org/opensearch/ad/transport/ADSingleStreamResultTransportAction.java)、[ADRealTimeInferencer.java](https://github.com/opensearch-project/anomaly-detection/blob/b45174b9b2506ff1e8ad6ebf58d678feb7320dda/src/main/java/org/opensearch/ad/ml/ADRealTimeInferencer.java)：调度结果请求、当前单流推断组件连接和模型类型。
- **O3**：[ADColdStart.java L164–226](https://github.com/opensearch-project/anomaly-detection/blob/b45174b9b2506ff1e8ad6ebf58d678feb7320dda/src/main/java/org/opensearch/ad/ml/ADColdStart.java#L164-L226)：RCF 模型构建、窗口特征、阈值/冷启动参数。
- **O4**：[SearchFeatureDao.java](https://github.com/opensearch-project/anomaly-detection/blob/b45174b9b2506ff1e8ad6ebf58d678feb7320dda/src/main/java/org/opensearch/timeseries/feature/SearchFeatureDao.java)：读取索引、时间字段、过滤和聚合相关定位行，未通读全部分支。
- **O5**：[ADModelManager.java](https://github.com/opensearch-project/anomaly-detection/blob/b45174b9b2506ff1e8ad6ebf58d678feb7320dda/src/main/java/org/opensearch/ad/ml/ADModelManager.java#L168-L203)：旧推断方法弃用标记及评分输出；另读模型构建定位行，不作为当前完整实时链路证据。
- **L4**：[LICENSE.txt](https://github.com/opensearch-project/anomaly-detection/blob/b45174b9b2506ff1e8ad6ebf58d678feb7320dda/LICENSE.txt)：Apache-2.0 开头。

### 本地上下文（仅用于确认 FaultLens 既定职责，不替代外部实证）

- `D:/Repo/FaultLens/docs/research/aiops-investigation-tools.md`：本次读取 §1–§5 前部必要上下文，既有工具/安全边界。
- `D:/Repo/FaultLens/docs/research/FaultLens调研报告.md`：本次读取 §1–§8 前部，重点 §3.1 后续确认项。
- `D:/Repo/FaultLens/docs/research/aiops-opensource.md`：本次读取现有开源对照，不沿用历史版本/维护日期代替本轮验证。
- `D:/Repo/FaultLens/GLOSSARY.md`：本次读取全部，事件/任务、原因假设、处置与恢复术语。
