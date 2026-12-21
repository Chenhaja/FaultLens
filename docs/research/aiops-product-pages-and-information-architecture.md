# AIOps 故障调查产品页面与 FaultLens 信息架构调研

> 日期：2026-12-03。状态：产品页面研究与候选方案，未批准为实现规范。
> 范围：仅研究官方产品介绍及官方文档可确认的调查入口、页面/导航、结果呈现与配置边界；不实现产品、不修改 GitHub、不提交或推送。
> 证据口径：**官方明确**表示页面、产品表面或用户流程在一手资料中明说；**候选推导**是结合 FaultLens 已有边界提出的 IA 建议，不代表竞品事实或用户已批准决定。产品文档标题不自动等于应用内页面；能力不自动等于独立页面。

## 1. 研究问题与范围

研究问题是：典型 AIOps / AI 故障调查产品让用户到哪里发起调查、在哪里查看历史与结果、如何暴露证据及配置；FaultLens 是否需要会话之外的页面？只选择官方资料信息足够的近邻样本，不尝试复刻完整可观测平台或事件管理平台菜单。

参照项目已确认边界：FaultLens 是独立调查平台，不接管全量遥测采集、存储和持续检测；首期从会话自然语言发起，不做事件工单管理、多 Agent、多 Worker、任意 shell 或自动处置；Prometheus/Loki/Tempo 等数据源可独立选择，连接级授权，映射由 Agent 在调查中按需发现；主动探测另需明确授权。术语和关系以 [GLOSSARY.md](../../GLOSSARY.md)、[ADR 0001](../adr/0001-investigation-platform-boundary.md)、[ADR 0003](../adr/0003-incident-centered-evidence-model.md)、[ADR 0004](../adr/0004-investigation-supplement-boundary.md) 为准。

已讨论但未落地的交互约定仅作为候选方案的约束：发起会话独占该调查交互，其他会话只引用调查材料；消息在会话中一份，调查关联使用；报告、证据等归调查，助手消息引用；用户可见处理节点后才解锁下一次发送，取消独立；历史快照与接续书签，不叠加“先订阅后快照”。这些不是已实现能力，也不因竞品采用其他流程而在本研究中变更。

本轮视觉语言研究已另有 [AI Agent 产品整体视觉语言研究](ai-agent-product-visual-language.md)，故此处不重做色彩、排版或原型评审。

## 2. 产品实际页面与工作流

### 2.1 Datadog Bits Investigation / Bits AI SRE

**证据口径：**Datadog 官方产品介绍描述 Bits Investigation 的调查询因、建议、调查对话与交接；官方文档索引列出独立主题文档。资料并不足以还原整个 Datadog 应用的菜单层级，因此不把其周边平台菜单作为 FaultLens 页面证据。

- **官方明确的产品表面与工作流：**官方产品介绍称 Bits Investigation 可从告警启动调查，检查可能原因与建议修复，支持讨论结果及准备 incident handoff；介绍同时提及 Bits Chat、Bits Code、Security Analyst、Agent Builder 等不同能力面。Bits Investigation 的官方文档列有“Investigate issues”“Integrations and settings”“Knowledge sources”“Chat with Bits Investigation”“Improve Bits Investigation Accuracy”“MCP, API, CLI”等文档目的地。前者是产品能力说明，后者是文档结构，不等同于同名的应用内一级页面。
- **入口及结果面：**官方产品介绍将 Slack、Datadog mobile、On-Call、Case Management 描述为结果/协作触点，并提到 Datadog investigations 页面作为入门链接；这些信息足以确认结果并非一定只在一个聊天面板内，但没有证明各自有独立调查工作台或怎样组织调查列表。
- **配置与知识：**官方文档明确存在“Integrations and settings”“Knowledge sources”主题；可确认配置和知识是需要解决的问题，不能由文档标题推断配置页面的具体路由、层级或字段。
- **对 FaultLens 的启发：**调查流程可以围绕调查本身组织，并允许助手式跟进；平台级多入口、事件系统协作和执行自动化属于 Datadog 的产品上下文，不能照搬为 FaultLens 首期导航。

来源：[Bits Investigation 官方概览文档](https://docs.datadoghq.com/bits_ai/bits_investigation/)、[Investigate issues](https://docs.datadoghq.com/bits_ai/bits_investigation/investigate_issues.md)、[Integrations and settings](https://docs.datadoghq.com/bits_ai/bits_investigation/configure.md)、[Knowledge sources](https://docs.datadoghq.com/bits_ai/bits_investigation/knowledge_sources.md)、[Chat with Bits Investigation](https://docs.datadoghq.com/bits_ai/bits_investigation/chat_bits_investigation.md)、[Datadog 官方产品介绍](https://www.datadoghq.com/blog/bits-ai-sre/)。

### 2.2 Grafana Sift

- **官方明确的产品定位：**Sift 对基础设施遥测运行分析，聚合分析结果并提供调查摘要、洞察及指向 Grafana 的链接。
- **可确认的 UI 事实：**官方页面点名“Sift panel”；官方资料也把“investigations”作为可查看、创建、预览和重新运行的对象。编辑检查配置需要 Sift Editor 或 Editor/Admin 角色。由此可确认存在调查对象操作和 panel 表面，但不能据此推断完整独立的全屏调查工作台、菜单顺序或与 FaultLens 同等的证据快照模型。
- **官方文档目的地（不等同应用导航）：**“Sift investigations”“Configure Sift”“Sift panel”“Sift analyses”是独立官方文档页面。只有产品资料中明确称为 panel 的项目才作为 UI 表面事实；其他文档标题不直接列为产品页面。
- **流程：**启动调查 → 运行分析检查 → 查看整理后的调查结果。用户可看、创建、预览、重跑调查；编辑分析配置受角色控制。资料描述的是 Sift 的诊断分析与可配置检查，不能推断它提供 FaultLens 的持续自然语言补充、调查生命周期或报告归档机制。
- **对 FaultLens 的启发：**调查列表/详情可能服务于用户回看与重跑，但须以 FaultLens 的独立调查生命周期及报告核验需求论证，而不是因为 Sift 有“investigations”这个词就复制其机制。Dashboard panel 适合观测平台上下文，不意味着 FaultLens 需要自建仪表盘。

来源：[Grafana Sift 官方产品介绍](https://grafana.com/products/cloud/sift/)、[Sift investigations](https://grafana.com/docs/grafana-cloud/ai-tools/machine-learning/sift/sift)、[Configure Sift](https://grafana.com/docs/grafana-cloud/ai-tools/machine-learning/sift/sift-config)、[Sift panel](https://grafana.com/docs/grafana-cloud/ai-tools/machine-learning/sift/sift-panel)、[Sift analyses](https://grafana.com/docs/grafana-cloud/ai-tools/machine-learning/sift/analyses)、[Sift RBAC](https://grafana.com/docs/grafana-cloud/alerting-and-irm/machine-learning/dynamic-alerting/rbac/)。

### 2.3 Grafana Assistant

- **官方明确的表面与入口：**官方资料说明 Assistant 可从 Grafana Cloud、Grafana Play 或连接 Grafana Cloud Assistant 后端的自管理 Grafana 使用。官方文档另外提供 Get started、Privacy and security、Assistant capabilities、Prompting guides、Configure Assistant、Reference 等文档页面；这些是文档目的地，不应误认作应用导航项。
- **能力和配置：**官方资料称 Assistant 可分析数据、排查问题、管理仪表盘、回答产品问题，并列出 investigations 等能力；高级功能可依赖完整 Grafana Cloud 套件。配置文档覆盖规则、MCP server、IRM webhook、外部 Assistant 连接等；入门路径包括连接数据源。这些是能力/配置内容，资料没有证实必须为每个能力建立独立应用页。
- **对 FaultLens 的启发：**通用对话式入口可承载按需分析，而连接配置可与聊天区分；对 FaultLens 而言，Grafana 的规则、webhook、IRM 或仪表盘管理均越过首期平台边界，不应复制。

来源：[Grafana Assistant 官方介绍](https://grafana.com/docs/grafana-cloud/platform/grafana-assistant/)、[Get started](https://grafana.com/docs/grafana-cloud/platform/grafana-assistant/get-started/)、[Configure Assistant](https://grafana.com/docs/grafana-cloud/platform/grafana-assistant/configure/)、[Assistant capabilities](https://grafana.com/docs/grafana-cloud/platform/grafana-assistant/platform/)、[Self-managed setup](https://grafana.com/docs/grafana-cloud/platform/grafana-assistant/get-started/self-managed/)。

### 2.4 Rootly AI SRE

- **官方明确的调查文档结构：**官方 AI SRE 文档按“Getting Started”“Running an Investigation”“Reading the Result”“Hypothesis Testing”“Evidence Sources”“Investigation Rules”“Instructions”等主题组织。它确认用户需要理解调查如何启动、如何读结果、如何核验假设及证据来源；这些是官方文档标题，不等于都对应独立应用页面。
- **已明确描述的应用表面：**官方文档将 AI SRE 配置入口描述为侧栏中的 AI SRE/Atlas 区域；Atlas 卡片/区域涉及启用、会话、provider connections、private agents、全局配置、关系信息、调查指导、自动化规则与已审阅笔记。告警与 incident 资源上有 AI SRE tab，可发起调查并查看结果；另提及调查列表与 Slack 结果展示。资料确认这些具体入口，但不代表 FaultLens 应照搬 Atlas 的功能集合。
- **调查流程：**可从告警、incident 或 Slack 发起，也可按自动化规则启动；收集资源上下文、关系信息和团队指导，检查症状范围与附近变更，比较解释并对较强假设进行验证，最后输出带证据的发现。结果可能是支持的原因、贡献因素、未解决项、访问/遥测阻塞或运行失败；可以追问和反馈，但反馈不会改写已存在的报告。
- **边界提示：**Rootly 将调查嵌入事件/告警管理，并提供自动规则、知识关系和可执行工具生态。其官方文档还警示暴露的工具可能修改系统，且某些自动执行路径无需逐次确认。故其工作流和风险提示可研究，权限、事件流程、自动化与知识管理不能当作 FaultLens 首期需求。

来源：[Rootly AI SRE 文档入口](https://docs.rootly.com/ai/ai-sre)、[Getting Started](https://docs.rootly.com/ai/ai-sre/getting-started.md)、[Running an Investigation](https://docs.rootly.com/ai/ai-sre/running-an-investigation.md)、[Reading the Result](https://docs.rootly.com/ai/ai-sre/reading-the-result.md)、[Hypothesis Testing](https://docs.rootly.com/ai/ai-sre/hypothesis-testing.md)、[Evidence Sources](https://docs.rootly.com/ai/ai-sre/evidence-sources.md)、[Investigation Rules](https://docs.rootly.com/ai/ai-sre/investigation-rules.md)、[Instructions](https://docs.rootly.com/ai/ai-sre/instructions.md)、[Atlas overview](https://docs.rootly.com/ai/atlas/overview.md)、[Provider connections](https://docs.rootly.com/ai/connectors/overview.md)、[AI settings](https://docs.rootly.com/ai/ai-settings.md)。

## 3. 跨产品模式与可支持的结论

1. **调查工作需要可回看表面，但不必另造大型控制台。**Grafana Sift 明确有 investigations 对象操作，Rootly 有调查列表和告警/incident 内调查 tab，Datadog 有调查结果与多个协作触点。这支持“历史和结果可寻址”，不证明每家都用相同的一级导航或详情页结构。
2. **对话与调查并不互斥。**Datadog/Rootly 都提到对调查进行追问或协作，Grafana Assistant 以对话式助理为主；但会话是否作为调查唯一交互容器，是 FaultLens 自己的领域决策，不能从竞品产品描述替代。
3. **结果需要依据和来源，不等于要有通用知识门户。**Rootly 文档专门说明 hypothesis testing 与 evidence sources；Datadog 将知识源列为设置主题。FaultLens 已将证据快照、来源和报告作为调查域材料，首期可在调查/报告上下文内浏览，而非先建设通用知识管理。
4. **设置和接入是平台运营需求，不是每次调查的工作区。**Datadog、Grafana、Rootly 的官方资料都出现连接或配置相关文档/区域。FaultLens 也必须有安全管理数据源连接及授权的途径；这不必使模型设置、Runbook、拓扑和数据源都成为一级导航。
5. **完整平台的页面数不可直接移植。**Rootly 的事件、告警、自动化和 Atlas，Grafana 的仪表盘/告警/IRM，Datadog 的观测产品和协作工具，都来自比 FaultLens 更宽的平台职责。此样本不支持复制其菜单，也不支持将“有一个领域实体”推导成“必须有一张页面”。

## 4. FaultLens 候选页面与内容归属

下表全是**候选推导**，不是现有实现或用户批准。必要性描述面向首期最小闭环；“独立页面”强调是否值得有独立目的地，而不是要求复杂页面。

| 候选页面/信息块 | 解决的用户问题 | 候选呈现位置 | 首期判断 | 与既有域概念的关系 / 注意事项 |
|---|---|---|---|---|
| **工作台 / 首页** | 用户刚进入时如何开始、返回正在进行/等待中的工作？ | **倾向不做独立首页。**空状态可直接提供“开始调查”，登录后可落在最近会话或会话列表。若后续证实需要跨调查概览，再做轻量工作台。 | **可选，非首期必要** | 不是检测仪表盘，也不是告警中心。不要因传统 SaaS 惯例而增加无实际决策价值的指标卡片。 |
| **会话历史** | 如何回到之前的交流、继续阅读或查找报告引用上下文？ | 侧栏/导航中的列表或简单会话索引；是否占一级导航可从原型和用户测试决定。 | **首期必要的能力；独立全屏页可选** | 会话保存用户与助手消息。已讨论的约定是一会话独占发起调查的交互；会话列表不是调查历史的替代品。 |
| **调查列表** | 如何找到当前运行、等待用户、已完成、失败或取消的独立调查，跨会话回看生命周期？ | 建议作为**独立页面/导航目的地**，提供有限状态筛选、时间/目标/发起会话等索引；点击进入调查详情。 | **首期必要，建议轻量** | 调查任务独立于会话，有生命周期、执行尝试、工具记录、证据快照和报告；用户可需按调查查找，而不只按会话找。用户已讨论的单会话单调查焦点不意味着调查必须嵌套在会话对象里。 |
| **调查详情** | 如何核对调查当前状态、历次尝试、完整报告和限制？ | 独立详情路由；允许从原发起会话进入/返回。主要材料属于调查，不复制一套第二聊天。 | **首期必要，建议与列表共同构成最小“调查”区** | 展示独立生命周期与报告。会话仍是交互所有者；其他会话引用材料。详情页中的消息如何展示、是否仅显示关联摘要，仍需明确交互一致性。 |
| **报告与证据** | 如何查看结论、置信度/不确定性、支持与反对材料、来源及快照限制？ | 调查详情内分节；助手回答下按需展开过程与相关证据。完整报告作为调查结果，助手消息只引用/解释，不复制第二份权威内容。 | **必要，但不是独立顶级页面** | 证据快照和报告归调查；工具执行记录与现场证据、用户陈述性质不同。不能把查询链接当作快照，也不能把工具成功或用户描述呈现成证实证据。 |
| **数据源连接与授权** | 去哪里设置 Prometheus/Loki/Tempo 等连接、凭证与连接级可读范围？ | 设置下的独立子页；首次引导可以从空状态链接过去。按数据源类型只显示必要连接信息和授权状态。 | **首期必要** | 连接回答“去哪里查询、是否有权访问”，不是目标映射。权限复核由程序强制；不把连接配置扩展成采集器管理或查询逐次审批。凭证不得显示给模型或日志。 |
| **数据源映射/目标映射** | 某目标对应哪些查询标识，如何解释不确定或失效映射？ | 首期以调查内 Agent 按需发现、验证和说明为主；用户只在确需确认/纠错时进入一个轻量上下文，而非维护全量映射控制台。 | **独立管理页不建议首期** | 映射是目标与后端查询身份之间的对应关系，不等于连接；按 ADR/GLOSSARY，它是调查中按需解析、验证、修正并保留依据的内容。 |
| **Runbook / 知识** | 用户如何提供团队排查指导，助手何时使用？ | 若首期只支持连接外部文档或少量静态指导，可放设置子页/连接入口；调查中展示引用来源。 | **可选，独立知识中心不建议首期** | Runbook 是指导，不是现场证据。用户尚未决定其存储/检索方式，不能从 Rootly 的 Atlas 推导要做知识图谱、审核笔记或规则引擎。 |
| **模型与平台设置** | 管理员如何配置模型服务、可用模型或外发约束？ | 管理员设置子页；若模型/外发已由部署环境固定，可以先仅展示配置状态或留在部署配置中。 | **可选；至少须有可操作配置路径，未必有 UI** | ADR 0001 明确数据外发需配置允许的数据源—模型组合；页面形式、模型选择粒度和租户权限仍未定。不要为每个用户新增模型管理台。 |
| **告警/事件** | 如何接外部告警、如何按事件归并与管理？ | 首期不建独立告警/事件中心。将来若批准告警触发，优先考虑接入入口和调查关联，而非完整事件运营台。 | **首期不建议** | ADR 0003 收窄了首期要求，不要求自动创建、归并、关闭事件或用户显式结案。告警来源不是故障事实或根因。 |
| **服务目录/拓扑** | 如何浏览服务及其依赖关系、定位目标？ | 先在调查过程中显示已发现且有来源/时间覆盖说明的关系；不默认做常驻图谱浏览器。 | **首期不建议独立页面** | 不自建完整服务目录；trace/标签/资源关系的覆盖可能不完整，拓扑不是自动证实的因果链。目标映射按需发现，不扩展成全局 CMDB。 |
| **仪表盘** | 如何持续监控所有目标和遥测？ | 使用既有 Prometheus/Grafana 等观测平台；FaultLens 只展示调查所需的有限证据图表或摘要。 | **不建议建设** | 与“不自建全量采集、存储和检测”边界一致。调查所用图形证据不等于自建 dashboard 编辑器或观测产品。 |
| **主动探测授权** | 用户如何许可有限 TCP/TLS/HTTP 探测？ | 如首期探测工具启用，作为单独授权设置/明确上下文确认入口，并在调查中显示获准范围、次数/限制与执行结果。 | **按探测功能启用而定；能力首期受限** | 主动探测需要独立授权，不可由数据源连接或发现地址推导；不能归入普通查询连接授权。是否采用预配置授权、调查内确认及其 UI 细节仍需按 ADR 合同设计。 |

### 4.1 是否应有会话之外的页面？

**建议回答：应有少量，不应把产品扩为完整运维控制台。** 单纯聊天页难以自然表达独立于会话的调查状态、执行尝试、失败/取消、快照、报告及跨会话回查；领域模型已把调查与会话区分。因此最有理由独立的不是“更多工作台”，而是 **调查列表 + 调查详情**。会话继续承担发起和交互；详情用于调查生命周期和权威结果核验。报告/证据嵌在调查详情及对应助手回答中，不另设全局“证据库”。

会话列表可先作为共享导航区，不必立即占独立整页。数据源连接需要一条可管理授权的设置入口，设置整体可以保持窄小。首页是否独立、会话历史是否做高级搜索、Runbook 是否有编辑中心、模型是否由 UI 配置，均不是现有竞品证据能替项目决定的事项。

## 5. 导航方案候选

### 5.1 最小方案（建议优先验证）

- **调查**：调查列表 → 调查详情（报告、证据、生命周期、执行尝试）。
- **会话**：会话历史作为侧栏列表或轻量导航；打开会话后自然语言发起/补充，过程与证据按对应助手回答展开。
- **设置**：数据源连接与授权；其他设置仅在功能实际需要时出现。
- **开始调查**：作为会话空状态/明显入口，不另做首页。新调查从会话发起，调查详情可跳回原发起会话。

此方案明确存在会话以外页面，但页面数量由领域责任驱动，而不是竞品菜单驱动。最小版本也可先用一个“调查详情”路由承载报告与证据，不拆独立报告页或证据页。

### 5.2 稍扩展方案（有需求证据再加）

- **工作台**：最近会话、需用户补充的调查、最近结束调查的轻量入口；不放遥测大盘或自建检测统计。
- **调查**：列表、筛选与独立详情；详情允许阅读报告/证据及其来源限制，必要时链接原会话，但不把它变成第二个可并行聊天容器。
- **会话**：历史列表、查找与会话继续；引用其他调查材料时明确为历史引用，不默认重跑或重查。
- **连接与知识**：设置中连接及授权；如果后续选定 Runbook 管理方式，再加一个紧凑的知识来源子页，不先建设知识图谱或审批工作流。
- **管理设置**：仅当确有管理员需要 UI 改模型、外发策略或主动探测预授权时才增加对应子页；不另建“模型市场”。

扩展方案仍不含独立告警台、事件工单、服务拓扑浏览器、仪表盘编辑器、处置自动化和多 Agent 工作区。

## 6. 尚待用户决定的问题

1. 是否确认首期导航以 **调查列表/详情** 作为会话之外的核心工作区，而将会话历史保留为轻量索引？这是本研究最关键的 IA 取舍。
2. 调查详情是否只读展示状态、报告、证据和尝试，并链接到发起会话；还是允许在详情内跳回同一会话交互？需避免形成会话与调查两个消息真源。
3. 用户进入产品后的默认落点应是新会话、最近会话、调查列表还是轻量首页？当前证据不足以证明需要独立工作台。
4. 首期数据源连接与授权由谁配置、是否必须通过 UI 操作，还是允许部署配置；多用户/多租户下授权范围怎样显示？
5. 模型服务与数据外发组合是部署级固定设置还是管理员 UI；首期是否暴露配置，还是只显示可用性？
6. 首期是否启用 Runbook/知识输入；若启用，是外部连接还是小型内置材料；是否允许用户管理来源？
7. 首期主动探测是否开放给用户交互授权；预配置授权和调查内临时授权如何在 UI 中区分？不得沿用数据源连接授权作为默认答案。
8. 用户能否从调查列表直接引用/继续既有调查材料，还是只在会话中引用、明确继续时创建关联新调查？已有域规则倾向保持新调查关联，但 UI 入口尚未决定。

## 7. 研究局限与不确定性

- **产品文档不等同亲自操作产品。**本研究依赖官方公开介绍/文档，不登录试用，不声称截图级验证、当前账号菜单、实际权限效果或页面交互已实测。
- **应用内菜单与文档导航分开记录。**尤其 Grafana Assistant 与 Datadog 资料有不少文档页面而非应用路由；没有明确说是产品页面的，均不作为页面事实。Rootly 文档描述了更多具体表面，但其事件管理和自动化边界明显宽于 FaultLens。
- **产品版本和套餐可能变化。**Datadog 官方文章注明其更新日期；Sift 权限和 Grafana Cloud 可用能力可能受角色/套餐影响。不能以当前文本承诺所有部署与用户具有相同界面。
- **样本有限且有选择偏差。**只选信息足够的 Datadog、Grafana（Sift/Assistant）、Rootly。没有纳入 incident.io：本轮官方资料入口未能取得可核实正文。不是断言其没有相关页面或能力。
- **页面设计推导不是产品结论。**“调查列表/详情适合独立页面”是基于 FaultLens 已确认的调查生命周期及报告/快照责任的产品推导；需用任务和角色流程验证。其他候选，如首页、知识页和模型页，均保持未决。
- **已有交互决议未因竞品对比而验证或实现。**会话所有权、补充边界、处理节点、取消、历史快照/接续书签等仍按讨论记录理解，不在此文被宣布已落地。

## 8. 简要结论

FaultLens **不必止于一个聊天页面**：至少应认真考虑独立调查列表与详情，因为调查有独立生命周期和权威报告/证据材料；数据源连接也需要明确的授权管理途径。但这不要求建设一个传统 AIOps 首页或复制观测平台导航。首期推荐验证“会话交互 + 调查列表/详情 + 窄设置（数据源连接）”；报告和证据留在调查上下文，知识/模型设置依需求决定；告警/事件中心、仪表盘、服务拓扑、自动化处置不作为首期页面。
