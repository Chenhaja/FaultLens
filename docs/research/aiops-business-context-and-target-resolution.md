# 开源 AIOps 的业务上下文与调查目标解析

> 核查日期：2026-12-02。
> 范围：HolmesGPT、Robusta Classic、Keep、Apache SkyWalking；仅研究，不写业务代码。
> 方法：读取官方仓库文档、固定提交源码和测试定义；**未安装、部署或运行被研究项目，未执行测试，不能据此声称调查效果已实测。**
> 结论定位：外部实现证据和对 FaultLens 的候选启示，不是架构决议。

## 1. 先回答问题

### 1.1 不是“系统先靠 RAG 理解全部业务，再开始调查”

这四个样本呈现的是多层机制组合，而不是单一 RAG 入口：

- **机器身份与资源映射**：Robusta 用告警中的 `pod`、`namespace`、`deployment` 等标签读取 Kubernetes 对象；SkyWalking 从资源属性解析服务名。这是字段约定和运行时数据，不是语义文档检索。[R1][R2][S1][S2]
- **服务归属与依赖上下文**：Keep 有服务、应用、依赖关系和团队/仓库等结构化字段，支持人工维护、导入和 provider 接入；Robusta 的事件携带真实资源及其 labels/annotations。目录与对象元数据承担了部分通常被笼统称作“业务知识”的职责。[K1][K2][R2]
- **排查知识**：HolmesGPT 把技能名称/描述组成目录，让模型选择后用 `fetch_skill` 按需取正文；还支持全局、问题、资源级指令和文档 URL。这条已核查路径不要求先建立向量数据库。[H1][H2][H3][H4]
- **文档检索**：HolmesGPT 的 Confluence 工具支持页面获取和 CQL 搜索。已读实现是 REST 查询与正文获取，不能仅凭“能搜索知识库”就称它是 embedding/vector RAG。[H5][H6]
- **现场调查**：HolmesGPT 提示词要求用工具继续查证、沿所有权链和上下游调查；条件启用时可向用户澄清。另三个样本的本次核查路径不是自主业务调查对话。[H7][H8][R1][K3][S2]

**归纳：RAG 可以是知识获取的一种形式，但不是服务识别、目标解析或业务语义成立的共同前置条件。**这里的结论只针对本报告读到的实现路径，不是“所有开源 AIOps 都不需要 RAG”。[H1—H7][R1—R2][K1—K3][S1—S2]

### 1.2 系统能否知道 `order_id` 的语义？

应拆成四个不同问题：

| 问题                               | 本轮能支持的回答                                                                                                                  |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| 看见字段及值，例如 `order_id=123`         | 若应用把它写入可查询的日志/span/告警，系统有机会读到；SkyWalking 当前 OTLP 文档说明保存 span/resource 属性并建立属性等值检索索引。但这只说明承载/检索能力，不说明业务解释。[S1]             |
| 用这个值关联记录                         | 可以有字段相等、CSV matcher、日志/trace 查询等机制；Keep 的已读代码按配置 matcher 匹配并增加属性。**相等关系不自动保证全局唯一或跨系统同一语义。**[K3]                           |
| 知道它究竟是主订单号、子订单号、外部渠道号，在哪个租户/环境唯一 | 本轮未查到四个项目内置通用 `order_id` 业务语义定义器。HolmesGPT 有接收指令、技能、文档和现场工具证据的入口；Keep 可由维护者填结构化上下文。但“可接入”不等于部署后已知道某公司的定义。[H1—H6][K1—K3]   |
| 知道某订单是否按业务规则失败、会否重复扣款、最终是否一致     | 还需要该业务的状态机/规则、版本与实际状态证据；不能由字段名、一次报错或检索到一段 Runbook 推出。HolmesGPT 技能结果明确声明文中结果只是示例，必须自行调用工具查证；未查到这四个项目通用保证上述业务判断的实现。[H3][H7] |

模型可能凭自然语言猜测 `order_id` 是“订单标识”；这不是系统级语义契约，也不能确认具体取值域和业务规则。上述后两项“未查到”是**本次证据边界**，不是声称整个仓库绝无任何订单示例或定制扩展。

### 1.3 谁维护知识？检索到是否等于确认真实？

- 标签和资源属性的生产者/配置方维护机器身份：Robusta 文档把非标准标签交给部署方通过 `alertRelabel` 配置；SkyWalking 的服务分组由接收器配置决定，属性本身来自发送的遥测。[R3][S1]
- 结构化归属与映射由接入方维护：Keep 官方要求更新 CSV/拓扑、选准确 matcher；服务模型能保存团队、描述、环境、仓库等字段。[K1][K2][K4]
- 自定义排查知识由使用团队维护：HolmesGPT 官方建议技能放 Git 便于审查、版本管理和分享，也允许 Helm/本地目录等来源；Confluence 内容仍来自该知识库的维护方，连接配置由部署方提供。[H1][H5]
- **检索到不等于现场属实。**HolmesGPT 明确区分技能指令与实际结果；其多集群提示词甚至写明“返回了看似合理的搜索结果不是验证”，必须检查数据自己的 cluster/region/environment 等字段。[H3][H7]

团队内具体由 SRE、业务开发、平台或产品负责人承担什么职责，这些项目没有在本轮资料中给出统一组织分工；以下“维护者”表述是来源生产/配置责任，不是官方统一 RACI。

## 2. 研究范围、版本和证据边界

### 2.1 为什么选这四个

| 项目 | 选择原因与边界 | 本次固定提交 |
| --- | --- | --- |
| HolmesGPT | 自主调查 Agent，能直接观察知识装载、技能选择、工具探索和澄清要求；区分独立 OSS 技能路径与 Robusta 远端集成。[H1][H2][H3] | `b213f8741f4eee52b5f1a25ef93ab160931c560c` |
| Robusta Classic | 官方 README 明确是规则式 Kubernetes 告警富化引擎，AI RCA 指向 HolmesGPT；适合看“没有 RAG 如何映射现场对象”，不把 SaaS UI 算进开源引擎。[R0] | `c8c6be3bf4ceb397a7e8b9b93da9770f9c16cc72` |
| Keep | 结构化服务上下文、CSV/拓扑映射是不同于文档问答的实现；本轮讨论的模型和富化代码均在 `ee/` 外。根许可证把 `ee/` 单列，不能把全仓及商业功能统称 MIT。[K0][K2][K3] | `7761f0a6700a987ecc4643220b3394658df3ac12` |
| Apache SkyWalking | 它是可观测性/APM 对照样本，不作为完整自主调查 Agent；适合观察遥测服务名、分组、属性与拓扑的边界。[S1][S2] | `60614de3d2375c92f248f4e407ddbd79f7aba027` |

这些 SHA 来自本次 `gh api repos/{owner}/{repo}/commits/HEAD`，是研究时 HEAD 快照，**不是对稳定发行版行为的保证**。HolmesGPT 本次 HEAD 的技能文档标注从 0.26.0 起使用 Skills，旧版本使用 legacy runbooks；不能把旧调研中的 runbook catalog 配置不加区分地当成当前接口。[H1]

### 2.2 实际做了什么、没做什么

1. 先从主仓库绝对路径读取 `D:/Repo/FaultLens/docs/research/aiops-investigation-tools.md`、`D:/Repo/FaultLens/docs/research/aiops-opensource.md`。它们用于选择样本和定位线索，不替代本次外部证据。
2. 使用 `gh api` 获取上述 SHA、文件树、官方仓库内文档与源码；部分长输出由工具保存为临时结果，再用 Read/Grep 阅读。下方引用均指向原官方仓库的固定提交，不以临时结果作为外部来源。
3. `WebFetch https://holmesgpt.dev/data-sources/` 被工具授权层拒绝，未取得网页内容；没有换 HTTP 客户端或镜像绕过。官方仓库文档本来就是本次独立计划的一手来源。
4. 研究后段的一组并行请求中，Keep 富化/拓扑处理代码成功返回；HolmesGPT Prometheus 指令/源码请求被 Bash 授权层拒绝，SkyWalking TAL 文档/规则请求被取消。此后停止联网请求。**不把拒绝/取消的文件计作已读证据，不沿用旧文档里的 Prometheus 细节充当本次核查。**
5. 研究由后台子代理完成，主会话读取结果后将文档同步到主仓库。
6. 未验证端到端工具启用、生产权限、检索效果、准确率或模型是否始终遵守提示词。测试文件仅代表项目预期，不是本次测试通过。

文中标记：**源码**指实际读取的执行逻辑；**官方说明**指实际读取的仓库文档；**推论/候选**明确不是项目已提供的保证；**未知**不擅自补全。

## 3. 必须分开的六层

下表是本报告的分析框架，不是给项目重新定义的术语标准。

| 层 | 它解决什么 | 已读实现例子 | 不能替代什么 |
| --- | --- | --- | --- |
| ① 遥测标签/resource attributes | “这条数据声称属于哪个服务、实例、环境？” | Robusta 的 `pod/namespace`；SkyWalking 的 `service.name` 等属性。[R1][S1] | 不能定义订单状态机，也不能仅凭同名跨集群合并 |
| ② 服务目录/拓扑与人工配置 | “这个服务归谁、属于哪个应用、与谁有依赖、有哪些别名？” | Keep 服务/应用/依赖模型、人工节点和导入；Robusta relabel。[K2][K4][R3] | 配置边不自动等于故障期间实际调用或影响 |
| ③ Runbook/结构化指令 | “遇到这种现象该怎么查，哪些规则要遵守？” | HolmesGPT Skills、全局/资源/问题指令；Robusta trigger-action playbook。[H1—H4][R4] | 手册中的示例不是本次现场结果 |
| ④ 文档/RAG 检索 | “到哪里找解释或参考知识？” | HolmesGPT Confluence GET/CQL 搜索；资源文档 URL。[H4—H6] | 召回相关文本不等于证明版本、环境和结论适用；也不必然有向量索引 |
| ⑤ Agent 动态探索与用户澄清 | “下一步查什么？对象模糊怎么办？” | HolmesGPT 的相似名探索、所有权链、事实/假设分离，以及条件启用的 ask-user 指令。[H7][H8] | 模型判断不等于程序授权；提示词不是强制正确性证明 |
| ⑥ 业务字段与规则 | “`order_id` 的作用域是什么？支付成功后允许哪些状态？” | 可通过技能/指令/文档传入定义，也可通过配置匹配/属性存储承载部分信息；本轮未找到通用领域语义引擎。[H1—H6][K3][S1] | 不能从键名、标签或服务图自动恢复企业完整业务规则 |

特别注意：**“目标登记”至少有两种含义**——配置连接/凭证/数据源，与预先把每个被调查服务登记在服务目录里，不是同一个要求。HolmesGPT 指令支持调查中定位对象，Robusta 直接读标签指定的 K8s 对象，SkyWalking 从到达的遥测解析服务名；这些路径都不能作为“必须先人工登记每个目标”的证据。反过来，Keep 的目录富化确实需要已有目录行/映射才能取得对应元数据。[H7][R1][S1][K3]

## 4. 逐项目核查

### 4.1 HolmesGPT：分层注入知识、按需取技能，再动态查现场

#### A. 服务识别和遥测—对象映射

**源码/提示词：**`generic_ask.jinja2` 包含以下策略，而不是一份固定企业服务名册：[H7]

- 找不到用户指定资源时，尝试子串和拼写变化。
- 精确名字没有数据、近似名字有数据时，要同时报告两者，不能悄悄把用户名字合并成找到的资源，并建议核对名字。
- Kubernetes 调查要沿 `deployment → replicaset → pod` 所有权链，同时查资源状态和应用日志。
- 提供 `cluster_name` 时，外部观测系统可能有其他集群的数据，必须核对实际数据里的 cluster/region/environment 等，不能把合理搜索结果当作验证。

**Loki 工具指令**又体现了数据源局部规则：不完整 Pod 名用通配符尝试；看似完整的 Pod 名直接查 Loki，不先要求当前 K8s 中存在，以便查询已经删除/替换的历史 Pod。[H9]

因此，它的对象解析至少部分依赖 Agent 的调查和各工具指令，而不只是 RAG 检索。**限制：**本轮未读完整目标解析执行闭环，未证实它有统一 canonical service ID、跨数据源自动映射的完备算法，亦未证明每个服务均无需登记。[H7][H9]

#### B. 三类知识入口，不要混成“都是 RAG”

1. **Skills 目录与正文分离。**`Skill.to_prompt_string()` 输出名称和描述；`SkillCatalog.to_prompt_string()` 组合目录。文档说明描述由 LLM 用于相关性匹配；通用提示词要求明确匹配时先获取技能，不能无依据试取；`fetch_skill(skill_id)` 再取正文。这是目录驱动的按需知识装载，已读路径未要求 embedding 检索。[H1][H2][H3][H7]
2. **显式指令。**`generate_skills_args()` 将 issue instructions、resource instructions 和 global instructions 组织成提示词参数；资源文档 URL 被转成“从这个 URL 获取信息”的指令。定义了“可以提供什么上下文”，但没有证明某部署会自动填写这些字段，也没核查资源与指令的完整匹配来源。[H4]
3. **Confluence 搜索/页面获取。**当前文档列 `confluence_request`，源码 `_build_llm_instructions()` 提供 `GET .../content/search?cql=...&expand=body.storage`、`title=...`、`text~...`、space/label 等示例。Agent 可先搜索再按 ID 取正文；不是本轮观察到的向量召回 pipeline。[H5][H6]

若把 RAG 宽泛理解为“检索外部材料再生成”，第三项可以算检索增强；若 RAG 特指切块、embedding、向量索引、召回重排，则这份证据不足以声称已经实现该流程。Skills 的“让模型看目录再取正文”也不应被简单替换为“先全库语义搜索”。[H1—H6]

#### C. 谁维护，是否依赖商业平台

**官方说明：**自定义技能可来自 Git repo、Helm inline 内容、ConfigMap/Secret 或 CLI 本地路径；Git 路径适合团队版本审查。文档分别给 Holmes OSS（CLI/Helm）和 HolmesGPT Enterprise（Robusta Helm）配置，因此不能把自定义 Skills 一概说成商业能力。[H1]

**源码：**技能模型区分 BUILTIN、USER、REMOTE、PERSONAL；获取逻辑既有文件系统路径，也有启用 DAL 时的远端/用户路径。远端 Supabase 集成代码可见，不代表完整托管服务、账号功能或商业 UI 可作为独立开源系统部署。本报告只把文件系统/自定义技能、指令拼装和 Confluence 工具列作已读开源实现。[H2][H3]

#### D. 缺少背景时的实际分支与未知项

| 情况 | 本轮证据支持的行为 | 限制 |
| --- | --- | --- |
| 技能名称为空/找不到 | `SkillsFetcher._invoke()` 返回 `StructuredToolResultStatus.ERROR`，找不到时给出相应错误；不是生成一个业务 Runbook 补上。[H3] | 当前实现对文件系统扫描失败存在缓存等分支，不能概括为所有知识缺失一律 fail-fast |
| 技能正文看起来像结果 | 返回包装明确写明它们是 DIRECTIONS、不是 ACTUAL RESULTS，结果示例只是 EXAMPLE，必须自行调工具。[H3] | 这是模型约束文本，不是对最终回答的形式化验证 |
| 没找到精确目标/数据不在要求集群 | 提示词要求尝试查找、明确区分相似目标或错误集群，不冒充已确认。[H7] | 取决于相应模板条件和模型遵循度，未运行验证 |
| 用户只说“拿最近 30 分钟日志” | 测试 fixture 的期望是问清哪个 Pod；通用提示词在 `ask_user_enabled` 条件下允许向用户获取信息，并优先自己查。[H7][H8] | 只读了测试定义；没有核查交互工具在 CLI/API 各模式如何开启、暂停和恢复，不能声称所有模式必定自动澄清 |
| 不知道 `order_id` 规则 | 有指令/知识/工具输入入口。[H1—H6] | 没查到专用缺业务语义检测器，也没查证一个强制“语义不明就停止”的通用分支；最终模型会怎样做未知 |

### 4.2 Robusta Classic：明确标签约定和资源读取，不靠模型猜对象

#### A. 对象识别的执行链

**源码：**`integrations/prometheus/trigger.py` 的 `MAPPINGS` 定义 Deployment、DaemonSet、StatefulSet、Job、Pod、HPA 与对应标签；`AlertEventBuilder._build_event_task()` 读取 namespace 和资源名，调用相应模型的 `read(name=..., namespace=...)`，再将对象放到事件上。Node 另有节点名/IP 查找逻辑。这里的服务背景是可执行的标签约定，不是文档召回。[R1]

官方 relabel 文档列出所需标签，并提供 `alertRelabel` 的 `source/target/operation` 配置来适配非标准命名。文档在当前仓库带 legacy banner，因此本报告以当前源码共同佐证，不把页面当作新平台所有模式的保证。[R3][R1]

#### B. 知识承载与维护者

- `PrometheusKubernetesAlert.get_alert_subject()` 从已解析资源构建主体，把资源 labels/annotations 与 alert labels/annotations 合并，冲突时告警字段优先；标题/说明也能来自告警 annotations。[R2]
- 官方内置 playbook 文档用 `on_prometheus_alert → default_enricher` 表达默认告警富化；自定义告警可以配置更多动作。这是规则/动作机制，不是 LLM 自动读懂任何业务语义。[R4]
- 另读的 Prometheus 富化动作提供指标名/series/label 查询以及配置 PromQL 的查询图表。它们说明可以获取现场观测数据，不等于获得公司业务词典。[R5]

维护责任主要落在告警规则/标签生产者、Helm 配置维护者和自定义动作编写者。业务字段可作为 label/annotation 携带，但已读模型只是保留字典，并没有为 `order_id` 自动附上订单状态、唯一性和支付规则。[R1—R5]

#### C. 缺背景的真实行为与边界

- `_build_event_task()` 在 namespace 标签缺失时使用 `default`；某类资源名缺失时跳过；资源读取异常会记录日志并继续构造事件。[R1]
- `get_alert_subject()` 初始是 `TYPE_NONE`、名称 `Unresolved`；若未解析出已支持资源，会保留这一状态，并合并告警元数据。**不是失败后自动找 RAG，也不是向用户询问业务服务。**[R2]
- 以上“继续构造事件”不保证每个下游 enricher 都能继续成功；本轮未穷尽所有动作的缺对象分支。[R1][R2]
- README 明确 Robusta Classic 是规则富化引擎，AI RCA 指向 HolmesGPT，Robusta UI 则介绍为 SaaS。不能把托管平台的 AI Assistant/上下文管理描述成这里已验证的开源能力。[R0]

**启发但非推荐照搬：**可靠的资源协议可以比大量文档召回更直接；但 `default` namespace、未解析继续和资源优先级会产生歧义，不能当作 FaultLens 的目标确认正确性保证。[R1][R2]

### 4.3 Keep：把业务归属做成结构化数据，再通过匹配富化

#### A. 服务目录和拓扑

**源码：**`TopologyService` 含 `service`、`environment`、`display_name`、`description`、`team`、`repository`、`namespace`、`tags`、`source_provider_id`、`is_manual`、`updated_at` 等；另有 `TopologyApplication`、服务—应用关联及服务依赖模型。它显式存储“这是什么、属于谁”，而不是期待模型从日志里还原全部信息。[K2]

**官方说明：**服务拓扑可以人工加节点/边和 YAML 导入导出；文档还列出 Datadog、PagerDuty、ArgoCD、Cilium、Grafana、ServiceNow 等 provider。**本轮只核查了目录模型和文档，未逐个读取 provider 的拓扑发现算法，也不把所有列出的 provider 能力视为已实测。**[K4]

#### B. CSV/拓扑富化的实际逻辑

**源码：**`EnrichmentsBl.run_mapping_rules()` 按租户读取启用规则并按优先级执行；`check_if_match_and_enrich()` 先检查 matcher 相关属性，CSV 分支匹配行并抽取非 matcher 列，拓扑分支通过动态 matcher 找服务并取其字段，最后将非空富化写回告警并持久化。拓扑服务没有 repository 时，还可从关联应用取 repository。[K3]

官方例子是按 region 等字段补充 `responsible_team`、`severity_override`。这类“业务信息”本质是维护者提供的结构化映射，而不是 RAG 文档理解。[K1]

同样可以**设计**按 `order_id` 匹配某个已维护表，但这只是基于通用 matcher 的可能用途，本轮没有验证订单场景；不能说 Keep 内置了订单业务解析器。匹配成功也只表明配置条件命中，不证明该表反映当前订单真实状态。[K1][K3]

#### C. 缺少背景时

- 没有 mapping rules：记录日志后返回原始告警。[K3]
- matcher 所需属性均不存在：记录并跟踪 `SKIPPED`，返回 False。[K3]
- matcher 存在但没有对应拓扑服务：记录 `No topology service found to match on`，不产生该服务的富化；CSV 没有匹配行时也不会凭空生成 enrichments。[K3]
- 另读的 `TopologyProcessor` 默认由配置决定是否启用；在单租户全局环境变量缺省下为 false。该路径没有 topology 或没有 applications 就记录后返回；源码注明当前基于拓扑的 incident 创建针对 applications，不是任何服务图都能直接触发同样流程。[K5]
- 没看到这些分支自动向用户发起业务澄清，或自动转入企业文档检索；本轮也未研究 Keep 其他 AI/商业模块，不能扩大为整个产品不存在此能力。[K3][K5]

**维护和许可：**官方要求持续更新 CSV/拓扑并选择准确 matcher。根 LICENSE 对 `ee/` 使用单独许可；以上模型、富化和 processor 都位于 `ee/` 外，但本轮没有审计完整 UI/API 的许可开关或所有部署版本的商业可用性。[K0—K5]

### 4.4 Apache SkyWalking：服务身份来自遥测契约，属性可检索不等于语义已知

#### A. 服务和分组来自哪里

**官方文档与源码一致：**当前 OTLP 路径从资源属性按顺序选择服务名：`service.name`、`faas.name`、`k8s.deployment.name`、`process.executable.name`。`OpenTelemetryTraceHandler.processExport()` 解析并检查服务名，再通过 `OTLPServiceGroup.apply(...)` 处理分组。[S1][S2]

分组配置 `otlpServiceGroupKeys` 可依次读取 `service.namespace`、`k8s.namespace.name` 等属性，形成 `group::name`。文档特别说明：同一 namespace 若出现在两个集群，可能把它们的同名服务分到同一个组；分组不含隐含 cluster 部分。**名字能解析，不代表身份作用域天然正确。**[S1]

这条实现没有要求先从 RAG 找服务说明，才接受和命名遥测。但它对身份字段有明确契约，不能把它解释为“任何没有身份的数据都能无歧义接入”。[S1][S2]

#### B. 拓扑与业务字段

- OTLP 文档描述：分析是否启用、所属 layer 和 TAL 规则会影响是否产生指标/拓扑等；不是“保存 span 就一定已生成完整服务依赖图”。文档还说明会从调用双方 span 学习网络地址别名，配对之前仍可能是地址节点。[S1]
- 本轮实际读取了该官方文档，但后续 TAL 文档/规则文件请求被取消，**没有继续核查其关联算法实现和全部规则**；不能据此断言它能恢复所有依赖或业务关系。
- 当前原生 OTLP 文档说明保存资源、scope、属性、events、links、status，并为资源/span 属性建立相应作用域的等值检索索引。`order_id` 即使作为应用属性被保存和检索，也仍然只是键和值；保存原文并不会自动定义它的业务含义。[S1]
- 文档要求 tag 自动补全配置只选低基数字段，不能据“属性可检索”就建议把每个订单号都做服务目录项或指标标签。[S1]

#### C. 缺少背景时的实际行为

`OpenTelemetryTraceHandler` 在找不到服务名时记录告警、统计 rejected spans 并跳过该资源的 span；报告 rejection 的存储路径会通过 OTLP `partial_success` 返回拒绝数量。文档明确原生模式不是保存匿名 span。它没有转去问用户或自动查业务文档。[S1][S2]

这是**服务身份缺失处理**，不是“缺少 `order_id` 定义就拒绝一切观测”的业务语义门槛。对于企业业务规则缺失，本轮没有查到通用领域规则澄清器；也不把 SkyWalking 当作应具备这一能力的自主 Agent。[S1][S2]

## 5. 对照表：到底靠什么，而不是笼统说 RAG

| 维度                | HolmesGPT                                      | Robusta Classic                                    | Keep（本轮 OSS 路径）                         | SkyWalking（本轮 OTLP 路径）                          |
| ----------------- | ---------------------------------------------- | -------------------------------------------------- | --------------------------------------- | ----------------------------------------------- |
| ① 遥测识别/目标定位       | 调查提示词和工具局部指令；区分相似名字及实际集群。[H7][H9]              | 固定标签 → K8s read；Node 单独映射。[R1]                     | 告警 matcher 对接目录/CSV；不是完整遥测服务名解析器。[K3]   | resource attributes → 服务名/分组。[S1][S2]           |
| ② 目录/拓扑/人工配置      | 可注入资源知识；本轮未确认统一服务目录实现。[H4]                     | labels/annotations、relabel；不是完整企业业务目录。[R2][R3]     | 显式服务、应用、依赖、团队/仓库/环境等；可人工维护和导入。[K2][K4]  | 从遥测及分析配置形成服务与拓扑；并非业务状态机。[S1]                    |
| ③ Runbook/指令      | Skills 目录匹配后 fetch；全局/问题/资源指令。[H1—H4]          | trigger-action playbook。[R4]                       | 本轮重点为规则匹配和结构化富化，未核实通用 Runbook 选择系统。[K3] | 接收器/分析配置；本轮未读 TAL 规则正文，不称为业务 Runbook。[S1]       |
| ④ 文档/RAG          | Confluence CQL/GET；资源 URL；未证实这些路径需要向量库。[H4—H6] | 已读映射不依赖文档检索。[R1]                                   | 已读富化是 CSV/拓扑查找，不是文本 RAG。[K3]            | 已读接收/识别不是文档 RAG。[S2]                            |
| ⑤ 动态探索/澄清         | 有探索要求，ask-user 受条件控制；测试预期有澄清案例。[H7][H8]        | 本轮路径是确定性富化，未见用户澄清。[R1][R2]                         | 缺匹配则不富化；本轮分支未见澄清。[K3]                   | 协议处理，无调查对话澄清。[S2]                               |
| ⑥ `order_id`/业务规则 | 可读取提供的业务知识；未证实自动内建定义与验证。[H1—H7]                | 元数据保留不等于理解。[R2]                                    | 可配置字段匹配不等于理解规则。[K3]                     | 属性保存/查询不等于理解。[S1]                               |
| 背景不足最明确的分支        | missing skill → ERROR；目标/证据不足的提示词要求。[H3][H7]   | 未解析对象可成为 Unresolved；缺 namespace 用 default。[R1][R2] | 无规则返回原告警；无属性 SKIPPED；无目录行无对应富化。[K3]     | 无服务身份拒绝相应 spans，并按路径报告 partial success。[S1][S2] |

“没有核实/未见”只覆盖已读文件，不作为全产品功能否定。尤其不能把 Robusta 平台、Keep 的 `ee/` 功能或 Confluence 服务本身的许可与工具集成的开源代码混同。[R0][K0][H5]

## 6. 从“检索到”到“确认”的证据阶梯

以下是基于上述机制提炼的**分析方法**，不是声称四个项目都实现了统一状态机。

1. **发现候选**：找到同名服务、包含 `order_id` 的日志、命中一段文档。仅说明“有相关材料”。HolmesGPT 明确反对把合理搜索结果当作目标确认。[H7]
2. **确认身份及作用域**：检查真实资源名、环境、集群、namespace、租户和时间，记录关联依据。SkyWalking 分组的跨集群同名限制说明只看名字不够；Robusta 默认 namespace 也可能改变定位。[S1][R1]
3. **取得有来源的语义说明**：维护者提供的 Skills、文档、服务目录解释该字段和业务规则，并能明确版本/适用范围。工具能取这些材料，但不保证内容一定最新。[H1][H4][H5][K1]
4. **现场核对具体命题**：例如“这笔订单失败”需要该订单的状态证据；“因为库存锁超时失败”需要对应调用/错误/状态转换支持。HolmesGPT 技能包装要求执行查证，通用提示词要求把观察事实和假设分开。[H3][H7]
5. **报告边界**：如果没有确认唯一性、缺业务状态接口、权限不足或文档与现场冲突，结论应缩到已验证范围。这里是候选研究方法，不声称所有样本都强制执行到了第 5 步。

因此，检索到“超时通常重试即可”的手册不能确认本次订单安全重试；字段相同不能确认同一业务实体；拓扑存在 A→B 不能确认本次 B 导致 A 失败。这些是证据充分性的推论，不是本轮测得的误报率。[H3][H7][K3][S1]

## 7. 对 FaultLens 的候选启示，不替代待定决策

### 7.1 已有背景与尚未决定的事

本节以本次用户给定背景为准：FaultLens **没有观测类型准入门槛**；连接成功后做有界候选发现；映射由 Agent 在调查中解析，**不是让用户逐项批准映射**；权限由程序独立控制。这些是本项目背景，不是外部研究得出的结论。

“目标是否必须预登记”“业务文档是否需要 RAG”仍未决定。不能因为选了某个样本，就自动把其 K8s、OTLP 身份契约、目录登记或 Skills 机制变成 FaultLens 的强制前提。

### 7.2 可考虑的最小分层

| 候选 | 外部依据 | 可借鉴之处 | 不应直接照搬/仍需验证 |
| --- | --- | --- | --- |
| 把连接状态、候选发现、目标解析、业务语义理解分开 | Robusta 的对象解析、Keep 的目录匹配、HolmesGPT 的证据调查承担不同职责。[R1][K3][H7] | 连接成功不冒充目标确认；目标确认不冒充业务理解 | 不由程序在 Agent 缺产出时生成业务解释，也不先引入庞大统一注册中心 |
| Agent 调查中提出并验证映射，保留来源和作用域 | HolmesGPT 不合并相似资源、不跨集群冒用数据。[H7] | 候选关联可包含数据源、原字段、环境、时间与支持/反对证据 | “映射未证实”不是“未授权”；程序授权边界不交给模型，亦不引入用户逐项审批 |
| 少量业务说明先走显式知识入口 | Skills 目录/正文分离、资源文档 URL、Keep 结构化字段。[H1—H4][K2] | 业务联系人、服务别名、字段定义、排查注意事项可以各用最合适的载体 | 不把所有信息塞成长 system prompt，也不为复用保留重复知识接口；具体入口尚待选型 |
| 文档检索作为可选能力候选，而非已决定的 RAG 工程 | Confluence 的 CQL/GET 已能按需获取内容；Skills 也可不依赖向量库。[H1][H5][H6] | 文档少、目标明确时，可比较按 URL/目录/关键词取文档；文档多且同义表达复杂时，再评估语义检索 | 不能从四个样本推导“永远不用 RAG”，也不能把向量索引当接入门槛 |
| 对业务字段显式标注已知与未知 | 属性承载、字段匹配和技能查证是不同能力。[S1][K3][H3] | 把 `order_id` 的取值域、唯一性、租户、关联字段、规则版本作为待核实知识 | 不凭字段名编词典，不在 fallback 里生成业务规则 |
| 缺知识时继续允许有价值的有限调查 | HolmesGPT 的探索/不确定性要求；Keep 保留未富化原始告警。[H7][K3] | 可回答“该服务此时间窗出现这些错误”，同时明确“尚未确认订单最终状态” | 候选策略不是静默成功；如果本次任务要求的核心结论缺失，应显式未完成/失败，而非伪造业务结论 |

### 7.3 决定 RAG 与预登记前，值得验证的问题

以下是后续候选评估，不是本次已运行实验：

- **对象定位**：同名服务跨环境、Pod 已删除、指标/Loki/span 命名不一致时，Agent 能否在有界发现结果中保留歧义，而不是误合并？依据是 HolmesGPT 的相似名/跨集群要求及 SkyWalking 的分组限制。[H7][H9][S1]
- **少背景调查**：只有资源标签，没有业务文档时，哪些技术结论足够可证？涉及业务结果时能否明确停在信息缺口，而不靠名称推测？[R1][H7]
- **`order_id` 冲突**：同值跨租户、主子订单同名字段、文档版本过时，是否仍能分清关联假设与业务确认？现有样本只证明承载/查找入口，不保证解决这些语义问题。[K3][S1][H3]
- **知识路线比较**：显式 URL/Skills 目录、结构化服务信息、关键词检索和语义 RAG，在同一批任务上比较目标解析正确性、规则适用性、缺失信息识别、证据引用与开销，而不是只看是否生成一份报告。[H1—H7][K1—K3]
- **维护成本**：谁能及时维护服务目录、字段定义和规则版本？若没人维护，增加 RAG 不会自动修复过时语料；Keep 对 CSV/拓扑更新的要求以及 HolmesGPT 的 Git 版本管理入口都说明知识供应是独立工作。[K1][H1]

**本轮没有足够证据替 FaultLens 决定全量预登记或必须建设业务文档 RAG。**有证据的候选方向是：把机器身份、结构化归属、排查指令、文档解释和现场查证分别建模；由 Agent 调查其关系；对每个业务判断要求足够的现场支持，同时由程序独立执行权限、单次调用与并发限制，不建设通用调查预算，见[调查预算与数据安全决议](https://github.com/Chenhaja/FaultLens/issues/8#issuecomment-7371107127)。

## 8. 一手来源索引

以下均为本次通过 `gh api` 实际读取的官方仓库文件，固定到表中 SHA。行区间仅在确实读取到相应源码行号处提供；长文件没有穷尽读取的，不暗示全文件已审计。

### HolmesGPT

- **[H1] 官方 Skills 文档**：支持版本、OSS/Enterprise 配置区分、Git/Helm/本地路径、description 匹配和旧 Runbook 迁移。
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/docs/reference/skills.md>
- **[H2] `skill_loader.py`，已读 L1–240**：`SkillSource`、`Skill`、`SkillCatalog`、`to_prompt_string()` 与文件格式解析。
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/holmes/plugins/skills/skill_loader.py#L22-L174>
- **[H3] `skills_fetcher.py`，已读 L1–230**：`fetch_skill`、本地/远端分支、缺失错误与指令不等于结果的包装。
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/holmes/plugins/toolsets/skills/skills_fetcher.py#L34-L230>
- **[H4] 资源指令模型和提示词参数拼装**：
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/holmes/core/resource_instruction.py>
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/holmes/utils/global_instructions.py>
- **[H5] 官方 Confluence 工具文档**：配置、CQL 搜索、正文获取和工具说明。
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/docs/data-sources/builtin-toolsets/confluence.md>
- **[H6] `confluence.py`**：已读取类/方法定位及 `_build_llm_instructions()` 中 REST/CQL 指令行；未完整审计 HTTP 实现。
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/holmes/plugins/toolsets/confluence/confluence.py#L392-L414>
- **[H7] `generic_ask.jinja2`**：已读全文，包含条件启用的澄清、身份/集群验证、相似资源、事实/假设和影响范围要求。
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/holmes/plugins/prompts/generic_ask.jinja2>
- **[H8] 澄清测试 fixture**：只定义预期，未执行。
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/tests/llm/fixtures/test_ask_holmes/97_logs_clarification_needed/test_case.yaml>
- **[H9] Loki 工具指令**：不完整 Pod 名与历史 Pod 查找规则。
  <https://github.com/HolmesGPT/holmesgpt/blob/b213f8741f4eee52b5f1a25ef93ab160931c560c/holmes/plugins/toolsets/grafana/loki/instructions.jinja2>

### Robusta Classic

- **[R0] README**：Classic 规则引擎定位、HolmesGPT 集成和 SaaS UI 边界。
  <https://github.com/robusta-dev/robusta/blob/c8c6be3bf4ceb397a7e8b9b93da9770f9c16cc72/README.md>
- **[R1] `integrations/prometheus/trigger.py`**：已读全文，`MAPPINGS`、`AlertEventBuilder`；L175–220 是对象读取和缺失处理。
  <https://github.com/robusta-dev/robusta/blob/c8c6be3bf4ceb397a7e8b9b93da9770f9c16cc72/src/robusta/integrations/prometheus/trigger.py#L175-L220>
- **[R2] `integrations/prometheus/models.py`**：`get_alert_subject()`、标签/注释保留及 `Unresolved` 初始主体。
  <https://github.com/robusta-dev/robusta/blob/c8c6be3bf4ceb397a7e8b9b93da9770f9c16cc72/src/robusta/integrations/prometheus/models.py>
- **[R3] 官方标签映射文档**：当前文件带 legacy banner；与 [R1] 交叉看待。
  <https://github.com/robusta-dev/robusta/blob/c8c6be3bf4ceb397a7e8b9b93da9770f9c16cc72/docs/configuration/alertmanager-integration/customize-labels-priorities.rst>
- **[R4] 官方内置 Playbook 配置说明**：
  <https://github.com/robusta-dev/robusta/blob/c8c6be3bf4ceb397a7e8b9b93da9770f9c16cc72/docs/playbook-reference/defining-playbooks/builtin-playbooks.rst>
- **[R5] Prometheus 富化动作实现**：指标/series/label 获取、`prometheus_enricher`。
  <https://github.com/robusta-dev/robusta/blob/c8c6be3bf4ceb397a7e8b9b93da9770f9c16cc72/playbooks/robusta_playbooks/prometheus_enrichments.py>

### Keep

- **[K0] 根 LICENSE**：`ee/` 与其余目录的许可区分。
  <https://github.com/keephq/keep/blob/7761f0a6700a987ecc4643220b3394658df3ac12/LICENSE>
- **[K1] 官方 Mapping 文档**：CSV/拓扑、matcher、责任团队富化例子与维护要求。
  <https://github.com/keephq/keep/blob/7761f0a6700a987ecc4643220b3394658df3ac12/docs/overview/enrichment/mapping.mdx>
- **[K2] 服务/应用/依赖模型**：`TopologyService`、`TopologyApplication`、依赖和 DTO；已取得文件正文。
  <https://github.com/keephq/keep/blob/7761f0a6700a987ecc4643220b3394658df3ac12/keep/api/models/db/topology.py>
- **[K3] `enrichments_bl.py`**：重点逐行读取 L299–535，规则选择、缺失分支和 CSV/拓扑富化；未完整审计所有富化类型。
  <https://github.com/keephq/keep/blob/7761f0a6700a987ecc4643220b3394658df3ac12/keep/api/bl/enrichments_bl.py#L299-L535>
- **[K4] 官方 Service Topology 文档**：人工节点/依赖、provider 列表和 YAML 导入导出；provider 算法未逐个核查。
  <https://github.com/keephq/keep/blob/7761f0a6700a987ecc4643220b3394658df3ac12/docs/overview/servicetopology.mdx>
- **[K5] `topology_processor.py`，已读 L1–155**：启用条件、无 topology/applications 退出及应用级关联限制。
  <https://github.com/keephq/keep/blob/7761f0a6700a987ecc4643220b3394658df3ac12/keep/topologies/topology_processor.py#L29-L155>

### Apache SkyWalking

- **[S1] 官方 OTLP Trace 文档**：已读取包含 Service name、Service group、What is stored、Analysis 的段落；此 HEAD 行为不外推到旧发行版。
  <https://github.com/apache/skywalking/blob/60614de3d2375c92f248f4e407ddbd79f7aba027/docs/en/setup/backend/otlp-trace.md>
- **[S2] `OpenTelemetryTraceHandler.java`**：已读取服务解析、拒绝计数、分组、分析及 partial success 相关源码行；未逐行审计所有方法。
  <https://github.com/apache/skywalking/blob/60614de3d2375c92f248f4e407ddbd79f7aba027/oap-server/server-receiver-plugin/otel-receiver-plugin/src/main/java/org/apache/skywalking/oap/server/receiver/otel/otlp/OpenTelemetryTraceHandler.java#L198-L255>

---

本次仅新增本研究文档，未改其他仓库文件，未提交或推送。未知项保持未知；没有把未运行的模型行为、provider 发现算法或托管商业能力写成实测开源事实。
