# AIOps 跨场景通用调查工具调研

> 日期：2026-12-02。
> 状态：**已完成部分 HolmesGPT 固定提交源码一手核查；官方后端文档访问仍受阻，未部署运行，不是已批准设计。**
> 范围：调查工具、观测数据接入、证据处理及安全约束；不安装依赖、不运行被研究项目、不执行处置、不提交 Git。
>
> 2026-12-03 决议同步：FaultLens 首期资源与安全要求以 [issue #8 最终决议](https://github.com/Chenhaja/FaultLens/issues/8#issuecomment-7371107127)、主报告 §3.1 及 ADR 0001 为准，不建设通用调查预算；下文相应建议已同步。第三方预算行为及历史核查记录仍按原证据理解，不是当前实施要求。

## 1. 核查范围与结论可信度

### 1.1 本轮实际完成和未完成的工作

#### 2026-12-02 本次前台续查：GitHub 已可读，源码证据见第 5 节

本次先读取原目录本文，再以只读 Bash/`gh api` 取得 HolmesGPT `HEAD` 提交 `5fda3d9d05276ad83de3be9639cf67073025d68e`，后续文件树与文件内容查询均固定此 SHA。实际读到工具注册、执行基类、Prometheus、Loki、Tempo、Bash、输出限制及一份 Prometheus 超时测试。**第 5 节是本次新增一手源码证据；下方拒绝记录仅是历史，不再代表本次 GitHub 状态。**当前没有 Agent/subagent 创建入口，实际由当前会话前台研究，未创建子代理。

官方文档仍未取得正文。下列 WebFetch 均返回 `Unable to verify if domain … is safe to fetch. This may be due to network restrictions or enterprise security policies blocking claude.ai.`：

- `https://prometheus.io/docs/prometheus/latest/querying/api/`
- `https://grafana.com/docs/loki/latest/reference/loki-http-api/`
- `https://opentelemetry.io/docs/collector/`
- `https://docs.docker.com/engine/security/`
- `https://kubernetes.io/docs/concepts/security/rbac-good-practices/`

这是 WebFetch 域名安全检查/网络策略失败，不是网站 HTTP 拒绝，也不是本次 Bash 授权拒绝；不能判定具体代理或策略原因。未借助其他 HTTP 客户端、镜像、WebSearch 或 GitHub 副本绕过；同属已失败域名的 Tempo 页面及其余 Jaeger/OTel/Docker/K8s 接口页面未继续请求。第 4 节仍标作官方契约待核查，不能因 HolmesGPT 使用某路径就宣称后端官方保证其稳定性、认证或权限。

本次仅编辑本文；未安装依赖、执行项目或运行测试、实施故障或处置、提交 Git。源码阅读确认的是静态实现，不是部署效果或安全认证。原有建议及用户边界继续有效。

#### 此前 2026-12-02 续查记录：CLI 预检在工具授权层被拒绝

本次成功读取原目录本文、`GLOSSARY.md` 及 `FaultLens调研报告.md` 第 1—75 行；没有修改其他文件。报告中的历史候选不覆盖本次用户确认的边界：前端手动启动，API 与调查 Worker 同工程分进程，受控取证免逐次审批、不开放任意 shell、不执行处置，由人在平台外处理后验证恢复；接入既有观测系统，不管理采集器。Prometheus/Loki/Jaeger 仍是候选，不冻结接口，也不按单一案例限制通用能力。

| 核查层次 | 本次实际动作与结果 | 能确认及不能确认的事项 |
| --- | --- | --- |
| subagent | 当前可用工具没有 Agent/subagent 创建入口，未创建子代理 | 不声称已启动并行研究；worktree 工具不等于 subagent |
| CLI 预检 | 请求 Bash 执行 `gh --version && gh auth status`，工具返回 `Permission to use Bash has been denied` | 拒绝发生在 Bash 工具授权层，不是 `gh` 的退出信息；没有版本输出或鉴权输出，不能判定 CLI 缺失、PATH 错误、未登录或仓库不可访问。未读取或输出 token |
| GitHub 源码核查 | 预检被拒绝后停止 Bash 请求，未执行仓库元数据、默认分支、固定 commit、文件树或文件内容查询 | 本次成功的联网命令类型：无；固定 commit：未取得。无法提供固定 commit 源码 URL，也没有可验证的工具 schema、执行路径、约束或测试结论 |
| 官方文档核查 | 本次未调用 WebFetch；没有用其他工具、HTTP 客户端、镜像或替代地址绕过 Bash 拒绝 | 旧轮次 WebFetch 拒绝仅作为历史记录保留，不声称本次重新拒绝；本次没有新增文档证据 |
| 本地文档更新 | 仅补充本文的本次访问记录与可信度说明 | 没有安装、执行被研究项目、实现代码、运行测试或提交 Git；下方能力地图仍是建议，不是已验证的 HolmesGPT 能力矩阵 |

**本次结论：**用户关于 `gh` 应可访问项目的判断尚未被 GitHub 请求验证或否定；实际阻断点是调用 Bash 的授权，而不是 GitHub 服务。需要允许本会话执行只读 Bash/`gh` 后，才能继续“默认分支与固定提交 → 工具定义 → 执行实现 → 约束与测试”的证据链。若仍要求 subagent，还需要提供对应工具入口。本次不重复尝试已拒绝命令，也不通过其他执行入口绕过授权。

**源码问题均仍未验证：**Prometheus/Loki/Tempo 的发现与查询、runtime、变更、拓扑、知识工具是否实际注册；shell 与受控工具边界；聚合与大结果处理所在层；权限、时间范围、超时、预算、取消、空结果和失败语义；写操作/危险命令及默认启用条件。这里的“未验证”不表示项目不支持或没有约束。第 5 节保留具体核查任务，未以经验分类冒充源码事实，也未新增“成熟实现已采用”的接口策略。对 FaultLens 的可借鉴与不应照搬项仍是第 6—7 节的建议，不是本次获得的外部证据。

#### 2026-12-01 续查记录：一手访问仍被权限系统阻断

本轮读取本文及原目录 `README.md`，以本次用户要求为最新边界；下方原有访问记录属于此前轮次，不是本轮重复获得的证据。本轮未新增任何外部事实核查，既有“待一手复核”标记仍然有效。

| 项目 | 本轮实际动作与结果 | 可支持的结论与限制 |
| --- | --- | --- |
| subagent | 当前会话没有可调用的 subagent/Agent 工具，未创建子代理 | 不声称进行了并行子代理研究 |
| 固定 HolmesGPT 提交 | 请求只读 `gh api repos/HolmesGPT/holmesgpt/commits/HEAD --jq .sha`，Bash 工具权限被拒绝 | 未取得提交 SHA；没有源码正文、注册条件、执行路径或测试证据。此处记录的是尝试的命令，不是 GitHub API 返回的错误 |
| Prometheus 官方文档 | 并行请求因 Bash 拒绝被取消，随后单独请求 `https://prometheus.io/docs/prometheus/latest/querying/api/`，WebFetch 工具权限被拒绝 | 取消不算成功访问；单独请求也未取得正文，不能确认接口参数、限制或稳定性 |
| 其他官方来源 | 在 WebFetch 被明确拒绝后停止同类访问，未请求 Loki、Tempo/Jaeger、OTel、Docker、K8s 页面 | 没有新增官方文档证据；既有 URL 仍仅为复查入口 |
| 本地项目上下文 | 成功读取 `README.md`，确认项目仍处于调研阶段、Python + TypeScript、首期观察 Compose 环境 | README 中尚待确定的旧表述不覆盖用户本次明确的“不执行处置、不开放任意 shell”等边界 |

未改用 WebSearch、其他 HTTP 客户端、GitHub 镜像或替代下载地址绕过工具拒绝，也未反复重试。完成所需前提是允许本会话通过 Bash 执行只读 `gh`，并允许 WebFetch 读取官方文档；若仍要求子代理，还须提供可调用的 subagent 工具。用户的研究授权与工具层实际授权不同，本轮后者仍阻断访问。

本轮只补充核查状态，不把概念分类改写成已验证实现；未安装、运行或测试 FaultLens 或被研究项目，未实施故障、处置或恢复实验，未提交 Git。第 5 节源码证据缺口保持不变，不能声称已经完成 Prometheus/Loki/trace/运行环境工具实现核查。

#### 此前轮次的本地阅读与访问记录

已读取原目录的 `GLOSSARY.md`、`docs/research/FaultLens调研报告.md` 和 `docs/research/aiops-opensource.md`，以本次用户指令为最新边界。原报告中“告警触发”为长期候选，**本次最小闭环从前端手动启动调查开始**。

实际访问结果：

- Bash 列举目标父目录失败；随后通过文件匹配工具确认 `D:/Repo/FaultLens/docs/research` 存在且含上述背景文档。
- 只读 `gh api repos/HolmesGPT/holmesgpt/git/trees/master?recursive=1` 被权限系统拒绝，未取得源码树、文件正文或固定提交。
- 官方 Prometheus 文档 WebFetch 被拒绝；并行安排的其他文档请求取消，不能计为已访问。
- 官方域名范围的 WebSearch 被拒绝，未取得搜索结果。
- 未改用其他命令、下载地址或代理绕过拒绝；未安装、部署、执行项目或运行测试；未验证任何调查准确率、性能、安全性或恢复效果。

下文使用四种明确标记（此前轮次记录中的“本轮”仅指当时轮次）：

| 标记 | 含义 |
| --- | --- |
| **源码核实** | 本次通过只读 gh 实际读取的固定提交实现；不等于运行、测试通过或后端官方稳定契约 |
| **本地记录** | 本轮确实读到的项目要求或历史调研记录；历史记录不等于本轮重新核查外部事实 |
| **待一手复核** | 根据既有技术知识整理的官方接口及实现线索；所附 URL 为复查入口，本轮没有成功读取，不能视为当前版本保证 |
| **建议** | 面向 FaultLens 的取舍或安全设计建议，不是某开源项目已实现的事实 |

**关键限制：第 5 节新增固定提交源码证据，第 4 节后端官方契约仍待核查；能力地图与 FaultLens 设计取舍仍是建议。** 不用历史描述或静态阅读冒充运行效果。

### 1.2 核心结论

1. 通用调查的共同骨架是“明确对象和时间 → 按权限取证 → 关联与比较 → 形成可反驳假设 → 引用证据 → 验证恢复”，不是某一个故障的固定排查脚本。
2. 通用性来自统一证据语义及少量按信号划分的工具；不同 backend 的认证、查询语言、对象标签和返回结构仍需要局部适配。不要以此为由先建通用插件框架。
3. 工具负责取回观测事实，内部处理负责计算和约束，Agent 负责调查方向与业务解释。阈值、聚类、相关性或单条错误日志均不能自动升级为根因结论。
4. “只读”不等于低权限、低成本或无副作用。必须限制凭证权限、目标范围、单次等待、并发、返回内容和主动请求；返回量控制不等于限制后端扫描成本。
5. 可考虑从 Prometheus + Loki + 一个运行环境接口起步，trace 后端按已有数据和演示需求决定是否首批纳入；这只是候选组合，不冻结组件或故障覆盖范围。

## 2. 术语层次与边界

| 层次 | 定义与例子 | FaultLens 的关系 |
| --- | --- | --- |
| Collector / 采集组件 | 产生、接收、处理和传送遥测的组件，例如 OTel Collector、exporter、日志采集代理。应用埋点产生遥测，角色也不能与存储混同 | 查询既有系统；不负责安装、配置、升级或管理采集器。缺数据时显式报告缺口 |
| Observability backend / 观测后端 | 保存并查询指标、日志或 trace 的系统，例如 Prometheus、Loki、Jaeger/Tempo | 是主要取证来源，不要求目标业务额外实现 FaultLens 专用接口 |
| Adapter / integration / 数据源适配 | 把数据源凭证、租户、对象身份、API、查询语言和返回结构接入当前工程的代码 | 首批按明确数据源写最小适配；不等于 Agent 工具，也不先设计动态插件发现 |
| Agent tool / Agent 可调用工具 | 有明确用途、参数结构、权限边界和输出语义的调用入口，例如指定范围的日志检索 | Agent 可选择调用，但参数、授权和局部资源限制由程序强制执行；一个工具可使用一个或多个内部 helper |
| 内部处理基础能力 | 时间规范化、统计、聚合、过滤、截断、脱敏、证据持久化、局部资源限制等 | 默认不作为每次都需 Agent 选择的独立工具；必要时才暴露“比较两个区间”等有清晰语义的入口 |
| Agent 判断 | 提出/修订假设、选择下一步、判断证据支持与反对关系、解释影响、提出建议和不确定性 | 不由阈值规则或缺失产物的 fallback 代替 |

**待一手复核：**OTel Collector 采用 receiver、processor、exporter 等组件组织遥测流水线；OTel 本身不等于持久化查询后端。[OTel Collector](https://opentelemetry.io/docs/collector/)、[概念](https://opentelemetry.io/docs/concepts/)。不能因为配置了 OTel，就假定一定存在日志存储、trace 查询接口或完整服务拓扑。

## 3. 通用调查能力地图

下表全部是**建议的能力分类**。具体 API 线索见第 4 节，均待在线复核。

| 能力 | 典型输入 → 输出 | 对外工具、内部处理、Agent 的分工 | 权限、成本及适配差异 |
| --- | --- | --- | --- |
| 指标发现与检索 | 目标、指标/标签约束、时间窗、步长 → 带标签的时序、单位线索、查询时间和警告 | 工具负责发现/查询；内部做采样与统计；Agent 决定检查哪个维度和怎样解释 | Prometheus 查询权限；不同 exporter/埋点命名不同。宽标签扫描、长区间、小步长、高基数聚合可拖垮后端 |
| 日志检索 | 目标、标签、关键词/过滤表达式、时间窗、方向、条数 → 日志片段、时间、流标签、续查线索 | 工具取回；内部脱敏、重复归并、统计；Agent 解释错误上下文 | Loki 等查询权限和租户隔离；日志格式、严重级别与 trace_id 字段不统一。大范围正则扫描昂贵，原文可能含凭证/个人数据 |
| Trace 搜索与详情 | 服务、时间、延迟/错误条件或 trace ID → 匹配 trace 摘要、span 树与属性 | 搜索和详情可分两个工具；内部计算关键耗时、父子/链接关系；Agent 判断瓶颈和继续取证 | 要有埋点、上下文传播和后端查询权限。采样/保留期会造成缺失，查询无结果不能证明请求未发生 |
| 资源运行状态 | 容器/Pod/节点身份与字段范围 → 状态、重启、退出原因、资源限制、事件、当前采样 | 按运行环境暴露受限工具；内部规范化字段；Agent 关联应用与资源现象 | Docker/K8s 适配不同；当前状态不等于历史状态。inspect/Pod spec 可能泄露环境变量、挂载、网络和拓扑 |
| 拓扑与依赖 | 目标及时间窗 → 有来源的服务边、实例归属、上下游及时间覆盖 | 可作为工具；内部从 trace/已有图数据生成边；Agent 判断传播路径 | 不要求业务专用接口。K8s owner/selector 不等于请求依赖，配置端点不证明实际调用；采样图不完整 |
| 变更、配置和事件 | 目标、时间范围、变更类型 → revision、事件、时间、有限差异和来源 | 数据源工具取回；内部时间线与脱敏差异；Agent 判断相关性及替代解释 | 需部署记录、事件、审计或版本化配置来源。当前配置不能还原历史；完整环境变量/Secret 不应入模型 |
| 授权主动探测 | 预登记探测对象、协议、路径、超时 → 状态、分阶段耗时、有限响应摘要 | 独立可选工具；内部执行协议约束和限流；Agent 决定是否有必要探测 | 需明确网络授权；请求可能触发写入、缓存、计费和告警。DNS/重定向/SSRF/内网探测均是风险 |
| 知识检索 | 组件、错误码、现象 → 文档片段、版本、出处 | 可选检索工具；内部索引和召回；Agent 判断适用性，不把手册当现场证据 | 需要授权语料与版本范围；存在过时、跨版本误用、提示注入和内部资料外传风险 |
| 时间对齐 | 多来源时间及区间 → UTC 规范时间、时钟/精度差异、可比较范围 | 默认内部能力；Agent 不能靠叙述补齐缺失时间 | 区分事件时间、采集时间、查询时间。时钟偏移和异步传播可能改变“先后”观感 |
| 聚合与过滤 | 时序/日志/span 集合、明确算法参数 → 统计表、样本数、覆盖和截断信息 | 通常内部 helper；需要时可提供明确的汇总工具 | 不能混合不同单位/维度或对平均值盲目再平均；后端与本地计算成本不同 |
| 基线比较 | 当前与参考区间、相同对象/维度 → 绝对变化、相对变化、缺失项 | 内部计算或独立比较工具；Agent 选择参考并解释业务意义 | 需历史保留；负载、时段、版本、采样变化可能使基线不可比，分母为零须显式处理 |
| 异常分析 | 有界序列与方法参数 → 异常候选、分数及方法说明 | 明确方法的内部算法；Agent 判断调查价值 | 指标异常不是原因，方法需验证误报；不默认开发通用异常检测平台 |
| 日志聚类 | 有界日志样本 → 模板、数量、示例、时间分布、样本覆盖 | 内部可选处理；必要时工具化；Agent 解释群组含义 | 样本偏差和脱敏可改变聚类；不能把模板最多的一组直接称为根因 |
| Trace/日志/指标关联 | trace_id、span_id、资源标签、时间窗 → 关联记录与匹配依据 | 内部关联或按需工具；Agent 判断证据强弱 | 精确 ID 关联强于仅时间近似；指标 exemplar、日志 trace_id 都依赖实际采集配置，不能假定存在 |
| 证据管理 | 工具结果及执行信息 → 证据 ID、来源引用、时间、摘要、原始记录访问引用 | 内部强制能力，不必让 Agent 决定是否记录 | 受租户/用户权限、存储保留和脱敏约束；不能把只留摘要当作可回查原始证据 |
| 局部资源保护 | 单次超时、查询返回量、有界模型输入与并发限制 → 明确的拒绝／不完整信息 | 内部强制执行；Agent 可在原权限内调整策略 | 不设调查总时长、总请求数、费用或累计数据上限，不建通用 token／费用模块；不设统一查询跨度上限，不声称返回量能限制后端扫描；主动探测专项次数／频率等限制仍有效 |

跨场景复用的不是固定查询字符串，而是对象与时间约束、取证入口、结构化结果和证据引用。例如“服务超时”“容器反复退出”“磁盘等待”“部署后错误增加”都可使用其中多项能力，但所需指标、运行环境和解释不同。

## 4. 观测系统的具体接口候选与核查状态

**本节全部为待一手复核。**列出的路径用于后续核查和选型，不是本轮调用成功的接口记录。正式实现须固定后端版本并核对参数、认证、错误和返回结构；本轮未读各项目源码。

### 4.1 Prometheus：数值证据与元数据发现

官方入口：[HTTP API](https://prometheus.io/docs/prometheus/latest/querying/api/)、[安全模型](https://prometheus.io/docs/operating/security/)。

- 即时查询候选：`GET/POST /api/v1/query`，核心参数 `query`、`time`，以及版本支持的 `timeout` 等约束。
- 区间查询候选：`GET/POST /api/v1/query_range`，`query`、`start`、`end`、`step`，返回带标签的区间时序。
- 发现候选：`/api/v1/labels`、`/api/v1/label/{name}/values`、`/api/v1/series`。它们帮助确认真实标签与序列，而非要求 Agent 猜测指标名。不同接口可用的匹配/时间/数量参数要分别核对。
- `status`、`data.resultType`、`data.result` 与错误/警告应完整处理；HTTP 成功不应掩盖部分结果或数据警告。
- 工具策略建议：允许受范围约束的 PromQL，而不是任意服务器 URL。无论使用模板还是模型生成表达式，都须强制目标权限、时间参数合法性、单次超时、适用步长和结果上限，不设统一时间跨度上限。仅检查字符串里包含某个标签不是可靠授权。
- 指标能支撑“何时、何处、什么维度异常”，不能单独证明数据库锁、线程死锁等机制。

### 4.2 Loki：日志检索与流级筛选

官方入口：[Loki HTTP API](https://grafana.com/docs/loki/latest/reference/loki-http-api/)、[LogQL](https://grafana.com/docs/loki/latest/query/)、[认证](https://grafana.com/docs/loki/latest/operations/authentication/)。

- 查询候选：`GET /loki/api/v1/query_range`，常见参数 `query`、`start`、`end`、`limit`、`direction`；即时查询候选 `/loki/api/v1/query`。日志查询和 LogQL 指标查询的结果类型不能混同。
- 元数据候选：`/loki/api/v1/labels`、`/loki/api/v1/label/{name}/values`、`/loki/api/v1/series`。
- 流结果通常按标签组织日志时间戳与正文；适配层须保留流标签、精度、排序和截断状态。一次有条数上限的返回不是该区间全部日志。
- 多租户部署常涉及 `X-Scope-OrgID`；租户头不是可直接信任的终端用户输入，也不等于已完成认证，实际认证代理与部署配置须复核。
- 工具策略建议：先有界流筛选，再做内容过滤与按需扩窗；按后端能力核查 regex 等参数并限制单次超时与返回量，不设统一时间窗上限；数据进入模型及持久化前先做必要敏感处理。查询后截断只能限制模型输入，不能消除已经发生的后端扫描成本。

### 4.3 Jaeger 或 Tempo：搜索与 trace 详情

官方入口：[Jaeger APIs](https://www.jaegertracing.io/docs/latest/apis/)、[Tempo API](https://grafana.com/docs/tempo/latest/api_docs/)、[TraceQL](https://grafana.com/docs/tempo/latest/traceql/)。

- Tempo 候选：`GET /api/search` 配合 TraceQL 搜索参数及时间/数量边界；`GET /api/traces/{traceID}` 获取详情；tags/tag values 用于发现可查询属性。精确参数与 API 版本须按选定版本核对。
- Jaeger：应先依据选定版本的官方稳定查询接口说明确认协议。不要仅因 UI 使用某个 `/api/...` 路径就假设它是长期稳定公共契约；本轮不据记忆确定其当前稳定 API 版本。
- 输出应保留 trace/span 身份、父子关系或 links、开始时间、时长、状态、资源和关键属性；“最慢 span”不是自动等于根因。
- 工具策略建议：先搜索少量摘要，再按 trace ID 取详情，避免一次把所有完整 trace 放入上下文。标明采样和保留缺口；没有检索到 trace 是信息不足，不是自动认定下游正常。
- Jaeger/Tempo 二选一即可形成 trace 接入路径；后端可替换不代表接口及认证无需适配。无 trace 数据时不应仅为展示工具数量强加该能力。

### 4.4 Docker：容器状态不等于主机全貌

官方入口：[Engine API](https://docs.docker.com/reference/api/engine/)、[daemon 攻击面](https://docs.docker.com/engine/security/#docker-daemon-attack-surface)。

- 接口候选：`GET /containers/json`、`GET /containers/{id}/json`、`GET /containers/{id}/stats?stream=false`、`GET /containers/{id}/logs`、`GET /events`；版本前缀、日志驱动兼容性和时间参数须核对。
- inspect 用于容器身份、退出状态、限制、网络和挂载等；stats 是采样，不能代替 Prometheus 的历史曲线；events 的可回查范围不能当作永久审计历史。
- **安全建议：**不要因为只调用 GET 就把完整 Docker socket 当作低权限只读数据源。常规 daemon 访问能力很高；socket 挂载为文件系统只读不等于限制 API 动作。需要独立的访问边界或受限代理，只放行必要路径与字段；具体方案待决定。
- 不暴露 exec、重启、删除、镜像拉取、文件写入等能力；不把“受控工具”包装成可任意执行命令的 shell。

### 4.5 Kubernetes：资源、事件与权限

官方入口：[API 概览](https://kubernetes.io/docs/reference/using-api/)、[API 参考](https://kubernetes.io/docs/reference/kubernetes-api/)、[RBAC 良好实践](https://kubernetes.io/docs/concepts/security/rbac-good-practices/)。

- 候选读取对象：Pod、Deployment/ReplicaSet、Node、Service/EndpointSlice、Event；例如 `/api/v1/namespaces/{namespace}/pods` 和对应 Pod 的 `log` 子资源，Deployment 属于 `apps/v1`。
- 使用限定 namespace、对象名或 selector 的 get/list；日志权限与 Pod 读取权限分别处理。不要默认授予集群范围 wildcard、Secrets、exec、port-forward、attach 或写权限。
- 当前 desired/observed 状态、重启/终止信息、调度和探针事件可提供线索；事件可能过期，Deployment revision 也不是完整代码/配置变更审计。
- 资源指标还需已有观测后端或 Metrics API 等来源，不能认为基础 Kubernetes 对象 API 自带完整历史 CPU/内存曲线。
- K8s 是可选目标环境，不是跨场景调查能力成立的前提；Compose 首批环境没有必要为工具统一而迁移 K8s。

### 4.6 OTel：关联前提，而非另一个万能查询工具

官方入口：[Signals](https://opentelemetry.io/docs/concepts/signals/)、[Context propagation](https://opentelemetry.io/docs/concepts/context-propagation/)。

- 建议把 OTel 资源属性、trace/span 身份和传播机制视为跨信号关联的重要前提，不默认实现一个“OTel 查询工具”。查询应落到实际存储后端。
- `service.name` 等属性能否映射到 Prometheus 标签、Loki 流标签、Docker/K8s 对象，取决于实际埋点和流水线配置。
- 首批接入前需要列出真实字段映射及覆盖率；缺少统一身份时允许有限时间/标签近似关联，但必须说明匹配依据和歧义。

## 5. HolmesGPT：固定提交源码核查

### 5.1 注册与证据范围

**源码核实，未运行：**本节引用固定为 `5fda3d9d05276ad83de3be9639cf67073025d68e`，通过只读 `gh api .../contents/{path}?ref={SHA}` 读取正文。定位使用固定文件 URL + 类/函数，重点长文件附行号。未以 README 代替执行实现。

- [工具注册 `load_builtin_toolsets` / `load_python_toolsets`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/__init__.py) 同时加载 YAML/Python 工具集；明确构造 Loki、Tempo、Bash，Prometheus 受 `DISABLE_PROMETHEUS_TOOLSET` 条件控制。**注册不等于最终可用。**
- [`ToolExecutor.__init__` / `_get_base_tools`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/core/tools_utils/tool_executor.py) 只将状态为 `ENABLED` 的工具集纳入工具表，再生成模型 schema；`ensure_toolset_initialized` 对延迟初始化失败/已失败工具集返回错误。
- [`Tool.get_openai_format` / `Tool.invoke`，L421–502](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/core/tools.py#L421-L502) 从参数定义生成工具格式；调用先检查审批，再参数转换、`_invoke`、transformer 和耗时记录。`Toolset.enabled` 基类默认 `False`，Bash 构造函数却显式 `True`；不能依据注册函数中的禁用注释推断所有工具默认禁用。配置合并和实际部署启用集未全面核查。

### 5.2 Prometheus：发现、查询与结果处理

来源：[prometheus.py](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/prometheus/prometheus.py)。

| 源码位置 | 实际定义与执行 | 限制与边界 |
| --- | --- | --- |
| `PrometheusToolset.__init__`，L2017–2033 | 注册规则、指标名、标签值、标签名、series、metadata、即时/区间查询八类工具 | 发现与查询分开；不代表 FaultLens 必须暴露八个入口 |
| `GetMetricNames` / `GetLabelValues` / `GetAllLabels` / `GetSeries` / `GetMetricMetadata`，L1043–1578 | 分别封装 `/api/v1/label/__name__/values`、`label/{label}/values`、`labels`、`series`、`metadata` | 有配置发现窗口与请求超时；标签发现不等于授权 |
| `ExecuteInstantQuery`，L1581–1756 | `execute_prometheus_instant_query` 必填 `query/description`，可选 `timeout`；POST `/api/v1/query` | schema 未暴露 `time`，不能把后端全部参数当成 Agent 已有能力 |
| `ExecuteRangeQuery`，L1763–1883 | `execute_prometheus_range_query` 必填 `query/description/output_type`，可选 `start/end/step/timeout/max_points`；POST `/api/v1/query_range` | 调用 `adjust_step_for_max_points` 调整步长；每序列点数控制不等于总序列数、最大时间窗或扫描成本上限 |
| `_query_timeout` / `do_request`，L619–700 | 默认查询 timeout 20 秒，配置默认硬上限 180 秒；模型超上限值压至配置上限；普通请求传 timeout | 查询 payload 未附后端 `timeout`；AMP 分支未传请求 timeout，源码注明不遵守该设置，不能宣称所有后端同等受限 |

[即时查询与输出分支 L1614–1756](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/prometheus/prometheus.py#L1614-L1756) 对成功但空 `data.result` 设置 `Failed`，再由 `create_structured_tool_result`（L885–905）映射为 `ERROR`，不是统一的 `NO_DATA`。HTTP 非 200、TLS、连接和其他异常也有明确错误结果。

即时查询取得完整响应后计 token；超限时移除原始 `data`、放入 `create_data_summary_for_large_result` 摘要。最终 helper 无 `response.data` 时设为 `NO_DATA`，所以摘要存在不一定是 `SUCCESS`。已读分支仅传后端的 `data`，未见顶层 `warnings/infos` 一并传出。以上为静态路径分析，未运行复现；不能照搬为“完整保留后端警告”或“查询前限制扫描成本”。

**测试已读、未执行：**[test_prometheus_query_timeout.py / `test_query_timeout`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/tests/plugins/toolsets/prometheus/test_prometheus_query_timeout.py) 用 mock HTTP 检查两类查询的 null、缺省、显式值、超上限、低于最小值，断言实际请求 timeout；不证明真实后端取消、AMP 或性能效果。

### 5.3 Loki：工具 schema 不等于完整 LogQL 支持

来源：[toolset_grafana_loki.py / `GrafanaLokiToolset`、`LokiQuery._invoke`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/grafana/loki/toolset_grafana_loki.py)、[loki_api.py / `execute_loki_query`、`parse_loki_response`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/grafana/loki_api.py)。

- 实际只注册 `grafana_loki_query`：必填 `query`，可选 `start/end/limit`；时间归一化后 GET `/loki/api/v1/query_range`，传这四项参数。schema 未暴露 `direction` 或 labels/series 发现工具。
- helper 使用配置认证/请求头、TLS、timeout；未配置时有效 timeout 为 30 秒、`max_tries` 为 3。对 `RequestException` 指数退避，但 HTTP 小于 500 即放弃（包括 429）；3 是最多尝试次数，不是额外重试次数。
- 流结果展平成 `{timestamp, log, labels}` 列表。解析器直接读取各流 `values`，未见 `resultType` 分流、统计/警告保留或跨流重排，不能把描述中的“LogQL”当作已正确适配所有指标查询结果。
- HTTP 失败/解析失败最终变为 `ERROR`，空列表为 `NO_DATA`；但缺失 `data.result` 时 helper 直接返回 `[]`，可能把非预期结构归为空数据。解析异常附完整原始响应文本，有敏感内容/大错误信息风险。缺失 query 的直接调用分支还有 `{query="no_query_fallback"}` 替代值，FaultLens 不应复制这种掩盖缺参方式。
- 已读工具和 helper 只是传模型 limit 或默认值，未见本地硬上限、最大时间窗、语法级目标隔离。此观察不代表整个项目或部署的 Loki 没有控制；后端、代理、租户权限未核实。

### 5.4 Tempo：搜索、详情和属性发现的调用链

来源：[toolset_grafana_tempo.py](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/grafana/toolset_grafana_tempo.py)、[grafana_tempo_api.py / `GrafanaTempoAPI`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/grafana/grafana_tempo_api.py)。

- 构造函数 L1082–1098 注册比较样本、TraceQL 搜索、tags 搜索、ID 详情、tag 名/值、metrics 即时/区间八类工具。比较样本算法未深入核查，不评价其分析质量。
- `tempo_search_traces_by_query`（L461–556）必填 `q`，可选 `limit/start/end/spss`；调用 `search_traces_by_query` → `_search_traces_common` → GET `/api/search`。tags 方式另传 `minDuration/maxDuration`。
- **UI 默认不等于请求限制：**HTTP 调用接收 `params.get("limit")`，为 None 时不发送 limit；只有 Explore 链接使用 `or 20`，不能称查询被强制限制为 20 条。
- `tempo_query_trace_by_id`（L655–716）接收 `trace_id` 和时间，实际 GET **`/api/v2/traces/{trace_id}`**，helper 对 ID 做路径编码。属性发现为 `/api/v2/search/tags`、`/api/v2/search/tag/{tag}/values`；metrics 为 `/api/metrics/query`、`/api/metrics/query_range`。
- API helper 统一传认证、TLS、请求 timeout，按配置指数退避，小于 500 的 HTTP 错误不重试；`TempoAPIError` 保留状态和响应。已读搜索/详情工具把正常 JSON 原样标 `SUCCESS`，没有显式把空 traces 转为 `NO_DATA`；异常才标 `ERROR`。三种数据源的空数据状态并不一致。
- 这些是 HolmesGPT 实际发出的路径，不是已核实的 Tempo 官方稳定契约；Jaeger 查询版本仍未核查，不能外推共用 adapter。

### 5.5 输出限制、Shell 和运行环境

| 固定提交源码 | 实际行为 | FaultLens 取舍（建议） |
| --- | --- | --- |
| [`spill_oversized_tool_result`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/core/tools_utils/tool_context_window_limiter.py) | 按单工具 token 配额检查；有目录且存储启用则保存大结果/图片，返回路径和预览；存储不可用则清空数据、标 ERROR 并要求缩窄查询。落盘文案让模型用 `cat ...` 配合 jq/grep；有防止重复读取过大图片的分支 | 借鉴可回查证据，不引入 Bash：提供按证据 ID 的有界读取。此处是模型结果限制，不是扫描预算；调用覆盖率和存储租户隔离未完整追踪 |
| [`RunBashCommand` / `BashExecutorToolset`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/bash/bash_toolset.py) | 存在真正通用 bash：`command/suggested_prefixes/timeout`，合并 allow/deny 和已批准前缀，区分允许/拒绝/需审批；`user_approved=True` 时跳过 `_invoke` 再校验；构造显式 enabled=True | 不能称全是只读 API；前缀策略不证明 OS 沙箱安全。FaultLens 不开放该入口，也不为受控 API 引入逐次审批 |
| [`BashExecutorConfig`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/bash/common/config.py)、[`execute_bash_command`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/bash/common/bash.py) | 配置内置列表 core/extended/none，配置类默认 core；执行用 `Popen(shell=True, executable="/bin/bash")`，工具默认 timeout 30 秒；超时 kill 当前子进程并保留部分输出，非零退出为错误 | 未完整读 parser/validation/内置名单/Helm/审批恢复链，不认证不可绕过、所有后代进程均取消或没有写能力 |
| [`docker.yaml`](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/docker.yaml)、[`YAMLTool` 执行 L676–765](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/core/tools.py#L676-L765) | docker ps/inspect/logs/top/events/history/diff 等 CLI 封装，并非 REST adapter；该 YAML 的 logs/events 未带条数/时间边界；通用 YAML 路径最终运行 Bash，已读 subprocess.run 本身未传 timeout | 不照搬 socket 权限和无界 events；先核实受限 API/代理，不把命令封装误当安全授权 |
| [`kubernetes_jq_query` L17–122](https://github.com/HolmesGPT/holmesgpt/blob/5fda3d9d05276ad83de3be9639cf67073025d68e/holmes/plugins/toolsets/kubernetes.yaml#L17-L122) | 内嵌 Bash，声明 namespace、label/field selector，调用 kubectl discovery；已读脚本 fail() 输出含 stderr 的 JSON 后 exit 0 | 外层成功不代表取证成功，需解析内层错误。只读了开头脚本，不能宣称整个 K8s 工具集安全审计完成 |

### 5.6 最小复用能力与未完成事项

**建议：**复用“发现 → 查询 → 详情”、明确 schema、结构化结果、HTTP adapter、时间及输出处理思路；不复制 shell、前缀审批、MCP/多实例或完整插件框架。首批仍按第 7 节实际数据选择，而非按工具数量选择。

Agent 选择调查方向、查询和假设；工具返回事实；adapter 管协议、凭证和结构；内部 helper 管时间、统计、关联、脱敏、局部资源保护及证据存储。FaultLens 应明确区分无匹配、协议/后端错误、被拒、超时、摘要/部分数据；不能复制三种后端不一致的空数据状态，也不在失败分支替 Agent 写根因。

**仍未完成：**官方 Prometheus/Loki/Tempo/Jaeger 契约及认证、OTel 关联前提、Docker/K8s 最小权限正文；完整配置合并、tenant/标签强制隔离、shell validation 与安全测试、总步骤/总时限/并发/取消传播、落盘读取与脱敏；变更/拓扑/知识等工具未深读。仅阅读一份测试，不代表测试通过或安全审计；没有部署效果、准确率或恢复验证数据。

### 5.7 此前轮次的待核记录（历史，不代表本次结论）

### 5.7.1 此前可以引用到什么程度

**本地记录：**既有 `aiops-opensource.md` 第 50—55 行记载，HolmesGPT 以多源工具进行调查，涉及 Prometheus、Loki、Tempo、Docker、Kubernetes、数据库及部署信息，并提醒默认只读表述不应覆盖可选 remediation/Operator 模式。该文件也明确其上一轮只核查元数据、README、许可和清单，未运行项目。因此它只能支持“值得继续核查的实现方向”，不能证明某个具体工具的实际参数、调用链和安全策略。

复查入口：[HolmesGPT 仓库](https://github.com/HolmesGPT/holmesgpt)、[README](https://github.com/HolmesGPT/holmesgpt/blob/master/README.md)、[官方文档](https://holmesgpt.dev/)。上述链接本轮均未成功在线核查；默认分支和文档路径也须重新确认。

**本轮源码状态：未核查。**`gh` 文件树请求即被拒绝，没有可引用的固定 commit、工具定义、Python 实现或测试。本稿不编造函数名、参数 schema、默认工具启用表、RBAC 或输出预算算法，不将源码候选当作已存在接口。

### 5.7.2 此前恢复权限后的核查计划

| 要回答的问题                          | 必须取得的证据                                   | 对 FaultLens 的价值                       |
| ------------------------------- | ----------------------------------------- | ------------------------------------- |
| 模型实际看见哪些工具？                     | 工具注册与工具定义、description、参数 schema、默认启用/禁用条件 | 学习如何让模型正确选工具；不是照抄全部工具数量               |
| Prometheus/Loki/Tempo 调用实际怎样构造？ | 至少各一项工具定义及其执行实现，URL/参数、认证、时间/数量限制、错误处理    | 区分模型选择的参数和执行端强制限制                     |
| K8s/Docker 是 API、命令封装还是两者？      | 调用链、命令/参数拼装、allowlist 与权限配置               | 不把内部命令封装误判为无任意 shell 风险；不照搬不符合当前边界的能力 |
| 查询失败/无数据如何返回？                   | 异常分支、空结果处理及对应测试                           | 防止将“无法取证”写成“系统正常”或合成根因                |
| 大输出与预算怎样控制？                     | 截断/分页/文件引用/上下文处理实现及边界测试                   | 区分限制后端成本、传输量和模型 token 三种不同预算          |
| 有没有可写工具或特殊模式？                   | 启用配置、remediation/Operator 工具与权限说明         | 按实际启用集审查，不能仅依赖“默认只读”的宣传               |
| 调查循环何时停止？                       | 工具调用循环、次数/时间约束、取消、报告引用路径                  | 学习受控取证，不照搬自动处置或特定编排架构                 |

核查时应通过只读 `gh` 固定提交，再读工具声明、执行实现与测试三个层次；只看到文档不能标为源码确认。由于权限未恢复，本节不声称已经完成“成熟实现实际工具策略”的验证。

Nightingale 和 Keep 的历史定位可见既有报告，但本轮没有新增可访问的一手证据，不追加功能清单。它们的告警编排、工作流或可写操作也不属于当前最小闭环的必要前提。

## 6. 工具安全、证据与失败语义

以下均为**建议**，不是开源实现已验证行为。

### 6.1 只读操作仍有风险

- **权限风险：**凭证仅存服务端，不交给模型；按数据源和租户授权，用户输入不能切换到未授权数据源/namespace/租户。只开放必要字段，不能读取后再仅靠提示词要求模型忽略秘密。
- **成本风险：**一次宽 PromQL/LogQL 或 trace 搜索就可能很重。程序限制单次请求超时、工具并发和返回量，按工具核查参数与后端能力；不设统一查询时间跨度上限，不承诺限制不可计量的扫描开销。模型每次输入有界，能取消则传递取消。结果缓存必须含授权范围，不能跨租户复用。
- **主动探测：**不开放任意 URL 或模型提供的请求体/认证头。预登记对象、允许协议/方法/路径、DNS/IP/端口和重定向规则；GET/HEAD 也可能触发业务写入或费用，需逐端点授权。限制响应大小、频率和时间，不做默认负载压测。
- **内容风险：**日志和文档都是不可信内容，可含提示注入。它们只能作为数据，不能改变系统权限或诱导调用其他目标；脱敏后仍须控制外部模型的数据出境范围。
- **状态风险：**当前状态与事件历史区分，查询时刻与事件时刻区分；无数据、没权限、超时、过期、采样缺失与“查到零异常”不得混为一谈。

### 6.2 证据最小内容

建议每项证据至少记录：证据 ID、调查任务、来源/数据源、授权目标、实际查询或受控参数、事件时间范围、查询时间、原始引用、结构化摘要、单位/精度、样本和截断信息、错误/警告、处理算法及参数。敏感查询参数需脱敏，原始记录的访问也应受权限约束。

报告应分别列出：观察事实、候选原因、支持/反对证据、未排除解释、建议及其风险、数据缺口。知识条目属于知识来源，不冒充现场观测。Agent 引用的证据 ID 必须存在且可访问；引用存在也不自动证明推理成立。

### 6.3 局部资源保护与失败处理

- 执行端强制实施单次模型／工具超时、单次查询返回量、有界模型输入与 Worker／工具并发；不设通用总时长、总请求数、费用、累计数据上限或收尾预留，不建 token／费用预算、额度账本或恢复额度对账。实际 token 用量可选观察，未知不阻断；长期循环风险与取消能力按 ADR 0001 说明。
- 主动探测沿用全部既定专项合同，包括每目标／每调查次数、频率、并发、响应／读取量及单次超时，重试、恢复或重新申请同一授权不得重置；不读取或保存 HTTP 正文。
- 获取有界且明确标记未获取部分；已取得且允许留存的数据经敏感处理后完整保存，不为节省存储再次截断，不增加每调查存储预算；模型按需有界读取，存储失败必须可见。
- 每次请求前检查当前连接授权，恢复不复用旧放行；凭证由程序按范围保管注入。数据源—模型服务组合须经部署者明确批准，敏感内容在入模或持久化前处理，不能接受漏检时源端脱敏或禁止外发。外部内容始终是不可信材料，不能改变授权和程序检查；完整合同见 ADR 0001。
- 查询失败应返回明确失败，必要时做有限且可见的错误重试，有限重试／恢复次数不同于总请求配额；工具拒绝可由 Agent 在原权限内调整策略、利用已有证据或提问。无法继续且未交付完整报告则 `failed`，保留已有内容和原因。
- Agent 未产出必要报告或引用非法证据时，任务失败或附具体错误有限重试；**禁止用确定性代码拼接根因、建议或恢复结论作为 fallback。**
- “调查完成但原因不确定”与“Agent 产物缺失导致失败”是不同状态，前者须由预期 Agent 路径交付完整报告，不由异常分支自动补写。
- 未来测试至少包含：mock 模型断言预期工具调用；必要产物缺失直接失败；越权参数被拒绝；无数据/超时/截断不被当成正常；局部／专项限制与取消生效。本文未编写或执行这些测试。

## 7. FaultLens 可选的最小通用工具集

### 7.1 不变边界

**本地记录与本次用户要求：**Python + TypeScript；API 与调查 Worker 在同工程中分进程；前端手动启动 → 自动受控取证 → 展示证据、候选原因和建议 → 人在平台外处置 → 恢复验证。不提供任意 shell、不执行处置、不管理采集器、不要求业务专用查询接口。本文不决定具体框架、队列、数据库、Agent 框架或插件体系。

### 7.2 工具候选，而非最终接口签名

| 候选入口 | 必要语义 | 首批建议 |
| --- | --- | --- |
| `describe_target` | 从已登记数据源解析授权目标、可用信号、身份映射和可查时间范围；不全网扫描 | 纳入，用来避免猜目标和查询不存在的数据 |
| `query_metrics` | 有界指标发现/查询，返回原始时序与有限统计、警告及引用 | 如有 Prometheus 则纳入；具体发现与查询是否拆入口待实现时决定 |
| `search_logs` | 有界流与内容检索、排序、条数和来源引用 | 如有 Loki 则纳入；不同时建设第二套自有日志存储 |
| `get_runtime_state` | 单一运行环境的状态、有限事件和必要配置摘要 | Compose 环境优先评估 Docker 接入的权限可控性；不同时强行支持 K8s |
| `search_traces` / `get_trace` | 少量摘要搜索与按 ID 详情 | 已有埋点和 Jaeger/Tempo 时很有价值；是否首批加入待选观测组合 |
| `get_changes` | 读取已有部署/版本/事件来源，保留来源与历史范围 | 有可信来源再加入；没有就标记缺失，不用日志关键词伪造变更历史 |
| `probe_registered_target` | 仅预授权的轻量网络/HTTP 探测 | 默认不作为必须项，需用户先决定授权范围 |
| `search_knowledge` | 查询有版本、有出处的有限手册 | 有语料及评测需求再加入，不为 RAG 标签先建知识平台 |

工具名仅用于表达语义，不规定代码入口数量。拓扑可先从已有 trace 和资源归属按需返回；比较、时间对齐、过滤、关联、证据记录与局部资源保护先用工程内部 helper，不因能力地图较长就全部做成 Agent 工具。

### 7.3 可比较的首批观测组合

| 组合 | 通用能力与缺口 | 决策依据 |
| --- | --- | --- |
| A：Prometheus + Loki + Docker 状态 | 覆盖资源/服务趋势、错误上下文、容器退出等多类现象；调用路径与单请求因果证据较弱 | 适合已有 Compose 观测；Docker 最小权限接入若不可接受，不能为完整清单牺牲安全 |
| B：A + Jaeger 或 Tempo | 增强慢请求、跨服务错误及日志关联，但不保证所有请求都有完整 trace | 既有 trace 数据及身份关联质量高时优先评估；不是默认把两个 trace 后端都接入 |
| C：Prometheus + Loki + K8s 状态，可选 trace | 适用于已有 K8s 的环境；资源身份、RBAC 与事件适配不同 | 只有目标环境确实使用 K8s 时选，不作为 Compose 的升级前提 |

**建议：**优先确认实际已有的数据，再在 A/B 中选择演示环境；若 trace 已存在且接入成本可控，B 的跨服务调查证据更丰富。此判断是能力推导，未经部署或效果验证，不是已冻结的首期组件清单。

### 7.4 通用工具不是故障全覆盖

- CPU、内存、I/O、重启、请求错误、延迟和部署相关异常可共享工具，但每类任务需要不同证据和验证判据；不能用一个案例的成功推断所有故障有效。
- 数据库锁等待/阻塞链、连接池内部状态、JVM 线程死锁、消息积压明细等可能不在现有遥测中。通用工具最多把方向缩小到某依赖，不能凭推测确认具体机制。
- 当评测中某机制反复成为证据缺口、已有指标/日志/trace 无法回答、用户有明确授权且专用只读接口可控时，再增加最小专用工具。例如数据库活动会话/锁关系查询须限定视图和字段、语句权限、单次超时和返回行数，避免执行任意 SQL；具体权限依数据库而异。
- 专用工具补充的是观测事实，不是确定性“看到锁就自动写根因”；Agent 仍需判断受影响请求、时间一致性与其他解释。

## 8. 恢复验证与研究验证计划

以下为**建议，尚未执行**。

恢复验证复用同一批有界查询工具，不意味着需要自动修复工具。人在平台外记录处置和时间后，按约定目标、观察窗口及指标/测试判据重查；负载是否可比、持续多久、是否允许主动探测必须明确。Agent 可解释结果，但不能以“执行了处置”或自然语言声明代替外部观测。

区分两种判断：程序计算“指标是否满足事先约定的判据”是允许的；在 Agent 产物缺失时由程序生成原因和恢复结论是不允许的。证据不够就报告无法验证，不能默认恢复。

后续评估应跨多个故障类别与正常对照，记录目标定位、证据获取、错误结论、合理不确定、工具开销、权限越界与恢复判据结果；实验真值与调查过程隔离。对工具查询正确性的测试和对 Agent 结论质量的评测分别报告。本文未选定故障集合，也没有给出虚构指标。

## 9. 待用户决定的问题

1. 首期目标是否继续采用既定 Compose 应用与依赖？实际已有哪些 Prometheus/Loki/trace 数据、保留期、字段和权限？
2. 首批选择 A 还是 B，或有既有 K8s 环境才选 C？trace 后端是否已有，Jaeger/Tempo 选哪一个？
3. Docker 数据接入能否建立真正受限的读取边界？若不能，是否接受首批缺少该证据，并在工具列表/报告中明确显示？
4. Agent 能否提交受限 PromQL/LogQL，还是初期仅允许有限查询形态？哪些目标范围、查询代价和数据外传边界可接受？
5. 是否允许主动探测？若允许，哪些端点、方法、频率与网络范围已明确授权，而不只是笼统“HTTP 只读”？
6. 变更证据来自哪里？没有部署/审计记录时，是接受缺口还是先接一个已有来源？不要求业务新增专用接口。
7. 如何定义各类恢复判据、持续时间及负载可比性？人工记录处置时间后由谁启动验证？
8. 单次超时、返回量、模型输入及并发的具体限值、证据保留与敏感信息政策如何落实？通用调查预算已由 issue #8 撤回，不在本稿擅自选数值。
9. 是否有必要加入知识检索及数据库等专用工具？应由数据缺口与跨场景评测决定，而非名词清单决定。
10. 官方文档访问恢复后，继续补齐第 4 节接口与权限契约；HolmesGPT 剩余核查见第 5.6 节。固定源码引用只证明已读路径，不代表整体安全性或运行效果。

## 10. 一手来源索引与核查程度

**本次已访问：**第 5 节逐项列出 HolmesGPT 固定提交源码与测试文件，均由只读 gh 取得正文。以下后端/项目官网链接仍是**官方复查入口，未成功读取正文**，不是全部已访问来源清单。GitHub 仍仅使用获准的只读 gh 查询。

- Prometheus：[查询 API](https://prometheus.io/docs/prometheus/latest/querying/api/)、[安全](https://prometheus.io/docs/operating/security/)
- Loki：[HTTP API](https://grafana.com/docs/loki/latest/reference/loki-http-api/)、[LogQL](https://grafana.com/docs/loki/latest/query/)、[认证](https://grafana.com/docs/loki/latest/operations/authentication/)
- Tempo：[API](https://grafana.com/docs/tempo/latest/api_docs/)、[TraceQL](https://grafana.com/docs/tempo/latest/traceql/)
- Jaeger：[API 说明](https://www.jaegertracing.io/docs/latest/apis/)
- OpenTelemetry：[Collector](https://opentelemetry.io/docs/collector/)、[信号](https://opentelemetry.io/docs/concepts/signals/)、[上下文传播](https://opentelemetry.io/docs/concepts/context-propagation/)
- Docker：[Engine API](https://docs.docker.com/reference/api/engine/)、[安全](https://docs.docker.com/engine/security/)
- Kubernetes：[API 使用](https://kubernetes.io/docs/reference/using-api/)、[API 参考](https://kubernetes.io/docs/reference/kubernetes-api/)、[RBAC 安全实践](https://kubernetes.io/docs/concepts/security/rbac-good-practices/)
- HolmesGPT：[官方文档](https://holmesgpt.dev/)、[源码仓库](https://github.com/HolmesGPT/holmesgpt)

最终状态：本次只编辑本篇指定原目录文档；完成第 5 节部分 HolmesGPT 固定提交源码阅读。官方文档因 WebFetch 安全检查失败仍未核实；无 subagent 创建工具，未创建子代理。未安装、运行项目、执行测试或提交；未验证实际效果，剩余缺口不作虚构补全。
