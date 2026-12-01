# AIOps 开源项目核查

> 归档说明：本文件保留2026-12-01的来源核查结果。此前按Java求职背景提出的语言建议不是FaultLens技术栈决定；最新项目范围和待定项以[FaultLens调研报告](FaultLens调研报告.md)为准。未部署或复现相关系统。

核查日期：2026-12-01。目的：帮助 Java 后端求职者判断可借鉴的能力、适合自己实现的边界，以及现成系统已覆盖的功能。本报告不推断就业人数、录用率或薪资。

## 结论

1. 该方向有持续维护的成熟项目，但它们分属可观测性基础设施、告警运营、故障调查 Agent 和交互评测环境，不能统一当作同类 AIOps 产品。
2. 仅增加“日志查询 + Agent + MCP”已经不能作为明显差异点：Nightingale 当前 README 已提供内置多步 Agent、Skills、MCP、A2A；HertzBeat 也已有 AI/MCP；HolmesGPT 的核心就是多数据源调查循环。
3. 对 Java 后端最直接的源码参考是 HertzBeat 和 SkyWalking。Keep、HolmesGPT、AIOpsLab 主要是 Python，Nightingale 主要是 Go。可以用协议集成，但不能把调用现成组件写成本人实现了底层系统。
4. 个人项目适合接入成熟采集/存储组件，自己负责告警事件、调查任务生命周期、证据管理、工具执行约束、恢复和评测。不要同时重写采集器、时序数据库、检索引擎和通用 Agent 框架。

## 项目对照

| 项目 | 实际边界与功能 | 语言、前后端 | 截至核查日的维护证据 | 许可证 |
| --- | --- | --- | --- | --- |
| [Apache HertzBeat](https://github.com/apache/hertzbeat) | 实时可观测性；指标与日志采集、统一告警、通知、AI交互及MCP；支持OTLP日志、可配置协议采集和collector集群。 | Java后端；当前`web-app/package.json`是React/TypeScript/Vite。README部分仍写Next.js，与清单不一致，应以选定版本源码为准。 | GitHub API返回release [v1.9.1](https://github.com/apache/hertzbeat/releases/tag/v1.9.1)，2026-11-17；默认分支最后提交2026-11-25，`0589877`。 | Apache-2.0 |
| [Apache SkyWalking](https://github.com/apache/skywalking) | APM、分布式追踪、服务拓扑、指标/日志流水线、告警；README中AI主要包括模式识别、动态基线、异常检测，不能自动等同于完整调查Agent。 | Java OAP后端；独立[Booster UI](https://github.com/apache/skywalking-booster-ui)清单为Vue3/TypeScript/Vite。README另链接Horizon UI，需固定版本和UI选择。 | API返回release [v11.1.0](https://github.com/apache/skywalking/releases/tag/v11.1.0)，2026-11-06；repo `pushed_at`为2026-11-27。未取得默认分支最后commit，不能把push日期称为最后源码提交。 | Apache-2.0 |
| [Nightingale / 夜莺](https://github.com/ccfos/nightingale) | 面向现有Prometheus、Loki、Elasticsearch、ClickHouse、SQL等数据源的统一规则、事件、通知；内置多步AI调查、Skills、MCP及A2A。自动响应可接ibex预定义脚本。 | Go/Gin后端；独立[n9e/fe](https://github.com/n9e/fe)为React/TypeScript/Vite。不是Java项目。 | release [v9.4.0](https://github.com/ccfos/nightingale/releases/tag/v9.4.0)，2026-11-27；API默认分支最后提交2026-11-30，`18e0d47`；push为2026-12-01。 | Apache-2.0 |
| [Keep](https://github.com/keephq/keep) | 告警统一入口、去重、关联、富化、双向集成、YAML工作流、事件和仪表盘。声明式工作流与自主调查循环需要区分。 | Python/FastAPI后端；`keep-ui/package.json`为Next.js/React/TypeScript。 | release [v0.55.0](https://github.com/keephq/keep/releases/tag/v0.55.0)，2026-11-03；repo push为2026-11-27。最后默认分支commit未取得。 | 根LICENSE为分目录许可：`ee/`遵循`ee/LICENSE`，其余MIT。不能笼统称全仓MIT。 |
| [HolmesGPT](https://github.com/HolmesGPT/holmesgpt) | SRE故障调查Agent，通过agentic loop查询日志、指标、追踪、变更和基础设施状态；多toolsets、输出预算、上下文处理。CLI/API及外部Robusta集成不等同于独立完整前后端产品。 | Python；`pyproject.toml`含FastAPI、LLM、MCP、Kubernetes等依赖。未核实独立全功能Web前端。 | 原`robusta-dev/holmesgpt`经GitHub API重定向到`HolmesGPT/holmesgpt`；repo push为2026-12-01；release/last commit因API限流未取得。 | Apache-2.0 |
| [蓝鲸监控 bk-monitor](https://github.com/TencentBlueKing/bk-monitor) | 蓝鲸PaaS生态的采集、告警和监控闭环；包含Web服务、告警后台、资源层和适配层。README的Features仍为TODO，不能仅由营销定位断言具体Agent功能。 | API识别主语言Python；`bkmonitor/webpack/package.json`包含Vue2/Vue3相关构建。依赖蓝鲸生态，非一个可轻量复刻的单服务示例。 | API默认分支最后提交2026-12-01，`26208b5`；latest-release API为404，不以README旧徽标当最新版本。README提醒master可能不稳定。 | `LICENSE.txt`明确MIT；GitHub自动识别为Other，因此采用原文而非自动标签。 |
| [Microsoft AIOpsLab](https://github.com/microsoft/AIOpsLab) | 部署微服务环境、生成工作负载、注入故障、导出遥测并评测交互Agent；属于实验/评测框架，不是现成企业运维管理UI。 | Python，支持kind/Kubernetes、Helm等；自定义Agent需适配其交互接口。 | repo push为2026-11-14；API默认分支最后commit为2026-10-20，`576c3f0`；latest-release为404。 | API识别MIT；本轮未下载到许可文件正文，正式复用需在固定版本核实。 |

所有上表日期均为本轮官方GitHub接口返回值，未出现晚于2026-12-01的维护日期。release、默认分支commit和仓库push各自含义不同。API发生403 rate limit，本报告明确保留缺项；没有用star数补足维护证据。日期仅证明可见活动，不证明版本稳定、功能可用或采用规模。

## 对个人项目有用的借鉴点

### HertzBeat：Java告警与采集工程

- 借鉴监控模板、collector管理、告警分组/抑制/静默、通知路由、OTLP接入和模块边界。
- 当前源码构建门槛在README中写Java 25、Node 22、pnpm10；这不等同于稳定release的要求，不能把master依赖直接当项目必须使用的版本。
- 不建议复制完整监控系统。可以接它或Prometheus等成熟组件的API，自己实现事件与调查编排，也可以选择一个明确模块做独立扩展。
- 前端清单与README框架名称有差异，说明必须固定commit/tag审查，而不是只看介绍。

### SkyWalking：Java服务证据与拓扑

- 可作为被观察的Java应用的追踪/指标/日志来源，学习服务、实例、端点、trace、日志关联。
- 区分“安装Java探针、调用查询API”和“自己实现探针/存储/分析引擎”。简历应准确描述个人完成的层。
- README中的大规模处理能力是项目方声明，本轮未运行验证，不可当作个人项目成果。

### Nightingale与Keep：告警生命周期

- 借鉴规则评估、事件变换、去重、标签、富化、通知追踪、集成和工作流。
- Nightingale已支持Web UI中的多步Agent，包含读数据和提出配置修改的工具。项目差异化必须落到自己的具体能力和实验，例如故障恢复、持久化任务、证据约束、不同策略的评测。
- Keep的YAML workflow适合可确定流程；不能仅因串接多个步骤就称为Agent决策。
- 许可证应按目录和实际复用文件核实；本轮仅报告根文件的明确规定。

### HolmesGPT：Agent调查，而非日志聊天

- 借鉴工具描述、数据源适配、输出裁剪、按需查询和证据驱动调查。
- 工具可以查询Prometheus、Loki、Grafana Tempo、数据库、Docker、Kubernetes、部署信息等，说明Agent的自然场景是多源取证。
- README宣称默认只读/RBAC，同时也列出了可选remediation工具集及Operator模式；不能因此概括为“所有模式永远只读”或直接相信“生产安全”。个人实验需要明确实际启用的工具、权限和动作范围。
- 其Makefile区分`test-without-llm`与`test-llm-ask-holmes`，可借鉴确定性单元测试与模型评测分离。本轮没有执行测试，也没有核实覆盖率或效果。

### AIOpsLab：实验基础设施

- 借鉴故障、负载、环境、Agent动作和结果评判分离的设计。
- 适合研究“Agent能否在动态环境里完成检测、定位、分析或处置任务”，不同任务应使用各自成功条件。
- Kubernetes、故障注入和模型交互成本是实际门槛；不是下载CSV即可完成端到端评测。

## 对 Java 后端简历的影响

- Java并不排斥AIOps，HertzBeat与SkyWalking提供直接例子；但不能由这些项目推断所有AIOps岗位都以Java为主。
- 若个人后端用Spring Boot、前端自建，同时将成熟可观测性系统作为外部数据源，可集中体现：任务持久化、消息可靠性、事件幂等、限流与背压、并行工具执行、取消恢复、权限审计和结果查询。
- 业务价值必须通过故障任务、基线和测量体现。简单搭建Grafana/Prometheus再把日志交给模型总结，难以证明以上能力。
- 如果目标是贡献成熟开源，应先找到具体issue和测试入口；如果目标是独立项目，应明确哪些基础设施直接复用，哪些核心代码由本人实现。

## 原始证据与复查链接

元数据均来自`https://api.github.com/repos/{owner}/{repo}`、`/releases/latest`、`/commits?per_page=1`。本次整理保留了来源链接与已取得的元数据摘要。原始JSON快照未纳入此目录；上述信息是资料核查结果，不是运行结果。

- [HertzBeat README](https://github.com/apache/hertzbeat/blob/master/README.md)、[前端清单](https://github.com/apache/hertzbeat/blob/master/web-app/package.json)、[许可证](https://github.com/apache/hertzbeat/blob/master/LICENSE)
- [SkyWalking README](https://github.com/apache/skywalking/blob/master/README.md)、[Maven清单](https://github.com/apache/skywalking/blob/master/pom.xml)、[Booster UI清单](https://github.com/apache/skywalking-booster-ui/blob/master/package.json)
- [Nightingale README](https://github.com/ccfos/nightingale/blob/main/README.md)、[Go清单](https://github.com/ccfos/nightingale/blob/main/go.mod)、[UI清单](https://github.com/n9e/fe/blob/main/package.json)
- [Keep README](https://github.com/keephq/keep/blob/main/README.md)、[后端清单](https://github.com/keephq/keep/blob/main/pyproject.toml)、[前端清单](https://github.com/keephq/keep/blob/main/keep-ui/package.json)、[许可证](https://github.com/keephq/keep/blob/main/LICENSE)
- [HolmesGPT README](https://github.com/HolmesGPT/holmesgpt/blob/master/README.md)、[Python清单](https://github.com/HolmesGPT/holmesgpt/blob/master/pyproject.toml)、[Makefile测试入口](https://github.com/HolmesGPT/holmesgpt/blob/master/Makefile)
- [蓝鲸监控 README](https://github.com/TencentBlueKing/bk-monitor/blob/master/README.md)、[代码架构](https://github.com/TencentBlueKing/bk-monitor/blob/master/docs/overview/code_framework.md)、[前端清单](https://github.com/TencentBlueKing/bk-monitor/blob/master/bkmonitor/webpack/package.json)、[许可证](https://github.com/TencentBlueKing/bk-monitor/blob/master/LICENSE.txt)
- [AIOpsLab README](https://github.com/microsoft/AIOpsLab/blob/main/README.md)、[交互问题注册表](https://github.com/microsoft/AIOpsLab/blob/main/aiopslab/orchestrator/problems/registry.py)

本轮仅进行了元数据、README、许可证和清单核查，未安装、部署、运行或测试这些项目。
