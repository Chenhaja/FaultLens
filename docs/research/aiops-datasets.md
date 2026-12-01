# AIOps 数据与可复现实验核查

> 归档说明：本文件保留2026-12-01的来源核查结果。此前按Java求职背景提出的语言建议不是FaultLens技术栈决定；最新项目范围和待定项以[FaultLens调研报告](FaultLens调研报告.md)为准。未部署或复现相关系统。

核查日期：2026-12-01。仅读取项目原始 README、数据卡和官方文档；未下载大数据、部署环境或复现实验。本文的数量为核查时原页面自述，实际落地必须固定代码版本、数据版本和样本划分。部分 GitHub API 达到公共访问限额，未取得所有仓库提交 SHA。

## 可直接用于项目选择的结论

1. 数据不是主要障碍：异常检测、离线根因定位和动态 Agent 调查分别有可用资源。
2. 三种成果不能混写：日志正常/异常分类分数不能冒充根因定位准确率；离线根因定位不能证明实际修复服务；仿真环境通过率不能证明生产故障恢复率。
3. 最适合个人项目的组合是：RCAEval 的一个多模态子集作为固定离线评测，加 OpenTelemetry Demo 中少量可重复故障作在线实验。Loghub 可用于导入、检索和异常检测测试，但不应承担整个 Agent 根因诊断评测。
4. AIOpsLab、ITBench 更接近真实交互式评测，但 K8s、故障注入、观测组件和环境重置的成本明显更高。应先复现少量场景，而非承诺复现整个套件。

## 数据和环境对比

| 资源 | 已核实内容 | 可评测任务 | 不足与使用门槛 |
| --- | --- | --- | --- |
| Loghub HDFS_v1 | 11,175,629 行、38.7小时、原始1.47GiB；按 block ID 切为日志序列，各序列标正常/异常 | 序列异常检测；数据回放、解析、检索和吞吐 | 标签不是逐行根因，不含通用调查/修复答案；时间跨度短、系统单一 |
| Loghub BGL | 4,747,963 行、214.7天、708.76MiB；首列 `-` 为非告警，其他为告警类别 | 日志告警/异常检测；按声明的窗口规则做序列任务 | 不能直接视为现代Java微服务故障数据或完整RCA标签 |
| CloudWise GAIA | MicroSS含指标、trace、业务日志、运行/注入记录；README称初始两周连续采集6500+指标、700万日志；后续另有2021年8月数据；Companion指标有0/1标签 | 多源离线定位、指标异常检测、日志解析等，按具体子集选择 | 注入记录包含故障名称与位置，须隔离；不同月份模态并不一致；README和LICENSE冲突 |
| RCAEval | 735个故障案例，RE1/RE2/RE3三套、九子集，三个微服务系统；RE1 375例仅指标，RE2 270例多源，RE3 90例代码级故障 | 根因服务/指标排序，AC@k、Avg@k；当前还提供Agent只读工具调查及成本轨迹 | 非所有子集都有trace；RE2-TT有个别缺日志案例；固定离线数据不能验证真实修改后的恢复 |
| AIOps Challenge 2020 | 官方作者组织仓库公开Stage One；故障整理CSV含故障时间、类型、位置；业务、平台、调用链指标；Stage Two标Not Available | 离线故障发现、定位；按赛题定义评测 | 原下载指向清华云/Google Drive，本次未下载核实可用性；非商业科研/教学条款；赛事主页请求超时 |
| OpenTelemetry Astronomy Shop Demo | 可部署的多语言微服务示例，Docker/K8s入口，日志/指标/trace；feature flags可模拟失败、CPU、内存泄漏、Kafka消费积压等 | 已知故障下的检测延迟、根因定位、工具调查、恢复及恢复后负载验证 | 它是实验系统，不是现成带标签测试集；须自行保存注入真值、种子、时间与观测数据 |
| Microsoft AIOpsLab | 部署微服务、注入故障、产生负载、导出telemetry、与Agent交互并评估；内置problem suite | 动态检测、定位、诊断、缓解等，具体以问题定义为准 | Python>=3.11、Helm、K8s/kind等；Windows走WSL2或远程Linux；环境搭建和重置较复杂 |
| ITBench | IBM Research相关开放benchmark，K8s真实运行环境、场景注入、遥测、Agent调查和修复；SRE、CISO、FinOps | 交互式IT任务，根因与解决方案，依场景评分 | 本地Kind或云集群、mise/Helm/kubectl/Ansible及多种观测组件；托管服务可用性/名额未核实 |

### Loghub：原始来源与许可

- [总仓库](https://github.com/logpai/loghub)、[HDFS说明](https://github.com/logpai/loghub/tree/master/HDFS)、[BGL说明](https://github.com/logpai/loghub/tree/master/BGL)。
- 原数据下载由作者仓库链接到[Zenodo 8196385](https://zenodo.org/records/8196385)，本次仅确认链接存在，未下载。
- 仓库声明数据用于research/academic work并要求引用；不要因“可公开下载”就假定任意商业再分发。
- HDFS_v1 的原始日志来自私有云benchmark负载，标签通过规则人工标注；必须按完整block trace划分，不能把同一trace拆进训练和测试。
- BGL首列直接携带标签，作为模型输入时必须剥离。按窗口做任务时，划分应先于构造重叠窗口，避免同一日志进入训练和测试。

### GAIA：许可冲突与答案泄漏

- [作者原仓库及完整数据说明](https://github.com/CloudWise-OpenSource/GAIA-DataSet)。
- README结尾写“Apache 2.0”，但本次直接读取的[根目录LICENSE](https://github.com/CloudWise-OpenSource/GAIA-DataSet/blob/main/LICENSE)是GNU GPL v2文本。不能替作者消解冲突；复用、再分发或商业使用前需核实适用条款。
- `run`数据示例直接出现`[memory_anomalies]`、注入开始时间、持续时间及资源参数。可供评估器提取真值，不应原样作为Agent可读观测，否则相当于泄漏答案。
- 2021年8月更新说明省略部分trace；不要把最初“多模态”概述套到所有月份。

### RCAEval：当前最有用的离线评测入口

- [作者仓库](https://github.com/phamquiluan/RCAEval)、[数据卡](https://huggingface.co/datasets/phamquiluan/RCAEval)、[原始Zenodo](https://zenodo.org/records/14590730)、[Agent评测说明](https://github.com/phamquiluan/RCAEval/blob/main/docs/AGENTS.md)。代码LICENSE和HF数据卡均标MIT。
- 官方建议完整复现环境8核、16GB RAM、约50GB磁盘、Ubuntu22.04/24.04。HF版标明约3.4GB、可按单案例或子集下载；原始压缩包展开约38GB。这是全量基线环境建议，不意味着自建项目所有模块都必须采用Python。
- RE2-OB有90例，含指标、日志、trace，可作为首个限定范围。不要将同系统、同故障和服务的重复注入随机混合后再宣称跨故障泛化。
- **原目录名就带服务与故障答案**，HF `cases.parquet`也有`root_cause_service`，个别案例还有`root_cause.txt`。当前官方`rcaeval-agent export`提供匿名blind task view，并将答案放到外部answers文件；Agent只读任务目录，评估器独占答案。
- 官方已提供按需查询指标、搜索日志、trace摘要、调用图、提交排序等工具，还可通过MCP接入自己的Agent。支持AC@1/3/5、Avg@5、service/indicator粒度，以及token、成本、工具调用、wall time和调查轨迹。
- `Inspected@root`只反映曾查询根因服务相关证据，不等于推理正确性或根因证据完整性。
- 该模式可以测试工具选择和离线调查，但被调查系统不会因Agent动作而变化；不可称为端到端自动修复benchmark。
- 当前仓库也记录某些旧基线实现/输入选择导致结果修正；必须固定版本并在同一版本、同一输入和同一预算下比较，不能直接拿旧论文数字当运行结果。

### AIOps Challenge

- [NetManAIOps作者组织](https://github.com/NetManAIOps)、[2020公开数据仓库](https://github.com/NetManAIOps/AIOps-Challenge-2020-Data)、[2018 KPI入口](https://github.com/NetManAIOps/KPI-Anomaly-Detection)。
- 2020 README提供数据结构、下载地址和非商业用途条款，足以确认资源存在；不据此承诺所有旧下载地址当前都有效。aiops.cn与competition.aiops-challenge.com本次请求超时，未核实最新赛事/报名/数据状态。

### OpenTelemetry Demo：在线实验的实用起点

- [原始仓库](https://github.com/open-telemetry/opentelemetry-demo)、[官方故障开关列表](https://opentelemetry.io/docs/demo/feature-flags/)、[要求](https://opentelemetry.io/docs/demo/requirements/)。项目Apache2。
- 已核实开关包括：`adFailure`、`adHighCpu`、`emailMemoryLeak`、`paymentFailure`、`paymentUnreachable`、`kafkaQueueProblems`、`kafkaConsumerDead`、`productCatalogLockContention`等；同时可调合成流量并发虚拟用户数。实际选择需固定demo版本，某些开关属于后续新增。
- 注入开关能提供已知原因，但不能向Agent暴露开关名称、状态和实验说明。独立评估器记录真值，Agent只通过正常观测工具查证。
- 不需要自己重写Prometheus、OpenTelemetry Collector或Jaeger；个人贡献应在事件管理、可靠任务执行、工具适配、调查编排、证据呈现和实验评测中清楚划界。

### 动态Agent benchmark

- [AIOpsLab README](https://github.com/microsoft/AIOpsLab)、[kind/WSL说明](https://github.com/microsoft/AIOpsLab/tree/main/kind)、[MIT许可证](https://github.com/microsoft/AIOpsLab/blob/main/LICENSE.txt)。它提供真实部署、工作负载、故障注入和Agent环境接口；不是仅有日志文件。
- [ITBench](https://github.com/itbench-hub/ITBench)、[场景运行文档](https://github.com/itbench-hub/ITBench/blob/main/documentation/getting-started/scenarios.md)、[Apache2许可证](https://github.com/itbench-hub/ITBench/blob/main/LICENSE)。可部署、注入、移除故障，观测Prometheus、Jaeger、ClickHouse等；本次未验证实际运行和托管环境申请。
- 搜索还找到[MrDunky14/SREBench](https://github.com/MrDunky14/SREBench)。README称12种场景，采用进程内随机状态机仿真，MIT。它是小型社区项目，不等同于Microsoft/IBM平台；本次没有检查实现或独立复现其自报吞吐/通过率，因此不推荐用这些自报数字为个人项目背书。可作轻量工具交互练习，不可冒充真实容器故障实验。

## 建议的评测合同

以下为基于核查结果的工程建议，不是已有成绩。

1. **离线RCA**：固定一个RE2子集，划分开发/验证/最终测试；按故障案例分组，声明是同分布定位还是跨服务/故障泛化；匿名任务名，隔离真值、目录元数据及网页。
2. **比较基线**：同预算比较规则或BARO、固定调查流程、工具调用Agent；固定模型、prompt、token与工具上限。不要只比较不同模型/预算后归因于Agent设计。
3. **报告结果**：根因AC@1/3及服务/指标粒度、无答案率、证据引用可核对率、耗时、token成本和工具调用。检测P/R/F1另表，不混成一个“准确率”。
4. **在线故障**：先选3—5类可控故障，每类多次重复且保留正常对照；记录注入、告警、调查、定位、恢复时间；恢复必须以外部SLI/测试请求验证，不能由Agent一句“已修复”判成功。
5. **并发工程**：日志回放测试吞吐/丢失/重复/积压/查询P95；调查任务测试同时运行、取消、超时与进程重启恢复。数据集规模、回放吞吐和真实业务并发必须分别表述。
6. **防泄漏**：BGL标签列、HDFS序列标签、RCAEval目录名/答案文件、GAIA注入日志、故障开关配置均不得进入待测Agent上下文。归一化参数和异常阈值只从开发数据估计，重叠窗口不能跨分割边界。
7. **诚实边界**：公开benchmark结果只证明在该数据和任务设置上的表现，不自动证明生产泛化或岗位录用优势。
