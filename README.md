# FaultLens

**AI Incident Investigation Platform · 智能故障调查平台**

FaultLens 是正在调研与定义中的故障调查项目：从故障描述或告警出发，通过工具查询主机、容器和应用数据，组织证据，辅助排查并输出可追溯的判断和建议。

当前目录包含调研文档、架构决议与局部原型，没有完整应用实现或已复现的诊断评测成绩。已确定采用 Python 后端与 TypeScript 前端，API 与单调查 Worker 分进程，调查执行选择 LangGraph＋Procrastinate＋PostgreSQL，工具执行采用原生独立持久化 task。SQLite 下指定进程退出窗口的单工具结果复用已作原型验证；PostgreSQL 四组局部探针已完成两轮，各 61 条断言通过，完整产品恢复交接仍未验收。首期观察 Docker Compose 中的一组应用与依赖，通过已有观测系统查询，不直接接入 Docker API；最小业务验收环境选用 CNB 中的 QuickPizza 单体栈，覆盖正常、延迟升高、错误率升高和证据不足；FaultLens 自身已选定 FastAPI＋Uvicorn、Procrastinate 原生 Worker、React＋TypeScript＋Vite 及 psycopg 3，统一共享业务规则与受控工具执行；最小运行结构为 API／单个 Worker 两进程、一套 PostgreSQL 和前端静态文件，具体部署平台尚未指定，均不代表应用已实现。长期目标是贯通日常运行观测、故障告警、原因调查、处置建议及恢复验证，并通过前端清晰展示调查过程；首期不实现自动处置。英文名沿用讨论中的工作名称，未做商标或名称唯一性核查。

## 文档入口

- [FaultLens 项目调研与讨论总结](docs/research/FaultLens调研报告.md)：项目动机、业务流程、技术边界、招聘、开源、评测及下一步验证。
- [招聘核查](docs/research/aiops-jobs.md)：四个雇主官方岗位样本及资格限制。
- [开源项目核查](docs/research/aiops-opensource.md)：成熟项目、维护证据、技术栈与复用边界。
- [数据与评测核查](docs/research/aiops-datasets.md)：数据标签、离线与在线实验、防泄漏及指标。
- [语言选择建议](docs/research/语言选择建议.md)：保留选型前对 Java、Python 及混合方案的条件与取舍；当前已选择 Python 后端与 TypeScript 前端。
- [持久化执行架构](docs/adr/0002-durable-investigation-execution.md)：首期队列、独立 task、结果保存与中断恢复协议。
- [调查补充与交接](docs/adr/0004-investigation-supplement-boundary.md)：补充、等待、正式完成及取消的业务合同。
- [应用框架与模块职责](docs/adr/0005-application-frameworks-and-module-seams.md)：共享业务规则、普通会话恢复／取消、模型接入、数据访问、SSE 接续及最小运行和访问范围，已决定但未实现。
- [上下文与报告校验](docs/adr/0006-investigation-context-and-report-validation.md)：普通会话／调查的自动压缩与摘要归属、工具材料引用和报告机械校验／一次修正合同。
- [恢复能力核查](docs/research/langgraph-procrastinate-recovery-contract.md)：组件事实、适用条件与局部原型入口，不代表整体可靠性已通过。
- [术语表](GLOSSARY.md)：本项目讨论使用的业务术语，不代表已确定的数据表或实现架构。
- [最终验收决议](https://github.com/Chenhaja/FaultLens/issues/10#issuecomment-7406784467)：区分开工前可行性与实现后产品验收；模拟模型测程序路径，真实模型逐例评审并隔离真值，关键捏造、越权或伪成功不通过。五组产品交互可靠性及安全硬门槛仍须验证，不以局部探针替代。

[API／Worker 框架与核心模块边界](https://github.com/Chenhaja/FaultLens/issues/15#issuecomment-7411070272)、[上下文与报告校验修正](https://github.com/Chenhaja/FaultLens/issues/16#issuecomment-7413745691)及[普通会话执行与模型接入的设计收口](https://github.com/Chenhaja/FaultLens/issues/17#issuecomment-7429980702)均已确认，本轮未再发现必须开工前决定的重大产品／架构选择。普通会话支持可靠续接或明确失败、串行原消息重试、取消与自动压缩；模型采用 OpenAI-compatible Chat Completions，计划验证 DeepSeek 官方接口，服务端配置思考模式，普通会话／调查／压缩共用一套配置。这些均不代表已实现或已验证兼容性。具体局部限值与保留期限允许实施中校准，对应功能验收前必须落实；不重新引入通用调查总预算或把 RAG 设为开工前提。

## 本地 Python 环境

使用可复用的 Conda 环境 `faultlens`（Python 3.12）。执行探针时必须禁用用户级包目录，避免环境外的依赖覆盖已固定版本：

```bash
conda activate faultlens
python -s -m pip check
```

后续 Python 子进程同样使用 `-s` 或设置 `PYTHONNOUSERSITE=1`。数据库凭证通过进程环境或本机 PostgreSQL 密码文件传递，不写入源码、依赖文件或实验产物。SQLite 历史原型的独立环境保持不变。

PostgreSQL 四组局部探针入口为 `prototype/postgres_feasibility_probe.py`，版本约束为 `prototype/requirements-postgres-probe.txt`。当前探针要求临时环境中提供 `PGPASSWORD`；设置后运行 `python -s prototype/postgres_feasibility_probe.py`。它只面向已授权的本地 `faultlens_feasibility` 数据库，每次新增并保留独立 schema。两轮结果与未覆盖范围见[恢复能力核查 §8](docs/research/langgraph-procrastinate-recovery-contract.md#8-postgresql-四组可行性实验实测2026-12-04)，不要将局部通过等同于产品验收。

## CNB QuickPizza 演示环境

配置包位于 [`deploy/quickpizza-cnb/`](deploy/quickpizza-cnb/)，用于在**独立 CNB 仓库**运行现成的被观察业务，并可选在同一 Compose 网络中部署 FaultLens。QuickPizza 单体栈包含 8 个默认服务；FaultLens 用单独的 `bash start-faultlens.sh` 显式启动，不会随基础 `bash start.sh` 自动启用。QuickPizza 源码固定到 `grafana/quickpizza` 的提交 `68840258987c81f494f0d8f32d71d5b493eb826f`；镜像使用该提交的标签，尚未锁定摘要。

### 准备与启动

1. 新建**私有、专用** CNB 仓库（名称例如 `faultlens-demo-env`）。将 `deploy/quickpizza-cnb/` 内的全部文件复制到新仓库**根目录**，包含 `.cnb.yml` 和 `.gitignore`；不要保留外层目录，也不要把它合并为 FaultLens 根目录的开发入口。复制本节说明供后续操作参考。
2. 在 CNB 个人变量中设置两项秘密，不填进 YAML 或提交到仓库：
   - `GRAFANA_ADMIN_PASSWORD`：独立的高强度 Grafana 管理员密码。
   - `QUICKPIZZA_DB_PASSWORD`：至少 32 位的随机十六进制字符串。可在可信终端运行 `openssl rand -hex 24` 生成，然后存入个人变量；不要分享终端输出或复用已有 PostgreSQL 密码。
3. 从新仓库启动“云原生开发”。配置申请 4 核，对应文档中的 8 GB 内存；这只是试运行起点，实际额度与整栈占用待确认。默认开发镜像需提供 Git、Bash、Docker CLI 和 Compose >= 2.24.4；不满足时明确报错，不自动安装或降级。
4. 在终端执行：

   ```bash
   bash start.sh
   ```

   脚本首次获取固定上游源码，保存到忽略目录 `.runtime/quickpizza/`。需要能访问 GitHub、GHCR 和相关镜像仓库；失败时保留现场并返回错误，不自动切换镜像来源。已有目录不符或有改动时不会重置或覆盖。初始化中断留下的目录需人工检查后再决定如何处理。
5. 在 CNB 的端口面板访问 **3333**（QuickPizza）与 **3000**（Grafana）；Grafana 用户名为 `admin`，密码取上述个人变量。**私有仓库不等于预览地址私有**，务必确认预览访问限制，不要设置公开分享。配置将这两个端口绑定到 `0.0.0.0` 以支持 CNB 预览，其他服务不发布宿主端口。

### 可选：部署 FaultLens 服务

在完成 `bash start.sh` 后，若要让 FaultLens 通过内部网络访问 Loki/Prometheus，先确保 `faultlens-source` 分支上的 FaultLens revision 已审阅并推送到此 CNB 仓库。将该不可变 40 位提交 SHA 写入个人变量 `FAULTLENS_SOURCE_REVISION`；不要使用会移动的 `main` 标签。更新源码时需重新审核并更新固定 SHA。

首次使用前，还需把已校验 SHA256 的固定 DeepSeek V4.1 `tokenizer.json` 放到忽略目录 `.runtime/faultlens/.local/deepseek-v41/`。该文件不随 Git 源码分发，不在镜像构建或启动时下载。不要把 `.local` 中的模型冒烟请求、响应或日志放入构建上下文。

通过 CNB 个人变量注入以下 FaultLens 配置（只填变量，不把值写入仓库）：

- `FAULTLENS_DB_PASSWORD`（独立随机十六进制密码）、`FAULTLENS_AUTH_USER`、`FAULTLENS_AUTH_PASSWORD`。
- `FAULTLENS_MODEL_URL`（必须是 HTTPS 的现有 OpenAI-compatible Chat Completions URL）、`FAULTLENS_MODEL_NAME=deepseek-flash`、`FAULTLENS_MODEL_API_KEY`、`FAULTLENS_MODEL_THINKING`、`FAULTLENS_MODEL_ALLOW_EGRESS`。
- `FAULTLENS_PUBLIC_ORIGINS`（JSON 数组格式的精确允许来源，例如 `FAULTLENS_PUBLIC_ORIGINS='["https://<preview-host>","http://<preview-host>"]'`）、`FAULTLENS_MAX_INPUT_TOKENS`、`FAULTLENS_MAX_OUTPUT_TOKENS`、`FAULTLENS_MODEL_CONTEXT_TOKENS`、`FAULTLENS_TOKEN_RESERVE`。
- 可选 `FAULTLENS_PREVIEW_PORT`（默认 8001）。

之后执行：

```bash
bash start-faultlens.sh
```

该脚本只加入 FaultLens 自有 PostgreSQL、显式迁移、API 和独立 Worker；不会公开数据库、Loki 或 Prometheus 端口。Compose 内使用 `http://loki:3100` 和 `http://prometheus:9090`；部署仅对这两个精确服务名打开内部明文监控 API，远端模型 URL 仍必须 HTTPS。外部只发布受限 FaultLens 预览端口；确认 CNB 预览访问权限后才可使用。脚本要求源码 SHA、tokenizer 与所有配置就绪，并只运行 `docker compose config --quiet` 作校验，不输出展开后的凭据配置。启动成功不是 Loki 产品冒烟或模型调用通过的证明；不要在真实调用前省略费用/次数保护。

查看与停止（停止不会删除容器或数据卷）：

```bash
bash start.sh status
bash start.sh stop
```

再次执行 `bash start.sh` 启动同一栈。不要改变已有数据库/Grafana 的密码变量后期望自动轮换：这些初始化变量不会改写已有账号密码。不要运行带凭证展开输出的 `docker compose config`、`docker inspect` 或 `bash -x start.sh` 并分享结果；脚本只用 `config --quiet` 校验。

### 首次核对

- 本配置交付时做了本地静态检查；后续用户报告已在 CNB 完成环境测试，配置已推送至[专用演示仓库](https://cnb.cool/dlmycc/faultlens-demo-env)。Agent 已只读核对远端配置，未直接连接运行环境复核容器与遥测，不据此宣称产品验收通过。以下检查仍适用于新建或重建环境；`up -d` 成功本身不代表服务健康或遥测齐全。
- 确认 8 个默认服务正常运行、没有 OBI；访问 QuickPizza 并点击生成推荐，确认数据库未报错。此时不做压测或故障注入。
- 未登录访问 Grafana 应进入登录流程，不能直接查看业务页面；登录后用 Explore 检查是否出现 QuickPizza 的指标、日志和调用链。数据尚未出现不能写成验收通过。
- CNB Docker service 与开发容器之间的 bind mount 可见性需实测。若日志出现配置文件不存在、挂载为目录或 socket 访问失败，停止继续验证并提供脱敏错误，不静默换采集路径。仅宿主文件存在不能证明容器加载成功。
- 从同一 Compose 网络访问数据源可使用 `http://prometheus:9090`、`http://loki:3100`、`http://tempo:3200`。这些不是本地浏览器地址；以后接入 FaultLens 时需显式加入同一网络，不因此开放公网端口。

### 隔离与持久化边界

演示栈使用自己的数据库，不连接本机 PostgreSQL，也不公开 `5432`。Alloy 为发现容器及采集日志挂载专用 Docker daemon 的 socket；这具有较高权限，不要与其他用户或生产工作负载共用，不向调查 Agent 开放 Docker 权限。

CNB 开发环境会回收，官方未保证 Docker 卷随工作区备份恢复；演示数据按可丢弃处理，重建后可能需要重新生成流量。需要留存的实验结果应及时脱敏导出，不依赖 `.runtime/` 或容器卷漫游。该栈不承诺长期在线，也不替代另行设计的 PostgreSQL 持久恢复实验。

配置依据：[QuickPizza 官方单体 Compose](https://github.com/grafana/quickpizza/blob/68840258987c81f494f0d8f32d71d5b493eb826f/compose.grafana-local-stack.monolithic.yaml)、[CNB 开发流程](https://docs.cnb.cool/zh/workspaces/custom-dev-pipeline.html)、[端口预览](https://docs.cnb.cool/zh/workspaces/business-preview.html)、[回收规则](https://docs.cnb.cool/zh/workspaces/workspace-recycling.html)、[备份与漫游](https://docs.cnb.cool/zh/workspaces/file-keeper.html)。

原始调研日期：2026-12-01。证据来自此前讨论中读取的官方职位、作者仓库、文档和部分代码；原始调研归档未重新部署或运行相关项目。后续架构决议及 2026-12-03 的局部原型验证分别记录在上述 ADR、研究与原型票中，不作为完整应用或整体可靠性验收通过的证明。

## 普通会话产品切片（#19）

此实现覆盖认证后的普通会话、#20 实时变化续接、#21 稳定提交身份／主动重试／取消、#22 单机受监督的普通会话执行退出收敛，以及 #23 自然语言交接、独立调查和 Agent 正式报告。HTTP 不调用模型；浏览器按已应用历史游标订阅，不自动补发输入。调查尚未接入 Prometheus/Loki/Tempo 等观测工具；当前报告仅基于用户与会话输入，可明确不确定，不代表现场取证或根因确认。普通会话与调查的中断恢复边界不同：调查执行崩溃恢复不在 #23 范围。真实供应商工具兼容及调查质量未由模型替身验收证明；也不能把这些切片通过当作首期规格全部验收。

### 安装

本项目统一使用 Conda `faultlens`（Python 3.12），不另建 `.venv`。已有环境先检查再补依赖；若需移除或降级旧依赖，先确认，不能为了产品测试破坏已有探针环境。数据库须由部署者预先创建，前端使用 Node.js 22。

```bash
# 仅当环境不存在时创建；已有环境不要重复创建
# conda create -n faultlens python=3.12
conda activate faultlens
export PYTHONNOUSERSITE=1
python -s -c "import sys; print(sys.executable, sys.version)"
python -s -m pip check
python -s -m pip install -r requirements-dev.txt
python -s -m pip install --no-deps -e .
npm --prefix frontend ci
npm --prefix frontend run build
```

本机已确认解释器为 `D:/app/Anaconda3/envs/faultlens/python.exe`。自动化可直接使用该绝对路径加 `-s`，避免终端激活状态不一致；子进程同时继承 `PYTHONNOUSERSITE=1`。此前 #19 的 38 项测试来自 `.venv`，不是 Conda 验证记录；旧 `.venv` 保留但不再作为项目默认环境。

前端只有开发／构建工具链，不运行 Node 业务服务。生产环境由 FastAPI 托管 `frontend/dist`，包括静态资源在内的入口均要求 HTTP Basic 认证。

### 服务端配置

通过受控进程环境或部署 secret 注入以下变量；不要把实际值写入源码、命令历史、截图或提交。下列是**变量名**，不是可直接使用的秘密配置：

| 变量 | 含义 |
| --- | --- |
| `FAULTLENS_DATABASE_DSN` | PostgreSQL conninfo，推荐不含密码，配合 `PGPASSFILE` 指向本机密码文件 |
| `FAULTLENS_AUTH_USER` / `FAULTLENS_AUTH_PASSWORD` | 共享运维入口的用户名和高强度独立密码 |
| `FAULTLENS_PUBLIC_ORIGINS` | 非空 JSON 字符串数组；浏览器精确允许来源集合，不带路径，如 `["https://<preview-host>","http://<preview-host>"]`。仅白名单中的明文 HTTP 来源可用于预览；模型 URL 仍要求 HTTPS（回环开发除外）。 |
| `FAULTLENS_MODEL_URL` | 完整 OpenAI-compatible Chat Completions 端点，由部署者固定，不由用户消息指定 |
| `FAULTLENS_MODEL_NAME` / `FAULTLENS_MODEL_API_KEY` | 当前 token profile 仅支持 `deepseek-flash`，凭证仍只在服务端；其他模型名明确拒绝，不套用不匹配的 tokenizer |
| `FAULTLENS_TOKENIZER_PATH` | 固定官方 V4.1 tokenizer JSON 所在的本地目录；必须按 SHA256 显式准备，缺失或摘要不符启动失败 |
| `FAULTLENS_MAX_INPUT_TOKENS` | 必填：单次输入 token 限额，包含本地估算和协议预留 |
| `FAULTLENS_MAX_OUTPUT_TOKENS` | 必填：传给模型的 `max_tokens`，限制单次输出请求额度，不保证供应商计费硬封顶 |
| `FAULTLENS_MODEL_CONTEXT_TOKENS` | 必填：本部署允许的输入＋输出容量，不能根据 tokenizer_config 中的 model_max_length 猜测线上窗口 |
| `FAULTLENS_TOKEN_RESERVE` | 必填正整数：本地模板与服务端包装／思考前缀差异的输入 token 安全预留 |
| `FAULTLENS_MODEL_THINKING` | 必填 `enabled` 或 `disabled`，不支持时失败，不切换配置 |
| `FAULTLENS_MODEL_ALLOW_EGRESS` | 必填 `true` 或 `false`；仅获准的会话内容才可允许外发 |

模型调用不跟随重定向、不自动重试、不自动换服务或模型。思考模式通过请求字段 `thinking.type` 原样传给配置端点；本切片不承诺所有自称 OpenAI-compatible 的服务都支持此字段。思考协议字段不在页面展示；正式回答必须有模型实际返回的非空完整内容，程序不补写回答。

局部保护可通过以下部署变量调整；超限明确失败，不截取部分内容冒充完整回答：

| 变量 | 默认值与含义 |
| --- | --- |
| `FAULTLENS_MODEL_TIMEOUT_SECONDS` | 60 秒总 deadline，必须大于 0 且不超过 600 秒 |
| `FAULTLENS_MAX_INPUT_BYTES` | 16384，单条正文 UTF-8 字节上限 |
| `FAULTLENS_MAX_CONTEXT_BYTES` | 65536，包含完整历史和配置字段的序列化模型请求字节上限 |
| `FAULTLENS_MAX_RESPONSE_BYTES` | 262144，模型响应体字节上限；不接收压缩响应以避免解压绕过 |
| `FAULTLENS_CONVERSATION_CONCURRENCY` | 1，单个 Worker 内并发，当前支持 1–4；不是额外 Worker 数量 |
| `FAULTLENS_SENSITIVE_FIELDS` | JSON 字符串数组，默认 `password/api_key/token/authorization/secret` 字段；文本中的对应 `字段:值` 也遮蔽 |
| `FAULTLENS_SENSITIVE_PATTERNS` | JSON 正则数组，默认 `[]`；按获准数据中的个人信息等格式配置，非法规则启动失败 |
| `FAULTLENS_SENSITIVE_SECRETS` | JSON 字符串数组，默认 `[]`；额外已知秘密，由 secret 管理注入 |
| `FAULTLENS_EVIDENCE_RETENTION_SECONDS` | 2592000 秒（30 天），证据快照独立保留期限，范围 1 秒至 10 年 |
| `FAULTLENS_EVIDENCE_RETENTION_MAX_BYTES` | 536870912 字节（512 MiB），跨调查共享的证据快照容量 |
| `FAULTLENS_REPORT_RETENTION_SECONDS` | 31536000 秒（365 天），正式报告独立保留期限，范围 1 秒至 10 年 |
| `FAULTLENS_REPORT_RETENTION_MAX_BYTES` | 134217728 字节（128 MiB），正式报告跨调查共享的容量 |

证据与报告按各自配置独立清理；容量限制是所有调查共享的全局保留上限，不是每调查预算。达到期限或容量时按最旧优先清理，保留不含快照／报告正文的身份与原因标记；证据读取返回 410，页面保留历史报告并标出证据不可回查的原因。报告按独立、更长的策略保留；报告清理后仍保留报告身份和不可用原因。只保存敏感处理后的完整获准快照，不为满足存储容量再次截断；数据库写入失败会使调查不能以成功报告交付。

初始默认容量依据产品路径样本校准（Conda Python 3.12.16、真实 PostgreSQL/API/Worker，外部模型及 Prometheus/Loki/Tempo 均为本地 HTTP 替身；不是生产遥测分布）。按 PostgreSQL `pg_column_size` 实际测得：Prometheus 单即时查询 1 个证据值 232 字节、报告 JSONB 439 字节；Loki 日志＋统计 2 个值为 304 与 180 字节、报告 437 字节；Tempo 搜索＋调用链 2 个值为 380 与 724 字节、报告 478 字节。对应 HTTP 快照完整 JSON 响应为 Prometheus 568 字节、Loki 662/561 字节、Tempo 771/982 字节；报告紧凑 UTF-8 JSON 为 372、372、410 字节。样本覆盖简单 Prometheus、日志统计和含 spans 的 trace，未证明生产最大值或分布。按样本中较大的 Tempo 场景，512 MiB payload 容量约容纳 48 万个双快照场景，128 MiB 报告 payload 容量约容纳 28 万份样本报告；实际物理数据库占用还包括行、索引和 tombstone 开销，不由这些 payload 上限代替。容量为初始有界值，保留显著空间供更大但仍受数据源响应／查询上限约束的快照；30 天证据与 365 天报告是独立初始保留策略，确保报告较证据保留更久，同时控制数据库增长。部署应依据自身负载和磁盘预算调整；本策略不增加每调查累计存储预算。

字节数只保护网络／内存等资源，不代替 token 容量。模型输入使用 V4.1 第一方完整文本工具参考序列化语义和固定摘要词表进行**本地估算**，不是供应商精确账单计数或硬上界；实际 usage 如可得应另行核对。计量覆盖受控文本工具 schema、reasoning、调用与结果历史、模式及生成前缀。

```text
estimated_input_tokens + TOKEN_RESERVE <= MAX_INPUT_TOKENS
MAX_INPUT_TOKENS + MAX_OUTPUT_TOKENS <= MODEL_CONTEXT_TOKENS
```

任一条件不满足时不发送模型请求、不截历史、不自动降低思考或输出配置；`finish_reason=length` 仍失败，不将截断回答登记为正式成果。固定 profile 同时拒绝 `MAX_OUTPUT_TOKENS > 393216`；官方上下文标为 1M，本地保守支持到十进制 1000000，而不宣称这是厂商精确窗口换算。中文／英文／emoji、历史角色包装及受控文本工具历史均参加估算。当前只接受固定 profile 支持的纯文本消息及 JSON Schema 子集；图片、未知字段或不完整的工具调用配对明确拒绝。模型别名可能升级，不能假定 tokenizer 永久匹配。估算方法标记为 `estimated_deepseek_v41_text_tools_reference_v1`，不将显式 reserve 描述为已证明的供应商误差上界。

### 显式准备 tokenizer 数据

在 Conda 环境中先将固定版本的官方 V4.1 `tokenizer.json` 下载到临时审核目录，并核对 SHA256：`c90dfa01249db1be4245780a052ede752e1361c612ac6d08e2bdada7d599476b`。再从该本地目录显式准备（不是模型 API 调用）：

```bash
python -s -m faultlens.prepare_tokenizer --source <已校验的本地工件目录> --destination .local/deepseek-v41
```

准备命令只从指定本地目录复制一个摘要校验过的 JSON，不执行工件内 Python 或 `trust_remote_code`。它不会下载来源；来源应由部署者按上述固定版本和摘要自行取得并审核。正常 API／Worker／测试启动只读本地文件，禁止自动下载或字节估算兜底。V4.1 官方参考源码固定于 [DeepSeek-V4.1-Flash `encoding.py`](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash/blob/314113f8a7dadb388215396ba5fbee2c610a04d6/encoding/encoding.py)，其 tokenization 与托管服务实际计量未被证明完全一致。

下面是**短问答试用的本地保护配置示例**，不是模型最大容量或正式真实调用授权；tokenizer 路径应使用实际绝对路径：

```dotenv
FAULTLENS_MODEL_NAME=deepseek-flash
FAULTLENS_TOKENIZER_PATH=D:/Repo/FaultLens/.local/deepseek-v41
FAULTLENS_MAX_INPUT_TOKENS=1024
FAULTLENS_MAX_OUTPUT_TOKENS=128
FAULTLENS_MODEL_CONTEXT_TOKENS=2048
FAULTLENS_TOKEN_RESERVE=32
```

思考模式下输出额度和推理 token 的具体关系仍须针对真实服务核对，不宣传 128 token 是总费用硬上限。小上限可能导致截断，此时明确失败且不自动再请求。敏感处理后的允许内容和处理事实会保存；原始敏感内容不承诺恢复。

Basic 只适用于本期可信共享工作区，不提供个人隔离或完善登出；对外必须使用 HTTPS，后端不得有绕过认证的公开入口。纯 HTTP 仅限回环开发地址。启动前应确认允许外发的数据范围，禁止输入未经批准的秘密；敏感处理不保证识别全部秘密，生产数据应源端处理或禁止外发。配置修改须受控重启 API 和 Worker。

### 迁移与分进程启动

先显式执行迁移，再分别在加载相同部署配置的两个终端运行：

```bash
python -s -m faultlens.migrate
# 终端一：同源 API 和构建后静态页面
python -s -m uvicorn faultlens.api:create_app --factory --host 127.0.0.1 --port 8000
# 终端二：监督入口启动单个原生 Procrastinate Worker
python -s -m faultlens.supervisor
```

API／Worker 不自动迁移。schema 4 升级前须停止并排空旧执行，不承诺恢复升级前缺少执行身份的在途任务。监督入口持有本机子进程句柄，只有 `wait()` 确认退出并保存证明后才收敛遗留处理；心跳超时、PG 断连、PID 或锁释放均不是退出证明。监督者失联或退出证明未可靠保存时保持门禁，不自动接管，须由部署者确认进程现场后处理，不能直接清锁或启用 stalled-job 自动重试。入口不循环自动重启，完成收敛后由部署侧重启；仅支持单机、单 Worker，不承诺跨主机恢复。直接运行内部 `faultlens.worker` 不能替代受监督部署合同。

生产 Worker 只消费会话 Turn，普通问答与调查共用会话消息入口。切换时，监督入口在确认没有未退出的旧 Worker 后结算未完成的旧调查任务，不续跑；历史报告、问题和证据仍可读取。旧调查回答入口返回 `410`，继续排查请发送普通会话消息。RCAEval 使用独立数据库与 `faultlens.rcaeval_supervisor`，不能用生产监督入口代替。

使用独立数据库，应用运行角色只给必要权限；不要借用 QuickPizza 或探针数据库。数据库和备份按敏感数据保护。临时展示记录与正式证据／报告各自按上表的独立期限和全局容量自动清理，并保留不含正文的失效标记，供历史报告和引用明确显示不可回查原因。正式保留不代表备份自动按同一策略删除；部署者仍须为数据库、备份和存储介质设置并验证相应生命周期。

仅在本地开发 UI 时可运行 `npm --prefix frontend run dev`；Vite 仅绑定回环并将 `/api` 代理到 8000，此时允许 origin 应配置为 Vite 地址。Vite 开发页面不是对外产品入口，不要公开该端口。

### 测试边界

产品测试使用真实 PostgreSQL、Uvicorn 和原生 Worker 子进程，仅外部模型由可审计的 HTTP 替身替换。先准备专用 `faultlens_test` 数据库；默认连接为本机 `postgres` 用户，密码通过 `PGPASSFILE`（默认用户目录 `.pgpass`）读取。其他连接通过 `FAULTLENS_TEST_DSN` 提供，测试库名必须以 `_test` 结尾。测试仅在该库内创建随机 schema，并在结束时清理自己创建的 schema，不自动创建或删除数据库，不改已有探针库。浏览器测试连接同一真实产品路径，不用页面内存数据代替后端。真实 DeepSeek 配置兼容性及诊断语义质量仍须单独实测，本票的替身结果不替代 #36。

```bash
# 专用测试库与密码文件准备好后，在仓库根目录执行
python -s -m pytest -q
python -s -m mypy src/faultlens
python -s -m pip check
npm --prefix frontend run typecheck
npm --prefix frontend run build
# 使用本机 Chrome，脚本只管理自己启动的进程和随机测试 schema
python -s frontend/tests/run_browser.py
```

浏览器脚本默认使用已安装 Chrome，可通过 `FAULTLENS_BROWSER_CHANNEL` 选择 Playwright 支持的其他已安装浏览器 channel。`npm --prefix frontend run test:browser` 是连接已运行环境的底层命令；完整替身场景和调用审计由上面的 Python 脚本安排，不要对生产模型直接运行它。测试日志和 trace 属于本地产物，不提交，也不应包含真实业务秘密。

### Conda 重测记录（2026-12-05）

| 项目 | 本轮实测 |
| --- | --- |
| Python | `D:/app/Anaconda3/envs/faultlens/python.exe -s`，Python 3.12.16；子进程 `PYTHONNOUSERSITE=1` |
| 环境变更 | 复用既有 `faultlens`，补齐产品／测试／本地 tokenizer 依赖；安装前后清单保存在忽略的 `.local/conda-before-token-guard.txt` 与 `.local/conda-after-token-guard.txt` |
| 完整 pytest | **81 passed**，包含真实 PostgreSQL／队列／Worker＋外部模型 HTTP 替身，以及工件／token 计量必要窄测试 |
| Python 类型／依赖 | mypy：13 个源文件通过；`pip check` 无冲突 |
| 前端 | TypeScript 检查与 Vite 生产构建通过 |
| 浏览器 | Conda 启动真实产品路径的 4 个场景通过：保存刷新、缺产物失败、断网草稿不补发、窄矮长文本／HTML 安全展示 |
| 新保护覆盖 | 请求携带 `max_tokens`，输入 token 恰好／超一边界、中文／英文／emoji／历史包装、预留与容量冲突、缺失／错摘要工件、超协议输出配置均验证 |
| 真实模型 API | **0 次**；只下载官方 tokenizer 数据，未读取真实模型 secret，未验证 deepseek-flash 实际协议或回答质量 |

本记录不替代后续一次受限的真实供应商冒烟；不得将“本地替身通过”改称“DeepSeek 已通过”。

### 真实模型单次冒烟记录（2026-12-05）

在上述替身回归之后，经用户填写并修正本地 secret，使用同一 Conda `faultlens` 环境完成一次真实 `deepseek-flash` 普通会话冒烟，**thinking=disabled、max_tokens=128**。经过真实 HTTP／PostgreSQL／原生 Worker，并在外部请求前增加持久单次转发闩锁：真实请求 **1 次**、HTTP 200、`finish_reason=stop`；没有重试或切换模型。供应商报告输入 18、输出 24、合计 **42 token**。完整回答保存成功，再次读取历史内容及身份不变，没有新增模型请求。

问题为一句短中文可观测性定义，实际保存回答为：“可观测性是指通过系统对外输出的数据（如日志、指标、追踪）来推断其内部状态的能力。”这仅证明该配置下单次普通非流式回答的协议与产品保存路径，不证明思考模式、工具、流式、长上下文或诊断语义质量通过。测试自身进程和随机 schema 已清理；安全结果在忽略的 `.local/real-model-smoke-result.json`，单次闩锁保留，禁止未经确认重新执行。未记录密钥或完整请求地址。

### 会话恢复验收与真实流式冒烟（2026-12-05）

恢复会话后，在 Conda `D:/app/Anaconda3/envs/faultlens/python.exe -s`、`PYTHONNOUSERSITE=1` 下分别复验：HTTP 产品边界 **70 passed**（真实 PostgreSQL／Uvicorn／独立原生 Worker，仅外部模型 HTTP 替身）、token 工件与计量 **11 passed**、浏览器 **4 个场景通过**；mypy 14 个源文件、`pip check`、前端类型检查与生产构建通过。本轮首轮回归曾有 22 项失败，捕获测试替身 `stream_reply` 未定义；当时 mypy 也报告 `_assemble_stream` 未定义，后续文件已具备定义后复验通过。该期间文件修改来源未确认，不将首轮失败隐藏或归因为已证实的产品缺陷修复。

产品代码与直接依赖已形成集成基线 `ebfbc75`，其中含 #20 后端半成品；上述 #19 测试不证明 #20 已验收。#20 的新增测试、浏览器订阅、可靠接续与新消息提示仍须单独验证。此前非流式成功记录不能证明改为流式后的供应商兼容性。

因此另经用户明确授权，以当前流式模型客户端完成一次真实普通会话冒烟：**thinking=disabled、max_tokens=128**，真实请求 **1 次**，HTTP 200、SSE 响应线体 6843 字节、`finish_reason=stop`，无重试或模型切换。真实 HTTP／PostgreSQL／原生 Worker 路径成功保存完整回答，刷新历史内容和身份不变，额外请求计数为 0。供应商报告输入 18、输出 22、合计 **40 token**；不是本地 tokenizer 的精确性证明，也不证明思考模式、长上下文、工具或调查质量。

本次独立安全结果位于忽略的 `.local/real-model-stream-smoke-result.json`，单次闩锁 `.local/real-model-stream-smoke-request-used` 保留；旧非流式报告与闩锁未覆盖。严禁未经确认重跑追加付费请求。SSE 全线体受响应字节上限保护，元数据也占额度；该限制不是正文或模型 token 容量，不保证允许某个字节长度正文必定成功。

### #20～#22 集成验收（2026-12-06）

在 `integration/first-release` 的未提交集成工作区，使用 Conda `D:/app/Anaconda3/envs/faultlens/python.exe -s`、禁用用户级包并显式指定本地 tokenizer，独立审查后实测完整后端 **132 passed**（含 23 项恢复用例）、浏览器／解析 **34 次执行通过**（20 次本地模型 HTTP 替身调用）、mypy 15 个源文件、`pip check`、前端类型检查和构建通过。wheel 构建成功，打包的四份迁移与源码字节一致。数据库、API、原生 Worker 为真实进程，外部模型为替身；本轮真实模型请求 **0 次**，不代表真实供应商工具／调查兼容通过。

覆盖稳定提交身份、资格受控的原消息重试、排队／运行取消、历史游标续接、临时分片过期隔离、半帧断线、长临时正文，以及确认退出后的失败／复用和重复唤醒隔离。准入事务提交异常的回归明确断言：已创建的模型任务退出前不解锁，失败旧任务不脱管外发。恢复的详细局限遵循上述监督入口说明；现有浏览器回归不是新增的浏览器崩溃专项证明。未以局部通过宣称父规格 #18 完成。

集成期间一次游标失效测试因屏障竞态未结束，修正为事务内原子推进保留下界并限制心跳观察后完整重跑；原失败未计通过。中断运行保留的隔离 schema `test_f5f474a1ea3546ae9fb214ee7dbfb19f` 尚未手工删除，不能据此宣称所有中断产物均已清理。

### #23 本地工具协议计量前置（2026-12-06）

沿 DeepSeek 固定 V4.1 第一方文本编码参考语义实现受控工具历史本地估算；tokenizer 与 serializer 均按固定摘要／修订锁定。估算覆盖工具 schema、reasoning、正文与工具调用共存、工具结果、历史配对和生成前缀；未知字段、图片、非法参数及不完整调用关系明确拒绝。完整请求由同一 profile 估算并用于调用前 token 门禁，恰好额度允许，超一不发请求。

主工作区使用指定 Conda 环境完成完整后端 **162 passed**；V4.1 token 专项 **42 passed**；浏览器／解析 **34 次执行通过**（仅外部模型 HTTP 替身）；mypy 15 个源文件、`pip check`、前端类型检查及生产构建通过。本轮真实模型 API 调用 **0 次**。这是公开参考序列化与固定词表的**本地估算**，不是托管服务实际 usage、计费精确值或上下文硬上界；真实供应商工具调用和调查流程仍未验收。V4.1 工件目前显式从本地审核来源准备；未覆盖旧 V4 工件。

集成改动尚未形成新的提交，后续提交时须绑定最终代码版本重新核对验收记录。

### #23 调查切片 canonical 集成验收（2026-12-07）

使用 canonical `integration/first-release`，Conda `D:/app/Anaconda3/envs/faultlens/python.exe -s`（Python 3.12.16，`PYTHONNOUSERSITE=1`），复用专用真实 PostgreSQL `faultlens_test`、真实 API 与原生 Worker，外部模型为本地 HTTP 替身。调查交接会话路径、独立调查幂等、不伪造会话消息、Agent 报告一次修正、失败不生成替代报告、调查详情/浏览器报告导航均已覆盖。后端完整 pytest **169 passed**；浏览器验收 36 次执行通过、23 次模型 HTTP 替身调用；mypy 16 个源文件、pip check、前端 typecheck/build 通过。真实付费模型调用 **0 次**。

调查工具 schema 会参与同一 V4.1 固定 profile 的本地 token 估算；历史中的 `create_investigation` tool call 即使当前报告回合只向 Agent 暴露 `submit_report`，仍按完整历史计量。此实现不是供应商 usage 或硬上界证明，也没有执行现场观测查询。wheel 已构建并核对 migrations 001–005 各一份。

### 执行与验收记录约定

- 安装和运行前确认实际 `sys.executable` 与 Python 版本，默认复用 Conda `faultlens`，不能因终端 PATH 不同而悄悄切到系统 Python 或另建 `.venv`。
- 每次验证区分本地窄测试、真实 PostgreSQL／Worker 加外部模型替身、真实供应商冒烟。记录各自命令、环境和结果，不用一类成绩替代另一类。
- 本地 token 计量是调用前保护，供应商 `usage` 是服务端实际使用量；不得用 bytes 或固定 bytes/token 比例冒充精确计量。
- 真实付费冒烟最多发出一次模型请求，仅短问题与小输出上限；独立空队列、单 Worker，失败立即停、不自动重试。刷新验证只读历史；追加付费调用先确认，不把真实配置注入完整多场景套件。
- 超时不证明远端停止，也不保证停止计费；如需硬费用限制，使用供应商侧独立低额度凭证／消费限额。配置文件不自动加载，不 source 未经校验的秘密文件，不输出或提交密钥。
