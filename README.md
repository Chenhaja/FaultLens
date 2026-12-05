# FaultLens

**AI Incident Investigation Platform · 智能故障调查平台**

FaultLens 是正在调研与定义中的故障调查项目：从故障描述或告警出发，通过工具查询主机、容器和应用数据，组织证据，辅助排查并输出可追溯的判断和建议。

当前目录仅包含调研文档，没有应用实现或已复现的评测成绩。实现语言、首期场景、Agent 编排方式和自动处置范围仍待确定。英文名沿用讨论中的工作名称，未做商标或名称唯一性核查。

## 文档入口

- [FaultLens 项目调研与讨论总结](docs/research/FaultLens调研报告.md)：项目动机、业务流程、技术边界、招聘、开源、评测及下一步验证。
- [招聘核查](docs/research/aiops-jobs.md)：四个雇主官方岗位样本及资格限制。
- [开源项目核查](docs/research/aiops-opensource.md)：成熟项目、维护证据、技术栈与复用边界。
- [数据与评测核查](docs/research/aiops-datasets.md)：数据标签、离线与在线实验、防泄漏及指标。
- [语言选择建议](docs/research/语言选择建议.md)：Java、Python及混合方案的条件与取舍，目前未定技术栈。
- [术语表](GLOSSARY.md)：本项目讨论使用的业务术语，不代表已确定的数据表或实现架构。

调研日期：2026-12-01。证据来自此前讨论中读取的官方职位、作者仓库、文档和部分代码；本次归档未重新部署或运行相关项目。

## 普通会话产品切片（#19）

此实现只覆盖认证后的普通会话：创建、发送、独立 Worker 调用模型、完整回答保存和刷新读取。尚不支持调查、观测工具、SSE、原消息重试、取消、崩溃自动恢复或自动压缩；不能把这条路径通过当作首期产品全部验收。HTTP 不调用模型，浏览器只轮询正式结果，断线不会自动重发。

### 安装

在仓库根目录执行（Python 3.12、Node.js 22、PostgreSQL，数据库须由部署者预先创建）：

```bash
python -m venv .venv
# Windows Git Bash
source .venv/Scripts/activate
# Linux/macOS 改为 source .venv/bin/activate
export PYTHONNOUSERSITE=1
python -m pip install -r requirements-dev.txt
python -m pip install --no-deps -e .
npm --prefix frontend ci
npm --prefix frontend run build
```

前端只有开发／构建工具链，不运行 Node 业务服务。生产环境由 FastAPI 托管 `frontend/dist`，包括静态资源在内的入口均要求 HTTP Basic 认证。

### 服务端配置

通过受控进程环境或部署 secret 注入以下变量；不要把实际值写入源码、命令历史、截图或提交。下列是**变量名**，不是可直接使用的秘密配置：

| 变量 | 含义 |
| --- | --- |
| `FAULTLENS_DATABASE_DSN` | PostgreSQL conninfo，推荐不含密码，配合 `PGPASSFILE` 指向本机密码文件 |
| `FAULTLENS_AUTH_USER` / `FAULTLENS_AUTH_PASSWORD` | 共享运维入口的用户名和高强度独立密码 |
| `FAULTLENS_PUBLIC_ORIGIN` | 浏览器唯一允许的完整 origin，不带路径，如本地 `http://127.0.0.1:8000` |
| `FAULTLENS_MODEL_URL` | 完整 OpenAI-compatible Chat Completions 端点，由部署者固定，不由用户消息指定 |
| `FAULTLENS_MODEL_NAME` / `FAULTLENS_MODEL_API_KEY` | 实际选定模型及服务端凭证 |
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

字节数不是 token 数，也不是兼容任意模型上下文窗口的保证。上述默认值是受控试用起点；本票用中文短问答、长文本、2 KiB 输入／4 KiB 上下文及响应的边界样本验证拒绝语义，用单并发和双并发样本验证实际外部调用名额。部署者仍须按选定真实模型和代表性内容校准，不能把替身样本当真实模型容量评测。敏感处理后的允许内容和处理事实会保存；原始敏感内容不承诺恢复。

Basic 只适用于本期可信共享工作区，不提供个人隔离或完善登出；对外必须使用 HTTPS，后端不得有绕过认证的公开入口。纯 HTTP 仅限回环开发地址。启动前应确认允许外发的数据范围，禁止输入未经批准的秘密；敏感处理不保证识别全部秘密，生产数据应源端处理或禁止外发。配置修改须受控重启 API 和 Worker。

### 迁移与分进程启动

先显式执行迁移，再分别在加载相同部署配置的两个终端运行：

```bash
python -m faultlens.migrate
# 终端一：同源 API 和构建后静态页面
python -m uvicorn faultlens.api:create_app --factory --host 127.0.0.1 --port 8000
# 终端二：单个原生 Procrastinate Worker
python -m faultlens.worker
```

API／Worker 不自动迁移。使用独立数据库，应用运行角色只给必要权限；不要借用 QuickPizza 或探针数据库。数据库和备份按敏感数据保护。当前没有自动保留清理能力，仅在已明确容量和保留安排的受控环境试用，不应无界积累正式业务数据。

仅在本地开发 UI 时可运行 `npm --prefix frontend run dev`；Vite 仅绑定回环并将 `/api` 代理到 8000，此时允许 origin 应配置为 Vite 地址。Vite 开发页面不是对外产品入口，不要公开该端口。

### 测试边界

产品测试使用真实 PostgreSQL、Uvicorn 和原生 Worker 子进程，仅外部模型由可审计的 HTTP 替身替换。先准备专用 `faultlens_test` 数据库；默认连接为本机 `postgres` 用户，密码通过 `PGPASSFILE`（默认用户目录 `.pgpass`）读取。其他连接通过 `FAULTLENS_TEST_DSN` 提供，测试库名必须以 `_test` 结尾。测试仅在该库内创建随机 schema，并在结束时清理自己创建的 schema，不自动创建或删除数据库，不改已有探针库。浏览器测试连接同一真实产品路径，不用页面内存数据代替后端。真实 DeepSeek 配置兼容性及诊断语义质量仍须单独实测，本票的替身结果不替代 #36。

```bash
# 专用测试库与密码文件准备好后，在仓库根目录执行
python -m pytest tests/test_conversation_http.py -q
python -m mypy src/faultlens
npm --prefix frontend run typecheck
npm --prefix frontend run build
# 使用本机 Chrome，脚本只管理自己启动的进程和随机测试 schema
python frontend/tests/run_browser.py
```

浏览器脚本默认使用已安装 Chrome，可通过 `FAULTLENS_BROWSER_CHANNEL` 选择 Playwright 支持的其他已安装浏览器 channel。`npm --prefix frontend run test:browser` 是连接已运行环境的底层命令；完整替身场景和调用审计由上面的 Python 脚本安排，不要对生产模型直接运行它。测试日志和 trace 属于本地产物，不提交，也不应包含真实业务秘密。
