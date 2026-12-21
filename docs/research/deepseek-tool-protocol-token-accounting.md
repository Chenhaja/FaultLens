# DeepSeek 工具协议与 token 预算：#23 阻塞研究

研究日期：2026-12-06。状态：研究结论与离线验证，不是产品改动或真实供应商验收。

## 结论先行

1. **现有固定 CDN `chat_template` 不能直接扩展为 tools 计量器。** 独立离线验证确认：传入 `tools` 定义不改变渲染；assistant 的 `content` 非空或为空字符串时，`tool_calls`、`reasoning_content` 均不进入模板。`content=None` 才进入旧工具分支，仍漏 reasoning，且单工具调用的收尾存在结构缺口。[L1][E1]
2. **“官方没有完整工具序列化实现”不是成立的结论。** 沿官方发布页找到当前 Flash 对应的第一方 Hugging Face 仓库，存在独立 `encoding/encoding.py`：包含 tools schema 的系统提示包装、reasoning、同时存在的正文和工具调用、DSML 参数、工具结果和生成前缀。已读取固定修订并执行受限离线窄探针。[S5][S6][S7][E2]
3. **需要区分 V4 工件与当前线上模型。** 研究日价格页将 `deepseek-flash` 标为 `DeepSeek-V4.1-Flash-1017`，而不是固定 V4 预览模型。V4.1 参考实现明确记录与 V4 不同的 DSML、effort 和 system 包装。不能只凭模型别名和旧 ZIP 摘要证明服务端协议永久匹配。[S3][S4][S7]
4. **全 JSON encode 可以是诚实的启发式估算，但不是已证实的保守上界。** 同一合成请求用当前固定词表计算：全请求紧凑 JSON 为 **193**，第一方 V4.1 参考 prompt 为 **373**；关闭 thinking 的参考 prompt 仍为 **343**。工具说明和协议包装不是 JSON 标点的少量差额。`JSON token 数 + 32` 在这个离线参考协议下已经不足；这不是服务端 usage 验证。[E1][E2]
5. **推荐最小路径：先固定并复用第一方完整文本编码语义，建立受控 tools profile；仍标本地估算，另加显式协议预留。** 保留全部请求字段的覆盖审计或全 JSON 对照，不靠它替代完整 prompt。未知字段/非文本直接拒绝；不得静默改 thinking、丢 reasoning、裁历史或更换提供方。若用户要求“实际供应商输入绝不能超部署 token 预算”，本研究尚不能给出该保证，需要用户批准风险等级或继续索取服务端计量/版本合同，而不是自行放宽门禁。[L2][L3][L4][S1][S2]

## 1. 范围、方法与限制

- 只读主目录 `D:/Repo/FaultLens` 下指定的 `src/faultlens/tokens.py`、`model.py`、`config.py`、`README.md` 和 `.local/deepseek-v4/tokenizer_config.json`；离线探针只额外读指定 `tokenizer.json`。没有读取 `.env`、模型凭证、真实会话或其他 secret。[L1–L5]
- 唯一研究产物为本笔记；创建前已确认 `D:/Repo/FaultLens/docs/research` 存在且目标文件原先不存在。没有改产品代码、环境、模型配置、GitHub 内容；没有 commit/push。
- 实际解释器为 `D:/app/Anaconda3/envs/faultlens/python.exe`，全部 Python 命令使用 `PYTHONNOUSERSITE=1`、`-s -B`。实际版本：Python **3.12.16**、tokenizers **0.23.3**、Jinja2 **3.1.6**。未安装/升级包，未新建虚拟环境。
- **真实模型 API 调用为 0 次。** 外网操作仅公开官方文档、公开源码和 tokenizer 工件的 GET，以及 `gh` 对公开仓库的只读查询；不存在付费模型冒烟、自动重试循环或工具执行业务报告。
- WebSearch 与 WebFetch 在本环境失败；随后通过上述 Conda 解释器读取公开官方页面并沿真实链接发现源码。GitHub 操作使用 `gh`，部分请求 TLS 超时；成功读取了官方组织仓库列表和 Recipe 的 HEAD SHA，但未成功读取 Recipe 实现或 Harness 实现，不能以其为已审核代码。
- 当前仓库 `git remote -v` 无输出；未取得可信项目远程定位，未读到 #23 的在线正文。因此本文将 #23 作为用户给定的阻塞范围，不声称已核对 issue 在线最新讨论。判断来自主目录实际代码、工件和下列第一方来源，而不是先前摘要。
- 本文“已验证”区分为：工件摘要/源码事实、离线协议对照、服务端行为；**最后一项本次没有验证**。

## 2. 当前产品合同究竟保护什么

| 只读位置 | 当前事实 | 对 #23 的意义 |
| --- | --- | --- |
| `D:/Repo/FaultLens/src/faultlens/tokens.py:13–19,50–70` | 固定 ZIP/两个 JSON 的 SHA；计量方法为 `estimated_deepseek_v4_text_chat_template_v1`；只接受字段恰为 `role/content` 的 system/user/assistant 字符串消息 | 目前拒 tools，而不是已支持 tools 却漏算。不能删除输入验证后原样套旧模板。[L1] |
| `D:/Repo/FaultLens/src/faultlens/model.py:145–163,174–190` | SSE 增量工具调用被拒；请求只构造 model/messages/stream/thinking/max_tokens；先估算再 HTTP；输入门禁包含 reserve | 增加工具循环时，计量对象和响应装配都要同步变更，单改 counter 不足。[L2] |
| `D:/Repo/FaultLens/src/faultlens/config.py:160–177` | 仅允许 `deepseek-flash`；reserve 为显式正整数且小于输入限额；输入限额＋输出限额不得大于部署容量；输出不超过 393216，本地容量不超过 1000000 | 这些是配置/本地代数约束，不证明真实 prompt 小于输入限额。[L3] |
| `D:/Repo/FaultLens/README.md:145–175` | 明示本地估算非账单，bytes 非 token；当前不支持 tools/图片；别名可升级；不自动降 thinking/输出、不截历史；示例为输入 1024、输出 128、容量 2048、reserve 32 | 示例不是实际部署 secret/config，也不是获批工具 profile；不能把 32 默认为经过证明的工具包装预留。[L4] |

现有门禁：

```text
estimated_input_tokens + TOKEN_RESERVE <= MAX_INPUT_TOKENS
MAX_INPUT_TOKENS + MAX_OUTPUT_TOKENS <= MODEL_CONTEXT_TOKENS
```

它能严格保证**本地计算值**满足关系；只有先证明本地计算值覆盖实际 prompt，才能推导实际上下文保证。未知误差加一个正 reserve 本身不是证明。现有 README 已将计数命名为估算；扩 tools 时必须保留并细化这个诚实边界，而不是将其升级宣传为供应商硬上限。[L1–L4；推论]

## 3. 独立重查固定 ZIP：纠正“只有两个 JSON”

重新从官方计量页指向的 CDN URL 下载 ZIP 到内存，使用 `zipfile` 列目录，没有写出或运行包内 Python。[S1][S8][E1]

- ZIP 长度：**1,911,504 bytes**（仅描述工件大小，不作 token 换算）。
- ZIP SHA256：`e7310d1dafe0a86d8a5629fe78a7c763760f651db9b8682718a1781dcd6fe495`。
- 实际目录项：

```text
deepseek_v4_tokenizer/
deepseek_v4_tokenizer/deepseek_tokenizer.py
deepseek_v4_tokenizer/tokenizer_config.json
deepseek_v4_tokenizer/tokenizer.json
```

| 文件 | SHA256 |
| --- | --- |
| `tokenizer.json` | `89085f12ef79460ac5f66d1119325ddfc694b4ab209d80bbd81d35f081dc9614` |
| `tokenizer_config.json` | `841f8cf146e3f0ad1082594a31f68ecf7608c20467ef355081333d85bbaeb1cb` |
| `deepseek_tokenizer.py` | `4ab78a66b76bb70fb462c6b240c8721abd4e02219a5fffb2d746bf1d3568c24e` |

主目录两个 JSON 的独立摘要与 ZIP 内对应文件一致。因此**本地准备目录只有两个 JSON**与**ZIP 只有两个 JSON**不是一回事；前者符合 README 的白名单准备合同，后者被此次重新下载否定。[L1][L4][E1]

ZIP 内 Python 共 12 行，核心是 `transformers.AutoTokenizer.from_pretrained(..., trust_remote_code=True)` 后 `tokenizer.encode("Hello!")`。它只是文本 encode 示例，**没有额外 tool schema serializer 或 token-count 客户端**。本研究只读其内容，没有运行、导入或启用 `trust_remote_code`。[S8][E1]

### 3.1 固定旧模板的具体缺口

独立静态检查和渲染得到：[L5][E1]

- 模板不读取顶层 `tools`，也没有 schema 系统提示注入；传空列表或完整定义得到完全相同字符串。
- 不读取 `reasoning_content`。
- `assistant and content is none` 与 `assistant and content is not none` 是不同路径；非空正文和 `""` 都走后一条，丢掉同消息的工具调用。
- `content=None` 的单调用输出有 `<｜tool▁calls▁begin｜>`，但该路径的首调用后没有配套 `<｜tool▁calls▁end｜>`/EOS；闭合输出位于后续调用分支。即使补上 schema，也不能把此模板整体当作完整 V4 工具协议。
- 工具结果只渲其 content，不证明 tool call ID 的关联校验、重排及完整历史语义。
- 工件 `model_max_length=16384` 不是当前线上模型窗口合同；README 已明确不使用它猜线上容量。[L4][L5][S3]

## 4. 第一方完整序列化：找到了什么，如何固定

### 4.1 发现链与版本对应

实际发现链为：官方 `thinking_mode`/计量页 → 官方更新记录 → 官方 2026-09-10 V4.1 发布页 → 该页直接链接的 `deepseek-ai/DeepSeek-V4.1-Flash` → 模型卡的 Prompt Encoding → `encoding/README.md`、文件树与 `encoding.py`。没有凭空构造未发现的模型仓库 URL。[S1–S7]

研究日的价格页和 2026-10-17 更新记录分别确认：`deepseek-flash` 当前版本为 **DeepSeek-V4.1-Flash-1017**，通过该别名访问更新后的模型。模型卡、旧发布页或 tokenizer ZIP 不能单独证明自己与这个托管快照完全相同。[S3][S4]

**已读取的可固定第一方参考实现：**

```text
仓库：deepseek-ai/DeepSeek-V4.1-Flash（Hugging Face）
修订：314113f8a7dadb388215396ba5fbee2c610a04d6
文件：encoding/encoding.py
SHA256：13231c592e958fb39e2af6001dae69d90e7a36b265702b9b390236fb387599e2
```

该修订实际下载成功并核对摘要。固定的源文件导入仅有 typing/copy/json/re，提供 `encode_messages` 和纯文本 prompt 渲染，不需要加载模型权重或推理服务。[S7][E2]

它与现有 ZIP 的旧模板不是同一套实现。参考 README 记录 V4.1 相对 V4 的三处格式变化：DSML 标签名有前导空格、数值 reasoning effort 前缀、支持中途 system 消息。**本文验证的是与当前 Flash 相关的 V4.1 参考实现，不冒充已验证原始 V4 全部历史快照。** [S6][S7]

### 4.2 参考源码中与本票有关的真实行为

| 语义 | 固定参考源码事实 |
| --- | --- |
| tools 定义 | `tools_from_openai_format` 提取 function；system message 上的 `tools` 通过 `render_tools` 注入包含 `## Tools`、DSML 调用说明和完整 schema JSON 的长系统提示。注意：参考 Python 接受 system message 上的 tools；调用端必须把 HTTP 顶层 tools 显式映射过去，不能只传 messages 就自称完整。[S7:84–98,479–521,622–630] |
| 正文与调用并存 | assistant 模板拼接 `{reasoning}{content}{tool_calls}`；正文不排斥工具调用。[S7:60–62,665–708] |
| reasoning | thinking 模式渲染 reasoning 与 `</think>`；有 tools 定义时自动关闭 drop_thinking，保留历史 reasoning。[S7:685–694,770–805] |
| arguments | JSON 字符串先解析成对象，再把每项参数转换为 DSML 标签；字符串参数与 JSON 数值/对象等采用不同写法。不能认为直接 encode 原始 arguments 字符串就覆盖全部包装。[S7:524–556] |
| 工具结果 | tool 消息被合并为带 `<tool_result>` 的 user 内容块，并按前一个 assistant 的调用顺序整理；ID 用于关联，不等于一定按原始 ID 文本计入 prompt。[S6][S7:184 起、828–834] |
| 前缀和模式 | 包含 BOS/System/User/Assistant、effort、`<think>`/`</think>`、EOS 以及 DSML/tool_result 包装；chat 模式也有 tools 系统提示和调用包装，不等于只计正文。[S6][S7] |

这些是**公开模型参考格式**的证据，不是托管 API 为该别名使用逐字相同模板的承诺。模型请求的 `tool_choice`、默认 effort、服务端附加提示和 tokenizer 版本仍可能影响真实计数；受控适配必须明确这些映射或拒绝未支持配置。[S2][S3][S7；推论]

### 4.3 另外发现官方新 Jinja，但不能盲换

当前 HF 文件树还存在 `chat_template.jinja`，尽管模型卡较早的文字仍写着发布时没有 Jinja。实际读取并固定到：[S9]

```text
修订：2cba9e42aa026125f3ed06c6d98c1db82f7ca027
文件：chat_template.jinja
SHA256：d959d804d5101b79a49b6ff1bf3c54cd5affa9a5a78c503d925f3090040b31c3
长度：15348 bytes
```

它确实读取顶层 tools、reasoning，并允许正文与工具调用并存；但本次静态审核发现与上述 Python 参考实现的重要差异：**字符串 `function.arguments` 在 Jinja 中没有 JSON 解析，而是包装为 `{"arguments": 原字符串}`**；Python 则将正常 JSON 对象字符串解析为实际参数名。对 `{"service":"api"}`，两者会生成不同 DSML 参数名/内容。此外 Jinja 对部分不支持内容块有丢弃/占位分支，不能把“官方提供”当作本票 fail-fast 验证已经满足。[S7:524–556][S9 的 `args = ... else {"arguments": fn.arguments}` 分支]

因此优先以固定 Python 参考语义和其测试建立受控纯文本对照，**不直接把新 Jinja 拷入现有 sandbox 当作一行修复**。若采用 Jinja，只能在本地计量视图明确解析、验证 arguments，并用参考实现做一致性测试；HTTP 回传仍保留原始协议字段，不暗改模型产物。这是后续候选实现，不是本次已经实现的修复。[研究建议]

### 4.4 GitHub 第一方实现线索的证据边界

模型卡另链接第一方 `deepseek-ai/deepseek-recipe`，描述其为 Rust 库和 Python bindings 的生产编码实现。使用 `gh` 成功取得其 HEAD SHA `935817c66f5d6e64838f419692545f06787e485f`；但 tree/readme 获取超时，**本次未审核该提交的具体实现、安装成本或 Windows/现有 Conda 兼容性**，不把它当成已通过的替代方案。[S5][S10]

## 5. 官方 token-count endpoint 与 usage：不要把兼容当承诺

本次查看了官方计量页、Chat Completions API reference 的导航/API 列表、Messages reference，以及其链接的 Anthropic compatibility guide；**未发现为本票完整 tools 请求公开承诺的调用前 token-count endpoint**。没有猜测路径或向潜在计数端点发送请求。这个结论是“已查来源中未找到”，不是断言 DeepSeek 永远不存在内部或后续新增端点。[S1][S2][S11][S12]

- 官方 token 说明将模型返回 `usage` 作为实际 token 数的依据，并提供离线 tokenizer 下载；没有宣称这个旧 JSON 模板对所有 API tools 字段完整。[S1]
- Chat API 将 `prompt_tokens` 定义为 cache-hit＋cache-miss，总 usage 为 prompt＋completion；推理 token 位于 `completion_tokens_details.reasoning_tokens`。不能把 cache-hit 从上下文长度里扣掉，也不应把 reasoning 子项在 completion 之外再加一次计费。[S2；后半为字段结构推论]
- Chat API 的 `max_tokens` 文案为可生成的最大 token，范围 1–393216，且输入＋生成受上下文限制。合理的本地容量分配应把 reasoning 和正文共同视为生成预算的对象，而非“128 正文再无限推理”；但本次无真实请求证明托管服务在每种 tool/thinking 模式都严格按这一解释执行，不把它升级为总费用硬封顶。[S2][L4]
- 流式 usage 的当前文档明确：最终 `[DONE]` 前的最后 chunk 带 usage，choices 内含 finish_reason；没有单独 usage-only chunk。未来装配测试应跟随当前文档，不机械照搬其他 OpenAI 兼容服务习惯；usage 即使可得也只能事后核对，不能追回已发生费用。[S2]
- Anthropic 兼容文档另外明确：某些 Claude Code/OpenCode 主 Agent thinking 请求存在提高有效 `max_tokens` 的兼容处理，因而不提供严格输出 token 限制。**这不是当前 Chat Completions 调用必然超限的证据，也不是改用 Anthropic 格式就能解决预算的依据。**[S12]

## 6. reasoning 回传及 thinking disabled 的正确边界

### thinking enabled＋tools

官方 thinking 文档明确要求：只要请求携带 tools，所有历史轮次的 `reasoning_content` 都应完整回传并进入上下文，**包括没有实际 tool call 的 assistant 轮次**；未正确回传会返回 400。官方示例本身就有同条 assistant 同时包含非空 content、reasoning_content、tool_calls。因此旧模板缺口不是异常边缘输入。[S13]

含 tools 的历史应完整保留 reasoning；单次工具结果后续请求、新一轮用户问题后的请求都必须参加计量。不允许只数最近一次工具调用，也不允许为了省 token 擅自去掉 reasoning 或由确定性代码补造 reasoning。[S13；工程约束]

### thinking disabled＋tools

官方非思考工具示例仍发送 tools schema，回传 assistant 工具调用，再附 `role=tool`、`tool_call_id` 和结果。独立参考编码器的 chat 模式也仍渲染 tools 指令、DSML、结果包装。[S14][S7][E2]

所以 disabled 只能消除该模式的推理生成需求，**不能消除 tool context 计量问题**。如果历史原来以 enabled 产生 reasoning，后续临时切 disabled 的语义/回传要求不能靠猜测；本票应固定模式并拒绝未批准的混合切换。用户选定的 thinking 不得被计量器或 retry 静默覆盖。[S13][S14；研究建议]

## 7. 离线窄探针：可复现输入与结果

### 7.1 合成输入

以下完全是本次手写的测试夹具，不是用户真实内容，也不是 Agent 业务报告：

```json
{
  "model": "deepseek-flash",
  "messages": [
    {"role":"system","content":"You are a diagnostic assistant."},
    {"role":"user","content":"Check service api."},
    {"role":"assistant","content":"I will check.","reasoning_content":"Need current status.","tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"service\":\"api\"}"}}]},
    {"role":"tool","tool_call_id":"call_1","content":"{\"status\":\"ok\"}"}
  ],
  "tools": [{"type":"function","function":{"name":"lookup","description":"Read service status.","parameters":{"type":"object","properties":{"service":{"type":"string","description":"Service name"}},"required":["service"],"additionalProperties":false}}}],
  "tool_choice":"auto",
  "thinking":{"type":"enabled"},
  "stream":true,
  "max_tokens":128
}
```

计数共同采用主目录固定 `tokenizer.json`，`encode(text, add_special_tokens=False)`。全 JSON 文本使用 `json.dumps(..., ensure_ascii=False, separators=(",", ":"), allow_nan=False)`；其目标是完整覆盖实际请求字段，不是模拟服务端 prompt。旧模板以原 sandbox/StrictUndefined/trim_blocks/lstrip_blocks 语义渲染。[E1]

参考编码器窄探针对 `messages` 深复制后，将顶层 tools 附到首个 system message，使用 `encode_messages(..., thinking_mode="thinking", reasoning_effort="high")`；disabled 对照使用 `thinking_mode="chat"`。这是显式的参考输入映射，未更改 HTTP 负载或项目文件。[S7][E2]

执行第一方 Python 前核对固定源码摘要、静态导入白名单；在独立内存命名空间移除 open/input/exec/eval/compile builtins，不调用源码中的 `load_cases` 文件夹具 helper。首次更严格的静态拒 IO 探针因源码存在该未调用 helper 而中止、未执行；调整为上述受限内存运行后才得到参考结果。没有加载权重、联网模型或写源码。[E2]

### 7.2 结果

| 对照 | 本地结果 |
| --- | ---: |
| 旧模板：system＋user | 13 tokens |
| 旧模板：加 assistant（正文/推理/调用并存） | 19 tokens |
| 旧模板：再加 tool 结果，即完整历史 | 27 tokens |
| 全请求紧凑 JSON（所有字段） | 193 tokens |
| 第一方固定 V4.1 参考 prompt＋现有固定词表，thinking | 373 tokens |
| 同一参考编码器，chat/disabled | 343 tokens |
| 单独 encode tools JSON | 53 tokens |
| 单独 encode reasoning 文本 | 4 tokens |
| 单独 encode arguments 字符串 | 5 tokens |

旧模板传完整 tools 与传空 tools 的渲染相等；删除 assistant 的 reasoning/tool_calls、保留相同 content，渲染也完全相等。参考 prompt 则同时包含 reasoning、content、schema 描述、`name="service"` 的 DSML 参数、`<tool_result>` 和 `Reasoning Effort: 75`，六项存在性检查全为 True。[E1][E2]

**解释限制：** 373/343 使用的是现有 V4 固定词表对 V4.1 参考 prompt 的离线计数，**没有证明该词表等于托管 Flash-1017 的词表，也不是服务端 usage**。这些数字足以展示遗漏协议包装、以及 JSON＋任意小 reserve 不能自行获得上界证明；不能据此给真实 API 推导固定误差、比例或所有输入通用上界。[S1][S3][E2]

## 8. 可行技术方案与安全等级

### 8.1 推荐：固定第一方完整参考语义的受控文本 profile

本票只需要纯文本 function tools，不引入图片、文件、服务端 web tools、namespace、延迟加载、prefix completion、response_format 或任意扩展参数。建议后续实现按以下最小范围收敛：[研究建议，依据 S2/S7/L1–L4]

1. **同一请求对象完成验证、计量和发送。** 不维护一个漏字段的 messages-only 预算入口。单项/多项 tools 走同一列表字段。
2. 允许 system/user 的字符串 content；assistant 的字符串或明确允许的 null content、reasoning_content、tool_calls；tool 的字符串 content 和 tool_call_id。tool_calls 仅接受受控 id/type/function/name/arguments，arguments 必须是可解析的 JSON object 字符串。对嵌套工具 schema 仅接受当前工具真正使用的关键字；`properties` 的属性名是数据键，不应误当未知协议字段。
3. 请求/消息/tool wrapper/schema 关键字实行分层白名单；拒未知字段、图片/数组内容、无效 arguments、缺失/孤立/重复 ID、未完成的调用结果、未批准的模式和字段。既不能静默忽略额外字段，也不能为支持“所有 JSON Schema”过度通用化。
4. 将 HTTP tools、messages、固定 thinking/effort 显式映射到已固定、审核的第一方参考编码语义，**真实拼出 tools 指令＋schema＋完整历史＋生成前缀再 encode**。保留原始模型产物；本地解析只服务验证和计量，不替 Agent 改写 arguments、reasoning 或报告。
5. 复用现有摘要校验、离线加载和调用前门禁；新增固定源码/数据工件须经审核与用户批准，不在运行时下载或开启 trust_remote_code。优先最小文本适配，不复制参考实现的多模态/容错历史包袱。
6. 明确记录新的计量方法与完整工件/协议版本、thinking/effort、估算值、reserve、工具/历史数量；不记录 schema/原始敏感文本或秘密。实际 usage 另记，不能把缺失 usage 当 0。
7. 每一次模型子请求都重新预算：初次发送、工具结果后、后续用户轮次都一样。工具输出先进入待发历史再计数；超限就失败，不发第二次 HTTP、不剪工具结果、不自动 retry 或降配置。多调用调查的总额度需另行累积约束；单次 max_tokens 不等于整项调查成本封顶。

此路径能修复**已知漏项**，得到有第一方依据的本地协议估算；仍不能单靠公开参考源码宣称托管 API 的精确计费或绝对预算上界。[S1][S3][S7；推论]

### 8.2 全 JSON＋显式 reserve：何时可用，何时不可用

可以作为独立、清楚命名的**启发式准入估算**：encode 完整已验证请求的实际 schema/messages 所有允许字段，包含 name、description、parameters 内全部结构、content、reasoning、调用 name/arguments/id、结果及关联 ID；还包含固定 model/thinking/tool_choice 等控制字段。JSON 控制键并非都成为 prompt，故有高估成分；但是高估某些键并不抵消未编码的 tools 长说明和 DSML 展开，不能推导总数是上界。[S2][S7][E2]

显式 reserve 应说明它覆盖的是**剩余未知差异**，而非拿它掩盖已知 schema/历史遗漏。现已知完整参考协议可用，优先直接渲染已知包装，不必凭空选一个几百 token 常量替代。即便采用 `max(JSON估算, 参考prompt估算) + reserve`，也只是进一步偏保守的本地策略，不自动变成供应商上界。[研究建议]

没有证据支持本次给出一个“保证安全”的 reserve 数值；不使用 bytes/token、字符比例、固定百分比或未经校准的经验常数。真实 usage 差值可以帮助未来评估已观测误差，但有限样本不证明所有未来请求的上界；任何有费用的校准须另获授权。[S1][E2；研究建议]

### 8.3 门禁承诺分级

| 等级 | 可以诚实承诺 | 本次状态 |
| --- | --- | --- |
| A：本地资源与覆盖门禁 | 不发未验证字段；已知字段/已支持包装参加本地计算；本地算式超限不发 HTTP；bytes 另保护网络/内存 | 可用离线 TDD 建立，不需要真实模型；当前 profile 仅文本无 tools。[L1–L4] |
| B：有依据的近似预算 | 固定第一方协议/工件、显式 reserve、保持余量、事后 usage 核对；接受托管版本与包装残差 | 推荐作为 tools profile 的可批准目标；本研究提供参考路径，不是已完成实现。 |
| C：实际供应商上下文硬上界 | 需匹配托管版本的完整计数/序列化合同或可信调用前计数及变更保证 | 尚无足够证据；完整 JSON或公开模型参考源码单独均不满足。 |
| D：调查总费用硬封顶 | 还需多轮调用总预算、缓存/推理/工具/价格/失败请求计费规则与服务端额度约束 | 本票与当前单次计量不能宣称具备；本次未研究/验证成完整费用系统。 |

默认不能将 A/B 偷换成 C/D；但也不应因为 C 未证明就说“一切本地估算无价值、所有 tools 永久禁止”。应由用户批准所需承诺等级，再决定是否上线受控近似 profile。[研究建议]

## 9. 需要批准的调整、未决问题

### 需要用户明确批准

- 扩大当前“不支持 tools”的 profile、更新固定官方工件/序列化来源，以及相应方法名与 README 合同；本次没有实施。
- 若采用等级 B：明确接受本地估算不是供应商硬预算/账单上界，并批准输入余量、reserve、单次输出及调查累计预算策略。不能由助手自行把原有门禁承诺降级。
- 只有业务确实需要时才调整 thinking、effort 或预算数值；不得为绕开计量问题自动关闭思考。
- 任何真实 API 核对必须另获次数/费用授权。本次 0 次，不代替真实协议验收。
- 若最终必须达到 C 而 DeepSeek 不能提供所需合同，是否联系官方、改变部署方式或评估其他提供方须另行决定；**不自动选替代供应商、不要求用户自行挑 tokenizer**。

### 未决、不能从本次资料推导

1. 托管 `DeepSeek-V4.1-Flash-1017` 与公开 V4.1 参考修订的逐字 prompt、词表和默认参数是否一致；旧 CDN 词表适用范围由谁承诺、如何检测 alias 升级。[S1][S3][S4][S7]
2. 工具 `tool_choice` 等控制字段如何具体改变托管 prompt；本票应限制受控配置，而不是默认所有 API 参数都等价。[S2][S7]
3. 是否有尚未公开、未被本次导航发现的第一方完整 token-count 接口；如有，其是否计完整 tools/reasoning、是否匹配实际服务端快照、是否付费。[S1][S2][S11][S12]
4. 新官方 Jinja 与 Python 参考在正常 arguments 字符串及工具结果边界上的一致性；本次确认至少存在参数渲染的源码差异，未运行整套官方测试。[S7][S9]
5. thinking＋tools 的真实输出 cap、完整 usage、截断和失败请求计费；本次只核对官方文案，没有真实 API 验收。[S2][S13]
6. 部署实际限额与当前真实环境状态：遵守“不读 secret”，本次没有加载 `Settings.load()` 或读取部署环境配置值，因此只讨论源码/README 示例，不给现网预算盖章。[L3][L4]

## 10. 下一步 TDD 断言（建议，未实施）

1. **先锁旧缺口回归：** 同时存在非空 content＋reasoning＋tool_calls 的夹具，预期完整计量视图三者都存在；扩大工具 description/schema、reasoning 或 tool result 后，对应计量文本确实变化，不能只断言最终数字大于零。不要断言任意增加字符必然让 BPE token 数严格递增。
2. **第一方参考对照：** 固定修订 golden，单工具/多工具、空 content/非空/null、JSON 字符串 arguments、中文/英文/emoji、嵌套 schema/description/required/enum（仅实际支持项）逐一覆盖；正常参数应渲成 `name="service"`，而非一个名为 arguments 的原始 JSON 包。
3. **全部字段审计：** 每个支持字段要么进入参考 prompt，要么有显式协议语义/控制映射及测试；ID 用于关联但不必逐字进入 prompt。未知消息键、工具 wrapper 键、schema 关键字、数组/图片输入全部在 HTTP 前失败，不能静默丢弃。
4. **完整历史与 reasoning：** tools 存在时，跨多个用户轮次保留所有必需 reasoning，包括未调用工具的 assistant；工具结果续请求重新计量。不带 tools 的 reasoning 处理遵守独立已支持合同，不把无工具丢弃策略套到工具历史。
5. **disabled 仍计 tools：** 模型配置保持 disabled 不变，schema、调用和结果包装仍参加预算；enabled 配置同样不得被门禁/重试改成 disabled。
6. **预算恰好/超一边界：** 对固定计量结果构造 `estimate+reserve == limit` 可继续、超一立即失败；reserve 不重复加到容量关系；首次请求与工具续请求均断言 HTTP 次数。超限不截历史、不裁结果、不另发“简化版”请求。
7. **缺失直接失败：** 缺 reasoning（在 profile 要求的路径）、无效 arguments、孤立/重复 call ID、缺工具结果、模型没有产出正式报告或协议截断，均可见失败；不由程序补造 reasoning、调用或业务报告。
8. **Agent 真实路径替身：** mock LLM 先返回工具调用，断言实际执行获准工具，再把完整结果/调用/reasoning 传给下一次 LLM；正式结论必须来自最后一次预期模型路径。无该产物即失败，不能用确定性代码拼接替代报告。
9. **usage 与 provenance：** 流式 reasoning/tool_calls/content 分块和最终 usage 按当前 DeepSeek 文档装配；finish_reason=length 失败；估算与供应商 usage 字段分开；usage 缺失不可伪装为零。正常路径无 fallback（若将来确有 fallback，单独测其告警/计数及 provenance）。
10. **工件与离线性：** JSON/参考源码/模板摘要错、缺失、版本不符启动失败；禁 runtime 下载及 trust_remote_code；别名/profile 不匹配明确拒绝。首次实现前确认固定 tokenizer 适用证据，不把此次跨参考/词表探针当模型兼容通过。

## 来源与实验索引

以下外部来源均于 **2026-12-06** 实际读取，除明确标注的“仅发现/未审核”项；官方文档为可变页面，源码/工件另列固定 SHA。结论表中的工程建议是基于来源的推论，不冒充官方保证。

- **[S1]** [DeepSeek：Token & Token Usage](https://api-docs.deepseek.com/quick_start/token_usage/)：实际计量依据 usage，离线 ZIP 链接。
- **[S2]** [DeepSeek：Chat Completions API](https://api-docs.deepseek.com/api/create-chat-completion/)：请求字段、tools、tool_choice、max_tokens、stream usage、reasoning_tokens。
- **[S3]** [DeepSeek：Models & Pricing](https://api-docs.deepseek.com/quick_start/pricing/)：研究日 Flash-1017、1M 上下文及最大输出；不以工件 model_max_length 推导线上容量。
- **[S4]** [DeepSeek：Change Log](https://api-docs.deepseek.com/updates/)：2026-10-17 的别名升级与 2026-09-10 的版本演进。
- **[S5]** [DeepSeek-V4.1-Flash 官方模型卡](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash)：Prompt Encoding 与 Recipe 链接；由[官方发布页](https://api-docs.deepseek.com/news/news260910/)发现。另核对[官方 V4 预览发布页](https://api-docs.deepseek.com/news/news260424/)，其链接到 HF V4 集合及技术报告；未因此声称审核全部原始 V4 文件。
- **[S6]** [V4.1 encoding README](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash/blob/main/encoding/README.md)：研究时页面显示文件提交 `314113f8a7dadb388215396ba5fbee2c610a04d6`，描述工具/推理/模式与 V4 差异；main 页面可变。
- **[S7]** [固定 V4.1 encoding.py](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash/blob/314113f8a7dadb388215396ba5fbee2c610a04d6/encoding/encoding.py)，[同修订原始文件](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash/resolve/314113f8a7dadb388215396ba5fbee2c610a04d6/encoding/encoding.py?download=true)：已下载、审核相关路径并运行窄探针，摘要见正文。
- **[S8]** [固定内容摘要对应的官方 CDN ZIP](https://cdn.deepseek.com/api-docs/deepseek_v4_tokenizer.zip)：实际 ZIP 目录、Python 示例、两 JSON 及各摘要见正文。
- **[S9]** [固定官方新 Jinja](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash/blob/2cba9e42aa026125f3ed06c6d98c1db82f7ca027/chat_template.jinja)，[原始文件](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash/resolve/2cba9e42aa026125f3ed06c6d98c1db82f7ca027/chat_template.jinja?download=true)：实际下载及摘要核验，未用其替换产品模板。
- **[S10]** [第一方 deepseek-recipe 提交](https://github.com/deepseek-ai/deepseek-recipe/commit/935817c66f5d6e64838f419692545f06787e485f)：仅通过 `gh` 核对 HEAD SHA；实现读取超时，未审核其能力细节。官方组织目录经 `gh api orgs/deepseek-ai/repos --paginate` 读取；不因目录无独立 V4 GitHub 仓库而断言没有 HF 参考实现。
- **[S11]** [DeepSeek：Messages API](https://api-docs.deepseek.com/api/create-message/)：未发现 count endpoint 链接/说明。
- **[S12]** [DeepSeek：Anthropic API compatibility](https://api-docs.deepseek.com/guides/anthropic_api/)：兼容矩阵、部分客户端 max_tokens 例外；未发现 count endpoint 的公开合同。
- **[S13]** [DeepSeek：Thinking Mode](https://api-docs.deepseek.com/guides/thinking_mode/)：带 tools 时跨轮 reasoning 完整回传及 400 约束，含正文/调用/推理并存示例。
- **[S14]** [DeepSeek：Tool Calls](https://api-docs.deepseek.com/guides/tool_calls/)：非思考模式仍需 schema、assistant 调用与 tool result；Chat Completions 不支持 deferred loading。
- **[L1]** 本地第一方源码 `D:/Repo/FaultLens/src/faultlens/tokens.py`，研究日只读快照，相关行见 §2。
- **[L2]** 本地第一方源码 `D:/Repo/FaultLens/src/faultlens/model.py`，研究日只读快照。
- **[L3]** 本地第一方源码 `D:/Repo/FaultLens/src/faultlens/config.py`，研究日只读快照。
- **[L4]** 本地第一方合同 `D:/Repo/FaultLens/README.md:145–175`，研究日只读快照。
- **[L5]** `D:/Repo/FaultLens/.local/deepseek-v4/tokenizer_config.json` 与 `tokenizer.json`，研究日实际摘要校验；模板在配置第 34 行。
- **[E1]** 本次 Conda 内存探针：重新下载 ZIP、列项/摘要、只读示例源码、旧 sandbox 模板与全 JSON 对照；完整合成夹具和计数方法见 §7。真实 API 0 次。
- **[E2]** 本次 Conda 内存探针：固定 [S7] 参考源码摘要、导入限制、禁文件 IO builtins，显式 tools 映射，thinking/chat 对照；输出存在性断言及结果见 §7。未安装环境/下载权重；真实 API 0 次。
