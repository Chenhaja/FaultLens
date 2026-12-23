# OpenSRE 源码导读

目标是快速理解 OpenSRE 如何完成一次故障调查，以及它如何把工具、证据、上下文和提示词组织在一起。

## 一、先建立整体模型

OpenSRE 是一个共享 Agent Harness 的 ReAct 系统。交互式 Shell、Gateway、headless API 都走同一套 turn engine。

```mermaid
flowchart TD
    U[用户问题或告警] --> S[Surface / Gateway]
    S --> O[turns.orchestrator.run_turn]
    O --> T[TurnSnapshot + action_driver]
    T --> P[PromptEnvelope + 工具目录]
    P --> R[core.agent.ReactLoop]
    R --> L[LLM]
    L --> X[core.tool.execute_tool_calls]
    X --> V[tools / integrations]
    V --> E[结构化工具结果 + Evidence]
    E --> R
    R --> A[带证据的最终回答]
```

目录职责可以先记成四层。

- `surfaces/` 和 `gateway/` 接收用户输入、负责展示和传输。
- `core/agent_harness/` 组装一次 turn，维护会话和提示词。
- `core/agent/` 只负责 think → call tools → observe 的 ReAct 循环。
- `tools/` 与 `integrations/<vendor>/tools/` 提供 Agent 可调用能力，后者包含厂商 API 和凭据边界。

入口和架构约束见 [`main.py`](../../.local/opensre/main.py)、[`docs/ARCHITECTURE.md`](../../.local/opensre/docs/ARCHITECTURE.md) 和 [`core/agent_harness/AGENTS.md`](../../.local/opensre/core/agent_harness/AGENTS.md)。

## 二、一次请求如何运行

1. `main.py` 进入 `surfaces.entrypoint`。CLI、交互式 Shell、Gateway 在进程启动时完成 capability 注册。
2. `core.agent_harness.turns.orchestrator.run_turn` 建立 prompt recorder、trace、自动压缩检查，并从 session 创建不可变的 `TurnSnapshot`。
3. `action_driver` 解析本轮工具、集成和提示词。自然语言请求进入 LLM 选择工具，显式 `!shell` 和 `/slash` 走受控的显式命令路径。
4. `core.agent.react_loop.ReactLoop` 循环调用模型。模型没有工具调用时才尝试结束，有工具调用时交给 `execute_tool_calls`，结果再回到下一轮模型请求。
5. 最终文本、工具结果、工具调用历史和 context digest 写回会话。Gateway 和 Shell 都通过同一个 `TurnRunner` / `HeadlessAgent` 复用这条路径。

关键源码是 [`orchestrator.py`](../../.local/opensre/core/agent_harness/turns/orchestrator.py)、[`action_driver.py`](../../.local/opensre/core/agent_harness/turns/action_driver.py)、[`react_loop.py`](../../.local/opensre/core/agent/react_loop.py) 和 [`turn_runner.py`](../../.local/opensre/infrastructure/turn_host/turn_runner.py)。

## 三、根因定位流程

OpenSRE 的通用调查不是一个固定的 DAG，而是让同一个 ReAct Agent 根据当前已注册工具逐步取证。README 将它概括为：读取失败检查、日志、提交和部署，再关联日志、指标、Trace，测试假设，最后给出证据链接的结论。

### Runbook 约束

当问题带有组织内 Runbook 时，工作流技能要求：

1. 有 URL 时，先调用 `load_runbook_guidance(runbook_url=...)`。
2. 没有 URL 时，只用精确的 `alertname`、`service` 和 `labels` 做 manifest 匹配。
3. Runbook 返回后，才选择后续诊断工具。Runbook 是调查指导，不是权限或安全策略的覆盖物。
4. `ambiguous` 必须让用户选择。`not_found` 或 `unavailable` 可以继续普通调查，但不能声称遵循了 Runbook。
5. 最终回答分开写 Runbook guidance 和 live observed facts，并带上不可变 URL、revision 和截断状态。

实现位于 [`investigating-incidents-with-runbooks/SKILL.md`](../../.local/opensre/core/agent_harness/prompts/skills/investigating-incidents-with-runbooks/SKILL.md) 和 [`runbook_guidance_tool/tool.py`](../../.local/opensre/tools/system/runbook_guidance_tool/tool.py)。这个工具会先解析受信任 source，再走显式 URL 或精确 catalog selection，返回 `loaded`、`not_found`、`ambiguous`、`unavailable` 四种状态。结果中保留 `source_name`、`repository`、`document_id`、`path`、`revision`、`url`、`match_reason` 等 provenance。

### GitHub CI 根因定位

CI 修复路径更具体，核心步骤是：

1. `gather_ci_fix_context` 读取 PR 元数据、head SHA、merge state 和 `statusCheckRollup`。
2. 只保留真正失败的 checks，解析 Actions run/job URL，并读取失败日志。
3. `_log_excerpt` 优先保留 `error`、`failed`、`failure`、`traceback`、`exception` 附近的窗口，每项最多 7000 字符，任务总日志最多 18000 字符。
4. `build_fix_task` 将 PR、分支、SHA、失败 checks、日志片段和修复约束交给 coding agent。约束包括最小修改、不要静默或跳过测试、不要 commit/push，并尽可能执行最小本地验证。
5. repair loop 把初始失败 SHA、失败 run URL、每次 attempt、coding agent 输出、changed files、修复 SHA 和通过 run 持久化到 `RepairStore`。
6. 只有 CI 通过且当前 PR head 仍等于本次验证的 `fixed_sha`，才把修复归因给本次运行。其他人之后推送了新 commit 时，报告会写成 `Not attributed`。

代码入口是 [`ci_fix/context.py`](../../.local/opensre/integrations/github/tools/ci_fix/context.py)、[`ci_repair_loop/worker.py`](../../.local/opensre/integrations/github/tools/ci_repair_loop/worker.py) 和 [`ci_repair_run/root_cause.py`](../../.local/opensre/integrations/github/tools/ci_repair_run/root_cause.py)。

这个设计的重点是“结论必须能从运行记录复算”。`root_cause_analysis` 只使用 store 中的 observed evidence 生成 `What failed / Root cause / Fix / Verification`，未验证时不补造修复链接，也不把当前 head 自动当成本次修复。

## 四、工具系统怎么设计

工具通过 `@tool` 装饰器注册为统一的 `RegisteredTool`。工具元数据不只是名称和 schema，还包括：

- `input_schema`、`output_schema`：模型调用和结果校验的契约。
- `side_effect_level`：`NONE`、`READ_ONLY`、`MUTATING`、`EXTERNAL`。
- `role`：`ACTION`、`BOOKKEEPING`、`TURN_ENDING`，决定能否和其他调用同批运行，以及是否结束当前 turn。
- `surfaces`、`availability`、`requires`：决定工具在哪种宿主和集成状态下可见。
- `evidence_mapper`：把工具返回映射成结构化证据，保留来源和重复调用编号。

`execute_tool_calls` 会先做公开 schema 校验，再根据工具的并发安全属性决定串行或并行执行。遇到菜单类 `TURN_ENDING` 工具时，未开始的后续调用会被标记为 skipped。工具异常会转成统一的 structured error，并进入 trace 和 analytics。

工具发现由 [`tools/registry.py`](../../.local/opensre/tools/registry.py) 和 [`tools/registry_discovery.py`](../../.local/opensre/tools/registry_discovery.py) 负责。厂商工具放在 `integrations/<vendor>/tools`，系统工具放在 `tools/system`，Agent 只通过 registry 看到它们。

## 五、上下文管理

上下文管理有三个层面。

### 会话历史

每轮会话保存用户消息、assistant 的 tool call batch、每个 tool result 和最终回复。`TurnEvidence` 会保留模型实际收到的 user message，以及在同一 provider/model 下可重放的 provider message。后续请求优先重放结构化历史，无法匹配时才退化成普通文本。

### 工具目录

`ShownTools` 让工具列表在一个会话中只追加、不重排、不改写已经展示过的描述。这样 provider 的缓存前缀不会因为工具列表抖动而失效。

### Token 预算

`enforce_context_budget` 先估算 system、工具 schema 和消息 token。超限时按价值替换低价值 tool result 为 stub，随后删除已经 stub 的老 exchange，最后才按 head/tail 策略截断大文本。工具调用仍保留在历史中，模型知道结果被裁剪，可以重新调用工具。

相关代码见 [`turn_evidence.py`](../../.local/opensre/core/state/turn_evidence.py)、[`shown_tools.py`](../../.local/opensre/core/state/shown_tools.py)、[`structured_history.py`](../../.local/opensre/core/agent_harness/turns/structured_history.py) 和 [`context_budget.py`](../../.local/opensre/core/context_budget.py)。

## 六、提示词设计

提示词不是一个巨大字符串，而是 `PromptEnvelope` 中的结构化 blocks。每个 block 有 id、kind、tier、provenance 和优先级。

- `STABLE`：系统提示词、目标内核、工具使用规则等，尽量保持字节不变。
- `CONTEXT` / `VOLATILE`：集成、仓库、workspace knowledge、长期记忆等会在会话中变化的内容。
- `EPHEMERAL`：当前 skill、当前任务计划、turn facts、用户选择和恢复提示，只属于本轮。

变化的 session context 不直接塞回稳定 system prompt，而是通过 user message 携带。`session_context_to_send` 用 digest 判断已重放的历史是否已经带过同一段上下文，避免重复发送。

提示词规则反复强调四点：

1. 用户目标是 finish line，工具运行本身不是完成。
2. 结论要基于已观察到的证据，不能因为一个工具成功返回就宣布根因已确认。
3. 优先修复根因，验证修复结果，再报告链接和状态。
4. 工具、技能、任务计划和回答中的 provenance 要保持可追溯。

提示词装配入口是 [`prompts/action/assemble.py`](../../.local/opensre/core/agent_harness/prompts/action/assemble.py)，基础系统提示词是 [`opensre_system_prompt.md`](../../.local/opensre/core/agent_harness/prompts/opensre_system_prompt.md)，通用规则在 [`prompts/rules.py`](../../.local/opensre/core/agent_harness/prompts/rules.py)。

## 七、建议的阅读顺序

如果继续深入，建议按下面顺序读：

1. [`docs/ARCHITECTURE.md`](../../.local/opensre/docs/ARCHITECTURE.md) 先看层次和依赖边界。
2. [`core/agent_harness/turns/orchestrator.py`](../../.local/opensre/core/agent_harness/turns/orchestrator.py) 看一次 turn 的外层生命周期。
3. [`core/agent_harness/turns/action_driver.py`](../../.local/opensre/core/agent_harness/turns/action_driver.py) 看工具、prompt、history 如何汇合。
4. [`core/agent/react_loop.py`](../../.local/opensre/core/agent/react_loop.py) 看模型循环、停止条件、取消和迭代上限。
5. [`core/tool/execution.py`](../../.local/opensre/core/tool/execution.py) 看工具 schema、并发、turn-ending 和错误处理。
6. [`tools/system/runbook_guidance_tool/tool.py`](../../.local/opensre/tools/system/runbook_guidance_tool/tool.py) 看通用调查中的受信任 Runbook 边界。
7. [`integrations/github/tools/ci_fix/context.py`](../../.local/opensre/integrations/github/tools/ci_fix/context.py) 和 [`ci_repair_run/root_cause.py`](../../.local/opensre/integrations/github/tools/ci_repair_run/root_cause.py) 看一条完整的 CI 根因和验证链。

### 一句话总结

OpenSRE 的核心不是“让 LLM 猜根因”，而是让 LLM 在一个受控的 ReAct 循环中调用有 schema、有副作用声明、有证据映射的工具，并用可重放的会话上下文和分层提示词维持调查连续性，最终只报告能被运行记录和实时状态共同验证的结论。
