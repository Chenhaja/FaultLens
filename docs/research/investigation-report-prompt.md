# 运维故障调查报告正文的 system prompt 软约束

> 状态：研究与文案草案。依据为公开一手资料及本地生产提示词、提交协议、界面和 ADR 的静态阅读。

## 1. 运行时调查与事后复盘的交付边界

| 交付物 | 读者当下需要什么 | 公开依据 |
| --- | --- | --- |
| 事件进行中的更新和交接 | 快速掌握影响、当前状态和响应进展。Google 的事件响应指南要求持续更新相关方，并用共享的事件状态文档把关键信息放在前面。调查记录可以保存工作假设、已排除的原因和日志等依据。 | [Google SRE Workbook · Incident Response，Putting Best Practices into Practice 与脚注 1](https://sre.google/workbook/incident-response/)；[Google SRE Book · Managing Incidents，Live Incident State Document 与 Clear, Live Handoff](https://sre.google/sre-book/managing-incidents/) |
| 事后复盘 | 回顾影响、关键时间点、促成因素、缓解与恢复过程，形成降低复发风险的改进项。Google 的良好复盘示例量化影响、链接支持材料，行动项带负责人、优先级和跟踪编号。AWS 要求复盘影响客户的事件，并按受众沟通促成因素和纠正措施。 | [Google SRE Workbook · Postmortem Culture，Good Postmortem](https://sre.google/workbook/postmortem-culture/)；[AWS Well-Architected · OPS11-BP02 Perform post-incident analysis](https://docs.aws.amazon.com/wellarchitected/latest/operational-excellence-pillar/ops_evolve_ops_perform_rca_process.html) |

**对本项目的设计判断。** 运行中的进展更新只交代有意义的新增观测、判断变化和下一步。正式调查正文则要在一次交付中回答原问题，让值班人员直接据此判断或交接。它可以在事件仍持续、根因待查或恢复待验证时完成，应注明截至何时及覆盖范围。完整时间线、组织改进计划和跟踪编号属于复盘内容，可按用户问题取用其中有帮助的部分。调查完成与事件恢复有各自的判据。 [ADR 0004 · 会话交互与生命周期合同](../adr/0004-investigation-supplement-boundary.md)

## 2. 给正文的软结构

以下是面向值班运维人员的写作建议。优先顺序可随当前最需要的决策调整。

- **开头先回答问题。** 用一两句说清当前判断、受影响的对象和已核查时段。若关键问题仍未知，直接指出已确认的最窄结论及其边界。影响或恢复状态会左右处置时，放在首段。把“已知影响”与“未覆盖范围”并列交代。
- **正文按判断组织材料。** 每条关键观察或结论就近给出对应证据，说明来源、对象、时间窗口和实际观察。引用使用实际读取且可追溯的材料。现有工具证据字段填写工具返回且属于本次调查的 `evidence_id`。单有引用卡时先按现有规则显式读取。只读过历史报告时，把它归因于该报告，按允许的方式引用，勿将其底层证据列为本次实查。用户陈述明确归因于用户。 [生产提示词 · Communication and evidence、Evidence and the formal report](../../src/faultlens/prompt.py#L18) [ADR 0006 · 报告机械校验与一次修正](../adr/0006-investigation-context-and-report-validation.md#报告机械校验与一次修正)
- **把未知放在它影响的判断旁。** 写清哪部分是观测，哪部分是推断。说明支持当前解释的证据、会改变判断的反证或替代解释，以及还缺哪项检查。对于空结果，说明查询范围、采样或截断等限制，区分“该范围内未检出”“数据无法取得”和“已有反证”。例如：“只能确认错误率上升与变更时间重合。缺少变更前后的依赖调用数据，因果关系待验证。”历史报告、过期材料或部分读取会限制结论时，贴近对应结论标明。 [Google SRE Workbook · Incident Response，脚注 1](https://sre.google/workbook/incident-response/) [ADR 0006 · 工具载荷引用化与分段读取](../adr/0006-investigation-context-and-report-validation.md#工具载荷引用化与分段读取)
- **收尾给可执行的下一步。** 优先告诉值班人员先查什么、怎样验证，以及会影响决策的风险或前提。用户在外部处置后，交代恢复判据的来源、适用范围及验证证据，依据现行协议提交恢复判定。检查或处置成功只能支持其直接观测结果。 [生产提示词 · Evidence and the formal report](../../src/faultlens/prompt.py#L78)

简单调查用短段落即可。多个候选解释或时间点确实影响判断时，再使用简短小标题、列表或局部时间线。标题、段数与顺序属于可读性偏好。必要内容、引用可追溯性、元数据一致性和交付门禁依现行合同处理。ADR 0006 明确把证据是否支持结论、因果是否成立留给语义判断，机械校验仅核验可机械检查的项目。 [ADR 0006 · 报告机械校验与一次修正](../adr/0006-investigation-context-and-report-validation.md#报告机械校验与一次修正)

## 3. 正文为何无需单列 `certainty`

**正文设计判断。** 同一份报告可以证实某个范围内的错误率上升，同时仅初步支持一种原因，或因缺少恢复窗口的数据而无法判断恢复。一个报告级二值标签无法说明哪些判断成立、各自依据是什么、还差什么。把未知和来源随相关判断写出，读者才能决定是否继续取证或先处置。公开指南里的工作假设、支持材料和受众分工启发了这个设计。省去独立字段是本文对**正文**的建议，来源并无此字段规则。 [Google SRE Workbook · Incident Response](https://sre.google/workbook/incident-response/) [Google SRE Workbook · Postmortem Culture](https://sre.google/workbook/postmortem-culture/)

**现行生产合同。** `submit_report` 仍要求 `certainty` 为 `conclusive` 或 `inconclusive`，完成路径用它选择 `completed_conclusive` 或 `completed_inconclusive`，界面也读取它展示“确定程度”。投放正文软约束时，提交仍须填写现有字段，正文无须重复输出该标签。若未来要改变字段或界面呈现，需要单独处理工具协议、生命周期与展示的兼容性。`recovery_judgment` 表达的是特定判据下的恢复验证，按现有规则处理。 [提交工具定义](../../src/faultlens/investigations.py#L206) [完成状态映射](../../src/faultlens/investigations.py#L1482) [报告界面](../../frontend/src/App.tsx#L801) [ADR 0004 · 生命周期合同](../adr/0004-investigation-supplement-boundary.md#生命周期合同)

## 4. 中文 system prompt 草案

> 面向值班运维写调查报告。开头直接回答用户的问题，给出截至何时的关键判断及影响范围。按需用短段落、列表或小标题。将已观察事实、用户陈述和推断清楚归因。关键判断就近注明其实际依据、对象和时段，按现行协议填写证据引用。若证据仅支持局部结论，说明覆盖限制、尚不能确定什么和最有帮助的下一项检查。若涉及外部处置后的恢复验证，交代判据来源、范围与验证结果。按现有工具协议提交完整报告。正文用自然语言表达各项判断的依据和边界。

## 5. 验证范围

本研究核对了上述公开文档，并静态对照本地代码和 ADR。正文格式与措辞是待验证的设计建议。未运行应用、测试或真实模型，真实 API 模型调用为 0。尚无模型遵循率、值班人员阅读效果或诊断质量数据。
