'use strict';

const WINDOW = '2026-12-02 · 14:20—14:40 UTC+8';
const evidence = {
  E01: { title: '请求延迟与连接等待同步抬升', source: '示例指标库 / metrics-demo', target: 'checkout-api · demo', window: WINDOW, query: 'service="checkout-api", env="demo" · P95 / pool.waiting', detail: '14:31 起，P95 从 320 ms 升至 2.84 s；连接等待数由 0 增至 34。CPU 维持 41%。时间相关不证明因果。', limit: '20 个一分钟聚合点；折线为固定示意，不能代表逐请求分布。', reference: 'fixture://metrics/checkout/p95-1420', processing: '一分钟聚合；延迟单位秒、等待数单位个；保存于演示时刻 14:42。', chart: true },
  E02: { title: '连接获取超时样本', source: '示例日志库 / logs-demo', target: 'checkout-api · demo', window: WINDOW, query: 'service="checkout-api" AND code="POOL_TIMEOUT"', detail: '14:32:08 WARN pool.acquire timeout=2000ms\n14:32:10 WARN active=40 idle=0 waiting=34\n14:32:11 ERROR request_failed code=POOL_TIMEOUT', limit: '27 条匹配中的 3 条固定脱敏片段；不能据此计算整体错误率。', reference: 'fixture://logs/checkout/pool-timeout', processing: '按错误码过滤、脱敏及截断；计数单位条；保存于演示时刻 14:43。' },
  E03: { title: '单条慢请求的连接获取耗时', source: '示例调用链库 / traces-demo', target: 'checkout-api · demo', window: '2026-12-02 · 14:32—14:33 UTC+8', query: 'service.name="checkout-api" · trace_id=demo-8f2a', detail: 'POST /checkout  2910 ms\n  pool.acquire   2360 ms (81%)\n  db.query        180 ms\n  serialize        34 ms', limit: '仅一条慢请求、四个 span 摘要；可能遗漏其他慢路径，不能外推所有请求。', reference: 'fixture://traces/demo-8f2a', processing: '保留耗时摘要，单位毫秒，不含请求体；保存于演示时刻 14:43。' }
};
const investigations = {
  'inv-024': { window: WINDOW, evidenceIds: ['E01', 'E02', 'E03'], steps: fixtureSteps(true), execution: fixtureExecution(true), title: '结账请求为什么变慢了？', target: 'checkout-api', status: '调查中', running: true, updated: '12 月 2 日 14:43', conversation: 'checkout', progress: '已核对 3 类材料 · 待核对配置与连接持有时长', judgment: '连接获取等待是当前优先核对方向，根因尚未确认。', explanation: '固定样本中，延迟与连接等待同步上升，且一条慢请求的 81% 耗时位于连接获取段。这支持优先检查连接池，不足以认定配置变更、连接泄漏或数据库性能是根因。', next: '核对 14:28 前后连接池配置差异，以及连接持有时长。', unknowns: ['14:28 前后是否发生配置变更？尚未取得审计材料。', '连接等待由容量不足、连接持有过久还是下游变慢引起？缺少对照。', '用户影响与恢复情况尚不明确，未执行任何处置或恢复验证。'] },
  'inv-023': { window: WINDOW, evidenceIds: ['E01', 'E02', 'E03'], steps: fixtureSteps(false), execution: fixtureExecution(false), title: '现有材料能确定连接池是根因吗？', target: 'checkout-api', status: '报告已完成 · 结论不明确', running: false, updated: '12 月 2 日 14:44', conversation: 'review', progress: '报告已交付 · 保留证据缺口', judgment: '现有材料不足以确定根因，只能定位到连接获取等待。', explanation: '报告保留了已知观察与取证缺口，没有把时序相关写成因果结论。配置审计、连接持有时长和多请求对照仍然缺失；这是固定案例的另一份独立报告，用于演示交付边界，不代表新一轮执行。', next: '如需继续取证，应明确发起关联新调查，不静默重开本报告。', unknowns: ['缺少配置审计和连接持有时长，无法排除其他原因。', '单条 trace 的查询耗时不高，不能证明所有 SQL 正常。', '未取得处置后窗口，恢复验证为证据不足。'] }
};
const conversations = {
  status: { title: '了解 checkout-api 的状态', description: '直接提问、查看有界指标，不必先发起调查。', draft: '', messages: [], updated: '固定演示入口' },
  checkout: { title: '排查结账请求变慢', description: '关联调查 INV-024 · 运行中补充留在同一会话。', investigation: 'inv-024', draft: '', messages: fixtureMessages('inv-024', true), updated: '12 月 2 日 14:43' },
  review: { title: '复核现有调查报告', description: '关联调查 INV-023 · 报告已完成，不代表故障恢复。', investigation: 'inv-023', draft: '', messages: fixtureMessages('inv-023', false), updated: '12 月 2 日 14:44' }
};
const positions = new Map();
const executionExpansion = new Map();
let currentRoute = '';
let currentConversation = null;
let nextConversation = 1;
let evidenceOpener = null;
const viewport = document.querySelector('#viewport');
const pageHeader = document.querySelector('#page-header');
const composerArea = document.querySelector('#composer-area');
const input = document.querySelector('#message-input');
const latest = document.querySelector('#latest');
const dialog = document.querySelector('#evidence-dialog');
const investigationDialog = document.querySelector('#investigation-dialog');
let investigationOpener = null;
let nextInvestigation = 1;

/** 返回仅属于预置案例的检查记录，新调查不调用此函数。 */
function fixtureSteps(running) {
  return [
    { title: '确认延迟从何时开始变化', result: '14:31 起，P95 与连接等待数同步抬升；CPU 未同步升高。', evidence: 'E01', next: '对照连接获取阶段，不能仅凭时序确认因果。' },
    { title: '检查是否出现连接获取超时', result: '固定日志片段出现 POOL_TIMEOUT；活跃连接 40、空闲连接 0。', evidence: 'E02', next: '检查慢请求中的等待分布，日志样本不能代替整体错误率。' },
    { title: '定位单条慢请求的耗时', result: '该样本中连接获取耗时 2360 ms，占请求总耗时 81%。', evidence: 'E03', next: '补齐多请求对照，避免把单条样本外推为全部流量。' },
    { title: running ? '待核对：配置与连接持有时长' : '报告边界：记录缺口，未继续取证', result: '尚未取得审计材料，不能确定连接池配置是根因。', next: running ? '核对 14:28 前后连接池配置差异，以及连接持有时长。' : '如需继续取证，应明确发起关联新调查，不静默重开本报告。' }
  ];
}

/** 预置按时间排列的聊天记录，每条进展只关联自己的轮次。 */
function fixtureMessages(id, running) {
  return [
    { type: 'local', text: 'checkout-api 从 14:31 起结账变慢了，请帮我查一下原因。', receipt: '固定历史消息 · 14:40' },
    { type: 'progress', id, round: 1, time: '14:42', text: '我核对了指标和错误日志：延迟与连接等待同时升高，日志中也出现连接获取超时。目前只能把连接等待列为优先检查方向，还不能确认根因。接下来会看慢请求的耗时分布。' },
    { type: 'local', text: '14:28 前后可能调整过连接池配置，能一起核对吗？', receipt: '固定历史补充 · 14:42 · 用户陈述，不是现场证据' },
    { type: 'progress', id, round: 2, time: running ? '14:43' : '14:44', text: running ? '这条慢请求有 81% 的时间花在获取连接上，但单条样本不能代表全部请求。你提到的配置调整仍待审计材料核实；现在还缺配置差异和连接持有时长，暂时不能判断是容量不足还是连接被占用过久。' : '我看了慢请求样本，等待主要出现在连接获取阶段。但还缺配置审计和连接持有时长，无法证实你提到的配置调整就是原因。报告已完成，保留这些缺口；这不代表故障已恢复，也没有重新执行调查。' }
  ];
}

/** 返回预置执行历史，仅保存工具标识及路线引用，不复制报告或证据。 */
function fixtureExecution(running) {
  return [
    { round: 1, type: 'tool', tool: 'metrics.query', evidence: 'E01', step: 0, state: 'success' },
    { round: 1, type: 'tool', tool: 'logs.search', evidence: 'E02', step: 1, state: 'success' },
    { round: 2, type: 'tool', tool: 'traces.get', evidence: 'E03', step: 2, state: 'success' },
    { round: 2, type: 'analysis', step: 3, state: 'success' },
    { round: 2, type: running ? 'waiting' : 'report', state: running ? 'waiting' : 'success' }
  ];
}

/** 只渲染当前回答所属的工具、分析和证据，折叠状态属于阅读状态。 */
function roundProcess(message) {
  const item = investigations[message.id];
  const events = item.execution.filter(event => event.round === message.round);
  const ids = [...new Set(events.filter(event => event.state === 'success').map(event => event.evidence || item.steps[event.step]?.evidence).filter(Boolean))];
  const block = el('details', 'process');
  block.dataset.round = String(message.round);
  const key = `${message.id}:round:${message.round}`;
  block.open = executionExpansion.get(key) ?? false;
  block.addEventListener('toggle', () => executionExpansion.set(key, block.open));
  const state = events.at(-1)?.state;
  const labels = { running: '查询中', success: '本轮已完成', failed: '查询失败', waiting: '等待材料' };
  block.append(el('summary', '', `查看调查过程与依据 · ${labels[state] || '待开始'} · ${ids.length} 条证据`));
  const body = el('div', 'processbody');
  if (!events.length) body.append(el('p', 'small', '尚未执行工具或分析，没有证据。'));
  for (const event of events) {
    const row = el('div', `execution-event ${event.state}`);
    const step = event.step === undefined ? null : item.steps[event.step];
    const title = event.type === 'tool' ? event.tool : ({ analysis: '阶段分析', waiting: '等待补充材料', report: '交付报告' })[event.type];
    row.append(el('div', 'execution-title', `${title} · ${labels[event.state]}`));
    if (event.type === 'tool') {
      const source = evidence[event.evidence];
      row.append(el('p', 'small', `${source.target} / ${source.window}`), el('pre', '', source.query));
      if (event.state === 'success') {
        row.append(el('p', '', step.result));
        if (source.chart) row.append(chart());
        row.append(evidenceButton(event.evidence));
      } else row.append(el('p', '', event.state === 'failed' ? '固定超时：未取得结果，没有生成证据或替代判断。' : '固定查询进行中，尚无结果或证据。'));
    } else if (event.type === 'analysis') row.append(el('p', '', step.result), el('p', 'next', step.next));
    else if (event.type === 'report') row.append(el('p', 'small', '已交付有界报告，完成不代表恢复。'), link('查看独立调查成果 →', `#/investigations/${message.id}`));
    else row.append(el('p', 'small', '尚缺配置审计与连接持有时长。打开会话不会重新执行。'));
    body.append(row);
  }
  block.append(body);
  return { block, ids };
}

/** 用自然语言进展作为回答主体，引用打开本轮依据与统一证据图表。 */
function progressMessage(message) {
  const node = messageNode('assistant', message.text, `FaultLens · ${message.time || '本页模拟'} · 调查进展`);
  node.dataset.round = String(message.round);
  node.dataset.investigation = message.id;
  const { block, ids } = roundProcess(message);
  const refs = el('div', 'references');
  for (const id of ids) {
    const ref = evidenceButton(id);
    ref.addEventListener('click', () => { block.open = true; });
    refs.append(ref);
  }
  node.append(refs, block, link('查看完整调查 →', `#/investigations/${message.id}`, 'reference-link'));
  return node;
}

/** 将非产品模拟控件收进独立的默认折叠控制台，不混入聊天正文。 */
function demoConsole(id) {
  const item = investigations[id];
  const controls = el('details', 'execution-controls');
  controls.dataset.execution = id;
  controls.open = executionExpansion.get(`${id}:console`) ?? false;
  controls.addEventListener('toggle', () => executionExpansion.set(`${id}:console`, controls.open));
  controls.append(el('summary', '', '演示控制台 · 非产品 UI'), el('p', 'small', '每次点击仅推进一个固定阶段，无后台任务。工具结果更新所属回答；后续分析形成新回答，并标记此前补充已纳入演示，不把用户陈述当作证据。'));
  const last = item.execution.at(-1);
  if (item.running) {
    controls.append(button(last ? '演示执行下一步' : '开始模拟执行', () => advanceExecution(id)));
    if (last?.type === 'tool' && last.state === 'running') controls.append(button('演示查询失败（固定超时）', () => advanceExecution(id, true)));
  } else controls.append(el('p', 'small', `本次演示已结束 · ${item.status}，不会重放。`));
  return controls;
}

/** 显式推进有限固定案例，只有取证成功后才开放证据，失败直接结束。 */
function advanceExecution(id, fail = false) {
  const item = investigations[id];
  if (conversations[currentConversation]?.investigation !== id || !item.running || !id.startsWith('inv-local-')) throw new Error('不能推进此调查');
  const last = item.execution.at(-1);
  if (fail && !(last?.type === 'tool' && last.state === 'running')) throw new Error('当前不是可演示失败的工具步骤');
  const follow = nearBottom();
  const conversation = conversations[currentConversation];
  let response = conversation.messages.findLast(message => message.type === 'progress' && message.id === id);
  // 工具完成仍更新原回答；分析和交付各自开启后续回答，避免累计进一条消息。
  if (last && last.state !== 'running') {
    response = { type: 'progress', id, round: response.round + 1, text: '' };
    for (const message of conversation.messages) {
      if (message.pending === id) {
        message.receipt = '已纳入本轮固定演示 · 仅确认接收，未验证陈述，不是现场证据。';
        delete message.pending;
      }
    }
    conversation.messages.push(response);
  }
  if (!last) {
    item.execution.push({ round: response.round, type: 'tool', tool: 'metrics.query', evidence: 'E01', step: 0, state: 'running' });
    response.text = '我开始查询这个固定窗口的服务指标。现在还没有查询结果，暂时不能判断原因。';
    item.status = '工具运行中（模拟）';
    item.progress = '固定指标查询已开始 · 尚无结果';
    item.explanation = '模拟查询尚未完成，不能据此形成判断。';
    item.next = '点击演示执行下一步，完成固定指标取证，或显式演示查询失败。';
  } else if (last.type === 'tool' && last.state === 'running') {
    last.state = fail ? 'failed' : 'success';
    response.text = fail ? '这次指标查询超时了，没有取得结果，也没有生成证据。我已停止这次演示调查，没有用旧材料替代本次结果。' : '指标快照已保存：P95 与连接等待同步升高，CPU 没有同步升高。这只是观察结果；下一轮会整理这些材料能支持什么、还缺什么。';
    if (fail) {
      item.running = false;
      item.status = '执行失败（模拟）';
      item.progress = '固定指标查询超时 · 未交付报告';
      item.explanation = '演示失败：指标库超时，未取得任何结果。没有生成证据或替代判断。';
      item.next = '本次演示已结束；如需再演示，请明确发起新调查。';
    } else {
      item.evidenceIds.push('E01');
      item.steps.push(fixtureSteps(true)[0]);
      item.status = '取证完成 · 待分析（模拟）';
      item.progress = '已完成 1 类固定指标取证 · 尚未分析';
      item.explanation = '已保存固定指标快照，尚未执行阶段分析；观察结果见调查路线。';
      item.next = '点击演示执行下一步，展示基于已取得指标的对外分析摘要。';
    }
  } else if (last.type === 'tool' && last.state === 'success') {
    item.judgment = '指标显示延迟与连接等待同步升高；仅凭相关性无法确定根因。';
    item.explanation = '已取得的 E01 显示 P95 与连接等待同步抬升、CPU 未同步升高。只能提出连接等待方向，尚无日志、调用链、配置审计或恢复窗口。';
    item.next = '交付有界报告，明确标注尚缺日志、调用链与配置材料，不继续虚构取证。';
    item.steps.push({ title: '基于指标整理对外分析', result: item.judgment, evidence: 'E01', next: item.next });
    item.execution.push({ round: response.round, type: 'analysis', step: 1, state: 'success' });
    response.text = '我把目前的指标对齐看了一下，连接等待值得优先检查，但时间相关不等于因果。还没有日志、调用链或配置审计，不能把连接池配置认定为根因。此前补充只作为未验证背景，本轮没有新增取证。';
    item.status = '分析已完成 · 待交付（模拟）';
    item.progress = '已整理指标依据与缺口 · 尚未交付报告';
    item.unknowns = ['未取得日志、调用链和配置审计，无法确定根因。', '没有处置后窗口，影响范围与恢复状态均未确认。'];
  } else if (last.type === 'analysis') {
    item.execution.push({ round: response.round, type: 'report', state: 'success' });
    response.text = '这次有界报告已交付：目前只能定位到连接获取等待，根因仍不明确。报告保留了日志、调用链与配置材料的缺口，没有进行处置或恢复验证。你可以从关联调查入口查看成果。';
    item.status = '报告已完成 · 结论不明确（模拟）';
    item.running = false;
    item.progress = '报告已交付 · 仅含本次固定指标取证及证据缺口';
    item.next = '如需继续取证，请明确发起新调查；报告完成不代表恢复。';
  } else throw new Error('不存在后续固定演示步骤');
  item.updated = `本页演示 · ${item.status}`;
  conversations[currentConversation].description = `关联调查 ${id.toUpperCase()} · ${item.status}`;
  renderRoute();
  afterAppend(follow);
  const nextControl = document.querySelector(`[data-execution="${id}"] button`);
  (nextControl || document.querySelector('#start-investigation')).focus({ preventScroll: true });
  document.querySelector('#announcement').textContent = `固定模拟：${item.status}，未调用真实工具。`;
}

/** 按调查 ID 从唯一真源即时生成只读摘要，不改变当前执行关联。 */
function investigationSummary(id, label = '引用调查 · 只读') {
  const item = investigations[id];
  const block = el('section', 'investigation-summary');
  block.dataset.investigation = id;
  const top = el('div', 'row-top');
  top.append(el('h3', '', item.title), el('span', 'badge', item.status));
  block.append(el('div', 'message-label', `${label} / ${id.toUpperCase()}`), top,
    el('p', '', item.judgment), el('p', 'small', `${item.target} · demo / ${item.window}`),
    link('查看完整调查 →', `#/investigations/${id}`, 'reference-link'));
  return block;
}

/** 判断本会话是否拥有尚未结束的调查，引用不参与执行状态判断。 */
function hasUnfinishedInvestigation(item) {
  return Boolean(item.investigation && investigations[item.investigation].running);
}

/** 检查源关联和消息引用，避免同一会话重复引用同一调查 ID。 */
function hasInvestigationReference(item, id) {
  return item.investigation === id || item.messages.some(message => ['reference', 'progress'].includes(message.type) && message.id === id);
}

/** 准备原生选择弹窗，保留打开入口以便取消后恢复键盘焦点。 */
function prepareInvestigationDialog(title, opener) {
  investigationOpener = opener;
  document.querySelector('#investigation-dialog-title').textContent = title;
  const body = document.querySelector('#investigation-dialog-body');
  body.replaceChildren();
  return body;
}

/** 明确展示固定模拟范围，不从自由输入推导问题或生成业务判断。 */
function openStartInvestigation(event) {
  const item = conversations[currentConversation];
  if (hasUnfinishedInvestigation(item)) return;
  const body = prepareInvestigationDialog('确认发起本地演示调查', event.currentTarget);
  body.append(el('p', '', '固定模拟流程：确认后仅建立待开始记录；没有后台任务，不查询新数据，不自动推进或生成结论。'),
    el('p', '', '目标 / checkout-api · demo'), el('p', '', '预置问题 / 结账请求为什么变慢了？'),
    el('p', '', `时间窗口 / ${WINDOW}`),
    el('p', 'small', '不使用输入框内容；建立时无证据、无结论。之后可显式推进有限的固定指标取证、分析与报告演示；不会自动推进。刷新后本地记录清空。'),
    button('确认建立本地演示调查', confirmStartInvestigation, 'primary'));
  investigationDialog.showModal();
}

/** 确认后建立独立空调查，旧报告保留为只读引用，不并行启动。 */
function confirmStartInvestigation() {
  const item = conversations[currentConversation];
  if (hasUnfinishedInvestigation(item)) throw new Error('本会话已有未结束调查');
  const id = `inv-local-${nextInvestigation++}`;
  investigations[id] = {
    title: '结账请求为什么变慢了？', target: 'checkout-api', window: WINDOW,
    status: '待开始（模拟）', running: true, updated: '本页刚刚建立', conversation: currentConversation,
    progress: '仅建立本地演示记录 · 尚未执行检查', judgment: '尚无判断。',
    explanation: '待开始（模拟）：没有查询数据、收集证据或执行分析。',
    next: '在关联会话中点击开始模拟执行；未点击前没有执行记录、证据或判断。',
    unknowns: ['尚未执行检查，原因、影响与恢复状态均未确认。'], steps: [], evidenceIds: [], execution: []
  };
  const follow = nearBottom();
  item.investigation = id;
  item.messages.push({ type: 'local', text: '请调查 checkout-api 在示例窗口内结账变慢的原因。', receipt: '你 · 确认固定模拟范围后发起' },
    { type: 'progress', id, round: 1, text: '我已建立这次调查，尚未开始取证。接下来会先检查服务指标；目前没有证据或判断。' });
  item.description = `关联调查 ${id.toUpperCase()} · 待开始（模拟）`;
  item.updated = '本页刚刚建立';
  investigationDialog.close();
  renderRoute();
  afterAppend(follow);
  document.querySelector('#announcement').textContent = '已建立本地演示调查，待开始，无证据、无判断。';
  document.querySelector('#start-investigation').focus({ preventScroll: true });
}

/** 提供可取消且去重的调查选择；选择只保存 ID，不重跑或覆盖当前执行。 */
function openReferenceInvestigation(event) {
  const item = conversations[currentConversation];
  const body = prepareInvestigationDialog('选择引用已有调查', event.currentTarget);
  body.append(el('p', 'small', '只读引用当前摘要，不重跑、不查询新数据，也不改变本会话当前调查。'));
  for (const [id] of Object.entries(investigations)) {
    const row = el('div', 'reference-choice');
    const exists = hasInvestigationReference(item, id);
    const choose = button(exists ? '已关联或已引用' : '引用这份调查', () => {
      // 引用仅存 ID，内容始终由摘要组件读取调查真源。
      if (hasInvestigationReference(item, id)) return;
      const follow = nearBottom();
      item.messages.push({ type: 'reference', id });
      document.querySelector('#messages').append(investigationSummary(id));
      investigationDialog.close();
      document.querySelector('#announcement').textContent = '已添加只读引用，未执行调查或查询。';
      afterAppend(follow);
    });
    choose.disabled = exists;
    row.append(investigationSummary(id), choose);
    body.append(row);
  }
  investigationDialog.showModal();
}

/** 关闭操作弹窗，原生 Esc 同样可取消且不改变数据。 */
function cancelInvestigationDialog() { investigationDialog.close(); }

/** 操作弹窗关闭后恢复仍存在的入口焦点。 */
function restoreInvestigationFocus() {
  if (investigationOpener?.isConnected) investigationOpener.focus({ preventScroll: true });
  investigationOpener = null;
}


/** 创建安全文本节点，所有动态内容均不解释为 HTML。 */
function el(tag, className = '', text = '') {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text) node.textContent = text;
  return node;
}

/** 创建原生链接，保留键盘及浏览器历史行为。 */
function link(text, href, className = '') {
  const node = el('a', className, text);
  node.href = href;
  return node;
}

/** 创建明确标注用途的本地操作按钮。 */
function button(text, action, className = 'quiet') {
  const node = el('button', className, text);
  node.type = 'button';
  node.addEventListener('click', action);
  return node;
}

/** 创建同一证据对象的入口，不复制证据权威内容。 */
function evidenceButton(id) {
  const node = el('button', 'evidence-link', `${id} · ${evidence[id].title}`);
  node.type = 'button';
  node.dataset.evidence = id;
  return node;
}

/** 绘制固定指标小图，不发起网络查询。 */
function chart() {
  const block = el('div', 'metric');
  const heading = el('div', 'metric-top');
  heading.append(el('span', '', '请求延迟 P95'), el('strong', '', '2.84 s'));
  block.append(heading);
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('viewBox', '0 0 500 90');
  svg.setAttribute('class', 'chart');
  svg.setAttribute('role', 'img');
  svg.setAttribute('aria-label', '固定模拟：P95 从 320 毫秒升至 2.84 秒，14:31 开始抬升。');
  for (const y of [15, 45, 75]) {
    const line = document.createElementNS(svg.namespaceURI, 'line');
    line.setAttribute('x1', '0'); line.setAttribute('x2', '500');
    line.setAttribute('y1', String(y)); line.setAttribute('y2', String(y));
    svg.append(line);
  }
  const path = document.createElementNS(svg.namespaceURI, 'polyline');
  path.setAttribute('points', '0,77 26,76 52,78 78,74 104,76 130,75 156,78 182,73 208,76 234,70 260,39 286,44 312,25 338,32 364,17 390,25 416,13 442,20 470,14 500,17');
  svg.append(path);
  const labels = el('div', 'chart-labels');
  labels.append(el('span', '', '14:20 · 基线 320 ms'), el('span', '', '14:40 · UTC+8'));
  block.append(svg, labels);
  return block;
}

/** 生成统一文档标题，避免多层卡片容器。 */
function heading(kicker, title, subtitle) {
  const block = el('div');
  block.append(el('div', 'eyebrow', kicker), el('h1', '', title));
  if (subtitle) block.append(el('p', 'subtitle', subtitle));
  return block;
}

/** 创建裸排章节，并保持语义化标题结构。 */
function section(title) {
  const node = el('section', 'document-section');
  node.append(el('h2', '', title));
  return node;
}

/** 展示可独立访问的会话列表，不要求关联调查。 */
function renderConversationList(doc) {
  doc.append(heading('CONVERSATIONS', '会话', '问一个状态问题，或继续已有的讨论。'));
  const top = el('div', 'list-heading');
  top.append(el('p', 'subtitle', '普通提问不会自动创建调查。'), button('新建会话', createConversation));
  const list = el('div', 'list');
  for (const [id, item] of Object.entries(conversations)) {
    const row = link('', `#/conversations/${id}`, 'list-row');
    const title = el('div', 'row-top');
    title.append(el('strong', '', item.title), el('span', 'small', '打开 →'));
    row.append(title, el('p', 'row-description', item.description), el('div', 'row-meta', item.updated));
    list.append(row);
  }
  doc.append(top, list);
}

/** 在内存中新建普通会话，不创建或重新运行调查。 */
function createConversation() {
  const id = `local-${nextConversation++}`;
  conversations[id] = { title: '新的会话', description: '本地会话 · 尚未执行查询', draft: '', messages: [], updated: '仅本页内存' };
  location.hash = `/conversations/${id}`;
}

/** 展示调查索引，问题、对象、进度及更新时间均可直接读取。 */
function renderInvestigationList(doc) {
  doc.append(heading('INVESTIGATIONS', '调查', '独立查看问题、调查路线与依据，无需先打开会话。'));
  const list = el('div', 'list');
  for (const [id, item] of Object.entries(investigations)) {
    const row = link('', `#/investigations/${id}`, 'list-row');
    const top = el('div', 'row-top');
    top.append(el('strong', '', item.title), el('span', `badge${item.running ? '' : ' neutral'}`, item.status));
    row.append(top, el('p', 'row-description', item.progress));
    const meta = el('div', 'row-meta');
    meta.append(el('span', '', `${id.toUpperCase()} / ${item.target}`), el('span', '', `更新于 ${item.updated}`));
    row.append(meta); list.append(row);
  }
  doc.append(list, el('p', 'endnote', '调查独立保存在本页内存；引用不启动执行，报告交付不代表服务恢复。刷新后本地演示调查清空。'));
}

/** 展示只读调查路线，不呈现内部思维链，也不嵌入聊天。 */
function renderInvestigation(doc, id) {
  const item = investigations[id];
  doc.append(heading(id.toUpperCase(), item.title));
  const meta = el('div', 'detail-meta');
  meta.append(el('span', 'badge', item.status), el('span', '', `${item.target} · demo`), el('span', '', `更新于 ${item.updated}`));
  doc.append(meta, el('p', 'small', `调查范围 / ${item.window}`));
  const judgment = section('当前判断');
  judgment.append(el('p', 'verdict', item.judgment), el('p', '', item.explanation), el('p', 'report-boundary', '恢复状态：证据不足。调查结论或报告完成，均不表示服务已恢复。'));
  doc.append(judgment);
  const route = section('调查路线');
  route.append(el('p', 'route-intro', '对外可核验的检查摘要：检查目标 → 已观察结果 → 证据 → 下一步。不是模型内部推理或重试日志。'));
  const steps = item.steps;
  const list = el('ol', 'route');
  for (const [index, step] of steps.entries()) {
    const row = el('li');
    const body = el('div');
    body.append(el('h3', '', step.title), el('p', '', step.result));
    if (step.evidence) body.append(evidenceButton(step.evidence));
    body.append(el('p', 'next', `下一步 / ${step.next}`));
    row.append(el('span', 'step', String(index + 1).padStart(2, '0')), body); list.append(row);
  }
  route.append(list);
  if (!steps.length) route.append(el('p', 'small', '尚无已完成检查记录。'), el('p', 'next', item.next));
  doc.append(route);
  const sources = section('证据索引');
  const index = el('div', 'evidence-index');
  for (const key of item.evidenceIds) {
    const source = evidence[key];
    const row = el('div', 'evidence-row');
    row.append(evidenceButton(key), el('span', 'small', source.source)); index.append(row);
  }
  sources.append(index);
  if (!item.evidenceIds.length) sources.append(el('p', 'small', '尚无证据，未复用旧调查样本。'));
  doc.append(sources);
  const unknown = section('未确认事项');
  const bullets = el('ul', 'unknowns');
  for (const text of item.unknowns) bullets.append(el('li', '', text));
  unknown.append(bullets); doc.append(unknown);
  const discussion = section('相关讨论');
  discussion.append(el('p', '', '在关联会话中补充背景或讨论报告。用户陈述不会自动成为现场证据。'), link(`打开会话：${conversations[item.conversation].title} →`, `#/conversations/${item.conversation}`, 'reference-link'));
  doc.append(discussion, el('p', 'endnote', '固定模拟案例 · 没有后台任务、真实工具调用或运维操作。'));
}

/** 添加消息正文，并将输入严格作为文本保存与展示。 */
function messageNode(role, text, label) {
  const node = el('article', `message ${role}`);
  node.append(el('div', 'message-label', label), el('p', '', text));
  return node;
}

/** 渲染固定状态回答，证据与调查共用唯一数据源。 */
function statusAnswer(kind) {
  const node = el('article', 'message assistant');
  node.append(el('div', 'message-label', 'FaultLens · 预设问题的固定演示回答'));
  if (kind === 'health') {
    node.append(el('h2', 'answer-title', '该示例窗口内，结账延迟明显升高。'), el('p', '', `观察窗口 / ${WINDOW}`), el('p', '', 'checkout-api 的 P95 从 320 ms 升至 2.84 s，连接等待数同时由 0 增至 34。当前材料不支持判断此刻真实系统是否健康，也不足以确认根因。'), chart());
  } else {
    node.append(el('h2', 'answer-title', '现有材料不能证明已经恢复。'), el('p', '', `可用材料仍是 ${WINDOW} 的固定快照，没有处置后的对照窗口。报告完成也不等于服务恢复。`), el('p', '', '需要先明确适用的健康标准，再取得同等流量下的后续指标与覆盖范围。这里不会编造恢复阈值或触发验证。'));
  }
  const refs = el('div', 'references');
  refs.append(evidenceButton('E01'));
  if (kind === 'health') refs.append(evidenceButton('E03'));
  node.append(refs, el('p', 'small', '仅展示预置回答；未执行查询，也没有自动创建调查。'));
  return node;
}

/** 将预设回答附加到当前会话，阅读历史时不强制跳到底部。 */
function demonstrate(kind) {
  const item = conversations[currentConversation];
  const follow = nearBottom();
  item.messages.push({ type: 'preset', kind });
  document.querySelector('#messages').append(messageNode('user', kind === 'health' ? 'checkout-api 当前状态怎么样？' : '现在有恢复的证据吗？', '你 · 点击预设演示问题'), statusAnswer(kind));
  afterAppend(follow);
}

/** 以消息为主体渲染会话，关联成果只保留轻量入口。 */
function renderConversation(doc, id) {
  const item = conversations[id];
  const investigation = item.investigation ? investigations[item.investigation] : null;
  doc.append(heading('CONVERSATION', item.title));
  if (investigation) {
    const intro = el('div', 'linked-investigation');
    intro.append(link(`${item.investigation.toUpperCase()} · ${investigation.status} · 查看调查 →`, `#/investigations/${item.investigation}`));
    doc.append(intro);
  } else {
    const intro = el('div', 'intro');
    intro.append(el('p', '', '可以直接问系统状态，不必先建立调查。'), el('p', 'small', '选择下方预设问题查看固定回答；自由输入只保存文本，不执行查询，也不调用 LLM。'));
    const presets = el('div', 'presets');
    presets.append(button('演示：checkout-api 当前状态？', demoHealth, 'preset'), button('演示：有恢复的证据吗？', demoRecovery, 'preset'));
    intro.append(presets); doc.append(intro);
  }
  const messages = el('div'); messages.id = 'messages';
  messages.setAttribute('role', 'log');
  messages.setAttribute('aria-label', '会话消息');
  for (const message of item.messages) {
    if (message.type === 'preset') {
      messages.append(messageNode('user', message.kind === 'health' ? 'checkout-api 当前状态怎么样？' : '现在有恢复的证据吗？', '你 · 点击预设演示问题'), statusAnswer(message.kind));
    } else if (message.type === 'reference') messages.append(investigationSummary(message.id));
    else if (message.type === 'progress') messages.append(progressMessage(message));
    else messages.append(localMessage(message));
  }
  doc.append(messages);
  if (item.investigation?.startsWith('inv-local-')) doc.append(demoConsole(item.investigation));
  composerArea.hidden = false;
  const actions = document.querySelector('#conversation-actions');
  const start = button('发起调查（固定模拟）', openStartInvestigation);
  start.id = 'start-investigation';
  start.disabled = hasUnfinishedInvestigation(item);
  start.setAttribute('aria-describedby', 'start-investigation-note');
  const note = el('span', 'small', start.disabled ? '本会话已有未结束调查，不能再次发起。' : '确认固定范围后建立，无真实执行。');
  note.id = 'start-investigation-note';
  actions.replaceChildren(start, button('引用已有调查', openReferenceInvestigation), note);
  input.value = item.draft;
  document.querySelector('#input-label').textContent = investigation?.running ? '补充当前调查的背景' : '继续提问';
  document.querySelector('#input-note').textContent = investigation?.running ? '仅本地待纳入，不代表实际接收或分析。' : '仅保存在本页内存，未执行查询。';
  document.querySelector('#send').textContent = investigation?.running ? '保存补充' : '保存消息';
}

/** 展示固定状态演示，不读取草稿、不伪装自由输入回答。 */
function demoHealth() { demonstrate('health'); }

/** 展示恢复证据缺口演示，不执行恢复验证。 */
function demoRecovery() { demonstrate('recovery'); }

/** 渲染本地消息及原位回执，避免伪造助手业务回答。 */
function localMessage(message) {
  const node = messageNode('user', message.text, '你 · 本地输入');
  node.append(el('div', 'receipt', message.receipt));
  return node;
}

/** 接收自由输入，运行中调查仅记本地待纳入，其他会话明确未查询。 */
function submitMessage(event) {
  event.preventDefault();
  const item = conversations[currentConversation];
  const text = input.value.trim();
  if (!text) { input.setCustomValidity('请先输入内容。'); input.reportValidity(); return; }
  const follow = nearBottom();
  const running = item.investigation && investigations[item.investigation].running;
  const message = { type: 'local', text, receipt: running ? '本地已保存 · 待纳入（模拟）。未发送后台、未实际纳入分析；用户陈述不是现场证据。' : item.investigation ? '本地已保存 · 未执行查询。原报告不变，未重新打开或创建调查。' : '本地已保存 · 未执行查询。自由输入没有生成业务回答，也没有创建调查。' };
  if (running) message.pending = item.investigation;
  item.messages.push(message); item.draft = ''; input.value = '';
  document.querySelector('#messages').append(localMessage(message));
  document.querySelector('#announcement').textContent = message.receipt;
  afterAppend(follow);
}

/** 判断用户是否正在阅读最新内容。 */
function nearBottom() { return viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight < 48; }

/** 新消息仅在用户原本位于底部时跟随，否则提供返回入口。 */
function afterAppend(follow) {
  if (follow) scrollLatest();
  else latest.hidden = false;
}

/** 显式返回最新内容，不改变其他工作区的阅读位置。 */
function scrollLatest() {
  viewport.scrollTop = viewport.scrollHeight;
  latest.hidden = true;
}

/** 保存当前会话草稿及各路由独立滚动位置。 */
function saveView() {
  if (currentRoute) positions.set(currentRoute, viewport.scrollTop);
  if (currentConversation) conversations[currentConversation].draft = input.value;
}

/** 清晰呈现未知路由或 ID，不回退到固定案例。 */
function renderError(doc, text) {
  doc.append(heading('NOT FOUND', '找不到这个页面', text), link('查看会话列表 →', '#/conversations'), el('p'), link('查看调查列表 →', '#/investigations'));
}

/** 解析 hash 路由，支持直达、刷新定位与原生前进后退。 */
function renderRoute() {
  saveView();
  if (dialog.open) dialog.close();
  if (investigationDialog.open) investigationDialog.close();
  currentConversation = null;
  currentRoute = location.hash || '#/conversations';
  const match = /^#\/(conversations|investigations)(?:\/([a-zA-Z0-9-]+))?$/.exec(currentRoute);
  viewport.replaceChildren(); pageHeader.replaceChildren(); composerArea.hidden = true; latest.hidden = true;
  const doc = el('div', 'document'); viewport.append(doc);
  for (const node of document.querySelectorAll('[data-nav]')) node.removeAttribute('aria-current');
  if (!match) {
    pageHeader.append(el('div', 'breadcrumb', '页面不存在'));
    renderError(doc, `未知地址：${currentRoute}`);
  } else {
    const [, group, id] = match;
    const label = group === 'conversations' ? '会话' : '调查';
    document.querySelector(`[data-nav="${group}"]`).setAttribute('aria-current', 'page');
    const breadcrumb = el('div', 'breadcrumb'); breadcrumb.append(link(label, `#/${group}`));
    if (id) breadcrumb.append(el('span', '', '/'), el('div', '', (group === 'conversations' ? conversations[id]?.title : id.toUpperCase()) || '不存在'));
    pageHeader.append(breadcrumb, el('span', 'header-note', 'FaultLens / 演示工作空间'));
    if (group === 'conversations' && !id) renderConversationList(doc);
    else if (group === 'investigations' && !id) renderInvestigationList(doc);
    else if (group === 'conversations' && Object.hasOwn(conversations, id)) { currentConversation = id; renderConversation(doc, id); }
    else if (group === 'investigations' && Object.hasOwn(investigations, id)) renderInvestigation(doc, id);
    else renderError(doc, `${label} ID「${id}」不存在。没有加载其他案例。`);
  }
  document.title = `${doc.querySelector('h1')?.textContent || '页面不存在'} · FaultLens`;
  viewport.scrollTop = positions.get(currentRoute) || 0;
  viewport.focus({ preventScroll: true });
}

/** 在统一原生弹窗中展示来源、窗口、采样及固定材料。 */
function openEvidence(id, opener) {
  const item = evidence[id];
  if (!item) throw new Error('不存在的证据 ID');
  evidenceOpener = opener;
  document.querySelector('#evidence-title').textContent = `${id} · ${item.title}`;
  const body = document.querySelector('#evidence-body'); body.replaceChildren();
  const meta = el('dl');
  for (const [label, text] of [['来源', item.source], ['对象', item.target], ['时间窗口', item.window], ['查询条件', item.query], ['处理方式', item.processing], ['采样限制', item.limit], ['回查引用', item.reference]]) {
    const row = el('div'); row.append(el('dt', '', label), el('dd', '', text)); meta.append(row);
  }
  body.append(meta);
  if (item.chart) body.append(chart(), el('p', '', item.detail));
  else body.append(el('pre', '', item.detail));
  dialog.showModal();
  document.querySelector('#close-evidence').focus();
}

/** 委托处理跨会话与调查共用的证据入口。 */
function onEvidenceClick(event) {
  const opener = event.target.closest('[data-evidence]');
  if (opener) openEvidence(opener.dataset.evidence, opener);
}

/** 关闭弹窗后恢复原入口焦点，避免键盘阅读丢失位置。 */
function restoreEvidenceFocus() {
  if (evidenceOpener?.isConnected) evidenceOpener.focus({ preventScroll: true });
  evidenceOpener = null;
}

/** 关闭统一证据弹窗，Esc 由原生 dialog 处理。 */
function closeEvidence() { dialog.close(); }

/** 将弹窗唯一操作的 Tab 焦点留在关闭按钮，避免浏览器把焦点送到页面外。 */
function keepEvidenceFocus(event) {
  if (event.key !== 'Tab') return;
  event.preventDefault();
  document.querySelector('#close-evidence').focus({ preventScroll: true });
}

/** 更新内存草稿，并清除空输入验证提示。 */
function saveDraft() {
  input.setCustomValidity('');
  if (currentConversation) conversations[currentConversation].draft = input.value;
}

/** 独立滚动时更新返回最新入口，不触发自动跳转。 */
function onScroll() {
  if (currentConversation) latest.hidden = nearBottom();
}

document.querySelector('#cancel-investigation').addEventListener('click', cancelInvestigationDialog);
investigationDialog.addEventListener('close', restoreInvestigationFocus);
document.addEventListener('click', onEvidenceClick);
document.querySelector('#close-evidence').addEventListener('click', closeEvidence);
dialog.addEventListener('close', restoreEvidenceFocus);
dialog.addEventListener('keydown', keepEvidenceFocus);
document.querySelector('#composer').addEventListener('submit', submitMessage);
input.addEventListener('input', saveDraft);
viewport.addEventListener('scroll', onScroll);
latest.addEventListener('click', scrollLatest);
window.addEventListener('hashchange', renderRoute);
if (!location.hash) history.replaceState(null, '', '#/conversations');
renderRoute();
