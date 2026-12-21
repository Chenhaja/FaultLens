/* 三种结构不同的可丢弃原型，共用模拟材料；不代表正式 TypeScript 前端或接口设计。 */
'use strict';

const variants = { A: '调查工作台', B: '事件指挥台', C: '证据阅读室' };
const phaseNames = { running: '调查运行中', waiting: '等待用户补充', completed: '报告已完成', cancelling: '取消中', cancelled: '已取消' };
const state = { variant: 'A', phase: 'running', task: 1, supplements: [], draft: '', history: [], chatOpen: true, notice: '这是预置演示，不存在真实模型响应或工具调用。' };
const evidence = [
  { id: 'E01', type: 'METRIC', title: '请求延迟与连接等待同步抬升', value: '2.84', unit: 's / P95', delta: '基线 320 ms', source: '示例指标库 / metrics-demo', window: '14:20—14:40 UTC+8', query: 'service="checkout-api", env="demo" · P95 与连接池等待数', detail: '14:31 起 P95 从 320 ms 升至 2.84 s，连接等待数从 0 升至 34；CPU 维持 41%。时序相关不证明因果。', limit: '20 个一分钟聚合点；示意折线，非真实查询结果。', reference: 'fixture://metrics/checkout/p95-1420', acquired: '演示时刻 14:42', processing: '一分钟聚合；P95 单位秒，等待数单位个；仅展示固定片段。' },
  { id: 'E02', type: 'LOG', title: '连接获取超时重复出现', value: '27', unit: '条 / 样本', delta: '窗口内脱敏片段', source: '示例日志库 / logs-demo', window: '14:30—14:40 UTC+8', query: 'service="checkout-api" AND code="POOL_TIMEOUT"', detail: '14:32:08 WARN pool.acquire timeout=2000ms\n14:32:10 WARN active=40 idle=0 waiting=34\n14:32:11 ERROR request_failed code=POOL_TIMEOUT', limit: '27 条匹配中的 3 条示例；已脱敏并截断，不代表全部请求。', reference: 'fixture://logs/checkout/pool-timeout', acquired: '演示时刻 14:43', processing: '按错误码过滤；计数单位条；保留 3 行固定脱敏片段。' },
  { id: 'E03', type: 'TRACE', title: '等待集中在数据库连接获取段', value: '81', unit: '% / 单条样本', delta: '完整请求 2.91 s', source: '示例调用链库 / traces-demo', window: '14:32:00—14:33:00 UTC+8', query: 'service.name="checkout-api" · trace_id=demo-8f2a', detail: 'POST /checkout  2910 ms\n  pool.acquire   2360 ms\n  db.query        180 ms\n  serialize        34 ms', limit: '一条慢请求的固定示例；采样可能遗漏其他慢路径，不能外推全部流量。', reference: 'fixture://traces/demo-8f2a', acquired: '演示时刻 14:43', processing: '保留 4 个 span 摘要；耗时单位毫秒；不包含请求体。' }
];

/** 读取地址中的合法变体，缺省归一为 A。 */
function readVariant() {
  const url = new URL(window.location.href);
  const value = url.searchParams.get('variant');
  if (Object.hasOwn(variants, value)) return value;
  url.searchParams.set('variant', 'A');
  window.history.replaceState(null, '', url);
  return 'A';
}

/** 创建仅含可信静态文本的状态标签。 */
function phaseBadge() {
  return `<span class="phase phase-${state.phase}"><span class="status-dot"></span>${phaseNames[state.phase]}</span>`;
}

/** 绘制固定模拟指标，不读取任何外部观测数据。 */
function sparkline() {
  return `<svg class="sparkline" viewBox="0 0 360 88" role="img" aria-label="模拟 P95 延迟从 320 毫秒升至 2.84 秒，14:31 开始抬升"><path class="chart-grid" d="M0 18H360 M0 44H360 M0 72H360"/><path class="chart-area" d="M0 74L22 73L42 75L64 70L85 72L106 71L126 74L146 69L166 72L184 63L202 32L220 39L238 19L256 26L274 15L292 22L310 11L332 19L360 14V88H0Z"/><path class="chart-line" d="M0 74L22 73L42 75L64 70L85 72L106 71L126 74L146 69L166 72L184 63L202 32L220 39L238 19L256 26L274 15L292 22L310 11L332 19L360 14"/><path class="chart-marker" d="M184 0V88"/></svg><div class="chart-labels"><span>14:20</span><span>14:31 异常起点</span><span>14:40</span></div>`;
}

/** 绘制日志或调用链的静态、可读缩略图。 */
function evidenceVisual(index) {
  if (index === 0) return sparkline();
  if (index === 1) return `<div class="log-preview"><code><span>14:32:08</span> <b>WARN</b> pool.acquire<br><span>14:32:10</span> active=40 idle=0<br><span>14:32:11</span> <b>ERROR</b> POOL_TIMEOUT</code></div>`;
  return `<div class="trace-preview" role="img" aria-label="模拟调用链：总耗时 2910 毫秒，连接获取 2360 毫秒，查询 180 毫秒"><div><span>checkout</span><i style="width:100%"></i></div><div><span>pool.acquire</span><i style="width:81%"></i></div><div><span>db.query</span><i style="width:12%"></i></div></div>`;
}

/** 生成证据卡片入口，详情统一由原生对话框展示。 */
function evidenceCard(item, index) {
  return `<article class="evidence-card"><div class="card-top"><span class="mono">${item.id} / ${item.type}</span><span class="subtle">固定快照</span></div><h3>${item.title}</h3><div class="measurement">${item.value}<small>${item.unit}</small><span>${item.delta}</span></div>${evidenceVisual(index)}<div class="evidence-footer"><span>${item.source}<br>${item.window}</span><button type="button" data-evidence="${index}">详情与来源 ↗</button></div></article>`;
}

/** 展示同一个事件的身份、问题与时间窗。 */
function incidentHeading() {
  return `<div class="incident-heading"><div class="eyebrow">INCIDENT / FL-DEMO-024 <span class="severity">影响待核实</span></div><h1>结账请求为什么变慢了？</h1><p>调查目标 <strong>checkout-api</strong><span class="separator">/</span>demo 环境<span class="separator">/</span>2026.12.02 · 14:20—14:40 UTC+8</p></div>`;
}

/** 输出品牌和当前事件导航，不提供虚假的产品路由。 */
function brandHeader(label) {
  return `<header class="brand-header"><a class="wordmark" href="?variant=${state.variant}" aria-label="FaultLens 原型当前变体"><span class="brand-icon" aria-hidden="true">F</span>FaultLens<span class="brand-tag">PROTOTYPE</span></a><span class="header-location">事件 / FL-DEMO-024 / ${label}</span><span class="avatar" aria-label="演示观察者">观</span></header>`;
}

/** 展示原因假设及支持、反证和未知，避免将推测当作根因。 */
function hypothesis() {
  return `<section class="hypothesis" id="hypothesis"><div class="section-heading"><h2>原因假设</h2><span class="tag amber">尚未证实</span></div><h3>连接池饱和，放大了请求等待</h3><p class="lead">延迟主要集中在连接获取阶段。当前材料支持优先检查连接池，但不足以判断是配置变化、连接泄漏还是下游变慢。</p><dl class="reason-list"><div><dt class="teal-text">支持</dt><dd>E01 等待数上升；E02 连接超时；E03 等待占单条请求 81%。</dd></div><div><dt class="amber-text">反证 / 限制</dt><dd>单条 trace 的数据库查询仅 180 ms，不支持“所有 SQL 都变慢”；采样覆盖不足。</dd></div><div><dt>仍不确定</dt><dd>未确认 14:28 是否有配置变更；没有连接持有时长与变更前对照。</dd></div></dl><div class="confidence-note">判断摘要 · 不是模型内部推理，也不是已确认根因</div></section>`;
}

/** 展示只读处置建议、平台外记录与待确认恢复判据。 */
function followup() {
  return `<section class="followup" id="followup"><div class="section-heading"><h2>建议与恢复</h2><span class="subtle">仅记录，不执行</span></div><div class="followup-section"><span class="step-number">01</span><div><h3>先核对连接池配置与变更</h3><p>建议由负责人在平台外检查配置差异和连接持有情况。若确认回退适用，需评估容量与请求中断风险；不要盲目扩大连接池。</p></div></div><div class="followup-section"><span class="step-number">02</span><div><h3>人工处置记录 <span class="tag neutral">演示记录</span></h3><p>14:46 · 值班同学在平台外核对配置，尚未报告变更或操作完成。此处仅为预置记录，不表示原型执行了处置。</p></div></div><div class="followup-section"><span class="step-number">03</span><div><h3>恢复判据 <span class="tag amber">待用户确认</span></h3><p>候选：同等请求量下，P95 &lt; 500 ms、错误率 &lt; 1%，持续 10 分钟且至少 1,000 次请求。阈值仅为视觉材料，需核对目标健康标准。</p><div class="verification"><strong>结果：证据不足</strong><span>未确认判据 · 未提供处置完成时间 · 未开展真实验证</span></div></div></div></section>`;
}

/** 输出明确可见的内存模拟状态及手动推进控件。 */
function simulationPanel() {
  const active = ['running', 'waiting'].includes(state.phase);
  const pending = state.supplements.filter(item => item.task === state.task && item.status === 'pending').length;
  return `<section class="simulation" aria-label="原型模拟控制"><div class="simulation-top"><strong>模拟状态</strong>${phaseBadge()}<span class="mono">INV-DEMO-${String(state.task).padStart(2, '0')} · 内存</span></div><p class="simulation-message" id="simulation-message"></p><div class="simulation-actions"><button type="button" data-action="adopt" ${!active || !pending ? 'disabled' : ''}>模拟边界采纳${pending ? ` (${pending})` : ''}</button><button type="button" data-action="wait" ${state.phase !== 'running' ? 'disabled' : ''}>模拟等待用户</button><button type="button" data-action="finish" ${!active || pending ? 'disabled' : ''}>模拟报告完成</button><button type="button" data-action="cancel" ${!active ? 'disabled' : ''}>请求模拟取消</button>${state.phase === 'cancelling' ? '<button type="button" class="primary" data-action="cancel-done">模拟在途调用结束 → 已取消</button>' : ''}</div><details class="debug"><summary>查看演示边界与任务历史 <span class="mono">${state.variant} / ${state.phase}</span></summary><p>无网络请求、无后台执行、无持久化。切换风格只改变布局，刷新会清空输入。按钮只推进预置演示；“已纳入”仅指模拟采纳，不代表真实 Agent 理解或取证。待纳入补充会阻止模拟完成；取消中及已取消不再采纳补充。</p><div id="task-history"></div></details></section>`;
}

/** 提供单一补充入口；输入的接收不冒充真实 Agent 处理。 */
function conversation() {
  return `<section class="conversation" id="conversation" aria-labelledby="conversation-title"><div class="conversation-heading"><div><span class="eyebrow">INVESTIGATION DIALOGUE</span><h2 id="conversation-title">调查对话</h2></div><span class="tag teal">模拟</span></div><div class="chat-stream"><div class="chat-message system-message"><span class="message-role">调查助手 · 预置演示脚本</span><p>已展示三份固定证据快照。它们提示连接获取存在等待，但目前不能确认配置变更是原因。</p></div><div class="chat-question"><span class="message-role">待核实的背景</span><p>14:28 前后是否调整过连接池配置？这有助于选择后续核对方向。用户回答不会直接成为现场证据。</p></div><div id="supplement-list" aria-live="polite" aria-relevant="additions text"></div></div><form id="supplement-form"><label for="supplement-input">补充现象、背景或纠正信息</label><textarea id="supplement-input" rows="3" maxlength="2000" placeholder="例如：14:28 调整过连接池配置，具体差异待核实。"></textarea><div class="composer-footer"><span>仅保存在本页内存 · 最多 2,000 字</span><button type="submit" class="primary">添加补充</button></div><p class="composer-note">先显示待纳入；请使用“模拟边界采纳”演示后续。</p></form><div id="continue-entry"></div></section>`;
}

/** 生成浅色三栏调查工作台，证据时间线是主阅读路径。 */
function VariantA() {
  return `${brandHeader('调查工作台')}<div class="layout-a"><aside class="context-sidebar"><div class="eyebrow">当前故障事件</div><div class="selected-event"><span class="mono">FL-DEMO-024</span><strong>结账请求延迟升高</strong><span class="small">手动发起 · 示例事件</span></div><div class="sidebar-label">事件上下文</div><dl class="context-facts"><dt>调查目标</dt><dd>checkout-api</dd><dt>故障现象</dt><dd>P95 升高、部分请求超时</dd><dt>调查任务</dt><dd>INV-DEMO-${String(state.task).padStart(2, '0')}</dd><dt>事件状态</dt><dd>开放 · 调查完成不自动关闭</dd></dl><nav class="section-nav" aria-label="页面章节"><a href="#evidence">01 证据时间线</a><a href="#hypothesis">02 原因假设</a><a href="#followup">03 建议与恢复</a><a href="#conversation">04 调查对话</a></nav><div class="sidebar-foot">来源均为本地固定材料<br>不连接任何观测系统</div></aside><main id="main">${incidentHeading()}${simulationPanel()}<section id="evidence"><div class="section-heading"><h2>证据时间线</h2><span class="subtle">3 份有界快照 / 时间均为示例</span></div><div class="timeline">${evidence.map((item, index) => `<div class="timeline-item"><div class="timeline-time">14:${index === 0 ? '42' : '43'}<span>${String(index + 1).padStart(2, '0')}</span></div>${evidenceCard(item, index)}</div>`).join('')}</div></section>${hypothesis()}${followup()}</main><aside class="chat-column">${conversation()}</aside></div>`;
}

/** 生成深色指挥台：横向证据带、显著状态和可展开对话抽屉。 */
function VariantB() {
  return `${brandHeader('事件指挥台')}<main id="main" class="layout-b"><div class="command-hero">${incidentHeading()}<div class="command-clock"><span class="eyebrow">OBSERVATION WINDOW</span><strong>14:20 <span>—</span> 14:40</strong><span>UTC+8 · 固定演示窗口</span></div></div><div class="command-status"><span class="command-index">01 / INVESTIGATE</span><span>证据 03</span><span>假设 01 · 未证实</span><span>恢复验证 · 证据不足</span>${phaseBadge()}</div>${simulationPanel()}<section id="evidence"><div class="section-heading"><h2>现场证据 <span class="subtle">/ 固定演示材料</span></h2><span class="mono">METRICS → LOGS → TRACES</span></div><div class="evidence-strip">${evidence.map(evidenceCard).join('')}</div></section><div class="command-bottom"><div>${hypothesis()}${followup()}</div><div class="command-dialogue"><button type="button" class="drawer-toggle" id="drawer-toggle" aria-expanded="${state.chatOpen}" aria-controls="dialogue-drawer"><span>调查对话 / 补充入口</span><span>${state.chatOpen ? '收起 −' : '展开 +'}</span></button><div id="dialogue-drawer" ${state.chatOpen ? '' : 'hidden'}>${conversation()}</div></div></div></main>`;
}

/** 生成阅读式证据报告：目录、宽报告正文与常驻旁注式对话。 */
function VariantC() {
  return `${brandHeader('证据阅读室')}<div class="layout-c"><aside class="report-toc"><span class="eyebrow">事件卷宗 / 024</span><h2>调查笔记</h2><nav aria-label="报告目录"><a href="#main">概览与状态</a><a href="#hypothesis">01 / 当前判断</a><a href="#evidence">02 / 证据与来源</a><a href="#followup">03 / 建议与恢复</a><a href="#conversation">04 / 调查对话</a></nav><div class="toc-sources"><span class="eyebrow">来源目录</span>${evidence.map((item, index) => `<button type="button" data-evidence="${index}"><strong>${item.id}</strong> ${item.type}<small>${item.source.split(' / ')[1]}</small></button>`).join('')}</div><p class="small subtle">一份可追溯的阅读草稿。<br>不是已经证实的根因报告。</p></aside><main id="main" class="report-paper"><div class="report-kicker">FAULTLENS / INVESTIGATION NOTE <span>DEMO · 02 DEC 2026</span></div>${incidentHeading()}${simulationPanel()}<div class="report-abstract"><span class="eyebrow">摘要</span><p>请求变慢与连接等待同步出现。<br><strong>先解释证据，再决定下一步。</strong></p><span class="small subtle">调查任务与故障事件分开记录；报告结束不代表事件恢复。</span></div>${hypothesis()}<section id="evidence"><div class="section-heading"><h2>02 / 证据与来源</h2><span class="subtle">点击回查材料说明</span></div><div class="report-evidence">${evidence.map(evidenceCard).join('')}</div></section>${followup()}<footer class="report-end">— 固定演示材料结束 · 仍有不确定性 —</footer></main><aside class="report-chat">${conversation()}</aside></div>`;
}

/** 将所有用户内容通过 textContent 写入，保留补充归属与模拟采纳状态。 */
function renderSupplements() {
  const list = document.querySelector('#supplement-list');
  for (const item of state.supplements) {
    const message = document.createElement('div');
    message.className = 'chat-message user-message';
    const role = document.createElement('span');
    role.className = 'message-role';
    role.textContent = `你的补充 · 调查 ${String(item.task).padStart(2, '0')}`;
    const body = document.createElement('p');
    body.textContent = item.text;
    const status = document.createElement('span');
    status.className = `supplement-status ${item.status === 'adopted' ? 'teal-text' : 'amber-text'}`;
    status.textContent = { pending: '已接收 · 待纳入（模拟）', adopted: '已纳入（仅模拟边界采纳）', next: '已接收 · 待用于新调查，不改变已完成报告', excluded: '未纳入 · 任务取消，不会唤醒执行' }[item.status];
    message.append(role, body, status);
    list.append(message);
  }
  document.querySelector('#supplement-input').value = state.draft;
  const entry = document.querySelector('#continue-entry');
  if (state.phase === 'completed') {
    const info = document.createElement('p');
    info.className = 'composer-note';
    info.textContent = '原调查已正式完成。补充不会重开它；继续时将创建同一事件下的新调查并保留原结果。';
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'continue-button';
    button.textContent = '预览：基于补充继续调查（模拟）';
    button.disabled = !state.supplements.some(item => item.task === state.task && item.status === 'next');
    button.addEventListener('click', previewContinuation);
    entry.append(info, button);
  }
}

/** 重绘当前布局并重新绑定交互，模拟数据与草稿跨变体共享。 */
function render() {
  const focused = document.activeElement;
  const restoreInput = focused && focused.id === 'supplement-input';
  const selection = restoreInput ? [focused.selectionStart, focused.selectionEnd] : null;
  document.body.dataset.variant = state.variant;
  document.querySelector('#app').innerHTML = ({ A: VariantA, B: VariantB, C: VariantC })[state.variant]();
  document.querySelector('#variant-label').textContent = `${state.variant} — ${variants[state.variant]}`;
  document.querySelector('#variant-count').textContent = `${Object.keys(variants).indexOf(state.variant) + 1} / 3`;
  document.querySelector('#simulation-message').textContent = state.notice;
  renderSupplements();
  const history = document.querySelector('#task-history');
  history.textContent = state.history.length ? state.history.map(item => `调查 ${item.task}：${item.result}；${item.count} 条关联补充。`).join('\n') : '暂无历史任务。当前是事件下的首次模拟调查。';
  document.querySelectorAll('[data-evidence]').forEach(button => button.addEventListener('click', () => openEvidence(Number(button.dataset.evidence))));
  document.querySelectorAll('[data-action]').forEach(button => button.addEventListener('click', () => simulate(button.dataset.action)));
  document.querySelector('#supplement-form').addEventListener('submit', addSupplement);
  document.querySelector('#supplement-input').addEventListener('input', event => { state.draft = event.target.value; });
  const drawer = document.querySelector('#drawer-toggle');
  if (drawer) drawer.addEventListener('click', () => {
    state.chatOpen = !state.chatOpen;
    document.querySelector('#dialogue-drawer').hidden = !state.chatOpen;
    drawer.setAttribute('aria-expanded', String(state.chatOpen));
    drawer.lastElementChild.textContent = state.chatOpen ? '收起 −' : '展开 +';
  });
  if (restoreInput) {
    const input = document.querySelector('#supplement-input');
    input.focus({ preventScroll: true });
    input.setSelectionRange(...selection);
  }
}

/** 公告可见模拟反馈，同时供辅助技术播报。 */
function update(message) {
  state.notice = message;
  render();
  document.querySelector('#announcement').textContent = message;
}

/** 接收本地补充，但不自动采纳、唤醒或变更已结束任务。 */
function addSupplement(event) {
  event.preventDefault();
  const input = document.querySelector('#supplement-input');
  const text = input.value.trim();
  if (!text) { input.setCustomValidity('请先填写补充内容。'); input.reportValidity(); input.addEventListener('input', () => input.setCustomValidity(''), { once: true }); return; }
  const status = state.phase === 'completed' ? 'next' : ['cancelling', 'cancelled'].includes(state.phase) ? 'excluded' : 'pending';
  state.supplements.push({ text, task: state.task, status });
  state.draft = '';
  update(status === 'pending' ? '补充已保存在页面内存，待纳入。当前请求不被打断；请手动模拟完整批次边界采纳。' : status === 'next' ? '补充已留作新调查输入。原报告保持不变；请预览并确认继续。' : '补充保留为未纳入记录；取消中的或已取消的任务不会恢复。');
  document.querySelector('#supplement-input').focus({ preventScroll: true });
}

/** 手动推进少量演示状态；不包含真实 Agent 判断或后台行为。 */
function simulate(action) {
  const active = ['running', 'waiting'].includes(state.phase);
  if (action === 'adopt' && active) {
    const pending = state.supplements.filter(item => item.task === state.task && item.status === 'pending');
    if (!pending.length) return;
    pending.forEach(item => { item.status = 'adopted'; });
    state.phase = 'running';
    update('模拟：完整模型响应与工具批次结束后采纳补充，原调查继续，预算不重置。未进行真实分析或取证。');
  } else if (action === 'wait' && state.phase === 'running') {
    state.phase = 'waiting';
    update('模拟等待：请补充 14:28 前后的配置变更背景。等待期间不模拟工具调用；回答先待纳入，再手动模拟边界采纳以继续同一任务。');
  } else if (action === 'finish' && active) {
    if (state.supplements.some(item => item.task === state.task && item.status === 'pending')) return;
    state.phase = 'completed';
    update('模拟报告已正式完成：保留不确定性，恢复验证仍为证据不足。事件不自动关闭，之后补充只能显式创建新调查。');
  } else if (action === 'cancel' && active) {
    state.phase = 'cancelling';
    state.supplements.filter(item => item.task === state.task && item.status === 'pending').forEach(item => { item.status = 'excluded'; });
    update('模拟取消请求已发出：不再启动新调用。点击“模拟在途调用结束”确认取消完成；补充不能唤醒任务。');
  } else if (action === 'cancel-done' && state.phase === 'cancelling') {
    state.phase = 'cancelled';
    update('模拟取消已完成。保留证据与输入，不生成正常完成报告，也不因补充恢复任务。');
  }
}

/** 打开只读证据快照，明确模拟来源、处理及采样局限。 */
function openEvidence(index) {
  const item = evidence[index];
  const dialog = document.querySelector('#evidence-dialog');
  dialog.innerHTML = `<div class="dialog-heading"><span class="eyebrow">${item.id} / 有界证据快照</span><button type="button" data-close aria-label="关闭证据详情">关闭 ×</button></div><h2 id="evidence-dialog-title">${item.title}</h2><p class="tag amber">固定模拟数据 · 未发起真实查询</p><dl class="source-metadata"><dt>调查目标</dt><dd>checkout-api / demo</dd><dt>来源</dt><dd>${item.source}</dd><dt>观测时间窗</dt><dd>2026.12.02 ${item.window}</dd><dt>获取时间</dt><dd>${item.acquired}（固定示例）</dd><dt>查询条件</dt><dd>${item.query}</dd><dt>处理与单位</dt><dd>${item.processing}</dd><dt>回查引用</dt><dd class="mono">${item.reference}</dd></dl><h3>快照内容</h3><pre id="snapshot-detail"></pre><h3>局限与截断</h3><p>${item.limit}</p><p class="small subtle">fixture 引用只是本地示例标识，不是可访问的数据源链接；本原型没有数据源连接。</p>`;
  dialog.querySelector('#snapshot-detail').textContent = item.detail;
  dialog.querySelector('[data-close]').addEventListener('click', () => dialog.close());
  dialog.showModal();
}

/** 预览关联新调查，只有用户明确确认后才创建内存任务。 */
function previewContinuation() {
  const dialog = document.querySelector('#continue-dialog');
  dialog.innerHTML = `<div class="dialog-heading"><span class="eyebrow">显式继续 / 模拟新任务</span><button type="button" data-close aria-label="关闭继续调查预览">关闭 ×</button></div><h2 id="continue-dialog-title">在同一事件下创建新调查？</h2><p>新调查 INV-DEMO-${String(state.task + 1).padStart(2, '0')} 将关联原报告、三份证据快照和以下补充；原调查 ${state.task} 及其结果保持不变。独立预算仅为演示说明，不存在真实调用或费用。</p><h3>待引用补充</h3><ul id="continuation-supplements"></ul><div class="dialog-actions"><button type="button" data-close>返回，不创建</button><button type="button" class="primary" id="confirm-continuation">确认模拟创建新调查</button></div>`;
  for (const item of state.supplements.filter(item => item.task === state.task && item.status === 'next')) {
    const li = document.createElement('li');
    li.textContent = item.text;
    dialog.querySelector('#continuation-supplements').append(li);
  }
  dialog.querySelectorAll('[data-close]').forEach(button => button.addEventListener('click', () => dialog.close()));
  dialog.querySelector('#confirm-continuation').addEventListener('click', () => {
    if (state.phase !== 'completed') return;
    const inputs = state.supplements.filter(item => item.task === state.task && item.status === 'next');
    if (!inputs.length) return;
    state.history.push({ task: state.task, result: '报告完成，结论不确定；原证据与报告保留', count: state.supplements.filter(item => item.task === state.task).length });
    state.task += 1;
    for (const item of inputs) state.supplements.push({ text: item.text, task: state.task, status: 'pending' });
    state.phase = 'running';
    dialog.close();
    update('已明确模拟创建关联新调查，独立预算，原报告保留。引用补充仍待纳入，未伪造真实 Agent 处理。');
  });
  dialog.showModal();
}

/** 切换布局并写入可分享地址，浏览器前进后退仍只改变风格。 */
function switchVariant(direction) {
  const keys = Object.keys(variants);
  state.variant = keys[(keys.indexOf(state.variant) + direction + keys.length) % keys.length];
  const url = new URL(window.location.href);
  url.searchParams.set('variant', state.variant);
  window.history.pushState(null, '', url);
  render();
  document.querySelector('#announcement').textContent = `已切换为 ${state.variant} ${variants[state.variant]}。模拟状态：${phaseNames[state.phase]}。`;
}

// 历史记录只存风格 URL，不伪装为持久化调查状态。
window.addEventListener('popstate', () => { state.variant = readVariant(); render(); });
document.querySelector('#previous-variant').addEventListener('click', () => switchVariant(-1));
document.querySelector('#next-variant').addEventListener('click', () => switchVariant(1));
document.addEventListener('keydown', event => {
  const target = event.target;
  // 编辑、原生控件和模态框保留自己的方向键语义，避免抢占输入与焦点。
  if (event.defaultPrevented || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey || target.closest('input, textarea, select, [contenteditable]:not([contenteditable="false"])') || document.querySelector('dialog[open]')) return;
  if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
    event.preventDefault();
    switchVariant(event.key === 'ArrowLeft' ? -1 : 1);
  }
});
state.variant = readVariant();
render();
