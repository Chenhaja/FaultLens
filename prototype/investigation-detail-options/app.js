'use strict';

const fixture = {
  id: 'INV-2026-0147',
  title: '支付 API 请求延迟升高',
  status: '已完成 · 结论不确定',
  target: 'payment-api / prod',
  window: '14:20–14:40',
  conclusion: '延迟与数据库连接等待同步升高，连接池饱和是优先排查假设，但现有材料不足以确认根因。',
  nextStep: '核对同期连接池配置变更，以及连接持有时长和发布记录。',
  evidence: [
    {
      id: 'E-01',
      type: '指标快照',
      title: 'P95 延迟升高',
      value: '2.84 s',
      summary: '基线约 320 ms；窗口后段持续抬升。',
      source: 'query_metrics · payment-api · prod',
      snapshot: '固定样本：14:20–14:40，每分钟聚合 20 个点。P95 从约 320 ms 升至 2.84 s。',
      limit: '只读固定样本，不能代表完整流量；时间上的同步不证明因果。'
    },
    {
      id: 'E-02',
      type: '指标快照',
      title: '连接池等待数为 34',
      value: '34',
      summary: 'pool wait 在同一窗口内与延迟同步上升。',
      source: 'query_metrics · pool.wait · payment-api',
      snapshot: '固定样本：连接池等待数峰值 34；该数值是保存的观测结果，不是实时查询。',
      limit: '仅保留本次调查使用的有界片段，未包含容量配置与所有连接生命周期。'
    },
    {
      id: 'E-03',
      type: '调用链快照',
      title: '单条 trace 的 pool.acquire 等待 2.36 s',
      value: '2.36 s',
      summary: '该 span 占这条样本请求耗时的主要部分。',
      source: 'get_trace · trace-7f31 · payment-api',
      snapshot: '固定样本：一条请求总耗时 2.91 s，其中 pool.acquire 2.36 s，db.query 0.18 s。',
      limit: '单条 trace 不能外推所有请求；相关不等于因果，也不构成根因确认。'
    }
  ],
  attempts: [
    {
      id: '#1',
      status: 'interrupted',
      label: '中断',
      detail: '执行环境中断；已保存 query_metrics 的结果检查点，未交付最终报告。',
      calls: [
        { name: 'query_metrics', state: '已保存', kind: 'actual', note: '底层实际查询 1 次，结果保存为 E-01 / E-02。' }
      ]
    },
    {
      id: '#2',
      status: 'recovered',
      label: '恢复后完成',
      detail: '从可靠检查点继续；复用已有指标结果，不重复查询源。',
      calls: [
        { name: 'query_metrics', state: '复用结果', kind: 'logical', note: '逻辑调用仍出现在调查记录中；底层没有第二次 query。', evidence: 'E-01' },
        { name: 'query_logs', state: '成功', kind: 'actual', note: '底层实际执行 1 次，结果用于交叉核对连接等待。' },
        { name: 'get_trace', state: '成功', kind: 'actual', note: '底层实际执行 1 次，保存 E-03 的固定 trace 快照。', evidence: 'E-03' }
      ]
    }
  ]
};

const state = {
  variant: 'A',
  sessionVisible: false
};

/** 从 URL 读取合法的方案标识，未知值统一回到方案 A。 */
function readVariant() {
  const url = new URL(window.location.href);
  const value = url.searchParams.get('variant');
  if (value === 'A' || value === 'B') return value;
  url.searchParams.set('variant', 'A');
  window.history.replaceState(null, '', url);
  return 'A';
}

/** 创建带有固定 class 和固定文本的轻量 DOM 节点。 */
function textElement(tagName, className, text) {
  const element = document.createElement(tagName);
  if (className) element.className = className;
  element.textContent = text;
  return element;
}

/** 返回调查详情页顶部的身份、状态和只读说明。 */
function renderIdentity() {
  return `
    <div class="breadcrumbs"><span>调查</span><span aria-hidden="true">/</span><strong>${fixture.id}</strong><span>/</span><span>详情只读</span></div>
    <div class="detail-heading">
      <div>
        <p class="eyebrow">INVESTIGATION DETAIL · FIXED FIXTURE</p>
        <h1>${fixture.title}</h1>
        <p class="detail-subtitle">调查 ${fixture.id} 由会话发起；此页用于阅读已保存的调查结果，不是第二个聊天入口。</p>
      </div>
      <div class="heading-status">
        <span class="status-badge"><span class="status-dot" aria-hidden="true"></span>${fixture.status}</span>
        <span class="readonly-label">只读详情</span>
      </div>
    </div>
    <div class="detail-actions">
      <button type="button" class="button button-primary" data-return-session>返回发起会话</button>
      <span>过程与证据在会话对应助手回答下按需展开</span>
    </div>`;
}

/** 返回 A/B 两个方案共用的调查范围与状态摘要。 */
function renderSummary() {
  return `
    <section class="summary-grid" aria-labelledby="summary-title">
      <h2 id="summary-title" class="sr-only">调查状态摘要</h2>
      <div class="summary-item"><span class="summary-label">调查目标</span><strong>${fixture.target}</strong></div>
      <div class="summary-item"><span class="summary-label">观测范围</span><strong>${fixture.window}</strong><small>固定模拟时间窗</small></div>
      <div class="summary-item"><span class="summary-label">执行尝试</span><strong>2 次</strong><small>#1 中断 · #2 恢复</small></div>
      <div class="summary-item"><span class="summary-label">报告状态</span><strong>已交付</strong><small>保留不确定性</small></div>
    </section>`;
}

/** 返回报告正文，证据引用使用只读对话框而不是外部数据链接。 */
function renderReport() {
  return `
    <section class="report" id="report" aria-labelledby="report-title">
      <div class="section-heading">
        <div>
          <p class="eyebrow">INVESTIGATION REPORT</p>
          <h2 id="report-title">调查报告</h2>
        </div>
        <span class="section-meta">范围内的保存结果</span>
      </div>
      <div class="conclusion-block">
        <span class="conclusion-label">主结论</span>
        <p>${fixture.conclusion}</p>
      </div>
      <div class="report-columns">
        <div>
          <h3>支持证据</h3>
          <div class="evidence-reference-list">
            <button type="button" class="evidence-reference" data-evidence="E-01"><span>E-01</span><strong>P95 升高</strong><small>2.84 s · 指标快照</small><b aria-hidden="true">↗</b></button>
            <button type="button" class="evidence-reference" data-evidence="E-02"><span>E-02</span><strong>pool wait</strong><small>34 · 指标快照</small><b aria-hidden="true">↗</b></button>
            <button type="button" class="evidence-reference" data-evidence="E-03"><span>E-03</span><strong>pool.acquire</strong><small>2.36 s · 调用链快照</small><b aria-hidden="true">↗</b></button>
          </div>
        </div>
        <div class="report-side-note">
          <h3>限制</h3>
          <p>只读固定样本；相关不证因果。单条 trace 不能外推全部请求，现有材料不足以确认根因。</p>
          <h3>下一步建议</h3>
          <p>${fixture.nextStep}</p>
        </div>
      </div>
    </section>`;
}

/** 返回绑定在助手回答下的过程摘要，模拟 issue #3 已确认的交互。 */
function renderSessionPreview() {
  return `
    <section id="session-preview" class="session-preview" aria-labelledby="session-title" ${state.sessionVisible ? '' : 'hidden'}>
      <div class="session-preview-heading">
        <div>
          <p class="eyebrow">ORIGINATING CHAT · PREVIEW</p>
          <h2 id="session-title">发起会话预览</h2>
        </div>
        <span class="session-note">返回后的示例</span>
      </div>
      <div class="assistant-answer">
        <div class="answer-meta"><span class="assistant-mark" aria-hidden="true">A</span><span>调查助手 · 固定示例回答</span></div>
        <p>当前证据支持优先检查连接池，但还不能确定根因。</p>
        <details class="answer-process">
          <summary>调查过程与证据 · 3 项</summary>
          <div class="answer-process-body">
            <p class="process-explanation">过程、工具结果和证据绑定这条助手回答；query_metrics 底层查询一次，query_logs 与 get_trace 成功。展开只展示可核对的摘要，不展示思维链。</p>
            <button type="button" class="bound-evidence" data-evidence="E-01"><span>E-01</span><strong>query_metrics</strong><small>P95 延迟 2.84 s</small><b>查看证据 ↗</b></button>
            <button type="button" class="bound-evidence" data-evidence="E-02"><span>E-02</span><strong>query_metrics</strong><small>pool wait 34 · 同次保存</small><b>查看证据 ↗</b></button>
            <button type="button" class="bound-evidence" data-evidence="E-03"><span>E-03</span><strong>get_trace</strong><small>成功 · pool.acquire 2.36 s</small><b>查看证据 ↗</b></button>
          </div>
        </details>
      </div>
      <p class="session-footer">会话是调查交互的唯一入口；此处的“预览”只模拟返回路径，不连接真实会话。</p>
    </section>`;
}

/** 返回方案 A 的只读详情页，不展示独立执行尝试时间线。 */
function renderVariantA() {
  return `
    <main id="main" class="page page-a">
      <div class="page-width">${renderIdentity()}
        ${renderSummary()}
        <div class="architecture-note architecture-note-a"><strong>方案 A · 独立调查详情只读</strong><span>简明状态摘要 + 最终报告。需要查看过程时返回发起会话，在对应回答下展开。</span></div>
        ${renderReport()}
        <div class="return-hint"><span class="hint-mark" aria-hidden="true">↩</span><p><strong>详情页不承担第二聊天。</strong>继续追问或查看过程证据，请返回发起调查的会话。</p><button type="button" class="text-button" data-return-session>打开会话预览</button></div>
        ${renderSessionPreview()}
      </div>
    </main>`;
}

/** 返回方案 B 的只读详情页，在同一数据下追加独立执行过程面板。 */
function renderVariantB() {
  return `
    <main id="main" class="page page-b">
      <div class="page-width">${renderIdentity()}
        ${renderSummary()}
        <div class="architecture-note architecture-note-b"><strong>方案 B · 详情 + 独立执行过程</strong><span>备选设计 · 尚未决定。额外面板可能重复 issue #3 已绑定在回答下的过程。</span></div>
        <div class="b-layout">
          <div class="b-report-column">${renderReport()}</div>
          ${renderProcessPanel()}
        </div>
        ${renderSessionPreview()}
      </div>
    </main>`;
}

/** 返回 B 方案的执行尝试、逻辑调用和底层实际执行记录。 */
function renderProcessPanel() {
  return `
    <section class="process-panel" id="process" aria-labelledby="process-title">
      <div class="section-heading process-heading">
        <div>
          <p class="eyebrow">EXECUTION HISTORY · OPTIONAL VIEW</p>
          <h2 id="process-title">独立执行过程</h2>
        </div>
        <span class="section-meta">额外入口</span>
      </div>
      <p class="process-warning">这是备选设计，不覆盖会话内的过程。它把调查尝试和工具记录单独列出，可能与对应助手回答重复。</p>
      <div class="attempt-list">
        ${fixture.attempts.map(attempt => `
          <details class="attempt" ${attempt.id === '#2' ? 'open' : ''}>
            <summary><span class="attempt-number">执行尝试 ${attempt.id}</span><span class="attempt-state state-${attempt.status}">${attempt.label}</span></summary>
            <p class="attempt-detail">${attempt.detail}</p>
            <div class="call-list">
              ${attempt.calls.map(call => `
                <div class="tool-call">
                  <div class="tool-call-top"><code>${call.name}</code><span class="call-state call-${call.kind}">${call.state}</span></div>
                  <p>${call.note}</p>
                  ${call.evidence ? `<button type="button" class="inline-evidence" data-evidence="${call.evidence}">引用 ${call.evidence} ↗</button>` : ''}
                </div>`).join('')}
            </div>
          </details>`).join('')}
      </div>
      <div class="execution-key">
        <h3>如何读这组记录</h3>
        <dl>
          <div><dt>逻辑调用</dt><dd>调查记录中的调用意图；不等于每次都向数据源发起查询。</dd></div>
          <div><dt>底层执行</dt><dd>实际发生的查询/获取；query_metrics 只有一次，恢复后复用保存结果。</dd></div>
        </dl>
      </div>
    </section>`;
}

/** 渲染页面并重新绑定当前方案需要的按钮。 */
function render() {
  document.body.dataset.variant = state.variant;
  document.querySelector('#app').innerHTML = state.variant === 'A' ? renderVariantA() : renderVariantB();
  document.querySelectorAll('.variant-switcher [data-variant]').forEach(button => {
    const active = button.dataset.variant === state.variant;
    button.classList.toggle('active', active);
    button.setAttribute('aria-pressed', String(active));
  });
  document.querySelectorAll('[data-evidence]').forEach(button => {
    button.addEventListener('click', () => openEvidence(button.dataset.evidence));
  });
  document.querySelectorAll('[data-return-session]').forEach(button => {
    button.addEventListener('click', showSessionPreview);
  });
}

/** 打开对应证据快照的只读元数据说明，不重新查询数据源。 */
function openEvidence(id) {
  const item = fixture.evidence.find(entry => entry.id === id);
  if (!item) return;
  const dialog = document.querySelector('#evidence-dialog');
  const heading = document.createElement('div');
  heading.className = 'dialog-heading';
  const kicker = textElement('p', 'eyebrow', `${item.id} · ${item.type}`);
  const closeButton = textElement('button', 'dialog-close', '关闭');
  closeButton.type = 'button';
  closeButton.addEventListener('click', () => dialog.close());
  heading.append(kicker, closeButton);

  const title = textElement('h2', '', item.title);
  title.id = 'evidence-dialog-title';
  const badge = textElement('p', 'dialog-badge', '固定模拟快照 · 未发起真实查询');
  const metadata = document.createElement('dl');
  metadata.className = 'source-metadata';
  addMetadata(metadata, '调查', `${fixture.id} · ${fixture.target}`);
  addMetadata(metadata, '观测范围', fixture.window);
  addMetadata(metadata, '来源', item.source);
  addMetadata(metadata, '处理方式', '仅展示已保存的有界结果，不覆盖上游数据。');

  const snapshotHeading = textElement('h3', '', '快照内容');
  const snapshot = textElement('pre', 'snapshot', item.snapshot);
  const limitHeading = textElement('h3', '', '限制');
  const limit = textElement('p', 'dialog-copy', item.limit);
  const note = textElement('p', 'dialog-note', '这是原型内的只读说明；fixture 标识不是可访问的数据源链接。');
  dialog.replaceChildren(heading, title, badge, metadata, snapshotHeading, snapshot, limitHeading, limit, note);
  dialog.showModal();
}

/** 将一条固定元数据以可读的 dt/dd 对加入证据说明。 */
function addMetadata(list, label, value) {
  list.append(textElement('dt', '', label), textElement('dd', '', value));
}

/** 显示从详情返回发起会话后的绑定式过程预览。 */
function showSessionPreview() {
  state.sessionVisible = true;
  render();
  const preview = document.querySelector('#session-preview');
  preview.scrollIntoView({ behavior: 'smooth', block: 'start' });
  document.querySelector('#announcement').textContent = '已打开发起会话预览；过程与证据绑定在对应助手回答下。';
}

/** 更新 URL 并切换方案，保留同一固定调查数据和当前返回预览状态。 */
function switchVariant(variant) {
  if (variant !== 'A' && variant !== 'B') return;
  if (variant === state.variant) return;
  state.variant = variant;
  const url = new URL(window.location.href);
  url.searchParams.set('variant', variant);
  window.history.pushState(null, '', url);
  render();
  document.querySelector('#announcement').textContent = `已切换到方案 ${variant}。数据、状态摘要和报告保持不变。`;
  window.scrollTo({ top: 0, behavior: 'smooth' });
}

/** 用左右方向键切换方案，避免在对话框打开时抢占键盘操作。 */
function handleKeyboard(event) {
  if (event.defaultPrevented || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
  if (document.querySelector('dialog[open]')) return;
  if (event.key === 'ArrowLeft') switchVariant('A');
  if (event.key === 'ArrowRight') switchVariant('B');
}

state.variant = readVariant();
render();
document.querySelectorAll('.variant-switcher [data-variant]').forEach(button => {
  button.addEventListener('click', () => switchVariant(button.dataset.variant));
});
window.addEventListener('popstate', () => {
  state.variant = readVariant();
  render();
});
document.addEventListener('keydown', handleKeyboard);
