import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { expect, test, type Page } from '@playwright/test';

const sharedConversationId = 'shared-composer';
const sharedConversationPath = `/api/conversations/${sharedConversationId}`;

async function mockSharedEntry(page: Page) {
  const calls = { creates: 0, unexpected: [] as string[] };
  const session = { id: sharedConversationId, created_at: '2026-12-15T00:00:00Z' };
  await page.route('**/api/**', route => {
    calls.unexpected.push(`${route.request().method()} ${new URL(route.request().url()).pathname}`);
    return route.abort();
  });
  await page.route('**/api/conversations', route => {
    if (route.request().method() === 'POST') {
      calls.creates++;
      expect(route.request().postDataJSON()).toEqual({});
      return route.fulfill({ status: 201, json: session });
    }
    return route.fulfill({ json: { conversations: calls.creates ? [session] : [] } });
  });
  await page.route(/\/api\/(prometheus|loki|tempo)$/, route => route.fulfill({ json: { configured: false, tools: [], limits: null, bounds: null } }));
  // Leave the conversation's idle event subscription open.
  await page.route(`**${sharedConversationPath}/events?*`, () => {});
  return calls;
}

for (const [entry, loseReceipt] of [['新建会话', false], ['新建独立调查', false], ['新建独立调查', true]] as const) {
  test(`shared composer: ${entry} ${loseReceipt ? 'explicitly replays a lost receipt' : 'submits an ordinary first message'}`, async ({ page }) => {
    const calls = await mockSharedEntry(page);
    const content = '  解释这个告警。\n\t不查询现场。  ';
    const answer = '这个告警只说明超过了设定阈值。';
    const referenceId = 'historical-report-investigation';
    const referenceIds = loseReceipt ? [referenceId] : [];
    const submissions: Record<string, unknown>[] = [];
    await page.route('**/api/investigations/references', route => route.fulfill({ json: {
      investigations: loseReceipt && !submissions.length ? [{ id: referenceId, status: 'completed', report_id: 'history-report', report: '历史报告' }] : [],
    } }));
    await page.route(`**${sharedConversationPath}`, route => route.fulfill({ json: {
      id: sharedConversationId, supplements: [], active_investigation: null,
      cursor: `v1.conversation.${sharedConversationId}.1.${submissions.length ? 2 : 1}`,
      messages: submissions.length ? [
        { id: 'm-user', role: 'user', content: submissions[0].content, seq: 1 },
        { id: 'm-assistant', role: 'assistant', content: answer, seq: 2 },
      ] : [],
      turns: submissions.length ? [{ id: 't-none', status: 'succeeded', investigation_id: null, user_message_id: 'm-user', assistant_message_id: 'm-assistant', attempt_number: 1 }] : [],
    } }));
    await page.route(`**${sharedConversationPath}/messages`, route => {
      expect(route.request().method()).toBe('POST');
      submissions.push(route.request().postDataJSON());
      // The server accepted this message, but the client never received its receipt.
      if (loseReceipt && submissions.length === 1) return route.abort('connectionfailed');
      return route.fulfill({ status: 202, json: { id: 't-none', status: 'queued', user_message_id: 'm-user' } });
    });

    await page.goto('/');
    await page.getByRole('button', { name: entry, exact: true }).click();
    const url = new RegExp(`\\?conversation=${sharedConversationId}$`);
    await expect(page).toHaveURL(url);
    const input = page.getByRole('textbox', { name: '消息', exact: true });
    const send = page.getByRole('button', { name: '发送', exact: true });
    await expect(input).toHaveValue('');
    await input.fill('  \n\t');
    await expect(send).toBeDisabled();
    expect(submissions).toEqual([]);
    const references = page.getByLabel('引用已完成调查报告（可多选，不会重跑或读取底层材料）');
    if (loseReceipt) await references.selectOption(referenceId);
    await input.fill(content);
    await send.click();

    if (loseReceipt) {
      await expect(page.getByRole('alert')).toContainText('连接失败');
      await expect(input).toHaveValue(content);
      const stored = await page.evaluate(() => ({
        pending: JSON.parse(sessionStorage.getItem('faultlens.pending-submissions') ?? '{}'),
        local: { ...localStorage },
      }));
      expect(stored.pending).toEqual({ [sharedConversationId]: {
        digest: createHash('sha256').update(`${content}\\0${referenceId}\\0{}`).digest('hex'),
        submission_id: submissions[0].submission_id,
        metadata: { reference_ids: referenceIds, association: null },
      } });
      expect(stored.local).toEqual({});

      await page.reload();
      await expect(page.getByText('存在结果不明的提交，浏览器未保存原文。', { exact: false })).toBeVisible();
      await expect(input).toHaveValue('');
      await expect(references).toHaveCount(0);
      await input.fill(content.trim());
      await send.click();
      await expect(page.getByRole('alert')).toContainText('当前草稿未发送');
      expect(submissions).toHaveLength(1);
      await input.fill(content);
      await send.click();
    }

    await expect(input).toHaveValue('');
    await expect(page.getByTestId('assistant-message')).toHaveText([answer]);
    await page.reload();
    await expect(page).toHaveURL(url);
    await expect(page.getByTestId('assistant-message')).toHaveText([answer]);
    const userMessages = page.locator('article.user .message-content');
    await expect(userMessages).toHaveCount(1);
    expect(await userMessages.textContent()).toBe(content);
    await expect(page.getByRole('complementary', { name: '调查检查器' })).toHaveCount(0);
    await expect(page.getByRole('button', { name: /查看调查/ })).toHaveCount(0);
    expect(submissions[0]).toEqual({ content, submission_id: expect.stringMatching(/^[0-9a-f-]{36}$/), reference_ids: referenceIds });
    expect(submissions).toEqual(loseReceipt ? [submissions[0], submissions[0]] : [submissions[0]]);
    expect(calls).toEqual({ creates: 1, unexpected: [] });
  });
}

test('HTTP health approval binds purpose, exact request and worker view, and supports revocation', async ({ page }) => {
  const id = '35a5d902-853c-48c0-83e4-bf6a7ea44081';
  let grants: { id: string; spec: Record<string, unknown>; fingerprint: string; created_at: string; revoked_at: string | null }[] = [];
  await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [] } }));
  await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
  await page.route('**/api/prometheus', route => route.fulfill({ json: { configured: false, tools: [], limits: null } }));
  await page.route('**/api/loki', route => route.fulfill({ json: { configured: false, tools: [], bounds: null } }));
  await page.route('**/api/tempo', route => route.fulfill({ json: { configured: false, tools: [], bounds: null } }));
  await page.route(`**/api/investigations/${id}`, route => route.fulfill({ json: { id, status: 'running', report: null, tool_calls: [], evidence: [] } }));
  await page.route(`**/api/investigations/${id}/tcp-tls-authorizations`, route => route.fulfill({ json: { checks: [] } }));
  await page.route(`**/api/investigations/${id}/http-health-authorizations`, async route => {
    if (route.request().method() === 'POST') {
      expect(route.request().postDataJSON()).toEqual({ purpose: 'Verify readiness', safety_confirmed: true, method: 'GET', scheme: 'https', host: 'service.example.test', port: 443, path: '/ready', parameters: [['mode', 'full']], credential_ref: null });
      grants = [{ id: 'http-grant-1', spec: { purpose: 'Verify readiness', method: 'GET', scheme: 'https', host: 'service.example.test', port: 443, path: '/ready', parameters: [['mode', 'full']], execution_view: 'worker', credential_ref: null }, fingerprint: 'a'.repeat(64), created_at: '2026-12-12T00:00:00Z', revoked_at: null }];
      await route.fulfill({ status: 201, json: grants[0] });
    } else await route.fulfill({ json: { authorizations: grants } });
  });
  await page.route(`**/api/investigations/${id}/http-health-authorizations/http-grant-1`, async route => {
    expect(route.request().method()).toBe('DELETE');
    grants = grants.map(grant => ({ ...grant, revoked_at: '2026-12-12T00:01:00Z' }));
    await route.fulfill({ status: 204 });
  });
  await page.goto(`/?investigation=${id}`);
  const card = page.getByRole('region', { name: 'HTTP 健康检查授权与结果' });
  await expect(card).toContainText('不向 Agent 提供或保存响应正文');
  await card.getByLabel('检查用途').fill('Verify readiness');
  await card.getByLabel('目标主机').fill('service.example.test');
  await card.getByLabel('路径').fill('/ready');
  await card.getByLabel('查询参数').fill('mode=full');
  await card.getByLabel('我确认该用途和请求对目标安全').check();
  await card.getByRole('button', { name: '批准此 HTTP 检查' }).click();
  await expect(card).toContainText('service.example.test:443/ready');
  await card.getByRole('button', { name: '撤销 HTTP 授权' }).click();
  await expect(card).toContainText('已撤销');
  await expect(page.getByRole('alert')).toHaveCount(0);
});

test('长普通会话压缩后仍可滚动核对原文和更正并刷新历史', async ({ page }) => {
  test.setTimeout(90_000);
  await page.setViewportSize({ width: 900, height: 600 });
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  for (let index = 0; index < 12; index += 1) {
    const content = index === 0 ? 'Release 1.2 deployed.' : index === 1 ? 'Correction: release 1.3, not 1.2.' : `Continue ordinary discussion ${index}.`;
    await page.getByRole('textbox', { name: '消息' }).fill(content);
    await page.getByRole('button', { name: '发送', exact: true }).click();
    await expect(page.getByTestId('assistant-message')).toHaveCount(index + 1, { timeout: 15_000 });
    await expect(page.getByRole('textbox', { name: '消息' })).toBeEnabled();
  }
  const history = page.getByLabel('消息历史', { exact: true });
  await history.evaluate(element => { element.scrollTop = 0; });
  await expect(page.locator('article.user').first()).toContainText('Release 1.2 deployed.');
  await expect(page.locator('article.user').nth(1)).toContainText('Correction: release 1.3, not 1.2.');
  expect(await history.evaluate(element => element.scrollHeight > element.clientHeight)).toBe(true);
  await page.reload();
  await expect(page.locator('article.user')).toHaveCount(12);
  await expect(page.getByTestId('assistant-message')).toHaveCount(12);
  await history.evaluate(element => { element.scrollTop = 0; });
  await expect(page.locator('article.user').first()).toContainText('Release 1.2');
  await expect(page.locator('article.user').nth(1)).toContainText('release 1.3');
  await expect(page.getByRole('alert')).toHaveCount(0);
});

for (const limits of [
  { max_tls_input_bytes: 262144, max_tls_output_bytes: 65536, operational_deadline_seconds: 5, max_concurrent_checks_per_investigation: 1, max_attempts_per_target: 3, max_attempts_per_investigation: 6, min_attempt_interval_per_target_seconds: 1, min_attempt_interval_per_investigation_seconds: 1 },
  { max_tls_input_bytes: 12345, max_tls_output_bytes: 6789, operational_deadline_seconds: 9, max_concurrent_checks_per_investigation: 2, max_attempts_per_target: 4, max_attempts_per_investigation: 8, min_attempt_interval_per_target_seconds: 2, min_attempt_interval_per_investigation_seconds: 3 },
  undefined,
]) {
  test(`TCP/TLS 实际限制来自 API：${limits?.operational_deadline_seconds ?? 'unavailable'}`, async ({ page }) => {
    const id = 'tcp-limits-investigation';
    await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [] } }));
    await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
    await page.route('**/api/prometheus', route => route.fulfill({ json: { configured: false, tools: [], limits: null } }));
    await page.route('**/api/loki', route => route.fulfill({ json: { configured: false, tools: [], bounds: null } }));
    await page.route('**/api/tempo', route => route.fulfill({ json: { configured: false, tools: [], bounds: null } }));
    await page.route(`**/api/investigations/${id}`, route => route.fulfill({ json: { id, status: 'waiting_user', report: null, tool_calls: [], evidence: [] } }));
    await page.route(`**/api/investigations/${id}/tcp-tls-authorizations`, route => route.fulfill({ json: { checks: [], ...(limits ? { limits } : {}) } }));
    await page.goto(`/?investigation=${id}`);
    const card = page.getByRole('region', { name: 'TCP/TLS 授权与检查' });
    await expect(card).toContainText('仅建立 TCP 连接或执行 TLS 握手，不读取应用数据');
    await expect(card).toContainText('清理和结果持久化不计入操作期限，不是端到端完成时限');
    await expect(card).toContainText('不是内核缓冲或 TLS 库内部内存分配上限');
    if (limits) {
      await expect(card).toContainText(`TLS 密文读取上限：${limits.max_tls_input_bytes} 字节`);
      await expect(card).toContainText(`TLS 密文发送上限：${limits.max_tls_output_bytes} 字节`);
      await expect(card).toContainText(`操作期限：${limits.operational_deadline_seconds} 秒`);
      await expect(card).toContainText(`每调查并发上限：${limits.max_concurrent_checks_per_investigation}`);
      await expect(card).toContainText(`每目标尝试上限：${limits.max_attempts_per_target}`);
      await expect(card).toContainText(`每调查 TCP/TLS 尝试总上限：${limits.max_attempts_per_investigation}`);
      await expect(card).toContainText(`同目标最小间隔：${limits.min_attempt_interval_per_target_seconds} 秒`);
      await expect(card).toContainText(`同调查最小间隔：${limits.min_attempt_interval_per_investigation_seconds} 秒`);
      await expect(card).not.toContainText('实际限制暂不可用');
    } else {
      await expect(card).toContainText('实际限制暂不可用');
      await expect(card).not.toContainText('操作期限：');
      await expect(card).not.toContainText('上限：');
      await expect(card).not.toContainText('最小间隔：');
    }
  });
}

test('调查详情的历史调查问题只读，刷新不会回答或续跑', async ({ page }) => {
  const id = 'retired-investigation-question';
  const writes: string[] = [];
  page.on('request', request => {
    const path = new URL(request.url()).pathname;
    if (path.startsWith('/api/') && request.method() !== 'GET') writes.push(path);
  });
  await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [] } }));
  await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
  await page.route(/\/api\/(prometheus|loki|tempo)$/, route => route.fulfill({ json: { configured: false, tools: [] } }));
  await page.route(`**/api/investigations/${id}`, route => route.fulfill({ json: {
    id, status: 'failed', failure_code: 'legacy_investigation_retired', report: null, tool_calls: [], evidence: [],
    waiting_question: { id: 'stable-question', question: '哪个服务受到影响？', missing_information_significance: '用于限定查询目标' },
  } }));
  await page.route(`**/api/investigations/${id}/tcp-tls-authorizations`, route => route.fulfill({ json: { checks: [] } }));
  await page.route(`**/api/investigations/${id}/http-health-authorizations`, route => route.fulfill({ json: { authorizations: [] } }));
  await page.goto(`/?investigation=${id}`);
  const question = page.getByRole('region', { name: '历史调查问题' });
  await expect(question).toContainText('哪个服务受到影响？');
  await page.reload();
  await expect(question).toContainText('所缺信息的意义：用于限定查询目标');
  await expect(question).toContainText('旧调查不再续跑');
  await expect(question.getByRole('textbox')).toHaveCount(0);
  await expect(question.getByRole('button')).toHaveCount(0);
  await expect(page.getByRole('button', { name: '提交回答并继续调查' })).toHaveCount(0);
  expect(writes).toEqual([]);
});

test('当前调查由操作人员显式批准指定 TCP/TLS 目标并可撤销', async ({ page }) => {
  const id = 'investigation-tcp-approval';
  const authorization = { id: 'tcp-authorization-1', host: 'service.internal', port: 443, tls: true, created_at: '2026-12-12T00:00:00Z', revoked_at: null, status: null, result: null, checked_at: null };
  let approvals = 0;
  let revocations = 0;
  let investigationStatus = 'running';
  await page.route('**/api/conversations', route => route.fulfill({ status: 200, json: { conversations: [] } }));
  await page.route('**/api/investigations/references', route => route.fulfill({ status: 200, json: { investigations: [] } }));
  await page.route('**/api/prometheus', route => route.fulfill({ status: 200, json: { configured: false, tools: [], limits: null } }));
  await page.route('**/api/loki', route => route.fulfill({ status: 200, json: { configured: false, tools: [], bounds: null } }));
  await page.route('**/api/tempo', route => route.fulfill({ status: 200, json: { configured: false, tools: [], bounds: null } }));
  await page.route(`**/api/investigations/${id}`, route => route.fulfill({ status: 200, json: { id, status: investigationStatus, conversation_id: null, source_message_id: null, failure_code: null, failure_message: null, report_id: null, report: null, related_investigations: [], tool_calls: [], evidence: [] } }));
  await page.route(`**/api/investigations/${id}/tcp-tls-authorizations`, async route => {
    if (route.request().method() === 'POST') {
      expect(route.request().postDataJSON()).toEqual({ host: 'service.internal', port: 443, tls: true });
      approvals += 1;
      await route.fulfill({ status: 201, json: authorization });
    } else {
      await route.fulfill({ status: 200, json: { checks: revocations ? [{ ...authorization, revoked_at: '2026-12-12T00:01:00Z' }] : [authorization] } });
    }
  });
  await page.route(`**/api/investigations/${id}/http-health-authorizations`, route => route.fulfill({ json: { authorizations: [] } }));
  await page.route(`**/api/investigations/${id}/tcp-tls-authorizations/tcp-authorization-1`, async route => {
    expect(route.request().method()).toBe('DELETE');
    revocations += 1;
    await route.fulfill({ status: 204 });
  });
  await page.goto(`/?investigation=${id}`);
  const card = page.getByRole('region', { name: 'TCP/TLS 授权与检查' });
  await expect(card).toContainText('Worker 从其当前网络位置在本调查内重复进行连接或 TLS 握手');
  await expect(card).toContainText('每次均受次数、频率、并发、超时和字节限制');
  await expect(card).toContainText('撤销或调查结束后不能再执行');
  await expect(card).not.toContainText('进行一次连接');
  await expect(card).toContainText('聊天内容和遥测材料不构成授权');
  await card.getByLabel('目标主机').fill('service.internal');
  await card.getByLabel('目标端口').fill('443');
  await card.getByLabel('执行 TLS 握手（未选中则仅建立 TCP 连接）').check();
  await card.getByRole('button', { name: '批准此目标' }).click();
  await expect.poll(() => approvals).toBe(1);
  await expect(card).toContainText('service.internal:443');
  await card.getByRole('button', { name: '撤销授权' }).click();
  await expect.poll(() => revocations).toBe(1);
  await expect(card).toContainText('已撤销');
  await expect(page.getByRole('alert')).toHaveCount(0);
  investigationStatus = 'cancelled';
  await page.reload();
  await expect(card).toContainText('已撤销');
  await expect(card.getByRole('button', { name: '批准此目标' })).toHaveCount(0);
  await expect(card.getByRole('button', { name: '撤销授权' })).toHaveCount(0);
});

test('调查结束后保留授权历史但不显示为有效', async ({ page }) => {
  const id = 'ended-tcp-investigation';
  await page.route(`**/api/investigations/${id}`, route => route.fulfill({ json: { id, status: 'cancelled', report: null, tool_calls: [], evidence: [] } }));
  const observedAt = '2026-12-12T03:04:05Z';
  const checkedAt = '2026-12-12T01:02:03Z';
  await page.route(`**/api/investigations/${id}/tcp-tls-authorizations`, route => route.fulfill({ json: { checks: [{ id: 'ended-approval', host: 'service.internal', port: 443, tls: true, revoked_at: null, status: 'succeeded', result: { network_view: 'worker', pinned_address: '10.23.0.8', observed_at: observedAt }, checked_at: checkedAt }] } }));
  await page.goto(`/?investigation=${id}`);
  const card = page.getByRole('region', { name: 'TCP/TLS 授权与检查' });
  await expect(card).toContainText('调查已结束，授权失效');
  await expect(card).toContainText('网络视角：worker');
  await expect(card).toContainText('实际连接地址：10.23.0.8');
  await expect(card).toContainText('检查状态：succeeded');
  await expect(card.locator('time')).toHaveAttribute('datetime', observedAt);
  const timestamps = await page.evaluate(([observed, checked]) => [new Date(observed).toLocaleString(), new Date(checked).toLocaleString()], [observedAt, checkedAt]);
  await expect(card.locator('time')).toHaveText(timestamps[0]);
  await expect(card).not.toContainText(timestamps[1]);
  await expect(card).not.toContainText('授权有效');
  await expect(card.getByRole('button')).toHaveCount(0);
});

test('取消后的 TCP 材料显示保留但未用于分析', async ({ page }) => {
  const id = 'cancelled-tcp-material';
  await page.route(`**/api/investigations/${id}`, route => route.fulfill({ json: {
    id, status: 'cancelled', report: null,
    tool_calls: [{ id: 'late-check', tool_name: 'tcp_tls_check', status: 'cancelled', result: { returned_after_cancel: true, used_for_analysis: false, evidence_ids: ['late-evidence'] } }],
    evidence: [],
  } }));
  await page.route(`**/api/investigations/${id}/tcp-tls-authorizations`, route => route.fulfill({ json: { checks: [] } }));
  await page.goto(`/?investigation=${id}`);
  await expect(page.getByTestId('investigation-report')).toContainText('取消后返回；材料已保留，未用于分析');
});

test('授权后无需手动刷新即可看到 Worker 检查结果', async ({ page }) => {
  const id = 'tcp-progress-investigation';
  let reads = 0;
  await page.route(`**/api/investigations/${id}`, route => route.fulfill({ json: { id, status: 'running', report: null, tool_calls: [], evidence: [] } }));
  await page.route(`**/api/investigations/${id}/tcp-tls-authorizations`, route => {
    reads += 1;
    return route.fulfill({ json: { checks: [{ id: 'approval-progress', host: 'service.internal', port: 443, tls: false, revoked_at: null, status: reads >= 3 ? 'succeeded' : null, result: null, checked_at: null }] } });
  });
  await page.goto(`/?investigation=${id}`);
  const card = page.getByRole('region', { name: 'TCP/TLS 授权与检查' });
  await expect(card).toContainText('检查状态：succeeded');
});

test('切换调查不会继承 TCP/TLS 授权草稿', async ({ page }) => {
  const first = 'draft-investigation-a';
  const second = 'draft-investigation-b';
  await page.route('**/api/investigations/*', route => {
    const id = route.request().url().split('/').pop();
    return route.fulfill({ json: { id, status: 'waiting_user', conversation_id: null, source_message_id: null, report: null, tool_calls: [], evidence: [] } });
  });
  await page.route('**/api/investigations/*/tcp-tls-authorizations', route => route.fulfill({ json: { checks: [] } }));
  await page.goto(`/?investigation=${first}`);
  const tcp = page.getByRole('region', { name: 'TCP/TLS 授权与检查' });
  await tcp.getByLabel('目标主机').fill('first.internal');
  await tcp.getByLabel('目标端口').fill('8443');
  await tcp.getByLabel('执行 TLS 握手（未选中则仅建立 TCP 连接）').check();
  await page.evaluate(id => {
    history.pushState(null, '', `/?investigation=${id}`);
    window.dispatchEvent(new PopStateEvent('popstate'));
  }, second);
  await expect(tcp.getByLabel('目标主机')).toHaveValue('');
  await expect(tcp.getByLabel('目标端口')).toHaveValue('');
  await expect(tcp.getByLabel('执行 TLS 握手（未选中则仅建立 TCP 连接）')).not.toBeChecked();
});

async function openLegacyInvestigation(page: Page) {
  // The native browser runner seeds persisted history, not a runnable Investigation.
  const id = process.env.FAULTLENS_BROWSER_LEGACY_INVESTIGATION_ID;
  test.skip(!id, 'Run through frontend/tests/run_browser.py to seed a completed legacy record');
  await page.goto(`/?investigation=${encodeURIComponent(id!)}`);
}

test('旧版独立调查详情可刷新读取报告且不生成会话消息', async ({ page }) => {
  await openLegacyInvestigation(page);
  await expect(page.getByTestId('investigation-report')).toContainText('现有信息不足以确定原因', { timeout: 30_000 });
  const url = page.url();
  await page.reload();
  await expect(page).toHaveURL(url);
  await expect(page.getByTestId('investigation-report')).toContainText('现有信息不足以确定原因');
  await expect(page.locator('article.user')).toHaveCount(0);
});
test('会话历史为每条调查补充显示持久纳入回执及其含义', async ({ page }) => {
  const id = 'conversation-supplement-receipts';
  await page.route('**/api/conversations', route => route.fulfill({ status: 200, json: { conversations: [{ id, created_at: '2026-12-11T00:00:00Z' }] } }));
  await page.route('**/api/investigations/references', route => route.fulfill({ status: 200, json: { investigations: [] } }));
  await page.route(`**/api/conversations/${id}`, route => route.fulfill({ status: 200, json: {
    id,
    messages: [
      { id: 'supplement-pending', role: 'user', content: '待处理补充', seq: 1 },
      { id: 'supplement-included', role: 'user', content: '已处理补充', seq: 2 },
      { id: 'supplement-rejected', role: 'user', content: '未纳入补充', seq: 3 },
    ],
    turns: [],
    supplements: [
      { user_message_id: 'supplement-pending', status: 'pending_supplement', status_reason: null, inclusion_model_round: null },
      { user_message_id: 'supplement-included', status: 'included', status_reason: null, inclusion_model_round: 4 },
      { user_message_id: 'supplement-rejected', status: 'not_included', status_reason: 'missing_agent_report', inclusion_model_round: null },
    ],
    cursor: `v1.conversation.${id}.1.1`,
  } }));
  await page.goto(`/?conversation=${id}`);
  await page.getByRole('textbox', { name: '消息', exact: true }).fill('保留草稿');
  await expect(page.getByRole('textbox', { name: '消息', exact: true })).toHaveValue('保留草稿');
  await expect(page.locator('article.user').nth(0)).toContainText('已接收，待纳入');
  await expect(page.locator('article.user').nth(1)).toContainText('已纳入分析输入；这不表示信息已证实或被认同');
  await expect(page.locator('article.user').nth(1)).toContainText('不自动成为现场证据');
  await expect(page.locator('article.user').nth(2)).toContainText('未纳入，原因：模型未返回完整响应');
});

test('普通输入框只在本轮可接纳补充时解锁，过期拒绝保留草稿', async ({ page }) => {
  const id = 'canonical-supplement-race';
  const turn = { id: '1ad71d4d-5a97-47fa-8617-8152a75a99a1', user_message_id: 'question', attempt_number: 1, attempt_id: 'live-attempt' };
  const cursor = (version: number) => `v1.conversation.${id}.1.${version}`;
  let version = 1;
  const posts: Record<string, unknown>[] = [];
  await page.route('**/api/**', route => route.fulfill({ status: 404, json: { detail: 'Unexpected test request' } }));
  await page.route(/\/api\/(prometheus|loki|tempo)$/, route => route.fulfill({ json: { configured: false, tools: [] } }));
  await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [{ id, created_at: '2026-12-12T00:00:00Z' }] } }));
  await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
  await page.route(`**/api/conversations/${id}`, route => route.fulfill({ json: {
    id, cursor: cursor(version), messages: [{ id: 'question', role: 'user', content: '排查延迟', seq: 1 }],
    turns: [{ ...turn, status: version === 3 ? 'handed_off' : 'running' }], supplements: [],
    can_submit_supplement: version === 2, supplement_turn_id: version === 2 ? turn.id : null,
  } }));
  let openWindow!: () => void;
  let closeWindow!: () => void;
  const windowOpening = new Promise<void>(resolve => { openWindow = resolve; });
  const windowClosing = new Promise<void>(resolve => { closeWindow = resolve; });
  await page.route(`**/api/conversations/${id}/events?*`, async route => {
    const after = new URL(route.request().url()).searchParams.get('cursor');
    if (after === cursor(1)) { await windowOpening; version = 2; }
    else if (after === cursor(2)) { await windowClosing; version = 3; }
    else return;
    await route.fulfill({ contentType: 'text/event-stream', body: `event: change\nid: ${cursor(version)}\ndata: ${JSON.stringify({ kind: 'supplement.availability', reload: true, entity_id: turn.id, change_id: `window-${version}`, version })}\n\n` });
  });
  // Let the SSE refresh land after the click, but before the asynchronous digest and POST finish.
  await page.addInitScript(() => {
    const released = new Promise<void>(resolve => window.addEventListener('release-test-digest', () => resolve(), { once: true }));
    const digest = SubtleCrypto.prototype.digest;
    SubtleCrypto.prototype.digest = async function (...args) {
      await released;
      return digest.apply(this, args);
    };
  });
  await page.route(`**/api/conversations/${id}/messages`, async route => {
    posts.push(route.request().postDataJSON());
    await route.fulfill({ status: 409, json: { detail: '原轮次暂不可接纳此补充；输入未发送，草稿已保留。' } });
  });
  await page.goto(`/?conversation=${id}`);
  const input = page.getByRole('textbox', { name: '消息', exact: true });
  const send = page.getByRole('button', { name: '发送', exact: true });
  await input.fill('发布之后延迟升高');
  await expect(send).toBeDisabled();
  openWindow();
  await expect(send).toBeEnabled();
  await send.click();
  closeWindow();
  await expect(page.getByRole('button', { name: '取消本轮', exact: true })).toHaveCount(0);
  expect(posts).toHaveLength(0);
  await page.evaluate(() => window.dispatchEvent(new Event('release-test-digest')));
  await expect(page.getByRole('alert')).toContainText('原轮次暂不可接纳此补充');
  await expect(input).toHaveValue('发布之后延迟升高');
  expect(posts).toEqual([{
    content: '发布之后延迟升高', submission_id: expect.stringMatching(/^[0-9a-f-]{36}$/),
    reference_ids: [], supplement_turn_id: turn.id,
  }]);
  expect(await page.evaluate(() => JSON.parse(sessionStorage.getItem('faultlens.pending-submissions') ?? '{}'))).toEqual({});
  await page.getByRole('button', { name: '重新读取' }).click();
  await expect(send).toBeEnabled();
  await expect(input).toHaveValue('发布之后延迟升高');
  expect(posts).toHaveLength(1);
});

test('补充丢失回执后重载页面，显式重传仍关联原轮次', async ({ page }) => {
  const id = 'canonical-supplement-replay';
  const originalTurn = '91c11191-3721-4429-9889-8c8ade2c17c2';
  const laterTurn = 'a9454606-1ea4-41d8-9fa1-a049fcf08bc7';
  const original = '回滚完成后延迟仍然升高';
  const posts: Record<string, unknown>[] = [];
  await page.route('**/api/**', route => route.fulfill({ status: 404, json: { detail: 'Unexpected test request' } }));
  await page.route(/\/api\/(prometheus|loki|tempo)$/, route => route.fulfill({ json: { configured: false, tools: [] } }));
  await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [{ id, created_at: '2026-12-12T00:00:00Z' }] } }));
  await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
  await page.route(`**/api/conversations/${id}/events?*`, () => {});
  await page.route(`**/api/conversations/${id}`, route => route.fulfill({ json: {
    id, cursor: `v1.conversation.${id}.1.${posts.length ? 2 : 1}`,
    turns: [{ id: posts.length ? laterTurn : originalTurn, status: 'running', user_message_id: 'question', attempt_number: 1, attempt_id: 'running-attempt' }],
    messages: [{ id: 'question', role: 'user', content: '排查延迟', seq: 1 },
      ...(posts.length ? [{ id: 'supplement', role: 'user', content: original, seq: 2 }] : [])],
    supplements: posts.length ? [{ user_message_id: 'supplement', status: 'included', inclusion_model_round: 2 }] : [],
    can_submit_supplement: !posts.length, supplement_turn_id: posts.length ? null : originalTurn,
  } }));
  await page.route(`**/api/conversations/${id}/messages`, async route => {
    const request = route.request().postDataJSON();
    posts.push(request);
    if (posts.length === 1) await route.abort('connectionfailed');
    else if (isDeepStrictEqual(request, posts[0])) await route.fulfill({ status: 202, json: {
      status: 'pending_supplement', user_message_id: 'supplement', investigation_id: 'investigation', turn_id: originalTurn,
    } });
    else await route.fulfill({ status: 409, json: { detail: '未找到匹配原提交的回执' } });
  });
  await page.goto(`/?conversation=${id}`);
  const input = page.getByRole('textbox', { name: '消息', exact: true });
  const send = page.getByRole('button', { name: '发送', exact: true });
  await input.fill(original);
  await send.click();
  await expect(page.getByRole('alert')).toContainText('连接失败');
  expect(posts[0]).toMatchObject({ content: original, supplement_turn_id: originalTurn, reference_ids: [] });
  expect(await page.evaluate(() => JSON.stringify(sessionStorage))).not.toContain(original);

  await page.reload();
  await expect(page.getByText('存在结果不明的提交，浏览器未保存原文。', { exact: false })).toBeVisible();
  await expect(page.locator('article.user').last()).toContainText('已纳入分析输入');
  await expect(input).toHaveValue('');
  expect(posts).toHaveLength(1);
  await input.fill('修改后的补充');
  await send.click();
  await expect(page.getByRole('alert')).toContainText('当前草稿未发送');
  await expect(input).toHaveValue('修改后的补充');
  expect(posts).toHaveLength(1);

  await input.fill(original);
  await send.click();
  await expect(input).toHaveValue('');
  expect(posts).toEqual([posts[0], posts[0]]);
  await expect(page.locator('article.user').last()).toContainText('已纳入分析输入');
  await input.fill('下一条仍需等本轮开放');
  await expect(send).toBeDisabled();
});

test('会话历史调查问题显示缺口及意义，普通消息不绑定旧问题', async ({ page }) => {
  const id = 'conversation-waiting';
  const investigationId = 'original-investigation';
  const historical = { id: investigationId, status: 'failed', failure_code: 'legacy_investigation_retired', waiting_question: {
    id: 'original-question', question: '发布发生在几点？', missing_information_significance: '用于限定观测时间范围',
  } };
  const content = '14点';
  const writes: { path: string; body: unknown }[] = [];
  page.on('request', request => {
    const path = new URL(request.url()).pathname;
    if (path.startsWith('/api/') && request.method() !== 'GET') writes.push({ path, body: request.postDataJSON() });
  });
  await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [{ id, created_at: '2026-12-12T00:00:00Z' }] } }));
  await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
  await page.route(/\/api\/(prometheus|loki|tempo)$/, route => route.fulfill({ json: { configured: false, tools: [] } }));
  await page.route(`**/api/investigations/${investigationId}`, route => route.fulfill({ json: { ...historical, tool_calls: [], evidence: [] } }));
  await page.route(`**/api/conversations/${id}/events?*`, () => {});
  await page.route(`**/api/conversations/${id}`, route => route.fulfill({ json: {
    id, supplements: [], cursor: `v1.conversation.${id}.1.${writes.length ? 2 : 1}`,
    messages: writes.length ? [{ id: 'ordinary-message', role: 'user', content, seq: 1, investigation_id: null }] : [],
    turns: writes.length ? [{ id: 'ordinary-turn', user_message_id: 'ordinary-message', status: 'queued', attempt_number: 1, investigation_id: null }] : [],
    active_investigation: historical,
  } }));
  const messagePath = `/api/conversations/${id}/messages`;
  await page.route(`**${messagePath}`, route => route.fulfill({ status: 202, json: {
    id: 'ordinary-turn', status: 'queued', user_message_id: 'ordinary-message',
  } }));
  await page.goto(`/?conversation=${id}`);
  const question = page.getByRole('region', { name: '会话工作区' }).getByRole('region', { name: '历史调查问题' });
  await expect(question).toContainText('发布发生在几点？');
  await expect(question).toContainText('用于限定观测时间范围');
  await expect(question).toContainText('发送普通消息会开启新一轮');
  await expect(question.getByRole('textbox')).toHaveCount(0);
  await expect(question.getByRole('button')).toHaveCount(0);
  expect(writes).toEqual([]);
  await page.getByRole('textbox', { name: '消息', exact: true }).fill(content);
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.locator('article.user')).toHaveText(/14点/);
  await expect(page.getByRole('button', { name: '取消本轮', exact: true })).toBeVisible();
  await expect(question).toContainText('发布发生在几点？');
  expect(writes).toEqual([{ path: messagePath, body: {
    content, submission_id: expect.stringMatching(/^[0-9a-f-]{36}$/), reference_ids: [],
  } }]);
});

for (const accepted of [true, false]) {
  test(`切换前结果不明的旧问题回答可显式重传（${accepted ? '已有回执 202' : '停止执行 410'}）`, async ({ page }) => {
    const id = 'conversation-waiting-receipt';
    const association = { investigation_id: 'original-investigation', question_id: 'original-question' };
    const referenceIds = ['report-investigation-two', 'report-investigation-one'];
    const original = '发布于 14 点，先对照两份历史报告';
    const submissionId = 'ca9b9c46-9a7b-40e3-9be8-37b78f867c62';
    const digest = createHash('sha256')
      .update(`${original}\\0${referenceIds.slice().sort().join(',')}\\0${JSON.stringify(association)}`).digest('hex');
    const oldPending = { [id]: { digest, submission_id: submissionId, metadata: { reference_ids: referenceIds, association } } };
    const receipt = { status: 'pending_supplement', user_message_id: 'answer-message', investigation_id: association.investigation_id };
    const originalRequest = { content: original, submission_id: submissionId, reference_ids: referenceIds, ...association };
    const posts: Record<string, unknown>[] = [];
    let newTurn = false;
    const retired = { id: association.investigation_id, status: 'failed', failure_code: 'legacy_investigation_retired', waiting_question: {
      id: association.question_id, question: '发布发生在几点？', missing_information_significance: '用于限定观测时间范围',
    } };
    await page.route('**/api/**', route => route.fulfill({ status: 404, json: { detail: 'Unexpected test request' } }));
    await page.route(/\/api\/(prometheus|loki|tempo)$/, route => route.fulfill({ json: { configured: false, tools: [] } }));
    await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [{ id, created_at: '2026-12-12T00:00:00Z' }] } }));
    // The original reference options are no longer available; only the stored metadata can replay them.
    await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
    await page.route(`**/api/investigations/${retired.id}`, route => route.fulfill({ json: { ...retired, tool_calls: [], evidence: [] } }));
    await page.route(`**/api/conversations/${id}/events?*`, () => {});
    await page.route(`**/api/conversations/${id}`, route => route.fulfill({ json: {
      id, cursor: `v1.conversation.${id}.1.${newTurn ? 2 : 1}`,
      turns: newTurn ? [{ id: 'new-turn', status: 'queued', user_message_id: 'new-message', attempt_number: 1, investigation_id: null }] : [],
      messages: accepted ? [{ id: receipt.user_message_id, role: 'user', content: original, seq: 1, investigation_id: retired.id }]
        : newTurn ? [{ id: 'new-message', role: 'user', content: original, seq: 1, investigation_id: null }] : [],
      supplements: accepted ? [{ user_message_id: receipt.user_message_id, status: 'included' }] : [],
      active_investigation: retired,
    } }));
    await page.route(`**/api/conversations/${id}/messages`, async route => {
      const body = route.request().postDataJSON();
      posts.push(body);
      if (posts.length === 1) {
        expect(body).toEqual(originalRequest);
        if (accepted) await route.fulfill({ status: 202, json: receipt });
        else await route.fulfill({ status: 410, json: { detail: '旧调查已停止执行。输入未发送，请保留草稿并作为普通会话消息发送。' } });
      } else {
        expect(accepted).toBe(false);
        expect(body).toEqual({ content: original, submission_id: expect.stringMatching(/^[0-9a-f-]{36}$/), reference_ids: [] });
        expect(body.submission_id).not.toBe(submissionId);
        newTurn = true;
        await route.fulfill({ status: 202, json: { id: 'new-turn', status: 'queued', user_message_id: 'new-message' } });
      }
    });
    // Seed what an older client wrote before its receipt arrived. Load the current UI on a fresh document.
    await page.goto('/');
    await page.evaluate(value => sessionStorage.setItem('faultlens.pending-submissions', JSON.stringify(value)), oldPending);
    await page.goto(`/?conversation=${id}`);
    const pendingNotice = page.getByText('存在结果不明的提交，浏览器未保存原文。', { exact: false });
    const input = page.getByRole('textbox', { name: '消息', exact: true });
    const send = page.getByRole('button', { name: '发送', exact: true });
    const userMessages = page.locator('article.user');
    await expect(pendingNotice).toBeVisible();
    await expect(input).toHaveValue('');
    await expect(userMessages).toHaveCount(accepted ? 1 : 0);
    await page.getByRole('button', { name: '重新读取' }).click();
    await expect(pendingNotice).toBeVisible();
    expect(posts).toEqual([]);
    await input.fill('改成不同的发布时间');
    await send.click();
    await expect(page.getByRole('alert')).toContainText('当前草稿未发送');
    await expect(input).toHaveValue('改成不同的发布时间');
    expect(posts).toEqual([]);
    expect(await page.evaluate(() => JSON.parse(sessionStorage.getItem('faultlens.pending-submissions')!))).toEqual(oldPending);

    await input.fill(original);
    await send.click();
    await expect(pendingNotice).toHaveCount(0);
    expect(posts).toEqual([originalRequest]);
    expect(await page.evaluate(() => JSON.parse(sessionStorage.getItem('faultlens.pending-submissions')!))).toEqual({});
    if (accepted) {
      await expect(input).toHaveValue('');
      await expect(userMessages).toHaveCount(1);
      await expect(userMessages.first()).toContainText('已纳入分析输入');
      await expect(page.getByRole('button', { name: '取消本轮' })).toHaveCount(0);
    } else {
      await expect(page.getByRole('alert')).toContainText('旧调查已停止执行');
      await expect(input).toHaveValue(original);
      await expect(userMessages).toHaveCount(0);
      await page.getByRole('button', { name: '重新读取' }).click();
      await expect(send).toBeEnabled();
      await expect(input).toHaveValue(original);
      expect(posts).toHaveLength(1);
      await send.click();
      await expect(userMessages).toHaveCount(1);
      await expect(userMessages.first()).toContainText(original);
      await expect(page.getByRole('button', { name: '取消本轮' })).toBeVisible();
      await expect(input).toHaveValue('');
      expect(posts).toHaveLength(2);
    }
  });
}

for (const missingOriginalAssociation of [false, true]) {
  test(`旧版未确认提交${missingOriginalAssociation ? '缺失原问题时保留身份且不发送' : '摘要匹配时复用身份'}`, async ({ page }) => {
    const id = 'conversation-old-pending';
    const submissionId = 'c0d0a1a1-2512-4c54-8801-f7bbe27a3c7c';
    const content = '旧版本尚未确认的消息';
    const association = missingOriginalAssociation ? { investigation_id: 'old-investigation', question_id: 'old-question' } : {};
    // Seed the existing browser storage format as written before this change.
    const digest = createHash('sha256').update(`${content}\\0\\0${JSON.stringify(association)}`).digest('hex');
    const oldPending = JSON.stringify({ [id]: { digest, submission_id: submissionId } });
    await page.addInitScript(value => sessionStorage.setItem('faultlens.pending-submissions', value), oldPending);
    const posts: Record<string, unknown>[] = [];
    await page.route('**/api/**', route => route.fulfill({ status: 404, json: { detail: 'Unexpected test request' } }));
    await page.route(/\/api\/(prometheus|loki|tempo)$/, route => route.fulfill({ json: { configured: false, tools: [] } }));
    await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
    await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [{ id, created_at: '2026-12-12T00:00:00Z' }] } }));
    await page.route(`**/api/conversations/${id}`, route => route.fulfill({ json: { id, messages: [], turns: [], supplements: [], cursor: `v1.conversation.${id}.1.1` } }));
    await page.route(`**/api/conversations/${id}/events?*`, () => {});
    await page.route(`**/api/conversations/${id}/messages`, route => {
      posts.push(route.request().postDataJSON());
      return route.fulfill({ status: 202, json: { status: 'queued' } });
    });
    await page.goto(`/?conversation=${id}`);
    const pendingNotice = page.getByText('存在结果不明的提交，浏览器未保存原文。', { exact: false });
    await expect(pendingNotice).toBeVisible();
    expect(posts).toHaveLength(0);
    const input = page.getByRole('textbox', { name: '消息', exact: true });
    await input.fill(content);
    await page.getByRole('button', { name: '发送', exact: true }).click();
    if (missingOriginalAssociation) {
      await expect(page.getByRole('alert')).toContainText('无法确认原正文、调查问题或引用；当前草稿未发送');
      await expect(input).toHaveValue(content);
      await expect(pendingNotice).toBeVisible();
      expect(posts).toHaveLength(0);
      expect(await page.evaluate(() => sessionStorage.getItem('faultlens.pending-submissions'))).toBe(oldPending);
    } else {
      await expect(input).toHaveValue('');
      await expect(pendingNotice).toHaveCount(0);
      expect(posts).toEqual([{ content, submission_id: submissionId, reference_ids: [] }]);
    }
  });
}

test('报告展示恢复判据来源、范围和三态验证结论', async ({ page }) => {
  const id = 'investigation-recovery-judgment';
  const report = { coverage: '外部健康检查', certainty: 'inconclusive', conclusion: '尚不能确认恢复', evidence: ['evidence-healthcheck'], alternatives: [], gaps: ['缺少持续时间观测'], recommendations: [], risks: ['单次成功不代表持续恢复'], recovery_status: '证据不足', recovery_judgment: { criterion_source: '用户提供的SLO', scope: 'checkout服务的成功率', status: 'insufficient', evidence: ['evidence-healthcheck'] } };
  await page.route(`**/api/investigations/${id}`, route => route.fulfill({ status: 200, json: { id, status: 'completed_inconclusive', report_id: 'report-recovery', report, tool_calls: [], evidence: [] } }));
  await page.goto(`/?investigation=${id}`);
  const view = page.getByLabel('恢复判据与验证');
  await expect(view).toContainText('用户提供的SLO');
  await expect(view).toContainText('checkout服务的成功率');
  await expect(view).toContainText('证据不足');
  await expect(view).toContainText('evidence-healthcheck');
});


test('会话可多选历史报告，只读展示归属并明确未读取底层证据', async ({ page }) => {
  const conversationId = 'conversation-history-reference';
  const firstId = 'investigation-first';
  const secondId = 'investigation-second';
  const firstReport = { coverage: '指标快照', certainty: 'conclusive', conclusion: '第一份历史结论', evidence: ['evidence-first'], alternatives: ['其他解释'], gaps: ['时间范围有限'], recommendations: ['继续观察'], risks: ['不能代表当前状态'], recovery_status: '未验证' };
  const secondReport = { ...firstReport, conclusion: '第二份历史结论', evidence: ['evidence-second'] };
  let submitted: Record<string, unknown> | undefined;
  const history = { id: conversationId, messages: [] as unknown[], turns: [], supplements: [], cursor: `v1.conversation.${conversationId}.1.1` };
  await page.route('**/api/investigations/references', route => route.fulfill({ status: 200, json: { investigations: [
    { id: firstId, status: 'completed_conclusive', report_id: 'report-first', report: firstReport },
    { id: secondId, status: 'completed_inconclusive', report_id: 'report-second', report: secondReport },
  ] } }));
  await page.route('**/api/conversations', route => route.fulfill({ status: 200, json: { conversations: [{ id: conversationId, created_at: '2026-12-11T00:00:00Z' }] } }));
  await page.route(`**/api/conversations/${conversationId}`, route => route.fulfill({ status: 200, json: history }));
  await page.route(`**/api/conversations/${conversationId}/messages`, async route => {
    submitted = route.request().postDataJSON();
    history.messages = [{ id: 'message-reference', role: 'user', content: '请解释这两份历史结果', seq: 1, references: [
      { investigation_id: firstId, status: 'completed_conclusive', report_id: 'report-first', report: firstReport, evidence: [{ id: 'evidence-first', available: false, unavailable_reason: 'capacity' }] },
      { investigation_id: secondId, status: 'completed_inconclusive', report_id: 'report-second', report: secondReport, evidence: [{ id: 'evidence-second', available: true, unavailable_reason: null }] },
    ] }];
    history.cursor = `v1.conversation.${conversationId}.1.2`;
    await route.fulfill({ status: 202, json: { id: 'turn-reference', status: 'queued', user_message_id: 'message-reference' } });
  });
  await page.goto(`/?conversation=${conversationId}`);
  const selector = page.getByLabel('引用已完成调查报告（可多选，不会重跑或读取底层材料）');
  await expect(selector.locator('option')).toHaveCount(2);
  await selector.selectOption([firstId, secondId]);
  await page.getByRole('textbox', { name: '消息' }).fill('请解释这两份历史结果');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect.poll(() => submitted).toMatchObject({ reference_ids: [firstId, secondId] });
  await page.getByRole('button', { name: '重新读取' }).click();
  const references = page.getByLabel('引用的历史调查报告');
  await expect(references).toContainText('未读取底层证据');
  const reports = references.locator('summary');
  await expect(reports).toHaveCount(2);
  await reports.nth(0).click();
  await reports.nth(1).click();
  await expect(references).toContainText('report-f');
  await expect(references).toContainText('report-s');
  await expect(references).toContainText('第一份历史结论');
  await expect(references).toContainText('第二份历史结论');
  await expect(references).toContainText('证据 evidence-first 已清理，无法回查（超过保留容量）');
  await expect(references.locator('a[href*="evidence-first"]')).toHaveCount(0);
  history.messages = [{ id: 'message-reference', role: 'user', content: '请解释这两份历史结果', seq: 1, references: [
    { investigation_id: firstId, status: 'completed_conclusive', report_id: 'report-first', report: null, report_unavailable_reason: 'expired', evidence: [] },
  ] }];
  await page.getByRole('button', { name: '重新读取' }).click();
  await expect(references).toContainText('report-f');
  await expect(references).toContainText('历史报告已按保留策略清理，无法回查（超过保留期限）');
  await expect(references).not.toContainText('第一份历史结论');
});

test('已清理证据仍显示报告结论和失效原因，但不提供快照链接', async ({ page }) => {
  const id = 'investigation-expired-evidence';
  const evidenceId = 'evidence-expired';
  const report = { coverage: 'Prometheus即时查询', certainty: 'inconclusive', conclusion: '历史结论仍然保留', evidence: [evidenceId], alternatives: ['其他解释'], gaps: ['缺少区间趋势'], recommendations: ['继续观察'], risks: ['快照有限'], recovery_status: '未验证' };
  await page.route(`**/api/investigations/${id}`, route => route.fulfill({ status: 200, json: {
    id, status: 'completed_inconclusive', report_id: 'report-expired', report, tool_calls: [],
    evidence: [{ id: evidenceId, source: null, target: null, observed_at: null, observed_start: null, observed_end: null, step_seconds: null, query_duration_ms: null, executed_at: '2026-12-11T00:00:00Z', query: null, unit: null, completeness: null, warnings: [], sensitive_processed: null, available: false, unavailable_reason: 'expired' }],
    report_available: true, report_unavailable_reason: null,
  } }));
  await page.goto(`/?investigation=${id}`);
  const view = page.getByTestId('investigation-report');
  await expect(view).toContainText('历史结论仍然保留');
  await expect(view).toContainText('证据快照 evidence-expired 已清理，无法回查（超过保留期限）');
  await expect(view.locator('a[href*="evidence-expired"]')).toHaveCount(0);
  await page.getByText('证据快照与清理状态').click();
  await expect(view).toContainText('证据 evidence-expired 已清理，无法回查（超过保留期限）');
});

test('Prometheus证据报告提供可点击历史快照', async ({ page }) => {
  await openLegacyInvestigation(page);
  await expect(page.getByTestId('investigation-report')).toContainText('快照支持当前判断', { timeout: 30_000 });
  const evidenceLink = page.getByTestId('investigation-report').getByRole('link', { name: /证据快照/ });
  await expect(evidenceLink).toHaveCount(1);
  const snapshotUrl = new URL(await evidenceLink.getAttribute('href') ?? '', page.url());
  const [snapshot] = await Promise.all([page.waitForEvent('popup'), evidenceLink.click()]);
  await expect(snapshot).toHaveURL(snapshotUrl.href);
  const payload = JSON.parse(await snapshot.locator('pre').innerText());
  expect(payload).toMatchObject({
    id: snapshotUrl.pathname.split('/').at(-1),
    investigation_id: process.env.FAULTLENS_BROWSER_LEGACY_INVESTIGATION_ID,
    source: 'prometheus', target: 'query', query: 'up', completeness: 'complete',
    value: { data: { result: [{ metric: { job: 'historical-browser' }, value: [1700000000, '1'] }] } },
  });
  await snapshot.close();
});

test.describe('Loki connection capabilities', () => {
  test.beforeEach(async ({ page }) => {
    await page.route('**/api/conversations', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ conversations: [] }) }));
    await page.route('**/api/prometheus', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ configured: false, tools: [], limits: null }) }));
  });

  test('Loki 能力状态展示安全边界且不展示服务端凭据', async ({ page }) => {
  await page.route('**/api/loki', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({
    configured: true,
    tools: ['loki_discover', 'loki_query_logs', 'loki_query_stats', 'loki_read_evidence'],
    bounds: { timeout_seconds: 10, max_response_bytes: 1000000, max_entries: 500, max_points: 1000 },
    bearer_token: 'must-not-be-rendered',
  }) }));
  await page.goto('/');
  const capability = page.getByText('Loki 连接与能力').locator('..');
  await expect(capability).toContainText('已配置 Loki');
  await expect(capability).toContainText('loki_query_logs');
  await expect(capability).toContainText('500');
  await expect(page.locator('body')).not.toContainText('must-not-be-rendered');
});

  test('未配置 Loki 时明确显示能力缺口', async ({ page }) => {
  await page.route('**/api/loki', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ configured: false, tools: [], bounds: null }) }));
  await page.goto('/');
  await expect(page.getByText('Loki 连接与能力').locator('..')).toContainText('未配置 Loki');
});

  test('Loki 能力接口不可用时显示重新读取提示', async ({ page }) => {
    await page.route('**/api/loki', route => route.abort());
    await page.goto('/');
    await expect(page.getByText('Loki 连接与能力').locator('..')).toContainText('能力信息暂不可用');
  });
});


test.describe('Tempo connection capabilities', () => {
  test.beforeEach(async ({ page }) => {
    await page.route('**/api/conversations', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ conversations: [] }) }));
    await page.route('**/api/prometheus', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ configured: false, tools: [], limits: null }) }));
    await page.route('**/api/loki', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ configured: false, tools: [], bounds: null }) }));
  });

  test('shows Tempo tools and bounds without credentials', async ({ page }) => {
    await page.route('**/api/tempo', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({
      configured: true, tools: ['tempo_discover', 'tempo_search', 'tempo_read_trace'],
      bounds: { timeout_seconds: 10, max_response_bytes: 1000000, max_traces: 100 }, bearer_token: 'must-not-be-rendered',
    }) }));
    await page.goto('/');
    const capability = page.getByText('Tempo 连接与能力').locator('..');
    await expect(capability).toContainText('已配置 Tempo');
    await expect(capability).toContainText('tempo_search');
    await expect(capability).toContainText('100 条调用链');
    await expect(page.locator('body')).not.toContainText('must-not-be-rendered');
  });

  test('shows missing and unavailable Tempo capability distinctly', async ({ page }) => {
    await page.route('**/api/tempo', route => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ configured: false, tools: [], bounds: null }) }));
    await page.goto('/');
    await expect(page.getByText('Tempo 连接与能力').locator('..')).toContainText('未配置 Tempo');
    await page.route('**/api/tempo', route => route.abort());
    await page.getByRole('button', { name: '重新读取' }).click();
    await expect(page.getByText('Tempo 连接与能力').locator('..')).toContainText('能力信息暂不可用');
  });
});

test('自然语言问题可交接调查并阅读正式报告后返回会话', async ({ page }) => {
  test.setTimeout(60_000);
  const opening = '服务为什么变慢？';
  const question = '超时从什么时候开始？';
  const followup = '从 14:00 开始出现超时。';
  const report = '用户反馈 14:00 起出现超时，现有信息不足以确定原因。\n建议核对该时段的队列等待时间。';
  await page.goto('/');
  await page.getByRole('button', { name: '新建独立调查', exact: true }).click();
  await expect(page).toHaveURL(/\?conversation=/);
  const conversationUrl = page.url();
  const input = page.getByRole('textbox', { name: '消息' });
  const send = page.getByRole('button', { name: '发送', exact: true });
  const answers = page.getByTestId('assistant-message');
  const history = page.getByLabel('消息历史', { exact: true });

  await input.fill(opening);
  await send.click();
  await expect(answers).toHaveText([question], { timeout: 30_000 });
  await expect(history.getByRole('button', { name: '查看调查交接' })).toBeVisible();
  await expect(page.getByTestId('conversation-investigation-status')).toHaveText('调查尚未完成');

  await input.fill(followup);
  await send.click();
  await expect(answers).toHaveText([question, report], { timeout: 30_000 });
  const followupTurn = history.getByRole('article').filter({ hasText: followup });
  await followupTurn.getByRole('button', { name: '查看调查报告' }).click();

  await expect(page).toHaveURL(/\?investigation=/);
  const detail = page.getByTestId('investigation-report');
  const handoffSection = detail.locator('section').filter({ has: page.getByRole('heading', { name: '调查交接', exact: true }) });
  await expect(handoffSection.getByText(question, { exact: true })).toBeVisible();
  await expect(detail.getByRole('heading', { name: '正式报告', exact: true })).toBeVisible();
  await expect(detail).toContainText('调查状态：已完成');
  await expect(detail).toContainText(report);
  await expect(detail).not.toContainText('确定程度');

  await page.getByRole('button', { name: '返回发起会话' }).click();
  await expect(page).toHaveURL(conversationUrl);
  await expect(history.getByText(followup, { exact: true })).toBeVisible();
  await expect(answers).toHaveText([question, report]);
  await expect(input).toBeEnabled();
});
test('独立入口使用共享输入框原样发送普通消息且不关联调查', async ({ page }) => {
  const content = '  请解释什么是延迟分位数。\n只需概念说明。  ';
  const answer = '延迟分位数表示给定比例的请求在多长时间内完成。';
  await page.goto('/');
  await page.getByRole('button', { name: '新建独立调查', exact: true }).click();
  await expect(page).toHaveURL(/\?conversation=[\da-f-]+$/);
  const url = page.url();
  await page.getByRole('textbox', { name: '消息', exact: true }).fill(content);
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByTestId('assistant-message')).toHaveText([answer], { timeout: 30_000 });
  await page.reload();
  await expect(page).toHaveURL(url);
  await expect(page.getByTestId('assistant-message')).toHaveText([answer]);
  await expect(page.getByRole('complementary', { name: '调查检查器' })).toHaveCount(0);

  const id = new URL(url).searchParams.get('conversation');
  const history = await page.request.get(`/api/conversations/${id}`);
  await expect(history).toBeOK();
  const { active_investigation, messages, turns } = await history.json();
  expect(active_investigation).toBeNull();
  expect(messages).toEqual([
    expect.objectContaining({ role: 'user', content, investigation_id: null }),
    expect.objectContaining({ role: 'assistant', content: answer, investigation_id: null }),
  ]);
  expect(turns).toEqual([expect.objectContaining({ status: 'succeeded', investigation_id: null })]);
});

test('实时双标签空闲视图收到另一标签的正式回答', async ({ page, context }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await expect(page.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
  const other = await context.newPage();
  await other.goto(page.url());
  await expect(other.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
  await page.getByRole('textbox', { name: '消息' }).fill('跨标签实时问题');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(other.getByTestId('assistant-message')).toHaveText('模型审计回答', { timeout: 15_000 });
  await expect(other.getByText('跨标签实时问题', { exact: true })).toBeVisible();
  await other.close();
});

test('用户创建会话、发送并在刷新后读取同一完整回答', async ({ page }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  const input = page.getByRole('textbox', { name: '消息' });
  await input.fill('请简要介绍可观测性');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByText('请简要介绍可观测性', { exact: true })).toBeVisible();
  await expect(page.getByTestId('assistant-message')).toHaveCount(1, { timeout: 30_000 });
  await expect(page.getByTestId('assistant-message')).toHaveText('模型审计回答');
  await expect(input).toHaveValue('');
  await expect(input).toBeFocused();
  const url = page.url();
  await page.reload();
  await expect(page).toHaveURL(url);
  await expect(page.getByTestId('assistant-message')).toHaveText('模型审计回答');
});

for (const lostResponse of ['network', '503']) {
test(`断网重发沿用提交身份，主动同文发送使用新身份（${lostResponse}）`, async ({ page }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  const input = page.getByRole('textbox', { name: '消息' });
  await input.fill('身份不能因断网丢失');
  const submissions: string[] = [];
  let interrupted = false;
  await page.route('**/messages', async route => {
    submissions.push(route.request().postDataJSON().submission_id);
    if (!interrupted) {
      interrupted = true;
      // 服务端已接收而响应丢失，比请求未送达更容易制造重复消息。
      await route.fetch();
      if (lostResponse === 'network') await route.abort('connectionfailed');
      else await route.fulfill({ status: 503, json: { detail: '上游响应丢失，结果不明' } });
    } else await route.continue();
  });
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByRole('alert')).toContainText(lostResponse === 'network' ? '连接失败' : '结果不明');
  await expect(input).toHaveValue('身份不能因断网丢失');
  await input.fill('用户删除原文后编辑的新草稿');
  await page.reload();
  await expect(input).toHaveValue('');
  await expect(page.getByText('存在结果不明的提交，浏览器未保存原文。', { exact: false })).toBeVisible();
  await expect(page.getByTestId('assistant-message')).toHaveCount(1, { timeout: 30_000 });
  expect(submissions).toHaveLength(1);
  expect(await page.evaluate(() => JSON.stringify(sessionStorage))).not.toContain('身份不能因断网丢失');
  await input.fill('与原文不匹配的新正文');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByRole('alert')).toContainText('当前草稿未发送');
  expect(submissions).toHaveLength(1);
  await input.fill('身份不能因断网丢失');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(input).toHaveValue('');
  await expect(page.getByTestId('assistant-message')).toHaveCount(1, { timeout: 30_000 });
  await expect(page.locator('article.user')).toHaveCount(1);
  expect(submissions[0]).toMatch(/^[0-9a-f-]{36}$/);
  expect(submissions[1]).toBe(submissions[0]);
  await input.fill('身份不能因断网丢失');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByTestId('assistant-message')).toHaveCount(2, { timeout: 30_000 });
  expect(submissions[2]).not.toBe(submissions[0]);
});
}

for (const status of [400, 409, 422, 500, 503, 0]) {
  for (const edited of ['', '已经删除敏感字段的新草稿']) {
    test(`敏感正文不残留：${status} 后编辑为 ${edited || '空'} 再刷新`, async ({ page }) => {
      await page.goto('/');
      await page.getByRole('button', { name: '新建会话' }).click();
      await expect(page.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
      const input = page.getByRole('textbox', { name: '消息' });
      const original = '敏感字段 PRIVATE-987654321 不得存入浏览器';
      let requests = 0;
      await page.route('**/messages', async route => {
        requests++;
        if (status === 0) await route.abort('connectionfailed');
        else await route.fulfill({ status, json: { detail: '测试拒收或结果不明' } });
      });
      await input.fill(original);
      await page.getByRole('button', { name: '发送', exact: true }).click();
      await expect(page.getByRole('alert')).toBeVisible();
      await expect(input).toHaveValue(original);
      const stored = await page.evaluate(() => JSON.stringify(sessionStorage));
      expect(stored).not.toContain(original);
      expect(stored).not.toContain('PRIVATE-987654321');
      if ([400, 409, 422].includes(status)) expect(stored).not.toContain('submission_id');
      else expect(stored).toContain('submission_id');
      await input.fill(edited);
      await page.reload();
      await expect(page.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
      await expect(input).toHaveValue('');
      expect(await page.evaluate(() => JSON.stringify(sessionStorage))).not.toContain('PRIVATE-987654321');
      expect(requests).toBe(1);
    });
  }
}

test('失败消息主动重试后仍失败，取消排队或运行消息后进入真实终态', async ({ page }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  const input = page.getByRole('textbox', { name: '消息' });
  await input.fill('用于重试失败');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByRole('button', { name: '重试原消息' })).toBeVisible({ timeout: 30_000 });
  await page.getByRole('button', { name: '重试原消息' }).click();
  await expect(page.getByText('处理尝试 2', { exact: true })).toBeVisible({ timeout: 30_000 });
  await expect(page.getByRole('button', { name: '重试原消息' })).toBeEnabled();
  await expect(page.locator('article.user')).toHaveCount(1);
  await expect(page.getByTestId('assistant-message')).toHaveCount(0);
  await input.fill('这次主动取消');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await page.getByRole('button', { name: '取消处理', exact: true }).click();
  await expect(page.getByText('已取消，未交付回答', { exact: true })).toBeVisible({ timeout: 30_000 });
  await expect(page.getByRole('button', { name: '重试原消息' })).toHaveCount(0);
  await expect(page.getByTestId('assistant-message')).toHaveCount(0);
  await input.fill('停止后仍可编辑草稿');
  await expect(page.getByRole('button', { name: '发送', exact: true })).toBeEnabled();
});

test('双标签服务端拒收保留草稿，不显示发送成功也不自动补发', async ({ page, context }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await expect(page).toHaveURL(/conversation=/);
  const other = await context.newPage();
  await other.goto(page.url());
  await expect(other.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
  await other.getByRole('textbox', { name: '消息' }).fill('拒收后保留的草稿');
  await page.getByRole('textbox', { name: '消息' }).fill('第一个标签接收');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await other.getByRole('button', { name: '发送', exact: true }).click();
  await expect(other.getByRole('alert')).toContainText('活动处理');
  await expect(other.getByRole('textbox', { name: '消息' })).toHaveValue('拒收后保留的草稿');
  await expect(other.locator('article.user').getByText('拒收后保留的草稿', { exact: true })).toHaveCount(0);
  await expect(page.getByTestId('assistant-message')).toHaveCount(1, { timeout: 30_000 });
  await other.getByRole('button', { name: '重新读取' }).click();
  await expect(other.getByTestId('assistant-message')).toHaveCount(1);
  await expect(other.locator('article.user')).toHaveCount(1);
  await expect(other.getByRole('textbox', { name: '消息' })).toHaveValue('拒收后保留的草稿');
  await other.close();
});

test('模型缺失必要回答时展示失败，刷新不出现兜底回答', async ({ page }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await page.getByRole('textbox', { name: '消息' }).fill('请生成完整回答');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByRole('alert')).toContainText('处理失败', { timeout: 30_000 });
  await expect(page.getByTestId('assistant-message')).toHaveCount(0);
  await page.reload();
  await expect(page.getByRole('alert')).toContainText('处理失败');
  await expect(page.getByTestId('assistant-message')).toHaveCount(0);
});

test('网络断开时保留草稿，重新读取不自动补发', async ({ page, context }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  const input = page.getByRole('textbox', { name: '消息' });
  await input.fill('结果不明时禁止自动补发');
  await expect(page.getByRole('button', { name: '发送', exact: true })).toBeEnabled();
  await context.setOffline(true);
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByRole('alert')).toContainText('连接失败');
  await expect(input).toHaveValue('结果不明时禁止自动补发');
  await context.setOffline(false);
  await page.getByRole('button', { name: '重新读取' }).click();
  await expect(page.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
  await expect(input).toHaveValue('结果不明时禁止自动补发');
  await expect(page.getByTestId('assistant-message')).toHaveCount(0);
});

test('取消调查显示取消进度且保留已保存材料', async ({ page }) => {
  const id = 'investigation-cancel-progress';
  let cancelAccepted = false;
  let readsAfterCancel = 0;
  await page.route(`**/api/investigations/${id}`, route => {
    const status = cancelAccepted ? (++readsAfterCancel === 1 ? 'cancelling' : 'cancelled') : 'running';
    return route.fulfill({ status: 200, json: {
    id, conversation_id: null, source_message_id: null, status,
    failure_code: null, failure_message: null, report_id: null, report: null, report_available: false,
    report_unavailable_reason: null, related_investigations: [],
    tool_calls: [{ id: 'tool-call-retained', call_id: 'call-retained', model_round: 1, tool_name: 'tempo_search', status: 'succeeded', result: { evidence_ids: ['evidence-retained'] }, created_at: '2026-12-12T00:00:00Z', completed_at: '2026-12-12T00:00:01Z' }],
    evidence: [{ id: 'evidence-retained', source: 'tempo', target: 'search', observed_at: null, observed_start: null, observed_end: null, step_seconds: null, query_duration_ms: 10, executed_at: '2026-12-12T00:00:01Z', query: '{}', unit: null, completeness: 'complete', warnings: [], sensitive_processed: false, available: true, unavailable_reason: null }],
    } });
  });
  await page.route(`**/api/investigations/${id}/cancel`, route => {
    cancelAccepted = true;
    return route.fulfill({ status: 202, json: { id, status: 'cancelling' } });
  });
  await page.goto(`/?investigation=${id}`);
  const report = page.getByTestId('investigation-report');
  await expect(report).toContainText('调查状态：running');
  await page.getByRole('button', { name: '取消调查' }).click();
  await expect(report).toContainText('调查状态：正在取消，等待后台停止…');
  await expect(report).toContainText('调查状态：已取消', { timeout: 5_000 });
  await report.getByText('工具调用与证据链（1）').click();
  await report.getByText('证据快照与清理状态（1）').click();
  await expect(report).toContainText('evidence-retained');
  await expect(page.getByRole('button', { name: '取消调查' })).toHaveCount(0);
});


test('窄矮视口可读取长回答，模型 HTML 仅作为文本展示', async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 480 });
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await page.getByRole('textbox', { name: '消息' }).fill('请返回长文本用于阅读检查');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  const answer = page.getByTestId('assistant-message');
  await expect(answer).toHaveCount(1, { timeout: 30_000 });
  await expect(answer).toContainText('<script>window.faultlensInjected = true</script>');
  expect(await page.evaluate(() => Object.hasOwn(window, 'faultlensInjected'))).toBe(false);
  await expect(page.getByRole('textbox', { name: '消息' })).toBeInViewport();
  await expect(page.getByRole('button', { name: '发送', exact: true })).toBeInViewport();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  const history = page.getByLabel('消息历史', { exact: true });
  expect(await history.evaluate(element => element.scrollHeight > element.clientHeight)).toBe(true);
  await page.screenshot({ path: 'test-results/conversation-narrow.png' });
});

test.describe('conversation investigation inspector', () => {
  async function mockConversation(page: import('@playwright/test').Page, conversation: Record<string, any>, investigation?: Record<string, any>) {
    await page.route('**/api/conversations', route => route.fulfill({ json: { conversations: [{ id: conversation.id, created_at: '2026-12-15T00:00:00Z' }] } }));
    await page.route('**/api/investigations/references', route => route.fulfill({ json: { investigations: [] } }));
    await page.route('**/api/prometheus', route => route.fulfill({ json: { configured: false, tools: [], limits: null } }));
    await page.route('**/api/loki', route => route.fulfill({ json: { configured: false, tools: [], bounds: null } }));
    await page.route('**/api/tempo', route => route.fulfill({ json: { configured: false, tools: [], bounds: null } }));
    await page.route(`**/api/conversations/${conversation.id}`, route => route.fulfill({ json: conversation }));
    await page.route(`**/api/conversations/${conversation.id}/events**`, route => route.fulfill({ status: 200, headers: { 'content-type': 'text/event-stream' }, body: ': keep-alive\n\n' }));
    if (investigation) await page.route(`**/api/investigations/${investigation.id}`, route => route.fulfill({ json: investigation }));
    await page.goto(`/?conversation=${conversation.id}`);
  }

  test('legacy inspector shows status, ID and counts without binding an ordinary send', async ({ page }) => {
    const submitted: { body?: Record<string, unknown> } = {};
    const conversation = { id: 'inspector-active', messages: [], turns: [], supplements: [], cursor: 'v1.conversation.inspector-active.1.1', active_investigation: { id: 'inv-active', status: 'running', waiting_question: null } };
    await mockConversation(page, conversation, { id: 'inv-active', status: 'running', report: null, report_id: null, tool_calls: [{ id: 'tool-1', tool_name: 'prometheus_query', status: 'succeeded' }], evidence: [] });
    await page.route(`**/api/conversations/${conversation.id}/messages`, async route => {
      submitted.body = route.request().postDataJSON();
      await route.fulfill({ status: 202, json: { id: 'ordinary-turn', status: 'queued', user_message_id: 'ordinary-message' } });
    });
    const inspector = page.getByRole('complementary', { name: '调查检查器' });
    await expect(inspector).toContainText('调查进行中');
    await expect(inspector).toContainText('inv-active');
    await expect(inspector).toContainText('工具调用：1');
    await page.getByRole('textbox', { name: '消息' }).fill('补充上下文');
    await page.getByRole('button', { name: '发送', exact: true }).click();
    await expect.poll(() => submitted.body).toEqual({ content: '补充上下文', submission_id: expect.stringMatching(/^[0-9a-f-]{36}$/), reference_ids: [] });
  });

  test('inspector displays a historical investigation question without binding instructions', async ({ page }) => {
    const waitingQuestion = { id: 'question-1', question: '哪个时间段受影响？', missing_information_significance: '用于限定查询范围' };
    const historical = { id: 'inv-waiting', status: 'failed', failure_code: 'legacy_investigation_retired', waiting_question: waitingQuestion };
    const conversation = { id: 'inspector-waiting', messages: [], turns: [], supplements: [], cursor: 'v1.conversation.inspector-waiting.1.1', active_investigation: historical };
    await mockConversation(page, conversation, { ...historical, report: null, tool_calls: [], evidence: [] });
    const inspector = page.getByRole('complementary', { name: '调查检查器' });
    await expect(inspector).toContainText('哪个时间段受影响？');
    await expect(inspector).toContainText('用于限定查询范围');
    await expect(inspector).not.toContainText('答案会绑定到当前调查');
    await expect(inspector.getByRole('textbox')).toHaveCount(0);
  });

  test('latest completed linked turn shows conclusion and evidence retention state', async ({ page }) => {
    const id = 'inspector-completed';
    const conversation = { id, messages: [{ id: 'm-1', role: 'user', content: '调查', seq: 1 }], turns: [{ id: 'turn-1', status: 'succeeded', can_retry: false, submission_id: null, attempt_number: 1, user_message_id: 'm-1', assistant_message_id: null, error_code: null, error_message: null, attempt_id: null, investigation_id: 'inv-completed' }], supplements: [], cursor: `v1.conversation.${id}.1.1` };
    await mockConversation(page, conversation, { id: 'inv-completed', status: 'completed_inconclusive', report_id: 'report-1', report: { coverage: '指标', certainty: 'inconclusive', conclusion: '仍需更多证据' }, report_available: true, report_unavailable_reason: null, tool_calls: [{ id: 'tool-1' }], evidence: [{ id: 'e-1', available: false, unavailable_reason: 'expired' }] });
    const inspector = page.getByRole('complementary', { name: '调查检查器' });
    await expect(inspector).toContainText('调查已完成');
    await expect(inspector).toContainText('仍需更多证据');
    await expect(inspector).toContainText('部分证据快照已按保留策略清理');
  });

  test('canonical handoff and prose report appear without invented certainty or legacy approvals', async ({ page }) => {
    const id = 'canonical-conversation';
    const investigationId = 'canonical-investigation';
    const report = '现有材料不足以确认原因。\n待核查：<b>队列等待时间</b>。';
    const question = '哪个集群出现错误？';
    const messages = [
      { id: 'm1', role: 'user', content: '请检查错误', seq: 1 },
      { id: 'm2', role: 'assistant', content: question, seq: 2 },
      { id: 'm3', role: 'user', content: '办公集群', seq: 3 },
      { id: 'm4', role: 'assistant', content: report, seq: 4 },
    ];
    const first = { id: 't1', result_type: 'handoff', user_message_id: 'm1', assistant_message_id: 'm2', assistant_content: question };
    const last = { id: 't2', result_type: 'report', user_message_id: 'm3', assistant_message_id: 'm4', assistant_content: report };
    const running = {
      id: investigationId, conversation_id: id, display_name: question, status: 'running', report: null,
      report_id: null, report_available: false, turns: [first], tool_calls: [], evidence: [],
    };
    await mockConversation(page, {
      id, messages: messages.slice(0, 2), turns: [{ ...first, status: 'handed_off', investigation_id: investigationId, attempt_number: 1 }],
      supplements: [], cursor: `v1.conversation.${id}.1.1`, active_investigation: { id: investigationId, status: 'running', waiting_question: null },
    });
    let completed = false;
    await page.route(`**/api/investigations/${investigationId}`, route => route.fulfill({ json: completed ? {
      ...running, status: 'completed', report, report_available: true, turns: [first, last],
    } : running }));
    await page.goto(`/?conversation=${id}`);
    const inspector = page.getByTestId('conversation-investigation-inspector');
    await expect(inspector).toContainText('调查尚未完成');
    await expect(inspector).toContainText(question);
    await expect(inspector).not.toContainText('后台正在处理');
    await expect(page.getByRole('button', { name: '查看调查交接' })).toBeVisible();
    completed = true;
    await expect(inspector).toContainText('待核查：<b>队列等待时间</b>。');
    await expect(inspector).not.toContainText('确定程度');
    await inspector.getByRole('link', { name: '打开调查详情' }).click();
    const detail = page.getByTestId('investigation-report');
    await expect(detail).toContainText(question);
    await expect(detail).toContainText('待核查：<b>队列等待时间</b>。');
    await expect(detail.locator('b')).toHaveCount(0);
    await expect(detail).not.toContainText('确定程度');
    await expect(detail.getByRole('button', { name: /批准/ })).toHaveCount(0);
  });

  test('no linked investigation renders no inspector', async ({ page }) => {
    const id = 'inspector-none';
    await mockConversation(page, { id, messages: [], turns: [], supplements: [], cursor: `v1.conversation.${id}.1.1` });
    await expect(page.getByRole('complementary', { name: '调查检查器' })).toHaveCount(0);
  });

  test('detail link opens existing view and back returns to conversation', async ({ page }) => {
    const id = 'inspector-navigation';
    const conversation = { id, messages: [], turns: [], supplements: [], cursor: `v1.conversation.${id}.1.1`, active_investigation: { id: 'inv-navigation', status: 'completed_conclusive', waiting_question: null } };
    await mockConversation(page, conversation, { id: 'inv-navigation', status: 'completed_conclusive', report_id: 'r-1', report: { coverage: '指标', certainty: 'conclusive', conclusion: '已定位', evidence: [], alternatives: [], gaps: [], recommendations: [], risks: [], recovery_status: '恢复正常' }, report_available: true, tool_calls: [], evidence: [], conversation_id: id });
    const inspector = page.getByRole('complementary', { name: '调查检查器' });
    await inspector.getByRole('link', { name: '打开调查详情' }).click();
    await expect(page).toHaveURL(/investigation=inv-navigation/);
    await expect(page.getByTestId('investigation-report')).toContainText('已定位');
    await page.getByRole('button', { name: '返回发起会话' }).click();
    await expect(page).toHaveURL(/conversation=inspector-navigation/);
    await expect(page.getByRole('complementary', { name: '调查检查器' })).toBeVisible();
  });

  test('responsive layout becomes one column below desktop split breakpoint', async ({ page }) => {
    const id = 'inspector-responsive';
    await page.setViewportSize({ width: 800, height: 700 });
    const conversation = { id, messages: [], turns: [], supplements: [], cursor: `v1.conversation.${id}.1.1`, active_investigation: { id: 'inv-responsive', status: 'running', waiting_question: null } };
    await mockConversation(page, conversation, { id: 'inv-responsive', status: 'running', report: null, tool_calls: [], evidence: [] });
    await expect(page.getByRole('complementary', { name: '调查检查器' })).toBeVisible();
    const columns = await page.locator('.conversation-layout').evaluate(element => getComputedStyle(element).gridTemplateColumns.split(' ').length);
    expect(columns).toBe(1);
  });
});
