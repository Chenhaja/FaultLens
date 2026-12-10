import { expect, test } from '@playwright/test';

test('用户可直接创建独立调查并刷新读取报告而不创建会话', async ({ page }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建独立调查' }).click();
  const input = page.getByRole('textbox', { name: '调查问题' });
  await input.fill('服务为什么变慢？');
  await page.getByRole('button', { name: '发起调查', exact: true }).click();
  await expect(page).toHaveURL(/investigation=/);
  await expect(page.getByTestId('investigation-report')).toContainText('现有信息不足以确定原因', { timeout: 30_000 });
  const url = page.url();
  await page.reload();
  await expect(page).toHaveURL(url);
  await expect(page.getByTestId('investigation-report')).toContainText('现有信息不足以确定原因');
  await expect(page.locator('article.user')).toHaveCount(0);
});


test('Prometheus证据报告提供可点击历史快照', async ({ page }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建独立调查' }).click();
  await page.getByRole('textbox', { name: '调查问题' }).fill('服务为什么变慢？');
  await page.getByRole('button', { name: '发起调查', exact: true }).click();
  await expect(page.getByTestId('investigation-report')).toContainText('快照支持当前判断', { timeout: 30_000 });
  const evidenceLink = page.getByTestId('investigation-report').getByRole('link', { name: /证据快照/ });
  await expect(evidenceLink).toHaveCount(1);
  await expect(evidenceLink).toHaveAttribute('href', /\/api\/investigations\/[^/]+\/evidence\/[^/]+/);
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
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  const input = page.getByRole('textbox', { name: '消息' });
  await input.fill('服务为什么变慢？');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByText('调查已可靠交接。')).toBeVisible({ timeout: 30_000 });
  await page.getByRole('button', { name: '查看调查报告' }).click();
  await expect(page.getByTestId('investigation-report')).toContainText('现有信息不足以确定原因', { timeout: 30_000 });
  await expect(page.getByText('当前没有现场观测材料')).toHaveCount(0);
  await page.getByRole('button', { name: '返回发起会话' }).click();
  await expect(page.getByText('调查已可靠交接。')).toBeVisible();
  await expect(input).toBeEnabled();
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
