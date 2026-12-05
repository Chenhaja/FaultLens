import { expect, test } from '@playwright/test';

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
