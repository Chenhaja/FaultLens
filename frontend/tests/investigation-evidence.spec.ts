import { expect, test } from '@playwright/test';
import { access, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

const fixture = process.env.FAULTLENS_BROWSER_EVIDENCE_FIXTURE;
const request = '请用已配置的 Prometheus 即时查询一次 up 指标，并说明单次观测的局限。';
const report = '已检查 Prometheus 的一次即时观测。单次采样不足以判断服务持续可用性。';
const safeJob = 'browser-evidence-series';
const privateLabel = 'fixture-private-label';

// Run only with the native test fixture, not against a running deployment.
test.skip(!fixture, 'Use frontend/tests/run_investigation_evidence.py');

test('linked Investigation View keeps the prose report after retiring the Prometheus snapshot', async ({ page }) => {
  test.setTimeout(60_000);
  const signal = (name: string) => join(fixture!, name);

  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await expect(page).toHaveURL(/\?conversation=/);
  const conversationUrl = page.url();
  const conversationId = new URL(conversationUrl).searchParams.get('conversation');
  await page.getByRole('textbox', { name: '消息' }).fill(request);
  const receipt = page.waitForResponse(response =>
    new URL(response.url()).pathname === `/api/conversations/${conversationId}/messages` &&
    response.request().method() === 'POST');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  expect((await receipt).status()).toBe(202);
  await writeFile(signal('queued'), '');
  await expect(page.getByTestId('assistant-message')).toHaveText([report], { timeout: 30_000 });

  const inspector = page.getByRole('complementary', { name: '调查检查器' });
  await expect(inspector.getByTestId('conversation-investigation-status')).toHaveText('调查已完成');
  await expect(inspector).toContainText(report);
  await expect(inspector).toContainText('证据快照：1');
  const detailLink = inspector.getByRole('link', { name: '打开调查详情' });
  await detailLink.click();
  await expect(page).toHaveURL(/\?investigation=/);
  const investigationId = new URL(page.url()).searchParams.get('investigation');
  expect(investigationId).toMatch(/^[\da-f-]{36}$/);

  const detail = page.getByTestId('investigation-report');
  const formalReport = detail.getByRole('heading', { name: '正式报告', exact: true });
  const reportBody = formalReport.locator('..').getByText(report, { exact: true });
  const toolChain = detail.getByText('工具调用与证据链（1）', { exact: true }).locator('..');
  const evidenceSummary = detail.getByText('证据快照与清理状态（1）', { exact: true });
  const evidence = evidenceSummary.locator('..');
  await expect(reportBody).toBeVisible();
  await expect(toolChain).toContainText('prometheus_query · completed');
  await expect(detail).not.toContainText(safeJob);
  await evidenceSummary.click();
  await expect(evidence).toContainText('prometheus · query · complete');
  const snapshotLink = evidence.getByRole('link');
  await expect(snapshotLink).toHaveCount(1);
  const evidenceId = await snapshotLink.innerText();
  expect(evidenceId).toMatch(/^[\da-f-]{36}$/);
  const snapshotPath = `/api/investigations/${investigationId}/evidence/${evidenceId}`;
  await expect(snapshotLink).toHaveAttribute('href', snapshotPath);

  const [snapshotPage] = await Promise.all([page.waitForEvent('popup'), snapshotLink.click()]);
  await expect(snapshotPage).toHaveURL(new URL(snapshotPath, conversationUrl).href);
  const snapshotText = await snapshotPage.locator('pre').innerText();
  expect(JSON.parse(snapshotText)).toMatchObject({
    id: evidenceId, investigation_id: investigationId, source: 'prometheus', target: 'query',
    query: null, sensitive_processed: true,
    value: { data: { resultType: 'vector', result: [{
      metric: { job: safeJob, private_field: '[REDACTED]' }, value: [1700000000, '1'],
    }] } },
  });
  expect(snapshotText).not.toContain(privateLabel);
  expect(snapshotText).not.toContain('connection_id');

  await writeFile(signal('snapshot-read'), '');
  await expect.poll(async () => {
    try { await access(signal('retired')); return true; } catch { return false; }
  }, { message: 'Isolated fixture finished evidence retirement', timeout: 15_000 }).toBe(true);

  await page.reload();
  await expect(reportBody).toBeVisible();
  await expect(detail).toContainText('调查状态：已完成');
  await expect(toolChain).toContainText('prometheus_query · completed');
  await evidenceSummary.click();
  await expect(evidence).toContainText(`证据 ${evidenceId} 已清理，无法回查（超过保留容量）`);
  await expect(detail.locator(`a[href="${snapshotPath}"]`)).toHaveCount(0);
  const stale = await snapshotPage.reload();
  expect(stale?.status()).toBe(410);
  expect(await stale?.json()).toEqual({ detail: '证据已清理：超过配置保留容量' });
  await snapshotPage.close();

  await page.getByRole('button', { name: '返回发起会话' }).click();
  await expect(page).toHaveURL(conversationUrl);
  await expect(page.getByTestId('assistant-message')).toHaveText([report]);
  await expect(inspector).toContainText(report);
  await expect(inspector).toContainText('证据快照：1');
  await expect(inspector).toContainText('部分证据快照已按保留策略清理');
});
