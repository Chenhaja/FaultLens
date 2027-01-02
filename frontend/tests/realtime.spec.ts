import { stat, writeFile } from 'node:fs/promises';
import { expect, test } from '@playwright/test';
import { subscribe, SubscriptionError } from '../src/realtime';

test('实时解析跨字节中文 CRLF 多行与心跳并拒绝超限或坏编码', async () => {
  const original = globalThis.fetch;
  const encoder = new TextEncoder();
  const frames = [
    encoder.encode(': heartbeat\r\n\r\nevent: change\r\nid: cursor\r\ndata: {"中文":\r\ndata: "安全"}\r\n\r\n'),
    encoder.encode(`data: ${'x'.repeat(65536)}\n\n`),
    new Uint8Array([100, 97, 116, 97, 58, 32, 255, 10, 10]),
  ];
  try {
    for (const [index, bytes] of frames.entries()) {
      globalThis.fetch = async () => new Response(new ReadableStream({
        start(controller) { for (const byte of bytes) controller.enqueue(new Uint8Array([byte])); controller.close(); },
      }), { headers: { 'Content-Type': 'text/event-stream' } });
      const received: string[] = [];
      try {
        await subscribe('http://localhost/events', new AbortController().signal, async frame => {
          received.push(frame.data);
          expect(frame.id).toBe('cursor');
          expect(frame.event).toBe('change');
        });
        throw new Error('流结束必须向调用方报告断线');
      } catch (cause) {
        if (index === 0) {
          expect(received).toEqual(['{"中文":\n"安全"}']);
          expect(cause).toBeInstanceOf(Error);
          expect((cause as Error).message).toContain('连接中断');
        } else {
          expect(received).toEqual([]);
          expect(cause).toBeInstanceOf(SubscriptionError);
          expect((cause as Error).message).toContain(index === 1 ? '安全上限' : '编码无效');
        }
      }
    }
  } finally { globalThis.fetch = original; }
});

test('实时半帧及跨中文字符 EOF 可恢复但确定坏编码永久失败', async () => {
  const original = globalThis.fetch;
  const encoder = new TextEncoder();
  const prefix = encoder.encode('event: change\nid: unapplied\ndata: 中');
  const cases = [
    { bytes: prefix, permanent: false },
    { bytes: prefix.slice(0, -1), permanent: false },
    { bytes: new Uint8Array([...encoder.encode('data: '), 255]), permanent: true },
    { bytes: new Uint8Array([...encoder.encode('data: '), 0xe4, 0x41]), permanent: true },
    { bytes: new Uint8Array([...encoder.encode('data: '), 0xe4, 10, 10]), permanent: true },
  ];
  try {
    for (const { bytes, permanent } of cases) {
      globalThis.fetch = async () => new Response(new ReadableStream({
        start(controller) { controller.enqueue(bytes); controller.close(); },
      }), { headers: { 'Content-Type': 'text/event-stream' } });
      const applied: string[] = [];
      const cause = await subscribe('http://localhost/events', new AbortController().signal, async frame => {
        applied.push(frame.id);
      }).catch(error => error);
      expect(applied).toEqual([]);
      expect(cause).toBeInstanceOf(Error);
      expect(cause instanceof SubscriptionError).toBe(permanent);
    }
  } finally { globalThis.fetch = original; }
});

test.describe('真实逐工具进度', () => {
  for (const interrupted of [false, true]) {
    test(interrupted ? '中断后刷新保留已完成和结果未确认项' : '快工具独立更新，刷新和断线重连恢复进度', async ({ page }) => {
      const directory = process.env.FAULTLENS_TOOL_PROGRESS_FIXTURE;
      test.skip(!directory, 'Run with the real tool progress browser fixture');
      test.setTimeout(90_000);
      await page.addInitScript(() => {
        const fetchNative = window.fetch.bind(window);
        let stream: AbortController | undefined;
        let reconnected: Promise<void> | undefined;
        let resume: (() => void) | undefined;
        const disconnectProgressStream = (disconnect: boolean) => {
          if (!disconnect) { resume?.(); reconnected = undefined; return; }
          reconnected = new Promise<void>(resolve => { resume = resolve; });
          stream?.abort();
        };
        window.addEventListener('faultlens-test-progress-connection', event => {
          disconnectProgressStream((event as CustomEvent<boolean>).detail);
        });
        window.fetch = async (input, init) => {
          if (!String(input).includes('/events?')) return fetchNative(input, init);
          if (reconnected) await reconnected;
          stream = new AbortController();
          const signal = init?.signal ? AbortSignal.any([stream.signal, init.signal]) : stream.signal;
          return fetchNative(input, { ...init, signal });
        };
      });
      const disconnect = (value: boolean) => page.evaluate(disconnected => {
        window.dispatchEvent(new CustomEvent('faultlens-test-progress-connection', { detail: disconnected }));
      }, value);
      const cursors: string[] = [];
      page.on('response', response => {
        if (response.ok() && response.url().includes('/events?')) {
          const cursor = new URL(response.url()).searchParams.get('cursor');
          if (cursor) cursors.push(cursor);
        }
      });
      const signal = (name: string) => writeFile(`${directory}/${name}`, '');
      const question = '并行读取指标';
      await page.goto('/');
      await page.getByRole('button', { name: '新建会话' }).click();
      await page.getByLabel('消息', { exact: true }).fill(question);
      const accepted = page.waitForResponse(response => response.request().method() === 'POST' && response.url().endsWith('/messages'));
      await page.getByRole('button', { name: '发送', exact: true }).click();
      expect((await accepted).status()).toBe(202);
      await signal('queued');

      const progress = page.locator('details').filter({ has: page.locator('summary', { hasText: '工具进度' }) });
      const rows = progress.locator('li');
      const initial = '工具进度 · 已结束 1/2 · 运行中 1';
      await expect(progress.locator('summary')).toHaveText(initial, { timeout: 20_000 });
      await expect(rows.first()).toBeHidden();
      await progress.locator('summary').click();
      await expect(rows.nth(0)).toContainText('运行中');
      await expect(rows.nth(1)).toContainText('已完成');
      await expect(rows.first()).toContainText('mode: instant');
      await expect(page.locator('body')).not.toContainText(/slow_metric|fast_metric|hidden_observation_output/);

      const streamsBeforeReload = cursors.length;
      await page.reload();
      await expect(progress.locator('summary')).toHaveText(initial);
      await expect.poll(() => cursors.length).toBeGreaterThan(streamsBeforeReload);
      await expect(rows.first()).toBeHidden();
      await progress.locator('summary').click();
      await expect(rows.nth(1)).toContainText('已完成');
      const appliedCursor = cursors.at(-1);
      const streamsBeforeDisconnect = cursors.length;
      const historyPath = `/api/conversations/${new URL(page.url()).searchParams.get('conversation')}`;
      let historyReads = 0;
      page.on('request', request => {
        if (request.method() === 'GET' && new URL(request.url()).pathname === historyPath) historyReads++;
      });
      await disconnect(true);
      await expect(page.getByText(/正在从最后成功应用位置接续/)).toBeVisible();
      await signal('release');
      // Keep the transport disconnected until the production Worker/supervisor
      // has committed the new state, so only cursor replay can catch it up.
      await expect.poll(async () => stat(`${directory}/settled`).then(() => true, () => false), { timeout: 30_000 }).toBe(true);
      await disconnect(false);
      await expect.poll(() => cursors.length).toBeGreaterThan(streamsBeforeDisconnect);
      expect(cursors[streamsBeforeDisconnect]).toBe(appliedCursor);

      if (interrupted) {
        await expect(page.getByText(/本轮已中断，未交付回答/)).toBeVisible({ timeout: 20_000 });
        await expect(rows.nth(0)).toContainText('结果未确认');
        await expect(rows.nth(1)).toContainText('已完成');
        await page.reload();
        await expect(progress.locator('summary')).toHaveText('工具进度 · 已结束 2/2 · 结果未确认 1');
        await progress.locator('summary').click();
        await expect(rows.nth(0)).toContainText('结果未确认');
        await expect(rows.nth(1)).toContainText('已完成');
        await expect(page.getByTestId('assistant-message')).toHaveCount(0);
      } else {
        await expect(rows.nth(0)).toContainText('已完成', { timeout: 20_000 });
        await expect(page.getByTestId('assistant-message')).toHaveText('两项读取已结束。');
        // Replaying the settled batch should not trigger redundant history GETs.
        // Sample over multiple SSE polls before refreshing the page itself.
        await page.waitForTimeout(600);
        expect(historyReads).toBe(1);
        await page.reload();
        await expect(progress.locator('summary')).toHaveText('工具进度 · 已结束 2/2');
      }
      await expect(page.getByText(question, { exact: true })).toHaveCount(1);
    });
  }
});

test('实时收到变化但历史读取失败后从应用游标接续', async ({ page }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await expect(page.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
  const id = new URL(page.url()).searchParams.get('conversation')!;
  const cursors: string[] = [];
  let truncated = false;
  await page.route(`**/api/conversations/${id}/events?*`, async route => {
    if (cursors.length !== 2) { await route.continue(); return; }
    // 读取产品真实正式帧后在终止空行前截断，不让浏览器应用此帧。
    const controller = new AbortController();
    const response = await fetch(route.request().url(), {
      signal: controller.signal,
      headers: { Authorization: `Basic ${Buffer.from(`${process.env.FAULTLENS_AUTH_USER}:${process.env.FAULTLENS_AUTH_PASSWORD}`).toString('base64')}` },
    });
    expect(response.status).toBe(200);
    const reader = response.body!.getReader();
    let received = '';
    const decoder = new TextDecoder();
    try {
      while (!received.includes('\n\n')) {
        const chunk = await reader.read();
        expect(chunk.done).toBe(false);
        received += decoder.decode(chunk.value, { stream: true });
      }
      const frame = received.slice(0, received.indexOf('\n\n') + 2);
      expect(frame).toContain('event: change');
      expect(frame).toContain('change_id');
      truncated = true;
      await route.fulfill({ contentType: 'text/event-stream', body: frame.slice(0, -1) });
    } finally { controller.abort(); reader.releaseLock(); }
  });
  page.on('request', request => {
    if (request.url().includes('/events?')) cursors.push(new URL(request.url()).searchParams.get('cursor')!);
  });
  await page.getByRole('button', { name: '重新读取' }).click();
  await expect.poll(() => cursors.length).toBe(1);
  let failed = false;
  await page.route(`**/api/conversations/${id}`, async route => {
    if (!failed) {
      failed = true;
      await route.fulfill({ status: 503, json: { detail: '历史读取故障注入' } });
    } else await route.continue();
  });
  const accepted = await page.request.post(`/api/conversations/${id}/messages`, {
    headers: { Origin: new URL(page.url()).origin }, data: { content: '历史失败后不能吞变化', submission_id: crypto.randomUUID() },
  });
  expect(accepted.status()).toBe(202);
  await expect.poll(() => cursors.length).toBe(3);
  expect(failed).toBe(true);
  expect(truncated).toBe(true);
  expect(cursors[1]).toBe(cursors[0]);
  expect(cursors[2]).toBe(cursors[0]);
  await expect(page.getByTestId('assistant-message')).toHaveText('模型审计回答');
  await expect(page.getByText('历史失败后不能吞变化', { exact: true })).toHaveCount(1);
});

test('实时游标失效明确停止并由用户重新加载', async ({ page }) => {
  let subscriptions = 0;
  await page.route('**/events?*', async route => {
    subscriptions++;
    await route.fulfill({ status: 410, json: { detail: '游标已失效' } });
  });
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await expect(page.getByRole('alert')).toContainText('游标已失效');
  await page.waitForTimeout(1200); // 超过首次退避，验证永久错误没有自动重连。
  expect(subscriptions).toBe(1);
  await page.unroute('**/events?*');
  await page.getByRole('button', { name: '重新读取' }).click();
  await expect(page.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
  await expect(page.getByRole('alert')).toHaveCount(0);
});

test('实时切换视图取消旧订阅与迟到历史且单视图只有一条流', async ({ page }) => {
  await page.addInitScript(() => {
    const original = window.fetch;
    const active = new Set<string>();
    Object.assign(window, { realtimeAudit: { active: [] as string[], peak: 0 } });
    window.fetch = async (input, init) => {
      const url = String(input);
      if (url.includes('/events?')) {
        active.add(url);
        const audit = (window as unknown as { realtimeAudit: { active: string[]; peak: number } }).realtimeAudit;
        audit.active = [...active]; audit.peak = Math.max(audit.peak, active.size);
        init?.signal?.addEventListener('abort', () => { active.delete(url); audit.active = [...active]; }, { once: true });
      }
      return original(input, init);
    };
  });
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await expect(page.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
  const old = new URL(page.url()).searchParams.get('conversation')!;
  await page.getByRole('button', { name: '新建会话' }).click();
  await expect(page).not.toHaveURL(new RegExp(old));
  const current = new URL(page.url()).searchParams.get('conversation')!;
  const oldButton = page.getByRole('navigation', { name: '会话列表' }).getByRole('button').filter({ hasText: old.slice(0, 8) });
  const currentButton = page.getByRole('navigation', { name: '会话列表' }).getByRole('button').filter({ hasText: current.slice(0, 8) });
  let release!: () => void;
  const barrier = new Promise<void>(resolve => { release = resolve; });
  let entered = false;
  await page.route(`**/api/conversations/${old}`, async route => {
    const response = await route.fetch();
    entered = true;
    await barrier;
    await route.fulfill({ response });
  });
  await oldButton.click();
  await expect.poll(() => entered).toBe(true);
  await currentButton.click();
  await expect(page.getByRole('heading', { name: '有什么可以帮助你？' })).toBeVisible();
  release();
  await expect.poll(() => page.evaluate(() => (window as unknown as { realtimeAudit: { active: string[] } }).realtimeAudit.active)).toEqual([expect.stringContaining(current)]);
  expect(await page.evaluate(() => (window as unknown as { realtimeAudit: { peak: number } }).realtimeAudit.peak)).toBe(1);
  await expect(currentButton).toHaveAttribute('aria-current', 'page');
});

for (const status of [401, 409]) {
  test(`实时认证或范围错误 ${status} 明确停止而非无限重试`, async ({ page }) => {
    let subscriptions = 0;
    await page.route('**/events?*', async route => {
      subscriptions++;
      await route.fulfill({ status, json: { detail: '认证或范围拒绝' } });
    });
    await page.goto('/');
    await page.getByRole('button', { name: '新建会话' }).click();
    await expect(page.getByRole('alert')).toContainText(`认证或范围无效（${status}）`);
    await page.waitForTimeout(1200); // 超过首次退避，永久拒绝不能进入传输重试。
    expect(subscriptions).toBe(1);
  });
}

test('实时临时进展独立展示且正式保存后移除', async ({ page }) => {
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await page.getByRole('textbox', { name: '消息' }).fill('临时进展验收');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByLabel('临时进展', { exact: true })).toContainText('尚未正式保存');
  await expect(page.getByTestId('assistant-message')).toHaveCount(0);
  await expect(page.getByTestId('assistant-message')).toHaveText('模型审计回答');
  await expect(page.getByLabel('临时进展', { exact: true })).toHaveCount(0);
});

test('实时过期片段隔离且断线重播不阻断同一正式回答', async ({ page }) => {
  await page.addInitScript(() => {
    const original = window.fetch;
    window.fetch = (input, init) => {
      if (!String(input).includes('/events?')) return original(input, init);
      const connection = new AbortController();
      window.addEventListener('faultlens-test-disconnect', () => connection.abort(), { once: true });
      return original(input, { ...init, signal: AbortSignal.any([init!.signal!, connection.signal]) });
    };
  });
  const content = '\u0001"\\\n中🙂'.repeat(7000);
  const cursors: string[] = [];
  const warnings: string[] = [];
  page.on('console', message => { if (message.type() === 'warning') warnings.push(message.text()); });
  let first = true;
  await page.route('**/events?*', async route => {
    cursors.push(new URL(route.request().url()).searchParams.get('cursor')!);
    if (first) {
      first = false;
      // 先截断一个未完成帧；第二条流必须仍从未应用的原游标开始。
      const body = process.env.FAULTLENS_BROWSER_EXPIRED_SEQUENCE === '2'
        ? Buffer.from('event: change\nid: unapplied\ndata: {"text":"中').subarray(0, -1)
        : 'event: change\nid: unapplied\ndata: {"change_id":';
      await route.fulfill({ contentType: 'text/event-stream', body });
    } else await route.continue();
  });
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await expect.poll(() => cursors.length).toBe(2);
  expect(cursors[1]).toBe(cursors[0]);
  await page.getByRole('textbox', { name: '消息' }).fill('过期片段隔离验收');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  const unavailable = page.getByLabel('临时进展', { exact: true });
  await expect(unavailable).toContainText('临时片段已失效，无法恢复完整临时展示');
  await expect(page.getByTestId('assistant-message')).toHaveCount(0);
  await expect.poll(() => warnings.filter(message => message.includes('temporary_fragment_unavailable')).length).toBe(1);
  const partial = await unavailable.locator('div').textContent();
  if (process.env.FAULTLENS_BROWSER_EXPIRED_SEQUENCE === '3') {
    expect(partial!.length).toBeGreaterThan(0);
    expect(content.startsWith(partial!)).toBe(true);
    expect(partial).not.toBe(content);
  } else expect(partial).toBe('');
  const id = new URL(page.url()).searchParams.get('conversation')!;
  const history = await (await page.request.get(`/api/conversations/${id}`)).json();
  expect(history.messages).toHaveLength(1);
  // 将现有 fetch 流真正取消，触发网络重接；不得通过重新加载页面恢复正式通道。
  await page.evaluate(() => window.dispatchEvent(new Event('faultlens-test-disconnect')));
  await expect.poll(() => cursors.length).toBe(3);
  expect(cursors[2]).toBe(history.cursor);
  expect(cursors[2]).not.toBe(cursors[0]);
  await expect(unavailable).toContainText('临时片段已失效');
  expect(await unavailable.locator('div').textContent()).toBe(partial);
  expect(warnings.filter(message => message.includes('temporary_fragment_unavailable'))).toHaveLength(1);
  await writeFile(process.env.FAULTLENS_BROWSER_RELEASE_FILE!, 'validated');
  await expect.poll(() => page.getByTestId('assistant-message').textContent()).toBe(content);
  await expect(page.getByTestId('assistant-message')).toHaveCount(1);
  await expect(unavailable).toHaveCount(0);
  await expect(page.getByRole('alert')).toHaveCount(0);
});

test('实时大正文在正式提交屏障前完整可见并自动接续同一正式回答', async ({ page }) => {
  const content = '\u0001"\\\n中🙂'.repeat(7000);
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  await page.getByRole('textbox', { name: '消息' }).fill('大正文延迟提交验收');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  const temporary = page.getByLabel('临时进展', { exact: true });
  await expect.poll(() => temporary.locator('div').textContent()).toBe(content);
  await expect(page.getByTestId('assistant-message')).toHaveCount(0);
  await expect(page.getByRole('alert')).toHaveCount(0);
  // 只有浏览器确认完整临时正文之后，测试驱动才释放真实数据库提交屏障。
  await writeFile(process.env.FAULTLENS_BROWSER_RELEASE_FILE!, 'validated');
  await expect.poll(() => page.getByTestId('assistant-message').textContent()).toBe(content);
  await expect(temporary).toHaveCount(0);
  await expect(page.getByRole('alert')).toHaveCount(0);
});

test('实时离底阅读保持位置并提供新消息入口', async ({ page, context }) => {
  await page.setViewportSize({ width: 600, height: 500 });
  await page.goto('/');
  await page.getByRole('button', { name: '新建会话' }).click();
  const input = page.getByRole('textbox', { name: '消息' });
  await input.fill('长历史第一问');
  await page.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByTestId('assistant-message')).toHaveCount(1);
  const history = page.getByLabel('消息历史', { exact: true });
  await history.evaluate(element => { element.scrollTop = 0; element.dispatchEvent(new Event('scroll')); });
  const other = await context.newPage();
  await other.goto(page.url());
  await other.getByRole('textbox', { name: '消息' }).fill('长历史第二问');
  await other.getByRole('button', { name: '发送', exact: true }).click();
  await expect(page.getByTestId('assistant-message')).toHaveCount(2);
  expect(await history.evaluate(element => element.scrollTop)).toBe(0);
  const notice = page.getByRole('button', { name: '有新消息，回到底部' });
  await expect(notice).toBeVisible();
  await notice.click();
  await expect(notice).toHaveCount(0);
  await expect.poll(() => history.evaluate(element => element.scrollHeight - element.scrollTop - element.clientHeight)).toBeLessThan(60);
  await other.close();
});
