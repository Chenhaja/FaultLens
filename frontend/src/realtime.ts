/** SSE 帧只负责传输；可靠游标由成功应用历史的调用方保存。 */
export interface StreamEvent { event: string; id: string; data: string }

/** 显式停止重连，要求用户修复认证／范围或重新读取历史。 */
export class SubscriptionError extends Error {}

/**
 * 受控读取当前视图的 SSE，逐帧回压，异常或取消时释放流。
 *
 * Args:
 *   url: 含最后应用游标的同源地址。
 *   signal: 当前视图唯一取消信号。
 *   apply: 完整帧处理器，成功后才读取下一帧。
 * Returns:
 *   持续处理帧的异步任务；取消、断线或处理失败时拒绝。
 * Raises:
 *   SubscriptionError: 协议、认证或范围不允许继续接续。
 *   Error: 网络断开或快照处理失败，由调用方有界重连。
 */
export async function subscribe(url: string, signal: AbortSignal, apply: (event: StreamEvent) => Promise<void>): Promise<void> {
  const response = await fetch(url, { credentials: 'same-origin', signal, headers: { Accept: 'text/event-stream' } });
  if (!response.ok) {
    if (response.status === 410) throw new SubscriptionError('实时游标已失效，请点击重新读取加载完整历史。');
    if ([400, 401, 403, 404, 409, 422].includes(response.status)) {
      throw new SubscriptionError(`实时订阅认证或范围无效（${response.status}），请确认权限后重新读取。`);
    }
    throw new Error(`实时连接失败（${response.status}），正在从最后应用位置接续。`);
  }
  if (!response.headers.get('content-type')?.startsWith('text/event-stream') || !response.body) {
    throw new SubscriptionError('实时响应协议无效，请重新读取。');
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let line: number[] = [];
  let size = 0;
  let event = 'message';
  let id = '';
  let data: string[] = [];
  try {
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) {
        // EOF 可以落在 UTF-8 字符中间；只验证已确定非法的字节，不 flush 截断前缀。
        // 完整行仍使用 fatal 的非流式 decode，不能把完整坏编码误判为网络截断。
        try { decoder.decode(new Uint8Array(line), { stream: true }); }
        catch { throw new SubscriptionError('实时帧编码无效，请重新读取。'); }
        throw new Error('实时连接中断，正在从最后应用位置接续。');
      }
      for (const byte of chunk.value) {
        if (++size > 65536) throw new SubscriptionError('实时帧超过安全上限，请重新读取。');
        if (byte !== 10) { line.push(byte); continue; }
        if (line.at(-1) === 13) line.pop();
        let text: string;
        try { text = decoder.decode(new Uint8Array(line)); }
        catch { throw new SubscriptionError('实时帧编码无效，请重新读取。'); }
        line = [];
        if (!text) {
          if (data.length) await apply({ event, id, data: data.join('\n') });
          event = 'message'; id = ''; data = []; size = 0;
          continue;
        }
        if (text.startsWith(':')) continue;
        const split = text.indexOf(':');
        const field = split < 0 ? text : text.slice(0, split);
        const value = split < 0 ? '' : text.slice(split + 1).replace(/^ /, '');
        if (field === 'data') data.push(value);
        if (field === 'event') event = value;
        if (field === 'id') {
          if (value.includes('\0')) throw new SubscriptionError('实时身份无效，请重新读取。');
          id = value;
        }
      }
    }
  } finally {
    await reader.cancel().catch(() => undefined); // 失败已经向调用方传播，取消仅释放传输资源。
    reader.releaseLock();
  }
}
