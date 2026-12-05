import { useEffect, useRef, useState, type FormEvent } from 'react';

interface ConversationSummary { id: string; created_at: string }
interface Message { id: string; role: 'user' | 'assistant'; content: string; seq: number }
interface Turn {
  id: string;
  status: 'queued' | 'running' | 'succeeded' | 'failed';
  user_message_id: string;
  assistant_message_id: string | null;
  error_code: string | null;
  error_message: string | null;
}
interface Conversation { id: string; messages: Message[]; turns: Turn[] }

/** 请求同源业务接口；错误仅显示服务端公开的安全说明。 */
async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let response: Response;
  try {
    response = await fetch(path, { credentials: 'same-origin', ...init });
  } catch {
    throw new Error('连接失败，结果可能尚未确认。请重新读取会话，不要自动重发。');
  }
  if (!response.ok) {
    if (response.status === 401) throw new Error('认证失效，请重新登录后读取会话。');
    const body: unknown = await response.json().catch(() => null);
    const detail = body && typeof body === 'object' && 'detail' in body ? body.detail : null;
    throw new Error(typeof detail === 'string' ? detail : `请求未被接受（${response.status}），草稿已保留。`);
  }
  return response.json() as Promise<T>;
}

/** 从地址栏恢复会话身份，刷新仅重新读取，不重新提交输入。 */
function initialSelection(): string | null {
  return new URL(window.location.href).searchParams.get('conversation');
}

/**
 * 展示普通会话、处理结果与可见失败，不将会话处理冒充调查。
 *
 * Returns:
 *   认证工作区内的会话页面。
 */
export default function App() {
  const [sessions, setSessions] = useState<ConversationSummary[]>([]);
  const [selected, setSelected] = useState<string | null>(initialSelection);
  const [conversation, setConversation] = useState<Conversation | null>(null);
  const [drafts, setDrafts] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [reload, setReload] = useState(0);
  const input = useRef<HTMLTextAreaElement>(null);
  const scroller = useRef<HTMLDivElement>(null);
  const pinned = useRef(true);
  const draft = selected ? drafts[selected] ?? '' : '';
  const active = conversation?.turns.some(turn => turn.status === 'queued' || turn.status === 'running') ?? false;

  useEffect(() => {
    let stopped = false;
    request<{ conversations: ConversationSummary[] }>('/api/conversations')
      .then(result => { if (!stopped) setSessions(result.conversations); })
      .catch((cause: Error) => { if (!stopped) setError(cause.message); });
    return () => { stopped = true; };
  }, [reload]);

  useEffect(() => {
    setConversation(null);
    if (!selected) return;
    const id = selected;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    setLoading(true);
    /** 当前视图只保留一个串行读取循环；切换后丢弃旧请求结果。 */
    async function read() {
      try {
        const result = await request<Conversation>(`/api/conversations/${encodeURIComponent(id)}`);
        if (stopped) return;
        setConversation(result);
        setLoading(false);
        if (result.turns.some(turn => turn.status === 'queued' || turn.status === 'running')) {
          timer = setTimeout(read, 700);
        }
      } catch (cause) {
        if (!stopped) {
          setError(cause instanceof Error ? cause.message : '读取失败，请重新读取。');
          setLoading(false);
        }
      }
    }
    void read();
    return () => { stopped = true; clearTimeout(timer); };
  }, [selected, reload]);

  useEffect(() => {
    // 等待 React 解除输入禁用后再恢复焦点，不能在发送回调中提前聚焦。
    if (!busy) input.current?.focus();
  }, [busy]);

  useEffect(() => {
    if (pinned.current && scroller.current) scroller.current.scrollTop = scroller.current.scrollHeight;
  }, [conversation]);

  useEffect(() => {
    /** 浏览器前进／后退只改变读取范围，不产生消息。 */
    function onPopState() { setSelected(initialSelection()); setError(''); }
    window.addEventListener('popstate', onPopState);
    return () => window.removeEventListener('popstate', onPopState);
  }, []);

  /** 将选择写入地址栏，草稿按会话保留在当前页面内存中。 */
  function select(id: string) {
    const url = new URL(window.location.href);
    url.searchParams.set('conversation', id);
    window.history.pushState(null, '', url);
    pinned.current = true;
    setSelected(id);
    setError('');
  }

  /** 创建真实会话，创建结果不明时不自动重试。 */
  async function create() {
    setBusy(true);
    setError('');
    try {
      const session = await request<ConversationSummary>('/api/conversations', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' });
      setSessions(current => [session, ...current]);
      select(session.id);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : '创建失败。');
    } finally { setBusy(false); }
  }

  /** 仅在确认接收后清除原会话草稿，不自动补发或重试。 */
  async function send(event: FormEvent) {
    event.preventDefault();
    if (!selected || !draft.trim() || busy || active || loading) return;
    const id = selected;
    const submitted = draft;
    setBusy(true);
    setError('');
    try {
      await request(`/api/conversations/${encodeURIComponent(id)}/messages`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ content: submitted }),
      });
      setDrafts(current => current[id] === submitted ? { ...current, [id]: '' } : current);
      setReload(current => current + 1);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : '发送失败，草稿已保留。');
    } finally { setBusy(false); }
  }

  return <div className="workspace">
    <aside className="sidebar" aria-label="会话导航">
      <a className="brand" href="/">FaultLens<span>故障调查工作区</span></a>
      <button className="new-session" disabled={busy} onClick={() => void create()}>新建会话</button>
      <nav aria-label="会话列表">
        {sessions.map((session, index) => <button key={session.id} aria-current={selected === session.id ? 'page' : undefined}
          onClick={() => select(session.id)} disabled={busy}>
          <span>会话 {sessions.length - index}</span><small>{session.id.slice(0, 8)}</small>
        </button>)}
      </nav>
      <p className="sidebar-note">共享运维工作区<br />普通会话 · 首期切片</p>
    </aside>
    <main>
      <header><div><span className="eyebrow">CONVERSATION</span><h1>{selected ? '普通会话' : '开始一次交流'}</h1></div>
        <button className="subtle" disabled={busy} onClick={() => { setError(''); setReload(current => current + 1); }}>重新读取</button>
      </header>
      {error && <div className="error" role="alert">{error}</div>}
      <div className="messages" ref={scroller} onScroll={() => {
        const element = scroller.current;
        if (element) pinned.current = element.scrollHeight - element.scrollTop - element.clientHeight < 60;
      }} aria-label="消息历史" aria-busy={loading}>
        {!selected && <section className="welcome"><h2>从一个问题开始</h2><p>新建会话后发送消息。回答由后台处理并保存，刷新不会重新生成。</p><p>本切片仅支持普通回答，尚不执行观测查询或故障调查。</p></section>}
        {selected && !loading && conversation?.messages.length === 0 && <section className="welcome"><h2>有什么可以帮助你？</h2><p>会话内容会发送至部署者批准的模型。请勿输入凭证或未经批准的敏感信息。</p></section>}
        {loading && <p className="status" role="status">正在读取会话…</p>}
        {conversation?.messages.map(message => <article className={`message ${message.role}`} key={message.id}>
          <span className="speaker">{message.role === 'user' ? '你' : 'FaultLens'}</span>
          <div className="message-content" data-testid={message.role === 'assistant' ? 'assistant-message' : undefined}>{message.content}</div>
          {conversation.turns.filter(turn => turn.user_message_id === message.id).map(turn => <div key={turn.id}>
            {turn.status === 'queued' && <p className="status" role="status">已接收，等待后台处理</p>}
            {turn.status === 'running' && <p className="status" role="status">正在生成完整回答…</p>}
            {turn.status === 'failed' && <p className="turn-error" role="alert">处理失败：{turn.error_message ?? '无法交付完整回答。'}<small>{turn.error_code}</small></p>}
          </div>)}
        </article>)}
      </div>
      <form onSubmit={event => void send(event)} className="composer">
        <label htmlFor="message">消息</label>
        <textarea id="message" ref={input} value={draft} disabled={!selected || busy} rows={3}
          placeholder={selected ? '描述你的问题，请勿输入密钥或凭证' : '请先新建或选择会话'}
          onChange={event => { if (selected) setDrafts(current => ({ ...current, [selected]: event.target.value })); }} />
        <div className="composer-actions"><span>{active ? '当前消息仍在处理中' : '完整回答保存后可刷新读取；本页不会自动重发'}</span>
          <button type="submit" disabled={!selected || !draft.trim() || active || busy || loading}>发送</button>
        </div>
      </form>
    </main>
  </div>;
}
