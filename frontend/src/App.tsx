import { useEffect, useRef, useState, type FormEvent } from 'react';
import { subscribe, SubscriptionError } from './realtime';

interface ConversationSummary { id: string; created_at: string }
interface Message { id: string; role: 'user' | 'assistant'; content: string; seq: number; references?: { investigation_id: string; status: string; report_id: string; report: InvestigationReport }[] }
interface Turn {
  id: string;
  status: 'queued' | 'running' | 'cancelling' | 'cancelled' | 'succeeded' | 'failed' | 'handed_off';
  can_retry: boolean;
  submission_id: string | null;
  attempt_number: number;
  user_message_id: string;
  assistant_message_id: string | null;
  error_code: string | null;
  error_message: string | null;
  attempt_id: string | null;
  investigation_id: string | null;
}
interface Conversation { id: string; messages: Message[]; turns: Turn[]; cursor: string }
interface InvestigationReport { coverage: string; certainty: 'conclusive' | 'inconclusive'; conclusion: string; evidence: string[]; alternatives: string[]; gaps: string[]; recommendations: string[]; risks: string[]; recovery_status: string; recovery_judgment?: { criterion_source: string; scope: string; status: 'met' | 'not_met' | 'insufficient'; evidence: string[] } }
interface InvestigationToolCall { id: string; call_id: string; model_round: number; tool_name: string; status: string; result: Record<string, unknown>; created_at: string; completed_at: string }
interface InvestigationEvidence { id: string; source: string; target: string; observed_at: string | null; observed_start: string | null; observed_end: string | null; step_seconds: number | null; query_duration_ms: number | null; executed_at: string; query: string | null; unit: string | null; completeness: string; warnings: string[]; sensitive_processed: boolean }
interface Investigation { id: string; conversation_id: string | null; source_message_id: string | null; status: string; failure_code: string | null; failure_message: string | null; report_id: string | null; report: InvestigationReport | null; related_investigations?: { referenced_investigation_id: string; source_message_id: string }[]; tool_calls: InvestigationToolCall[]; evidence: InvestigationEvidence[] }
interface ReferenceCandidate { id: string; status: string; report_id: string; report: InvestigationReport }
interface PrometheusCapabilities { configured: boolean; tools: string[]; limits: { timeout_seconds: number; max_response_bytes: number; max_range_seconds: number; max_points: number } | null }
interface LokiCapabilities { configured: boolean; tools: string[]; bounds: { timeout_seconds: number; max_response_bytes: number; max_entries: number; max_points: number } | null }
interface TempoCapabilities { configured: boolean; tools: string[]; bounds: { timeout_seconds: number; max_response_bytes: number; max_traces: number } | null }
interface Fragment { turn_id: string; attempt_id: string; sequence: number; text: string; phase: string; unavailable?: boolean }

/** 保留 HTTP 状态，使明确拒收与结果不明不会混为一谈。 */
class RequestError extends Error {
  /** 保存服务端状态及可公开的错误说明。 */
  constructor(message: string, readonly status: number) { super(message); }
}

/** 请求同源业务接口；错误仅显示服务端公开的安全说明。 */
async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let response: Response;
  try {
    response = await fetch(path, { credentials: 'same-origin', ...init });
  } catch {
    throw new Error('连接失败，结果可能尚未确认。请重新读取会话，不要自动重发。');
  }
  if (!response.ok) {
    if (response.status === 401) throw new SubscriptionError('认证失效，请重新登录后读取会话。');
    const body: unknown = await response.json().catch(() => null);
    const detail = body && typeof body === 'object' && 'detail' in body ? body.detail : null;
    throw new RequestError(typeof detail === 'string' ? detail : `请求未确认（${response.status}），草稿已保留。`, response.status);
  }
  return response.json() as Promise<T>;
}

interface PendingSubmission { digest: string; submission_id: string }
const pendingKey = 'faultlens.pending-submissions';

/** 仅保存正文摘要用于确认同次提交，原始正文只留在页面内存。 */
async function contentDigest(content: string): Promise<string> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(content));
  return Array.from(new Uint8Array(hash), byte => byte.toString(16).padStart(2, '0')).join('');
}

/** 恢复当前标签未确认的提交，不因刷新把网络重传变成新发送。 */
function readPending(): Record<string, PendingSubmission> {
  const raw = sessionStorage.getItem(pendingKey);
  if (!raw) return {};
  const parsed: unknown = JSON.parse(raw);
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('未确认提交记录无效，请保留草稿后清理当前标签存储。');
  for (const entry of Object.values(parsed)) {
    if (!entry || typeof entry !== 'object' || typeof entry.digest !== 'string' || !/^[0-9a-f]{64}$/.test(entry.digest) || 'content' in entry || typeof entry.submission_id !== 'string') {
      throw new Error('未确认提交记录无效，请保留草稿后清理当前标签存储。');
    }
  }
  return parsed as Record<string, PendingSubmission>;
}

/** 从地址栏恢复会话身份，刷新仅重新读取，不重新提交输入。 */
function initialSelection(): string | null {
  return new URL(window.location.href).searchParams.get('conversation');
}

function initialInvestigation(): string | null {
  return new URL(window.location.href).searchParams.get('investigation');
}

/**
 * 展示普通会话、调查交接和唯一正式报告。
 *
 * Returns:
 *   认证工作区内的会话页面。
 */
export default function App() {
  const [sessions, setSessions] = useState<ConversationSummary[]>([]);
  const [prometheus, setPrometheus] = useState<PrometheusCapabilities | null>(null);
  const [loki, setLoki] = useState<LokiCapabilities | null>(null);
  const [tempo, setTempo] = useState<TempoCapabilities | null>(null);
  const [selected, setSelected] = useState<string | null>(initialSelection);
  const [investigationId, setInvestigationId] = useState<string | null>(initialInvestigation);
  const [investigation, setInvestigation] = useState<Investigation | null>(null);
  const [referenceCandidates, setReferenceCandidates] = useState<ReferenceCandidate[]>([]);
  const [referenceIds, setReferenceIds] = useState<string[]>([]);
  const [directInvestigation, setDirectInvestigation] = useState(false);
  const [investigationQuestion, setInvestigationQuestion] = useState('');
  const independentSubmission = useRef<{ question: string; submission_id: string } | null>(null);
  const [conversation, setConversation] = useState<Conversation | null>(null);
  const pending = useRef<Record<string, PendingSubmission>>(readPending());
  const retrySubmissions = useRef<Record<string, string>>({});
  const [drafts, setDrafts] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [reload, setReload] = useState(0);
  const input = useRef<HTMLTextAreaElement>(null);
  const scroller = useRef<HTMLDivElement>(null);
  const pinned = useRef(true);
  const [newMessages, setNewMessages] = useState(false);
  const [fragments, setFragments] = useState<Record<string, Fragment>>({});
  const refresh = useRef<{ id: string; read: () => Promise<void> } | null>(null);
  const viewGeneration = useRef(0);
  const draft = selected ? drafts[selected] ?? '' : '';
  const active = conversation?.turns.some(turn => turn.status === 'queued' || turn.status === 'running' || turn.status === 'cancelling') ?? false;

  useEffect(() => {
    let stopped = false;
    request<{ investigations: ReferenceCandidate[] }>('/api/investigations/references')
      .then(result => { if (!stopped) setReferenceCandidates(result.investigations); })
      .catch(() => { if (!stopped) setReferenceCandidates([]); });
    return () => { stopped = true; };
  }, [reload]);

  useEffect(() => {
    let stopped = false;
    request<PrometheusCapabilities>('/api/prometheus')
      .then(result => { if (!stopped) setPrometheus(result); })
      .catch(() => { if (!stopped) setPrometheus(null); });
    return () => { stopped = true; };
  }, [reload]);

  useEffect(() => {
    let stopped = false;
    request<LokiCapabilities>('/api/loki')
      .then(result => { if (!stopped) setLoki(result); })
      .catch(() => { if (!stopped) setLoki(null); });
    return () => { stopped = true; };
  }, [reload]);

  useEffect(() => {
    let stopped = false;
    request<TempoCapabilities>('/api/tempo')
      .then(result => { if (!stopped) setTempo(result); })
      .catch(() => { if (!stopped) setTempo(null); });
    return () => { stopped = true; };
  }, [reload]);

  useEffect(() => {
    let stopped = false;
    request<{ conversations: ConversationSummary[] }>('/api/conversations')
      .then(result => { if (!stopped) setSessions(result.conversations); })
      .catch((cause: Error) => { if (!stopped) setError(cause.message); });
    return () => { stopped = true; };
  }, [reload]);

  useEffect(() => {
    setInvestigation(null);
    if (!investigationId) return;
    const id = investigationId;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    async function readInvestigation() {
      try {
        const result = await request<Investigation>(`/api/investigations/${encodeURIComponent(id)}`);
        if (stopped) return;
        if (result.id !== id) throw new SubscriptionError('调查详情身份不匹配。');
        setInvestigation(result);
        if (result.status === 'queued' || result.status === 'running' || result.status === 'recovering') timer = setTimeout(() => void readInvestigation(), 500);
      } catch (cause) {
        if (!stopped) setError(cause instanceof Error ? cause.message : '调查详情读取失败。');
      }
    }
    void readInvestigation();
    return () => { stopped = true; clearTimeout(timer); };
  }, [investigationId, reload]);

  useEffect(() => {
    setConversation(null);
    setFragments({});
    setNewMessages(false);
    if (!selected) return;
    const id = selected;
    const generation = ++viewGeneration.current;
    const controller = new AbortController();
    const { signal } = controller;
    let appliedCursor = '';
    let snapshot: Conversation | null = null;
    let inFlight: Promise<void> | null = null;
    let dirty = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let wake: (() => void) | undefined;
    const appliedChanges = new Set<string>();
    const temporary = new Map<string, Fragment>();
    setLoading(true);

    /** 合并并串行读取同一视图，只有校验并应用快照后才更新可靠游标。 */
    function read(): Promise<void> {
      dirty = true;
      if (inFlight) return inFlight;
      inFlight = (async () => {
        while (dirty && !signal.aborted) {
          dirty = false;
          const result = await request<Conversation>(`/api/conversations/${encodeURIComponent(id)}`, { signal });
          if (signal.aborted || generation !== viewGeneration.current) return;
          if (result.id !== id || !Array.isArray(result.messages) || !Array.isArray(result.turns)
              || typeof result.cursor !== 'string' || !result.cursor.startsWith(`v1.conversation.${id}.`)
              || !/^v1\.conversation\.[^.]+\.[^.]+\.\d+$/.test(result.cursor)) {
            throw new SubscriptionError('历史快照无效，请重新读取。');
          }
          if (snapshot && !pinned.current && result.messages.some(message => !snapshot!.messages.some(old => old.id === message.id))) setNewMessages(true);
          snapshot = result;
          for (const [turnId, fragment] of temporary) {
            if (!result.turns.some(turn => turn.id === turnId && turn.status === 'running' && turn.attempt_id === fragment.attempt_id)) temporary.delete(turnId);
          }
          setConversation(result);
          setFragments(current => Object.fromEntries(Object.entries(current).filter(([, fragment]) => result.turns.some(turn => turn.id === fragment.turn_id && turn.status === 'running' && turn.attempt_id === fragment.attempt_id))));
          appliedCursor = result.cursor;
          setLoading(false);
        }
      })().finally(() => { inFlight = null; });
      return inFlight;
    }
    refresh.current = { id, read };

    /** 有界退避只重建 GET 订阅，不重发输入或重启后台处理。 */
    async function connect() {
      let failures = 0;
      try { await read(); }
      catch (cause) {
        if (!signal.aborted) { setLoading(false); setError(cause instanceof Error ? cause.message : '历史读取失败，请重新读取。'); }
        return;
      }
      while (!signal.aborted) {
        try {
          await subscribe(`/api/conversations/${encodeURIComponent(id)}/events?cursor=${encodeURIComponent(appliedCursor)}`, signal, async frame => {
            if (signal.aborted || generation !== viewGeneration.current) return;
            if (frame.event === 'reload_required') throw new SubscriptionError('实时游标已失效，请点击重新读取加载完整历史。');
            if (frame.event !== 'change' && frame.event !== 'fragment') return;
            let data: Record<string, unknown>;
            try { data = JSON.parse(frame.data) as Record<string, unknown>; }
            catch { throw new SubscriptionError('实时数据格式无效，请重新读取。'); }
            if (!data || typeof data !== 'object') throw new SubscriptionError('实时数据格式无效，请重新读取。');
            if (frame.event === 'change') {
              if (typeof data.change_id !== 'string' || !frame.id.startsWith(`v1.conversation.${id}.`)) throw new SubscriptionError('实时变化身份无效，请重新读取。');
              if (appliedChanges.has(data.change_id)) return;
              await read();
              if (signal.aborted) return;
              appliedChanges.add(data.change_id);
              if (appliedChanges.size > 1000) appliedChanges.delete(appliedChanges.values().next().value!);
              failures = 0;
              setError('');
            } else {
              if (typeof data.turn_id !== 'string' || typeof data.attempt_id !== 'string' || !Number.isSafeInteger(data.sequence)
                  || (data.sequence as number) < 1 || typeof data.text !== 'string' || !['generating', 'validated'].includes(data.phase as string)) {
                throw new SubscriptionError('临时进展格式无效，请重新读取。');
              }
              const fragment = data as unknown as Fragment;
              if (!snapshot?.turns.some(turn => turn.id === fragment.turn_id && turn.status === 'running' && turn.attempt_id === fragment.attempt_id)) return;
              const previous = temporary.get(fragment.turn_id);
              const sameAttempt = previous?.attempt_id === fragment.attempt_id;
              if (sameAttempt && (previous.unavailable || previous.sequence >= fragment.sequence)) return;
              if (fragment.sequence !== (sameAttempt ? previous.sequence + 1 : 1)) {
                // TTL 缺口仅使当前 attempt 的临时展示失效，不能停止正式变化或伪装拼接完整。
                const unavailable = { ...fragment, text: sameAttempt ? previous.text : '', unavailable: true };
                temporary.set(fragment.turn_id, unavailable);
                setFragments(current => ({ ...current, [fragment.turn_id]: unavailable }));
                console.warn('temporary_fragment_unavailable', { turn_id: fragment.turn_id, attempt_id: fragment.attempt_id });
                return;
              }
              const combined = { ...fragment, text: (sameAttempt ? previous.text : '') + fragment.text };
              temporary.set(fragment.turn_id, combined);
              setFragments(current => ({ ...current, [fragment.turn_id]: combined }));
            }
          });
        } catch (cause) {
          if (signal.aborted || generation !== viewGeneration.current) return;
          // 已失效 attempt 跨重连保持显式标记，不循环重放残片或隐藏已收到的临时正文。
          for (const [turnId, fragment] of temporary) if (!fragment.unavailable) temporary.delete(turnId);
          setFragments(Object.fromEntries(temporary));
          const message = cause instanceof Error ? cause.message : '实时连接失败。';
          if (cause instanceof SubscriptionError || (cause instanceof RequestError && cause.status >= 400 && cause.status < 500) || ++failures > 5) { setError(`${message} 实时接续已停止，请重新读取。`); return; }
          setError(`${message} 正在从最后成功应用位置接续，不会自动重发。`);
          await new Promise<void>(resolve => { wake = resolve; timer = setTimeout(resolve, Math.min(500 * 2 ** (failures - 1), 8000)); });
        }
      }
    }
    void connect();
    return () => { controller.abort(); clearTimeout(timer); wake?.(); if (refresh.current?.read === read) refresh.current = null; };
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
    function onPopState() { setSelected(initialSelection()); setInvestigationId(initialInvestigation()); setDirectInvestigation(false); setError(''); }
    window.addEventListener('popstate', onPopState);
    return () => window.removeEventListener('popstate', onPopState);
  }, []);

  /** 将选择写入地址栏，草稿按会话保留在当前页面内存中。 */
  function select(id: string) {
    const url = new URL(window.location.href);
    url.searchParams.set('conversation', id);
    url.searchParams.delete('investigation');
    window.history.pushState(null, '', url);
    setInvestigationId(null);
    setDirectInvestigation(false);
    independentSubmission.current = null;
    pinned.current = true;
    setSelected(id);
    setError('');
  }

  function openInvestigation(id: string) {
    const url = new URL(window.location.href);
    url.searchParams.delete('conversation');
    url.searchParams.set('investigation', id);
    window.history.pushState(null, '', url);
    setSelected(null);
    setDirectInvestigation(false);
    setInvestigationId(id);
    setError('');
  }

  function startIndependentInvestigation() {
    const url = new URL(window.location.href);
    url.searchParams.delete('conversation');
    url.searchParams.delete('investigation');
    window.history.pushState(null, '', url);
    setSelected(null);
    setInvestigationId(null);
    setInvestigation(null);
    setDirectInvestigation(true);
    setInvestigationQuestion('');
    independentSubmission.current = null;
    setError('');
  }

  /** 显式入口复用自然语言问题，不创建虚构会话消息。 */
  async function submitIndependentInvestigation(event: FormEvent) {
    event.preventDefault();
    const question = investigationQuestion;
    if (!question.trim() || busy || loading) return;
    setBusy(true);
    setError('');
    try {
      if (independentSubmission.current && independentSubmission.current.question !== question) {
        throw new Error('存在结果不明的调查提交。请重新输入原问题后沿用原提交身份；当前问题未发送。');
      }
      const submission = independentSubmission.current ?? { question, submission_id: crypto.randomUUID() };
      independentSubmission.current = submission;
      const result = await request<{ id: string; status: string }>('/api/investigations', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ question, submission_id: submission.submission_id }),
      });
      independentSubmission.current = null;
      setInvestigationQuestion('');
      openInvestigation(result.id);
    } catch (cause) {
      if (cause instanceof RequestError && [400, 403, 409, 413, 422].includes(cause.status)) independentSubmission.current = null;
      setError(cause instanceof Error ? cause.message : '调查提交失败，问题已保留。');
    } finally { setBusy(false); }
  }

  async function cancelInvestigation() {
    if (!investigationId || busy || !['queued', 'running'].includes(investigation?.status ?? '')) return;
    setBusy(true); setError('');
    try { await request(`/api/investigations/${encodeURIComponent(investigationId)}/cancel`, { method: 'POST' }); setReload(current => current + 1); }
    catch (cause) { setError(cause instanceof Error ? cause.message : '取消未确认，请重新读取。'); }
    finally { setBusy(false); }
  }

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
    const generation = viewGeneration.current;
    setBusy(true);
    setError('');
    try {
      const digest = await contentDigest(`${submitted}\\0${referenceIds.slice().sort().join(',')}`);
      const previous = pending.current[id];
      if (previous && previous.digest !== digest) {
        throw new Error('存在结果不明的提交。请重新输入原文确认，摘要匹配后才可沿用原提交身份；当前草稿未发送。');
      }
      const submission = previous ?? { digest, submission_id: crypto.randomUUID() };
      pending.current[id] = submission;
      // 存储失败则不发送，避免断网后失去可重传身份。
      sessionStorage.setItem(pendingKey, JSON.stringify(pending.current));
      await request(`/api/conversations/${encodeURIComponent(id)}/messages`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ content: submitted, submission_id: submission.submission_id, reference_ids: referenceIds }),
      });
      delete pending.current[id];
      sessionStorage.setItem(pendingKey, JSON.stringify(pending.current));
      setDrafts(current => current[id] === submitted ? { ...current, [id]: '' } : current);
      setReferenceIds([]);
      if (generation === viewGeneration.current && refresh.current?.id === id) await refresh.current.read();
    } catch (cause) {
      if (cause instanceof RequestError && [400, 409, 422].includes(cause.status)) {
        delete pending.current[id];
        sessionStorage.setItem(pendingKey, JSON.stringify(pending.current));
      }
      if (generation === viewGeneration.current && refresh.current?.id === id) setError(cause instanceof Error ? cause.message : '发送失败，草稿已保留。');
    } finally { setBusy(false); }
  }

  /** 主动操作共用本地互斥，真正资格及取消收敛由服务端决定。
   *
   * Args:
   *   action: 用户选择的重试或取消。
   *   turn: 主动重试的失败尝试；取消时不传。
   * Returns:
   *   操作与当前视图刷新完成的异步结果。
   */
  async function act(action: 'retry' | 'cancel', turn?: Turn) {
    if (!selected || busy || loading || (action === 'retry' && (active || !turn?.can_retry))) return;
    const id = selected;
    const generation = viewGeneration.current;
    setBusy(true);
    setError('');
    try {
      let body: string | undefined;
      if (turn) {
        retrySubmissions.current[turn.id] ??= crypto.randomUUID();
        body = JSON.stringify({ submission_id: retrySubmissions.current[turn.id] });
      }
      const suffix = action === 'cancel' ? 'cancel' : `turns/${encodeURIComponent(turn!.id)}/retry`;
      await request(`/api/conversations/${encodeURIComponent(id)}/${suffix}`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body,
      });
      if (turn) delete retrySubmissions.current[turn.id];
      if (generation === viewGeneration.current && refresh.current?.id === id) await refresh.current.read();
    } catch (cause) {
      if (generation === viewGeneration.current && refresh.current?.id === id) setError(cause instanceof Error ? cause.message : '操作未确认，请重新读取。');
    } finally { setBusy(false); }
  }

  return <div className="workspace">
    <aside className="sidebar" aria-label="会话导航">
      <a className="brand" href="/">FaultLens<span>故障调查工作区</span></a>
      <button className="new-session" disabled={busy} onClick={() => void create()}>新建会话</button>
      <button className="subtle" disabled={busy} onClick={startIndependentInvestigation}>新建独立调查</button>
      <nav aria-label="会话列表">
        {sessions.map((session, index) => <button key={session.id} aria-current={selected === session.id ? 'page' : undefined}
          onClick={() => select(session.id)} disabled={busy}>
          <span>会话 {sessions.length - index}</span><small>{session.id.slice(0, 8)}</small>
        </button>)}
      </nav>
      <details><summary>Prometheus 连接与能力</summary>
        <p>{prometheus === null ? '连接能力信息暂不可用，请重新读取。' : prometheus.configured ? '已配置 Prometheus；实际查询结果决定连接是否可用。' : '未配置 Prometheus，调查将说明观测能力缺口。'}</p>
        {prometheus?.configured && <><ul>{prometheus.tools.map(tool => <li key={tool}>{tool}</li>)}</ul>
          {prometheus.limits && <p>单次超时 {prometheus.limits.timeout_seconds} 秒；响应上限 {prometheus.limits.max_response_bytes} 字节；最多 {prometheus.limits.max_points} 个时间点。</p>}</>}
      </details>
      <details><summary>Loki 连接与能力</summary>
        <p>{loki === null ? 'Loki 能力信息暂不可用，请重新读取。' : loki.configured ? '已配置 Loki；实际查询结果决定连接是否可用。' : '未配置 Loki，调查将说明观测能力缺口。'}</p>
        {loki?.configured && <><ul>{loki.tools.map(tool => <li key={tool}>{tool}</li>)}</ul>
          {loki.bounds && <p>单次超时 {loki.bounds.timeout_seconds} 秒；响应上限 {loki.bounds.max_response_bytes} 字节；最多 {loki.bounds.max_entries} 条日志和 {loki.bounds.max_points} 个统计点。</p>}</>}
      </details>
      <details><summary>Tempo 连接与能力</summary>
        <p>{tempo === null ? 'Tempo 能力信息暂不可用，请重新读取。' : tempo.configured ? '已配置 Tempo；实际查询结果决定连接是否可用。' : '未配置 Tempo，调查将说明观测能力缺口。'}</p>
        {tempo?.configured && <><ul>{tempo.tools.map(tool => <li key={tool}>{tool}</li>)}</ul>
          {tempo.bounds && <p>单次超时 {tempo.bounds.timeout_seconds} 秒；响应上限 {tempo.bounds.max_response_bytes} 字节；最多 {tempo.bounds.max_traces} 条调用链。</p>}</>}
      </details>
      <p className="sidebar-note">共享运维工作区<br />普通会话 · 首期切片</p>
    </aside>
    <main>
      <header><div><span className="eyebrow">{investigationId ? 'INVESTIGATION' : 'CONVERSATION'}</span><h1>{investigationId ? '调查详情' : directInvestigation ? '新建独立调查' : selected ? '普通会话' : '开始一次交流'}</h1></div>
        {investigationId && investigation?.conversation_id && <button className="subtle" onClick={() => select(investigation.conversation_id!)}>返回发起会话</button>}
        {investigationId && investigation && ['queued', 'running', 'recovering'].includes(investigation.status) && <button className="subtle" disabled={busy} onClick={() => void cancelInvestigation()}>取消调查</button>}
        <button className="subtle" disabled={busy} onClick={() => { setError(''); setReload(current => current + 1); }}>重新读取</button>
      </header>
      {error && <div className="error" role="alert">{error}</div>}
      {selected && pending.current[selected] && <p role="status">存在结果不明的提交，浏览器未保存原文。请重新输入原文确认，摘要匹配后才会沿用原提交身份；不会自动补发。</p>}
      <div className="messages" ref={scroller} onScroll={() => {
        const element = scroller.current;
        if (element) {
          pinned.current = element.scrollHeight - element.scrollTop - element.clientHeight < 60;
          if (pinned.current) setNewMessages(false);
        }
      }} aria-label="消息历史" aria-busy={loading}>
        {!investigationId && !selected && <section className="welcome"><h2>从一个问题开始</h2><p>新建会话后直接描述问题。助手可回答、澄清或发起调查。</p></section>}
        {investigationId && !investigation && <p className="status" role="status">正在读取调查详情…</p>}
        {investigationId && investigation && <article className="investigation-report" data-testid="investigation-report">
          <p className="status">调查状态：{investigation.status === 'recovering' ? '正在可靠恢复' : investigation.status}</p>
          {investigation.related_investigations?.map(parent => <p key={parent.referenced_investigation_id}>关联的历史调查报告：<button type="button" onClick={() => openInvestigation(parent.referenced_investigation_id)}>{parent.referenced_investigation_id}</button></p>)}
          {investigation.tool_calls.length > 0 && <details open><summary>工具调用与证据链（{investigation.tool_calls.length}）</summary><ul>{investigation.tool_calls.map(call => <li key={call.id}><strong>{call.tool_name}</strong> · {call.status} · {call.result.evidence_ids instanceof Array ? `证据 ${call.result.evidence_ids.map(String).join(', ')}` : '无证据引用'}</li>)}</ul></details>}
          {investigation.evidence.length > 0 && <details><summary>已保存证据快照（{investigation.evidence.length}）</summary><ul>{investigation.evidence.map(item => <li key={item.id}><a href={`/api/investigations/${encodeURIComponent(investigation.id)}/evidence/${encodeURIComponent(item.id)}`} target="_blank" rel="noreferrer">{item.id}</a> · {item.source} · {item.target} · {item.completeness}</li>)}</ul></details>}
          {investigation.status === 'failed' && <p className="turn-error" role="alert">调查失败：{investigation.failure_message ?? '未能交付有效报告。'}<small>{investigation.failure_code}</small></p>}
          {!investigation.report && investigation.status !== 'failed' && <p role="status">调查尚未交付正式报告。</p>}
          {investigation.report && <>
            <h2>{investigation.report.conclusion}</h2><p>范围：{investigation.report.coverage}</p>
            <p>确定程度：{investigation.report.certainty === 'conclusive' ? '有依据' : '证据不足'}</p>
            <h3>依据</h3><ul>{investigation.report.evidence.map((item, index) => <li key={index}>{investigation.evidence.some(evidence => evidence.id === item) ? <a href={`/api/investigations/${encodeURIComponent(investigation.id)}/evidence/${encodeURIComponent(item)}`} target="_blank" rel="noreferrer">证据快照 {item}</a> : item}</li>)}</ul>
            <h3>其他解释</h3><ul>{investigation.report.alternatives.map((item, index) => <li key={index}>{item}</li>)}</ul>
            <h3>信息缺口</h3><ul>{investigation.report.gaps.map((item, index) => <li key={index}>{item}</li>)}</ul>
            <h3>建议</h3><ul>{investigation.report.recommendations.map((item, index) => <li key={index}>{item}</li>)}</ul>
            <h3>风险</h3><ul>{investigation.report.risks.map((item, index) => <li key={index}>{item}</li>)}</ul>
            <p>恢复状态：{investigation.report.recovery_status}</p>
            {investigation.report.recovery_judgment && <section aria-label="恢复判据与验证"><h3>恢复验证</h3><p>判据来源：{investigation.report.recovery_judgment.criterion_source}</p><p>适用范围：{investigation.report.recovery_judgment.scope}</p><p>判定：{{ met: '满足', not_met: '未满足', insufficient: '证据不足' }[investigation.report.recovery_judgment.status]}</p><p>验证证据引用：{investigation.report.recovery_judgment.evidence.join('、') || '未取得足够证据'}</p></section>}
          </>}
        </article>}
        {selected && !loading && conversation?.messages.length === 0 && <section className="welcome"><h2>有什么可以帮助你？</h2><p>会话内容会发送至部署者批准的模型。请勿输入凭证或未经批准的敏感信息。</p></section>}
        {loading && <p className="status" role="status">正在读取会话…</p>}
        {conversation?.messages.map(message => <article className={`message ${message.role}`} key={message.id}>
          <span className="speaker">{message.role === 'user' ? '你' : 'FaultLens'}</span>
          <div className="message-content" data-testid={message.role === 'assistant' ? 'assistant-message' : undefined}>{message.content}</div>
          {message.references && message.references.length > 0 && <section aria-label="引用的历史调查报告"><strong>引用的历史报告（只读快照；未读取底层证据）</strong><ul>{message.references.map(reference => <li key={reference.investigation_id}><details><summary>调查 {reference.investigation_id.slice(0, 8)} · {reference.status} · 报告 {reference.report_id.slice(0, 8)}</summary><h3>{reference.report.conclusion}</h3><p>范围：{reference.report.coverage}</p><p>确定程度：{reference.report.certainty}</p><p>依据引用：{reference.report.evidence.join('、') || '无'}</p><p>其他解释：{reference.report.alternatives.join('；')}</p><p>信息缺口：{reference.report.gaps.join('；')}</p><p>建议：{reference.report.recommendations.join('；')}</p><p>风险：{reference.report.risks.join('；')}</p><p>恢复状态：{reference.report.recovery_status}</p>{reference.report.recovery_judgment && <p>恢复验证：{reference.report.recovery_judgment.status === 'met' ? '满足' : reference.report.recovery_judgment.status === 'not_met' ? '未满足' : '证据不足'} · 判据来源：{reference.report.recovery_judgment.criterion_source} · 范围：{reference.report.recovery_judgment.scope}</p>}</details></li>)}</ul></section>}
          {conversation.turns.filter(turn => turn.user_message_id === message.id).map(turn => <div key={turn.id}>
            <small>处理尝试 {turn.attempt_number}</small>
            {turn.status === 'cancelling' && <p className="status" role="status">正在取消，等待后台停止…</p>}
            {turn.status === 'cancelled' && <p className="status" role="status">已取消，未交付回答</p>}
            {turn.can_retry && <button type="button" disabled={busy || active || loading} onClick={() => void act('retry', turn)}>重试原消息</button>}
            {turn.status === 'handed_off' && turn.investigation_id && <p className="status">调查已可靠交接。<button type="button" onClick={() => openInvestigation(turn.investigation_id!)}>查看调查报告</button></p>}
            {turn.status === 'queued' && <p className="status" role="status">已接收，等待后台处理</p>}
            {turn.status === 'running' && <p className="status" role="status">正在生成完整回答…</p>}
            {turn.status === 'running' && fragments[turn.id]?.attempt_id === turn.attempt_id && <div className="temporary-progress" role="status" aria-label="临时进展">
              <small>临时进展 · 尚未正式保存</small>
              {fragments[turn.id].unavailable && <p>临时片段已失效，无法恢复完整临时展示；等待正式回答自动到达。</p>}
              <div>{fragments[turn.id].text || (fragments[turn.id].unavailable ? '' : '后台正在生成，完整验证后交付')}</div>
            </div>}
            {turn.status === 'failed' && <p className="turn-error" role="alert">处理失败：{turn.error_message ?? '无法交付完整回答。'}<small>{turn.error_code}</small></p>}
          </div>)}
        </article>)}
      </div>
      {newMessages && <button className="subtle" onClick={() => {
        pinned.current = true; setNewMessages(false);
        if (scroller.current) scroller.current.scrollTop = scroller.current.scrollHeight;
      }}>有新消息，回到底部</button>}
      {!investigationId && directInvestigation && <form onSubmit={event => void submitIndependentInvestigation(event)} className="composer">
        <label htmlFor="investigation-question">调查问题</label>
        <textarea id="investigation-question" ref={input} value={investigationQuestion} disabled={busy} rows={3}
          placeholder="用自然语言描述需要调查的问题；没有现场观测时报告会明确说明限制"
          onChange={event => setInvestigationQuestion(event.target.value)} />
        <div className="composer-actions"><span>独立调查不会创建虚构会话消息；调查由后台执行并保存正式报告</span>
          <button type="submit" disabled={!investigationQuestion.trim() || busy || loading}>发起调查</button>
        </div>
      </form>}
      {!investigationId && !directInvestigation && <form onSubmit={event => void send(event)} className="composer">
        <label htmlFor="message">消息</label>
        {referenceCandidates.length > 0 && <label htmlFor="investigation-references">引用已完成调查报告（可多选，不会重跑或读取底层材料）</label>}
        {referenceCandidates.length > 0 && <select id="investigation-references" multiple value={referenceIds} disabled={busy || active || loading} onChange={event => setReferenceIds(Array.from(event.currentTarget.selectedOptions, option => option.value))}>{referenceCandidates.map(candidate => <option key={candidate.id} value={candidate.id}>{candidate.status} · {candidate.report_id.slice(0, 8)} · {candidate.report.conclusion}</option>)}</select>}
        <textarea id="message" ref={input} value={draft} disabled={!selected || busy} rows={3}
          placeholder={selected ? '描述你的问题，请勿输入密钥或凭证' : '请先新建或选择会话'}
          onChange={event => { if (selected) setDrafts(current => ({ ...current, [selected]: event.target.value })); }} />
        <div className="composer-actions"><span>{active ? '当前消息仍在处理中' : '完整回答保存后可刷新读取；本页不会自动重发'}</span>
          {active && <button type="button" disabled={busy || conversation?.turns.some(turn => turn.status === 'cancelling')} onClick={() => void act('cancel')}>取消处理</button>}
          <button type="submit" disabled={!selected || !draft.trim() || active || busy || loading}>发送</button>
        </div>
      </form>}
    </main>
  </div>;
}
