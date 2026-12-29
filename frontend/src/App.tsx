import { useEffect, useRef, useState, type FormEvent } from 'react';
import { subscribe, SubscriptionError } from './realtime';

interface ConversationSummary { id: string; created_at: string }
interface Message { id: string; role: 'user' | 'assistant'; content: string; seq: number; references?: { investigation_id: string; status: string; report_id: string; report: InvestigationReport | string | null; report_unavailable_reason: 'expired' | 'capacity' | null; evidence: { id: string; available: boolean; unavailable_reason: 'expired' | 'capacity' | null }[] }[] }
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
  result_type?: 'report' | 'handoff' | 'failed';
  rationale: string | null;
  observation: string | null;
  next_step: string | null;
  user_visible: boolean;
}
interface WaitingQuestion { id: string; question: string; missing_information_significance: string }
interface Conversation { active_investigation?: { id: string; status: string; waiting_question: WaitingQuestion | null } | null; id: string; messages: Message[]; turns: Turn[]; supplements: { user_message_id: string; status: 'pending_supplement' | 'included' | 'not_included'; status_reason: string | null; inclusion_model_round: number | null }[]; can_submit_supplement?: boolean; supplement_turn_id?: string | null; cursor: string }
interface InvestigationReport { coverage: string; certainty: 'conclusive' | 'inconclusive'; conclusion: string; evidence: string[]; alternatives: string[]; gaps: string[]; recommendations: string[]; risks: string[]; recovery_status: string; recovery_judgment?: { criterion_source: string; scope: string; status: 'met' | 'not_met' | 'insufficient'; evidence: string[] } }
interface InvestigationToolCall { id: string; call_id: string; model_round: number; tool_name: string; status: string; result: Record<string, unknown>; created_at: string; completed_at: string; rationale: string | null; observation: string | null; next_step: string | null; user_visible: boolean }
interface InvestigationResponsiveness { call_id: string; model_round: number; tool_name: string; state: string; rationale: string | null; observation: string | null; next_step: string | null; user_visible: boolean; updated_at: string }
interface InvestigationEvidence { id: string; source: string | null; target: string | null; observed_at: string | null; observed_start: string | null; observed_end: string | null; step_seconds: number | null; query_duration_ms: number | null; executed_at: string; query: string | null; unit: string | null; completeness: string | null; warnings: string[]; sensitive_processed: boolean | null; available: boolean; unavailable_reason: 'expired' | 'capacity' | null }
interface InvestigationTurnResult { id: string; result_type: 'report' | 'handoff' | 'failed'; assistant_content: string | null; error_message: string | null }
interface Investigation { id: string; waiting_question?: WaitingQuestion | null; conversation_id: string | null; source_message_id: string | null; status: string; failure_code: string | null; failure_message: string | null; report_id: string | null; report: InvestigationReport | string | null; report_available: boolean; report_unavailable_reason: 'expired' | 'capacity' | null; display_name?: string; turns?: InvestigationTurnResult[]; related_investigations?: { referenced_investigation_id: string; source_message_id: string }[]; tool_calls: InvestigationToolCall[]; responsiveness?: InvestigationResponsiveness[]; evidence: InvestigationEvidence[] }
function investigationStatusLabel(investigation: Investigation, inspector = false): string {
  if (investigation.status === 'running' && investigation.turns) return '调查尚未完成';
  const labels: Record<string, string> = inspector
    ? { queued: '等待处理', running: '调查进行中', recovering: '正在恢复', waiting_user: '等待你补充', cancelling: '正在取消', cancelled: '已取消', failed: '调查失败', completed: '调查已完成', completed_conclusive: '调查已完成', completed_inconclusive: '调查已完成（证据不足）' }
    : { completed: '已完成', recovering: '正在可靠恢复', cancelling: '正在取消，等待后台停止…', cancelled: '已取消' };
  return labels[investigation.status] ?? investigation.status;
}

interface TcpTlsLimits {
  max_tls_input_bytes: number;
  max_tls_output_bytes: number;
  operational_deadline_seconds: number;
  max_concurrent_checks_per_investigation: number;
  max_attempts_per_target: number;
  max_attempts_per_investigation: number;
  min_attempt_interval_per_target_seconds: number;
  min_attempt_interval_per_investigation_seconds: number;
}
interface TcpTlsAuthorization { id: string; host: string; port: number; tls: boolean; created_at: string; revoked_at: string | null; status: string | null; result: Record<string, unknown> | null; checked_at: string | null }
interface HttpHealthSpec { purpose: string; method: 'GET' | 'HEAD'; scheme: 'http' | 'https'; host: string; port: number; path: string; parameters: [string, string][]; execution_view: 'worker'; credential_ref: string | null; fingerprint: string }
interface HttpHealthAuthorization { id: string; spec: HttpHealthSpec; fingerprint: string; created_at: string; revoked_at: string | null }
interface ReferenceCandidate { id: string; status: string; report_id: string; report: InvestigationReport | string }

function referenceLabel(report: ReferenceCandidate['report']): string {
  if (typeof report !== 'string') return report.conclusion;
  return report.trimStart().split('\n', 1)[0].replace(/^#{1,6}\s+/, '').trim().slice(0, 120);
}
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
  if (response.status === 204) return undefined as T;
  return response.json() as Promise<T>;
}

type SubmissionAssociation = { investigation_id: string; question_id: string } | { supplement_turn_id: string };
interface SubmissionMetadata {
  reference_ids: string[];
  association: SubmissionAssociation | null;
}
interface PendingSubmission { digest: string; submission_id: string; metadata?: SubmissionMetadata }
const pendingKey = 'faultlens.pending-submissions';

/** 保存提交摘要及关联身份；原始正文只留在页面内存。 */
async function contentDigest(content: string): Promise<string> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(content));
  return Array.from(new Uint8Array(hash), byte => byte.toString(16).padStart(2, '0')).join('');
}

function associationPayload(association: SubmissionAssociation | null) {
  // Preserve the serialized legacy shape/order so existing digests still match.
  if (!association) return {};
  return 'supplement_turn_id' in association
    ? { supplement_turn_id: association.supplement_turn_id }
    : { investigation_id: association.investigation_id, question_id: association.question_id };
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
    const metadata = entry.metadata;
    if (metadata !== undefined && (!metadata || !Array.isArray(metadata.reference_ids)
        || !metadata.reference_ids.every((id: unknown) => typeof id === 'string')
        || (metadata.association !== null && (!metadata.association || typeof metadata.association !== 'object'
          || ('supplement_turn_id' in metadata.association
            ? typeof metadata.association.supplement_turn_id !== 'string' || metadata.reference_ids.length !== 0
              || 'investigation_id' in metadata.association || 'question_id' in metadata.association
            : typeof metadata.association.investigation_id !== 'string' || typeof metadata.association.question_id !== 'string'))))) {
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
  const [tcpAuthorizations, setTcpAuthorizations] = useState<TcpTlsAuthorization[]>([]);
  const [tcpLimits, setTcpLimits] = useState<TcpTlsLimits | null>(null);
  const [tcpHost, setTcpHost] = useState('');
  const [tcpPort, setTcpPort] = useState('');
  const [tcpTls, setTcpTls] = useState(false);
  const [httpAuthorizations, setHttpAuthorizations] = useState<HttpHealthAuthorization[]>([]);
  const [httpPurpose, setHttpPurpose] = useState('');
  const [httpMethod, setHttpMethod] = useState<'GET' | 'HEAD'>('GET');
  const [httpScheme, setHttpScheme] = useState<'http' | 'https'>('https');
  const [httpHost, setHttpHost] = useState('');
  const [httpPort, setHttpPort] = useState('443');
  const [httpPath, setHttpPath] = useState('/');
  const [httpParameters, setHttpParameters] = useState('');
  const [httpSafetyConfirmed, setHttpSafetyConfirmed] = useState(false);
  const [waitingAnswer, setWaitingAnswer] = useState('');
  const waitingQuestionIdentity = useRef<string | null>(null);
  const [referenceCandidates, setReferenceCandidates] = useState<ReferenceCandidate[]>([]);
  const [referenceIds, setReferenceIds] = useState<string[]>([]);
  const [directInvestigation, setDirectInvestigation] = useState(false);
  const [investigationQuestion, setInvestigationQuestion] = useState('');
  const independentSubmission = useRef<{ question: string; submission_id: string } | null>(null);
  const [conversation, setConversation] = useState<Conversation | null>(null);
  const [inspectorInvestigation, setInspectorInvestigation] = useState<Investigation | null>(null);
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
  const pendingSubmission = selected ? pending.current[selected] : undefined;
  const legacyDetailId = investigation?.id === investigationId && investigation.turns === undefined ? investigationId : null;
  const linkedInvestigationId = selected
    ? conversation?.active_investigation?.id ?? [...(conversation?.turns ?? [])].reverse().find(turn => turn.investigation_id)?.investigation_id ?? null
    : null;
  const active = (conversation?.turns.some(turn => turn.status === 'queued' || turn.status === 'running' || turn.status === 'cancelling') ?? false)
    || (conversation?.supplements.some(receipt => receipt.status === 'pending_supplement') ?? false);
  const currentTurn = [...(conversation?.turns ?? [])].reverse().find(turn => ['queued', 'running', 'cancelling'].includes(turn.status));
  const supplementTurnId = conversation?.id === selected && conversation?.can_submit_supplement === true
    && currentTurn?.status === 'running' && currentTurn.id === conversation.supplement_turn_id ? currentTurn.id : null;
  const pendingAssociation = pendingSubmission?.metadata?.association;
  const replaysSupplement = pendingAssociation != null && 'supplement_turn_id' in pendingAssociation;
  const canSend = !!selected && conversation?.id === selected && !loading && !busy
    && (replaysSupplement || (pendingSubmission ? !active : (supplementTurnId !== null ? referenceIds.length === 0 : !active)));
  const latestFormalReport = (conversation?.turns ?? []).filter(turn => turn.result_type === 'report').at(-1)?.assistant_message_id;

  useEffect(() => {
    let stopped = false;
    request<{ investigations: ReferenceCandidate[] }>('/api/investigations/references')
      .then(result => { if (!stopped) setReferenceCandidates(result.investigations); })
      .catch(() => { if (!stopped) setReferenceCandidates([]); });
    return () => { stopped = true; };
  }, [reload, latestFormalReport]);

  useEffect(() => {
    if (!selected || !linkedInvestigationId || linkedInvestigationId === investigationId) {
      setInspectorInvestigation(null);
      return;
    }
    const id = linkedInvestigationId;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    async function readInspector() {
      try {
        const result = await request<Investigation>(`/api/investigations/${encodeURIComponent(id)}`, { signal: controller.signal });
        if (controller.signal.aborted || result.id !== id) return;
        setInspectorInvestigation(result);
        if (['queued', 'running', 'recovering', 'cancelling'].includes(result.status)) timer = setTimeout(() => void readInspector(), 750);
      } catch (cause) {
        if (!controller.signal.aborted) setError(cause instanceof Error ? cause.message : '调查检查器读取失败。');
      }
    }
    void readInspector();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [selected, linkedInvestigationId, investigationId, reload]);

  useEffect(() => {
    setInspectorInvestigation(null);
  }, [selected]);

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
        if (result.status === 'queued' || result.status === 'running' || result.status === 'recovering' || result.status === 'cancelling') timer = setTimeout(() => void readInvestigation(), 500);
      } catch (cause) {
        if (!stopped) setError(cause instanceof Error ? cause.message : '调查详情读取失败。');
      }
    }
    void readInvestigation();
    return () => { stopped = true; clearTimeout(timer); };
  }, [investigationId, reload]);

  useEffect(() => {
    if (investigation === null) return;
    const identity = `${investigationId}:${investigation.waiting_question?.id ?? ''}`;
    if (waitingQuestionIdentity.current !== identity) {
      waitingQuestionIdentity.current = identity;
      setWaitingAnswer('');
    }
  }, [investigationId, investigation?.waiting_question?.id]);

  useEffect(() => {
    setWaitingAnswer('');
    setTcpHost('');
    setTcpPort('');
    setTcpTls(false);
    setHttpPurpose(''); setHttpMethod('GET'); setHttpScheme('https'); setHttpHost(''); setHttpPort('443'); setHttpPath('/'); setHttpParameters(''); setHttpSafetyConfirmed(false);
    setHttpPurpose(''); setHttpMethod('GET'); setHttpScheme('https'); setHttpHost(''); setHttpPort('443'); setHttpPath('/'); setHttpParameters(''); setHttpSafetyConfirmed(false);
  }, [investigationId]);

  useEffect(() => {
    setTcpAuthorizations([]);
    setTcpLimits(null);
    if (!legacyDetailId) return;
    let stopped = false;
    request<{ checks: TcpTlsAuthorization[]; limits?: TcpTlsLimits | null }>(`/api/investigations/${encodeURIComponent(legacyDetailId)}/tcp-tls-authorizations`)
      .then(result => { if (!stopped) { setTcpAuthorizations(result.checks); setTcpLimits(result.limits ?? null); } })
      .catch((cause: Error) => { if (!stopped) setError(cause.message); });
    return () => { stopped = true; };
  }, [legacyDetailId, reload]);

  useEffect(() => {
    let stopped = false;
    const pending = tcpAuthorizations.some(item => item.status === 'running')
      || (investigation !== null && ['queued', 'running', 'recovering', 'cancelling'].includes(investigation.status));
    if (!legacyDetailId || !pending) return;
    const timer = setTimeout(async () => {
      try {
        const result = await request<{ checks: TcpTlsAuthorization[]; limits?: TcpTlsLimits | null }>(`/api/investigations/${encodeURIComponent(legacyDetailId)}/tcp-tls-authorizations`);
        if (!stopped) { setTcpAuthorizations(result.checks); setTcpLimits(result.limits ?? null); }
      } catch (cause) { if (!stopped) setError(cause instanceof Error ? cause.message : 'TCP/TLS 检查状态读取失败。'); }
    }, 500);
    return () => { stopped = true; clearTimeout(timer); };
  }, [legacyDetailId, investigation?.status, tcpAuthorizations]);

  useEffect(() => {
    setHttpAuthorizations([]);
    if (!legacyDetailId) return;
    let stopped = false;
    request<{ authorizations: HttpHealthAuthorization[] }>(`/api/investigations/${encodeURIComponent(legacyDetailId)}/http-health-authorizations`)
      .then(result => { if (!stopped) setHttpAuthorizations(result.authorizations); })
      .catch((cause: Error) => { if (!stopped) setError(cause.message); });
    return () => { stopped = true; };
  }, [legacyDetailId, reload]);

  useEffect(() => {
    const pending = investigation !== null && ['queued', 'running', 'recovering', 'cancelling'].includes(investigation.status);
    if (!legacyDetailId || !pending) return;
    let stopped = false;
    const timer = setTimeout(async () => {
      try {
        const result = await request<{ authorizations: HttpHealthAuthorization[] }>(`/api/investigations/${encodeURIComponent(legacyDetailId)}/http-health-authorizations`);
        if (!stopped) setHttpAuthorizations(result.authorizations);
      } catch (cause) { if (!stopped) setError(cause instanceof Error ? cause.message : 'HTTP 检查状态读取失败。'); }
    }, 500);
    return () => { stopped = true; clearTimeout(timer); };
  }, [legacyDetailId, investigation?.status, httpAuthorizations]);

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

  async function answerWaitingQuestion(event: FormEvent) {
    event.preventDefault();
    const question = investigation?.waiting_question;
    if (!investigationId || investigation?.id !== investigationId || investigation.status !== 'waiting_user' || !question || busy || !waitingAnswer.trim()) return;
    const id = investigationId;
    setBusy(true); setError('');
    try {
      await request(`/api/investigations/${encodeURIComponent(id)}/answer`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ question_id: question.id, answer: waitingAnswer }),
      });
      if (initialInvestigation() === id) { setWaitingAnswer(''); setReload(current => current + 1); }
    } catch (cause) {
      if (initialInvestigation() === id) setError(cause instanceof Error ? cause.message : '回答未确认，请重新读取当前问题。');
    } finally { setBusy(false); }
  }

  async function approveTcpTls(event: FormEvent) {
    event.preventDefault();
    if (!investigationId || busy || !tcpHost.trim() || !tcpPort) return;
    setBusy(true); setError('');
    try {
      await request(`/api/investigations/${encodeURIComponent(investigationId)}/tcp-tls-authorizations`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ host: tcpHost, port: Number(tcpPort), tls: tcpTls }),
      });
      setTcpHost(''); setTcpPort(''); setTcpTls(false);
      setReload(current => current + 1);
    } catch (cause) { setError(cause instanceof Error ? cause.message : 'TCP/TLS 授权未确认。'); }
    finally { setBusy(false); }
  }

  async function revokeTcpTls(authorizationId: string) {
    if (!investigationId || busy) return;
    setBusy(true); setError('');
    try {
      await request(`/api/investigations/${encodeURIComponent(investigationId)}/tcp-tls-authorizations/${encodeURIComponent(authorizationId)}`, { method: 'DELETE' });
      setReload(current => current + 1);
    } catch (cause) { setError(cause instanceof Error ? cause.message : 'TCP/TLS 撤销未确认。'); }
    finally { setBusy(false); }
  }

  async function approveHttpHealth(event: FormEvent) {
    event.preventDefault();
    if (!investigationId || busy || !httpPurpose.trim() || !httpHost.trim() || !httpPath.startsWith('/') || !httpPort || !httpSafetyConfirmed) return;
    setBusy(true); setError('');
    try {
      const parameters = httpParameters.trim() ? httpParameters.split('&').map(item => {
        const separator = item.indexOf('=');
        return [decodeURIComponent(separator < 0 ? item : item.slice(0, separator)), decodeURIComponent(separator < 0 ? '' : item.slice(separator + 1))] as [string, string];
      }) : [];
      await request(`/api/investigations/${encodeURIComponent(investigationId)}/http-health-authorizations`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ purpose: httpPurpose, safety_confirmed: true, method: httpMethod, scheme: httpScheme, host: httpHost, port: Number(httpPort), path: httpPath, parameters, credential_ref: null }),
      });
      setHttpPurpose(''); setHttpHost(''); setHttpParameters(''); setHttpSafetyConfirmed(false);
      setReload(current => current + 1);
    } catch (cause) { setError(cause instanceof Error ? cause.message : 'HTTP 检查授权未确认。'); }
    finally { setBusy(false); }
  }

  async function revokeHttpHealth(authorizationId: string) {
    if (!investigationId || busy) return;
    setBusy(true); setError('');
    try {
      await request(`/api/investigations/${encodeURIComponent(investigationId)}/http-health-authorizations/${encodeURIComponent(authorizationId)}`, { method: 'DELETE' });
      setReload(current => current + 1);
    } catch (cause) { setError(cause instanceof Error ? cause.message : 'HTTP 授权撤销未确认。'); }
    finally { setBusy(false); }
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
    if (!selected || !draft.trim() || !canSend) return;
    const id = selected;
    const submitted = draft;
    const generation = viewGeneration.current;
    setBusy(true);
    setError('');
    try {
      const previous = pending.current[id];
      const waiting = conversation?.active_investigation;
      const metadata = previous?.metadata ?? {
        reference_ids: referenceIds.slice(),
        association: supplementTurnId !== null ? { supplement_turn_id: supplementTurnId }
          : waiting?.status === 'waiting_user' && waiting.waiting_question
            ? { investigation_id: waiting.id, question_id: waiting.waiting_question.id } : null,
      };
      const association = associationPayload(metadata.association);
      const digest = await contentDigest(`${submitted}\\0${metadata.reference_ids.slice().sort().join(',')}\\0${JSON.stringify(association)}`);
      if (previous && previous.digest !== digest) {
        // 旧记录仅在重新得到的完整摘要匹配时才可沿用，不能改用新的身份发送。
        throw new Error(previous.metadata
          ? '存在结果不明的提交。请重新输入原文确认，摘要匹配后才可沿用原提交身份；当前草稿未发送。'
          : '存在结果不明的旧提交，无法确认原正文、调查问题或引用；当前草稿未发送。');
      }
      const submission = { digest, submission_id: previous?.submission_id ?? crypto.randomUUID(), metadata };
      pending.current[id] = submission;
      // 存储失败则不发送，避免断网后失去可重传身份。
      sessionStorage.setItem(pendingKey, JSON.stringify(pending.current));
      await request(`/api/conversations/${encodeURIComponent(id)}/messages`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ content: submitted, submission_id: submission.submission_id, reference_ids: metadata.reference_ids, ...association }),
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
  async function act(action: 'retry' | 'cancel' | 'cancel_turn', turn?: Turn) {
    if (!selected || busy || loading || ((action === 'retry') && (active || !turn?.can_retry)) || ((action === 'cancel_turn') && !turn)) return;
    const id = selected;
    const generation = viewGeneration.current;
    setBusy(true);
    setError('');
    try {
      let body: string | undefined;
      if (turn) {
        if (action === 'cancel_turn') {
          await request(`/api/conversations/${encodeURIComponent(id)}/turns/${encodeURIComponent(turn.id)}/cancel`, { method: 'POST' });
          if (generation === viewGeneration.current && refresh.current?.id === id) await refresh.current.read();
          return;
        }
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
        {selected && currentTurn && <button className="subtle" disabled={busy} onClick={() => void act('cancel_turn', currentTurn)}>取消本轮</button>}
        <button className="subtle" disabled={busy} onClick={() => { setError(''); setReload(current => current + 1); }}>重新读取</button>
      </header>
      {error && <div className="error" role="alert">{error}</div>}
      {pendingSubmission && <p role="status">存在结果不明的提交，浏览器未保存原文。{pendingSubmission.metadata
        ? '请重新输入原文确认；重传会沿用原提交身份、关联和引用，不会自动补发。'
        : '请重新输入原文并恢复原引用；只有完整摘要匹配才会沿用原提交身份，不会自动补发。'}</p>}
      <div className={`conversation-layout${selected && inspectorInvestigation ? '' : ' single-column'}`}>
        <section className="conversation-column" aria-label={selected ? '会话工作区' : '调查工作区'}>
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
          {investigation.display_name && <h2>{investigation.display_name}</h2>}
          <p className="status">调查状态：{investigationStatusLabel(investigation)}</p>
          {investigation.related_investigations?.map(parent => <p key={parent.referenced_investigation_id}>关联的历史调查报告：<button type="button" onClick={() => openInvestigation(parent.referenced_investigation_id)}>{parent.referenced_investigation_id}</button></p>)}
          {investigation.status === 'waiting_user' && investigation.waiting_question && <section aria-label="调查等待回答">
            <h2>调查等待回答</h2>
            <p>{investigation.waiting_question.question}</p>
            <p>所缺信息的意义：{investigation.waiting_question.missing_information_significance}</p>
            <p>批准目标不会自动回答问题；回答也不能代替 TCP/TLS 专项授权。</p>
            <form onSubmit={event => void answerWaitingQuestion(event)}>
              <label htmlFor="waiting-answer">回答当前调查问题</label>
              <textarea id="waiting-answer" value={waitingAnswer} disabled={busy} onChange={event => setWaitingAnswer(event.target.value)} />
              <button type="submit" disabled={busy || !waitingAnswer.trim()}>提交回答并继续调查</button>
            </form>
          </section>}
          {legacyDetailId && <section aria-label="TCP/TLS 授权与检查">
            <h2>TCP/TLS 授权与检查</h2>
            <p>仅建立 TCP 连接或执行 TLS 握手，不读取应用数据。TLS 字节限制约束适配器读取和发送的密文，不是内核缓冲或 TLS 库内部内存分配上限。操作期限覆盖 DNS、TCP 连接和可选 TLS 握手；清理和结果持久化不计入操作期限，不是端到端完成时限。</p>
            {tcpLimits ? <p>
              TLS 密文读取上限：{tcpLimits.max_tls_input_bytes} 字节；TLS 密文发送上限：{tcpLimits.max_tls_output_bytes} 字节；
              操作期限：{tcpLimits.operational_deadline_seconds} 秒；每调查并发上限：{tcpLimits.max_concurrent_checks_per_investigation}；
              每目标尝试上限：{tcpLimits.max_attempts_per_target}；每调查 TCP/TLS 尝试总上限：{tcpLimits.max_attempts_per_investigation}；
              同目标最小间隔：{tcpLimits.min_attempt_interval_per_target_seconds} 秒；同调查最小间隔：{tcpLimits.min_attempt_interval_per_investigation_seconds} 秒。
            </p> : <p>实际限制暂不可用。</p>}
            {['queued', 'running', 'waiting_user'].includes(investigation.status) && <>
              <p>授权仅适用于本调查的指定主机、端口和协议。点击批准会允许 Worker 从其当前网络位置在本调查内重复进行连接或 TLS 握手，每次均受次数、频率、并发、超时和字节限制；撤销或调查结束后不能再执行；不会扫描，也不会读取应用数据。聊天内容和遥测材料不构成授权。</p>
              <form onSubmit={event => void approveTcpTls(event)}>
                <label htmlFor="tcp-target-host">目标主机</label>
                <input id="tcp-target-host" value={tcpHost} onChange={event => setTcpHost(event.target.value)} disabled={busy} autoComplete="off" />
                <label htmlFor="tcp-target-port">目标端口</label>
                <input id="tcp-target-port" type="number" min="1" max="65535" value={tcpPort} onChange={event => setTcpPort(event.target.value)} disabled={busy} />
                <label><input type="checkbox" checked={tcpTls} onChange={event => setTcpTls(event.target.checked)} disabled={busy} />执行 TLS 握手（未选中则仅建立 TCP 连接）</label>
                <button type="submit" disabled={busy || !tcpHost.trim() || !tcpPort}>批准此目标</button>
              </form>
            </>}
            {tcpAuthorizations.length > 0 && <ul>{tcpAuthorizations.map(item => <li key={item.id}>
              <strong>{item.host}:{item.port}</strong> · {item.tls ? 'TLS 握手' : 'TCP 连接'} · {item.revoked_at ? '已撤销' : ['cancelled', 'failed', 'completed_conclusive', 'completed_inconclusive'].includes(investigation.status) ? '调查已结束，授权失效' : investigation.status === 'cancelling' ? '调查正在取消，不允许新检查' : '授权有效'}
              {item.status && <> · 检查状态：{item.status}{item.result?.error_code ? `（${String(item.result.error_code)}）` : ''}</>}
              {typeof item.result?.network_view === 'string' && <> · 网络视角：{item.result.network_view}</>}
              {typeof item.result?.pinned_address === 'string' && <> · 实际连接地址：{item.result.pinned_address}</>}
              {typeof item.result?.observed_at === 'string' && <> · 观测时间：<time dateTime={item.result.observed_at}>{new Date(item.result.observed_at).toLocaleString()}</time></>}
              {!item.revoked_at && ['queued', 'running', 'waiting_user'].includes(investigation.status) && <button type="button" disabled={busy} onClick={() => void revokeTcpTls(item.id)}>撤销授权</button>}
            </li>)}</ul>}
          </section>}
          {legacyDetailId && <section aria-label="HTTP 健康检查授权与结果">
            <h2>HTTP 健康检查授权与结果</h2>
            <p>只批准明确用途和不可变请求。GET/HEAD 不代表安全；执行位置为 Worker，且只支持无认证请求。不会自动跟随重定向，不读取代理或 Cookie，不向 Agent 提供或保存响应正文、Cookie 或敏感响应头。仅报告有界状态、耗时、读取字节数和允许清单内的头；HEAD 的大小信息不证明正文大小，不依据未读取正文判断依赖健康。</p>
            {['queued', 'running', 'waiting_user'].includes(investigation.status) && <>
              <p>每个批准都绑定用途、方法、目标、路径和具体参数。改变请求行为须重新批准；参数顺序变化不改变语义。聊天内容和观测材料不构成授权。</p>
              <form onSubmit={event => void approveHttpHealth(event)}>
                <label htmlFor="http-health-purpose">检查用途</label>
                <input id="http-health-purpose" value={httpPurpose} onChange={event => setHttpPurpose(event.target.value)} disabled={busy} />
                <label htmlFor="http-health-method">方法</label>
                <select id="http-health-method" value={httpMethod} onChange={event => setHttpMethod(event.target.value as 'GET' | 'HEAD')} disabled={busy}><option>GET</option><option>HEAD</option></select>
                <label htmlFor="http-health-scheme">协议</label>
                <select id="http-health-scheme" value={httpScheme} onChange={event => { const scheme = event.target.value as 'http' | 'https'; setHttpScheme(scheme); setHttpPort(scheme === 'https' ? '443' : '80'); }} disabled={busy}><option value="https">HTTPS</option><option value="http">HTTP</option></select>
                <label htmlFor="http-health-host">目标主机</label>
                <input id="http-health-host" value={httpHost} onChange={event => setHttpHost(event.target.value)} disabled={busy} autoComplete="off" />
                <label htmlFor="http-health-port">目标端口</label>
                <input id="http-health-port" type="number" min="1" max="65535" value={httpPort} onChange={event => setHttpPort(event.target.value)} disabled={busy} />
                <label htmlFor="http-health-path">路径</label>
                <input id="http-health-path" value={httpPath} onChange={event => setHttpPath(event.target.value)} disabled={busy} />
                <label htmlFor="http-health-parameters">查询参数（固定名称=值，以 &amp; 分隔；不支持模板）</label>
                <input id="http-health-parameters" value={httpParameters} onChange={event => setHttpParameters(event.target.value)} disabled={busy} />
                <p>凭证引用：无（本部署未配置目标限定凭证注册表）</p>
                <label><input type="checkbox" checked={httpSafetyConfirmed} onChange={event => setHttpSafetyConfirmed(event.target.checked)} disabled={busy} />我确认该用途和请求对目标安全</label>
                <button type="submit" disabled={busy || !httpPurpose.trim() || !httpHost.trim() || !httpPath.startsWith('/') || !httpPort || !httpSafetyConfirmed}>批准此 HTTP 检查</button>
              </form>
            </>}
            {httpAuthorizations.length > 0 && <ul>{httpAuthorizations.map(item => <li key={item.id}>
              <strong>{item.spec.method} {item.spec.scheme}://{item.spec.host}:{item.spec.port}{item.spec.path}{item.spec.parameters.length ? `?${new URLSearchParams(item.spec.parameters).toString()}` : ''}</strong>
              {' · '}{item.spec.purpose} · {item.spec.execution_view} · {item.spec.credential_ref === null ? '无认证' : '部署凭证引用'} · {item.revoked_at ? '已撤销' : ['cancelled', 'failed', 'completed_conclusive', 'completed_inconclusive'].includes(investigation.status) ? '调查已结束，授权失效' : investigation.status === 'cancelling' ? '调查正在取消，不允许新检查' : '授权有效'}
              {' · fingerprint '}{item.fingerprint}
              {!item.revoked_at && ['queued', 'running', 'waiting_user'].includes(investigation.status) && <button type="button" disabled={busy} onClick={() => void revokeHttpHealth(item.id)}>撤销 HTTP 授权</button>}
            </li>)}</ul>}
          </section>}
          {investigation.responsiveness && investigation.responsiveness.length > 0 && <details open><summary>调查进度（{investigation.responsiveness.length}）</summary><ol>{investigation.responsiveness.map(item => <li key={`${item.model_round}-${item.call_id}`}><strong>{item.tool_name}</strong> · {item.rationale}{item.observation && ` 观察：${item.observation}`}{item.next_step && ` 下一步：${item.next_step}`}</li>)}</ol></details>}
          {investigation.tool_calls.length > 0 && <details open><summary>工具调用与证据链（{investigation.tool_calls.length}）</summary><ul>{investigation.tool_calls.map(call => <li key={call.id}><strong>{call.tool_name}</strong> · {call.status}{call.result.returned_after_cancel === true && call.result.used_for_analysis === false && <span> · 取消后返回；材料已保留，未用于分析</span>} · {call.result.evidence_ids instanceof Array ? `证据 ${call.result.evidence_ids.map(String).join(', ')}` : '无证据引用'}</li>)}</ul></details>}
          {investigation.evidence.length > 0 && <details><summary>证据快照与清理状态（{investigation.evidence.length}）</summary><ul>{investigation.evidence.map(item => <li key={item.id}>{item.available ? <><a href={`/api/investigations/${encodeURIComponent(investigation.id)}/evidence/${encodeURIComponent(item.id)}`} target="_blank" rel="noreferrer">{item.id}</a> · {item.source} · {item.target} · {item.completeness}</> : <>证据 {item.id} 已清理，无法回查（{item.unavailable_reason === 'expired' ? '超过保留期限' : '超过保留容量'}）</>}</li>)}</ul></details>}
          {investigation.status === 'failed' && <p className="turn-error" role="alert">调查失败：{investigation.failure_message ?? '未能交付有效报告。'}<small>{investigation.failure_code}</small></p>}
          {!investigation.report && investigation.report_id && <p role="status">历史报告已按保留策略清理，无法回查（{investigation.report_unavailable_reason === 'expired' ? '超过保留期限' : '超过保留容量'}）。</p>}
          {!investigation.report && !investigation.report_id && investigation.status !== 'failed' && <p role="status">调查尚未交付正式报告。</p>}
          {investigation.turns?.map(turn => <section key={turn.id}>
            <h3>{turn.result_type === 'report' ? '正式报告' : turn.result_type === 'handoff' ? '调查交接' : '本轮未交付'}</h3>
            {turn.assistant_content && <p className="message-content">{turn.assistant_content}</p>}
            {turn.result_type === 'failed' && turn.error_message && <p className="turn-error">{turn.error_message}</p>}
          </section>)}
          {investigation.report && typeof investigation.report !== 'string' && <>
            <h2>{investigation.report.conclusion}</h2><p>范围：{investigation.report.coverage}</p>
            <p>确定程度：{investigation.report.certainty === 'conclusive' ? '有依据' : '证据不足'}</p>
            <h3>依据</h3><ul>{investigation.report.evidence.map((item, index) => { const evidence = investigation.evidence.find(candidate => candidate.id === item); return <li key={index}>{evidence?.available ? <a href={`/api/investigations/${encodeURIComponent(investigation.id)}/evidence/${encodeURIComponent(item)}`} target="_blank" rel="noreferrer">证据快照 {item}</a> : evidence ? <>证据快照 {item} 已清理，无法回查（{evidence.unavailable_reason === 'expired' ? '超过保留期限' : '超过保留容量'}）</> : item}</li>; })}</ul>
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
        {conversation?.active_investigation?.status === 'waiting_user' && conversation.active_investigation.waiting_question && <section aria-label="调查等待用户"><h2>{conversation.active_investigation.waiting_question.question}</h2><p>{conversation.active_investigation.waiting_question.missing_information_significance}</p><p>请在普通消息框回答；等待期间不调用模型或工具。</p></section>}
        {conversation?.messages.map(message => <article className={`message ${message.role}`} key={message.id}>
          <span className="speaker">{message.role === 'user' ? '你' : 'FaultLens'}</span>
          <div className="message-content" data-testid={message.role === 'assistant' ? 'assistant-message' : undefined}>{message.content}</div>
          {conversation.supplements.find(supplement => supplement.user_message_id === message.id) && (() => { const receipt = conversation.supplements.find(supplement => supplement.user_message_id === message.id)!; return <p className="status" role="status">{receipt.status === 'pending_supplement' ? '调查补充：已接收，待纳入' : receipt.status === 'included' ? '调查补充：已纳入分析输入；这不表示信息已证实或被认同，也不自动成为现场证据' : `调查补充：未纳入，原因：${receipt.status_reason === 'missing_agent_report' ? '模型未返回完整响应' : receipt.status_reason === 'legacy_no_durable_inclusion_receipt' ? '历史数据缺少可靠纳入记录' : receipt.status_reason ?? '调查未能继续处理'}`}</p>; })()}
          {message.references && message.references.length > 0 && <section aria-label="引用的历史调查报告"><strong>引用的历史报告（只读快照；未读取底层证据）</strong><ul>{message.references.map(reference => <li key={reference.investigation_id}><details><summary>调查 {reference.investigation_id.slice(0, 8)} · {reference.status} · 报告 {reference.report_id.slice(0, 8)}</summary>{typeof reference.report === 'string' ? <p className="message-content">{reference.report}</p> : reference.report ? <><h3>{reference.report.conclusion}</h3><p>范围：{reference.report.coverage}</p><p>确定程度：{reference.report.certainty}</p><p>依据引用：{reference.report.evidence.map(id => { const evidence = reference.evidence.find(item => item.id === id); return evidence && !evidence.available ? `证据 ${id} 已清理，无法回查（${evidence.unavailable_reason === 'expired' ? '超过保留期限' : '超过保留容量'}）` : id; }).join('、') || '无'}</p><p>其他解释：{reference.report.alternatives.join('；')}</p><p>信息缺口：{reference.report.gaps.join('；')}</p><p>建议：{reference.report.recommendations.join('；')}</p><p>风险：{reference.report.risks.join('；')}</p><p>恢复状态：{reference.report.recovery_status}</p>{reference.report.recovery_judgment && <p>恢复验证：{reference.report.recovery_judgment.status === 'met' ? '满足' : reference.report.recovery_judgment.status === 'not_met' ? '未满足' : '证据不足'} · 判据来源：{reference.report.recovery_judgment.criterion_source} · 范围：{reference.report.recovery_judgment.scope}</p>}</> : <p role="status">历史报告已按保留策略清理，无法回查（{reference.report_unavailable_reason === 'expired' ? '超过保留期限' : '超过保留容量'}）。</p>}</details></li>)}</ul></section>}
          {conversation.turns.filter(turn => turn.user_message_id === message.id).map(turn => <div key={turn.id}>
            <small>处理尝试 {turn.attempt_number}</small>
            {turn.status === 'running' && <button type="button" disabled={busy} onClick={() => void act('cancel_turn', turn)}>取消本轮</button>}
            {turn.status === 'cancelling' && <p className="status" role="status">正在取消，等待后台停止…</p>}
            {turn.status === 'cancelled' && <p className="status" role="status">已取消，未交付回答</p>}
            {turn.can_retry && <button type="button" disabled={busy || active || loading} onClick={() => void act('retry', turn)}>重试原消息</button>}
            {turn.user_visible && turn.rationale && <section className="status" aria-label="处理进度"><p>{turn.rationale}</p>{turn.observation && <p>观察：{turn.observation}</p>}{turn.next_step && <p>下一步：{turn.next_step}</p>}</section>}
            {turn.result_type && turn.investigation_id && <button type="button" onClick={() => openInvestigation(turn.investigation_id!)}>{turn.result_type === 'report' ? '查看调查报告' : turn.result_type === 'handoff' ? '查看调查交接' : '查看调查详情'}</button>}
            {!turn.result_type && turn.status === 'handed_off' && turn.investigation_id && <p className="status">调查已可靠交接。<button type="button" onClick={() => openInvestigation(turn.investigation_id!)}>查看调查报告</button></p>}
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
        {referenceCandidates.length > 0 && <select id="investigation-references" multiple value={pendingSubmission?.metadata?.reference_ids ?? referenceIds} disabled={busy || (active && supplementTurnId === null) || loading || !!pendingSubmission?.metadata} onChange={event => setReferenceIds(Array.from(event.currentTarget.selectedOptions, option => option.value))}>{referenceCandidates.map(candidate => <option key={candidate.id} value={candidate.id}>{candidate.status} · {candidate.report_id.slice(0, 8)} · {referenceLabel(candidate.report)}</option>)}</select>}
        <textarea id="message" ref={input} value={draft} disabled={!selected || busy} rows={3}
          placeholder={selected ? '描述你的问题，请勿输入密钥或凭证' : '请先新建或选择会话'}
          onChange={event => { if (selected) setDrafts(current => ({ ...current, [selected]: event.target.value })); }} />
        <div className="composer-actions"><span>{supplementTurnId !== null && !pendingSubmission
          ? (referenceIds.length ? '清除报告引用后可发送本轮调查补充' : '可向本轮调查发送补充')
          : active ? '当前消息仍在处理中' : '完整回答保存后可刷新读取；本页不会自动重发'}</span>
          {active && <button type="button" disabled={busy || conversation?.turns.some(turn => turn.status === 'cancelling')} onClick={() => void act('cancel')}>取消处理</button>}
          <button type="submit" disabled={!draft.trim() || !canSend}>发送</button>
        </div>
      </form>}
        </section>
        {selected && inspectorInvestigation && !investigationId && <aside className="investigation-inspector" aria-label="调查检查器" data-testid="conversation-investigation-inspector">
          <header className="inspector-header">
            <div><span className="eyebrow">INVESTIGATION</span><h2>关联调查</h2></div>
            <span className={`inspector-status status-${inspectorInvestigation.status}`} data-testid="conversation-investigation-status">
              {investigationStatusLabel(inspectorInvestigation, true)}
            </span>
          </header>
          <p className="inspector-id">调查 ID：<code>{inspectorInvestigation.id}</code></p>
          {inspectorInvestigation.status === 'waiting_user' && inspectorInvestigation.waiting_question && <section className="inspector-section" aria-label="等待补充信息">
            <h3>等待补充信息</h3><p>{inspectorInvestigation.waiting_question.question}</p>
            <small>{inspectorInvestigation.waiting_question.missing_information_significance}</small>
            <p>请在左侧会话输入框回答，答案会绑定到当前调查。</p>
          </section>}
          {!inspectorInvestigation.turns && ['queued', 'running', 'recovering', 'cancelling'].includes(inspectorInvestigation.status) && <section className="inspector-section">
            <h3>调查进度</h3><p>后台正在处理本次调查，新的状态会自动更新。</p>
          </section>}
          {inspectorInvestigation.status === 'failed' && <section className="inspector-section inspector-failure" role="status">
            <h3>调查未能完成</h3><p>{inspectorInvestigation.failure_message ?? '无法交付有效报告。'}</p>
            {inspectorInvestigation.failure_code && <code>{inspectorInvestigation.failure_code}</code>}
          </section>}
          <section className="inspector-section inspector-counts">
            <span>工具调用：{inspectorInvestigation.tool_calls.length}</span>
            <span>证据快照：{inspectorInvestigation.evidence.length}</span>
          </section>
          {inspectorInvestigation.responsiveness && inspectorInvestigation.responsiveness.length > 0 && <section className="inspector-section">
            <h3>最近的调查活动</h3><ol className="inspector-activity">{inspectorInvestigation.responsiveness.slice(-4).map(item => <li key={`${item.model_round}-${item.call_id}`}><strong>{item.tool_name}</strong><span>{item.rationale}</span>{item.observation && <span>观察：{item.observation}</span>}{item.next_step && <span>下一步：{item.next_step}</span>}</li>)}</ol>
          </section>}
          {inspectorInvestigation.tool_calls.length > 0 && <section className="inspector-section">
            <h3>最近的调查活动</h3><ol className="inspector-activity">{inspectorInvestigation.tool_calls.slice(-4).map(call => <li key={call.id}><strong>{call.tool_name}</strong><span>{call.status}</span></li>)}</ol>
          </section>}
          {inspectorInvestigation.turns && inspectorInvestigation.status === 'running' && (() => {
            const latest = inspectorInvestigation.turns.at(-1);
            return latest?.result_type === 'handoff' && <section className="inspector-section">
              <h3>调查交接</h3><p className="message-content">{latest.assistant_content}</p>
              <p>可在会话中发送下一条消息继续。</p>
            </section>;
          })()}
          {typeof inspectorInvestigation.report === 'string' && <section className="inspector-section inspector-report">
            <h3>正式报告</h3><p className="message-content">{inspectorInvestigation.report}</p>
          </section>}
          {inspectorInvestigation.report && typeof inspectorInvestigation.report !== 'string' && <section className="inspector-section inspector-report">
            <h3>正式报告</h3><p className="inspector-conclusion">{inspectorInvestigation.report.conclusion}</p>
            <p>确定程度：{inspectorInvestigation.report.certainty === 'conclusive' ? '有证据支持' : '证据不足'}</p>
            <p>恢复状态：{inspectorInvestigation.report.recovery_status}</p>
          </section>}
          {!inspectorInvestigation.report && inspectorInvestigation.report_id && <section className="inspector-section" role="status">
            <h3>报告已清理</h3><p>正式报告已按保留策略清理，身份与调查状态仍保留。</p>
          </section>}
          {inspectorInvestigation.evidence.some(item => !item.available) && <p className="inspector-retention" role="status">部分证据快照已按保留策略清理。</p>}
          <a className="inspector-link" href={`/?investigation=${encodeURIComponent(inspectorInvestigation.id)}`} onClick={event => { event.preventDefault(); openInvestigation(inspectorInvestigation.id); }}>打开调查详情</a>
        </aside>}
      </div>
    </main>
  </div>;
}
