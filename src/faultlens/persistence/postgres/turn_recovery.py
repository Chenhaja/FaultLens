"""One fenced in-flight batch proof; the Tool WAL is never frontier authority."""
from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID, uuid4

from psycopg import Error as PostgresError
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool, PoolTimeout

from faultlens.config import DEFAULT_EVIDENCE_RETENTION_SECONDS
from faultlens.persistence.postgres.turn_evidence_retention import lock_turn_evidence_availability
from faultlens.prometheus import PrometheusQuery
from faultlens.prompt import request_context_message
from faultlens.recovery import (
    RecoveryCall, RecoveryClaim, RecoveryFenceLost, RecoveryFrontier, RecoveryRefused, RecoverySnapshot, ToolReceipt,
    encode_result,
)
from faultlens.tool_pipeline import ToolWalIdentity
from faultlens.tools.loki import restore_loki_stats
from faultlens.tools.tempo import restore_tempo_search, restore_tempo_trace


logger = logging.getLogger(__name__)
_MAX_FRONTIER_BYTES = 128 * 1024
_MAX_BATCH_CALLS = 8
_MAX_OBSERVATION_BYTES = 1024 * 1024
_MAX_ARGUMENT_BYTES = 8 * 1024
# The only first-round proof scopes. A batch may use more than one, but must
# prove the configured connection of each. Keep the persisted keys intact.
# A None target is validated against the receipt's exact trace ID by the restorer.
_PROOF_SCOPES = {
    "prometheus_query": ("prometheus", "query", "prometheus_connection_id"),
    "loki_query_stats": ("loki", "stats", "loki_stats_connection_id"),
    "tempo_search": ("tempo", "search", "tempo_search_connection_id"),
    "tempo_read_trace": ("tempo", None, "tempo_trace_connection_id"),
}
_EMPTY_REQUEST_CONTEXT = request_context_message([])


def _single_input_request(messages: list[dict[str, Any]]) -> bool:
    # Persist only the fresh conversation shape: system instructions, the
    # empty runtime envelope, this Turn's user input, and the admitted batch.
    # Neither model role alone nor a missing `tool` role excludes report text,
    # referenced reports, summaries, or other independently retained material.
    prefix = messages[:-1]
    first_dialogue = next((i for i, message in enumerate(prefix) if message.get("role") != "system"), 0)
    dialogue = prefix[first_dialogue:]
    return (first_dialogue > 0 and len(dialogue) == 2 and dialogue[0] == _EMPTY_REQUEST_CONTEXT
            and dialogue[1].get("role") == "user" and isinstance(dialogue[1].get("content"), str)
            and set(dialogue[1]) == {"role", "content"})


def _bounded_json(value: Any, limit: int) -> bool:
    return len(encode_result(value).encode("utf-8")) <= limit


def _canonical_arguments(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _observation_batch_tools(messages: list[dict[str, Any]]) -> dict[str, str]:
    """Validate the bounded batch and identify each logical call's proved tool."""
    if not messages or not all(isinstance(message, dict) for message in messages):
        raise RecoveryRefused
    assistant = messages[-1]
    calls = assistant.get("tool_calls")
    if assistant.get("role") != "assistant" or not isinstance(calls, list) or not 1 <= len(calls) <= _MAX_BATCH_CALLS:
        raise RecoveryRefused
    tools = {}
    for call in calls:
        if not isinstance(call, dict) or not isinstance(call.get("function"), dict):
            raise RecoveryRefused
        identifier, function = call.get("id"), call["function"]
        name = function.get("name")
        if (not isinstance(identifier, str) or not identifier or identifier in tools
                or not isinstance(name, str) or name not in _PROOF_SCOPES
                or not isinstance(function.get("arguments"), str)
                or len(function["arguments"].encode("utf-8")) > _MAX_ARGUMENT_BYTES):
            raise RecoveryRefused
        args = json.loads(function["arguments"])
        if not isinstance(args, dict):
            raise RecoveryRefused
        if name == "tempo_search" and "limit" not in args:
            # The wire default depends on the old worker's max_traces, which
            # is not persisted. Do not infer the effective limit from a body.
            raise RecoveryRefused
        _canonical_arguments(args)
        tools[identifier] = name
    return tools


def observation_selection_matches(
    conn: Any, conversation_id: UUID, active_investigation_id: UUID | None, selected_investigation_id: UUID | None,
) -> bool:
    """Caller holds the conversation and Turn locks; a terminal pointer is not a selection."""
    current = conn.execute(
        "SELECT id,status,job_id,EXISTS (SELECT 1 FROM investigation_turns it "
        "WHERE it.conversation_id=i.conversation_id AND it.investigation_id=i.id "
        "AND it.turn_id=i.source_turn_id) AS canonical "
        "FROM investigations i WHERE conversation_id=%s "
        "AND status IN ('queued','running','waiting_user','recovering','cancelling') FOR UPDATE OF i",
        (conversation_id,),
    ).fetchone()
    if selected_investigation_id is None:
        return current is None
    return (current is not None and current["id"] == active_investigation_id == selected_investigation_id
            and current["status"] == "running" and current["job_id"] is None and current["canonical"])


def observation_receipt(
    authority: Any, worker: UUID, selected: UUID | None, identity: ToolWalIdentity,
    arguments: dict[str, Any], result: dict[str, Any],
) -> dict[str, Any] | None:
    """Bind actual dispatch arguments/order to the existing retained evidence, never to WAL."""
    if (not isinstance(authority, dict) or authority.get("worker_run_id") != str(worker)
            or authority.get("model_turn") != identity.model_turn or identity.call_index is None
            or authority.get("selected_investigation_id") != (str(selected) if selected else None)):
        return None
    try:
        if not (_bounded_json(arguments, _MAX_ARGUMENT_BYTES) and _bounded_json(result, _MAX_OBSERVATION_BYTES)):
            return None
    except (ValueError, TypeError, RecursionError):
        return None
    # Keep the actual dispatched identity even on an argument or order
    # conflict. Recovery compares it with the independent model-side proof.
    return {"proof_id": authority["proof_id"], "call_index": identity.call_index,
            "arguments": _canonical_arguments(arguments)}


def _restore_prometheus(arguments: dict[str, Any], row: Any) -> dict[str, Any] | None:
    value = row["value"]
    if not (isinstance(value, dict) and value.get("status") == "success"
            and isinstance(value.get("data"), (dict, list)) and isinstance(value.get("warnings"), list)):
        return None
    request = PrometheusQuery.parse(arguments)
    observed_at = request.start if request.mode == "instant" else None
    step_seconds = request.step.total_seconds() if request.step is not None else None
    data, warnings = value["data"], value["warnings"]
    empty = data == [] or (isinstance(data, dict) and data.get("result") == [])
    completeness = "partial" if warnings else "empty" if empty else "complete"
    duration = value.get("duration_ms")
    if ((request.query, request.start, request.end, observed_at, step_seconds) != (
            row["query"], row["observed_start"], row["observed_end"], row["observed_at"], row["step_seconds"],
        ) or (warnings, completeness, duration) != (row["warnings"], row["completeness"], row["query_duration_ms"])):
        return None
    return {"status": "success", "evidence_ids": [str(row["id"])], "data": value, "warnings": warnings,
            "query_duration_ms": duration, "completeness": completeness, "requeried": True}


def stage_interrupted_turn(conn: Any, job_id: int, run_id: UUID) -> bool:
    """Stage a candidate for the same queue job; not semantic recovery admission.

    The supervisor holds the conversation lock and proved process exit. Clear
    both owner IDs so an intervening normal queued cancellation still wins.
    Full checkpoint, evidence and current authorization checks belong to the
    replacement, not the supervisor.
    """
    return conn.execute(
        "UPDATE turns SET status='queued',attempt_id=NULL,worker_run_id=NULL,"
        "recovery_count=1,recovered_run_id=%s "
        "WHERE job_id=%s AND status='running' AND recovery_count=0 AND attempt_id IS NOT NULL "
        "AND worker_run_id=%s AND recovery_frontier->>'worker_run_id'=%s "
        "AND recovery_frontier->'recovery_count'='0'::jsonb AND recovery_frontier->'model_turn'='1'::jsonb "
        "AND EXISTS (SELECT 1 FROM worker_runs w WHERE w.id=%s AND w.exited_at IS NOT NULL) "
        "RETURNING id", (run_id, job_id, run_id, str(run_id), run_id),
    ).fetchone() is not None


@dataclass(frozen=True, slots=True)
class PostgresTurnRecovery:
    pool: ConnectionPool[Any]
    conversation_id: UUID
    turn_id: UUID
    attempt_id: UUID
    worker_run_id: UUID
    evidence_retention_seconds: int = DEFAULT_EVIDENCE_RETENTION_SECONDS
    # The caller supplies this from current admitted settings, never from the
    # saved model request or evidence. None means unavailable/egress denied.
    prometheus_connection_id: str | None = None
    prometheus_argument_rejection: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None
    loki_stats_connection_id: str | None = None
    loki_stats_argument_rejection: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None
    tempo_search_connection_id: str | None = None
    tempo_search_argument_rejection: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None
    tempo_trace_connection_id: str | None = None
    tempo_trace_argument_rejection: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None

    def _reject_replay(self, call: RecoveryCall) -> dict[str, Any] | None:
        rejection = (self.prometheus_argument_rejection if call.tool_name == "prometheus_query"
                     else self.loki_stats_argument_rejection if call.tool_name == "loki_query_stats"
                     else self.tempo_search_argument_rejection if call.tool_name == "tempo_search"
                     else self.tempo_trace_argument_rejection if call.tool_name == "tempo_read_trace" else None)
        return rejection(call.arguments) if rejection is not None else None

    def _lock_claim(self, conn: Any, *, recovered: bool = True) -> Any:
        # Match delivery/observation lock order; never span external I/O.
        conversation = conn.execute(
            "SELECT active_investigation_id FROM conversations WHERE id=%s FOR UPDATE", (self.conversation_id,),
        ).fetchone()
        row = conn.execute(
            "SELECT t.turn_checkpoint,t.recovery_count,t.recovery_frontier,t.recovered_run_id FROM turns t "
            "JOIN worker_runs w ON w.id=t.worker_run_id "
            "WHERE t.conversation_id=%s AND t.id=%s AND t.attempt_id=%s AND t.worker_run_id=%s "
            "AND t.status='running' AND w.exited_at IS NULL AND w.reconciled_at IS NULL "
            "FOR UPDATE OF t FOR SHARE OF w",
            (self.conversation_id, self.turn_id, self.attempt_id, self.worker_run_id),
        ).fetchone()
        if conversation is None or row is None:
            raise RecoveryFenceLost
        if recovered:
            if not row["recovery_count"] or row["recovered_run_id"] in (None, self.worker_run_id):
                raise RecoveryFenceLost
            if conn.execute(
                "SELECT id FROM worker_runs WHERE id=%s AND exited_at IS NOT NULL AND reconciled_at IS NOT NULL FOR SHARE",
                (row["recovered_run_id"],),
            ).fetchone() is None:
                raise RecoveryFenceLost
        return {**row, **conversation}

    def _claim(self, row: Any) -> RecoveryClaim:
        return RecoveryClaim(str(self.conversation_id), str(self.turn_id), str(self.attempt_id),
                             str(self.worker_run_id), row["recovery_count"])

    async def invalidate(self) -> None:
        await asyncio.to_thread(self._invalidate)

    def _invalidate(self) -> None:
        with self.pool.connection(timeout=1) as conn:
            conn.execute("SET LOCAL statement_timeout = '1s'")
            current = self._lock_claim(conn, recovered=False)
            if current["recovery_frontier"] is not None:
                self._write(conn, None)

    def _write(self, conn: Any, authority: dict[str, Any] | None) -> None:
        conn.execute("UPDATE turns SET recovery_frontier=%s WHERE conversation_id=%s AND id=%s",
                     (Jsonb(authority) if authority is not None else None, self.conversation_id, self.turn_id))

    def _batch_connections(self, tools: dict[str, str]) -> dict[str, str]:
        connections = {}
        for tool in set(tools.values()):
            _, _, key = _PROOF_SCOPES[tool]
            connection_id = getattr(self, key)
            if connection_id is None:
                raise RecoveryRefused
            connections[key] = connection_id
        return connections

    async def record(self, model_turn: int, messages: list[dict[str, Any]],
                     selected_investigation_id: UUID | None, sensitive_processed: bool) -> bool:
        # This slice proves the first in-Turn batch only. A later transcript
        # can contain observations from earlier rounds with independent retention.
        if model_turn != 1:
            return False
        # False certifies no write was attempted. True can mean an ambiguous
        # commit; require a fenced invalidation even after a returned PG error.
        try:
            connections = self._batch_connections(_observation_batch_tools(messages))
            if not _single_input_request(messages) or not _bounded_json(messages, _MAX_FRONTIER_BYTES):
                return False
        except (RecoveryRefused, ValueError, TypeError, RecursionError):
            return False
        try:
            return await asyncio.to_thread(self._record, model_turn, messages, selected_investigation_id,
                                           sensitive_processed, connections)
        except (PostgresError, PoolTimeout) as exc:
            logger.warning("Turn frontier persistence failed: %s", type(exc).__name__)
            return True

    def _record(self, model_turn: int, messages: list[dict[str, Any]],
                selected: UUID | None, sensitive_processed: bool, connections: dict[str, str]) -> bool:
        with self.pool.connection(timeout=1) as conn:
            conn.execute("SET LOCAL statement_timeout = '1s'")
            current = self._lock_claim(conn, recovered=False)
            if current["recovery_frontier"] is not None:
                # Never silently replace an authority for unaccounted work.
                raise RecoveryRefused
            if not observation_selection_matches(conn, self.conversation_id, current["active_investigation_id"], selected):
                return False
            self._write(conn, {
                "proof_id": str(uuid4()), "model_turn": model_turn, "messages": messages, "committed_evidence_ids": [],
                "selected_investigation_id": str(selected) if selected else None,
                "worker_run_id": str(self.worker_run_id), "recovery_count": current["recovery_count"],
                **connections,
                "sensitive_processed": sensitive_processed,
            })
        return True

    async def load(self) -> RecoverySnapshot:
        return await asyncio.to_thread(self._load)

    def _load(self) -> RecoverySnapshot:
        with self.pool.connection() as conn:
            current = self._lock_claim(conn)
            prior = conn.execute(
                "SELECT previous.turn_checkpoint FROM turns previous "
                "JOIN messages p ON p.conversation_id=previous.conversation_id AND p.id=previous.user_message_id "
                "JOIN turns current ON current.id=%s AND current.conversation_id=previous.conversation_id "
                "JOIN messages c ON c.conversation_id=current.conversation_id AND c.id=current.user_message_id "
                "WHERE previous.conversation_id=%s AND p.seq<c.seq "
                "AND previous.status IN ('succeeded','handed_off') "
                "AND jsonb_typeof(previous.turn_checkpoint)='array' AND previous.turn_checkpoint<>'[]'::jsonb "
                "ORDER BY p.seq DESC LIMIT 1",
                (self.turn_id, self.conversation_id),
            ).fetchone()
            rows = conn.execute(
                "SELECT model_turn,call_id,tool_name,arguments,status,result,call_index "
                "FROM investigation_tool_calls WHERE conversation_id=%s AND turn_id=%s "
                "ORDER BY model_turn,call_index", (self.conversation_id, self.turn_id),
            ).fetchall()
            claim = self._claim(current)
            try:
                frontier, receipts = self._load_frontier(conn, current, claim)
            except (RecoveryRefused, KeyError, ValueError, TypeError, OverflowError, RecursionError):
                frontier, receipts = None, ()
        wal = tuple(ToolReceipt(
            RecoveryCall(claim.conversation_id, claim.turn_id, row["model_turn"], row["call_id"],
                         row["tool_name"], row["arguments"]), row["status"], row["result"], row["call_index"],
        ) for row in rows)
        return RecoverySnapshot(claim, prior["turn_checkpoint"] if prior else None, current["turn_checkpoint"],
                                wal, receipts, frontier, reject_replay=self._reject_replay)

    def _load_frontier(
        self, conn: Any, current: Any, claim: RecoveryClaim,
    ) -> tuple[RecoveryFrontier | None, tuple[ToolReceipt, ...]]:
        verified = self._read_frontier(conn, current, claim)
        if verified is None:
            return None, ()
        frontier, tools = verified
        receipts, sensitive = self._read_observations(
            conn, frontier, tools, current["recovery_frontier"]["committed_evidence_ids"],
        )
        return replace(frontier, sensitive_processed=frontier.sensitive_processed or sensitive), receipts

    def _read_frontier(self, conn: Any, current: Any, claim: RecoveryClaim) -> tuple[RecoveryFrontier, dict[str, str]] | None:
        authority = current["recovery_frontier"]
        if authority is None:
            return None
        if (authority["worker_run_id"] != str(current["recovered_run_id"])
                or authority["recovery_count"] != claim.recovery_count - 1
                or type(authority["model_turn"]) is not int or authority["model_turn"] != 1):
            raise RecoveryRefused
        # A durable Supplement receipt from a later model response means the
        # old first-round frontier is no longer a complete continuation point.
        # Refuse rather than replaying an older frontier and skipping it.
        if conn.execute(
            "SELECT 1 FROM investigation_supplements WHERE conversation_id=%s AND turn_id=%s "
            "AND status='included' AND inclusion_model_round > %s LIMIT 1",
            (self.conversation_id, self.turn_id, authority["model_turn"]),
        ).fetchone() is not None:
            raise RecoveryRefused
        selected = authority["selected_investigation_id"]
        selected = UUID(selected) if selected is not None else None
        messages = authority["messages"]
        tools = _observation_batch_tools(messages)
        connections = self._batch_connections(tools)
        if (any(authority.get(key) != connection_id for key, connection_id in connections.items())
                or not _single_input_request(messages) or not _bounded_json(messages, _MAX_FRONTIER_BYTES)
                or not observation_selection_matches(conn, self.conversation_id, current["active_investigation_id"], selected)):
            raise RecoveryRefused
        # Only the final assistant message can supply calls for this frontier.
        frontier = RecoveryFrontier(claim, authority["model_turn"], messages, len(messages) - 1,
                                    UUID(authority["proof_id"]), selected, authority["sensitive_processed"])
        return frontier, tools

    def _read_observations(
        self, conn: Any, frontier: RecoveryFrontier, tools: dict[str, str], committed_ids: list[str],
    ) -> tuple[tuple[ToolReceipt, ...], bool]:
        lock_turn_evidence_availability(conn)
        rows = conn.execute(
            "SELECT e.id,model_turn,call_id,source,target,connection_id,query,observed_at,observed_start,observed_end,"
            "step_seconds,query_duration_ms,value,warnings,completeness,sensitive_processed,recovery_receipt,"
            "acquisition_succeeded,"
            "executed_at < clock_timestamp()-make_interval(secs => %s) AS expired,retired.id IS NOT NULL AS retired "
            "FROM turn_evidence e LEFT JOIN turn_evidence_retired retired ON retired.id=e.id "
            "WHERE e.conversation_id=%s AND e.turn_id=%s AND e.model_turn>=%s "
            "ORDER BY e.model_turn,e.id LIMIT %s FOR SHARE OF e",
            (self.evidence_retention_seconds, self.conversation_id, self.turn_id, frontier.model_turn,
             _MAX_BATCH_CALLS + 1),
        ).fetchall()
        if (len(rows) > _MAX_BATCH_CALLS or not isinstance(committed_ids, list) or len(committed_ids) != len(rows)
                or set(committed_ids) != {str(row["id"]) for row in rows}):
            # Missing committed evidence is not an unexecuted or unknown call,
            # even if WAL Start/End are entirely absent.
            raise RecoveryRefused
        restorers = {
            "prometheus_query": _restore_prometheus,
            "loki_query_stats": restore_loki_stats,
            "tempo_search": restore_tempo_search,
            "tempo_read_trace": restore_tempo_trace,
        }
        receipts = []
        for row in rows:
            tool = tools[row["call_id"]]
            source, target, connection_key = _PROOF_SCOPES[tool]
            proof = row["recovery_receipt"]
            if (row["expired"] or row["retired"] or row["model_turn"] != frontier.model_turn
                    or row["source"] != source or (target is not None and row["target"] != target)
                    or row["connection_id"] != getattr(self, connection_key)
                    or not isinstance(proof, dict) or proof["proof_id"] != str(frontier.proof_id)
                    or type(proof["call_index"]) is not int or proof["call_index"] < 0):
                raise RecoveryRefused
            arguments = json.loads(proof["arguments"])
            if not isinstance(arguments, dict) or not _bounded_json(arguments, _MAX_ARGUMENT_BYTES):
                raise RecoveryRefused
            result = restorers[tool](arguments, row)
            if result is None or not _bounded_json(result, _MAX_OBSERVATION_BYTES):
                raise RecoveryRefused
            call = RecoveryCall(str(self.conversation_id), str(self.turn_id), row["model_turn"], row["call_id"],
                                tool, arguments)
            receipts.append(ToolReceipt(call, "completed", result, proof["call_index"]))
        return tuple(receipts), any(row["sensitive_processed"] for row in rows)

    @contextmanager
    def admit(self, claim: RecoveryClaim) -> Iterator[None]:
        with self.pool.connection() as conn:
            if self._claim(self._lock_claim(conn)) != claim:
                raise RecoveryFenceLost
            yield

    @contextmanager
    def begin_continuation(self, snapshot: RecoverySnapshot) -> Iterator[None]:
        """Consume this exact proof before the first new model/requery request."""
        frontier = snapshot.frontier
        if frontier is None or frontier.proof_id is None:
            raise RecoveryRefused
        with self.pool.connection() as conn:
            current = self._lock_claim(conn)
            if self._claim(current) != frontier.claim:
                raise RecoveryFenceLost
            try:
                if self._load_frontier(conn, current, frontier.claim) != (frontier, snapshot.domain_receipts):
                    raise RecoveryRefused
            except (KeyError, ValueError, TypeError, OverflowError, RecursionError):
                raise RecoveryRefused from None
            self._write(conn, None)
            yield

    def check_model_admission(self, conn: Any, snapshot: RecoverySnapshot) -> None:
        """Run on the same transaction as the actual model task's admission."""
        frontier = snapshot.frontier
        if frontier is None:
            raise RecoveryRefused
        current = self._lock_claim(conn)
        if self._claim(current) != frontier.claim:
            raise RecoveryFenceLost
        if not observation_selection_matches(conn, self.conversation_id, current["active_investigation_id"],
                                             frontier.selected_investigation_id):
            raise RecoveryRefused
        if snapshot.domain_receipts:
            expected = {}
            for receipt in snapshot.domain_receipts:
                call = receipt.call
                source, target, connection_key = _PROOF_SCOPES[call.tool_name]
                if call.tool_name == "tempo_read_trace":
                    target = "trace:" + call.arguments["trace_id"]
                expected[UUID(receipt.result["evidence_ids"][0])] = (
                    call.model_turn, call.call_id, source, target, getattr(self, connection_key),
                )
            lock_turn_evidence_availability(conn)
            # Recheck each retained observation at actual model admission.
            # Proof consumption and this admission are separate transactions.
            live = conn.execute("""
                SELECT e.id,e.model_turn,e.call_id,e.source,e.target,e.connection_id
                FROM turn_evidence e LEFT JOIN turn_evidence_retired retired ON retired.id=e.id
                WHERE e.id=ANY(%s) AND e.conversation_id=%s AND e.turn_id=%s AND retired.id IS NULL
                  AND e.executed_at >= clock_timestamp()-make_interval(secs => %s)
                FOR SHARE OF e
            """, (list(expected), self.conversation_id, self.turn_id, self.evidence_retention_seconds)).fetchall()
            if {row["id"]: (row["model_turn"], row["call_id"], row["source"], row["target"], row["connection_id"])
                    for row in live} != expected:
                raise RecoveryRefused

    @contextmanager
    def admit_model(self, snapshot: RecoverySnapshot) -> Iterator[None]:
        """Recheck reused bodies at model admission, even after a sibling requery."""
        with self.pool.connection() as conn:
            self.check_model_admission(conn, snapshot)
            yield
