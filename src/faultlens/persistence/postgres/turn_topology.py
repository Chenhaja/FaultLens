"""Fenced persistence and separate request projection of derived Turn topology."""
from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from faultlens.persistence.postgres.turn_evidence_retention import lock_turn_evidence_availability
from faultlens.persistence.postgres.turn_gate import observation_selection_matches
from faultlens.refresh import _RefreshDatabase
from faultlens.service_mappings import insert_mapping_version
from faultlens.turn_topology import Acquisition, DerivedObservation, MAX_DERIVED_WRITES, MAX_EVIDENCE_BYTES, TurnTopologyBatch, derive


_LIVE_EVIDENCE = """
    e.conversation_id=%s AND e.turn_id=%s AND e.model_turn=%s
    AND e.id=ANY(%s) AND e.completeness IN ('complete','partial')
    AND COALESCE(e.acquisition_succeeded,e.value->>'status'='success')
    AND r.id IS NULL AND e.executed_at >= clock_timestamp()-make_interval(secs => %s)
"""


def _evidence(conn: Any, batch: TurnTopologyBatch, retention: int, *, values: bool) -> dict[UUID | None, Any]:
    payload = (",e.observed_start,e.observed_end,e.observed_at,e.completeness,"
               "CASE WHEN octet_length(e.value::text)<=%s THEN e.value END AS value" if values else "")
    ids = [item.evidence_id for item in batch.acquisitions if item.evidence_id is not None]
    bound = (MAX_EVIDENCE_BYTES,) if values else ()
    rows = conn.execute(
        f"SELECT e.id,e.xmin AS revision,e.call_id,e.source,e.connection_id{payload}"
        f"{',e.target' if values else ''} FROM turn_evidence e "
        f"LEFT JOIN turn_evidence_retired r ON r.id=e.id WHERE {_LIVE_EVIDENCE}"
        f"{'' if values else ' FOR SHARE OF e'}",
        (*bound, batch.conversation_id, batch.turn_id, batch.model_turn, ids, retention),
    ).fetchall()
    return {row["id"]: row for row in rows}


def _matches(acquisition: Acquisition, row: Any) -> bool:
    return (row is not None and (row["call_id"], row["source"], row["connection_id"]) == (
        acquisition.call_id, acquisition.source, acquisition.connection,
    ))


_FORMALLY_DELIVERED = """
    COALESCE(t.result_type,it.result_type) IN ('report','handoff')
    AND t.status IN ('handed_off','succeeded') AND t.error_code IS NULL AND m.role='assistant'
"""
_HISTORICAL_ORIGIN = """
    i.job_id IS NULL
    AND EXISTS (SELECT 1 FROM investigation_turns origin WHERE origin.conversation_id=i.conversation_id
                AND origin.investigation_id=i.id AND origin.turn_id=i.source_turn_id)
"""
_LINKED = f"{_FORMALLY_DELIVERED} AND {_HISTORICAL_ORIGIN} AND i.status IN ('running','completed')"


def _owner(conn: Any, batch: TurnTopologyBatch) -> tuple[bool, UUID | None]:
    selection = "id" if batch.display_independent else "active_investigation_id"
    conversation = conn.execute(
        f"SELECT {selection} FROM conversations WHERE id=%s FOR UPDATE", (batch.conversation_id,),
    ).fetchone()
    if conversation is None:
        return False, None
    turn = conn.execute(
        "SELECT t.status,t.model_turn,t.error_code FROM turns t JOIN worker_runs w ON w.id=t.worker_run_id "
        "WHERE t.conversation_id=%s AND t.id=%s AND t.attempt_id=%s AND t.worker_run_id=%s "
        "AND w.exited_at IS NULL AND w.reconciled_at IS NULL FOR UPDATE OF t FOR SHARE OF w",
        (batch.conversation_id, batch.turn_id, batch.attempt_id, batch.worker_run_id),
    ).fetchone()
    if turn is None:
        return False, None
    selected = batch.selected_investigation_id
    if turn["status"] == "running":
        if batch.display_independent:
            return True, None
        current = observation_selection_matches(conn, batch.conversation_id, conversation["active_investigation_id"], selected)
        return current, selected
    if turn["status"] not in {"handed_off", "succeeded"} or turn["error_code"] is not None or turn["model_turn"] < batch.model_turn:
        return False, None
    if batch.display_independent:
        delivered = conn.execute("""
            SELECT 1 FROM turns t JOIN messages m
              ON (m.conversation_id,m.id)=(t.conversation_id,t.assistant_message_id)
            WHERE t.conversation_id=%s AND t.id=%s AND t.result_type IN ('report','handoff')
              AND m.role='assistant'
        """, (batch.conversation_id, batch.turn_id)).fetchone()
        return delivered is not None, None
    # The compatibility path uses the original formal Investigation link.
    link = conn.execute(f"""
        SELECT i.id,i.source_turn_id FROM investigation_turns it
        JOIN investigations i ON i.conversation_id=it.conversation_id AND i.id=it.investigation_id
        JOIN turns t ON t.conversation_id=it.conversation_id AND t.id=it.turn_id
        JOIN messages m ON m.conversation_id=t.conversation_id AND m.id=t.assistant_message_id
        WHERE it.conversation_id=%s AND it.turn_id=%s AND {_LINKED}
        FOR UPDATE OF i
    """, (batch.conversation_id, batch.turn_id)).fetchone()
    if link is None or (link["id"] != selected if selected is not None else link["source_turn_id"] != batch.turn_id):
        return False, None
    return True, link["id"]


def refresh_turn_batch(dsn: str, retention: int, batch: TurnTopologyBatch) -> None:
    """Derive outside locks; append once under current claim and availability."""
    database = _RefreshDatabase(dsn)
    live_batch = all(item.live_value is not None for item in batch.acquisitions)
    rows: dict[UUID | None, Any] = {}
    if not live_batch:
        with database.connection() as conn:
            rows = _evidence(conn, batch, retention, values=True)
    observations: list[tuple[Acquisition, DerivedObservation]] = []
    for acquisition in batch.acquisitions:
        row = acquisition.live_value if live_batch else rows.get(acquisition.evidence_id)
        if row is None or (not live_batch and not _matches(acquisition, row)):
            continue
        try:
            observation = derive(acquisition, row)
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError, OSError):
            continue  # Bad material must not suppress a valid sibling.
        if observation is not None:
            observations.append((acquisition, observation))
    if not observations:
        return

    with database.connection() as conn:
        # A blocked derived relation must not hold the conversation's model,
        # cancellation, or delivery gate. Take only MVCC-compatible write
        # locks here, then recheck ownership and evidence before appending.
        conn.execute("SET LOCAL statement_timeout='3s'")
        conn.execute("LOCK TABLE turn_topology_batches, topology_observations, service_mapping_versions IN ROW EXCLUSIVE MODE")
        conn.execute("SET LOCAL statement_timeout='1s'")
        conn.execute("SET LOCAL lock_timeout='100ms'")
        owned, investigation_id = _owner(conn, batch)
        if not owned:
            return
        if not live_batch:
            lock_turn_evidence_availability(conn)
            # Refuse a concurrently changed row as well as expired/tombstoned evidence.
            # xmin is an equality check across this one bounded operation, not a durable identity.
            live = _evidence(conn, batch, retention, values=False)
            current_observations = []
            for item, derived in observations:
                live_row = live.get(item.evidence_id)
                original_row = rows.get(item.evidence_id)
                if (live_row is not None and original_row is not None and _matches(item, live_row)
                        and live_row["revision"] == original_row["revision"]):
                    current_observations.append((item, derived))
            observations = current_observations
        if not observations:
            return
        batch_id = conn.execute("""
            INSERT INTO turn_topology_batches(id,conversation_id,turn_id,model_turn,operation_key,selected_investigation_id)
            VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (turn_id,model_turn,operation_key) DO NOTHING RETURNING id
        """, (uuid4(), batch.conversation_id, batch.turn_id, batch.model_turn, batch.operation_key,
              batch.selected_investigation_id)).fetchone()
        if batch_id is None:
            return
        remaining = MAX_DERIVED_WRITES
        for item, derived in observations:
            remaining -= _append(conn, batch_id["id"], batch.turn_id, investigation_id, item, derived, remaining)
            if remaining == 0:
                break


def _append(conn: Any, batch_id: UUID, turn_id: UUID, investigation_id: UUID | None,
            item: Acquisition, derived: DerivedObservation, limit: int) -> int:
    count = 0
    if derived.trace_id is not None and derived.edges:
        conn.execute("""
            INSERT INTO topology_observations(id,evidence_id,investigation_id,connection_id,scope,source,trace_id,
                observed_start,observed_end,completeness,trigger,reason,edges,limitations,turn_topology_batch_id,
                observation_step_seq)
            VALUES (%s,%s,%s,%s,NULL,'tempo',%s,%s,%s,%s,'investigation',%s,%s,%s,%s,%s)
        """, (uuid4(), item.evidence_id, investigation_id, item.connection, derived.trace_id, derived.start,
              derived.end, derived.completeness,
              "Sampled from Turn observation" if item.step_seq is not None else "Sampled from Turn evidence",
              Jsonb(derived.edges), Jsonb(derived.limitations), batch_id, item.step_seq))
        count = 1
    services = derived.services[:limit - count]
    for service in services:
        insert_mapping_version(
            conn, service=service, connection_id=item.connection, scope=None, source=item.source,
            query_identifier=service, status="candidate", evidence_id=item.evidence_id,
            uncertainty=("Service label sampled from Turn observation; identity and scope unverified."
                         if item.step_seq is not None else
                         "Service label sampled from saved Turn evidence; identity and scope unverified."),
            evidence_fields=(item.source, None, None, None), evidence_turn_id=turn_id,
            turn_topology_batch_id=batch_id, observation_step_seq=item.step_seq,
        )
    return count + len(services)


def load_historical_turn_topology(pool: Any, conversation_id: UUID, turn_id: UUID,
                                  tempo_connection: str, *, display_independent: bool = False) -> list[dict[str, Any]]:
    """Return bounded same-conversation observations from earlier formal delivery."""
    # A migrated row has its formal result kind only on the historical link.
    # Keep that provenance and its original batch link identity; the old
    # group's later status is not an eligibility condition for production.
    migrated_proof = f"""
        {_FORMALLY_DELIVERED} AND {_HISTORICAL_ORIGIN}
        AND ((b.selected_investigation_id IS NOT NULL AND i.id=b.selected_investigation_id)
             OR (b.selected_investigation_id IS NULL AND i.source_turn_id=b.turn_id))
    """
    if not display_independent:
        migrated_proof += " AND i.status IN ('running','completed')"
    with pool.connection(timeout=0.25) as conn:
        conn.execute("SET LOCAL statement_timeout='250ms'")
        rows = conn.execute(f"""
            SELECT o.observed_start,o.observed_end,o.completeness,o.edges
            FROM turn_topology_batches b
            JOIN topology_observations o ON o.turn_topology_batch_id=b.id
            JOIN turns t ON t.conversation_id=b.conversation_id AND t.id=b.turn_id
            LEFT JOIN investigation_turns it ON t.result_type IS NULL
              AND it.conversation_id=b.conversation_id AND it.turn_id=b.turn_id
            LEFT JOIN investigations i ON i.conversation_id=it.conversation_id AND i.id=it.investigation_id
            JOIN messages m ON m.conversation_id=t.conversation_id AND m.id=t.assistant_message_id
            JOIN turns requested ON requested.conversation_id=b.conversation_id AND requested.id=%s
            JOIN messages request_input ON request_input.conversation_id=requested.conversation_id
               AND request_input.id=requested.user_message_id
            WHERE b.conversation_id=%s AND m.seq<request_input.seq AND o.connection_id=%s AND o.source='tempo'
              AND o.scope IS NULL AND t.model_turn>=b.model_turn
              AND ((t.result_type IN ('report','handoff') AND t.status IN ('handed_off','succeeded')
                    AND t.error_code IS NULL AND m.role='assistant')
                   OR (t.result_type IS NULL AND {migrated_proof}))
            ORDER BY o.recorded_at DESC,o.id LIMIT 12
        """, (turn_id, conversation_id, tempo_connection)).fetchall()
    return [{"observed_start": row["observed_start"].isoformat(), "observed_end": row["observed_end"].isoformat(),
             "completeness": row["completeness"], "edges": row["edges"], "scope": "unknown"} for row in rows]
