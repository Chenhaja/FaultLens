"""PostgreSQL reservation contract; no probe transport is exercised."""
from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from faultlens import migrate
from faultlens.conversations import cancel_turn
from faultlens.db import create_pool
from faultlens.persistence.postgres.probe_approvals import create_tcp_tls, revoke_approval
from faultlens.persistence.postgres.probe_reservations import (
    PostgresTcpTlsReservations, TcpTlsCall, TcpTlsReservationDenied,
)


@pytest.fixture
def probe_db(monkeypatch):
    dsn = os.getenv("FAULTLENS_PROBE_TEST_DSN")
    if not dsn:
        pytest.skip("Set FAULTLENS_PROBE_TEST_DSN to an isolated loopback PostgreSQL test database")
    assert conninfo_to_dict(dsn).get("hostaddr") == "127.0.0.1"
    schema_name = "probe_reservation_test_" + uuid4().hex
    schema = sql.Identifier(schema_name)
    settings = SimpleNamespace(dsn=make_conninfo(dsn, options=f"-c search_path={schema_name}"))
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            monkeypatch.setattr(migrate.Settings, "load", lambda: settings)
            migrate.main()
            with create_pool(settings) as pool:
                yield pool
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def _claim_turn(pool, conversation=None, worker=None):
    turn, message, attempt = (uuid4() for _ in range(3))
    with pool.connection() as conn:
        if conversation is None:
            conversation = uuid4()
            conn.execute("INSERT INTO conversations (id) VALUES (%s)", (conversation,))
        conn.execute(
            "INSERT INTO messages (id,conversation_id,role,content,seq) "
            "SELECT %s,%s,'user','test',coalesce(max(seq),0)+1 FROM messages WHERE conversation_id=%s",
            (message, conversation, conversation),
        )
        job = conn.execute(
            "INSERT INTO procrastinate_jobs (queue_name,task_name,args) VALUES ('test','test','{}') RETURNING id",
        ).fetchone()["id"]
        if worker is None:
            worker = uuid4()
            conn.execute("INSERT INTO worker_runs (id) VALUES (%s)", (worker,))
        conn.execute(
            "INSERT INTO turns (id,conversation_id,user_message_id,job_id,status,worker_run_id,attempt_id) "
            "VALUES (%s,%s,%s,%s,'running',%s,%s)", (turn, conversation, message, job, worker, attempt),
        )
    return PostgresTcpTlsReservations(pool, conversation, turn, attempt, worker)


def _approved_call(owner, *, host="svc.example.test", port=443, tls=True, call_id="probe", index=0):
    approval = create_tcp_tls(owner.pool, owner.conversation_id, host=host, port=port, tls=tls)
    return TcpTlsCall(1, call_id, index, approval["id"], host, port, tls)


def test_exact_approval_reserves_once_and_reconciles_a_saved_result_without_an_investigation(probe_db):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    assert owner.reconcile(call).state == "missing"

    reservation = owner.reserve(call)
    assert owner.reconcile(call).state == "reserved"
    owner.begin(call, reservation)
    assert owner.reconcile(call).state == "in_progress"
    with pytest.raises(TcpTlsReservationDenied, match="call_already_reserved"):
        owner.reserve(call)
    with pytest.raises(TcpTlsReservationDenied, match="reservation_not_usable"):
        owner.begin(call, reservation)

    result = {"status": "succeeded", "outcome": "handshake_verified", "network_view": "worker"}
    owner.complete(call, reservation, result)
    replay = owner.reconcile(call)
    assert (replay.state, replay.result) == ("completed", result)
    with pytest.raises(TcpTlsReservationDenied, match="call_already_reserved"):
        owner.reserve(call)


def test_exact_claim_grant_and_logical_call_arguments_are_required(probe_db):
    owner = _claim_turn(probe_db)
    other = _claim_turn(probe_db, worker=owner.worker_run_id)
    call = _approved_call(owner)
    for wrong in (
        replace(owner, attempt_id=uuid4()), replace(owner, worker_run_id=uuid4()),
        replace(owner, conversation_id=other.conversation_id),
    ):
        with pytest.raises(TcpTlsReservationDenied, match="worker_owner_lost"):
            wrong.reserve(call)
    for wrong in (
        replace(call, authorization_id=_approved_call(other).authorization_id),
        replace(call, host="other.example.test"), replace(call, port=444), replace(call, tls=False),
    ):
        with pytest.raises(TcpTlsReservationDenied, match="authorization_required"):
            owner.reserve(wrong)

    # The approved canonical target can match, but different supplied arguments
    # (including a reapproved ID) are still a conflict for the same logical call.
    call = replace(call, host="Svc.Example.TEST.")
    reservation = owner.reserve(call)
    for conflict in (
        replace(call, call_id="other"), replace(call, call_index=1), replace(call, host="svc.example.test"),
        replace(call, authorization_id=_approved_call(owner).authorization_id),
    ):
        for access in (owner.reserve, owner.reconcile):
            with pytest.raises(TcpTlsReservationDenied, match="call_identity_conflict"):
                access(conflict)
    owner.begin(call, reservation)


@pytest.mark.parametrize("stop", ["expiry", "revoke", "cancel"])
def test_stopped_reservations_are_never_usable_or_reissued(probe_db, stop):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    receipt = owner.reserve(call)
    if stop == "expiry":
        # Age the reservation clock inputs without a wall-clock sleep.
        _age_attempts(probe_db, seconds=10)
        denial = "reservation_expired"
    elif stop == "revoke":
        assert revoke_approval(probe_db, owner.conversation_id, "tcp-tls", call.authorization_id)
        denial = "authorization_required"
    else:
        assert cancel_turn(probe_db, owner.conversation_id, owner.turn_id)["status"] == "cancelling"
        denial = "turn_not_active"
    with pytest.raises(TcpTlsReservationDenied, match=denial):
        owner.begin(call, receipt)
    assert owner.reconcile(call).state == "stopped"
    with pytest.raises(TcpTlsReservationDenied, match="call_already_reserved|turn_not_active"):
        owner.reserve(call)


def test_interrupted_begin_is_unknown_and_same_turn_replacement_cannot_resend(probe_db):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    later = replace(call, call_id="later", call_index=1)
    with pytest.raises(TcpTlsReservationDenied, match="concurrency_limit_exhausted"):
        owner.reserve(later)

    replacement = replace(owner, attempt_id=uuid4(), worker_run_id=uuid4())
    with probe_db.connection() as conn:
        # The supervisor writes proof of exit; recovery continues the same Turn.
        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=1,reconciled_at=now() WHERE id=%s",
                     (owner.worker_run_id,))
        conn.execute("INSERT INTO worker_runs (id) VALUES (%s)", (replacement.worker_run_id,))
        conn.execute("UPDATE turns SET attempt_id=%s,worker_run_id=%s,recovery_count=1,recovered_run_id=%s WHERE id=%s",
                     (replacement.attempt_id, replacement.worker_run_id, owner.worker_run_id, owner.turn_id))
    with pytest.raises(TcpTlsReservationDenied, match="worker_owner_lost"):
        owner.complete(call, receipt, {"status": "succeeded"})
    assert replacement.reconcile(call).state == "unknown"
    with pytest.raises(TcpTlsReservationDenied, match="call_already_reserved"):
        replacement.reserve(call)
    with pytest.raises(TcpTlsReservationDenied, match="reservation_not_usable"):
        replacement.begin(call, receipt)
    assert replacement.reconcile(later).state == "missing"
    with pytest.raises(TcpTlsReservationDenied, match="recovered_call_not_admissible"):
        replacement.reserve(later)


def test_parallel_reservations_for_distinct_approved_targets_share_one_slot(probe_db):
    owner = _claim_turn(probe_db)
    calls = (_approved_call(owner),
             _approved_call(owner, host="other.example.test", call_id="other", index=1))
    barrier = Barrier(2, timeout=5)

    def reserve(call):
        barrier.wait()
        try:
            owner.reserve(call)
        except TcpTlsReservationDenied as exc:
            return exc.code
        return "reserved"

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(reserve, calls)) == ["concurrency_limit_exhausted", "reserved"]


def _age_attempts(pool, *, seconds=2):
    with pool.connection() as conn:
        conn.execute("UPDATE conversation_tcp_tls_reservations "
                     "SET reserved_at=reserved_at-make_interval(secs=>%s),"
                     "expires_at=expires_at-make_interval(secs=>%s)", (seconds, seconds))


def _finish(owner, call):
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    owner.complete(call, receipt, {"status": "failed", "error_code": "stub_failure"})


def test_quotas_follow_conversation_and_target_across_turns_and_reapproval(probe_db):
    first = _claim_turn(probe_db)
    original = _approved_call(first)
    _finish(first, original)
    assert revoke_approval(probe_db, first.conversation_id, "tcp-tls", original.authorization_id)
    assert first.reconcile(original).state == "completed"
    assert cancel_turn(probe_db, first.conversation_id, first.turn_id)["status"] == "cancelling"
    with probe_db.connection() as conn:
        conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s", (first.turn_id,))
    current = _claim_turn(probe_db, first.conversation_id, worker=first.worker_run_id)
    # TLS does not partition the host:port budget. Neither a different Turn
    # nor a new grant changes the target or conversation pacing clocks.
    same_target = _approved_call(current, tls=False)
    other_target = _approved_call(current, host="other.example.test", call_id="other", index=1)
    with pytest.raises(TcpTlsReservationDenied, match="^frequency_limit_exhausted$"):
        current.reserve(same_target)
    with pytest.raises(TcpTlsReservationDenied, match="^conversation_frequency_limit_exhausted$"):
        current.reserve(other_target)
    _age_attempts(probe_db)
    for number in (1, 2):
        _finish(current, replace(same_target, model_turn=number))
        _age_attempts(probe_db)
    with pytest.raises(TcpTlsReservationDenied, match="^attempt_limit_exhausted$"):
        current.reserve(replace(same_target, model_turn=3))
    for number in (1, 2, 3):
        _finish(current, replace(other_target, model_turn=number))
        _age_attempts(probe_db)
    with pytest.raises(TcpTlsReservationDenied, match="^conversation_attempt_limit_exhausted$"):
        current.reserve(_approved_call(current, host="third.example.test", call_id="third", index=2))
    independent = _claim_turn(probe_db, worker=current.worker_run_id)
    _finish(independent, _approved_call(independent))

