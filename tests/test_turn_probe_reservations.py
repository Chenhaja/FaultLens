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
from faultlens.http_health_spec import HttpHealthSpec
from faultlens.persistence.postgres.http_health_reservations import (
    HttpHealthCall, HttpHealthReservationDenied, PostgresHttpHealthReservations,
)
from faultlens.persistence.postgres.probe_approvals import create_http_health, create_tcp_tls, revoke_approval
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

    owner.admit_dispatch(call, reservation)
    result = {"status": "succeeded", "outcome": "handshake_verified", "network_view": "worker"}
    owner.complete(call, reservation, result)
    replay = owner.reconcile(call)
    assert (replay.state, replay.result) == ("completed", result)
    with pytest.raises(TcpTlsReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, reservation)
    with pytest.raises(TcpTlsReservationDenied, match="call_already_reserved"):
        owner.reserve(call)


def test_tcp_tls_final_admission_allows_exactly_one_contender_after_begin(probe_db):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    receipt = owner.reserve(call)
    with pytest.raises(TcpTlsReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, receipt)
    owner.begin(call, receipt)

    barrier = Barrier(2, timeout=5)

    def contend():
        barrier.wait()
        try:
            owner.admit_dispatch(call, receipt)
        except TcpTlsReservationDenied as exc:
            return exc.code, 0
        return "admitted", 1  # Inert counter; no transport exists at this seam.

    with ThreadPoolExecutor(max_workers=2) as executor:
        contenders = [executor.submit(contend) for _ in range(2)]
        assert sorted(future.result(timeout=10) for future in contenders) == [
            ("admitted", 1), ("reservation_not_usable", 0),
        ]
    assert owner.reconcile(call).state == "in_progress"


@pytest.mark.parametrize("begun_before_upgrade", [False, True])
def test_tcp_tls_prefence_receipt_can_settle_but_cannot_gain_admission(probe_db, begun_before_upgrade):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    receipt = owner.reserve(call)
    # Simulate a row written by the old code, which did not set an admission marker.
    with probe_db.connection() as conn:
        conn.execute("UPDATE conversation_tcp_tls_reservations SET dispatch_state=NULL WHERE id=%s", (receipt,))
        if begun_before_upgrade:
            conn.execute(
                "UPDATE conversation_tcp_tls_reservations SET state='started',started_at=clock_timestamp() WHERE id=%s",
                (receipt,),
            )
    if not begun_before_upgrade:
        owner.begin(call, receipt)
    with pytest.raises(TcpTlsReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, receipt)
    result = {"status": "succeeded", "outcome": "handshake_verified"}
    owner.complete(call, receipt, result)
    assert owner.reconcile(call).result == result


@pytest.mark.parametrize(("stop", "denial"), [
    ("revoke", "authorization_required"),
    ("cancel", "turn_not_active"),
    ("expiry", "reservation_expired"),
])
def test_tcp_tls_stopped_after_begin_has_no_final_admission(probe_db, stop, denial):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    if stop == "revoke":
        assert revoke_approval(probe_db, owner.conversation_id, "tcp-tls", call.authorization_id)
    elif stop == "cancel":
        assert cancel_turn(probe_db, owner.conversation_id, owner.turn_id)["status"] == "cancelling"
    else:
        _age_attempts(probe_db, seconds=10)

    effects = []
    with pytest.raises(TcpTlsReservationDenied, match=f"^{denial}$"):
        owner.admit_dispatch(call, receipt)
        effects.append("admitted")  # Test-only inert boundary, after the committed return.
    assert effects == []
    assert owner.reconcile(call).result is None
    with pytest.raises(TcpTlsReservationDenied, match="^call_already_reserved$|^turn_not_active$"):
        owner.reserve(call)


def test_tcp_tls_final_admission_requires_the_exact_begun_receipt_and_claim(probe_db):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    with pytest.raises(TcpTlsReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, uuid4())
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    for changed in (
        replace(call, call_id="different"), replace(call, call_index=1), replace(call, tls=False),
        replace(call, port=444), replace(call, host="other.example.test"),
        replace(call, authorization_id=uuid4()),
    ):
        with pytest.raises(TcpTlsReservationDenied, match="^call_identity_conflict$"):
            owner.admit_dispatch(changed, receipt)
    with pytest.raises(TcpTlsReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, uuid4())
    for stale in (replace(owner, attempt_id=uuid4()), replace(owner, worker_run_id=uuid4())):
        with pytest.raises(TcpTlsReservationDenied, match="^worker_owner_lost$"):
            stale.admit_dispatch(call, receipt)
    owner.admit_dispatch(call, receipt)


@pytest.mark.parametrize(("tls", "outcome"), [(False, "connected"), (True, "TLSv1.3")])
def test_tcp_tls_replays_an_established_connectivity_summary(probe_db, tls, outcome):
    owner = _claim_turn(probe_db)
    call = replace(_approved_call(owner, tls=tls), host="Svc.Example.TEST.")
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    summary = {
        "status": "succeeded", "outcome": outcome, "network_view": "worker",
        "host": "svc.example.test", "port": 443, "tls": tls,
        "pinned_address": "2001:db8::1", "observed_at": "2026-12-29T12:00:00.123456+00:00",
    }
    owner.complete(call, receipt, summary)
    assert owner.reconcile(call).result == summary


def test_tcp_tls_rejects_raw_exchange_and_keeps_receipt_usable_for_a_safe_summary(probe_db):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    failed = {"status": "failed", "error_code": "tls_read_limit_exceeded", "network_view": "worker"}

    for raw in (
        {"data": "raw exchange"}, {"body": "raw body"}, {"certificate": "raw cert"},
        {"headers": {"content-type": "raw header"}}, {"error_code": "unclassified_peer_text"},
        {"error_code": "x" * 1024}, {"outcome": {"certificate": "raw cert"}}, {"outcome": "x" * 1024},
        {"observed_at": "raw text"}, {"observed_at": "x" * 1024}, {"pinned_address": "raw text"},
        {"host": "other.example.test"}, {"port": 444}, {"port": 443.0}, {"tls": False}, {"tls": 1},
        {"network_view": "other"}, {"returned_after_cancel": False}, {"used_for_analysis": True},
        {"status": "running"},
    ):
        with pytest.raises(TcpTlsReservationDenied, match="^invalid_probe_result$"):
            owner.complete(call, receipt, failed | raw)
        pending = owner.reconcile(call)
        assert (pending.state, pending.result) == ("in_progress", None)

    owner.complete(call, receipt, failed)
    completed = owner.reconcile(call)
    assert (completed.state, completed.result) == ("completed", failed)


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


@pytest.mark.parametrize("completed_before_cancel", [False, True])
def test_tcp_tls_cancelling_turn_never_reconciles_a_deliverable_result(probe_db, completed_before_cancel):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    owner.admit_dispatch(call, receipt)
    result = {"status": "succeeded", "outcome": "handshake_verified", "network_view": "worker"}
    if completed_before_cancel:
        owner.complete(call, receipt, result)
    assert cancel_turn(probe_db, owner.conversation_id, owner.turn_id)["status"] == "cancelling"
    with pytest.raises(TcpTlsReservationDenied, match="^worker_owner_lost$"):
        replace(owner, attempt_id=uuid4()).complete(call, receipt, result)
    if not completed_before_cancel:
        owner.complete(call, receipt, result)  # A live late completion is audit-only.
    with pytest.raises(TcpTlsReservationDenied, match="^reservation_not_usable$"):
        owner.complete(call, receipt, result)
    cancelled = owner.reconcile(call)
    assert (cancelled.state, cancelled.result) == ("cancelled", None)
    with pytest.raises(TcpTlsReservationDenied, match="^turn_not_active$"):
        owner.admit_dispatch(call, receipt)
    with pytest.raises(TcpTlsReservationDenied, match="^turn_not_active$"):
        owner.begin(call, receipt)
    with pytest.raises(TcpTlsReservationDenied, match="^turn_not_active$"):
        owner.reserve(replace(call, model_turn=2))


@pytest.mark.parametrize("admitted_before_exit", [False, True])
def test_interrupted_start_is_unknown_and_same_turn_replacement_cannot_resend(probe_db, admitted_before_exit):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    if admitted_before_exit:
        owner.admit_dispatch(call, receipt)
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
    with pytest.raises(TcpTlsReservationDenied, match="^worker_owner_lost$"):
        owner.admit_dispatch(call, receipt)
    with pytest.raises(TcpTlsReservationDenied, match="^reservation_not_usable$"):
        replacement.admit_dispatch(call, receipt)
    unknown = replacement.reconcile(call)
    assert (unknown.state, unknown.result) == ("unknown", None)
    with pytest.raises(TcpTlsReservationDenied, match="^reservation_not_usable$"):
        replacement.admit_dispatch(call, receipt)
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
    # Advance ledger clock inputs, not process time; assertions use the public seam.
    with pool.connection() as conn:
        conn.execute("UPDATE conversation_tcp_tls_reservations "
                     "SET reserved_at=reserved_at-make_interval(secs=>%s),"
                     "expires_at=expires_at-make_interval(secs=>%s),"
                     "started_at=started_at-make_interval(secs=>%s)", (seconds, seconds, seconds))


@pytest.mark.parametrize("same_target", [True, False])
def test_tcp_tls_delayed_begin_does_not_collapse_pacing(probe_db, same_target):
    owner = _claim_turn(probe_db)
    call = _approved_call(owner)
    if same_target:
        next_call = replace(call, model_turn=2)
        denial = "frequency_limit_exhausted"
    else:
        next_call = _approved_call(owner, host="other.example.test", call_id="other", index=1)
        denial = "conversation_frequency_limit_exhausted"
    receipt = owner.reserve(call)
    _age_attempts(probe_db)  # The reservation is still usable, but its pacing interval has elapsed.
    owner.begin(call, receipt)
    owner.complete(call, receipt, {"status": "failed", "error_code": "connection_failed"})
    with pytest.raises(TcpTlsReservationDenied, match=f"^{denial}$"):
        owner.reserve(next_call)
    _age_attempts(probe_db)
    _finish(owner, next_call)


def _finish(owner, call):
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    owner.complete(call, receipt, {"status": "failed", "error_code": "connection_failed"})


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


def _claim_http_turn(pool, conversation=None, worker=None):
    owner = _claim_turn(pool, conversation, worker)
    return PostgresHttpHealthReservations(pool, owner.conversation_id, owner.turn_id,
                                          owner.attempt_id, owner.worker_run_id)


def _approved_http_call(owner, *, path="/ready", model_turn=1, call_id="health", index=0):
    spec = HttpHealthSpec.create(
        purpose="Check readiness", safety_confirmed=True, method="GET", scheme="https",
        host="health.example.test", port=443, path=path, parameters=(("region", "test"),),
        execution_view="worker", credential_ref=None,
    )
    approval = create_http_health(owner.pool, owner.conversation_id, spec)
    return HttpHealthCall(model_turn, call_id, index, approval["id"], approval["fingerprint"])


def test_http_health_final_admission_allows_only_one_contender_after_begin(probe_db):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    receipt = owner.reserve(call)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, receipt)
    owner.begin(call, receipt)

    barrier = Barrier(2, timeout=5)

    def contend():
        barrier.wait()
        try:
            owner.admit_dispatch(call, receipt)
        except HttpHealthReservationDenied as exc:
            return exc.code, 0
        return "admitted", 1  # Test-only counter; not a probe effect.

    with ThreadPoolExecutor(max_workers=2) as executor:
        contenders = [executor.submit(contend) for _ in range(2)]
        results = [future.result(timeout=10) for future in contenders]
    assert sorted(results) == [("admitted", 1), ("reservation_not_usable", 0)]
    pending = owner.reconcile(call)
    assert (pending.state, pending.result) == ("in_progress", None)


@pytest.mark.parametrize(("stop", "denial"), [
    ("revoke", "authorization_revoked"),
    ("cancel", "turn_not_active"),
    ("expiry", "reservation_expired"),
])
def test_http_health_cannot_admit_a_begun_call_after_its_fence_closes(probe_db, stop, denial):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    if stop == "revoke":
        assert revoke_approval(probe_db, owner.conversation_id, "http-health", call.authorization_id)
    elif stop == "cancel":
        assert cancel_turn(probe_db, owner.conversation_id, owner.turn_id)["status"] == "cancelling"
    else:
        _age_http_attempts(probe_db, seconds=10)

    with pytest.raises(HttpHealthReservationDenied, match=f"^{denial}$"):
        owner.admit_dispatch(call, receipt)
    pending = owner.reconcile(call)
    assert (pending.state, pending.result) == ("in_progress", None)
    result = {"status": "succeeded", "status_code": 204}
    owner.complete(call, receipt, result)
    settled = owner.reconcile(call)
    if stop == "cancel":
        assert (settled.state, settled.result) == ("cancelled", None)
    else:
        assert (settled.state, settled.result) == ("completed", result)


def test_http_health_contended_grant_times_out_without_consuming_the_receipt(probe_db):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    with ThreadPoolExecutor(max_workers=1) as executor:
        with probe_db.connection() as blocker:
            blocker.execute(
                "SELECT id FROM conversation_http_health_authorizations WHERE id=%s FOR UPDATE",
                (call.authorization_id,),
            )
            attempt = executor.submit(owner.admit_dispatch, call, receipt)
            with pytest.raises(psycopg.errors.LockNotAvailable):
                attempt.result(timeout=3)
    owner.admit_dispatch(call, receipt)


def test_http_health_final_admission_requires_the_exact_begun_receipt_and_claim(probe_db):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, uuid4())
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    for changed in (
        replace(call, call_id="other"), replace(call, call_index=1),
        replace(call, fingerprint=_approved_http_call(owner, path="/other").fingerprint),
        replace(call, authorization_id=_approved_http_call(owner).authorization_id),
    ):
        with pytest.raises(HttpHealthReservationDenied, match="^call_identity_conflict$"):
            owner.admit_dispatch(changed, receipt)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(replace(call, model_turn=2), receipt)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, uuid4())
    other = _claim_http_turn(probe_db, worker=owner.worker_run_id)
    for stale in (
        replace(owner, attempt_id=uuid4()), replace(owner, worker_run_id=uuid4()),
        replace(owner, conversation_id=other.conversation_id), replace(owner, turn_id=other.turn_id),
    ):
        with pytest.raises(HttpHealthReservationDenied, match="^worker_owner_lost$"):
            stale.admit_dispatch(call, receipt)
    owner.admit_dispatch(call, receipt)


@pytest.mark.parametrize("begun_before_upgrade", [False, True])
def test_http_health_prefence_receipt_can_settle_but_cannot_gain_admission(probe_db, begun_before_upgrade):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    receipt = owner.reserve(call)
    # Simulate a receipt from the pre-051 ledger; only fixture setup touches SQL.
    with probe_db.connection() as conn:
        conn.execute("UPDATE conversation_http_health_reservations SET dispatch_state=NULL WHERE id=%s", (receipt,))
        if begun_before_upgrade:
            conn.execute(
                "UPDATE conversation_http_health_reservations SET state='started',started_at=clock_timestamp() WHERE id=%s",
                (receipt,),
            )
    if not begun_before_upgrade:
        owner.begin(call, receipt)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, receipt)
    result = {"status": "succeeded", "status_code": 204}
    owner.complete(call, receipt, result)
    assert owner.reconcile(call).result == result


def test_http_health_persists_a_terminal_summary_without_reissuing_the_call(probe_db):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    assert owner.reconcile(call).state == "missing"
    receipt = owner.reserve(call)
    reserved = owner.reconcile(call)
    assert (reserved.state, reserved.result) == ("reserved", None)
    assert not hasattr(reserved, "receipt")
    owner.begin(call, receipt)
    assert owner.reconcile(call).state == "in_progress"
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.begin(call, receipt)
    safe_summary = {"status": "succeeded", "status_code": 204, "headers": {"content-type": "text/plain"},
                    "body_bytes": 0, "body_complete": True, "network_view": "worker"}
    owner.admit_dispatch(call, receipt)
    owner.complete(call, receipt, safe_summary)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.admit_dispatch(call, receipt)
    assert revoke_approval(probe_db, owner.conversation_id, "http-health", call.authorization_id)
    completed = owner.reconcile(call)
    assert (completed.state, completed.result) == ("completed", safe_summary)
    with pytest.raises(HttpHealthReservationDenied, match="^call_already_reserved$"):
        owner.reserve(call)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.complete(call, receipt, {"status": "failed"})


@pytest.mark.parametrize("admitted_before_exit", [False, True])
def test_http_health_recovery_is_read_only_even_when_the_ledger_is_missing(probe_db, admitted_before_exit):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    if admitted_before_exit:
        owner.admit_dispatch(call, receipt)
    replacement = replace(owner, attempt_id=uuid4(), worker_run_id=uuid4())
    with probe_db.connection() as conn:
        conn.execute("UPDATE worker_runs SET exited_at=now(),exit_code=1,reconciled_at=now() WHERE id=%s",
                     (owner.worker_run_id,))
        conn.execute("INSERT INTO worker_runs (id) VALUES (%s)", (replacement.worker_run_id,))
        conn.execute("UPDATE turns SET attempt_id=%s,worker_run_id=%s,recovery_count=1,recovered_run_id=%s WHERE id=%s",
                     (replacement.attempt_id, replacement.worker_run_id, owner.worker_run_id, owner.turn_id))

    with pytest.raises(HttpHealthReservationDenied, match="^worker_owner_lost$"):
        owner.complete(call, receipt, {"status": "succeeded"})
    with pytest.raises(HttpHealthReservationDenied, match="^worker_owner_lost$"):
        owner.reconcile(call)
    with pytest.raises(HttpHealthReservationDenied, match="^worker_owner_lost$"):
        owner.admit_dispatch(call, receipt)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        replacement.admit_dispatch(call, receipt)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        replacement.begin(call, receipt)
    interrupted = replacement.reconcile(call)
    assert (interrupted.state, interrupted.result) == ("unknown", None)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        replacement.admit_dispatch(call, receipt)
    with pytest.raises(HttpHealthReservationDenied, match="^call_already_reserved$"):
        replacement.reserve(call)
    missing = replace(call, call_id="missing", call_index=1)
    assert replacement.reconcile(missing).state == "missing"
    with pytest.raises(HttpHealthReservationDenied, match="^recovered_call_not_admissible$"):
        replacement.reserve(missing)


@pytest.mark.parametrize("completed_before_cancel", [False, True])
def test_http_health_cancelled_turn_never_reconciles_a_deliverable_result(probe_db, completed_before_cancel):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    result = {"status": "succeeded", "status_code": 204}
    if completed_before_cancel:
        owner.complete(call, receipt, result)
    assert cancel_turn(probe_db, owner.conversation_id, owner.turn_id)["status"] == "cancelling"
    with pytest.raises(HttpHealthReservationDenied, match="^worker_owner_lost$"):
        replace(owner, attempt_id=uuid4()).complete(call, receipt, result)
    if not completed_before_cancel:
        owner.complete(call, receipt, result)  # A live late completion is audit-only.
    cancelled = owner.reconcile(call)
    assert (cancelled.state, cancelled.result) == ("cancelled", None)
    with pytest.raises(HttpHealthReservationDenied, match="^turn_not_active$"):
        owner.begin(call, receipt)
    with pytest.raises(HttpHealthReservationDenied, match="^turn_not_active$"):
        owner.reserve(replace(call, model_turn=2))


def _age_http_attempts(pool, *, seconds=2):
    # Advance ledger clock inputs, not process time; assertions use the public seam.
    with pool.connection() as conn:
        conn.execute("UPDATE conversation_http_health_reservations "
                     "SET reserved_at=reserved_at-make_interval(secs=>%s),"
                     "expires_at=expires_at-make_interval(secs=>%s),"
                     "started_at=started_at-make_interval(secs=>%s)", (seconds, seconds, seconds))


def test_http_health_charges_stopped_calls_across_reapproval_and_turns(probe_db):
    first = _claim_http_turn(probe_db)
    original = _approved_http_call(first)
    receipt = first.reserve(original)
    assert revoke_approval(probe_db, first.conversation_id, "http-health", original.authorization_id)
    with pytest.raises(HttpHealthReservationDenied, match="^authorization_revoked$"):
        first.begin(original, receipt)
    assert first.reconcile(original).state == "stopped"
    assert cancel_turn(probe_db, first.conversation_id, first.turn_id)["status"] == "cancelling"
    with probe_db.connection() as conn:
        conn.execute("UPDATE turns SET status='cancelled' WHERE id=%s", (first.turn_id,))
    current = _claim_http_turn(probe_db, first.conversation_id, worker=first.worker_run_id)
    reapproved = _approved_http_call(current)
    other = _approved_http_call(current, path="/live")
    with pytest.raises(HttpHealthReservationDenied, match="^frequency_limit_exhausted$"):
        current.reserve(reapproved)
    with pytest.raises(HttpHealthReservationDenied, match="^conversation_frequency_limit_exhausted$"):
        current.reserve(other)

    for model_turn in (1, 2):
        _age_http_attempts(probe_db)
        _finish(current, replace(reapproved, model_turn=model_turn))
    _age_http_attempts(probe_db)
    with pytest.raises(HttpHealthReservationDenied, match="^attempt_limit_exhausted$"):
        current.reserve(replace(reapproved, model_turn=3))
    for model_turn in (3, 4, 5):
        _finish(current, replace(other, model_turn=model_turn))
        _age_http_attempts(probe_db)
    with pytest.raises(HttpHealthReservationDenied, match="^conversation_attempt_limit_exhausted$"):
        current.reserve(_approved_http_call(current, path="/startup", model_turn=6))

    independent = _claim_http_turn(probe_db, worker=current.worker_run_id)
    _finish(independent, _approved_http_call(independent))


def test_http_health_rejects_a_raw_exchange_without_poisoning_the_terminal_summary(probe_db):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    receipt = owner.reserve(call)
    owner.begin(call, receipt)
    processed = {"status": "succeeded", "status_code": 200, "headers": {"content-type": "[REDACTED]"}}
    for raw in (
        {"status": "running"}, processed | {"body": "raw response"},
        processed | {"headers": {"set-cookie": "not approved for retention"}},
        processed | {"status_code": {"body": "not a summary field"}},
    ):
        with pytest.raises(HttpHealthReservationDenied, match="^invalid_probe_result$"):
            owner.complete(call, receipt, raw)
    assert owner.reconcile(call).state == "in_progress"
    owner.complete(call, receipt, processed)
    assert owner.reconcile(call).result == processed


def test_http_health_fences_the_exact_grant_and_both_logical_call_keys(probe_db):
    owner = _claim_http_turn(probe_db)
    other = _claim_http_turn(probe_db, worker=owner.worker_run_id)
    call = _approved_http_call(owner)
    for wrong_owner in (
        replace(owner, conversation_id=other.conversation_id), replace(owner, turn_id=other.turn_id),
        replace(owner, attempt_id=uuid4()), replace(owner, worker_run_id=uuid4()),
    ):
        with pytest.raises(HttpHealthReservationDenied, match="^worker_owner_lost$"):
            wrong_owner.reserve(call)
    for wrong_call in (
        replace(call, authorization_id=_approved_http_call(other).authorization_id),
        replace(call, fingerprint=_approved_http_call(owner, path="/other").fingerprint),
        replace(call, authorization_id=uuid4()),
    ):
        with pytest.raises(HttpHealthReservationDenied, match="^authorization_required$"):
            owner.reserve(wrong_call)

    receipt = owner.reserve(call)
    for conflict in (
        replace(call, call_id="other"), replace(call, call_index=1),
        replace(call, fingerprint="0" * 64),
        replace(call, authorization_id=_approved_http_call(owner).authorization_id),
    ):
        for access in (owner.reserve, owner.reconcile):
            with pytest.raises(HttpHealthReservationDenied, match="^call_identity_conflict$"):
                access(conflict)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_not_usable$"):
        owner.begin(call, uuid4())
    owner.begin(call, receipt)


def test_http_health_competing_targets_share_one_slot_and_expiry_cannot_restart_a_call(probe_db):
    owner = _claim_http_turn(probe_db)
    calls = (_approved_http_call(owner), _approved_http_call(owner, path="/other", call_id="other", index=1))
    barrier = Barrier(2, timeout=5)

    def reserve(call):
        barrier.wait()
        try:
            return owner.reserve(call)
        except HttpHealthReservationDenied as exc:
            return exc.code

    with ThreadPoolExecutor(max_workers=2) as executor:
        receipts = list(executor.map(reserve, calls))
    assert receipts.count("concurrency_limit_exhausted") == 1
    loser = receipts.index("concurrency_limit_exhausted")
    winner = 1 - loser
    _age_http_attempts(probe_db, seconds=10)
    with pytest.raises(HttpHealthReservationDenied, match="^reservation_expired$"):
        owner.begin(calls[winner], receipts[winner])
    assert owner.reconcile(calls[winner]).state == "stopped"
    with pytest.raises(HttpHealthReservationDenied, match="^call_already_reserved$"):
        owner.reserve(calls[winner])
    _finish(owner, calls[loser])


def test_http_health_delayed_begin_does_not_collapse_pacing(probe_db):
    owner = _claim_http_turn(probe_db)
    call = _approved_http_call(owner)
    receipt = owner.reserve(call)
    _age_http_attempts(probe_db)  # Simulate work between reserve and begin; the receipt remains usable.
    owner.begin(call, receipt)
    owner.complete(call, receipt, {"status": "failed", "error_code": "stub_failure"})
    with pytest.raises(HttpHealthReservationDenied, match="^frequency_limit_exhausted$"):
        owner.reserve(replace(call, model_turn=2))
    with pytest.raises(HttpHealthReservationDenied, match="^conversation_frequency_limit_exhausted$"):
        owner.reserve(_approved_http_call(owner, path="/other", model_turn=2))
