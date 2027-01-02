"""Private mapping provenance carried by the exact visible trajectory member."""
from __future__ import annotations

from hashlib import sha256
import json
from typing import Any
from uuid import UUID

from faultlens.context.turn_trajectory import TurnTrajectory, observation_connection, replay_trajectory
from faultlens.tools.observation import ObservationSnapshot


def _digest(*parts: str) -> str:
    return sha256(json.dumps(parts, ensure_ascii=True, separators=(",", ":")).encode()).hexdigest()


def observation_proof(snapshot: ObservationSnapshot, *, turn_id: str, step_seq: int,
                      model_turn: int, body: str) -> dict[str, Any] | None:
    outcome = json.loads(body)
    if (snapshot.result.get("status") != "success" or snapshot.result.get("completeness") != "complete"
            or outcome.get("status") != "success" or outcome.get("truncated")):
        return None
    identifiers = {snapshot.target, snapshot.query}
    if snapshot.source == "tempo" and snapshot.target.startswith("trace:"):
        identifiers.add(snapshot.target.removeprefix("trace:"))
    if snapshot.source in {"loki", "prometheus"} and snapshot.target.startswith("label_values:"):
        identifiers.add(snapshot.target.removeprefix("label_values:"))
    return {"turn_id": turn_id, "step_seq": step_seq, "model_turn": model_turn, "body": _digest(body),
            "matches": sorted(_digest(snapshot.source, snapshot.connection_id, value)
                              for value in identifiers if value is not None)}


def visible_proofs(messages: list[dict[str, Any]]) -> tuple[dict[str, Any], ...]:
    """Run on the final tools-enabled request, before internal fields are stripped."""
    proofs = []
    for message in messages:
        member = message.get("trajectory_position")
        proof = message.get("observation_proof")
        body = message.get("content")
        if (message.get("role") != "tool" or not isinstance(proof, dict) or not isinstance(body, str)
                or member != (proof.get("turn_id"), proof.get("step_seq")) or proof.get("body") != _digest(body)
                or type(proof.get("step_seq")) is not int or proof["step_seq"] < 1
                or type(proof.get("model_turn")) is not int or proof["model_turn"] < 1
                or message.get("trajectory_round") != proof.get("model_turn")
                or not isinstance(proof.get("turn_id"), str) or not isinstance(proof.get("matches"), list)
                or not 1 <= len(proof["matches"]) <= 3
                or any(not isinstance(item, str) or len(item) != 64 for item in proof["matches"])):
            continue
        try:
            UUID(proof["turn_id"])
            outcome = json.loads(body)
        except (ValueError, RecursionError):
            continue
        if (isinstance(outcome, dict) and outcome.get("status") == "success" and outcome.get("requeried") is True
                and outcome.get("completeness") == "complete" and not outcome.get("truncated")):
            proofs.append(proof)
    return tuple(proofs)


def archive_proves(trajectory: TurnTrajectory, *, turn_id: UUID, source: str, connection: str,
                   identifier: str, step_seq: int, before_round: int) -> bool:
    """An exact, complete member still attests the version's stored identifier."""
    tag = observation_connection(source, connection)
    results = [message for message in replay_trajectory(0, trajectory, turn_id=str(turn_id))
               if message.get("observation_connection") == tag
               and isinstance(message.get("trajectory_tool"), str)
               and message["trajectory_tool"].startswith(source + "_")]
    return any(proof_turn == turn_id and step == step_seq and round_number < before_round
               for proof_turn, round_number, step in matching_proofs(visible_proofs(results), source, connection, identifier))


def matching_proofs(proofs: tuple[dict[str, Any], ...], source: str, connection: str,
                    identifier: str) -> list[tuple[UUID, int, int]]:
    digest = _digest(source, connection, identifier)
    return [(UUID(proof["turn_id"]), proof["model_turn"], proof["step_seq"])
            for proof in reversed(proofs) if digest in proof["matches"]]
