from __future__ import annotations

import json
import threading
from http import HTTPStatus
from pathlib import Path
from urllib import request

import pytest

from council.db import init_db
from council.server import CouncilRuntime, build_server


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "council.db"
    init_db(path)
    return path


@pytest.fixture
def server_runtime(db_path: Path):
    try:
        server, runtime = build_server(db_path, host="127.0.0.1", port=0)
    except PermissionError as exc:
        pytest.skip(f"socket bind not permitted in sandbox: {exc}")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_port}"
    try:
        yield base_url, runtime
    finally:
        server.shutdown()
        thread.join(timeout=2)
        server.server_close()
        runtime.close()


def _proposal(*, risk: str = "medium", proposer: str = "agent:planner") -> dict[str, object]:
    return {
        "title": "Use PostgreSQL for user store",
        "risk_level": risk,
        "proposer": proposer,
        "proposal": {
            "assumptions": ["Team has PostgreSQL expertise"],
            "evidence_ids": ["mem_001", "mem_002"],
            "risks": ["Migration complexity"],
            "trade_offs": ["Lose MongoDB flexibility"],
            "rollback_plan": "Revert to SQLite",
            "implementation_steps": ["Create schema", "Migrate data"],
        },
    }


def _propose(runtime: CouncilRuntime, **overrides: object) -> str:
    payload = _proposal()
    payload.update(overrides)
    status_code, body = runtime.handle_tool_request("/propose_decision", payload)
    assert status_code == HTTPStatus.CREATED
    return str(body["decision_id"])


def test_propose_decision_status_is_proposed(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        status_code, body = runtime.handle_tool_request("/propose_decision", _proposal(risk="low"))
    finally:
        runtime.close()

    assert status_code == HTTPStatus.CREATED
    assert body["decision_id"].startswith("dec_")
    assert body["status"] == "proposed"
    assert body["risk_level"] == "high"


def test_review_decision_status_is_under_review(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        decision_id = _propose(runtime)
        status_code, body = runtime.handle_tool_request("/review_decision", {"decision_id": decision_id})
    finally:
        runtime.close()

    assert status_code == HTTPStatus.OK
    assert body["status"] == "under_review"
    assert body["review_deadline"] is not None


def test_ratify_decision_status_is_ratified(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        decision_id = _propose(runtime)
        runtime.handle_tool_request("/review_decision", {"decision_id": decision_id})
        runtime.handle_tool_request(
            "/submit_review",
            {
                "decision_id": decision_id,
                "reviewer": "agent:codex",
                "position": "approve",
                "reasoning": "Rollback plan and staged migration make this acceptable.",
            },
        )
        status_code, body = runtime.handle_tool_request(
            "/ratify_decision",
            {
                "decision_id": decision_id,
                "ratified_by": "human:maki",
                "rationale": "Team consensus after review",
                "review_addressal": "Addressed migration risk with rollback plan",
            },
        )
    finally:
        runtime.close()

    assert status_code == HTTPStatus.OK
    assert body["status"] == "ratified"


def test_veto_decision_status_is_revoked(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        decision_id = _propose(runtime, risk_level="low")
        status_code, body = runtime.handle_tool_request(
            "/veto_decision",
            {
                "decision_id": decision_id,
                "vetoed_by": "human:maki",
                "reason": "Insufficient evidence",
            },
        )
    finally:
        runtime.close()

    assert status_code == HTTPStatus.OK
    assert body["status"] == "revoked"


def test_low_self_ratify_can_skip_under_review(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        decision_id = _propose(
            runtime,
            risk_level="low",
            proposal={"assumptions": ["local only"], "risks": [], "rollback_plan": "undo config"},
        )
        status_code, body = runtime.handle_tool_request(
            "/ratify_decision",
            {
                "decision_id": decision_id,
                "ratified_by": "agent:planner",
                "rationale": "Low risk local config choice",
                "review_addressal": "No independent review required",
            },
        )
    finally:
        runtime.close()

    assert status_code == HTTPStatus.OK
    assert body["status"] == "ratified"


def test_medium_or_higher_requires_proposer_ratifier_separation(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        decision_id = _propose(runtime, risk_level="medium")
        runtime.handle_tool_request("/review_decision", {"decision_id": decision_id})
        status_code, body = runtime.handle_tool_request(
            "/ratify_decision",
            {
                "decision_id": decision_id,
                "ratified_by": "agent:planner",
                "rationale": "Self approval should fail",
                "review_addressal": "None",
            },
        )
    finally:
        runtime.close()

    assert status_code == HTTPStatus.BAD_REQUEST
    assert body["error"]["category"] == "INVALID_ARGUMENT"
    assert "separation of duties" in body["error"]["message"]


def test_high_or_higher_requires_review_before_ratify(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        decision_id = _propose(runtime, risk_level="high")
        runtime.handle_tool_request("/review_decision", {"decision_id": decision_id})
        status_code, body = runtime.handle_tool_request(
            "/ratify_decision",
            {
                "decision_id": decision_id,
                "ratified_by": "human:maki",
                "rationale": "No review yet",
                "review_addressal": "None",
            },
        )
    finally:
        runtime.close()

    assert status_code == HTTPStatus.BAD_REQUEST
    assert body["error"]["category"] == "INVALID_ARGUMENT"
    assert "independent review" in body["error"]["message"]


def test_submit_review_requires_independent_reviewer(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        decision_id = _propose(runtime)
        status_code, body = runtime.handle_tool_request(
            "/submit_review",
            {
                "decision_id": decision_id,
                "reviewer": "agent:planner",
                "position": "conditional_approve",
                "reasoning": "Acceptable if migration is staged",
                "risk_categories": ["reversibility", "cost"],
                "evidence_ids": ["mem_003"],
            },
        )
    finally:
        runtime.close()

    assert status_code == HTTPStatus.BAD_REQUEST
    assert body["error"]["category"] == "INVALID_ARGUMENT"
    assert "independent" in body["error"]["message"]


def test_get_decision_returns_reviews(server_runtime) -> None:
    base_url, runtime = server_runtime
    decision_id = _propose(runtime)
    runtime.handle_tool_request(
        "/submit_review",
        {
            "decision_id": decision_id,
            "reviewer": "agent:codex",
            "position": "conditional_approve",
            "reasoning": "Acceptable if migration is staged",
            "risk_categories": ["reversibility"],
            "evidence_ids": ["mem_003"],
        },
    )

    with request.urlopen(f"{base_url}/decision/{decision_id}", timeout=2) as response:
        body = json.loads(response.read().decode("utf-8"))

    assert body["decision_id"] == decision_id
    assert body["reviews"][0]["reviewer_principal_id"] == "agent:codex"


def test_list_decisions_filters_status_and_risk(server_runtime) -> None:
    base_url, runtime = server_runtime
    decision_id = _propose(runtime)

    with request.urlopen(f"{base_url}/decisions?status=proposed&risk_level=high", timeout=2) as response:
        body = json.loads(response.read().decode("utf-8"))

    assert [decision["decision_id"] for decision in body["decisions"]] == [decision_id]
