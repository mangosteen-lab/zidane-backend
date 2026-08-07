"""The audit log: coverage, redaction, and attribution."""
from __future__ import annotations

import httpx
import pytest

from app.api.audit_mw import action_for
from app.core.audit import ACTOR_LLM, AuditLog, AuditRepository, content_sha, redact
from app.core.chat import ChatAgent, ChatRecord
from app.core.llm.provider import LLMResult, StubProvider, ToolCall
from app.dependencies import set_container
from app.main import create_app

# ------------------------------------------------------------------- naming

def test_action_names_come_from_the_route_template_not_the_path():
    """An id in the action field would make the log unaggregatable."""
    assert action_for("POST", "/api/v1/workflows/{workflow_id}/run") == "workflow.run"
    assert action_for("PATCH", "/api/v1/agents/{agent_id}") == "agent.update"
    assert action_for("DELETE", "/api/v1/scripts/{script_id}") == "script.delete"
    assert action_for("POST", "/api/v1/hubs/{hub_id}/import") == "hub.import"
    assert action_for("POST", "/api/v1/config-maps") == "config_map.create"
    assert action_for("POST", "/api/v1/skills/{skill_id}/plan/approve") == \
        "skill.plan.approve"


# ---------------------------------------------------------------- redaction

def test_redaction_drops_sensitive_values_at_any_depth():
    """The audit log is read by more people than the resources it describes."""
    payload = {
        "name": "prod",
        "password": "hunter2",
        "nested": {"api_key": "sk-live-abc", "safe": "keep me"},
        "list": [{"token": "zdn_secret"}, {"ok": 1}],
    }
    cleaned = redact(payload)
    assert cleaned["name"] == "prod"
    assert cleaned["password"] == "***"
    assert cleaned["nested"]["api_key"] == "***"
    assert cleaned["nested"]["safe"] == "keep me"
    assert cleaned["list"][0]["token"] == "***"
    assert "hunter2" not in str(cleaned)
    assert "sk-live-abc" not in str(cleaned)


def test_redaction_matches_substrings_of_key_names():
    cleaned = redact({"github_token": "x", "webhook_secret": "y", "MY_PASSWORD": "z"})
    assert set(cleaned.values()) == {"***"}


def test_redaction_caps_payload_size():
    cleaned = redact({"blob": "x" * 100_000})
    assert len(cleaned["blob"]) < 5000


def test_content_sha_ignores_incidental_fields():
    """Otherwise every read-modify-write would look like a content change."""
    first = content_sha({"name": "a", "updated_at": 1, "dirty": True})
    second = content_sha({"name": "a", "updated_at": 999, "dirty": False})
    assert first == second
    assert content_sha({"name": "b"}) != first


# -------------------------------------------------------------- the writer

async def test_a_failing_repository_never_breaks_the_action(box):
    """An audit system that can take the service down gets turned off."""
    class Broken(AuditRepository):
        async def save(self, record):
            raise RuntimeError("mongo is down")

    log = AuditLog(Broken(None))
    assert await log.record(org_id="o1", action="workflow.run") is None


async def test_disabled_audit_writes_nothing(box):
    repo = AuditRepository(None)
    log = AuditLog(repo, enabled=False)
    await log.record(org_id="o1", action="workflow.run")
    assert await repo.count({}) == 0


async def test_before_and_after_hashes_prove_a_change(box, org_id):
    log = AuditLog(box.audit_records)
    record = await log.record(
        org_id=org_id, action="script.update", target_id="s1",
        before={"name": "a.sh", "content": "echo old"},
        after={"name": "a.sh", "content": "echo new"})
    assert record.before_sha and record.after_sha
    assert record.before_sha != record.after_sha


# ------------------------------------------------------ middleware coverage

@pytest.fixture
async def api(box):
    org = await box.orgs.create("audit-test")
    await box.users.create(org.org_id, "owner@example.com", "password-1234",
                           role="owner")
    await box.hubs.ensure_local_hub(org.org_id)
    set_container(box)
    transport = httpx.ASGITransport(app=create_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        payload = (await client.post("/api/v1/auth/login",
                                     json={"email": "owner@example.com",
                                           "password": "password-1234"})).json()
        client.headers["Authorization"] = f"Bearer {payload['access_token']}"
        yield {"client": client, "box": box, "org_id": org.org_id}


async def test_every_mutating_route_is_audited_without_being_asked(api):
    """Coverage is the point — hand-written calls miss the one route that matters."""
    client, box = api["client"], api["box"]
    await client.post("/api/v1/scripts",
                      json={"name": "a.sh", "content": "echo hi",
                            "script_type": "shell"})

    records = await box.audit_records.list_for_org(api["org_id"])
    entry = next(r for r in records if r.action == "script.create")
    assert entry.actor_label == "owner@example.com"
    assert entry.outcome == "ok"
    assert "POST" in entry.detail


async def test_reads_are_not_audited(api):
    client, box = api["client"], api["box"]
    await client.get("/api/v1/agents")
    await client.get("/api/v1/workflows")
    assert await box.audit_records.count({}) == 0


async def test_a_denied_action_is_recorded_as_denied(api):
    """The attempts that fail are the ones worth keeping."""
    client, box = api["client"], api["box"]
    created = await client.post("/api/v1/users",
                                json={"email": "viewer@example.com",
                                      "password": "password-1234", "role": "viewer"})
    viewer_id = created.json()["user_id"]

    token = box.token_service.create_access_token(viewer_id, api["org_id"], "viewer")
    denied = await client.post("/api/v1/scripts",
                               json={"name": "b.sh", "content": "x"},
                               headers={"Authorization": f"Bearer {token}"})
    assert denied.status_code == 403

    records = await box.audit_records.list_for_org(api["org_id"], action="script.create")
    assert [r.outcome for r in records] == ["denied"]


async def test_the_target_id_is_captured_from_the_path(api):
    client, box = api["client"], api["box"]
    script = (await client.post("/api/v1/scripts",
                                json={"name": "c.sh", "content": "x"})).json()
    await client.delete(f"/api/v1/scripts/{script['script_id']}")

    entry = next(r for r in await box.audit_records.list_for_org(api["org_id"])
                 if r.action == "script.delete")
    assert entry.target_id == script["script_id"]


async def test_noisy_validation_routes_are_skipped(api):
    client, box = api["client"], api["box"]
    await client.post("/api/v1/workflows/validate",
                      json={"workflow": {"name": "x", "steps": []}})
    await client.post("/api/v1/scripts/check",
                      json={"script_type": "python", "content": "x = 1"})
    assert await box.audit_records.count({}) == 0


async def test_the_audit_api_summarises_activity(api):
    client = api["client"]
    for index in range(3):
        await client.post("/api/v1/scripts",
                          json={"name": f"s{index}.sh", "content": "x"})

    listing = (await client.get("/api/v1/audit")).json()
    assert listing["count"] >= 3

    summary = (await client.get("/api/v1/audit/actions")).json()
    assert summary["by_action"]["script.create"] == 3
    assert summary["by_actor"]["owner@example.com"] >= 3


async def test_audit_is_admin_only(api):
    client, box = api["client"], api["box"]
    created = await client.post("/api/v1/users",
                                json={"email": "op@example.com",
                                      "password": "password-1234", "role": "operator"})
    token = box.token_service.create_access_token(
        created.json()["user_id"], api["org_id"], "operator")
    response = await client.get("/api/v1/audit",
                                headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 403


# ------------------------------------------------------------- llm actions

async def test_an_llm_tool_call_is_audited_as_the_llm(box, org_id):
    """`full_access` changes whether a human approves, never whether it is logged."""
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="create_script",
                 input={"name": "llm.sh", "content": "echo hi"})]))
    provider.queue_text("Created it.")
    agent = ChatAgent(provider, box, full_access=True)

    chat = ChatRecord(chat_id="c1", org_id=org_id, owner="u1")
    await agent.run_turn(chat, "make a script", lambda e: _noop(e))

    entry = next(r for r in await box.audit_records.list_for_org(org_id)
                 if r.action == "chat.create_script")
    assert entry.actor_kind == ACTOR_LLM
    assert entry.actor_id == "u1"       # still attributed to the initiating human
    assert entry.outcome == "ok"


async def test_a_rejected_llm_action_is_recorded_as_denied(box, org_id):
    """Evidence that the gate worked is worth as much as evidence it ran."""
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[
        ToolCall(id="t1", name="create_script",
                 input={"name": "no.sh", "content": "x"})]))
    agent = ChatAgent(provider, box)
    chat = ChatRecord(chat_id="c1", org_id=org_id, owner="u1")
    await agent.run_turn(chat, "make it", lambda e: _noop(e))

    provider.queue_text("Understood.")
    await agent.resume(chat, False, lambda e: _noop(e))

    entry = next(r for r in await box.audit_records.list_for_org(org_id)
                 if r.action == "chat.create_script")
    assert entry.outcome == "denied"


async def test_read_only_llm_tools_are_not_audited(box, org_id):
    """They would drown the trail without adding evidence of a change."""
    provider = StubProvider()
    provider.queue(LLMResult(tool_calls=[ToolCall(id="t1", name="list_agents")]))
    provider.queue_text("None yet.")
    agent = ChatAgent(provider, box)
    chat = ChatRecord(chat_id="c1", org_id=org_id, owner="u1")
    await agent.run_turn(chat, "list agents", lambda e: _noop(e))

    assert await box.audit_records.count({"action": "chat.list_agents"}) == 0


async def _noop(event: dict) -> None:
    return None
