"""API-level tests for the endpoints added to close the design's surface gaps.

Driven through the real ASGI app so routing, dependencies and role gates are exercised
rather than the handler functions in isolation.
"""
from __future__ import annotations

import base64

import httpx
import pytest

from app.core.crypto import Vault, VaultError
from app.dependencies import set_container
from app.main import create_app


@pytest.fixture
async def api(box):
    """An httpx client bound to the app, pre-seeded with an owner account."""
    org = await box.orgs.create("api-test")
    await box.users.create(org.org_id, "owner@example.com", "password-1234",
                           role="owner")
    await box.hubs.ensure_local_hub(org.org_id)
    set_container(box)

    app = create_app()
    # The container is already started by the `box` fixture; skip the lifespan so it is
    # not built (and torn down) twice.
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/api/v1/auth/login",
                                     json={"email": "owner@example.com",
                                           "password": "password-1234"})
        assert response.status_code == 200, response.text
        payload = response.json()
        client.headers["Authorization"] = f"Bearer {payload['access_token']}"
        yield {"client": client, "box": box, "org_id": org.org_id,
               "refresh": payload["refresh_token"]}


# --------------------------------------------------------------------------- auth

async def test_login_returns_a_refresh_token(api):
    assert api["refresh"]


async def test_refresh_rotates_and_a_replayed_token_is_rejected(api):
    client = api["client"]
    first = await client.post("/api/v1/auth/refresh",
                              json={"refresh_token": api["refresh"]})
    assert first.status_code == 200
    rotated = first.json()["refresh_token"]
    assert rotated != api["refresh"]

    # Replay of a spent token is the usual signal one has been stolen, so redemption
    # must not be idempotent.
    replay = await client.post("/api/v1/auth/refresh",
                               json={"refresh_token": api["refresh"]})
    assert replay.status_code == 401

    again = await client.post("/api/v1/auth/refresh",
                              json={"refresh_token": rotated})
    assert again.status_code == 200


async def test_logout_revokes_every_session(api):
    client = api["client"]
    assert (await client.post("/api/v1/auth/logout")).status_code == 200
    replay = await client.post("/api/v1/auth/refresh",
                               json={"refresh_token": api["refresh"]})
    assert replay.status_code == 401


async def test_cannot_demote_the_only_owner(api):
    client = api["client"]
    me = (await client.get("/api/v1/users/me")).json()
    response = await client.patch(f"/api/v1/users/{me['user_id']}",
                                  json={"role": "viewer"})
    assert response.status_code == 400
    assert response.json()["detail"]["error"]["code"] == "user.last_owner"


async def test_disabling_a_user_kills_their_sessions(api):
    client, box = api["client"], api["box"]
    created = await client.post("/api/v1/users",
                                json={"email": "temp@example.com",
                                      "password": "password-1234", "role": "operator"})
    assert created.status_code == 201
    user_id = created.json()["user_id"]

    plaintext, token_hash = box.token_service.create_refresh_token(user_id, api["org_id"])
    await box.refresh_tokens.issue(user_id, api["org_id"], token_hash, 3600)

    await client.patch(f"/api/v1/users/{user_id}", json={"disabled": True})
    response = await client.post("/api/v1/auth/refresh",
                                 json={"refresh_token": plaintext})
    assert response.status_code == 401


async def test_cannot_delete_your_own_account(api):
    client = api["client"]
    me = (await client.get("/api/v1/users/me")).json()
    response = await client.delete(f"/api/v1/users/{me['user_id']}")
    assert response.status_code == 400


# --------------------------------------------------------------------------- hubs

async def test_hub_crud_resource_ownership_and_local_export(api, tmp_path):
    client, box = api["client"], api["box"]
    created = await client.post("/api/v1/hubs", json={
        "name": "team",
        "provider": "git",
        "repo": "ssh://git@gitlab.example.com:2222/group/hub.git",
        "branch": "main",
    })
    assert created.status_code == 201, created.text
    hub_id = created.json()["hub_id"]

    patched = await client.patch(f"/api/v1/hubs/{hub_id}", json={
        "name": "platform", "branch": "release",
    })
    assert patched.status_code == 200, patched.text
    assert patched.json()["name"] == "platform"
    assert patched.json()["branch"] == "release"

    script = await client.post(f"/api/v1/scripts?hub_id={hub_id}", json={
        "name": "deploy.sh", "content": "echo deploy\n", "script_type": "shell",
    })
    assert script.status_code == 201, script.text
    assert script.json()["hub_id"] == hub_id

    destination = tmp_path / "export"
    exported = await client.post(f"/api/v1/hubs/{hub_id}/export", json={
        "folder_path": str(destination),
    })
    assert exported.status_code == 200, exported.text
    assert (destination / "scripts/shell/deploy.sh").read_text() == "echo deploy\n"

    removed = await client.delete(f"/api/v1/hubs/{hub_id}")
    assert removed.status_code == 200
    assert await box.scripts.get(script.json()["script_id"]) is not None


async def test_create_resource_rejects_a_read_only_hub(api, tmp_path):
    client = api["client"]
    created = await client.post("/api/v1/hubs", json={
        "name": "official", "provider": "folder",
        "folder_path": str(tmp_path / "official"), "read_only": True,
    })
    hub_id = created.json()["hub_id"]

    response = await client.post(f"/api/v1/scripts?hub_id={hub_id}", json={
        "name": "blocked.sh", "content": "echo no\n", "script_type": "shell",
    })

    assert response.status_code == 400
    assert response.json()["detail"]["error"]["code"] == "hub.read_only"


# ---------------------------------------------------------------------- llm config

async def test_llm_config_never_returns_the_key(api):
    client = api["client"]
    response = await client.put("/api/v1/llm-config",
                                json={"provider": "anthropic",
                                      "model": "claude-opus-5",
                                      "api_key": "sk-ant-secret-value"})
    assert response.status_code == 200
    body = response.json()
    assert body["has_api_key"] is True
    assert "api_key" not in body and "api_key_enc" not in body

    fetched = (await client.get("/api/v1/llm-config")).json()
    assert fetched["configured"] is True
    assert "sk-ant-secret-value" not in str(fetched)


async def test_llm_config_blank_key_means_unchanged(api):
    client, box = api["client"], api["box"]
    await client.put("/api/v1/llm-config",
                     json={"provider": "anthropic", "api_key": "sk-original"})
    await client.put("/api/v1/llm-config",
                     json={"provider": "anthropic", "model": "claude-haiku-4-5"})

    record = await box.llm_configs.for_user(api["org_id"], (
        await box.users.find_by_email(api["org_id"], "owner@example.com")).user_id)
    assert record.model == "claude-haiku-4-5"
    assert await box.vault.decrypt(api["org_id"], record.api_key_enc) == "sk-original"


async def test_unknown_provider_is_rejected(api):
    response = await api["client"].put("/api/v1/llm-config",
                                       json={"provider": "skynet", "api_key": "x"})
    assert response.status_code == 400


# ------------------------------------------------------------------------ agents

async def test_install_instructions_never_echo_a_token(api):
    client, box = api["client"], api["box"]
    created = await client.post("/api/v1/user-tokens", json={"name": "fleet"})
    plaintext = created.json()["token"]
    token_id = created.json()["token_id"]

    response = await client.get("/api/v1/agents/install",
                                params={"token_id": token_id})
    assert response.status_code == 200
    body = response.json()
    assert plaintext not in str(body)
    assert body["wss_url"].endswith("/ws/agent")
    assert "<YOUR_TOKEN>" in body["linux"]
    assert box  # keeps the fixture referenced


async def test_exec_on_an_offline_agent_is_a_conflict(api):
    client, box = api["client"], api["box"]
    record = await box.agents.create(api["org_id"], "owner", name="ghost",
                                     labels={"os": "linux"})
    response = await client.post(f"/api/v1/agents/{record.agent_id}/exec",
                                 json={"content": "echo hi"})
    assert response.status_code == 409


# -------------------------------------------------------------------------- ops

async def test_metrics_exposes_the_starvation_alarm(api):
    response = await api["client"].get("/metrics")
    assert response.status_code == 200
    body = response.text
    assert "zidane_up 1" in body
    # The metric that matters most: silent starvation in a label-matched fleet.
    assert "zidane_unschedulable_tasks" in body
    assert "zidane_agents_total" in body


async def test_agent_release_manifest_404s_when_unconfigured(api):
    """Better a 404 than a fabricated URL: an agent that downloads a bogus artifact
    drains itself and fails the upgrade for nothing."""
    response = await api["client"].get("/agent-releases/latest")
    assert response.status_code == 404


# ------------------------------------------------------------------------ vault

async def test_vault_round_trips_a_secret():
    key = base64.b64encode(b"0" * 32).decode()
    vault = Vault(master_key=key)
    assert vault.enabled and vault.mode == "aes-256-gcm"
    blob = await vault.encrypt("org-1", "hunter2-hunter2")
    assert blob["v"] == 1
    assert "hunter2" not in str(blob)
    assert await vault.decrypt("org-1", blob) == "hunter2-hunter2"


async def test_vault_ciphertext_is_bound_to_the_org():
    """Cross-tenant reuse of a ciphertext must fail, not silently decrypt."""
    key = base64.b64encode(b"1" * 32).decode()
    vault = Vault(master_key=key)
    blob = await vault.encrypt("org-a", "tenant-a-secret")
    with pytest.raises(Exception):
        await vault.decrypt("org-b", blob)


async def test_vault_without_a_master_key_marks_values_plaintext():
    """The weaker state is visible in the data, not an invisible deployment property."""
    vault = Vault(master_key="")
    assert not vault.enabled and vault.mode == "plaintext"
    blob = await vault.encrypt("org-1", "not-encrypted")
    assert blob["v"] == 0
    assert await vault.decrypt("org-1", blob) == "not-encrypted"


async def test_encrypted_value_cannot_be_read_without_the_key():
    key = base64.b64encode(b"2" * 32).decode()
    blob = await Vault(master_key=key).encrypt("org-1", "secret-value")
    with pytest.raises(VaultError, match="MASTER_KEY"):
        await Vault(master_key="").decrypt("org-1", blob)


# --------------------------------------------------------------------- routing

def test_literal_routes_are_declared_before_parameterised_siblings():
    """Structural guard against a bug this codebase has hit twice.

    FastAPI matches routes in declaration order, so `GET /agents/{agent_id}` declared
    before `GET /agents/install` swallows the literal path and returns 404 with
    `agent_id="install"`. Both `/hubs/resolve` and `/agents/install` shipped broken this
    way; asserting the ordering is cheaper than finding it a third time in an E2E.
    """
    from fastapi.routing import APIRoute

    app = create_app()
    seen_param_prefix: dict[tuple[str, int], list[str]] = {}
    problems: list[str] = []

    routes = [r for r in app.routes if isinstance(r, APIRoute)]
    for route in routes:
        segments = [s for s in route.path.split("/") if s]
        for index, segment in enumerate(segments):
            prefix = "/".join(segments[:index])
            for method in route.methods:
                key = (f"{method}:{prefix}", index)
                if segment.startswith("{"):
                    seen_param_prefix.setdefault(key, []).append(route.path)
                elif key in seen_param_prefix:
                    problems.append(
                        f"{method} {route.path} is shadowed by "
                        f"{seen_param_prefix[key][0]}")
    assert not problems, "literal route declared after a parameterised sibling:\n" + \
        "\n".join(sorted(set(problems)))
