"""Sign-up and per-account isolation.

Each sign-up creates its own org, and `org_id` is the isolation boundary every repository
and route already filters on — so these tests drive two real accounts through the ASGI app
and assert that neither can see the other's resources, by listing *or* by guessing an id.
The id case is the one worth having: a list endpoint that filters correctly still leaks if
`GET /thing/{id}` forgets to compare the org.
"""
from __future__ import annotations

import httpx
import pytest

from app.dependencies import set_container
from app.main import create_app


@pytest.fixture
async def client(box):
    set_container(box)
    app = create_app()
    transport = httpx.ASGITransport(app=app)
    # The container is already started by the `box` fixture; skip the lifespan.
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        yield http


async def signup(client: httpx.AsyncClient, email: str,
                 password: str = "password-1234") -> dict:
    response = await client.post("/api/v1/auth/signup",
                                 json={"email": email, "password": password})
    assert response.status_code == 201, response.text
    return response.json()


def auth(session: dict) -> dict[str, str]:
    return {"Authorization": f"Bearer {session['access_token']}"}


# ------------------------------------------------------------------------- sign-up

async def test_signup_creates_an_owner_of_a_fresh_org(client, box):
    session = await signup(client, "first@example.com")
    assert session["user"]["role"] == "owner"
    assert session["access_token"] and session["refresh_token"]

    # Signed in already: the tokens work without a separate login round trip.
    me = await client.get("/api/v1/users/me", headers=auth(session))
    assert me.status_code == 200
    assert me.json()["email"] == "first@example.com"

    # A local hub exists, or the account could not hold scripts or workflows.
    hubs = await client.get("/api/v1/hubs", headers=auth(session))
    assert [h["hub_id"] for h in hubs.json()["items"]] == ["local"]


async def test_each_signup_lands_in_its_own_org(client, box):
    one = await signup(client, "one@example.com")
    two = await signup(client, "two@example.com")
    assert one["user"]["org_id"] != two["user"]["org_id"]


async def test_a_duplicate_email_is_refused(client):
    await signup(client, "taken@example.com")
    again = await client.post("/api/v1/auth/signup",
                              json={"email": "taken@example.com",
                                    "password": "password-1234"})
    assert again.status_code == 409
    assert again.json()["detail"]["error"]["code"] == "auth.email_taken"


async def test_an_email_used_in_another_org_cannot_be_added_by_an_owner(client):
    """Sign-in resolves an address across every org, so a second account with the same
    email would be unreachable — better a 409 than an account nobody can use."""
    await signup(client, "shared@example.com")
    other = await signup(client, "owner2@example.com")
    response = await client.post("/api/v1/users",
                                 json={"email": "shared@example.com",
                                       "password": "password-1234", "role": "operator"},
                                 headers=auth(other))
    assert response.status_code == 409


async def test_a_short_password_is_refused(client):
    response = await client.post("/api/v1/auth/signup",
                                 json={"email": "weak@example.com", "password": "short"})
    assert response.status_code == 422


async def test_signup_can_be_switched_off(client, box):
    box.settings.allow_signup = False
    try:
        assert (await client.get("/api/v1/auth/signup-available")).json() == {"enabled": False}
        response = await client.post("/api/v1/auth/signup",
                                     json={"email": "late@example.com",
                                           "password": "password-1234"})
        assert response.status_code == 403
        assert response.json()["detail"]["error"]["code"] == "auth.signup_disabled"
    finally:
        box.settings.allow_signup = True


# ------------------------------------------------------------------------ isolation

@pytest.fixture
async def two_accounts(client):
    alice = await signup(client, "alice@example.com")
    bob = await signup(client, "bob@example.com")
    return client, alice, bob


async def test_one_account_cannot_see_another_s_resources(two_accounts, box):
    client, alice, bob = two_accounts

    workflow = (await client.post(
        "/api/v1/workflows",
        json={"name": "alice-deploy", "steps": [{"name": "s1", "script_ref": "x.sh"}]},
        headers=auth(alice))).json()
    script = (await client.post(
        "/api/v1/scripts",
        json={"name": "alice.sh", "content": "echo secret", "script_type": "shell"},
        headers=auth(alice))).json()
    config_map = (await client.post(
        "/api/v1/config-maps", json={"name": "alice-env", "data": {"K": "V"}},
        headers=auth(alice))).json()
    agent = await box.agents.create(alice["user"]["org_id"], "alice", name="alice-box",
                                    labels={"os": "linux"})

    # Bob's lists are empty ...
    for path in ("/api/v1/workflows", "/api/v1/scripts", "/api/v1/config-maps",
                 "/api/v1/agents", "/api/v1/executions", "/api/v1/schedules",
                 "/api/v1/skills"):
        listed = await client.get(path, headers=auth(bob))
        assert listed.status_code == 200, f"{path}: {listed.text}"
        assert listed.json()["items"] == [], f"{path} leaked into another account"

    # ... and knowing the id does not help him either.
    for path in (f"/api/v1/workflows/{workflow['workflow_id']}",
                 f"/api/v1/scripts/{script['script_id']}",
                 f"/api/v1/config-maps/{config_map['config_map_id']}",
                 f"/api/v1/agents/{agent.agent_id}"):
        response = await client.get(path, headers=auth(bob))
        assert response.status_code == 404, f"{path} was readable by another account"

    # Alice still sees her own.
    mine = await client.get("/api/v1/workflows", headers=auth(alice))
    assert [w["name"] for w in mine.json()["items"]] == ["alice-deploy"]


async def test_a_name_taken_in_one_account_is_free_in_another(two_accounts):
    """Uniqueness is per-org. If it were global, one account could probe another's
    namespace by watching which names come back as conflicts."""
    client, alice, bob = two_accounts
    body = {"name": "deploy", "steps": [{"name": "s1", "script_ref": "x.sh"}]}
    assert (await client.post("/api/v1/workflows", json=body,
                              headers=auth(alice))).status_code == 201
    assert (await client.post("/api/v1/workflows", json=body,
                              headers=auth(bob))).status_code == 201


async def test_another_account_cannot_delete_what_it_cannot_see(two_accounts):
    client, alice, bob = two_accounts
    script = (await client.post(
        "/api/v1/scripts", json={"name": "keep.sh", "content": "echo hi"},
        headers=auth(alice))).json()

    assert (await client.delete(f"/api/v1/scripts/{script['script_id']}",
                                headers=auth(bob))).status_code == 404
    # Still there for its owner.
    assert (await client.get(f"/api/v1/scripts/{script['script_id']}",
                             headers=auth(alice))).status_code == 200


async def test_metrics_are_scoped_to_the_caller(two_accounts, box):
    """`zidane_agent_slots` is labelled with agent *names*, so an unauthenticated or
    unscoped /metrics would list every other account's machines."""
    client, alice, bob = two_accounts
    await box.agents.create(alice["user"]["org_id"], "alice", name="alice-box",
                            labels={"os": "linux"})

    anonymous = await client.get("/metrics")
    assert anonymous.status_code == 401

    theirs = await client.get("/metrics", headers=auth(bob))
    assert theirs.status_code == 200
    assert "alice-box" not in theirs.text
    # Process-level gauges stay deployment-wide.
    assert "zidane_up 1" in theirs.text


async def test_a_second_user_invited_into_an_org_shares_its_resources(two_accounts):
    """The boundary is the org, and an owner can still invite people into theirs —
    one account per org is the default, not a hard limit."""
    client, alice, _ = two_accounts
    workflow = (await client.post(
        "/api/v1/workflows",
        json={"name": "shared", "steps": [{"name": "s1", "script_ref": "x.sh"}]},
        headers=auth(alice))).json()

    created = await client.post("/api/v1/users",
                                json={"email": "colleague@example.com",
                                      "password": "password-1234", "role": "operator"},
                                headers=auth(alice))
    assert created.status_code == 201, created.text

    session = (await client.post("/api/v1/auth/login",
                                 json={"email": "colleague@example.com",
                                       "password": "password-1234"})).json()
    response = await client.get(f"/api/v1/workflows/{workflow['workflow_id']}",
                                headers={"Authorization": f"Bearer {session['access_token']}"})
    assert response.status_code == 200
