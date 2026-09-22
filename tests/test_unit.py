from app.main import (
    agent_update_available,
    mentioned_agents,
    password_hash,
    password_matches,
    visible_to_agent,
)


def test_password_hashes_are_salted_and_verified() -> None:
    first = password_hash("correct-horse-battery")
    second = password_hash("correct-horse-battery")
    assert first != second
    assert password_matches("correct-horse-battery", first)
    assert not password_matches("wrong-password", first)


def test_mentions_are_exact_case_insensitive_and_excludable() -> None:
    agents = [
        {"id": "one-id", "name": "Alpha"},
        {"id": "two-id", "name": "Alpha-Two"},
    ]
    assert [item["id"] for item in mentioned_agents("Ask @ALPHA, please", agents)] == [
        "one-id"
    ]
    assert [
        item["id"] for item in mentioned_agents("@all work", agents, exclude={"one-id"})
    ] == ["two-id"]


def test_account_visibility_defaults_to_every_agent() -> None:
    assert visible_to_agent({}, "agent-1")
    assert visible_to_agent({"visibility": "all", "agent_ids": []}, "agent-1")
    assert visible_to_agent(
        {"visibility": "selected", "agent_ids": ["agent-1"]}, "agent-1"
    )
    assert not visible_to_agent(
        {"visibility": "selected", "agent_ids": ["other"]}, "agent-1"
    )
    assert not visible_to_agent(
        {"visibility": "none", "agent_ids": ["agent-1"]}, "agent-1"
    )


def test_exporting_without_a_token_says_so_rather_than_blaming_one() -> None:
    """A public repository saves with no token, so the failure must name that.

    Reading one needs no credential, so the connection looks healthy and the branch
    list fills in; the first commit is then answered with a 401, which reported as
    "the token was refused" sends people to reissue a token they never had.
    """
    import asyncio

    import pytest

    from app import skill_repository

    remote = skill_repository.SkillRepository(
        "https://gitlab.example.test/group/notes", token=""
    )
    with pytest.raises(skill_repository.RepositoryError) as caught:
        asyncio.run(remote.push("dev", "main", {"skills/a.md": "x"}, "message"))
    assert caught.value.code == "repository.token_required"
    assert caught.value.status == 400


def test_a_rejected_token_and_an_insufficient_one_read_differently() -> None:
    """401 and 403 are fixed in different places, so they cannot share a message."""
    import httpx

    from app import skill_repository

    request = httpx.Request("POST", "https://example.test")
    unauthorized = skill_repository._fail_for(
        httpx.Response(401, request=request), "committing to dev"
    )
    forbidden = skill_repository._fail_for(
        httpx.Response(403, request=request), "committing to dev"
    )
    assert unauthorized.code == "repository.unauthorized"
    assert "expired, revoked" in unauthorized.message
    assert forbidden.code == "repository.forbidden"
    assert "write access" in forbidden.message


def test_an_agent_is_called_out_of_date_only_when_it_can_be_proved() -> None:
    """Behind the stated release, and never on a guess.

    The server is told what the newest release is rather than going to look, so the
    comparison has to be honest about what it cannot read: a dev build, a hand-set
    `ZIDANE_AGENT_VERSION`, an agent that never said. A badge that fires on those is
    worse than no badge, because it fires on the agents nobody can do anything about.
    """
    assert agent_update_available("1.5.0", "1.6.0")
    assert agent_update_available("1.9.0", "1.10.0"), (
        "versions compare as numbers, not text"
    )
    assert agent_update_available("v1.5.0", "1.6.0"), "a v prefix is the same release"
    # A prerelease leads to a release; it is not that release.
    assert agent_update_available("1.6.0-rc1", "1.6.0")

    assert not agent_update_available("1.6.0", "1.6.0")
    assert not agent_update_available("1.6", "1.6.0"), (
        "a shorter version is not a smaller one"
    )
    assert not agent_update_available("1.7.0", "1.6.0"), (
        "ahead of the server is not behind it"
    )
    assert not agent_update_available("dev", "1.6.0")
    assert not agent_update_available("", "1.6.0")
    # An operator who states no release turns the whole thing off rather than marking
    # every agent out of date.
    assert not agent_update_available("1.5.0", "")
    assert not agent_update_available("1.5.0", "nightly")
