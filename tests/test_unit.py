from app.main import (
    mentioned_agents,
    password_hash,
    password_matches,
    secret_entries,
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


def test_a_pre_map_secret_reads_as_a_single_value_entry() -> None:
    assert secret_entries({"ciphertext": "abc"}) == {"value": "abc"}
    assert secret_entries({"entries": {"api_key": "abc"}, "ciphertext": "old"}) == {
        "api_key": "abc"
    }
    assert secret_entries({}) == {}
