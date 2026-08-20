from app.main import mentioned_agents, password_hash, password_matches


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
