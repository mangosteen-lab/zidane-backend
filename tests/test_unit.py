from app.main import (
    agent_update_available,
    mentioned_agents,
    mentions_person,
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


def test_a_person_is_mentioned_by_their_whole_name_and_never_by_at_all() -> None:
    """What puts a conversation at the top of somebody's inbox, and what does not."""
    assert mentions_person("@Ada can you look?", "Ada")
    assert mentions_person("thanks @ada", "Ada")
    assert mentions_person("@Ada Lovelace please", "Ada Lovelace")
    # A longer name that merely starts with theirs is somebody else.
    assert not mentions_person("@Adam will know", "Ada")
    assert not mentions_person("@Ada-Two is on it", "Ada")
    # Said near them, not to them: `@all` dispatches to the agents in a room.
    assert not mentions_person("@all status please", "Ada")
    assert not mentions_person("ada is away", "Ada")
    assert not mentions_person("@Ada", "")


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


def _github_stub(handler):
    """Run one call against a stubbed GitHub, with every request recorded."""
    import asyncio
    import json as _json

    import httpx

    from app import skill_repository

    seen: list[tuple[str, str]] = []
    bodies: dict[str, dict] = {}

    def route(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path))
        if request.content:
            bodies[request.url.path] = _json.loads(request.content)
        return handler(request)

    transport = httpx.MockTransport(route)
    original = httpx.AsyncClient

    class Patched(original):
        def __init__(self, *args, **kwargs):
            kwargs["transport"] = transport
            super().__init__(*args, **kwargs)

    httpx.AsyncClient = Patched
    try:
        created = asyncio.run(
            skill_repository.create_from_template("ghp_token", "zidane-resources")
        )
    finally:
        httpx.AsyncClient = original
    return created, seen, bodies


GENERATED = {
    "full_name": "ada/zidane-resources",
    "html_url": "https://github.com/ada/zidane-resources",
    "default_branch": "master",
    "private": True,
}


def test_the_template_is_generated_from_in_one_call() -> None:
    """The path that leaves no moment where the repository exists and is empty.

    GitHub copies the template's files itself, so nothing here reads a tree, writes a
    blob, or commits — and there is no window in which somebody's new repository is
    sitting there with nothing in it.
    """
    import httpx

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/generate"):
            return httpx.Response(201, json=GENERATED)
        raise AssertionError(f"unexpected {request.method} {request.url.path}")

    created, seen, bodies = _github_stub(handle)

    assert created["url"] == "https://github.com/ada/zidane-resources"
    assert created["default_branch"] == "master"
    assert created["private"] is True
    assert seen == [("POST", "/repos/mangosteen-lab/zidane-resource/generate")]
    body = bodies["/repos/mangosteen-lab/zidane-resource/generate"]
    assert body["private"] is True
    # The rest of a template's branches are its own business, not a starting point.
    assert body["include_all_branches"] is False


def test_a_template_github_will_not_generate_from_is_copied_instead() -> None:
    """The flag lives on a repository this account does not own.

    Somebody who has never heard of this feature can turn it off, and the failure would
    land in the middle of a first five minutes. Copying the blobs needs nothing of the
    template but that it is public, so that is what happens instead — and the person
    creating their first repository never finds out either way.
    """
    import base64

    import httpx

    wrapped = base64.b64encode(b"hello there").decode()

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/generate"):
            return httpx.Response(422, json={"message": "is not a template repository"})
        if path == "/repos/mangosteen-lab/zidane-resource":
            return httpx.Response(200, json={"default_branch": "master"})
        if path.startswith("/repos/mangosteen-lab/zidane-resource/git/trees/"):
            return httpx.Response(
                200,
                json={
                    "truncated": False,
                    "tree": [
                        {"type": "tree", "path": "skills", "sha": "t1"},
                        {
                            "type": "blob",
                            "path": "skills/example.md",
                            "sha": "b1",
                            "size": 12,
                        },
                        {"type": "blob", "path": "README.md", "sha": "b2", "size": 5},
                    ],
                },
            )
        if path.startswith("/repos/mangosteen-lab/zidane-resource/git/blobs/"):
            # GitHub wraps the base64 it hands back; it will not take it back wrapped.
            return httpx.Response(
                200, json={"content": wrapped[:4] + "\n" + wrapped[4:]}
            )
        if path == "/user/repos":
            return httpx.Response(201, json={**GENERATED, "default_branch": "main"})
        if path == "/repos/ada/zidane-resources/git/ref/heads/main":
            return httpx.Response(200, json={"object": {"sha": "first-commit"}})
        if path.endswith("/git/blobs"):
            return httpx.Response(201, json={"sha": "new-blob"})
        if path.endswith("/git/trees"):
            return httpx.Response(201, json={"sha": "tree-sha"})
        if path.endswith("/git/commits"):
            return httpx.Response(201, json={"sha": "commit-sha"})
        if path == "/repos/ada/zidane-resources/git/refs/heads/main":
            return httpx.Response(200, json={})
        raise AssertionError(f"unexpected {request.method} {path}")

    created, seen, bodies = _github_stub(handle)

    assert created["url"] == "https://github.com/ada/zidane-resources"
    # With an initial commit, because the Git database answers a repository that has
    # none with 409 "Git Repository is empty" — every write below would fail.
    assert bodies["/user/repos"]["auto_init"] is True
    # Two files: the tree entry is not one of them.
    assert (
        sum(
            1
            for method, path in seen
            if path == "/repos/ada/zidane-resources/git/blobs"
        )
        == 2
    )
    # On top of the repository's own first commit, so the branch fast-forwards and no
    # force is needed. The history is GitHub's initial commit and this one — never the
    # template's, which is the difference between a starting point and a fork.
    assert bodies["/repos/ada/zidane-resources/git/commits"]["parents"] == [
        "first-commit"
    ]
    assert bodies["/repos/ada/zidane-resources/git/refs/heads/main"]["force"] is False
    # Built without a base tree, so the placeholder README does not survive.
    assert "base_tree" not in bodies["/repos/ada/zidane-resources/git/trees"]
    written = bodies["/repos/ada/zidane-resources/git/blobs"]["content"]
    assert "\n" not in written
    assert base64.b64decode(written) == b"hello there"


def test_a_name_already_taken_is_reported_rather_than_retried_another_way() -> None:
    """Both failures are a 422; only one of them is worth a second attempt.

    Falling back to copying here would create nothing, fail again on the same name, and
    report it from further away — when the answer is a field the person is looking at.
    """
    import httpx
    import pytest

    from app import skill_repository

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/generate"):
            return httpx.Response(
                422,
                json={
                    "message": "Repository creation failed.",
                    "errors": [{"message": "name already exists on this account"}],
                },
            )
        raise AssertionError("nothing else should be attempted")

    with pytest.raises(skill_repository.RepositoryError) as caught:
        _github_stub(handle)
    assert caught.value.code == "repository.name_taken"
    assert caught.value.status == 409


def test_a_repository_name_is_checked_before_github_is_asked() -> None:
    """GitHub answers a bad name with a validation array that reads like an API dump."""
    import asyncio

    import pytest

    from app import skill_repository

    with pytest.raises(skill_repository.RepositoryError) as caught:
        asyncio.run(skill_repository.create_from_template("ghp", "not a repo name!"))
    assert caught.value.code == "repository.invalid_name"
    assert caught.value.status == 400


def test_a_fine_grained_token_refused_by_generate_still_gets_its_repository() -> None:
    """The refusal no permission screen explains, answered by not needing that call.

    `POST /repos/{template}/generate` writes to the template's own path — a public
    repository this account does not own — and GitHub does not let a fine-grained token
    contribute to one of those however its permissions are set. Somebody who carefully
    ticked Administration and Contents is refused for a reason nothing in front of them
    mentions. Copying reads the template unauthenticated and creates under the token's
    own owner, which is precisely what such a token can do.
    """
    import httpx

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/generate"):
            return httpx.Response(
                403,
                json={"message": "Resource not accessible by personal access token"},
            )
        if path == "/repos/mangosteen-lab/zidane-resource":
            return httpx.Response(200, json={"default_branch": "master"})
        if path.startswith("/repos/mangosteen-lab/zidane-resource/git/trees/"):
            return httpx.Response(
                200,
                json={
                    "truncated": False,
                    "tree": [
                        {"type": "blob", "path": "README.md", "sha": "b1", "size": 5}
                    ],
                },
            )
        if path.startswith("/repos/mangosteen-lab/zidane-resource/git/blobs/"):
            return httpx.Response(200, json={"content": "aGk="})
        if path == "/user/repos":
            return httpx.Response(201, json={**GENERATED, "default_branch": "main"})
        if path == "/repos/ada/zidane-resources/git/ref/heads/main":
            return httpx.Response(200, json={"object": {"sha": "first-commit"}})
        if path.endswith("/git/blobs"):
            return httpx.Response(201, json={"sha": "new-blob"})
        if path.endswith("/git/trees"):
            return httpx.Response(201, json={"sha": "tree-sha"})
        if path.endswith("/git/commits"):
            return httpx.Response(201, json={"sha": "commit-sha"})
        if path == "/repos/ada/zidane-resources/git/refs/heads/main":
            return httpx.Response(200, json={})
        raise AssertionError(f"unexpected {request.method} {path}")

    created, seen, _ = _github_stub(handle)

    assert created["url"] == "https://github.com/ada/zidane-resources"
    # The template is read without the token, which is why the refusal above does not
    # follow the fallback into reading it.
    assert ("GET", "/repos/mangosteen-lab/zidane-resource") in seen
    assert ("POST", "/user/repos") in seen


def test_a_token_that_cannot_create_anything_says_what_is_missing() -> None:
    """When even the fallback's own creation call is refused, the advice is the token's.

    `_fail_for` answers a 403 with advice about Contents, which is right for every other
    call here and wrong for this one: creating a repository is an Administration
    permission, and the part that catches people is the repository access beside it — a
    token limited to selected repositories cannot cover one that does not exist yet.
    """
    import httpx
    import pytest

    from app import skill_repository

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/generate"):
            return httpx.Response(403, json={"message": "no"})
        if path == "/repos/mangosteen-lab/zidane-resource":
            return httpx.Response(200, json={"default_branch": "master"})
        if path.startswith("/repos/mangosteen-lab/zidane-resource/git/trees/"):
            return httpx.Response(
                200,
                json={
                    "truncated": False,
                    "tree": [
                        {"type": "blob", "path": "README.md", "sha": "b1", "size": 5}
                    ],
                },
            )
        if path.startswith("/repos/mangosteen-lab/zidane-resource/git/blobs/"):
            return httpx.Response(200, json={"content": "aGk="})
        if path == "/user/repos":
            return httpx.Response(403, json={"message": "Resource not accessible"})
        raise AssertionError(f"unexpected {request.method} {path}")

    with pytest.raises(skill_repository.RepositoryError) as caught:
        _github_stub(handle)
    assert caught.value.code == "repository.cannot_create"
    assert "Administration: Read and write" in caught.value.message
    assert "All repositories" in caught.value.message
    assert "repo scope" in caught.value.message
    # The advice that belongs to committing must not be what a creation failure says.
    assert "needs Contents: Read and write;" not in caught.value.message


def test_the_first_commit_is_waited_for_rather_than_assumed() -> None:
    """Creating a repository and being able to read its ref are not the same moment.

    The create call can return before the ref is readable, and a miss there reads as a
    404 on a repository that plainly exists — which is not something the person who
    pressed the button can do anything about.
    """
    import httpx

    attempts = {"ref": 0}

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/generate"):
            return httpx.Response(403, json={"message": "no"})
        if path == "/repos/mangosteen-lab/zidane-resource":
            return httpx.Response(200, json={"default_branch": "master"})
        if path.startswith("/repos/mangosteen-lab/zidane-resource/git/trees/"):
            return httpx.Response(
                200,
                json={
                    "truncated": False,
                    "tree": [
                        {"type": "blob", "path": "README.md", "sha": "b1", "size": 5}
                    ],
                },
            )
        if path.startswith("/repos/mangosteen-lab/zidane-resource/git/blobs/"):
            return httpx.Response(200, json={"content": "aGk="})
        if path == "/user/repos":
            return httpx.Response(201, json={**GENERATED, "default_branch": "main"})
        if path == "/repos/ada/zidane-resources/git/ref/heads/main":
            attempts["ref"] += 1
            if attempts["ref"] == 1:
                return httpx.Response(404, json={"message": "Not Found"})
            return httpx.Response(200, json={"object": {"sha": "first-commit"}})
        if path.endswith("/git/blobs"):
            return httpx.Response(201, json={"sha": "new-blob"})
        if path.endswith("/git/trees"):
            return httpx.Response(201, json={"sha": "tree-sha"})
        if path.endswith("/git/commits"):
            return httpx.Response(201, json={"sha": "commit-sha"})
        if path == "/repos/ada/zidane-resources/git/refs/heads/main":
            return httpx.Response(200, json={})
        raise AssertionError(f"unexpected {request.method} {path}")

    created, _, _ = _github_stub(handle)
    assert created["url"] == "https://github.com/ada/zidane-resources"
    assert attempts["ref"] == 2, "the first miss is retried, not reported"
