"""Push and pull account skills through a GitHub or GitLab repository.

The control plane talks to the provider's REST API rather than shelling out to git:
no git binary, no working copy, and no credential written to disk. A repository holds

    metadata.json
    skills/<slug>/SKILL.md

The two folders are the authority: whatever they contain on the branch is what an
import brings in. There is no manifest to drift out of step with the files.

A config map's secret values are exported **by name only**. The values stay in the
account, encrypted in MongoDB, and reach an agent over its own channel — never through
the repository, which is why these repos gitignore `.env`.
"""

from __future__ import annotations

import asyncio
import base64
import json
import re
from typing import Any
from urllib.parse import quote, urlparse

import httpx

SKILLS_DIRECTORY = "skills"
CONFIG_MAPS_DIRECTORY = "config-maps"
KNOWLEDGE_DIRECTORY = "knowledge"
MAX_FILE_BYTES = 1_000_000
MAX_FILES = 2_000
SAFE_BRANCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,199}")
SAFE_STEM = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,119}")
FRONTMATTER_NAME = re.compile(r"^---\s*\n(.*?)\n---", re.DOTALL)
FRONTMATTER_BLOCK = re.compile(
    r"^---[ \t]*\r?\n(.*?)\r?\n---[ \t]*(?:\r?\n|$)", re.DOTALL
)
SAFE_IDENTITY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,119}")
TIMEOUT = httpx.Timeout(20.0, connect=10.0)


class RepositoryError(Exception):
    """Carries the HTTP shape the route layer answers with."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def slug(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip("-.").lower()[:60]
    return cleaned or "item"


def skill_name(path: str, content: str) -> str:
    """A skill's own frontmatter names it; the file name is the fallback."""
    block = FRONTMATTER_NAME.match(content)
    if block:
        for line in block.group(1).splitlines():
            key, separator, value = line.partition(":")
            if separator and key.strip() == "name" and value.strip():
                return value.strip().strip("\"'")[:120]
    return path.rsplit("/", 1)[-1].removesuffix(".md")[:120]


def _frontmatter_value(block: str, key: str) -> str:
    for line in block.splitlines():
        name, separator, value = line.partition(":")
        # Top level only: an indented key belongs to whatever mapping it sits under.
        if separator and not name[:1].isspace() and name == key:
            return value.strip().strip("\"'")
    return ""


def _metadata_value(block: str, key: str) -> str:
    """A key inside the frontmatter's `metadata:` mapping.

    One level down and no further. This is not a YAML parser and must not become one:
    it reads the handful of scalars a SKILL.md files under `metadata`, and anything it
    does not understand reads as absent rather than as an error.
    """
    lines = block.splitlines()
    for index, line in enumerate(lines):
        name, separator, rest = line.partition(":")
        if not separator or name[:1].isspace() or name.strip() != "metadata":
            continue
        if rest.strip():
            # `metadata: something` is a scalar, not the mapping we are looking into.
            return ""
        for nested in lines[index + 1 :]:
            if not nested.strip():
                continue
            if not nested[:1].isspace():
                break
            child, child_separator, value = nested.partition(":")
            if child_separator and child.strip() == key:
                return value.strip().strip("\"'")
        return ""
    return ""


def skill_category(content: str) -> str:
    """The category a SKILL.md declares, or "" for one that declares none.

    It lives in the file rather than in a column of its own, so the file stays the thing
    that describes the skill: a branch, an agent's copy and the account row cannot
    disagree about which category a skill is in, and moving one between categories is an
    edit to the skill rather than a second step somebody has to remember.

    `metadata.category` is where it belongs, beside the other things a skill records
    about itself. A top-level `category:` is accepted too, because somebody writing one
    by hand will reach for that and being strict about it would only produce a skill
    that silently has no category.
    """
    block = FRONTMATTER_BLOCK.match(content or "")
    if not block:
        return ""
    body = block.group(1)
    found = _metadata_value(body, "category") or _frontmatter_value(body, "category")
    return found[:120]


def skill_identity(content: str) -> str:
    """The id a SKILL.md declares, the way a knowledge article declares its own.

    Identity travels in the file so that an account row, an agent's copy, and a blob on
    a branch are recognisably the same skill after any of them is renamed. Anything that
    is not a plain id is read as no id at all, and earns a freshly minted one.
    """
    block = FRONTMATTER_BLOCK.match(content or "")
    if not block:
        return ""
    value = _frontmatter_value(block.group(1), "id")
    return value if SAFE_IDENTITY.fullmatch(value) else ""


def with_skill_identity(content: str, skill_id: str) -> str:
    """The same content, declaring `skill_id`. Whatever it declared before does not survive."""
    text = content or ""
    block = FRONTMATTER_BLOCK.match(text)
    # A file with no frontmatter declares no description either, so a skill runtime
    # already skips it; a block holding just the id leaves it no worse off.
    if not block:
        return f"---\nid: {skill_id}\n---\n{text}"
    lines = block.group(1).splitlines()
    for index, line in enumerate(lines):
        name, separator, _ = line.partition(":")
        if separator and not name[:1].isspace() and name == "id":
            lines[index] = f"id: {skill_id}"
            break
    else:
        lines.insert(0, f"id: {skill_id}")
    body = text[block.end() :]
    return "---\n" + "\n".join(lines) + "\n---\n" + body


def valid_branch(value: str) -> str:
    branch = (value or "").strip()
    if not SAFE_BRANCH.fullmatch(branch) or ".." in branch or branch.endswith("/"):
        raise RepositoryError(
            400, "repository.invalid_branch", f"unusable branch name: {value}"
        )
    return branch


def parse_remote(url: str, provider: str | None = None) -> dict[str, Any]:
    """Split a browser URL into the API base and project path."""
    parsed = urlparse((url or "").strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise RepositoryError(
            400, "repository.invalid_url", "repository URL must be http(s)"
        )
    path = parsed.path.strip("/")
    if path.endswith(".git"):
        path = path[: -len(".git")]
    segments = [segment for segment in path.split("/") if segment]
    if len(segments) < 2:
        raise RepositoryError(
            400,
            "repository.invalid_url",
            "repository URL must include an owner and a project",
        )
    host = parsed.netloc
    kind = provider or ("github" if "github" in host.lower() else "gitlab")
    if kind not in {"github", "gitlab"}:
        raise RepositoryError(
            400, "repository.invalid_provider", f"unsupported provider: {kind}"
        )
    if kind == "github":
        # GitHub Enterprise serves the same API under /api/v3.
        api = (
            "https://api.github.com"
            if host.lower().endswith("github.com")
            else f"{parsed.scheme}://{host}/api/v3"
        )
        if len(segments) != 2:
            raise RepositoryError(
                400, "repository.invalid_url", "a GitHub URL is owner/repo"
            )
    else:
        api = f"{parsed.scheme}://{host}/api/v4"
    return {"provider": kind, "api": api, "project": "/".join(segments), "host": host}


def _auth_headers(remote: dict[str, Any], token: str) -> dict[str, str]:
    """A public repository reads fine unauthenticated; writing always needs a token."""
    if remote["provider"] == "github":
        accept = {"Accept": "application/vnd.github+json"}
        return {"Authorization": f"Bearer {token}", **accept} if token else accept
    return {"PRIVATE-TOKEN": token} if token else {}


def _fail_for(response: httpx.Response, action: str) -> RepositoryError:
    # 401 and 403 are worth telling apart: one is a credential the host would not accept
    # at all, the other a credential it accepted and then found insufficient. They are
    # fixed in different places — reissue the token, or widen its scope — and a message
    # covering both sends people to check the half that was already fine.
    if response.status_code == 401:
        return RepositoryError(
            403,
            "repository.unauthorized",
            f"the token was rejected while {action} — it is expired, revoked, or not a"
            " token for this host",
        )
    if response.status_code == 403:
        return RepositoryError(
            403,
            "repository.forbidden",
            f"the token was refused while {action} — it is valid but lacks write access"
            " to this repository (a GitHub fine-grained token needs Contents: Read and"
            " write; a GitLab token needs the api or write_repository scope)",
        )
    if response.status_code == 404:
        return RepositoryError(404, "repository.not_found", f"not found while {action}")
    return RepositoryError(
        502,
        "repository.upstream_error",
        f"the provider returned {response.status_code} while {action}",
    )


# Where a new resource repository starts from, and where it is created.
#
# The template is read unauthenticated — it is public, and nothing here should need a
# credential to look at it — while the copy is created on GitHub.com with the user's own
# token. Overridable so a deployment can point at its own starting point, which has to
# be a public GitHub repository.
DEFAULT_TEMPLATE_URL = "https://github.com/mangosteen-lab/zidane-resource"
GITHUB_API = "https://api.github.com"
# GitHub's own rule for a repository name, which is worth enforcing here: the error it
# returns for a bad one is a 422 with a validation array that reads like an API dump.
SAFE_REPOSITORY_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
TEMPLATE_COMMIT_MESSAGE = "Start from the Zidane resource template"


async def _github(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    token: str,
    action: str,
    **kwargs: Any,
) -> Any:
    """One GitHub call that is not scoped to a configured repository."""
    headers = {"Accept": "application/vnd.github+json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        response = await client.request(method, url, headers=headers, **kwargs)
    except httpx.HTTPError as error:
        raise RepositoryError(
            502,
            "repository.unreachable",
            f"could not reach GitHub: {type(error).__name__}",
        ) from None
    if response.status_code >= 400:
        raise _fail_for(response, action)
    return response.json()


async def _template_files(client: httpx.AsyncClient, url: str) -> dict[str, str]:
    """Every file on the template's default branch, base64, keyed by path.

    Read as blobs rather than through the contents API so a binary file — an image in a
    knowledge article — survives the copy unchanged, and so one request per file is the
    worst case rather than one per directory.
    """
    remote = parse_remote(url, "github")
    base = f"{remote['api']}/repos/{remote['project']}"
    meta = await _github(client, "GET", base, "", "reading the template")
    branch = str(meta.get("default_branch") or "main")
    tree = await _github(
        client,
        "GET",
        f"{base}/git/trees/{quote(branch, safe='')}?recursive=1",
        "",
        "reading the template's files",
    )
    if tree.get("truncated"):
        raise RepositoryError(
            502, "repository.template_too_large", "the template has too many files"
        )
    blobs = [item for item in tree.get("tree", []) if item.get("type") == "blob"]
    if not blobs:
        raise RepositoryError(
            502, "repository.template_empty", "the template repository has no files"
        )
    if len(blobs) > MAX_FILES:
        raise RepositoryError(
            502, "repository.template_too_large", "the template has too many files"
        )
    files: dict[str, str] = {}
    for item in blobs:
        if int(item.get("size") or 0) > MAX_FILE_BYTES:
            raise RepositoryError(
                502,
                "repository.template_too_large",
                f"{item['path']} in the template is larger than {MAX_FILE_BYTES} bytes",
            )
        blob = await _github(
            client,
            "GET",
            f"{base}/git/blobs/{item['sha']}",
            "",
            f"reading {item['path']} from the template",
        )
        # GitHub wraps the base64 it returns; it will not accept it back that way.
        files[item["path"]] = "".join(str(blob.get("content", "")).split())
    return files


def _creation_refusal(response: httpx.Response, owner: str) -> RepositoryError:
    """Why a token that can commit still cannot create.

    `_fail_for` answers a 403 with advice about Contents, which is right for every other
    call here and wrong for this one: creating a repository is an Administration
    permission, and a token set up for committing is refused with a message that sends
    somebody to check the half that was already correct.

    The part that catches people is not the permission but the **repository access**
    beside it: a fine-grained token limited to selected repositories holds
    Administration over those repositories, and a repository that does not exist yet is
    not one of them. It has to be All repositories of whoever will own the new one.
    """
    if response.status_code == 401:
        return RepositoryError(
            403,
            "repository.unauthorized",
            "the token was rejected while creating the repository — it is expired,"
            " revoked, or not a token for this host",
        )
    if response.status_code == 403:
        return RepositoryError(
            403,
            "repository.cannot_create",
            "the token cannot create a repository, which needs more than committing to"
            " one. A fine-grained token needs Administration: Read and write (plus"
            " Contents: Read and write), and its repository access must be All"
            " repositories — one limited to selected repositories cannot cover a"
            " repository that does not exist yet. A classic token needs the repo scope."
            + (
                f" For {owner}, the token's resource owner must be that organization,"
                " and the organization must allow fine-grained tokens."
                if owner
                else ""
            ),
        )
    return _fail_for(response, "creating the repository")


async def _generate_from_template(
    client: httpx.AsyncClient,
    template: dict[str, Any],
    token: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Ask GitHub to make the repository from the template, contents and all.

    One call, and no moment where the repository exists but is empty — which is the
    whole reason to prefer it over copying the files ourselves. It works only while the
    template is flagged as one in its own settings, so the failure that means *that* is
    told apart from the failure that means the name is taken: the first is worth
    retrying another way, the second is worth telling the person who typed the name.
    """
    url = f"{template['api']}/repos/{template['project']}/generate"
    try:
        response = await client.post(
            url,
            headers={
                "Accept": "application/vnd.github+json",
                "Authorization": f"Bearer {token}",
            },
            json=payload,
        )
    except httpx.HTTPError as error:
        raise RepositoryError(
            502,
            "repository.unreachable",
            f"could not reach GitHub: {type(error).__name__}",
        ) from None
    if response.status_code < 400:
        return response.json()
    detail = response.text.lower()
    if response.status_code == 422 and "already exists" in detail:
        raise RepositoryError(
            409,
            "repository.name_taken",
            f"{payload.get('owner') or 'this account'} already has a repository called"
            f" {payload['name']}",
        )
    if response.status_code in {403, 404, 422}:
        # Answerable by copying the files instead, whatever the reason.
        #
        # 403 is the one that matters, and it is not a misconfiguration: this call is a
        # write against the *template's* path, a public repository the account does not
        # own, and a fine-grained token cannot make it however its permissions are set.
        # GitHub lists it among the things those tokens cannot do — "contribute to
        # public repos where the user is not a member" — so the person who carefully
        # ticked Administration and Contents is refused for a reason no permission
        # screen mentions. Copying reads the template unauthenticated and creates under
        # the token's own owner, which is exactly what a fine-grained token can do.
        #
        # 404 and 422 are the template having lost its flag, or GitHub declining to say.
        raise RepositoryError(
            502,
            "repository.template_unusable",
            f"GitHub would not generate from the template ({response.status_code})",
        )
    raise _creation_refusal(response, str(payload.get("owner") or ""))


async def _first_commit(
    client: httpx.AsyncClient, full: str, token: str, branch: str
) -> str:
    """The sha of the commit `auto_init` just made, once GitHub will admit to it.

    Creating the repository and its first commit is not quite atomic from the outside:
    the create call can return before the ref is readable, and a miss here reads as a
    404 on a repository that plainly exists. Worth a few tries rather than an error
    somebody cannot act on — and worth bounding, because a repository that still has no
    ref after two seconds has something else wrong with it.
    """
    for attempt in range(4):
        try:
            ref = await _github(
                client,
                "GET",
                f"{GITHUB_API}/repos/{full}/git/ref/heads/{quote(branch, safe='')}",
                token,
                "reading the new repository's first commit",
            )
            return str(ref["object"]["sha"])
        except RepositoryError:
            if attempt == 3:
                raise
            await asyncio.sleep(0.5)
    return ""


async def _copy_template(
    client: httpx.AsyncClient,
    template_url: str,
    token: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """Create an empty repository and commit the template's files into it.

    The fallback for a template that is not flagged as one. It depends on nothing but
    the files being public, at the cost of a window where the repository exists and is
    empty — which is why it is the second choice rather than the first.
    """
    files = await _template_files(client, template_url)
    owner = str(payload.get("owner") or "")
    target = f"{GITHUB_API}/orgs/{owner}/repos" if owner else f"{GITHUB_API}/user/repos"
    try:
        created = await _github(
            client,
            "POST",
            target,
            token,
            "creating the repository",
            json={
                "name": payload["name"],
                "private": payload["private"],
                "description": payload["description"],
                # With an initial commit, which is not a preference: the Git database
                # refuses to answer at all for a repository that has none — every write
                # below comes back 409 "Git Repository is empty". The placeholder README
                # it creates is replaced wholesale by the template's own files.
                "auto_init": True,
            },
        )
    except RepositoryError as error:
        if error.status == 502 and "422" in error.message:
            raise RepositoryError(
                409,
                "repository.name_taken",
                f"{owner or 'this account'} already has a repository called"
                f" {payload['name']}",
            ) from None
        if error.code in {"repository.forbidden", "repository.unauthorized"}:
            # Same refusal, same advice: creating is Administration, not Contents.
            raise _creation_refusal(
                httpx.Response(403 if error.code == "repository.forbidden" else 401),
                owner,
            ) from None
        raise
    full = str(created.get("full_name") or f"{owner}/{payload['name']}")
    branch = str(created.get("default_branch") or "main")
    try:
        base_sha = await _first_commit(client, full, token, branch)
        entries = []
        for path, content in sorted(files.items()):
            blob = await _github(
                client,
                "POST",
                f"{GITHUB_API}/repos/{full}/git/blobs",
                token,
                f"writing {path}",
                json={"content": content, "encoding": "base64"},
            )
            entries.append(
                {"path": path, "mode": "100644", "type": "blob", "sha": blob["sha"]}
            )
        tree = await _github(
            client,
            "POST",
            f"{GITHUB_API}/repos/{full}/git/trees",
            token,
            "writing the tree",
            json={"tree": entries},
        )
        commit = await _github(
            client,
            "POST",
            f"{GITHUB_API}/repos/{full}/git/commits",
            token,
            "creating the commit",
            json={
                "message": TEMPLATE_COMMIT_MESSAGE,
                # Built without a base tree, so what lands is the template's files and
                # nothing else — the placeholder README does not survive its own commit.
                "tree": tree["sha"],
                # On top of the repository's own first commit, which makes this a
                # fast-forward and needs no force. A starting point, not a fork: the
                # history here is GitHub's initial commit and this one, never the
                # template's.
                "parents": [base_sha],
            },
        )
        await _github(
            client,
            "PATCH",
            f"{GITHUB_API}/repos/{full}/git/refs/heads/{branch}",
            token,
            f"updating {branch}",
            json={"sha": commit["sha"], "force": False},
        )
    except RepositoryError as error:
        # The repository exists by now. Saying so is the difference between somebody
        # retrying with the same name and getting a name-taken error they cannot
        # explain, and them knowing to delete it or pick another.
        raise RepositoryError(
            error.status,
            error.code,
            f"{created.get('html_url') or payload['name']} was created, but the template"
            f" could not be copied into it: {error.message}",
        ) from None
    return created


async def create_from_template(
    token: str,
    name: str,
    *,
    owner: str = "",
    private: bool = True,
    template_url: str = DEFAULT_TEMPLATE_URL,
    description: str = "",
) -> dict[str, Any]:
    """Create a repository for this account's resources, filled from the template.

    GitHub generates it from the template in one call, which is the path that leaves no
    moment where the repository exists and is empty. It needs a token that may write to
    the *template's* path — the call is `POST /repos/{template}/generate` — so it works
    with a classic `repo` token and **not** with a fine-grained one, which GitHub does
    not let contribute to a public repository its owner is not a member of. It also
    needs the template still flagged as one in its own settings.

    So anything but a name clash falls back to copying the files: read the template
    unauthenticated, create the repository under the token's own owner, commit the
    blobs. Every step of that is something a fine-grained token can do, which is why the
    fallback is not a rare path — it is the normal one for half the tokens people bring.

    Whichever path runs, the result is the template's contents with none of its history:
    a starting point rather than a fork.
    """
    if not SAFE_REPOSITORY_NAME.match(name or ""):
        raise RepositoryError(
            400,
            "repository.invalid_name",
            "a repository name may use letters, digits, dot, dash and underscore",
        )
    payload = {
        "name": name,
        "private": private,
        "description": description or "Zidane account resources",
    }
    if owner:
        payload["owner"] = owner
    template = parse_remote(template_url, "github")
    async with httpx.AsyncClient(timeout=TIMEOUT, follow_redirects=True) as client:
        try:
            created = await _generate_from_template(
                client,
                template,
                token,
                # Only the default branch: the rest of a template's branches are its
                # own business, not a starting point.
                {**payload, "include_all_branches": False},
            )
        except RepositoryError as error:
            if error.code != "repository.template_unusable":
                raise
            created = await _copy_template(client, template_url, token, payload)
    return {
        "url": str(created.get("html_url") or ""),
        "full_name": str(created.get("full_name") or ""),
        "provider": "github",
        "default_branch": str(created.get("default_branch") or "main"),
        "private": bool(created.get("private", private)),
    }


class SkillRepository:
    """One configured remote, talked to over its REST API."""

    def __init__(
        self,
        url: str,
        token: str,
        provider: str | None = None,
        client: httpx.AsyncClient | None = None,
    ):
        self.remote = parse_remote(url, provider)
        self.token = token
        self._client = client

    @property
    def provider(self) -> str:
        return self.remote["provider"]

    def _project(self) -> str:
        return (
            quote(self.remote["project"], safe="")
            if self.provider == "gitlab"
            else self.remote["project"]
        )

    def _url(self, suffix: str) -> str:
        base = self.remote["api"]
        return (
            f"{base}/repos/{self._project()}{suffix}"
            if self.provider == "github"
            else f"{base}/projects/{self._project()}{suffix}"
        )

    async def _request(
        self, client: httpx.AsyncClient, method: str, suffix: str, action: str, **kwargs
    ) -> httpx.Response:
        try:
            response = await client.request(
                method,
                self._url(suffix),
                headers=_auth_headers(self.remote, self.token),
                **kwargs,
            )
        except httpx.HTTPError as error:
            raise RepositoryError(
                502,
                "repository.unreachable",
                f"could not reach {self.remote['host']}: {type(error).__name__}",
            ) from None
        if response.status_code >= 400:
            raise _fail_for(response, action)
        return response

    async def _open(self):
        return self._client or httpx.AsyncClient(timeout=TIMEOUT, follow_redirects=True)

    async def branches(self) -> dict[str, Any]:
        client = await self._open()
        try:
            # GitHub hangs branches off the repository; GitLab off its repository
            # sub-resource. `/projects/:id/branches` simply does not exist.
            listing = await self._request(
                client,
                "GET",
                "/branches?per_page=100"
                if self.provider == "github"
                else "/repository/branches?per_page=100",
                "listing branches",
            )
            details = await self._request(client, "GET", "", "reading the project")
        finally:
            if client is not self._client:
                await client.aclose()
        names = [
            str(item.get("name", "")) for item in listing.json() if item.get("name")
        ]
        return {
            "default_branch": details.json().get("default_branch", ""),
            "branches": sorted(names),
        }

    async def push(
        self,
        branch: str,
        base: str,
        files: dict[str, str],
        message: str,
        binaries: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """`files` are text; `binaries` are base64, because an image is not text."""
        if not self.token:
            # A public repository reads fine unauthenticated, so it saves without a token
            # and its branch list fills in — everything looks connected right up until
            # the first write, which the provider answers with a 401. Reported from
            # there it reads as a token being rejected, sending people to reissue a
            # token they never had. Writing always needs one; say so before asking.
            raise RepositoryError(
                400,
                "repository.token_required",
                "exporting commits to the repository, which always needs an access"
                " token — add one in the repository settings, public or not",
            )
        binaries = binaries or {}
        client = await self._open()
        try:
            if self.provider == "github":
                await self._push_github(client, branch, base, files, binaries, message)
            else:
                await self._push_gitlab(client, branch, base, files, binaries, message)
        finally:
            if client is not self._client:
                await client.aclose()
        return {"branch": branch, "base": base, "files": sorted([*files, *binaries])}

    async def _push_github(
        self, client, branch, base, files, binaries, message
    ) -> None:
        head = await self._request(
            client, "GET", f"/git/ref/heads/{base}", f"reading {base}"
        )
        base_sha = head.json()["object"]["sha"]
        commit = await self._request(
            client, "GET", f"/git/commits/{base_sha}", "reading the base commit"
        )
        tree = await self._request(
            client,
            "POST",
            "/git/trees",
            "writing the tree",
            json={
                # Keeping base_tree means an export only touches the files it writes.
                "base_tree": commit.json()["tree"]["sha"],
                "tree": await self._tree_entries(client, files, binaries),
            },
        )
        created = await self._request(
            client,
            "POST",
            "/git/commits",
            "creating the commit",
            json={
                "message": message,
                "tree": tree.json()["sha"],
                "parents": [base_sha],
            },
        )
        commit_sha = created.json()["sha"]
        existing = await client.request(
            "GET",
            self._url(f"/git/ref/heads/{branch}"),
            headers=_auth_headers(self.remote, self.token),
        )
        if existing.status_code == 200:
            await self._request(
                client,
                "PATCH",
                f"/git/refs/heads/{branch}",
                f"updating {branch}",
                json={"sha": commit_sha, "force": False},
            )
        else:
            await self._request(
                client,
                "POST",
                "/git/refs",
                f"creating {branch}",
                json={"ref": f"refs/heads/{branch}", "sha": commit_sha},
            )

    async def _tree_entries(self, client, files, binaries) -> list[dict[str, Any]]:
        entries = [
            {"path": path, "mode": "100644", "type": "blob", "content": content}
            for path, content in sorted(files.items())
        ]
        # A tree entry carries text; anything binary has to become a blob first.
        for path, data in sorted(binaries.items()):
            blob = await self._request(
                client,
                "POST",
                "/git/blobs",
                f"writing {path}",
                json={"content": data, "encoding": "base64"},
            )
            entries.append(
                {
                    "path": path,
                    "mode": "100644",
                    "type": "blob",
                    "sha": blob.json()["sha"],
                }
            )
        return entries

    async def _push_gitlab(
        self, client, branch, base, files, binaries, message
    ) -> None:
        # GitLab has no upsert action, so each path needs to be classified first.
        actions = []
        for path, data in sorted(binaries.items()):
            probe = await client.request(
                "GET",
                self._url(
                    f"/repository/files/{quote(path, safe='')}?ref={quote(base, safe='')}"
                ),
                headers=_auth_headers(self.remote, self.token),
            )
            actions.append(
                {
                    "action": "update" if probe.status_code == 200 else "create",
                    "file_path": path,
                    "content": data,
                    "encoding": "base64",
                }
            )
        for path, content in sorted(files.items()):
            probe = await client.request(
                "GET",
                self._url(
                    f"/repository/files/{quote(path, safe='')}?ref={quote(base, safe='')}"
                ),
                headers=_auth_headers(self.remote, self.token),
            )
            actions.append(
                {
                    "action": "update" if probe.status_code == 200 else "create",
                    "file_path": path,
                    "content": content,
                }
            )
        payload = {"branch": branch, "commit_message": message, "actions": actions}
        existing = await client.request(
            "GET",
            self._url(f"/repository/branches/{quote(branch, safe='')}"),
            headers=_auth_headers(self.remote, self.token),
        )
        if existing.status_code != 200:
            payload["start_branch"] = base
        await self._request(
            client,
            "POST",
            "/repository/commits",
            f"committing to {branch}",
            json=payload,
        )

    async def read_file(self, client: httpx.AsyncClient, path: str, branch: str) -> str:
        if self.provider == "github":
            response = await self._request(
                client,
                "GET",
                f"/contents/{quote(path)}?ref={quote(branch, safe='')}",
                f"reading {path}",
            )
            body = response.json()
            if body.get("encoding") != "base64":
                raise RepositoryError(
                    502, "repository.upstream_error", f"unexpected encoding for {path}"
                )
            return base64.b64decode(body["content"]).decode()
        response = await self._request(
            client,
            "GET",
            f"/repository/files/{quote(path, safe='')}/raw?ref={quote(branch, safe='')}",
            f"reading {path}",
        )
        return response.text

    async def list_directory(
        self,
        client: httpx.AsyncClient,
        path: str,
        branch: str,
        directories: bool = False,
    ) -> list[str]:
        """Names directly under `path` — files, or directories — empty when absent."""
        if self.provider == "github":
            response = await client.request(
                "GET",
                self._url(f"/contents/{quote(path)}?ref={quote(branch, safe='')}"),
                headers=_auth_headers(self.remote, self.token),
            )
            if response.status_code == 404:
                return []
            if response.status_code >= 400:
                raise _fail_for(response, f"listing {path}")
            body = response.json()
            entries = body if isinstance(body, list) else []
            wanted = "dir" if directories else "file"
            return [str(item["name"]) for item in entries if item.get("type") == wanted]
        response = await client.request(
            "GET",
            self._url(
                f"/repository/tree?path={quote(path, safe='')}"
                f"&ref={quote(branch, safe='')}&per_page=100"
            ),
            headers=_auth_headers(self.remote, self.token),
        )
        if response.status_code == 404:
            return []
        if response.status_code >= 400:
            raise _fail_for(response, f"listing {path}")
        wanted = "tree" if directories else "blob"
        return [
            str(item["name"]) for item in response.json() if item.get("type") == wanted
        ]

    async def read_binary(
        self, client: httpx.AsyncClient, path: str, branch: str
    ) -> str:
        """One file as base64, for the images an article carries."""
        if self.provider == "github":
            response = await self._request(
                client,
                "GET",
                f"/contents/{quote(path)}?ref={quote(branch, safe='')}",
                f"reading {path}",
            )
            body = response.json()
            if body.get("encoding") != "base64":
                raise RepositoryError(
                    502, "repository.upstream_error", f"unexpected encoding for {path}"
                )
            return "".join(str(body["content"]).split())
        response = await self._request(
            client,
            "GET",
            f"/repository/files/{quote(path, safe='')}/raw?ref={quote(branch, safe='')}",
            f"reading {path}",
        )
        return base64.b64encode(response.content).decode()

    async def _pull_knowledge(
        self,
        client,
        prefix: str,
        parent_id: str | None,
        branch: str,
        found: list[dict[str, Any]],
    ) -> None:
        """Walk the tree: a directory is an article, and may hold more beneath it."""
        if len(found) > MAX_FILES:
            return
        for entry in await self.list_directory(
            client, prefix, branch, directories=True
        ):
            directory = f"{prefix}/{entry}"
            names = await self.list_directory(client, directory, branch)
            markdown = next((name for name in names if name.endswith(".md")), None)
            if not markdown:
                continue
            path = f"{directory}/{markdown}"
            article = _knowledge_document(
                path, await self.read_file(client, path, branch)
            )
            article["id"] = article["id"] or entry
            article["parent_id"] = parent_id
            article["assets"] = [
                {
                    "name": name,
                    "data": await self.read_binary(
                        client, f"{directory}/{name}", branch
                    ),
                }
                for name in names
                if not name.endswith(".md")
            ]
            found.append(article)
            await self._pull_knowledge(client, directory, article["id"], branch, found)

    async def pull(self, branch: str) -> dict[str, list[dict[str, Any]]]:
        """Everything the branch holds under `skills/` and `config-maps/`."""
        client = await self._open()
        try:
            skills, config_maps = [], []
            names = await self.list_directory(client, SKILLS_DIRECTORY, branch)
            for name in names:
                if not name.endswith(".md") or not SAFE_STEM.fullmatch(
                    name.removesuffix(".md")
                ):
                    continue
                path = f"{SKILLS_DIRECTORY}/{name}"
                content = await self.read_file(client, path, branch)
                if not content or len(content.encode()) > MAX_FILE_BYTES:
                    raise RepositoryError(
                        400,
                        "repository.invalid_skill",
                        f"{path} must contain 1 to {MAX_FILE_BYTES} bytes",
                    )
                skills.append(
                    {
                        "id": skill_identity(content),
                        "name": skill_name(path, content),
                        "content": content,
                        "path": path,
                    }
                )
            for name in await self.list_directory(
                client, CONFIG_MAPS_DIRECTORY, branch
            ):
                stem = name.removesuffix(".json")
                if not name.endswith(".json") or not SAFE_STEM.fullmatch(stem):
                    continue
                path = f"{CONFIG_MAPS_DIRECTORY}/{name}"
                config_maps.append(
                    {
                        **_config_map_document(
                            path, await self.read_file(client, path, branch)
                        ),
                        "name": stem,
                        "path": path,
                    }
                )
            knowledge: list[dict[str, Any]] = []
            await self._pull_knowledge(
                client, KNOWLEDGE_DIRECTORY, None, branch, knowledge
            )
            if len(skills) + len(config_maps) + len(knowledge) > MAX_FILES:
                raise RepositoryError(
                    400, "repository.too_many_files", "the branch holds too many files"
                )
            return {
                "skills": skills,
                "config_maps": config_maps,
                "knowledge": knowledge,
            }
        finally:
            if client is not self._client:
                await client.aclose()


def _knowledge_document(path: str, raw: str) -> dict[str, Any]:
    """Frontmatter plus content. Some articles use `name`, some `title`; accept both."""
    match = re.match(r"^---\s*\n(.*?)\n---\n?(.*)$", raw, re.DOTALL)
    if not match:
        raise RepositoryError(
            400, "repository.invalid_knowledge", f"{path} has no frontmatter"
        )
    meta: dict[str, str] = {}
    for line in match.group(1).splitlines():
        key, separator, value = line.partition(":")
        if separator:
            meta[key.strip()] = value.strip()
    tags = re.match(r"^\[(.*)\]$", meta.get("tags", ""))
    name = meta.get("name") or meta.get("title") or ""
    if not name:
        raise RepositoryError(
            400, "repository.invalid_knowledge", f"{path} has no name"
        )
    article_id = meta.get("id", "")
    return {
        "id": article_id if SAFE_STEM.fullmatch(article_id) else "",
        "name": name[:200],
        "description": meta.get("description", "")[:2_000],
        "tags": [tag.strip() for tag in tags.group(1).split(",") if tag.strip()]
        if tags
        else [],
        "content": match.group(2),
    }


def _config_map_document(path: str, raw: str) -> dict[str, Any]:
    try:
        document = json.loads(raw)
    except json.JSONDecodeError:
        raise RepositoryError(
            400, "repository.invalid_config_map", f"{path} is not valid JSON"
        ) from None
    if not isinstance(document, dict):
        raise RepositoryError(
            400, "repository.invalid_config_map", f"{path} is not an object"
        )
    normal = document.get("normal_values") or {}
    if not isinstance(normal, dict) or any(not isinstance(key, str) for key in normal):
        raise RepositoryError(
            400, "repository.invalid_config_map", f"{path} has malformed normal_values"
        )
    secrets = document.get("secret_values") or []
    if not isinstance(secrets, list) or any(
        not isinstance(key, str) for key in secrets
    ):
        raise RepositoryError(
            400, "repository.invalid_config_map", f"{path} has malformed secret_values"
        )
    return {
        "title": str(document.get("title") or "")[:200],
        "description": str(document.get("description") or "")[:2_000],
        "normal_values": {key: str(value) for key, value in normal.items()},
        "secret_values": [key for key in secrets],
    }


def knowledge_markdown(article: dict[str, Any]) -> str:
    """Frontmatter plus content, exactly as the repository in the wild writes it."""
    tags = ", ".join(str(tag) for tag in article.get("tags") or [])
    lines = [
        "---",
        f"id: {article['id']}",
        f"name: {article['name']}",
        f"description: {article.get('description', '')}",
    ]
    if tags:
        lines.append(f"tags: [{tags}]")
    lines.append("---")
    return "\n".join(lines) + "\n" + (article.get("content") or "")


def knowledge_paths(
    articles: list[dict[str, Any]],
) -> dict[str, str]:
    """Directory per article, nested under its parent, keyed by article id."""
    by_parent: dict[str | None, list[dict[str, Any]]] = {}
    for article in articles:
        by_parent.setdefault(article.get("parent_id"), []).append(article)
    paths: dict[str, str] = {}
    frontier = [(None, KNOWLEDGE_DIRECTORY)]
    while frontier:
        parent, prefix = frontier.pop()
        for article in sorted(by_parent.get(parent, []), key=lambda item: item["name"]):
            directory = f"{prefix}/{article['id']}"
            paths[article["id"]] = directory
            frontier.append((article["id"], directory))
    return paths


def build_files(
    skills: list[dict[str, Any]], config_maps: list[dict[str, Any]]
) -> dict[str, str]:
    """The exact file set an export writes.

    A config map's secret values appear as names only: the values stay in the account,
    which is the whole reason these repositories can be shared.
    """
    files: dict[str, str] = {}
    used: set[str] = set()

    def unique(base: str, suffix: str) -> str:
        stem = base
        counter = 2
        while stem in used:
            stem = f"{base}-{counter}"
            counter += 1
        used.add(stem)
        return f"{stem}{suffix}"

    for skill in skills:
        # The exported file carries the account row's id, so a branch that is pulled back
        # — here or into another account — updates the same skill instead of a namesake.
        files[f"{SKILLS_DIRECTORY}/{unique(slug(skill['name']), '.md')}"] = (
            with_skill_identity(skill["content"], skill["id"])
        )
    used.clear()
    for config_map in config_maps:
        document = {
            "title": config_map.get("title") or config_map["name"],
            "description": config_map.get("description", ""),
            "normal_values": config_map.get("normal_values") or {},
            "secret_values": sorted(config_map.get("secret_values") or []),
        }
        path = f"{CONFIG_MAPS_DIRECTORY}/{unique(slug(config_map['name']), '.json')}"
        files[path] = json.dumps(document, indent=4) + "\n"
    return files
