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

import base64
import json
import re
from typing import Any
from urllib.parse import quote, urlparse

import httpx

SKILLS_DIRECTORY = "skills"
CONFIG_MAPS_DIRECTORY = "config-maps"
MAX_FILE_BYTES = 1_000_000
MAX_FILES = 2_000
SAFE_BRANCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,199}")
SAFE_STEM = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,119}")
FRONTMATTER_NAME = re.compile(r"^---\s*\n(.*?)\n---", re.DOTALL)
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
    if response.status_code in {401, 403}:
        return RepositoryError(
            403, "repository.forbidden", f"the token was refused while {action}"
        )
    if response.status_code == 404:
        return RepositoryError(404, "repository.not_found", f"not found while {action}")
    return RepositoryError(
        502,
        "repository.upstream_error",
        f"the provider returned {response.status_code} while {action}",
    )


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
        self, branch: str, base: str, files: dict[str, str], message: str
    ) -> dict[str, Any]:
        client = await self._open()
        try:
            if self.provider == "github":
                await self._push_github(client, branch, base, files, message)
            else:
                await self._push_gitlab(client, branch, base, files, message)
        finally:
            if client is not self._client:
                await client.aclose()
        return {"branch": branch, "base": base, "files": sorted(files)}

    async def _push_github(self, client, branch, base, files, message) -> None:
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
                "tree": [
                    {"path": path, "mode": "100644", "type": "blob", "content": content}
                    for path, content in sorted(files.items())
                ],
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

    async def _push_gitlab(self, client, branch, base, files, message) -> None:
        # GitLab has no upsert action, so each path needs to be classified first.
        actions = []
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
        self, client: httpx.AsyncClient, path: str, branch: str
    ) -> list[str]:
        """File names directly under `path`, or an empty list when it is absent."""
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
            return [str(item["name"]) for item in entries if item.get("type") == "file"]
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
        return [
            str(item["name"]) for item in response.json() if item.get("type") == "blob"
        ]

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
            if len(skills) + len(config_maps) > MAX_FILES:
                raise RepositoryError(
                    400, "repository.too_many_files", "the branch holds too many files"
                )
            return {"skills": skills, "config_maps": config_maps}
        finally:
            if client is not self._client:
                await client.aclose()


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
        files[f"{SKILLS_DIRECTORY}/{unique(slug(skill['name']), '.md')}"] = skill[
            "content"
        ]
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
