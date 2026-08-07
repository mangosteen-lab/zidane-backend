"""Transport for hub contents: a Git URL, GitHub's REST API, or a local folder.

Both satisfy `HubProvider`, so `hub_sync` never branches on where a hub lives. The folder
provider is not a test fixture — it is how a locally cloned hub, or a repo on a shared
volume, is supported.

Files are addressed by repo-relative path and identified by a **git blob sha**, computed
the same way in both providers so `content_sha` means the same thing everywhere and an
import can skip unchanged files without reading them.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import logging
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

logger = logging.getLogger("zidane.hub_providers")

GITHUB_API = "https://api.github.com"
# Anything larger is almost certainly not a Zidane resource, and pulling it would be a
# denial-of-service against the import path.
MAX_FILE_BYTES = 1024 * 1024


def blob_sha(content: str) -> str:
    """Git's object id for a blob: sha1 of "blob <len>\\0<content>"."""
    data = content.encode("utf-8")
    return hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()


@dataclass
class HubFile:
    path: str
    sha: str
    size: int = 0


class HubError(RuntimeError):
    pass


class HubConflict(HubError):
    """Raised when a write would clobber an upstream change."""


class HubProvider(Protocol):
    async def list_files(self) -> list[HubFile]: ...
    async def read_file(self, path: str) -> str: ...
    async def write(self, changes: dict[str, str | None], message: str,
                    expected: dict[str, str] | None = None) -> str: ...
    async def head_sha(self) -> str: ...


class FolderProvider:
    """A hub on the local filesystem."""

    name = "folder"

    def __init__(self, root: str | Path):
        self._root = Path(root).expanduser()

    async def list_files(self) -> list[HubFile]:
        if not self._root.exists():
            return []
        if not self._root.is_dir():
            raise HubError(f"{self._root} is not a directory")
        files: list[HubFile] = []
        try:
            for path in sorted(self._root.rglob("*")):
                if not path.is_file() or ".git/" in path.as_posix():
                    continue
                size = path.stat().st_size
                if size > MAX_FILE_BYTES:
                    logger.warning("skipping oversized hub file %s (%d bytes)", path, size)
                    continue
                files.append(HubFile(path=path.relative_to(self._root).as_posix(),
                                     sha=blob_sha(_read(path)), size=size))
        except OSError as exc:
            raise HubError(f"cannot read {self._root}: {exc}") from exc
        return files

    async def read_file(self, path: str) -> str:
        target = self._root / path
        if not target.is_file():
            raise HubError(f"{path} not found")
        try:
            return _read(target)
        except OSError as exc:
            raise HubError(f"cannot read {target}: {exc}") from exc

    async def write(self, changes: dict[str, str | None], message: str,
                    expected: dict[str, str] | None = None) -> str:
        expected = expected or {}
        # Check every expected sha before touching anything: a partially applied export
        # leaves the repo in a state neither side believes in.
        for path, sha in expected.items():
            target = self._root / path
            if target.is_file() and blob_sha(_read(target)) != sha:
                raise HubConflict(f"{path} changed upstream; import first")
        try:
            for path, content in changes.items():
                target = self._root / path
                if content is None:
                    target.unlink(missing_ok=True)
                    continue
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content, encoding="utf-8")
        except OSError as exc:
            raise HubError(f"cannot write {self._root}: {exc}") from exc
        return await self.head_sha()

    async def head_sha(self) -> str:
        """A digest of the whole tree. Folder hubs have no commits, so this stands in as
        the "did anything change" marker."""
        digest = hashlib.sha1()
        for file in await self.list_files():
            digest.update(f"{file.path}:{file.sha}".encode())
        return digest.hexdigest()


class GitProvider:
    """A read-only checkout of any URL understood by git.

    This covers GitHub, GitLab and self-hosted SSH endpoints without coupling Zidane to
    either vendor's API. Authentication comes from the service account's normal git/SSH
    configuration; interactive credential prompts are disabled so an API request cannot
    hang indefinitely.
    """

    name = "git"

    def __init__(self, repo_url: str, branch: str = "main"):
        self._repo_url = repo_url.strip()
        self._branch = branch.strip() or "main"
        self._temp: tempfile.TemporaryDirectory[str] | None = None
        self._root: Path | None = None

    async def _checkout(self) -> Path:
        if self._root is not None:
            return self._root
        if not self._repo_url:
            raise HubError("git repository URL is empty")
        self._temp = tempfile.TemporaryDirectory(prefix="zidane-hub-")
        self._root = Path(self._temp.name) / "repo"
        await self._git(
            "clone", "--depth", "1", "--single-branch", "--branch", self._branch,
            "--", self._repo_url, str(self._root))
        return self._root

    async def _git(self, *args: str, cwd: Path | None = None) -> str:
        env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
        try:
            process = await asyncio.create_subprocess_exec(
                "git", "-c", "credential.interactive=never", *args,
                cwd=str(cwd) if cwd else None, env=env,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        except OSError as exc:
            raise HubError(f"cannot run git: {exc}") from exc
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=60)
        except TimeoutError as exc:
            process.kill()
            await process.communicate()
            raise HubError(f"git {args[0]} timed out after 60 seconds") from exc
        if process.returncode:
            detail = stderr.decode("utf-8", errors="replace").strip()
            raise HubError(f"git {args[0]} failed: {detail[-1000:] or 'unknown error'}")
        return stdout.decode("utf-8", errors="replace").strip()

    async def list_files(self) -> list[HubFile]:
        return await FolderProvider(await self._checkout()).list_files()

    async def read_file(self, path: str) -> str:
        return await FolderProvider(await self._checkout()).read_file(path)

    async def write(self, changes: dict[str, str | None], message: str,
                    expected: dict[str, str] | None = None) -> str:
        raise HubError("Git URL hubs export to a local folder; provide folder_path")

    async def head_sha(self) -> str:
        root = await self._checkout()
        return await self._git("rev-parse", "HEAD", cwd=root)


class GitHubProvider:
    """A hub in a GitHub repository, over the REST API."""

    name = "github"

    def __init__(self, repo: str, branch: str = "main", token: str = "",
                 client: Any = None):
        self._repo = repo.strip("/")
        self._branch = branch
        self._token = token
        self._client = client

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/vnd.github+json",
                   "X-GitHub-Api-Version": "2022-11-28"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        return headers

    async def _http(self) -> Any:
        if self._client is not None:
            return self._client
        import httpx

        self._client = httpx.AsyncClient(timeout=30.0)
        return self._client

    async def _get(self, url: str, **params: Any) -> Any:
        client = await self._http()
        response = await client.get(url, headers=self._headers(), params=params or None)
        if response.status_code == 404:
            raise HubError(f"not found: {url}")
        if response.status_code == 403 and "rate limit" in response.text.lower():
            raise HubError("GitHub rate limit reached; attach a token to this hub")
        if response.status_code >= 400:
            raise HubError(f"GitHub {response.status_code}: {response.text[:200]}")
        return response.json()

    async def head_sha(self) -> str:
        data = await self._get(f"{GITHUB_API}/repos/{self._repo}/branches/{self._branch}")
        return data["commit"]["sha"]

    async def list_files(self) -> list[HubFile]:
        tree = await self._get(
            f"{GITHUB_API}/repos/{self._repo}/git/trees/{self._branch}", recursive="1")
        if tree.get("truncated"):
            # Silently importing a truncated tree would look like mass deletion on the
            # next prune. Refuse instead.
            raise HubError("repository tree is too large for a single listing; "
                           "narrow the hub with root_path")
        return [HubFile(path=node["path"], sha=node["sha"], size=node.get("size", 0))
                for node in tree.get("tree", [])
                if node.get("type") == "blob" and node.get("size", 0) <= MAX_FILE_BYTES]

    async def read_file(self, path: str) -> str:
        data = await self._get(f"{GITHUB_API}/repos/{self._repo}/contents/{path}",
                               ref=self._branch)
        if data.get("encoding") != "base64":
            raise HubError(f"unexpected encoding for {path}")
        return base64.b64decode(data["content"]).decode("utf-8", errors="replace")

    async def write(self, changes: dict[str, str | None], message: str,
                    expected: dict[str, str] | None = None) -> str:
        """Write every change as a single commit via the Git data API.

        One commit rather than per-file Contents calls: an export is one logical change,
        and a half-applied export is much harder to reason about than a rejected one.
        """
        client = await self._http()
        expected = expected or {}
        base_sha = await self.head_sha()
        base = await self._get(f"{GITHUB_API}/repos/{self._repo}/git/commits/{base_sha}")

        current = {f.path: f.sha for f in await self.list_files()}
        for path, sha in expected.items():
            if path in current and current[path] != sha:
                raise HubConflict(f"{path} changed upstream; import first")

        tree_entries: list[dict[str, Any]] = []
        for path, content in changes.items():
            if content is None:
                # A null sha is GitHub's delete marker in a tree update.
                tree_entries.append({"path": path, "mode": "100644", "type": "blob",
                                     "sha": None})
            else:
                tree_entries.append({"path": path, "mode": "100644", "type": "blob",
                                     "content": content})
        if not tree_entries:
            return base_sha

        response = await client.post(
            f"{GITHUB_API}/repos/{self._repo}/git/trees", headers=self._headers(),
            json={"base_tree": base["tree"]["sha"], "tree": tree_entries})
        if response.status_code >= 400:
            raise HubError(f"tree create failed: {response.text[:200]}")
        tree_sha = response.json()["sha"]

        response = await client.post(
            f"{GITHUB_API}/repos/{self._repo}/git/commits", headers=self._headers(),
            json={"message": message, "tree": tree_sha, "parents": [base_sha]})
        if response.status_code >= 400:
            raise HubError(f"commit failed: {response.text[:200]}")
        commit_sha = response.json()["sha"]

        response = await client.patch(
            f"{GITHUB_API}/repos/{self._repo}/git/refs/heads/{self._branch}",
            headers=self._headers(), json={"sha": commit_sha})
        if response.status_code >= 400:
            raise HubConflict(f"ref update rejected: {response.text[:200]}")
        return commit_sha


def build_provider(hub: Any) -> HubProvider:
    if hub.provider == "folder":
        if not hub.folder_path:
            raise HubError(f"hub {hub.name!r} has no folder_path")
        return FolderProvider(hub.folder_path)
    if hub.provider == "git" or hub.provider == "gitlab" or (
            hub.provider == "github" and _looks_like_git_url(hub.repo)):
        if not hub.repo:
            raise HubError(f"hub {hub.name!r} has no repository URL")
        return GitProvider(hub.repo, hub.branch)
    if hub.provider == "github":
        if not hub.repo:
            raise HubError(f"hub {hub.name!r} has no repo")
        return GitHubProvider(hub.repo, hub.branch, hub.token)
    raise HubError(f"unknown hub provider {hub.provider!r}")


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


def _looks_like_git_url(repo: str) -> bool:
    value = repo.strip()
    return "://" in value or ("@" in value and ":" in value.split("@", 1)[1])
