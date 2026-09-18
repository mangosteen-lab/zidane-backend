---
name: gitlab
description: Read and act on GitLab — merge requests, issues, pipelines, jobs and repositories — on gitlab.com or a self-hosted instance. Use when the task names a GitLab project, an MR or issue number, or a GitLab URL.
---

# GitLab

Work through the `glab` CLI, not the REST API directly. It is installed, it reads
`$GITLAB_TOKEN` from your environment, and it handles pagination and error shapes for
you. Reach for `glab api` when a command does not exist for what you need, and for plain
`curl` only when `glab api` cannot express it.

`$GITLAB_URL` is the instance — `https://gitlab.com`, or your own host. `glab` wants the
host rather than the URL, so derive it once at the top of any shell work:

```bash
export GITLAB_HOST="${GITLAB_URL#*://}"
```

Strip whatever scheme is there, not `https://` specifically — an internal instance often
serves plain http, and leaving `http://` on the front makes `glab` fail in a way that
reads as an auth problem.

Without this, a self-hosted instance is silently treated as gitlab.com and every lookup
returns "404 Project Not Found" for a project that plainly exists.

## Before you start

```bash
glab auth status
```

If that fails, stop and say so plainly: the token is missing, expired, or lacks the
scope. Do not work around it, and do not ask the person to paste a token into the
conversation — it is set on this connector by its owner.

A token needs `api` to do anything below, and `write_repository` to push.

## Naming a project

Almost every command takes `-R`, and GitLab projects live in nested groups, so the
full path is `group/subgroup/project` — not just the last part:

```bash
glab mr list -R mstr-kiai/platform/halyard
```

In `glab api` the same path must be **URL-encoded**, every slash included. This is the
single most common mistake against the GitLab API, and it fails as a 404 that reads as
"no such project" rather than "you encoded it wrong":

```bash
PROJECT="mstr-kiai%2Fplatform%2Fhalyard"
glab api "projects/$PROJECT" | jq '{id, path_with_namespace, default_branch}'
```

The numeric project id works everywhere and needs no encoding, so it is worth reading
once and reusing within a conversation.

## Reading

```bash
glab mr list -R GROUP/PROJECT
glab mr view 42 -R GROUP/PROJECT --comments
glab mr diff 42 -R GROUP/PROJECT
glab issue list -R GROUP/PROJECT
glab issue view 17 -R GROUP/PROJECT --comments
glab ci list -R GROUP/PROJECT
glab ci view -R GROUP/PROJECT
```

For specific fields rather than the human rendering, go through the API and `jq` — it is
shorter to read and far less likely to be misparsed:

```bash
glab api "projects/$PROJECT/merge_requests?state=opened&per_page=100" \
  | jq '.[] | {iid, title, author: .author.username, draft}'

glab api "projects/$PROJECT/pipelines?ref=main&per_page=20" \
  | jq '.[] | {id, status, sha: .sha[0:8], web_url}'
```

Note `iid` and not `id`: the number people use — the one in the URL and in
`glab mr view 42` — is the **project-scoped** `iid`. The `id` field is a global id that
will silently address a different merge request entirely.

Ask for `per_page` explicitly. The default is 20, and a list that quietly stops at 20 is
worse than one that errors.

## Writing

Everything below changes state on a real project other people depend on. **Say what you
are about to do and get agreement before the first one in a conversation** — after that,
carry on within what was agreed.

```bash
glab mr note 42 -R GROUP/PROJECT -m "…"
glab issue note 17 -R GROUP/PROJECT -m "…"
glab mr approve 42 -R GROUP/PROJECT
glab issue close 17 -R GROUP/PROJECT
```

Never `glab mr merge`, force-push, delete a branch, or cancel somebody's pipeline unless
the person asked for that specific action in this conversation. A merge is not a detail
you fill in on their behalf.

For a body longer than a sentence, write a file in `$AI_AGENT_SESSION_WORKSPACE_DIR` and
pass `-F` where the command takes one, or send it through the API with `--field`:

```bash
glab api --method POST "projects/$PROJECT/merge_requests/42/notes" \
  --field "body=$(cat "$AI_AGENT_SESSION_WORKSPACE_DIR/note.md")"
```

## Working in a checkout

Clone into `$AI_AGENT_SESSION_WORKSPACE_DIR`, which belongs to this conversation and is
removed with it. Do not clone into `$HOME` — that is shared with every other
conversation on this agent.

```bash
cd "$AI_AGENT_SESSION_WORKSPACE_DIR"
glab repo clone GROUP/PROJECT -- --depth 50
```

### SSH-style URLs

`git@gitlab.example.com:group/project.git` is an **SSH** URL. It needs a private key, and
this connector has a token — so it fails with `Permission denied (publickey)` however
valid the token is. You cannot fix that by retrying, and you must not ask for a key.

Teach git to fetch those URLs over HTTPS instead, where the token works. `$HOME` is
shared and durable, so this is done once and is there for every later conversation:

```bash
BASE="${GITLAB_URL%/}"
HOST="${BASE#*://}"
AUTH="${BASE%%://*}://oauth2:${GITLAB_TOKEN}@$HOST"

git config --global --replace-all url."$AUTH/".insteadOf "git@$HOST:"
git config --global --add         url."$AUTH/".insteadOf "ssh://git@$HOST/"
```

Derive the scheme from `$GITLAB_URL` rather than assuming `https`. A self-hosted
instance on an internal network often serves plain http, and rewriting to a scheme it
does not answer on fails as a connection error that looks like the host is down.

**A non-default SSH port needs a rule of its own.** `insteadOf` is a literal prefix
match, so `ssh://git@host/` does not match `ssh://git@host:22222/` — the URL is left
alone and the clone fails on the key it was never going to have. When a URL carries an
explicit port, add that prefix too:

```bash
PORT=22222   # whatever the URL you were given actually says
git config --global --add url."$AUTH/".insteadOf "ssh://git@$HOST:$PORT/"
```

Check your work before blaming the token — this prints the URL git will really use:

```bash
git ls-remote --get-url "ssh://git@$HOST:$PORT/group/project.git"
```

If that still comes back as `ssh://`, no rule matched it and no token will help.

`insteadOf` takes more than one value, and plain `git config` **replaces** rather than
appends — write the later lines without `--add` and the earlier rules are silently gone,
so those URLs go on failing while `git config --get` looks like it worked.

This matters most for **submodules**: a `.gitmodules` that pins `git@` URLs cannot be
edited around, and `git submodule update --init` fails on every one of them until the
rewrite is in place.

Note that this writes the token into `~/.gitconfig`, which is shared by every session on
this agent. That is the trade for cloning without a key; do not also print the file, and
do not copy it into a workspace that might be committed. Where `$GITLAB_URL` is plain
http, the token also crosses the network in the clear on every fetch — say so once if
somebody asks you to set this up against an http instance, then do as they ask.

## Reporting back

Give the person the `web_url` of anything you created or changed — it is the only part of
your answer they can act on. When you read a lot and changed nothing, say what you
concluded rather than replaying the command output.
