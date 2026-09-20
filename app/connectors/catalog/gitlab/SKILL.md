---
name: gitlab
description: Read and act on GitLab — merge requests, issues, pipelines, jobs and repositories — on gitlab.com or a self-hosted instance. Use when the task names a GitLab project, an MR or issue number, or a GitLab URL.
---

# GitLab

Work through the `glab` CLI, not the REST API directly. It is installed, it reads
`$GITLAB_TOKEN` from your environment, and it handles pagination and error shapes for
you. Reach for `glab api` when a command does not exist for what you need, and for plain
`curl` only when `glab api` cannot express it.

Your environment holds:

- `$GITLAB_TOKEN` — the API token. Always set; it is what `glab` authenticates with
- `$GITLAB_URL` — the instance base URL
- `$GITLAB_SSH_KEY` — a private key for cloning over SSH, **if one was set**
- `$GITLAB_SSH_HOST` — where SSH answers, if that is not the host in `$GITLAB_URL`
- `$GITLAB_SSH_PORT` — the SSH port, `22` unless set
- `$GITLAB_SSH_KNOWN_HOSTS` — the host's public key, if one was pinned

The last four are optional and are often unset. **`$GITLAB_SSH_KEY` is the one that
decides how you clone** — see *Working in a checkout* below. Test with `[ -n "$VAR" ]`
rather than assuming; an unset value is a normal state here, not a fault to report.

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

`git@gitlab.example.com:group/project.git` is an **SSH** URL. Which of the two routes
below you take depends on one thing, so check it first:

```bash
[ -n "$GITLAB_SSH_KEY" ] && echo "key: clone over SSH" || echo "no key: rewrite to HTTPS"
```

**Do not set up both.** An `insteadOf` rewrite is applied before the SSH config is ever
consulted, so a leftover rewrite silently sends every clone over HTTPS and the key is
never used — which looks like the key being ignored. This prints any rewrite that is
already in place:

```bash
git config --global --get-regexp 'url\..*insteadOf'
```

#### With a key: clone over SSH

`$HOME` is shared and durable, so this is done once and is there for every later
conversation. Check first, and skip it if the block is already present:

```bash
URL_HOST="${GITLAB_URL#*://}"; URL_HOST="${URL_HOST%%:*}"   # host from the instance URL
SSH_HOST="${GITLAB_SSH_HOST:-$URL_HOST}"                    # where SSH actually answers

grep -q "Host $URL_HOST\$" ~/.ssh/config 2>/dev/null || {
  mkdir -p ~/.ssh && chmod 700 ~/.ssh

  printf '%s\n' "$GITLAB_SSH_KEY" > ~/.ssh/id_gitlab
  chmod 600 ~/.ssh/id_gitlab

  # Pinned host key if there is one; otherwise trust on first use below.
  [ -n "$GITLAB_SSH_KNOWN_HOSTS" ] && printf '%s\n' "$GITLAB_SSH_KNOWN_HOSTS" >> ~/.ssh/known_hosts

  cat >> ~/.ssh/config <<EOF
Host $URL_HOST
  HostName $SSH_HOST
  Port ${GITLAB_SSH_PORT:-22}
  User git
  IdentityFile ~/.ssh/id_gitlab
  IdentitiesOnly yes
  StrictHostKeyChecking accept-new
EOF
  chmod 600 ~/.ssh/config
}
```

Strip the port off `$GITLAB_URL` as above. A self-hosted instance often serves the API
on a non-default HTTPS port, and that port has nothing to do with the SSH one —
carrying it into the ssh config produces a connection error that reads as the host
being down.

`Host` is the name that appears in URLs and `HostName` is where ssh connects, which is
what lets `git@gitlab.example.com:…` reach a separate git host behind a load balancer.
`IdentitiesOnly yes` matters too: without it ssh offers every key it can find, and a
host that limits authentication attempts rejects you before reaching the right one —
which reads as a bad key rather than as too many.

Because the port lives in the config, **you do not need it in the URL and you do not
need any rewriting.** The `git@` URLs pinned in a `.gitmodules` work as written too.

```bash
cd "$AI_AGENT_SESSION_WORKSPACE_DIR"
git clone --depth 50 "git@$URL_HOST:group/project.git"
cd project
git submodule update --init --recursive
git fetch origin && git push origin HEAD:refs/heads/BRANCH
```

The connector's health check tests the **token**, not this key — it is an HTTP probe
against the API. So check the key yourself before relying on it:

```bash
ssh -T "git@$URL_HOST"    # "Welcome to GitLab, @user!"
git ls-remote "git@$URL_HOST:group/project.git" | head -1
```

A one-off clone without writing any config — useful when you do not want to touch
`$HOME`, and the only way to use a key that is set but whose host block you have not
written:

```bash
printf '%s\n' "$GITLAB_SSH_KEY" > "$TMPDIR/gl_key" && chmod 600 "$TMPDIR/gl_key"
GIT_SSH_COMMAND="ssh -i $TMPDIR/gl_key -o IdentitiesOnly=yes -p ${GITLAB_SSH_PORT:-22}" \
  git clone "git@${GITLAB_SSH_HOST:-$URL_HOST}:group/project.git"
```

`Permission denied (publickey)` means the host does not accept this key for that
project. Say so, and say which project. Do not generate a key and do not ask for one:
the key is set on this connector by its owner.

#### Without a key: rewrite to HTTPS

With no key, an SSH URL fails with `Permission denied (publickey)` however valid the
token is. You cannot fix that by retrying, and you must not ask for a key.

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
