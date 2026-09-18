---
name: git-ssh
description: Clone, fetch and push to one git host over SSH, using a deploy or account key. Use when a repository URL on that host is git@host:… or ssh://git@host/… and no HTTPS API covers it.
---

# Git over SSH

This connector holds a private key for **one** git host. It is for repositories no
token-based connector can reach — a Gerrit, a Bitbucket Server, a plain `git@` box, or
an instance whose HTTPS is not available or not trusted.

Your environment holds:

- `$GIT_{NAME}_HOST` — the hostname, with no scheme and no port
- `$GIT_{NAME}_PORT` — the SSH port, `22` unless the host says otherwise
- `$GIT_{NAME}_USER` — the SSH user, almost always `git`
- `$GIT_{NAME}_KEY` — the private key itself
- `$GIT_{NAME}_KNOWN_HOSTS` — the host's public key, when one was pinned

It does **not** give you an API. Issues, reviews and pipelines are not here — this is
clone, fetch and push, and nothing else.

## Set it up once

`$HOME` is shared and durable, so this is done once and is there for every later
conversation. Check first, and skip it if the config block is already present:

```bash
HOST="$GIT_{NAME}_HOST"
grep -q "Host $HOST\$" ~/.ssh/config 2>/dev/null || {
  mkdir -p ~/.ssh && chmod 700 ~/.ssh

  printf '%s\n' "$GIT_{NAME}_KEY" > ~/.ssh/id_{NAME}
  chmod 600 ~/.ssh/id_{NAME}

  # Pinned host key if there is one; otherwise trust on first use below.
  [ -n "$GIT_{NAME}_KNOWN_HOSTS" ] && printf '%s\n' "$GIT_{NAME}_KNOWN_HOSTS" >> ~/.ssh/known_hosts

  cat >> ~/.ssh/config <<EOF
Host $HOST
  HostName $HOST
  Port ${GIT_{NAME}_PORT:-22}
  User ${GIT_{NAME}_USER:-git}
  IdentityFile ~/.ssh/id_{NAME}
  IdentitiesOnly yes
  StrictHostKeyChecking accept-new
EOF
  chmod 600 ~/.ssh/config
}
```

`IdentitiesOnly yes` matters: without it ssh offers every key it can find, and a host
that limits authentication attempts rejects you before reaching the right one — which
reads as a bad key rather than as too many.

Because the port lives in the config, **you do not need it in the URL and you do not
need any `insteadOf` rewriting.** `git clone git@$HOST:group/project.git` and
`git clone ssh://git@$HOST:2222/group/project.git` both work from here.

## Using it

Clone into `$AI_AGENT_SESSION_WORKSPACE_DIR`, which belongs to this conversation and is
removed with it. Do not clone into `$HOME` — that is shared with every other
conversation on this agent.

```bash
cd "$AI_AGENT_SESSION_WORKSPACE_DIR"
git clone --depth 50 "git@$HOST:group/project.git"
```

Check access without cloning anything:

```bash
git ls-remote "git@$HOST:group/project.git" | head
```

## When it fails

Read the error rather than retrying — none of these are fixed by trying again.

**`Permission denied (publickey)`** — the host does not accept this key for that
repository. Say so, and say which repository. Do not ask for another key and do not
generate one: the key is set on this connector by its owner.

**`Host key verification failed`** — the host's key changed, or a pinned
`known_hosts` entry disagrees with what the host presented. Stop and report it. Do not
delete the entry or pass `StrictHostKeyChecking=no` to get past it; that is the one
check standing between you and a machine impersonating the host.

**`Connection refused` / `Connection timed out`** — the port or the host is wrong, or
this agent has no route to it. Report what you tried, including the port.

**`does not appear to be a git repository`** — you authenticated fine and the path is
wrong. Check the group and project names.

## Pushing

Pushing is a change to a real repository other people depend on. Say what you are about
to push and get agreement before the first push in a conversation. Never force-push, and
never push to the default branch unless the person asked for that in this conversation.

The image sets a system-wide git identity, so a commit will not fail outright — but it
will be attributed to the agent. If the person cares whose name is on it, ask.

## Reporting back

Give the branch and the remote URL for anything you pushed. When you only read, answer
the question rather than replaying the command output.
