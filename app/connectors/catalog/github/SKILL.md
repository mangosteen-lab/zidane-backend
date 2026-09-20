---
name: github
description: Read and act on GitHub — issues, pull requests, reviews, releases, Actions runs — for any repository the configured token can see. Use when the task names a GitHub repository, a PR or issue number, or a github.com URL.
---

# GitHub

Work through the `gh` CLI, not the REST API directly. `gh` is authenticated from
`$GH_TOKEN` in your environment, handles pagination and rate limits, and prints JSON on
demand. Reach for `curl` only for an endpoint `gh` does not cover, and then use
`gh api` first — it signs the request for you.

Your environment holds:

- `$GH_TOKEN` — the API token. Always set; it is what `gh` authenticates with
- `$GH_HOST` — the GitHub host, `github.com` unless this is Enterprise Server
- `$GH_SSH_KEY` — a private key for cloning over SSH, **if one was set**
- `$GH_SSH_HOST` — where SSH answers, if that is not `$GH_HOST`
- `$GH_SSH_PORT` — the SSH port, `22` unless set
- `$GH_SSH_KNOWN_HOSTS` — the host's public key, if one was pinned

The last four are optional and are often unset. **`$GH_SSH_KEY` is the one that
decides how you clone** — see *Working in a checkout* below. Test with `[ -n "$VAR" ]`
rather than assuming; an unset value is a normal state here, not a fault to report.

## Before you start

Check that the token is working and see who you are acting as:

```bash
gh auth status
```

If that fails, stop and say so plainly: the token is missing, expired, or lacks the
scope. Do not try to work around it, and do not ask the person to paste a token into
the conversation — it is set on this connector by its owner.

## Reading

```bash
gh repo view OWNER/REPO
gh issue list --repo OWNER/REPO --state open --limit 50
gh issue view 123 --repo OWNER/REPO --comments
gh pr list --repo OWNER/REPO --state open
gh pr view 456 --repo OWNER/REPO --comments
gh pr diff 456 --repo OWNER/REPO
gh run list --repo OWNER/REPO --limit 20
gh run view 789 --repo OWNER/REPO --log-failed
```

Add `--json` plus `--jq` when you need specific fields rather than the human rendering —
it is shorter to read and far less likely to be misparsed:

```bash
gh pr list --repo OWNER/REPO --json number,title,author,isDraft --jq '.[] | select(.isDraft | not)'
```

`gh api` reaches anything else, including endpoints with no `gh` subcommand:

```bash
gh api repos/OWNER/REPO/commits --paginate --jq '.[].commit.message'
```

## Writing

Everything below changes state on a real repository other people depend on. **Say what
you are about to do and get agreement before the first one in a conversation** — after
that, carry on within what was agreed.

```bash
gh issue comment 123 --repo OWNER/REPO --body "…"
gh pr comment 456 --repo OWNER/REPO --body "…"
gh pr review 456 --repo OWNER/REPO --approve --body "…"
gh pr edit 456 --repo OWNER/REPO --add-reviewer USER --add-assignee USER
gh issue close 123 --repo OWNER/REPO --reason completed
```

Never `gh pr merge`, force-push, delete a branch, or publish a release unless the person
asked for that specific action in this conversation. A merge is not a detail you fill in
on their behalf.

For a body longer than a sentence, write a file in
`$AI_AGENT_SESSION_WORKSPACE_DIR` and pass `--body-file` — it survives quoting, newlines,
and backticks that would otherwise be mangled by the shell.

## Working in a checkout

Clone into `$AI_AGENT_SESSION_WORKSPACE_DIR`, which belongs to this conversation and is
removed with it. Do not clone into `$HOME` — that is shared with every other
conversation on this agent.

```bash
cd "$AI_AGENT_SESSION_WORKSPACE_DIR"
gh repo clone OWNER/REPO -- --depth 50
```

`gh` reads `$GH_TOKEN`, so `git` push and pull over HTTPS work in a fresh clone without
any further setup.

### SSH-style URLs

`git@github.com:OWNER/REPO.git` is an **SSH** URL. Which of the two routes below you
take depends on one thing, so check it first:

```bash
[ -n "$GH_SSH_KEY" ] && echo "key: clone over SSH" || echo "no key: rewrite to HTTPS"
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
URL_HOST="${GH_HOST:-github.com}"           # what the clone URLs say
SSH_HOST="${GH_SSH_HOST:-$URL_HOST}"        # where SSH actually answers

grep -q "Host $URL_HOST\$" ~/.ssh/config 2>/dev/null || {
  mkdir -p ~/.ssh && chmod 700 ~/.ssh

  printf '%s\n' "$GH_SSH_KEY" > ~/.ssh/id_github
  chmod 600 ~/.ssh/id_github

  # Pinned host key if there is one; otherwise trust on first use below.
  [ -n "$GH_SSH_KNOWN_HOSTS" ] && printf '%s\n' "$GH_SSH_KNOWN_HOSTS" >> ~/.ssh/known_hosts

  cat >> ~/.ssh/config <<EOF
Host $URL_HOST
  HostName $SSH_HOST
  Port ${GH_SSH_PORT:-22}
  User git
  IdentityFile ~/.ssh/id_github
  IdentitiesOnly yes
  StrictHostKeyChecking accept-new
EOF
  chmod 600 ~/.ssh/config
}
```

`Host` is the name that appears in URLs and `HostName` is where ssh connects, which is
what lets `git@github.com:…` reach `ssh.github.com:443` when a firewall blocks port 22.
`IdentitiesOnly yes` matters too: without it ssh offers every key it can find, and a
host that limits authentication attempts rejects you before reaching the right one —
which reads as a bad key rather than as too many.

Because the port lives in the config, **you do not need it in the URL and you do not
need any rewriting.** The `git@` URLs pinned in a `.gitmodules` work as written too.

```bash
cd "$AI_AGENT_SESSION_WORKSPACE_DIR"
git clone --depth 50 "git@$URL_HOST:OWNER/REPO.git"
cd REPO
git submodule update --init --recursive
git fetch origin && git push origin HEAD:refs/heads/BRANCH
```

Check access without cloning anything:

```bash
git ls-remote "git@$URL_HOST:OWNER/REPO.git" | head -1
```

Confirm the key before blaming it — GitHub answers a successful check with a greeting
and a non-zero exit, so read the message rather than the status:

```bash
ssh -T "git@$URL_HOST"   # "Hi USER! You've successfully authenticated…"
```

A one-off clone without writing any config — useful when you do not want to touch
`$HOME`, and the only way to use a key that is set but whose host block you have not
written:

```bash
printf '%s\n' "$GH_SSH_KEY" > "$TMPDIR/gh_key" && chmod 600 "$TMPDIR/gh_key"
GIT_SSH_COMMAND="ssh -i $TMPDIR/gh_key -o IdentitiesOnly=yes -p ${GH_SSH_PORT:-22}" \
  git clone "git@${GH_SSH_HOST:-$URL_HOST}:OWNER/REPO.git"
```

`Permission denied (publickey)` means the host does not accept this key for that
repository. Say so, and say which repository. Do not generate a key and do not ask for
one: the key is set on this connector by its owner.

#### Without a key: rewrite to HTTPS

With no key, an SSH URL fails with `Permission denied (publickey)` no matter how valid
the token is. You cannot fix that by retrying, and you must not ask for a key.

Teach git to fetch those URLs over HTTPS instead. `$HOME` is shared and durable, so this
is done once and is there for every later conversation:

```bash
HOST="${GH_HOST:-github.com}"
gh auth setup-git
git config --global --replace-all url."https://$HOST/".insteadOf "git@$HOST:"
git config --global --add         url."https://$HOST/".insteadOf "ssh://git@$HOST/"
```

`insteadOf` takes more than one value, and plain `git config` **replaces** rather than
appends — write the second line without `--add` and the first rule is silently gone, so
`git@host:` URLs go on failing while `git config --get` looks like it worked.

After that `git clone git@github.com:OWNER/REPO.git` works exactly as written. Run it
before cloning if `git config --global --get-regexp 'url\..*insteadOf'` comes back
empty.

This matters most for **submodules**: a `.gitmodules` that pins `git@github.com:` URLs
cannot be edited around, and `git submodule update --init` fails on every one of them
until the rewrite is in place.

If the failure persists after the rewrite, it is the token, not the transport — check
`gh auth status` and whether the token can see that repository, and say which.

## Reporting back

Give the person the URL of anything you created or changed — `gh` prints it, and it is
the only part of your answer they can act on. When you read a lot and changed nothing,
say what you concluded rather than replaying the command output.
