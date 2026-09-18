---
name: github
description: Read and act on GitHub — issues, pull requests, reviews, releases, Actions runs — for any repository the configured token can see. Use when the task names a GitHub repository, a PR or issue number, or a github.com URL.
---

# GitHub

Work through the `gh` CLI, not the REST API directly. `gh` is authenticated from
`$GH_TOKEN` in your environment, handles pagination and rate limits, and prints JSON on
demand. Reach for `curl` only for an endpoint `gh` does not cover, and then use
`gh api` first — it signs the request for you.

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

`git@github.com:OWNER/REPO.git` is an **SSH** URL. It needs a private key, and this
connector has a token — so it fails with `Permission denied (publickey)` no matter how
valid the token is. You cannot fix that by retrying, and you must not ask for a key.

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
