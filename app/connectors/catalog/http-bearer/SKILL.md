---
name: http-bearer
description: Call one HTTP API, with a bearer token or with no auth at all. Rename this connector after the service it reaches, and replace the Endpoints section with that service's real calls. Use when the task names that service.
---

# HTTP API

This is a starting point, not a finished connector. It gives you a working call to one
API; what makes it useful is the **Endpoints** section below, which you should replace
with the handful of calls people actually ask for.

Your environment holds:

- `$API_BASE_URL` — everything before the path. Always set
- `$API_VERIFY_PATH` — the read-only endpoint the health check calls
- `$API_TOKEN` — the bearer token, **if this service needs one**. Often unset

Plus any value whoever set this connector up added to it. An unset `$API_TOKEN` is a
normal state, not a fault to report: plenty of internal services are open to anything
that can reach them.

## Calling it

Define this once at the top of any shell work, and use it for every call. It sends the
token when there is one and nothing when there is not, so the same command works either
way:

```bash
api() {
  if [ -n "${API_TOKEN:-}" ]; then
    curl -sS -H "Authorization: Bearer $API_TOKEN" -H "Accept: application/json" "$@"
  else
    curl -sS -H "Accept: application/json" "$@"
  fi
}

api "$API_BASE_URL/some/path" | jq .
```

Do not test for the token by making an unauthenticated call and seeing whether it
fails. Read the variable.

Send a token in the header, never in the query string — a URL is logged by every proxy
between here and there.

## Before you start

`$API_VERIFY_PATH` answers 200 when this connector is working. It is what the health
check calls, and it is the cheapest way to tell "the credential is wrong" or "the
service is down" from "my request is wrong":

```bash
api -o /dev/null -w '%{http_code}\n' "$API_BASE_URL$API_VERIFY_PATH"
```

401 or 403 means the credential, not the request — say so and stop rather than
retrying. If there is no token, it means this service wants one after all, and whoever
owns the connector has to add it. Do not ask the person to paste a token into the
conversation.

## Endpoints

> **Replace this section.** List the calls this service is actually used for, one
> subheading each, with a working `curl` and a `jq` that pulls out the fields that
> matter. A connector earns its keep here: the model should not have to guess a path,
> a required field, or which of six list endpoints is the right one.

### Example — list things

```bash
api "$API_BASE_URL/v1/things?limit=50" | jq '.items[] | {id, name, status}'
```

### Example — create a thing

```bash
cat > "$AI_AGENT_SESSION_WORKSPACE_DIR/body.json" <<'JSON'
{"name":"…","description":"…"}
JSON

api -X POST -H "Content-Type: application/json" \
  --data @"$AI_AGENT_SESSION_WORKSPACE_DIR/body.json" \
  "$API_BASE_URL/v1/things" | jq '{id, url}'
```

## Values of your own

This connector is a copy the account owns outright, so it is not limited to the three
values above. Open it under **Connectors → Edit** to add your own — a project id, a
tenant, a second host, an extra header's value, a credential this service wants under
some other name — and to replace these instructions with the real ones. Values are
added there by name, and a secret one is stored encrypted like `$API_TOKEN`.

If the service authenticates with something other than a bearer token, add that value
and send it explicitly, replacing the `api` helper above:

```bash
api() { curl -sS -H "X-Api-Key: $MY_SERVICE_KEY" -H "Accept: application/json" "$@"; }
```

The health check is editable in the same place. It is the part worth getting right: it
is what runs unattended, and a connector whose check is wrong is one nobody can trust.

## Rules that hold for any API

Write request bodies to a file in `$AI_AGENT_SESSION_WORKSPACE_DIR` and pass
`--data @file`. Inline JSON in a shell command breaks on quotes, newlines, and `$`.

Say what you are about to change and get agreement before the first write in a
conversation. Reads need no ceremony.

Use `-sS` so curl stays quiet but still reports errors, and check the status code on
anything that writes — a 2xx body and a 4xx body often look alike after `jq`.

Never print the token, and never paste a response you have not looked at: an error body
from an authenticating proxy sometimes echoes the header back.

## Reporting back

Return the id or URL of whatever you created or changed. When you only read, answer the
question rather than pasting the JSON.
