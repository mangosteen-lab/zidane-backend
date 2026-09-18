---
name: http-bearer
description: Call one HTTP API that authenticates with a bearer token. Rename this connector after the service it reaches, and replace the Endpoints section with that service's real calls. Use when the task names that service.
---

# HTTP API (bearer token)

This is a starting point, not a finished connector. It gives you a working
authenticated call to one API; what makes it useful is the **Endpoints** section below,
which you should replace with the handful of calls people actually ask for.

Your environment holds `$API_BASE_URL` and `$API_TOKEN`.

```bash
curl -sS -H "Authorization: Bearer $API_TOKEN" -H "Accept: application/json" \
  "$API_BASE_URL/some/path" | jq .
```

Send the token in the header, never in the query string — a URL is logged by every
proxy between here and there.

## Before you start

`$API_VERIFY_PATH` is a read-only endpoint that answers 200 when the credential is
good. It is what this connector's health check calls, and it is the cheapest way to
tell "the token is wrong" from "my request is wrong":

```bash
curl -sS -o /dev/null -w '%{http_code}\n' \
  -H "Authorization: Bearer $API_TOKEN" "$API_BASE_URL$API_VERIFY_PATH"
```

401 or 403 means the credential, not the request — say so and stop rather than
retrying. Do not ask the person to paste a token into the conversation.

## Endpoints

> **Replace this section.** List the calls this service is actually used for, one
> subheading each, with a working `curl` and a `jq` that pulls out the fields that
> matter. A connector earns its keep here: the model should not have to guess a path,
> a required field, or which of six list endpoints is the right one.

### Example — list things

```bash
curl -sS -H "Authorization: Bearer $API_TOKEN" \
  "$API_BASE_URL/v1/things?limit=50" | jq '.items[] | {id, name, status}'
```

### Example — create a thing

```bash
cat > "$AI_AGENT_SESSION_WORKSPACE_DIR/body.json" <<'JSON'
{"name":"…","description":"…"}
JSON

curl -sS -X POST -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  --data @"$AI_AGENT_SESSION_WORKSPACE_DIR/body.json" \
  "$API_BASE_URL/v1/things" | jq '{id, url}'
```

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
