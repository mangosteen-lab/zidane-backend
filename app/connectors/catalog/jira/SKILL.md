---
name: jira
description: Read and act on Jira issues — search with JQL, read an issue and its comments, comment, create, transition, assign. Use when the task names a Jira issue key, a JQL query, a project key, or a Jira URL.
---

# Jira

Your environment holds `$JIRA_SITE` (for example `https://acme.atlassian.net`),
`$JIRA_EMAIL`, and `$JIRA_TOKEN`. Authentication is HTTP basic with the email as
username and the token as password.

Build the credential into a variable rather than repeating it on each command line, so
it does not appear in a process listing:

```bash
AUTH="$JIRA_EMAIL:$JIRA_TOKEN"
curl -sS -u "$AUTH" -H "Accept: application/json" \
  "$JIRA_SITE/rest/api/3/myself" | jq -r '.displayName'
```

That call is also the quickest way to confirm the credential works. A 401 means the
token is wrong or revoked; a 403 means it is valid but not permitted. Say which, and
stop — do not retry, and do not ask the person to paste a token into the conversation.
It is set on this connector by its owner.

## Reading

```bash
# One issue — ask for the fields you need
curl -sS -u "$AUTH" -G "$JIRA_SITE/rest/api/3/issue/PROJ-123" \
  --data-urlencode 'fields=summary,status,assignee,priority,description' \
  | jq '{key, summary: .fields.summary, status: .fields.status.name}'

# Search — always url-encode the JQL
curl -sS -u "$AUTH" -G "$JIRA_SITE/rest/api/3/search" \
  --data-urlencode 'jql=project = PROJ AND status != Done ORDER BY updated DESC' \
  --data-urlencode 'maxResults=50' \
  --data-urlencode 'fields=summary,status,assignee,updated' \
  | jq '.issues[] | {key, summary: .fields.summary, status: .fields.status.name}'

# Comments
curl -sS -u "$AUTH" "$JIRA_SITE/rest/api/3/issue/PROJ-123/comment" \
  | jq '.comments[] | {author: .author.displayName, created, body}'
```

Always pass `fields`. The default response carries every custom field configured on the
issue — frequently a hundred of them — and is large enough to crowd out the rest of your
context for no benefit.

## Writing

Say what you are about to change and get agreement before the first write in a
conversation. After that, carry on within what was agreed. Reads need no ceremony.

Comment and description bodies are **Atlassian Document Format, not markdown**. Markdown
sent as a body is stored literally, asterisks and all. This is the minimum that renders
as a paragraph:

```bash
cat > "$AI_AGENT_SESSION_WORKSPACE_DIR/comment.json" <<'JSON'
{"body":{"type":"doc","version":1,"content":[
  {"type":"paragraph","content":[{"type":"text","text":"Reproduced on build 4821."}]}
]}}
JSON

curl -sS -u "$AUTH" -X POST -H "Content-Type: application/json" \
  --data @"$AI_AGENT_SESSION_WORKSPACE_DIR/comment.json" \
  "$JIRA_SITE/rest/api/3/issue/PROJ-123/comment"
```

**Transitions go by id, and the ids differ per project** — never hard-code one, and never
guess from the status name. Read them for the issue you are about to move:

```bash
curl -sS -u "$AUTH" "$JIRA_SITE/rest/api/3/issue/PROJ-123/transitions" \
  | jq '.transitions[] | {id, name}'

curl -sS -u "$AUTH" -X POST -H "Content-Type: application/json" \
  -d '{"transition":{"id":"31"}}' \
  "$JIRA_SITE/rest/api/3/issue/PROJ-123/transitions"
```

If the transition you want is not listed, the workflow does not allow it from the
current status. Say so rather than trying a different id.

Creating an issue needs the project id and the issue type id, and which fields are
required is configured per project. Read them rather than guessing:

```bash
curl -sS -u "$AUTH" -G "$JIRA_SITE/rest/api/3/issue/createmeta" \
  --data-urlencode 'projectKeys=PROJ' \
  --data-urlencode 'expand=projects.issuetypes.fields'
```

Assigning uses the account id, not a username or an email:

```bash
curl -sS -u "$AUTH" -G "$JIRA_SITE/rest/api/3/user/search" --data-urlencode 'query=ada@acme.com' \
  | jq -r '.[0].accountId'
```

## Reporting back

Give the issue key and its URL for anything you created or changed — that is the part of
your answer the person can act on. When you searched and changed nothing, answer the
question rather than pasting the JSON.
