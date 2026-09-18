---
name: confluence
description: Read and act on Confluence pages — search with CQL, read a page, create one, update one, comment. Use when the task names a Confluence space, a page title, the wiki, or a Confluence URL.
---

# Confluence

Your environment holds `$CONFLUENCE_SITE`, `$CONFLUENCE_EMAIL`, `$CONFLUENCE_TOKEN`, and
`$CONFLUENCE_CONTEXT_PATH` — `/wiki` on Atlassian Cloud, usually empty on Data Center.
Build the API root once and use it everywhere:

```bash
AUTH="$CONFLUENCE_EMAIL:$CONFLUENCE_TOKEN"
API="$CONFLUENCE_SITE$CONFLUENCE_CONTEXT_PATH/rest/api"

curl -sS -u "$AUTH" -H "Accept: application/json" "$API/user/current" | jq -r '.displayName'
```

That call confirms the credential. A 401 means the token is wrong or revoked; a 403 means
it is valid but not permitted; a 404 usually means `$CONFLUENCE_CONTEXT_PATH` is wrong for
this deployment. Say which, and stop — do not ask the person to paste a token into the
conversation.

## Finding a page

You almost never have a page id to start from, so search first. CQL is url-encoded like
JQL:

```bash
curl -sS -u "$AUTH" -G "$API/content/search" \
  --data-urlencode 'cql=space = ENG AND title ~ "Release checklist"' \
  --data-urlencode 'limit=25' \
  | jq '.results[] | {id, title, type}'
```

Useful CQL: `space = ENG`, `title ~ "text"`, `text ~ "phrase"`, `type = page`,
`lastmodified > now("-30d")`, joined with `AND` and `ORDER BY lastmodified DESC`.

## Reading a page

```bash
curl -sS -u "$AUTH" "$API/content/12345?expand=body.storage,version,space" \
  | jq '{id, title, version: .version.number, space: .space.key}'

# The body itself, as storage-format XHTML
curl -sS -u "$AUTH" "$API/content/12345?expand=body.storage" \
  | jq -r '.body.storage.value'
```

Page bodies are **storage-format XHTML, not markdown**. Headings are `<h2>`, lists are
`<ul><li>`, and Confluence macros appear as `<ac:structured-macro>` elements. Leave macro
elements exactly as you found them unless you were asked to change one — they carry
layout, tables of contents, and included content.

## Updating a page

This is the part to be careful about. Confluence has **no partial update**: you send the
whole body, and it must carry the **next** version number or the request is rejected.

So: **never rewrite a page you have not read in this conversation.** Anything you leave
out of the body is gone, with no warning, and the person will not find out until someone
looks for a section that used to be there.

Read it, edit the XHTML you were given, then send it all back:

```bash
CURRENT=$(curl -sS -u "$AUTH" "$API/content/12345?expand=body.storage,version")
NEXT=$(( $(echo "$CURRENT" | jq -r '.version.number') + 1 ))

echo "$CURRENT" | jq --argjson v "$NEXT" --rawfile body "$AI_AGENT_SESSION_WORKSPACE_DIR/page.html" '
  {id, type, title, version: {number: $v},
   body: {storage: {value: $body, representation: "storage"}}}
' > "$AI_AGENT_SESSION_WORKSPACE_DIR/update.json"

curl -sS -u "$AUTH" -X PUT -H "Content-Type: application/json" \
  --data @"$AI_AGENT_SESSION_WORKSPACE_DIR/update.json" "$API/content/12345"
```

A 409 means somebody else saved while you were working. Re-read and reapply your change
rather than forcing your version over theirs.

Say what you are about to change and get agreement before the first write in a
conversation.

## Creating a page and commenting

```bash
cat > "$AI_AGENT_SESSION_WORKSPACE_DIR/new.json" <<'JSON'
{"type":"page","title":"Release checklist — 2026.10",
 "space":{"key":"ENG"},
 "ancestors":[{"id":"12345"}],
 "body":{"storage":{"value":"<p>Draft.</p>","representation":"storage"}}}
JSON

curl -sS -u "$AUTH" -X POST -H "Content-Type: application/json" \
  --data @"$AI_AGENT_SESSION_WORKSPACE_DIR/new.json" "$API/content" \
  | jq '{id, url: (.._links?._base // "") }'
```

`ancestors` is what files the page under a parent; omit it and it lands at the top of the
space. A comment is the same call with `"type":"comment"` and
`"container":{"id":"12345","type":"page"}`.

## Reporting back

Give the page title and its URL for anything you created or changed. When you searched
and changed nothing, answer the question rather than pasting the JSON.
