---
name: jenkins
description: Read and act on a Jenkins controller — job and build status, console logs, test results, queue, and triggering builds. Use when the task names a Jenkins job, a build number, a red or failing build, or a Jenkins URL.
---

# Jenkins

Your environment holds `$JENKINS_URL` (the controller's base URL, no trailing slash),
`$JENKINS_USER`, and `$JENKINS_TOKEN`. Authentication is HTTP basic with the username as
username and the **API token** as password; there is no login step and no cookie.

Almost every Jenkins page answers as JSON by appending `/api/json` to its URL. That is
the whole API — if you can reach a page in a browser, you can read it here.

```bash
AUTH="$JENKINS_USER:$JENKINS_TOKEN"
curl -sS -u "$AUTH" -H "Accept: application/json" \
  "$JENKINS_URL/whoAmI/api/json" | jq '{name, authenticated, authorities}'
```

That call is also the quickest way to confirm the credential works. A **401** means the
username or token is wrong or revoked; a **403** means it authenticated but is not
permitted to do that; a **404** on everything usually means `$JENKINS_URL` is missing a
context path such as `/jenkins`. Say which, and stop — do not retry, and do not ask the
person to paste a token into the conversation. It is set on this connector by its owner.

## Addressing a job

A job's URL path is `job/<name>`, and **a job inside a folder or a multibranch project
repeats it per level** — there is no `/` shorthand:

```
Top-level job "nightly"            → $JENKINS_URL/job/nightly
Folder "platform" → job "nightly"  → $JENKINS_URL/job/platform/job/nightly
Multibranch "api" → branch "main"  → $JENKINS_URL/job/api/job/main
```

Job names frequently contain spaces, which must be percent-encoded — `curl --get
--data-urlencode` does not help here because the name is in the path, not the query. Let
`jq -rR @uri` do it:

```bash
JOB="Deploy WIN_ABA Machine"
JOB_PATH=$(printf '%s' "$JOB" | jq -rR @uri)   # Deploy%20WIN_ABA%20Machine
curl -sS -u "$AUTH" "$JENKINS_URL/job/$JOB_PATH/api/json?tree=name,url"
```

If you are unsure where a job lives, search the tree rather than guessing a path:

```bash
curl -sS -u "$AUTH" "$JENKINS_URL/api/json?tree=jobs[name,url,jobs[name,url,jobs[name,url]]]" \
  | jq -r '[.. | objects | select(has("url") and has("name")) | .url] | .[]' \
  | grep -i nightly
```

## Reading

**Always pass `tree`.** A bare `/api/json` on a controller or a busy job returns every
field of every child — routinely megabytes — and will crowd out the rest of your context
for no benefit. `tree` names exactly the fields you want, nesting with `[...]`:

```bash
# Every job and its current status colour (blue = passing, red = failing, *_anime = building)
curl -sS -u "$AUTH" "$JENKINS_URL/api/json?tree=jobs[name,color,url]" \
  | jq -r '.jobs[] | "\(.color)\t\(.name)"'

# One job: the last build, and the last one that failed
curl -sS -u "$AUTH" \
  "$JENKINS_URL/job/$JOB_PATH/api/json?tree=name,lastBuild[number,result,url],lastFailedBuild[number,url]"

# One build — result is null while it is still running
curl -sS -u "$AUTH" \
  "$JENKINS_URL/job/$JOB_PATH/lastBuild/api/json?tree=number,result,building,timestamp,duration,url,actions[parameters[name,value]],changeSets[items[msg,author[fullName]]]"

# Recent history
curl -sS -u "$AUTH" \
  "$JENKINS_URL/job/$JOB_PATH/api/json?tree=builds[number,result,timestamp,duration]{0,20}"
```

`lastBuild`, `lastSuccessfulBuild`, `lastFailedBuild` and `lastCompletedBuild` work
anywhere a build number does, which saves a round trip.

### Why a build failed

The console log is the answer most of the time, and it is plain text, not JSON. It can
be very large — **read the tail, not the whole thing**:

```bash
curl -sS -u "$AUTH" "$JENKINS_URL/job/$JOB_PATH/42/consoleText" | tail -200
```

To follow a running build, poll the progressive endpoint with the offset it hands back
in `X-Text-Size`, rather than re-downloading the log:

```bash
curl -sS -u "$AUTH" -D- -o chunk.txt \
  "$JENKINS_URL/job/$JOB_PATH/42/logText/progressiveText?start=0"
# X-More-Data: true means it is still writing; resume from the X-Text-Size value.
```

Test results, when the job publishes them, are more precise than grepping the log:

```bash
curl -sS -u "$AUTH" \
  "$JENKINS_URL/job/$JOB_PATH/42/testReport/api/json?tree=failCount,totalCount,suites[cases[className,name,status,errorDetails]]" \
  | jq -r '.suites[].cases[] | select(.status=="FAILED") | "\(.className).\(.name): \(.errorDetails)"'
```

A 404 there means the job published no test report — say that rather than reporting zero
failures. For a pipeline, `…/42/wfapi/describe` names the stage that failed, if the
Pipeline Stage View plugin is installed.

## Writing

Triggering a build runs real work on real machines, and some jobs deploy. **Say which
job, on which parameters, and get agreement before the first build in a conversation.**
After that, carry on within what was agreed. Never trigger a job whose name suggests a
release, a deploy or a production target unless the person asked for that specific job
in this conversation. Reads need no ceremony.

```bash
# No parameters
curl -sS -u "$AUTH" -X POST -D- -o /dev/null "$JENKINS_URL/job/$JOB_PATH/build"

# With parameters — one --data-urlencode per parameter
curl -sS -u "$AUTH" -X POST -D- -o /dev/null \
  --data-urlencode 'BRANCH=main' \
  --data-urlencode 'DRY_RUN=true' \
  "$JENKINS_URL/job/$JOB_PATH/buildWithParameters"
```

Read the parameters a job actually accepts before inventing them — an unknown parameter
is silently ignored, so a build that "ran with the wrong branch" usually means a typo in
the parameter name:

```bash
curl -sS -u "$AUTH" \
  "$JENKINS_URL/job/$JOB_PATH/api/json?tree=property[parameterDefinitions[name,type,defaultParameterValue[value]]]"
```

**A successful trigger answers `201` with no body.** The build does not exist yet: what
you queued is a *queue item*, named in the `Location` header, and it becomes a build only
when an executor picks it up. Follow that, rather than assuming the next build number is
yours — on a busy controller it will not be:

```bash
QUEUE=$(curl -sS -u "$AUTH" -X POST -D- -o /dev/null \
  --data-urlencode 'BRANCH=main' \
  "$JENKINS_URL/job/$JOB_PATH/buildWithParameters" \
  | tr -d '\r' | awk 'tolower($1)=="location:"{print $2}')

# .why says what it is waiting for; .executable appears when it starts.
curl -sS -u "$AUTH" "${QUEUE}api/json?tree=why,blocked,stuck,cancelled,executable[number,url]" \
  | jq '{why, executable}'
```

Poll that every 10–20 seconds, not faster, and tell the person what it is waiting for if
`why` persists ("Waiting for next available executor" is normal; "is not buildable" is
not). Once `executable.url` is there, poll the build's `building` and `result` the same
way. For a build that will take many minutes, prefer `check_back` over sitting in a
polling loop — it releases the conversation and returns to the same session later.

Other writes, all POST: `…/job/NAME/42/stop` cancels a running build,
`…/queue/cancelItem?id=<n>` cancels a queued one, and `…/job/NAME/42/submitDescription`
(`--data-urlencode 'description=…'`) annotates a build. There is deliberately nothing
here that deletes a build or edits a job's configuration; if that is what is needed, say
so and let a person do it in the UI.

### If a POST is refused with 403 "No valid crumb"

An API token is exempt from Jenkins' CSRF protection on current versions, so this should
not happen — but an older or oddly configured controller still demands a crumb. Fetch one
with the same credentials and send it as a header:

```bash
CRUMB=$(curl -sS -u "$AUTH" "$JENKINS_URL/crumbIssuer/api/json" \
  | jq -r '.crumbRequestField + ": " + .crumb')
curl -sS -u "$AUTH" -X POST -H "$CRUMB" "$JENKINS_URL/job/$JOB_PATH/build"
```

If the crumb issuer itself 404s, CSRF protection is switched off and the 403 is a
permissions problem instead — report it as that.

## Reporting back

Give the build's URL and its result for anything you triggered or investigated — the URL
is the part of your answer the person can act on, and `.url` is in every build response.
When a build failed, say which step failed and quote the few lines that show it; do not
paste the console log. When you read widely and changed nothing, answer the question
rather than replaying the JSON.
