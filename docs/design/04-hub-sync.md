# Zidane — Hubs (git as the source of truth)

A **hub** is a git repository holding scripts, skills, workflows, config-maps and
schedulers. GitHub, GitLab, self-hosted SSH URLs, and local folders are supported. The
official hub (`zidane-hubs`) is available to every user, read-only. A user may attach any
number of private hubs (`mstr-zidane-hubs` is one).

Design rule, inherited from modric and non-negotiable: **git owns structure, the backend owns
secrets.**

---

## 1. Repository layout

```
<hub-root>/
├── .zidane/
│   ├── manifest.json          # stable ids + declared io for scripts and skills
│   └── hub.yaml               # hub metadata (name, description, min_backend_version)
├── scripts/
│   ├── py/build_server.py
│   ├── shell/rotate_logs.sh
│   ├── powershell/Install-Agent.ps1
│   ├── bat/, ruby/, perl/
├── skills/
│   └── rotate-log-archives/
│       ├── SKILL.md           # frontmatter + body
│       └── resources/         # optional reference files the compiler may read
├── workflows/
│   └── nightly-aba-validation.yaml
├── configmaps/
│   └── mstr-dev.yaml
├── schedulers/
│   └── nightly-aba.yaml
└── README.md
```

Directory names are conventions, overridable per hub in `hub.yaml` (`paths.scripts`, etc.) for
teams with an existing repo shape.

### `.zidane/manifest.json`

Script files are plain executables — putting metadata inside them would break `chmod +x` use.
The manifest carries what the file cannot:

```json
{
  "version": 1,
  "scripts": [
    {
      "id": "b3f1…",
      "path": "scripts/py/build_server.py",
      "required_labels": {"os": "linux"},
      "inputs":  [{"key": "BRANCH", "default": "main", "required": true}],
      "outputs": [{"key": "ARTIFACT_URL"}],
      "default_timeout": 1800
    }
  ]
}
```

The `id` is stable across renames, so a workflow referencing a script by id survives a file
move; the `path` is what humans read in review.

### `SKILL.md`

```markdown
---
name: rotate-log-archives
description: Compress logs older than N days and ship them to S3
required_labels: {os: linux}
mode: compiled            # compiled (default) | dynamic
inputs:
  - {key: LOG_DIR, required: true}
  - {key: DAYS, default: "7"}
outputs:
  - {key: ARCHIVED_COUNT}
allowed_scripts:
  - mstr/scripts/s3_put.py
timeout: 900
---

## Goal
Find files under `$LOG_DIR` older than `$DAYS` days, gzip them, upload each to the
configured S3 bucket, then delete the local copy only after a successful upload.

## Constraints
- Never touch files that are currently open (`lsof` check).
- Emit `@zidane:set ARCHIVED_COUNT=<n>` at the end.
```

---

## 2. File formats

### `workflows/*.yaml`
Mirrors the `workflows` document from [01-data-model](01-data-model.md), minus server-side
fields (`workflow_id`, `org_id`, `hub_id`, timestamps). References are strings:

```yaml
name: nightly-aba-validation
description: Nightly build + validation of the ABA stack
inputs:
  - {key: BRANCH, label: Branch, default: main, required: true}
targets:
  - {name: builder, selector: {template: LINUX_ABA}, sticky: true, count: 1}
steps:
  - name: build
    uses: script:mstr/scripts/build_server.py
    target: builder
    input_mapping:  {BRANCH: "{{BRANCH}}"}
    output_mapping: {ARTIFACT_URL: ARTIFACT_URL}
```

### `configmaps/*.yaml`
```yaml
name: mstr-dev
description: Shared dev-environment settings
entries:
  - {key: REGISTRY_URL, value: "registry.example.com"}
  - {key: S3_TOKEN, sensitive: true, value: "xxx"}    # placeholder only, always
```

### `schedulers/*.yaml`
```yaml
name: nightly-aba
workflow: mstr/workflows/nightly-aba-validation
enabled: true
trigger: {kind: cron, expr: "0 2 * * *", timezone: America/New_York}
inputs: {BRANCH: main}
misfire_policy: fire_once
```

---

## 3. Reference resolution

A reference is `[<hub>/]<kind>/<name>` — e.g. `mstr/scripts/build_server.py`,
`skill:rotate-log-archives`, `workflows/nightly-aba-validation`.

```
resolve(ref, org, user):
    if ref is qualified with a hub name:
        hub = hubs[name]; require the user can read it
        return lookup(hub, kind, name) or NotFound
    # bare name: walk hubs by ascending priority; user hubs before the official hub
    for hub in sorted(user_visible_hubs, key=priority):
        hit = lookup(hub, kind, name)
        if hit: return hit
    raise NotFound
```

Two rules make this safe:

1. **Ambiguity is reported, not hidden.** If a bare name resolves in more than one hub,
   the resolution succeeds (lowest priority wins) but records a warning on the execution and
   surfaces a lint in the UI: *"`build_server.py` exists in `mstr` and `official`; qualify it."*
   LLM-generated workflows always emit qualified refs.
2. **Resolution is frozen at launch.** `executions.resolved_refs` records the concrete
   `(hub_id, resource_id, content_sha)` used. Re-prioritising hubs, or a hub import that
   changes a script, cannot retroactively alter a running or replayed execution.

---

## 4. Import (git → backend)

Triggered manually, by GitHub webhook (`push` on the tracked branch), or by the hub's
`auto_import` poll.

```
import(hub):
    tree = clone URL/branch, use GitHub API, or read the configured folder
    changed = [n for n in tree if n.sha != stored content_sha]      # sha-diff, not full fetch
    for each changed blob, by kind:
        parse -> upsert by (hub_id, name)
    prune: every hub-owned record not present in the tree is deleted
    hub.sync.last_commit_sha = head_sha
```

Semantics per kind:

| Kind | Import behaviour |
|---|---|
| Script | Content, type (from extension), and manifest io are all git-authoritative — full overwrite |
| Skill | Frontmatter + body overwritten. **Compiled plans are invalidated** (their `cache_key` includes the skill's `content_sha`), so the next run recompiles |
| Workflow | Full overwrite |
| Config-map | **Keys authoritative, values preserved** — see below |
| Scheduler | Overwrites definition; `next_fire_at` is recomputed, `last_fire_at` preserved |

### Config-map merge (the subtle one)

```python
merged = [
    ConfigEntry(key=e.key,
                value=stored.get(e.key, e.value),   # stored value wins if the key existed
                sensitive=e.sensitive)
    for e in imported_entries                       # imported list defines the key set
]
```

- A key present in git but not in the backend → created with the git value (a placeholder for
  secrets, so it shows as "needs a value").
- A key present in both → **keeps the backend value.** Git carries `xxx` for secrets; blindly
  importing would wipe every credential.
- A key present in the backend but not in git → **dropped.** This is why deleting a key in the
  UI alone does not stick: the next import restores it because the YAML still lists it.
  Delete it from YAML, then re-import.

Import is **transactional per hub**: parse and validate every file first, and abort the whole
import on any parse error rather than leaving the hub half-applied.

---

## 5. Export (backend → local working copy)

The web export action asks for a destination path on the backend host and writes the complete
hub there. This produces a local working copy that the user can review, commit, and push with
their normal git credentials. The API retains the legacy direct-provider export when no
`folder_path` is supplied.

### Round-trip filenames

Every record stores `source_filename` and exports back to **that exact path**. Without this, a
record whose name slug differs from its filename — selector `Win ABA Validation` living in
`win-aba.yaml` — creates a slug-named duplicate on every export, and the repo accumulates
garbage. UI-created records with no `source_filename` fall back to
`{kind}/{slugify(name)}.yaml`.

### Orphan pruning

Both export paths prune. The legacy API path marks removed files `sha: null` in the tree; the
folder path deletes stale `*.yaml|*.yml|*.json` in the definition/config-map/scheduler directories.
**The scripts directory is never pruned** — it holds arbitrary executables that may be
referenced by things Zidane does not model.

### Secrets on export

`sensitive: true` entries always export `value: "xxx"`. This is enforced in the serializer,
not at the call site, so no future export path can forget. A pre-commit assertion in the
serializer test suite greps rendered YAML for any stored secret value and fails the build.

### Dirty tracking

A UI edit sets `dirty: true`. A local-folder export writes the complete current hub but leaves
the records dirty because it did not update the source repository. A legacy direct-provider
export clears dirty state and updates `content_sha` from the committed content.

---

## 6. Source authority and conflicts

Import and export can race a human editing the repo.

- **Export** sends the `content_sha` it last saw as the blob's expected `sha`. GitHub rejects
  the write if the file moved on — surfaced as *"`build_server.py` changed upstream; import
  first."* No forced overwrite path exists in the UI.
- **Import** is an explicit reset to the source hub. It overwrites dirty records and deletes
  hub-assigned objects that are absent from the source, including newly created objects that
  were not exported. The web UI requires a destructive confirmation before reimporting.
- Config-map values remain the exception: their source-controlled key set is replaced, but
  backend-held values are preserved so secret placeholders cannot erase credentials.

---

## 7. The official hub

`zidane-hubs` ships the starter content that makes a fresh install useful:

```
scripts/shell/    healthcheck.sh, disk_usage.sh, rotate_logs.sh
scripts/py/       http_probe.py, s3_put.py, notify_slack.py
skills/           disk-cleanup/, cert-expiry-check/, log-triage/
workflows/        agent-selftest.yaml
schedulers/       daily-agent-selftest.yaml
```

It is attached to every org at `priority: 1000`, `read_only: true`. A user who wants to modify
an official resource **forks** it into their own hub — the UI's "Copy to my hub" writes it to
the target hub with the same name, where the lower priority makes it shadow the original.
