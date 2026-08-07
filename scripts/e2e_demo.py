#!/usr/bin/env python3
"""End-to-end proof of the vertical slice.

Starts a real backend, launches two real `zidane-agent` processes over a real WebSocket,
then runs a workflow that:

  * runs `build` on a **sticky** target (so later steps land on the same box),
  * passes `ARTIFACT_URL` from build to the test steps via an `@zidane:set` marker,
  * fans `test` out over three suites on a **non-sticky** pool, proving slot-based
    capacity lets independent tasks overlap across agents,
  * skips `publish` on a falsy condition,
  * streams every task's log to disk and serves it back over the API.

Usage:  ./.venv/bin/python scripts/e2e_demo.py [--keep]
Exit code 0 means the slice works.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
AGENT_ROOT = ROOT.parent / "zidane-agent"
# Deliberately not the 17001 dev default: running the E2E must not collide with a
# backend someone already has up.
PORT = int(os.environ.get("E2E_PORT", "17091"))
BASE = f"http://127.0.0.1:{PORT}"
API = f"{BASE}/api/v1"
EMAIL = "e2e@example.com"
PASSWORD = "e2e-password-123"

SECRET_VALUE = "sk-live-9f3a2b7c1d8e4f60-zidane"

# Deliberately hostile to the secret: prints it directly, and turns on shell tracing so
# it also lands in stderr via `set -x`. Both must come back redacted.
BUILD_SCRIPT = """#!/usr/bin/env bash
set -euo pipefail
echo "building branch ${BRANCH} on ${AGENT_NAME}"
echo "workdir is ${ZIDANE_WORKDIR}"
echo "artifact-content" > "${ZIDANE_WORKDIR}/artifact.txt"
echo "registry is ${REGISTRY_URL}"
echo "token is ${S3_TOKEN}"
set -x
curl_args="--header Authorization:${S3_TOKEN}"
set +x
echo "@zidane:progress 50 compiling"
echo "@zidane:set ARTIFACT_URL=https://artifacts.example.com/${BRANCH}.tar.gz"
echo "@zidane:notify build of ${BRANCH} succeeded"
echo "build done"
"""

TEST_SCRIPT = """#!/usr/bin/env bash
set -euo pipefail
echo "suite=${SUITE} artifact=${ARTIFACT} agent=${AGENT_NAME}"
test -n "${ARTIFACT}" || { echo "ARTIFACT was empty!" >&2; exit 1; }
sleep 1
echo "@zidane:set ${SUITE}_RESULT=pass"
echo "suite ${SUITE} passed"
"""

WORKFLOW = {
    "name": "e2e-demo",
    "description": "vertical slice proof",
    "inputs": [{"key": "BRANCH", "default": "main", "required": True},
               {"key": "SUITES", "default": "unit,api,ui"},
               {"key": "DO_PUBLISH", "default": "no"}],
    "targets": [
        {"name": "builder", "selector": {"os": "linux"}, "sticky": True, "count": 1},
        {"name": "pool", "selector": {"os": "linux"}, "sticky": False, "count": 4},
    ],
    "steps": [
        {"name": "build", "uses": "script:build.sh", "target": "builder",
         "input_mapping": {"BRANCH": "{{BRANCH}}"},
         "output_mapping": {"ARTIFACT_URL": "ARTIFACT_URL"},
         "config_maps": [{"name": "e2e-creds",
                          "keys": {"REGISTRY_URL": "REGISTRY_URL",
                                   "S3_TOKEN": "S3_TOKEN"}}],
         "timeout": 120},
        {"name": "test", "uses": "script:test.sh", "target": "pool",
         "depends_on": ["build"], "for_each": "{{SUITES}}",
         "input_mapping": {"SUITE": "{{ITEM}}", "ARTIFACT": "{{ARTIFACT_URL}}"},
         "timeout": 120},
        {"name": "publish", "uses": "script:build.sh", "target": "pool",
         "depends_on": ["test"], "when": "{{DO_PUBLISH}}",
         "input_mapping": {"BRANCH": "{{BRANCH}}"}},
    ],
}


class Runner:
    def __init__(self, keep: bool):
        self.keep = keep
        self.workdir = Path(tempfile.mkdtemp(prefix="zidane-e2e-"))
        self.processes: list[subprocess.Popen] = []
        self.client = httpx.Client(timeout=30.0)
        self.token = ""

    # ------------------------------------------------------------------ infra
    def start_backend(self) -> None:
        env = {**os.environ,
               # Hermetic by construction: a developer's .env must not point this run at
               # a real Mongo, where leftover state would make the bootstrap skip and
               # every assertion below fail for the wrong reason.
               "ZIDANE_ENV_FILE": "",
               "ZIDANE_MONGO_URI": "",
               "ZIDANE_BOOTSTRAP_EMAIL": EMAIL,
               "ZIDANE_BOOTSTRAP_PASSWORD": PASSWORD,
               "ZIDANE_JWT_SECRET": "e2e-secret",
               "ZIDANE_LOG_DIR": str(self.workdir / "task_logs"),
               "ZIDANE_HEARTBEAT_INTERVAL": "5",
               "ZIDANE_PLACEMENT_POLL_MS": "200",
               "PYTHONPATH": str(ROOT)}
        log = (self.workdir / "backend.log").open("w")
        self.processes.append(subprocess.Popen(
            [str(ROOT / ".venv/bin/python"), "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(PORT), "--log-level", "warning"],
            cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT))
        self.wait_for(lambda: self.client.get(f"{BASE}/healthz").status_code == 200,
                      "backend to come up", 30)
        step("backend up")

    def start_agent(self, name: str, labels: str, capacity: int) -> None:
        directory = self.workdir / name
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "conf").mkdir(exist_ok=True)
        config = directory / "conf" / "config.ini"
        config.write_text(
            f"[agent]\n"
            f"name = {name}\n"
            f"capacity = {capacity}\n"
            f"labels = {labels}\n"
            f"state_dir = {directory / 'state'}\n"
            f"workdir_root = {directory / 'work'}\n"
            f"\n[backend]\n"
            f"wss_url = ws://127.0.0.1:{PORT}/ws/agent\n"
            f"api_key = {self.token}\n"
            f"\n[logging]\nfile = {directory / 'agent.log'}\nlevel = INFO\n")
        python = AGENT_ROOT / ".venv/bin/python"
        log = (directory / "stdout.log").open("w")
        self.processes.append(subprocess.Popen(
            [str(python), "-m", "app.main", "--config", str(config), "--allow-root"],
            cwd=AGENT_ROOT, env={**os.environ, "PYTHONPATH": str(AGENT_ROOT)},
            stdout=log, stderr=subprocess.STDOUT))

    def stop(self) -> None:
        for process in reversed(self.processes):
            with_suppress(lambda p=process: p.send_signal(signal.SIGTERM))
        deadline = time.time() + 10
        for process in self.processes:
            with_suppress(lambda p=process: p.wait(timeout=max(0.1, deadline - time.time())))
            with_suppress(lambda p=process: p.kill())
        self.client.close()
        if self.keep:
            print(f"\nartifacts kept in {self.workdir}")
        else:
            shutil.rmtree(self.workdir, ignore_errors=True)

    # -------------------------------------------------------------------- api
    def auth(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.access_token}"}

    def login(self) -> None:
        response = self.client.post(f"{API}/auth/login",
                                    json={"email": EMAIL, "password": PASSWORD})
        response.raise_for_status()
        self.access_token = response.json()["access_token"]
        step("logged in as the bootstrapped owner")

    def create_agent_token(self) -> None:
        response = self.client.post(f"{API}/user-tokens", headers=self.auth(),
                                    json={"name": "e2e-fleet"})
        response.raise_for_status()
        self.token = response.json()["token"]
        step(f"minted agent registration token {response.json()['prefix']}…")

    def create_script(self, name: str, content: str, inputs: list[str],
                      outputs: list[str]) -> None:
        response = self.client.post(
            f"{API}/scripts", headers=self.auth(),
            json={"name": name, "content": content, "script_type": "shell",
                  "path": f"scripts/shell/{name}",
                  "inputs": [{"key": k} for k in inputs],
                  "outputs": [{"key": k} for k in outputs],
                  # Declared prerequisite — merged into every step's selector.
                  "required_labels": {"os": "linux"}})
        response.raise_for_status()

    def wait_for(self, predicate, description: str, timeout: float) -> None:
        deadline = time.time() + timeout
        last: Exception | None = None
        while time.time() < deadline:
            try:
                if predicate():
                    return
            except Exception as exc:  # noqa: BLE001
                last = exc
            time.sleep(0.3)
        raise TimeoutError(f"timed out waiting for {description}"
                           + (f" ({last})" if last else ""))


def with_suppress(callable_) -> None:
    try:
        callable_()
    except Exception:  # noqa: BLE001
        pass


def step(message: str) -> None:
    print(f"  \033[32m✓\033[0m {message}")


def fail(message: str) -> None:
    print(f"  \033[31m✗\033[0m {message}")
    raise AssertionError(message)


def run_hub_phase(runner: "Runner", workflow_id: str) -> None:
    """Export everything built so far to a folder hub, then re-import it and prove the
    round trip is stable and that no secret was written to git."""
    hub_dir = runner.workdir / "hub-repo"
    hub_dir.mkdir(parents=True, exist_ok=True)

    response = runner.client.post(
        f"{API}/hubs", headers=runner.auth(),
        json={"name": "e2e", "provider": "folder", "folder_path": str(hub_dir),
              "priority": 50})
    response.raise_for_status()
    hub_id = response.json()["hub_id"]
    step("attached folder hub 'e2e' at priority 50")

    # Everything created so far lives in the implicit `local` hub; adopt it into the new
    # hub so the export has something to write.
    for kind, endpoint, key in (("script", "scripts", "script_id"),
                                ("workflow", "workflows", "workflow_id"),
                                ("config_map", "config-maps", "config_map_id")):
        items = runner.client.get(f"{API}/{endpoint}", headers=runner.auth()).json()
        response = runner.client.post(
            f"{API}/hubs/{hub_id}/adopt", headers=runner.auth(),
            json={"kind": kind, "resource_ids": [i[key] for i in items["items"]]})
        response.raise_for_status()
    step("adopted the UI-created resources into the hub")

    response = runner.client.post(f"{API}/hubs/{hub_id}/export", headers=runner.auth(),
                                  json={"message": "e2e export"})
    response.raise_for_status()
    export = response.json()
    step(f"exported {export['counts'].get('created', 0)} resource(s) to git")

    written = sorted(p.relative_to(hub_dir).as_posix()
                     for p in hub_dir.rglob("*") if p.is_file())
    step(f"repo now contains: {', '.join(written)}")

    creds = (hub_dir / "configmaps/e2e-creds.yaml").read_text()
    if SECRET_VALUE in creds:
        fail("THE SECRET WAS WRITTEN TO GIT")
    if "xxx" not in creds:
        fail("expected a secret placeholder in the exported config-map")
    step("secret exported as a placeholder; the real value stayed in the backend")

    response = runner.client.post(f"{API}/hubs/{hub_id}/import", headers=runner.auth())
    response.raise_for_status()
    counts = response.json()["counts"]
    if set(counts) != {"unchanged"}:
        fail(f"round trip was not stable: {counts}")
    step(f"re-import reported {counts['unchanged']} unchanged — round trip is stable")

    config_maps = runner.client.get(f"{API}/config-maps",
                                    headers=runner.auth()).json()["items"]
    token_entry = next(e for c in config_maps for e in c["entries"]
                       if e["key"] == "S3_TOKEN")
    if not token_entry["has_value"]:
        fail("the stored secret value was lost on re-import")
    step("stored secret survived the round trip (git owns keys, backend owns values)")

    resolved = runner.client.get(f"{API}/hubs/resolve", headers=runner.auth(),
                                 params={"ref": "build.sh"}).json()
    step(f"bare ref 'build.sh' resolves to {resolved['qualified']}")

    response = runner.client.post(
        f"{API}/schedules", headers=runner.auth(),
        json={"name": "e2e-nightly", "workflow_ref": "e2e-demo",
              "trigger": {"kind": "cron", "expr": "0 2 * * *", "timezone": "UTC"},
              "inputs": {"BRANCH": "main"}})
    response.raise_for_status()
    schedule_id = response.json()["schedule_id"]
    upcoming = runner.client.get(f"{API}/schedules/{schedule_id}/preview",
                                 headers=runner.auth()).json()["next_fire_times"]
    step(f"schedule created; next {len(upcoming)} fire times computed")

    bad = runner.client.post(
        f"{API}/schedules", headers=runner.auth(),
        json={"name": "broken", "workflow_ref": "e2e-demo",
              "trigger": {"kind": "cron", "expr": "not a cron"}})
    if bad.status_code != 400:
        fail("an invalid cron expression should be rejected at creation")
    step("invalid cron rejected up front rather than silently never firing")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep", action="store_true",
                        help="keep the temp directory for inspection")
    args = parser.parse_args()

    runner = Runner(args.keep)
    try:
        print("\n\033[1m1. bring up the backend\033[0m")
        runner.start_backend()
        runner.login()
        runner.create_agent_token()

        print("\n\033[1m2. start two real agents\033[0m")
        runner.start_agent("agent-alpha", "os=linux, zone=a", capacity=2)
        runner.start_agent("agent-beta", "os=linux, zone=b", capacity=2)

        def both_online() -> bool:
            agents = runner.client.get(f"{API}/agents", headers=runner.auth()).json()
            return sum(1 for a in agents["items"] if a["status"] == "ONLINE") == 2

        runner.wait_for(both_online, "both agents to register", 30)
        agents = runner.client.get(f"{API}/agents", headers=runner.auth()).json()["items"]
        for agent in agents:
            step(f"{agent['name']} ONLINE  capacity={agent['capacity']} "
                 f"labels={agent['labels']}")

        labels = runner.client.get(f"{API}/agents/labels",
                                   headers=runner.auth()).json()["labels"]
        step(f"fleet labels discovered: {labels}")

        print("\n\033[1m3. create scripts, a secret config-map, and the workflow\033[0m")
        response = runner.client.post(
            f"{API}/config-maps", headers=runner.auth(),
            json={"name": "e2e-creds", "entries": [
                {"key": "REGISTRY_URL", "value": "registry.example.com"},
                {"key": "S3_TOKEN", "value": SECRET_VALUE, "sensitive": True}]})
        response.raise_for_status()
        config_map = response.json()
        secret_entry = next(e for e in config_map["entries"] if e["key"] == "S3_TOKEN")
        if secret_entry["value"] != "" or not secret_entry["has_value"]:
            fail("the API returned a secret value; it must only report has_value")
        step("config-map created; secret value never returned by the read API")

        runner.create_script("build.sh", BUILD_SCRIPT, ["BRANCH"], ["ARTIFACT_URL"])
        runner.create_script("test.sh", TEST_SCRIPT, ["SUITE", "ARTIFACT"], [])
        step("2 scripts created (both declare required_labels os=linux)")

        response = runner.client.post(f"{API}/workflows", headers=runner.auth(),
                                      json=WORKFLOW)
        response.raise_for_status()
        created = response.json()
        validation = created["validation"]
        if not validation["valid"]:
            fail(f"workflow did not validate: {validation['errors']}")
        step(f"workflow validated (warnings: {len(validation['warnings'])})")
        workflow_id = created["workflow_id"]

        print("\n\033[1m4. the binding check rejects a missing depends_on\033[0m")
        broken = json.loads(json.dumps(WORKFLOW))
        broken["steps"][1]["depends_on"] = []
        result = runner.client.post(f"{API}/workflows/validate", headers=runner.auth(),
                                    json={"workflow": broken}).json()
        codes = [e["code"] for e in result["errors"]]
        if "binding.missing_dependency" not in codes:
            fail(f"expected binding.missing_dependency, got {codes}")
        error = next(e for e in result["errors"]
                     if e["code"] == "binding.missing_dependency")
        step(f"rejected: {error['message']}")
        step(f"suggested fix: {error['fix']}")

        print("\n\033[1m5. run it\033[0m")
        response = runner.client.post(f"{API}/workflows/{workflow_id}/run",
                                      headers=runner.auth(), json={"inputs": {}})
        response.raise_for_status()
        execution_id = response.json()["execution_id"]
        step(f"execution {execution_id} launched")

        def finished() -> bool:
            data = runner.client.get(f"{API}/executions/{execution_id}",
                                     headers=runner.auth()).json()
            return data["status"] in {"COMPLETED", "FAILED", "TERMINATED"}

        runner.wait_for(finished, "the execution to finish", 120)
        execution = runner.client.get(f"{API}/executions/{execution_id}",
                                      headers=runner.auth()).json()

        print("\n\033[1m6. results\033[0m")
        if execution["status"] != "COMPLETED":
            for task in execution["tasks"]:
                print(f"    {task['step_name']}: {task['status']} {task['error']}")
            fail(f"execution ended {execution['status']}: {execution['error']}")
        step(f"execution COMPLETED in "
             f"{execution['finished_at'] - execution['started_at']:.1f}s")

        # State really flowed from the marker through output_mapping.
        artifact = execution["state"].get("ARTIFACT_URL", "")
        if artifact != "https://artifacts.example.com/main.tar.gz":
            fail(f"ARTIFACT_URL did not propagate (got {artifact!r})")
        step(f"@zidane:set propagated ARTIFACT_URL={artifact}")

        if execution["step_status"]["publish"] != "SKIPPED":
            fail("publish should have been skipped by its falsy condition")
        step("publish SKIPPED by condition {{DO_PUBLISH}}=no")

        tasks = execution["tasks"]
        build_tasks = [t for t in tasks if t["step_name"] == "build"]
        test_tasks = [t for t in tasks if t["step_name"] == "test"]
        if len(test_tasks) != 3:
            fail(f"expected 3 fanned-out test tasks, got {len(test_tasks)}")
        step(f"for_each fanned test into {len(test_tasks)} tasks: "
             f"{sorted(t['for_each_item'] for t in test_tasks)}")

        builder_agent = build_tasks[0]["agent_id"]
        step(f"sticky target reserved {build_tasks[0]['agent_name']}")

        test_agents = {t["agent_name"] for t in test_tasks}
        step(f"non-sticky pool spread the 3 test tasks over: {sorted(test_agents)}")
        if len(test_agents) < 2:
            print("    note: both suites landed on one agent — valid, but the run did "
                  "not demonstrate cross-agent spread this time")

        # Overlap check: tasks genuinely ran concurrently.
        spans = [(t["started_at"], t["finished_at"]) for t in test_tasks]
        overlapped = any(a[0] < b[1] and b[0] < a[1]
                         for i, a in enumerate(spans) for b in spans[i + 1:])
        if not overlapped:
            fail("fanned-out tasks did not overlap; capacity is not being used")
        step("fanned-out tasks overlapped in time (slot-based capacity working)")

        for task in test_tasks:
            if task["outputs"].get(f"{task['for_each_item']}_RESULT") != "pass":
                fail(f"missing output for suite {task['for_each_item']}")
        step("every suite reported its own @zidane:set output")

        print("\n\033[1m7. logs\033[0m")
        log = runner.client.get(f"{API}/tasks/{build_tasks[0]['task_id']}/log",
                                headers=runner.auth()).text
        if "build done" not in log:
            fail("build log was not captured")
        step(f"build log captured ({len(log)} bytes) and served over the API")
        for line in log.strip().splitlines():
            print(f"      \033[90m{line}\033[0m")

        print("\n\033[1m7b. secret redaction\033[0m")
        if SECRET_VALUE in log:
            fail("THE SECRET LEAKED INTO THE LOG")
        if "registry.example.com" not in log:
            fail("the non-sensitive config-map value did not reach the script")
        if "***" not in log:
            fail("expected a redaction marker in the log")
        step("non-sensitive config value passed through: registry.example.com")
        step(f"sensitive value redacted everywhere ({log.count('***')} occurrences, "
             f"including the `set -x` trace on stderr)")
        if SECRET_VALUE in json.dumps(execution):
            fail("the secret leaked into the execution record")
        step("secret absent from execution state and the task's rendered record")

        print("\n\033[1m7c. more log APIs\033[0m")
        search = runner.client.get(
            f"{API}/tasks/{build_tasks[0]['task_id']}/log/search",
            headers=runner.auth(), params={"pattern": "artifact"}).json()
        step(f"server-side log grep found {search['count']} match(es)")

        rendered = build_tasks[0]["rendered"]
        if "BRANCH" not in rendered["env_keys"]:
            fail("rendered env_keys missing BRANCH")
        step(f"rendered record exposes env keys only: {rendered['env_keys'][:5]}…")

        graph = runner.client.get(f"{API}/executions/{execution_id}/graph",
                                  headers=runner.auth()).json()
        step(f"graph endpoint: {len(graph['nodes'])} nodes, {len(graph['edges'])} edges")

        print("\n\033[1m8. agent lifecycle\033[0m")
        response = runner.client.patch(f"{API}/agents/{builder_agent}",
                                       headers=runner.auth(), json={"capacity": 7})
        response.raise_for_status()
        if response.json()["capacity"] != 7:
            fail("capacity change did not take effect")
        step("capacity change pushed to the live agent session")

        runner.client.post(f"{API}/agents/{builder_agent}/drain",
                           headers=runner.auth(), params={"drain": True})
        drained = runner.client.get(f"{API}/agents/{builder_agent}",
                                    headers=runner.auth()).json()
        if not drained["disabled"]:
            fail("drain did not take effect")
        step("drain accepted; agent takes no new work")

        print("\n\033[1m9. hub round trip\033[0m")
        run_hub_phase(runner, workflow_id)

        print("\n\033[1;32mE2E PASSED\033[0m — the vertical slice works end to end.\n")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"\n\033[1;31mE2E FAILED\033[0m: {exc}\n", file=sys.stderr)
        backend_log = runner.workdir / "backend.log"
        if backend_log.exists():
            print("--- backend log (tail) ---", file=sys.stderr)
            print("\n".join(backend_log.read_text().splitlines()[-40:]), file=sys.stderr)
        for agent_dir in sorted(runner.workdir.glob("agent-*")):
            log = agent_dir / "stdout.log"
            if log.exists():
                print(f"--- {agent_dir.name} (tail) ---", file=sys.stderr)
                print("\n".join(log.read_text().splitlines()[-25:]), file=sys.stderr)
        return 1
    finally:
        runner.stop()


if __name__ == "__main__":
    sys.exit(main())
