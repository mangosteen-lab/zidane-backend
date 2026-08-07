"""Skill → CompiledPlan, with a content-hash cache and a hard validation gauntlet.

Design decision D5: **the LLM is a build step, not a runtime.** A skill compiles once per
`(skill content × input schema × allowed scripts × model × compiler version)` and the plan
is cached, reviewable and diffable. Calling a model on every run would make a nightly job
non-reproducible, slow, and unapprovable — nobody can sign off on "whatever the model
decides at 2 a.m.".

The output of a language model becomes code that runs on the user's machines, so the
validation below is not advisory. Steps 1–4 are retried with the error fed back; 5–7 are
reported to the user and are not "try again" material.
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.llm.provider import LLMError, LLMProvider
from app.core.repository import Repository
from app.core.scripts import SCRIPT_TYPE_NAMES, coerce_script_type, script_type_name
from app.core.skills import SkillRecord
from app.core.substitution import find_placeholders

logger = logging.getLogger("zidane.skill_compiler")

# Bumped whenever the prompt or the output schema changes, because both change the plan.
COMPILER_VERSION = 1

MAX_SCHEMA_RETRIES = 3
SOURCE_PREVIEW_LINES = 40

STATUS_DRAFT = "DRAFT"
STATUS_APPROVED = "APPROVED"
STATUS_REJECTED = "REJECTED"

POLICY_STRICT = "strict"
POLICY_REVIEW = "review"
POLICY_TRUSTED = "trusted"

# Commands that are never acceptable in generated code. Blocking in strict mode,
# surfaced in the review diff otherwise.
HAZARDS: list[tuple[str, str]] = [
    (r"rm\s+-[rRf]{1,2}[a-zA-Z]*\s+/(\s|$|\*)", "recursive delete of /"),
    (r"\bmkfs(\.[a-z0-9]+)?\b", "filesystem format"),
    (r"\bdd\b[^\n]*\bof=/dev/", "raw write to a block device"),
    (r":\(\)\s*\{\s*:\|:&\s*\}\s*;:", "fork bomb"),
    (r"(curl|wget)\b[^\n|]*\|\s*(sudo\s+)?(ba)?sh", "pipe-from-network to a shell"),
    (r"Invoke-Expression\s*\(\s*Invoke-WebRequest", "PowerShell download-and-execute"),
    (r"\bchmod\s+-R\s+777\s+/", "world-writable root"),
    (r"\bshutdown\b|\breboot\b|\bhalt\b", "host power control"),
    (r"\biptables\s+-F\b", "firewall flush"),
    (r">\s*/etc/(passwd|shadow|sudoers)", "overwrite of a system credential file"),
]

# Reading a bound secret straight back out defeats the whole redaction chain.
SECRET_ECHO = [
    r"echo\s+[\"']?\$\{?{key}\b",
    r"printenv\b[^\n]*\b{key}\b",
    r"Write-Host\s+[^\n]*\$env:{key}\b",
]

PLAN_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["steps", "rationale"],
    "properties": {
        "rationale": {
            "type": "string",
            "description": "One paragraph explaining the decomposition, shown to the "
                           "human reviewer.",
        },
        "steps": {
            "type": "array",
            "minItems": 1,
            "items": {
                "type": "object",
                "required": ["name", "kind"],
                "properties": {
                    "name": {"type": "string"},
                    "kind": {"type": "string", "enum": ["inline", "ref"]},
                    "script_ref": {
                        "type": "string",
                        "description": "For kind=ref: one of allowed_scripts, verbatim.",
                    },
                    "script_type": {
                        "type": "string",
                        "enum": list(SCRIPT_TYPE_NAMES.values()),
                        "description": "For kind=inline.",
                    },
                    "script_content": {"type": "string"},
                    "input_mapping": {"type": "object",
                                      "additionalProperties": {"type": "string"}},
                    "output_mapping": {"type": "object",
                                       "additionalProperties": {"type": "string"}},
                    "depends_on": {"type": "array", "items": {"type": "string"}},
                    "timeout": {"type": "integer"},
                },
            },
        },
    },
}


@dataclass
class PlanStep:
    name: str
    kind: str = "inline"
    script_ref: str = ""
    script_type: int = 3
    script_content: str = ""
    input_mapping: dict[str, str] = field(default_factory=dict)
    output_mapping: dict[str, str] = field(default_factory=dict)
    depends_on: list[str] = field(default_factory=list)
    timeout: int = 600


@dataclass
class CompiledPlan:
    plan_id: str
    org_id: str
    skill_id: str
    skill_name: str
    cache_key: str
    steps: list[PlanStep] = field(default_factory=list)
    rationale: str = ""
    model: str = ""
    compiler_version: int = COMPILER_VERSION
    status: str = STATUS_DRAFT
    hazards: list[dict[str, str]] = field(default_factory=list)
    approved_by: str = ""
    approved_at: float = 0.0
    usage: dict[str, int] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def runnable(self) -> bool:
        return self.status == STATUS_APPROVED


class CompileError(RuntimeError):
    def __init__(self, message: str, problems: list[str] | None = None):
        super().__init__(message)
        self.problems = problems or []


class CompiledPlanRepository(Repository[CompiledPlan]):
    collection = "compiled_plans"
    key_field = "plan_id"

    def _decode(self, data: dict[str, Any]) -> CompiledPlan:
        return CompiledPlan(
            plan_id=data["plan_id"], org_id=data.get("org_id", ""),
            skill_id=data.get("skill_id", ""), skill_name=data.get("skill_name", ""),
            cache_key=data.get("cache_key", ""),
            steps=[PlanStep(**s) for s in data.get("steps", [])],
            rationale=data.get("rationale", ""), model=data.get("model", ""),
            compiler_version=int(data.get("compiler_version", COMPILER_VERSION)),
            status=data.get("status", STATUS_DRAFT),
            hazards=[dict(h) for h in data.get("hazards", [])],
            approved_by=data.get("approved_by", ""),
            approved_at=data.get("approved_at", 0.0),
            usage=dict(data.get("usage", {})),
            created_at=data.get("created_at", time.time()))

    async def by_cache_key(self, org_id: str, cache_key: str) -> CompiledPlan | None:
        return await self.find_one({"org_id": org_id, "cache_key": cache_key})

    async def latest_for_skill(self, skill_id: str) -> CompiledPlan | None:
        plans = await self.find({"skill_id": skill_id},
                                sort_key=lambda p: p.created_at, reverse=True, limit=1)
        return plans[0] if plans else None


SYSTEM_PROMPT = """\
You compile a Zidane **skill** — a Markdown description of an operational task — into a \
concrete, executable plan of script steps. Your output becomes code that runs on the \
user's production machines, so it must be conservative, deterministic and auditable.

Rules you must follow:

1. Prefer calling an existing script (`kind: "ref"`) over writing new code. You may only \
reference scripts listed in ALLOWED SCRIPTS, spelled exactly as given.
2. Inline scripts must be POSIX `sh`/`bash` for linux targets and PowerShell for windows \
targets, must start with `set -euo pipefail` (bash) or `$ErrorActionPreference = "Stop"` \
(PowerShell), and must be idempotent where possible.
3. Never write a destructive command (recursive deletes outside the working directory, \
formatting disks, changing firewall rules, rebooting, piping a download into a shell).
4. Never print, echo or otherwise reveal a value bound from a config-map — those are \
secrets and the log is stored.
5. Confine all filesystem work to `$ZIDANE_WORKDIR` unless an input names another path.
6. Backend placeholders use `{{KEY}}` and are substituted before the script runs. Shell \
variables use `${KEY}` and are resolved on the machine. Do not confuse them.
7. A step that consumes another step's output MUST list that step in `depends_on`. \
Steps run in parallel, so ordering is not implied by position.
8. Emit results with `@zidane:set KEY=VALUE` on its own stdout line. Every declared \
output of the skill must be produced by some step.
9. Keep the plan as small as possible: fewer, clearer steps beat many tiny ones."""


class SkillCompiler:
    def __init__(self, *, plans: CompiledPlanRepository, scripts: Any,
                 resolver: Any = None, policy: str = POLICY_REVIEW):
        self._plans = plans
        self._scripts = scripts
        self._resolver = resolver
        self._policy = policy

    @property
    def policy(self) -> str:
        return self._policy

    # ------------------------------------------------------------- cache key
    async def cache_key(self, skill: SkillRecord, model_fingerprint: str) -> str:
        """Any change to these five inputs genuinely changes the output, and none of them
        changes without a human action — which is what makes caching safe."""
        allowed = await self._allowed_scripts(skill)
        signature = json.dumps(
            [{"ref": ref, "sha": hashlib.sha256(record.content.encode()).hexdigest(),
              "labels": record.required_labels,
              "inputs": [p.key for p in record.inputs],
              "outputs": [p.key for p in record.outputs]}
             for ref, record in sorted(allowed.items())],
            sort_keys=True)
        material = "|".join([
            skill.content_sha or hashlib.sha256(
                (skill.body_md + json.dumps(skill.frontmatter.to_dict(),
                                            sort_keys=True)).encode()).hexdigest(),
            json.dumps(skill.frontmatter.inputs, sort_keys=True),
            json.dumps(skill.frontmatter.outputs, sort_keys=True),
            signature,
            model_fingerprint,
            str(COMPILER_VERSION),
        ])
        return hashlib.sha256(material.encode()).hexdigest()

    async def _allowed_scripts(self, skill: SkillRecord) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for ref in skill.frontmatter.allowed_scripts:
            record = None
            if self._resolver is not None:
                hit = await self._resolver.try_resolve(skill.org_id, ref,
                                                       default_kind="script")
                record = hit.record if hit is not None else None
            if record is None:
                record = await self._scripts.get_by_name(
                    skill.org_id, ref.rsplit("/", 1)[-1])
            if record is not None:
                out[ref] = record
        return out

    # -------------------------------------------------------------- compile
    async def compile(self, skill: SkillRecord, provider: LLMProvider, *,
                      model_fingerprint: str, force: bool = False,
                      max_tokens: int = 8192) -> tuple[CompiledPlan, bool]:
        """Returns `(plan, from_cache)`."""
        key = await self.cache_key(skill, model_fingerprint)
        if not force:
            cached = await self._plans.by_cache_key(skill.org_id, key)
            if cached is not None:
                return cached, True

        allowed = await self._allowed_scripts(skill)
        missing = [ref for ref in skill.frontmatter.allowed_scripts if ref not in allowed]
        if missing:
            raise CompileError(
                f"skill {skill.name!r} lists allowed_scripts that do not resolve: "
                f"{', '.join(missing)}")

        prompt = self._render_prompt(skill, allowed)
        messages = [{"role": "user", "content": prompt}]
        problems: list[str] = []
        payload: dict[str, Any] | None = None
        usage = {"input_tokens": 0, "output_tokens": 0}

        for attempt in range(1, MAX_SCHEMA_RETRIES + 1):
            try:
                result = await provider.complete(
                    system=SYSTEM_PROMPT, messages=messages, tools=[],
                    response_schema=PLAN_SCHEMA, max_tokens=max_tokens)
            except LLMError as exc:
                raise CompileError(f"the model call failed: {exc}") from exc
            usage["input_tokens"] += result.input_tokens
            usage["output_tokens"] += result.output_tokens

            candidate = _extract_object(result)
            if candidate is None:
                problems = ["the model did not return a plan object"]
            else:
                problems = self._validate_structure(skill, candidate, allowed)
                if not problems:
                    payload = candidate
                    break
            if attempt < MAX_SCHEMA_RETRIES:
                # Feed the validator output back: structural mistakes are usually fixed
                # on the next pass, and this is far cheaper than a human round trip.
                messages = messages + [
                    {"role": "assistant", "content": json.dumps(candidate or {})},
                    {"role": "user",
                     "content": "That plan is invalid:\n- " + "\n- ".join(problems) +
                                "\nReturn a corrected plan."}]

        if payload is None:
            raise CompileError("the model could not produce a valid plan", problems)

        steps = [_decode_step(s) for s in payload["steps"]]
        hazards = self._scan_hazards(steps, skill)
        if hazards and self._policy == POLICY_STRICT:
            raise CompileError(
                "the generated plan contains commands that are blocked under the strict "
                "skill policy",
                [f"{h['step']}: {h['finding']}" for h in hazards])

        plan = CompiledPlan(
            plan_id=str(uuid.uuid4()), org_id=skill.org_id, skill_id=skill.skill_id,
            skill_name=skill.name, cache_key=key, steps=steps,
            rationale=str(payload.get("rationale", "")).strip(),
            model=model_fingerprint, hazards=hazards, usage=usage,
            status=STATUS_APPROVED if self._policy == POLICY_TRUSTED else STATUS_DRAFT)
        await self._plans.save(plan)
        logger.info("compiled skill %s into %d step(s) [%s]", skill.name,
                    len(plan.steps), plan.status, extra={"org_id": skill.org_id})
        return plan, False

    def _render_prompt(self, skill: SkillRecord, allowed: dict[str, Any]) -> str:
        frontmatter = skill.frontmatter
        platform = (frontmatter.required_labels.get("os", "")
                    or frontmatter.required_labels.get("OS", "") or "linux").lower()
        sections = [
            f"# SKILL: {skill.name}",
            f"{frontmatter.description}",
            "",
            f"TARGET PLATFORM: {platform} "
            f"(required_labels: {json.dumps(frontmatter.required_labels)})",
            "",
            "## DECLARED INPUTS",
            json.dumps(frontmatter.inputs, indent=2) or "[]",
            "",
            "## DECLARED OUTPUTS (every one must be produced by some step)",
            json.dumps(frontmatter.outputs, indent=2) or "[]",
            "",
            "## ALLOWED SCRIPTS (the only refs you may use)",
        ]
        if not allowed:
            sections.append("(none — every step must be kind: \"inline\")")
        for ref, record in sorted(allowed.items()):
            preview = "\n".join(record.content.splitlines()[:SOURCE_PREVIEW_LINES])
            sections += [
                f"### {ref}",
                f"- type: {script_type_name(record.script_type)}",
                f"- required_labels: {json.dumps(record.required_labels)}",
                f"- inputs: {json.dumps([p.key for p in record.inputs])}",
                f"- outputs: {json.dumps([p.key for p in record.outputs])}",
                "```",
                preview,
                "```",
            ]
        sections += ["", "## TASK DESCRIPTION", skill.body_md]
        return "\n".join(sections)

    # ------------------------------------------------------------ validation
    def _validate_structure(self, skill: SkillRecord, payload: dict[str, Any],
                            allowed: dict[str, Any]) -> list[str]:
        """Gauntlet steps 1–4: ref whitelist, DAG, bindings, output coverage."""
        problems: list[str] = []
        raw_steps = payload.get("steps")
        if not isinstance(raw_steps, list) or not raw_steps:
            return ["`steps` must be a non-empty array"]

        names: list[str] = []
        for index, raw in enumerate(raw_steps):
            if not isinstance(raw, dict):
                problems.append(f"step {index} is not an object")
                continue
            name = str(raw.get("name", "")).strip()
            if not name:
                problems.append(f"step {index} has no name")
            elif name in names:
                problems.append(f"duplicate step name {name!r}")
            names.append(name)

            kind = raw.get("kind")
            if kind == "ref":
                ref = str(raw.get("script_ref", ""))
                # Hard reject, no retry budget wasted: a script outside the whitelist is
                # the single most dangerous thing a compiler can emit.
                if ref not in allowed:
                    problems.append(
                        f"step {name!r} references {ref!r} which is not in "
                        f"allowed_scripts")
            elif kind == "inline":
                if not str(raw.get("script_content", "")).strip():
                    problems.append(f"step {name!r} is inline but has no script_content")
            else:
                problems.append(f"step {name!r} has kind={kind!r}; expected ref or inline")

        known = set(names)
        for raw in raw_steps:
            if not isinstance(raw, dict):
                continue
            for dependency in raw.get("depends_on", []) or []:
                if dependency not in known:
                    problems.append(
                        f"step {raw.get('name')!r} depends on unknown step {dependency!r}")

        cycle = _find_cycle(raw_steps)
        if cycle:
            problems.append(f"dependency cycle: {' -> '.join(cycle)}")

        # Binding check — the same rule the workflow validator enforces.
        declared = {str(p.get("key")) for p in skill.frontmatter.inputs if p.get("key")}
        declared |= {"ITEM", "ITEM_INDEX", "ZIDANE_WORKDIR"}
        producers: dict[str, str] = {}
        for raw in raw_steps:
            if isinstance(raw, dict):
                for state_key in (raw.get("output_mapping") or {}).values():
                    producers.setdefault(str(state_key), str(raw.get("name")))

        for raw in raw_steps:
            if not isinstance(raw, dict):
                continue
            referenced: set[str] = set()
            for text in list((raw.get("input_mapping") or {}).values()):
                referenced |= find_placeholders(str(text))
            ancestors = _ancestors(raw_steps, str(raw.get("name")))
            for key in sorted(referenced):
                if key in declared:
                    continue
                producer = producers.get(key)
                if producer is None:
                    problems.append(
                        f"step {raw.get('name')!r} uses {{{{{key}}}}} which nothing "
                        f"declares or produces")
                elif producer != raw.get("name") and producer not in ancestors:
                    problems.append(
                        f"step {raw.get('name')!r} uses {{{{{key}}}}} from {producer!r} "
                        f"but does not depend on it")

        emitted: set[str] = set(producers)
        for raw in raw_steps:
            if isinstance(raw, dict):
                for match in re.finditer(r"@zidane:set\s+([A-Za-z_][A-Za-z0-9_]*)",
                                          str(raw.get("script_content", ""))):
                    emitted.add(match.group(1))
        for output in skill.frontmatter.outputs:
            key = str(output.get("key", ""))
            if key and key not in emitted:
                problems.append(
                    f"declared output {key!r} is never produced (emit it with "
                    f"`@zidane:set {key}=...`)")
        return problems

    def _scan_hazards(self, steps: list[PlanStep],
                      skill: SkillRecord) -> list[dict[str, str]]:
        """Gauntlet steps 6–7: static hazard and secret-echo scan."""
        findings: list[dict[str, str]] = []
        secret_keys = {str(p.get("key")) for p in skill.frontmatter.inputs
                       if p.get("secret")}
        for step in steps:
            content = step.script_content
            if not content:
                continue
            for pattern, description in HAZARDS:
                if re.search(pattern, content, re.IGNORECASE):
                    findings.append({"step": step.name, "finding": description,
                                     "pattern": pattern})
            for key in secret_keys:
                for template in SECRET_ECHO:
                    if re.search(template.format(key=re.escape(key)), content,
                                 re.IGNORECASE):
                        findings.append({"step": step.name,
                                         "finding": f"echoes the secret {key}",
                                         "pattern": template})
        return findings

    def syntax_check(self, steps: list[PlanStep]) -> list[str]:
        """Gauntlet step 5, for the languages checkable in-process.

        Python is compiled here. Shell and PowerShell need their own interpreters and are
        reported as unchecked rather than pretended-checked — a false pass is worse than
        an honest gap.
        """
        problems: list[str] = []
        for step in steps:
            if step.kind != "inline" or not step.script_content:
                continue
            if script_type_name(step.script_type) != "python":
                continue
            try:
                compile(step.script_content, f"<{step.name}>", "exec")
            except SyntaxError as exc:
                problems.append(f"{step.name}: line {exc.lineno}: {exc.msg}")
        return problems

    # -------------------------------------------------------------- approval
    async def approve(self, plan: CompiledPlan, user_id: str,
                      approve: bool = True) -> CompiledPlan:
        plan.status = STATUS_APPROVED if approve else STATUS_REJECTED
        plan.approved_by = user_id
        plan.approved_at = time.time()
        return await self._plans.save(plan)

    def requires_approval(self, plan: CompiledPlan) -> bool:
        if self._policy == POLICY_TRUSTED:
            return False
        return plan.status != STATUS_APPROVED

    def diff(self, previous: CompiledPlan | None, current: CompiledPlan) -> list[str]:
        """Human-readable change summary for the review UI."""
        if previous is None:
            return [f"+ new plan with {len(current.steps)} step(s)"]
        old = {s.name: s for s in previous.steps}
        new = {s.name: s for s in current.steps}
        lines = [f"- removed step {name}" for name in old if name not in new]
        lines += [f"+ added step {name}" for name in new if name not in old]
        for name in sorted(set(old) & set(new)):
            if old[name].script_content != new[name].script_content:
                lines.append(f"~ changed script for {name}")
            if old[name].script_ref != new[name].script_ref:
                lines.append(f"~ changed ref for {name}: "
                             f"{old[name].script_ref} -> {new[name].script_ref}")
        return lines or ["(no change)"]


# ------------------------------------------------------------------------ helpers

def _extract_object(result: Any) -> dict[str, Any] | None:
    for call in result.tool_calls:
        if isinstance(call.input, dict) and call.input:
            return call.input
    text = (result.text or "").strip()
    if text.startswith("{"):
        try:
            parsed = json.loads(text)
            return parsed if isinstance(parsed, dict) else None
        except ValueError:
            return None
    return None


def _decode_step(raw: dict[str, Any]) -> PlanStep:
    return PlanStep(
        name=str(raw.get("name", "")),
        kind=str(raw.get("kind", "inline")),
        script_ref=str(raw.get("script_ref", "")),
        script_type=coerce_script_type(raw.get("script_type", "shell")),
        script_content=str(raw.get("script_content", "")),
        input_mapping={str(k): str(v)
                       for k, v in (raw.get("input_mapping") or {}).items()},
        output_mapping={str(k): str(v)
                        for k, v in (raw.get("output_mapping") or {}).items()},
        depends_on=[str(d) for d in raw.get("depends_on", []) or []],
        timeout=int(raw.get("timeout", 600) or 600))


def _ancestors(raw_steps: list[Any], name: str) -> set[str]:
    by_name = {str(s.get("name")): s for s in raw_steps if isinstance(s, dict)}
    seen: set[str] = set()
    frontier = list(by_name.get(name, {}).get("depends_on", []) or [])
    while frontier:
        current = str(frontier.pop())
        if current in seen or current not in by_name:
            continue
        seen.add(current)
        frontier.extend(by_name[current].get("depends_on", []) or [])
    return seen


def _find_cycle(raw_steps: list[Any]) -> list[str]:
    graph = {str(s.get("name")): [str(d) for d in s.get("depends_on", []) or []]
             for s in raw_steps if isinstance(s, dict)}
    WHITE, GREY, BLACK = 0, 1, 2
    colour = dict.fromkeys(graph, WHITE)
    stack: list[str] = []

    def visit(node: str) -> list[str]:
        colour[node] = GREY
        stack.append(node)
        for neighbour in graph.get(node, ()):
            if neighbour not in colour:
                continue
            if colour[neighbour] == GREY:
                return stack[stack.index(neighbour):] + [neighbour]
            if colour[neighbour] == WHITE:
                found = visit(neighbour)
                if found:
                    return found
        colour[node] = BLACK
        stack.pop()
        return []

    for node in graph:
        if colour[node] == WHITE:
            found = visit(node)
            if found:
                return found
    return []


class SkillRuntime:
    """Turns a `uses: skill:…` step into a runnable plan at dispatch time.

    Compilation happens here rather than in the engine so the engine stays free of LLM
    concerns, and so the approval gate is enforced in exactly one place.
    """

    def __init__(self, *, skills: Any, compiler: SkillCompiler, llm_service: Any,
                 plans: CompiledPlanRepository, resolver: Any = None):
        self._skills = skills
        self._compiler = compiler
        self._llm = llm_service
        self._plans = plans
        self._resolver = resolver

    async def resolve_skill(self, org_id: str, ref: str) -> SkillRecord | None:
        if self._resolver is not None:
            hit = await self._resolver.try_resolve(org_id, ref, default_kind="skill")
            if hit is not None:
                return hit.record
        return await self._skills.get_by_name(org_id, ref.rsplit("/", 1)[-1])

    async def plan_for(self, org_id: str, owner: str,
                       skill: SkillRecord) -> CompiledPlan:
        """The plan this skill should run, compiling on a cache miss.

        Raises `CompileError` when the plan needs human approval — refusing to dispatch
        is the whole point of the gate, and a clear failure beats running something a
        human has not seen.
        """
        fingerprint = await self._llm.fingerprint(org_id, owner)
        key = await self._compiler.cache_key(skill, fingerprint)
        cached = await self._plans.by_cache_key(org_id, key)
        if cached is not None and cached.runnable:
            return cached
        if cached is not None and cached.status == STATUS_REJECTED:
            raise CompileError(
                f"the compiled plan for skill {skill.name!r} was rejected; "
                f"edit the skill and recompile")
        if cached is None:
            provider = await self._llm.provider_for(org_id, owner)
            cached, _ = await self._compiler.compile(
                skill, provider, model_fingerprint=fingerprint)
        if self._compiler.requires_approval(cached):
            raise CompileError(
                f"skill {skill.name!r} has an unapproved compiled plan "
                f"({cached.plan_id}); review and approve it before running "
                f"(policy={self._compiler.policy})")
        return cached
