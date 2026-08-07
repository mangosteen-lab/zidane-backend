"""Workflow validation.

The headline check is `binding.missing_dependency`. modric documents that a step consuming
another step's output must declare `depends_on`, but its sequential engine made topological
order an accidental guarantee, so violations were invisible. Zidane runs independent steps
in parallel, which turns the same definition into a race — so the rule is enforced
statically here and a violating workflow is rejected at save time rather than flaking at
2 a.m.

Errors block; warnings do not. Both carry machine-readable fields so the UI can offer a
one-click repair and the chat agent can self-correct without another model round-trip.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from app.core.agents import matches_selector
from app.core.substitution import find_placeholders
from app.core.workflows import StepSpec, WorkflowRecord

# Values the engine injects; never require a producer for these.
RUNTIME_BUILTINS = {
    "ZIDANE_EXECUTION_ID", "ZIDANE_TASK_ID", "ZIDANE_TASK_INDEX", "ZIDANE_ATTEMPT",
    "ZIDANE_STEP_NAME", "ZIDANE_WORKFLOW_NAME", "ZIDANE_WORKDIR",
    "AGENT_ID", "AGENT_NAME", "AGENT_IP", "AGENT_HOSTNAME", "AGENT_VERSION",
    "MACHINE_VERSION", "ExecuteStatus", "NotifyMessage",
}
# Only meaningful inside a for_each step.
FOR_EACH_BUILTINS = {"ITEM", "ITEM_INDEX"}


@dataclass
class Issue:
    code: str
    message: str
    step: str = ""
    details: dict[str, Any] = field(default_factory=dict)
    fix: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"code": self.code, "message": self.message, **self.details}
        if self.step:
            data["step"] = self.step
        if self.fix:
            data["fix"] = self.fix
        return data


@dataclass
class ValidationResult:
    errors: list[Issue] = field(default_factory=list)
    warnings: list[Issue] = field(default_factory=list)

    @property
    def valid(self) -> bool:
        return not self.errors

    def to_dict(self) -> dict[str, Any]:
        return {"valid": self.valid,
                "errors": [i.to_dict() for i in self.errors],
                "warnings": [i.to_dict() for i in self.warnings]}


def effective_selector(workflow: WorkflowRecord, step: StepSpec,
                       required_labels: dict[str, str] | None = None,
                       ) -> tuple[dict[str, str], list[Issue]]:
    """Merge target selector, resource-declared labels and any step override.

    A key given two different values is a conflict, not a silent last-wins override —
    catching it here means it can never strand a running execution at dispatch.
    """
    issues: list[Issue] = []
    merged: dict[str, str] = {}
    sources: list[tuple[str, dict[str, str]]] = []

    target = workflow.target(step.target) if step.target else None
    if target is not None:
        sources.append((f"target '{target.name}'", target.selector))
    if required_labels:
        sources.append(("script required_labels", required_labels))
    if step.selector_override:
        sources.append(("step selector_override", step.selector_override))

    origin: dict[str, str] = {}
    for label, selector in sources:
        for key, value in selector.items():
            if key in merged and merged[key].lower() != value.lower():
                issues.append(Issue(
                    code="selector.conflict", step=step.name,
                    message=(f"{origin[key]} requires {key}={merged[key]}; "
                             f"{label} requires {key}={value}"),
                    details={"key": key, "values": [merged[key], value]}))
            else:
                merged[key] = value
                origin[key] = label
    return merged, issues


def validate_workflow(workflow: WorkflowRecord, *,
                      resource_labels: dict[str, str] | None = None,
                      known_refs: set[str] | None = None,
                      agent_labels: list[dict[str, str]] | None = None) -> ValidationResult:
    """Validate a definition.

    `resource_labels` maps a step name to the `required_labels` of the script/skill it
    uses (the caller resolves refs; this module stays storage-agnostic).
    `known_refs` is the set of resolvable `uses` values; None skips the check.
    `agent_labels` is the fleet's label sets, used only for the no-match warning.
    """
    result = ValidationResult()
    resource_labels = resource_labels or {}

    if not workflow.name.strip():
        result.errors.append(Issue(code="workflow.no_name", message="workflow name is required"))
    if not workflow.steps:
        result.errors.append(Issue(code="workflow.no_steps",
                                   message="workflow has no steps"))
        return result

    _check_names(workflow, result)
    _check_targets(workflow, result)
    _check_graph(workflow, result)
    _check_refs(workflow, known_refs, result)

    selectors: dict[str, dict[str, str]] = {}
    for step in workflow.steps:
        selector, issues = effective_selector(workflow, step, resource_labels.get(step.name))
        selectors[step.name] = selector
        result.errors.extend(issues)

    # Bindings only make sense once the graph is sane; a cycle would make ancestry
    # meaningless and produce a cascade of confusing secondary errors.
    if not any(i.code == "graph.cycle" for i in result.errors):
        _check_bindings(workflow, result)

    if agent_labels is not None:
        _check_schedulable(workflow, selectors, agent_labels, result)
    return result


def _check_names(workflow: WorkflowRecord, result: ValidationResult) -> None:
    seen: set[str] = set()
    for step in workflow.steps:
        if not step.name.strip():
            result.errors.append(Issue(code="step.no_name", message="every step needs a name"))
        elif step.name in seen:
            result.errors.append(Issue(code="step.duplicate_name", step=step.name,
                                       message=f"duplicate step name {step.name!r}"))
        seen.add(step.name)


def _check_targets(workflow: WorkflowRecord, result: ValidationResult) -> None:
    names = {t.name for t in workflow.targets}
    duplicates = len(names) != len(workflow.targets)
    if duplicates:
        result.errors.append(Issue(code="target.duplicate_name",
                                   message="target names must be unique"))
    for step in workflow.steps:
        if step.target and step.target not in names:
            result.errors.append(Issue(
                code="target.unknown", step=step.name,
                message=f"step {step.name!r} references unknown target {step.target!r}",
                details={"target": step.target, "known": sorted(names)}))


def _check_graph(workflow: WorkflowRecord, result: ValidationResult) -> None:
    names = {s.name for s in workflow.steps}
    for step in workflow.steps:
        for dependency in step.depends_on:
            if dependency not in names:
                result.errors.append(Issue(
                    code="graph.unknown_dependency", step=step.name,
                    message=f"step {step.name!r} depends on unknown step {dependency!r}",
                    details={"depends_on": dependency}))
            elif dependency == step.name:
                result.errors.append(Issue(
                    code="graph.self_dependency", step=step.name,
                    message=f"step {step.name!r} depends on itself"))
    cycle = _find_cycle(workflow)
    if cycle:
        result.errors.append(Issue(
            code="graph.cycle", message=f"dependency cycle: {' -> '.join(cycle)}",
            details={"cycle": cycle}))


def _find_cycle(workflow: WorkflowRecord) -> list[str]:
    graph = {s.name: [d for d in s.depends_on if d != s.name] for s in workflow.steps}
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

    for name in graph:
        if colour[name] == WHITE:
            found = visit(name)
            if found:
                return found
    return []


def _check_refs(workflow: WorkflowRecord, known_refs: set[str] | None,
                result: ValidationResult) -> None:
    for step in workflow.steps:
        kind = step.ref_kind
        if kind == "inline":
            if not step.script_content.strip():
                result.errors.append(Issue(
                    code="step.empty_script", step=step.name,
                    message=f"step {step.name!r} is inline but has no script_content"))
            continue
        if kind not in {"script", "skill"}:
            result.errors.append(Issue(
                code="step.bad_uses", step=step.name,
                message=(f"step {step.name!r} has uses={step.uses!r}; expected "
                         f"'script:<ref>', 'skill:<ref>' or 'inline'")))
        elif known_refs is not None and step.uses not in known_refs:
            result.errors.append(Issue(
                code="ref.not_found", step=step.name,
                message=f"step {step.name!r} references unknown {kind} {step.ref_name!r}",
                details={"ref": step.uses}))


def _ancestors(workflow: WorkflowRecord, step_name: str) -> set[str]:
    """Transitive `depends_on` closure — what a step is actually ordered after."""
    by_name = {s.name: s for s in workflow.steps}
    seen: set[str] = set()
    frontier = list(by_name[step_name].depends_on) if step_name in by_name else []
    while frontier:
        current = frontier.pop()
        if current in seen or current not in by_name:
            continue
        seen.add(current)
        frontier.extend(by_name[current].depends_on)
    return seen


def _check_bindings(workflow: WorkflowRecord, result: ValidationResult) -> None:
    declared = {p.key for p in workflow.inputs} | set(workflow.state)
    # state key -> the step that produces it
    producers: dict[str, str] = {}
    for step in workflow.steps:
        for state_key in step.output_mapping.values():
            producers.setdefault(state_key, step.name)

    for step in workflow.steps:
        allowed_builtins = RUNTIME_BUILTINS | (FOR_EACH_BUILTINS if step.for_each else set())
        referenced: set[str] = set()
        for text in (*step.input_mapping.values(), step.when, step.for_each,
                     step.script_content, *step.args):
            if isinstance(text, str) and not text.startswith(" "):
                referenced |= find_placeholders(text)

        ancestors = _ancestors(workflow, step.name)
        for key in sorted(referenced):
            if key in declared or key in allowed_builtins:
                continue
            producer = producers.get(key)
            if producer is None:
                result.errors.append(Issue(
                    code="binding.unknown_key", step=step.name,
                    message=(f"step {step.name!r} uses {{{{{key}}}}} but nothing declares "
                             f"or produces it"),
                    details={"key": key}))
            elif producer == step.name:
                continue  # a step may reference a key it produces itself
            elif producer not in ancestors:
                result.errors.append(Issue(
                    code="binding.missing_dependency", step=step.name,
                    message=(f"step {step.name!r} uses {{{{{key}}}}} produced by "
                             f"{producer!r} but does not depend on it"),
                    details={"key": key, "produced_by": producer},
                    fix={"op": "add_depends_on", "step": step.name, "value": producer}))

        if step.for_each and not step.for_each.strip():
            result.errors.append(Issue(code="step.empty_for_each", step=step.name,
                                       message=f"step {step.name!r} has an empty for_each"))


def _check_schedulable(workflow: WorkflowRecord, selectors: dict[str, dict[str, str]],
                       agent_labels: list[dict[str, str]], result: ValidationResult) -> None:
    """Warn when a selector matches no agent in the fleet. Silent starvation is the most
    expensive failure mode in a label-matched system, so it is surfaced at save time."""
    for step_name, selector in selectors.items():
        if not selector:
            continue
        if not any(matches_selector(labels, selector) for labels in agent_labels):
            result.warnings.append(Issue(
                code="selector.no_match", step=step_name,
                message=(f"no agent currently matches {selector} for step {step_name!r}; "
                         f"this step cannot be scheduled"),
                details={"selector": selector}))
