from __future__ import annotations

from app.core.validation import validate_workflow
from app.core.workflows import WorkflowRepository


def build(data: dict) -> object:
    repo = WorkflowRepository()
    return repo._decode({**data, "workflow_id": "w1", "org_id": "o1", "hub_id": "h1"})


BASE = {
    "name": "demo",
    "inputs": [{"key": "BRANCH", "default": "main"}],
    "targets": [{"name": "pool", "selector": {"os": "linux"}}],
}


def test_valid_workflow_passes():
    workflow = build({**BASE, "steps": [
        {"name": "build", "uses": "inline", "script_content": "echo hi", "target": "pool",
         "output_mapping": {"ARTIFACT": "ARTIFACT"}},
        {"name": "test", "uses": "inline", "script_content": "echo t", "target": "pool",
         "input_mapping": {"A": "{{ARTIFACT}}"}, "depends_on": ["build"]},
    ]})
    result = validate_workflow(workflow)
    assert result.valid, result.to_dict()


def test_missing_depends_on_is_an_error_not_a_warning():
    """The headline check: with parallel steps, implicit ordering no longer saves you."""
    workflow = build({**BASE, "steps": [
        {"name": "build", "uses": "inline", "script_content": "echo hi", "target": "pool",
         "output_mapping": {"ARTIFACT": "ARTIFACT"}},
        {"name": "test", "uses": "inline", "script_content": "echo t", "target": "pool",
         "input_mapping": {"A": "{{ARTIFACT}}"}},  # no depends_on
    ]})
    result = validate_workflow(workflow)
    assert not result.valid
    error = next(e for e in result.errors if e.code == "binding.missing_dependency")
    assert error.step == "test"
    assert error.details["produced_by"] == "build"
    # The machine-readable fix is what lets the UI offer one-click repair.
    assert error.fix == {"op": "add_depends_on", "step": "test", "value": "build"}


def test_transitive_dependency_satisfies_the_binding_rule():
    workflow = build({**BASE, "steps": [
        {"name": "a", "uses": "inline", "script_content": "x", "target": "pool",
         "output_mapping": {"K": "K"}},
        {"name": "b", "uses": "inline", "script_content": "x", "target": "pool",
         "depends_on": ["a"]},
        {"name": "c", "uses": "inline", "script_content": "x", "target": "pool",
         "input_mapping": {"V": "{{K}}"}, "depends_on": ["b"]},
    ]})
    assert validate_workflow(workflow).valid


def test_unknown_placeholder_is_reported():
    workflow = build({**BASE, "steps": [
        {"name": "a", "uses": "inline", "script_content": "x", "target": "pool",
         "input_mapping": {"V": "{{NOWHERE}}"}},
    ]})
    result = validate_workflow(workflow)
    assert any(e.code == "binding.unknown_key" for e in result.errors)


def test_literal_binding_is_not_treated_as_a_placeholder():
    workflow = build({**BASE, "steps": [
        {"name": "a", "uses": "inline", "script_content": "x", "target": "pool",
         "input_mapping": {"V": " {{NOT_A_REFERENCE}}"}},
    ]})
    assert validate_workflow(workflow).valid


def test_cycle_detected():
    workflow = build({**BASE, "steps": [
        {"name": "a", "uses": "inline", "script_content": "x", "depends_on": ["b"]},
        {"name": "b", "uses": "inline", "script_content": "x", "depends_on": ["a"]},
    ]})
    result = validate_workflow(workflow)
    assert any(e.code == "graph.cycle" for e in result.errors)


def test_selector_conflict_between_target_and_script():
    workflow = build({**BASE, "steps": [
        {"name": "a", "uses": "script:win.ps1", "target": "pool"},
    ]})
    result = validate_workflow(workflow,
                               resource_labels={"a": {"os": "windows"}})
    conflict = next(e for e in result.errors if e.code == "selector.conflict")
    assert conflict.details["key"] == "os"
    assert set(conflict.details["values"]) == {"linux", "windows"}


def test_for_each_builtins_only_allowed_inside_for_each():
    fanned = build({**BASE, "steps": [
        {"name": "a", "uses": "inline", "script_content": "x", "target": "pool",
         "for_each": " a,b", "input_mapping": {"V": "{{ITEM}}"}},
    ]})
    assert validate_workflow(fanned).valid

    plain = build({**BASE, "steps": [
        {"name": "a", "uses": "inline", "script_content": "x", "target": "pool",
         "input_mapping": {"V": "{{ITEM}}"}},
    ]})
    assert not validate_workflow(plain).valid


def test_unknown_target_is_an_error():
    workflow = build({**BASE, "steps": [
        {"name": "a", "uses": "inline", "script_content": "x", "target": "nope"},
    ]})
    result = validate_workflow(workflow)
    assert any(e.code == "target.unknown" for e in result.errors)


def test_no_matching_agent_is_a_warning_not_an_error():
    workflow = build({**BASE, "steps": [
        {"name": "a", "uses": "inline", "script_content": "x", "target": "pool"},
    ]})
    result = validate_workflow(workflow, agent_labels=[{"os": "windows"}])
    assert result.valid
    assert any(w.code == "selector.no_match" for w in result.warnings)
