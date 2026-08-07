from __future__ import annotations

from app.core.markers import parse_text
from app.core.substitution import (
    condition_met,
    expand_list,
    find_placeholders,
    mask_secrets,
    render,
    resolve_binding,
    resolve_inputs,
)


def test_render_substitutes_known_keys_and_blanks_unknown():
    assert render("branch={{BRANCH}}", {"BRANCH": "main"}) == "branch=main"
    # An unknown key renders empty rather than raising: optional inputs rely on it.
    assert render("x={{NOPE}}", {}) == "x="


def test_render_leaves_shell_variables_alone():
    """`${...}` belongs to the agent's shell; the backend must not touch it."""
    text = "echo ${HOME} and {{BRANCH}}"
    assert render(text, {"BRANCH": "main"}) == "echo ${HOME} and main"


def test_find_placeholders():
    assert find_placeholders("{{A}} {{ B }} ${C}") == {"A", "B"}


def test_resolve_binding_space_prefix_is_literal():
    context = {"BRANCH": "main"}
    assert resolve_binding("{{BRANCH}}", context) == "main"
    assert resolve_binding(" {{BRANCH}}", context) == "{{BRANCH}}"
    assert resolve_binding(" literal value", context) == "literal value"


def test_resolve_inputs():
    result = resolve_inputs({"A": "{{X}}", "B": " raw"}, {"X": "1"})
    assert result == {"A": "1", "B": "raw"}


def test_condition_met_truthiness():
    assert condition_met("", {}) is True
    assert condition_met("{{FLAG}}", {"FLAG": "yes"}) is True
    assert condition_met("{{FLAG}}", {"FLAG": "0"}) is False
    assert condition_met("{{FLAG}}", {"FLAG": ""}) is False
    assert condition_met("{{FLAG}}", {"FLAG": "false"}) is False


def test_condition_met_comparison():
    context = {"STATUS": "COMPLETED"}
    assert condition_met("{{STATUS}} == COMPLETED", context) is True
    assert condition_met("{{STATUS}} != COMPLETED", context) is False
    assert condition_met("{{STATUS}} == failed", context) is False


def test_expand_list_accepts_the_shapes_a_script_can_emit():
    assert expand_list(["a", "b"]) == ["a", "b"]
    assert expand_list("a,b, c") == ["a", "b", "c"]
    assert expand_list("a\nb\n") == ["a", "b"]
    assert expand_list('["a", "b"]') == ["a", "b"]
    assert expand_list("") == []
    assert expand_list(None) == []


def test_mask_secrets_prefers_longest_match():
    assert mask_secrets("token=abcd1234", ["abcd1234"]) == "token=***"
    # Too-short values are not masked: redacting "a" would destroy the log.
    assert mask_secrets("value=ab", ["ab"]) == "value=ab"


def test_markers_are_parsed_from_stdout():
    result = parse_text(
        "building\n"
        "@zidane:set ARTIFACT_URL=https://example.com/a.tar\n"
        "@zidane:notify build finished\n"
        "@zidane:progress 60 packaging\n"
        "@zidane:artifact /tmp/report.html report\n"
        "done\n")
    assert result.outputs == {"ARTIFACT_URL": "https://example.com/a.tar"}
    assert result.notify == ["build finished"]
    assert result.progress == 60
    assert result.artifacts == [{"path": "/tmp/report.html", "name": "report"}]


def test_marker_must_be_the_whole_line():
    # A mention inside prose is not a marker, or any log echoing docs would set state.
    assert parse_text("see @zidane:set FOO=bar for details").outputs == {}
