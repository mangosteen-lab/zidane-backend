"""`{{KEY}}` rendering, input binding, conditions and for_each expansion.

Two syntaxes exist and must not be confused (docs/design/03 §8):

* `{{KEY}}` is resolved **here**, by the backend, against execution inputs + state + built-ins.
* `${KEY}` is left alone and resolved **on the agent**, by the process environment.

Keeping `${...}` untouched is why a migrated shell script keeps working unchanged.
"""
from __future__ import annotations

import re
from typing import Any

_PLACEHOLDER = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_.-]*)\s*\}\}")
_COMPARISON = re.compile(r"^(?P<left>.*?)\s*(?P<op>==|!=)\s*(?P<right>.*)$")

FALSY = {"", "0", "false", "no", "off", "none", "null"}


def find_placeholders(text: str) -> set[str]:
    """Every `{{KEY}}` referenced in a string — used by the validator to trace bindings."""
    return set(_PLACEHOLDER.findall(text or ""))


def render(text: str, context: dict[str, Any], *, strict: bool = False) -> str:
    """Substitute `{{KEY}}` from `context`.

    An unknown key renders empty (modric's behaviour, which many scripts rely on for
    optional inputs). `strict=True` raises instead, which is what validation uses.
    """
    if not text:
        return ""

    missing: list[str] = []

    def replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in context:
            missing.append(key)
            return ""
        value = context[key]
        return "" if value is None else str(value)

    result = _PLACEHOLDER.sub(replace, text)
    if strict and missing:
        raise KeyError(f"unresolved placeholders: {sorted(set(missing))}")
    return result


def resolve_binding(source: str, context: dict[str, Any]) -> str:
    """Resolve one `input_mapping` value.

    A leading space marks a literal (`" main"` -> `"main"`); anything else is rendered as
    a template. The space prefix is modric's convention and is kept so job definitions
    port across without rewriting every mapping.
    """
    if source is None:
        return ""
    if source.startswith(" "):
        return source[1:]
    return render(source, context)


def resolve_inputs(input_mapping: dict[str, str],
                   context: dict[str, Any]) -> dict[str, str]:
    return {name: resolve_binding(source, context)
            for name, source in (input_mapping or {}).items()}


def is_truthy(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() not in FALSY


def condition_met(condition: str, context: dict[str, Any]) -> bool:
    """Evaluate a step's `when`.

    Empty condition -> True. Otherwise either a `==`/`!=` comparison, or a plain
    truthiness test, both applied *after* substitution.
    """
    if not condition or not condition.strip():
        return True
    rendered = render(condition, context)
    match = _COMPARISON.match(rendered)
    if match:
        left = match.group("left").strip()
        right = match.group("right").strip()
        equal = left.casefold() == right.casefold()
        return equal if match.group("op") == "==" else not equal
    return is_truthy(rendered)


def expand_list(value: Any) -> list[str]:
    """Coerce a `for_each` source into a list of items.

    Accepts a real list, a JSON-ish bracketed string, or a newline/comma-separated
    string — because a value arriving via `@zidane:set` is always a string, and asking
    script authors to emit JSON for the common case would be hostile.
    """
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(item) for item in value if str(item).strip()]
    text = str(value).strip()
    if not text:
        return []
    if text.startswith("[") and text.endswith("]"):
        import json

        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return [str(item) for item in parsed if str(item).strip()]
        except ValueError:
            text = text[1:-1]
    separator = "\n" if "\n" in text else ","
    return [part.strip() for part in text.split(separator) if part.strip()]


def mask_secrets(text: str, secrets: list[str]) -> str:
    """Backstop redaction on the backend side. The agent redacts first; this catches an
    out-of-date agent that does not yet know how."""
    if not text or not secrets:
        return text
    for secret in sorted((s for s in secrets if s and len(s) >= 4), key=len, reverse=True):
        text = text.replace(secret, "***")
    return text
