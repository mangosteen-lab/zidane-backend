"""`@zidane:` marker parsing.

Markers are printed by scripts on stdout and harvested by the **agent**, which sends them
structured in COMMAND_DONE. The backend keeps this parser too, because (a) it validates
what an agent reports and (b) an older agent that does not parse markers still works —
the backend can fall back to scanning the log.

Contract: the marker must be the whole line, and a value may not contain a newline.
The line is still written to the log verbatim, so the run stays auditable.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

MARKER_PREFIX = "@zidane:"

_SET = re.compile(r"^\s*@zidane:set\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$")
_NOTIFY = re.compile(r"^\s*@zidane:notify\s+(.*)$")
_PROGRESS = re.compile(r"^\s*@zidane:progress\s+(\d{1,3})\s*(.*)$")
_ARTIFACT = re.compile(r"^\s*@zidane:artifact\s+(\S+)\s*(.*)$")


@dataclass
class MarkerResult:
    outputs: dict[str, str] = field(default_factory=dict)
    notify: list[str] = field(default_factory=list)
    progress: int | None = None
    progress_text: str = ""
    artifacts: list[dict[str, str]] = field(default_factory=list)

    def merge(self, other: "MarkerResult") -> "MarkerResult":
        self.outputs.update(other.outputs)
        self.notify.extend(other.notify)
        if other.progress is not None:
            self.progress = other.progress
            self.progress_text = other.progress_text
        self.artifacts.extend(other.artifacts)
        return self


def parse_line(line: str) -> MarkerResult | None:
    """Parse one line, or None if it carries no marker."""
    if MARKER_PREFIX not in line:
        return None

    match = _SET.match(line)
    if match:
        return MarkerResult(outputs={match.group(1): match.group(2).strip()})

    match = _NOTIFY.match(line)
    if match:
        return MarkerResult(notify=[match.group(1).strip()])

    match = _PROGRESS.match(line)
    if match:
        return MarkerResult(progress=min(100, int(match.group(1))),
                            progress_text=match.group(2).strip())

    match = _ARTIFACT.match(line)
    if match:
        path = match.group(1)
        return MarkerResult(artifacts=[{"path": path,
                                        "name": match.group(2).strip() or path.rsplit("/", 1)[-1]}])
    return None


def parse_text(text: str) -> MarkerResult:
    result = MarkerResult()
    for line in (text or "").splitlines():
        parsed = parse_line(line)
        if parsed is not None:
            result.merge(parsed)
    return result
