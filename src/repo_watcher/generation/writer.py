"""Write generated JSON files to disk."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from repo_watcher.generation.report import GenerationReport

DEFAULT_INDENT = 2

_INDENTED_LINE = re.compile(r"^( +)\S", re.MULTILINE)


def _detect_indent(text: str) -> int | None:
    """Return the indent width of a pretty-printed JSON text, or None if it has no indented line."""
    match = _INDENTED_LINE.search(text)
    return len(match.group(1)) if match else None


def _indent_for_new_file(path: Path) -> int:
    """Use the indent of an existing JSON file next to *path*, so new files match their folder."""
    for sibling in sorted(path.parent.glob("*.json")):
        indent = _detect_indent(sibling.read_text())
        if indent is not None:
            return indent
    return DEFAULT_INDENT


def _dump(path: Path, content: Any, indent: int) -> None:
    path.write_text(json.dumps(content, indent=indent, ensure_ascii=False) + "\n")


def _create(path: Path, content: dict) -> None:
    _dump(path, content, _indent_for_new_file(path))


def _load_existing(path: Path) -> tuple[Any, int]:
    """Load an existing JSON file and the indent to write it back with (its own)."""
    text = path.read_text()
    return json.loads(text), _detect_indent(text) or DEFAULT_INDENT


def write_report(report: GenerationReport, universe_repo: Path | None = None, project_repo: Path | None = None) -> None:
    """Write the JSON files planned in a GenerationReport to disk.

    Updated files keep their own indent; new files take the indent of their folder,
    so the watcher never reformats files it does not otherwise change.
    """
    if universe_repo is not None:
        for tf in report.universe_to_create:
            _create(universe_repo / tf.descriptor / f"{tf.term_id}.json", tf.content)
        for fc in report.universe_to_update:
            path = universe_repo / fc.descriptor / f"{fc.term_id}.json"
            existing, indent = _load_existing(path)
            existing.update({f: new for f, (_old, new) in fc.changes.items()})
            _dump(path, existing, indent)
    if project_repo is not None:
        for tf in report.project_to_create:
            _create(project_repo / tf.descriptor / f"{tf.term_id}.json", tf.content)
        # Project updates are merged into the existing files.
        for fc in report.project_to_update:
            path = project_repo / fc.descriptor / f"{fc.term_id}.json"
            existing, indent = _load_existing(path)
            for f, (_old, new) in fc.changes.items():
                if new is None:
                    existing.pop(f, None)
                else:
                    existing[f] = new
            _dump(path, existing, indent)
        for cc in report.project_context_to_update:
            path = project_repo / cc.collection / "000_context.jsonld"
            existing, indent = _load_existing(path)
            existing["@context"].update(cc.terms)
            _dump(path, existing, indent)
