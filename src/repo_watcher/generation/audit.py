"""Read-only audit of composite terms against the universe.

A composite id such as institution_id "UQ-DEC" decomposes into member terms
(institution/uq, institution/dec) plus a group term (organisation/uq-dec). The
term-set comparison in :mod:`repo_watcher.comparison` cannot see any of that:
it compares "UQ-DEC" against the registry's "uq-dec", they match, and the fact
that institution/dec.json does not exist goes unreported.

This module answers that question directly, by running the same decomposition
the generator uses and reporting what it would have to create.
"""

from __future__ import annotations

from pathlib import Path

from repo_watcher.config.schema import CheckConfig
from repo_watcher.domain import Term
from repo_watcher.extraction import extract_term_data
from repo_watcher.generation.multi_step import handle_multi_step_term
from repo_watcher.generation.report import GenerationReport
from repo_watcher.sources.cloner import clone_repo


def audit_multi_step_members(checks: list[CheckConfig], universe_repo: Path) -> GenerationReport:
    """Check every composite term against the universe, not just missing ones.

    Returns a report whose ``universe_to_create`` holds member/group terms that
    do not exist yet, and whose ``universe_to_update`` holds group terms whose
    ``members`` list is incomplete.
    """
    report = GenerationReport()
    seen_members: set[tuple[str, str]] = set()

    for chk in checks:
        if not chk.multi_step_terms or chk.source.get("type") != "git":
            continue

        repo_path = clone_repo(chk.source["owner"], chk.source["repo"], chk.source["branch"])
        cv_subdir = chk.source.get("cv_subdir")
        cv_dir = repo_path / cv_subdir if cv_subdir else repo_path
        cv_format = chk.source.get("cv_format")

        for collection, cfg in chk.multi_step_terms.items():
            data = extract_term_data(cv_dir, chk.project, collections=[collection], cv_format=cv_format)
            for term_name, entry in sorted(data.get(collection, {}).items()):
                description = entry.get("_value") if isinstance(entry, dict) else None
                handle_multi_step_term(
                    Term(name=term_name, collection=collection),
                    term_name.lower(),
                    cfg,
                    universe_repo,
                    [],
                    report,
                    seen_members,
                    cv_description=description,
                    enrich=False,
                )

    return report


def format_member_audit(report: GenerationReport) -> str:
    """Render the audit as a short report, or a one-line all-clear."""
    creates = report.universe_to_create
    updates = report.universe_to_update
    if not creates and not updates:
        return "Composite terms: all members registered."

    lines = ["Composite term members needing attention:"]
    for tf in creates:
        drs = tf.content.get("drs_name") or tf.term_id
        desc = tf.content.get("description") or ""
        suffix = f" — {desc}" if desc else ""
        lines.append(f"  missing {tf.descriptor}/{tf.term_id}.json  ({drs}){suffix}")
    for fc in updates:
        for field, (old, new) in fc.changes.items():
            added = [m for m in new if m not in old]
            lines.append(f"  {fc.descriptor}/{fc.term_id}.json  {field}: add {added}")
    lines.append("\nRun 'check generate-missing' with --write-universe to create them.")
    return "\n".join(lines)
