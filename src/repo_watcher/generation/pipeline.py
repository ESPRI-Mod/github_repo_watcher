"""High-level generation pipeline: fetch, compare, merge configs, generate."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import esgvoc.api as ev

from repo_watcher.comparison import (
    _apply_exclusions,
    apply_term_id_transforms,
    compare_terms,
    identify_field_updates,
)
from repo_watcher.config.schema import MergedConfig
from repo_watcher.config.loader import merge_check_configs
from repo_watcher.domain import Term
from repo_watcher.extraction import extract_term_data
from repo_watcher.generation.ascii_latex import to_ascii_latex_recursive
from repo_watcher.generation.context import detect_collection_mapping
from repo_watcher.generation.cordex_cmip6 import apply_cordex_cmip6_profile
from repo_watcher.generation.planner import generate_missing_terms
from repo_watcher.generation.report import FieldChange, GenerationReport, TermFile
from repo_watcher.sources import build_source

# metadata_profile name -> function adding the profile's changes to a GenerationReport
METADATA_PROFILES = {
    "cordex_cmip6": apply_cordex_cmip6_profile,
}


def collect_and_generate(
    checks: list,
    universe_repo: Path,
    project_name: str,
    collections_filter: list[str] | None = None,
    on_progress: Any | None = None,
) -> GenerationReport:
    """Run all checks for a project, collect diffs, and generate missing term skeletons.

    This is the main orchestration function that ties together fetching, comparison,
    config merging, and generation.

    Parameters
    ----------
    checks : list[CheckConfig]
        All checks matching the target project.
    universe_repo : Path
        Path to the local WCRP-universe repo.
    project_name : str
        Project id (e.g. "cmip7").
    collections_filter : list[str] | None
        Only generate for these collections.
    on_progress : callable | None
        Optional callback for progress messages: on_progress(msg: str).
    """
    def _log(msg: str) -> None:
        if on_progress:
            on_progress(msg)

    merged = merge_check_configs(checks)

    # Collect diffs across all checks
    all_missing: set[Term] = set()
    all_ref_not_source: set[Term] = set()
    all_source_field_values: dict[tuple[str, str], dict[str, str]] = {}
    source_repo_paths: list[Path] = []
    source_check_repos: list[tuple] = []

    for chk in checks:
        source = build_source(chk.source)
        ref = build_source(chk.reference)

        _log(f"[{chk.name}] Fetching {source.label()}...")
        source_terms = source.get_terms(
            project=chk.project,
            only_collections=chk.only_collections,
            skip_collections=chk.skip_collections,
            field_mappings=chk.field_mappings,
        )

        if chk.field_mappings:
            for t in source_terms:
                if t.field and t.value is not None:
                    all_source_field_values.setdefault((t.collection, t.name), {})[t.field] = t.value

        if chk.term_id_transforms:
            source_terms = apply_term_id_transforms(source_terms, chk.term_id_transforms)

        repo_path = source.repo_path()
        if repo_path is not None:
            source_repo_paths.append(repo_path)
            source_check_repos.append((chk, repo_path))

        _log(f"[{chk.name}] Fetching {ref.label()}...")
        ref_terms = ref.get_terms(
            project=chk.project,
            only_collections=chk.only_collections,
            skip_collections=chk.skip_collections,
            field_mappings=chk.field_mappings,
        )

        result = compare_terms(
            source_terms=source_terms,
            reference_terms=ref_terms,
            source_label=source.label(),
            reference_label=ref.label(),
            collection_mappings=chk.collection_mappings,
            exclude_terms=chk.exclude_terms,
        )
        all_missing |= result.in_source_not_reference
        all_ref_not_source |= result.in_reference_not_source

    # Build collection -> universe_type mapping
    type_mapping: dict[str, str] = {}
    _log(f"Detecting collection types from esgvoc/{project_name}...")
    for col in ev.get_all_collections_in_project(project_name):
        terms_list = list(ev.get_all_terms_in_collection(project_name, col))
        if terms_list:
            type_mapping[col] = terms_list[0].type

    for repo_path in source_repo_paths:
        context_mapping = detect_collection_mapping(repo_path)
        if context_mapping:
            type_mapping.update(context_mapping)
    type_mapping.update(merged.universe_type_mappings)

    # Find project repos for link checks
    project_repo_paths: list[Path] = [p for p in source_repo_paths if detect_collection_mapping(p)]
    if not project_repo_paths:
        project_repo_paths = list(source_repo_paths)

    if not project_repo_paths:
        msg = "No source repo path available for generation."
        raise ValueError(msg)

    # Extract source term data for prefill and multi-step decomposition
    source_term_data: dict[str, dict[str, dict]] = {}
    extract_collections: set[str] = {t.collection for t in all_missing}
    extract_collections.update(merged.source_prefill.keys())
    extract_collections.update(merged.multi_step_terms.keys())
    if extract_collections:
        for chk, repo_path in source_check_repos:
            if chk.source.get("type") != "git":
                continue
            cv_subdir = chk.source.get("cv_subdir")
            cv_dir = repo_path / cv_subdir if cv_subdir else repo_path
            cv_format = chk.source.get("cv_format")
            data = extract_term_data(cv_dir, chk.project, collections=list(extract_collections), cv_format=cv_format)
            for col, terms in data.items():
                source_term_data.setdefault(col, {}).update(terms)

    # A composite id such as institution_id "UQ-DEC" decomposes into member
    # terms that the diff can never see: the composite itself is registered, so
    # it never shows up as missing, yet its member "dec" may still be absent
    # from the universe. Sweep multi-step collections in full instead of only
    # where the diff fired. Only terms carrying community CV data are swept —
    # the CV description is what says how many members an id really has.
    for collection in merged.multi_step_terms:
        for term_name in source_term_data.get(collection, {}):
            all_missing.add(Term(name=term_name, collection=collection))

    if merged.excludes:
        all_missing = _apply_exclusions(all_missing, merged.excludes)

    if merged.generation_skip_collections:
        all_missing = {t for t in all_missing if t.collection not in merged.generation_skip_collections}

    if collections_filter:
        all_missing = {t for t in all_missing if t.collection in collections_filter}

    update_terms = identify_field_updates(all_missing, all_ref_not_source) or None

    if not all_missing and not update_terms and not merged.metadata_profile:
        return GenerationReport()

    report = generate_missing_terms(
        missing_terms=all_missing,
        universe_repo=universe_repo,
        project_repos=project_repo_paths,
        project_name=project_name,
        universe_type_overrides=type_mapping or None,
        generation_defaults=merged.generation_defaults or None,
        term_overrides=merged.term_overrides or None,
        multi_step_terms=merged.multi_step_terms or None,
        source_prefill=merged.source_prefill or None,
        source_term_data=source_term_data or None,
        extra_field_values=all_source_field_values or None,
        update_terms=update_terms,
        term_id_transforms=merged.term_id_transforms or None,
    )
    _encode_universe_strings(report)
    if report.universe_to_create or report.universe_to_update:
        report.changed_by["universe"].add("generic")
    if report.project_to_create:
        report.changed_by["project"].add("generic")

    if merged.metadata_profile:
        profile = METADATA_PROFILES.get(merged.metadata_profile)
        if profile is None:
            msg = f"Unknown metadata profile: {merged.metadata_profile!r} (available: {', '.join(METADATA_PROFILES)})"
            raise ValueError(msg)
        profile(source_check_repos, universe_repo, report)
        _encode_universe_strings(report)
        if not (report.universe_to_create or report.universe_to_update):
            report.changed_by["universe"].clear()
    return report


def _encode_universe_strings(report: GenerationReport) -> None:
    """Convert every string planned for the universe to ASCII with LaTeX-encoded characters.

    The universe CI rejects any string that ``to_ascii_latex`` would change, and the
    registry already holds converted values. Source CVs carry the raw text
    ("climate–carbon"), so an update that only differs by that conversion is a
    no-op: applying it would undo the universe's conversion. Those are dropped.
    """
    report.universe_to_create[:] = [
        TermFile(tf.descriptor, tf.term_id, to_ascii_latex_recursive(tf.content)) for tf in report.universe_to_create
    ]
    updates = []
    for fc in report.universe_to_update:
        changes = {}
        for field, (old, new) in fc.changes.items():
            encoded = to_ascii_latex_recursive(new)
            if encoded != old:
                changes[field] = (old, encoded)
        if changes:
            updates.append(FieldChange(fc.descriptor, fc.term_id, changes))
    report.universe_to_update[:] = updates
