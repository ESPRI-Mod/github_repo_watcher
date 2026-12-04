"""Tests for generation — skeleton building, reporting, and file writing."""

from __future__ import annotations

import json
from pathlib import Path

from repo_watcher.domain import Term
from repo_watcher.generation.context import detect_collection_mapping
from repo_watcher.generation.planner import generate_missing_terms
from repo_watcher.generation.report import (
    FieldChange,
    GenerationReport,
    TermFile,
    TermSkip,
)
from repo_watcher.generation.skeleton import build_project_link, build_universe_skeleton
from repo_watcher.generation.writer import write_report


def _make_universe(tmp_path: Path, descriptor: str, terms: dict[str, dict] | None = None) -> Path:
    """Create a minimal universe repo structure for testing."""
    desc_dir = tmp_path / "universe" / descriptor
    desc_dir.mkdir(parents=True)
    if terms:
        for term_id, content in terms.items():
            (desc_dir / f"{term_id}.json").write_text(json.dumps(content))
    return tmp_path / "universe"


def _make_project_repo(tmp_path: Path, collection: str, terms: list[str] | None = None) -> Path:
    """Create a minimal project repo structure for testing."""
    col_dir = tmp_path / "project" / collection
    col_dir.mkdir(parents=True)
    context = {"@context": {"@base": f"https://esgvoc.ipsl.fr/resource/universe/{collection}/"}}
    (col_dir / "000_context.jsonld").write_text(json.dumps(context))
    if terms:
        for tid in terms:
            content = {"@context": "000_context.jsonld", "id": tid, "type": collection}
            (col_dir / f"{tid}.json").write_text(json.dumps(content))
    return tmp_path / "project"


# ── build_project_link ────────────────────────────────────


def test_build_project_link_has_three_fields():
    link = build_project_link("source", "my_model")
    assert link == {"@context": "000_context.jsonld", "id": "my_model", "type": "source"}


# ── build_universe_skeleton ───────────────────────────────


def test_build_universe_skeleton_no_existing_terms(tmp_path):
    universe = _make_universe(tmp_path, "model")
    skeleton = build_universe_skeleton(universe, "model", "test_model")
    assert skeleton["id"] == "test_model"
    assert skeleton["type"] == "model"
    assert skeleton["@context"] == "000_context.jsonld"


def test_build_universe_skeleton_samples_existing_term(tmp_path):
    existing = {
        "@context": "000_context.jsonld",
        "id": "existing",
        "type": "model",
        "description": "A model",
        "drs_name": "existing",
        "labels": ["existing"],
    }
    universe = _make_universe(tmp_path, "model", {"existing": existing})
    skeleton = build_universe_skeleton(universe, "model", "new_model")
    assert skeleton["id"] == "new_model"
    assert skeleton["description"] == ""
    assert skeleton["drs_name"] == ""  # no default — must come from CV/EMD data
    assert skeleton["labels"] == []


# ── detect_collection_mapping ──────────────────────────────


def test_detect_collection_mapping(tmp_path):
    project_repo = _make_project_repo(tmp_path, "source")
    mapping = detect_collection_mapping(project_repo)
    assert mapping["source"] == "source"


def test_detect_collection_mapping_extracts_descriptor_from_base_url(tmp_path):
    col_dir = tmp_path / "repo" / "grid_label"
    col_dir.mkdir(parents=True)
    context = {"@context": {"@base": "https://esgvoc.ipsl.fr/resource/universe/horizontal_grid_cell/"}}
    (col_dir / "000_context.jsonld").write_text(json.dumps(context))
    mapping = detect_collection_mapping(tmp_path / "repo")
    assert mapping["grid_label"] == "horizontal_grid_cell"


# ── generate_missing_terms ─────────────────────────────────


def test_generate_creates_new_term(tmp_path):
    universe = _make_universe(tmp_path, "model")
    project_repo = _make_project_repo(tmp_path, "source")
    missing = {Term(name="new_model", collection="source")}
    report = generate_missing_terms(
        missing_terms=missing,
        universe_repo=universe,
        project_repos=[project_repo],
        project_name="cmip7",
        universe_type_overrides={"source": "model"},
    )
    assert len(report.universe_to_create) == 1
    assert report.universe_to_create[0].term_id == "new_model"
    assert len(report.project_to_create) == 1


def test_generate_skips_existing_term(tmp_path):
    existing = {"@context": "000_context.jsonld", "id": "old_model", "type": "model"}
    universe = _make_universe(tmp_path, "model", {"old_model": existing})
    project_repo = _make_project_repo(tmp_path, "source", ["old_model"])
    missing = {Term(name="old_model", collection="source")}
    report = generate_missing_terms(
        missing_terms=missing,
        universe_repo=universe,
        project_repos=[project_repo],
        project_name="cmip7",
        universe_type_overrides={"source": "model"},
    )
    assert len(report.universe_to_create) == 0
    assert len(report.universe_existed) == 1
    assert len(report.project_existed) == 1


def test_generate_skips_existing_term_with_different_filename_universe(tmp_path):
    """A universe term stored under a different filename should still be detected."""
    # Universe has "creation_date.json" but the term ID inside is "creationdate"
    existing = {"@context": "000_context.jsonld", "id": "creationdate", "type": "directory_date"}
    universe = _make_universe(tmp_path, "directory_date")
    (tmp_path / "universe" / "directory_date" / "creation_date.json").write_text(json.dumps(existing))
    project_repo = _make_project_repo(tmp_path, "version")
    missing = {Term(name="creationdate", collection="version")}
    report = generate_missing_terms(
        missing_terms=missing,
        universe_repo=universe,
        project_repos=[project_repo],
        project_name="cmip6plus",
        universe_type_overrides={"version": "directory_date"},
    )
    assert len(report.universe_to_create) == 0
    assert len(report.universe_existed) == 1


def test_generate_skips_existing_term_with_different_filename_project(tmp_path):
    """A project term stored under a different filename should still be detected."""
    existing_universe = {"@context": "000_context.jsonld", "id": "creationdate", "type": "directory_date"}
    universe = _make_universe(tmp_path, "directory_date", {"creationdate": existing_universe})
    project_repo = _make_project_repo(tmp_path, "version")
    # Project has "creation_date.json" but the term ID inside is "creationdate"
    project_term = {"@context": "000_context.jsonld", "id": "creationdate", "type": "directory_date"}
    (tmp_path / "project" / "version" / "creation_date.json").write_text(json.dumps(project_term))
    missing = {Term(name="creationdate", collection="version")}
    report = generate_missing_terms(
        missing_terms=missing,
        universe_repo=universe,
        project_repos=[project_repo],
        project_name="cmip6plus",
        universe_type_overrides={"version": "directory_date"},
    )
    assert len(report.project_to_create) == 0
    assert len(report.project_existed) == 1


def test_generate_prefills_drs_name_with_term_id_transforms(tmp_path):
    """When term_id_transforms changed the term name, CV data lookup should still find the original key."""
    existing_sample = {
        "@context": "000_context.jsonld",
        "id": "existing",
        "type": "nominal_resolution",
        "drs_name": "existing",
        "description": "sample",
    }
    universe = _make_universe(tmp_path, "nominal_resolution", {"existing": existing_sample})
    project_repo = _make_project_repo(tmp_path, "nominal_resolution")
    # Term name is "100-km" (after transform), but CV data key is "100 km" (original)
    missing = {Term(name="100-km", collection="nominal_resolution")}
    report = generate_missing_terms(
        missing_terms=missing,
        universe_repo=universe,
        project_repos=[project_repo],
        project_name="cmip6",
        universe_type_overrides={"nominal_resolution": "nominal_resolution"},
        source_term_data={"nominal_resolution": {"100 km": {"_value": "desc", "_key": "100 km"}}},
        term_id_transforms={"nominal_resolution": [{"pattern": " ", "replace": "-"}]},
    )
    assert len(report.universe_to_create) == 1
    assert report.universe_to_create[0].content["drs_name"] == "100 km"


def test_generate_detects_updates(tmp_path):
    existing = {"@context": "000_context.jsonld", "id": "gn", "type": "model", "description": "old"}
    universe = _make_universe(tmp_path, "model", {"gn": existing})
    project_repo = _make_project_repo(tmp_path, "source", ["gn"])
    missing = {Term(name="gn", collection="source", field="description", value="new")}
    update_terms = {("source", "gn"): {"description": ("old", "new")}}
    report = generate_missing_terms(
        missing_terms=missing,
        universe_repo=universe,
        project_repos=[project_repo],
        project_name="cmip7",
        universe_type_overrides={"source": "model"},
        update_terms=update_terms,
    )
    assert len(report.universe_to_update) == 1
    assert report.universe_to_update[0].changes["description"] == ("old", "new")
    assert len(report.universe_existed) == 0


# ── write_report ───────────────────────────────────────────


def test_write_report_creates_files(tmp_path):
    universe = _make_universe(tmp_path, "model")
    content = {"@context": "000_context.jsonld", "id": "new", "type": "model"}
    report = GenerationReport(
        universe_to_create=[TermFile("model", "new", content)],
    )
    write_report(report, universe_repo=universe)
    written = json.loads((universe / "model" / "new.json").read_text())
    assert written["id"] == "new"


def test_write_report_updates_preserve_other_fields(tmp_path):
    existing = {"@context": "000_context.jsonld", "id": "gn", "type": "model", "description": "old", "extra": "keep"}
    universe = _make_universe(tmp_path, "model", {"gn": existing})
    report = GenerationReport(
        universe_to_update=[FieldChange("model", "gn", {"description": ("old", "new")})],
    )
    write_report(report, universe_repo=universe)
    updated = json.loads((universe / "model" / "gn.json").read_text())
    assert updated["description"] == "new"
    assert updated["extra"] == "keep"


def test_write_report_update_keeps_file_indent(tmp_path):
    universe = _make_universe(tmp_path, "model")
    path = universe / "model" / "gn.json"
    path.write_text(json.dumps({"id": "gn", "description": "old"}, indent=2) + "\n")
    report = GenerationReport(
        universe_to_update=[FieldChange("model", "gn", {"description": ("old", "new")})],
    )
    write_report(report, universe_repo=universe)
    assert path.read_text() == json.dumps({"id": "gn", "description": "new"}, indent=2) + "\n"


def test_write_report_new_file_follows_folder_indent(tmp_path):
    universe = _make_universe(tmp_path, "model")
    (universe / "model" / "a.json").write_text(json.dumps({"id": "a"}, indent=4) + "\n")
    report = GenerationReport(universe_to_create=[TermFile("model", "new", {"id": "new"})])
    write_report(report, universe_repo=universe)
    assert (universe / "model" / "new.json").read_text() == json.dumps({"id": "new"}, indent=4) + "\n"


def test_write_report_new_file_in_empty_folder_uses_default_indent(tmp_path):
    universe = _make_universe(tmp_path, "model")
    report = GenerationReport(universe_to_create=[TermFile("model", "new", {"id": "new"})])
    write_report(report, universe_repo=universe)
    assert (universe / "model" / "new.json").read_text() == json.dumps({"id": "new"}, indent=2) + "\n"


# ── format_report ──────────────────────────────────────────


def test_format_report_no_work():
    report = GenerationReport()
    assert "up to date" in report.format_report()


def test_format_report_shows_creates():
    report = GenerationReport(
        universe_to_create=[TermFile("model", "new", {"id": "new"})],
    )
    text = report.format_report()
    assert "Universe terms to create (1)" in text
    assert "model/new.json" in text


def test_format_report_shows_updates():
    report = GenerationReport(
        universe_to_update=[FieldChange("model", "gn", {"description": ("old", "new")})],
    )
    text = report.format_report()
    assert "Universe terms to update (1)" in text
    assert "'old' -> 'new'" in text


def test_format_report_shows_skipped():
    report = GenerationReport(
        universe_to_create=[TermFile("model", "new", {"id": "new"})],
        skipped=[TermSkip("unknown_col", "term1", "no mapping")],
    )
    text = report.format_report()
    assert "Skipped (1)" in text
    assert "unknown_col/term1: no mapping" in text


def _multi_step_report(tmp_path, term_name, cv_description, *, existing_institutions=()):
    """Run handle_multi_step_term against a minimal universe and return the report."""
    import repo_watcher.generation.multi_step as multi_step

    universe = tmp_path / "universe"
    (universe / "institution").mkdir(parents=True)
    (universe / "organisation").mkdir(parents=True)
    # Sample terms so build_universe_skeleton can discover fields.
    (universe / "institution" / "sample.json").write_text(
        json.dumps({"id": "sample", "type": "institution", "drs_name": "", "description": ""}),
    )
    (universe / "organisation" / "sample.json").write_text(
        json.dumps({"id": "sample", "type": "organisation", "drs_name": "", "members": [], "description": ""}),
    )
    for inst in existing_institutions:
        (universe / "institution" / f"{inst}.json").write_text(
            json.dumps({"id": inst, "type": "institution", "drs_name": inst.upper(), "description": ""}),
        )

    original = multi_step.ror_enrich_institution
    multi_step.ror_enrich_institution = lambda *a, **k: None
    try:
        report = GenerationReport()
        multi_step.handle_multi_step_term(
            Term(name=term_name, collection="institution_id"),
            term_name.lower(),
            {"separator": "-", "member_descriptor": "institution", "group_descriptor": "organisation"},
            universe,
            [],
            report,
            set(),
            cv_description=cv_description,
        )
    finally:
        multi_step.ror_enrich_institution = original
    return report


def _members_of(report, term_id):
    for tf in report.universe_to_create:
        if tf.descriptor == "organisation" and tf.term_id == term_id:
            return tf.content["members"]
    return None


def test_multi_step_splits_when_description_lists_members(tmp_path):
    """"UQ [...]; DEC [...]" is two institutions, so both are registered."""
    report = _multi_step_report(
        tmp_path,
        "UQ-DEC",
        "UQ [University of Queensland, Brisbane, Australia]; "
        "DEC [Department of Energy and Climate, Brisbane, Australia]",
    )
    created = {tf.term_id for tf in report.universe_to_create if tf.descriptor == "institution"}
    assert created == {"uq", "dec"}
    assert sorted(_members_of(report, "uq-dec")) == ["dec", "uq"]


def test_multi_step_keeps_single_entity_whose_id_contains_the_separator(tmp_path):
    """A plain comma-separated description means one institution, hyphen notwithstanding."""
    report = _multi_step_report(
        tmp_path,
        "NIMS-KMA",
        "National Institute of Meteorological Sciences, Korea Meteorological Administration, "
        "Seogwipo-si, Republic of Korea",
    )
    created = {tf.term_id for tf in report.universe_to_create if tf.descriptor == "institution"}
    assert created == {"nims-kma"}
    assert "nims" not in created
    assert "kma" not in created
    assert _members_of(report, "nims-kma") == ["nims-kma"]


def test_multi_step_falls_back_to_id_split_without_description(tmp_path):
    """With no CV description to go on, splitting the id is still the best guess."""
    report = _multi_step_report(tmp_path, "IUM-FDU", None)
    created = {tf.term_id for tf in report.universe_to_create if tf.descriptor == "institution"}
    assert created == {"ium", "fdu"}


def test_format_member_audit_all_clear():
    from repo_watcher.generation.audit import format_member_audit

    assert format_member_audit(GenerationReport()) == "Composite terms: all members registered."


def test_format_member_audit_reports_missing_member_and_group_update():
    from repo_watcher.generation.audit import format_member_audit

    report = GenerationReport()
    report.universe_to_create.append(
        TermFile("institution", "dec", {"drs_name": "DEC", "description": "Department of Energy and Climate"}),
    )
    report.universe_to_update.append(
        FieldChange("organisation", "uq-dec", {"members": (["uq", "uq-dec"], ["dec", "uq", "uq-dec"])}),
    )
    text = format_member_audit(report)
    assert "missing institution/dec.json  (DEC) — Department of Energy and Climate" in text
    assert "organisation/uq-dec.json  members: add ['dec']" in text


# ── universe ASCII/LaTeX encoding ──────────────────────────


def test_universe_strings_are_ascii_latex_encoded_and_noop_updates_dropped():
    from repo_watcher.generation.pipeline import _encode_universe_strings

    report = GenerationReport(
        universe_to_create=[TermFile("model", "new", {"id": "new", "description": "1/4° grid – CO₂, Météo"})],
        universe_to_update=[
            # Only differs from the universe by the en dash: a no-op once encoded
            FieldChange("model", "same", {"description": ("climate-carbon", "climate–carbon")}),
            FieldChange("model", "real", {"description": ("old text", "new – text")}),
        ],
    )
    _encode_universe_strings(report)

    assert report.universe_to_create[0].content["description"] == (
        "1/4{\\textdegree} grid - CO\\ensuremath{_2}, M\\'et\\'eo"
    )
    assert [(fc.term_id, fc.changes) for fc in report.universe_to_update] == [
        ("real", {"description": ("old text", "new - text")}),
    ]


def test_merge_unions_generation_skip_collections():
    from repo_watcher.config.loader import merge_check_configs
    from repo_watcher.config.schema import CheckConfig

    def check(name: str, skip: list[str] | None) -> CheckConfig:
        return CheckConfig(name=name, source={}, reference={}, project="p", generation_skip_collections=skip)

    merged = merge_check_configs([check("a", ["source"]), check("b", None), check("c", ["grid_label"])])
    assert merged.generation_skip_collections == {"source", "grid_label"}


def test_skeleton_samples_the_richest_linked_term(tmp_path):
    universe = _make_universe(tmp_path, "source", {
        "a-model": {"id": "a-model", "type": "source", "model_component": {}, "release_year": "2020"},
        "ds-sparse": {"id": "ds-sparse", "type": "source", "label": "ds-sparse"},
        "ds-rich": {"id": "ds-rich", "type": "source", "authors": [{"name": "x"}], "contact": "c", "mip_era": "CMIP7"},
    })
    # Without linked ids: first file of the descriptor (a climate model)
    assert "model_component" in build_universe_skeleton(universe, "source", "new")
    # With the project's linked ids: the richest of them, so the dataset shape
    skeleton = build_universe_skeleton(universe, "source", "new", ["ds-sparse", "ds-rich", "not-there"])
    assert skeleton == {
        "@context": "000_context.jsonld", "id": "new", "type": "source", "authors": [], "contact": "", "mip_era": "",
    }


def test_prefill_lowercases_ids_but_not_free_text_named_like_a_collection(tmp_path):
    from repo_watcher.generation.prefill import prefill_from_cv_data

    universe = _make_universe(tmp_path, "source")
    skeleton = {"id": "ds", "contact": "", "mip_era": ""}
    prefill_from_cv_data(
        skeleton=skeleton, term_name="DS", collection="source_id", descriptor="source",
        universe_repo=universe, project_name="p", field_refs={},
        # input4MIPs has "contact" and "mip_era" collections, so both names look like references
        collection_mapping={"contact": "contact", "mip_era": "mip_era"},
        cv_data={"contact": "Jane Doe (jane@example.org)", "mip_era": "CMIP7"},
        cv_original_key="DS", source_prefill=None, planned_ids=set(),
    )
    assert skeleton["contact"] == "Jane Doe (jane@example.org)"
    assert skeleton["mip_era"] == "cmip7"
