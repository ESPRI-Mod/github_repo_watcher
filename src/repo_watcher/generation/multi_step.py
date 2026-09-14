"""Multi-step term expansion (e.g. institution_id -> institution + organisation + project link)."""

from __future__ import annotations

import json
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

from repo_watcher.config.schema import MultiStepConfig
from repo_watcher.domain import Term
from repo_watcher.generation.enrichment import parse_member_descriptions, ror_enrich_institution
from repo_watcher.generation.report import FieldChange, GenerationReport, TermFile, TermRef
from repo_watcher.generation.skeleton import build_project_link, build_universe_skeleton


def handle_multi_step_term(
    term: Term,
    term_id: str,
    cfg: MultiStepConfig,
    universe_repo: Path,
    project_repos: list[Path],
    report: GenerationReport,
    seen_members: set[tuple[str, str]],
    cv_description: str | None = None,
    enrich: bool = True,
) -> None:
    """Expand a term into member + group + project link artifacts.

    For example, institution_id "IUM-FDU" with separator "-" produces:
    - institution/ium.json + institution/fdu.json (members)
    - organisation/ium-fdu.json with members: ["ium", "fdu"] (group)
    - institution_id/ium-fdu.json project link -> organisation

    Set ``enrich=False`` to skip the ROR API lookups — read-only audits only
    need to know *which* terms are missing, not to fill them in.
    """
    separator = cfg.get("separator")
    member_descriptor = cfg["member_descriptor"]
    group_descriptor = cfg["group_descriptor"]

    # Parse per-member descriptions from composite CV description.
    # The description is authoritative for *how many* members there are:
    # "UQ [University of Queensland...]; DEC [Department of Energy...]" is two
    # institutions, while "National Institute of Meteorological Sciences, Korea
    # Meteorological Administration, Seogwipo-si, Republic of Korea" is one --
    # even though both ids contain a "-". Splitting the id would wrongly shred
    # NIMS-KMA, CNR-ISAC, SENAMHI-PER and friends into pieces that are not
    # institutions at all.
    member_descriptions: dict[str, str] = {}
    if cv_description:
        member_descriptions = parse_member_descriptions(term.name, cv_description, separator or "")

    if member_descriptions:
        members = list(member_descriptions)
    elif separator:
        # No CV description to go on — fall back to splitting the id.
        members = [m.lower() for m in term_id.split(separator)]
    else:
        members = [term_id]

    # Step 1: member_descriptor — one file per atomic member
    # Members that already exist as a group_descriptor (e.g. an organisation)
    # are consortia, not institutions — skip them entirely.
    group_dir = universe_repo / group_descriptor
    valid_members: list[str] = []
    member_dir = universe_repo / member_descriptor
    if member_dir.is_dir():
        for member_id in members:
            # A member that is itself a group (e.g. CLMcom is an
            # organisation) should not be registered as an institution.
            if group_dir.is_dir() and (group_dir / f"{member_id}.json").exists():
                logger.info(
                    "Skipping %s as %s member — it is a %s",
                    member_id, member_descriptor, group_descriptor,
                )
                continue
            key = (member_descriptor, member_id)
            if key in seen_members:
                valid_members.append(member_id)
                continue
            seen_members.add(key)
            member_file = member_dir / f"{member_id}.json"
            if member_file.exists():
                report.universe_existed.append(TermRef(member_descriptor, member_id))
                valid_members.append(member_id)
            else:
                skeleton = build_universe_skeleton(universe_repo, member_descriptor, member_id)
                # ROR enrichment for institution members
                if member_descriptor == "institution":
                    member_desc = member_descriptions.get(member_id)
                    # Recover the original casing of this member from the CV key,
                    # e.g. member "dec" of "UQ-DEC" -> "DEC", and the whole of
                    # "NIMS-KMA" when the id is a single entity.
                    drs_name = term.name if member_id == term_id else member_id.upper()
                    if separator:
                        for part in term.name.split(separator):
                            if part.lower() == member_id:
                                drs_name = part
                                break
                    # Seed what the CV already tells us. ROR overwrites these on a
                    # confident match, but a failed lookup must not leave the term
                    # blank when the acronym and description are known.
                    if "drs_name" in skeleton:
                        skeleton["drs_name"] = drs_name
                    if member_desc and "description" in skeleton:
                        skeleton["description"] = member_desc
                    if "acronyms" in skeleton and isinstance(skeleton["acronyms"], list):
                        skeleton["acronyms"] = [drs_name]
                    if enrich:
                        ror_enrich_institution(
                            skeleton, member_id, member_desc, drs_name, fallback_country_desc=cv_description
                        )
                report.universe_to_create.append(TermFile(member_descriptor, member_id, skeleton))
                valid_members.append(member_id)

    # Step 2: group_descriptor — one file for the full term
    if group_dir.is_dir():
        group_file = group_dir / f"{term_id}.json"
        if group_file.exists():
            existing = json.loads(group_file.read_text())
            existing_members = set(existing.get("members", []))
            new_members = [m for m in valid_members if m not in existing_members]
            if new_members:
                merged = sorted(existing_members | set(valid_members))
                report.universe_to_update.append(
                    FieldChange(group_descriptor, term_id, {"members": (list(existing_members), merged)})
                )
            else:
                report.universe_existed.append(TermRef(group_descriptor, term_id))
        else:
            skeleton = build_universe_skeleton(universe_repo, group_descriptor, term_id)
            skeleton["members"] = valid_members
            if cv_description and "description" in skeleton:
                skeleton["description"] = cv_description
            if "drs_name" in skeleton:
                skeleton["drs_name"] = term.name
            report.universe_to_create.append(TermFile(group_descriptor, term_id, skeleton))

    # Step 3: project link -> group_descriptor
    found_in_project = False
    has_collection_dir = False
    for repo in project_repos:
        collection_dir = repo / term.collection
        if not collection_dir.is_dir():
            continue
        has_collection_dir = True
        if (collection_dir / f"{term_id}.json").exists():
            report.project_existed.append(TermRef(term.collection, term_id))
            found_in_project = True
            break
    if not found_in_project and has_collection_dir:
        link = build_project_link(group_descriptor, term_id)
        report.project_to_create.append(TermFile(term.collection, term_id, link))
