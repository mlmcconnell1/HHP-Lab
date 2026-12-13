"""HUD PIT/HIC endpoint and adjacent-pair ledgers for augmented MSA areas.

The builders keep CoC source operations visible. They do not apportion counts
by the fraction of a CoC inside its Census MSA anchor.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path

import pandas as pd

from hhplab.geographies.msa.augmented import AUGMENTED_ROSTER_VERSION
from hhplab.sources.hud.pit.observation import observed_pit_mask

COUNT_YEARS = tuple(range(2010, 2026))
MASKED_YEARS = frozenset({2021})
PIT_2024_SOURCE = "data/curated/pit/pit_vintage__P2024.parquet"
PIT_2025_SOURCE = "data/curated/pit/pit_vintage__P2025.parquet"
HIC_SOURCE_PATTERN = "data/curated/hic/hic__H{year}.parquet"
MERGER_PREDECESSORS_SOURCE = "recipes/site-inputs/augmented-msa/coc-merger-predecessors.csv"
DEFAULT_ARCHIVE_COMPARISONS = (
    Path.home()
    / "HHP-Output/historical-site-selection/full-period-boundary-curation-20261027"
    / "corrected/annual-comparisons.csv"
)
# Entries are (frozen_member_coc_id, year, predecessor_coc_id): reason.
HIC_PREDECESSOR_OMISSION_ALLOWLIST: dict[tuple[str, int, str], str] = {}
# Hold reasons that concern only the unsheltered component. A pair held for nothing
# else can still compare sheltered counts, after the boundary and scope screens.
UNSHELTERED_ONLY_HOLD_FLAGS = frozenset(
    {
        "biennial_sheltered_only",
        "fl512_unsheltered_likely_carried_forward",
        "king_2012_unsheltered_coverage_change",
        "king_2017_unsheltered_method_change",
        "local_pit_unsheltered_confirmed",
        "newcomer_unsheltered_status_unreported",
        "pit_unsheltered_method_change",
        "pit_youth_outreach_expanded",
        "snohomish_2019_unsheltered_method_change",
        "unsheltered_count_carried_forward",
        "unsheltered_count_not_observed",
        "unsheltered_count_partial",
        "unsheltered_method_change",
    }
)
FIRST_YEAR_COUNT_EXCLUSIONS = {
    "first_year_pit_sheltered_exclusion": ("pit_sheltered", "pit_total"),
    "first_year_shelter_beds_exclusion": ("shelter_beds",),
}


def _split_ids(value: object, fallback: str) -> list[str]:
    if value is None or pd.isna(value) or not str(value).strip():
        return [fallback]
    return [item.strip() for item in str(value).split("|") if item.strip()]


def _operation(value: object) -> str:
    if value is None or pd.isna(value) or not str(value).strip():
        return "single"
    return str(value).strip().lower()


def _observed_bool(value: object, *, default: bool) -> bool:
    if value is None or pd.isna(value):
        return default
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes"}
    return bool(value)


def _scope_is_usable(scope: Mapping[str, object], source: str) -> bool:
    status = scope.get(f"{source}_status")
    if status is None or pd.isna(status) or not str(status).strip():
        return True
    return str(status).strip().lower() in {"reconciled", "compatible", "observed", "supported"}


def _valid_pit_values(values: Mapping[str, object]) -> bool:
    columns = ("pit_total", "pit_sheltered", "pit_unsheltered")
    if not all(column in values and pd.notna(values[column]) for column in columns):
        return False
    counts = [values[column] for column in columns]
    if not all(float(value).is_integer() and int(value) >= 0 for value in counts):
        return False
    return int(values["pit_total"]) == int(values["pit_sheltered"]) + int(values["pit_unsheltered"])


def _valid_nonnegative_integer(value: object) -> bool:
    return pd.notna(value) and float(value).is_integer() and int(value) >= 0


def _text(value: object) -> str:
    return "" if value is None or pd.isna(value) else str(value)


def _flag_names(value: object) -> set[str]:
    """Return flag names without member/year qualifiers such as `flag:CA-500:2012`."""
    return {
        flag.split(":", 1)[0]
        for flag in _text(value).split("|")
        if flag and flag.lower() != "nan"
    }


def _sheltered_screen(
    *,
    legacy_excluded: bool,
    material_geometry_review: bool,
    pre_current_regime: bool,
    archive_complete: bool,
    scope_usable: bool,
    source_scope_reviewed: bool,
    inherited_review: bool,
    counts_complete: bool,
) -> tuple[str, str, str]:
    """Screen a pair whose curated hold concerns only the unsheltered count.

    The curated hold is not credited as boundary or scope evidence, so the automatic
    annual screens apply in the same order as the annual ledger. Returns
    (disposition, reason, flag).
    """
    if legacy_excluded:
        return "held", "The frozen membership was excluded by the legacy study.", (
            "legacy_study_exclusion"
        )
    if material_geometry_review and not inherited_review:
        return "held", "Historic geometry comparison meets the 1% and 1 km² thresholds.", (
            "material_geometry_change"
        )
    if pre_current_regime:
        return "held", "The pair predates the current boundary regime.", (
            "pre_current_boundary_regime"
        )
    if not archive_complete and not source_scope_reviewed and not inherited_review:
        return "held", "A selected CoC lacks an annual boundary comparison.", (
            "missing_annual_scope_evidence"
        )
    if not scope_usable and not inherited_review:
        return "held", "A contributing source scope is unresolved.", "unresolved_source_scope"
    if not counts_complete:
        return "unavailable", "Sheltered PIT or year-round HIC values are incomplete.", ""
    return "accepted", (
        "Sheltered counts and beds are observed at both endpoints, the annual boundary "
        "comparison is below the review thresholds, and the curated hold concerns only "
        "the unsheltered count."
    ), ""


def load_augmented_msa_merger_predecessors(study_root: Path | str) -> pd.DataFrame:
    """Load the curated CoC merger registry from an augmented-MSA study root."""
    path = Path(study_root) / MERGER_PREDECESSORS_SOURCE
    if not path.exists():
        raise FileNotFoundError(
            f"Missing CoC merger predecessor registry {path}; "
            "restore the curated registry before building augmented MSA endpoints."
        )
    return pd.read_csv(path, dtype=str).assign(
        merger_year=lambda frame: frame["merger_year"].astype(int)
    )


def _single_value(values: pd.Series) -> object:
    observed = values.loc[values.notna()].unique()
    return observed[0] if len(observed) == 1 else pd.NA


def load_augmented_msa_count_sources(repo_root: Path | str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load canonical HUD PIT and HIC rows for 2010–2025.

    PIT years through 2024 come from the frozen 2024 HUD vintage; 2025 comes
    from the 2025 HUD publication. HIC is annual and uses the three year-round
    emergency, transitional, and safe-haven components.
    """
    root = Path(repo_root)
    pit_2024_path = root / PIT_2024_SOURCE
    pit_2025_path = root / PIT_2025_SOURCE
    for path in (pit_2024_path, pit_2025_path):
        if not path.exists():
            raise FileNotFoundError(f"Missing curated PIT source {path}.")
    pit_2024 = pd.read_parquet(pit_2024_path)
    pit_2025 = pd.read_parquet(pit_2025_path)
    pit = pd.concat(
        [
            pit_2024.loc[pit_2024["pit_year"].between(2010, 2024)],
            pit_2025.loc[pit_2025["pit_year"].eq(2025)],
        ],
        ignore_index=True,
    )

    hic_frames = []
    for year in COUNT_YEARS:
        path = root / HIC_SOURCE_PATTERN.format(year=year)
        if not path.exists():
            continue
        hic_frames.append(pd.read_parquet(path))
    if not hic_frames:
        hic_dir = root / "data/curated/hic"
        raise FileNotFoundError(f"No annual curated HIC sources found under {hic_dir}.")
    hic = pd.concat(hic_frames, ignore_index=True)
    return pit.reset_index(drop=True), hic.reset_index(drop=True)


def build_augmented_msa_endpoints(
    roster: pd.DataFrame,
    memberships: pd.DataFrame,
    pit_observations: pd.DataFrame,
    hic_observations: pd.DataFrame,
    coc_year_scopes: pd.DataFrame | None = None,
    endpoint_curation: pd.DataFrame | None = None,
    merger_predecessors: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build area/year observations and an auditable CoC/year source detail.

    Endpoint schema includes `area_id`, `anchor_cbsa`, `year`,
    `roster_version`, `pit_total`, `pit_sheltered`, `pit_unsheltered`,
    `shelter_beds`, availability/observed masks, source references, and flags.
    `sheltered_count` and `sheltered_status` keep the sheltered PIT count when
    only the unsheltered component is missing, carried forward or partial;
    `pit_sheltered` stays tied to a complete PIT count.
    The returned detail frame retains each membership's source IDs, operation,
    source rows, and curation annotations.
    """
    required_roster = {"area_id", "anchor_cbsa"}
    required_memberships = required_roster | {"coc_id"}
    missing = required_roster - set(roster.columns)
    if missing:
        raise ValueError(f"roster is missing required columns: {sorted(missing)}.")
    missing = required_memberships - set(memberships.columns)
    if missing:
        raise ValueError(f"memberships is missing required columns: {sorted(missing)}.")
    if memberships.duplicated(["area_id", "coc_id"]).any():
        raise ValueError("memberships must contain one row per area_id and coc_id.")
    roster_keys = set(
        zip(roster["area_id"].astype(str), roster["anchor_cbsa"].astype(str), strict=True)
    )
    member_keys = set(
        zip(memberships["area_id"].astype(str), memberships["anchor_cbsa"].astype(str), strict=True)
    )
    if not member_keys.issubset(roster_keys):
        raise ValueError("memberships contains an area/anchor pair absent from the frozen roster.")
    for frame, keys, label in (
        (
            pit_observations,
            {"pit_year", "coc_id", "pit_total", "pit_sheltered", "pit_unsheltered"},
            "PIT",
        ),
        (hic_observations, {"hic_year", "coc_id"}, "HIC"),
    ):
        absent = keys - set(frame.columns)
        if absent:
            raise ValueError(
                f"{label} observations are missing required columns: {sorted(absent)}."
            )
    for frame, year_key in ((pit_observations, "pit_year"), (hic_observations, "hic_year")):
        if frame.duplicated([year_key, "coc_id"]).any():
            raise ValueError(
                f"The count source has duplicate {year_key}/coc_id keys. "
                "Resolve the conflicting source rows before building the augmented panel."
            )

    scopes = coc_year_scopes.copy() if coc_year_scopes is not None else pd.DataFrame()
    scope_lookup = {}
    if not scopes.empty:
        if not {"coc_id", "year"}.issubset(scopes.columns):
            raise ValueError("coc_year_scopes requires coc_id and year columns.")
        scope_lookup = {}
        scope_has_anchor = "msa_id" in scopes.columns
        for row in scopes.itertuples(index=False):
            key = (str(row.coc_id), int(row.year))
            if scope_has_anchor:
                key = (*key, str(row.msa_id).zfill(5))
            scope_lookup.setdefault(key, []).append(row._asdict())
    overrides = endpoint_curation.copy() if endpoint_curation is not None else pd.DataFrame()
    override_lookup = {}
    if not overrides.empty:
        if not {"coc_id", "year"}.issubset(overrides.columns):
            raise ValueError("endpoint_curation requires coc_id and year columns.")
        override_lookup = {
            (str(row.coc_id), int(row.year)): row._asdict()
            for row in overrides.itertuples(index=False)
        }

    pit = pit_observations.copy()
    hic = hic_observations.copy()
    if merger_predecessors is None:
        merger_predecessors = load_augmented_msa_merger_predecessors(
            Path(__file__).resolve().parents[2]
        )
    predecessor_columns = {
        "predecessor_coc_id", "final_successor_coc_id", "merger_year"
    }
    if not predecessor_columns.issubset(merger_predecessors.columns):
        raise ValueError(
            "merger_predecessors requires predecessor_coc_id, final_successor_coc_id, "
            "and merger_year columns."
        )
    predecessors_by_member: dict[str, list[tuple[str, int]]] = {}
    for row in merger_predecessors.itertuples(index=False):
        predecessors_by_member.setdefault(str(row.final_successor_coc_id), []).append(
            (str(row.predecessor_coc_id), int(row.merger_year))
        )
    pit["coc_id"] = pit["coc_id"].astype(str)
    hic["coc_id"] = hic["coc_id"].astype(str)
    pit_observed_masks = {
        column: observed_pit_mask(pit, measure=column).set_axis(
            pd.MultiIndex.from_frame(pit[["pit_year", "coc_id"]])
        )
        for column in ("pit_total", "pit_sheltered", "pit_unsheltered")
    }
    pit = pit.set_index(["pit_year", "coc_id"], drop=False)
    hic = hic.set_index(["hic_year", "coc_id"], drop=False)
    detail_rows: list[dict] = []

    for membership in memberships.itertuples(index=False):
        base = {
            "area_id": str(membership.area_id),
            "anchor_cbsa": str(membership.anchor_cbsa),
            "coc_id": str(membership.coc_id),
            "roster_version": AUGMENTED_ROSTER_VERSION,
        }
        for year in COUNT_YEARS:
            scope_key = (base["coc_id"], year)
            if scopes is not None and "msa_id" in scopes.columns:
                scope_key = (*scope_key, base["anchor_cbsa"])
            scope_rows = scope_lookup.get(scope_key, [])
            scope = scope_rows[0] if len(scope_rows) == 1 else {}
            if len(scope_rows) > 1:
                scope = {
                    "working_scope_status": "joint_review",
                    "scope_review_question": (
                        "Multiple conflicting scoped curation rows match this area and CoC-year."
                    ),
                }
            override = override_lookup.get((base["coc_id"], year), {})
            pit_ids = _split_ids(scope.get("pit_source_coc_ids"), base["coc_id"])
            hic_ids = _split_ids(scope.get("hic_source_coc_ids"), base["coc_id"])
            automatic_predecessors = [
                predecessor
                for predecessor, merger_year in predecessors_by_member.get(base["coc_id"], [])
                if year < merger_year
                and predecessor not in hic_ids
                and (year, predecessor) in hic.index
            ]
            if automatic_predecessors:
                hic_ids.extend(automatic_predecessors)
            pit_op = _operation(scope.get("pit_count_operation"))
            hic_op = _operation(scope.get("hic_count_operation"))
            if automatic_predecessors:
                hic_op = "sum"
            pit_preagg = set(_split_ids(scope.get("pit_preaggregated_source_coc_ids"), "")) - {""}
            hic_preagg = set(_split_ids(scope.get("hic_preaggregated_source_coc_ids"), "")) - {""}
            pit_rows = [
                pit.loc[(year, source_id)]
                for source_id in pit_ids
                if (year, source_id) in pit.index
            ]
            hic_rows = [
                hic.loc[(year, source_id)]
                for source_id in hic_ids
                if (year, source_id) in hic.index
            ]

            pit_valid_rows = []
            pit_flags: list[str] = []
            for row in pit_rows:
                valid = all(
                    bool(pit_observed_masks[column].get((year, row["coc_id"]), False))
                    for column in ("pit_total", "pit_sheltered", "pit_unsheltered")
                )
                valid &= _observed_bool(row.get("unsheltered_count_observed"), default=False)
                valid &= not _observed_bool(
                    row.get("unsheltered_count_carried_forward"), default=False
                )
                valid &= not _observed_bool(row.get("unsheltered_count_partial"), default=False)
                if valid:
                    valid &= all(
                        float(row[column]).is_integer() and int(row[column]) >= 0
                        for column in ("pit_total", "pit_sheltered", "pit_unsheltered")
                    )
                if valid:
                    valid &= int(row["pit_total"]) == int(row["pit_sheltered"]) + int(
                        row["pit_unsheltered"]
                    )
                if valid:
                    pit_valid_rows.append(row)
                if not _observed_bool(row.get("unsheltered_count_observed"), default=False):
                    pit_flags.append("unsheltered_count_not_observed")
                for flag_col in ("unsheltered_count_carried_forward", "unsheltered_count_partial"):
                    if _observed_bool(row.get(flag_col), default=False):
                        pit_flags.append(flag_col)
            pit_operation_ok = (
                bool(pit_ids)
                and _scope_is_usable(scope, "pit")
                and pit_op in {"single", "sum", "preaggregated"}
                and not (pit_op == "single" and len(pit_ids) != 1)
                and not (pit_op == "preaggregated" and (len(pit_ids) != 1 or not pit_preagg))
            )
            pit_ok = pit_operation_ok and len(pit_valid_rows) == len(pit_ids)
            pit_values = {
                column: sum(int(row[column]) for row in pit_valid_rows) if pit_ok else pd.NA
                for column in ("pit_total", "pit_sheltered", "pit_unsheltered")
            }
            # Sheltered counts come from shelter records and stay usable when only the
            # unsheltered component is missing, carried forward or partial.
            sheltered_valid_rows = [
                row
                for row in pit_rows
                if bool(pit_observed_masks["pit_sheltered"].get((year, row["coc_id"]), False))
                and _valid_nonnegative_integer(row["pit_sheltered"])
            ]
            sheltered_ok = pit_operation_ok and len(sheltered_valid_rows) == len(pit_ids)
            sheltered_count = (
                sum(int(row["pit_sheltered"]) for row in sheltered_valid_rows)
                if sheltered_ok
                else pd.NA
            )
            hic_valid_rows = []
            for row in hic_rows:
                if "hic_shelter_year_round_beds" in hic.columns:
                    components = [row.get("hic_shelter_year_round_beds")]
                else:
                    components = [
                        row.get("hic_es_year_round_beds"),
                        row.get("hic_th_year_round_beds"),
                        row.get("hic_sh_year_round_beds"),
                    ]
                if all(_valid_nonnegative_integer(value) for value in components):
                    hic_valid_rows.append((row, sum(int(value) for value in components)))
            hic_ok = (
                len(hic_valid_rows) == len(hic_ids)
                and bool(hic_ids)
                and _scope_is_usable(scope, "hic")
            )
            if hic_op == "single" and len(hic_ids) != 1:
                hic_ok = False
            if hic_op == "preaggregated" and (len(hic_ids) != 1 or not hic_preagg):
                hic_ok = False
            if hic_op not in {"single", "sum", "preaggregated"}:
                hic_ok = False
            if override.get("pit_total") is not None and pd.notna(override.get("pit_total")):
                pit_values = {col: override.get(col, pd.NA) for col in pit_values}
                pit_ok = _valid_pit_values(pit_values) and bool(override.get("evidence"))
                sheltered_ok = pit_ok
                sheltered_count = pit_values["pit_sheltered"] if pit_ok else pd.NA
            if override.get("shelter_beds") is not None and pd.notna(override.get("shelter_beds")):
                hic_total = override.get("shelter_beds")
                hic_ok = _valid_nonnegative_integer(hic_total) and bool(override.get("evidence"))
            else:
                hic_total = sum(value for _, value in hic_valid_rows) if hic_ok else pd.NA
            detail_rows.append(
                {
                    **base,
                    "year": year,
                    **pit_values,
                    "shelter_beds": hic_total,
                    "sheltered_count": sheltered_count,
                    "pit_status": "observed" if pit_ok else "unavailable",
                    "sheltered_status": "observed" if sheltered_ok else "unavailable",
                    "hic_status": "observed" if hic_ok else "unavailable",
                    "pit_source_coc_ids": "|".join(pit_ids),
                    "hic_source_coc_ids": "|".join(hic_ids),
                    "pit_count_operation": pit_op,
                    "hic_count_operation": hic_op,
                    "pit_source_refs": "|".join(str(row.get("source_ref", "")) for row in pit_rows),
                    "hic_source_refs": "|".join(
                        str(row.get("source_ref", "")) for row, _ in hic_valid_rows
                    ),
                    "pit_flags": "|".join(sorted(set(pit_flags))),
                    "endpoint_flag": _text(override.get("flag", "")),
                    "endpoint_evidence": _text(override.get("evidence", "")),
                    "local_pit_total": override.get("local_pit_total", pd.NA),
                    "local_pit_sheltered": override.get("local_pit_sheltered", pd.NA),
                    "local_pit_unsheltered": override.get("local_pit_unsheltered", pd.NA),
                    "local_pit_scope_note": _text(override.get("local_pit_scope_note", "")),
                    "pit_sensitivity_total": override.get("pit_sensitivity_total", pd.NA),
                    "pit_sensitivity_unsheltered": override.get(
                        "pit_sensitivity_unsheltered", pd.NA
                    ),
                    "hic_sensitivity_shelter_beds": override.get(
                        "hic_sensitivity_shelter_beds", pd.NA
                    ),
                    "sensitivity_note": _text(override.get("sensitivity_note", "")),
                    "hic_predecessor_auto_sum": bool(automatic_predecessors),
                    "scope_basis": scope.get(
                        "scope_basis", "frozen augmented roster; source CoC used"
                    ),
                    "pit_boundary_vintage": scope.get("pit_source_boundary_vintage", ""),
                    "hic_boundary_vintage": scope.get("hic_source_boundary_vintage", ""),
                    "working_scope_status": scope.get("working_scope_status", ""),
                    "scope_review_question": scope.get("scope_review_question", ""),
                    "pit_scope_usable": _scope_is_usable(scope, "pit"),
                    "hic_scope_usable": _scope_is_usable(scope, "hic"),
                    "scope_map_ambiguous": len(scope_rows) > 1,
                    "scope_reviewed": (
                        str(scope.get("working_scope_status", ""))
                        == "stable_reporting_scope_with_map_uncertainty"
                        and _scope_is_usable(scope, "pit")
                        and _scope_is_usable(scope, "hic")
                        and bool(str(scope.get("evidence_refs", "")).strip())
                        and not str(scope.get("scope_review_question", "")).strip()
                    ),
                    "scope_evidence": scope.get("evidence_refs", ""),
                }
            )
    detail = pd.DataFrame(detail_rows)
    for row in detail.itertuples(index=False):
        for predecessor, merger_year in predecessors_by_member.get(str(row.coc_id), []):
            if int(row.year) >= merger_year:
                continue
            has_hic = (int(row.year), predecessor) in hic.index
            has_pit = (int(row.year), predecessor) in pit.index
            if not has_hic and not has_pit:
                continue
            if predecessor in str(row.hic_source_coc_ids).split("|"):
                continue
            reason = HIC_PREDECESSOR_OMISSION_ALLOWLIST.get(
                (str(row.coc_id), int(row.year), predecessor)
            )
            if not reason or not reason.strip():
                raise ValueError(
                    f"Frozen member {row.coc_id} {row.year} omits merger predecessor "
                    f"{predecessor}, which has a curated HIC or PIT row. Add it to "
                    "hic_source_coc_ids or add a reasoned HIC_PREDECESSOR_OMISSION_ALLOWLIST entry."
                )
    for (area_id, year), group in detail.groupby(["area_id", "year"], sort=False):
        for column in ("pit_source_coc_ids", "hic_source_coc_ids"):
            used = [
                source_id
                for value in group[column]
                for source_id in str(value).split("|")
                if source_id
            ]
            if len(used) != len(set(used)):
                raise ValueError(
                    f"Source CoC is counted more than once in {area_id} {year} "
                    f"for {column}: {used}."
                )
    endpoint_records = []
    for (area_id, anchor_cbsa, year), group in detail.groupby(
        ["area_id", "anchor_cbsa", "year"], sort=True
    ):
        pit_complete = group["pit_status"].eq("observed").all()
        sheltered_complete = group["sheltered_status"].eq("observed").all()
        hic_complete = group["hic_status"].eq("observed").all()
        endpoint_records.append(
            {
                "area_id": area_id,
                "anchor_cbsa": anchor_cbsa,
                "year": int(year),
                "roster_version": AUGMENTED_ROSTER_VERSION,
                "pit_total": int(group["pit_total"].sum()) if pit_complete else pd.NA,
                "pit_sheltered": int(group["pit_sheltered"].sum()) if pit_complete else pd.NA,
                "pit_unsheltered": int(group["pit_unsheltered"].sum()) if pit_complete else pd.NA,
                "shelter_beds": int(group["shelter_beds"].sum()) if hic_complete else pd.NA,
                "sheltered_count": (
                    int(group["sheltered_count"].sum()) if sheltered_complete else pd.NA
                ),
                "sheltered_status": "observed" if sheltered_complete else "unavailable",
                "pit_status": "observed" if pit_complete else "unavailable",
                "hic_status": "observed" if hic_complete else "unavailable",
                "pit_observed_mask": bool(pit_complete),
                "hic_observed_mask": bool(hic_complete),
                "pit_scope_usable": bool(group["pit_scope_usable"].all()),
                "hic_scope_usable": bool(group["hic_scope_usable"].all()),
                "scope_reviewed": bool(group["scope_reviewed"].all()),
                "scope_map_ambiguous": bool(group["scope_map_ambiguous"].any()),
                "scope_evidence": "|".join(
                    str(value) for value in group["scope_evidence"] if str(value).strip()
                ),
                "scope_signature": "|".join(
                    sorted(
                        f"{row.coc_id}:{row.pit_source_coc_ids}:{row.pit_count_operation}:"
                        f"{row.hic_source_coc_ids}:{row.hic_count_operation}"
                        for row in group.itertuples(index=False)
                    )
                ),
                "source_coc_ids": "|".join(group["coc_id"].astype(str)),
                "pit_source_refs": "|".join(value for value in group["pit_source_refs"] if value),
                "hic_source_refs": "|".join(value for value in group["hic_source_refs"] if value),
                "flags": "|".join(
                    sorted(
                        {flag for value in group["pit_flags"] for flag in value.split("|") if flag}
                        | {
                            flag
                            for value in group["endpoint_flag"]
                            for flag in _text(value).split("|")
                            if flag
                        }
                        | (
                            {"hic_predecessor_auto_sum"}
                            if group["hic_predecessor_auto_sum"].any()
                            else set()
                        )
                    )
                ),
                "endpoint_evidence": "|".join(
                    _text(value) for value in group["endpoint_evidence"] if _text(value).strip()
                ),
                "local_pit_total": _single_value(group["local_pit_total"]),
                "local_pit_sheltered": _single_value(group["local_pit_sheltered"]),
                "local_pit_unsheltered": _single_value(group["local_pit_unsheltered"]),
                "local_pit_scope_note": "|".join(
                    _text(value) for value in group["local_pit_scope_note"] if _text(value).strip()
                ),
                "pit_sensitivity_total": _single_value(group["pit_sensitivity_total"]),
                "pit_sensitivity_unsheltered": _single_value(group["pit_sensitivity_unsheltered"]),
                "hic_sensitivity_shelter_beds": _single_value(
                    group["hic_sensitivity_shelter_beds"]
                ),
                "sensitivity_note": "|".join(
                    _text(value) for value in group["sensitivity_note"] if _text(value).strip()
                ),
                "scope_review_questions": "|".join(
                    str(value) for value in group["scope_review_question"] if str(value).strip()
                ),
            }
        )
    return pd.DataFrame(endpoint_records), detail


def build_augmented_msa_pair_ledger(
    endpoints: pd.DataFrame,
    memberships: pd.DataFrame,
    *,
    pair_curation: pd.DataFrame | None = None,
    archive_comparisons: pd.DataFrame | None = None,
    legacy_pair_decisions: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Build the annual pair ledger, preserving separate PIT and HIC readiness.

    Pair curation rows can contain `area_id`, `first_year`, `last_year`,
    `disposition`, `reason`, `flags`, `evidence`, and `pit_disposition`.
    First-year count exclusions record sourced removals for one pair without
    altering the shared annual panel. The sheltered exclusion also reduces PIT total.
    A pair meeting the archive's 1% and 1 km² review thresholds is held
    unless a dated curation record resolves it for the selected membership.

    `sheltered_disposition` decides a sheltered-count comparison. It follows an
    accepted `disposition`; where the automatic screens pass and only the PIT
    count is incomplete, it accepts complete sheltered counts and beds; where a
    curated hold cites only UNSHELTERED_ONLY_HOLD_FLAGS, the annual boundary and
    scope screens are rerun without crediting that hold. Otherwise it follows
    `disposition`. `sheltered_flags` drops the unsheltered-only flags.
    """
    required = {"area_id", "anchor_cbsa", "year", "pit_status", "hic_status"}
    absent = required - set(endpoints.columns)
    if absent:
        raise ValueError(f"endpoints is missing required columns: {sorted(absent)}.")
    curated = pair_curation.copy() if pair_curation is not None else pd.DataFrame()
    archive = archive_comparisons.copy() if archive_comparisons is not None else pd.DataFrame()
    curation_lookup = {}
    if not curated.empty:
        curation_lookup = {
            (str(row.area_id), int(row.first_year), int(row.last_year)): row._asdict()
            for row in curated.itertuples(index=False)
        }
    archive_lookup = {}
    latest_material_by_coc = {}
    if not archive.empty:
        needed = {"coc_id", "old_year", "new_year", "review_ge_1pct_and_1km2"}
        if not needed.issubset(archive.columns):
            raise ValueError(f"archive_comparisons requires {sorted(needed)}.")
        for row in archive.itertuples(index=False):
            archive_lookup.setdefault(
                (str(row.coc_id), int(row.old_year), int(row.new_year)), []
            ).append(row._asdict())
        for (coc_id, _old_year, new_year), rows in archive_lookup.items():
            if any(
                _observed_bool(row.get("review_ge_1pct_and_1km2"), default=False)
                for row in rows
            ):
                latest_material_by_coc[coc_id] = max(
                    int(new_year), latest_material_by_coc.get(coc_id, int(new_year))
                )
    legacy = legacy_pair_decisions.copy() if legacy_pair_decisions is not None else pd.DataFrame()
    legacy_lookup = {}
    legacy_columns = {"msa_id", "first_year", "last_year", "frozen_coc_ids"}
    if not legacy.empty and legacy_columns.issubset(legacy.columns):
        legacy_lookup = {
            (str(row.msa_id).zfill(5), int(row.first_year), int(row.last_year)): row._asdict()
            for row in legacy.itertuples(index=False)
        }

    if endpoints.duplicated(["area_id", "year"]).any():
        raise ValueError("endpoints must contain one row per area_id and year.")
    endpoint_lookup = endpoints.set_index(["area_id", "year"], drop=False)
    result = []
    for area in memberships[["area_id", "anchor_cbsa"]].drop_duplicates().itertuples(index=False):
        for first_year in range(2010, 2025):
            last_year = first_year + 1
            base = {
                "area_id": str(area.area_id),
                "anchor_cbsa": str(area.anchor_cbsa),
                "first_year": first_year,
                "last_year": last_year,
                "roster_version": AUGMENTED_ROSTER_VERSION,
            }
            if first_year in MASKED_YEARS or last_year in MASKED_YEARS:
                result.append(
                    {
                        **base,
                        "disposition": "unavailable",
                        "pit_disposition": "unavailable",
                        "sheltered_disposition": "unavailable",
                        "reason": "2021 is masked by the study design.",
                        "sheltered_reason": "2021 is masked by the study design.",
                        "evidence": "",
                        "flags": "masked_2021",
                        "sheltered_flags": "masked_2021",
                        "pit_complete": False,
                        "sheltered_complete": False,
                        "hic_complete": False,
                    }
                )
                continue
            try:
                first = endpoint_lookup.loc[(base["area_id"], first_year)]
                last = endpoint_lookup.loc[(base["area_id"], last_year)]
            except KeyError:
                first = last = None
            pit_complete = (
                first is not None
                and first["pit_status"] == "observed"
                and last["pit_status"] == "observed"
            )
            hic_complete = (
                first is not None
                and first["hic_status"] == "observed"
                and last["hic_status"] == "observed"
            )
            sheltered_complete = (
                first is not None
                and first.get("sheltered_status") == "observed"
                and last.get("sheltered_status") == "observed"
            )
            custom = curation_lookup.get((base["area_id"], first_year, last_year), {})
            cocs = (
                memberships.loc[memberships["area_id"].astype(str).eq(base["area_id"]), "coc_id"]
                .astype(str)
                .tolist()
            )
            archive_rows = [
                row for coc in cocs for row in archive_lookup.get((coc, first_year, last_year), [])
            ]
            geometry_witness_refs = sorted(
                {
                    _text(row.get("evidence_ref"))
                    for row in archive_rows
                    if first_year == 2024
                    and last_year == 2025
                    and _text(row.get("geometry_evidence_kind"))
                    == "feature_hash_equivalence"
                    and _text(row.get("evidence_ref"))
                }
            )
            archive_complete = all(archive_lookup.get((coc, first_year, last_year)) for coc in cocs)
            material_geometry_review = any(
                _observed_bool(row.get("review_ge_1pct_and_1km2"), default=False)
                for row in archive_rows
            )
            future_material_years = [
                latest_material_by_coc[coc]
                for coc in cocs
                if coc in latest_material_by_coc
                and latest_material_by_coc[coc] > first_year
            ]
            latest_material_year = max(future_material_years, default=None)
            legacy_row = legacy_lookup.get((base["anchor_cbsa"], first_year, last_year), {})
            legacy_members = {
                item.strip()
                for item in str(legacy_row.get("frozen_coc_ids", "")).split("|")
                if item.strip()
            }
            same_legacy_membership = bool(legacy_members) and legacy_members == set(cocs)
            legacy_scope_status = str(legacy_row.get("working_scope_status", ""))
            legacy_status_accepted = legacy_scope_status in {
                "accepted_on_prior_review",
                "accepted_with_map_uncertainty",
                "stable_reporting_scope_with_map_uncertainty",
            }
            legacy_status_excluded = legacy_scope_status == "excluded_by_study_decision"
            inherited_review = same_legacy_membership and legacy_status_accepted
            source_scope_reviewed = (
                first is not None
                and last is not None
                and bool(first.get("scope_reviewed", False))
                and bool(last.get("scope_reviewed", False))
                and first.get("scope_signature") == last.get("scope_signature")
            )
            cited_transition = bool(custom.get("evidence")) or bool(custom.get("disposition"))
            if custom:
                disp = str(custom.get("disposition", "held"))
                pit_disp = str(custom.get("pit_disposition", disp))
                reason = custom.get("reason", "Curated pair decision.")
                evidence = custom.get("evidence", "")
                flags = _text(custom.get("flags", ""))
                if disp == "accepted" and not hic_complete:
                    disp = "unavailable"
                    reason = (
                        "Curated scope review is accepted, but one or both endpoints lack "
                        "year-round HIC values for every selected CoC."
                    )
                if pit_disp == "accepted" and not pit_complete:
                    pit_disp = "unavailable"
            elif same_legacy_membership and legacy_status_excluded:
                disp, pit_disp = "held", "held" if pit_complete else "unavailable"
                reason = (
                    "Inherited whole-area hold because the exact frozen CoC membership "
                    "was excluded by the legacy study decision."
                )
                evidence = "recipes/site-inputs/shelter-capacity-curation/pair-decisions.csv"
                flags = "legacy_study_exclusion"
            elif material_geometry_review and not inherited_review:
                disp, pit_disp = "held", "held" if pit_complete else "unavailable"
                reason = (
                    "Historic CoC geometry comparison meets the 1% and 1 km² review "
                    "thresholds; reporting-area comparability is unresolved."
                )
                evidence = (
                    "historical-site-selection/full-period-boundary-curation-20261027/"
                    "corrected/annual-comparisons.csv"
                )
                flags = "material_geometry_change"
            elif (
                latest_material_year is not None
                and first_year < latest_material_year
                and not same_legacy_membership
            ):
                disp, pit_disp = "held", "held" if pit_complete else "unavailable"
                reason = (
                    f"The pair belongs to a pre-{latest_material_year} boundary regime "
                    "and has not been reconciled to the frozen B2024 service area."
                )
                evidence = (
                    "historical-site-selection/full-period-boundary-curation-20261027/"
                    "corrected/annual-comparisons.csv"
                )
                flags = "pre_current_boundary_regime"
            elif (
                not archive_complete
                and not source_scope_reviewed
                and not cited_transition
                and not inherited_review
            ):
                disp, pit_disp = "held", "held" if pit_complete else "unavailable"
                reason = (
                    "At least one selected CoC lacks an annual boundary comparison and "
                    "no equivalent dated scope record or exact-membership legacy "
                    "decision resolves the gap."
                )
                evidence = ""
                flags = "missing_annual_scope_evidence"
            elif (
                (
                    not (first is not None and last is not None)
                    or not bool(first.get("pit_scope_usable", True))
                    or not bool(last.get("pit_scope_usable", True))
                    or not bool(first.get("hic_scope_usable", True))
                    or not bool(last.get("hic_scope_usable", True))
                )
                and not cited_transition
                and not inherited_review
            ):
                disp, pit_disp = "held", "held" if pit_complete else "unavailable"
                reason = (
                    "A contributing source scope is unresolved, unsupported, or "
                    "incompatible for at least one endpoint."
                )
                evidence = "recipes/site-inputs/shelter-capacity-curation/coc-year-scopes.csv"
                flags = "unresolved_source_scope"
            elif (
                not source_scope_reviewed
                and not cited_transition
                and not inherited_review
            ):
                disp, pit_disp = "held", "held" if pit_complete else "unavailable"
                reason = (
                    "Annual boundary geometry is available, but dated PIT and HIC "
                    "reporting-scope evidence does not verify the endpoints as a "
                    "stable matched source scope."
                )
                evidence = "|".join(geometry_witness_refs)
                flags = "missing_reporting_scope_evidence"
            elif first is None or not pit_complete or not hic_complete:
                disp = "unavailable"
                pit_disp = "unavailable" if not pit_complete else "accepted"
                reason = (
                    "One or both endpoints lack observed PIT or year-round HIC values "
                    "for every selected CoC."
                )
                evidence = ""
                flags = ""
            elif inherited_review:
                disp = "accepted"
                pit_disp = "accepted"
                reason = (
                    "Inherited from the legacy pair review because the frozen CoC "
                    "membership exactly matches the augmented area and the reviewed "
                    "scope is compatible."
                )
                evidence = "recipes/site-inputs/shelter-capacity-curation/pair-decisions.csv"
                flags = "|".join(
                    value
                    for value in (
                        _text(legacy_row.get("pit_classification_flag")),
                        "count_method_change"
                        if _text(legacy_row.get("count_method_change")) else "",
                        "pit_count_sensitivity"
                        if _text(legacy_row.get("pit_count_sensitivity")) else "",
                        "bed_count_sensitivity"
                        if _text(legacy_row.get("bed_count_sensitivity")).strip()
                        else "",
                        "reviewed_material_geometry_change" if material_geometry_review else "",
                    )
                    if value
                )
            else:
                disp = "accepted"
                pit_disp = "accepted"
                if source_scope_reviewed:
                    reason = (
                        "Observed counts and dated, stable PIT and HIC source-scope "
                        "records support both endpoints."
                    )
                    evidence = "|".join(
                        value
                        for value in (
                            _text(first.get("scope_evidence")),
                            _text(last.get("scope_evidence")),
                            *geometry_witness_refs,
                            "historical-site-selection/full-period-boundary-curation-20261027/"
                            "corrected/annual-comparisons.csv"
                            if archive_complete
                            and not geometry_witness_refs
                            else "",
                        )
                        if value
                    )
                else:
                    reason = (
                        "Observed counts, a non-material archived annual geometry "
                        "comparison, and the reviewed pair decision support this "
                        "comparison."
                    )
                    evidence = (
                        "HUD PIT and HIC curated source rows; archived annual CoC "
                        "geometry comparison."
                    )
                flags = ""
            if not pit_complete:
                pit_disp = "unavailable"
            if disp == "accepted" and (pit_disp != "accepted" or not hic_complete):
                disp = "unavailable" if not pit_complete or not hic_complete else "held"
                reason = "The documented scope does not provide both usable PIT and HIC endpoints."
            endpoint_flags = "|".join(
                sorted(
                    {
                        flag
                        for endpoint in (first, last)
                        if endpoint is not None
                        for flag in str(endpoint.get("flags", "")).split("|")
                        if flag and flag.lower() != "nan"
                    }
                )
            )
            combined_flags = "|".join(
                sorted(
                    {
                        flag
                        for value in (_text(flags), endpoint_flags)
                        for flag in value.split("|")
                        if flag and flag.lower() != "nan"
                    }
                )
            )
            sheltered_flag_set = {
                flag
                for flag in combined_flags.split("|")
                if flag and flag.split(":", 1)[0] not in UNSHELTERED_ONLY_HOLD_FLAGS
            }
            sheltered_counts_complete = bool(sheltered_complete and hic_complete)
            if disp == "accepted":
                sheltered_disp = "accepted" if sheltered_counts_complete else "unavailable"
                sheltered_reason = reason
            elif not custom and disp == "unavailable":
                # The automatic screens passed; only count completeness stopped the pair.
                sheltered_disp = "accepted" if sheltered_counts_complete else "unavailable"
                sheltered_reason = (
                    "Sheltered counts and beds are observed at both endpoints and the "
                    "automatic annual screens pass."
                    if sheltered_counts_complete
                    else reason
                )
            elif (
                custom
                and disp == "held"
                and _flag_names(combined_flags)
                and _flag_names(combined_flags) <= UNSHELTERED_ONLY_HOLD_FLAGS
            ):
                sheltered_disp, sheltered_reason, screen_flag = _sheltered_screen(
                    legacy_excluded=same_legacy_membership and legacy_status_excluded,
                    material_geometry_review=material_geometry_review,
                    pre_current_regime=(
                        latest_material_year is not None
                        and first_year < latest_material_year
                        and not same_legacy_membership
                    ),
                    archive_complete=archive_complete,
                    scope_usable=(
                        first is not None
                        and last is not None
                        and all(
                            bool(endpoint.get(column, True))
                            for endpoint in (first, last)
                            for column in ("pit_scope_usable", "hic_scope_usable")
                        )
                    ),
                    source_scope_reviewed=source_scope_reviewed,
                    inherited_review=inherited_review,
                    counts_complete=sheltered_counts_complete,
                )
                if screen_flag:
                    sheltered_flag_set.add(screen_flag)
            else:
                sheltered_disp, sheltered_reason = disp, reason
            sheltered_flags = "|".join(sorted(sheltered_flag_set))
            # Normalize a count definition for one comparison of shared endpoints.
            count_exclusions = {}
            for field, count_columns in FIRST_YEAR_COUNT_EXCLUSIONS.items():
                exclusion = custom.get(field)
                if pd.isna(exclusion):
                    continue
                if (
                    not _valid_nonnegative_integer(exclusion)
                    or not _text(evidence).strip()
                    or first is None
                    or any(
                        not _valid_nonnegative_integer(first.get(column))
                        or int(exclusion) > first[column]
                        for column in count_columns
                    )
                ):
                    raise ValueError(
                        f"Invalid {field} for {base['area_id']} {first_year}–{last_year}. "
                        "Provide a source and an integer exclusion within the observed count."
                    )
                count_exclusions[field] = int(exclusion)
            result.append(
                {
                    **base,
                    "disposition": disp,
                    "pit_disposition": pit_disp,
                    "sheltered_disposition": sheltered_disp,
                    "reason": reason,
                    "sheltered_reason": sheltered_reason,
                    "evidence": evidence,
                    "flags": combined_flags,
                    "sheltered_flags": sheltered_flags,
                    "sensitivity_first_shelter_beds": custom.get(
                        "sensitivity_first_shelter_beds", pd.NA
                    ),
                    "sensitivity_last_shelter_beds": custom.get(
                        "sensitivity_last_shelter_beds", pd.NA
                    ),
                    "pair_sensitivity_note": _text(custom.get("sensitivity_note", "")),
                    "pit_complete": bool(pit_complete),
                    "sheltered_complete": bool(sheltered_complete),
                    "hic_complete": bool(hic_complete),
                    "archive_review_threshold_met": bool(material_geometry_review),
                    "evidence_based_pair_resolution": cited_transition or inherited_review,
                    **count_exclusions,
                }
            )
    ledger = pd.DataFrame(result)
    for field in FIRST_YEAR_COUNT_EXCLUSIONS:
        ledger[field] = pd.array(ledger.get(field, [None] * len(ledger)), dtype="Int64")
    for field in ("sensitivity_first_shelter_beds", "sensitivity_last_shelter_beds"):
        ledger[field] = pd.array(ledger[field], dtype="Int64")
    return ledger


def read_augmented_count_curation(path: Path | str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read source-controlled endpoint and pair decisions from JSON."""
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    return pd.DataFrame(payload.get("endpoints", [])), pd.DataFrame(payload.get("pairs", []))


def inherit_matching_legacy_endpoint_overrides(
    roster: pd.DataFrame,
    memberships: pd.DataFrame,
    targeted_reviews: Sequence[Mapping[str, object]],
) -> pd.DataFrame:
    """Translate legacy count overrides only for an exact frozen membership.

    PIT and HIC overrides remain source-specific. A legacy metro decision is
    not applied when the augmented area's selected CoC set differs.
    """
    records: list[dict] = []
    memberships_by_anchor = {
        str(anchor): set(group["coc_id"].astype(str))
        for anchor, group in memberships.groupby("anchor_cbsa", sort=False)
    }
    for review in targeted_reviews:
        anchor = str(review.get("msa_id", "")).zfill(5)
        legacy_members = set((review.get("members") or {}).keys())
        if not legacy_members or memberships_by_anchor.get(anchor) != legacy_members:
            continue
        area = roster.loc[roster["anchor_cbsa"].astype(str).eq(anchor), "area_id"]
        if len(area) != 1:
            continue
        area_id = str(area.iloc[0])
        pit_override = review.get("pit_count_override")
        if isinstance(pit_override, Mapping):
            total = pit_override.get("pit_total")
            unsheltered = pit_override.get("pit_unsheltered")
            if total is not None and unsheltered is not None:
                records.append(
                    {
                        "area_id": area_id,
                        "coc_id": pit_override.get("coc_id"),
                        "year": int(pit_override["year"]),
                        "pit_total": int(total),
                        "pit_unsheltered": int(unsheltered),
                        "pit_sheltered": int(total) - int(unsheltered),
                        "pit_sensitivity_total": pit_override.get("hud_pit_total"),
                        "pit_sensitivity_unsheltered": pit_override.get("hud_pit_unsheltered"),
                        "flag": "local_pit_count_override",
                        "evidence": pit_override.get("source_ref", ""),
                        "sensitivity_note": pit_override.get("sensitivity_note", ""),
                    }
                )
        hic_override = review.get("hic_count_override")
        if isinstance(hic_override, Mapping):
            records.append(
                {
                    "area_id": area_id,
                    "coc_id": hic_override.get("coc_id"),
                    "year": int(hic_override["year"]),
                    "shelter_beds": hic_override.get("shelter_beds"),
                    "hic_sensitivity_shelter_beds": hic_override.get("hud_shelter_beds"),
                    "flag": "local_hic_count_override",
                    "evidence": "|".join(
                        str(hic_override.get(field, ""))
                        for field in (
                            "hud_source_ref",
                            "companion_source_ref",
                            "facility_source_ref",
                        )
                        if hic_override.get(field)
                    ),
                    "sensitivity_note": hic_override.get("assumption", ""),
                }
            )
    return pd.DataFrame(records)
