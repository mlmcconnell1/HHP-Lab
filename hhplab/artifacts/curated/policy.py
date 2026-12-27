"""Curated data layout policy enforcement.

Validates the ``data/curated/`` directory tree against canonical naming
and structure rules defined in devdocs/curated-policy-schema-plan.md.

Checks:
- Non-canonical filenames within known artifact subdirectories
- Nested subdirectories under artifact folders (curated dirs must be flat)
- Unknown top-level subdirectories under ``data/curated/``
- Unexpected files at the curated root level
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from hhplab.storage.paths import curated_root


@dataclass
class CuratedViolation:
    """A single curated layout policy violation."""

    path: Path
    category: str  # "non_canonical", "nested_path", "unknown_subdir"
    message: str


# ---- Known curated subdirectories ----

CURATED_SUBDIRS: set[str] = {
    "coc_boundaries",
    "tiger",
    "census",
    "cdc",
    "xwalks",
    "acs",
    "measures",
    "zori",
    "pep",
    "pit",
    "hic",
    "panel",
    "metro",
    "msa",
    "maps",
    "laus",
    "cpi",
    "prism",
    "medsl",
    "vera",
    "sanctuary",
    "covariates",
    "right_to_shelter",
}

# Cache namespaces may live next to curated assets during local development,
# but they are not curated artifact families and should not be policy-checked.
IGNORED_SUBDIRS: set[str] = {
    "acs_contract_rent_cache",
}

# ---- Canonical filename patterns per subdirectory ----

COC_BOUNDARY_TOKEN = r"B\d{4}(?:_non_pr)?"

CANONICAL_PATTERNS: dict[str, list[re.Pattern[str]]] = {
    "coc_boundaries": [
        re.compile(rf"^coc__{COC_BOUNDARY_TOKEN}\.parquet$"),
        # Qualified annual curation preserves the numeric/frozen boundary vintages.
        re.compile(r"^coc__BHUDAnnual_\d{4}\.parquet$"),
        re.compile(r"^boundaries__B\d{4}\.parquet$"),  # legacy but recognised
    ],
    "tiger": [
        re.compile(r"^tracts__T\d{4}\.parquet$"),
        re.compile(r"^counties__C\d{4}\.parquet$"),
        re.compile(r"^blocks__K\d{4}\.parquet$"),
        re.compile(r"^urban_areas__U\d{4}\.parquet$"),
        re.compile(r"^tract_relationship__T\d{4}xT\d{4}\.parquet$"),
    ],
    "census": [
        re.compile(r"^decennial_tracts__N\d{4}xT\d{4}\.parquet$"),
        re.compile(r"^pl_blocks__N\d{4}xK\d{4}\.parquet$"),
    ],
    "cdc": [
        re.compile(r"^cdc_overdose__county__Y\d{4}-\d{4}@C\d{4}\.parquet$"),
        re.compile(r"^cdc_overdose__msa__Y\d{4}-\d{4}@M\w+xC\d{4}\.parquet$"),
    ],
    "xwalks": [
        re.compile(r"^xwalk__B\d{4}xT\d{4}\.parquet$"),
        re.compile(r"^xwalk__B\d{4}xC\d{4}\.parquet$"),
        re.compile(r"^xwalk_tract_mediated_county__[AN]\d{4}@B\d{4}xC\d{4}xT\d{4}\.parquet$"),
        re.compile(r"^msa_coc_xwalk__B\d{4}xM\w+xC\d{4}\.parquet$"),
        re.compile(
            r"^msa_coc_xwalk__N\d{4}@B\d{4}xM\w+xC\d{4}xK\d{4}"
            r"__basis-block_population\.parquet$"
        ),
    ],
    "acs": [
        re.compile(r"^acs5_tracts__A\d{4}xT\d{4}\.parquet$"),
        re.compile(r"^acs1_metro__A\d{4}@D\w+\.parquet$"),
        re.compile(r"^acs1_county__A\d{4}\.parquet$"),
        re.compile(r"^acs1_poverty_tracts__A\d{4}xT\d{4}\.parquet$"),
        re.compile(r"^county_weights__A\d{4}__w\w+\.parquet$"),
    ],
    "measures": [
        re.compile(
            rf"^measures__A\d{{4}}(\(\d{{4}}\))?@{COC_BOUNDARY_TOKEN}"
            r"(xT\d{4})?\.parquet$"
        ),
        re.compile(r"^measures__metro__A\d{4}@D\w+(xT\d{4})?\.parquet$"),
        re.compile(r"^measures__msa__A\d{4}@M\w+(xT\d{4})?\.parquet$"),
        re.compile(r"^measures__metro__acs1__A\d{4}@D\w+\.parquet$"),
        re.compile(
            rf"^coc_urban_fraction__N\d{{4}}@{COC_BOUNDARY_TOKEN}"
            r"xU\d{4}xK\d{4}\.parquet$"
        ),
        re.compile(
            rf"^coc_urban_area_detail__N\d{{4}}@{COC_BOUNDARY_TOKEN}"
            r"xU\d{4}xK\d{4}\.parquet$"
        ),
    ],
    "zori": [
        re.compile(r"^zori__A\d{4}@B\d{4}xC\d{4}__w\w+\.parquet$"),
        re.compile(r"^zori_yearly__A\d{4}@B\d{4}xC\d{4}__w\w+__m\w+\.parquet$"),
        re.compile(r"^zori__\w+__Z\d{4}\.parquet$"),  # ingest files
        re.compile(r"^zori__metro__A\d{4}@D\w+xC\d{4}__w\w+\.parquet$"),
        re.compile(
            r"^zori__msa__Y\d{4}-\d{4}@M\w+xC\d{4}__w\w+__m\w+(__balanced)?\.parquet$"
        ),
    ],
    "pep": [
        re.compile(r"^pep_county__v\d{4}\.parquet$"),
        re.compile(r"^pep_county__v\d{4}__y\d{4}-\d{4}\.parquet$"),
        re.compile(r"^coc_pep__B\d{4}xC\d{4}__w\w+__\d{4}_\d{4}\.parquet$"),
        re.compile(r"^pep__metro__D\w+xC\d{4}__w\w+__\d{4}_\d{4}\.parquet$"),
        re.compile(r"^pep__msa__Y\d{4}@M\w+xC\d{4}__w\w+\.parquet$"),
    ],
    "pit": [
        re.compile(r"^pit__P\d{4}(@B\d{4})?\.parquet$"),
        re.compile(r"^pit__metro__P\d{4}@D\w+\.parquet$"),
        re.compile(r"^pit__msa__P\d{4}@M\w+xB\d{4}xC\d{4}\.parquet$"),
        re.compile(r"^pit_vintage__P\d{4}\.parquet$"),
        re.compile(r"^pit_vintage_registry\.parquet$"),
        re.compile(r"^pit_registry\.parquet$"),
    ],
    "hic": [
        re.compile(r"^hic__H\d{4}\.parquet$"),
    ],
    "panel": [
        re.compile(r"^panel__Y\d{4}-\d{4}@B\d{4}\.parquet$"),
        re.compile(r"^panel__county__Y\d{4}-\d{4}@C\d{4}\.parquet$"),
        re.compile(r"^panel__metro__Y\d{4}-\d{4}@D\w+\.parquet$"),
        re.compile(r"^panel__msa__Y\d{4}-\d{4}@M\w+\.parquet$"),
        re.compile(r"^panel__msa-coc__Y\d{4}-\d{4}@B\d{4}xM\w+\.parquet$"),
        re.compile(
            r"^panel__msa-rollup-\w+__Y\d{4}-\d{4}__basis-[\w-]+"
            r"@B\d{4}xM\w+xC\d{4}(xK\d{4})?(xN\d{4})?\.parquet$"
        ),
        # Sidecar files generated alongside panels
        re.compile(r"^panel__.+\.manifest\.json$"),
        re.compile(r"^panel__.+__diagnostics\.json$"),
    ],
    "metro": [
        re.compile(r"^metro_definitions__\w+\.parquet$"),
        re.compile(r"^metro_coc_membership__\w+\.parquet$"),
        re.compile(r"^metro_county_membership__\w+\.parquet$"),
        re.compile(r"^metro_universe__\w+\.parquet$"),
        re.compile(r"^metro_subset_membership__\w+xM\w+\.parquet$"),
        re.compile(r"^metro_boundaries__\w+xC\d{4}\.parquet$"),
    ],
    "msa": [
        re.compile(r"^msa_definitions__\w+\.parquet$"),
        re.compile(r"^msa_county_membership__\w+\.parquet$"),
        re.compile(r"^msa_boundaries__\w+\.parquet$"),
        re.compile(
            r"^msa_coc_coverage__Y\d{4}@B\d{4}xM\w+xC\d{4}__top\d+"
            r"__basis-(area|population|area-population)\.parquet$"
        ),
    ],
    "laus": [
        re.compile(r"^laus_metro__A\d{4}@D\w+\.parquet$"),
    ],
    "cpi": [
        re.compile(r"^cpi_u__Aall\.parquet$"),
        re.compile(r"^cpi_bulk__A\d{4}-\d{4}__[0-9a-f]{64}\.parquet$"),
    ],
    "prism": [
        re.compile(r"^prism_county_monthly__\w+__Y\d{4}M\d{2}@C\d{4}\.parquet$"),
    ],
    "medsl": [
        re.compile(r"^medsl_county_presidential_returns__Y\d{4}-\d{4}\.parquet$"),
        re.compile(r"^medsl_president_county__Y\d{4}-\d{4}@C\d{4}\.parquet$"),
    ],
    "vera": [
        re.compile(r"^vera_incarceration_county__Y\d{4}-\d{4}@C\d{4}\.parquet$"),
    ],
    "sanctuary": [
        re.compile(r"^sanctuary_msa_matches__D\d{8}xM\w+\.parquet$"),
        re.compile(r"^sanctuary_msa_panel__D\d{8}xM\w+\.parquet$"),
    ],
    "covariates": [
        re.compile(r"^covariate__[a-z0-9_]+__Y\d{4}-(?:\d{4}|ongoing)\.parquet$"),
        re.compile(r"^covariate_pairs__[a-z0-9_]+__Y\d{4}-(?:\d{4}|ongoing)\.parquet$"),
        re.compile(
            r"^covariate_panel__[a-z0-9_]+__Y\d{4}-(?:\d{4}|ongoing)"
            r"(?:@G(?:county|msa|state|coc)_R[0-9a-f]{16})?\.parquet$"
        ),
    ],
    "right_to_shelter": [
        re.compile(r"^right_to_shelter__baseline\.json$"),
        re.compile(r"^right_to_shelter__exceptions\.csv$"),
        re.compile(r"^right_to_shelter__substate_counties\.csv$"),
        re.compile(
            r"^right_to_shelter__county_weights__Y\d{4}-\d{4}__pep_v\d{4}_v\d{4}\.parquet$"
        ),
        # Recognize the retired annual source table if an older curated copy remains.
        re.compile(r"^right_to_shelter__jurisdiction_year\.csv$"),
        re.compile(
            r"^right_to_shelter__msa__Y\d{4}-\d{4}@M[\w-]+(?:__S[a-f0-9]{12})?\.parquet$"
        ),
        re.compile(
            r"^right_to_shelter__coc__Y\d{4}-\d{4}@B\d{4}(?:__S[a-f0-9]{12})?\.parquet$"
        ),
    ],
    "maps": [
        re.compile(r"^.+\.html$"),
    ],
}

# Files to always ignore everywhere
IGNORED_FILES: set[str] = {".DS_Store"}

# Patterns for files acceptable at the curated root level
IGNORED_ROOT_PATTERNS: list[re.Pattern[str]] = [
    re.compile(r"^\w+_registry\.parquet$"),  # any registry file
]


def validate_curated_layout(
    base_dir: Path | None = None,
) -> list[CuratedViolation]:
    """Validate the curated data directory for policy violations.

    Parameters
    ----------
    base_dir : Path or None
        Path to the curated data directory.  Defaults to ``data/curated``.

    Returns
    -------
    list[CuratedViolation]
        All detected violations, sorted by path.
    """
    if base_dir is None:
        base_dir = curated_root()

    violations: list[CuratedViolation] = []

    if not base_dir.is_dir():
        return violations

    for entry in sorted(base_dir.iterdir()):
        # --- Files at the curated root ---
        if not entry.is_dir():
            name = entry.name
            if name in IGNORED_FILES:
                continue
            if any(p.match(name) for p in IGNORED_ROOT_PATTERNS):
                continue
            violations.append(
                CuratedViolation(
                    path=entry,
                    category="non_canonical",
                    message=f"Unexpected file at curated root: {name}",
                )
            )
            continue

        # --- Subdirectories ---
        subdir_name = entry.name
        if subdir_name.startswith("."):
            continue
        if subdir_name in IGNORED_SUBDIRS:
            continue

        if subdir_name not in CURATED_SUBDIRS:
            violations.append(
                CuratedViolation(
                    path=entry,
                    category="unknown_subdir",
                    message=f"Unknown curated subdirectory: {subdir_name}",
                )
            )
            continue

        patterns = CANONICAL_PATTERNS.get(subdir_name, [])

        # Walk all items to detect nested paths and non-canonical names
        for item in sorted(entry.rglob("*")):
            if item.is_dir():
                # Flag any nested subdirectory (curated folders must be flat)
                rel = item.relative_to(entry)
                violations.append(
                    CuratedViolation(
                        path=item,
                        category="nested_path",
                        message=f"Nested directory under {subdir_name}/: {rel}",
                    )
                )
                continue

            rel = item.relative_to(entry)

            # Skip files in nested directories — parent dir violation covers them
            if len(rel.parts) > 1:
                continue

            name = item.name
            if name in IGNORED_FILES:
                continue

            # Check against canonical patterns
            if patterns and not any(p.match(name) for p in patterns):
                violations.append(
                    CuratedViolation(
                        path=item,
                        category="non_canonical",
                        message=f"Non-canonical filename in {subdir_name}/: {name}",
                    )
                )

    return violations
