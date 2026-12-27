# HHP-Lab

HHP-Lab is a Python toolkit and CLI for building analysis-ready homelessness panels from HUD Continuum of Care data, Census geography and population products, ACS measures, Zillow rent data, and a growing catalog of labor-market, housing, policy, climate, and health covariate sources.

Develop new studies in **HF-Analysis**. Keep reusable estimators, source
adapters, panel construction, package verification, examples and regression
fixtures here. For augmented MSA research, supply the study's shared directory
as `study_root` to `build_augmented_msa_recipe_inputs` and use `project_root`
for the data tree. The existing pilot scripts and curation records remain for
historical replay. HF-Publish stores approved releases and HF-Site renders
their verified findings.

The repository was renamed from CoC-Lab to HHP-Lab to better reflect the
current scope. Historical references to CoC-Lab are still preserved where they
describe legacy artifacts or documents, including the beads database/JSONL
files and historical files in `devdocs/`.

The project started as CoC boundary infrastructure, but it now supports three
analysis geography families:

- `coc`: HUD Continuum of Care geographies with explicit boundary vintages
- `metro`: canonical Census metro-universe geographies keyed by a `definition_version`, with optional subset-profile metadata layered on top
- `msa`: Census Metropolitan Statistical Areas keyed by 5-digit CBSA/MSA identifiers plus a delineation `definition_version`

The current metro-universe implementation uses official Census delineations
such as `census_msa_2023` as the canonical `metro` surface. The 25 Glynn/Fox
metros from *Dynamics of Homelessness in Urban America* now live as a subset
profile (`glynn_fox` / `glynn_fox_v1`) over that universe. The `msa` surface
remains separate and uses the same official delineations keyed explicitly as
MSAs / CBSAs.

For general metro research, default to frozen Census MSA/CoC
population-overlap sites and aggregate whole-CoC PIT/HIC outcomes using the
saved memberships. Keep MSA-native covariates keyed to the same Census
delineation and disclose the remaining footprint mismatch. Restrict the
Glynn/Fox geography/subset to analyses directly examining or reproducing
Glynn/Fox. Fractional CoC-to-MSA allocation is an explicit alternative method,
not the default overlap-site design.

Full operational documentation lives in [HHP-Lab-manual/HHP-Lab-Manual.md](HHP-Lab-manual/HHP-Lab-Manual.md).

The [shelter-capacity curation ledger](recipes/site-inputs/shelter-capacity-curation/README.md)
records the CoC-by-CoC review, sample membership, and sources for the shelter-capacity study.

## What HHP-Lab Does

- Ingests curated source data for CoC boundaries, Census geometry (TIGER, NHGIS, urban areas, blocks), ACS 5-year and 1-year estimates, PEP, PIT, HIC, ZORI, BLS labor-market series, and a registry of external covariate sources
- Builds tract-to-CoC, county-to-CoC, and CoC-to-MSA crosswalks
- Aggregates source inputs into analysis-ready outputs at CoC, metro, and MSA geographies
- Assembles panel datasets across years with provenance metadata embedded in parquet artifacts
- Supports recipe-driven panel builds, reproducible Results studies, export bundles, curated-layout validation, and machine-readable CLI output for automation

## Package Boundaries

Source-owned aggregation code lives with its provider package, such as
`hhplab.sources.census.acs`, `hhplab.sources.census.pep`, `hhplab.sources.hud.pit`, and
`hhplab.sources.zori`. The
`hhplab.measures` package is intentionally narrower: it is a compatibility
facade for legacy ACS measure imports plus the home for reusable
crosswalk/measure attribution diagnostics used by CLI commands and tests. New
source-specific aggregation helpers should not be added there.

## Supported Inputs

HHP-Lab supports every source below regardless of whether it has proven
statistically significant in homelessness models — the package's job is to
make sources available and reproducible, not to pre-filter them.

### Core panel sources

| Provider | Product | Native geometry | Coverage |
| --- | --- | --- | --- |
| HUD | PIT (point-in-time counts) | CoC | 2007-ongoing |
| HUD | HIC (housing inventory counts) | CoC | 2007-ongoing |
| Census | ACS 5-year estimates | tract | 2009-ongoing |
| Census | ACS 1-year detailed tables | metro (CBSA) and county | 2005-ongoing |
| Census | PEP population estimates | county | 2010-ongoing |
| Zillow | ZORI rent index | county | 2015-ongoing |

### Labor market and prices

| Provider | Product | Native geometry | Coverage |
| --- | --- | --- | --- |
| BLS | LAUS annual-average labor force / unemployment | metro (CBSA) | annual averages via BLS API |
| BLS | CPI-U all items (`bls/cpi_u_all_items`) | U.S. city average | annual averages via BLS API |
| BLS | CPI-U rent of primary residence (`bls/cpi_u_local_rent`) | local CPI area | registered source, coverage varies by area |

Use `hhplab list sources --json` to inspect coverage. The national inflation
recipe still uses `bls/cpi_u`. Its unadjusted series `CUUR0000SA0` reports
annual averages as `M13`. Local unadjusted `CUUS…SEHA` series use `S03`.
Use `hhplab ingest cpi-bulk` to extract pinned annual observations offline.
See [the bulk example and dated area matching](docs/bls-cpi-geography.md).
Check both endpoint years before treating a local index as comparable
across a boundary change. The [metro Results example](recipes/metro-cpi-rent-results.yaml)
uses `panel_policy.cpi_changes` with an explicit legacy proxy comparison.

For retained files from `https://downloadt.bls.gov/pub/time.series/cu/`,
`hhplab.sources.bls.cpi.acquisition.register_cpi_download` records the
original filename, SHA-256, download time, vintage and selected series.
Pass only series verified against the download. A single file can support
both products. Results keeps separate credits for them and flags conflicting
acquisition records for review.

### Registered covariate sources

These are declared in `hhplab/covariates/catalog.py` and discoverable with
`hhplab list covariates`. Each spec carries its canonical schema, native
geography, coverage window, and aggregation rules.

Read `output_path` and `skipped_existing_output` from
`hhplab aggregate covariate --json`. County panels and requests that
would collide with an existing artifact use an `@G<geography>_R<digest>`
suffix. The digest identifies the request. Reuse also requires matching
embedded provenance, including the exact years and coverage options.
An older file without that evidence stays in place. For a refreshed panel,
pass the returned path to consumers that accept an explicit input.

| Source id | Provider | Product | Native geometry | Coverage |
| --- | --- | --- | --- | --- |
| `ca_cde_homeless_enrollment` | California Department of Education | homeless student enrollment by dwelling type and cumulative enrollment | California county | 2019–20 onward |
| `eviction_lab` | Eviction Lab | eviction filings and rates | county | 2000-ongoing |
| `census_bps` | Census | Building Permits Survey | county | 1980-ongoing |
| `hud_fmr` | HUD | Fair Market Rents | county | 2000-ongoing |
| `hud_psh` | HUD | Picture of Subsidized Households | county | 2000-ongoing |
| `hud_spm` | HUD | System Performance Measures | CoC | 2015-ongoing |
| `kff_medicaid_expansion` | KFF | Medicaid expansion status | state | 2014-ongoing |
| `prism_tmin_january` | PRISM | January minimum temperature | county | 1895-ongoing |
| `mpi_unauthorized_immigrants` | Migration Policy Institute | unauthorized immigrant estimates | county | 2023 snapshot |
| `irs_soi_migration` | IRS | county-to-county migration flows | county | 2011-ongoing (~2-year lag) |

For MPI metro analysis, use rows with `mpi_coverage_complete=true`. The two
estimate columns stay null when the contributing counties do not cover the
target metro exactly. `coverage_ratio` measures the fraction of member counties
covered. `mpi_covered_county_fips` lists them. Carrying the 2023 snapshot
forward to a later panel year does not change the estimate year.

The [MPI workbook](https://www.migrationpolicy.org/research/unauthorized-immigrants-us-2025-fact-sheet)
limits its five Massachusetts metro rows to the in-state portion of the
[2013 OMB definitions](https://obamawhitehouse.archives.gov/sites/default/files/omb/bulletins/2013/b-13-01.pdf)
(county sheet, note `++`). Under the 2023 definitions, Barnstable Town and
Worcester match. Boston and Providence need additional counties. Springfield's
source footprint includes Hampshire County, outside the target. The suburban
Denver group includes parts of counties (note `+`) and is excluded.
Rebuild older MPI metro caches in a fresh output directory before analysis.

For California, stage the [CDE annual files](https://www.cde.ca.gov/ds/ad/fileshse.asp)
under their original names, such as `hse2324.txt`. Pass one file or its directory.

```sh
hhplab ingest covariate --source ca_cde_homeless_enrollment --raw-path /path/to/cde --json
```

The 2023–24 school year maps to `year=2024`. Select `reporting_category=TA`
for county totals. Other categories overlap, so direct MSA aggregation is
disabled. Suppressed cells stay null and carry a per-measure suppression flag.

### Other curated sources

| Provider | Product | Native geometry | Coverage |
| --- | --- | --- | --- |
| MEDSL | county presidential election returns | county | presidential years 2000-2024 |
| Vera Institute | incarceration trends (jail and prison) | county | jail 1970-2026, prison through 2019 |
| CDC | provisional drug overdose deaths (VSRR), with MSA rollup | county | provisional monthly series |
| DOJ | sanctuary jurisdiction designations, matched to MSAs with population-weighted exposure | city/county to MSA | current designation snapshot |

### Geometry and denominator inputs

CoC boundaries (HUD Exchange / HUD Open Data), TIGER tracts and counties,
NHGIS historical shapefiles, Census tract relationship files (2010-2020),
urban-area geometry, MSA boundary polygons, decennial tract population
denominators, and PL 94-171 block populations.

Important temporal rules:

- ACS vintage for PIT year `Y` is typically `Y-1`
- ACS tract geography follows decennial vintages: 2000-era, 2010-era, then 2020-era
- HIC is annual CoC-native inventory data aligned to the same January survey year as PIT counts
- ZORI support starts in January 2015, so metro panels that require rent data cannot cover 2011-2014 with the current curated Zillow artifact
- IRS SOI migration years refer to the later filing year of each flow pair
- A year outside a source's coverage window means the data does not exist upstream — it is not a build failure

## Installation

HHP-Lab targets Python 3.12+.

```bash
uv sync --extra dev
uv run hhplab --help
```

Ingest commands that call the Census API require a free API key: get one at
<https://api.census.gov/data/key_signup.html> and export it as
`CENSUS_API_KEY` (some commands also accept `--api-key`).

## CLI Highlights

Common entry points:

- `hhplab build recipe --recipe <file>`: the production panel build workflow (validation and preflight included)
- `hhplab results check --recipe <file> --json` and `hhplab results run --recipe <file> --json`: check and run a RecipeV2 Results study
- `hhplab results verify <bundle> --json`: verify a portable Results bundle
- `hhplab results history --json`: inspect RecipeV2 run history
- `hhplab reference ledger list` and `hhplab reference ledger show --manifest <file>`: inspect historical panel manifest sidecars
- `hhplab reference iv-ar`: run a custom Anderson–Rubin grid with `--grid-min`, `--grid-max`, and `--grid-step`
- `hhplab reference correlate`: run partial correlations with `--partial-controls COL[,COL]`
- `hhplab reference regress`: use only for `--standardize predictors|all`, permutation inference, or term-specific wild-cluster inference with `--inference-terms`; use Results for general wild-cluster inference
- `hhplab status --json`: scan curated assets, recipe outputs, and prerequisite gaps
- `hhplab aggregate {acs|pit|pep|zori|covariate|cdc-overdose|coc-measure}`: produce standalone aggregate artifacts at CoC or MSA geography
- `hhplab panel`: inspect built panel parquet files; `panel enrich` is a low-level explicit join utility
- `hhplab build recipe-preflight --recipe <file> --json`: readiness report without execution
- `hhplab build recipe-plan --recipe <file> --json`: inspect the resolved task graph while authoring/debugging
- `hhplab generate {sanctuary-msa|sanctuary-msa-panel}`: build DOJ sanctuary MSA covariates
- `hhplab validate curated-layout`: check naming and layout policy
- `hhplab list curated`: discover curated data assets
- `hhplab list covariates`: list registered external covariate source specs
- `hhplab list acs-variables`: list supported ACS tables and output columns by ingest path

Automation features:

- Most inventory and planning commands support `--json`
- `hhplab --non-interactive ...` and `HHPLAB_NON_INTERACTIVE=1` disable prompts
- `hhplab agents` prints the geography/year matching rules used by the project
- `hhplab build recipe` and `hhplab build recipe-export` accept
  `--asset-store-root` and `--output-root` overrides

## Storage Roots

HHP-Lab now resolves canonical data locations from configurable storage roots.
Resolution precedence is:

- CLI flags: `--asset-store-root`, `--output-root`
- Environment: `HHPLAB_ASSET_STORE_ROOT`, `HHPLAB_OUTPUT_ROOT`
- Repo config: `hhplab.yaml`
- User config: `~/.config/hhplab/config.yaml`
- Built-in defaults

Built-in defaults preserve the historical layout:

- `asset_store_root = <project_root>/data`
- `output_root = <project_root>/outputs`

This checkout sets `output_root` to `~/HHP-Output` and leaves the asset store
to your local configuration. To use an existing store, set
`asset_store_root: ~/Data/hhplab` in `~/.config/hhplab/config.yaml` or export
`HHPLAB_ASSET_STORE_ROOT` with your store's path.

Git ignores both a local `data/` directory and a `data` symlink. Some older
scripts read `data/` directly. If you use those scripts with an external
store and the checkout has no `data` entry, link the same store from the
repository root, for example with `ln -s "$HOME/Data/hhplab" data`.
If you used the former tracked link to `/data/hhplab`, recreate that link
locally after updating or configure that path in your user settings.

Relative paths are resolved by source:

- CLI flags and environment variables are relative to the current working directory
- `hhplab.yaml` values are relative to the repo root
- `~/.config/hhplab/config.yaml` values are relative to `~/.config/hhplab/`

Internal curated assets resolve under `asset_store_root/curated/...`. Recipe
panels and their manifest sidecars resolve under `output_root/`.

## Quick Start

Recipe-driven builds are the production panel orchestration workflow.

Human path:

```bash
uv run hhplab build recipe --recipe recipes/metro25-glynnfox.yaml
```

Automation / CI path:

```bash
uv run hhplab status --json
uv run hhplab build recipe-preflight --recipe recipes/metro25-glynnfox.yaml --json
uv run hhplab build recipe --recipe recipes/metro25-glynnfox.yaml --json
```

Optional task-graph inspection while authoring/debugging:

```bash
uv run hhplab build recipe-plan --recipe recipes/metro25-glynnfox.yaml --json
```

Most recipe builds consume curated source artifacts directly. Use the
`aggregate` command group only when you want standalone CoC aggregate
artifacts or when a specific recipe explicitly points at those outputs.

The CoC PIT/HIC walkthrough uses the existing curated PIT vintage
`data/curated/pit/pit_vintage__P2024.parquet`, the HIC year file
`data/curated/hic/hic__H2024.parquet`, and 2024 HUD CoC boundary geometry.
Confirm these files are available before running the recipe. It builds one
2024 CoC panel, reports `n`, mean, and median for `pit_sheltered` and
`hic_total_beds`, then computes their Pearson correlation. It contains no
controls or regression.

For a reproducible Results run, check and run the RecipeV2 file, inspect run
history, then verify the emitted bundle:

```bash
uv run hhplab results check --recipe recipes/coc-pit-hic-results.yaml --json
uv run hhplab results run --recipe recipes/coc-pit-hic-results.yaml --json
uv run hhplab results history --json
uv run hhplab results verify /path/to/bundle --json
```

Use the [CoC PIT/HIC example](recipes/coc-pit-hic-results.yaml) as a starting
point. To migrate a regression, specify its panel input, outcome, predictors, controls,
fixed effects, sample, and inference settings under `panels`, `sample_groups`,
and a regression entry in `analyses`. Add or confirm source datasets and build
pipelines, then check and run that recipe. The larger
[`shelter-capacity-results.yaml`](recipes/examples/shelter-capacity-results.yaml)
example shows a complete RecipeV2 document with unresolved study parameters.

For retained historical studies, use the [workflow lookup](docs/reference-study-workflows.md)
to identify the documented study and the [private replay procedure](docs/historical-comparison.md)
to reproduce and compare it. For supported new analyses, use
`hhplab results check --recipe <file> --json` followed by
`hhplab results run --recipe <file> --json`.

The standalone aggregate and panel commands remain useful for source
prerequisites, inspection, and explicit debugging operations. They do not
replace the recipe workflow for a production panel build.

## Legacy CLI Migration

Named build orchestration and the direct `analyze` CLI have been retired.
RecipeV2 studies use `results check` and `results run`. Historical workflow
names remain in the lookup documentation, with private replay steps in the
historical comparison guide. The `reference` command remains for panel
manifests and specialized methods outside recipe support.

- Use `hhplab build recipe --recipe <file>` as the single end-to-end build entrypoint.
- Use `hhplab build recipe-preflight --recipe <file> --json` as the no-execute readiness gate.
- Use `hhplab build recipe-plan --recipe <file> --json` only to inspect resolved tasks while authoring or debugging.
- Use `hhplab results check --recipe <file> --json`, then `hhplab results run --recipe <file> --json`, for RecipeV2 studies. Verify the resulting bundle with `hhplab results verify <bundle> --json`.
- Use [the historical workflow lookup](docs/reference-study-workflows.md) and [private replay guide](docs/historical-comparison.md) for retained study reproduction.
- Use RecipeV2 for supported correlations, including Pearson partial controls. Reserve `hhplab reference correlate` for historical partial-control comparisons and `reference regress` for exceptional standardization or inference settings.
- Use low-level commands such as `ingest`, `generate xwalks`, and `aggregate` only to materialize curated prerequisites or standalone debug artifacts.

If you previously used legacy commands/flags:

- `hhplab status --builds-dir ...` -> `hhplab status --output-root ...`
- `hhplab aggregate <dataset> --build <name>` -> `hhplab aggregate <dataset> --years <spec>`
- `hhplab generate xwalks --build <name>` -> `hhplab generate xwalks --boundary <year> --tracts <year>`

Recipe outputs now live under `output_root/<recipe-name>/`. Curated prerequisite
artifacts continue to live under `asset_store_root/curated/`.

Bead IDs are the one intentional exception to the rename: issue tracking
remains in the historical `coclab-*` namespace. Existing bead slugs are not
migrated, and new beads should continue using the same `coclab-*` prefix.

## Analysis Geography Support

Use the three geography families differently:

| Geography | Choose it when | Primary identifier | Common artifact family |
| --- | --- | --- | --- |
| `coc` | You want official HUD CoC units with explicit boundary vintages. | `coc_id` | `coc__B...`, `panel__Y...@B...` |
| `metro` | You want the canonical Census metro universe, optionally filtered to a named subset profile such as Glynn/Fox. | `metro_id` + `definition_version` | `metro_universe__...`, `metro_subset_membership__...`, `panel__metro__...` |
| `msa` | You want official Census MSAs / CBSAs. | `msa_id` + `definition_version` | `msa_definitions__...`, `pit__msa__...`, `panel__msa__...` |

`metro` and `msa` are intentionally separate. Use `metro` when you want the
project's metro analysis surface, either as the full canonical universe or as a
declared subset profile over that universe. Use `msa` when you want official
Census MSA / CBSA outputs keyed directly by `msa_id`. Do not treat one as a
renamed version of the other.

For new metro recipes:

- Use `geometry: { type: metro, source: census_msa_2023 }` for the full
  canonical metro universe.
- Add `subset_profile: glynn_fox` and
  `subset_profile_definition_version: glynn_fox_v1` when you want the
  historical 25-metro slice for analysis directly examining Glynn/Fox.
- Treat legacy `geometry: { type: metro, source: glynn_fox_v1 }` as a
  compatibility shim. Runtime execution resolves it through the canonical metro
  universe plus the Glynn/Fox subset profile, but contributors should prefer
  the explicit subset form in new docs and recipes.

Remaining compatibility shims are intentionally narrow:

- legacy metro recipe inputs may still use `source: glynn_fox_v1`
- legacy metro artifact families such as `metro_definitions__glynn_fox_v1` and
  `metro_county_membership__glynn_fox_v1` still exist for regression coverage
  and migration safety

Python import compatibility follows the same rule. Repository-owned code uses
the canonical paths below; the old paths remain supported for the `0.x` release
series so existing notebooks and downstream packages have a defined migration
window.

| Transitional import | Canonical import |
| --- | --- |
| `hhplab.analysis_geo` | `hhplab.geographies.analysis` |
| `hhplab.sources.census.census.api` | `hhplab.sources.census.api` |
| `hhplab.sources.census.census.ingest.{decennial_tract_population,pl_block_population}` | `hhplab.sources.census.ingest.{decennial_tract_population,pl_block_population}` |
| `hhplab.sources.census.census.ingest.{tiger_blocks,tiger_counties,tiger_tracts,tract_relationship,urban_areas}` | `hhplab.geographies.boundaries.census.ingest.{tiger_blocks,tiger_counties,tiger_tracts,tract_relationship,urban_areas}` |
| `hhplab.sources.hud.hud.{exchange_gis,opendata_arcgis}` | `hhplab.geographies.boundaries.hud.{exchange_gis,opendata_arcgis}` |
| `hhplab.sources.medsl.medsl.{ingest,materialize}` | `hhplab.sources.medsl.{ingest,materialize}` |

The transitional modules preserve historical monkeypatch seams as well as
imports. Remove them only in a post-`0.x` breaking release, after release notes
announce the change and compatibility tests show no repository-owned consumers.

Removal path:

- keep the shim while committed recipes, examples, and downstream users still
  depend on the legacy form
- prove parity between legacy Glynn/Fox outputs and explicit subset-derived
  canonical outputs in regression tests
- drop the legacy syntax only after the committed recipes and migration docs no
  longer require it

The repository includes committed examples for all three surfaces under
[recipes/examples](recipes/examples/README.md). For the MSA-specific workflow,
see [background/msa_geography.md](background/msa_geography.md) and
[recipes/examples/msa-census-pit-acs-pep-2020-2021.yaml](recipes/examples/msa-census-pit-acs-pep-2020-2021.yaml).

## Map Targets

Recipe targets can emit `map` artifacts in addition to panel-style outputs.
Declare `outputs: [map]` and provide a `map_spec` with one or more overlay
layers:

```yaml
targets:
  - id: coc_map
    geometry: { type: coc, vintage: 2025 }
    outputs: [map]
    map_spec:
      layers:
        - geometry: { type: coc, vintage: 2025 }
          selector_ids: [CO-500]
          label: Primary CoC
          tooltip_fields: [coc_id, coc_name]
          style_mode: distinct
```

Set `style_mode: distinct` when you want the renderer to assign deterministic
per-feature colors within a single layer so adjacent CoCs or multiple selected
MSAs can be told apart visually. Omit it, or use `style_mode: uniform`, when
one shared layer style is preferable.

Map layer prerequisites are geometry-specific:

- `coc`: curated CoC boundaries for the requested boundary vintage, for example
  `hhplab ingest boundaries --source hud_exchange --vintage 2025`
- `msa`: official MSA boundary polygons for the requested definition version and
  county geometry year, for example
  `hhplab ingest msa-boundaries --definition-version census_msa_2023 --year 2023`
- `metro`: generated metro boundary polygons for the requested definition version
  and county geometry vintage, for example
  `hhplab generate metro-boundaries --definition-version glynn_fox_v1 --counties 2025`

Run `uv run hhplab build recipe-preflight --recipe <file> --json` before
execution to surface missing map boundary artifacts with exact remediation
commands.

## Check a HUD workbook against an archive

For PIT or HIC, use a new receipt path and the workbook link from the
[HUD AHAR data page](https://www.huduser.gov/portal/datasets/ahar.html).
This example checks a 2024 HIC workbook and writes the curated result
under a fresh asset store. The archived input stays in place.

```bash
file=2007-2024-HIC-Counts-by-CoC.xlsx
archive="$(realpath "data/raw/hic/2024/$file")"
out=$(mktemp -d)
url="https://www.huduser.gov/portal/sites/default/files/xls/$file"
python -m hhplab.sources.hud.retrieval --source-type hic \
  --url "$url" --archive "$archive" --receipt "$out/receipt.json"
mkdir -p "$out/data/raw/hic/2024"
ln -s "$archive" "$out/data/raw/hic/2024/$file"
HHPLAB_ASSET_STORE_ROOT="$out/data" hhplab ingest hic --year 2024 \
  --parse-only --receipt "$out/receipt.json" --json
```

If HUD requires a browser, save a fresh copy separately. Add
`--manual-file "$fresh" --verified-at "$utc"` to the verification command,
using the actual time of that download in UTC (ISO 8601). Use
`--downloaded-at` only with evidence of the original download time. A
matching SHA-256 establishes a new verified access date. Leave an unknown
original date empty. On a mismatch, keep both versions and investigate
before using either as a replacement. For PIT, use `--source-type pit` and
retain the receipt with the research evidence.

HIC ingestion records the source reference on each row. JSON output and
Parquet metadata distinguish a new download (`downloaded`), a matching
receipt (`verified`), a URL inferred from the resolved filename (`inferred`)
and an unidentified local file (`local`). The observation year selects the
worksheet. The workbook vintage determines the reference, including when
several years point to one cumulative file. HUD's 2018 and 2019 workbooks
use `Housing-Inventory-Count` in place of `HIC-Counts` in their URLs.

## Project Layout

- `hhplab/`: Python package and CLI implementation
- `recipes/`: committed example recipes, including Glynn/Fox metro panel builds
- `tests/`: regression coverage for CLI, aggregation, panel assembly, recipes, and metro logic
- `HHP-Lab-manual/`: the full project manual
- `data/`: default local asset store when built-in storage-root defaults are used
- [Results specification archive](docs/archive/results-specs/README.md) lists earlier drafts and links to the current specifications.
- [Architecture snapshot from October 20, 2026](docs/archive/codebase-structure-2026-10-20.md) describes revision `900a29f`. Its relative links assume the original location at `docs/codebase-structure.md`.

## Development

Run the full test suite with:

```bash
uv run --extra dev pytest
```

## License

Copyright (c) 2026, Matt McConnell

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

At least one dependency used within HHP-Lab is subject to its own license terms.
