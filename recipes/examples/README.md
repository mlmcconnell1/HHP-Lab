# Example Recipes

These recipes are intended to be runnable, high-signal examples for future
users. Together they cover the current recipe surface:

- CoC, metro, and MSA targets
- PIT, ACS5 tract inputs, PEP county inputs, ZORI county inputs, ACS1 metro
  inputs, and MEDSL presidential county inputs
- PRISM county temperature inputs
- Identity and aggregate resampling
- CoC crosswalks and generated metro/MSA transforms
- Recipe-native map outputs with layered CoC / MSA / metro overlays
- Recipe-native containment outputs for MSA-to-CoC and CoC-to-county candidate lists
- MSA-CoC containment panels at `msa_id x coc_id x year` grain
- CoC-to-MSA fractional rollups at `msa_id x year` grain
- `file_set`-driven year/geometry switching
- Point-in-time and calendar-mean temporal filters
- ACS1/ACS5 small-area estimation (SAE) recipe planning and preflight

## Canonical Urban-Fraction Recipes

The repository root includes two canonical selector recipes:

- `recipes/coc-urban-fraction-gte-95-2020.yaml`
- `recipes/coc-urban-fraction-gte-99-2020.yaml`

Both recipes build one 2020 row per selected CoC and write to the configured
output root, which defaults to `../HHP-Data` in `hhplab.yaml`. They request
recipe-native primary MSA annotations through `panel_policy.primary_msa`, so
no post-run MSA join is needed.

Required curated inputs:

- 2020 CoC boundaries:
  `hhplab ingest boundaries --source hud_exchange --vintage 2020`
- 2023 county geometry:
  `hhplab ingest tiger --year 2023 --type counties`
- Census MSA 2023 definitions and county membership:
  `hhplab generate msa --definition-version census_msa_2023`
- 2020 CoC-to-MSA area crosswalk:
  `hhplab generate msa-xwalk --boundary 2020 --definition-version census_msa_2023 --counties 2023`
- 2020 decennial tract population denominators for population-basis primary MSA selection:
  `hhplab ingest decennial-tracts --decennial 2020 --tracts 2020`
- 2020 CoC urban-fraction measure:
  `hhplab build urban-fraction --boundary 2020 --decennial 2020 --urban-area-vintage 2020 --block-vintage 2020`

Run preflight before execution:

```bash
HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-preflight \
  --recipe recipes/coc-urban-fraction-gte-95-2020.yaml --json

HHPLAB_NON_INTERACTIVE=1 hhplab build recipe \
  --recipe recipes/coc-urban-fraction-gte-95-2020.yaml --json
```

Primary MSA output fields:

| Column | Meaning |
|--------|---------|
| `primary_msa_id` | Selected Census MSA / CBSA code, or null when no MSA overlaps the CoC. |
| `primary_msa_name` | Display name from the requested MSA definition version. |
| `primary_msa_population` | Selected MSA population when population-basis overlap is used; null for area-basis selection. |
| `primary_msa_overlap_basis` | Basis used to select the MSA; `gte_95` uses 2020 decennial tract population and `gte_99` uses area. |
| `primary_msa_coc_contained_percent` | Percent of the CoC overlap basis contained by the selected MSA. |
| `primary_msa_covered_by_coc_percent` | Percent of the selected MSA overlap basis covered by the CoC. |

## Cohort-Style Examples

The current recipe DSL builds a target geography and time span, but it does not
yet have a first-class selector for ranked cohorts like "top 50 CoCs by 2021
population." Use the base recipes below to build the panel, then rank and slice
the output downstream.

- Requested idea: top 50 CoCs by population with ACS income and ZORI, 2015-2021
  Use `coc-base-pit-acs-zori-2016-2021.yaml`, then filter the built panel on
  `year == 2021` and keep the 50 largest `population` values.
- Requested idea: 25 smallest metros with at least 1M population and ACS income, 2019-2025
  Use `metro-glynnfox-acs-income-2019-2025.yaml`. That example still uses the
  historical Glynn/Fox cohort, which is now a subset profile over the canonical
  metro universe, so downstream ranking happens after the panel is built.

## Recipes

## Frozen augmented MSA roster map

[`../augmented-msa-roster-map-v1.yaml`](../augmented-msa-roster-map-v1.yaml)
renders four explicit `area_id` values from the frozen augmented MSA v1
roster: Denver, Houston, Miami, and Seattle. They have accepted pairs in the
released study ledger. This lightweight recipe example is separate from the
98-area study atlas. Its map layer reads the roster's area geometry GeoParquet
directly; set `geometry.source` to that artifact's path on your machine before
running the recipe. The checked-in path points to the shared December 1, 2026
roster release used for this map.

```bash
HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-preflight \
  --recipe recipes/augmented-msa-roster-map-v1.yaml --json
HHPLAB_NON_INTERACTIVE=1 hhplab build recipe \
  --recipe recipes/augmented-msa-roster-map-v1.yaml --json
```

## Outcome-free MSA/CoC site exploration

[`../msa-coc-overlap-sites-2024.yaml`](../msa-coc-overlap-sites-2024.yaml)
compares 90%, 95%, and 99% two-way population overlap using the full MSA
universe, 2024 CoC boundaries, 2023 MSA/county definitions, and 2020 census
block population. It reads the existing block-population crosswalk and does
not ingest or allocate PIT/HIC or other outcomes.

For each threshold, first select whole CoCs whose population containment in
an MSA meets the threshold. Then require the selected CoCs' combined
intersection population to cover that fraction of the MSA population.
Memberships of rejected sites remain available for inspection. CoC type
labels are provisional classifications from names and do not affect selection.

```bash
HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-preflight --recipe recipes/msa-coc-overlap-sites-2024.yaml --json
HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-plan --recipe recipes/msa-coc-overlap-sites-2024.yaml --json
HHPLAB_NON_INTERACTIVE=1 hhplab build recipe --recipe recipes/msa-coc-overlap-sites-2024.yaml --json
```

The plan reports paths under the configured output root for:

- `msa_coc_sites__overlap_samples.parquet` and CSV: all candidate MSAs at
  each threshold, population, selected CoC count, coverage, spillover,
  eligibility, and failure reason.
- `msa_coc_memberships__overlap_samples.parquet` and CSV: selected whole-CoC
  memberships, their overlap shares, and site eligibility.
- `msa_coc_summary__overlap_samples.json`: sample and unique-CoC counts,
  total eligible MSA population, CoC name classifications, exclusion counts,
  and minimum/median/maximum population, membership count, coverage, and spillover.

Parquet files carry provenance; the site manifest fingerprints input files.
Missing crosswalk sites remain in the candidate denominator. Missing block
population or materially excessive population coverage disqualifies a site.
The crosswalk apportions population within split blocks; it does not locate
individual people. Small geometric excesses up to 0.1 percentage point are
tolerated, while larger inconsistencies are rejected or flagged. Reference
population is 2020, even though the boundary snapshot is 2024. Historical
CoC boundary comparability remains a separate check before using outcomes.

## RecipeV2 Results Example

The [shelter-capacity curation ledger](../site-inputs/shelter-capacity-curation/README.md)
records the working sample's CoC-year decisions, pair membership, and data caveats.

`shelter-capacity-results.yaml` preserves the historical 99% overlap design
for testing. Source coverage gaps led us to choose augmented MSAs for
publication. The example records the shelter-capacity results workflow
from §10 of `docs/results-recipe-spec_2.md`, using HUD's canonical combined
`hic_shelter_year_round_beds` measure for ES + TH + SH capacity. This aggregate
is required for 2010–2013, when the curated HIC inputs contain the combined
total but zero-filled component columns. For 2013, the HIC parser removes RRH
from HUD's combined ES/TH/RRH/SH source field before writing this shelter
aggregate. The recipe retains 2010 baselines, the 2021 mask, annual and
biennial changes, and the planned variants. This example uses the frozen
Census MSA/CoC population-overlap site structure: select whole CoCs from saved
memberships and sum their PIT/HIC counts, rather than fractionally allocate
those outcomes into MSAs. Supporting pipelines build Census-MSA covariates
and CoC PIT/HIC outcomes separately. The recipe binds annual right-to-shelter
(RTS) inputs at both geographies. It leaves five parameters unresolved,
`delta_theta`, `delta_slope`, `fit_threshold`, `fit_floor` and
`coc_unemployment_source`. Run `hhplab results check --recipe
recipes/examples/shelter-capacity-results.yaml --readiness --json` from the
repository root to see them. These errors block locking and execution.

The CBSA LAUS, PEP, and ACS5 inputs currently cover panel years 2015–2023,
while the study range is 2010–2024. ACS tract vintages follow the ACS data
year (panel year minus one): panel year 2020 uses ACS 2019 on 2010 tracts, and
panel year 2021 uses ACS 2020 on 2020 tracts.
The bound [boundary evidence](../site-inputs/coc-boundary-compatibility-shelter-capacity.json)
covers only 2024. No year therefore has both reviewed site outcomes and the
declared metro covariates. The CoC pipeline supplies PIT, HIC and RTS. It
omits population, unemployment rate and median gross rent needed by
`coc_geography`. Filling the five parameters alone cannot fix these gaps.
The example declares no findings. See the [Phase 1 review](../../docs/results-phase-1-acceptance.md)
for the source audit and study decision.

Prebuilt RTS tables now have a native `hhplab/right_to_shelter` dataset
adapter. Declare an exact source path/file set, year coverage, canonical
`geo_id`/`year` columns, and matching Census MSA or dated CoC geometry; use
identity resampling and a geography/year join. Their source caveats survive
the supported v1 preparation path into v2 output notes without redeclaration.
Annotated aggregation, interpolation and source-year reassignment remain
explicitly unsupported. Retain the provisional baseline and geographic
coverage caveats when interpreting the annual flags.

Run the offline RecipeV2 integration acceptance suite with:

```bash
.venv/bin/pytest -q tests/test_results_integration.py
```

- `coc-base-pit-acs-zori-2016-2021.yaml`
  National CoC base panel for downstream top-N slicing. Includes PIT, PEP,
  lagged ACS5 demographics, and January ZORI.
- `coc-pit-density-2015-2024.yaml`
  National CoC PIT panel with CoC names plus density derived from lagged ACS5
  total population and curated CoC boundaries.
- `coc-pit-hic-2010-2024.yaml`
  National CoC PIT panel joined to HUD HIC inventory measures. It requests
  ES/TH/SH/RRH/PSH/OPH year-round bed columns, a shelter-only ES+TH+SH total,
  the explicit all-program `hic_total_beds`, and `hic_total_units`. Requires
  parsed `data/curated/hic/hic__H<YEAR>.parquet` artifacts for 2010-2024.
- `coc-sae-acs1-2023.yaml`
  One-year CoC SAE example that allocates ACS1 county components through ACS5
  tract distribution supports. It requests labor-force, rent-burden, and
  distribution-derived median/quintile outputs with diagnostics.
- `coc-pep-zori-calendar-2020-2024.yaml`
  County-driven CoC panel using PEP population plus calendar-mean ZORI.
- `county-medsl-pep-2024.yaml`
  County-native 2024 panel joining MEDSL presidential vote counts and derived
  vote shares/ratios to PEP county population. It keeps the source county grain
  and demonstrates count-first political leaning derivation.
- `coc-msa-prism-tmin-january-2024.yaml`
  County-driven PRISM example that aggregates January minimum temperature to
  both CoCs and Census MSAs with `weighted_mean`. See
  `devdocs/prism_county_workflow.md` for the raw ingest and county
  materialization commands.
- `coc-county-containment-los-angeles-2025.yaml`
  Containment-only recipe that writes counties whose 2023 geometry is at least
  50 percent contained by the selected 2025 Los Angeles CoC boundary.
- `metro-glynnfox-acs-income-2019-2025.yaml`
  ACS-only metro panel for the 25 Glynn/Fox metros. Treat this as a
  compatibility-profile example over the canonical metro universe. Good for
  long ACS-only spans that extend beyond PIT coverage.
- `metro-glynnfox-pit-acs-pep-zori-2016-2024.yaml`
  Full-feature metro panel that combines all major crosswalk-based inputs.
- `metro-glynnfox-pit-pep-2011-2014.yaml`
  Early-year metro panel focused on PIT + PEP before ZORI availability.
- `metro-glynnfox-pit-pep-acs1-2023.yaml`
  One-year metro panel showing ACS1 metro-native identity resampling alongside
  PIT and PEP.
- `msa-census-pit-acs-pep-2020-2021.yaml`
  Census MSA panel that uses CoC-native PIT allocated through the generated
  CoC-to-MSA crosswalk, plus county PEP and lagged ACS5 tract measures.
- `msa-census-pit-pep-medsl-2024.yaml`
  Census MSA panel that combines CoC-native PIT, county PEP population, and
  MEDSL presidential county vote counts. Vote shares and ratios are derived
  after county vote counts are summed to MSAs.
- `msa-fractional-pit-rollup-2020-2021.yaml`
  Census MSA-year PIT panel that uses the first-class
  `msa_fractional_rollup` target contract. It allocates CoC-native additive PIT
  counts through a block-population CoC-to-MSA fractional crosswalk and writes
  one row per `msa_id x year`.
- `msa-coc-containment-denver-2025.yaml`
  Containment-only recipe that writes 2025 CoCs whose area overlaps the Denver
  Census MSA above the configured threshold.
- `top100-msa-coc-panel-2010-2019.yaml`
  MSA-CoC panel recipe for the top 100 Census MSAs, 2010-2019. It keeps CoCs
  with at least 99 percent containment, emits MSA-year ACS5 covariates plus
  CoC-year PIT/population measures, and documents how to switch population and
  unemployment sources.

## Geography Notes

- Default general metro research to the saved Census MSA/CoC population-overlap
  site universe and whole-CoC outcome aggregation; use the `site_year` recipe
  examples above for this contract. Match MSA-native covariates by MSA ID/year
  and retain boundary-compatibility evidence and footprint caveats.
- `metro` is the project's canonical metro data surface; choosing that type
  alone does not implement overlap-site selection or whole-CoC aggregation.
- For new recipes, use `geometry: { type: metro, source: census_msa_2023 }`
  when you want the full canonical metro universe.
- Add `subset_profile: glynn_fox` and
  `subset_profile_definition_version: glynn_fox_v1` when you want the
  historical 25-metro subset for analysis directly examining Glynn/Fox.
- Existing examples that still say `source: glynn_fox_v1` are compatibility
  examples. Runtime execution resolves them through the canonical metro
  universe plus the Glynn/Fox subset profile. Reserve these examples for direct
  Glynn/Fox analysis; they do not define the default research cohort.
- Use `msa` for official Census delineations keyed by `msa_id` / CBSA code.
- Map targets use the same geometry ids plus a `map_spec.layers[*].selector_ids`
  list. CoC layers need curated CoC boundaries, MSA layers need
  `hhplab ingest msa-boundaries`, and metro layers need
  `hhplab generate metro-boundaries`.
- MSA PIT values are derived from the stored CoC-to-MSA crosswalk rather than
  published natively by HUD. See [background/msa_geography.md](../../background/msa_geography.md)
  for the allocation rule and prerequisites.
- Use `msa_fractional_rollup` when the desired output grain is `msa_id x year`
  and the source measures are additive CoC-year quantities such as PIT counts.
  Do not use it for native MSA covariates such as MSA PEP population, ACS1
  unemployment, or LAUS unemployment; build those with MSA-native or
  county/tract-to-MSA recipe steps and join downstream if needed.
- `allocation_basis: block_population` is the preferred MSA rollup basis when
  PL 94-171 block population and TIGER block geometry are available. It
  allocates each CoC's additive source values by the share of its decennial
  block population that falls in each MSA. `allocation_basis: area` remains a
  supported fallback or explicit diagnostic mode and uses geometric overlap
  area instead of population.
- Block-population MSA rollups need these curated prerequisites:
  `hhplab ingest boundaries --source hud_exchange --vintage 2025`,
  `hhplab ingest tiger --year 2023 --type counties`,
  `hhplab generate msa --definition-version census_msa_2023`,
  `hhplab ingest tiger --year 2020 --type blocks`,
  `hhplab ingest pl-blocks --decennial 2020 --blocks 2020`, then
  `hhplab generate msa-xwalk --allocation-basis block_population --boundary 2025 --definition-version census_msa_2023 --counties 2023 --blocks 2020 --decennial 2020`.
  Area mode uses the shorter crosswalk build command:
  `hhplab generate msa-xwalk --allocation-basis area --boundary 2025 --definition-version census_msa_2023 --counties 2023`.
- Fractional rollup thresholds are inclusive filters applied before summing:
  `min_coc_population_containment_share` keeps only CoC-MSA rows where enough
  of the CoC denominator population is contained in that MSA,
  `min_msa_population_coverage_share` keeps rows where CoCs cover enough of
  the MSA denominator population, and `min_allocation_share` drops very small
  fractional allocations. The output diagnostics preserve the threshold values
  plus missing-CoC, zero-population, allocation-share, and coverage fields.
- PL 94-171 block population is decennial. Current block-population examples
  use 2020 block geometry and 2020 PL population as stable denominators for
  allocation; those values are not current-year population estimates.
- Containment recipes do not need datasets or transforms. They read curated
  geometry artifacts directly and should be checked with `hhplab build
  recipe-preflight --json` before running `hhplab build recipe --json`.
  MSA-to-CoC containment requires CoC boundaries, TIGER counties, and generated
  MSA definition/membership artifacts; CoC-to-county containment requires CoC
  boundaries and TIGER counties.
- MSA-CoC panel recipes use the containment artifacts plus panel source
  datasets. For 2010-2019 examples, ACS5 unemployment covers the full window;
  LAUS unemployment can be selected for 2015+ windows after ingesting
  `hhplab ingest laus-metro`.
- SAE recipes use `small_area_estimate` steps rather than generic
  `weighted_mean` aggregation. They require ACS1 county source components, ACS5
  tract support components, and a target tract crosswalk. Median-like SAE
  outputs must be distribution-derived; direct ACS median columns are context
  fields and must not be averaged.

## Suggested Commands

```bash
HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-preflight \
  --recipe recipes/examples/coc-base-pit-acs-zori-2016-2021.yaml --json

HHPLAB_NON_INTERACTIVE=1 hhplab build recipe \
  --recipe recipes/examples/coc-base-pit-acs-zori-2016-2021.yaml --json

HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-preflight \
  --recipe recipes/examples/coc-sae-acs1-2023.yaml --json

HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-plan \
  --recipe recipes/examples/coc-sae-acs1-2023.yaml --json

HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-preflight \
  --recipe recipes/examples/msa-census-pit-pep-medsl-2024.yaml --json

HHPLAB_NON_INTERACTIVE=1 hhplab build recipe-plan \
  --recipe recipes/examples/msa-census-pit-pep-medsl-2024.yaml --json
```
