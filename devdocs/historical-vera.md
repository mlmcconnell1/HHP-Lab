# Vera workflow baseline

Assessment: 2026-12-26. Scope: retained Vera/HIC/PIT correlations and top-50
and pooled top-150 longitudinal workflows. This is a candidate-input
reconstruction and comparison baseline. The candidate PIT/HIC inputs have not
been proved identical to the original study inputs, so agreement here does not
establish historical reproduction.

## Current run and comparisons

The fresh candidate run used a reconstructed top-50 panel and rank-51–150
source panel. `reconstruct.py` selected the top 50 from the current base by
2020 population, then assembled 2010–2014 PIT and PEP rows from current
curated files. Candidate HIC rollups cover 2010–2020 and 2022–2025, excluding
2021, with B2018 through 2019, B2020 for 2020, B2024 from 2022 onward, and
Census 2023 county geometry. No retained manifest proves these are the exact
original versions, so they are labeled candidates. The full run record is
`$RUN_ROOT/all.json`; it reports all 29 catalog modules passed. Its Vera
artifacts and summaries remain private beneath `$RUN_ROOT`.

The retained correlation note specifies B2020 for the 2015–2019 HIC rollups.
The first candidate `$RUN_ROOT` instead used B2018 for those five years, which
explains its pooled and early-year HIC coefficient differences. A second,
separate fresh run at `$B2020_RUN_ROOT` changed only those five candidate HIC
rollups to B2020; the remaining candidate panels, inputs, years, and output
layout were held as in the first run. Its `all.json` also reports `status=ok`
with all 29 steps passed. This isolates the vintage correction but does not
prove the candidate rollups have the original source-byte identity.

| Workflow | Candidate replay vs retained report |
| --- | --- |
| Vera/HIC/PIT panel | Rebuilt 1,200 rows (150 MSAs × 8 years, 2015–2020 and 2022–2023), matching the reported grain and window. Jail coverage has 142–144 non-null MSAs by year; the same four Connecticut MSAs are all null. This is structural agreement on candidate inputs. |
| Top-50 longitudinal panel | Rebuilt 650 level rows (50 MSAs × 13 years) and 550 adjacent-year first differences over 2010–2020 and 2022–2023. All 50 MSAs have non-null jail values in each included year, matching the retained panel dimensions. The replay did not regenerate the old regression tables. |
| Pooled top-150 longitudinal panel | Rebuilt 1,200 level rows and 900 adjacent-year differences over 2015–2020 and 2022–2023, with 142–144 non-null jail rows per year. Counts match the retained design description; the old regression tables were not regenerated. |
| Contemporaneous PIT correlations | Candidate pooled log-log and population-partial correlations match the reported values at displayed precision: unsheltered `r=.113` / partial `r=.142` (`n=1,143`), total `r=-.133` / `-.100` (`n=1,144`), and sheltered `r=-.243` / `-.211` (`n=1,144`). |
| Contemporaneous HIC correlations | The first candidate `$RUN_ROOT` did not match: its pooled coefficients were `-.170`, `-.038`, `-.064`, `-.181`, `-.186`, `-.159`, and `-.175` for Emergency Shelter, Transitional Housing, Safe Haven, Rapid Re-Housing, PSH, Other Permanent Housing, and All HIC beds. With only 2015–2019 changed from B2018 to B2020, the separate `$B2020_RUN_ROOT` matches all seven pooled coefficients, partial correlations, p-values, and sample counts at the retained table's displayed precision. All 56 category-year HIC correlations (seven categories × eight years) and their significance markers also match the retained table at displayed precision. |

The PIT and corrected B2020-candidate HIC tables match at displayed precision,
but neither match establishes identical source bytes or exact full-precision
reproduction. The earlier HIC discrepancy is explained by the wrong candidate
boundary vintage for 2015–2019, not by the other candidate inputs. The two
longitudinal panel builders produced levels and first differences only in
these replays; their historical regression coefficients, uncertainty, and
sensitivity tables remain unverified. Do not describe those estimates as
reproduced by either run.

## Parity steps

1. Preserve `$RUN_ROOT` and `$B2020_RUN_ROOT` as separate candidate runs; do
   not replace or label either as the original baseline. Establish original
   PIT, HIC, Vera, and panel input identities from a retained manifest or
   original artifacts before claiming numeric reproduction. Confirm that the
   five B2020 candidate rollups match the original retained inputs by content
   identity and metadata.
2. Record the candidate run hashes and displayed-result agreement in the
   private manifest. The B2020 candidate resolves the documented pooled and
   per-year HIC table discrepancy, but source identity and full-precision
   comparison remain open.
3. Re-run the historical longitudinal estimators from their documented model
   specifications against identified original inputs. Compare complete sample
   keys, estimates, standard errors, p-values, and sensitivity tables with the
   retained reports; current panel-build success alone is insufficient.
4. For Results recipe parity, specify cohort, 2021 exclusion, coverage and
   missingness, HIC vintages, transformations, partial correlations,
   FE/clustering, lags, first differences, and robustness variants. The
   existing 2020 Vera ingestion recipe does not encode these analyses.

Use [`docs/historical-baselines.md`](../docs/historical-baselines.md) for the
shared regeneration procedure. The candidate all-workflow JSON, reconstructed
panel, module artifacts, and HIC rollups are private under `$RUN_ROOT`;
`reconstruct.py` records the candidate panel construction. Keep raw inputs,
hash manifests, numerical tables, and future original-identity evidence in the
private run area, not in this repository.

## RecipeV2 parity test

`tests/test_historical_correlations.py` exercises the Vera jail and HIC
correlation comparison through the RecipeV2 Results correlation analysis. The
opt-in test uses the prepared MSA panel and reference tables in the private
historical evidence directory. Set `HHPLAB_HISTORICAL_VERA_DIR` to that
directory and `HHPLAB_HISTORICAL_VERA_OUTPUT_ROOT` to a new private directory
to run it. The output root must not already exist.

The test compares the reference annual and pooled Pearson coefficients and
pair counts for seven HIC bed measures against the Vera jail rate. Inputs are
the positive per-capita measures after natural-log transformation. Zero or
missing rates are excluded pairwise, matching the retained study's cleaning
rule. RecipeV2 correlation analyses support these estimands directly, and the
test verifies each generated bundle's integrity and reproducibility. This is
candidate-input parity, not proof of original source identity.

The Vera test compares exact pair membership by MSA and year for all 56
annual and seven pooled rows. It independently checks the reference p-values
with SciPy. RecipeV2 correlation output provides `n` and `r`.

## Pooled panel replacement check (.30)

The retained pooled input is
`$HOME/HHP-Output/historical-vintage-0kEk7xG2/vera_hic_pit/vera_hic_pit_levels.parquet`
(SHA-256 `e057ac90fa7ebdff818432f3b242313df58c926dfd119ab439c6c7c3d8caf612`).
It has 1,200 rows covering 150 MSAs over 2015–2020 and 2022–2023. The RecipeV2
correlation replay above successfully checks exact pair membership and all 63
annual/pooled correlations against retained reference tables. The separate
panel test below regenerates its input.

Run the current single-year Vera recipe in a fresh private root.

```bash
umask 077
RUN_ROOT=$(mktemp -d "$HOME/HHP-Output/vera-recipe-check-XXXXXXXX")
export HHPLAB_OUTPUT_ROOT="$RUN_ROOT" HHPLAB_NON_INTERACTIVE=1
uv run hhplab build recipe-preflight \
  --recipe recipes/top50-msa-coc-pit-vera-incarceration-2020.yaml --json \
  > "$RUN_ROOT/preflight.json"
uv run hhplab build recipe-plan \
  --recipe recipes/top50-msa-coc-pit-vera-incarceration-2020.yaml --json \
  > "$RUN_ROOT/plan.json"
uv run hhplab build recipe \
  --recipe recipes/top50-msa-coc-pit-vera-incarceration-2020.yaml --json \
  > "$RUN_ROOT/build.json"
```

At `$HOME/HHP-Output/vera-recipe-check-daCUQrH3`, preflight was ready with
zero findings, the plan resolved five tasks, and the build succeeded with 50
rows for 2020. Its manifest records the source digests, including the Vera
county input `c2301696cdf6357d49bdbb6c0ec3f7ba7016e4ff61c6a90629ea547a1d090272`.
The recipe artifact SHA-256 is
`0cc3b22cbc745e1d17c416e7f41e373b438a159eff280f0ba4093d4af33528b0`.
Comparing its 2020 rows to the pooled file's approved top-50 cohort produced
the same 50 MSA-year keys and exact population values. Raw jail totals agree
within `2e-12` for every row (maximum absolute difference `1.82e-12`, due to
aggregation order). The three PIT measures differ in all 50 rows. Absolute
row differences have medians/maxima of 111.08/1497.04 for total PIT,
77.68/717.75 for sheltered PIT, and 19.97/777.66 for unsheltered PIT. These
differences persist after fixing fractional PIT truncation in panel
finalization (coclab-cxumj). A fresh 2020 run preserved fractions in all
50 rows of each measure. Earlier integer recipe totals understated the
allocated counts. The approved cohort remains unchanged.

The 2020 Vera recipe transforms CoC to MSA with `weighting.scheme: area`.
The pooled panel uses `allocation_method: block_population`. The latter
rollup reads 2020 from the 2025 PIT vintage. Both vintages have the same
392 CoC keys and matching total, sheltered and unsheltered counts for
2020. The difference arises in the allocation to metros.
Approved PIT values come from the
MSA-native input `data/curated/pit/pit__msa__P2020@Mcensusmsa2023xB2020xC2023.parquet`
(SHA-256 `6804180e01eebcbbfef02a986319f3277613ad15c09eaedb269e73d3ca378f4a`),
which the approved source-panel manifest records as its 2020 PIT parent. The
one-year recipe instead reads the CoC input
`data/curated/pit/pit_vintage__P2020.parquet` (SHA-256
`fbdb060a81d7a759500b3f8a88766a63f5eddd6e5e3a3e088c1ddfefd809e3d6`) and
applies its area-weighted crosswalk. The approved top-50 values are exactly
the corresponding 2020 rows of the approved 150-MSA source panel in
`docs/historical-baselines.md`. Do not use the one-year recipe output as a
replacement for the approved pooled-panel PIT values.

The pooled builder joins the HIC category rollups and adds per-capita
measures and Vera coverage fields. Regeneration produced the same 1,200
unique MSA-year keys as the retained panel. All 37 columns matched exactly,
including null positions. This verifies the reconstructed replacement.
The original source-byte identities remain unconfirmed.

The opt-in test pins both metro panels, the Vera county file, Census
MSA membership and eight HIC rollups. Use B2020 for 2015–20 and B2024
for 2022–23. The historical builder prepares the panel. The generated
recipe binds each measure to its contributing parents and runs a private
Results analysis. The output retains the prepared data, recipe, lock,
parent copies, permission evidence and bundle.

```bash
umask 077
trial=$(mktemp -d "$HOME/HHP-Output/vera-prepared-XXXXXXXX")
HHPLAB_HISTORICAL_VINTAGE_DIR="$HOME/HHP-Output/historical-vintage-0kEk7xG2" \
HHPLAB_HISTORICAL_VERA_PANEL_OUTPUTS="$trial/trial" \
  .venv/bin/pytest -q tests/test_historical_vera_panel.py
```

Panel finalization represents the two integral PIT component counts as
nullable integers. Every value and null position must match the retained
panel. Vera jail counts carry the row-level restriction. Keep this
project private.

Reproduce the downstream parity check against the retained candidate inputs
with a fresh Results output path (the output root must not exist before the
test creates its bundles):

```bash
umask 077
EVIDENCE_RUN=$(mktemp -d "$HOME/HHP-Output/vera-e5g8g-evidence-XXXXXXXX")
HHPLAB_HISTORICAL_VERA_DIR="$HOME/HHP-Output/historical-vintage-0kEk7xG2" \
HHPLAB_HISTORICAL_VERA_OUTPUT_ROOT="$EVIDENCE_RUN/results" \
  uv run pytest -q tests/test_historical_correlations.py
```

The correlation checks passed under
`$HOME/HHP-Output/vera-e5g8g-evidence-XT42v0rH/results`. The locked
panel recipe and verified bundle are under
`$HOME/HHP-Output/vera-prepared-xr8wtv2M/trial`. The bundle manifest
SHA-256 is `49964bfe11a5de2bf0a5634f0fa3802724e9a014fe3623f98b47a2eb21cbf5b5`.
The pooled panel replacement uses the retained Python preparation and the
generic recipe input. The longitudinal models and controlled correlations
have separate acceptance checks.

## Population adjustment and overdose comparison

Run `tests/test_historical_partial.py` with `HHPLAB_HISTORICAL_VINTAGE_DIR`
set to the same B2020 candidate directory and
`HHPLAB_HISTORICAL_CORR_OUTPUTS` set to a fresh private path.
The test includes 35 annual overdose and 56 annual Vera comparisons,
plus seven pooled and seven controlled correlations for each study.
Each category uses its own positive, complete log-rate pairs. For the
partials, Results regresses both log rates separately on an intercept
and log population over that pair's rows. Compare included
keys, category labels, sample sizes, coefficients and bundle replay.
Synthetic constant and all-missing groups must yield explicit undefined
results.

The independent p-value checks reproduce the retained two-sided Pearson
calculation with n−2 degrees of freedom, including for the residuals.
Allowing for the fitted population control instead gives n−3 for a
classical partial correlation. Eleven of the 14 partial correlations
meet the 5% threshold under either calculation, with no classification
changes. Neither calculation models dependence among repeated metro
observations. Interpret these as descriptive screens. The recipe now
records the control, rank, degrees of freedom and p-value.

## Longitudinal tables and PIT correlations

The [private replay](../docs/historical-comparison.md#composition-eviction-and-vera-replay)
rebuilds the top-50 and pooled longitudinal tables with the approved
cohorts. The former has 650 levels and 550 adjacent differences for
2010–2023 excluding 2021. The latter has 1,200 levels and 900 adjacent
differences for 2015–2023 excluding 2021. Both match the retained tables
exactly before recipe execution. Locked replay preserves all keys,
values and missing positions. The pooled sheltered and unsheltered
counts are whole numbers and finalize as nullable integers. The test
accepts that conversion only for those two fields after checking that
the reference has no fractional values. The descriptive analysis in
each bundle exercises the prepared input. These two historical builders
produce panels and do not supply regression benchmarks.

The correlation workflow takes the contemporaneous 1,200-row panel
as its input. Its retained SHA-256 digest is
`e057ac90fa7ebdff818432f3b242313df58c926dfd119ab439c6c7c3d8caf612`.
Both the HIC and PIT recipes bind this same parent. The two longitudinal
tables are separate outputs. The three PIT categories add 24 annual,
three pooled and three population-controlled comparisons to the 70 HIC
comparisons. All three controlled PIT associations remain below .05
after using n−3 degrees of freedom. Unsheltered PIT has a positive
association with the jail rate, while sheltered and total PIT have
negative associations. These comparisons support no causal inference.
