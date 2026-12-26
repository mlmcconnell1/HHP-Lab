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

## Population adjustment and overdose comparison

Run `tests/test_historical_partial.py` with `HHPLAB_HISTORICAL_PARTIAL_DIR`
set to the same B2020 candidate directory and
`HHPLAB_HISTORICAL_PARTIAL_OUTPUT_ROOT` set to a fresh private path.
The test includes 35 annual and seven pooled overdose comparisons and
seven pooled partial correlations for each study. Each category uses
its own positive, complete log-rate pairs. For the partials, regress
both log rates separately on an intercept and log population over that
pair's rows. Feed the two residual columns to Results. Compare included
keys, category labels, sample sizes, coefficients and bundle replay.
Synthetic constant and all-missing groups must yield explicit undefined
results.

The independent p-value checks reproduce the retained two-sided Pearson
calculation with n−2 degrees of freedom, including for the residuals.
Allowing for the fitted population control instead gives n−3 for a
classical partial correlation. Eleven of the 14 partial correlations
meet the 5% threshold under either calculation, with no classification
changes. Neither calculation models dependence among repeated metro
observations. Interpret these as descriptive screens. Residual construction
and p-value calculations still occur outside the recipe. Preserve them
and their lineage before replacing either reference workflow.
