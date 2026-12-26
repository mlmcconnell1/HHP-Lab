# Reference study workflows

`hhplab reference study WORKFLOW` preserves a historical Python reproduction
and its JSON result contract. These entrypoints are reference implementations,
not verified RecipeV2 migrations. Use `hhplab reference study --list --json` to
discover every retained workflow, its classification, module list, and
workflow-specific migration limitation.

## Migration status

All 32 current choices are classified `reference_only`. No current recipe has
been verified as an exact replacement for a complete workflow. A recipe that
builds a related panel does not replace the study's upstream preparation,
eligibility, membership, derived variables, estimator conventions, inference,
or outputs. Recipe examples such as the PIT/ACS5 poverty and PIT/HIC rent
recipes are useful building blocks, but their existence is not study parity.

| Workflow | Current status and migration limit |
|---|---|
| `top50-msa-coc-pit-contract-rent-2010-2020` | Reference only. `cocs-pit-contract-rent-2010-2019.yaml` ends in 2019 and does not reproduce the top-50 MSA join or result artifacts. |
| `poverty-longitudinal` | Reference only. Existing poverty recipes build selected PIT/ACS panels, not this pooled longitudinal study and its analysis outputs. |
| `irs-migration-pooled` | Reference only. IRS covariate availability does not reproduce the prepared pooled panel, direct-income screens, or analysis. |
| `supply-iv` | Reference only. No verified recipe declares the prepared instruments, sample, first-stage checks, and IV inference. |
| `vera-hic-pit-panel` | Reference only. Current PIT/HIC recipes do not reproduce the Vera inputs and prepared pooled panel. |
| `vera-hic-pit-longitudinal` | Reference only. Current longitudinal site recipes do not reproduce the top-50 Vera/HIC/PIT panel and sample. |
| `vera-hic-pit-longitudinal-pooled` | Reference only. Current site recipes do not reproduce the pooled top-150 panel or its population and timing rules. |
| `vera-hic-pit-correlations` | Reference only. Site correlation demos use different inputs and do not reproduce this study's joined panel and reported correlations. |
| `vera-hic-pit` | Reference only composite. Its panel and correlation components lack a verified end-to-end recipe with matching inputs and outputs. |
| `overdose-lag` | Reference only. No verified recipe reproduces lag eligibility and the prepared state-year exposure panel. |
| `overdose-hic-category-correlations` | Reference only. Existing site correlation recipes do not reproduce the overdose/HIC category construction. |
| `overdose-hic` | Reference only composite. The lag panel and HIC category correlations have no verified end-to-end recipe equivalent. |
| `renter-household-share-composition` | Reference only. Current poverty/rent recipes do not reproduce the ACS1 composition measure, sample, and regression outputs. |
| `household-size-composition` | Reference only. No verified recipe reproduces the ACS1 household-size definition, sample, and regressions. |
| `recent-mover-income-composition` | Reference only. No verified recipe reproduces recent-mover income bins, the panel, and regressions. |
| `local-income-composition` | Reference only. No verified recipe reproduces local-income measure construction, sample, and regressions. |
| `employment-labor-force-composition` | Reference only. ACS1 panel-building support does not verify this study's measure definitions, sample, or regressions. |
| `income-inequality-composition` | Reference only. No verified recipe reproduces the inequality measure construction, sample, and regressions. |
| `housing-cost-burden-composition` | Reference only. Current rent recipes do not reproduce burden categories, timing, sample, and regressions. |
| `subsidized-housing-stock` | Reference only. No verified recipe reproduces HUD stock preparation, eligibility, and rent-growth regressions. |
| `eviction-rate-timing` | Reference only. No verified recipe reproduces Eviction Lab timing joins, panel eligibility, and rent-growth regressions. |
| `qcew-labor-market` | Reference only. No verified recipe reproduces QCEW aggregation, sample, and rent-growth regressions. |
| `bps-valuation-benchmark` | Reference only. BPS recipes do not declare this study's valuation adjustment, benchmark checks, and outputs. |
| `bps-valuation-rent-channel` | Reference only. BPS recipes do not reproduce adjusted growth, the rent join, timing, and regressions. |
| `composition-rent-population-robustness` | Reference only. RecipeV2 synthetic capabilities do not verify the prepared real-data screen, membership, or inference. |
| `composition-rent-population` | Reference only composite. Matching component panel recipes would not reproduce seven study definitions plus the robustness analysis. |
| `noncompositional-rent-population` | Reference only. Synthetic parity is not real-data verification; exposure preparation and inference conventions remain study-specific. |
| `core-rent-shock-state-year-fe` | Reference only. No verified recipe reproduces the pooled top-150 sample and exact state-year fixed-effects check. |
| `rent-growth-r2-decomposition` | Reference only. No verified recipe composes the tracked covariate channels with the common sample and R-squared decomposition. |
| `sanctuary-longdiff-robustness` | Reference only. Synthetic parity does not verify real-data preparation; long-difference joins and inference convention remain study-specific. |
| `overdose-psh-state-year-robustness` | Reference only. Synthetic parity does not verify real-data preparation; lag eligibility, labels, and inference convention remain study-specific. |
| `all-documented-results` | Reference only aggregate convenience runner. It is not a recipe or migration/publication gate; migrate and verify each study independently. |

## Migration evidence

Recipe migration must be study-by-study. Keep the Python implementation and
JSON output available until an exact prepared input, membership, estimate,
uncertainty, diagnostics, and conclusion comparison is reviewed. The broader
RecipeV2 coverage work is tracked by `coclab-sdn9q`. The three synthetic parity
pilots remain Python workflows pending study adoption and inference decisions
in `docs/results-recipe-spec_2.md` §14.4 and `coclab-0c9tt`. In particular,
synthetic tests do not certify upstream real-data preparation, and the retained
helpers may use different small-sample or tail conventions.

Do not add new research designs or expand the aggregate runner in this module.
The command exposes the retained catalog; new analysis belongs in the results
implementation and migration requires the reviewed recipe/evidence path.
