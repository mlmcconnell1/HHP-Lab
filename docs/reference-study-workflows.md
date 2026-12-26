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

## Frozen historical inventory

This inventory is frozen against source commit `9081c47` (the historical-study
CLI consolidation). The 32 workflow names below are the CLI's discovery order;
the ordered module inventory is the dependency order used by
`all-documented-results`. Each row records its exact command and the in-repo
evidence entrypoint. `docs/historical-baselines.md` is the companion manifest
for frozen baseline identity and private baseline locations; do not copy private
data into this repository.

Before running any listed command, set `HHPLAB_OUTPUT_ROOT` to a new private
directory outside the checkout, and confirm the intended curated asset store
with `HHPLAB_ASSET_STORE_ROOT`. Populate all prerequisites in the map below
before invoking a workflow; then run `hhplab status --json`. Use a new output
root for every attempt so an incomplete or prior replay cannot overwrite
retained evidence. The analysis-group notes provide the compact source and
comparison record: [panel](../devdocs/historical-panel.md),
[composition](../devdocs/historical-composition.md),
[supply and rent core](../devdocs/historical-supply.md),
[Vera](../devdocs/historical-vera.md), and
[rent channels](../devdocs/historical-rent.md).

```bash
export HHPLAB_OUTPUT_ROOT="<new-private-run-directory>"
export HHPLAB_NON_INTERACTIVE=1
uv run hhplab status --json
```

| Workflow | Ordered modules | Reproduction command | Evidence location |
|---|---|---|---|
| `all-documented-results` | all 29 modules, in the order below | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study all-documented-results --json` | `docs/historical-baselines.md`; `hhplab/cli/build_cmds/results.py` |
| `bps-valuation-benchmark` | `build_bps_valuation_benchmark` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study bps-valuation-benchmark --json` | `devdocs/bps_valuation_benchmark.md`; `hhplab/results/workflows/build_bps_valuation_benchmark.py` |
| `bps-valuation-rent-channel` | `build_bps_valuation_rent_channel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study bps-valuation-rent-channel --json` | `devdocs/bps_valuation_rent_channel_findings.md`; `hhplab/results/workflows/build_bps_valuation_rent_channel.py` |
| `composition-rent-population` | `build_renter_household_share_composition_panel`, `build_household_size_composition_panel`, `build_recent_mover_income_composition_panel`, `build_local_income_composition_panel`, `build_employment_labor_force_composition_panel`, `build_income_inequality_composition_panel`, `build_housing_cost_burden_composition_panel`, `analyze_composition_rent_population_robustness` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study composition-rent-population --json` | `devdocs/composition_rent_population_findings.md`; `devdocs/housing_cost_burden_composition_findings.md`; `hhplab/cli/build_cmds/results.py` |
| `composition-rent-population-robustness` | `analyze_composition_rent_population_robustness` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study composition-rent-population-robustness --json` | `devdocs/composition_rent_population_findings.md`; `hhplab/results/workflows/analyze_composition_rent_population_robustness.py` |
| `core-rent-shock-state-year-fe` | `analyze_core_rent_shock_state_year_fe` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study core-rent-shock-state-year-fe --json` | `devdocs/rent_decline_asymmetry.md`; `hhplab/results/workflows/analyze_core_rent_shock_state_year_fe.py` |
| `employment-labor-force-composition` | `build_employment_labor_force_composition_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study employment-labor-force-composition --json` | `devdocs/composition_rent_population_findings.md`; `hhplab/results/workflows/build_employment_labor_force_composition_panel.py` |
| `eviction-rate-timing` | `build_eviction_rate_timing_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study eviction-rate-timing --json` | `devdocs/eviction_rate_timing_findings.md`; `hhplab/results/workflows/build_eviction_rate_timing_panel.py` |
| `household-size-composition` | `build_household_size_composition_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study household-size-composition --json` | `devdocs/composition_rent_population_findings.md`; `hhplab/results/workflows/build_household_size_composition_panel.py` |
| `housing-cost-burden-composition` | `build_housing_cost_burden_composition_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study housing-cost-burden-composition --json` | `devdocs/housing_cost_burden_composition_findings.md`; `hhplab/results/workflows/build_housing_cost_burden_composition_panel.py` |
| `income-inequality-composition` | `build_income_inequality_composition_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study income-inequality-composition --json` | `devdocs/composition_rent_population_findings.md`; `hhplab/results/workflows/build_income_inequality_composition_panel.py` |
| `irs-migration-pooled` | `build_irs_migration_pooled_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study irs-migration-pooled --json` | `devdocs/irs_migration_pooled_direct_income_findings.md`; `hhplab/results/workflows/build_irs_migration_pooled_panel.py` |
| `local-income-composition` | `build_local_income_composition_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study local-income-composition --json` | `devdocs/composition_rent_population_findings.md`; `hhplab/results/workflows/build_local_income_composition_panel.py` |
| `noncompositional-rent-population` | `build_noncompositional_rent_population_panel`, `analyze_noncompositional_rent_population_robustness` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study noncompositional-rent-population --json` | `devdocs/noncompositional_rent_population_findings.md`; `hhplab/cli/build_cmds/results.py` |
| `overdose-hic` | `build_overdose_lag_panel`, `overdose_hic_category_correlations` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study overdose-hic --json` | `devdocs/overdose_homelessness_lag_screen.md`; `hhplab/cli/build_cmds/results.py` |
| `overdose-hic-category-correlations` | `overdose_hic_category_correlations` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study overdose-hic-category-correlations --json` | `devdocs/overdose_homelessness_lag_screen.md`; `hhplab/results/workflows/overdose_hic_category_correlations.py` |
| `overdose-lag` | `build_overdose_lag_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study overdose-lag --json` | `devdocs/overdose_homelessness_lag_screen.md`; `hhplab/results/workflows/build_overdose_lag_panel.py` |
| `overdose-psh-state-year-robustness` | `build_overdose_lag_panel`, `analyze_overdose_psh_state_year_robustness` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study overdose-psh-state-year-robustness --json` | `devdocs/overdose_homelessness_lag_screen.md`; `hhplab/results/workflows/analyze_overdose_psh_state_year_robustness.py` |
| `poverty-longitudinal` | `build_poverty_longitudinal_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study poverty-longitudinal --json` | `devdocs/poverty_covariate_recheck.md`; `hhplab/results/workflows/build_poverty_longitudinal_panel.py` |
| `qcew-labor-market` | `build_qcew_labor_market_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study qcew-labor-market --json` | `devdocs/qcew_labor_market_findings.md`; `hhplab/results/workflows/build_qcew_labor_market_panel.py` |
| `recent-mover-income-composition` | `build_recent_mover_income_composition_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study recent-mover-income-composition --json` | `devdocs/composition_rent_population_findings.md`; `hhplab/results/workflows/build_recent_mover_income_composition_panel.py` |
| `rent-growth-r2-decomposition` | `analyze_rent_growth_r2_decomposition` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study rent-growth-r2-decomposition --json` | `devdocs/rent_growth_r2_decomposition.md`; `hhplab/results/workflows/analyze_rent_growth_r2_decomposition.py` |
| `renter-household-share-composition` | `build_renter_household_share_composition_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study renter-household-share-composition --json` | `devdocs/composition_rent_population_findings.md`; `hhplab/results/workflows/build_renter_household_share_composition_panel.py` |
| `sanctuary-longdiff-robustness` | `analyze_sanctuary_longdiff_robustness` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study sanctuary-longdiff-robustness --json` | `devdocs/sanctuary_intensity_rerun.md`; `hhplab/results/workflows/analyze_sanctuary_longdiff_robustness.py` |
| `subsidized-housing-stock` | `build_subsidized_housing_stock_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study subsidized-housing-stock --json` | `devdocs/subsidized_housing_stock_findings.md`; `hhplab/results/workflows/build_subsidized_housing_stock_panel.py` |
| `supply-iv` | `build_supply_iv_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study supply-iv --json` | `devdocs/supply_instrument_iv.md`; `hhplab/results/workflows/build_supply_iv_panel.py` |
| `top50-msa-coc-pit-contract-rent-2010-2020` | `generate_top50_msa_coc_pit_contract_rent_2010_2020` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study top50-msa-coc-pit-contract-rent-2010-2020 --json` | `docs/historical-baselines.md`; `hhplab/results/workflows/generate_top50_msa_coc_pit_contract_rent_2010_2020.py` |
| `vera-hic-pit` | `build_vera_hic_pit_panel`, `build_vera_hic_pit_longitudinal`, `build_vera_hic_pit_longitudinal_pooled`, `vera_hic_pit_correlations` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study vera-hic-pit --json` | `devdocs/vera_jail_hic_pit_correlations.md`; `devdocs/vera_jail_hic_pit_longitudinal.md`; `devdocs/vera_jail_hic_pit_longitudinal_pooled.md`; `hhplab/cli/build_cmds/results.py` |
| `vera-hic-pit-correlations` | `vera_hic_pit_correlations` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study vera-hic-pit-correlations --json` | `devdocs/vera_jail_hic_pit_correlations.md`; `hhplab/results/workflows/vera_hic_pit_correlations.py` |
| `vera-hic-pit-longitudinal` | `build_vera_hic_pit_longitudinal` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study vera-hic-pit-longitudinal --json` | `devdocs/vera_jail_hic_pit_longitudinal.md`; `hhplab/results/workflows/build_vera_hic_pit_longitudinal.py` |
| `vera-hic-pit-longitudinal-pooled` | `build_vera_hic_pit_longitudinal_pooled` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study vera-hic-pit-longitudinal-pooled --json` | `devdocs/vera_jail_hic_pit_longitudinal_pooled.md`; `hhplab/results/workflows/build_vera_hic_pit_longitudinal_pooled.py` |
| `vera-hic-pit-panel` | `build_vera_hic_pit_panel` | `HHPLAB_NON_INTERACTIVE=1 uv run hhplab reference study vera-hic-pit-panel --json` | `docs/historical-baselines.md`; `hhplab/results/workflows/build_vera_hic_pit_panel.py` |

The unique module order frozen at `9081c47` is:

```text
generate_top50_msa_coc_pit_contract_rent_2010_2020
build_poverty_longitudinal_panel
build_irs_migration_pooled_panel
build_supply_iv_panel
build_vera_hic_pit_panel
build_vera_hic_pit_longitudinal
build_vera_hic_pit_longitudinal_pooled
vera_hic_pit_correlations
build_overdose_lag_panel
overdose_hic_category_correlations
build_renter_household_share_composition_panel
build_household_size_composition_panel
build_recent_mover_income_composition_panel
build_local_income_composition_panel
build_employment_labor_force_composition_panel
build_income_inequality_composition_panel
build_housing_cost_burden_composition_panel
build_noncompositional_rent_population_panel
build_subsidized_housing_stock_panel
build_eviction_rate_timing_panel
build_qcew_labor_market_panel
build_bps_valuation_benchmark
build_bps_valuation_rent_channel
analyze_composition_rent_population_robustness
analyze_noncompositional_rent_population_robustness
analyze_core_rent_shock_state_year_fe
analyze_sanctuary_longdiff_robustness
analyze_overdose_psh_state_year_robustness
analyze_rent_growth_r2_decomposition
```

### Module input and output locations

These are configured-root-relative locations: `data/` means the asset-store
root selected by `HHPLAB_ASSET_STORE_ROOT`; `outputs/` means the fresh root
selected by `HHPLAB_OUTPUT_ROOT`. “Ownership unknown” means the retained code or
notes do not establish the original private file owner or custody. The table
records expected inputs and output folders, not proof that a baseline file is
present. Detailed matching status and private manifests belong in
[`historical-baselines.md`](historical-baselines.md).

| Catalog module | Inputs and prerequisites | Output location |
|---|---|---|
| module `generate_top50_msa_coc_pit_contract_rent_2010_2020` | `data/curated/pit/pit_vintage__P2020.parquet`, `data/curated/xwalks/msa_coc_xwalk__B2020xMcensus_msa_2023xC2023.parquet`, ACS contract-rent cache, MSA definitions/membership, and 2020 blocks. Original private source custody is unknown. | `outputs/top50_msa_nonpr_coc_pit_contract_rent_2010_2020/` |
| module `build_poverty_longitudinal_panel` | Top-50 2010–2025 panel, rank-51–150 panel, and `data/curated/measures/measures__msa__A*.parquet`. Original panel custody unknown. | `outputs/poverty_longitudinal/` |
| module `build_irs_migration_pooled_panel` | Top-150 source panel, `data/curated/covariates/covariate_panel__irs_soi_migration__Y2012-2023.parquet`, and curated sanctuary MSA panel. Source-file owner unknown. | `outputs/irs_migration_pooled/` |
| module `build_supply_iv_panel` | Top-50 and top-150 2015–2025 panels, curated Census BPS county/MSA panels, MSA county membership, ZORI, sanctuary MSA panel and raw `saiz2010_supply_elasticity.dta`. Input ownership unknown. | `outputs/supply_iv/` |
| module `build_vera_hic_pit_panel` | Top-50 and rank-51–150 panels, Vera county panel, HIC rollups under `outputs/overdose_lag/hic_by_category/`. Vera source owner/custody unknown. | `outputs/vera_hic_pit/` |
| module `build_vera_hic_pit_longitudinal` | Top-50 panel, Vera county panel, and HIC category rollups. Original panel custody unknown. | `outputs/vera_hic_pit_longitudinal/` |
| module `build_vera_hic_pit_longitudinal_pooled` | Top-50 and rank-51–150 panels, Vera county panel, and HIC category rollups. Original panel custody unknown. | `outputs/vera_hic_pit_longitudinal_pooled/` |
| module `vera_hic_pit_correlations` | `outputs/vera_hic_pit/vera_hic_pit_levels.parquet`, produced by the Vera panel module. | `outputs/vera_hic_pit/` |
| module `build_overdose_lag_panel` | Top-150 source panel, `data/curated/cdc/cdc_overdose__msa__Y2020-2025@Mcensusmsa2023xC2023.parquet` and HIC rollups in the output root. Source-file owner unknown. | `outputs/overdose_lag/` |
| module `overdose_hic_category_correlations` | `outputs/overdose_lag/overdose_lag_levels.parquet`, produced by the overdose lag module. | `outputs/overdose_lag/` |
| module `build_renter_household_share_composition_panel` | Top-150 base panel and MSA measures under `data/curated/measures/`. | `outputs/composition_rent_population/` |
| module `build_household_size_composition_panel` | Top-150 base panel and `data/curated/acs/acs1_metro__A*@Dcensusmsa2023.parquet`. | `outputs/composition_rent_population/` |
| module `build_recent_mover_income_composition_panel` | Top-150 base panel and ACS1 metro files under `data/curated/acs/`. | `outputs/composition_rent_population/` |
| module `build_local_income_composition_panel` | Top-150 base panel and ACS1 metro files under `data/curated/acs/`. | `outputs/composition_rent_population/` |
| module `build_employment_labor_force_composition_panel` | Top-150 base panel and ACS1 metro files under `data/curated/acs/`. | `outputs/composition_rent_population/` |
| module `build_income_inequality_composition_panel` | Top-150 base panel and MSA measures under `data/curated/measures/`. | `outputs/composition_rent_population/` |
| module `build_housing_cost_burden_composition_panel` | Top-150 base panel and ACS1/ACS5 metro files under `data/curated/acs/`. | `outputs/composition_rent_population/` |
| module `build_noncompositional_rent_population_panel` | Top-150 base panel, ACS1 metro files, BPS/supply exposures and configured ZORI/PEP inputs. Input ownership unknown. | `outputs/noncompositional_rent_population/` |
| module `build_subsidized_housing_stock_panel` | Top-150 base panel and HUD PSH curated MSA panel, or county-native panel for package aggregation. Provider workbook custody unknown. | `outputs/subsidized_housing_stock/` |
| module `build_eviction_rate_timing_panel` | Top-150 base panel and Eviction Lab national county panel; optional explicit source path via `HHPLAB_EVICTION_NATIONAL_PANEL_PATH`. Original file ownership unknown. | `outputs/eviction_rate_timing/` |
| module `build_qcew_labor_market_panel` | Top-150 base panel, curated QCEW covariate, and `data/curated/cpi/cpi_u__Aall.parquet`; upstream QCEW source is BLS. | `outputs/qcew_labor_market/` |
| module `build_bps_valuation_benchmark` | `data/curated/covariates/covariate__census_bps__Y2000-2024.parquet` and its MSA panel. Private baseline manifest is recorded in `historical-baselines.md`. | `outputs/bps_valuation_benchmark/` |
| module `build_bps_valuation_rent_channel` | Top-50 base panel and curated Census BPS MSA panel. Source custody is documented only in the private baseline manifest. | `outputs/bps_valuation_rent_channel/` |
| module `analyze_composition_rent_population_robustness` | All seven composition level/FD artifacts produced by the preceding composition modules. | `outputs/composition_rent_population/` |
| module `analyze_noncompositional_rent_population_robustness` | `outputs/noncompositional_rent_population/noncompositional_rent_population_fd.parquet`. | `outputs/noncompositional_rent_population/` |
| module `analyze_core_rent_shock_state_year_fe` | Top-150 base panel and its ZORI, PIT/HIC, and population measures; historical run source ownership is unknown. | `outputs/core_rent_shock_state_year_fe/` |
| module `analyze_sanctuary_longdiff_robustness` | Top-150 panel, curated sanctuary MSA panel, and HIC category rollups under `outputs/overdose_lag/hic_by_category/`. | `outputs/sanctuary_longdiff_robustness/` |
| module `analyze_overdose_psh_state_year_robustness` | `outputs/overdose_lag/overdose_lag_levels.parquet`. | `outputs/overdose_psh_state_year_robustness/` |
| module `analyze_rent_growth_r2_decomposition` | First-difference artifacts from composition, non-compositional, subsidy, eviction, IRS, QCEW, and BPS rent-channel modules. | `outputs/rent_growth_r2_decomposition/` |

### Recovering a missing input

Run one workflow at a time with `--json`. If a required input is missing, the
CLI exits nonzero and reports `workflow`, `failed_module`, `failed_script`,
`error`, and `completed_steps`; completed modules are not rerun automatically
as a recovery strategy. Start with `hhplab status --json`, then use the
reported missing path and that module's evidence link above to identify the
source and the package-supported ingest/build command. If the source is not
locally available, restore or provide the exact historical input recorded by
the baseline manifest; do not substitute a newer vintage or silently regenerate
the private baseline. Re-run the same workflow command after the input is
available and retain its JSON output with the baseline evidence.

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
