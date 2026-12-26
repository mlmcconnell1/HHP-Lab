# Historical supply and rent-channel baseline

Review: 2026-12-26. Scope: supply IV, pooled IRS migration, core rent shock,
and rent-growth R-squared decomposition. Shared regeneration guidance is in
[`docs/historical-baselines.md`](../docs/historical-baselines.md).

## Reproduction evidence

The private run root is `$RUN_ROOT` (trial evidence: `$RUN_ROOT/trials.log`).
Workflow JSON, errors, and generated artifacts are retained there. The
rank-51–150 longitudinal recipe rebuilt for 2015–2025, and HIC MSA rollups for
2015, 2020, and 2022–2025 were rebuilt. The recipe manifest records PIT, ZORI,
and PEP inputs; no shared originals were overwritten.

| Workflow | Retained finding vs current isolated run | Status and remaining gap |
|---|---|---|
| Supply IV | Retained top-50 long-difference OLS is 1.605 (n=50), permits IV 0.949 (F=17.5); retained top-150 complete-case OLS is 0.589 and IV −1.329 (n=136). | A later provisional reconstruction supplied the top-50 2015–2025 panel and the current builder completed: top-50 400 FD rows/50 long-difference rows; top-150 1,200/150. Its top-150 complete-case output has 1,168 FD rows/146 long-difference MSAs after four legacy BPS exclusions. These are panel-build results only; the historical estimates have not been rerun against these candidates. The original panel's identity is unproved. |
| Pooled IRS migration | Retained note reports 959 complete rows; state-year outflow AGI coefficient −0.000143 (p=0.000073), joint inflow/outflow +0.000063 (p=0.0405) and −0.000205 (p=0.00000052). Current summary has 959 rows and the same rounded coefficients and p-values. | Panel build and analysis completed, including robustness outputs. Retained-to-current comparison matches the cited values; audit all model families and artifact schemas before claiming full parity. |
| Core rent shock | Retained documented state-year coefficient 1.795 (SE 0.693, p=0.0095). Current: 1.7874 (SE 0.6954, p=0.01017), n=1,090; year-FE current 1.9144 vs documented 1.921. | Analysis completed, but both exact-rounded reproduction flags are false. Resolve small coefficient/SE/p differences by checking panel lineage, sample construction, and estimation/version details; then compare asymmetry outputs too. |
| Rent-growth R² | Retained common sample: 281 rows, 106 MSAs, 2016–18; R² values 0.067, 0.242, 0.492, 0.526, 0.589. Current run reports the same sample and values (full model 0.589302; adjusted 0.554281). | Analysis completed and the displayed values match. Validate all model rows/order, coverage table, schemas, and artifact hashes against retained artifacts before parity certification. |

The provisional reconstruction artifacts are under
`$HOME/HHP-Output/historical-reconstruction-OW1uQ4OR/supply_iv/`; the
run's aggregate record is `all.json`. The top-150 source path now resolves
under the configured output root to the rank-51–150 recipe panel. The
successful build removes the prior missing-top-50-input blocker for candidate
panel construction, but does not certify that either reconstructed input is
the original historical file.

The R² coverage ceiling is real: eviction, IRS, and QCEW coverage in this
intersection ends in 2018; BPS further reduces the common sample to 281 rows.
For the core rent panel, observed outcome years are 2016–2020 and 2023–2025;
2021–2022 are absent. The state-year p-value crosses .01, so a claim at
that threshold requires review even though both estimates are positive.
The [original robustness note](state_level_robustness_rechecks.md) already
records a similar divergence in July. On the reconstructed inputs the
[prepared poverty check](historical-panel.md) independently obtained the
same unadjusted slopes and standard errors as the current core workflow.
The state-year p-value is .01124 using cluster t inference, compared with
.01017 using normal tails. The convention alone cannot explain the change
from the historical coefficient.

The [population control audit](historical-panel.md#population-control-audit-coclab-e5g8g45)
identified a likely missing predictor. Adding change in log population on
the same 1,090 rows gives 1.795573 (SE .692294, normal p=.009496,
Results cluster t p=.010536). Also preserving fractional allocated PIT
counts for the top 50 yields 1.795359 (SE .692639, normal p=.009540)
and year-effects 1.921343 (SE .425302). These match the reported slopes
and state-year p at printed precision. Confirm the original specification
and count handling independently before changing the workflow. A claim at
the 1% threshold remains sensitive to the inference convention.

The prepared poverty panels also support an opt-in model check,
`tests/test_historical_core_rent.py`. It compares MSA-year membership, slopes,
clustered standard errors, Results cluster-t p-values, and integrity/replay for
the population and population-plus-poverty models. Explicit-dummy statsmodels
fits are checked alongside Results for sample membership and slopes. Their
clustered standard errors use different finite-sample corrections, and their
normal-tail p-values are recorded separately from Results' cluster-t p-values.
Run it with
`HHPLAB_HISTORICAL_CORE_RENT_DIR` set to the private
`poverty_longitudinal` directory and
`HHPLAB_HISTORICAL_CORE_RENT_OUTPUTS` set to a new or empty private directory:

```bash
HHPLAB_HISTORICAL_CORE_RENT_DIR="$HOME/HHP-Output/historical-vintage-0kEk7xG2/poverty_longitudinal" \
HHPLAB_HISTORICAL_CORE_RENT_OUTPUTS="$HOME/HHP-Output/core-rent-results-check-fresh" \
.venv/bin/pytest -q tests/test_historical_core_rent.py
```

The output directory receives Results bundles and a model/sample comparison
JSON. A separate test checks that the candidate counts equal truncated
allocations and then restores fractional allocations for the top 50.
It verifies both sets of printed benchmark slopes, standard errors and
normal-tail significance on unchanged keys. The first model difference
in the controlled replay is omission of population growth. On the integer
sample, adding it alone moves normal p below .01, while Results p remains
above .01. Retain the positive association at 5% and avoid a 1% claim
under Results. The tests check the reconstructed candidate panels and cannot establish
that their original source keys or PIT count precision match the retained
historical inputs.

## Prepared IRS and rent-growth comparisons

For a fresh comparison from the repository root, set `V` to the private
`historical-vintage-0kEk7xG2` directory and `D` to a new private output
directory. These tests retain their private Results bundles and evidence.

```bash
HHPLAB_HISTORICAL_IRS_DIR="$V/irs_migration_pooled" \
HHPLAB_HISTORICAL_IRS_OUTPUTS="$D/irs" \
HHPLAB_HISTORICAL_R2_DIR="$V" HHPLAB_HISTORICAL_R2_OUTPUTS="$D/r2" \
.venv/bin/pytest -q tests/test_historical_irs.py tests/test_historical_r2.py
```

All 15 IRS income models use the same 959 observations across 137 metros.
The five specifications each use year, region-by-year and state-by-year
effects in turn. Across 33 coefficient rows, including population growth,
the absolute slope and standard error differences from the full-precision
reference parquet are below 1e-10. The shift from normal to cluster-t tails
changes no 5% decisions. For example, in the joint state-by-year model the
inflow term moves from p=.04051 to .04243. The separate outflow model
moves from .000073 to .000118, so a claim at .0001 would change.
The historical outflow robustness family still requires separate comparison.

Each of the five rent-growth regressions uses the same 281 observations
from 106 metros in 2016–2018. The first model represents year effects with
explicit 2017 and 2018 indicators and an intercept. The others absorb year
effects. Their ordered R² values round to .067, .242, .492, .526 and .589.
Results omits adjusted R². Computing it independently with the rank of
the complete design reproduces the retained values, including .554281
for the last model. See coclab-e5g8g.47.

Both checks compare exact included keys and verify the bundles offline.
They use prepared frames. Assembly of the source panels, coverage reports
and upstream provenance still need end-to-end recipe verification.

## Exact next steps

1. Treat the reconstructed top-50/top-150 panels as provisional candidates. Rerun the historical IV specifications on them and compare exact samples, estimates, standard errors, first-stage diagnostics, and AR sets with the retained report. Keep the earlier missing-file attempt as a separate run record; no original-file identity has been proved.
2. Verify historical population controls and count precision before adopting a replacement for the core rent shock study. Preserve the separate sensitivity check.
3. Verify the remaining IRS outflow checks, rent-growth coverage and adjusted R² report, and source lineage from the CLI.
4. Keep raw inputs, numerical tables, manifests, and hashes under the private output root. Publish only reviewed qualitative status here; follow the manifest and regeneration conventions in `docs/historical-baselines.md`.

No workflow in this note is certified byte-for-byte equivalent. IRS and R²
match the documented rounded claims; core rent shock has measured
discrepancies; supply-IV candidate panels now build, while estimation parity
remains unverified. Exact recipe parity also remains unverified for all four
studies.
