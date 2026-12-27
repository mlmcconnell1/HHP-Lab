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
| Supply IV | Retained top-50 long-difference OLS is 1.605 (n=50), permits IV 0.949 (F=17.5); retained top-150 complete-case OLS is 0.589 and IV −1.329 (n=136). | Locked Results checks now reproduce the top-50 BPS and Saiz specifications and top-150 OLS, IV, reduced form, and AR interval. The 146-to-136 sample difference is accounted for by model-wise missingness. The exact historical source panel is still unavailable, and the retained top-150 candidate's integer PIT allocation differs slightly from the historical estimates; fractional-count sensitivity restores the reported rounding. |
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

## Locked rent-shock and asymmetry comparisons

The [five controlled and sensitivity models](../docs/historical-comparison.md#private-cli-evidence)
use the approved replacement series. Keep population growth explicit in
the main comparison. The state-year slope is 1.795573 with cluster t
p = .01054. Omitting population growth reproduces the historical helper’s
1.787410 with Results p = .01124. Neither supports a 1% significance claim.

The separate private project at
`$HOME/HHP-Output/rent-asymmetry-Bf4IsZE1/trial/rent-asymmetry`
checks both historical baselines and 12 asymmetry models. Its bundle
manifest SHA-256 is
`368769534f2500eae7911527673a55f8884ddccfca94455ce7a5e5d554f3e800`.
The recipe pins the common top-150 source and uses annual differences.
All included keys, focal slopes and clustered standard errors match the
reconstructed reference. Using cluster t instead of normal tails for
coefficients and slope differences leaves the 5% decisions unchanged.

Only 27 of 1,090 pooled observations have rent decreases. Tests of equal
slopes give p = .821 with year effects and .309 with state-year effects.
For the top 50, just ten observations have decreases. The year-effects
test gives p = .0060, rising to .0936 with state-year effects. Restricting
to at least 80% rent coverage gives .0165 and .1403 respectively.
The top-50 pattern is sensitive to the fixed effects. Avoid a general
claim that rent increases and decreases have different associations.

```bash
umask 077
trial=$(mktemp -d "$HOME/HHP-Output/rent-asymmetry-XXXXXXXX")
HHPLAB_HISTORICAL_VINTAGE_DIR="$HOME/HHP-Output/historical-vintage-0kEk7xG2" \
HHPLAB_HISTORICAL_RENT_ASYMMETRY_OUTPUTS="$trial/trial" \
  .venv/bin/pytest -q tests/test_historical_rent_asymmetry.py
```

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
The six outflow sensitivity samples also passed locked CLI replay. All
12 terms match on keys, estimates and standard errors, with no changes
at .05. The pooled levels and differences reproduce exactly.

Each of the five rent-growth regressions uses the same 281 observations
from 106 metros in 2016–2018. The first model represents year effects with
explicit 2017 and 2018 indicators and an intercept. The others absorb year
effects. Their ordered R² values round to .067, .242, .492, .526 and .589.
Results now records adjusted R² using complete design ranks 3, 4, 11,
18 and 23. The five values round to .060688, .233319, .473272, .495783
and .554281. The retained coverage table also matches.

Both checks compare exact included keys and verify the bundles offline.
The [private CLI checks](../docs/historical-comparison.md#expanded-private-replay)
bind the prepared frames to their immediate sources. See the original
baseline manifests for earlier preparation and exclusions.

## Supply instrument check

On the same 50 long differences for 2015–2025, omitting population
growth gives a first-stage loading of .022062 and F of 2.4489. Restoring the
documented control yields .091326 and 17.4740. Independent OLS confirms the
loading and F. Results' locked 2SLS slope is .947568 with integer prepared PIT
counts; the retained note reports .949. The fractional-allocation sensitivity
returns .948854, which rounds to .949, so this discrepancy is explained by
PIT count precision. The same restoration returns the historical OLS
rounding. The AR interval remains wide and includes zero (p about .61).

The two top-50 Saiz alternatives are also locked in Results. Saiz inverse
elasticity gives −130.043 (F=.00351) and undevelopable-land share gives
−78.544 (F=.01009); both are effectively unidentified by their first stages.
The BPS reduced form is .086538 (SE=.168402, p=.609745), matching the note's
rounded .087. Results confirms these are 49-row Saiz samples and a 50-row BPS
sample.

For the top-150 retained candidate, the complete-case build manifest has 146
MSAs after excluding four Connecticut MSAs with missing 2010–2014 BPS. Within
those 146 rows, one lacks the unsheltered outcome and nine lack rent growth;
all 10 have population and BPS values. Thus OLS and 2SLS each use 136 rows,
while the BPS reduced form uses 145. The locked current Results slopes are
.588262 (OLS), −1.329674 (2SLS; F=36.6726), and −.028299 (reduced form).
The historical note gives .589, −1.329, and −.028, respectively. Restoring
fractional PIT counts gives .589125 and −1.329044, which match the reported
rounding. The 2SLS AR grid gives [−4.50, +1.25]. These results reconcile the
sample-size difference and the remaining slope rounding on the candidate
inputs; they do not establish byte-level or membership identity with the
original historical panel, whose files were not retained.

## Exact next steps

1. Compare the original top-150 membership and source values if the historical panel or its complete key list is recovered. The current candidate reproduces the reported rounded top-150 results after restoring fractional PIT counts, but cannot certify original input identity.
2. Retain the separate population-control and count-precision sensitivity checks for the core rent study.
3. Keep raw inputs, numerical tables, manifests, and hashes under the private output root. Publish only reviewed qualitative status here; follow the manifest and regeneration conventions in `docs/historical-baselines.md`.

IRS and R² reproduce the documented rounded claims. The core rent
comparison and supply estimates retain the qualifications above.
