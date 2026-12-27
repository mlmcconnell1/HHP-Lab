# Historical comparison checks

These checks make the Results verifier's comparison behavior repeatable. The
routine CI fixture uses synthetic values. The BPS historical check is opt-in
because its retained baseline is private.

## Methodology policy

The study owner approved this policy on 2026-12-26. When a historical
number and a reproducible recipe disagree, investigate the difference
and use the method best supported by the study design and evidence.
Agreement with an old estimate or significance threshold is never a
reason to select a method.

Start with the [approved inputs](historical-baselines.md#approved-replacement-baselines).
Compare sample keys, source vintages, transformations, controls and
inference. Preserve the historical result and the reproducible comparison.
For a material discrepancy, record the cause or remaining uncertainty,
the chosen method and its effect on the claim in the existing Backing
Notes. Disclose material changes in any resulting publication. Keep
unresolved claims open. Once verified, use the reviewed recipe result
for publication and retain the original as developmental evidence.

## Routine fixture checks

```bash
uv run pytest -q tests/test_historical_comparison.py tests/test_historical_bps.py
```

The tests cover an unchanged estimate and standard error, a changed standard
error, same-size samples with different members, missing result output, and a
synthetic BPS correlation with an explicit excluded row. Sample membership is
compared by exact geography key sets. This fixture evidence exercises verifier
behavior; it does not establish parity with private study data.

## Private BPS prepared-correlation comparison

The retained BPS benchmark output directory must contain
`bps_valuation_distinctness.parquet`, `bps_valuation_ppi_benchmark.parquet` and
`bps_valuation_benchmark_summary.json`. Set the first environment variable to
that directory. Set the second to a new output path that does not exist yet;
the test refuses to reuse an existing path. Both paths remain local.

```bash
HHPLAB_HISTORICAL_BPS_DIR="$BASELINE_DIR" \
HHPLAB_HISTORICAL_BPS_OUTPUT_ROOT="$FRESH_PRIVATE_OUTPUT_ROOT" \
uv run pytest -q -s tests/test_historical_bps.py -k opt_in_private
```

The test feeds the retained prepared distinctness panel into `run_results`
through `panel_frames`, writes a private bundle, and runs `verify_bundle` on
that bundle. It checks exact included and excluded MSA key sets against the
prepared input, then checks the correlation row's `n` exactly against the
retained summary and Pearson `r` within absolute and relative tolerances of
`1e-12`. The tight tolerance allows only floating-point accumulation noise;
membership and count remain exact. The test writes
`historical-comparison-evidence.json` beside the bundle in the fresh output
root, leaving the verified bundle inventory unchanged. The record contains
SHA-256 digests for both retained inputs, the Results manifest and result JSON,
plus hashes of the canonical sorted included and excluded key lists. It records
counts and correlation values without copying the private key lists into the
evidence record.

The second private bundle checks the national annual series. It requires
all 25 years, excludes the 2000 base year from log changes and compares the
24 remaining years by key. Both Pearson coefficients matched the reference
within the same tolerance (annual 0.520868, cross-section 0.154582 rounded).

## Private CLI trials with prepared inputs

Run from the repository root with a fresh private output directory.

```bash
umask 077
trial=$(mktemp -d "$HOME/HHP-Output/prepared-XXXXXXXX")
HHPLAB_HISTORICAL_VINTAGE_DIR="$HOME/HHP-Output/historical-vintage-0kEk7xG2" \
HHPLAB_HISTORICAL_CLI_OUTPUTS="$trial" \
HHPLAB_HISTORICAL_PREPARED_REGRESSION_OUTPUTS="$trial" \
.venv/bin/pytest -q tests/test_historical_prepared_cli.py \
  tests/test_historical_prepared_regressions.py
```

The test stages a separate project for each input. Each contains its own
`recipe.yaml`, the input parquet and the Census 2023 MSA definitions.
Identity resampling before the join supplies the missing intermediate.
For the BPS cross-section, preparation adds 2014 as the explicit end of
the 2010–2014 period and records the parent digest. It leaves the original
cross-section untouched. For poverty, the annual panel needs no new key.
Both tests invoke Results check, lock, private run and verify through the
CLI. They require a matching lock, exact included keys and successful
offline replay. The BPS correlation matches at 316 metros and the rent
slope with population and poverty controls is 0.873345 on 1,364 rows.

The regression trials cover first differences in rent with state-year
effects, lagged overdose and PSH models, and sanctuary long differences.
Keep the generated projects private. Each recipe is relative to its own
project directory. Retain the inputs, recipe, lock and bundle together.

### Binding a prepared input

Use `hhplab/prepared_panel` version 1 for one local Parquet file with
unique, nonblank geography and year keys. Declare its native geometry,
key columns and exact years. Use an identity resample followed by a
single-dataset join and bind the resulting `geo_id` and `year` keys.
For a period statistic, set `reference_period` to the two integer endpoints
and use only the end year as the key. This labels a single observation
for the whole period.

Write a `prepared_panel` block in the Parquet provenance extras with
a versioned `preparation` name, `parents`, `source_lineage` and any
`reference_period`. Each parent requires a project-relative path, SHA-256
and lowercase `provider/product` source ID. Map each resampled measure to
its contributing parent IDs. Copy this block into dataset `params` and add
the finished file's `sha256`. See `tests/test_prepared_results.py` for a
two-source example using catalog evidence.

The historical trials pin immediate inputs. An intermediate with unknown
upstream terms retains its own source ID and unknown status. A digest
establishes file identity. It cannot establish who produced the original
data, whether a preparation was scientifically appropriate, or which
original license applied.

The [prepared-panel working intent](../.elements/plans/prepared-panel.intent.json)
assigns these responsibilities to existing modules. The adapter declares
the contract. The input resolver checks actual bytes, parents, schema,
keys and time semantics at preflight and execution. The planner binds
declared digests and preparation details into the specification. The runner
preserves column sources for permissions and citations. Offline verification
compares the consumed digest, bundled measure lineage and permission evidence
with the resolved recipe. Only a fresh check or run reopens the local parents.

## Inference decisions for regenerated references

Keep the historical helper outputs as the record of the original methods.
For migration use the existing Results inference conventions explicitly and
retain the difference as a method change. No new estimator default or
historical compatibility switch is needed. Review the updated intervals and
claim wording before adoption. The private checks under
`$HOME/HHP-Output/historical-checks-fixMwFaF` use the B2020 candidate HIC
rollups for 2015–2019. The earlier B2018 comparison is in
`$HOME/HHP-Output/historical-checks-lRkz03rM`. Reproduce them from the
linked study notes with the respective [input roots](historical-baselines.md).

| Pilot | Comparison and choice |
|---|---|
| [Overdose](../devdocs/historical-overdose.md) | Four PSH slopes and samples agree. Apply CR1 with cluster-count minus one t degrees of freedom. The four p-values rose by 0.00493–0.08981. All remain above .05. |
| [Rent](../devdocs/historical-noncompositional.md) | Four designs, ten terms. Keep CR1, use cluster t tails in place of normal tails. The largest p increase is .00230. No .05 decision changes. |
| [Sanctuary](../devdocs/historical-sanctuary.md) | Nine comparisons. Use residual t degrees of freedom for HC1 and state-count minus one for clustered fits. No .05 decision changes. The state-clustered sheltered and bed estimates cross .0001. The California exclusion for beds also depends on HIC vintage at .001. |

Require identical unique keys, inclusion and exclusion reasons, join
cardinality, fixed-effect labels and cluster mapping before numerical review.
For coefficients and standard errors use absolute tolerance 1e-10 and relative
tolerance 1e-8 per §14.2. Check any specified covariance correction separately.
Record the reference, input and bundle digests with the result keys in
Backing Notes. Investigate different inputs before diagnosing implementation
drift. For each applicable sensitivity, compare derived measures, diagnostics
and direction against the study's actual criteria. A change in any displayed
threshold needs a claim review even when the 5% decision is stable.

## Private CLI evidence

All five trials passed on 2026-12-26. The expanded run added four rent
models and both adjacent-year PSH models. Under
`$HOME/HHP-Output/cli43-dGmiqawi`, run `sha256sum -c trial.sha256`
to check the staged recipes, input files and bundle manifests. Results
verification additionally checks the files listed inside each manifest.

| Project | Verified comparison | Scope for adoption |
|---|---|---|
| `bps_valuation_distinctness` | 316 metros, period-end Pearson correlation | Distinctness only |
| `poverty_longitudinal_levels` | 1,364 observations, rent coefficient 0.873345 | Levels with population and poverty controls |
| `core-rent-fd` | Five first-difference models. With state-year effects and population growth, rent coefficient 1.795573, p = .01054 | Evidence at 5%, insufficient for a 1% claim |
| `overdose-psh-levels-lag` | Four models with year and state-year effects | Levels use the previous observation across the 2021 gap. First differences require two adjacent intervals. |
| `sanctuary-longdiff` | Three outcomes under three specifications, including California exclusion | Use the revised t-based thresholds above |

## Scope

The BPS private check rebuilds the national index and 2010–2014 distinctness
frame from the hashed curated county and MSA inputs and embedded BLS series.
It compares both Parquet tables, both CSV digests and the complete coverage
summary. Source ingest and county aggregation precede this check. Python
retains the preparation, while locked Results recipes handle both correlations,
sample membership, bundle creation and offline replay. The retained summary
lacks per-MSA keys, so membership is checked against the distinctness Parquet.

## Expanded private replay

Use the approved replacement baselines and the separate extended BPS
window. Run from the repository root with the historical curated inputs
available. Each test stages its own prepared inputs, checks and locks a
recipe, runs privately and verifies offline. The lock binds the prepared
data and its declared parents. Earlier source preparation still relies on
the retained helpers and the [baseline record](historical-baselines.md).

```bash
umask 077
trial=$(mktemp -d "$HOME/HHP-Output/roundtrip-XXXXXXXX")
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 HHPLAB_NON_INTERACTIVE=1
export HHPLAB_OUTPUT_ROOT="$HOME/HHP-Output/historical-vintage-0kEk7xG2"
export HHPLAB_HISTORICAL_VINTAGE_DIR="$HHPLAB_OUTPUT_ROOT"
export HHPLAB_HISTORICAL_WINDOW_DIR="$HOME/HHP-Output/historical-window-wljC6LdQ"
export HHPLAB_HISTORICAL_IRS_DIR="$HHPLAB_OUTPUT_ROOT/irs_migration_pooled"
export HHPLAB_NONCOMPOSITIONAL_REAL_DATA=1 HHPLAB_NONCOMPOSITIONAL_PRIVATE_ROOT="$trial/noncomp"
for study in BPS COC IRS POVERTY FIT CORR LAG STOCK QCEW SUPPLY; do
  export "HHPLAB_HISTORICAL_${study}_OUTPUTS=$trial/$study"
done
.venv/bin/pytest -q tests/test_historical_{bps_channel,coc_2010,irs,poverty,r2,partial,overdose_panel,stock,qcew,supply_iv,noncompositional}.py
```

The December 26 verification record is under
`$HOME/HHP-Output/roundtrip-scale-yaOM6cD8`. Use the directories below
and `checksums.sha256`. Earlier attempts remain separate. In particular,
`BPS` used the superseded 613-row sample and `CORR` stopped during a
membership check. Neither supplies the adopted evidence.

| Evidence | Comparison and effect on interpretation |
|---|---|
| BPS660 | The extended window restores 47 leads. All three effects match the [660-row reference](../devdocs/historical-rent.md) in 131 metros. All three cluster-t p-values exceed .05. |
| COCfull | The retained builder reproduces 100 rows across 50 non-PR metros and 2010/2020. Replay preserves the measures and adds panel metadata. This is an endpoint comparison. |
| LAG | The [overdose rebuild](../devdocs/historical-overdose.md) matches 750 levels and 450 adjacent differences. All four PSH models retain their samples and 5% conclusions. |
| CORRfinal | Seven HIC categories for each study. The 35 overdose and 56 Vera annual correlations, 14 pooled correlations and 14 controlled correlations match on sample and coefficient. Eleven controlled associations pass .05 under either convention. These are descriptive associations. |
| FIT | All five models match on ordering, coverage, common keys, raw and adjusted R². The 281-row intersection limits generalization. |
| noncomp | All 30 terms across 12 [rent and population models](../devdocs/historical-noncompositional.md) retain their 5% classifications. |
| POVERTY | The longer rebuild has 1,750 levels and 1,450 differences. Seven models use the historical subsets with 1,364 levels or 1,090 differences. The [secondary result](../devdocs/historical-panel.md) remains sensitive to adding population growth. |
| QCEW and STOCK | Each rebuild matches 1,500 levels and 1,200 differences. Ten partially covered QCEW metro-years are excluded. The 18 labor-market and six stock models use 1,096 complete observations. All 30 reported terms match on slopes and standard errors with no 5% changes. |
| IRSfull | The pooled rebuild matches 1,350 levels and 1,050 differences. See [migration and supply](../devdocs/historical-supply.md) for inference and exclusions. |
| SUPPLYcontrol | Initial 50-metro specification. The [final reconciliation](#supply-reconciliation) accounts for the slope difference and checks the other models. |

### Inference in the Results contract

The pinned `historical-inference` intent keeps sample selection in the
recipe and estimation in the shared analysis layer. A Pearson analysis can
declare `partial_controls`. Fit both variables on an intercept and those
controls using identical complete rows, then correlate the residuals.
The two-sided Student t test uses n − 2 − k degrees of freedom for k
independent controls. The historical one-control tests used n − 2.
Preserve those p-values for comparison and use n − 3 for that design
going forward. Constant residuals and deficient controls yield explicit
reasons. Spearman rows carry no p-value.

For OLS with an intercept, adjusted R² equals
1 − (1 − R²)(n − 1)/(n − rank). The rank includes fixed effects.
Undefined fits carry a reason. This adjustment is unavailable for 2SLS.

## Composition, eviction and Vera replay

Use the environment and cohort roots in [Expanded private replay](#expanded-private-replay)
with a fresh trial directory. Run the two commands below in order so the
rebuilds validate the retained parents before downstream comparisons.

```bash
for study in COMPOSITION ROBUST EVICT VERA_PANEL TOP POOL PIT CORR; do
  export "HHPLAB_HISTORICAL_${study}_OUTPUTS=$trial/$study"
done
.venv/bin/pytest -q tests/test_historical_{composition,eviction,vera_panel,vera_top,vera_pool}.py
.venv/bin/pytest -q tests/test_historical_{composition_robustness,partial,vera_pit}.py
```

Private evidence is under `$HOME/HHP-Output/pulse-trial-OnXeSUqE`.
Use `inputs.sha256` for source fingerprints, `checksums.sha256` for
verified artifacts and `verified-thresholds.txt` for term-level changes.
Each study uses the retained preparation helpers followed by the Results
CLI. The comparisons apply to the approved replacement inputs.

| Evidence directories | Coverage and interpretation |
|---|---|
| `comp1`, `rob4` through `rob8` | [Seven primary screens and 11 robustness groups](../devdocs/historical-composition.md). All 183 models reconcile after accounting for the fixed-effect correction. |
| `EVICT` | [Eviction timing](../devdocs/historical-rent.md) covers all 12 models, including reverse timing and placebo checks. |
| `VERA`, `TOPfinal`, `POOLfinal` | [Contemporaneous and longitudinal Vera panels](../devdocs/historical-vera.md) with both longitudinal first-difference outputs. |
| `HIC/vera`, `PIT/vera-pit` | All 100 Vera annual, pooled and controlled pairs with exact membership and offline replay. |

## Supply reconciliation

The [long-difference checks](../devdocs/historical-supply.md) use the
approved reconstructed panels. Original row-level membership is unavailable.
Six rebuilt tables and the Saiz match audit agree exactly with the approved
inputs. Of 146 metros after Connecticut exclusions, nine lack rent growth
and one lacks the outcome. This leaves 136 for IV and 145 for reduced form.

The sensitivity check restores fractional unsheltered counts for the top 50
only, after checking that truncation gives the retained counts. It reproduces
the printed long-difference OLS and permits IV slopes. For the nine annual
models, fractional counts and the uncorrected clustered sandwich reproduce
the [historical table](../devdocs/supply_instrument_iv.md) within display
precision. Intermediate rounding matters. For example, early OLS gives
1.084546 (1.085 then 1.09), unavailable-land SE gives 11.614688 (11.615
then 11.62) and early permits p gives .758475 (.7585 then .759).
This explains the scale of the differences without establishing the exact
historical rounding procedure.

Use the approved integer counts, explicit year effects and CR1 with
cluster-count minus one degrees of freedom. Independent matrix calculations
check slopes, SEs, p-values and first-stage F on each recipe sample.
Annual OLS is 1.580 (SE .556, p=.0066). With the exposure main effect,
permits IV is −11.433 (SE 8.131, p=.166, F=12.68). Omitting that main
effect gives p=.055, but remains an invalid identification strategy.
The annual association survives. These checks do not support a causal claim.

## Complete replay

Use Bash in the checkout with the development environment, curated store and
[approved private inputs](historical-baselines.md). Run the following in a
fresh shell. For one study, use only the file suffixes in the
[lookup](reference-study-workflows.md) after setting the same environment.
The checks materialize study-specific projects and compare them with the
archived inputs. They require local data and can take several minutes.

```bash
umask 077
trial=$(mktemp -d "$HOME/HHP-Output/study-replay-XXXXXXXX")
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 HHPLAB_NON_INTERACTIVE=1
export HHPLAB_OUTPUT_ROOT="$HOME/HHP-Output/historical-vintage-0kEk7xG2"
export HHPLAB_HISTORICAL_VINTAGE_DIR="$HHPLAB_OUTPUT_ROOT"
export HHPLAB_HISTORICAL_WINDOW_DIR="$HOME/HHP-Output/historical-window-wljC6LdQ"
export HHPLAB_HISTORICAL_IRS_DIR="$HHPLAB_OUTPUT_ROOT/irs_migration_pooled"
export HHPLAB_HISTORICAL_BPS_DIR="$HOME/HHP-Output/historical-baseline-bps-20261226/run-1/bps_valuation_benchmark"
export HHPLAB_HISTORICAL_BPS_OUTPUT_ROOT="$trial/benchmark"
export HHPLAB_NONCOMPOSITIONAL_REAL_DATA=1 HHPLAB_NONCOMPOSITIONAL_PRIVATE_ROOT="$trial/noncomp"
for study in BPS COC IRS POVERTY FIT CORR LAG STOCK QCEW SUPPLY DIAGNOSTICS COMPOSITION ROBUST EVICT VERA_PANEL TOP POOL PIT CLI PREPARED_REGRESSION; do
  export "HHPLAB_HISTORICAL_${study}_OUTPUTS=$trial/$study"
done
.venv/bin/pytest -q -rs --tb=short \
  tests/test_historical_{inventory,window,coc_2010,poverty,irs,supply_diagnostics,supply_iv}.py \
  tests/test_historical_{vera_panel,vera_top,vera_pool,overdose_panel,partial,vera_pit}.py \
  tests/test_historical_{composition,stock,eviction,qcew,bps,bps_channel,prepared_cli}.py \
  tests/test_historical_{composition_robustness,noncompositional,prepared_regressions,r2}.py
```

Check for skips before relying on the run. Keep the whole project with each
YAML, including inputs, definitions, lock and permissions. Inspect a generated
project from its directory with the checkout's `hhplab results check --recipe
recipe.yaml --json` and `hhplab results verify BUNDLE_PATH --json`. The BPS
benchmark uses `annual.yaml` and `distinctness.yaml`. For a new run use a
fresh project and output root. Never target the vintage directory for writes.
Use `hhplab results run --private --recipe recipe.yaml --json` after locking.

The final review is under `~/HHP-Output/final-replay-bJRjW1KI/review`.
Use `national3` for the benchmark, `diagnostics` for annual supply and
`SUPPLY` for long differences. Earlier attempts remain separate.
From `review`, run `sha256sum --quiet -c ../verified.sha256` to verify
the 2,444 files from the successful checks, including 49 Results bundles.
The national filename fix permits the US series to retain its actual
geography. Prepared-parent validation, exact sample checks, partial correlations
and inference corrections are shared across the affected families. The
deferred HF-Analysis simulation, paired-error and future study adoption work
(`coclab-sdn9q.8` through `.10`) has no additional output in this inventory.
This review covers private analytical reproduction. Public release still
requires source and permission checks.
