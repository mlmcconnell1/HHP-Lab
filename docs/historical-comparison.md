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
HHPLAB_HISTORICAL_VINTAGE_DIR="$HOME/HHP-Output/historical-vintage-0kEk7xG2" \
HHPLAB_HISTORICAL_CLI_OUTPUTS="$FRESH_PRIVATE_OUTPUT_ROOT" \
.venv/bin/pytest -q tests/test_historical_prepared_cli.py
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

This probe exposes a lineage gap. The private run accepts an unregistered
`hhplab/prepared_panel` product. The permissions record contains this
generic source with default unknown terms. The observed lock match alone
does not establish upstream parent identity. Before relying on this route,
validate the preparation and parent digests, key uniqueness, expected
columns and period, and propagate source-specific permissions and citations
through the bundle. Keep these trials private. See coclab-e5g8g.43.

The [prepared-panel working intent](../.elements/plans/prepared-panel.intent.json)
assigns these responsibilities to existing modules. The adapter declares
the contract. The input resolver checks actual bytes, parents, schema,
keys and time semantics at preflight and execution. The planner binds
declared digests and preparation details into the specification. The runner
preserves column sources for permissions and citations. The verifier must
distinguish verified parent bytes from a declaration that cannot be checked
offline. This is a pinned design for the remaining work.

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

## CLI limits

The comparison tests give the Python runner prepared frames directly.
A private CLI probe at `$HOME/HHP-Output/bps-recipe-binding-probe-20261226`
passed static checking but failed during the join because the pipeline
had no yearly resample intermediate. The original cross-section contains
observed-year counts and lacks a time key. The comparison fixture labels
the 2010–2014 period by its end year. A production recipe needs explicit
period semantics and a link to the parent inputs and their permissions.
Track that work in `coclab-e5g8g.43`.

## Scope

These BPS comparisons begin with prepared national and MSA outputs. Each
tests the Results correlation, sample membership, bundle creation, and offline
replay for that prepared panel. It does not reproduce the upstream Census BPS
ingest, county aggregation, 2010–2014 distinctness preparation, or all five
outputs of the historical benchmark workflow. It therefore documents prepared
correlation parity and verifier behavior, not full recipe adoption or source
pipeline migration. The retained summary does not contain per-MSA membership;
the exact member comparison is against the retained distinctness parquet
itself.
