# Historical overdose PSH roundtrip

The earlier inventory note listed the overdose lag reconstruction as blocked
because its HIC input glob bypassed the configured output root and required
panels were absent. The panel and its HIC inputs were rebuilt in
a private historical output root, including the configured HIC glob fix. The
roundtrip below used those retained panel inputs; it did not rerun source
ingestion or write into that root.

## Roundtrip result

The opt-in integration check is `tests/test_historical_overdose.py`. It builds
a RecipeV2 pilot for the four retained PSH lag models, injects the real panel
through `run_results(panel_frames=..., private=True)`, and checks the generated
bundle with `verify_bundle`. It compares each legacy helper sample’s MSA-year
membership, cluster count, focal estimate, standard error, p-value, and the
conventional `p < 0.05` claim.

All four model samples matched exactly, and the private Results bundle passed
integrity and reproducibility verification. Estimates matched to floating
point precision. Recipe clustered uncertainty is larger because its inference
uses the CR1 small-sample correction and cluster-based degrees of freedom;
legacy inference uses the uncorrected clustered covariance and residual design
degrees of freedom. The p-value increased for each model, while none of the
four focal PSH claims crossed the 0.05 threshold. The private evidence records
exact p-value changes and membership digests.

The private `roundtrip-evidence.json` records panel and manifest digests, bundle path, row counts,
membership hashes, estimates, standard errors, p-values, significance claims,
and verification status. It is intentionally outside the repository.

## File-backed CLI comparison

The [private recipe replay](../docs/historical-comparison.md#private-cli-evidence)
in `cli43-dGmiqawi/overdose-psh-levels-lag` verified the lock, exact
included keys, PSH slopes and offline bundle replay for all four models.
The recipe binds the retained levels panel, which contains the lagged
measures and gap columns. Its preparation masks ineligible coverage
and requires two consecutive one-year intervals for the difference models.

| PSH lag | Year effects p | State-year effects p |
|---|---:|---:|
| Previous observed levels | .08442 | .63372 |
| Adjacent first differences | .07031 | .51964 |

None reaches 5% with Results cluster t inference. The remaining upstream
assembly check is tracked in `coclab-e5g8g.16`.

## Lag eligibility and sensitivity

The [original screen](overdose_homelessness_lag_screen.md) distinguishes
previous observations from adjacent years. In the B2020 candidate root,
the levels artifact has 750 unique MSA-years for 2020 and 2022–25. A key
intersection with the same MSA at year minus one reproduces the 450 FD
keys exactly (2023–25). Requiring a second adjacent predecessor leaves
300 keys (2024–25) before coverage and model-specific exclusions.

The PSH levels helper uses the previous observed year. Of 372 included
rows, 98 use 2020 PSH with 2022 outcomes. To isolate this gap, run
`analyze_overdose_psh_state_year_robustness.fit_spec` on the full levels
frame and again on `frame.loc[frame.year_gap.eq(1)]` for each entry in
`SPECS`. This filters already constructed lags. Do not recompute them
after dropping years. Using the historical covariance and tails gives
the following comparison.

| PSH specification | Previous observation, n / slope / p | Adjacent years only, n / slope / p |
|---|---|---|
| Levels, year effects | 372 / .09348 / .07949 | 274 / .09567 / .11189 |
| Levels, state-year effects | 372 / .01875 / .56110 | 274 / .04101 / .37398 |
| FD, year effects | 175 / .10150 / .06443 | 175 / .10150 / .06443 |
| FD, state-year effects | 175 / .03851 / .42982 | 175 / .03851 / .42982 |

The levels year-effects comparison crosses .10. All four stay above .05.
The FD models already enforce two adjacent transitions. Preserve the mixed
gap label in historical comparisons. The 274-row sensitivity isolates just
the current gap and does not reproduce the original study's separate B1
screen for other outcomes. This check covers eligibility, not CLI assembly.

The SHA-256 digests for `overdose_lag_levels.parquet` and
`overdose_lag_fd.parquet` are respectively
`685d009c091bc3d1d7f89b60d6868709d1631e64d603046b80dee6b4948a2245`
and `48b4f8e8a24d51e1c81e024c115fbd6723a5583098f17623d18c77392f14020e`.

## Rerun

Choose a new, empty private output directory for each run. Set the configured
historical output root before Python imports, then provide the recovered panel
and the new bundle root to the opt-in test:

```sh
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
HHPLAB_HISTORICAL_OVERDOSE_PANEL="${RUN_ROOT:?set the reconstructed input root}/overdose_lag/overdose_lag_levels.parquet" \
HHPLAB_HISTORICAL_OVERDOSE_OUTPUTS="$(mktemp -d)/overdose" \
.venv/bin/python -m pytest -q tests/test_historical_overdose.py
```

The regular test skips unless both private paths are explicitly set. Its output
root must be empty so the ledger and bundle remain isolated from prior runs.
