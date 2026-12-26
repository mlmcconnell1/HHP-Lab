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
