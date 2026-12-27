# Historical sanctuary roundtrip

This note records the reproduction contract for `coclab-e5g8g.23` and the
inference review in `coclab-0c9tt`. The historical target is
`analyze_sanctuary_longdiff_robustness`: unsheltered growth, sheltered growth,
and bed growth, each estimated with HC1, primary-state clustered errors, and
California excluded with HC1. The historical analysis derives outcomes from
the pooled 2015/2025 panel and HIC MSA rollups, then joins the DOJ sanctuary
indicator by zero-padded MSA ID. It uses normal-reference p values for HC1 and
clustered covariance.

## Roundtrip status

The private bundle passed integrity and offline replay. All nine comparisons
matched the regenerated Python reference for MSA membership, counts,
coefficients and standard errors. The clustered fits also matched state counts.
The Results t reference left all nine decisions at 5% unchanged. Exact
significance labels still matter. For bed growth excluding California the
B2018 run gave a normal p-value of 0.000460 and a t-based p-value of
0.001126. Using B2020 for 2015 instead, those values were 0.000349 and
0.000912. The latter run agrees with the reported bed-growth coefficient
at displayed precision. For state-clustered bed growth in that run, p changed
from 0.000076 to 0.000473.
For sheltered growth with state clustering the change was 0.000021 to
0.000211. Do not carry the old p < 0.0001 wording into a new analysis.
The [original table](state_level_robustness_rechecks.md) also differs from
the regenerated Python results at reported precision.

## Replacement decision

Use the approved 2015–25 top-50 panel and the documented 2015 B2020
and 2025 B2024 HIC rollups for the reconstructed comparison. This choice
keeps the same HIC series as the pooled Vera comparison. The earlier
boundary sensitivity remains above. The original HIC bytes are unconfirmed.

The [private CLI trial](../docs/historical-comparison.md#private-cli-evidence)
under `cli43-tvFARAr6/sanctuary-longdiff` retained the recipe, parent
digests and prepared input. The manifest SHA-256 is
`c7b5587f28164045941f9e33d457a3956b5ea2d6936fdc2a589a3f54bee61a9b`.
The preparation uses the retained Python helpers for the two endpoint
joins and primary state. The recipe runs independently of the reference
command. All nine slopes and robust standard errors agree with the
reconstructed reference, with 50 metros overall and 43 excluding California.

Report the Results t-based tests. None of the three unsheltered estimates
is significant at 5%. All six sheltered and bed estimates are significant
at 5%. Report exact p-values for the smaller tails, including .000307 for
sheltered growth excluding California. This also exceeds .0001.

## Private rerun

Set the historical root before importing HHP-Lab so read paths resolve to the
recovered source cache:

```bash
export HHPLAB_OUTPUT_ROOT="${RUN_ROOT:?set the reconstructed input root}"
export HHPLAB_SANCTUARY_PRIVATE_ROOT="$(mktemp -d)/sanctuary"
export OPENBLAS_NUM_THREADS=1
export MKL_NUM_THREADS=1
export OMP_NUM_THREADS=1
```

Run the synthetic and private checks together.

```bash
.venv/bin/python -m pytest -q tests/test_historical_sanctuary.py
```

The test supplies prepared inputs to `run_results` and saves source and
manifest digests and model comparisons in the private `comparison.json`.
