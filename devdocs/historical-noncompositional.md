# Non-compositional rent and population comparison

## Scope

This note records an independent real-data roundtrip for the retained
`noncompositional-rent-population` study and the non-compositional RecipeV2
parity issue. The rebuilt historical panel is read from
`HHPLAB_OUTPUT_ROOT`; the opt-in test writes its private bundle and numeric
evidence beneath `HHPLAB_NONCOMPOSITIONAL_PRIVATE_ROOT`.

## Result

The opt-in roundtrip passed on the retained 1,200-row first-difference panel.
For all four state-year and region-year specifications, RecipeV2 and the
retained Python helper selected the same MSA-year members, row counts, cluster
counts, coefficients, and clustered standard errors. Supply specifications
used 1,096 rows and 137 MSA clusters; seasonal/recreational-vacancy
specifications used 1,070 rows and 137 clusters.

The p-values differ because the retained helper reports normal-reference
cluster tests while RecipeV2 uses a t reference with `clusters - 1` degrees of
freedom. Across the ten reported terms, RecipeV2 p-values were higher by
0.0000018322 to 0.0022986. The 0.05 significance classifications did not
change: the seasonal vacancy coefficient remained significant in region-year
effects (p=0.04539 retained; p=0.04738 RecipeV2) and nonsignificant in
state-year effects (p=0.17619; p=0.17843). The supply interaction remained
nonsignificant in both tiers (p=0.06601 vs 0.06819; p=0.15544 vs 0.15773).
These results support computational parity for these four models and the
identified panel; they do not certify the upstream source preparation or
publication claims.

## Reproduction

With the retained panel and outputs present, run:

```sh
HHPLAB_OUTPUT_ROOT="${RUN_ROOT:?set the reconstructed input root}" \
HHPLAB_NONCOMPOSITIONAL_PRIVATE_ROOT="$(mktemp -d)/rent" \
HHPLAB_NONCOMPOSITIONAL_REAL_DATA=1 \
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 \
.venv/bin/python -m pytest -q tests/test_historical_noncompositional.py
```

The private evidence JSON includes exact input and bundle digests, the plan
digest, and term-level p-value comparisons. It stays under the private output
root and is not included in this repository.

## Scope of verification

The expanded comparison checks the rebuilt levels and first differences
against the retained tables. The primary and robustness files together
cover 12 models and 30 terms. The same keys, slopes and standard errors
survive replay. Switching from normal to cluster-t inference changes no
5% decisions among those terms. See the [private replay instructions](../docs/historical-comparison.md#expanded-private-replay).
