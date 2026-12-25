# Results Phase 1 software acceptance

Reviewed December 15, 2026 against [revision 4](results-recipe-spec_2.md).
HHP-Lab owns recipe behavior and verification. HF-Analysis owns study choices
and HF-Publish reviews exact release candidates. The checks below used
synthetic panels. No real recipe was locked, no thresholds were selected
and no release was authorized.

## What the historical example can support

From the repository root, run
`hhplab results check --recipe recipes/examples/shelter-capacity-results.yaml --readiness --json`.
It returns a failed check with no plan. The four missing numeric criteria are
`delta_theta` (persons per bed, strictly between 0 and 0.5), positive
`delta_slope`, and the within-R² `fit_floor` and `fit_threshold` in ascending
order, allowing equality. The fifth marker, `coc_unemployment_source`, records
a pending design choice. Recipe parameters accept numbers or unresolved
markers. A number cannot configure a dataset. Resolving this choice requires
changing the source bindings or revising the analyses and their derivations.

| Input | Frozen MSA sites | CoC variant |
| --- | --- | --- |
| HUD PIT and HIC | Sum whole member CoCs at the 99% two-way overlap threshold. Use year-round ES + TH + SH beds, excluding RRH. | Native counts. Preserve the 2021 unsheltered and total mask and its effect on differences. |
| Geography | 64 MSAs and 84 distinct CoCs before holdouts. The [bound correspondence](../recipes/site-inputs/coc-boundary-compatibility-shelter-capacity.json) has 83 compatible records and one unknown, all in 2024. | The target uses 2024 geography. Apply historical decisions only to the pairs and analyses reviewed. |
| Population and rent | County PEP and prior-year tract ACS5 supply panel years 2015–2023. | Neither population nor median gross rent is present in the CoC output contract. |
| Unemployment | Metro LAUS is declared for 2015–2023. The local cache had no matching Census MSA 2023 files at review. | No native CoC LAUS input. County count allocation in `coclab-q3rdc` remains a proposed proxy. |
| Right to shelter | Annual MSA flags and population shares are bound for 2010–2024. | Annual CoC flags and shares are also bound. Retain the provisional baseline and coverage caveats for single adults, families and pregnant people. |

There is **no common year** between the bound site evidence and metro
covariates. The [pair ledger](../recipes/site-inputs/shelter-capacity-curation/README.md)
and decisions on `coclab-ff6fp.24` preserve narrower reviews for `subst_fd`.
They do not establish a complete historical panel across variants.

`hhplab list sources --json` and [the registry](../hhplab/sources/coverage.py)
record row and aggregate permission for the specified HUD counts, Census
ACS5 and PEP, and BLS LAUS. The generic RTS entry has unknown rights at
both levels. Require product-specific evidence for every actual input and
derived output before public inclusion. The example declares no findings.

## Acceptance evidence

| Contract | Verification |
| --- | --- |
| Unresolved example | `tests/test_results_integration.py` checks all five errors, refusal to lock, no ledger event or lock export, and refusal after filling only the numeric values. |
| Resolved example | The same suite supplies synthetic panels, checks variant membership and diagnostics, locks a fixture and runs it. The four statuses are execution `complete`, diagnostics `pass`, findings `all_evaluated` and distribution `private`. Both integrity and reproducibility pass after moving the bundle. |
| Distribution and failure paths | The runner, lineage, bundle, report and verify suites check permissions, withholding, partial output, tampering and replay. The private fixture alone cannot establish public eligibility. |
| Architecture | The [reconciliation record](../.elements/plans/results-recipe-v2.phase-1-acceptance.json) lists all 75 exact matches, source and view witnesses, pin and owners. The seven directory anchors use the final gate owner. The [layer policy](../architecture_layers.toml) and architecture tests enforce containment, import direction, scoped cycle checks, responsibility and ownership. No intent or exception changes were needed. |

The focused run covered `tests/test_results_*.py`, `tests/test_*recipe*.py`,
site results integration, architecture layers, CLI JSON output and schema
contracts. Of 1,956 cases, 1,938 passed in the main batch. The 18 results
architecture and integration cases passed separately. The final report
and integration rerun passed all 19 cases. With the release gate active,
the combined architecture, layers, integration and report rerun passed
all 464 cases.

## Decisions before publication

On December 15, 2026, Matt chose augmented MSAs for publication because
of the source gaps above. The frozen 99% recipe remains a historical
example for testing. This resolves HF-Analysis `hfa-4h2` and ends the
conditional panel work in `coclab-82m6w`.

For [publication case 11](results-publication-spec.md#13-phasing), Matt
selected the same-year augmented-MSA study and its approved zero-reference
rule. The analysis and reporting decisions preceded the verification lock.
Run `64ddfc60f4f64da29ccca8ae91cfb497` matched that lock and reproduced
the frozen panel, sample, estimates and model fit. The finding remained
inconclusive. The tested alternative geography preserved all 197 service-area
assignments and 996 control crosswalk rows. All 3,608 model values matched
the preserved annual inputs and pair ledger.

The archive passed independent replay from the prepared panel. Both strict
scratch renders and indexes passed, with the original model figure tested
separately from the Backing Notes. The reviewed table audit passed all 33
files. The owner accepted this evidence for Phase A. The receipt locations,
archive and manifest hashes are recorded in `coclab-results-publication-qwqse.9`.
HF-Publish retains the release checks and the separate approval process.
