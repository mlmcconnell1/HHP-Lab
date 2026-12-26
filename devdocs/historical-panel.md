# Historical panel workflows

Isolated repeats cover poverty, top-50 PIT/contract rent, overdose lag, and
overdose/HIC correlations. Private artifacts are under `$RUN_ROOT`. Follow
[docs/historical-baselines.md](../docs/historical-baselines.md) for regeneration.

## Results against retained records

| Workflow | Current vs retained evidence | Status and remaining gap |
| --- | --- | --- |
| Top-50 PIT/contract rent | Current: 100 rows, 50 MSAs, 2010/2020, 49 columns. Matches retained grain, non-PR top-50 cohort and years. | Repeat passed. No retained numerical artifact/digest for value comparison; structural match only. |
| Poverty | Retained note reports 150 MSAs, 2010–2025 excluding 2021, FD `n=1090`. The candidate panel has 1,750 levels rows and 1,450 adjacent-year differences. | Both model sample counts match. The levels result crosses the .05 threshold in the candidate analysis below. |
| Overdose lag | Current levels/FD: 750/450 rows, 150 MSAs, 2020 and 2022–2025. Counts/window match retained screen. | Repeat passed. No retained parquet for row-level numeric comparison. |
| Overdose/HIC correlations | Seven pooled and 35 year results match retained coefficients, partial correlations, p-values and `n` at displayed precision. | Repeat passed; same-year correlation only, not causal evidence or recipe parity. |

## Discrepancy and parity path

The rebuilt `recipes/msa-rank51-150-longitudinal-2015-2025.yaml` output is
1,500 rows, 25 columns, 150 MSAs, 2015–2025. The retained rank-51–150
analysis input is 1,000 rows, 100 MSAs, ten years excluding 2021. The recipe
output is the top-150 source stage; filter ranks 51–150 and retained years
before comparing. This is a stage distinction, not evidence of changed results.

The later provisional reconstruction combines that current rank source with a
candidate top-50 panel and earlier PIT/PEP inputs for 2010–2014. Its poverty
outputs are under
`$HOME/HHP-Output/historical-reconstruction-OW1uQ4OR/poverty_longitudinal/`.
The build reports 750 top-50 level rows and 1,000 rank-51–150 rows, 1,750
total. Of 1,450 one-year differences, 1,090 are complete on the three primary
FD measures, matching the retained report's sample count. This count match
does not establish exact members or coefficient parity. The original top-50
file identity has not been proved.

### Prepared poverty comparison

The [retained report](poverty_covariate_recheck.md) describes both changes
and levels. The private `$HOME/HHP-Output/historical-poverty-RZyILhwa/check.py`
uses the B2020 candidate root, MSA clustering, retained singletons and
different fixed effects for the two designs. Both Results bundles passed
integrity and replay. Included MSA-year keys matched the complete cases in
the candidate inputs. Their agreement with the original keys is unknown.

| Comparison | Report | Candidate |
|---|---|---|
| First differences, year effects, 1,090 rows | Rent 1.921, adjusted 1.940 | Rent 1.914, adjusted 1.936 |
| First differences, state-year effects, adjusted | Rent 1.809, poverty 0.500 | Rent 1.803, poverty 0.538 |
| Levels, MSA and year effects, 1,364 rows | Rent 0.936 (p=.034), adjusted 0.874 (p=.068) | Rent 0.835 (p=.062), adjusted 0.787 (p=.111) |

The first-difference interpretation holds on the candidate sample. The
secondary levels check no longer supports describing a loss of significance
after adjustment. Verify the original model specification, members,
vintages and uncertainty convention before using that claim.

### Remaining checks

The overdose run used 500 rank-51–150 plus 250 top-50 rows. Only 2020
and 2022–2025 feed the study. Current category results match the retained screen.

Recipe parity is not established: the rank recipe builds an input panel, not
the poverty model, overdose lag specifications, or category correlations;
PIT/rent also lacks a demonstrated exact recipe replacement. Next: (1) compare
poverty's candidate exact sample keys and model outputs with the retained
report; (2) verify the reconstructed 100-MSA sample by key; (3) define recipe
contracts for cohort, years, vintages, allocation, filters, row counts and
tolerances, then preflight and compare outputs. Keep unavailable retained files
explicit as comparison limits. Evidence: `$RUN_ROOT/trials.log`,
`build_overdose_lag_panel.json`, `overdose_hic_category_correlations.json`,
`top50_msa_nonpr_coc_pit_contract_rent_2010_2020/`, and
`build_poverty_longitudinal_panel.error`. Rank-source panel and manifest:
`$RUN_ROOT/msa_rank51_150_longitudinal_2015_2025_source_top150/`.
