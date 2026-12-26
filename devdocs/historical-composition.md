# Historical composition workflow review

## Scope and status

The retained composition study covers seven channels and a pooled top-150 MSA
design: 2010-2020 and 2022-2025 (2021 excluded). Its documented reference is
[`composition_rent_population_findings.md`](composition_rent_population_findings.md).
The workflow remains `reference_only`; recipe parity is not established.

## Independent replay evidence

The current replay used a fresh private `$RUN_ROOT`, local inputs, and capped
BLAS threads. The rebuilt
`recipes/msa-rank51-150-longitudinal-2015-2025.yaml` recipe passed validation
and produced its panel. In frozen registry order, all seven composition panel
modules and `analyze_composition_rent_population_robustness` completed.
Evidence is in `$RUN_ROOT/trials.log`, `$RUN_ROOT/build.json`, the seven
`$RUN_ROOT/build_*_composition_panel.json` files, and
`$RUN_ROOT/composition_rent_population/`.

| Channel | Retained study vs current replay |
| --- | --- |
| Renter share (ACS5 B25003) | Retained: 1,750 levels / 1,450 one-year FD rows, 2010-20 + 2022-25; median renter share .346. Current: 1,500 / 1,200 rows, 2015-20 + 2022-25; median .346603; 1,090 complete share FD rows. |
| Household size (ACS1 B25010) | Retained: 1,750 / 1,450 rows, 1,078 complete main FD rows. Current: 1,500 / 1,200, 1,078 complete renter-size FD rows. |
| Recent-mover income (ACS1 B07011) | Retained: 1,750 / 1,450, 1,078 complete different-state ratio FD rows. Current: 1,500 / 1,200, 1,078 complete; median different-state mover / total income ratio .895523. |
| Local income (ACS1) | Builder completed on the current 1,500-row panel. The retained findings cover 1,750 rows. Check which omitted rows entered estimation. |
| Employment / labor force (ACS1 B23025) | Same 1,500 vs 1,750 row-window difference; current builder and robustness module completed. |
| Income inequality (ACS5 B19083) | Same row-window difference; current builder completed. |
| Housing-cost burden (ACS5/ACS1) | Same row-window difference; current builder completed. |

The current input omits 2010–2014 (250 MSA-years). Both designs exclude 2021.
The current renter-share median rounds to .347, slightly above the retained
.346. Equal complete-case counts alone cannot establish identical membership.
Detailed regression tables are under `$RUN_ROOT/composition_rent_population/`.

## Gaps and next steps

The shared builder at `edd6fa3` combined 2010–2025 top-50 and 2015–2025
rank 51–150 panels. Change `2fc8fae` switched to one 2015–2025 source.
The five earlier years for 50 MSAs explain the 250-row difference.

In a private sensitivity run (`historical-window-wljC6LdQ/check.py`), we
combined 750 reconstructed top-50 rows with 1,000 rank 51–150 rows. Only
the top 50 contributed before 2015. We checked for duplicate MSA-year keys
and excluded 2021. The isolated loader used its usual 2015–2025 filename,
with the actual 2010–2025 coverage and input hashes recorded in provenance.
All seven builders returned 1,750 levels and 1,450 adjacent-year differences.
The four ACS1 screens retained 1,078 complete differences each. Renter share,
Gini and rent burden had 1,090 each, and household formation had 1,096.
The combined robustness workflow completed.

Before adopting this window, verify original membership, missingness,
coefficients and standard errors against the retained study evidence.
Preserve the ACS lag, exclusions, transformations and fixed effects. Follow
[`historical-baselines.md`](../docs/historical-baselines.md) for shared
regeneration and private evidence practices.
