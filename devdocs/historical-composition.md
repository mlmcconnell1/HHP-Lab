# Historical composition workflow review

## Scope and status

The retained composition study covers seven channels and a pooled top-150 MSA
design: 2010–2020 and 2022–2025 (2021 excluded). Its documented reference is
[`composition_rent_population_findings.md`](composition_rent_population_findings.md).
The current production builder still uses the 2015–2025 window, so recipe and
production parity are not established.

## Prior independent replay evidence

The earlier independent replay used a fresh private `$RUN_ROOT`, local inputs,
and capped BLAS threads. The rebuilt
`recipes/msa-rank51-150-longitudinal-2015-2025.yaml` recipe passed validation
and produced its panel. In frozen registry order, all seven composition panel
modules and `analyze_composition_rent_population_robustness` completed.
Evidence was retained in `$RUN_ROOT/trials.log`, `$RUN_ROOT/build.json`, the
seven `$RUN_ROOT/build_*_composition_panel.json` files, and
`$RUN_ROOT/composition_rent_population/`.

| Channel | Retained study | Initial current replay |
| --- | --- | --- |
| Renter share (ACS5 B25003) | 1,750 levels / 1,450 one-year FD rows, 2010–2020 + 2022–2025; median renter share .346 | 1,500 / 1,200 rows, 2015–2020 + 2022–2025; median .346603; 1,090 complete share FD rows |
| Household size (ACS1 B25010) | 1,750 / 1,450 rows, 1,078 complete main FD rows | 1,500 / 1,200 rows, 1,078 complete renter-size FD rows |
| Recent-mover income (ACS1 B07011) | 1,750 / 1,450, 1,078 complete different-state ratio FD rows | 1,500 / 1,200, 1,078 complete; median different-state mover / total income ratio .895523 |
| Local income (ACS1) | 1,750 rows | Builder completed on the current 1,500-row panel |
| Employment / labor force (ACS1 B23025) | 1,750 rows | Current builder and robustness module completed on 1,500 rows |
| Income inequality (ACS5 B19083) | 1,750 rows | Current builder completed on 1,500 rows |
| Housing-cost burden (ACS5/ACS1) | 1,750 rows | Current builder completed on 1,500 rows |

The initial replay omitted 2010–2014 (250 MSA-years); both designs excluded
2021. Equal complete-case counts did not establish identical membership. The
replay renter-share median rounded to .347, slightly above the retained .346.
Detailed regression tables were in
`$RUN_ROOT/composition_rent_population/`.

The shared builder at `edd6fa3` combined 2010–2025 top-50 and 2015–2025
rank 51–150 panels. Change `2fc8fae` switched to one 2015–2025 source. The
five earlier years for 50 MSAs account for the 250-row difference.

## Extended-window evidence

An opt-in local test compares the sensitivity output with the retained
2015–2025 channel outputs and a candidate vintage tree. Set
`HHPLAB_HISTORICAL_WINDOW_DIR` to the extended-window output directory and
`HHPLAB_HISTORICAL_VINTAGE_DIR` to the candidate vintage directory, then run:

```bash
.venv/bin/pytest -q tests/test_historical_window.py
```

The checked run used `$HOME/HHP-Output/historical-window-wljC6LdQ` and
`$HOME/HHP-Output/historical-vintage-0kEk7xG2`. All seven channel level files
contain 1,750 MSA-years; their first-difference files contain 1,450 adjacent
year pairs. The retained channel files contain 1,500 levels and 1,200
differences. The exact retained key set is present in the extended outputs,
and the 250 added keys are the 50 candidate top-50 MSAs in 2010–2014. Both
windows omit 2021. Every channel's raw ACS measure fields match on the shared
2015–2025 keys.

The test independently derives adjacent-year keys from each levels file.
It compares exact complete-case membership for the main screen in each
channel across windows. All seven sets match. The earlier history changes
the BPS lag sample described below.

The base panel was rebuilt from current inputs. PIT-derived fields and
first-difference fields can therefore differ on shared keys even when the
raw ACS channel values and membership match. The extended window is a
sensitivity result, not an exact reproduction of retained regression
estimates or standard errors. Review the per-channel regression output before
interpreting a coefficient change as a window effect.

## BPS lead sample

The BPS test reconstructs complete lead-model membership from adjacent
differences and requires the saved regression table to agree. The extended
run has 660 complete rows across 131 MSAs. The retained window has 613 rows;
all 613 remain, with 47 additional 2016 observations. These added observations
become available because the extended top-50 history supplies a 2015
first-difference for the lagged BPS change. The result demonstrates that the
lead sample changes under the longer window, even though the BPS regression
still has incomplete coverage.

The three model targets (estimate, p-value) are recorded to six decimal
places. Current window: year FE (.004506, .494142), state-year FE (.012806,
.115489), and region-year FE (.002397, .742941). Retained 2015–2025: year FE
(.004030, .549132), state-year FE (.012382, .126703), and region-year FE
(.002749, .708053). The test checks both sets against their retained parquet
tables and confirms that all 47 added rows belong to candidate top-50 MSAs.

## Candidate vintage limitations

The candidate top-50 panel reconstructs 2010–2014 rows from current PIT and
PEP inputs and selects the top 50 using 2020 PEP population. It is not proof
of the original historical top-50 membership. Rank 51–150 remains limited to
2015–2025, so the extension adds only the top 50 before 2015. The candidate
reconstruction has no pre-2015 ZORI for the wider cohort. These limits prevent
claiming a complete historical top-150 comparison or exact reproduction of
the original study's membership, missingness, coefficients, and standard
errors.

The private run also recorded the seven builder summaries, regression tables,
and the pooled robustness result under
`$HOME/HHP-Output/historical-window-wljC6LdQ`. Follow
[`historical-baselines.md`](../docs/historical-baselines.md) for shared
regeneration and private evidence practices.

In the private sensitivity run, 750 reconstructed top-50 rows were
combined with 1,000 rank 51–150 rows through an isolated pooled-loader slot.
The recorded panel had unique MSA-year keys and excluded 2021. Its provenance
included actual 2010–2025 coverage and input hashes. All seven builders
returned 1,750 levels and 1,450 adjacent-year differences; the four ACS1
screens retained 1,078 complete differences each, renter share, Gini, and
rent burden had 1,090 each, and household formation had 1,096. The combined
robustness workflow completed. These results are sensitivity evidence,
not a verified historical roster: original membership, missingness,
coefficients, and standard errors still require historical source evidence.
