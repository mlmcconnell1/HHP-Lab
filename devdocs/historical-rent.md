# Historical rent-channel reproduction review

Scope: eviction timing, QCEW, subsidized stock, Census BPS benchmark, and BPS rent channel. Results are direct `module.run()` calls in frozen order after rebuilding the rank 51–150 2015–2025 source panel and 2015, 2020, 2022–2025 HIC rollups. Evidence and numerical artifacts remain private under `$RUN_ROOT`.

## Retained versus current

- **Eviction:** `$RUN_ROOT/eviction_rate_timing/` reproduces the retained
  2015–2018, 150-MSA window and 274-row lag sample. Focal p-values match:
  same-year .028/.108/.910 and lagged .119/.327/.695 across year, region-year,
  and state-year FE. State-year same-year and all lag estimates are null.
- **Subsidized stock:** `$RUN_ROOT/subsidized_housing_stock/` reproduces
  retained household p-values .079/.035/.157 and voucher .065/.089/.209.
  Both region-year signals disappear with state-year FE. Current complete
  cases: 1,096 rows / 137 MSAs; retained note did not report n.
- **QCEW:** `$RUN_ROOT/qcew_labor_market/` has an executed screen (18 rent and
  unsheltered regressions; rent n=1,096 / 137 MSAs), but no retained estimate
  exists: its note is a county-native design recommendation. Current rent
  employment and real total-wage terms are positive under year FE (p<.001);
  employment stays positive under state-year FE (p<.001), real wages do not
  (p=.424), and real weekly wage is null in all tiers. This is a new screen.
- **BPS benchmark:** `$RUN_ROOT/bps_valuation_benchmark/` matches retained
  2024 BPS/PPI indexes 235.721/227.982, log-change r=.520868 (24 years),
  distinctness r=.154582 (316 MSAs), and 6,642/9,675 non-null MSA-years
  (68.65%). The low year is 2011 at 55.04% coverage; the MSA missingness rate
  correlates with log average permitted units at -.567. Retained output hashes
  and logical tables reproduce across two module runs; Parquet byte hashes
  differ only because provenance records each write time. A retained-input
  Results recipe now locks, executes, and verifies both annual log-change and
  distinctness correlations, including permission lineage and exact sample
  counts. The US series uses national panel geometry. Python preparation
  independently rebuilds all five benchmark artifacts from curated inputs
  and the embedded BLS series, including the coverage diagnostics.
  The retained summary's non-null share is 6,642/9,675 =
  0.6865116279069767; the baseline manifest records 0.6865116274509804, a
  4.56e-10 difference. The private check derives the share from the counts and
  tolerates that manifest rounding discrepancy. Missingness versus log
  permitted units is -0.5668129442981906.
- **BPS rent channel:** `$RUN_ROOT/bps_valuation_rent_channel/` matches
  retained contemporaneous estimates and reverse-placebo n (720 and 515).
  Retained lead n=660 is not reproduced: current n=613 / 131 MSAs;
  p=.549/.127/.708 versus retained .494/.115/.743. All tiers remain
  nonsignificant.

### BPS lead sample reconciliation

The base loader at `edd6fa3` included top-50 history from 2010. Change
`2fc8fae` starts the whole panel in 2015. Consequently the 2016 rent change
lacks the preceding 2014–2015 BPS change for those metros. In a separate
in-memory check, pivot the BPS MSA valuations by year, subtract the log of
2014 valuation from the log of 2015 valuation, and attach that lag to the
2016 top-50 rows only. Require adjacent source years and retain the original
missing-value and fixed-effect rules. With those 47 eligible rows restored,
`fit_clustered_fd_models` returns 660 observations across 131 MSAs and
coefficients .004506, .012806 and .002397 (p=.494142, .115489, .742941).
These match the reported values at displayed precision. Use the
[approved replacement keys](../docs/historical-baselines.md#approved-replacement-baselines)
and keep the rank 51–150 start year at 2015.

A second check ran the full BPS workflow against the reconstructed pooled
panel described in [the composition notes](historical-composition.md).
It independently reproduced the same three lead estimates, p-values and
660 observations across 131 MSAs. See the private run
`historical-window-wljC6LdQ/build_bps_valuation_rent_channel.json`.

## Recipe parity and next steps

The [eviction replay](../docs/historical-comparison.md#composition-eviction-and-vera-replay)
reads the curated national MSA covariate directly. It reproduces 600
levels and 450 adjacent differences. The three same-year specifications
each use 411 complete observations. The lag, lead placebo and reverse
timing specifications each use 274. All 12 models match on membership,
estimates and standard errors. The 24 reported terms retain their
classifications at .10, .05, .01, .001 and .0001 with cluster-t inference.

The [prepared Results replay](../docs/historical-comparison.md#expanded-private-replay)
verified exact BPS lead keys, estimates and standard errors across the
extended window. Cluster-t inference with 130 degrees of freedom leaves
all three associations above .05. Preserve the BPS PPI input and coverage
diagnostics. QCEW retains county aggregation and post-rollup wage
derivation before the 18-model recipe comparison.

For shared regeneration procedure see `docs/historical-baselines.md`. Use a
fresh private `$RUN_ROOT`; record revision, input hashes, vintages, command,
environment, outputs, and provenance. Log and module JSON/errors are
`$RUN_ROOT/trials.log` and `$RUN_ROOT/<module>.json` or `.error`.
