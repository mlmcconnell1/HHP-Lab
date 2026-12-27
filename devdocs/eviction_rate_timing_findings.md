# Eviction-rate timing and rent growth

**Archived provenance:** The command below records the historical top-150
workflow entrypoint; it is not a current CLI instruction. For a retained study,
use the [workflow lookup](../docs/reference-study-workflows.md) and
[private replay guide](../docs/historical-comparison.md). For supported new
research, use `hhplab results check --recipe <file> --json`, then
`hhplab results run --recipe <file> --json`.

Historical command:

```bash
uv run hhplab reference study eviction-rate-timing --json
```

The workflow tests same-year eviction-rate growth, a lagged channel, a lead
placebo, and reverse causality. Each timing model is estimated with year,
region-by-year, and state-by-year fixed effects and MSA-clustered errors.
Eviction Lab national coverage ends in 2018.

| Timing specification | Year FE p | Region x year p | State x year p |
| --- | ---: | ---: | ---: |
| Same year | 0.028 | 0.108 | 0.910 |
| Lag 1 channel | 0.119 | 0.327 | 0.695 |
| Lead 1 placebo | 0.299 | 0.373 | 0.588 |
| Reverse causality | 0.254 | 0.348 | 0.618 |

The reproducible input begins in 2015; an earlier run included unversioned
2010--2014 top-50 history and reported 324 lagged observations. Removing that
history leaves 274 lagged observations and does not change the null conclusion.

The only conventional year-FE signal is the descriptive same-year model. It
weakens monotonically and becomes null under state-by-year fixed effects.
Neither the lag channel nor its timing checks support an eviction-rate channel
to rent growth independent of shared state-level conditions.

The complete ladder is stored in
`outputs/eviction_rate_timing/eviction_rate_timing_regressions.parquet` with
embedded provenance metadata.
