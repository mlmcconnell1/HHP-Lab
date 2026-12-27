# BLS CPI metro geography and dated matching

This catalog supports local BLS CPI rent-series matching to metro anchors. It separates a CPI series' observed data range from the years when its geographic definition applies.

The Python functions live in `hhplab/sources/bls/cpi/geography.py`.

- `area_versions(cbsa=None)` returns current area definitions, series coverage, BLS predecessor names, dates, and BLS county sets. A predecessor's unknown start date stays unknown.
- `match_cbsa(cbsa, year, mode="historical", counties=None)` returns a series ID and diagnostic. Passing a caller-verified endpoint county set can establish an exact match to the BLS county set.
- `area_candidates(cbsa, year)` exposes alternative historical and backcast series where BLS observations overlap.
- `compare_endpoints(...)` checks a pair and reports exact, proxy, changed footprint, retired, unmatched, or gap status.
- `legacy_prices_mapping()` and `mode="legacy_prices"` reproduce the frozen mapping in `HF-Analysis/studies/rent/prices.py` as a separately labelled proxy comparison.

## Official basis and dates

The BLS 2018 geographic revision page is at https://www.bls.gov/cpi/additional-resources/geographic-revision-2018.htm. It says the new design began in January 2018, switched the PSU basis from MSAs to OMB CBSAs, split Riverside from the former Los Angeles-Riverside-Orange County index, and discontinued the combined Washington-Baltimore index. BLS calls Riverside a new index starting at 100.000. It also says the new Washington and Baltimore indexes are continuous with prior independent areas that had not been published, and that indexes with changed precise boundaries are still continuous. Statistical continuity therefore does not prove an unchanged footprint.

The BLS county definitions, names, and PSU codes are at https://www.bls.gov/cpi/additional-resources/geographic-sample.htm. BLS's series identifier guide is at https://www.bls.gov/cpi/factsheets/cpi-series-ids.htm. The local semiannual rent series in `prices.py` have IDs of the form `CUUS{area_code}SEHA`. Area S49A yields `CUUSS49ASEHA`.

`area_versions` records predecessor names and dates. The current footprint applies from 2018 even where a series has older observations. Predecessor geography start dates remain unknown when the transition table establishes only the end date. The eight predecessor series codes that end in 2017 are A104, A210, A212, A213, A214, A311, A421, and A425.

The county membership in `hhplab/sources/bls/cpi/counties.py` comes from the BLS appendix and is keyed by BLS PSU code. An exact match requires independent county membership for each endpoint. For an augmented MSA, pass the full membership of the augmented area at each endpoint.

## Coverage and overlaps

### Ingest a retained release

Set `CPI_DIR` to the directory containing the four original BLS files and
`NATIONAL_CPI` to the existing national parquet from `hhplab ingest cpi-u`.
This example requests national CPI-U, Riverside and the retired Pittsburgh
series. It checks the national reference on every run.

```sh
hhplab ingest cpi-bulk --input-dir "$CPI_DIR" \
  --pins docs/bls-cpi-release-20261226.json \
  --series CUUR0000SA0 --series CUUSS49CSEHA --series CUUSA104SEHA \
  --start-year 2015 --end-year 2023 \
  --national-reference "$NATIONAL_CPI" --json
```

Omit `--national-reference` for local-only extraction. Use a fresh
`--output-dir` to retain an independent run. Each release manifest records
the vintage, download date and SHA-256 of one observation file, `cu.series`,
`cu.item` and `cu.txt`. For another release, supply a new manifest with
its exact filenames and hashes. Keep the original files accessible for
offline verification. The command checks all four hashes before cache
reuse and reports conflicting data without replacing the artifact.

The output has one row per series and calendar year. Filter by `status`
before using `value`. An observed annual value comes directly from M13
or S03. Flagged values retain the original text and footnote codes.
Missing annual observations stay null, even when other periods exist.
The release and request are embedded in parquet provenance.

### December 26 comparison

The [release manifest](bls-cpi-release-20261226.json) pins four files from
https://downloadt.bls.gov/pub/time.series/cu/ by SHA-256. The catalog `cu.series` has digest
`6512b03ca6ff93a8b62ce77e904b97c1061d6eb79dfc5a8983ce46a52286c8a0`.
The observations in `cu.data.0.Current` have digest
`7706598ea74530fe0a4dafee669f8087d6da541fd305b2f9b22e59445df68064`.
`series_available` requires an S03 year in that snapshot. Its earliest
annual value is 1997 even when the catalog series began earlier.
The matcher never certifies a pre-2018 county footprint from the modern list.

On December 27, the 2015–2023 bulk extract matched all nine national
M13 values in the retained API parquet (SHA-256
`26421ea548c38ce063a5c6a1f4cbcc814fc1686c80931eec4bec694179f29984`).
The 21 current local series supplied 186 S03 observations. Riverside
had no S03 value for 2015–2017. The eight retired series supplied 24
observations through 2017 and had 48 out-of-coverage years thereafter.
All 210 available local values matched the retained file exactly. None
had observation footnotes. All 51 out-of-coverage values stayed null.

Series coverage is based on the pinned semiannual BLS `cu.series` catalog and S03 observations in the local BLS bulk file, reviewed 2026-12-27. Across the 21 `prices.py` areas, the pinned `begin_year` values are 1984 except S35A and S35E (2015), S35D (1987), S48A (2002), and S49C (2018). The pinned S03 file ends in 2025, so requests after 2025 are reported unavailable even where a series catalog entry has a later end year.

### Overlapping series in 2015–2017

- For Washington (CBSA 47900) and Baltimore (12580), A311 is the combined predecessor series through 2017. S35A and S35E are also present from 2015 as independent backcast series. `area_candidates` exposes both and labels the S-series candidates as proxies.
- For Los Angeles (31080), A421 is the predecessor series through 2017 and S49A has backcast observations. BLS's transition defines Riverside as newly separated, so the modern Riverside S49C series begins in 2018. The Riverside 2015–2017 `prices.py` mapping is therefore an unavailable-series gap, not a historical match.
- Other current areas can have pre-2018 series values, but their modern footprint dates remain 2018 and matches to pre-2018 CBSA anchors remain proxies unless separately verified.

`compare_endpoints` rejects unavailable observations, differing BLS area IDs, changed county sets, and unverified/proxy endpoints. It does not substitute a region or another metro. Retired historical local areas have no automatic local replacement.

## HF-Analysis comparison

`prices.py` maps 21 CBSAs directly to current S-area codes. The `legacy_prices` mode marks these matches as proxies. Comparing S03 levels in both prior calendar years reproduced all 307 inclusion decisions and all 37 available growth values across 12 metros. This verifies the legacy comparison only. Historical comparability still requires dated footprint evidence.

## Annual changes in a recipe or DataFrame

Use the installed CLI with a retained copy of the four files named in the
[release manifest](bls-cpi-release-20261226.json). From a private project
directory, set `LAB` to the HHP-Lab checkout and `BULK` to the retained directory.

```sh
hhplab ingest cpi-bulk --input-dir "$BULK" \
  --pins "$LAB/docs/bls-cpi-release-20261226.json" --all-metros \
  --start-year 2015 --end-year 2023 --json
```

`--all-metros` selects the national index and all current and predecessor
series in the catalog. To check the national levels, add
`--national-reference PATH_TO_CPI_U_PARQUET`. In a working copy of the
[Results example](../recipes/metro-cpi-rent-results.yaml), set
`targets[0].panel_policy.cpi_changes.path` to the project-relative
`output_path` and `sha256` to `output_sha256`. The example pins one retained
file. A fresh extraction can have different creation metadata and a different
file digest even when the series and values agree.

The example needs the 2023 Census metro universe and 2021–2023 ACS1 metro
files in the project data directory. It illustrates a descriptive table and
regression with a figure for panel years 2022–2024. Its sample differs from
the rent study. Set `RECIPE` to the working copy and `OUT` to a fresh private
output directory.

```sh
hhplab build recipe-preflight --recipe "$RECIPE" --output-root "$OUT" --json
hhplab results check --recipe "$RECIPE" --outputs-root "$OUT" --json
hhplab results run --recipe "$RECIPE" --outputs-root "$OUT" --private --json
hhplab results verify "$BUNDLE_PATH" --json
```

Use the run's `bundle_path` for `BUNDLE_PATH`. For input replication, use
`hhplab build recipe-export` on the panel's `.manifest.json`. Keep the
recipe and the exported asset store together. The recipe expects the store
at `data/` under the working directory.

For an existing study frame, use the same transformation directly. Here
`report` is the ingestion JSON and `rent` uses the study's ten-percentage-point
units. The helper accepts and returns decimal rates.

```python
from pathlib import Path
from hhplab.sources.bls.cpi.panel import apply_cpi_changes
from hhplab.sources.bls.cpi.snapshot import load_cpi_snapshot

annual = load_cpi_snapshot(Path(report["output_path"]), report["output_sha256"])
prices, coverage = apply_cpi_changes(
    panel.assign(nominal=panel["rent"] / 10),
    annual, anchor_column="msa_id", year_column="year",
    mode="legacy_prices", year_offset=-1, nominal_column="nominal",
)
```

For PIT year Y, `year_offset=-1` compares Y−2 with Y−1. Use 0 for Y−1
to Y. The output records both index years in `cpi_start_year` and
`cpi_end_year`. Both `cpi_rent_change` (S03) and `cpi_inflation` (M13)
are end level divided by start level minus one. `cpi_real_rent_change` and
the optional `cpi_real_change` divide one plus each nominal rate by one
plus inflation, then subtract one. The latter can be computed without a
local match. Multiply rates by 10 to return to study units. The study's
inflation factor is one plus `cpi_inflation`.

For the default `historical` mode, supply separate `start_counties_column`
and `counties_column` names for independently verified start and end county
FIPS lists. Without both, local changes remain missing. For augmented
anchors such as `augmented-31080`, set `anchor_column="geo_id"`.
Inspect `cpi_status` for geography, `cpi_match_status` for local availability
and `cpi_inflation_status` for the deflator. Flagged and missing endpoints
stay excluded. The recipe records counts and exclusion reasons under
`extra.cpi_changes.coverage` in panel provenance.

## Limitations

The BLS transition concordance lacks complete predecessor county lists. The matcher keeps pre-2018 comparisons unverified even if callers supply county sets. Refresh the pinned series and data evidence before extending availability beyond 2025.
