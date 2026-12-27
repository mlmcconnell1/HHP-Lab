# Historical workflow baselines

For current use follow [complete replay](historical-comparison.md#complete-replay).
The study commands below record the pre-retirement checkout.

Historical workflow reproductions belong in private output roots. Record the
code revision, exact command, retained input paths and SHA-256 digests,
source vintages and terms evidence, environment, outputs, and expected claims
in a compact manifest. Do not place private inputs in the repository or write
baseline outputs over retained artifacts.

## Approved replacement baselines

On 2026-12-26 the study owner approved the following reconstructed metro
panels for recipe migration under `coclab-e5g8g.40`. Use the private root
`$HOME/HHP-Output/historical-vintage-0kEk7xG2` and the
[recorded SHA-256 digests](#boundary-sensitivity-and-preferred-comparison).

| Relative path | Rows | Study window |
|---|---:|---|
| `top50_msa_longitudinal_2010_2025.parquet` | 750 | Top 50, 2010–25 |
| `top50_msa_longitudinal_2015_2025.parquet` | 500 | Top 50, 2015–25 |
| `msa_rank51_150_replication/panel__msa_rank51_150__Y2015-2025@Mcensusmsa2023.parquet` | 1,000 | Ranks 51–150, 2015–25 |

All three exclude 2021. Use the longer top-50 window for historical
composition and pre-period lag eligibility. Preserve the 2015 start for
studies designed around the shorter window. Keep mixed fractional PIT
counts as a separate sensitivity analysis. The reconstruction account
below uses “candidate” to describe the runs before approval.

The original files remain missing. Label these inputs as reconstructed
in Backing Notes. If originals surface, compare them to these files
and retain both versions. Approval settles the input choice. Each study
still needs [method and claim review](historical-comparison.md#methodology-policy)
before adopting its recipe results for publication.

## Shared reconstruction on 2026-12-26

The [workflow inventory](reference-study-workflows.md) records the ordered
module names and inputs. We ran each module's `run()` once in that order,
capturing returned JSON or a traceback and continuing after failures. This
diagnostic run covered 23 of 29 modules successfully. The composite CLI
stops at its first failure. Neither run establishes a recipe replacement.

The private directory `$HOME/HHP-Output/historical-e5g8g-oK4fu8g0` contains
`trials.log`, per-module JSON or error files, plan and build records, and
the resulting reference outputs. Preserve it. To regenerate the prerequisites
from the checkout root with the project environment active, use a fresh root.

```bash
set -e
umask 077
export RUN_ROOT="$(mktemp -d "$HOME/HHP-Output/historical-XXXXXXXX")"
export HHPLAB_OUTPUT_ROOT="$RUN_ROOT" HHPLAB_NON_INTERACTIVE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
unset HHPLAB_BPS_FETCH_LIVE_PPI
recipe=recipes/msa-rank51-150-longitudinal-2015-2025.yaml
hhplab build recipe-preflight --recipe "$recipe" --json > "$RUN_ROOT/preflight.json"
hhplab build recipe-plan --recipe "$recipe" --json > "$RUN_ROOT/plan.json"
hhplab build recipe --recipe "$recipe" --json > "$RUN_ROOT/build.json"
for year in 2015 2020 2022 2023 2024 2025; do
  case "$year" in
    2015) boundary=2018 ;;
    2020) boundary=2020 ;;
    *) boundary=2024 ;;
  esac
  hhplab aggregate coc-measure --source "data/curated/hic/hic__H$year.parquet" \
    --columns hic_es_year_round_beds,hic_th_year_round_beds,hic_sh_year_round_beds,hic_rrh_year_round_beds,hic_psh_year_round_beds,hic_oph_year_round_beds,hic_total_beds \
    --geo-type msa --boundary-vintage "$boundary" --counties 2023 \
    --definition-version census_msa_2023 \
    --output-dir "$RUN_ROOT/overdose_lag/hic_by_category" --json > "$RUN_ROOT/hic$year.json"
done
```

The recipe produces the 150-MSA source panel. It does not recover the
original top-50 and rank 51–150 files. The 2015 HIC boundary choice follows
the panel recipe's era for the sanctuary comparison. Confirm it against the
original archive. The other HIC years follow the
[overdose study](../devdocs/overdose_homelessness_lag_screen.md).
Poverty, supply IV and all four Vera modules need additional inputs. See
the inventory for paths and the [Vera note](../devdocs/historical-vera.md)
for additional HIC years. Recover original panel manifests before certifying
those workflows. Use the [comparison guide](historical-comparison.md) after
running the relevant reference workflows.

### Repeat and candidate reconstruction

A second private run reused the seven prepared parquet inputs and reproduced
all 52 generated parquet tables exactly, including row order and types. It
encountered the same six missing-input failures. The private
`$HOME/HHP-Output/historical-repeat-HNVMiO2l/evidence.json` records per-module
status, module hashes, observed pandas parquet reads and artifact comparisons.
These reads alone cannot establish original source lineage.

In a third, separate directory, `$HOME/HHP-Output/historical-reconstruction-OW1uQ4OR`,
`reconstruct.py` created **candidate** panels. Its source and outputs stay
with the run. The following procedure explains what was reconstructed.

1. Rank the 150 MSAs by 2020 PEP population. Normalize coverage and log-rate
   names with the supply-IV helper and join the DOJ indicator by MSA.
   Keep 500 rows for the top 50 and 1,000 for ranks 51–150. As in the
   [replication note](../devdocs/msa_rank51_150_replication.md), 87 of the
   latter have ZORI in every year and 580 rows have coverage at least 0.8.
2. Extend only the top 50 with 2010–2014 PIT (B2018, C2023) and PEP
   (C2023), joining one-to-one by MSA and year. Leave earlier ZORI missing.
   Use the composition builder's positive-only log transform for rates per
   1,000. Preserve the 500-row version and write the extended 750-row version
   separately at the paths in the inventory.
3. Add 2010–2014 and 2016–2019 HIC rollups to the six above with B2018 and
   C2023. The original run of
   `hhplab reference study all-documented-results --json` produced the archived
   `all.json`. All 29 steps succeeded. The earlier 23 successful modules
   still use their established inputs. In particular, the composition modules
   continue to read the shorter top-150 source panel.

### Boundary sensitivity and preferred comparison

The cohort audit in `tests/test_historical_window.py` uses
`HHPLAB_HISTORICAL_VINTAGE_DIR=$HOME/HHP-Output/historical-vintage-0kEk7xG2`.
It checks every candidate MSA-year against the 2020 PEP ranking of the
150-metro input. The top 50 agree with a separate non-PR contract-rent
panel ranked by 2020 Census population. The next 100 are the complement
of the top 50 in the reconstructed source. Their agreement with the split
file is an internal check because the same source generated both files.
Their 130 missing rent observations and 56 metros meeting 80% coverage in
all ten years agree with the replication evidence. All top-50 rent values
are present from 2015 onward in the included years. The 2025-08-05 DOJ
snapshot marks 21 and 27 metros respectively. These labels are fixed across
years and cannot establish policy status in an earlier year.

The first digest identifies the common source used to construct the three
approved replacements. The remaining digests identify those replacements.

| Reconstructed file | SHA-256 |
|---|---|
| 150-metro source | `24b4d4ac4259524cc1be9cacfea5bd29ff6664e976d43b490fb8dd618f046802` |
| Top 50, 2010–25 | `4b8539c529f2374ec9da5f13807a2f9eec70cd56726e38412882321d3b0b991e` |
| Top 50, 2015–25 | `29c537e9566cb3497f80f0e74aed795e30d911672bcfc8a04319fb94757a8ed8` |
| Ranks 51–150 | `2655717aad26a258e20be9ead3642621c39536e5751d94cd5dd597c343a51bd3` |

The [Vera study note](../devdocs/vera_jail_hic_pit_correlations.md) specifies
B2020 for HIC in 2015–2019, unlike the PIT panel's B2018. A fourth isolated
run at `$HOME/HHP-Output/historical-vintage-0kEk7xG2` held the candidate
panels fixed and changed those five HIC rollups only. Use this run for the
Vera comparison. To repeat it, use the reconstruction steps above in a new
root, replacing the HIC loop's year list and boundary selection with the
following, leaving the aggregate command unchanged.

```bash
for year in 2010 2011 2012 2013 2014 2015 2016 2017 2018 2019 2020 2022 2023 2024 2025; do
  if (( year <= 2014 )); then boundary=2018
  elif (( year <= 2020 )); then boundary=2020
  else boundary=2024
  fi
  # Run the aggregate command above once here for this year.
done
```

All 29 steps succeeded again. The seven pooled HIC correlations now match
the Vera report at displayed precision. The sanctuary bed-growth estimates
also moved closer to the reported table. That study's source boundary is
still pending confirmation. Keep one artifact per year in each run.
Each complete candidate directory contains `reference-evidence.json` with
the execution order, implementation digests and artifact digests.

The original top-50 and replication files and their manifests remain
unavailable. The candidate run demonstrates that the command executes. It
cannot establish equality to the original cohort, source vintages or results.

## Demonstrated repeat: BPS valuation benchmark

The first real-data baseline is `bps-valuation-benchmark`, a single-module
workflow with two retained Census BPS inputs and five outputs. It is
`reference_only`; the current recipe catalog has no verified exact
replacement. Both runs below used the same checked-out code and input files,
the embedded annual-average BLS PPI series, and fresh output roots.

The compact manifest and complete input/output digests are private at
`$HOME/HHP-Output/historical-baseline-bps-20261226/manifest.json`. A
Backing Notes investigation should link to that manifest while it remains
private. The historical study note
is [the BPS valuation benchmark note](../devdocs/bps_valuation_benchmark.md).

### Repeat command

Run once for each fresh `RUN_ROOT` (do not reuse a directory containing
retained artifacts):

```bash
HHPLAB_OUTPUT_ROOT="$RUN_ROOT" uv run hhplab reference study bps-valuation-benchmark --json
```

The two successful runs used:

```text
$HOME/HHP-Output/historical-baseline-bps-20261226/run-1
$HOME/HHP-Output/historical-baseline-bps-20261226/run-2
```

The command reads the local Census BPS county and MSA panels and writes all
five workflow outputs beneath `$HHPLAB_OUTPUT_ROOT/bps_valuation_benchmark`.
It makes no network request because `HHPLAB_BPS_FETCH_LIVE_PPI` was unset;
the run uses embedded BLS `WPUSI012011` annual averages, documented as fetched
2026-07-09. No random seed applies.

### Evidence and expected claims

Both runs returned the same JSON summary and identical CSV digests. PyArrow
read-back showed identical tables and schemas for both Parquet outputs. The
Parquet file digests differ because their embedded provenance contains each
write's `created_at` timestamp; this is logical result reproducibility, not
byte-for-byte Parquet reproducibility.

The matched summary reports a 2024 BPS index of 235.7210814367592 (2000=100),
a 2024 PPI index of 227.98195697432337, annual log-change correlation 0.5208678963808623
over 24 observations, and a 2010–2014 distinctness correlation of
0.15458238345637676 over 316 MSAs. These reproduce the study note's claims:
the fixed-mix BPS valuation index tracks PPI direction and long-run magnitude
with moderate annual correlation, and it is not a restatement of the existing
BPS permits-scarcity exposure. The workflow also reports 9,675 MSA-year rows,
6,642 non-null valuations (0.6865116274509804 share), and the lowest annual
coverage in 2011 (0.5503875968992248).

### Evidence limits and recovery

The curated BPS panels are retained inputs with provenance that traces county
records to Census Building Permits Survey annual files, 2000–2024. The input
files' full hashes and the derived county raw-source hash are in the private
manifest. Census attribution is identified in the catalog and source page;
the reviewed record here does not establish a separate license statement.
The BLS values are embedded in code, attributed to BLS series `WPUSI012011`,
and were fetched 2026-07-09; no separate license statement was found in the
workflow note. Preserve those terms as unverified until the provider record
is reviewed. For a failed replay, first confirm the two local input paths and
hashes, unset `HHPLAB_BPS_FETCH_LIVE_PPI`, and choose a fresh output root.

Other workflows need their own manifest entries and evidence review. Missing
private input or attribution evidence must be recorded per workflow with a
concrete recovery step; it does not prevent this independent baseline.
