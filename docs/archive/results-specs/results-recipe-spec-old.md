# Target spec: Recipes that produce standalone results packages

Status: target specification for implementation
Working example: shelter capacity and sheltered/unsheltered homelessness
Applies to: `hhplab/recipe`, `hhplab/analysis`, `hhplab/results`, CLI `build`/`results`

---

## 0. How to read this document

- **Goal.** Extend the recipe contract so that one YAML file declares a panel
  build, the derived variables, the analyses, the robustness variants, and the
  claims those analyses test. Running it yields a self-contained **results
  bundle** that a reviewer can read without HHP-Lab and re-run (at the analysis
  stage) without reacquiring upstream data.
- **The working example is the acceptance test.** Section 9 gives the complete
  shelter-capacity recipe. If the implementation can't express, validate, run,
  and package it exactly as written, the implementation is incomplete. Where
  you find the example is wrong or unworkable, change the spec and say why in
  the PR. Don't quietly diverge from it.
- **Column names are illustrative.** Map names like `pit_sheltered` and
  `hic_es_beds` to the canonical names in `schema/columns.py` and the measure
  registries. Don't rename existing columns to match this document.
- **The existing build sections stay as they are.** Section 9 abbreviates them.
  This spec adds new top-level sections; it doesn't redesign `datasets`,
  `steps`, or `outputs`.

## 1. Design principles

1. **Declarative, with closed vocabularies.** No general expression language,
   no embedded Python, no templating. Each new section has a fixed set of
   operations whose semantics are defined in code and documented here.
   Research logic that doesn't fit stays in `results/workflows/` as Python.
2. **The statistics live in `hhplab.analysis`.** The recipe layer validates
   specs, resolves dependencies, calls existing analysis functions, and
   packages outputs. It doesn't implement estimators.
3. **Record the analysis sample, not just the request.** Every analysis records
   which panel rows were used and why each excluded row was dropped.
4. **Claims are first-class and pre-specified.** Findings are stated before the
   run, with mechanical decision rules. The bundle reports whether each claim
   held; it doesn't leave the conclusion to prose written afterwards.
5. **Failures stay visible.** A failed analysis produces a failed record, and
   every finding that depends on it reports `not_evaluated`. A partial run never
   renders as a complete report.
6. **Every run is visible.** All runs are recorded in the ledger, including ones
   never published, so the number of specifications tried can be audited.
7. **Respect redistribution terms.** A bundle never embeds data whose source
   terms don't allow redistribution.

## 2. New recipe sections (overview)

```text
version: 2
id, title, description, authors           # metadata (new or extended)
<existing build sections>                 # unchanged
panels:      named references to built panel outputs
derive:      derived variables (closed op set), per panel
analyses:    declared analyses over panels + derived variables
variants:    named overrides of analyses (robustness)
findings:    claims with estimands and decision rules
results:     bundle contents and report options
```

`version: 2` turns the new sections on. Version-1 recipes have to keep working
unchanged.

## 3. `panels`

Gives a short name to a built panel output, so later sections can refer to it.
Multiple panels are allowed (for example a CBSA panel and a CoC panel), so that
variants can switch geography.

```yaml
panels:
  cbsa: outputs.cbsa_panel
  coc:  outputs.coc_panel
```

Each panel must declare (or the planner must infer from the output spec) its
**geography key** and **time key**. `derive` and the analyses rely on both.

## 4. `derive`

Derived variables, computed after the panel build and before the analyses.
They're evaluated per panel in dependency order, and the dependency graph must
be acyclic.

### 4.1 Operation set (Phase 1)

| op | fields | semantics |
| --- | --- | --- |
| `sum` | `of: [cols]`, `require_all: bool` | Row-wise sum. If `require_all` is true, any null input makes the result null. |
| `ratio` | `num`, `den`, `zero_den: null\|error` | num / den. |
| `per_capita` | `of`, `pop`, `scale` | of / pop × scale. |
| `diff` | `of`, `periods`, `gap_policy` | Within-geography difference over time. |
| `lag` | `of`, `periods`, `gap_policy` | Within-geography lag. |
| `log` | `of`, `offset` | ln(of + offset). Null when the input is ≤ −offset. |
| `growth` | `of`, `periods`, `kind: pct\|log`, `gap_policy` | Within-geography growth. |
| `indicator` | `of`, `in: [values]` or `gte`/`lte` | 0/1 flag. |
| `share` | `of`, `total` | Same as ratio, but carries share semantics for the measure contract. |

`gap_policy` (applies to time operations):

- `strict`: the prior observation must sit exactly `periods` *observed steps*
  back on the panel's year grid, with no missing years in between. Otherwise
  the result is null.
- `calendar`: the prior observation must be exactly `periods × step` calendar
  years earlier, where `step` comes from the sample's year selection (§5.3).
  This is what makes odd-year-only differences well defined.

Every derived column gets a **measure contract entry** in the bundle: its
definition, its inputs, its aggregation semantics (extensive, intensive, or
rate), and its units. Preflight rejects an `op` that clashes with the input's
measure semantics, such as a `sum` of rates. It warns where the combination is
merely questionable.

Derivation runs **after** geographic aggregation. Derived values are never
re-aggregated. If an analysis needs a derived value at another geography, it
must use another panel.

## 5. `analyses`

### 5.1 Common fields

```yaml
- id: <unique>
  method: descriptive | correlation | regression | lagged_association
  input: panels.<name>
  sample: <sample spec, §5.3>
  weights: none | <column>
  report: [<output keys>]
```

### 5.2 Method-specific fields (Phase 1)

**descriptive:** `columns: [...]`, `stats: [n, mean, sd, min, p10, p25, median, p75, p90, max, share_gte: {col: x}]`, `by: [year|<column>]` (optional).

**correlation:** `columns: [...]`, `kind: pearson|spearman`.

**regression:**

```yaml
  estimator: ols                 # Phase 3: 2sls
  outcome: <col>
  predictors: [<col>, ...]
  controls: [<col>, ...]         # same as predictors, but separated in reporting
  fixed_effects: [geography, year, <col>]   # absorbed
  inference:
    method: classical | hc1 | clustered | wild_cluster_bootstrap
    cluster_by: geography | <col>
    reps: 9999                   # bootstrap only
    seed: 20261020               # required for stochastic methods
  ci_level: 0.95
```

`report` keys for regression: `coefficients`, `ci`, `r2`, `r2_within`, `n`,
`n_clusters`, `residual_summary`.

**lagged_association** (Phase 2): wraps the existing analysis function and uses
the same sample, inference, and report fields.

### 5.3 Sample spec

```yaml
sample:
  years: {from: 2012, to: 2024}            # or a list; optional step: 2
  exclude_years: [2021]
  geographies:
    exclude: {column: right_to_shelter, equals: 1}   # or include/exclude lists
  require: [<cols>]                        # nulls in these exclude the row
  missing: complete_case                   # only option in Phase 1
  min_obs_per_geography: 2
```

Sample resolution is deterministic. Each panel row is assigned
`included: bool` and, if excluded, the **first** reason that applies, in this
order: `year_out_of_range`, `year_excluded`, `geography_excluded`,
`missing:<col>`, `insufficient_obs`, `singleton_fe`.

## 6. `variants`

Named robustness checks. A variant applies field overrides to one or more
analyses. Results are keyed `<analysis_id>@<variant_id>`. The unmodified run is
`@base`.

```yaml
variants:
  - id: odd_years
    applies_to: [subst_fe, subst_fd]
    override:
      sample.years: {from: 2011, to: 2023, step: 2}
```

Overridable paths in Phase 1: `input`, `sample.*`, `weights`, `outcome`,
`predictors`, `controls`, `fixed_effects`, `inference.*`. Preflight rejects any
other path. Variants don't stack in Phase 1: each variant is one override set
applied to `@base`. Cartesian robustness grids are Phase 3.

If a variant changes `input`, every `derive` entry the analysis depends on must
also exist for the new panel. Preflight checks this.

## 7. `findings`

A finding states a claim, names its estimand, and declares in advance how the
result will be judged.

```yaml
findings:
  - id: <unique>
    claim: <one or two sentences, plain language>
    estimand:
      analysis: <analysis_id>
      term: <predictor>                 # or stat: {column, name}
      variant: base                     # default
    decision:
      bands:                            # evaluated in order; first match wins
        - label: <name>
          ci_contains: <value>          # any of these conditions, all must hold
          ci_excludes: [<values>]
          estimate_between: [lo, hi]
          estimate_gte: <value>
          estimate_lte: <value>
      otherwise: inconclusive
    robustness:
      variants: [<variant_id>, ...]
      rule: same_band                   # Phase 1: only rule
    limitations: [<plain-language strings>]
```

Evaluation:

- `status` is the label of the first matching band, `inconclusive`, or
  `not_evaluated` (when a required analysis failed).
- `robustness.status` is `robust` if every listed variant lands in the same
  band as base, `fragile` if any lands in a different band, and `incomplete` if
  any variant failed. The bundle reports the band for every variant.
- Bands are listed in `findings.json` and in the report, so a reader can see
  what result would have counted against the claim.

This is the only place conclusions are encoded. The free-text `claim` is never
checked against anything by machine. The bands are what carry the meaning.

## 8. `results` and the bundle

### 8.1 Recipe section

```yaml
results:
  bundle_dir: results/{id}/{run_id}       # relative to outputs root
  include_panels: [cbsa, coc]
  tables: [coefficients, sample_summary, exclusions, variant_comparison]
  figures: [scatter: {x: beds_shelter, y: pit_sheltered, panel: cbsa}]   # Phase 2
  report:
    title: Shelter capacity and the PIT count
```

### 8.2 Bundle layout

```text
<bundle_dir>/
  README.md                       # generated: what this is, how to read it, how to verify
  manifest.json                   # every file: relative path, sha256, bytes, role
  recipe/
    original.yaml                 # exactly as submitted
    resolved.yaml                 # all defaults, years, adapters, paths resolved
    lock.json                     # present if the recipe was locked (§8.5)
  panels/
    <name>.parquet                # with embedded hhplab_provenance; or:
    <name>.redistribution.json    # if the panel can't be shipped (§8.4)
  measures.json                   # measure contracts for panel + derived columns
  samples/
    <analysis>@<variant>.parquet  # geo_id, year, included, exclusion_reason (ALL panel rows)
  estimates/
    estimates.parquet             # long format: analysis, variant, term, estimate, se, ci_lo, ci_hi, p, n, n_clusters, ...
    estimates.json                # same content, full float precision
    diagnostics.json              # r2, r2_within, singleton drops, collinearity, warnings
  findings.json                   # per finding: claim, estimand, bands, status, per-variant bands, robustness status, limitations
  tables/                         # csv + html
  figures/                        # Phase 2
  report/index.html               # self-contained (inline CSS/JS, no external fetches)
  environment/
    versions.json                 # hhplab version, git revision, dirty flag, python, key package versions
    uv.lock
  logs/run.log
```

`manifest.json` top-level fields: `bundle_format_version`, `recipe_id`,
`run_id`, `created_at`, `recipe_sha256`, `locked` (bool), `locked_at`,
`findings_modified_after_lock` (bool), `status` (`complete` | `partial` |
`failed`), `analyses` (per id@variant: status and error summary), and
`inputs` (each upstream artifact: path, sha256, provenance block).

All paths are relative. A bundle must stay valid when the directory is moved.

### 8.3 Status rules

- Each analysis@variant is `ok`, `failed` (with the error class and message),
  or `skipped` (a dependency failed).
- The bundle `status` is `complete` only if every analysis@variant is `ok`.
- The report shows the bundle status and any failures at the top, before any
  finding. A finding whose estimand or robustness variants failed must not show
  a band label as though it had been decided.

### 8.4 Redistribution

- Add `redistribution: allowed | restricted | unknown` to source specs in the
  covariate catalog and the source registries. `unknown` is treated as
  `restricted`.
- At packaging time, each panel column inherits its source's status. If any
  column is restricted, the packager either ships the panel without those
  columns plus a `<name>.redistribution.json` describing what was withheld and
  how to rebuild it, or, with `--private`, ships everything and marks the
  bundle `private: true` in the manifest.
- The working example uses only HUD and Census sources and BLS LAUS, so it
  should package fully. **The implementer must confirm the actual terms for
  each source rather than assume them.** ZORI and IPUMS/NHGIS-derived products
  in particular need checking before they're ever marked `allowed`.

### 8.5 Locking and the ledger

- `hhplab results lock --recipe <path>` records the recipe's sha256, a sha256
  of its `findings` section alone, and a timestamp in the analysis ledger, and
  writes `recipe/lock.json` the next time the recipe runs.
- Every run (`hhplab results run`) appends a ledger entry: run_id, recipe path,
  recipe sha256, whether it matched a lock, bundle status, and bundle path.
  This includes failed runs and runs whose bundles are later deleted.
- If the `findings` section has changed since the most recent lock,
  `findings_modified_after_lock: true` appears in the manifest and in the
  report header.
- `hhplab results history --recipe-id <id>` lists every ledger entry for that
  recipe id.

### 8.6 Verification

`hhplab results verify <bundle_dir>`:

1. Checks every file against `manifest.json` (sha256).
2. Re-runs `derive` and all analyses from the bundled panels and
   `recipe/resolved.yaml` (no upstream data access).
3. Compares sample membership exactly and estimates within a relative
   tolerance of 1e-9 (bootstrap: identical given the recorded seed and versions).
4. Re-evaluates the findings and confirms the bands match.
5. Exits non-zero and writes a diff report on any mismatch.

If a panel was withheld for redistribution reasons, verify reports
`unverifiable: panel <name> withheld` and checks only what it can.

## 9. Working example: shelter capacity

### 9.1 Research question

The sheltered PIT count is taken on the same night as the HIC. It's
essentially a count of occupied shelter beds, so across places it should track
capacity almost one for one. The open question is what happens when capacity
changes: **when a place adds shelter beds, how much does its unsheltered count
fall?** Write the within-geography effect of beds on unsheltered counts as θ:

- θ ≈ −1: added beds absorb people who were already unsheltered.
- −1 < θ < 0: partial absorption. Some new beds fill with people who weren't
  in the unsheltered count (doubled-up, newly homeless, in-migrants).
- θ ≈ 0: beds don't reduce unsheltered counts. Measured total homelessness
  rises with capacity.

Because total = sheltered + unsheltered, OLS on the same sample and regressors
gives β_total = β_sheltered + θ exactly. The bundle reports this as a
consistency diagnostic.

### 9.2 Recipe

```yaml
version: 2
id: shelter-capacity-substitution
title: Shelter capacity and the PIT count
description: >
  Tests whether the sheltered PIT count mainly measures shelter capacity, and
  estimates how much added shelter capacity reduces the unsheltered count.
authors: [Matt McConnell]

# --- existing build sections (abbreviated; use current recipe syntax) ---
# Build a CBSA-year panel and a CoC-year panel, 2010–2024, containing:
#   pit_sheltered, pit_unsheltered, pit_total             (HUD PIT)
#   hic_es_beds, hic_th_beds, hic_sh_beds                  (HUD HIC; year-round beds)
#   population                                             (PEP)
#   unemployment_rate                                      (BLS LAUS)
#   median_gross_rent                                      (ACS5 or ACS1, per existing contracts)
#   right_to_shelter                                       (static 0/1 flag; see §9.4)
# outputs.cbsa_panel and outputs.coc_panel.
# -------------------------------------------------------------------------

panels:
  cbsa: outputs.cbsa_panel
  coc:  outputs.coc_panel

derive:
  - id: beds_shelter
    op: sum
    of: [hic_es_beds, hic_th_beds, hic_sh_beds]
    require_all: true
  - id: utilization
    op: ratio
    num: pit_sheltered
    den: beds_shelter
    zero_den: "null"
  - id: d_beds
    op: diff
    of: beds_shelter
    periods: 1
    gap_policy: calendar
  - id: d_sheltered
    op: diff
    of: pit_sheltered
    periods: 1
    gap_policy: calendar
  - id: d_unsheltered
    op: diff
    of: pit_unsheltered
    periods: 1
    gap_policy: calendar
  - id: d_total
    op: diff
    of: pit_total
    periods: 1
    gap_policy: calendar
  - id: d_population
    op: diff
    of: population
    periods: 1
    gap_policy: calendar
  - id: d_unemployment
    op: diff
    of: unemployment_rate
    periods: 1
    gap_policy: calendar
  - id: lag_d_beds
    op: lag
    of: d_beds
    periods: 1
    gap_policy: calendar

analyses:
  # A1. Cross-sectional fit: the "near-identity" baseline
  - id: levels_fit
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: pit_sheltered
    predictors: [beds_shelter]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
    sample:
      years: {from: 2012, to: 2024}
      require: [pit_sheltered, beds_shelter]
    report: [coefficients, ci, r2, n, n_clusters]

  # A2. How close to capacity do shelter systems run?
  - id: utilization_dist
    method: descriptive
    input: panels.cbsa
    columns: [utilization]
    stats: [n, median, p10, p25, p75, p90, share_gte: {utilization: 0.9}]
    by: [year]
    sample:
      years: {from: 2012, to: 2024}
      require: [utilization]

  # A3. Substitution, two-way fixed effects (levels)
  - id: subst_fe
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: pit_unsheltered
    predictors: [beds_shelter]
    controls: [population, unemployment_rate, median_gross_rent]
    fixed_effects: [geography, year]
    inference: {method: clustered, cluster_by: geography}
    sample:
      years: {from: 2012, to: 2024}
      exclude_years: [2021]
      require: [pit_unsheltered, beds_shelter, population, unemployment_rate, median_gross_rent]
      min_obs_per_geography: 2
    report: [coefficients, ci, r2_within, n, n_clusters]

  # A4. Substitution, first differences (primary estimate of θ)
  - id: subst_fd
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: d_unsheltered
    predictors: [d_beds]
    controls: [d_population, d_unemployment]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
    sample:
      years: {from: 2012, to: 2024}
      exclude_years: [2021, 2022]      # 2022 differences span the 2021 gap
      # identical to sheltered_fd/total_fd so the additivity check holds
      require: [d_unsheltered, d_sheltered, d_total, d_beds, d_population, d_unemployment]
    report: [coefficients, ci, r2, n, n_clusters]

  # A5/A6. Companion regressions for the additivity check
  - id: sheltered_fd
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: d_sheltered
    predictors: [d_beds]
    controls: [d_population, d_unemployment]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
    sample:
      years: {from: 2012, to: 2024}
      exclude_years: [2021, 2022]
      require: [d_unsheltered, d_sheltered, d_total, d_beds, d_population, d_unemployment]
    report: [coefficients, ci, n]
  - id: total_fd
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: d_total
    predictors: [d_beds]
    controls: [d_population, d_unemployment]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
    sample:
      years: {from: 2012, to: 2024}
      exclude_years: [2021, 2022]
      require: [d_unsheltered, d_sheltered, d_total, d_beds, d_population, d_unemployment]
    report: [coefficients, ci, n]

variants:
  - id: odd_years            # unsheltered counts are only required in odd years
    applies_to: [subst_fe, subst_fd, sheltered_fd, total_fd]
    override:
      sample.years: {from: 2011, to: 2023, step: 2}
      sample.exclude_years: [2021]
  - id: no_right_to_shelter
    applies_to: [levels_fit, subst_fe, subst_fd]
    override:
      sample.geographies: {exclude: {column: right_to_shelter, equals: 1}}
  - id: coc_geography
    applies_to: [levels_fit, subst_fe, subst_fd]
    override:
      input: panels.coc
  - id: pop_weighted
    applies_to: [subst_fe, subst_fd]
    override:
      weights: population
  - id: lagged_beds          # beds added last year; partly addresses reverse timing
    applies_to: [subst_fd]
    override:
      predictors: [lag_d_beds]
      sample.require: [d_unsheltered, lag_d_beds, d_population, d_unemployment]
  - id: wild_bootstrap
    applies_to: [subst_fd]
    override:
      inference: {method: wild_cluster_bootstrap, cluster_by: geography, reps: 9999, seed: 20261020}

findings:
  - id: capacity_measure
    claim: >
      Across CBSAs, the sheltered PIT count is almost entirely explained by
      shelter bed capacity; it measures how much shelter exists more than how
      many people need it.
    estimand: {analysis: levels_fit, term: beds_shelter}
    decision:
      bands:
        - label: near_one_for_one
          estimate_between: [0.85, 1.05]
      otherwise: inconclusive
    robustness:
      variants: [no_right_to_shelter, coc_geography]
      rule: same_band
    limitations:
      - The sheltered count and the HIC are taken on the same night, so a close fit is partly mechanical; the claim is about interpretation, not discovery.
      - Utilization above 1 can occur through overflow and seasonal beds; see the utilization distribution.

  - id: substitution
    claim: >
      When a CBSA adds shelter beds, its unsheltered count falls by less than
      the number of beds added.
    estimand: {analysis: subst_fd, term: d_beds}
    decision:
      bands:
        - label: full_absorption
          ci_contains: -1
        - label: no_absorption
          ci_contains: 0
          estimate_gte: -0.25
        - label: partial_absorption
          ci_excludes: [-1, 0]
          estimate_between: [-1, 0]
      otherwise: inconclusive
    robustness:
      variants: [odd_years, no_right_to_shelter, coc_geography, pop_weighted, wild_bootstrap]
      rule: same_band
    limitations:
      - Places may add beds because unsheltered homelessness is rising. That reverse timing biases θ toward zero, making absorption look weaker than it is; the lagged_beds variant is a partial check, not a fix.
      - Many CoCs conduct unsheltered counts only in odd years; even-year values may be carried forward. The odd_years variant addresses this.
      - PIT methodology changes within a CoC can move counts independently of capacity.
      - CBSA-level estimates describe places, not individuals.

results:
  bundle_dir: results/{id}/{run_id}
  include_panels: [cbsa, coc]
  tables: [coefficients, sample_summary, exclusions, variant_comparison]
  report:
    title: Shelter capacity and the PIT count
```

### 9.3 Required diagnostics for the example

On top of the general diagnostics, the implementation must emit:

- **Additivity check:** for `sheltered_fd`, `subst_fd`, and `total_fd`, which
  share a sample, report β_sheltered + θ − β_total. It should be zero up to
  floating-point error. A larger value means the samples differ, which is a bug.
  This only works if the three analyses resolve to identical sample membership,
  which is why all three share one `require` list. Preflight should verify that
  the resolved sample specs match. A later `sample.same_as: <analysis_id>`
  option (Phase 2) would replace the copied lists.
- **Variant comparison table:** θ, CI, n, n_clusters, and band for every
  `subst_fd@*` and `subst_fe@*`.
- **Exclusion summary:** counts by exclusion reason for each analysis@variant.

### 9.4 Inputs Matt must supply before locking

These are research decisions, not implementation decisions. Leave them as
placeholders and make preflight fail if they're missing:

1. **The `right_to_shelter` flag:** which CBSAs or CoCs it covers, and its
   source.
2. **The decision-band thresholds** in both findings. The values above are
   placeholders that show the syntax. The real values must be set before
   `results lock`.
3. **The primary geography** (CBSA is assumed) and the year range.
4. **The bed definition:** ES + TH + SH year-round beds is assumed. Seasonal
   and overflow beds are excluded unless specified.

## 10. Preflight additions

Preflight must catch all of the following without running the build:

- Undefined panels, columns (after `derive`), analyses, variants, or terms
  referenced anywhere.
- A cycle in the `derive` graph; an op used on a column with incompatible
  measure semantics (error) or questionable ones (warning).
- A time `derive` op whose `gap_policy` doesn't fit the sample's year step
  (for example `strict` with `step: 2`).
- A predictor that doesn't vary within the absorbed fixed effects (error). A
  sample where singleton fixed-effect groups would remove more than 10% of rows
  (warning).
- Fewer than 30 clusters with `clustered` inference (warning that suggests
  `wild_cluster_bootstrap`).
- A stochastic inference method without a `seed`.
- A variant override path that isn't on the allow-list; a variant whose new
  `input` panel lacks the derived columns it needs.
- Malformed decision bands: no conditions, or bands that can never match (for
  example `estimate_between` with lo > hi).
- Redistribution status for every column that would be bundled.
- Placeholder values left in the recipe (§9.4).

Preflight output follows the existing structured-finding format, with `--json`.

## 11. CLI surface

```text
hhplab results run      --recipe <path> [--private] [--json]
hhplab results lock     --recipe <path>
hhplab results verify   <bundle_dir> [--json]
hhplab results history  --recipe-id <id> [--json]
hhplab build recipe-preflight --recipe <path> --json    # extended to cover v2 sections
```

`results run` does build → derive → analyses → findings → package in a single
step. If the panel's inputs haven't changed, it reuses the existing recipe
cache.

## 12. Placement in the architecture

Follow `architecture_layers.toml`. Suggested placement:

| Concern | Location | Layer |
| --- | --- | --- |
| v2 schema models (`derive`, `analyses`, `variants`, `findings`, `results`) | `recipe/recipe_schema.py` (or new `recipe/schema_results.py`) | application |
| Derive op implementations | new `recipe/derive.py` | application |
| Sample resolution and membership records | new `analysis/sample.py` | application |
| Analysis dispatch from specs | new `recipe/executor/analyses.py`, calling `hhplab.analysis` | application |
| Findings evaluation | `results/findings.py` (extend) | application |
| Bundle writer, manifest, verify | new `results/bundle.py`, `results/verify.py` | application |
| Redistribution field on sources | source specs / `covariates/catalog.py` | domain |
| Bundle and findings JSON contracts | `schema/` | contracts |
| CLI | `cli/build_cmds/results.py` (extend) | interface |

Update the architecture policy and `tests/test_architecture_layers.py` for every
new module. Add no new upward edges.

## 13. Phasing

**Phase 1 (must ship together):** `version: 2` parsing; `panels`; `derive`
with the full Phase-1 op set; `descriptive`, `correlation`, and `regression`
(ols with fixed effects; classical/hc1/clustered inference); the sample spec
with membership records; non-stacking `variants`; `findings` with bands and
`same_band` robustness; the bundle layout, manifest, status rules, and
self-contained HTML report; redistribution handling; `lock`, `history`,
`verify`; preflight additions; the working example passing end to end.

**Phase 2:** `wild_cluster_bootstrap` through the recipe surface (needed by one
variant in the example; until then, that variant should fail visibly);
`lagged_association`; figures; `sample.same_as`, if not done in Phase 1.

**Phase 3:** `2sls`; stacked variants and cartesian robustness grids;
analyses that depend on other analyses; migrating suitable `results/workflows/`
to v2 recipes.

## 14. Non-goals

- A general expression or scripting language in recipes.
- New estimator implementations outside `hhplab.analysis`.
- Bundles that rebuild panels from raw sources. That's a separate, later
  "archival bundle" option.
- Serving bundles on the web. Bundles should be static and self-describing, so
  that serving them is trivial later.

## 15. Acceptance criteria

1. Every existing version-1 recipe and its tests pass unchanged.
2. `recipe-preflight` on the §9.2 example (with §9.4 inputs supplied) reports
   no errors. With the §9.4 placeholders left in, it fails, naming each one.
3. `results run` on the example produces a bundle whose layout matches §8.2,
   whose `manifest.json` validates against its schema contract, and whose
   status is `complete` (or `partial` with only `subst_fd@wild_bootstrap`
   failed, if Phase 2 isn't done yet).
4. The additivity diagnostic is within 1e-8 relative.
5. `results verify` on the bundle passes after the directory has been moved
   to a different path.
6. Deliberately corrupting one estimate in `estimates.json` (with the manifest
   hash updated) makes `verify` fail with a readable diff.
7. Editing the `findings` section after `results lock` and re-running sets
   `findings_modified_after_lock: true` in the manifest and in the report header.
8. Forcing one analysis to fail (for example by requiring a column that's all
   null) produces `status: partial`, a `not_evaluated` dependent finding, and a
   report that shows the failure before any finding.
9. A source marked `restricted` is withheld from the bundle along with a
   redistribution note, unless `--private` is passed.
10. New unit tests cover every derive op (including both gap policies on
    odd-year grids), sample exclusion ordering, band evaluation (including
    edge cases at band boundaries), and manifest and verify round-trips. Small
    fixture panels go under `tests/fixtures/`. They're synthetic and don't
    need network access.
