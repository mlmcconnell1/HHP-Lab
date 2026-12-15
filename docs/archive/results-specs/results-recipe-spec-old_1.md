# Target spec: Recipes that produce standalone results packages

Revision: 2 (supersedes revision 1)
Status: target specification for implementation
Working example: shelter capacity and sheltered/unsheltered homelessness
Applies to: `hhplab/recipe`, `hhplab/analysis`, `hhplab/results`, `hhplab/storage`, CLI `build`/`results`

---

## 0. How to read this document

- **Goal.** Extend the recipe contract so that one YAML file declares a panel
  build, data masks, derived variables, analysis samples, analyses, robustness
  variants, diagnostics, and the claims the analyses test. Running it yields a
  self-contained **results bundle** that a reviewer can read without HHP-Lab
  and re-run at the analysis stage without reacquiring upstream data.
- **The working example is the acceptance test.** If the implementation can't
  express, validate, run, and package §10 exactly as written, it is incomplete.
  If the example is wrong or unworkable, change the spec and give the reason in
  the PR. Don't diverge from it silently.
- **Column names are illustrative.** Map them to the canonical names in
  `schema/columns.py` and the measure registries. Don't rename existing columns.
- **Existing build sections stay as they are.** This spec adds sections; it
  doesn't redesign the current build model.
- **Where this spec states a statistical convention, that convention is the
  contract.** If the existing code does something different, change the code
  or change the spec explicitly. Don't leave the difference in place.

### 0.1 Changes from revision 1

| Rev-1 problem | Resolution |
| --- | --- |
| A calendar difference meant different things depending on the sample step | Time ops declare an explicit `years` interval. Variants switch columns through `substitute`. §4 |
| Undefined baseline/lag sourcing; 2021 handled by sample exclusion | `masks` invalidate cells before derivation. Derivation runs on the full built panel. §4.1, §4.3 |
| `ci_contains` turned uncertainty into a conclusion | Equivalence margins, a separate `compatible_with` report, and exclusive bands. §8 |
| `same_band` could call several inconclusive results robust | Agreement is reported separately from evidential support, with an `uninformative` status. §8.4 |
| Preflight required data-dependent facts | Split into spec preflight (static) and analysis readiness (data-dependent). §11 |
| Analysis-engine capabilities assumed | Capability list and statistical conventions are now explicit. §6 |
| `require` alone defined the sample; estimator could drop rows | Sample contract owns every exclusion; shared samples via `sample_groups` in Phase 1. §5 |
| Verification contract vague | Execution mapping, result schemas, atol+rtol, three verify statuses, manifest self-exclusion. §9.6 |
| Redistribution didn't propagate | Two-level terms per source, with lineage propagation to derived columns and artifacts. §9.4 |
| Ledger was manifest discovery; lock covered only the findings | New append-only run ledger with start/terminal events; lock covers the full resolved spec. §9.5 |
| `override.inference` not allowed; no `outputs` registry; placeholders looked valid; additivity check special-cased; bootstrap status inconsistent | Override semantics defined; panel reference contract; `{unresolved: ...}` markers; closed `diagnostics` section; unsupported capabilities rejected at spec preflight. §3, §7, §7.1, §8.1, §12 |

## 1. Design principles

1. **Declarative, with closed vocabularies.** No general expression language,
   no embedded Python, no templating. Logic that doesn't fit stays in
   `results/workflows/`.
2. **Statistics live in `hhplab.analysis`.** The recipe layer validates,
   resolves, dispatches, and packages. It doesn't implement estimators.
3. **The sample contract owns every row exclusion.** No other component may
   drop a row.
4. **Each derived column has exactly one meaning,** fixed by its definition and
   independent of which analysis uses it.
5. **Claims are pre-specified and judged mechanically.** Being compatible with
   a value is reported as such and is never treated as evidence for it.
6. **Failures stay visible.** Unsupported capabilities are rejected before the
   run starts. Failures at runtime are recorded and carried through to every
   dependent result.
7. **Every run is visible.** Each run leaves start and end events in an
   append-only ledger.
8. **Redistribution terms follow lineage,** including through derived values.

## 2. Execution order

```text
build panels (existing)
  → masks            cell-level invalidation (§4.1)
  → derive           full built panel, one meaning per column (§4.2)
  → sample resolution per analysis@variant / sample group (§5)
  → analysis readiness (data-dependent checks, §11.2)
  → estimation       hhplab.analysis; consumes resolved sample, drops nothing (§6)
  → diagnostics      (§7.1)
  → findings         (§8)
  → package bundle   (§9)
```

## 3. `panels`

Each entry names a panel that a build section of the recipe produces.

```yaml
panels:
  cbsa: {ref: <panel reference>}
  coc:  {ref: <panel reference>}
```

**Reference contract.** There's no `outputs` registry in the current recipe
model. The implementer defines the `ref` form against the current model (for
example, a pipeline id plus its panel output) and updates §10 to use it. The
requirements:

- The ref resolves at plan time to exactly one panel artifact. Otherwise it is
  a spec-preflight error.
- The resolved panel declares a geography key column and a time key column. If
  the existing output spec doesn't carry them, the panel entry declares them
  (`geo_key`, `time_key`).
- The panel's identity, meaning its build spec plus its declared source
  vintages, is computable at plan time for locking (§9.5). Its content hash is
  recorded when the run happens.

Duplicate `(geo_key, time_key)` rows in a built panel are a readiness error
(§11.2), never an exclusion.

## 4. Masks and derivation

### 4.1 `masks`

Masks mark cells as invalid before any derivation. A masked cell is null for
every later purpose, it can never supply a lag or baseline value, and rows
excluded because of it carry the reason `masked:<col>`.

```yaml
masks:
  - id: covid_unsheltered_2021
    panels: [cbsa, coc]                  # default: all panels
    columns: [pit_unsheltered, pit_total]
    years: [2021]
    reason: Many CoCs did not conduct a 2021 unsheltered count.
```

Phase 1 supports year-based masks across all geographies, plus an optional
`geographies: {include: [...]}` list to limit them.

### 4.2 `derive`

Derivation runs once per panel on the **full built panel** (every year built,
not only the years in a sample), after masks are applied. Every derived column
has one fixed meaning. Each entry may include `panels: [...]` (default: all
panels).

| op | fields | semantics |
| --- | --- | --- |
| `sum` | `of: [cols]`, `require_all: bool` | Row-wise sum. If `require_all` is true, any null input gives null. |
| `ratio` | `num`, `den`, `zero_den: null\|error` | num / den. |
| `per_capita` | `of`, `pop`, `scale` | of / pop × scale. |
| `diff` | `of`, `years` | x(g, t) − x(g, t − years). |
| `lag` | `of`, `years` | x(g, t − years). |
| `growth` | `of`, `years`, `kind: pct\|log` | (x_t / x_{t−years}) − 1, or ln x_t − ln x_{t−years}. |
| `log` | `of`, `offset` | ln(of + offset). Null if the argument is ≤ 0. |
| `indicator` | `of`, `in: [values]` or `gte`/`lte` | 0/1 flag. |
| `share` | `of`, `total` | A ratio carrying share semantics. |

### 4.3 Time-operation semantics

- `years` is a calendar interval and is required. There's no implicit step.
- The result for row (g, t) is null if row (g, t − years) doesn't exist in the
  built panel, or if either input cell is null or masked.
- **Baseline values may come from outside a sample.** A row excluded from an
  analysis sample, or a year before the sample window, can supply the t − years
  value, provided it exists in the built panel and isn't masked. Sample
  selection (§5) filters rows only by each row's own year and attributes.
- Build the panel far enough back to cover the earliest baseline any analysis
  needs. Readiness reports the rows lost to missing baselines.

### 4.4 Measure contracts for derived columns

Every derived column gets an entry in the bundle's `measures.json` with its
definition, inputs, units, aggregation semantics (extensive, intensive, or
rate), and source lineage (§9.4). Spec preflight rejects an op whose input
semantics are incompatible (for example a `sum` of rates) and warns when the
combination is merely questionable. Derived values are never re-aggregated
across geographies.

## 5. The sample contract

### 5.1 Sample spec

```yaml
sample:
  years: {from: 2011, to: 2024}      # optional step; or an explicit list
  exclude_years: []
  geographies:
    exclude: {column: right_to_shelter, equals: 1}
  require: [<extra cols>]            # adds to the inferred set; doesn't replace it
  min_obs_per_geography: 2
  drop_singletons: true              # default true when fixed_effects is non-empty
```

**Required columns are inferred**, in this order: outcome, predictors, controls,
weights, fixed-effect columns, cluster column, then `require`. For descriptive
and correlation analyses, the inferred set is `columns`.

### 5.2 Exclusion reasons and order

Each panel row receives `included` and, when excluded, exactly one reason. The
rules are applied in this order:

1. `year_out_of_range`
2. `year_excluded`
3. `geography_excluded`
4. `masked:<col>`: the first required column, in inferred-column order, whose
   cell is masked, or whose cell is a derived value that is null *because* an
   input cell was masked. Derivation carries mask provenance so that this can
   be told apart from ordinary missingness.
5. `missing:<col>`: the first null required column
6. `nonfinite:<col>`: the first ±inf or NaN required numeric column
7. `invalid_weight`: the weight is ≤ 0 or non-finite
8. `insufficient_obs` and `singleton_fe`: applied **iteratively until nothing
   more changes**. A row gets the reason for the rule that removed it, in the
   first iteration it was removed. Within an iteration, `insufficient_obs` is
   applied before `singleton_fe`.

A non-numeric value in a required numeric column isn't an exclusion. It's a
spec-preflight error if the column's type contract is known, and a readiness
error otherwise.

### 5.3 Sample groups

Analyses whose results are compared algebraically must share their exact
membership:

```yaml
sample_groups:
  fd_main:
    sample: { ... }
analyses:
  - id: subst_fd
    sample: {group: fd_main}
```

A group's required-column set is the **union** of its members' inferred sets,
so every member resolves to identical rows. A variant that overrides `sample`
for one member applies the override to the group, so it must list every member
in `applies_to`. Spec preflight checks this.

### 5.4 Estimator contract

The estimator receives the resolved frame and must not drop any rows. If the
number of rows used differs from the number included, the analysis fails with
`sample_contract_violation`. A rank-deficient design fails with
`rank_deficient`, naming the collinear columns. Columns are never dropped
silently.

## 6. Analyses and statistical conventions

### 6.1 Common fields

```yaml
- id: <unique>
  method: descriptive | correlation | regression | lagged_association
  input: panels.<name>
  sample: <sample spec> | {group: <name>}
  weights: none | <column>
  report: [<keys>]
```

### 6.2 Methods (Phase 1)

**descriptive:** `columns`, `stats: [n, mean, sd, min, p10, p25, median, p75, p90, max, share_gte: {col: x}, share_lte: {col: x}]`, `by: [year | <col>]`. Unweighted only in Phase 1; `weights` is a spec-preflight error.

**correlation:** `columns`, `kind: pearson | spearman`. Listwise over the resolved sample.

**regression:** `estimator: ols`, `outcome`, `predictors`, `controls`,
`fixed_effects` (any categorical columns; `geography` and `year` are aliases
for the panel keys), `inference: {method, cluster_by, reps, seed, weight_type}`,
`ci_level`.

### 6.3 Conventions (the contract)

- **Weights:** analytic weights. Weighted least squares minimizes Σ wᵢeᵢ².
  Coefficients and standard errors don't change when the weights are rescaled.
- **Fixed effects:** absorbed exactly. Coefficients must match the
  least-squares dummy-variable (LSDV) estimate to 1e-10 relative. Multi-way
  absorption may use alternating projections run to convergence (tolerance
  ≤ 1e-12).
- **K, the parameter count:** slope coefficients plus non-redundant absorbed
  fixed-effect levels. For clustered inference, fixed-effect levels nested
  within the cluster variable are excluded from K, following the reghdfe
  convention.
- **classical:** σ̂² = SSR/(N − K); t distribution with N − K degrees of freedom.
- **hc1:** HC0 × N/(N − K); t with N − K.
- **clustered (CR1):** the sandwich estimator × G/(G − 1) × (N − 1)/(N − K);
  t with G − 1 degrees of freedom.
- **Confidence intervals (Wald):** estimate ± t_{df, 1 − α/2} × se, with
  α = 1 − `ci_level`. p-values are two-sided and use the same distribution.
- **wild_cluster_bootstrap (Phase 2):** restricted (WCR), with Rademacher
  weights by default and Webb six-point weights when G < 12 or when requested.
  CIs come from inverting the bootstrap test at level α, with the root bracketed
  to within 1e-6 × se. Record the seed, reps, weight type, and grid. **Phase 1
  rejects this method at spec preflight** with `capability_unavailable`.
- **r2:** weighted, centered, 1 − SSR/TSS around the weighted mean of y, for
  the full model including fixed effects.
- **r2_within:** 1 − SSR/TSS_w, where TSS_w is the weighted sum of squares of y
  after projecting out all absorbed fixed effects. Without fixed effects,
  r2_within = r2.
- **Descriptive statistics:** sd uses ddof = 1. Quantiles use linear
  interpolation (Hyndman–Fan type 7).
- **Spearman correlation:** ties get average ranks.

### 6.4 Capability additions required in `hhplab.analysis`

The current regression API (`analysis/regression.py`) supports entity/year
dummy fixed effects and classical or clustered standard errors. Phase 1
requires adding:

1. Analytic weights.
2. Arbitrary absorbed fixed effects, with the equivalence to LSDV above.
3. HC1.
4. Configurable `ci_level` and CI construction as above.
5. `r2_within` and K/df reporting per §6.3.
6. An explicit rank check that fails rather than dropping columns.
7. An interface that accepts a resolved sample frame and asserts it drops no
   rows.

Phase 2: bootstrap CIs by test inversion, which extends the existing wild
cluster p-value code. The implementer should confirm this list against the
current API and extend it if anything else is missing.

## 7. `variants`

```yaml
variants:
  - id: <unique>
    applies_to: [<analysis ids>]
    override:                     # dotted paths; each value replaces that node whole
      sample.years: {from: 2013, to: 2023, step: 2}
      inference: {method: hc1}
    substitute:                   # column renames applied to every column reference
      d_beds: d2_beds
```

- **Allowed override roots:** `input`, `sample` and `sample.*`, `weights`,
  `outcome`, `predictors`, `controls`, `fixed_effects`, `inference` and
  `inference.*`, `ci_level`. Any other path is a spec-preflight error.
- **`substitute`** rewrites column references (outcome, predictors, controls,
  weights, fixed effects, cluster, and sample `require`) in each affected
  analysis, or in the shared spec of a group. A substitution that matches
  nothing in an analysis gives a warning.
- `override` is applied first, then `substitute`.
- Variants don't stack in Phase 1. Results are keyed
  `<analysis_id>@<variant_id>`, and the unmodified run is `@base`.
- If a variant changes `input`, every derived column it needs must exist for
  that panel.

### 7.1 `diagnostics`

These are closed operations. They are not special cases keyed to particular
analysis ids.

```yaml
diagnostics:
  - id: <unique>
    op: linear_identity
    terms:                         # Σ sign × coefficient = 0
      - {analysis: a, term: x, sign: 1}
      - {analysis: b, term: x, sign: 1}
      - {analysis: c, term: x, sign: -1}
    variants: all                  # every variant where all referenced analyses ran
    require_same_design: true      # same sample group, regressors, FE, weights; outcome may differ
  - id: <unique>
    op: column_identity            # lhs = Σ rhs, row-wise
    panel: cbsa
    lhs: pit_total
    rhs: [pit_sheltered, pit_unsheltered]
    rows: unmasked                 # or {group: <sample group>}
```

Each diagnostic reports a status (`pass`, `fail`, or `not_evaluated`), the
value, the tolerance (§9.6), and details: the per-variant residual for
`linear_identity`, and the number of discrepant rows plus up to 20 example keys
for `column_identity`. A `linear_identity` failure doesn't necessarily mean the
samples differ. It can also come from inconsistent outcome totals in the data,
which `column_identity` is there to detect, or from different design matrices,
which `require_same_design` rules out before estimation.

## 8. Parameters and findings

### 8.1 `parameters` and unresolved values

```yaml
parameters:
  delta_theta: {unresolved: "Equivalence margin for θ, in persons per bed"}
```

Anywhere a scalar is expected, `{param: <name>}` refers to a parameter and
`{unresolved: "<description>"}` marks a value that hasn't been decided. Spec
preflight lists every unresolved value. `results run` and `results lock` refuse
to run while any remain.

### 8.2 Finding structure

```yaml
findings:
  - id: <unique>
    claim: <plain language>
    criteria_source:                 # what the bands evaluate
      estimate: {analysis: <id>, term: <term>}      # gives estimate, ci_lo, ci_hi
      stats:                                        # optional named scalars
        fit: {analysis: <id>, stat: r2_within}
    reference_values: [-1, 0]        # reported as compatible / incompatible; never a band
    bands: [...]
    otherwise: inconclusive
    robustness: {variants: [...]}
    limitations: [...]
```

### 8.3 Band conditions (all conditions in a band must hold)

| condition | meaning |
| --- | --- |
| `equivalent_to: {value: v, margin: m}` | The CI lies entirely within [v − m, v + m]. |
| `ci_above: {value: v, margin: m}` | ci_lo > v + m (m defaults to 0). |
| `ci_below: {value: v, margin: m}` | ci_hi < v − m. |
| `ci_excludes: v` | v lies outside the CI. |
| `stat_gte: {stat: <name>, value: x}` / `stat_lte` | Threshold on a named stat. |

There are no point-estimate-only conditions in Phase 1.

### 8.4 Evaluation

- All bands are evaluated. Exactly one match gives that label. No match gives
  `inconclusive`. More than one match gives `ambiguous_rule`, which is a spec
  defect surfaced at runtime. Spec preflight warns when bands could overlap,
  checked on a dense grid of (ci_lo, ci_hi, stat) values using the resolved
  parameters.
- `compatible_with` lists each reference value that the CI contains, with the
  label "compatible with". It is descriptive only and never sets a status.
- A finding is `not_evaluated` if any analysis it depends on failed.
- **Robustness** is reported separately from support:
  - `robust`: the base result is a decisive band (not `inconclusive`), and
    every variant has the same decisive band.
  - `fragile`: at least one variant has a different band, `inconclusive`
    included.
  - `uninformative`: the base result is `inconclusive`. Variant agreement isn't
    reported as robustness.
  - `incomplete`: a variant failed or wasn't evaluated.
  The band and `compatible_with` for every variant are always listed.

## 9. `results` and the bundle

### 9.1 Recipe section

```yaml
results:
  bundle_dir: results/{id}/{run_id}
  include_panels: [cbsa, coc]
  tables: [coefficients, fit, sample_summary, exclusions, variant_comparison, diagnostics]
  report: {title: <title>}
```

### 9.2 Layout

```text
<bundle_dir>/
  README.md
  manifest.json            # inventory of all files EXCEPT itself and manifest.sha256
  manifest.sha256
  recipe/
    original.yaml          # byte-exact submission
    resolved.json          # canonical resolved spec, with original provenance paths
    execution.json         # bundle-local mapping: panel name → panels/<name>.parquet; spec hash
    lock.json              # if a lock exists
  panels/<name>.parquet    # base (built) columns only, unmasked, with hhplab_provenance
  derived/<name>.parquet   # keys + derived columns (for readers; verify recomputes)
  measures.json
  samples/<analysis>@<variant>.parquet   # every panel row: keys, included, reason
  results/
    regression_estimates.parquet
    regression_fit.parquet
    descriptive_stats.parquet
    correlations.parquet
    results.json           # all of the above, full float precision
  diagnostics.json
  findings.json
  withheld.json            # artifacts withheld under §9.4, with reasons and rebuild instructions
  tables/  report/index.html (self-contained)  environment/  logs/
```

### 9.3 Result schemas (contracts in `schema/`)

- **regression_estimates:** analysis, variant, term, role
  (predictor|control), estimate, se, df, ci_lo, ci_hi, ci_level, ci_method, p,
  inference_method.
- **regression_fit:** analysis, variant, n, n_clusters, k, df_resid, r2,
  r2_within, absorbed (list).
- **descriptive_stats:** analysis, variant, column, group (canonical JSON
  string), stat, value.
- **correlations:** analysis, variant, col_a, col_b, kind, r, n.
- **diagnostics.json** and **findings.json:** JSON schemas defined in
  `schema/`, versioned with `bundle_format_version`.

`manifest.json` fields: `bundle_format_version`, `recipe_id`, `run_id`,
`created_at`, `status` (complete|partial|failed), per-analysis@variant status
and errors, `spec_hash`, `component_hashes`, `lock_status`, `input_identities`
(build spec hash, declared vintages, content sha256 per panel), `private`
(bool), and `files` (path, sha256, bytes, role).

### 9.4 Redistribution

- Each source spec carries `redistribution: {row_level: allowed|restricted|unknown, aggregate: allowed|restricted|unknown}`.
- **Lineage:** each panel column has a set of sources. A derived column's set
  is the union of its inputs' sets. The most restrictive status in the set
  applies.
- **Row-level artifacts:** panels, derived columns, row-level figures such as
  scatters, and descriptive `min`/`max`/quantiles computed over groups with
  fewer than 10 rows.
- **Aggregate artifacts:** estimates, fit statistics, other descriptive
  statistics, correlations.
- **Samples files** contain keys, inclusion flags, and reasons, but no source
  values, so they're treated as allowed.
- `restricted` or `unknown` row-level data is withheld. Aggregates that are
  `restricted` are withheld. Aggregates that are `unknown` are withheld unless
  `--allow-unknown-aggregates` is passed. `--private` ships everything and sets
  `private: true`.
- Everything withheld is listed in `withheld.json`, with its source lineage and
  rebuild instructions.
- The implementer must confirm each source's actual terms. ZORI and
  IPUMS/NHGIS-derived products must not be marked `allowed` until confirmed.

### 9.5 Run ledger and locking

- **New component:** an append-only JSONL **run ledger** at
  `<outputs_root>/ledger/runs.jsonl`, living in the infrastructure layer (for
  example `storage/run_ledger.py`). It is separate from the existing
  manifest-discovery "ledger". Each event is written as one atomic append and
  never rewritten.
- **Events:**
  - `run_started`: run_id, recipe sha256, spec_hash, component_hashes,
    lock_status, environment.
  - `run_finished`: status, bundle path, manifest sha256.
  - `run_failed`: error class and message.
  A run with a `run_started` event and no terminal event is reported as
  `abandoned`.
- **Lock identity:** the spec hash covers the canonical resolved analysis spec,
  with component hashes for `build` (build sections plus declared source
  vintages), `masks`, `derive`, `samples` (sample specs and groups),
  `analyses`, `variants`, `diagnostics`, `parameters`, and `findings`.
  Content hashes of the inputs aren't known at lock time. They're recorded per
  run, and `history` flags runs that share a spec hash but have different input
  content.
- `results lock` refuses while unresolved values remain. Each run reports
  `lock_status`: `matched`, `modified: [components]`, or `unlocked`. The status
  appears in the manifest and the report header.
- **What a lock establishes:** the order of events within this ledger. It
  doesn't show that the researcher hadn't looked at the data or tried other
  specifications elsewhere. `results lock --export` writes `lock.json` for the
  researcher to publish somewhere with an independent timestamp (for example a
  public repository commit or a registry) before running. The report states
  this limitation in plain language.

### 9.6 Verification

`hhplab results verify <bundle_dir>` uses `recipe/resolved.json` together with
`recipe/execution.json`, never the original provenance paths. It produces three
separate statuses:

1. **integrity:** `manifest.sha256` matches, and every file matches the
   manifest.
2. **reproducibility** (`pass` | `fail` | `partial` | `not_run`): masks, derive,
   samples, estimation, diagnostics, and findings are recomputed from the
   bundled base panels. Derived columns are compared with `derived/`, sample
   membership exactly, and results within tolerance. Findings must produce the
   same bands.
3. **unavailable:** inputs withheld under §9.4, and the outputs that therefore
   couldn't be checked.

**Tolerance:** floats pass when |a − b| ≤ atol + rtol·|b|, with defaults
atol = 1e-10 and rtol = 1e-9. Both are recorded in the bundle and can be
overridden from the CLI. Integers, booleans, strings, and membership must match
exactly. Bootstrap results must match exactly under the same recorded
environment. Under a different environment the result is `partial`, with the
reason `environment_differs`.

**Exit codes:** 0 = everything passes; 1 = integrity failure; 2 =
reproducibility failure; 3 = passes, but partial because of unavailable inputs.

## 10. Working example: shelter capacity

### 10.1 Question

The sheltered PIT count and the HIC are taken on the same night, so across
places the sheltered count largely measures capacity. The open question: when
a place adds shelter beds, how much does its unsheltered count fall? Let θ be
the within-place effect of beds on the unsheltered count.

- θ ≈ −1: added beds absorb people who were already unsheltered.
- −1 < θ < 0, distinguishable from both ends: partial absorption.
- θ ≈ 0: no absorption, so measured total homelessness rises with capacity.

Because total = sheltered + unsheltered, OLS on a shared sample and design
gives β_total = β_sheltered + θ exactly. That identity is a declared diagnostic.

### 10.2 Recipe

```yaml
version: 2
id: shelter-capacity-substitution
title: Shelter capacity and the PIT count
authors: [Matt McConnell]

# --- existing build sections (current syntax; abbreviated) ---
# CBSA-year and CoC-year panels, 2010–2024:
#   pit_sheltered, pit_unsheltered, pit_total   (HUD PIT)
#   hic_es_beds, hic_th_beds, hic_sh_beds        (HUD HIC, year-round beds)
#   population (PEP), unemployment_rate (BLS LAUS), median_gross_rent (ACS)
#   right_to_shelter                             (static 0/1 flag; §10.4)
# ----------------------------------------------------------------

panels:
  cbsa: {ref: {unresolved: "Implementer: reference to the CBSA panel output"}}
  coc:  {ref: {unresolved: "Implementer: reference to the CoC panel output"}}

parameters:
  delta_theta:   {unresolved: "Equivalence margin for θ (persons per bed); must be < 0.5"}
  delta_slope:   {unresolved: "Equivalence margin for the levels slope around 1"}
  fit_threshold: {unresolved: "Minimum r2_within for the capacity claim"}
  fit_floor:     {unresolved: "r2_within at or below which the capacity claim is contradicted"}

masks:
  - id: covid_unsheltered_2021
    columns: [pit_unsheltered, pit_total]
    years: [2021]
    reason: Many CoCs did not conduct a 2021 unsheltered count.

derive:
  - {id: beds_shelter, op: sum, of: [hic_es_beds, hic_th_beds, hic_sh_beds], require_all: true}
  - {id: utilization,  op: ratio, num: pit_sheltered, den: beds_shelter, zero_den: "null"}
  # annual differences
  - {id: d_beds,        op: diff, of: beds_shelter,      years: 1}
  - {id: d_sheltered,   op: diff, of: pit_sheltered,     years: 1}
  - {id: d_unsheltered, op: diff, of: pit_unsheltered,   years: 1}
  - {id: d_total,       op: diff, of: pit_total,         years: 1}
  - {id: d_population,  op: diff, of: population,        years: 1}
  - {id: d_unemployment, op: diff, of: unemployment_rate, years: 1}
  - {id: lag_d_beds,    op: lag,  of: d_beds,            years: 1}
  # biennial differences (odd-year robustness)
  - {id: d2_beds,        op: diff, of: beds_shelter,      years: 2}
  - {id: d2_sheltered,   op: diff, of: pit_sheltered,     years: 2}
  - {id: d2_unsheltered, op: diff, of: pit_unsheltered,   years: 2}
  - {id: d2_total,       op: diff, of: pit_total,         years: 2}
  - {id: d2_population,  op: diff, of: population,        years: 2}
  - {id: d2_unemployment, op: diff, of: unemployment_rate, years: 2}

sample_groups:
  fd_main:
    sample:
      years: {from: 2011, to: 2024}   # 2011 differences use 2010 baselines
      # 2021 and 2022 differences that touch masked 2021 cells are excluded as masked:<col>

analyses:
  - id: levels_fit
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: pit_sheltered
    predictors: [beds_shelter]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
    sample: {years: {from: 2010, to: 2024}}
    report: [coefficients, ci, r2, r2_within, n, n_clusters]

  - id: utilization_dist
    method: descriptive
    input: panels.cbsa
    columns: [utilization]
    stats: [n, median, p10, p25, p75, p90, {share_gte: {utilization: 0.9}}]
    by: [year]
    sample: {years: {from: 2010, to: 2024}}

  - id: subst_fe
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: pit_unsheltered
    predictors: [beds_shelter]
    controls: [population, unemployment_rate, median_gross_rent]
    fixed_effects: [geography, year]
    inference: {method: clustered, cluster_by: geography}
    sample: {years: {from: 2010, to: 2024}, min_obs_per_geography: 2}
    report: [coefficients, ci, r2_within, n, n_clusters]

  - id: subst_fd
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: d_unsheltered
    predictors: [d_beds]
    controls: [d_population, d_unemployment]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
    sample: {group: fd_main}
    report: [coefficients, ci, r2, n, n_clusters]

  - id: sheltered_fd
    method: regression
    input: panels.cbsa
    estimator: ols
    outcome: d_sheltered
    predictors: [d_beds]
    controls: [d_population, d_unemployment]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
    sample: {group: fd_main}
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
    sample: {group: fd_main}
    report: [coefficients, ci, n]

variants:
  - id: odd_years_fe
    applies_to: [subst_fe]
    override:
      sample.years: {from: 2011, to: 2023, step: 2}
  - id: odd_years_fd
    applies_to: [subst_fd, sheltered_fd, total_fd]       # whole group
    override:
      sample.years: {from: 2013, to: 2023, step: 2}      # 2023 drops: its baseline is masked 2021
    substitute:
      d_beds: d2_beds
      d_sheltered: d2_sheltered
      d_unsheltered: d2_unsheltered
      d_total: d2_total
      d_population: d2_population
      d_unemployment: d2_unemployment
  - id: no_right_to_shelter
    applies_to: [levels_fit, subst_fe, subst_fd, sheltered_fd, total_fd]
    override:
      sample.geographies: {exclude: {column: right_to_shelter, equals: 1}}
  - id: coc_geography
    applies_to: [levels_fit, subst_fe, subst_fd, sheltered_fd, total_fd]
    override:
      input: panels.coc
  - id: pop_weighted
    applies_to: [subst_fe, subst_fd, sheltered_fd, total_fd]
    override:
      weights: population
  - id: lagged_beds
    applies_to: [subst_fd, sheltered_fd, total_fd]
    substitute:
      d_beds: lag_d_beds
  - id: hc1
    applies_to: [subst_fd]
    override:
      inference: {method: hc1}

diagnostics:
  - id: fd_additivity
    op: linear_identity
    terms:
      - {analysis: sheltered_fd, term: d_beds, sign: 1}
      - {analysis: subst_fd,     term: d_beds, sign: 1}
      - {analysis: total_fd,     term: d_beds, sign: -1}
    variants: all          # substitute renames the term in odd_years_fd / lagged_beds
    require_same_design: true
  - id: pit_components_cbsa
    op: column_identity
    panel: cbsa
    lhs: pit_total
    rhs: [pit_sheltered, pit_unsheltered]
    rows: unmasked
  - id: fd_components
    op: column_identity
    panel: cbsa
    lhs: d_total
    rhs: [d_sheltered, d_unsheltered]
    rows: {group: fd_main}

findings:
  - id: capacity_measure
    claim: >
      Across CBSA-years, shelter bed capacity accounts for nearly all variation
      in the sheltered PIT count beyond year effects, at close to one sheltered
      person per bed.
    criteria_source:
      estimate: {analysis: levels_fit, term: beds_shelter}
      stats:
        fit: {analysis: levels_fit, stat: r2_within}
    reference_values: [1]
    bands:
      - label: supported
        equivalent_to: {value: 1, margin: {param: delta_slope}}
        stat_gte: {stat: fit, value: {param: fit_threshold}}
      - label: contradicted
        stat_lte: {stat: fit, value: {param: fit_floor}}
    otherwise: inconclusive
    robustness: {variants: [no_right_to_shelter, coc_geography]}
    limitations:
      - The sheltered count and the HIC are taken on the same night, so a close fit is partly mechanical; the claim concerns interpretation of the count, not a causal effect.
      - Overflow and seasonal beds can push utilization above 1; see utilization_dist.

  - id: substitution
    claim: >
      When a CBSA adds shelter beds, its unsheltered count falls by
      measurably less than the number of beds added, but by more than nothing.
    criteria_source:
      estimate: {analysis: subst_fd, term: d_beds}
    reference_values: [-1, 0]
    bands:
      - label: approximately_full_absorption
        equivalent_to: {value: -1, margin: {param: delta_theta}}
      - label: approximately_no_absorption
        equivalent_to: {value: 0, margin: {param: delta_theta}}
      - label: partial_absorption
        ci_above: {value: -1, margin: {param: delta_theta}}
        ci_below: {value: 0, margin: {param: delta_theta}}
    otherwise: inconclusive
    robustness:
      variants: [odd_years_fd, no_right_to_shelter, coc_geography, pop_weighted, lagged_beds, hc1]
    limitations:
      - Places may add beds because unsheltered homelessness is rising. That reverse timing biases θ toward zero, making absorption look weaker; lagged_beds is a partial check, not a fix.
      - Many CoCs count unsheltered people only in odd years, and even-year values may be carried forward; odd_years_fd addresses this.
      - Changes in PIT methodology within a CoC can move counts independently of capacity.
      - CBSA-level estimates describe places, not individuals.

results:
  bundle_dir: results/{id}/{run_id}
  include_panels: [cbsa, coc]
  tables: [coefficients, fit, sample_summary, exclusions, variant_comparison, diagnostics]
  report: {title: Shelter capacity and the PIT count}
```

Notes on the example:

- With δ < 0.5, the three substitution bands are mutually exclusive. The full
  and partial bands can't both match, because partial requires
  ci_lo > −1 + δ while full requires ci_hi ≤ −1 + δ. The same argument applies
  at the 0 end. Spec preflight confirms exclusivity with the resolved δ.
- A CI of [−2, 1] produces `inconclusive`, with
  `compatible_with: [-1, 0]`.
- In the `lagged_beds` and `odd_years_fd` variants, `substitute` also renames
  the diagnostic term (`d_beds` → `lag_d_beds` / `d2_beds`). Implement it so
  that diagnostics follow their analyses' substitutions.

### 10.3 Phase-2 extension (not part of Phase-1 acceptance)

```yaml
  - id: wild_bootstrap
    applies_to: [subst_fd]
    override:
      inference: {method: wild_cluster_bootstrap, cluster_by: geography, reps: 9999, seed: 20261020}
```

In Phase 1, adding this variant must fail at spec preflight with
`capability_unavailable`. That failure is itself an acceptance test (§14).

### 10.4 Research inputs Matt supplies before locking

1. The definition and source of the `right_to_shelter` flag.
2. `delta_theta`, `delta_slope`, `fit_threshold`, and `fit_floor`.
3. The primary geography (CBSA is assumed) and the year range.
4. The bed definition: ES + TH + SH year-round beds, excluding seasonal and
   overflow beds, is assumed.

## 11. Preflight and readiness

### 11.1 Spec preflight (static; no panel data needed)

Checks references (panels, columns after derivation, analyses, variants,
groups, terms, parameters), the derive graph (acyclic), op compatibility with
measure semantics, the variant override allow-list, `substitute` targets, group
consistency (§5.3), `require_same_design` for `linear_identity`, band
well-formedness and grid-checked exclusivity, capability availability (for
example `capability_unavailable` for a bootstrap method in Phase 1),
unresolved values, redistribution status of all bundled lineage, and seeds for
stochastic methods.

### 11.2 Analysis readiness (needs built or cached panels)

This stage runs after the panels exist, or earlier against cached panels whose
identity matches the planned build. Per analysis@variant, it checks or reports:

- Duplicate keys (error); non-numeric values in numeric roles (error).
- Resolved sample size, with exclusion counts by reason.
- Cluster count, with a warning below 30 that suggests a bootstrap method once
  available.
- Within-fixed-effect variation of every predictor (error if there's none).
- Iterative singleton and `insufficient_obs` losses (warning above 10% of the
  rows remaining after rule 7).
- Rank of the design (error if deficient).
- Weight validity counts.
- Rows lost to missing baselines in time-derived columns.

`results run` runs readiness automatically and stops on any readiness error.
`hhplab results check --recipe <path> [--readiness]` runs either stage on its
own.

## 12. CLI

```text
hhplab results check    --recipe <path> [--readiness] [--json]
hhplab results run      --recipe <path> [--private] [--allow-unknown-aggregates] [--json]
hhplab results lock     --recipe <path> [--export <path>]
hhplab results verify   <bundle_dir> [--atol x] [--rtol y] [--json]
hhplab results history  --recipe-id <id> [--json]
```

`build recipe-preflight` handles version-2 recipes by delegating to
`results check`.

## 13. Placement

| Concern | Location | Layer |
| --- | --- | --- |
| v2 schema models | `recipe/recipe_schema.py` or new `recipe/schema_results.py` | application |
| Masks and derive | new `recipe/derive.py` | application |
| Sample resolution | new `analysis/sample.py` | application |
| Estimator capability additions | `analysis/regression.py` and focused modules | application |
| Analysis dispatch | new `recipe/executor/analyses.py` | application |
| Diagnostics and findings evaluation | `results/diagnostics.py`, `results/findings.py` | application |
| Bundle, verify | `results/bundle.py`, `results/verify.py` | application |
| Run ledger | `storage/run_ledger.py` | infrastructure |
| Redistribution fields | source specs, `covariates/catalog.py` | domain |
| Result and bundle schema contracts | `schema/` | contracts |
| CLI | `cli/build_cmds/results.py` | interface |

Update `architecture_layers.toml` and the architecture tests for every new
module. Add no new upward edges.

## 14. Phasing

**Phase 1.** Everything needed for §10.2 as written:

- Recipe sections: `version: 2`, `panels` reference contract, `parameters`,
  unresolved markers, `masks`, `derive`, sample contract and groups.
- Estimation: both preflight stages, the §6.4 capability additions,
  descriptive/correlation/regression, `variants` (override + substitute),
  `diagnostics`, findings with exclusive bands and separate robustness
  statuses.
- Bundle and tooling: result schemas, bundle, redistribution propagation, run
  ledger, lock, history, verify.
- Rejection of unsupported capabilities at spec preflight.

**Phase 2.** Wild-cluster bootstrap CIs by test inversion; `lagged_association`;
weighted descriptive statistics; figures.

**Phase 3.** 2SLS; stacked variants and robustness grids; analyses that depend
on other analyses; migrating suitable `results/workflows/`.

## 15. Non-goals

- A general expression or scripting language.
- Estimators implemented outside `hhplab.analysis`.
- Bundles that rebuild panels from raw sources.
- Serving bundles on the web.

## 16. Acceptance criteria

1. Every version-1 recipe and test passes unchanged.
2. Spec preflight on §10.2 lists each unresolved value and fails. With every
   value resolved, it passes. Adding §10.3 makes it fail with
   `capability_unavailable`.
3. Readiness on the built panels reports sample sizes, exclusions by reason,
   clusters, and baseline losses for every analysis@variant.
4. `results run` produces a `complete` bundle matching §9.2, whose files
   validate against the §9.3 schemas.
5. `fd_additivity` passes for every variant within tolerance, and both
   `column_identity` diagnostics either pass or report their discrepant rows.
6. On synthetic fixtures, absorbed-FE coefficients equal LSDV to 1e-10, and the
   classical, HC1, and CR1 standard errors and CIs match a reference
   implementation (fixture values committed with their provenance), including
   with weights and with fixed effects nested in clusters.
7. `verify` passes after the bundle directory is moved. Editing an estimate
   and updating the manifest gives integrity pass and reproducibility fail.
   Editing any file without updating the manifest gives integrity fail.
8. A bundle with a withheld panel verifies with exit code 3, and `unavailable`
   lists the affected outputs.
9. A derived column whose lineage includes a `restricted` row-level source is
   withheld along with its source column.
10. Changing a sample spec after `results lock` gives
    `lock_status: modified: [samples]` in both the manifest and the report.
11. A run that is killed mid-execution appears in `history` as `abandoned`.
12. Forcing one analysis to fail gives `status: partial`, `not_evaluated` for
    each dependent finding, and a report showing the failure before any
    finding.
13. Band evaluation tests:
    - CI [−2, 1] → `inconclusive`, `compatible_with: [-1, 0]`.
    - Overlapping bands → a preflight warning, and `ambiguous_rule` at runtime.
    - Inconclusive base → robustness `uninformative`.
    - One variant that differs → `fragile`.
14. Unit tests cover:
    - Every derive op, including baselines drawn from outside the sample and
      masked cells.
    - The exclusion-reason order, including iterative singleton removal.
    - Sample-group union semantics.
    - `substitute` propagation to diagnostics.
    - The tolerance rule near zero.
    - Manifest self-exclusion.
    - Ledger event pairing.

    Fixtures are synthetic and need no network access.
