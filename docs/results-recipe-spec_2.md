# Target spec: Recipes that produce standalone results packages

Revision: 4 (supersedes revisions 1–3)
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
- **The working example tests two contracts.** The checked-in §10 recipe
  must surface every unresolved input and refuse a lock. A resolved synthetic
  fixture exercises planning, execution, packaging and replay. The
  [Phase 1 review](results-phase-1-acceptance.md) records why the historical
  geography and source coverage require a separate research decision.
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

### 0.2 Changes from revision 2

| Rev-2 problem | Resolution |
| --- | --- |
| Findings didn't follow variant substitutions | All out-of-analysis term references resolve through the variant's substitution map. §7 |
| Sample-group identity per variant undefined | Resolved key is (group, variant, panel identity); membership-affecting fields are listed; subset-targeting rule. §5.3 |
| Readiness errors stopped runs, contradicting partial bundles | Failure scopes (run, panel, analysis); failure bundles; four-part status. §11.3 |
| Running jobs looked abandoned | Lease files with heartbeat; abandonment rule; event schemas; concurrency and torn-write policy. §9.5 |
| Open statistical conventions | Intercept, `design_rank` vs `k_dof`, weights limited to regression, `by` columns required, atol+rtol for LSDV. §6 |
| Grid-based band exclusivity | Exact interval-constraint check, which is an error, not a warning; robustness precedence; `ambiguous_rule` never decisive. §8.4 |
| Lag erased by a missing current value | Lag needs only the earlier cell. §4.3 |
| Verify partial/exit-code mismatch | Partial reasons and exit-code precedence. §9.6 |
| Causal wording for θ | θ is reported as a within-place association; bias direction is no longer asserted. §10 |

### 0.3 Changes from revision 3

| Rev-3 ambiguity | Resolution |
| --- | --- |
| Inference-only variants could lose required cluster columns | They inherit the exact base membership and base required-column set, including a cluster column removed by an inference override. §5.3 |
| Failed base and variant analyses had unclear dependencies | Findings and diagnostics resolve dependencies independently for each result key; a base failure does not automatically invalidate a variant that ran, and vice versa. §8.4, §11.3 |
| Missing, masked, nonfinite, and invalid-weight precedence overlapped | Mask and missing reasons take precedence; invalid/nonfinite weights receive `invalid_weight` at the weight's position in required-column order. §5.2 |
| Undefined arithmetic and statistics could emit NaN or infinity | Domain failures produce null plus an explicit reason; nonfinite diagnostics are `not_evaluated`. JSON never contains NaN or infinity. §4.2, §6.3, §7.1, §9.3 |
| Structural fixed-effect dummy redundancy was confused with unidentified slopes | Dummy/intercept redundancy is expected and reported; fail only when a requested slope is not identified after absorbing fixed effects. §5.4, §6.3 |
| Ledger I/O failure had no feasible terminal-event rule | Failure to record the start event prevents estimation; later I/O failures fail the run and trigger best-effort terminal logging and failure-bundle writing. §9.5, §11.3 |
| Aggregate diagnostics status omitted `not_applicable`; acceptance used an obsolete status name | Aggregate status precedence and acceptance wording now use the four manifest field names. §7.1, §11.3, §16 |
| Synthetic and real-data outcomes were conflated | Synthetic fixtures test arithmetic, status transitions, and failure reporting; real-data diagnostic outcomes are reported as observed and are not required to pass. §16 |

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
| `sum` | `of: [cols]`, `require_all: bool` | With `require_all: true`, any null input gives null. Otherwise sum present inputs; all-null gives null, never zero. |
| `ratio` | `num`, `den`, `zero_den: null\|error` | num / den; zero denominator follows `zero_den`; negative finite denominators are allowed. |
| `per_capita` | `of`, `pop`, `scale` | of / pop × scale; population ≤ 0 gives null with `domain:nonpositive_population`. |
| `diff` | `of`, `years` | x(g, t) − x(g, t − years). |
| `lag` | `of`, `years` | x(g, t − years). |
| `growth` | `of`, `years`, `kind: pct\|log` | (x_t / x_{t−years}) − 1, or ln x_t − ln x_{t−years}. |
| `log` | `of`, `offset` | ln(of + offset); argument ≤ 0 gives null with `domain:log_nonpositive`. |
| `indicator` | `of`, `in: [values]` or `gte`/`lte` | 0/1 flag; a null input stays null. |
| `share` | `of`, `total`, `zero_den: null\|error` | A ratio carrying share semantics; `zero_den` defaults to `null`. |

Except where an operation defines different null behavior, null inputs
propagate to null. In particular, `sum(require_all: false)` sums present
inputs, `lag` depends only on its earlier cell, and `diff`/`growth` need both
cells. Finite-input arithmetic that overflows to a nonfinite value also yields
null with a domain reason. `ratio` and `share` use `zero_den: null|error`
(default `null`); `per_capita` has the population-specific rule above. For
`growth`, a zero earlier value makes
`pct` undefined and either nonpositive endpoint makes `log` undefined. The
current or earlier endpoint may be negative for `diff`; `diff` has no sign
restriction. These rules describe missing/undefined results, not sample
exclusions by themselves: a required derived null is handled by §5.2.

### 4.3 Time-operation semantics

- `years` is a calendar interval and is required. There's no implicit step.
- `lag` at (g, t) needs only the earlier cell (g, t − years). It is null if
  that row doesn't exist in the built panel, or if that cell is null or masked.
  A missing or masked value at (g, t) itself doesn't affect the lag.
- `diff` and `growth` at (g, t) need both cells. Each is null if either row is
  absent or either cell is null or masked, and `growth` is also null when the
  earlier value is 0 (`pct`) or ≤ 0 (`log`).
- A derived null caused by a masked input carries mask provenance (§5.2,
  rule 4).
- A derived null caused by an arithmetic domain condition carries its named
  domain reason in the derived artifact. If required by an analysis, it is
  excluded as `missing:<derived-column>` unless mask provenance takes
  precedence; sample reasons remain in the closed vocabulary in §5.2.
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

### 4.5 Annotations and annotation provenance

Annotations describe a treatment actually applied to data or a limitation of
that data. Geography/year matches alone never establish that a treatment occurred.
The shared models and artifact contract live in `hhplab.schema.contracts`.
Each immutable record has an `id`, positive integer `revision`, `summary`, `text`,
and a closed category: `caveat`, `adjustment`, `geographic_approximation`,
`source_substitution`, `measurement_change`, `exclusion`, or `other`. Optional
fields include `treatment`, `uncertainty`, `evidence`, and `supersedes`.
Evidence uses portable repository-relative POSIX doc references or credential-free
HTTP(S) URLs, with optional exact SHA-256 digests. A doc reference is a locator;
it does not claim that a copy of the evidence was bundled or its digest verified.

Attach records at the authoritative preparation step. For example, after applying
a documented adjustment, set `frame.attrs["annotations"] = [record]` and call
`write_parquet_with_provenance`. The writer persists the annotation alongside
source and geometry provenance and rejects inconsistent alternate metadata.
An explicit `ProvenanceBlock(extra={"annotations": ...})` is also supported.
`RecipeCache` restores embedded metadata and keys both cached frames and file
identities by content SHA-256, including metadata-only changes at the same path.
Retain the original artifact and write a new output for a new treatment.

Bare lists are source declarations whose original selectors are evaluated on
the source frame. Scope may constrain columns, years, geographies, and recipe
panels; mask selectors intersect the row scope and the masks on each cell.
Artifact-origin panel names do not restrict a renamed consuming recipe.
Persisted transformed artifacts use this versioned contract:

```json
{
  "schema_version": 1,
  "records": [{"id": "example", "revision": 1, "summary": "Example caveat", "text": "Documented limitation."}],
  "bindings": {"example#r1": {"columns": {"lag_count": [["14460", 2011]]}}},
  "uncertain_ids": [],
  "sources": {"example#r1": [{"sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "vintages": {"boundary_vintage": "2010"}}]}
}
```

Every persisted identity needs an explicit binding or an uncertainty marker.
Bindings associate each column with its own geography/year cells; an empty
binding means no affected output cells. Definitions stay unchanged when columns
are derived or projected. Source content identities and original vintages travel
with derived artifacts, including through a second recipe. Unsupported versions,
malformed containers, dangling identities, missing bound columns, and conflicting
alternate metadata fail explicitly. Arbitrary external column renames require
remapping bindings before reuse; recipe panel renaming needs no redeclaration.
External DataFrame edits that retain original source bytes must be written as
a new annotated artifact before reuse; the runner rejects inconsistent data/bytes.

Results v2 propagates cell dependencies through supported derivations, including
lagged and change baselines outside the final sample years, pooled analyses,
sample predicates, causal exclusions, and frozen base membership. Unused columns
on excluded rows and out-of-scope years do not introduce notes. Site-year
aggregation maps consumed CoC cells onto the affected MSA/year/measure and its
diagnostics. Where applicability is uncertain, it retains conservative candidate
bindings and labels that uncertainty. An uncertainty marker without any bounded
candidate cells conservatively applies to the consuming panel.

Legacy v1 preparation preserves immutable records, exact bindings and source
identities through identity resampling, point-in-time row filtering, joins,
calendar mean and median filtering, population-column aliases, panel
projections/aliases and persistence. Calendar interpolation binds each measure
to the observed endpoints used, including the single-observation fallback.
Identity resampling rebinds a verified ACS1 vintage from the previous calendar
year to the panel year while retaining the original vintage and source hash.
Sum, mean and weighted-mean aggregate resampling bind annotated source measures to
the exact contributing source rows and output geography/year cells. Allocation
resampling does the same for observed measures when the source year key is
retained; allocation crosswalk annotations remain unsupported. Prepared
outputs can enter results v2 without redeclaring their annotations. A CoC
geometry reference may use `vintage: HUDAnnual_YYYY`; ordinary numeric vintage
spellings still normalize to integers, and qualified vintages are rejected on
other geometry types. Validated annual HUD notes on crosswalks carry into
CoC aggregates, CoC-to-MSA aggregates and MSA fractional rollups. Weighted
measures use the contributing rows with positive weights and observed values.
Ordinary means use the crosswalk to determine geographic membership. Weighted
means use `pop_share` when present. Derived measures carry the bindings of
the rows used for their inputs. Output bindings use the observation year,
and source identities retain the geometry year. Independently sourced
denominators stay outside those bindings. The tract-mediated county crosswalk
generator preserves annual notes and the artifact-wide B2010 caveat in derived
weight provenance. The decennial PEP recipe carries the selected population
weight note into the resulting population estimate. Annotated derived aggregate
and allocation, ambiguous output keys, unsupported year reassignments, and
source caveats on transformations such as the Connecticut county remap still
raise an explicit error where exact dependencies are unavailable. Crosswalk and support
inputs retain fail-closed validation for annotation contracts outside the
validated annual HUD aggregate and B2010 coverage paths.

Same ID/revision plus identical content deduplicates with both origins retained.
Different content under that identity is an error; create a new revision.
Supersession must name an earlier existing revision of the same ID. A contributing
revision is hidden from readable notes only when a contributing superseder covers
its original selectors; unused or narrower superseders cannot erase it. Multiple
remaining contributing revisions are visible with a scope/supersession notice.

`annotations.json` records schema version, immutable definitions, per-analysis
keys/counts, active revisions, original origins, effective panel bindings,
uncertain applicability, and source identities. Reports and README files render
deduplicated active notes automatically. Input artifacts retain their source
declarations; derived and private sample artifacts persist effective contracts.
Public sample artifacts omit detailed caveat metadata and refer to the package's
policy-filtered `annotations.json`. Reusing a standalone public membership file
as an analysis input requires restoring the original full panel/private lineage;
the loader rejects that incomplete provenance rather than silently dropping notes.

Public bundles with withheld material remove caveat text, evidence, identifiers,
and applicability details. A record's optional `public_text` explicitly authorizes
redistribution of that explanation and its applicability; otherwise a generic
withholding notice remains. Private bundles retain full detail. Verification
compares structured caveats and embedded derived/sample contracts against replay,
so internally consistent checksum edits cannot conceal semantic changes. Missing
replay inputs remain partial; details dependent on those inputs cannot be certified.

The Boston/2010 synthetic acceptance fixture uses MSA 14460 and the four CoCs
MA-510/513/516/518 plus their shared polygon. It records combined source counts
without allocation inside the shared area. Its footnote retains the unverified
collective coverage/deduplication limitation and makes no claim of national B2010
completeness. This feature does not modify any live historical curated artifact.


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
analyses it is `columns` followed by the `by` columns. For correlation analyses
it is `columns`.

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
5. `missing:<col>`: the first null required column. A storage null is missing;
   IEEE NaN is not a null and is classified under rule 6.
6. Nonfinite values: scan required numeric columns in order. The first ±inf or
   IEEE NaN in a non-weight column gives `nonfinite:<col>`; a nonfinite weight
   gives `invalid_weight` at that position.
7. `invalid_weight`: a finite weight is ≤ 0.
8. `insufficient_obs` and `singleton_fe`: applied **iteratively until nothing
   more changes**. A row gets the reason for the rule that removed it, in the
   first iteration it was removed. Within an iteration, `insufficient_obs` is
   applied before `singleton_fe`.

A non-numeric value in a required numeric column isn't an exclusion. It's a
spec-preflight error if the column's type contract is known, and a readiness
error otherwise.

For each row, apply the rule classes in the numbered order: scan all required
columns for masks, then storage nulls, then nonfinite numeric values, each
scan using deterministic inferred-column order. IEEE NaN is always
nonfinite, including when a dataframe library might otherwise coerce it to a
missing marker; implementations must preserve this distinction through sample
resolution, using a nullable representation that keeps NaN distinct from null
(for example an Arrow floating dtype). A masked or null weight therefore gets
`masked:<weight>` or `missing:<weight>` under rules 4–5; a nonfinite weight
gets `invalid_weight` during rule 6; and only a finite weight ≤ 0 reaches rule
7. This makes duplicate bad conditions resolve to exactly one stable reason.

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

**Resolved identity.** A resolved sample group is keyed by
`(group_id, variant_id, panel_identity)`. Each resolved group has one
membership, and every member analysis evaluated under that variant uses it.

**Required columns.** The group's set is the union of its members' inferred
sets (§5.1), with each member's spec *as modified by the variant*, followed by
the group's own `require`. The order is deterministic: members in declaration
order, each member's columns in inferred order, keeping the first occurrence of
any duplicate. The exclusion rules and their order (§5.2) come from the group's
sample spec, after any variant override.

**Membership-affecting fields:** `input`, `sample` and `sample.*`, `weights`,
`outcome`, `predictors`, `controls`, `fixed_effects`, `inference.cluster_by`,
and any `substitute` entry that matches a column referenced by a member.

**Variants that target a subset of a group:**

- If a variant changes a membership-affecting field for any member, it must
  list every member of that group in `applies_to`. Otherwise it is a
  spec-preflight error.
- A variant that changes only fields that don't affect membership
  (`inference.method`, `inference.reps`, `inference.seed`,
  `inference.weight_type`, `ci_level`) may target a subset. Such an
  inference-only variant always reuses that member's `@base` required columns
  and membership, even if the replacement inference method makes a base
  `cluster_by` column unnecessary. This preserves the base sample contract;
  the sample file records `sample_source: <group>@base`. A variant that also
  changes any membership-affecting field follows the all-members rule above.

**Single panel.** Every member of a group must resolve to the same panel under
every variant. Spec preflight rejects any variant under which members would
resolve to different panels.

**Fixed-effect exclusions.** Members of a sample group must have identical
fixed-effect exclusion policies after applying the variant: the same resolved
`fixed_effects` dimensions, `drop_singletons` setting, and
`min_obs_per_geography` threshold. Otherwise spec preflight rejects the group.
The shared membership then applies iterative minimum-observation and
singleton removal once using that common policy; estimators consume that
same membership. This prevents a shared group's members from claiming
different samples because their fixed-effect structures drop different rows.

### 5.4 Estimator contract

The estimator receives the resolved frame and must not drop or duplicate any
rows. Each row carries its immutable panel key `(geo_key, time_key)` from
sample resolution. The returned row-key multiset must equal the included
row-key multiset exactly; ordering may change. Any missing, added, or repeated
key fails with `sample_contract_violation`, even if the row count is
unchanged. A requested slope that is not identifiable after absorbing fixed
effects fails with `rank_deficient`, naming the unidentified terms. Columns
are never dropped silently. The intercept and full set of
fixed-effect dummy columns are structurally redundant by construction; this
expected redundancy is reported as absorbed structure and does not itself
fail the analysis. The rank check applies to the estimable slope space after
fixed-effect absorption.

## 6. Analyses and statistical conventions

### 6.1 Common fields

```yaml
- id: <unique>
  method: descriptive | correlation | regression | lagged_association
  input: panels.<name>
  sample: <sample spec> | {group: <name>}
  weights: none | <column>        # regression only in Phase 1
  report: [<keys>]
```

### 6.2 Methods (Phase 1)

**descriptive:** `columns`, `stats: [n, mean, sd, min, p10, p25, median, p75, p90, max, share_gte: {col: x}, share_lte: {col: x}]`, `by: [year | <col>]`. Unweighted only in Phase 1; `weights` is a spec-preflight error.

**correlation:** `columns`, `kind: pearson | spearman`. Listwise over the resolved sample. Unweighted only in Phase 1; `weights` is a spec-preflight error.

**regression:** `estimator: ols`, `outcome`, `predictors`, `controls`,
`fixed_effects` (any categorical columns; `geography` and `year` are aliases
for the panel keys), `inference: {method, cluster_by, reps, seed, weight_type}`,
`ci_level`.

### 6.3 Conventions (the contract)

- **Weights:** analytic weights. Weighted least squares minimizes Σ wᵢeᵢ².
  Coefficients and standard errors don't change when the weights are rescaled.
- **Intercept:** always fitted. Phase 1 has no `intercept: false`. Without
  fixed effects, it is reported as the term `(intercept)` with role
  `intercept`. With any absorbed fixed effect it is absorbed and not reported.
  In both cases it counts toward `design_rank`.
- **Fixed effects:** absorbed exactly. Coefficients must match the
  least-squares dummy-variable (LSDV) estimate within |a − b| ≤ 1e-10 +
  1e-10·|b|. Multi-way absorption may use alternating projections run to
  convergence (tolerance ≤ 1e-12).
- **Fixed-effect redundancy:** an intercept plus a complete set of category
  dummies, and overlapping dummy bases across absorbed dimensions, have
  expected redundant columns. Report absorbed dimensions and the full design
  rank; do not label these structural redundancies unidentified slopes. A
  predictor/control whose residualized column is linearly dependent on other
  requested slopes is unidentified and triggers `rank_deficient`.
- **`design_rank`:** the numerical rank of the full design, meaning the
  regressors plus the intercept plus all fixed-effect dummies. This is the
  parameter count for classical and HC1 inference. `df_resid` = N −
  `design_rank`.
- **`k_dof`:** the parameter count used in the clustered finite-sample
  correction. `k_dof` = `design_rank` − r_nested, where r_nested =
  `design_rank` − (rank of the design after every fixed-effect dimension nested
  within the cluster variable is replaced by a single intercept column). This
  follows the reghdfe convention. Without nested fixed effects, `k_dof` =
  `design_rank`.
- **classical:** σ̂² = SSR/`df_resid`; t distribution with `df_resid` degrees
  of freedom.
- **hc1:** HC0 × N/`df_resid`; t with `df_resid`.
- **clustered (CR1):** the sandwich estimator × G/(G − 1) × (N − 1)/(N −
  `k_dof`); t with G − 1 degrees of freedom.
- **Confidence intervals (Wald):** estimate ± t_{df, 1 − α/2} × se, with
  α = 1 − `ci_level`. p-values are two-sided and use the same distribution.
- **wild_cluster_bootstrap (Phase 2):** restricted (WCR), with Rademacher
  weights by default and Webb six-point weights when G < 12 or when requested.
  For OLS, invert the two-sided test over all components as described in
  §14.5. Record the seed, reps, weight type, and per-term evidence.
- **r2:** weighted, centered, 1 − SSR/TSS around the weighted mean of y, for
  the full model including fixed effects.
- **r2_within:** 1 − SSR/TSS_w, where TSS_w is the weighted sum of squares of y
  after projecting out all absorbed fixed effects. Without fixed effects,
  r2_within = r2.
- A zero denominator in either r2 definition makes that statistic undefined:
  serialize `value: null`, `status: not_evaluated`, and a specific reason
  (`zero_total_sum_squares` or `zero_within_sum_squares`). The analysis may
  still succeed and report its estimates. Constant-column correlations are
  likewise `not_evaluated` with reason `constant_input`; their coefficient
  is null. Any other undefined/nonfinite statistic uses null and an explicit
  reason, never JSON NaN or infinity.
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
- Substitutions are simultaneous mappings from names in the already-overridden
  spec; a destination is never substituted again. Spec preflight rejects a
  collision where two distinct referenced inputs become the same term, or a
  renamed term collides with an untouched term. This avoids silently changing
  the design by collapsing duplicate columns.
- **Substitution resolves everywhere.** Every reference to an analysis term or
  column made *outside* the analysis (diagnostic `terms`, finding
  `criteria_source`, table rows) resolves through the substitution map of the
  variant being evaluated, applied to that analysis. Result rows carry both
  `term`, the name actually estimated, and `base_term`, the name in the base
  spec. Findings and diagnostics match on `base_term`.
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

**`variants: all`** means every variant that applies to *all* the referenced
analyses, plus `@base`. A variant that applies to only some of them makes the
diagnostic `not_applicable` for that variant. For example, `hc1` targets only
`subst_fd`, so `fd_additivity@hc1` is `not_applicable`.

Each diagnostic reports a status (`pass`, `fail`, `not_evaluated`, or
`not_applicable`), the value, the tolerance (§9.6), an explicit reason when
not evaluated, and details: the per-variant residual for
`linear_identity`, and the number of discrepant rows plus up to 20 example keys
for `column_identity`. A `linear_identity` failure doesn't necessarily mean the
samples differ. It can also come from inconsistent outcome totals in the data,
which `column_identity` is there to detect, or from different design matrices,
which `require_same_design` rules out before estimation.

If any input value or computed diagnostic value is nonfinite, the diagnostic
is `not_evaluated`, its value is JSON null, and its reason identifies the
nonfinite input or operation. Undefined results follow the same contract.
`not_applicable` means the diagnostic's declared applicability condition is
false (for example, a variant does not include all referenced analyses); it
does not mean an analysis failed. Per-result dependency failures use
`not_evaluated` with the failed result keys listed.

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

Resolved parameters must be finite JSON numbers unless the consuming field
requires another scalar type. Equivalence margins are nonnegative; in the
shelter example, `0 < delta_theta < 0.5` and `delta_slope > 0`. `ci_level` is
strictly between 0 and 1. `fit_threshold` and `fit_floor` are finite and must
satisfy `fit_floor <= fit_threshold`; they remain researcher-supplied values.
The spec does not assign defaults or silently choose any research threshold.
Every use is type-checked against its field, and a type/domain violation is a
spec-preflight error.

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
  `inconclusive`. More than one match gives `ambiguous_rule`. An undefined
  estimate, interval endpoint, or required statistic makes the finding
  `not_evaluated` with a reason and null criterion value; it is not coerced to
  false and is not reported as `ambiguous_rule`. Each base and variant
  evaluation records its sanitized `criteria` mapping: criterion name to
  `{value, reason}`. A finite numeric value has `reason: null`; an undefined
  value is `null` with a nonempty reason. Raw NaN or infinity is never emitted.
- **Exact exclusivity check (spec preflight error).** With the resolved
  parameters, each band becomes a disjunction of conjunctions of interval
  constraints on the variables (ci_lo, ci_hi, s₁…sₙ):
  - `equivalent_to` → ci_lo ≥ v − m ∧ ci_hi ≤ v + m
  - `ci_above` → ci_lo > v + m
  - `ci_below` → ci_hi < v − m
  - `ci_excludes v` → (ci_hi < v) ∨ (ci_lo > v)
  - `stat_gte` → s ≥ x; `stat_lte` → s ≤ x

  Two bands overlap if any conjunct of one, intersected with any conjunct of
  the other, is satisfiable together with ci_lo ≤ ci_hi. With only per-variable
  bounds plus that one ordering constraint, satisfiability is decided exactly:
  - Each variable's intersected interval (tracking open and closed endpoints)
    must be non-empty.
  - The ci_lo interval's lower end must be ≤ the ci_hi interval's upper end,
    strictly when either endpoint is open.

  Any overlap is a spec-preflight error naming both bands and a witness point.
- `compatible_with` lists each reference value that the CI contains, with the
  label "compatible with". It is descriptive only and never sets a status.
- A finding is `not_evaluated` if any analysis it depends on failed.
- Dependencies are evaluated per result key (`analysis@variant`). A base
  finding depends on base analysis results; a finding's variant evaluation
  depends on that variant's analysis result. Failure of the base analysis does
  not invalidate a variant analysis that ran, and failure of a variant does
  not rewrite the base finding. The robustness summary still follows the
  precedence below: a failed base finding is `not_evaluated`; for an evaluated
  base, an inconclusive base is `uninformative`; otherwise a failed listed
  variant makes robustness `incomplete`.
- **Decisive** means a declared band label. `inconclusive`, `ambiguous_rule`,
  and `not_evaluated` are never decisive.
- **Robustness** is reported separately from support. The first rule that
  matches wins:
  1. `not_evaluated`: the base finding is `not_evaluated`.
  2. `uninformative`: the base result isn't decisive. Variant outcomes are
     still listed but don't affect the status.
  3. `incomplete`: any listed variant failed or wasn't evaluated.
  4. `fragile`: any listed variant has a different result, including a
     non-decisive one.
  5. `robust`: every listed variant has the same decisive band as the base.

  The band and `compatible_with` for every variant are always listed. Spec
  preflight requires every robustness variant to apply to the finding's
  estimand analysis.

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
    results.json           # all of the above, full finite float precision
  diagnostics.json
  findings.json
  withheld.json            # artifacts withheld under §9.4, with reasons and rebuild instructions
  tables/  report/index.html (self-contained)  environment/  logs/
```

### 9.3 Result schemas (contracts in `schema/`)

- **regression_estimates:** analysis, variant, term, base_term, role
  (predictor|control|intercept), estimate, se, df, ci_lo, ci_hi, ci_level,
  ci_method, p, p_status, p_reason, inference_method. Estimates, standard
  errors, degrees of freedom, and CI endpoints must be finite or the analysis
  fails. If p is undefined, serialize it as null with `p_status:
  not_evaluated` and an explicit `p_reason`; otherwise use
  `p_status: evaluated` and `p_reason: null`. This covers, for example, a
  zero estimate with zero standard error without emitting NaN.
- **regression_fit:** analysis, variant, sample_source, n, n_clusters,
  design_rank, k_dof, df_resid, r2, r2_status, r2_reason, r2_within,
  r2_within_status, r2_within_reason, absorbed (list). Undefined fit
  statistics have null values, `not_evaluated` status, and a reason; this does
  not by itself fail estimation.
- **descriptive_stats:** analysis, variant, column, group (canonical JSON
  string), stat, value, status, reason. Undefined values serialize as JSON
  null with `not_evaluated` and a reason; valid values have status `evaluated`
  and a null reason. No JSON artifact may contain NaN or infinity.
- **correlations:** analysis, variant, col_a, col_b, kind, r, n, status,
  reason. A constant input has `r: null`, `status: not_evaluated`, and reason
  `constant_input`.
- **diagnostics.json** and **findings.json:** JSON schemas defined in
  `schema/`, versioned with `bundle_format_version`.
  Each finding base/variant evaluation has `status`, `label`,
  `compatible_with`, `reason`, and `criteria`. `criteria` is a mapping from
  criterion names to `{value, reason}` records; undefined required criteria
  retain a null value and explicit reason.

`manifest.json` fields: `bundle_format_version`, `recipe_id`, `run_id`,
`created_at`, the four status fields of §11.3, per-analysis@variant status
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
- **Sample files** expose row membership, keys and exclusion reasons. They
  inherit row-level terms from the identity columns, required analysis and
  sample columns, and any reused membership. Derived outputs also inherit
  the terms for their geographic and time keys. A format 1.1 bundle that
  classified sample Parquet as source-free must be regenerated from reviewed
  inputs. Preserve the historical bundle and its original digest.
- **Generated files** use a separate metadata identity for recognized
  source-free control files. This explains
  inclusion of the original, resolved and execution recipes, measure and
  annotation records, environment summary, permission record and withholding
  ledger. Inclusion grants no public rights. Check `results verify --json`
  for `permission_review` separately from integrity and replay. Inspect
  these files for embedded observations, literals, private paths and notes
  before release. Keep unresolved content private. See
  `~/Source/HF-Publish/RELEASE-WORKFLOW.md` for publication review.
- Evaluate the intended use against each contributing source. For an
  identified source, silent, unavailable or unclear terms stay `unknown`
  and default to assumed permission. No override flag is needed. Withhold
  uses covered by a prohibition or an unmet requirement. Missing lineage
  remains a separate error. See the publication specification §6.1.
- Everything withheld is listed in `withheld.json`, with its source lineage and
  rebuild instructions.
- The implementer must confirm each source's actual terms. ZORI and
  IPUMS/NHGIS-derived products must not be marked `allowed` until confirmed.

### 9.5 Run ledger and locking

- **New component:** an append-only JSONL **run ledger** at
  `<outputs_root>/ledger/runs.jsonl`, living in the infrastructure layer (for
  example `storage/run_ledger.py`). It is separate from the existing
  manifest-discovery "ledger".
- **Event schemas.** Every event carries `event`, `schema_version`, `ts`
  (UTC, RFC 3339), and its identity field.
  - `run_started`: run_id, recipe_id, recipe sha256, spec_hash,
    component_hashes, lock_status, lock_id (if matched), host, pid,
    process_start_time, environment summary.
  - `run_finished`: run_id, the four status fields (§11.3), bundle path,
    manifest sha256.
  - `run_failed`: run_id, failure scope (§11.3), error class, message, failure
    bundle path (if written).
  - `lock_created`: lock_id, recipe_id, recipe sha256, spec_hash,
    component_hashes, export path (if any).
  - `ledger_repair`: byte offset and length of an isolated torn fragment.
- **Ledger storage failure:** if the initial `run_started` append cannot be
  durably written, do not begin analysis. Return a run-scope failure and make
  a failure bundle if bundle storage is available. If ledger storage fails
  after `run_started`, stop the run at the next safe boundary, mark the run
  failed, and attempt `run_failed` logging once on a best-effort basis; never
  recursively retry a failed append. A successful analysis without a durable
  terminal event is not reported as complete. Logging failure details to the
  failure bundle/log is best effort too.
- **Running state.** While running, a run holds a lease file at
  `<outputs_root>/ledger/running/<run_id>.json` (run_id, host, pid,
  process_start_time, heartbeat_ts), rewritten atomically every 30 s. The run
  removes it after writing its terminal event.
- **Abandonment.** `history` reports a run with no terminal event as
  `running` while its lease is live, and as `abandoned` when either:
  - the lease heartbeat is older than 5 minutes, or
  - the lease's host is the current host and no process with the recorded pid
    and process_start_time exists.

  If the lease file is missing, the run is `abandoned`. Marking a run abandoned
  never writes a terminal event on its behalf.
- **Concurrency and torn writes.**
  - Each append takes an exclusive advisory lock (`flock`) on the ledger file
    and writes one serialized JSON line, newline-terminated, in a single
    `write`, followed by `fsync`.
  - Before appending, if the file doesn't end with a newline, the writer
    appends a newline and a `ledger_repair` event, which isolates the torn
    fragment.
  - Readers skip unparseable lines and report them. A malformed line that
    isn't at the end is reported as `ledger_corrupt` and is never rewritten.
  - The ledger assumes a local filesystem, because `flock` is unreliable on
    network filesystems. Preflight warns if `outputs_root` is on one.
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

**Partial reasons:** `unavailable_inputs`, `environment_differs`. Both can
apply at once, and all that apply are listed. If integrity fails,
reproducibility is `not_run`.

**Exit codes, by precedence (highest first):** 1 = integrity failure; 2 =
reproducibility failure; 3 = partial (any reason); 0 = everything passes. The
JSON output always reports all three statuses in full, whichever code is
returned.

## 10. Working example: shelter capacity

### 10.1 Question

The sheltered PIT count and the HIC are taken on the same night, so across
places the sheltered count largely measures capacity. The open question: when
a place's shelter capacity changes, how does its unsheltered count change? Let θ
be the **within-place association** between year-to-year changes in beds and
changes in the unsheltered count, conditional on the controls and year effects.
θ is reported as an association. This recipe declares no identification
assumptions that would license a causal reading.

- θ ≈ −1: changes in beds are matched by offsetting changes in the unsheltered
  count. This is consistent with absorption of people already unsheltered.
- −1 < θ < 0, distinguishable from both ends: partial offset.
- θ ≈ 0: no offset. Measured total homelessness moves with capacity.

Under explicit identification assumptions, which are out of scope here, these
cases would correspond to full, partial, and no absorption.

Because total = sheltered + unsheltered, OLS on a shared sample and design
gives β_total = β_sheltered + θ exactly. That identity is a declared diagnostic.

### 10.2 Recipe

The historical example uses the frozen Census MSA/CoC
population-overlap site structure, with whole-CoC PIT/HIC sums. Glynn/Fox
geography/subsetting is reserved for analyses directly examining Glynn/Fox.
MSA-native covariates and RTS classifications must use the declared Census
delineation and be joined by MSA ID/year. This does not make the selected CoC
union identical to the MSA; retain the overlap/mismatch caveat and historical
boundary evidence. Fractional CoC outcome allocation is a distinct optional
method. The example assembles whole-CoC outcomes
and joins explicit MSA/year covariate and RTS panels. It reuses the existing
0.99 cohort; only 2024 boundary compatibility is reviewed for this cohort, so
earlier outcome cells remain explicitly unknown. This
decision alone does not choose a new overlap threshold or override existing
explicitly frozen study cohorts.

```yaml
version: 2
id: shelter-capacity-substitution
title: Shelter capacity and the PIT count
authors: [Matt McConnell]
universe: {range: "2010-2024"}

# Historical example only (2026-12-15). We did not pursue the frozen 99%
# MSA/CoC overlap design for publication because of gaps in source coverage.
# The boundary evidence used here covers only 2024, while the metro
# covariates cover 2015–2023. The CoC panel also lacks population, rent
# and unemployment data. We chose augmented MSAs for publication.
# Keep the unresolved inputs for preflight and lock-refusal tests.
targets:
  - id: cbsa
    geometry: {type: metro, source: census_msa_2023}
    outputs: [panel, diagnostics]
    panel_policy:
      laus: {include: true}
      column_aliases: {geo_id: msa_id}
      output_columns: [msa_id, metro_id, year, population, labor_force, employed, unemployed, unemployment_rate, median_gross_rent]
  - id: msa-rts
    geometry: {type: msa, source: census_msa_2023}
    outputs: [panel]
    panel_policy:
      output_columns: [msa_id, year, rts_single_adults, rts_families, rts_pregnant_people, rts_single_adults_population_share, rts_families_population_share, rts_pregnant_people_population_share]
  - id: coc
    geometry: {type: coc, vintage: 2024, source: hud_exchange}
    outputs: [panel]
    panel_policy:
      output_columns:
        - coc_id
        - coc_name
        - year
        - pit_total
        - pit_sheltered
        - pit_unsheltered
        - count_types
        - hic_shelter_year_round_beds
        - rts_single_adults
        - rts_families
        - rts_pregnant_people
        - rts_single_adults_population_share
        - rts_families_population_share
        - rts_pregnant_people_population_share

datasets:
  rts_msa:
    provider: hhplab
    product: right_to_shelter
    version: 1
    native_geometry: {type: metro, source: census_msa_2023}
    years: "2010-2024"
    year_column: year
    geo_column: geo_id
    params: {msa_definition_version: census_msa_2023}
    path: data/curated/right_to_shelter/right_to_shelter__msa__Y2010-2024@Mcensus_msa_2023.parquet
  rts_coc:
    provider: hhplab
    product: right_to_shelter
    version: 1
    native_geometry: {type: coc, vintage: 2024, source: hud_exchange}
    years: "2010-2024"
    year_column: year
    geo_column: geo_id
    params: {coc_boundary_vintage: 2024}
    path: data/curated/right_to_shelter/right_to_shelter__coc__Y2010-2024@B2024.parquet
  pit:
    provider: hud
    product: pit
    version: 1
    native_geometry: {type: coc}
    years: "2010-2024"
    year_column: pit_year
    geo_column: coc_id
    params: {vintage: 2024, align: point_in_time_jan}
    path: data/curated/pit/pit_vintage__P2024.parquet
  hic:
    provider: hud
    product: hic
    version: 1
    native_geometry: {type: coc}
    years: "2010-2024"
    year_column: hic_year
    geo_column: coc_id
    params: {align: point_in_time_jan}
    file_set:
      path_template: "data/curated/hic/hic__H{year}.parquet"
      segments:
        - years: "2010-2024"
          geometry: {type: coc, source: hud_exchange}
          constants: {}
  pep_county:
    provider: census
    product: pep
    version: 1
    native_geometry: {type: county, vintage: 2020, source: tiger}
    year_column: year
    geo_column: county_fips
    params: {series: postcensal}
    file_set:
      path_template: "data/curated/pep/pep_county__v{pep_vintage}.parquet"
      segments:
        - years: "2015-2020"
          geometry: {type: county, vintage: 2020, source: tiger}
          constants: {pep_vintage: 2020}
        - years: "2021-2023"
          geometry: {type: county, vintage: 2020, source: tiger}
          constants: {pep_vintage: 2024}
  laus_metro:
    provider: bls
    product: laus
    version: 1
    native_geometry: {type: metro, source: census_msa_2023}
    year_column: year
    geo_column: metro_id
    file_set:
      path_template: "data/curated/laus/laus_metro__A{year}@Dcensusmsa2023.parquet"
      segments:
        - years: "2015-2023"
          geometry: {type: metro, source: census_msa_2023}
          constants: {}
  acs_tract:
    provider: census
    product: acs5
    version: 1
    native_geometry: {type: tract}
    geo_column: tract_geoid
    file_set:
      path_template: "data/curated/acs/acs5_tracts__A{acs_end}xT{tract}.parquet"
      segments:
        - years: "2015-2020"
          geometry: {type: tract, vintage: 2010}
          constants: {tract: 2010}
          year_offsets: {acs_end: -1}
        - years: "2021-2023"
          geometry: {type: tract, vintage: 2020}
          constants: {tract: 2020}
          year_offsets: {acs_end: -1}

transforms:
  - id: county_to_metro
    type: crosswalk
    from: {type: county, vintage: 2020, source: tiger}
    to: {type: metro, source: census_msa_2023}
    spec:
      weighting:
        scheme: population
        population_source: pep_county
        population_field: population
  - id: tract_to_metro_2020
    type: crosswalk
    from: {type: tract, vintage: 2020}
    to: {type: metro, source: census_msa_2023}
    spec: {weighting: {scheme: area}}
  - id: tract_to_metro_2010
    type: crosswalk
    from: {type: tract, vintage: 2010}
    to: {type: metro, source: census_msa_2023}
    spec: {weighting: {scheme: area}}

pipelines:
  - id: build_coc_panel
    target: coc
    steps:
      - resample:
          dataset: pit
          to_geometry: {type: coc, vintage: 2024, source: hud_exchange}
          method: identity
          measures: [pit_total, pit_sheltered, pit_unsheltered]
      - resample:
          dataset: hic
          to_geometry: {type: coc, vintage: 2024, source: hud_exchange}
          method: identity
          # HUD's combined shelter measure preserves 2010-2013 totals; the
          # parser removes RRH from the 2013 combined ES/TH/RRH/SH field.
          measures:
            - hic_shelter_year_round_beds
      - resample:
          dataset: rts_coc
          to_geometry: {type: coc, vintage: 2024, source: hud_exchange}
          method: identity
          measures: [rts_single_adults, rts_families, rts_pregnant_people, rts_single_adults_population_share, rts_families_population_share, rts_pregnant_people_population_share]
      - join:
          datasets: [pit, hic, rts_coc]
          join_on: [geo_id, year]
  - id: build_msa_rts
    target: msa-rts
    steps:
      - resample:
          dataset: rts_msa
          to_geometry: {type: metro, source: census_msa_2023}
          method: identity
          measures: [rts_single_adults, rts_families, rts_pregnant_people, rts_single_adults_population_share, rts_families_population_share, rts_pregnant_people_population_share]
      - join:
          datasets: [rts_msa]
          join_on: [geo_id, year]
  - id: build_msa_covariates
    target: cbsa
    steps:
      - materialize:
          transforms: [county_to_metro, tract_to_metro_2010, tract_to_metro_2020]
      - resample:
          dataset: pep_county
          to_geometry: {type: metro, source: census_msa_2023}
          method: aggregate
          via: county_to_metro
          measures: [population]
          aggregation: sum
      - resample:
          dataset: acs_tract
          to_geometry: {type: metro, source: census_msa_2023}
          method: aggregate
          via: auto
          measures:
            total_population: {aggregation: sum}
            adult_population: {aggregation: sum}
            population_below_poverty: {aggregation: sum}
            median_household_income: {aggregation: weighted_mean}
            median_gross_rent: {aggregation: weighted_mean}
      - resample:
          dataset: laus_metro
          to_geometry: {type: metro, source: census_msa_2023}
          method: identity
          measures:
            labor_force: {aggregation: sum}
            employed: {aggregation: sum}
            unemployed: {aggregation: sum}
            unemployment_rate: {aggregation: mean}
      - join:
          datasets: [pep_county, acs_tract, laus_metro]
          join_on: [geo_id, year]

filters:
  pep_county:
    type: temporal
    column: reference_date
    method: interpolate_to_month
    month: 1
panels:
  cbsa:
    geo_key: msa_id
    time_key: year
    site_year:
      universe: site_universe
      boundary_evidence:
        path: ../site-inputs/coc-boundary-compatibility-shelter-capacity.json
      outcomes:
        pit: {panel: coc, measures: [pit_total, pit_sheltered, pit_unsheltered]}
        hic: {panel: coc, measures: [hic_shelter_year_round_beds]}
      covariates:
        - panel: msa_rts
          columns: [rts_single_adults, rts_families, rts_pregnant_people, rts_single_adults_population_share, rts_families_population_share, rts_pregnant_people_population_share]
          require_match: true
        - panel: msa_covariates
          columns: [population, labor_force, employed, unemployed, unemployment_rate, median_gross_rent]
          require_match: false
  msa_rts:
    ref: {pipeline: build_msa_rts, output: panel}
    geo_key: msa_id
    time_key: year
  msa_covariates:
    ref: {pipeline: build_msa_covariates, output: panel}
    geo_key: msa_id
    time_key: year
  coc:
    ref: {pipeline: build_coc_panel, output: panel}
    geo_key: coc_id
    time_key: year

site_universe:
  source:
    artifact_id: overlap_samples
    sites_path: ../../../../HHP-Output/msa_coc_overlap_sites_2024/msa_coc_sites__overlap_samples.parquet
    memberships_path: ../../../../HHP-Output/msa_coc_overlap_sites_2024/msa_coc_memberships__overlap_samples.parquet
  threshold: 0.99
  site_key: msa_id

parameters:
  delta_theta: {unresolved: "Researcher-supplied equivalence margin; require 0 < delta_theta < 0.5."}
  delta_slope: {unresolved: "Researcher-supplied positive slope equivalence margin."}
  fit_threshold: {unresolved: "Researcher-supplied minimum within R-squared."}
  fit_floor: {unresolved: "Researcher-supplied contradicted within R-squared floor."}
  # Researcher-approved 2026-10-26: broad year-round protection, weather excluded;
  # any geographic coverage in any legal population excludes the geography-year.
  # Common PEP resident weights: v2020 through 2020, v2024 for 2021-2024.
  # Retain population flags/shares; majority >= 0.5 and weather inclusion are
  # separate sensitivity checks. Shares describe geography, not eligibility.
  coc_unemployment_source: {unresolved: "Establish a supported CoC-native unemployment source or remove CoC unemployment analyses."}

# Source annotations are inherited from both RTS artifacts. Derivation carries
# their exact dependencies into combined and lagged exclusion predicates.

masks:
  - id: covid_unsheltered_2021
    panels: [cbsa, coc]
    columns: [pit_unsheltered, pit_total]
    years: [2021]
    reason: Many CoCs did not conduct a 2021 unsheltered count.

derive:
  - id: beds_shelter
    panels: [cbsa, coc]
    op: sum
    of: [hic_shelter_year_round_beds]
    require_all: true
  - id: right_to_shelter_population_count
    panels: [cbsa, coc]
    op: sum
    of: [rts_single_adults, rts_families, rts_pregnant_people]
    require_all: true
  - id: right_to_shelter
    panels: [cbsa, coc]
    op: indicator
    of: right_to_shelter_population_count
    gte: 1
  - {id: lag_right_to_shelter_population_count_1y, panels: [cbsa, coc], op: lag, of: right_to_shelter_population_count, years: 1}
  - id: right_to_shelter_endpoint_count_1y
    panels: [cbsa, coc]
    op: sum
    of: [right_to_shelter_population_count, lag_right_to_shelter_population_count_1y]
    require_all: true
  - id: right_to_shelter_either_endpoint_1y
    panels: [cbsa, coc]
    op: indicator
    of: right_to_shelter_endpoint_count_1y
    gte: 1
  - {id: lag_right_to_shelter_population_count_2y, panels: [cbsa, coc], op: lag, of: right_to_shelter_population_count, years: 2}
  - id: right_to_shelter_endpoint_count_2y
    panels: [cbsa, coc]
    op: sum
    of: [right_to_shelter_population_count, lag_right_to_shelter_population_count_2y]
    require_all: true
  - id: right_to_shelter_either_endpoint_2y
    panels: [cbsa, coc]
    op: indicator
    of: right_to_shelter_endpoint_count_2y
    gte: 1
  - {id: utilization, panels: [cbsa, coc], op: ratio, num: pit_sheltered, den: beds_shelter, zero_den: "null"}
  - {id: d_beds, panels: [cbsa, coc], op: diff, of: beds_shelter, years: 1}
  - {id: d_sheltered, panels: [cbsa, coc], op: diff, of: pit_sheltered, years: 1}
  - {id: d_unsheltered, panels: [cbsa, coc], op: diff, of: pit_unsheltered, years: 1}
  - {id: d_total, panels: [cbsa, coc], op: diff, of: pit_total, years: 1}
  - {id: d_population, panels: [cbsa, coc], op: diff, of: population, years: 1}
  - {id: d_unemployment, panels: [cbsa, coc], op: diff, of: unemployment_rate, years: 1}
  - {id: lag_d_beds, panels: [cbsa, coc], op: lag, of: d_beds, years: 1}
  - {id: d2_beds, panels: [cbsa, coc], op: diff, of: beds_shelter, years: 2}
  - {id: d2_sheltered, panels: [cbsa, coc], op: diff, of: pit_sheltered, years: 2}
  - {id: d2_unsheltered, panels: [cbsa, coc], op: diff, of: pit_unsheltered, years: 2}
  - {id: d2_total, panels: [cbsa, coc], op: diff, of: pit_total, years: 2}
  - {id: d2_population, panels: [cbsa, coc], op: diff, of: population, years: 2}
  - {id: d2_unemployment, panels: [cbsa, coc], op: diff, of: unemployment_rate, years: 2}

sample_groups:
  fd_main:
    sample:
      years: {from: 2011, to: 2024}

analyses:
  - id: levels_fit
    method: regression
    input: panels.cbsa
    sample: {years: {from: 2010, to: 2024}}
    outcome: pit_sheltered
    predictors: [beds_shelter]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
  - id: utilization_dist
    method: descriptive
    input: panels.cbsa
    sample: {years: {from: 2010, to: 2024}}
    columns: [utilization]
    stats: [n, median, p10, p25, p75, p90, {share_gte: {utilization: 0.9}}]
    by: [year]
  - id: subst_fe
    method: regression
    input: panels.cbsa
    sample: {years: {from: 2010, to: 2024}, min_obs_per_geography: 2}
    outcome: pit_unsheltered
    predictors: [beds_shelter]
    controls: [population, unemployment_rate, median_gross_rent]
    fixed_effects: [geography, year]
    inference: {method: clustered, cluster_by: geography}
  - id: subst_fd
    method: regression
    input: panels.cbsa
    sample: {group: fd_main}
    outcome: d_unsheltered
    predictors: [d_beds]
    controls: [d_population, d_unemployment]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
  - id: sheltered_fd
    method: regression
    input: panels.cbsa
    sample: {group: fd_main}
    outcome: d_sheltered
    predictors: [d_beds]
    controls: [d_population, d_unemployment]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}
  - id: total_fd
    method: regression
    input: panels.cbsa
    sample: {group: fd_main}
    outcome: d_total
    predictors: [d_beds]
    controls: [d_population, d_unemployment]
    fixed_effects: [year]
    inference: {method: clustered, cluster_by: geography}

variants:
  - id: odd_years_fe
    applies_to: [subst_fe]
    override: {sample.years: {from: 2011, to: 2023, step: 2}}
  - id: odd_years_fd
    applies_to: [subst_fd, sheltered_fd, total_fd]
    override: {sample.years: {from: 2013, to: 2023, step: 2}}
    substitute:
      d_beds: d2_beds
      d_sheltered: d2_sheltered
      d_unsheltered: d2_unsheltered
      d_total: d2_total
      d_population: d2_population
      d_unemployment: d2_unemployment
  - id: no_right_to_shelter
    applies_to: [levels_fit, subst_fe]
    override:
      sample.geographies: {exclude: {column: right_to_shelter, equals: 1}}
      sample.require: [right_to_shelter]
  - id: no_right_to_shelter_fd
    applies_to: [subst_fd, sheltered_fd, total_fd]
    override:
      sample.geographies:
        exclude: {column: right_to_shelter_either_endpoint_1y, equals: 1}
      sample.require: [right_to_shelter_either_endpoint_1y]
  - id: no_right_to_shelter_odd_years_fd
    applies_to: [subst_fd, sheltered_fd, total_fd]
    override:
      sample.years: {from: 2013, to: 2023, step: 2}
      sample.geographies:
        exclude: {column: right_to_shelter_either_endpoint_2y, equals: 1}
      sample.require: [right_to_shelter_either_endpoint_2y]
    substitute:
      d_beds: d2_beds
      d_sheltered: d2_sheltered
      d_unsheltered: d2_unsheltered
      d_total: d2_total
      d_population: d2_population
      d_unemployment: d2_unemployment
  - id: coc_geography
    applies_to: [levels_fit, subst_fe, subst_fd, sheltered_fd, total_fd]
    override: {input: panels.coc}
  - id: pop_weighted
    applies_to: [subst_fe, subst_fd, sheltered_fd, total_fd]
    override: {weights: population}
  - id: lagged_beds
    applies_to: [subst_fd, sheltered_fd, total_fd]
    substitute: {d_beds: lag_d_beds}
  - id: hc1
    applies_to: [subst_fd]
    override: {inference: {method: hc1}}

diagnostics:
  - id: fd_additivity
    op: linear_identity
    terms:
      - {analysis: sheltered_fd, term: d_beds, sign: 1}
      - {analysis: subst_fd, term: d_beds, sign: 1}
      - {analysis: total_fd, term: d_beds, sign: -1}
    variants: all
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

findings: []
results:
  bundle_dir: results/{id}/{run_id}
  include_panels: [cbsa, coc]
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
  the diagnostic term and the `substitution` finding's estimand (`d_beds` →
  `lag_d_beds` / `d2_beds`). Both match on `base_term` (§7).
- `hc1` targets only `subst_fd` and changes only `inference.method`, so
  `subst_fd@hc1` reuses `fd_main@base` membership, and `fd_additivity@hc1` is
  `not_applicable`.
- `odd_years_fd`, `no_right_to_shelter`, `coc_geography`, `pop_weighted`, and
  `lagged_beds` change membership-affecting fields, so each lists all three
  `fd_main` members, and each resolves its own `(fd_main, variant, panel)`
  group.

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

1. The definition and source of the `right_to_shelter` inputs. The curated
   reference consists of a versioned reviewed baseline plus a small table of
   dated jurisdiction exceptions, separately for single adults, families,
   and pregnant people. The baseline defines the geographic and temporal scope
   within which absence of an applicable exception means `none`; unreviewed
   scope and explicit unresolved gaps remain errors. Matt accepted a provisional
   `none` baseline for unlisted jurisdictions on 2026-10-26, subject to later
   feedback. Label this as a researcher assumption, version its coverage, and
   propagate the provisional-baseline caveat to results; it is not an exhaustive
   legal review and does not resolve gaps inside listed jurisdictions. Exceptions record
   year-round strength, a separate weather-only flag, citations, subgroup
   qualifications, and effective/ended dates. Unchanged policies and negative
   baseline statuses do not require manually repeated annual rows. The panel's 0/1
   `rts_*` flags are derived under a selectable strict or broad coding rule.
   Strict coding counts enforceable year-round status only. Broad coding counts
   enforceable or conditional status, with weather-only protections included
   only when explicitly selected. Generated annual rows record the status in
   force on January 31, an explicit convention approximating the late-January
   PIT reference date; a mid-year change first affects the next year's row.
   Policy intervals include both endpoints. The maintained inputs are
   `data/curated/right_to_shelter/right_to_shelter__baseline.json` and
   `data/curated/right_to_shelter/right_to_shelter__exceptions.csv`.
   Prebuilt tables can be declared as `provider: hhplab`,
   `product: right_to_shelter`, `version: 1`, with `path` or `file_set`,
   explicit annual coverage, `year_column: year`, `geo_column: geo_id`, and
   the matching Census MSA definition or CoC boundary vintage. Identity
   resampling followed by a geography/year join retains their data-origin
   annotations. This adapter does not choose the population/classification
   rule, build missing source data, or make an MSA identical to its overlap
   site's selected CoC union.
   Each citation records its source type and redistribution status; secondary
   citations require an explicit redistribution status.
   Generate complete outputs for an explicitly requested year range and
   geography vintage. Explicit geography selections use a deterministic
   `__S<selection-hash>` filename suffix so a subset cannot masquerade as a
   complete-universe artifact. Existing output files are preserved. Homogeneous
   geography-years have exact 0/1 flags and
   geographic covered shares without population weights; mixed-status shares
   require documented weights with complete county-year support. Such shares
   describe residence in jurisdictions with the coded protection, not the
   proportion of residents meeting household, income, residency or migration
   eligibility rules. Preserve applicable geographic-approximation and subgroup
   qualification annotations through results packages. A weather-triggered
   policy's existence is separate from its activation on the actual PIT night.
   CoC/county overlay uses equal-area EPSG:5070 coordinates and discards
   microscopic intersections below `1e-8` of a county's area; this numerical
   sliver tolerance is recorded in output provenance. Retained county fragments
   use area allocation, which approximates their resident population.
   Legal status is also separate from observed HIC capacity. The example's
   RTS references and native MSA/year and CoC/year joins now cover 2010–2024.
   The approved main rule includes conditional year-round protection, excludes
   weather-only policies, and flags any geographic coverage in any population.
   Common county-resident weights use PEP v2020 through 2020 and v2024 afterward.
   National completeness uses the approved provisional inventory, including
   uncovered populations within listed jurisdictions, with its caveat preserved.
   Generated sources carry `right-to-shelter-provisional-source-baseline#r2`
   with exact population-specific applicability. The recipe inherits that
   data-origin annotation through the combined and lagged predicates, without
   redeclaring a note on a column that does not exist until derivation.
   For annual differences, exclude a row if either t or t-1 qualifies; for
   biennial differences use t and t-2. Exact-year lags, complete sums and
   indicators construct those predicates, and sample.require excludes missing
   endpoint status. Variants are separate because they do not compose.
2. `delta_theta`, `delta_slope`, `fit_threshold`, and `fit_floor`.
3. The frozen Census MSA/CoC overlap-site cohort, threshold, historical
   boundary compatibility and year range. MSA overlap is the default metro
   design; Glynn/Fox is reserved for direct Glynn/Fox analysis.
4. The bed definition: ES + TH + SH year-round beds, excluding seasonal and
   overflow beds, is assumed.

Before a real-data lock, verify that every requested source and measure is
available at each panel's declared geography and year range. Availability at
CBSA level does not establish availability at CoC level. The `coc_geography`
variant is a planned robustness analysis; do not claim that a real-data run
can execute it until all its required inputs are supported at CoC-year level.
Record unavailable inputs as research/source gaps and keep real-data
acceptance distinct from the synthetic contract fixtures.

## 11. Preflight and readiness

### 11.1 Spec preflight (static; no panel data needed)

Checks references (panels, columns after derivation, analyses, variants,
groups, terms, parameters), the derive graph (acyclic), op compatibility with
measure semantics, the variant override allow-list, `substitute` targets, group
consistency (§5.3), `require_same_design` for `linear_identity`, band
well-formedness and exact exclusivity (§8.4), that each robustness variant
applies to its finding's estimand, capability availability (for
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

`results run` runs readiness automatically, applying the failure scopes in
§11.3. `hhplab results check --recipe <path> [--readiness]` runs either stage
on its own.

### 11.3 Failure scopes and status

**Failure scopes:**

| Scope | Causes | Effect |
| --- | --- | --- |
| run | Spec-preflight error; unresolved values; failure to append `run_started`; bundle I/O failure; ledger I/O failure after start | A start-append failure prevents analysis. A later bundle/ledger I/O failure stops work at a safe boundary and marks the run failed. Attempt one `run_failed` append when ledger access remains possible. A **failure bundle** is written if possible: manifest, `recipe/`, preflight report, logs. |
| panel | Panel build failure; duplicate keys; panel-level contract violation | Every analysis@variant on that panel fails with `panel_unavailable:<reason>`. Analyses on other panels continue. |
| analysis | Readiness error (no within-FE variation, rank deficiency, non-numeric value in a numeric role, empty sample); estimation error; sample-contract violation | That analysis@variant fails. Diagnostics and finding evaluations depending on that exact result key become `not_evaluated`; independent base/variant results continue. |

**Status fields.** Every manifest, ledger terminal event, and report header
records four statuses independently:

| Field | Values | Rule |
| --- | --- | --- |
| `execution_status` | `complete` \| `partial` \| `failed` | `failed` on a run-scope failure; `partial` if any analysis@variant failed or was skipped; otherwise `complete`. |
| `diagnostics_status` | `pass` \| `fail` \| `incomplete` \| `not_applicable` \| `none` | See aggregate precedence below; `not_applicable` rows do not count as failures. |
| `findings_status` | `all_evaluated` \| `some_not_evaluated` \| `ambiguous` | `ambiguous` if any finding (base or variant) is `ambiguous_rule`; it takes precedence over `some_not_evaluated`. |
| `distribution_status` | `full` \| `withheld` \| `private` | `withheld` if `withheld.json` is non-empty; `private` under `--private`. |

`execution_status: complete` says nothing about whether diagnostics passed.
The report header shows all four fields before any finding, and a diagnostics
failure appears there as prominently as an execution failure.

For `diagnostics_status`, `fail` takes precedence over `incomplete`, which
takes precedence over `pass`. A declared diagnostic set whose evaluated rows
are all `not_applicable` has status `not_applicable`; a set with at least one
applicable row and no failures/incomplete rows has status `pass`. `none` means
there are no diagnostic declarations. `not_applicable` rows do not make a
mixed set incomplete.

### Comparing regression estimates with a forest plot

Add a top-level `figures` list to a version 2 recipe. This example uses the
three first-difference models from `recipes/examples/shelter-capacity-results.yaml`.
Choose limits that contain every interval and use comparable units across rows.

```yaml
figures:
  - id: beds-by-outcome
    kind: forest_plot
    title: Association with shelter capacity
    units: Change in people per additional bed
    ticks: [-2, -1, 0, 1, 2]
    references: [-1, 1]
    directions: [Decrease, Increase]
    rows:
      - {analysis: subst_fd, term: d_beds, label: Unsheltered}
      - {analysis: sheltered_fd, term: d_beds, label: Sheltered}
      - {analysis: total_fd, term: d_beds, label: Total}
```

Rows appear in declaration order. Each row selects one fitted coefficient
by analysis, variant (default `base`) and term. For example, add
`variant: odd_years_fd` to select that sensitivity run. When a variant
substitutes a column, use the original term name. Give each row a distinct
short label. The run supplies all estimates, bounds, confidence levels and
methods. Rows must share the confidence level and interval and inference
methods. A missing, disconnected or out-of-range interval cannot be drawn.

The linear axis requires increasing integer ticks including zero between the
endpoints. Optional `references` emphasize other ticks. Optional `directions`
label the left and right ends. Review the displayed precision (two decimals)
and label lengths before using the plot.

The offline report links to `figures/beds-by-outcome.svg`. Its companion
`figures/beds-by-outcome.json` records the selectors and full-precision
estimates. Bundle verification regenerates both files from the regression
results. Distribution policy can withhold the pair. This recipe field
creates Results bundle assets and does not authorize public release.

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

### 14.1 Phase 3 contracts

The examples below are fragments of a v2 recipe. Preserve existing v2 keys
and replay when no extension is used. Lock the effective model, ordered
sample dependencies, expansion choices and inference settings. Reject
unresolved values at lock time and unsupported combinations before fitting.

**Instrumental variables.** A regression can declare the following fields.

```yaml
id: rent_iv
method: regression
input: panels.metro
sample: {}
estimator: 2sls
outcome: homelessness_rate
predictors: [rent]
endogenous: [rent]
instruments: [supply_shock, zoning_shock]
controls: [income]
fixed_effects: [year]
inference: {method: clustered, cluster_by: geo_id}
```

Require exactly one endogenous predictor and at least one distinct excluded
instrument. Reject missing, overlapping or duplicate roles, IV fields on OLS,
multiple endogenous regressors and analytic weights on IV until supported.
Resolve a common complete sample including instrument, fixed effect and
cluster inputs. Check rank after absorption. Use the same controls, effects,
keys and residual degrees of freedom across stages. Record covariance choice,
cluster count, first-stage coefficients, joint excluded-instrument statistic,
degrees of freedom, weakness diagnostics and an Anderson–Rubin confidence
set. Preserve disconnected sets, empty sets and grid-edge censoring. A finite
grid alone cannot prove unboundedness. Record grid, level and method. For
wild-cluster inference record seed, repetitions and weights. Fail explicitly
when a requested procedure is unavailable. Never silently substitute OLS.

Keep exploration free of mandatory prose. Link stable evidence rows and
sample identities from HF-Analysis Backing Notes. Explain relevance,
exclusion, independence, contradictory evidence and limitations there when
material to a published claim. Reuse unchanged investigation revisions.
Follow `~/Source/HF-Publish/RELEASE-WORKFLOW.md` for publication review.

**Composition and grids.** Named variants can stack earlier atomic variants.
Grid axes list explicit variant IDs, including endpoints. There is no implicit
floating-point range. For example, given atomic choices `early`, `late`,
`robust` and `cluster` for `fit`, the following adds one stack and four cells.

```yaml
variants:
  - {id: check, applies_to: [fit], stack: [early, robust]}
grids:
  - id: sensitivity
    applies_to: [fit]
    axes: [[early, late], [robust, cluster]]
```

Compose in declaration order. Reject missing or inapplicable choices,
repetition, ambiguous substitutions, mixed inline edits and stacks, and
conflicting writes including ancestor paths. Use the usual override then
substitute semantics. Expand the Cartesian product with rightmost axis
fastest. Use `sensitivity__early__robust` for the first cell ID. Reject
empty axes, duplicate choices and ID collisions. Cap total generated grid
cells at 256 per recipe before materializing products. Omit unwanted choices
from the axes or enumerate individual stacks for irregular designs. Make
coordinates and counts visible in plan JSON. Reuse identical membership
for inference-only changes and recompute when selection inputs change.

**Analysis dependencies.** Start with typed sample intersections. For example,
`sample_from: [fit@base, fit@check]` on another analysis restricts its own
eligible rows to those included by both successful upstream results. Use
exact keys on the same panel and geography/time identity. Reject unknown
or implicit variants, cross-panel references, cycles (show the path) and
ambiguous combinations with sample groups. Support forward references,
chains and diamonds. Execute each key once in stable topological order,
preserving declaration order for ties. Upstream failures block descendants
only. Record exclusion reasons, hash upstream identities transitively and
propagate all contributing source restrictions to samples and results.
Withheld dependencies produce partial replay. Arbitrary expressions on
estimates and post-estimation causal claims are outside this contract.

### 14.2 Migration inventory

The reference implementation for each pilot is the matching module in
`hhplab/results/workflows/` and its `tests/test_analyze_*.py` fixture at
`e88654c`. Compare on identical, synthetic prepared inputs first. Match keys,
counts, exclusions and clusters exactly. Compare coefficients and standard
errors at absolute tolerance 1e-10 and relative tolerance 1e-8, identifying
any different covariance or degrees-of-freedom conventions. The synthetic
checks establish implementation parity only. No study output is designated
approved by this inventory. For study adoption link a study-owner reviewed
reference with input and output digests. Keep restricted inputs private.

| Module or family | Disposition and checks |
|---|---|
| `analyze_overdose_psh_state_year_robustness` | Pilot on prepared lag rows. Preserve coverage ≥ 0.8, year and state-year effects, timing and MSA clustering. |
| `analyze_sanctuary_longdiff_robustness` | Pilot on 2015–2025 differences. Compare HC1, state clustering and California exclusion. Keep source joins in Python. |
| `analyze_noncompositional_rent_population_robustness` | Pilot on prepared differences. Preserve supply exposure checks, state-year and region-year effects and MSA clustering. See `devdocs/noncompositional_rent_population_findings.md`. |
| `analyze_composition_rent_population_robustness` | Retain pending interaction, multiple panel and specification-family parity. |
| `analyze_core_rent_shock_state_year_fe` | Retain bespoke asymmetry cohorts and coverage checks against its documented benchmarks. |
| `analyze_rent_growth_r2_decomposition` | Retain common-sample merge and blockwise R² attribution. |
| `overdose_hic_category_correlations`, `vera_hic_pit_correlations` | Partial fit for Pearson statistics. Retain pairwise coverage and year-specific reports until their sample rules are matched. |
| `build_*`, including `build_supply_iv_panel` | Retain panel acquisition, preparation, aggregation and any embedded study-specific checks. |
| `audit_panels`, `generate_top50_msa_coc_pit_contract_rent_2010_2020`, `_paths`, package initializer | Retain audit, export and support code. |

Rent and population changes may share local shocks. Supply and shelter
responses may also depend on demand. No second independently justified
excluded instrument was established in this inventory. Track a concrete
multi-endogenous design when there is evidence for identification and a
plausible bias reduction relative to its precision cost. Preserve the
original Python files and document unmatched portions of every pilot.

### 14.3 Reproducing Phase 3 results

Use `hhplab results check --recipe FILE --json` to inspect the expanded
plan and `hhplab results lock --recipe FILE --json` to record it.
After a run, `hhplab results verify BUNDLE --json` checks the inventory and
replays the permitted inputs offline. A partial result identifies evidence
that could not be reproduced. Verification confers no publication approval.

For a Backing Note, link the bundle manifest digest and exact result key.
For example, `rent_iv@base` identifies the effective specification and
upstream keys in `recipe/resolved.json`, its included and excluded rows in
`samples/rent_iv@base.parquet`, and the entry of the same name in
`results/iv.json` (evidence schema 1.0). Use `recipe/execution.json` for
input and sample records and `results/results.json` for the corresponding
analysis, variant and term. Respect `withheld.json` when linking evidence.
The researcher can reuse that record across claims sharing a model.

The excluded-instrument Wald F uses the first-stage design and the specified
covariance. Inspect its degrees of freedom and the Anderson–Rubin set before
relying on a structural Wald interval. The default inversion tests −10
through 10 in steps of 0.05, in coefficient units. An empty set means no
tested value passed. A singular test makes the set unavailable. Check the
edge flag before interpreting ranges. Wild-cluster inversion uses common
seeded draws across nulls, with Webb weights below 12 clusters and Rademacher
otherwise unless explicitly specified. Its endogenous p-value tests zero.
The full set is stored in the IV record, so scalar interval fields are null
and findings requiring them remain unevaluated. Other slope rows use
clustered Wald inference.

### 14.4 Pilot dispositions

All three workflows remain in Python. The tests below define reproducible
synthetic inputs and run both the original helper and the resolved recipe.
Run each with `uv run pytest -q tests/test_analyze_NAME.py`, replacing
`NAME` with the first column. Follow-up `coclab-0c9tt` tracks decisions
needed for study adoption.

| NAME | Prepared input and result key | Comparison |
|---|---|---|
| `overdose_psh_state_year_robustness` | `_prepared_rows()`, each `SPECS` model at `@base` | Four one-year lag checks match membership and slopes. Coverage, consecutive-year eligibility and state-year labels remain upstream. Retain singletons. Results applies the CR1 correction and uses cluster count minus one for t tests. The helper uses uncorrected covariance and residual degrees of freedom. |
| `sanctuary_longdiff_robustness` | `_prepared_rows()`, `{outcome}_{specification}@base` or `@exclude_california` | All nine checks match membership, slopes and standard errors. The helper uses normal tails. Results uses residual or cluster t degrees of freedom. Keep the 2015–2025 panel joins and differences upstream. |
| `noncompositional_rent_population_robustness` | `_prepared_fd_rows()`, each model at `@base` | All four supply and short-term rental checks match membership, slopes and CR1 standard errors. Normal and cluster t tails differ. Keep the panel builder, exposure-window checks and state-year or region-year labels upstream. |

### 14.5 HF-Analysis research checks

Each analysis can request ordered `checks` on its resolved rows. Run the
ordinary analysis first. A check may define an explicit subset for a refit
without changing the parent membership. Keep the recipe, source decisions,
input hashes and preparation code together. A prepared column must have
the same provenance and permissions as its inputs. Result verification starts
with the supplied panel and cannot establish that an upstream judgment was
correct.

For unweighted OLS, `inference.method` accepts `cr2` (identity working
covariance, coefficient-specific Satterthwaite degrees of freedom) and
`cv3` (cluster deletion centered on the full fit, (G−1)/G correction and
G−1 degrees of freedom). Both require `cluster_by`. Include the absorbed
effects in leverage. A deletion that destroys slope identification cannot
provide the requested inference.

For wild-cluster OLS, a restricted residual and each bootstrap cluster
score are affine in the proposed null. Solve the resulting polynomial
inequalities and count exceedances across intervals and at ties. Keep
every component whose plus-one p-value exceeds 1 − `ci_level`. Read
`results/bootstrap.json` by result key, then `grid`, then effective term.
Each component is a pair of endpoints. A null endpoint denotes an
unbounded side. Only a single bounded component can supply scalar endpoints.
Never use a hull spanning rejected values. An unresolved or degenerate
test must remain unavailable. For reproducible subsets, `cluster_roster`
is an ordered list of unique lowercase SHA-256 digests of UTF-8 string
cluster IDs, including all active IDs. Fix the multiplier distribution
explicitly across samples. The default uses active clusters in first-seen
order. Digests of predictable IDs are linkable and still require review.

For additional model columns use `{op: product, of: [x, z], id: xz}`,
repeat a factor for powers, or use `difference` on two like-unit measures
for a paired outcome. Both require complete inputs. For example, the
following checks on a clustered regression with predictors `gain` and
`loss` test symmetry when loss is expressed as a positive magnitude.

```yaml
checks:
  - kind: contrast
    coefficients: {gain: 1, loss: 1}
  - kind: sensitivity
    ranking: partial_leverage
    term: gain
    counts: [1, 5]
  - kind: experiment
    term: gain
    law: sign
    seed: 20261215
    draws: 10000
    alternatives: [0, -5]
```

* `contrast` reparameterizes the fitted design to estimate the declared
  linear combination using its full covariance. Use a paired difference
  outcome for coefficients from the same design on two responses.
* `sensitivity` fixes the full-sample ranking before deletion. Select
  `absolute_exposure`, `partial_leverage` or `geography_leverage` (summed
  partial leverage for each geography) with increasing removal counts,
  or `leave_geography_out` without counts. Failed refits retain a status.
* `experiment` applies `sign` or `normal` cluster multipliers to the
  control-only residuals. An optional `cluster_roster` controls the draw
  order. `measurement_error_sd` adds independent normal error to each
  simulated outcome row. Report CR1 coverage and rejection probabilities
  separately from detection in the injected direction. These are conditional
  simulations. They do not validate coverage for WCR, CR2 or CV3.
* `threshold_scan` adds a continuous hinge above each declared `thresholds`
  value of `term` and fits a clustered slope change. Require
  `min_geographies` on both sides and adjust the exploratory p-values by
  Bonferroni over the full list, including unsupported candidates.
* On ungrouped descriptive panels, `coding_bounds` uses ordered binary
  `lower` and `upper` columns with optional positive weights. The bounds
  describe coding uncertainty only. `sustained` takes prepared rows keyed
  by geography and start year. Declare `baseline`, `first_gain`,
  `retained_gain` (total net gain from start), `outcome_change`, `share`
  and `stable_limit`. With `starting_inventory` the stable limit is a share
  of the preceding inventory in each period. Otherwise it is an absolute
  limit. Use `strict: false` for an inclusive gain cutoff or `retain_all: true`
  to require full retention. Match with replacement within year and a
  factor of two in 1 + baseline, minimizing absolute log distance and
  breaking ties by geography ID. Report unmatched counts and reuse.

Inspect `results/research.json` using the analysis and variant key and
the zero-based check position. Replay compares the complete evidence.
Row-level terms govern this file because omissions and small comparisons
can identify contributions. A diagnostic is not an approved public claim.

### 14.6 HF-Analysis coverage review, 2026-12-25

The reference is HF-Analysis revision `5980b30`. Three private runs
started from the prepared panels, passed bundle integrity and replay,
and retained the recipe, samples and aggregate results. Local evidence
lives under `~/HHP-Output/recipe-expansion-Ie31tVlg/`. The file
`reference.sha256` identifies the source artifacts relative to
`~/HHP-Output`. From HHP-Lab use `bash "$O/replay-pilots.sh"` with
`O` set to the evidence directory. Pass the newly printed directory to
`bash "$O/compare-pilots.sh" NEW_DIRECTORY`. The Study A, E and G checks
in that directory call the resolved analysis dispatcher directly. They
require the adjacent HF-Analysis checkout. The evidence remains private.

| Study or question | Evidence checked and remaining scope |
|---|---|
| Annual shelter beds, lag and two-year comparisons | Replayed the original 902 and matched 894 same-year rows. Earlier annual, sheltered, lagged and biennial bundles remain the reference for the other designs. No new verification of raw workbook reconstruction. |
| Interval study | Matched the row keys, slope and CR1, CR2, CV3 and WCR sets for both samples. The matched WCR set is approximately [−16.70, 4.16] ∪ [6.72, 19.64]. Retain the nested WCR coverage and secondary seed checks. |
| Exclusions and simulations | Matched one and five deletions by size, partial leverage and cumulative geography leverage on both samples. Matched original-sample false alarm rates and detection at −5 under both multiplier laws with 10,000 draws each. Retain the calibrated joint envelopes. |
| A, individual histories | Matched the three weighted ambiguity ranges and unresolved counts for 708 records in memory. Keep interview decoding, eligibility and transition analysis in the study. |
| B and K, composition and household pathways | Preserve source-cell reconciliation, the definition break, household-specific support and simulation checks. |
| C, California pathways | Preserve county coverage, denominator and school-year alignment, and bootstrap comparisons of paired correlations. |
| D and I, determinants and rent | Products and paired differences are supported. Verify the exact rent, permit and eviction samples, multiplicity correction and omission checks before migration. |
| E, losses and PSH | Matched all six full-scope slope sums and CR1 intervals using separate direction controls and direction-year effects on 876 same-year and 659 lagged rows. Keep the PSH and program-specific screens. |
| F, timing and persistence | Preserve sequence construction, feedback simulation and calibrated power. |
| G, scaling | Matched sample sizes, metro counts, slopes and CR1 limits for all 39 prepared designs. Retain the power and deletion reviews and the original population alignment. |
| H, supply | Hinge screening uses Bonferroni correction. The study uses a different search-adjusted bootstrap and held-out prediction design. Preserve its curve and support checks. |
| J, dispersion and undercount | Independent additive error scenarios cover a narrower question than paired variance ratios, count-error dependence and undercount reconciliation. |
| Directional changes | Keep denominator stress, direction-specific interactions and all timing rosters. |
| Sustained expansions | Matched 66 retained and 119 stable windows among 681, 48 pairs, 18 unmatched and a mean unadjusted difference of 19.5625. Keep the adjusted matched model and annual inventory review. |
| Counting cadence | Preserve reporting roster continuity, count-type classification and alternating-cycle evidence. |
| Total homelessness | The matched outdoor sample was verified here. Retain the total-outcome coverage checks, holdouts and reverse timing. |
| Causality and ESG funding | Feasibility reviews remain separate from estimation. No verified assignment mechanism or approved funding design was supplied. |

These are scoped equivalence checks. No existing Python study was retired,
and no source permissions or publication decisions changed.

### 14.7 Scope review, 2026-12-27

The [historical replay](historical-comparison.md#complete-replay) covers the
32 HHP-Lab workflow names separately from the HF-Analysis designs above.
It adds real-data evidence for the prepared-panel, correlation and IV paths.
It does not establish equivalence for every related HF-Analysis design.
Keep three follow-ups deferred until the corresponding study needs them.

| Bead | Revisit when |
|---|---|
| `coclab-sdn9q.8` | An interval or timing study needs nested WCR coverage, secondary seeds or calibrated simulations. |
| `coclab-sdn9q.9` | C, H or J needs paired comparisons, dependent count errors or search-adjusted supply curves and prediction checks. |
| `coclab-sdn9q.10` | A study changes its production path. Compare its exact prepared keys, source decisions, inference, sensitivity checks and claims with its own Backing Notes. |

### 14.8 Remaining reference commands

The December 27 caller review found no executable HHP-Lab or HF-Analysis
automation requiring `reference correlate` or `reference iv-ar`. Keep the
ledger and specialized reference paths. Use Results for the supported designs.

- **Pearson correlations.** The reference command requires
  `--partial-controls` and computes raw and adjusted coefficients together.
  It coerces values to numbers and drops missing rows separately for each
  pair and its controls. It writes a standalone table and analysis manifest.
  For matching recipe samples, declare one analysis per pair and require
  the two columns and all controls. For the raw coefficient use a second
  analysis with the same eligibility rules. Results preserves the resolved
  sample and records undefined or rank-deficient cases. See the Vera and
  overdose checks in `tests/test_historical_partial.py`. Keep the reference
  command for historical comparisons where its coercion, paired outputs
  or standalone manifest matter.
- **Anderson–Rubin confidence sets.** Results tests the locked 2SLS rows
  from −10 to 10 by 0.05 and records the grid tests and intervals in
  `results/iv.json`. The reference CLI requires a nonstandard grid. It
  selects complete numeric model rows and requires cluster labels when
  clustering. Entity and year effects and geography clustering default on.
  Match these flags and `--alpha` explicitly before comparing estimates.
  Its JSON evidence includes the requested grid. The
  [custom grid example](../devdocs/small_sample_inference.md) and the
  separate 0.25-step supply sensitivity in `tests/test_historical_supply_iv.py`
  still need custom bounds or spacing. The private bundle verifies the
  standard grid. The sensitivity uses the resolved-sample Python helper.

## 15. Non-goals

- A general expression or scripting language.
- Estimators implemented outside `hhplab.analysis`.
- Bundles that rebuild panels from raw sources.
- Serving bundles on the web.

## 16. Acceptance criteria

1. Every version-1 recipe and test passes unchanged.
2. Spec preflight on §10.2 lists each unresolved value and fails. Locking
   creates no ledger event or export. Static preflight passes for the resolved
   test fixture with supported inputs. A real study must also establish
   source coverage and panel readiness (§10.4). Adding §10.3 fails with
   `capability_unavailable`.
3. Readiness on the built panels reports sample sizes, exclusions by reason,
   clusters, and baseline losses for every analysis@variant.
4. `results run` produces a bundle with `execution_status: complete` and
   `diagnostics_status: pass` on the synthetic acceptance fixture and a bundle
   that matches §9.2 and validates against the §9.3
   schemas.
5. In the synthetic acceptance fixture, `fd_additivity` passes for every
   applicable variant within tolerance and both `column_identity` checks pass.
   For real data, report each diagnostic's observed result and discrepant
   keys; a substantive failure is a research/data outcome, not a failed
   software acceptance check.
6. On synthetic fixtures, absorbed-FE coefficients equal LSDV within
   1e-10 + 1e-10·|b|. The classical, HC1, and CR1 standard errors, CIs,
   `design_rank`, and `k_dof` match a reference implementation (fixture values
   committed with their provenance). The fixtures cover weights, fixed effects
   nested in clusters, the no-FE intercept case, and a coefficient that is
   exactly zero.
7. `verify` passes after the bundle directory is moved. Editing an estimate
   and updating the manifest gives integrity pass and reproducibility fail.
   Editing any file without updating the manifest gives integrity fail.
8. A bundle with a withheld panel verifies with exit code 3, and `unavailable`
   lists the affected outputs.
9. A derived column whose lineage includes a `restricted` row-level source is
   withheld along with its source column.
10. Changing a sample spec after `results lock` gives
    `lock_status: modified: [samples]` in both the manifest and the report.
11. A run in progress appears in `history` as `running`. After it is killed,
    it appears as `abandoned`: immediately on the same host (the pid check),
    and after lease expiry when checked from elsewhere. Two concurrent runs
    produce well-formed, interleaved ledger lines. A truncated final line is
    isolated by a `ledger_repair` event on the next append.
12. Forcing one analysis to fail gives `execution_status: partial`, `not_evaluated` for
    each dependent finding, and a report showing the failure before any
    finding.
13. Band evaluation tests:
    - CI [−2, 1] → `inconclusive`, `compatible_with: [-1, 0]`.
    - Overlapping bands → a spec-preflight error with a witness point. This
      includes an overlap narrower than 1e-9 and an overlap only at a shared
      closed endpoint.
    - Bands that touch only at an open endpoint → no error.
    - Inconclusive base plus a failed variant → `uninformative`, not
      `incomplete`.
    - Decisive base plus a failed variant → `incomplete`.
    - A variant that differs → `fragile`.
14. `substitution@odd_years_fd` and `substitution@lagged_beds` are evaluated
    against `d2_beds` and `lag_d_beds` respectively, and appear in the
    robustness listing.
15. `subst_fd@hc1` reports `sample_source: fd_main@base`, and
    `fd_additivity@hc1` is `not_applicable`. A variant that changes `weights`
    for only one `fd_main` member is rejected at spec preflight.
16. A duplicate key injected into the CoC panel fails every `@coc_geography`
    analysis with `panel_unavailable`. The CBSA analyses complete, and the
    bundle reports `execution_status: partial`. A spec-preflight error
    produces `run_failed` and a failure bundle.
17. A deliberately inconsistent `pit_total` in a fixture yields
    `execution_status: complete` with `diagnostics_status: fail`.
18. A `lag` at a row whose current value is missing still returns the earlier
    value.
19. `verify` returns exit code 3 with both partial reasons listed when inputs
    are withheld and the environment differs. It returns 1, with
    reproducibility `not_run`, when integrity also fails.
20. The targeted contract cases are explicit: `hc1` subset reuse preserves
    base membership and required columns; a lag at a masked current cell still
    uses an unmasked earlier cell; a failed robustness variant yields
    `incomplete` for a decisive base and `uninformative` for an inconclusive
    base; undefined r2 and constant correlation produce null plus
    `not_evaluated` reasons; duplicate panel keys fail the panel; and bad
    weights receive exactly one reason according to §5.2. Synthetic fixtures
    use named, test-only parameter values and state their expected results in
    fixture constants; those values do not set research thresholds.
21. Unit tests cover:
    - Every derive op, including baselines drawn from outside the sample and
      masked cells.
    - The exclusion-reason order, including iterative singleton removal.
    - Sample-group union semantics.
    - `substitute` propagation to diagnostics.
    - The tolerance rule near zero.
    - Manifest self-exclusion.
    - Ledger event pairing.

    Fixtures are synthetic and need no network access.
