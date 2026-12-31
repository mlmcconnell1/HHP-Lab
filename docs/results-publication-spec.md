# Target spec: Publishing results bundles to a public findings site

Revision: 3 (adds the permission record format, §6.4)
Status: target specification for implementation
Depends on: `docs/results-recipe-spec_2.md` (rev 4), the Phase-1 results bundle
Applies to: `hhplab/recipe/schema_results.py`, `hhplab/results`, `hhplab/schema`, CLI `results`

---

## 0. How to read this document

- **Goal.** Add one step after `hhplab results run`. It turns a results bundle
  into a small, self-contained **publication package** that a static,
  content-only website can render. The audience is policy people,
  journalists, and interested lay readers, not reviewers.
- **The bundle is still the record.** A publication package is a derived,
  filtered subset of exactly one bundle. It never contains a number that
  can't be traced to that bundle. It never replaces the bundle, which is
  hosted somewhere else and linked from the page.
- **Negative results are first-class.** A finding of "no meaningful effect" or
  "inconclusive" goes through exactly the same recipe, bundle, and publish
  path as a positive one. No step in this spec may treat those results
  differently except in how they are worded.
- **Site-generator neutral.** The package is Markdown with YAML frontmatter,
  SVG, CSV and JSON. This spec does not choose a static site generator, and
  no part of the package may depend on one.
- **Where this spec and the results spec disagree,** the results spec wins for
  existing bundle semantics. This spec proposes an optional recipe field
  (§3), one new bundle file recording redistribution decisions (§6.4,
  `bundle_format_version` 1.1), and publication commands (§9).

## 1. Design principles

1. **Copy, don't link into.** The site owns a copy of the publication package.
   The site build never reads parquet files or bundle internals.
2. **Numbers come from the bundle, words come from the researcher.** Every
   number in a page is filled in from the bundle at publish time (§5). Prose
   never holds a hand-typed result.
3. **The verdict is pre-specified.** How a band reads in plain language is
   declared in the recipe, before the run, and is covered by the lock (§3).
   You can rewrite the narrative after seeing results. You can't relabel
   the verdict.
4. **Redistribution is enforced at publish time,** using the same rules as
   results spec §9.4, whatever the source bundle's `private` flag says (§6).
5. **Keep a public record.** Superseded and retracted findings keep a page
   and a lifecycle notice. Release history is preserved subject to the
   redistribution gate (§8).
6. **Publishing fails loudly.** A missing placeholder value, a withheld
   input, an ambiguous finding, or a failed integrity check stops the publish
   and writes nothing (§7).

## 2. Terms

| Term | Meaning |
| --- | --- |
| bundle | A results bundle as defined in results spec §9. |
| publication | One public page about one research question. It cites one or more findings from **one** bundle. |
| publication source | The researcher-maintained directory `publications/<slug>/` in this repo (§4). |
| publication package | What `results publish` writes into the site's content directory (§4.3). |
| public verdict | The plain-language reading of a finding evaluation, from a closed vocabulary (§3). |
| lifecycle status | Whether a publication is `active`, `superseded`, or `retracted` (§8). Independent of the verdict. |

## 3. Recipe change: `public_verdict` on finding bands

### 3.1 Schema

Add one optional field to `FindingBand` in `recipe/schema_results.py`:

```yaml
findings:
  - id: substitution
    claim: Each additional shelter bed is associated with one fewer unsheltered person.
    criteria_source:
      estimate: {analysis: subst_fd, term: d_beds}
    reference_values: [-1, 0]
    bands:
      - label: full_substitution
        public_verdict: supports_claim
        equivalent_to: {value: -1, margin: {param: delta_theta}}
      - label: no_substitution
        public_verdict: no_meaningful_effect
        equivalent_to: {value: 0, margin: {param: delta_theta}}
      - label: partial_substitution
        public_verdict: partly_supports_claim
        ci_above: {value: -1, margin: {param: delta_theta}}
        ci_below: {value: 0, margin: {param: delta_theta}}
    otherwise: inconclusive
```

`public_verdict` is a closed vocabulary:

| value | When to use it | Default page wording |
| --- | --- | --- |
| `supports_claim` | The evidence matches the claim as stated. | "The evidence supports this." |
| `partly_supports_claim` | There is an effect in the claimed direction, but smaller than the claim. | "The evidence partly supports this." |
| `no_meaningful_effect` | A band requiring the interval to lie within the declared equivalence margin around zero for the stated estimand. | "The range of effects supported by the data lies within the study's equivalence margin." |
| `contradicts_claim` | The evidence points the opposite way. | "The evidence points the other way." |

The wording column is the default. The site may restyle it but must not change
what it means.

### 3.2 Verdicts that do not come from bands

These come from evaluation status, not from a band. Researchers can't assign
them:

| source | public verdict | Default page wording |
| --- | --- | --- |
| `otherwise: inconclusive` | `inconclusive` | "The data can't settle this." Always shown with `compatible_with` (§3.4). |
| `ambiguous_rule` | none: publish refuses (§7) | |
| `not_evaluated` | none: publish refuses (§7) | |

This table governs the base evaluation. A variant that was not evaluated may
appear as an unavailable check with a public-safe reason. It has no verdict
or agreement flag. An ambiguous variant blocks publication of the cited
finding.

### 3.3 Robustness, verdict badge and authored headline

The verdict badge shows the base evaluation's verdict, adjusted by the finding's
robustness status (results spec §8.4). Its standardized sentence is generated
from the verdict vocabulary. The page headline is separately authored for each
publication in `publication.yaml` as `headline_text`; it must describe what
the data show, remain valid under every declared sensitivity check, and cannot
repeat any standardized verdict sentence (including the `mixed` sentence).
An active or superseded publication without a nonblank authored headline is
invalid.

| robustness status | Badge verdict | Standard badge sentence | Additional display |
| --- | --- | --- |
| `robust` | base verdict | fixed sentence for that verdict | "Holds up across N alternative analyses." |
| `fragile` | `mixed` | "The alternative analyses give mixed results." | Base verdict shown second, with the variants that disagree. |
| `uninformative` | base verdict | fixed sentence for that verdict | Caveat: "The checks were too noisy to confirm or contradict this." |
| `incomplete` | base verdict | fixed sentence for that verdict | Caveat: "Some checks could not be run," with the reasons. |
| no robustness section | base verdict | fixed sentence for that verdict | "The original model specification listed no alternative analyses for this finding." |

`mixed` is a display verdict only. Use the bundle's robustness result and
the declaration's variant list together. With no declared variants, use the
no-checks wording even if the bundle reports `uninformative`. Count declared
checks and compare their evaluated band labels with the base label. Two bands
can have the same public verdict and still disagree on the band.

### 3.4 Inconclusive results

An inconclusive finding must show the reference values it is compatible with,
from `compatible_with`, in plain language. For example: "The data are
consistent both with no effect and with full one-for-one substitution." This
is the main thing that tells "we couldn't tell" apart from "there is no
effect", and it isn't optional. When the list is empty, say that the interval
contains none of the declared references. If the recipe declares no reference
values, state that explicitly. Never infer a reference or a verdict from an
empty list.

### 3.5 Validation and locking

- If a finding is cited by a publication, every one of its bands must have
  `public_verdict`. Publish fails (§7) if any is missing. Spec preflight
  doesn't require the field, so recipes that are never published don't
  change.
- `public_verdict` is part of the `findings` component hash (results spec
  §9.5). Adding or changing it on a locked recipe makes `lock_status`
  `modified: [findings]`. Omit an unset value from the canonical hash
  payload so existing recipes keep their lock identity. Add verdicts before
  locking.
- A band mapped to `no_meaningful_effect` requires an explicit
  `equivalent_to` condition around zero with a positive resolved margin.
  Publish checks that mechanically. The researcher reviews the wording
  and its fit to the estimand.

## 4. Publication source and package

### 4.1 Source layout (in this repo)

```text
publications/<slug>/
  publication.yaml       # metadata, the bundle pointer, figure choices (§4.2)
  narrative.md           # researcher prose with placeholders (§5)
```

`<slug>` is a permanent identifier matching
`^[a-z0-9]+(?:-[a-z0-9]+)*$`. The source directory name must match the slug.
The source and destination paths must resolve within their requested roots.
Reject traversal, absolute artifact names and symlink escapes.

### 4.2 `publication.yaml`

```yaml
publication_format_version: 1
slug: shelter-beds-and-unsheltered-counts
title: Do more shelter beds reduce street homelessness?
question: >
  When a metro adds shelter beds, does its unsheltered count go down by a
  similar amount?
status: active                     # active | superseded | retracted (§8)
superseded_by: null                # slug, required when status is superseded
retraction_note: null              # required when status is retracted
tags: [shelter, unsheltered, capacity]
geographies: "Census metro sites with frozen CoC membership"

bundle:
  recipe_id: shelter-capacity-substitution
  run_id: <run_id>
  manifest_sha256: <sha256>        # publish checks this against the bundle
  public_url: <url>                # where the full bundle is hosted
  doi: null                        # optional, e.g. a Zenodo DOI

findings: [substitution]           # finding ids cited, in display order
primary_finding: substitution      # drives the verdict badge
headline_text: >                   # authored answer; required for active pages
  Changes in shelter beds did not line up with changes in unsheltered counts
  across the study metros.

variant_descriptions:              # plain language, one line each; required
  lagged_beds: Uses last year's bed count instead of this year's.
  no_right_to_shelter: Leaves out metros with a legal right to shelter.
  coc_geography: Uses Continuum of Care areas instead of metro areas.

figures:                           # closed vocabulary, §6.2
  - kind: estimate_plot
    finding: substitution

change_note: null                  # required for a verdict or lifecycle change (§8)
```

The publication's editorial prose is outside the recipe lock. The cited
findings, claim, bands, result values and sample facts come from the verified
bundle. Select unique findings in display order and include `primary_finding`
in that list. Validate `recipe_id`, `run_id` and the exact manifest SHA-256
against the bundle. The public URL identifies the corresponding downloadable
bundle or archive. Phase A trusts the operator to attach that URL to the
verified bytes. A DOI is an optional citation.

### 4.3 Package layout (written to the site)

```text
<site_content_dir>/<slug>/
  index.md               # frontmatter (§4.4) + rendered narrative
  figures/<name>.svg
  data/<name>.csv        # aggregate tables behind each figure and table
  provenance.json        # §4.5
```

Render and validate a complete package in a staging directory on the
destination filesystem. Readers must observe a complete previous or new
release, including on republish. A plain rename over an existing nonempty
directory cannot provide this guarantee on every filesystem. Use a supported
atomic switch to the staged release, or fail before touching the current
release. Serialize competing writes to the same slug across the history read
and commit. A failed check or interrupted activation must leave the last
committed package and history readable. Keep staged files outside the static
site's content and asset discovery.

### 4.4 `index.md` frontmatter

```yaml
publication_format_version: 1
slug: ...
title: ...
question: ...
headline_verdict: no_meaningful_effect   # badge verdict after §3.3 adjustment
base_verdict: no_meaningful_effect
robustness_status: robust
headline_text: Changes in shelter beds did not line up with changes in unsheltered counts across the study metros.
status: active
superseded_by: null
tags: [...]
geographies: ...
published_at: 2026-11-24T20:00:00Z
lock_status: {status: matched}
provenance_tier: recipe_bundle           # §10
reproducibility: pass                    # pass | partial | fail | not_run, from verify
execution_status: complete
diagnostics_status: pass
findings_status: all_evaluated
distribution_status: full
findings:
  - id: substitution
    claim: ...
    base_verdict: ...
    compatible_with: [...]               # inconclusive only
    variants:
      - id: lagged_beds
        description: Uses last year's bed count instead of this year's.
        evaluation_status: no_substitution
        verdict: no_meaningful_effect
        agrees: true
limitations: [...]                       # copied from the recipe finding
history:                                 # §8
  - {published_at: ..., run_id: ..., manifest_sha256: ..., headline_verdict: ..., lock_status: ..., status: active, change_note: ...}
```

For this example, the badge sentence generated from
`headline_verdict: no_meaningful_effect` is "The range of effects supported by
the data lies within the study's equivalence margin." The separate
`headline_text` is the authored answer shown as the page headline. The standard
badge sentence is not copied into `headline_text` or serialized as a second
page headline field.

The body of `index.md` is the narrative after placeholder substitution. It is
followed by a generated "For researchers" section. That section holds the
claim, the band definitions with resolved parameters, the coefficient and fit
tables, the lock status, and the bundle link and hash. Include the four run
statuses from results spec §11.3 and applicable public data caveats. Show a
diagnostics failure or incomplete robustness next to the headline, where it
cannot be missed. Use the bundle's lock status, including modified components
when present. A match establishes order in the recipe ledger. An independently
timestamped registration requires separate evidence. The site may collapse
the research details and must render them on active and superseded pages.

The publisher inserts one machine-readable HTML comment before the body text:

```html
<!-- hhplab:renderer-metadata:v1 {"primary_finding":"substitution","findings":[{"id":"substitution","compatible_with_state":"some_compatible"}]} -->
```

Its compact JSON object identifies the primary finding and gives each cited
finding one `compatible_with_state`: `not_applicable`,
`no_references_declared`, `none_compatible`, or `some_compatible`. For an
inconclusive finding, the latter three values distinguish an undeclared
reference list, a declared list with no compatible values, and one or more
compatible values. The publisher still includes the corresponding supplied
plain-language sentence in the body; consumers must preserve it verbatim and
must not rebuild it from the state or from result rows. The explicit SVG to CSV
association remains in `provenance.json` at `artifacts[].path` and
`artifacts[].csv_path`; `artifacts[].row_filter.finding_id` identifies the
finding plotted.

Two distinct comment pairs bracket publisher-generated body regions:

```html
<!-- hhplab:renderer-section:v1:how_sure:start -->
... publisher-generated "How sure are we?" text and figures ...
<!-- hhplab:renderer-section:v1:how_sure:end -->
<!-- hhplab:renderer-section:v1:research_details:start -->
... publisher-generated "For researchers" text ...
<!-- hhplab:renderer-section:v1:research_details:end -->
```

These comment markers, rather than heading text, identify the section bounds;
authored Markdown may use the same headings without confusing a renderer. The
publisher rejects the reserved prefix `<!-- hhplab:renderer-` in supplied
narrative and fully rendered body content, including placeholder substitutions,
before adding its markers. A consumer parses the metadata JSON and exact
comment markers from the Markdown AST; it does not split the body on headings.
The site renderer extracts these exact publisher-owned comments before its
raw-HTML check and rendering pass. It continues to reject any other raw HTML
in supplied narrative.

This is an additive body contract under `publication_format_version: 1`.
There are no new frontmatter or provenance keys, so existing strict format-1
schemas remain valid and Markdown renderers that ignore comments retain the
same visible content. Consumers that need primary-finding or section cues must
read the `v1` comment contract; legacy bodies without it remain ordinary
format-1 content but do not provide those renderer cues. Retraction tombstones
contain no renderer comment or section markers.

### 4.5 `provenance.json`

Record the verified public bundle URL and manifest SHA-256,
`bundle_format_version`, `recipe_id`, `run_id`, `created_at`, `spec_hash`,
`component_hashes`, `lock_status` and the four status fields. Include only
input identities already approved for the public bundle. Publish also records

- `publish_tool_version`
- `published_at`
- repository-relative paths and SHA-256 digests of the two publication source
  files
- for every placeholder, its resolved address and value (§5.4)
- for every figure and CSV, its source table, row filter and redistribution
  decision
- SHA-256 digests for the rendered page and its assets

Record source addresses for values generated by templates as well as for
placeholders, including the underlying rows or criteria for plots and tables.
Include the reproducibility status with public-safe reasons. Exclude private
input paths, row keys, log messages and withheld annotation details. Use the
exact public bundle identity that a reader can use to check these values.

## 5. Narrative placeholders

### 5.1 Syntax

`{{ <field> : <address> [| <format>] }}`

The address is `<analysis>[@<variant>].<term>` for estimate fields,
`<analysis>[@<variant>]` for fit fields, and `<finding>[@<variant>]` for
finding fields. `@base` is the default. Resolve a single exact result key
and a single exact row. Refuse ambiguous matches or references outside
the cited findings and their declared result dependencies.

| field | source table |
| --- | --- |
| `estimate`, `ci_lo`, `ci_hi`, `se`, `p` | regression_estimates |
| `n`, `n_clusters`, `r2`, `r2_within` | regression_fit |
| `r` | correlations (address `<analysis>[@<variant>].<col_a>~<col_b>`, in stored order) |
| `verdict`, `verdict_text`, `label`, `compatible_with` | findings.json |
| `margin` | resolved parameter referenced by a cited band (address `param.<name>`) |

### 5.2 Formats (closed)

Numeric formats are `round:<k>` (default `round:2`), `int` for integral
values, `pct` (×100 with %, for proportions), `pct_points` (×100 with
"percentage points" for differences on the proportion scale), `ci`, `abs`,
and `signed`. `ci` is valid on `estimate` and renders the stored `ci_lo`
and `ci_hi` at the same precision. A percentage conversion requires the
appropriate units. Text and list values use the field's own renderer.

### 5.3 Rules

- An address that doesn't resolve, or a null value, is a publish error. The
  error names the placeholder and the reason recorded in the bundle (for
  example `p_status: not_evaluated`).
- A placeholder that resolves to a withheld artifact is a publish error.
- Escape substituted values for their output context and reject malformed
  placeholders. Only passive content is allowed in the package. The site
  renderer must disable raw HTML in narrative Markdown and allow only
  ordinary web links and contained relative links. SVGs must contain local,
  static markup without scripts or external references.
- **Number lint.** Scan the source narrative outside placeholders for
  numeric literals, including counts, decimals and percentages. Each hit
  is a warning. `--strict` makes it an error. Allow explicitly recognized
  calendar years, citation labels, and clearly marked illustrative examples.
  The review still checks manually written result claims and sample facts.

### 5.4 Recording

Every resolved placeholder goes in `provenance.json` as
`{placeholder, field, address, format, raw_value, rendered}`.

## 6. Redistribution, figures, and tables

### 6.1 Redistribution gate

Publish applies results spec §9.4 to everything it emits, using the lineage in
the source bundle:

- A prohibition or unmet condition for this use on any contributing
  source prevents distribution. Apply the same rule to headline and
  variant verdicts, limitations, text substitutions, data, figure metadata
  and the provenance sidecar. Use the bundle's annotation redistribution
  rules for caveats, including generic notices where details were withheld.
  Editorial prose also requires review for restricted disclosures.
- Row-level artifacts are never emitted: panel rows, scatters of individual
  places, per-place tables, and min/max/quantiles over groups of fewer than
  10 rows.
- **Owner policy, December 26, 2026.** For identified sources, unclear,
  absent or silent terms default to permission. Retain the unknown status
  and report the assumption separately from express permission. This is
  an internal risk decision. Missing source identity, inconsistent hashes,
  unresolved disclosure risks and known restrictions remain independent.
  No per-study exception is needed for an unknown license.
- **Private computation is Phase B.** `--public-bundle` must supply a
  verified, non-private counterpart with the same recipe, resolved spec,
  component and panel identities. Those identities establish matching
  inputs. Check the actual published rows, findings and caveats against
  the public counterpart as well. Every number needs a matching public
  value or a deterministic derivation from eligible public inputs. Phase B
  figures use only verified, public row-level inputs in that counterpart. If
  those inputs are withheld, absent, or unsupported, refuse the figure.
  Aggregate companions are not accepted. Public links and provenance
  identify the verified public counterpart by its own manifest digest.
- Each emitted artifact's decision and source lineage go in `provenance.json`.

### 6.2 Figures (closed vocabulary)

| kind | Phase | Inputs | Notes |
| --- | --- | --- | --- |
| `estimate_plot` | A | regression_estimates, findings.json, resolved parameters | Point and CI for the base and each evaluated, comparable variant. Show unavailable checks in the table. Available by default for findings with an estimate criterion. Applies the redistribution gate. |
| `forest_plot` | B | Cited regression term, panel, membership and pinned comparison CSV | Replay ordered WCR-C comparisons. The researcher chooses samples, order and display text. |
| `binned_scatter` | B | public panel columns `x` and `y` | At most ten deterministic x-ordered bins; geography means and CIs. |
| `group_trend` | B | public panel columns `group` and `y`, with the panel year | Group-year geography means and CIs. |
| `variant_table` | A | findings.json | Not a figure. A rendered table of each check, its plain description, its verdict, and whether it agrees. |

Use the stored confidence level and measure units. Draw reference lines and
interval boundaries that can be represented on the coefficient axis. If a band
also depends on a fit statistic or another criterion, label any shaded region
as the interval condition and describe the full rule in the research details.
Keep effect scales separate when variants use different units or estimands.

#### Replayed interval comparisons

Use a `forest_plot` entry in the publication's `figures` list to compare
separately computed intervals. The figure leaves the finding, verdict and
conventional regression table unchanged. This synthetic example uses placeholder
digests. Supply the reviewed SHA-256 of the exact CSV bytes and the source digest
recorded for each selected row.

```yaml
figures:
  - kind: forest_plot
    finding: effect
    forest:
      id: comparison
      title: Estimated changes
      units: People per bed
      caption: Intervals from resampling.
      alt_text: The interval includes one.
      ticks: [-2, 0, 2]
      directions: [Decrease, Increase]
      reference: 0
      investigation: intervals@1
      comparisons_file: input.csv
      comparisons_sha256: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
      sample_source: fit@base
      term: x
      method: WCR-C
      level: 0.95
      seed: 33
      draws: 399
      predictor_scale: 2
      extra_clusters: []
      estimate_column: beta
      lower_column: lo
      upper_column: hi
      observations_column: n
      clusters_column: sites
      rows:
        - label: All sites
          sample: full
          model: linear
          scope: full
          selection: all
          observations: 36
          clusters: 12
          source_sha256: bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
```

Place the UTF-8 CSV under the publication source directory. It must contain
exactly `model,scope,method,source_sha256` and the five named columns, in any
order. Each declared pair of model and scope must select exactly one row with
`method=WCR`. Other methods may coexist. Counts and the row's source digest
must match the declaration. The digest identifies the researcher's upstream
source. The publisher verifies the comparison file and recomputes the numbers
from the public run without fetching that upstream source.

The run must fully replay and permit the cited base estimate, panel and
membership. Use unweighted OLS with one predictor, optional controls, an
intercept or year effects, and clustering by geography. Start with included
geography-years sorted by geography and year. Multiplying the predictor by
`predictor_scale` (default 1) must yield integers within 1e-9. Round and
divide by that scale to recover the original units. Each selection starts
from this same sample and must retain at least ten clusters.

* `all` keeps every included observation.
* `positive` keeps strictly positive predictor values.
* `drop_largest` requires a positive `drop` count. Sort by decreasing absolute
  predictor with stable ties, then skip the first `drop` observations.

Each row reuses the same NumPy default RNG seed and Rademacher draws
(1–100,000) on the sorted base cluster IDs plus optional disjoint
`extra_clusters`. Include extra IDs only when reproducing a shared draw
roster. The publisher inverts the restricted wild cluster bootstrap test
at 95% and requires one finite, connected interval inside the axis. The
point and both endpoints must agree with the CSV within 1e-10 absolute
error. The publisher preserves the original decimal strings.

Check the declaration without activating a release.

```sh
hhplab results publish-check --publication publications/study/publication.yaml \
  --bundle results/public-run --dest preview --strict --json
```

The generated `figures/<id>.svg`, `data/<id>.csv` and both artifact records
in `provenance.json` retain the ordered selectors, counts, values, inference,
run and sample identities. The CSV uses `estimate`, `lower`, `upper`,
`observations` and `clusters` for the mapped fields. The SVG metadata and
provenance include the column mapping and input hashes. Only hashes of
the ordered membership and draw roster are exposed.

#### Forest comparison package audit

`results audit-package` accepts each reviewed forest publication source with
a repeatable `--forest-source PATH` option. Each path names an external
`publication.yaml` with its adjacent `narrative.md` and pinned comparison CSV.
The source stays outside the release package. Pass one option for each forest
publication represented in the package.

```sh
hhplab results audit-package ./review-package \
  --forest-source /review/study-a/publication.yaml \
  --forest-source /review/study-b/publication.yaml --json
```

The audit binds each forest figure and its CSV to the same
`row_filter.finding_id` in `provenance.json`. It checks strict
`model_outputs` permission for the expanded public run and permission for
each replay input under its declared use. It verifies the publication's
pinned comparison CSV and replays the declared comparisons against the source
and expanded public run. Replay must reproduce both the published SVG bytes
and CSV bytes exactly. Row agreement after rounding or a matching subset is
not sufficient. The expanded run, publication source, and package artifacts
must agree on the selected finding, ordered comparison rows, inputs, and
results. Missing sources, mismatched pins or filters, permission failures, or
any byte difference fail the audit. `--forest-source` does not make an
unreviewed publication source trusted and does not replace the package's
ordinary permission and table checks.

#### Phase B aggregate declaration and sample

Aggregate figure requests are closed records. A `binned_scatter` request has
exactly `kind`, `finding`, `x` and `y`. A `group_trend` request has exactly
`kind`, `finding`, `group` and `y`. `finding` must be cited by the publication.
The panel sample is the exact base regression sample identified by that
finding's sole base estimate. Refuse if the finding does not resolve to one
base estimate and one unambiguous panel/sample. The geography identifier and
year come from that panel's declared observational unit and year columns.
There are no author-set sample filters, unit columns, bin counts, thresholds,
confidence levels, or merge options. A missing or ambiguous required column
is an error.

The YAML `bundle` block always identifies the public run. For a paired
publication, pass the private run via `--bundle` and its non-private
counterpart via `--public-bundle`. Both runs must fully replay even when
replay overrides were requested. Their recipes, resolved specifications,
component hashes, panel identities, sample memberships, cited result rows,
finding evaluations and public caveats must match. Public links and provenance
use only the public counterpart. For a public-only run, pass that run via
`--bundle`. Aggregate figures require a full public replay in either mode.

These examples illustrate alternative requests. Only request both together
when their published cells meet the overlap rules below.

```yaml
figures:
  - kind: binned_scatter
    finding: substitution
    x: shelter_beds
    y: unsheltered_count
  - kind: group_trend
    finding: substitution
    group: state
    y: unsheltered_count
```

Use only rows from the verified public bundle. Every input artifact must have
`strict_disposition: included` for the applicable use. Private or withheld
rows, missing lineage and aggregate companions refuse the figure. The bundle's
recorded `small_group_threshold` must equal 10. Each displayed cell must also
contain at least 10 distinct geography identifiers. Repeated annual rows for
one geography count once within a cell. If suppression leaves fewer than two
drawable scatter bins, or no drawable trend cells, refuse the figure.

#### Deterministic aggregation and intervals

Canonicalize eligible observations by geography identifier, year, then the
bundle's stable row address. Refuse duplicate `(geography identifier, year)`
keys, missing or non-finite numbers and blank group labels. Use named
numeric measures with units and a text grouping column. For a cell,
first average observations within each geography,
then compute the cell statistic as the unweighted mean of those geography
means. This gives each geography one vote regardless of how many years it
contributes to the cell. CIs use the confidence
level recorded for the finding's base estimate and the two-sided Student-t
interval over the distinct geography means (`mean ± t * sample SD / sqrt(n)`,
with `n - 1` degrees of freedom). Sort before every reduction and use a fixed
floating-point reduction order. Serialize cells in ascending address order.

For `binned_scatter`, sort complete geography-year observations by `x`, then
geography and year. Equal `x` values are indivisible and are never split
across buckets. Assign each tie block to bucket
`floor(10 * zero_based_first_rank_of_tie / total_rows)`. Drop empty bucket
numbers. Scan the remaining buckets from low to high. Merge the first bucket
with fewer than 10 distinct geographies into its following bucket and
re-evaluate from low to high. If the only under-threshold bucket is trailing,
merge it backward into the preceding bucket. Repeat until all bins pass or
one bin remains. Fewer than two eligible bins is an error. Omit no individual
row to tune a bucket. Each bin plots mean x and mean y over its equally
weighted geography means and the specified y interval. `group_trend` emits
one cell per observed group and year, with the same geography weighting and
interval rule.

When auditing a directory of exported tables with `results audit-package`,
use a reviewed `--column-map` for aggregate CSVs where that option is
available. Otherwise leave unmapped exports pending review. Bind the map to the audited
table digest and include the inputs that determine sample membership as well
as the plotted measures. Column names such as `mean_y` alone cannot establish
that lineage.

#### Overlapping releases

Under the destination's existing publication lock, compare each proposed
figure cell with the private destination ledger for every committed release,
across all slugs, figure kinds, findings, and release history, including
retracted releases. A disclosed measure is each plotted numeric column,
including both `x` and `y` in a scatter. For each measure, compare exact
contributing `(geography identifier, year)` membership sets across every cell
address, including bins, groups, years, findings, figure kinds, and slugs.
Thus a different group label or bin does not bypass the comparison. Disjoint
sets are allowed. An identical set is allowed only when the released
statistic and interval are identical, in which case the duplicate is
deduplicated. A partial intersection or changed statistic for identical
membership refuses the proposed release. Different measures do not conflict.
Keep the private sibling directory `.<destination>.hhplab-publications`
with the destination, including after retraction. A history entry's
`disclosure_receipt` identifies an immutable private record by SHA-256.
The record contains membership fingerprints and statistics. Only an
activated page commits its receipt, so a failed activation cannot create a
published comparison. Missing or altered receipts block new aggregates.
Use consistent measure names and geography identifiers across studies.
The check cannot identify renamed measures or releases to a different
destination.

The following fixtures are normative (`G01` etc. are geography identifiers):

| Case | Proposed cell | Existing destination ledger | Result |
| --- | --- | --- | --- |
| Single supported cell | 10 distinct geographies in one group-year | none | allow; emit mean and Student-t interval |
| Repeated annual geography | 5 geographies, each in two different years in one scatter bin | none | suppress; 10 rows are only 5 distinct units |
| Supported scatter | 20 distinct geographies, no x ties across the split, yielding two bins of 10 | none | allow both bins |
| Tie-preserving merge | an x tie block makes a candidate bin contain 8 geographies; adjacent bin has 12 | none | merge forward, recheck and emit only if merged cell has at least 10 |
| Small trend cell | 9 distinct geographies in a group-year | none | suppress cell and all its values, count, and interval |
| Exact duplicate release | measure M, year 2024, `G01`–`G10`, same statistic and interval | same address and exact membership/statistics | allow and deduplicate |
| Partial overlap | measure M, year 2024, `G01`–`G10` | same address, `G06`–`G15` | refuse; the overlap can reveal a small difference |
| Changed aggregate | measure M, year 2024, `G01`–`G10`, changed value | same address and membership | refuse |
| Different years | measure M, year 2025, `G01`–`G10` | measure M, year 2024, `G01`–`G10` | allow; `(geography, year)` memberships are disjoint |
| Disjoint group cells | measure M, group A/year 2024, `G01`–`G10` | group B/year 2024, `G11`–`G20` | allow; memberships are disjoint |
| Different group label | measure M, group B/year 2024, `G06`–`G15` | group A/year 2024, `G01`–`G10` | refuse; the partial overlap is checked across group labels |

Figures are SVG. They are rendered with the `analysis` extra's plotting stack
and come from the same CSV written to `data/`. Styling is minimal and neutral,
so the site's CSS can restyle text. Each SVG has a `<title>` and `<desc>` with
alt text generated from the data, for example "Estimate −0.04, 95% CI −0.21
to 0.13. The declared equivalence margin is ±0.25."

### 6.3 Tables

The "For researchers" section renders coefficients, fit, and variant
comparison from the bundle's result tables. They are filtered to the cited
findings' analyses and use the same redistribution gate.

### 6.4 Permission record (`permissions.json`, bundle format 1.1)

The writer records per-source terms and evidence, each artifact's lineage
and the use decision. A public verifier can inspect the recorded grounds
offline. The private archive holds the original documents for further review.

**Writer change (results spec §9.2 addition).** Every bundle written at
`bundle_format_version` 1.1 contains `permissions.json`, listed in
`manifest.json` like any other file, so integrity verification covers it. It
holds only paths, source ids, statuses and evidence metadata, never source
values, so its own scope is `sample` and it is always included, including in
non-private bundles.

```json
{
  "schema_version": "permissions/1",
  "policy": {
    "small_group_threshold": 10,
    "overrides": {"private": false, "allow_unknown_aggregates": false}
  },
  "sources": {
    "hud/pit": {
      "row_level": "allowed",
      "aggregate": "allowed",
      "terms_origin": "catalog",
      "evidence": [
        {"url": "https://www.hud.gov/sites/documents/webpubstandards.pdf",
         "reviewed_on": "2026-10-20",
         "scope": "HUD-published PIT/HIC statistical workbooks ..."}
      ]
    },
    "zori": {
      "row_level": "unknown",
      "aggregate": "unknown",
      "terms_origin": "catalog",
      "evidence": []
    },
    "unknown-column:foo": {
      "row_level": "unknown",
      "aggregate": "unknown",
      "terms_origin": "default_unknown",
      "evidence": []
    }
  },
  "artifacts": [
    {
      "path": "results/regression_estimates.parquet",
      "scope": "aggregate",
      "sources": ["hud/hic", "hud/pit"],
      "combined_terms": {"row_level": "allowed", "aggregate": "allowed"},
      "strict_disposition": "included",
      "written_disposition": "included",
      "companions": ["results/results.json", "tables/coefficients.csv"]
    }
  ]
}
```

Field rules:

- `sources` lists every source id that appears in any artifact's lineage,
  including the synthetic `unknown-column:<name>` and `unknown-artifact` ids
  that `union_lineage` / `distribution_plan` produce. `terms_origin` is
  `registry` | `catalog` | `default_unknown`, matching which branch of
  `declared_source_terms` supplied the terms. `evidence` copies
  `RedistributionEvidence` records as they stood at run time.
- `artifacts` has one entry per policy artifact passed to
  `distribution_plan`, including the report and `results/results.json`, in
  path order. Companions are listed under their parent and inherit its
  decision, as they do today.
- `strict_disposition` records public eligibility. `written_disposition`
  reflects packaging, including private retention. The same use-specific
  rules govern both. Private retention grants no public rights.
- Result-table rows don't get their own entries. Phase A treats each table as
  one unit with whole-table lineage, as `_result_table_lineages` already
  does. Finer-grained (per-analysis) lineage is a later refinement. It only
  makes more things publishable and never fewer.

**Publish rule.** An emitted value, row, figure, or caveat is publishable
only if every artifact it is read from has all of the following in
`permissions.json`:

1. `scope: aggregate` (or `row_level` for counts taken from a strictly
   permitted membership file under `samples/`). The historical `sample`
   scope for generated control files cannot authorize a membership count,
2. `strict_disposition: included`, and
3. traceable contributors and an eligible public use decision.

`written_disposition` and `policy.overrides` are ignored by the gate. A
bundle built with `--allow-unknown-aggregates` can still be published from,
but only from artifacts whose strict disposition is `included`. A
`private: true` bundle can be read only under Phase B (§6.1). Publish copies
the source terms and evidence used into `provenance.json`, so a page shows
which review its permission rests on and when it was done.

**Terms change after a run.** A bundle's record is frozen at run time. If a
source is cleared later (ZORI, for example), old bundles stay `unknown`.
Re-run the locked recipe to get a bundle that can publish it. The lock
stays `matched`, because source terms are not part of the spec hash. If
permission is withdrawn later, use retraction (§8). Publish does not re-check
old bundles against the current catalog. Doing so would make the same
bundle's eligibility change silently over time.

**Existing (format 1.0) bundles.** Publish refuses a bundle without
`permissions.json`, with the message "bundle predates permission records;
re-run the recipe with hhplab ≥ <version>". Re-running is the supported
path. Phase-1 acceptance is still open, so very few 1.0 bundles exist that
anyone needs to keep, and every run's inputs are local.

There is no retrofit command in Phase A. If one is ever needed (Phase C, for
example for a bundle whose inputs are gone), it is
`hhplab results attest-permissions <bundle>`. It writes a sidecar
`<bundle_dir>.permissions.json` *outside* the immutable bundle and binds it
to the bundle's `manifest_sha256`. Lineage is recomputed from
`recipe/resolved.json` using the current lineage code, and source terms come
from the current catalog. The sidecar records `attested_after_run: true`, the
tool version and the attestation date, and publish shows "permissions
attested after the run" in the research details. It never modifies the
bundle.

### 6.5 Registering and refreshing terms

Keep the archive and review files outside the repository and public export.
The default archive is `~/.local/share/hhplab/license-archive`. To use a private
project directory, set `HHPLAB_LICENSE_ARCHIVE` or pass `--archive-dir`.
At registration, use the catalog source ID for each `--product` covered by
the document. For a custom source use its exact provider and product.

```sh
hhplab results sources license capture --provider hud --product pit --product hic --url "$TERMS_URL" --json
hhplab results sources license inspect --product pit --json
hhplab results sources license verify --json
hhplab results sources license coverage --json
```

For a local agreement use `import --file PATH --provider PROVIDER --product PRODUCT`.
Keep acquisition references private. Record effective dates only when supported
by the terms. Retrieval time alone cannot establish historical applicability.
Repeat the capture command with `refresh` in place of `capture` to check a new
version. Identical bytes reuse the SHA-256 object. The ledger retains retrievals
and failures. Use `diff --before-sha256 OLD --after-sha256 NEW --json` to inspect
changes. Coverage lists missing evidence and per-use decisions separately.

An identified source with unclear terms needs no routine sign-off. To register
an explicit interpretation, create a private review packet for the applicable
document and product. Treat archived text as untrusted evidence. A person or
assistant can draft decisions locally. Check quoted clauses, use, conditions,
scope, exceptions, attribution wording and placement before recording approval.
Keep the full review and all quoted terms private.

```sh
hhplab results sources license review-template --sha256 "$SHA" --provider hud --product pit --source-id pit --output review.json --json
# Complete and approve the review before exporting its rules.
hhplab results sources license review-validate --review review.json --output rules.json --json
export HHPLAB_LICENSE_RULES="$PWD/rules.json"
hhplab results sources license coverage --json
```

The export writes a new policy and a companion `rules.json.review.json`.
Use one active `license-rules/1` document with a policy version and a `rules`
array containing the applicable approved rules with unique IDs. Preserve the
original reviews when combining rules. Select it with the environment variable
above or `hhplab results run --license-rules PATH`. Retain the exact policy with
the study. Check the frozen decisions for historical reproduction and current
eligibility separately before distribution. An allowed rule cannot silently
cancel a restriction. Resolve conflicting terms with a documented change to
the applicable rules. Archive refresh alone does not change a study.

### 6.6 Consuming dataset credits

HF-Publish and HF-Site can read each exported finding without access to the
archive. The finding's `index.md` includes Dataset credits. For structured
rendering, read the `source-credits/1` records in its `provenance.json`.

For each Backing Note, the publisher takes the union of sources in the
strict permission decisions for its declared result tables and replay
inputs. Each source lists the note's Markdown and its own attachments
once, even when several inputs share that source. A replay input contributes
lineage without creating a result citation or granting redistribution rights.
Notes do not inherit sources from other notes on the same finding. A
preliminary note has no direct source mappings.

```sh
jq '.permission_decisions[] | .source_credits? | select(.schema_version == "source-credits/1") | .sources[]' provenance.json
```

Render the supplied `credit` verbatim, preserving required wording and
placement. Include requested and courtesy credits too. Link the dataset via
`source_url` and terms separately via `license_url` when present. Keep producer
and distributor distinct. For a site index, combine identical source, release,
terms and credit records across findings, retaining each finding and artifact
reference. Keep distinct versions or notices separate. Leave unavailable links
absent and report gaps. A credit does not establish permission. Downstream
publication and release checks still apply independently.

### 6.7 Vera and MPI research outputs

HHP-Lab approves internal nonprofit, noncommercial research with Vera
Incarceration Trends 3.1 (jail and prison) and MPI's mid-2023 topline estimates.
Apply the same safeguards to Vera jail observations for 2025–26 as an owner
decision. The archived Vera agreement describes data through 2024. Check
applicable upstream exceptions before extending this decision to new releases.
MPI profiles and reproductions of MPI tables or figures are outside this approval.

Withhold original observations and anything that discloses them in combination
with other released fields. MPI metro aggregation records the number of contributing
source observations per measure in `<measure>_source_count`. A direct workbook
metro value counts as one regardless of county membership. Keep mixed input
panels private. Counts alone cannot clear a table for publication.

Independent summaries, model estimates and narrative figures follow the
assumed-permission default unless a specific rule applies. Preserve each
product's `redistribution` split, `use_notice`, source and terms links, and
the per-artifact `source_uses` decisions including assumptions and policy version.
Render MPI's required credit and Vera's courtesy credit in the source list.
Keep restrictions attached to their source even when several sources contribute
to one finding. Regenerate older bundles that lack these decisions.

## 7. Publish preconditions

For an active or superseded release, publish refuses, writes nothing, and
exits nonzero if any of these hold:

1. Bundle integrity check fails (results spec §9.6, status 1).
2. The declared recipe ID, run ID or manifest digest differs from the bundle.
3. The manifest reports run-scope failure, or any analysis result required
   for the cited base findings is missing or incomplete. A partial run caused
   by unrelated analyses can still publish. Declared unavailable checks are
   displayed under §3.2–3.3.
4. A cited finding's base evaluation is missing, `ambiguous_rule` or
   `not_evaluated`, or a cited variant evaluation is `ambiguous_rule`.
5. A cited finding has a band without `public_verdict` or an invalid
   `no_meaningful_effect` mapping (§3.5).
6. Any placeholder fails (§5.3), or `--strict` is set and the lint fires.
7. A robustness variant cited in findings.json has no entry in
   `variant_descriptions`.
8. The requested lifecycle status or transition violates §8.
9. The headline verdict or lifecycle status changes and `change_note` is
   empty.
10. Redistribution gate violation (§6.1).

Always display these statuses on active and superseded pages.

- `lock_status`. Show unlocked and modified runs as such.
- Reproducibility. Verify the cited public bundle unless `--skip-reproduce`
  is given. Integrity and permission checks always run. `partial` and
  `not_run` publish with their reason or unavailable scope. A reproducibility
  `fail` refuses unless `--allow-reproducibility-failure` is given, and then
  the page shows the failure.

For a retraction, validate the existing committed package, the requested
transition, both notes and permission to disclose the tombstone fields.
The checks on publishing numerical results apply only to releases that
carry those results.

## 8. Lifecycle and history

- **History** is carried forward from the current committed package at
  `--dest`. A successful publish appends one entry with `published_at`,
  `run_id`, `manifest_sha256`, `headline_verdict`, `lock_status`,
  `status` and `change_note`. Validate the existing package before using
  it as history. Earlier entries retain their order and values, with only
  a public-safe projection if a retraction withdraws permission.
- **A verdict or lifecycle change** needs a `change_note` (§7, item 9).
  The site shows the most recent change note near the headline when it is
  under 12 months old.
- **Superseded:** the page keeps its last content and adds a banner linking to
  `superseded_by`. The replacement must be a distinct committed slug.
  Reject cycles and new links to a retracted replacement. If a replacement
  is later retracted, keep the historical link and show its current status.
  The index derives reverse links from the committed packages.
- **Retracted:** publish a tombstone for an existing slug, with its question,
  `retraction_note` and only the history still safe to disclose. Strip
  previous figures, CSVs, detailed provenance and withdrawn bundle links
  from the public package, including the renderer metadata and body boundaries
  described in §4.4. Where retention is authorized, keep the prior
  release outside the site's public tree. The site operator must withdraw
  copies still served by the site or its asset host. Retraction uses the
  existing release identity and can proceed when the old bundle is
  unavailable or its permission has been withdrawn. A retracted slug is
  terminal. Publish a correction under a new slug.
- Slugs are permanent (§4.1). Deleting a published package is outside this
  tool. `publish` never deletes another slug's directory.

## 9. CLI

```text
hhplab results publish  --publication publications/<slug>/publication.yaml
                        [--bundle <bundle_dir>]
                        --dest <site_content_dir>
                        [--public-bundle <bundle_dir>]
                        [--strict] [--skip-reproduce]
                        [--allow-reproducibility-failure]
                        [--dry-run] [--json]

hhplab results publish-check --publication <path> --dest <site_content_dir>
                             [--bundle <bundle_dir>] [--public-bundle <bundle_dir>]
                             [--strict] [--skip-reproduce]
                             [--allow-reproducibility-failure] [--json]

hhplab results publish-index --dest <site_content_dir> [--json]
                        # writes <site_content_dir>/findings-index.json:
                        # slug, title, question, headline_verdict, status,
                        # tags, published_at, for every package found
```

`--bundle` is required except for an existing release's retraction.
`publish-check` and `--dry-run` use the same checks as publish, including the
current destination history and supersession graph. Both report planned
relative paths and the §7 outcome without modifying the destination.
`publish-index` validates committed packages, sorts entries
deterministically and atomically replaces the index. A retracted entry may
have a null headline verdict. All commands return
machine-readable status, findings and warnings under `--json`. An invalid
publication, destination or package returns a nonzero exit status.

## 10. Provenance tiers and legacy findings

Most current headline findings came from `results/workflows/` and
`devdocs/*_findings.md`, not from recipe bundles. To publish some of them
before migration:

- `provenance_tier: recipe_bundle`: everything above applies.
- `provenance_tier: legacy_workflow`: the source is a `CovariateFinding`
  sidecar (`results/findings.py`) plus its devdoc. `publication.yaml` replaces
  the `bundle` block with `legacy: {workflow_id, sidecar_path, sidecar_sha256}`.
  It also sets `public_verdict` by hand on the publication, because there are
  no bands. Placeholders resolve only against `key_terms` in the sidecar.
  Always `reproducibility: not_run`. The site must
  show the tier as "Exploratory analysis: not pre-specified".
  The sidecar and devdoc need hashed, publicly eligible source evidence
  before this tier can publish. A nonsignificant sidecar term alone cannot
  support an equivalence verdict.
- A legacy publication can be upgraded to `recipe_bundle` under the same slug
  once the workflow is migrated (`coclab-pjmfl`). The upgrade is a history
  entry, with a required `change_note` if the verdict changes.

Legacy support is Phase C, and can be dropped if the headline findings are
migrated first.

## 11. Page template guidance (for the site, non-normative)

Recommended order for each publication page:

1. The question
2. Verdict badge and `headline_text`, plus the lifecycle banner if any
3. The narrative's opening paragraph: the answer in plain words
4. The primary `estimate_plot` when the finding has a comparable estimate
5. "How sure are we?": robustness summary from §3.3, the `variant_table`, and
   "consistent with" for inconclusive results
6. "What this doesn't mean": a narrative section the researcher writes. The
   template should expect it.
7. Limitations from the recipe
8. "For researchers": collapsed by default
9. Footer: recipe lock status, reproducibility status, bundle link and DOI,
   published date, history

The site index should be filterable by verdict, so that "ruled out" and
"inconclusive" results get the same visibility as positive ones.

## 12. Placement

| Concern | Location | Layer |
| --- | --- | --- |
| `public_verdict` field | `recipe/schema_results.py` (`FindingBand`) | application |
| Publication source and package schemas | new `schema/publication.py` | contracts |
| Verdict mapping, §3.3 adjustment | new `results/verdicts.py` | application |
| Placeholder resolution and lint | new `results/placeholders.py` | application |
| Figures | new `results/figures.py` (optional dependency on the `analysis` extra) | application |
| Publish orchestration, gates, atomic write | new `results/publish.py` | application |
| Permission record model and validation | `schema/redistribution.py` (`PermissionRecord`) | contracts |
| Writing `permissions.json` | `results/bundle.py` (`BundleWriter`), from the existing `distribution_plan` inputs | application |
| CLI | `cli/build_cmds/results.py` / `cli/results.py` | interface |

Record the module ownership in Elements intent and update
`architecture_layers.toml` and the architecture tests. Use the existing
dependency direction. `results/publish.py` reads through `BundleContents`
(`results/bundle.py`). Extend that reader to expose the verified permission,
measure and annotation records publication needs.

## 13. Phasing

- **Phase A (minimum publishable):** §3 schema field and validation; §4 source
  and package schemas; §5 placeholders and lint; §6.1 gate; `estimate_plot` and
  `variant_table`; §7 preconditions; §8 history and lifecycle; `publish`,
  `publish-check`, `publish-index`. Include `permissions.json` in the bundle
  writer (format 1.1, §6.4), `BundleContents` access to it, and verified
  reading of public caveats. Do this writer change first, so every bundle
  produced from then on can be published.
- **Phase B:** `binned_scatter`, `group_trend`, private-source plus
  `--public-bundle` matching (§6.1).
- **Phase C:** legacy tier (§10); `attest-permissions` sidecar only if a
  bundle that can't be re-run needs to be published (§6.4).

Phase A technical acceptance requires the synthetic cases, Phase-1
results acceptance (`coclab-ff6fp.25`) and one
real bundle with nonempty `findings`, resolved parameters and portable
permission evidence. Use an augmented-MSA shelter study for case 11.
The frozen 99% example remains a test fixture because of the source gaps
recorded in `coclab-ff6fp.24` and HF-Analysis `hfa-4h2`.

Case 11 passed under `coclab-results-publication-qwqse.9`. The approved
same-year finding and verdict mapping were rendered from a verified
bundle with a matching recipe lock. The scratch site used a loopback URL.
See the [acceptance record](results-phase-1-acceptance.md#decisions-before-publication).

The owner accepted this local verification for Phase A. HF-Publish retains
responsibility for permanent evidence links, final rights review and
verification of the exact distribution package under `hfpub-pqe`.
Publication and deployment require separate owner approval.

## 14. Non-goals

- Choosing, configuring, or deploying a static site generator.
- Uploading bundles to Zenodo or a GitHub release. Publish only checks the
  hashes it is given.
- Any server-side query or API. The live query interface is a separate
  project. It should consume the same packages and `provenance.json`.
- Intake of user-requested questions. Requests become new recipes and
  publications through the normal workflow.
- Free-text or hand-tuned verdicts for recipe-tier findings.

## 15. Acceptance criteria

Each is a test using synthetic bundles (built with the existing bundle test
fixtures) unless noted.

1. Three bundles from one synthetic recipe, with data producing
   `supports_claim`, `no_meaningful_effect`, and `inconclusive`, all publish
   with the same command and the same `publication.yaml` except
   `bundle`/`change_note`. All three have the same output structure and
   required context.
2. The inconclusive package renders `compatible_with` in frontmatter and in
   the generated "How sure are we?" text.
3. A finding with `robustness: fragile` gets `headline_verdict: mixed` and lists
   the disagreeing variants.
4. Each §7 precondition has a test that triggers it and asserts nothing was
   written to `--dest`.
5. A narrative containing a hand-typed `0.43` warns, and fails under
   `--strict`.
6. An identified outcome source with unknown terms records assumed
   permission without requiring a flag.
7. Republishing with a different verdict and no `change_note` fails. With a
   note, it appends exactly one history entry and keeps the previous entries
   in order with their original values.
8. Every reported result number in `index.md` or a figure has a provenance
   address that resolves against the cited public bundle. A test
   re-resolves the placeholders and automatically generated report values.
9. `estimate_plot` SVG and its CSV agree, and the SVG `<desc>` contains the
   estimate, the CI, and the verdict zone.
10. Adding `public_verdict` to a locked recipe yields
    a modified lock status with only `findings` listed. A recipe with the
    field absent retains its previous lock hash.
11. Real data, not required to pass any particular verdict: one publication
    from the shelter-capacity bundle renders end to end into a scratch site
    directory.
12. A missing permission record blocks an otherwise readable aggregate.
    Restricted data and data without lineage stay outside Markdown, SVG, CSV and
    provenance, including error text and redacted annotation details.
13. A complete base with an unavailable variant can publish. Its page
    preserves the reason and marks the variant unavailable. An ambiguous
    variant stops publication.
14. A retraction with withdrawn permissions publishes from the current
    release record and removes the old numerical assets and bundle link
    from the public package. A failed replace leaves the previous version
    readable. Concurrent publishes preserve a single ordered history.
15. `publish-check`, `publish --dry-run` and `publish` agree on checks
    for the same destination state. Supersession cycles and path escapes
    are refused.
16. The legacy `--allow-unknown-aggregates` flag cannot bypass a restriction.
17. `permissions.json` is in the manifest. Editing one status in it makes
    integrity verification fail, and publish refuses.
18. A format-1.0 bundle (no `permissions.json`) is refused with the re-run
    message. The same recipe re-run at format 1.1 publishes, and its
    `lock_status` is unchanged.
19. Public and written dispositions agree with their recorded decisions.
20. An optional citation gap is visible. A known mandatory notice that
    cannot be supplied blocks the affected distribution.

## Required package audit

Run `hhplab results audit-package <dir> --json` on the **final public
directory** after assembling bundles, comparison tables and side files.
Require a zero exit and a passing report before release. Repeat after
any table changes. Bundle verification alone cannot check side files.

The audit inventories CSV and Parquet columns recursively. Each file
reports its scope, structural fields, measures grouped by source,
redistribution terms and unmapped columns. Apply §6.1 to identified
sources. Investigate unmapped fields and
unreadable tables before releasing. Exclude restricted values, including
original and reconstructable ZORI observations. Review free text, charts
and other formats separately.

For a strict finding's `data/research-coefficients.csv` and
`data/research-fit.csv`, the audit binds the validated statistics to
`results/regression_estimates.parquet` and `results/regression_fit.parquet`,
respectively. Each aggregate file row carries an `artifact_use` object with
`use` set to `model_outputs`, the exact `source_table` path, the public CSV's
`sha256` and the sorted `assumed_sources` from the included strict parent.
An empty list records a grant without assumptions. Statistical fields remain
in `non_measure_columns`. The row has empty `columns_by_source` and
`permission_assumptions` and null `terms` because those fields describe
source observations. The model grant cannot authorize their redistribution.

The December 27, 2026 owner decision for `zori` and `zillow/zori` allows
independent summaries, regression results and intervals, narrative findings
and figures, including downloadable summary and estimate tables. Required
credit is **ZORI Data Provided by Zillow Group**. The decision applies only
when underlying observations cannot be recovered, including by combining
files. Source rows, transformed observation tables and membership files
stay private. The decision records the owner's review of Zillow's terms.
It leaves other sources' restrictions and historical permissions intact.

Keep the JSON result with the verification evidence. The table digest
binds the sorted relative paths and file contents. It excludes the JSON
receipt itself. A matching digest alone cannot certify publication rights.

For a Backing Note citation index, the audit checks the seven reference
fields, selectors and digest syntax. It binds the CSV bytes to public
evidence for the named investigation and revision in the note sidecar and
to the independently reviewed table digest supplied with `--column-map`.
The `citation_index` report counts these references. Checking original
methods, source rows and values against their catalogs remains a separate
review when those inputs are outside the package.

If a study uses local names for derived columns, review the preparation code
and each source before supplying an independent JSON file with
`--column-map PATH`. Use the initial audit's `audited_tables_sha256` and
a `rules` array. Each rule lists exact relative `paths`, unmapped `columns`
and their source `inputs` using known measure column names. For example,
a local unsheltered rate depends on both `pit_unsheltered` and `population`.
Each rule applies to every listed column in every listed file. Record all
contributors. The reviewer is responsible for the accuracy of these links.
The auditor rejects changes to the table digest, unused rules and attempts
to override recognized fields. It checks the usual permissions for each
source and records the mapping file's SHA-256. Preserve that file with the
audit. Never use an unreviewed map supplied by the package.

## Package data tiers

### Backing Notes

List `backing_notes` in display order in `publication.yaml`. Several notes
may cite the same result through `finding`. Each needs a distinct Markdown
path and a stable `note_id` unique within the package, even across revisions.
Omitting `note_id` uses the cited finding ID. In the Markdown frontmatter,
`finding` identifies the **note**. The positive note revision and ordered
`investigations` list must agree with the declaration.

The published package includes each Markdown revision at
`backing-notes/<note_id>/r<revision>.md` with a matching JSON investigation
record alongside it. List attachments with a SHA-256 digest and
`permission: public`. Supported files are
CSV, SVG, PNG, JPEG and WebP. Each attachment is copied into the note's
asset directory. Link it from the authored Markdown as `[label](assets/filename)`.
Unlisted files are never copied. The package inventory hashes the note and
all attachments, and package verification checks the frontmatter identity,
investigation list and every byte digest. A correction uses a new revision
and remains a separate immutable package asset.

Each `id@revision` must occur once per note with one matching
`investigation_records` entry in the same order. To reuse an investigation
across notes or findings, pin the same revision and identical record everywhere
in the package. A result reference in a shared record keeps its original
cited finding.

A regular pinned investigation identifies its method, software versions,
hashed replay inputs, and result references or public evidence attachments. A
result reference names the recipe, run and manifest digest, finding, variant,
table, exact row selector and canonical row digest. The publisher resolves it
against the verified bundle and rejects missing, ambiguous or stale rows.
Each evidence attachment must match an explicit public asset declaration and
its source-file digest. Replay inputs name relative paths in the verified
bundle inventory and must match its SHA-256 values.

For preliminary work with no material bearing on the result, give a short
account in the Markdown body. Its sole investigation record must contain
exactly `id`, `revision`, `kind: preliminary` and a nonblank `method`.
This note has no attachments and uses the publication's existing bundle.
The two notes below describe different questions about one synthetic result.

```yaml
backing_notes:
  - finding: site-growth
    path: notes/coverage.md
    revision: 1
    investigations: [scout@1]
    assets: []
    investigation_records:
      - id: scout
        revision: 1
        kind: preliminary
        method: Checked whether earlier site logs cover the same months.
  - finding: site-growth
    note_id: alternate-units
    path: notes/units.md
    revision: 1
    investigations: [units@1]
    assets: []
    investigation_records:
      - id: units
        revision: 1
        kind: preliminary
        method: Checked whether the logs distinguish visits from visitors.
```

The first file, `notes/coverage.md`, uses the default note ID.

```markdown
---
schema: hhp-backing-notes/v1
finding: site-growth
revision: 1
investigations: [scout@1]
status: draft
---

# Initial scan

We checked whether earlier logs could extend the series. Those logs
cover only summer months, so we kept the original full-year window.
```

The publisher hashes preliminary notes and their sidecars like any other
note. The package reader verifies those bytes and the recorded references.
Resolving selectors and replay inputs against source data requires the
verified bundle at render time. Historical single-note packages retain
their existing layout.

For example, a shelter investigation can pin its prepared panel, the
membership file `samples/subst_fd@base.parquet` and the coefficient table.
The publisher checks each reference against the public bundle. A panel or
sample Parquet reference needs strict inclusion and reviewed row-level
permission from every contributing source, in addition to the aggregate
checks in §6. The note records these references and digests without
copying the underlying rows into its assets.

If an older bundle lacks row-level sample lineage, preserve the original
archive and regenerate from verified inputs. Compare membership, estimates
and findings before updating the manifest and file digests in a new draft.
Increment the revision of each changed investigation and its containing note.
Keep unchanged investigation revisions pinned. Run `results publish-check`
against the new bundle, then exercise the publisher and `results publish-index`
in a fresh local destination.

The source note and each attachment still require review for redistribution.
Keep private inputs out of the source publication directory. Recipe bundle
references resolve findings, variants and figures under the existing
permission checks.
Descriptive or simulation results require pinned investigation records and
explicitly permitted, hashed evidence attachments.

### Source inventories

HHP-Lab builds inventories from supplied evidence and checks the tables in
an expanded package. HF-Analysis identifies the exact inputs used by each
study and supplies evidence for their acquisition. HF-Publish checks that
every source cited in the release README appears in the inventory, links
the readable table, and retains the audit receipt for the exact candidate.
Passing the toolkit checks alone does not approve a release.

Every release package separates its files into three data tiers. Use the
same permission policy (§6.1) across tiers.

### Always ship: study-owned data

Ship the study's own curation and eligibility records, analysis panels, results
bundles, and scripts needed to produce the published tables and figures. Limit
analysis panels to the columns used by the models and reader-facing tables,
plus identifiers, dispositions, flags, and per-row source references. Include
these files so a reader can replay from the prepared study inputs without
rebuilding them from upstream sources.

### Public source records

For every exact public input file, include its publisher, source URL, release or
vintage, access date, SHA-256, any known archive snapshot URL, terms link, and
redistribution status. Generate the inventory from the release manifest's
`inputs.source_manifests` and the HHP-Lab source registry:

```sh
hhplab results sources record \
  --manifest /path/to/release_manifest.json \
  --registry /path/to/source_registry.parquet \
  --output-dir /path/to/package \
  --json
```

The command writes `external-sources.json` and `external-sources.md`. Each
entry under `inputs.source_manifests` can supply `source_files` or `inputs`
keyed by file ID, with a `path` and lowercase `sha256` for each file.
The source registry records acquisition in `download_date` or `downloaded_at`
when supplied by the downloader. Its `ingested_at` field dates registration.
The results run ledger records analysis events and locks. Conflicting
publisher, vintage, access or rights evidence requires review even when the
file hashes agree.

A raw input binds to a registry source by exact SHA-256. A derived input is linked to
an upstream registry record only after the local derived file matches its
manifest SHA-256. For Parquet files with a single recorded raw download, the
embedded raw SHA-256 and any recorded download URL must match the registry.
The embedded download time identifies the acquisition used for that file.
Without a recorded raw digest, registry history for the curated path must
identify one upstream source. A path alone never selects among revisions.

For a prepared Parquet table with several upstream downloads, list the
table SHA-256 in each upstream registry entry's `row_source_tables`.
Each input row must carry its source hash or comma-separated hashes in
`raw_sha256`. The set across the table must match the declared sources
exactly. Each source must also have a separate inventory record.

For anonymous BLS county LAUS requests, include `requires_post: true`,
`source_id` (`bls/laus`), `endpoint`, `request` and `retrieved_at` on the
response manifest entry. Save its adjacent `.meta.json` receipt and
register the exact response hash, `receipt_sha256` and `downloaded_at`.
The inventory checks the series IDs, endpoint, response status, timestamp
and receipt before recording the POST body. Only the four anonymous
fields `seriesid`, `startyear`, `endyear` and `annualaverage` are supported.
The fetch command replays the request and checks the response bytes.

For the HUD CoC ArcGIS snapshot, set `requires_specific_query` to true
and point `request_path` at the saved query. Keep the snapshot's
`manifest.json` beside `response.ndjson`. The inventory verifies the
fixed public query, page counts, date and response hash. Fetch replays
the recorded number of 50-feature pages with successive offsets and
compares the sorted-key NDJSON digest before writing a file.

Copy `external-sources.json` to a private replay directory before running
its acquisition commands there. Each command fetches
the source and compares its bytes with the recorded digest. A mismatch reports
the expected and actual hashes, explains that the source may have been revised
or moved, and does not write the mismatched bytes to the requested output path.

### Missing historical download dates

Keep the original date when known. A successful `results sources fetch`
writes a UTC receipt beside the verified file as `<filename>.receipt.json`.
For a source missing its original date, the publication standard accepts
the verified re-download date when the exact publisher URL and file SHA-256
match. Pass the receipt to a new inventory build. Repeat `--receipt` for
additional sources. Keep each downloaded file beside its receipt.

```sh
hhplab results sources record \
  --manifest /path/to/release_manifest.json \
  --registry /path/to/source_registry.parquet \
  --receipt /path/to/sources/list1_2023.xlsx.receipt.json \
  --output-dir /path/to/new-inventory --json
```

The inventory rechecks the bytes, source identifier, URL and recorded digest.
It labels recovered dates with `access_date_basis: verified_redownload`
and preserves the timestamp in `verified_retrieved_at`. Receipts are local
evidence. Review their origin before accepting a package. Neither the original
registry nor the results ledger is rewritten. A local checksum check alone
cannot recover an acquisition date. Identical selected rows, a matching ZIP
contents digest or a successful model replay cannot replace a file hash match.

### Restricted source records

Do not include a restricted upstream file or derived values that its terms
restrict. Record the same source details and status as for a public source, but
keep the file out of the release assets. Give readers a bring-your-own-copy
check for local replay inputs:

```sh
hhplab results sources verify-local \
  --record /path/to/external-sources.json \
  --record-id '<record id>' \
  --file /path/to/reader-owned-source \
  --finding '<affected finding id>' \
  --json
```

The local file must match the recorded SHA-256. The command reports the supplied
finding IDs as dependent on that reader-owned source. The record does not infer
which findings are affected: callers must identify them from the release's
replay steps. Optional mirroring of a permitted public raw file is a separate
release choice; it does not change the source record or its hash.

The inventory exits nonzero and reports `incomplete` when no source files are
listed, a registry match is missing or ambiguous, required source metadata is
absent or file verification fails. Read `incomplete_reasons` even when
`unresolved_input_count` is zero. A matched source can still lack required
evidence. Keep the unresolved input paths and hashes in
the review record and resolve them before describing the package as complete.
Public records use relative paths or basenames only; machine-local absolute
paths must not be published.
