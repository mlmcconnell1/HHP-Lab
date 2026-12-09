# Augmented MSA study areas: initial geography and eligibility policy

## Decision

The initial augmented-area roster is a **service-area geography** anchored to
an official Census MSA. Describe each area as an anchor-linked CoC service
area. The selected CoC union can cover part of the MSA and can extend beyond
its boundary.

For the initial release (`augmented_msa_v1`):

1. Discover every 2023 Census MSA with 2020 Census population of at least
   1,000,000, and retain every anchor in the frozen 99% overlap benchmark
   roster, including reference cohorts regardless of later outcome-analysis
   acceptance.
2. A CoC whose frozen B2024 name contains, case-insensitively, `Balance of` or `Statewide` is a
   broad-scope CoC and requires at least 99% of its 2020 block-population
   denominator inside the anchor MSA. This includes Balance of Commonwealth.
   All other local/regional CoCs require at least 80% containment. These are
   **CoC containment** cutoffs. MSA coverage is measured and reported
   separately.
3. Keep anchors with low or zero selected-CoC coverage in the discoverable
   roster. Report the observed MSA coverage and mark low reach or no eligible
   member clearly. Label every record as an anchor-linked service area.
4. Freeze the CBSA anchor, selected CoC IDs, rules, and source fingerprints in
   each version. Give each area a distinct ID, `augmented-<CBSA>` (for example,
   `augmented-19740`), and store the CBSA separately as `anchor_cbsa`.
5. Keep a 90% local/regional CoC containment run as the prespecified
sensitivity. Freeze membership independently of outcomes, fit, and available
outcome counts.

The 80% release rule preserves regional service areas whose boundary captures
most of its own population inside an MSA, including service areas with low MSA
coverage. The separate 99% rule for statewide/BoS labels limits spillover from
broad service territories. Coverage remains a visible diagnostic. Roster
inclusion follows the specified containment rules.

## Frozen input and sensitivity results

The calculation uses the existing 2020 block-population MSA–CoC crosswalk,
2023 Census MSA universe, and B2024 CoC polygons. The crosswalk uses 2020
Decennial PL population, Census MSA definitions effective in 2023, county
vintage 2023, and CoC boundary vintage 2024. Input fingerprints:

| Input | SHA-256 |
|---|---|
| `data/curated/xwalks/msa_coc_xwalk__N2020@B2024xMcensus_msa_2023xC2023xK2020__basis-block_population.parquet` | `f1a75efbf105b0defaf142f58b550ec5969292364eaa7118903912da574e1cbb` |
| `data/curated/metro/metro_universe__census_msa_2023.parquet` | `5e72e881627d19f447c73766808b3d0631d84b7faeb606e9e9ea7211f38932ff` |
| `data/curated/coc_boundaries/coc__B2024.parquet` | `93eec38a508d5faf9589edded506613851a14dd0112025314e5359e468f9d6ac` |

There are 64 anchors in the frozen 99% benchmark roster. The 2020 population
screen contains 57 MSAs with at least one million residents, with 11 anchors
shared between those two sets. Their union contains 110 anchors. With the
initial rule, 108 have one or more candidate CoCs. Two remain visible with no
eligible member. The 80% scenario selects 197 anchor–CoC memberships across
those anchors. The 90% sensitivity selects 195. Neither scenario has a CoC
qualifying for more than one anchor in these frozen inputs.

| Local/regional CoC containment | Anchors retained | Anchors with ≥1 selected CoC | Memberships | Anchors with <80% MSA coverage |
|---:|---:|---:|---:|---:|
| 80% (release) | 110 | 108 | 197 | 19 |
| 90% (sensitivity) | 110 | 107 | 195 | 19 |

The comparison holds the broad-CoC cutoff at 99% in both runs. These counts
describe geographic candidates. Outcome readiness is assessed separately. An
anchor with zero selected CoCs stays visible with a `no_eligible_coc` status. The benchmark
roster is the existing `threshold=0.99` eligible set in
`/home/matt/HHP-Output/msa_coc_overlap_sites_2024`. Retain that roster as a
separate comparator alongside the augmented rule.

### Coverage fields

For each anchor, report at least:

- `anchor_msa_population`: the fixed 2020 Census block-population denominator
  for the official MSA,
- `included_population_in_anchor`: de-duplicated 2020 population inside the
  anchor and the selected CoC union,
- `anchor_coverage_share = included_population_in_anchor /
  anchor_msa_population`,
- `study_area_population`: de-duplicated 2020 population in the union of the
  selected CoC territories,
- `study_area_population_outside_anchor`: selected-union population outside
  the anchor MSA,
- `outside_anchor_share = study_area_population_outside_anchor /
  study_area_population`,
- `uncovered_anchor_population` and `uncovered_anchor_share`.

The first coverage share answers “what share of MSA residents are included?”
The outside-anchor share answers “what share of the service area lies beyond
the MSA?” They have different denominators and must be reported separately. Compute
union-based quantities after dissolving selected polygons or deduplicating
population blocks. Exclude duplicate block population from union totals. Retain unrounded values
for rule evaluation and round only in display tables.

## Material cases

The table uses 2020 block population and the frozen MSA/CoC inputs above.
“Anchor coverage” is the share of MSA population in selected CoCs. Containment
is the share of a selected CoC's population inside that MSA.

| Anchor (CBSA) | 80% release members | Anchor coverage | 90% sensitivity | Decision note |
|---|---|---:|---|---|
| Denver–Aurora–Centennial, CO (`19740`) | CO-503 Metropolitan Denver CoC | 98.02% | Same | CO-503 containment is 90.08%, with 9.92% of its population outside the MSA. Keep the whole service area and show both figures. |
| Buffalo–Cheektowaga, NY (`15380`) | NY-508 | 99.98% | None | NY-508 containment is 89.22%, so it is admitted at 80% and falls just below the 90% sensitivity cutoff. |
| Atlanta–Sandy Springs–Roswell, GA (`12060`) | GA-500, GA-502, GA-506, GA-508 | 42.58% | Same | Four local CoCs are fully contained, with 57.42% of MSA residents outside the selected union. Retain it as a low-reach, Atlanta-anchored service area. |
| Boston–Cambridge–Newton, MA–NH (`14460`) | MA-500, MA-502, MA-509, MA-511, MA-516 | 90.91% | Same | MA-516 is identified as Massachusetts Balance of State and clears the 99% containment rule in this fixed crosswalk. Preserve its broad-territory label in the membership record. |

Atlanta demonstrates that a CoC match can leave much of an MSA uncovered. The
default inclusion retains it for discoverability and future
completeness review. An analysis may define a coverage-based estimand before
looking at outcomes and record any exclusion as a scoped analytic choice.

## Membership resolution and geometry

- Treat CBSA anchor IDs and study-area IDs as separate keys. The CBSA stays
  stable as the anchor. The versioned study-area ID identifies the frozen CoC
  union. Use the augmented area ID wherever a study-area key is required.
- Test candidate CoCs against all anchors first. A CoC that qualifies for
  multiple anchors is a competing claim. Hold every affected augmented area
  for review until the geographic conflict is resolved, and record the claims
  and disposition in the membership artifact. The frozen inputs used here
  produce no competing claims under either scenario.
- Preserve each CoC's complete source geometry. Multipart features and gaps
  remain as published. Do not bridge gaps or add convex hulls. A selected
  territory may cross state lines or contain disconnected components. Report
  component count and contiguity diagnostics. These geometries represent CoC
  service territories anchored to Census boundaries.
- Do not allocate PIT or HIC counts by population, area, or the fraction of a
  CoC inside an MSA. A geography match describes spatial overlap. Count
  comparability and eligibility for a particular analysis require separate
  decisions with dated evidence.

## Approved release and reuse

The approved geography is `augmented_msa_v1`, materialized on 2026-12-01.
It contains 110 anchor records, including two with no eligible CoC: Hartford,
CT (`25540`) and San Juan-Bayamón-Caguas, PR (`41980`). The release roster,
membership lookup, coverage measures, geometry audit, county crosswalk, and
input fingerprints are in
`~/HHP-Output/augmented-msa-v1-20261201/roster/`. The
`augmented_msa_roster_v1.parquet` artifact is the study-area-to-MSA lookup:
use `area_id` as the study-area key and `anchor_cbsa` as its official MSA
anchor; `augmented_msa_memberships_v1.parquet` lists the included CoCs.
The frozen 64-anchor, 99% overlap benchmark remains a separate comparator.

Population coverage is the share of each official MSA's fixed 2020 block
population inside the selected CoC union. PIT and HIC completeness depends
on the observations available from every selected CoC. In the release,
98 areas have matched unemployment
controls and 107 have 2025 PEP population. The control readiness and coverage
artifacts give area-level details. Missing controls and counts remain null.
PIT and HIC totals describe the full CoC reporting scope.

The release count-curation ledger preserves 542 accepted historical pairs,
adds nine accepted pairs for Denver, Buffalo, and Houston, records 853 held
pairs, and classifies 246 pairs as unavailable: 216 are COVID-period pairs
masked by the study design and 30 belong to Hartford and San Juan, which have
no selected CoCs. It supplies a 110-area by 16-year 2010–2025 panel. Held
rows retain explicit reasons and are not silently imputed. The count-curation
artifact is `recipes/site-inputs/augmented-msa/count-curation.json`; release
panel and pair ledgers are under
`~/HHP-Output/augmented-msa-v1-20261201/recipe-inputs-release/`.
Curated observations retain source/scope flags and curation dispositions.
These decisions support the two reviewed pilot designs; they do not certify
all historical CoC reporting scopes as comparable.

The [December 2026 reporting-scope review](augmented-msa-reporting-scope-review.md)
records the later curation of 277 pairs with complete PIT and HIC. It includes
the documented reporting changes and the questions still open for joint review.

The current county-control release is under
`~/HHP-Output/augmented-msa-v1-20261201/controls-w5/`, built from the
`roster-w5/` roster (the release roster plus Tucson's whole-county Pima
support). It uses county population from January PEP estimates, USDA ERS
republications of BLS LAUS county history, the BLS county API snapshot,
FRED-hosted BLS LAUS series for the reviewed Manatee/Sarasota and North Port
corrections, a BLS LAUS API supplement retrieved December 5, 2026, and BLS
LAUS state flat files dated December 2, 2026. The two new supplements fill
2024 annual and matched 2024–25 periods for 347 counties without changing any
existing value; `scripts/build_augmented_msa_controls.py` accepts repeated
`--laus-supplement` arguments and rejects overlapping county periods. Only
Bridgeport's Connecticut counties remain without 2024 values, because BLS
replaced Connecticut counties with planning regions that do not map onto them.
The earlier `controls-release/` is kept unchanged. Census supplies
population inputs only. Rent uses prior-year ZORI with fixed-composition
county weights. The exact source files and SHA-256 fingerprints are in
`controls-release/source_manifest.json`. Matched 2024–25 unemployment omits
October in both years and requires all contributing counties to have the
other 11 months; annual M13 controls are used for earlier endpoints. ZORI is
reported only for complete calendar years and when its fixed support covers
at least 90% of weighted population. No control is a substitute for an
observed PIT/HIC count.

### Recipe invocation

Use the repository example `recipes/examples/augmented-msa-panel-2024-2025.yaml`
as the executable template. From the repository root, preflight and build it
with:

```sh
hhplab build recipe-preflight --recipe recipes/examples/augmented-msa-panel-2024-2025.yaml --json
hhplab build recipe --recipe recipes/examples/augmented-msa-panel-2024-2025.yaml --json
```

The example pins the panel path, `roster_version: augmented_msa_v1`, area IDs,
years, and required measures. For another analysis, copy the spec and change
the declared area IDs, year range, and required measures; keep the versioned
roster and source paths pinned. Preserve `area_id` for identity resampling.
Record the roster version, CBSA anchor, selected CoC IDs, source fingerprints,
rule parameters, coverage fields, and analysis-specific exclusions in output
provenance. Use the membership and coverage parquet files as the full lookup,
rather than reconstructing membership from names.

Use an augmented service area when the estimand is a reproducible, broad
regional service territory anchored to an MSA and the full CoC count is the
observation. Keep an official MSA definition for Census/MSA comparisons or
when the question is explicitly about residents inside the MSA. Keep a
provider's native metro index when its operational market is the intended
unit. Use a policy or HUD reporting jurisdiction when program authority or
counting responsibility defines the estimand. Use a fixed replication cohort
when the priority is identical geography across years and changing coverage
would alter the comparison. State that choice before examining outcomes and
report the exact included IDs. The 80% roster is the release; the 90% local
CoC run is a prespecified sensitivity, not a data-dependent replacement.

### Verified pilot results

The shelter pilot's final package is
`~/HHP-Output/augmented-msa-v1-20261201/shelter-pilot-release/`. Its
`coefficient_comparison.csv` contains all 20 model fits; all 20 Results V2
bundles passed integrity and replay checks. This `subst_fd` model estimates
the association between change in unsheltered PIT counts and change in
year-round shelter beds per 100 beds, adjusting for changes in population
and unemployment and outcome-year fixed effects, with standard errors
clustered by geography. The 2024–25 pair uses January–September and
November–December in each year; earlier endpoints use annual M13
unemployment. Manchester–Nashua (`31700`) and Bridgeport (`14860`) remain
outside the shelter study sample.

| Fit | N | Areas | Unsheltered-count change per 100 beds | 95% CI |
|---|---:|---:|---:|---:|
| 99% benchmark, all | 542 | 56 | 5.90 | [−8.53, 20.32] |
| Augmented, common with benchmark | 542 | 56 | 6.40 | [−7.83, 20.62] |
| Augmented, all | 551 | 59 | 8.57 | [−2.55, 19.70] |
| 99% benchmark, lagged | 420 | 53 | 8.88 | [−2.19, 19.95] |
| Augmented, common lagged | 420 | 53 | 9.00 | [−2.05, 20.05] |
| Augmented, all lagged | 426 | 56 | −4.78 | [−26.71, 17.15] |
| Augmented lagged, omit Denver | 424 | 55 | 8.69 | [−2.74, 20.12] |

Every reported 95% interval includes zero. The full release README links the
coverage and coefficient tables, describes the flagged and large-bed-change
sensitivity fits, and gives the pinned replay command and source hashes.

The December 5 rerun after pair recovery is
`~/HHP-Output/augmented-msa-v1-20261201/shelter-pilot-w5/`, built from
`recipe-inputs-w5/`. It has 889 eligible pairs in 97 areas and 670 lag
triplets in 90 areas, compared with 791 pairs and 600 triplets in the
December 2 package; all 37 bundles passed verification. Its estimates have not
yet been reviewed and are not reported here. The
[coverage matrix](augmented-msa-coverage-matrix.md) gives per-area counts.

### Sheltered-count comparison (exploratory, December 8)

A second outcome compares year-round bed changes with changes in the sheltered
PIT count, with 2021 still masked. Sheltered counts come from shelter records
and are reported every year, so the ledger's `sheltered_disposition` keeps pairs
held only for unsheltered reasons, after rerunning the boundary and scope
screens. `hhplab/sources/augmented_msa_sheltered.py` then applies three
sheltered-specific rules:
- A sheltered count above 110% of year-round beds gets a caution flag, because
  the count includes seasonal, overflow and motel capacity that year-round beds
  omit.
- A repeated sheltered count is held.
- A sheltered change far out of line with the bed change is held until reviewed.

The reviewed decisions are in
`recipes/site-inputs/augmented-msa/sheltered-count-curation.json`.

The rebuild in `recipe-inputs-sheltered2/` gives 1,119 eligible pairs in 106
areas and 886 lag triplets in 103 areas. It uses the pilot model with the
sheltered change as the outcome; the figures are the change in sheltered count
per 100 more year-round beds.

| Fit | N | Same year | N | One-year lag |
|---|---:|---|---:|---|
| All accepted | 1,119 | 88.3 [80.2, 96.4] | 886 | 16.5 [9.0, 24.0] |
| Pairs also in the unsheltered sample | 882 | 89.2 [81.6, 96.8] | 660 | 14.9 [7.3, 22.6] |
| Omit sheltered counts above year-round beds | 921 | 88.9 [81.3, 96.4] | 693 | 17.1 [9.9, 24.2] |
| Omit caution and material flags | 708 | 79.9 [72.5, 87.4] | 514 | 17.8 [−7.6, 43.2] |
| Omit bed changes over 1,000 | 1,100 | 57.3 [39.9, 74.7] | 870 | 1.6 [−15.6, 18.8] |
| Omit New York and Chicago | 1,109 | 64.0 [54.6, 73.4] | 879 | 5.1 [−14.4, 24.7] |

New beds are largely filled in the year they open: every same-year interval
excludes zero, and most of each 100 beds shows up as sheltered people. The
estimate is closest to one-for-one where New York and Chicago drive it, and
about 60 per 100 beds elsewhere. The lagged association is not robust: it
disappears without the largest bed changes. These fits are exploratory and are
not yet Results V2 bundles; the script is outside the repository.

The final rent pilot package is
`~/HHP-Output/augmented-msa-v1-20261201/rent-pilot-final/`. Its strict sample
uses only accepted PIT pairs, applies all six frozen rent holdouts (six
areas, including York–Hanover), and requires complete fixed-support rent
comparisons. The primary statistic is the correlation of annual rent and
log-unsheltered-count changes after area and outcome-year fixed effects.

| Fit | N | Areas | Residual correlation (`r`) | Site-bootstrap 95% CI |
|---|---:|---:|---:|---|
| 99% benchmark, all | 218 | 48 | 0.09968 | [−0.12248, 0.33178] |
| 99% benchmark, common keys | 199 | 46 | 0.07939 | [−0.15668, 0.31736] |
| Augmented, common keys | 199 | 46 | 0.07934 | [−0.15695, 0.31722] |
| Augmented, all | 203 | 48 | 0.07993 | [−0.15006, 0.32754] |

Four Denver and Houston comparisons enter the full augmented sample beyond
the common pairs. Nineteen benchmark comparisons lack an eligible augmented
counterpart. All four primary 95% intervals include zero. In the exploratory
one-year rent lead, the full augmented correlation is 0.155 across 126 pairs
with an unadjusted 95% interval of 0.012 to 0.287. All 20 fits and 2,373 model
rows reproduced independently, including the original 218-pair benchmark
estimate and interval. The 14 recorded artifact hashes and all input hashes
matched. The final
coverage matrix shows seven complete Denver rent years and nine for Houston
across 2015–2023 prior-year ZORI; Buffalo reaches only 89.19% maximum support
coverage, below the 90% rule. See `rent-pilot-final/README.md`,
`primary_estimates.csv`, `coverage-by-msa.md`, and `manifest.json` for the
full run record.

## Limits and next review

CoC-type labels are based on the frozen B2024 names plus review of broad-scope
labels. The 80/90 thresholds define geographic matching. HUD reporting
jurisdictions and PIT/HIC accounting require separate evidence. The crosswalk
uses a single fixed 2020 resident distribution to compare 2024 CoC boundaries
with 2023 MSAs. It describes no annual historical population or service
assignment. Geometry review confirms the selected B2024 and local B2025
features have matching feature hashes. That supports reuse of precomputed
B2025 2020 tract weights where hashes match. It provides no evidence about
2025 HUD count scope. Keep the initial roster frozen. A later boundary or population
vintage requires a new version, recomputed SHA pins, a complete sensitivity
comparison, and review of changes before publishing.

## County-based controls

County allocation starts with the 2020 tract population in each selected
CoC and county. The materializer verifies the selected CoC geometry hashes
against B2024 before using the tract-mediated B2025 crosswalk. Published
administrative scope supplies whole-county weights for Denver, Buffalo and
Houston. The crosswalk retains the original estimates and the reason for
each override. For the other areas, fractional county weights assume that
the county value applies to the part of its population inside the study
area. The control support audit records excluded slivers whose combined
estimated population is below half a resident per area.

- **Population.** January population is the midpoint of the two surrounding
  July 1 county estimates. The build uses the 2000–2010 intercensal series
  for July 2009, the 2020 PEP vintage through July 2019, and the 2025 PEP
  vintage from July 2020 onward. Both July estimates must be available for
  every county with positive weight. [Census county population
  estimates](https://www.census.gov/programs-surveys/popest/data/tables.html)
- **Unemployment.** Allocate county unemployed and labor-force counts
  before summing and dividing. Use the published BLS annual average through
  2024. The pinned USDA ERS republication provides the long history, and the
  county BLS API snapshot supplies 2024 and a newer 2023 release where
  available. For the 2024–25 pair, use January–September and
  November–December in both years. Every contributing county must have both
  counts in all 11 months of both years. [BLS LAUS
  data](https://www.bls.gov/lau/tables.htm) · [USDA county-level
  data](https://www.ers.usda.gov/data-products/county-level-data-sets/county-level-data-sets-download-data)
- **Rent.** Use the existing county Zillow Observed Rent Index series and
  2015–2023 calendar-year window from the rent benchmark. A county needs all
  12 months to contribute an annual mean. Fix each area's support to counties
  with at least one complete year. Retain an annual area estimate when all
  support counties have a complete year and represent at least 90% of
  the area’s weighted population. Use fixed July 2020 vintage-2020 PEP
  county populations times the crosswalk fractions. Assign the calendar-year
  rent estimate to the following January PIT year. [Zillow research
  data](https://www.zillow.com/research/data/)

## Count safeguards, capacity sensitivities and flag levels

These rules were added on December 4, 2026. They do not change any pair disposition or primary count.

**Merger predecessors.** HUD's 2024-vintage PIT workbook reports historical counts under the successor CoC, while the annual HIC files list a predecessor separately until its merger. `recipes/site-inputs/augmented-msa/coc-merger-predecessors.csv` lists the predecessors from the workbook's "CoC Mergers" tab, resolves chains to the final successor, and adds KS-501 (Wyandotte County, merged into MO-604), which the tab omits. When a predecessor has its own HIC row before its merger year, the endpoint builder adds it to the successor's year-round bed total and marks the endpoint `hic_predecessor_auto_sum`. The build stops if a frozen-member endpoint still leaves out a predecessor that has its own HIC or PIT row, unless `HIC_PREDECESSOR_OMISSION_ALLOWLIST` in `hhplab/sources/augmented_msa_counts.py` names the case with a reason. LA-501, CA-615 and TX-625 are not in the list, because no source establishes a successor for them.

**All-columns shelter beds.** The primary exposure is year-round ES+TH+SH beds. For a gross-capacity sensitivity, `hhplab/sources/augmented_msa_audit.py` adds seasonal and overflow/voucher ES beds from HUD's 2007–2025 HIC counts-by-CoC workbook (its SHA-256 is recorded in the build provenance), summed over each endpoint's HIC source CoCs. A reviewed all-columns total in the count curation takes precedence. Every observed endpoint has a total; the 57 without one have no year-round total either. Pairs carry `first_all_columns_shelter_beds` and `last_all_columns_shelter_beds`. Matched-category values for HIC column moves are pair fields (`sensitivity_first_shelter_beds`, `sensitivity_last_shelter_beds`, `pair_sensitivity_note`), because they apply to only one comparison. The pilot reports an all-columns fit and a matched-category fit; both substitute the alternative values where they exist (see the pilot sensitivity definitions below).

**Audit flags.** The audit adds informational flags in a separate `audit_flags` column, which never enters `flags` or a sensitivity sample:
- `sheltered_pit_exceeds_year_round_beds`: sheltered PIT is more than 1.3 times year-round beds. The threshold was fixed before any estimates were examined. Accepted pairs reach it in 15 areas, most persistently Kingston (13 pairs), Trenton–Princeton (6), Oxnard–Thousand Oaks–Ventura (6) and Springfield, Massachusetts (5). In these areas year-round beds understate the shelter capacity people were counted in, so read results with the all-columns sensitivity in view.
- `repeated_unsheltered_count` and `repeated_year_round_beds`: a nonzero value equals the previous observed year's value (never bridging 2021). Each case in accepted pairs has been checked against HUD and local reports; see the scope-review doc.
- `hic_source_set_change` and `pit_source_set_change`: an accepted pair's endpoints use different source CoCs or operations, which is a cheap check for a missed predecessor sum.

**Flag levels.** Every flag has a level in `FLAG_LEVELS` or `FLAG_PREFIX_LEVELS` (`hhplab/sources/augmented_msa_flags.py`); an unknown flag stops the build with an instruction to register it.

| Level | Meaning | Examples |
| --- | --- | --- |
| info | A check was completed and adds no comparability concern. | `boundary_residual_negligible`, `county_based_membership_scope_verified`, `repeated_value_verified` |
| caution | The pair is usable, but its interpretation or capacity measure has a documented sensitivity. | `pandemic_2022_endpoint`, `pit_heavy_rain`, `hic_column_move_below_threshold`, `repeated_value_unresolved` |
| material | A reason to hold the pair: a missing or carried-forward count, an unresolved scope, or a broken comparison. | `unsheltered_count_carried_forward:<COC>:<YEAR>`, `boundary_residual_material`, `hic_column_move_over_threshold` |

Accepted pairs therefore top out at caution, and a test enforces this. Pairs and triplets carry `max_flag_level`; a triplet takes the higher level of its two pairs. Every pair touching 2022 carries `pandemic_2022_endpoint`, because the shelter system was still unwinding non-congregate placements. The pilot keeps the historical "unflagged" fits for comparability, which drop any pair with any flag, and adds "no-caution" fits (levels none and info) and "no-material" fits (none, info and caution).

**Two-year pairs.** Areas whose member CoCs count unsheltered people only every other year get a separate ledger, `augmented_msa_biennial_pair_ledger_v1.parquet`, keyed by two-year spans with both endpoints observed and no span crossing 2021. Its decisions are in `recipes/site-inputs/augmented-msa/biennial-count-curation.json`. It is never mixed into the annual ledger or the triplets. Since December 5 it keeps only spans in which at least one member lacks an observed middle-year unsheltered count. Its scope screen compares PIT source CoCs and count operations at both endpoints and HIC sources in all three years. Its boundary screen applies the annual review threshold (1% and 1 km²) to both annual steps. A span that passes these screens is held with `local_method_evidence_pending` until curation documents the unsheltered method and geography at both endpoints for each member that lacks the middle-year count.

**Pilot sensitivity definitions (December 5).**
- **Study exclusions.** These are read from `recipes/site-inputs/augmented-msa/study-exclusions.csv` (Manchester–Nashua and Bridgeport, with reasons and evidence).
- **Benchmark-common-areas-only fits.** These keep the areas whose anchor is in the eligible 99% benchmark package; they replace the old "no-new-areas" fits, which dropped only Buffalo, Denver and Houston.
- **Bed-change screens.** Two screens are reported, plus a combined fit that drops pairs flagged by either:
  - an absolute screen (change over 1,000 beds), which flags only large areas;
  - a relative screen (change over 60% of first-year year-round beds), which flags mostly small areas.
- **Substitution fits.** The all-columns and matched-category fits substitute the alternative bed change where it exists and keep primary beds otherwise, so they use the full eligible sample.
- **Skipped fits.** A fit with fewer than 10 pairs, or with a design that is rank-deficient after outcome-year effects, is skipped and listed in `skipped_fits.csv`.
