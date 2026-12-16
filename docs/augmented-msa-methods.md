# Augmented MSA study areas: initial geography and eligibility policy

## Study area maps

The atlas maps all 108 areas with a released CoC union. Of these, 98
contributed accepted adjacent-year comparisons to the same-year analysis.
Hartford and San Juan have no selected member polygons. Run from
the HHP-Lab root with the matching release manifest, frozen roster directory
and analysis bundle. Choose a new output directory for each build.

```bash
uv run python -m scripts.build_augmented_msa_atlas \
  --panel "$BUNDLE/panels/cbsa.parquet" \
  --release "$RELEASE/release_manifest.json" --roster "$ROSTER" \
  --output "$ATLAS" --json
```

The builder checks the sorted area IDs against the accepted sample and checks
roster tables, CoC polygons, county polygons and MSA membership against the
release hashes. It reads county names from the local TIGER/Line archive
`data/raw/tiger/2020/counties/tl_2020_us_county.zip` and records that file's
hash alongside the other inputs. Only area IDs come from the analysis panel.
The builder verifies the full area panel and pair ledger in the release's
`recipe-inputs` directory and checks the accepted set against the analysis IDs.

Manifest version 2 records `area_count`, `annual_sample_count` and
`count_window_years`. Each map entry carries `in_annual_sample`,
`observed_unsheltered_years`, `biennial_coverage` and the display-ready
`footnote`. HHP-Lab uses the last four consecutive release years (2022–2025
here). It flags biennial coverage only when the area's released PIT status
is observed in exactly the first and third or second and fourth years.
These are complete area observations. A member may count more frequently,
and accepting a two-year comparison still requires a separate review.
The pattern can change over time. Austin, Seattle and Yuba City have recent
biennial coverage and earlier accepted annual comparisons.

Open `index.html` locally or pass the absolute output directory to HF-Site
with `HF_SITE_ATLAS_DIR="$ATLAS" pnpm build` in that repository. Keep
`manifest.json`, both shared assets and the 109 HTML files together. The
site uses the notes from this manifest for the state directory.

The blue outline follows the released FY2024 CoC union. The dashed line
follows 2023 MSA membership dissolved from 2020 county boundaries.
For Bridgeport, the builder reads the 2023 planning-region outline from
`data/curated/msa/msa_boundaries__census_msa_2023.parquet` and records its
hash. It labels the historical counties separately because their boundaries
do not align with the planning regions.
Maps use a local equal-area projection and simplify lines for screen display.
County detail includes all anchor counties, counties retained by the control
support audit and reviewed exceptions. The audit omits tiny border overlaps
only when their combined allocation rounds to zero residents in that area.
A county's assigned population share can
differ from its visible overlap. The Manchester–Nashua note separately
reports its documented municipal footprint. The initial Honolulu view
focuses on Oʻahu. For analysis, use the full-resolution release geometry and
reviewed crosswalk.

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
unemployment. Bridgeport (`14860`) remains outside the shelter study sample. Manchester–Nashua (`31700`) is included for its documented 11-municipality reporting footprint with controls aligned to that support; the 74.1% documented footprint and 100% B2024 mapped coverage remain separate published fields.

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
| Omit excess-occupancy or non-year-round capacity flags | 921 | 88.9 [81.3, 96.4] | 693 | 17.1 [9.9, 24.2] |
| Omit caution and material flags | 708 | 79.9 [72.5, 87.4] | 514 | 17.8 [−7.6, 43.2] |
| Omit bed changes over 1,000 | 1,100 | 57.3 [39.9, 74.7] | 870 | 1.6 [−15.6, 18.8] |
| Omit New York and Chicago | 1,109 | 64.0 [54.6, 73.4] | 879 | 5.1 [−14.4, 24.7] |

New beds are largely filled in the year they open: every same-year interval
excludes zero, and most of each 100 beds shows up as sheltered people. The
estimate is closest to one-for-one where New York and Chicago drive it, and
about 60 per 100 beds elsewhere. The lagged association is not robust: it
disappears without the largest bed changes.

The annual shelter study now runs in HF-Analysis. The command below replays
the later sheltered candidate. The December 8 table above used earlier
inputs in `recipe-inputs-sheltered2/`. Activate the isolated environment in
the HF-Analysis README and adjust the checkout and input paths as needed.

```sh
A="$HOME/Source/HF-Analysis"
E="$HOME/HHP-Output/sheltered-publication-eSaJDfqj/release"
O=$(mktemp -d "$HOME/HHP-Output/sheltered-replay-XXXXXXXX") || exit 1
src="$E/source"
out="$O/sheltered-pilot"
export PYTHONPATH="$A"
python -m shared.augmented_msa_shelter_pilot \
  --study-root "$A/shared" --input-dir "$src" \
  --benchmark-panel "$src/benchmark_pairs.parquet" \
  --benchmark-accepted "$src/benchmark_accepted_pairs.csv" \
  --outcome sheltered --public --output-dir "$out"
```

`--study-root` locates the study-exclusion file. Sheltered curation is already
represented in the prepared inputs. See `studies/sheltered/README.md` for
bundle verification and downstream analysis. The December 8 exploratory
estimates above used normal critical values. Results V2 uses clustered CR1
standard errors and Student's t critical values, so its intervals are
slightly wider.

For historical source retrieval, HHP-Lab commit
`ebbe741d964be3377c5a70b74bac47cbffd91d79` contains the superseded runner
and its direct tests. From an HHP-Lab checkout, retrieve them with
`git show ebbe741:scripts/run_augmented_msa_shelter_pilot.py`,
`git show ebbe741:tests/test_run_augmented_msa_shelter_pilot.py`, and
`git show ebbe741:tests/test_augmented_msa_counts.py`. HF-Analysis keeps the
cohort and lag tests under `verification/`. HHP-Lab still tests the source
ledger and retains its default curation files for existing callers.

The capacity screen uses the ledger flags `sheltered_exceeds_year_round_beds`
and `sheltered_non_year_round_capacity` on either pair in a triplet.
For the 1,000-bed screen, test only the exposure used by the fit, which is
the prior pair's bed change for a lagged fit. Apply first-year exclusions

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
administrative scope supplies whole-county weights for Denver, Buffalo,
Houston, Tucson, Naples and North Port. The crosswalk retains the original
estimates and the reason for each override. Fractional weights assume the
county value applies to the part of its population inside the study area.
The control support audit records excluded slivers whose combined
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
  available. For 2023–25 and 2024–25, use January–September and
  November–December in both endpoint years. Every contributing county must
  have both counts in all 11 months of both years. [BLS LAUS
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

### December 12 boundary review

Of the 22 two-year comparisons flagged in wave 5, ten 2023–25 spans
cleared the missing-map check when the panel supplied the verified
2024–25 geometry hashes. For the other twelve, the
[annual residual table](../recipes/site-inputs/augmented-msa/biennial-boundary-residuals.csv)
records each endpoint and intervening year. For each area, dissolve the
release-r2 roster members in the corrected HUD annual map and separately
in B2024. Project polygons and 2020 Census blocks to EPSG 5070 before
taking block centroids. Assign each populated block once per union.
`added` counts people in the annual union alone, `removed` counts people
in B2024 alone, and `residual_pct` divides their sum by the population
inside the B2024 union. Use the largest share across the three years.

Eight spans cleared the geography screen. The four above 1% were Chicago,
Dallas–Fort Worth, Grand Rapids and St. Louis, all in 2011–13. The
[curation records](../recipes/site-inputs/augmented-msa/biennial-count-curation.json)
identify the missing evidence. The geography review alone changed no
eligibility decisions. Eighteen spans still needed local method review
after the geometry checks, separate from the 60 already reviewed with
incomplete local evidence.

### Follow-up on local count reports

Of those 60 spans, San Francisco 2017–19 now has the missing San Mateo
reports. Both describe coverage of all census tracts. The ledger retains
the hold for a joint comparability decision across all four members.
The [2017 Santa Barbara report](https://sbact.org/s/2017Report.pdf)
describes recruitment and location selection on pages 3–4. Comparing
2015–17 and 2017–19 still requires the other endpoints.
The [Palm Beach application](https://discover.pbc.gov/communityservices/humanservices/PDF/2017_NOFA-CoC-Application.pdf#page=22)
describes added teams and overnight park coverage in §2C-4a. It does
not establish comparability with 2015 for Miami's 2015–17 span.

### December 12 biennial field review

Of the 18 comparisons that cleared the geography checks, three passed
the local count and inventory review. The [pair records](../recipes/site-inputs/augmented-msa/biennial-count-curation.json)
give the endpoint sources and page references. Changes below are totals
for the full augmented area over the same two years.

| Area, 2023–25 | Change in year-round beds | Change in unsheltered people |
| --- | ---: | ---: |
| Austin | +513 | +311 |
| Chico | +198 | +26 |
| Riverside–San Bernardino | +937 | −803 |

Chico had more volunteers in 2025 and a large decline in reported
overflow capacity. Its all-columns bed change was +73. Austin's local
2025 report counted two fewer sheltered people than HUD. Its unsheltered
figure agrees with HUD. Riverside County retained street, service-site,
youth and unincorporated-area counts. San Bernardino County also had
an intervening observation.

Baltimore expanded beyond known sites, Fresno changed the number of ZIP
codes canvassed, and Santa Clara County moved to sampling. The other 12
comparisons still need local field evidence. Two earlier Santa Clara
holds now have a documented coverage issue. School district outreach
expanded to 12 districts in [2017](https://files.santaclaracounty.gov/migrated/2017%20Santa%20Clara%20County%20Homeless%20Census%20and%20Survey%20Report.pdf#page=60)
and declined to seven in [2019](https://siliconvalleyathome.org/wp-content/uploads/2021/02/2019-SCC-Homeless-Census-and-Survey-Report.pdf#page=56).

The rebuilt ledger contains 19 accepted comparisons across 10 areas,
112 held and 95 unavailable. With the matched unemployment controls,
all 19 accepted comparisons enter the controlled biennial sample.

Use `matched_2023_25` for both endpoints of a 2023–25 comparison and
`matched_2024_25` for both endpoints of a 2024–25 comparison. The panel
keeps the rates and their sources separate even in 2025. Eligibility for
the biennial comparison depends on the 2023 and 2025 months alone.
Compute each rate as 100 times the sum of allocated unemployed counts
divided by the sum of allocated labor-force counts. Missing months on
the fixed county support withhold the comparison. Earlier comparisons
retain published annual averages. Rebuild controls and then recipe inputs
before using the new period. An older panel without the biennial rate
leaves the three 2023–25 comparisons out of the controlled fit.

### Follow-up on the remaining biennial holds

Two 2013–15 comparisons now have documented changes in field coverage.
The [LAHSA street count table](https://www.sbceh.org/uploads/4/5/0/7/45075441/3-18-15_sbech_general_mtg_minutes_%40_first_christian_ch.pdf#page=6)
shows 332 additional tracts canvassed within a fixed set of 1,887.
[San Joaquin County](https://bloximages.chicago2.vip.townnews.com/goldenstatenewspapers.com/content/tncms/assets/v3/editorial/a/ef/aefb1d7a-4dcf-11e5-8a1a-8f04a1dc047a/55e0d99a7b93e.pdf.pdf#page=1)
attributes much of the change to more extensive outreach. Both remain
held. Of 112 holds, 67 still carry an incomplete local evidence flag.

For Philadelphia, HUD's gaps in the Salem County series do not establish
that local teams skipped the count. NJCounts reported
[zero unsheltered people in 2014](https://monarchhousing.org/wp-content/uploads/2022/10/Salem-County-2014.pdf#page=7)
and [six in 2016](https://monarchhousing.org/wp-content/uploads/2022/09/2016-PIT-Report-Salem.pdf#page=7).
In 2017 the [local report](https://monarchhousing.org/wp-content/uploads/2022/09/2017-PIT-report-Salem.pdf#page=14)
reported four and [HUD](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_NJ-512-2017_NJ_2017.pdf#page=1)
reported three. The ledger keeps the HUD values pending reconciliation
(`coclab-e8xhy`).

### Florida coastal gaps and county controls

The [HUD jurisdiction crosswalk](https://files.hudexchange.info/resources/documents/CoC-Con-Plan-Jurisdiction-and-ESG-HOME-Recipient-Crosswalk.pdf)
lists Collier under FL-606 and Manatee and Sarasota under FL-500. Florida's
[2025 Council on Homelessness report, table 4](https://development.myflfamilies.com/external/documents/64946.pdf#page=26)
identifies the same county catchments. These administrative boundaries
support county controls. They cannot establish that field teams visited
every block.

New builds assign all of Collier County to Naples when FL-606 is a member,
and all of Manatee and Sarasota counties to North Port when FL-500 is a
member. The crosswalk records the unadjusted population share and count in
`pre_override_resident_population_fraction` and
`pre_override_resident_population_in_area`. These fields also preserve any
small overlaps removed from neighboring areas to avoid double counting.

| Area | County | Original weight | New weight |
| --- | --- | ---: | ---: |
| Naples | Collier | 96.3230% | 100% |
| North Port | Manatee | 89.4566% | 100% |
| North Port | Sarasota | 94.1692% | 100% |

The original weights allocate population through census tracts. The
independent land-gap check below uses block centroids. The two methods
answer different questions and need not produce the same percentages.

We subtracted all B2024 CoC polygons from each 2020 county polygon and
then removed Census TIGER/Line 2020 area water for
[Collier](https://www2.census.gov/geo/tiger/TIGER2020/AREAWATER/tl_2020_12021_areawater.zip)
and [Sarasota](https://www2.census.gov/geo/tiger/TIGER2020/AREAWATER/tl_2020_12115_areawater.zip).
Population is assigned by whole block centroid. A coastal block can have
its centroid in water, so these counts describe geometry sensitivity and
do not estimate people missed by the PIT.

| County | Gross gap (km²) | Land gap (km²) | Population before mask | Population after mask |
| --- | ---: | ---: | ---: | ---: |
| Collier | 1,468.58 | 9.25 | 3,894 | 1,122 |
| Sarasota | 1,026.72 | 1.03 | 4,332 | 771 |

Reaggregating the pinned release-r2 PEP and LAUS inputs with full county
weights preserved all accepted comparisons. Across 11 unsheltered Naples
pairs, the annual population change differed by −24 to +442 people and
the unemployment rate change was unchanged to rounding. Across ten
North Port pairs, using both Manatee and Sarasota changed the population
difference by +673 to +2,341 and the unemployment rate difference by
−0.00094 to +0.00213 percentage points. Removing Miami's overlap with
Collier (0.54 residents in the original allocation) changed its annual
population differences by less than 0.02 people.

#### Shelter regression sensitivity

The comparison uses release-r2 inputs for both outcomes, with the same
benchmark, model and eligibility rules on each side. The only changed
control input is the county crosswalk. The sheltered baseline includes
12 comparisons accepted after the December 8 exploratory run, 11 in
Manchester–Nashua and one in St. Louis. Both sides use those decisions.
Estimates are people per 100 additional year-round shelter beds.

| Outcome and timing | Observations | Original weights | Whole counties | Change |
| --- | ---: | ---: | ---: | ---: |
| Unsheltered, same year | 902 | 1.529831 | 1.530170 | +0.000339 |
| Unsheltered, one-year lag | 680 | −0.453361 | −0.452074 | +0.001286 |
| Sheltered, same year | 1,131 | 88.275505 | 88.275489 | −0.000016 |
| Sheltered, one-year lag | 895 | 16.480421 | 16.480724 | +0.000304 |

Changes are computed before rounding. All 37 unsheltered and 12 sheltered
fits retained the same observations. The largest absolute change was
0.02675 people per 100 beds in the unflagged unsheltered lag model.
Every 95% interval that included zero still included it, and every interval
that excluded zero stayed on the same side. The frozen release remains unchanged.

**Pilot sensitivity definitions (December 5).**
- **Study exclusions.** `study-exclusions.csv` retains Bridgeport for the augmented study and Manchester–Nashua only for the frozen benchmark comparison; the release pair ledger records Manchester–Nashua’s documented-footprint exception and its 2021 mask / 2014 carry-forward decisions.
- **Benchmark-common-areas-only fits.** These keep the areas whose anchor is in the eligible 99% benchmark package; they replace the old "no-new-areas" fits, which dropped only Buffalo, Denver and Houston.
- **Bed-change screens.** Two screens are reported, plus a combined fit that drops pairs flagged by either:
  - an absolute screen (change over 1,000 beds), which flags only large areas;
  - a relative screen (change over 60% of first-year year-round beds), which flags mostly small areas.
- **Substitution fits.** The all-columns and matched-category fits substitute the alternative bed change where it exists and keep primary beds otherwise, so they use the full eligible sample.
- **Skipped fits.** A fit with fewer than 10 pairs, or with a design that is rank-deficient after outcome-year effects, is skipped and listed in `skipped_fits.csv`.


## Same-year shelter study eligibility policy (release review, 2026-12-10)

This review sets one eligibility policy for the same-year shelter-capacity study. It is retrospective: reviewers had already seen the December 5 candidate estimate, +1.56 people counted as unsheltered per 100 additional year-round beds (95% confidence interval −0.99 to +4.10), before these release rules were written. That timing creates a risk that choices could favor a result. To limit it, the rules below are based on dated source records and fixed thresholds, apply identically to increases and decreases, and are applied to every adjacent-year pair without using the direction or size of the estimated association. The source evidence, the rule applied, and the resulting ledger disposition must be retained for each decision.

The study uses anchor-linked service areas formed from whole CoCs selected under the frozen 2023 Census MSA and B2024 CoC geography. Counts and beds are summed over each selected CoC’s complete reporting area; they are never prorated to the portion inside the MSA. Membership uses the pre-existing geography screen: a local or regional CoC must have at least 80% of its 2020 block population inside its anchor MSA, while a broad-scope CoC identified by its frozen B2024 name as “Balance of” or “Statewide” must have at least 99% containment. The prespecified sensitivity raises the local/regional threshold to 90%. CoC containment is the share of a CoC’s population inside the MSA. MSA population coverage is the share of the MSA’s population inside the selected CoC union. They have different denominators; report both. A low MSA coverage percentage by itself does not exclude an area or pair.

The primary sample contains adjacent calendar-year pairs only. The outcome is the change in observed unsheltered PIT count; the exposure is the change in year-round emergency shelter, transitional housing, and safe-haven beds (ES+TH+SH) reported in the HIC. Sheltered PIT counts are not a study variable and cannot be used to accept or hold a pair. Each endpoint must have a usable, observed unsheltered count for every selected CoC, and a finite, nonnegative year-round ES+TH+SH bed total from comparable reporting scope. A count carried forward from another year, a sheltered-only count, a partial count, or a count whose documented method changes materially is not an observed comparable unsheltered endpoint. A local PIT override is usable only when its own dated report gives the count-night result, method, and full CoC coverage; a retrospective number without a verified count-night result is not a substitute.

The PIT and HIC reporting footprints must be stable across endpoints or reconciled with positive, dated evidence. A changed HUD name or formatting is not a reporting break. For annual boundary review, compare the year’s membership boundary with the frozen B2024 service area using 2020 Census block centroids and population. A residual below about 1% of the frozen union population may be accepted. A larger residual is held unless positive evidence shows that it is an archive defect or resolves the service area, such as documented merger predecessors that sum to the successor’s footprint. Absence of a documented transfer is not evidence that the footprint stayed constant. When a predecessor is required, sum predecessor HIC components at the bed endpoint; do not subtract a published component from a CoC total. Accept an exception only when the dated source identifies the affected geography or operation and explains why the study measure remains comparable. Save the URL, local saved filename, and page/table reference, and verify that the saved item is the year claimed.

When a frozen member is a HUD merger successor, compare the annual map against both the successor polygon and any separately mapped predecessor polygon that contributes to the dated PIT or HIC endpoint. For PIT, use the HUD successor row when the 2024-vintage workbook has preaggregated the predecessor; do not add that row twice. For HIC, sum separately reported predecessor components through the merger year. Accept a material annual-map residual only when dated PIT and HIC sources establish predecessor coverage at both endpoints and measured boundary evidence attributes the residual to that predecessor; otherwise hold. Record the mapped population and area reconciliation and do not prorate whole-CoC counts.

For HIC inventory, review named projects moving between year-round and seasonal or overflow/voucher categories, or leaving shelter inventory for permanent supportive housing (PSH) or rapid rehousing (RRH). Sum the moved project beds and compare that sum with the area’s year-round ES+TH+SH beds at each endpoint, using that endpoint’s own inventory as the denominator. If the moved beds reach 10% or more at either endpoint, hold the pair because the exposure is materially affected by a reporting-category change. If the share is below 10% at both endpoints, accept the HIC comparison with `hic_column_move_below_threshold` and report a sensitivity that counts the named projects in the same category at both endpoints. Evaluate increases and decreases by the same calculation. For example, Denver 2024–25 has 825 moved beds / 8,479 year-round beds = 9.7% in 2024, but 1,784 / 7,493 = 23.8% in 2025, so hold the bed comparison and retain accepted PIT. Its curation record names the Denver Rescue Mission overflow shelter and HOST Family cold-weather activation; it cites the 2024 and 2025 HUD HIC PDFs (pages 1–3) and stores sensitivity endpoints 7,654 and 7,493. The repository’s local source files are `data/raw/hic/2024/2007-2024-HIC-Counts-by-CoC.xlsx` and `data/curated/hic/hic__H2024.parquet`; use the HIC project/category tables to verify the named project entries against the cited report pages. A PIT comparability failure still holds the overall pair even when HIC inventory is clean; where the ledger supports separate dispositions, preserve `pit_disposition=accepted` if only the bed comparison is held. Excess sheltered occupancy is irrelevant.

Both population and unemployment controls must be finite at both endpoints. Population comes from the frozen county support and applicable PEP/Census series. Comparisons ending through 2024 use the annual BLS LAUS M13 value. For 2024–25 annual and 2023–25 biennial comparisons, omit October in both endpoint years. Require complete unemployed and labor-force counts for all eleven selected months of both years on the fixed county support. Apply the area crosswalk before calculating the rate from the aggregated counts. Missing or nonfinite controls exclude a comparison from the controlled fit.

The 2021 mask is a design exclusion: do not use 2020–21 or 2021–22 in the primary sample, even if source counts exist. Two-year spans and lagged fits are outside the primary sample; they may be reported only as separately labeled sensitivities and do not replace missing adjacent-year observations.

Use these pair statuses consistently:

- **Accepted:** all primary measures and controls are usable at both endpoints, the pair is adjacent-year and not masked, reporting scope is stable or positively reconciled, and no material comparability problem remains. Flags and sensitivity notes may accompany an accepted pair.
- **Held:** there is a specific, sourced comparability problem or unresolved reporting question, such as a material count-method/coverage change, an unreconciled boundary residual, or an HIC column move meeting the 10% rule. State the affected measure. A hold is not justified by generic incomplete evidence, HUD’s printed name format, or a change in estimate size.
- **Unavailable:** a required source value or control is missing, not observed, invalid, or nonfinite, so the pair cannot be evaluated. Missing evidence should be described as missing data only after the stated source search; it is not itself a proven reporting break.

Keep design exclusions visible as reason codes even when the pair ledger encodes them as unavailable or held. Manchester–Nashua (`31700`) is an evidence-backed documented-footprint exception: 100% B2024 mapped coverage but a dated 11-municipality reporting footprint of 74.1%, with controls aligned to those towns. Its study-level exclusion applies only to the frozen benchmark comparison; pair-specific holds remain for NH-502’s 2014 carried-forward unsheltered count, and 2021-adjacent pairs remain masked. Bridgeport (`14860`) remains excluded because CT-503 changes from Fairfield County towns to a planning-region footprint: Shelton leaves, while Bridgewater and New Milford enter, and the published counts cannot be reallocated. These area decisions are not pair-specific claims about shelter performance.

### Decision table: condition, status, and ledger treatment

| Condition | Decision/status | Ledger fields and reason treatment |
|---|---|---|
| Adjacent-year endpoints; neither endpoint is masked; whole frozen B2024 CoC membership | Continue screening | `first_year`, `last_year`, `roster_version`; do not use a two-year pair or lag triplet as a primary row. |
| Both endpoints have usable observed unsheltered PIT for every member CoC | Accept this screen; otherwise unavailable if missing/unobserved, held if a documented material method/coverage break | `pit_complete`, `pit_disposition`, `flags`, `reason`, `evidence`; never use sheltered PIT to decide. |
| Both endpoints have valid year-round ES+TH+SH HIC totals, and named-project category moves are <10% at each endpoint | Accept HIC; attach matched-category sensitivity | `hic_complete`, `sensitivity_first_shelter_beds`, `sensitivity_last_shelter_beds`, `pair_sensitivity_note`, `flags` including `hic_column_move_below_threshold`, plus sources in `evidence`. |
| Named-project move is ≥10% at either endpoint, with endpoint-specific moved beds and year-round denominators | Hold overall pair for HIC; retain accepted PIT disposition if valid | `disposition=held`, `pit_disposition=accepted` when appropriate, `reason`, `evidence`, `flags=hic_column_move_over_threshold`; no sheltered-count condition. |
| PIT/HIC footprint stable or reconciled by dated positive evidence | Accept if all other screens pass | `pit_source_set_change`, `hic_source_set_change`, `evidence_based_pair_resolution`, `reason`, `evidence`, `flags`; document predecessor sums or archive correction. |
| Boundary residual below ~1% of frozen union population | Accept boundary screen, record measured residual | `archive_review_threshold_met`, `reason`, `evidence`, boundary flags. |
| Boundary residual above ~1%, with no positive reconciliation | Hold for reporting-scope break | `disposition=held`, `pit_disposition` based on PIT usability, `reason`, `evidence`, `flags=boundary_residual_material` or equivalent. |
| Missing/nonfinite population or unemployment at either endpoint | Unavailable for controlled primary fit | Add/retain explicit control readiness fields in release ledger; record control source and reason. Existing pair ledger has no control status fields. |
| 2020–21 or 2021–22 | Unavailable, reason `design_exclusion` / `masked_2021` | `disposition=unavailable`, `pit_disposition=unavailable`, `flags=masked_2021`; do not relabel as a source failure. |
| Manchester–Nashua or Bridgeport inherited area decision | Design exclusion; retain reason even where ledger disposition is held/unavailable | `legacy_study_exclusion` and exclusion record; area IDs `augmented-31700` and `augmented-14860`; not a pairwise outcome decision. |
| Two-year span or one-year lag triplet | Outside primary sample; separately labeled sensitivity only | Separate biennial/lag ledger or fit; never treat as adjacent-year accepted pair. |


### Known implementation notes

- The current source builder also requires sheltered and total PIT validity. A row-level check found zero December 5 adjacent pairs affected solely by sheltered/total validity, though the structural requirement remains broader than this study outcome.
- Automated boundary review uses a geometry trigger; release eligibility uses measured 2020 block-centroid population residual against the frozen union. Treat the geometry trigger as screening only.
- Pair ledger status does not certify population or unemployment controls. Validate the separately pinned control artifacts for the controlled fit.
- The three-status ledger encodes the 2021 mask as unavailable. Keep design-exclusion reasons distinct from missing-data and comparability reasons.

### Source decisions (2026-12-10)

- **Okaloosa–Walton (FL-505) 2025:** the study uses HUD's January 24 count of 241 unsheltered people, not the CoC's January 31 count of 251. The local count's redistribution terms are unconfirmed, and switching changed the primary estimate by 0.0006 (+1.5304 to +1.5298) and no fit by more than 0.005, so the local agency was not contacted. The local figure stays in `targeted-reviews.json` as documentation only.
- **Licence:** HHP-Lab's augmented-MSA count curation and roster are distributed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), with attribution to HHP-Lab. The licence covers HHP-Lab's own curation and roster, not the third-party sources they cite; HUD, Census, BLS, USDA ERS and FRED terms apply to those.
