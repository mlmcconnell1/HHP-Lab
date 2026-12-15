# Review notes: preliminary longitudinal bed–PIT checks

Context: 60-site fixed universe (77 CoCs), 2010–2024 excluding 2021, with Bridgeport, Salem, York, and Sacramento held out. These notes cover changes in log(1+beds) vs log(1+PIT) with site and year fixed effects, lags of −2 to +2, and 1,999 whole-site bootstrap draws.

Do the items in priority order. Don't change the held-out sites. They're reserved for confirming anything that holds up here.

---

## P1. The biennial unsheltered count (do this first)

HUD requires unsheltered counts only in odd years. In even years, many CoCs carry the prior count forward, do a partial count, or skip it. Annual changes in log unsheltered can then alternate between a false zero change and a two-year change recorded in one step. That can create or hide lag structure, especially at two-year lags, which is where the PSH result is.

Tasks:

1. **Find CoC-years without a real unsheltered count.**
   - Unsheltered count exactly equal to the prior year's (a likely carry-forward).
   - Any flag in the HUD PIT files showing no unsheltered count was conducted, if there is one.
   - Report how many CoC-years are affected, by year and by site.
2. **Odd-year design.** Rebuild every analysis with unsheltered counts as the outcome, using only odd-to-odd two-year changes (2011→2013, …, 2019→2023, skipping the 2021 endpoint as appropriate). Match bed changes over the same windows. Lags are then in two-year steps.
3. **Exclusion sensitivity.** Rerun the annual-change analysis with flagged carry-forward CoC-years dropped.
4. Report whether the PSH → unsheltered two-year-lag result (r = −0.094, and −0.129 for increases only) survives steps 2 and 3.

## P2. Recast the shelter results

HIC and PIT are taken on the same night, and the sheltered count can't exceed capacity. So a same-year correlation between shelter beds and sheltered counts (r = 0.41 for increases, 0.32 for declines) is close to built into the data. The total-count correlation probably comes from that sheltered piece.

Tasks:

1. Label these as data-consistency checks in the write-up, not findings.
2. Add the **utilization rate** (sheltered PIT ÷ ES+TH beds) as an outcome. Report its level distribution and annual changes, and flag values > 1.0 or implausibly low values as data or crosswalk problems.
3. Break down the total-count correlation: run shelter beds vs total with the unsheltered part alone (already done: null) and confirm that sheltered alone accounts for the total-count association.
4. Keep the shelter beds → unsheltered test as the main policy question in this group. Its null result should appear in the summary.
5. **Headcount decomposition.** Log-change correlations can't show where the people filling new beds came from. Regress the year-to-year change in sheltered, unsheltered, and total counts, as raw headcounts, on the change in ES+TH beds. Use site and year fixed effects and the whole-site bootstrap. Read the slopes this way:
   - If new beds draw people off the street, the unsheltered slope is negative and the total slope is near zero.
   - If they fill from outside the count (doubled-up households, people leaving institutions, the newly displaced), the sheltered and total slopes are about equal and the unsheltered slope is near zero.
   - Report the three slopes side by side and test whether total ≈ sheltered.
6. **Match by household type.** Repeat step 5 separately for households with children and households without children, using the HIC bed split and the PIT household-type breakdown. The key comparison is adult-only shelter beds against unsheltered individuals. Family beds were never likely to reach the unsheltered population. Also run this in the odd-year design from P1, since even-year carry-forward counts could hide a real offset.

## P3. Multiple comparisons and stating the PSH test in advance

The grid has about 4 bed–count pairs × 5 lags × 3 subsets (all, increases, declines), so about 60 intervals. Around three should exclude zero by chance alone.

Tasks:

1. Produce a full results table of every test run: pair, lag, subset, r, bootstrap CI, and the bootstrap p-value.
2. Add Benjamini–Hochberg-adjusted q-values across the whole grid, and a Holm-adjusted column for comparison.
3. Write down one primary PSH hypothesis now, before running the P1 tests: PSH increases at t−2 are linked to decreases in unsheltered counts at t, in the odd-year design. Test it once on the main universe and once on the held-out sites. Don't tune it after looking.
4. **Reverse timing.** The declines-only subset showed an association with unsheltered changes coming first. Report the unsheltered-leading lags next to the PSH-leading ones in one table so the two directions can be compared directly. Note in the write-up that rising unsheltered counts may draw PSH funding (reverse causation).

## P4. Missing pairs

- Add **PSH vs sheltered** and **PSH vs total**. The most direct way PSH should work is moving people out of shelter, and PSH residents aren't counted in the PIT.
- If RRH and TH are available in the HIC for the period, run the same grid for them as secondary analyses. They're lower priority, and their tests count toward the multiple-comparison adjustment.

## P5. The 2021 gap and COVID

1. Confirm in code and in a test that the 2020→2022 interval is **dropped**, not treated as a one-year change, for both the outcome and lagged predictors. A two-year lag reaching across 2021 should also be dropped, not shifted. Report the number of site-years used at each lag.
2. Extend the **pre-2020 restriction** (2010–2019) to all shelter-bed analyses, not just PSH. COVID-era decompression cut congregate capacity in 2020–22 with no matching fall in need.
3. Optional: a 2022+ indicator interacted with bed change, to see whether the relationship shifted after COVID.

## P6. Noise from small CoCs

Changes in log(1+x) are volatile when counts are small.

1. Weighted version: weight each site by mean total PIT, or by the square root of it, over the period.
2. Exclusion version: drop sites in the bottom size quintile.
3. Report the distribution of annual changes by size quintile and list any site-years with |Δlog| > 1 for review. These may be data errors or boundary changes.

## P7. Power

With about 60 clusters and roughly 12 usable changes per site, estimate the **minimum detectable r** at 80% power using the existing whole-site bootstrap. Simulate the r needed for the interval to exclude zero 80% of the time. Report it for both the annual-change design and the odd-year design. If it's ≥ 0.1, the nulls can't rule out effects of policy-relevant size, and the write-up should say so.

## P8. Write-up changes

- Lead with the policy-relevant question: do capacity changes predict later unsheltered or total counts? State that the answer so far is null or fragile.
- Put the shelter results in a section called "data consistency".
- Keep the existing caveats. They're good: not causal, no housing-market controls, crosswalk partly provisional, HIC measures capacity rather than placements.
- Add caveats for biennial unsheltered counts and for multiple comparisons.
- Describe the 99%-overlap site selection: how many CoCs and what share of the national PIT the 60 sites cover, and how they differ from excluded CoCs (size, region, urbanicity). This tells readers whom the results apply to.

## P9. Demand-side extension: shelter as an inferior substitute for low-end rentals

Working framework: O'Flaherty's quality ladder (*Making Room*, 1996; Cragg & O'Flaherty, *Journal of Urban Economics*, 1999). The bottom rungs are shelter, doubling up, and the street, and people choose among them based on income and the price of the next rung up. Shelter has no money price but carries non-money costs (rules, safety, privacy), and it's rationed by capacity. Hypotheses:

- **H1 (substitution):** controlling for beds, sheltered counts rise when low-end rents rise.
- **H2 (inferior good):** sheltered counts fall when local incomes rise or unemployment falls.
- **H3 (capacity rationing):** where shelters have slack, sheltered counts track rents and incomes. Where they're full, they track beds.
- **H4 (separate margin):** unsheltered counts respond little to how many beds exist, and more to the type of shelter offered.

Tasks:

1. **Join new covariates at the CBSA level, then map them to sites**, using the existing crosswalk weights and documenting the aggregation.
   - Rents: ACS 1-year median gross rent, plus the 25th-percentile rent if available. Use HUD Fair Market Rents for 2-bedroom units, and Zillow ZORI as a cross-check where it covers the site.
   - Labor market and income: BLS LAUS annual unemployment rate and BEA per-capita personal income.
   - Optional: rental vacancy rate from ACS, or CPS/HVS where available.
   - Respect the 2021 gap. ACS 2020 1-year estimates are experimental, so flag them and run a version without them.
2. **H1 and H2:** add the rent change (log) and the income change (log) or unemployment change as regressors in the sheltered-count model, alongside the bed change. Same fixed effects and bootstrap. Report elasticities.
3. **H3:** classify each site-year by utilization (sheltered ÷ ES+TH beds), for example slack below 0.90 and full at 0.90 or above. Also try a continuous interaction. Interact the rent, income, and bed terms with the regime. Prediction: rent and income matter more when shelters have slack, and beds matter more when they're full. Check sensitivity to the 0.90 cutoff (0.85 and 0.95).
4. **H4:** run the same models with unsheltered counts as the outcome, in the odd-year design. Use the HIC's shelter-type fields (non-congregate vs congregate, and low-barrier where identifiable) as a rough measure of quality. Test whether a shift in bed mix toward non-congregate beds predicts falling unsheltered counts even when the total number of beds is unchanged. Treat this as exploratory.
5. **Total homelessness:** rerun with total PIT as the outcome. If rents explain more of the variation in totals than beds do, report that directly. It's the policy-relevant result.
6. All H1–H4 tests count toward the P3 multiple-comparison adjustment. State H1–H3 in advance as written here, before looking at results.

Caveats to include in the write-up: rents and incomes are measured at the CBSA level while CoC boundaries differ, so sites spanning several CBSAs or partial counties add measurement error. Rents respond to the same local shocks that drive homelessness, so these remain associations. The doubled-up population that fills new beds isn't observed in PIT or HIC. If school McKinney-Vento counts of doubled-up students are available by district, they could serve as an optional rough proxy.

---

## Deliverables

1. Carry-forward audit table (P1.1).
2. Full results grid with BH/Holm adjustments (P3.1–2), covering the annual-change and odd-year designs.
3. Results for the stated PSH hypothesis on the main universe and the held-out sites (P3.3).
4. Utilization-rate summary (P2.2).
5. Robustness table: pre-2020 only, size-weighted, small-site exclusion, carry-forward exclusion.
6. Minimum detectable r (P7).
7. Headcount decomposition of shelter-bed effects, overall and by household type (P2.5–6).
8. Demand-side results for H1–H4: elasticities, the capacity-regime interaction, and the bed-mix test (P9).
9. Revised summary in the order set out in P8.
