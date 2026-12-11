# Augmented MSA reporting-scope review

> **Status, release-r2 (2026-12-10):** this review is a dated history. Sample sizes in earlier sections (for example 551, 779 or 889 pairs) describe the sample at that review step. The released sample is 902 accepted adjacent-year pairs across 98 areas; see [the methods](augmented-msa-methods.md#same-year-shelter-study-eligibility-policy-release-review-2026-12-10).

The December 1, 2026 review covered the 277 adjacent year-pairs across 39 augmented MSAs with complete PIT and HIC values that were held for missing dated evidence of reporting scope. Another 249 pairs in that category lack at least one observed PIT endpoint. Their eligibility still depends on obtaining usable counts.

The review paired dated local, state, or HUD administrative records with annual PIT and HIC submissions and the corrected annual boundary archive. A stable, documented reporting area can support several consecutive pairs. Shelter closures and openings are relevant changes in capacity. The review held pairs when the records showed a material change in who was counted, which providers reported, or how beds were classified. It also held pairs with specific unresolved questions about comparability.

The [source-controlled pair ledger](../recipes/site-inputs/augmented-msa/count-curation.json) records the decision, evidence, and flags for every reviewed pair. The initial review cleared 230 pairs, held 19 with documented reporting changes, and retained 28 for joint review. It used the existing frozen CoC membership and HUD count values.

The initial scope review increased the same-year shelter sample from 551 to 779 year-pairs and the one-year lag sample from 426 to 590 triplets with the available controls. Dallas–Fort Worth and Virginia Beach–Chesapeake–Norfolk cleared reporting scope for 2023–24 and still require 2024 annual county unemployment inputs. Bead `coclab-augmented-msa-laus-2024-vk0oh` tracks that gap.

## Pittsburgh follow-up

The Pittsburgh study area combines the Allegheny County CoC (PA-600) and the Beaver County CoC (PA-603). The follow-up resolved six joint review cases. It cleared five pairs and held 2010–11 on the inference that Allegheny changed how it classified severe-weather shelter guests at the January 2011 count. Allegheny documents the change without an effective date. The 2011 PIT is the likely break based on the jump in sheltered occupancy and drop in unsheltered PIT. [Allegheny 2010–14 PIT report](https://analytics.alleghenycounty.us/wp-content/uploads/2016/05/Data-Brief-Allegheny-CountyPoint-in-Time-Homelessness-Data-2010-through-2014-7.pdf#page=3), [2010 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_PA-600-2010_PA_2010.pdf), [2011 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_PA-600-2011_PA_2011.pdf)

| Pair | Decision and flags |
| --- | --- |
| 2010–11 | Held. The January 2011 classification break is inferred. Operation Safety Net listed 100 seasonal beds in both years, while year-round capacity also grew. [2010 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_PA-600-2010_PA_2010.pdf#page=2), [2011 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_PA-600-2011_PA_2011.pdf#page=2) |
| 2011–12 through 2014–15 | Accepted with the severe-weather classification assumption flagged. The dated Beaver records identify recurring core providers. Allegheny's Operation Safety Net seasonal inventory was 100, 100, 60, 100, and 100 beds across 2011–15. In 2015, the 86 severe-weather guests were included in the 440 emergency-sheltered people. The county reported 38 unsheltered people separately. [2013 Allegheny HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_PA-600-2012_PA_2013.pdf), [2013 Beaver HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_PA-603-2012_PA_2013.pdf), [Allegheny 2015 PIT report](https://analytics.alleghenycounty.us/wp-content/uploads/2025/02/Data-Brief-Allegheny-County-2015-Point-in-Time-Homelessness-Data.pdf#page=2) |
| 2015–16 | Accepted on the 2016 HUD definition. The PA-600 VA domiciliary program contributed 50 year-round beds and 40 sheltered people in 2015. Subtract both for this comparison and leave the unsheltered count at its published value. Carry the change in street outreach and preserve the raw counts for sensitivity checks. [2015 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_PA-600-2015_PA_2015.pdf), [2016 HUD notice](https://www.hud.gov/sites/documents/15-10cpdn.pdf#page=13), [Allegheny 2016 PIT report](https://analytics.alleghenycounty.us/wp-content/uploads/2016/12/16-ACDHS-21_PIT_Brief_110916.pdf#page=1) |
| 2016–17 | Accepted with flags for the winter shelter's switch to continuous nightly operation, warmer count conditions, and wider street outreach. PA-600 continued reporting those winter beds as seasonal. [Allegheny 2017 PIT report](https://analytics.alleghenycounty.us/wp-content/uploads/2018/06/18-ACDHS-12-Homeless_PIT_Brief_v5.pdf#page=3), [2017 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_PA-600-2017_PA_2017.pdf) |
| 2017–18 | Accepted with flags for a shift from transitional to permanent housing, Safe Haven closures, and wider field coverage. The 391-bed PA-600 decrease includes 345 transitional housing, 34 Safe Haven, and 12 year-round emergency beds. [Allegheny 2018 PIT report](https://analytics.alleghenycounty.us/wp-content/uploads/2019/02/19-ACDHS-04-Homeless_PIT2018_Brief_v5b.pdf#page=3), [HUD performance profile](https://files.hudexchange.info/reports/published/CoC_Perf_CoC_PA-600-2018_PA_2018.pdf#page=3) |

The 2015 exclusions apply only to the first year of the 2015–16 comparison. The annual panel and 2014–15 comparison retain the published 2015 counts. On the augmented area's 2015–16 pair, the first-year year-round inventory falls from 1,586 to 1,536 after harmonization and the bed change is −139. The pair ledger stores the excluded counts, evidence, and flags. The shelter study combines flags from both component pairs in every lagged triplet.

After the Pittsburgh follow-up, the eligibility ledgers contained 784 controlled same-year pairs and 596 one-year lag triplets.

## Rochester follow-up

The 2010–11 pair is accepted with flags for the reported zero and unverified local field coverage. HUD records both years as sheltered and unsheltered counts for NY-500. Its contemporaneous reports list four unsheltered people in 2010 and zero in 2011, when the street count was required under HUD's odd-year schedule. Both annual bed inventories identify the same CoC. The annual boundary archive shows about 11 m² of change. The review found no local record of the 2011 count routes or protocol. The 2012 count is sheltered-only, so the carried-forward zero cannot supply the next observed endpoint. [2010 PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_NY-500-2010_NY_2010.pdf), [2011 PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_NY-500-2011_NY_2011.pdf), [HUD count types](https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-PIT-Counts-by-CoC.xlsb), [HUD schedule](https://www.huduser.gov/portal/sites/default/files/pdf/2012-AHAR-Part-2.pdf#page=37)

## Minneapolis–St. Paul follow-up

HUD’s 2011 report dates the merger of MN-503 and MN-510 to 2011. It reports MN-503 under the five-county name that year and shows no separate 2011 MN-510 count. Housing inventories for 2011, 2012, and 2013 identify the five counties and list providers from the former MN-510 area. The 2010 HUD reports still list the CoCs separately. [HUD merger note](https://www.va.gov/HOMELESS/docs/PIT-HIC_SupplementalAHARReport.pdf#page=26), [2011 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MN-503-2011_MN_2011.pdf), [2012 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MN-503-2012_MN_2012.pdf), [2013 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MN-503-2012_MN_2013.pdf)

Accepted **2011–12** and **2012–13** with flags. The CoC reported that an apartment condemnation displaced households around the 2012 count and that those households had been rehoused by the following count. It described continuity in the counting process and explained that extreme cold affected where outreach teams found people in 2013. The review did not locate local records of the 2011 field routes. The local application lists 187 unsheltered people in 2012 and the HUD workbook lists 186. The analysis uses 186. [FY2013 SMAC application](https://www.co.dakota.mn.us/HealthFamily/PublicAssistance/Housing/Documents/HUDApplicationForReview.pdf#page=24), [HUD PIT workbook](https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-PIT-Counts-by-CoC.xlsb)

Hold **2023–24** and **2024–25** out of the year-round shelter analysis and its lagged triplets. Hennepin County (MN-500) reported 734 overflow beds across three family shelter rows in 2023. In 2024, two County Family Overflow rows reported 575 and 450 year-round beds, and Federal Plaza reported 200 overflow beds. In 2025, two Hennepin County Family Shelter Team rows reported 611 beds as overflow and another row reported 50 year-round beds. County board records document expanded contracted family shelter and a hotel lease for overflow. The project names and counts leave the overlap between sites uncertain, including whether Federal Plaza was already included in the 2023 program total. [2023 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MN-500-2023_MN_2023.pdf#page=2), [2024 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MN-500-2024_MN_2024.pdf#page=2), [2025 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MN-500-2025_MN_2025.pdf#page=2), [County expansion record](https://hennepinmn.legistar.com/LegislationDetail.aspx?GUID=EE81BC82-470D-47B5-AA53-EAA2953C0BDA&ID=6570409), [County overflow lease](https://hennepinmn.legistar.com/LegislationDetail.aspx?FullText=1&GUID=55EE49F7-B009-4258-9090-499889D5EF67&ID=6856368)

| MN-500 beds | 2023 | 2024 | 2025 |
| --- | ---: | ---: | ---: |
| Emergency shelter, year-round | 1,916 | 2,963 | 1,990 |
| Emergency shelter, seasonal | 50 | 90 | 90 |
| Emergency shelter, overflow/voucher | 750 | 213 | 669 |
| Emergency shelter, all columns | 2,716 | 3,266 | 2,749 |
| Emergency shelter, transitional housing, and Safe Haven, year-round | 2,452 | 3,492 | 2,373 |
| Emergency shelter, transitional housing, and Safe Haven, all columns | 3,252 | 3,795 | 3,132 |

From 2023 to 2024, emergency shelter added 1,047 reported year-round beds and 550 beds across all columns. Emergency-sheltered PIT counts rose by 531, from 2,422 to 2,953. The HIC and county records support both a real expansion and substantial reclassification. The precise split depends on how the sites map across years. A uniform subtraction of all 1,025 beds from the 2024 year-round count would require an additional assumption about their eligibility. [2023 PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_MN-500-2023_MN_2023.pdf#page=1), [2024 PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_MN-500-2024_MN_2024.pdf#page=1)

The curation ledger preserves the published counts, flags the classification break on both pairs, and stores the all-columns shelter totals as MN-500 sensitivity values. To use this alternative at the augmented MSA level, replace the MN-500 contribution for each year and keep the other member CoCs on their year-round values. This gives bed changes of +384 in 2023–24 and −800 in 2024–25, compared with +881 and −1,256 in the published year-round series.

## Jacksonville follow-up

Florida housing and homelessness reports identify Duval, Clay, and Nassau as the core FL-510 count area. Their county totals match HUD’s FL-510 total in 2012 and differ by one in 2013. For 2010 and 2011 the three-county sums exceed HUD’s totals by 737 and 1,537. Florida separately lists 12 and two people in Baker County in those years. The early county figures cannot establish how Baker was treated in the HUD submission or support a county-level decomposition of the HUD change. [Florida Housing study](https://floridahousing.org/docs/default-source/press/newsroom/publications/rental-housing/rentalhousing2010/homeless-2010.pdf#page=9), [University of Florida study](https://www.shimberg.ufl.edu/publications/Homeless_RMS.pdf#page=10), [Florida county totals](https://www.pascohomelesscoalition.org/wp-content/uploads/2012/01/Council-on-Homelessness-2015-Report.pdf#page=30)

| Year-pair | Decision |
| --- | --- |
| 2010–11 | Accepted with flags for the HUD–state county discrepancies, uncertain Baker reporting, and the year-round bed shift. The augmented MSA reports 410 more unsheltered people and 484 fewer year-round beds. FL-510’s transitional housing inventory falls from 1,463 to 920 across several providers. The inventories alone do not establish how much was a closure versus a reporting change. [2010 FL-510 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_FL-510-2010_FL_2010.pdf), [2011 FL-510 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_FL-510-2011_FL_2011.pdf) |
| 2011–12 and 2012–13 | Held for unsheltered and total PIT analyses. FL-512 reports 1,201 unsheltered people in both 2011 and 2012, with the same unsheltered subgroup counts, while the sheltered count changes from 190 to 184. HUD carried prior-year estimates forward where a 2012 street count was unavailable. The repetition across subgroups makes carryforward likely here despite the workbook’s full-count label. The published sheltered counts and bed inventories remain available for analyses of sheltered homelessness. [2011 FL-512 PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_FL-512-2011_FL_2011.pdf), [2012 FL-512 PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_FL-512-2012_FL_2012.pdf), [HUD 2012 reporting rules](https://www.huduser.gov/portal/sites/default/files/pdf/2012-AHAR-Part-2.pdf#page=37) |
| 2013–14 and 2014–15 | Held because HUD explicitly labels FL-512’s 2014 submission sheltered-only and carries forward the 2013 unsheltered count of 1,204. The FL-510 unsheltered decline from 1,097 to 293 in 2013–14 is also flagged. [HUD PIT workbook](https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-PIT-Counts-by-CoC.xlsb), [2014 FL-512 PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_FL-512-2014_FL_2014.pdf) |

The 2012 flag appears in the endpoint audit and both adjacent pair ledgers. The augmented MSA’s published 2011 and 2013 unsheltered counts are 2,633 and 2,301. Their difference of −332 spans two years and can be used in a separate two-year analysis. Annual pairs and one-year lag triplets require consecutive observed counts.

## Oklahoma City follow-up

Hold **2010–11, 2011–12, and 2012–13** out of analyses that require unsheltered or total PIT counts. Norman’s retrospective identifies public-school McKinney–Vento records in the early HUD submissions. It gives lower local unsheltered values for 2010–12 and leaves the sheltered counts identical. The retrospective does not establish comparable early unsheltered coverage across the years. It still marks the 2013 row with the school-records footnote, even though both sources report 155 unsheltered people. The local values are recorded in the endpoint curation for sensitivity, and the published sheltered counts remain available for sheltered-only work. [Norman PIT series](https://www.normanok.gov/sites/default/files/documents/2024-05/2024_pit_count_summary.pdf#page=1), [Norman consolidated plan](https://www.normanok.gov/sites/default/files/documents/2020-06/2020-2024%20Consolidated%20Plan%20Final.pdf#page=57), [HUD PIT workbook](https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-PIT-Counts-by-CoC.xlsb)

| Year | OK-504 sheltered, both sources | OK-504 unsheltered, HUD | OK-504 unsheltered, Norman |
| --- | ---: | ---: | ---: |
| 2010 | 251 | 314 | 46 |
| 2011 | 162 | 457 | 188 |
| 2012 | 160 | 456 | 144 |
| 2013 | 213 | 155 | 155 |

Using Norman’s local figures for OK-504 and HUD’s figures for OK-502 changes the metro’s unsheltered deltas from **+233 to +232** in 2010–11, **+31 to −12** in 2011–12, and **−369 to −57** in 2012–13. The 2012 HUD report lists 269 unsheltered people in child-only households and zero unsheltered unaccompanied youth under 18 in the subpopulation table. The 312-person difference with Norman cannot be explained by subtracting the child-only count. Oklahoma City’s separate OK-502 retrospective also gives different total PIT counts from HUD in 2010 and 2011, at 1,081 and 1,221 locally versus 1,128 and 1,348 in HUD’s series. [2012 OK-504 PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_OK-504-2012_OK_2012.pdf), [Oklahoma City 2014 PIT retrospective](https://coalitiontoendpoverty.org/wp-content/uploads/2015/05/2014-OKC-POINT-IN-TIME-REPORT.pdf#page=7)

The **2013–14** pair is already held. Norman dates its annual sheltered and unsheltered count to 2014, when the local unsheltered count fell from 155 to 22. The frozen augmented MSA uses OK-502 and OK-504 and covers 63.0% of the Census metro’s 2020 population. The roster audit places 66.7% of OK-503’s population inside the Census metro, below the 99% containment requirement for a balance-of-state CoC. [Norman consolidated plan](https://www.normanok.gov/sites/default/files/documents/2020-06/2020-2024%20Consolidated%20Plan%20Final.pdf#page=57), [Augmented MSA methods](augmented-msa-methods.md)

## Raleigh–Cary follow-up

The frozen Raleigh–Cary study area uses Wake County CoC (NC-507), which covers 80.0% of the Census metro’s 2020 population. The balance-of-state CoC covers Johnston and Franklin counties and has 5.5% of its population inside the metro, below the 99% containment threshold. [North Carolina CoC map](https://ourncmilitary.nc.gov/dmva-resource-guide/open#page=167), [Augmented MSA methods](augmented-msa-methods.md)

| Year-pair | Decision |
| --- | --- |
| 2021–22 | The studywide 2021 mask makes this pair unavailable. The 2022 endpoint audit records the Access Hub callback method. [Interview with Wake CoC](https://www.axios.com/local/raleigh/2023/11/03/behind-the-drop-in-homelessness-numbers-in-raleigh-durham) |
| 2022–23 | Held for unsheltered and total PIT. Wake included people who confirmed homelessness in callbacks to Access Hub callers in 2022 and dropped the method in 2023. The reported unsheltered count fell by 697, including 495 fewer people in families with children. The records give no basis for quantifying how much of the decline came from the method change. [Interview with Wake CoC](https://www.axios.com/local/raleigh/2023/11/03/behind-the-drop-in-homelessness-numbers-in-raleigh-durham), [2022 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_NC-507-2022_NC_2022.pdf), [2023 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_NC-507-2023_NC_2023.pdf) |
| 2023–24 | Held for unsheltered and total PIT. Wake reports fewer access-site surveys, incomplete coverage of known encampments, and no observation-based reporting or extrapolation in 2024. It also reports no change to sheltered-count methods. Shelter capacity expanded, including the opening of the Bryant Center in November 2023. The records establish a 322-person reported unsheltered decline and an increase in beds. They do not establish how much of the decline came from people moving into shelters. [FY2024 Wake CoC application](https://wakenc507.org/wp-content/uploads/2024/10/FY2024-NC-507-Consolidated-Application-1.pdf#page=51), [City of Raleigh shelter update](https://cityofraleigh0drupal.blob.core.usgovcloudapi.net/drupal-prod/COR13/managers-update-2024-16.pdf) |
| 2024–25 | Held for unsheltered and total PIT. Wake describes 2025 as a new benchmark, with more than 145 volunteers surveying known locations and follow-up surveys at service sites. The method change limits comparison with the incomplete 2024 field count. [2025 Wake CoC methods](https://wakenc507.org/wp-content/uploads/2025/07/CoC-Board-_PPT-_2025-05-01-MTG.pdf#page=15), [2025 benchmark discussion](https://wakenc507.org/wp-content/uploads/2025/07/CoC-Board-_PPT-_2025-05-01-MTG.pdf#page=28) |

The ledger preserves the published HUD counts and inventories for sheltered-only work. The 2025 CoC board deck gives different sheltered and total counts in 2022, 2023, and 2025. The CoC’s FY2024 application agrees with HUD in 2022–24, and the final 2025 HUD PIT report gives 840 sheltered and 287 unsheltered people. [FY2024 Wake CoC application](https://wakenc507.org/wp-content/uploads/2024/10/FY2024-NC-507-Consolidated-Application-1.pdf#page=228), [2025 Wake CoC board deck](https://wakenc507.org/wp-content/uploads/2025/07/CoC-Board-_PPT-_2025-05-01-MTG.pdf#page=20), [2025 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_NC-507-2025_NC_2025.pdf)

| NC-507 as reported by HUD | 2022 | 2023 | 2024 | 2025 |
| --- | ---: | ---: | ---: | ---: |
| Unsheltered PIT | 1,160 | 463 | 141 | 287 |
| Sheltered PIT | 374 | 453 | 851 | 840 |
| Emergency shelter beds, year-round | 331 | 375 | 739 | 600 |
| Emergency shelter beds, all columns | 351 | 489 | 779 | 958 |
| Emergency shelter, transitional housing, and Safe Haven beds, year-round | 539 | 470 | 860 | 715 |
| Emergency shelter, transitional housing, and Safe Haven beds, all columns | 559 | 584 | 900 | 1,073 |

The endpoint audit stores the all-columns shelter totals for sensitivity. The 2024–25 change was **−145 year-round beds** and **+173 beds across all columns**. The records do not quantify how much of that divergence reflects reclassification versus changes in capacity or providers. [2022 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_NC-507-2022_NC_2022.pdf#page=1), [2023 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_NC-507-2023_NC_2023.pdf#page=1), [2024 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_NC-507-2024_NC_2024.pdf#page=1), [2025 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_NC-507-2025_NC_2025.pdf#page=1)

## Boston–Cambridge–Newton follow-up

**2022–23 is held** because MA-516 increased direct outreach in encampments after the pandemic, used observation-only counting less often, and had more municipalities participating. Its unsheltered count rose from 302 to 487, accounting for 185 of the augmented area’s reported increase of 215. The CoC reported a stable sheltered-count method. [MA-516 FY2023 application](https://www.mass.gov/doc/coc-approved-consolidated-application/download#page=48), [HUD PIT workbook](https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-PIT-Counts-by-CoC.xlsb)

**2023–24 is held** because the available records do not reconcile the full sheltered count and bed inventory during the state family shelter expansion. Cambridge counted the new Registry of Deeds respite shelter in its PIT and listed 181 beds in its year-round HIC. In MA-516, sheltered PIT rose by 7,088 people, from 3,945 to 11,033, while year-round emergency shelter, transitional housing, and Safe Haven capacity increased by 583 beds, from 3,485 to 4,068. The inventory includes some Emergency Assistance projects, and the facility records cannot account for the difference across the full scope. A reconciliation would require count-night facility-level PIT and bed records. [Cambridge FY2024 application](https://static1.squarespace.com/static/5fb554c6bcf4c950ed250c4f/t/671fe82e8d4ce2583e27c245/1730144302748/2024.10.28_2024_ConsolidatedApp_PriorityListing.pdf#page=48), [Cambridge HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MA-509-2024_MA_2024.pdf#page=2), [MA-516 2023 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MA-516-2023_MA_2023.pdf), [MA-516 2024 HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MA-516-2024_MA_2024.pdf), [HUD PIT workbook](https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-PIT-Counts-by-CoC.xlsb)

## Charlotte, Denver, Louisville, Memphis, and Phoenix follow-up

| Augmented MSA | Year-pair | Decision and evidence |
| --- | --- | --- |
| Charlotte–Concord–Gastonia | 2010–11 | **Accepted with flags.** Mecklenburg used police estimates in both years. Field coverage remains incompletely documented. The local reclassified shelter inventory, including seasonal beds, rose by 525 beds, close to HUD's 539-bed increase in year-round inventory. [Mecklenburg PIT retrospective](https://localdocs.charlotte.edu/Urban_Institute/Reports_Studies/2009-2014_FinalPointinTimeCountRept.pdf#page=12), [Local bed series](https://forcharlotte.org/wp-content/uploads/2016/11/2017-Point-in-Time-Count-Report.pdf#page=21) |
| Charlotte–Concord–Gastonia | 2011–12 | **Accepted with flags.** The local and HUD bed totals show similar declines. HUD lists 414 fewer year-round emergency beds and 190 more transitional beds, a substantial change in the mix. [Local bed series](https://forcharlotte.org/wp-content/uploads/2016/11/2017-Point-in-Time-Count-Report.pdf#page=21), [2011 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_NC-505-2011_NC_2011.pdf), [2012 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_NC-505-2012_NC_2012.pdf) |
| Charlotte–Concord–Gastonia | 2013–14 and 2014–15 | **Held for unsheltered and total PIT.** Volunteer outreach started in 2014, when severe cold also limited coverage. The 2015 count expanded training and enlisted youth-serving organizations to reach young people. [2014 PIT retrospective](https://localdocs.charlotte.edu/Urban_Institute/Reports_Studies/2009-2014_FinalPointinTimeCountRept.pdf#page=12), [Methodology timeline](https://forcharlotte.org/wp-content/uploads/2016/11/2017-Point-in-Time-Count-Report.pdf#page=16) |
| Denver–Aurora–Centennial | 2011–12 | **Accepted with flags.** The archived 2011 survey names coordinators for all seven counties. The regional report compares survey results for both years and cautions that participation varies. The analysis uses the published HUD figures. [Archived 2011 survey](https://web.archive.org/web/20121116040028id_/http://mdhi.org/wp-content/uploads/2011/05/2011-PIT-Report-including-Appendices.pdf#page=2), [Regional report](https://www.coloradocoalition.org/sites/default/files/2017-01/2014%20State%20of%20Homelessness%20Report%20Denver.pdf#page=7) |
| Louisville/Jefferson County | 2022–23 | **Accepted with flags.** Metro describes the same seven-day outreach protocol introduced in 2021. The reference month changed from February to January. The extent of field coverage in each year is uncertain. [February 2022 method](https://louisvilleky.gov/sites/default/files/2023-03/DRAFT%20-%20LMG%20Annual%20Action%20Plan%202023.pdf#page=92), [January 2023 method](https://louisvilleky.gov/sites/default/files/2024-07/2023-annual-action-plan.pdf#page=96), [Final HUD counts](https://files.hudexchange.info/reports/published/CoC_Perf_CoC_KY-501-2023_KY_2023.pdf#page=3) |
| Memphis | 2023–24 | **Held.** Memphis Union Mission's 422 year-round beds disappear from the 2024 inventory, though an August 2024 resource guide lists the emergency shelter. Sheltered PIT fell by 501 and year-round beds by 481. The Mission's count-night capacity is unknown. [2023 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_TN-501-2023_TN_2023.pdf), [2024 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_TN-501-2024_TN_2024.pdf), [Pair ledger and local evidence](../recipes/site-inputs/augmented-msa/count-curation.json) |
| Phoenix–Mesa–Chandler | 2023–24 | **Accepted with flags.** The census, sampling, and extrapolation design is documented in both years. Survey participation may have changed with the shorter questionnaire and less paper use. Heavy rain on the 2024 count night may have led some people to seek shelter. [2023 PIT methodology](https://rock.stpatcc.org/Content/stpatcc/flyerstoshare/2023-PIT-Count-Report-Final.pdf#page=5), [2024 PIT report](https://azmag.gov/Portals/0/Homelessness/PIT-Count/2024/2024-PIT-Count-Report.pdf?ver=djMlOCF-KPo72ljiQxWHeg%3D%3D#page=4) |

## Chicago–Naperville–Elgin follow-up

**2023–24 remains held for unsheltered and total PIT.** Chicago's first December Pre-PIT Scan helped determine where teams looked in January. Street outreach teams led transit counting, with more train stations included. The PIT counted 151 people waiting at the new O'Hare intake center as unsheltered. IL-510's reported unsheltered count rose from 990 to 1,634. The frozen study area includes IL-500, IL-502, IL-506, IL-510, IL-511 (suburban Cook County), IL-514, and IL-517. IL-510 accounts for 644 of the area's 720-person reported increase. [2024 Chicago PIT report, pp. 3, 7–8, and 36](https://uofi.app.box.com/s/41vd1e9ntr7n91fhaga2p2jrfwkwj8w7)

| IL-510 designated new-arrival shelters | 2023 | 2024 |
| --- | ---: | ---: |
| HUD year-round beds | 1,921 across 13 HIC rows | 15,128 across 28 HIC rows |
| Beds in operation, City report | About 3,000 | 15,128 |
| Occupants on PIT night | 1,921 | 13,467 |
| Sheltered new arrivals in the general shelter system | 255 | 212 |

The City collected designated-shelter headcounts on tally sheets in both years. The 2024 HUD bed total matches the City's capacity figure, and the designated shelters reported about 89% occupancy. The public HIC truncates all 28 names to the same label, and the City's facility census begins in May 2024, so the match is at the aggregate level. The 2023 HUD bed total equals the City headcount, suggesting that some project entries may reflect occupancy. The City's estimate of about 3,000 operating beds indicates a capacity discrepancy. All 13 HUD rows are coded for households without children. The City counted 710 new arrivals in families with children, and only 255 new arrivals of any household type were in the general shelter system, so at least 455 people in families with children were in designated shelters. [2023 PIT report, pp. 4, 7, 9, and 21](https://www.courthousenews.com/wp-content/uploads/2024/01/2023-pit-report-chicago.pdf), [2024 PIT report, pp. 4, 7, and 10](https://uofi.app.box.com/s/41vd1e9ntr7n91fhaga2p2jrfwkwj8w7), [2023 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_IL-510-2023_IL_2023.pdf), [2024 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_IL-510-2024_IL_2024.pdf), [City facility census](https://data.cityofchicago.org/d/a4p3-hxgg)

The ledger retains the published sheltered totals and flags the HIC capacity uncertainty, household-type mismatch, and reporting of temporary beds in the year-round column. The sheltered totals remain available for sheltered-only work. The 2023 bed count warrants a sensitivity check, and the 2023 household split for designated beds is unreliable. Both current study ledgers keep the pair held because the shelter-change analysis uses the unsheltered outcome. [FY2024 CoC application](https://allchicago.org/wp-content/uploads/2026/10/FY2024-Chicago-CoC-Consolidated-Application-Final-10.30.24.pdf#page=53), [Pair curation](../recipes/site-inputs/augmented-msa/count-curation.json)

## Cleveland follow-up

**2022–23 is accepted with flags.** The January 19, 2023 advisory board minutes say the PIT method carried over from 2022, with more detailed age categories. Actual routes, outreach staffing, and volunteer turnout remain unverified. HUD reports 84 people unsheltered in 2022 and 180 in 2023. The county strategic plan shows 28 for 2022 in a chart labeled PIT, with no explanation for the discrepancy. The endpoint audit records 28 in a note and uses HUD's 84 for analysis. [January 2023 minutes](https://cuyahogacms.blob.core.windows.net/home/docs/default-source/boards-and-commissions/external/ohs/2023/011923-ohsminutes.pdf#page=1), [County strategic plan](https://cuyahogacms.blob.core.windows.net/home/docs/default-source/boards-and-commissions/external/ohs/2023/011923-ohsagenda.pdf#page=9), [2022 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_OH-502-2022_OH_2022.pdf#page=1), [2023 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_OH-502-2023_OH_2023.pdf#page=1)

The CoC's pandemic shelter response used hotels and other noncongregate space through March 2022. The effect on the January 2022 street count is unknown. Between count nights, year-round emergency shelter, transitional housing, and Safe Haven beds rose from 1,465 to 1,507. Across all inventory columns they rose from 1,701 to 1,810, including 21 more seasonal and 46 more overflow or voucher beds. The endpoint audit retains the all-column totals for sensitivity checks. [Archived FY2023 CoC application](https://web.archive.org/web/20250517191956id_/https://hhs.cuyahogacounty.gov/docs/default-source/homeless/coc/2023/fy23cocapplication.pdf#page=30), [2022 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_OH-502-2022_OH_2022.pdf#page=1), [2023 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_OH-502-2023_OH_2023.pdf#page=1)

**2023–24 is held for unsheltered and total PIT.** The 2024 count used a longer overnight field window, brought in additional service locations and transit, and shortened the survey-card return deadline. The CoC attributes some of the drop from 180 to 115 to its deployment strategy, earlier deadline, and stronger seasonal shelter effort. The published sheltered counts and bed inventory remain available. [2023 count plan](https://cuyahogacms.blob.core.windows.net/home/docs/default-source/boards-and-commissions/external/ohs/2023/011923-ohsminutes.pdf#page=1), [2024 count plan](https://cuyahogacms.blob.core.windows.net/home/docs/default-source/boards-and-commissions/11162023-ohsadvbrdagenda.pdf#page=8), [FY2024 CoC application](https://hhs.cuyahogacounty.gov/docs/default-source/ohs/coc/2024/oh-502-cocrfa2024.pdf#page=52)

## Milwaukee–Waukesha follow-up

**2022–23 is accepted with flags.** The augmented area uses Milwaukee City and County CoC (WI-501). HUD records full January counts of 18 and 96 unsheltered people. The county documented placing people who had been living outside into motels during the pandemic. The 2023 count used a targeted street canvass. The corresponding 2022 field routes and staffing remain unverified, and the review found no documented break in the counting method. Reduced motel-voucher capacity may have contributed to the 78-person increase. The source records cannot establish how many former motel guests were counted outside. [County pandemic response](https://county.milwaukee.gov/EN/County-Executive/News/Press-Releases/Milwaukee-Continuum-of-Cares-Point-in-Time-Count-Sees-Record-Low), [2023 count field report](https://urbanmilwaukee.com/2023/02/17/annual-homeless-population-count-reveals-difficulties-in-find-people-shelter/), [2022 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_WI-501-2022_WI_2022.pdf#page=1), [2023 HUD PIT](https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_WI-501-2023_WI_2023.pdf#page=1)

Four 2022 motel-voucher entries total 200 year-round beds. Two 2023 motel-voucher entries total 52 seasonal beds. Truncated project names leave their relationship uncertain. The 2023 inventory adds 228 seasonal beds in all, including the 52 voucher beds. The CoC lists 2024 as its first count without COVID relief funds. [2022 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_WI-501-2022_WI_2022.pdf#page=2), [2023 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_WI-501-2023_WI_2023.pdf#page=2), [FY2024 CoC application](https://static1.squarespace.com/static/668c92d1a9a9942eaab37e0e/t/671bd0067b49c204ec70dd04/1753374607824/NOFOFY2024_websiteposting.pdf#page=51)

| WI-501 emergency shelter, transitional housing, and Safe Haven beds | 2022 | 2023 | Change |
| --- | ---: | ---: | ---: |
| Published year-round inventory | 1,130 | 967 | −163 |
| All inventory columns | 1,130 | 1,195 | +65 |
| Year-round inventory excluding listed motel vouchers | 930 | 967 | +37 |

The study uses the published year-round inventory. The endpoint audit stores the all-column totals and records the year-round comparison excluding motel vouchers in its notes. [2022 HUD HIC totals](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_WI-501-2022_WI_2022.pdf#page=1), [2023 HUD HIC totals](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_WI-501-2023_WI_2023.pdf#page=1), [Endpoint curation](../recipes/site-inputs/augmented-msa/count-curation.json)

## Denver newcomer-shelter follow-up

The December 2 review checked whether Denver's 2023–25 newcomer shelter response affects the study variables: year-round ES+TH+SH beds and unsheltered PIT. It does not. HUD lists the Migrant Response Shelter (989 beds in 2023) and HOST_Migrant Response_ES (4,843 beds in 2024) entirely in the overflow/voucher column. MDHI excluded people in newcomer-only shelters from its local 2024 sheltered count, but its unsheltered count of 2,919 matches HUD's. The 2022–23 and 2023–24 pairs remain **accepted with flags**. The 2024–25 bed comparison was later held under the [HIC column-move rule](#hic-column-move-rule), and its unsheltered PIT comparison remains accepted. The reviewed sources give no newcomer-specific unsheltered count, so the ledger flags that gap as a follow-up question. [2023 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_CO-503-2023_CO_2023.pdf#page=2), [2024 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_CO-503-2024_CO_2024.pdf#page=3), [MDHI PIT releases](https://www.mdhi.org/blog/tag/PIT)

| Pair | Unsheltered PIT | Year-round ES+TH+SH beds | Main inventory changes |
| --- | ---: | ---: | --- |
| 2022–23 | 2,078 → 2,763 | 6,125 → 6,204 | Newcomer and overflow shelters are outside the year-round column. |
| 2023–24 | 2,763 → 2,919 | 6,204 → 8,479 | 440 HOST Encampment Response hotel beds (Stay Inn, Comfort Inn, Radisson), which the city auditor distinguishes from migrant shelters. HOST Family NCS rows rise from 271 to 919 beds. |
| 2024–25 | 2,919 → 2,149 | 8,479 → 7,493 | DRM_Overflow Shelter_ES (450 beds) and HOST Family NCS Cold Weather Activation (375 beds) are year-round in 2024 and overflow/voucher in 2025. |

The 2024–25 bed change includes those two column moves. The CO-503 2024 endpoint stores a matched-category sensitivity of 7,654 beds (8,479 − 450 − 375). Against 7,493 in 2025, that gives a change of −161 instead of the published −986. The 2024 Tamarac Short-term row (298 beds) has no 2025 counterpart, and the sensitivity makes no assumption about it. [City shelter audit, November 2024](https://denvergov.org/files/assets/public/v/2/auditor/documents/audit-services/audit-reports/2024/city-shelters-november-2024-final.pdf#page=47), [2025 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_CO-503-2025_CO_2025.pdf#page=3)

## Springfield and Worcester follow-up

The December 2 review checked Massachusetts Emergency Assistance (EA) family shelter, including hotel placements, in Springfield (MA-504) and Worcester (MA-506). These pairs previously entered the ledger by inheriting legacy pair decisions; they now have pair-specific entries.

**Springfield 2023–24 and 2024–25 are held from the year-round shelter analysis**, following the Minneapolis–St. Paul rule. HUD's 2023 HIC reports 270 EA hotel beds as overflow/voucher. The 2024 HIC reports 695 beds in three EA hotels (West Springfield Clarion, Holyoke Homewood Suites, Chicopee Quality Inn) as year-round. The 2025 HIC moves the Clarion's 237 beds back to overflow. Year-round beds go 2,666 → 3,436 → 2,376, while all-column totals go 3,057 → 3,436 → 2,964. Unsheltered PIT (115 → 177 → 211) remains accepted. [2023 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MA-504-2023_MA_2023.pdf), [2024 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MA-504-2024_MA_2024.pdf), [2025 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MA-504-2025_MA_2025.pdf)

**Springfield 2013–14 and 2014–15 are accepted with flags.** DHCD hotel and motel placements appear as overflow/voucher beds in all three years, and year-round beds rise from 1,168 to 1,418 to 2,143 as new family shelter units open. The FY2015 CoC application confirms that the 2015 sheltered count included state family shelter units created after 2014. Sheltered PIT exceeds year-round beds in each year, a diagnostic flagged under `sheltered_pit_exceeds_year_round_beds`. HUD's 2013 CoC report shows 4,112 year-round beds because it lists HAP HomeBase (2,944 beds) as transitional housing. The curated 1,168 excludes HomeBase as rapid rehousing, consistent with 2014, when HomeBase is reported outside ES+TH+SH. [2013 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MA-504-2012_MA_2013.pdf), [FY2015 CoC application](https://www.nhipdata.org/local/upload/file/Springfield-Hampden%20CoC%20FY15%20Application.pdf#page=31)

**Worcester 2023–24 and 2024–25 are accepted with flags.** Year-round beds rise from 1,651 to 1,899 and then stay at 1,899. HUD's project rows identify the EA family shelter providers in both years. In 2025, HUD adds 85 seasonal and 892 overflow/voucher beds. This is new capacity outside the year-round column, not beds moving between columns. [2024 HUD HIC](https://files.hudexchange.info/reports/published/CoC_HIC_CoC_MA-506-2024_MA_2024.pdf), [2025 Massachusetts HIC](https://files.hudexchange.info/reports/published/CoC_HIC_State_MA_2025.pdf)

| CoC | Year | Year-round | Seasonal | Overflow/voucher | All columns |
| --- | ---: | ---: | ---: | ---: | ---: |
| MA-504 | 2013 | 1,168 | 0 | 1,077 | 2,245 |
| MA-504 | 2014 | 1,418 | 0 | 1,310 | 2,728 |
| MA-504 | 2015 | 2,143 | 0 | 955 | 3,098 |
| MA-504 | 2023 | 2,666 | 32 | 359 | 3,057 |
| MA-504 | 2024 | 3,436 | 0 | 0 | 3,436 |
| MA-504 | 2025 | 2,376 | 67 | 521 | 2,964 |
| MA-506 | 2024 | 1,899 | 0 | 1 | 1,900 |
| MA-506 | 2025 | 1,899 | 85 | 892 | 2,876 |

The ledger stores the all-column totals as endpoint sensitivity values. The Springfield holds remove two pairs from the accepted shelter sample; the pilot rerun under bead `coclab-augmented-msa-pair-recovery-i3wp5.15` will update the sample totals below.

## HIC column-move rule

A column move is a named HIC project whose beds move between the year-round ES+TH+SH column and the seasonal or overflow/voucher columns, or that leaves shelter for PSH or RRH, between the two endpoints of a pair. These moves are not random noise. Emergency programs entered the year-round column at the 2023–24 peak and left it in 2024–25, so they bias the bed change in one direction.

- **Hold** the pair's year-round bed comparison when the moved beds are at least 10% of the area's year-round beds at either endpoint.
- **Below 10%**, accept with flag `hic_column_move_below_threshold`. The pair stores matched-category area totals (`sensitivity_first_shelter_beds`, `sensitivity_last_shelter_beds`) that keep the project in the same category at both endpoints.
- Each affected CoC-year endpoint stores its all-columns ES+TH+SH total (year-round + seasonal + overflow/voucher) in `hic_sensitivity_shelter_beds`. The published year-round total stays the primary value.

The rule was adopted on December 3, 2026. Robustness runs will compare the primary series with a corrected-column series and with an all-columns exposure specification. Under this rule, Minneapolis–St. Paul (2023–25), Springfield (2023–25), Rochester (2024–25, 14.5%/12.9%) and Oklahoma City (2024–25, 19.0%/25.6%) stay held. Denver 2024–25 is now held for beds. Its two moved projects are 825 beds in 2024 (9.7%), and in 2025 they list 1,784 overflow/voucher beds (23.8%). Its unsheltered PIT comparison stays accepted.

## Wave 2 follow-up

The December 3 review used HUD's annual PopSub and HIC reports for every member and endpoint, dated local count materials, and HIC project rows. Boundary differences were measured by assigning 2010 and 2020 census block population to the difference between each annual boundary and frozen B2024, divided by the frozen union population. This measurement only screens boundaries: no count is prorated. A residual under about 1% of the union population, in edge pieces, is accepted with `boundary_residual_negligible`; larger residuals are held with `boundary_residual_material`. HUD publishes no per-CoC 2018 HIC reports, so 2018 values come from the HUD User workbook and are checked against the 2017 and 2019 project rows. In 2013, HUD's printed shelter subtotal includes RRH listed as TH; curated values exclude it. Each decision cites its sources in the [pair ledger](../recipes/site-inputs/augmented-msa/count-curation.json), and the source operations are in [coc-year-scopes.csv](../recipes/site-inputs/shelter-capacity-curation/coc-year-scopes.csv).

### Historical pairs

| Area | Accepted | Held, and why |
| --- | --- | --- |
| Boston–Cambridge–Newton | 2010–11, 2011–12, 2013–14, 2015–16, 2017–18, 2018–19 | None. The HIC endpoints now sum HUD's merger predecessors (MA-508, MA-512, MA-513, MA-517, MA-518 into MA-516; MA-520 into MA-511), giving MA-516 2013 = 2,348. DHCD hotel beds move from year-round to overflow in 2010–11: 2.5% of union beds, matched totals 9,305 → 9,275. |
| Buffalo | — | 2010–12, 2013–14: summing NY-508 and NY-524 still leaves 11.3–11.5% of the population outside B2024. |
| Bridgeport | — | 2015–20: CT-503 residual is 12.2% added and 4.4% removed after the CT-506/CT-508 merger. |
| Cincinnati | 2010–11, 2011–12 | None. The residual is 0.66% added (orchestrator decision: missing facility addresses are not a reason to hold). |
| Columbus | — | 2010–12: OH-503 residual is 2.1%. |
| Dallas–Fort Worth | — | 2013–15: joint TX-600/TX-601 residual is 3.3%. |
| Grand Rapids | — | 2013–14: union residual is 29.8%. |
| Houston | — | 2011–15: TX-700 residual is 8.8%. |
| Kansas City | — | 2013–15: union residual is 10.2%, mostly in Wyandotte County. |
| Memphis | 2010–11, 2011–12 | 2013–14: the residual is 69.8%, which looks like a defect in the boundary archive; see bead `.5`. |
| New Orleans–Metairie | 2015–16, 2016–17, 2019–20 | 2010–14: about 8.1% of the population missing. 2017–19: curated 2018 is 779 beds, against 1,053 in both 2017 and 2019 (bead `.17`). |
| New York–Newark | 2010–11, 2012–13, 2014–15, 2015–16 through 2019–20 | 2013–14 PIT: NJ-515's new survey process in 2014. NY-603 sums NY-605 for HIC in 2010–11. |
| Philadelphia–Camden–Wilmington | 2010–11, 2017–18, 2018–19, 2019–20 | Six pairs where NJ-512 PIT was sheltered-only or missing (2012, 2014, 2016). |
| St. Louis | 2022–23 | 2017–18: 2018 data quality (bead `.17`). |
| Salt Lake City–Murray | — | 2010–15: Tooele County was inside UT-500 until 2016 (4.9% of the population). |
| San Antonio | — | 2010–14: TX-500 residual is 1.7%. |
| Tucson | — | 2010–20: AZ-501 residual is 3.7–5.2% in Pima County. |
| Tulsa | 2013–14, 2015–16 through 2019–20 | 2010–12: OK-501 lacks territory that later came from OK-500 and OK-505 (6.4%). |
| Virginia Beach–Chesapeake–Norfolk | 2011–17, 2019–20 | 2017–19: the VA-503 2018 drop (248 → 128 → 169; bead `.17`). The 2014–15 and 2019–20 declines (3–4% of union beds) are accepted with `hic_change_partially_reconciled`. Union Mission's 110-bed move in 2015–16 is 8.7%/8.2%, matched totals 1,261 → 1,226. |
| Washington | 2012–13 and nine other pairs | None. Hotel Placements moves from seasonal to year-round in 2012–13 (6.2%/1.1%), matched totals 9,643 → 9,859. |

### 2024–25 pairs

The 2024–25 boundaries are the same by feature hash, so the review checked reporting scope only.

| Decision | Areas |
| --- | --- |
| Accepted | Birmingham, Boston (EOHLC hotels 6.6%/1.2%, matched totals 12,806 → 12,936), Charlotte, Chicago, Cincinnati, Cleveland, Columbus, Dallas–Fort Worth, Grand Rapids, Indianapolis, Jacksonville, Kansas City, Louisville, Memphis, Milwaukee, Nashville, Orlando, Phoenix, Richmond, Salt Lake City, San Antonio, Tampa, Tucson, Tulsa, Washington (MD-601 Motel 6 rows, 1.4%/2.2%) |
| Accepted, then unavailable | Atlanta: accepted (GA-508 New Horizon moves to PSH, 2.3%/2.5%), but one member's 2025 unsheltered count was carried forward |
| HIC held | Denver, Rochester, Oklahoma City (column moves of 10% or more at one endpoint) |
| PIT held | New Orleans (Superdome-area encampment clearance before the 2025 count), Pittsburgh (Allegheny County's January 2025 method change; HIC accepted with Auberle's 7.1%/7.9% move), St. Louis (MO-501's improved outreach), New York (missing HOPE shadow count; DYCD youth drop-in sites), Los Angeles, Miami and nine other areas where HUD marks a member's unsheltered count as carried forward |
| Held, other | Philadelphia (Burlington County did no 2024 unsheltered count) |

Chicago's IL-510 year-round beds fall from 20,190 to 8,873. The 2024 HIC reports no seasonal or overflow beds; the 2025 HIC reports 25 seasonal and zero overflow/voucher beds (8,898 all columns). The decline remains large in all columns, but the truncated project names prevent a complete project-level split between closures and reporting changes.

## Wave 3 follow-up

The December 3 review covered the remaining held pairs with complete counts (geometry changes and inherited legacy holds), the 2018 bed-count anomalies, Kingston and Ithaca, and every pair held for a missing unsheltered count. Accepted pairs rise from 864 to 877. Each decision cites its sources in the [pair ledger](../recipes/site-inputs/augmented-msa/count-curation.json).

### Merger predecessors

HUD's 2024-vintage PIT workbook reports historical counts under the successor CoC, so its rows already include CoCs that later merged into a frozen member. The annual HIC files list those predecessors separately until the merger. A screen of HUD's CoC Mergers tab against the curated HIC files found frozen-member bed endpoints that left predecessors out. The endpoints that accepted pairs depend on now sum them:

| Frozen member | Predecessor added to the bed sum | Years |
| --- | --- | --- |
| MA-516 | MA-510 Gloucester/Haverhill/Salem/Essex County (merged 2021) | 2010–2020 |
| MO-604 | KS-501 Kansas City/Wyandotte County (absent from HUD's merger tab) | 2013–2015 |
| NY-508 | NY-524 (merged 2013), NY-517 (merged 2015) | 2010–2014 |
| VA-501 | VA-512 Chesapeake, VA-519 Suffolk (merged 2011) | 2010 |

Once the predecessor polygons are included, Buffalo's and Kansas City's residuals fall below 0.15%, and their 2010–2016 pairs are accepted. Wave 2's Kansas City "archive omission" was the missing KS-501 predecessor. Predecessor gaps that remain in held pairs (CT-503, MN-503 2010, IL-511 2010) are tracked in bead `coclab-augmented-msa-pair-recovery-i3wp5.18`, which adds automatic predecessor sums and a build check.

### Boundary decisions

| Area | Decision |
| --- | --- |
| Boston–Cambridge–Newton | All pairs ending by 2020 are held. HUD's annual files for 2010–2020 leave about 1,933 km² of the frozen union (about 20.4% of its population, in 45 Middlesex County municipalities) outside every CoC polygon, even with all predecessors included. In 2021, MA-516 grows from 1,266 to 4,481 km² and the gap closes. The pairs can be restored if dated evidence shows those towns were inside a counted CoC before 2021. |
| Memphis | 2012–15 accepted with `boundary_archive_defect_confirmed`. The 2013–14 TN-501 polygon covers 1,194 km² of Shelby County's 2,023 km², while HUD's reports name Memphis/Shelby County throughout. |
| Grand Rapids | 2013–15 accepted with `boundary_archive_defect_confirmed`: the 2013–14 MI-506 polygon is a fragment of Kent County. |
| Virginia Beach | 2010–11 accepted with the predecessor sum; 2022–23 accepted. |
| Accepted, residual under 1% | Cincinnati 2012–13, Dallas 2016–17, New Orleans 2022–23, New York 2011–12 (its 6.8% residual is Nassau County, summed as NY-605), Philadelphia 2022–23, St. Louis 2018–19 and 2023–24, Tampa 2022–23, Tulsa 2014–15, Washington 2022–23 |
| Held, residual over 1% | Bridgeport 2018–19 (11.7%), Columbus 2012–13 (2.1%), Dallas 2015–16 (2.8%), New Orleans 2011–15 (8.6%), St. Louis 2015–17 (2.3%), Salt Lake City 2015–16 (4.9%), San Antonio 2014–15 (1.5%), Tucson 2022–23 (5.2%; reviews disagree on whether it is added or removed), Tulsa 2012–13 (6.4%), Minneapolis 2010–11 (MN-510 predecessor) |

A missing documented transfer is not evidence that the counted area stayed the same, so residuals above about 1% are held unless something positively explains them, such as a predecessor sum or a broken archive polygon.

### Legacy exclusions

Manchester–Nashua (`31700`) is now accepted as an evidence-backed documented-footprint exception: the 2004 HUD application and 2023 charter list the same 11 municipalities, while the B2024 overlay maps 100% of Hillsborough County. The documented reporting footprint is 74.1%, and controls use those same 11 municipalities; the study-level exclusion now applies only to the frozen benchmark comparison. Two pairs touching NH-502's 2014 carried-forward unsheltered count remain held, and the 2021 mask remains in force. Bridgeport stays excluded: CT-503's boundary moves from Fairfield County towns to the planning-region footprint (Shelton leaves; Bridgewater and New Milford enter), and the published counts cannot be reallocated. The Seattle, Racine and Yuba City holds now give specific reasons, such as King County's 2017 change to canvassing 396 of 398 tracts. A pair needs both study variables, so a documented unsheltered-count break holds it even when its bed comparison is clean.

### 2018 bed counts, Kingston and Ithaca

HUD publishes no per-CoC 2018 HIC reports, and its 2018 state PDFs return 404. Four study-area CoCs have implausible 2018 values, so their 2017–18 and 2018–19 bed comparisons are held (PIT stays accepted):

| CoC | Year-round ES+TH+SH, 2017 → 2018 → 2019 | RRH, 2017 → 2018 → 2019 |
| --- | --- | --- |
| TN-501 Memphis | 1,524 → 1,103 → 1,415 | 567 → 180 → 387 |
| LA-503 New Orleans | 1,053 → 779 → 1,053 | 665 → 702 → 634 |
| VA-503 Virginia Beach | 248 → 128 → 169 | 70 → 270 → 150 |
| MA-515 Fall River | 294 → 344 → 281 | 300 → 213 → 11 |

Kingston's 2012 HUD summary (321 year-round beds) includes the 200-bed Ulster County DSS motel row that the project table lists as overflow/voucher. The corrected endpoint is 121 beds (91 ES + 30 TH), with 321 kept as a sensitivity value. Ithaca's 2018–20 counts match the local reports and stay accepted.

### Missing unsheltered counts

All 408 pairs held for a missing unsheltered count were searched for locally conducted counts. None qualified. The northern California areas (CA-5xx CoCs) had only a single search pass, because that review was stopped when the machine ran low on memory; they deserve a second pass. A local count must report its own count-night result, not repeat the prior year's carried-forward number. For example, Kane County's 2018 figure (25) is the carried-forward 2017 value quoted from HUD's own report, and Santa Barbara's "January 2014" figure equals the observed 2013 count. Each held pair now names the CoC and year without an observed count. The 103 member CoCs with gaps are listed in [unsheltered-count-gaps.csv](../recipes/site-inputs/augmented-msa/unsheltered-count-gaps.csv), which feeds the two-year pair ledger (bead `coclab-augmented-msa-pair-recovery-i3wp5.8`). Most are documented biennial counts, such as Los Angeles before 2015, Detroit, Multnomah County and the suburban Cook and DuPage County CoCs.

## Wave 4 follow-up

The December 4 review settled the remaining boundary questions, checked every accepted pair with an exactly repeated value, and repeated the northern California search for local counts. Accepted pairs rise from 877 to 889. Two corrections to the wave 3 text: MA-510 is the Gloucester/Haverhill/Salem/Essex County CoC (Somerville is MA-517), and the Boston coverage gap lies entirely in Middlesex County.

### Boundaries

| Area | Decision |
| --- | --- |
| Tucson | All 13 pairs accepted with `boundary_archive_defect_confirmed`. HUD's 2010–2022 AZ-501 polygons match TIGER Pima County to within about 8 km². The 2023–2025 polygons and the frozen B2024 boundary leave out 314.5 km² of Pima County (Marana and Tucson county subdivisions; 51,417 residents in 2020 blocks), and no CoC polygon covers that area. HUD's [2024 jurisdiction crosswalk](https://files.hudexchange.info/resources/documents/CoC-Con-Plan-Jurisdiction-and-ESG-HOME-Recipient-Crosswalk.pdf) assigns all of Pima County to AZ-501, and [TPCH](https://tpch.net/point-in-time-count/) describes its count as countywide, so the counted area stays the same; the hole in the frozen polygon is tracked in bead `coclab-augmented-msa-pair-recovery-i3wp5.21`. This settles the wave 3 disagreement: the 2022 difference is 51,417 residents added, none removed. |
| Boston–Cambridge–Newton | Pairs ending by 2020 stay held. The gap is 45 Middlesex County municipalities, including Lowell, Billerica, Lexington, Watertown and Everett. HUD's [FY2021 MA-516 dashboard](https://files.hudexchange.info/reports/published/CoC_Dash_CoC_MA-516-2021_MA_2021.pdf) maps the 2020-to-2021 expansion, and no pre-2021 source puts these towns in another frozen member, so the counted population changed in 2021. |
| Minneapolis–St. Paul | 2010–11 accepted. Adding MN-510 (merged into MN-503) leaves 6,323 residents, 0.22% of the frozen union, outside it. HUD's 2010 reports show 776 people in MN-503 and 148 in MN-510, and the 2024-vintage workbook already reports their combined 924 under MN-503; the year-round bed endpoint is 844 + 208 = 1,052. |

### Repeated values

All 26 accepted pairs whose unsheltered count (7) or year-round beds (19) are exactly the same at both endpoints were checked against HUD project reports and local count reports. Twenty-four are verified repeats and carry `repeated_value_verified`. For example, the Coalition for the Homeless reports 1,614 unsheltered people in both its [2018](https://irp-cdn.multiscreensite.com/2d521d2c/files/uploaded/Final-2018-Homeless-Count-Executive-Summary.pdf) and [2019](https://www.nhipdata.org/local/upload/file/2019-PIT-Report-Final%20Houston.pdf) Houston counts. Punta Gorda keeps a 90-bed total from 2017 to 2020 while its project rows change. Two stay accepted with `repeated_value_unresolved`:
- **Rochester 2022–23.** A [June 2024 article](https://www.wxxinews.org/local-news/2024-06-27/rising-number-of-homeless-families-points-to-monroe-countys-deepening-housing-crisis) reporting 80 unsheltered people describes the January 2024 count (HUD's 2024 figure is also 80), and it confirms 42 for 2023.
- **Erie 2019–20.** The local 2020 chart (996 sheltered, 8 unsheltered) measures a different scope from HUD's (342 sheltered, 6 unsheltered).

### Northern California and Fresno

A second search of the 102 held northern California pairs found no qualifying local count. Each held pair now names the CoC-year and the sources checked. Contra Costa's 2014 figure (1,329 unsheltered) equals 2013's, and no original 2014 report was found. Fresno–Madera's 2014 count took place on February 27; its pairs were already accepted, and HUD's values match the CoC's own report.

### Two-year spans

Areas whose member CoCs count unsheltered people only every other year now have a separate two-year pair ledger (decisions in [biennial-count-curation.json](../recipes/site-inputs/augmented-msa/biennial-count-curation.json)). A span needs observed unsheltered counts and year-round beds for every member at both endpoints, and no endpoint or middle year can be 2021.

All 20 count-complete spans for Los Angeles, San Francisco, Sacramento, Portland and Atlanta are held:
- **Documented method breaks (8 spans):**
  - Los Angeles: LAHSA's 2015–17 youth and demographic survey changes, Orange County's move from a sample estimate to a full street count by 2019, and LAHSA's 2023 changes for 2022–24.
  - Portland: Multnomah's more comprehensive 2019 count, and its added administrative data in 2025.
  - San Francisco: the 2013 youth supplement, and Contra Costa's 2022 no-contact, multiplier-based count against a 2024 observational count.
  - Atlanta: Fulton County's 2022 waiver and its service-provider and hotspot method.
- **Atlanta 2013–15:** the 2013 and 2014 boundary files leave out 6.5% of the frozen union's population, and no source shows the polygon is an archive error.
- **Incomplete local evidence (11 spans):** dated local count reports were not found for every member at both endpoints, so stable methods could not be confirmed.

HUD's changes in how it prints CoC names are label changes, not scope changes. For Portland 2023–25, the 2024–25 geometry match covers the missing 2025 boundary file. Completing the local-report review for the incomplete spans is tracked in a follow-up bead.

### Other corrections

- Denver CO-503 2024: the matched-category sensitivity (7,654 beds) moves from the endpoint to the 2024–25 pair, the only comparison it applies to.
- Five held pairs now carry a material flag that names their hold reason (`hic_column_move_over_threshold` or `pit_method_break`).

## Wave 5 follow-up

The December 5 review finished the two-year spans, corrected Tucson's county controls, completed 2024 unemployment controls and reran the shelter pilot. No annual pair disposition or PIT/HIC endpoint value changed.

### Two-year spans

The two-year ledger now keeps only spans that bridge a missing middle-year unsheltered count: 226 spans, down from 924. The other 698 have an observed middle year, so annual pairs already cover them. The screens compare PIT source CoCs and count operations at both endpoints and HIC sources in all three years, and they apply the annual boundary review threshold (1% and 1 km²) to both annual steps. A span that passes these screens still needs local method evidence before it is accepted.

Local evidence is needed only for members with no observed middle-year count; members that count every year are covered by the annual screens. Accepting a span requires dated reports for both endpoints showing no change that alters unsheltered coverage or estimation. Ordinary refinements are not breaks: count apps, survey questions, coordinators and youth-count supplements. A count moved outside late January is accepted with `pit_count_date_outside_january`.

Of the 226 spans, 16 are accepted: Chico (2011–19, four spans), Santa Cruz–Watsonville (2011–17, three), San Luis Obispo (2015–19, two), Santa Rosa (2011–15, two), Vallejo (2015–19, two), San Jose (2013–15), El Paso (2017–19) and Portland (2015–17). Portland's 2017 count was postponed to February 22 after snowstorms, and Butte County's 2019 count to March after the Camp Fire, so both carry the date flag. 115 spans are held and 95 are unavailable:
- **Documented method breaks (32).** Examples:
  - LAHSA covered 922 census tracts in 2011 and 1,355 in 2013.
  - Alameda County replaced a service-site sample with a full street canvass in 2017 ([2017 report](https://web.archive.org/web/20191214145923id_/http://everyonehome.org/wp-content/uploads/2016/02/2017-Alameda-County-8.1-2.pdf), p. 17).
  - Contra Costa moved to a full census in 2015, and San Mateo stopped counting RVs on private property.
  - Sacramento used a stratified census-tract sample in 2024, against 143 sampled areas in 2022.
  - Southern Nevada enumerated every tract in 2011 but extrapolated for the 6% not canvassed in 2013.
  - Maricopa switched from a night tally to a morning survey in 2013.
  - In Lane County in 2015, 245 people counted in warming shelters would otherwise have been unsheltered.
  - Multnomah's 2015 East County count says it improved surveying.
  - FY2013 materials describe a more comprehensive FL-502 count.
- **Incomplete local evidence (60).** A required member's endpoint report was not found on the publisher site or in the Internet Archive. Each reason lists the searches. San Francisco 2017–19 lacks only San Mateo's 2017 report.
- **Middle-year boundary review (22).** A member's annual boundary step is missing from the archive or reaches the review threshold.

### Tucson controls and other polygon gaps

The roster now gives Tucson whole-county Pima support, like the Denver, Buffalo and Houston overrides. This follows HUD's 2024 jurisdiction crosswalk and the countywide TPCH count, and it corrects the archive hole described in wave 4. Tucson's population control rises by 41,253 in 2010 and 45,277 in 2025. The unemployment rate does not change, because Pima is the only county. A screen of every frozen member found no other uncovered gap over 0.5% of an area's population, apart from three cases:
- Austin's Hays County gap lies inside TX-607.
- Naples (Collier, 1.04%) and North Port (Sarasota, 0.52%) have mostly coastal and Everglades land that no 2024 CoC polygon covers. These are tracked in a follow-up bead.

### 2024 unemployment controls

2024 annual and matched 2024–25 county unemployment was missing for 347 counties. It now comes from the BLS LAUS API (retrieved December 5, 2026) and BLS state flat files (dated December 2, 2026). No existing value changed. Dallas–Fort Worth, St. Louis, Virginia Beach and Washington gain complete 2024 controls. Every area is now complete except Bridgeport: BLS replaced Connecticut counties with planning regions, which do not map onto the former counties.

### Shelter pilot sample

The December 5 rerun has 889 eligible pairs in 97 areas and 670 one-year lag triplets in 90 areas. The December 2 package had 791 pairs in 90 areas and 600 triplets in 82 areas.
- **Change.** 105 pairs were added and 7 dropped. The dropped pairs are Denver 2024–25 and Springfield 2023–25 (column moves over 10%) and Memphis and Providence 2017–19 (unresolved 2018 bed counts).
- **New areas.** Boston, Chicago, New York, Philadelphia, St. Louis, Virginia Beach and Washington.
- **Large metros with no eligible pair.**
  - Los Angeles, San Francisco, Sacramento, Atlanta, Portland and Detroit: members count unsheltered people every other year, and their two-year spans are held, apart from Portland 2015–17.
  - Hartford and San Juan: no member CoC.
- **Large metros with one eligible pair.**
  - Chicago, Baltimore and San Jose: unsheltered counts carried forward.
  - Boston: the pre-2021 coverage gap.

The per-area [coverage matrix](augmented-msa-coverage-matrix.md) lists accepted, held and eligible pairs, triplets and accepted two-year spans.

## Joint review complete

The eligibility ledgers contain 791 controlled same-year pairs and 600 one-year lag triplets. Milwaukee adds the 2022–23 pair and the 2022–24 triplet. All cases tracked in bead `coclab-augmented-msa-scope-review-fa6tx` have a disposition.

## Documented changes from the initial review

The 19 pairs held on documented evidence cover Buffalo (2015–16), Charlotte (2022–23 and 2023–24), Chicago (2022–23), Cincinnati (2013–14), Columbus (2015–16 and 2016–17), Indianapolis (2022–23), Jacksonville (2016–17), Minneapolis–St. Paul (2022–23), Nashville (2014–15), New York–Newark (2023–24), Oklahoma City (2013–14 and 2017–18), Orlando (2013–14), Phoenix (2014–15, 2016–17, and 2017–18), and Washington (2023–24). Each decision includes the dated source and the reason in the pair ledger.


## Release review update — 2026-12-10

### Manchester–Nashua reporting footprint

The 2004 Greater Nashua HUD application (p.1) and 2023 Governance Charter (p.1) list Nashua and the same nine surrounding towns; NH-501 serves Manchester. The B2024 overlay maps all of Hillsborough County to NH-501/NH-502, but the documented reporting footprint is 11 municipalities (313,367 of 422,937 residents, 74.1%). Treat 100% as mapped coverage and 74.1% as documented reporting footprint. The evidence-backed exception accepts the 11 unmasked adjacent-year pairs with observed unsheltered PIT and aligned town controls, holds 2013–14 and 2014–15 for NH-502’s 2014 carried-forward unsheltered count, and leaves 2020–21 and 2021–22 unavailable by the study mask. The exclusion now applies only to the frozen benchmark comparison.

### New York–Newark merger successor, 2011–12

HUD’s 2011 PopSub and HIC reports list Nassau (NY-605) and Suffolk (NY-603) separately; the 2012 merged NY-603 reports cover both. HUD’s 2024-vintage PIT workbook already preaggregates the 2011 successor value, so use it once. Sum the separate 2011 NY-605 HIC predecessor row into NY-603. The 2011 map residual is measured and reconciled to the predecessor polygon, so the pair’s positive scope evidence supports acceptance. Retain whole-CoC values without prorating and retain the single-pair omission sensitivity. In 2012 NY-600’s HUD HIC newly lists HPD Emergency Shelter (1,971 year-round beds), absent in 2011; this is 3.1% of area year-round beds, below the 10% threshold.
