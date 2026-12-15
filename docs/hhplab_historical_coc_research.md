# HHP-Lab: historical CoC research notes (2010–2024 panel, fixed 2024 footprints)

Compiled 2026-10-21. Primary sources preferred. **Confidence tags:** VERIFIED = read directly from the source; EXTRACTED = values pulled from a HUD PDF by name matching (spot-check before use); UNVERIFIED = lead only.

Access note: the cloud research environment could **not** download `huduser.gov` files (proxy block), so the 2007–2024 PIT/HIC by-CoC workbooks were not opened here. The per-CoC/per-year HUD Exchange PDFs (`files.hudexchange.info/reports/published/...`) *were* readable and are the main evidence below.

---

## 1. OR-504 Salem/Marion, Polk Counties — why 2011–2019 is missing

**Reporting-geography change (not GIS).** Marion + Polk were their own CoC until 2011, then merged into the 26-county Rural Oregon CoC (ROCC = **OR-505 Oregon Balance of State**) and returned as OR-504 when HUD approved the new CoC in **December 2019**.

| Year(s) | Marion/Polk reported under | Evidence |
|---|---|---|
| ≤2010 | OR-504 (lead: Mid-Willamette Valley Community Action Agency) | HUD PopSub 2010 exists for OR-504 (below); MWVHA history |
| 2011 (July vote) → 2019 | OR-505 Balance of State (ROCC) | MWVHA: steering committee "voted unanimously to join the 26-county Rural Oregon Continuum of Care" July 2011. HUD PopSub for OR-504-2011 does not exist (404). OR-505 HICs 2012 & 2019 list Salem-area projects. |
| Dec 2019 → present | OR-504 (Mid-Willamette Valley Homeless Alliance) | MWVHA: HUD approved new CoC Dec 2019; resolutions Polk 4/24/2019, Marion 5/22/2019, Salem 6/10/2019 |

- https://mwvhomelessalliance.org/history/the-decision-to-return-to-local-control (VERIFIED)
- https://mwvhomelessalliance.org/2022/07/21/what-is-a-continuum-of-care/ (VERIFIED)

**Retrospective combining:** None seen. HUD files report Marion/Polk inside OR-505 totals for 2011–2019; HUD has not split OR-505 historically. Recovering an OR-504 footprint for 2011–2019 needs sub-CoC (county) data, i.e. local reports or project-level HIC.

### OR-504 counts found

**HUD PIT 2010 (OR-504)** — VERIFIED
https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_OR-504-2010_OR_2010.pdf
PIT date 1/27/2010: ES 138, TH 461, SH not reported, **unsheltered 1,717**, total 2,316.
⚠ The unsheltered figure is roughly 7x the 2015 local street count (247). Local Marion/Polk counts historically included school/doubled-up and jail components, so the 2010 HUD submission probably used a non-HUD-standard definition. Treat it as an outlier.

**Local Marion/Polk PIT reports (sub-ROCC)**
- 2015 (Jan 28, 2015), MWVCAA report — VERIFIED
  https://www.co.marion.or.us/BOC/MWHI/Documents/2015%20Homeless%20Count%20Report_MarionPolk.pdf
  - Unsheltered: **247** (192 surveyed [Marion 139, Polk 53] + 55 observed) (p.3, pp.6–7)
  - Sheltered ES+TH: 582 (Marion 573, Polk 9) (pp.19–22)
  - The "1,660 overall" total includes school counts (491), jail (132) and short surveys. That is not HUD-comparable.
- 2017: Marion **1,049** total, Polk **102** total (OHCS PIT, via OHA indicator sheet). No sheltered/unsheltered split. VERIFIED
  https://www.oregon.gov/OHA/PH/ABOUT/Documents/indicators/homeless-county.pdf
  Also in OHCS "2017 Point-in-Time Estimates of Homelessness in Oregon" p.5: https://www.nhipdata.org/local/upload/file/2017-Point-in-Time-Estimates-Homelessness-Oregon.pdf (the report says county-level estimates are in an OHCS Tableau dashboard: http://tabsoft.co/2vDk00L, not checked)
- 2018 (Jan 31): **1,218** total Marion+Polk, "nearly 6% more than last year". No split. https://ktvz.com/?p=101881 (news, VERIFIED)
- 2011–2014, 2016, 2019 unsheltered by year: **not found** in primary sources online. Best leads: the OHCS county PIT dashboards/reports (one per odd year, 2011–2019) and MWVCAA's annual count reports (MWVHA contact: staff@mwvhomelessalliance.org, 503-540-1620). The Oregon BoS site https://oregonbos.org/pointintime returned a server error.

**Year-round ES+TH+SH beds, Marion/Polk projects inside OR-505 HIC** — EXTRACTED (name-matched; no project locations in the PDFs)
- 2012: https://files.hudexchange.info/reports/published/CoC_HIC_CoC_OR-505-2012_OR_2012.pdf
  ES 50 (Simonka Place 29, NWHS HOST 18, Polk Co. Parole & Probation 3); TH 372 (UGM Men's Shelter 126 *[coded TH]*, UGM Men's TH 49, YWCA Salem 49, MWVCAA ARCHES 58, St Francis Cardinal Lane 42, Simonka TH 25, NWHS HOST TH 12, MWVCAA Marion-Polk Transitional 11); SH 5 (HOAP Safe Haven) → **≈427**
- 2019: https://files.hudexchange.info/reports/published/CoC_HIC_CoC_OR-505-2019_OR_2019.pdf
  ES 316, TH 569, SH 0 → **≈885** (most rows carry an "MWVCAA-HIC-…" prefix, so MWVCAA reported for the whole Marion/Polk region).
  ⚠ Possible double entry: "MWVCAA-HIC-Salvation Ar…" TH 83 and "Salvation Army (Salem)" TH 91. Check the full row names.
- The same PDF pattern works for every OR-505 year 2011–2019 (`CoC_HIC_CoC_OR-505-{YYYY}_OR_{YYYY}.pdf`), so a script could filter on the MWVCAA/Salem project list.

---

## 2. PA-512 York City & County — why 2010 is missing

**Reporting-geography change (not GIS).** From 2005 to 2010 York participated in the **Central/Altoona Regional Housing Advisory Board = PA-507 Altoona/Central Pennsylvania CoC**. It went back to a single-county CoC (PA-512) in **2011** with HUD approval.
- https://www.ycpc.org/164/York-County-Coalition-on-Homelessness-YC (York County Planning Commission, CoC lead; VERIFIED)
- HUD PopSub PA-512-2010 and PA-512-2009 do not exist (404). PA-512-2011 does exist. VERIFIED
- York shelters appear in the **PA-507 2010 HIC**. VERIFIED (below)

(If the HUD workbook shows PA-512 values for 2007–2009, compare them with PA-507's coverage. York may have reported a separate PIT before 2010 while applying jointly. Not resolved here.)

### Counts

**PA-507 2010 PIT (includes York, not separable by county)** — VERIFIED
https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_PA-507-2010_PA_2010.pdf
1/27/2010: ES 487, TH 586, unsheltered **94**, total 1,167.
For comparison, PA-507 2011 (York gone): ES 428, TH 435, unsh 98, total 961. https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_PA-507-2011_PA_2011.pdf
Differencing the two years does **not** isolate York cleanly: 1,167 − 961 = 206 vs York 2011 = 257, and PA-507's unsheltered count rose.

**PA-512 2011 PIT (first standalone year)** — VERIFIED
https://files.hudexchange.info/reports/published/CoC_PopSub_CoC_PA-512-2011_PA_2011.pdf
1/26/2011: ES 126, TH 106, unsh **25**, total 257.

**York 2010 unsheltered:** no county-specific primary figure found. Options: impute, or ask YCPC for the 2010 York sub-count (717-771-9870).

**York 2010 year-round beds from PA-507 2010 HIC** — EXTRACTED
https://files.hudexchange.info/reports/published/CoC_HIC_CoC_PA-507-2010_PA_2010.pdf
- ES: York Union Rescue Mission (W&C 70, Transient 40, Senior Care 10), York YWCA ACCESS 45, YMCA York Men's 6, Bell Family Shelter 40, Hanover Area Council of Churches Changing Lives 32 → **243**
- TH: URM New Creation 40, URM Spiritual Life 35, YWCA Bridge 34, YWCA Still Waters 20, Bell Bridge Housing 29 → **158**
- SH: 0 → **ES+TH+SH ≈ 401**
- Excluded "Your Safe Haven Inc." (17), which appears to be Bedford County.
- Cross-check, PA-512 2011 HIC: ES 213, TH 177, SH 0 = **390**, same project set. https://files.hudexchange.info/reports/published/CoC_HIC_CoC_PA-512-2011_PA_2011.pdf

---

## 3. Historical CoC geography sources

| Source | Years | URL | Notes |
|---|---|---|---|
| HUD CoC GIS national geodatabases | 2019–2025 | `https://files.hudexchange.info/resources/documents/CoC_GIS_National_Boundary_{YYYY}.zip` | Listed on https://www.hudexchange.info/programs/coc/gis-tools/ |
| HUD CoC GIS state shapefiles | 2025 listed; older years seem to exist at the same path | `https://files.hudexchange.info/reports/published/CoC_GIS_State_Shapefile_{ST}_{YYYY}.zip` | OR_2010, OR_2012 and PA_2010 returned binary content (missing files return an error), so they appear to exist. Not unzipped. |
| HUD CoC GIS Toolkit (includes geocodes) | 2021+ only | GIS tools page above | HUD says 2005–2020 toolkits were withdrawn (ArcReader discontinued) |
| Stanford preserved copy, "CoC Grantee Areas, 2014" | 2014 | https://purl.stanford.edu/wm843fh7398 | Archival national shapefile |
| HUD GeoCodes reports (geocode → PPRN; added/removed areas) | FY2021–FY2024 | FY2024 https://hud.gov/sites/dfiles/CPD/documents/CoC/FY2024-GeoCodes-Report.pdf ; FY2023 https://www.hud.gov/sites/dfiles/CPD/documents/CoC/FY-2023-GeoCodes-Report.pdf ; FY2023 PPRN rev. https://www.hud.gov/sites/dfiles/CPD/documents/CoC/FY-2023-GeoCodes-PPRN-Report-Revised.pdf ; FY2022 https://www.hud.gov/sites/dfiles/CPD/documents/FY-2022-GeoCodes-Report.pdf ; FY2021 https://www.hud.gov/sites/dfiles/CPD/documents/FY-2021-GeoCodes-with-PPRN_Final.pdf | **They do not map geocodes to CoCs**; that link exists only in eSNAPS registration and the GIS layers |
| HUD CoC Names & Numbers | FY2021, FY2024 | https://www.hud.gov/sites/dfiles/CPD/documents/FY-2021_CoC-Names-Numbers_Final.pdf ; https://hud.gov/sites/dfiles/CPD/documents/CoC/FY2024-CoC-Names-Numbers.pdf | Diff these to find mergers and renames |
| Per-CoC/per-year PIT and HIC PDFs | 2005+ | `…/CoC_PopSub_CoC_{CoC}-{YYYY}_{ST}_{YYYY}.pdf`, `…/CoC_HIC_CoC_{CoC}-{YYYY}_{ST}_{YYYY}.pdf`, `…/CoC_Dash_CoC_{CoC}-{YYYY}_{ST}_{YYYY}.pdf` | A missing file means the CoC did not report that year. HIC PDFs are project-level. |
| HUD PIT/HIC by CoC workbooks | 2007–2024 | https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-PIT-Counts-by-CoC.xlsb ; https://www.huduser.gov/portal/sites/default/files/xls/2007-2024-HIC-Counts-by-CoC.xlsx | Not opened here. Check them for merger footnotes / "CoC Category" notes |

**Retrospective combining (general):** In every case checked (OR-504, PA-512/PA-507, MA-519), HUD's per-year reports keep the CoC code **as it existed that year**. They do not back-cast later mergers or splits. Confirm against the xlsb notes before relying on this.

---

## 4. Known boundary differences

### MA-505 / MA-519 (2020, 2022) — reporting-geography change (merger in 2024)
- MA-519 (Attleboro, Taunton/Bristol County; GBCATCH) merged into MA-505 (New Bedford). Statement of Intent signed **12/21/2023**; memberships approved May 2024; first merged meeting June 2024. The 2026 CoC application says "the 2024 merger of MA-505 and MA-519". The surviving code is **MA-505**, now named "New Bedford, Attleboro, Taunton/Bristol County CoC".
  - https://www.bristolcountycoc.com/bristolcountycoc/wp-content/uploads/2024/07/STATEMENT-OF-INTENT-TO-MERGE-COCS.pdf (VERIFIED)
  - https://www.bristolcountycoc.com/about-us/ (VERIFIED)
  - https://www.bristolcountycoc.com/bristolcountycoc/wp-content/uploads/2026/09/FINAL-2026-COC-APPLICATION.pdf (pp.2, 6, 11; VERIFIED)
- Pre-merger MA-519 towns (per the Statement of Intent): Acushnet, Attleboro, Berkley, Dartmouth, Dighton, Easton, Fairhaven, Freetown, Mansfield, Norton, North Attleboro, Raynham, Rehoboth, Seekonk, Somerset, Swansea, Taunton, Westport. MA-505 before the merger = City of New Bedford only.
- **Implication:** the 2024 MA-505 footprint equals pre-2024 MA-505 + MA-519. Sum them for 2010–2023. MA-519 2022 dashboard: https://files.hudexchange.info/reports/published/CoC_Dash_CoC_MA-519-2022_MA_2022.pdf
- **MA-515 Fall River:** separate CoC throughout; no merger found. Somerset, Swansea and Westport border Fall River but belong to MA-519. If the 2020/2022 polygons put them under MA-515 (or leave them unassigned), that is likely a **cartographic** discrepancy. Diff the 2020/2022/2024 national geodatabases at the town level to confirm. (Not verified.)

### TX-603 (El Paso), HI-501 (Honolulu), CA-613 (Imperial) in 2023; HI-501 & CA-501 offshore — likely GIS/cartographic only
- No merger, split or renaming was found for these CoCs. Each is a single whole county/city-county: El Paso County; City & County of Honolulu; Imperial County; City & County of San Francisco. Reporting geography is unchanged 2010–2024.
- Probable causes (UNVERIFIED, based on how the polygons are built):
  - Differences in the 2023 national geodatabase: coastline/water clipping, the international border along the Rio Grande and Imperial County, the Salton Sea, simplification tolerance.
  - **HI-501:** the City & County of Honolulu legally includes the Northwestern Hawaiian Islands, except Midway. Some vintages include those islets and some do not.
  - **CA-501:** San Francisco County includes the Farallon Islands. Some vintages include them and some do not.
  - None of this changes PIT/HIC coverage. Treat as a cartographic change and exclude these from the "reporting change" flag (for example, use a tolerance on area share or test at the county-FIPS level instead of comparing polygons).

---

## 5. Open items for the coding agent
1. Open the 2007–2024 PIT/HIC xlsb/xlsx and check for merger notes; confirm PA-512 coverage for 2007–2009.
2. Script the per-year OR-505 HIC PDFs (2011–2019) to rebuild Marion/Polk ES+TH+SH beds; check for duplicate projects.
3. Get Marion/Polk unsheltered counts for 2011–2014, 2016 and 2019 from OHCS or MWVHA. Decide how to handle the 2010 OR-504 unsheltered outlier.
4. Get York's 2010 unsheltered sub-count from YCPC, or impute.
5. Diff the HUD national geodatabases (2019–2024) at the town level for Bristol County, MA.
