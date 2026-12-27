"""Machine-readable temporal coverage for core panel sources."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import Protocol

from hhplab.schema.redistribution import (
    PUBLIC_DATA_TERMS,
    UNKNOWN_TERMS,
    RedistributionEvidence,
    SourceRedistribution,
)

# Owner decisions for HHP-Lab research. Independent outputs rely on the
# unknown-use default, not an affirmative grant from either provider.
RESEARCH_OUTPUT_TERMS = SourceRedistribution("restricted", "unknown")
REVIEWED_RESEARCH_PRODUCTS = frozenset({
    "vera_jail_incarceration", "vera_prison_incarceration", "mpi_unauthorized_immigrants",
})
VERA_EVIDENCE = RedistributionEvidence(
    "https://github.com/vera-institute/incarceration-trends/blob/"
    "a8ea66125617b40e5e2f687b01cb0ae2ad88266d/License.pdf",
    "2026-12-26",
    "Incarceration Trends 3.1, sections 1–2 and Exhibit A. Noncommercial nonprofit "
    "research only. Withhold original and reconstructable observations. HHP-Lab "
    "extends that safeguard to 2025–26 jail additions. Check upstream exceptions.",
    "616afa6d045289a72045baa1f6d19cd93b2bd79350e4a1d7712d7a3532f77636",
)
MPI_EVIDENCE = RedistributionEvidence(
    "https://www.migrationpolicy.org/copyright-and-use-policy",
    "2026-12-27",
    "Mid-2023 topline workbook. Permission required for whole datasets and MPI "
    "tables or figures. HHP-Lab also withholds original and reconstructable "
    "observations. Cite MPI for independent research outputs.",
    # Provider policy as rendered text, archived privately with the acquisition details.
    "9c17bb772cdaf6e0d7a422ad7784e39c13c125970ef1f6bc70f28d71586cbd2c",
)

CENSUS_DATA_EVIDENCE = RedistributionEvidence(
    "https://www2.census.gov/foia/ds_policies/ds027.pdf",
    "2026-12-10",
    "Public Census-produced statistical data only; "
    "excludes third-party products and restricted microdata.",
)
BLS_DATA_EVIDENCE = RedistributionEvidence(
    "https://www.bls.gov/opub/copyright-information.htm",
    "2026-12-10",
    "Published BLS statistical data with BLS attribution; excludes images and trademarks.",
)
BLS_CPI_EVIDENCE = RedistributionEvidence(
    "https://www.bls.gov/opub/copyright-information.htm",
    "2026-12-27",
    "BLS states its published material is public domain, except previously copyrighted "
    "photographs and illustrations, and requests citation of BLS. Applies to published "
    "CPI statistical data only; excludes BLS trademarks and non-BLS material. Private "
    "archive stores the rendered official page text imported on 2026-12-27; direct HTTP "
    "retrieval returned 403, so the archived capture is rendered text, not raw HTML.",
    "78025be2ed98b5757e919a9b15976b1ece652c4d5cb90e789dfb623676668773",
)
BLS_LAUS_EVIDENCE = RedistributionEvidence(
    "https://www.bls.gov/lau/lauavail.htm",
    "2026-12-10",
    "BLS Local Area Unemployment Statistics published estimates, including annual metro data.",
)
HUD_COUNT_EVIDENCE = RedistributionEvidence(
    "https://www.hud.gov/sites/documents/webpubstandards.pdf",
    "2026-12-10",
    "HUD-published PIT/HIC statistical workbooks on HUD User AHAR pages; "
    "section 1.D public-domain policy; excludes separately copyrighted material.",
)
HUD_COUNT_PRODUCT_EVIDENCE = RedistributionEvidence(
    "https://www.huduser.gov/portal/datasets/ahar/"
    "2024-ahar-part-1-pit-estimates-of-homelessness-in-the-us.html",
    "2026-12-10",
    "Official 2007-2024 PIT and HIC counts by CoC/state, linked as HUD report data.",
)
HUD_COC_BOUNDARY_EVIDENCE = RedistributionEvidence(
    "https://www.hud.gov/sites/documents/webpubstandards.pdf",
    "2026-12-10",
    "HUD-authored CoC boundary geometry; HUD web material public-domain policy §1.D, "
    "with the ArcGIS/Data.gov disclaimer retained; excludes third-party content.",
)
HUD_COC_BOUNDARY_PRODUCT_EVIDENCE = RedistributionEvidence(
    "https://hud.maps.arcgis.com/sharing/rest/content/items/"
    "c930d736b1764c259371fc7111e02740",
    "2026-12-10",
    "HUD CoC Grantee Areas ArcGIS item, FY 2024 coverage, modified 2025-08-19; "
    "retain its accuracy/warranty disclaimer and exclude third-party content.",
)
CENSUS_TIGER_EVIDENCE = RedistributionEvidence(
    "https://www.census.gov/geographies/mapping-files/time-series/geo/tiger-line-file.html",
    "2026-12-10",
    "Census TIGER/Line geography products; Census Data Dissemination Policy, "
    "with Census attribution; excludes third-party content.",
)
ERS_COUNTY_LAUS_EVIDENCE = RedistributionEvidence(
    "http://www.ers.usda.gov/data-products/county-level-data-sets/"
    "county-level-data-sets-download-data",
    "2026-12-10",
    "ERS county-level unemployment dataset (2000-2023), sourced from BLS LAUS; "
    "cite USDA ERS and BLS.",
)
ERS_LAUS_SOURCE_EVIDENCE = RedistributionEvidence(
    "http://www.ers.usda.gov/data-products/county-level-data-sets/documentation",
    "2026-12-10",
    "ERS documentation identifies BLS LAUS as the county unemployment source; "
    "does not cover other ERS products.",
)
FRED_BLS_LAUS_EVIDENCE = RedistributionEvidence(
    "https://fred.stlouisfed.org/legal/terms/",
    "2026-12-10",
    "Only cited BLS LAUS series accessed via FRED (including LAUCN120810000000006A, "
    "LAUCN121150000000006A, LAUCN120810000000004A, LAUCN121150000000004A, "
    "FLMANA1LFN, and FLSARA5LFN); cite both BLS and FRED; no other FRED series.",
)
FRED_BLS_ORIGIN_EVIDENCE = RedistributionEvidence(
    "https://www.bls.gov/opub/copyright-information.htm",
    "2026-12-10",
    "Originating BLS LAUS public statistical data terms for the exact series listed "
    "in the FRED access evidence; excludes other FRED series.",
)
HHA_PIT_OVERRIDE_EVIDENCE = RedistributionEvidence(
    "https://hhalliance.org/community-data/",
    "2026-12-10",
    "Okaloosa Walton HHA community-data page identifies the local PIT source; "
    "redistribution terms were not identified, so status remains unknown.",
)
HHP_CURATION_LICENSE_EVIDENCE = RedistributionEvidence(
    "https://creativecommons.org/licenses/by/4.0/legalcode",
    "2026-12-10",
    "Maintainer decision of 2026-12-10: HHP-Lab's augmented-MSA count curation and "
    "roster are distributed under CC BY 4.0 with attribution to HHP-Lab; covers only "
    "HHP-Lab's own curation and roster, not the third-party sources they cite.",
)
ZORI_SOURCE_IDS = frozenset({"zori", "zillow/zori"})
ZORI_CREDIT = "ZORI Data Provided by Zillow Group"
ZORI_OUTPUT_TERMS = SourceRedistribution("restricted", "allowed")
ZILLOW_ZORI_RESEARCH_EVIDENCE = RedistributionEvidence(
    "https://www.zillow.com/research/data/",
    "2026-12-27",
    "Zillow Research identifies the downloadable Zillow Observed Rent Index (ZORI). "
    "HHP-Lab owner decision allows independent summaries, regression results, figures "
    "and downloadable summary and estimate tables with mandatory attribution. "
    "Withhold original, transformed and reconstructable observations, including in archives.",
)
ZILLOW_TERMS_EVIDENCE = RedistributionEvidence(
    "https://www.zillow.com/corporate/terms-of-use/",
    "2026-12-27",
    "The HHP-Lab owner reviewed Zillow's terms and revised the December 12 decision. "
    "This records the owner's publication policy and makes no claim of a grant by Zillow. "
    f"Required credit: {ZORI_CREDIT}",
)


@dataclass(frozen=True)
class SourceCoverageSpec:
    """Core source temporal coverage and native geometry metadata."""

    source_id: str
    provider: str
    product: str
    native_geo: str
    first_year: int
    last_year: int | None
    notes: str
    redistribution: SourceRedistribution = UNKNOWN_TERMS
    redistribution_evidence: tuple[RedistributionEvidence, ...] = ()

    def to_dict(self) -> dict[str, object]:
        """Serialize to a JSON-ready dictionary."""
        record = asdict(self)
        record["redistribution_evidence"] = tuple(e.to_dict() for e in self.redistribution_evidence)
        return record


CORE_SOURCE_COVERAGE_SPECS: dict[str, SourceCoverageSpec] = {
    "bls/cpi_u_all_items": SourceCoverageSpec(
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(BLS_CPI_EVIDENCE,),
        source_id="bls/cpi_u_all_items",
        provider="bls",
        product="cpi_u_all_items",
        native_geo="national",
        first_year=1913,
        last_year=None,
        notes=(
            "CPI-U all-items, U.S. city average, not seasonally adjusted; annual averages "
            "are the M13 observations for CUUR0000SA0. Preserve series, adjustment, "
            "geography, period, vintage, and acquisition hash in each artifact."
        ),
    ),
    "bls/cpi_u_local_rent": SourceCoverageSpec(
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(BLS_CPI_EVIDENCE,),
        source_id="bls/cpi_u_local_rent",
        provider="bls",
        product="cpi_u_local_rent",
        native_geo="cpi_area",
        first_year=1984,
        last_year=None,
        notes=(
            "CPI-U Rent of Primary Residence item family (SEHA), unadjusted local area "
            "indices. The earliest local series in the pinned BLS series inventory begins "
            "in 1984; the current bulk data file starts in 1997. Availability is series- "
            "and area-specific; do not infer coverage from this broad product window. "
            "Preserve the exact series, area definition, "
            "adjustment, period, vintage, and acquisition hash per observation."
        ),
    ),
    "pit": SourceCoverageSpec(
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(HUD_COUNT_EVIDENCE, HUD_COUNT_PRODUCT_EVIDENCE),
        source_id="pit",
        provider="hud",
        product="pit",
        native_geo="coc",
        first_year=2007,
        last_year=None,
        notes="Annual January point-in-time count. HUD workbooks are cumulative by vintage.",
    ),
    "hic": SourceCoverageSpec(
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(HUD_COUNT_EVIDENCE, HUD_COUNT_PRODUCT_EVIDENCE),
        source_id="hic",
        provider="hud",
        product="hic",
        native_geo="coc",
        first_year=2007,
        last_year=None,
        notes="Annual January housing inventory count aligned to PIT years.",
    ),
    "acs5": SourceCoverageSpec(
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(CENSUS_DATA_EVIDENCE,),
        source_id="acs5",
        provider="census",
        product="acs5",
        native_geo="tract",
        first_year=2009,
        last_year=None,
        notes=(
            "ACS 5-year estimates; vintage is the end year. Panels conventionally "
            "use ACS vintage Y-1 for PIT year Y."
        ),
    ),
    "acs1": SourceCoverageSpec(
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(CENSUS_DATA_EVIDENCE,),
        source_id="acs1",
        provider="census",
        product="acs1",
        native_geo="metro_county",
        first_year=2005,
        last_year=None,
        notes=(
            "ACS 1-year estimates at native metro and county geographies. Specific "
            "table availability varies by vintage; inspect hhplab list acs-variables."
        ),
    ),
    "pep": SourceCoverageSpec(
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(CENSUS_DATA_EVIDENCE,),
        source_id="pep",
        provider="census",
        product="pep",
        native_geo="county",
        first_year=2010,
        last_year=None,
        notes=(
            "County postcensal estimates. Vintage 2020 covers 2010-2020; current "
            "postcensal vintages cover 2020 onward."
        ),
    ),
    "laus": SourceCoverageSpec(
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(BLS_DATA_EVIDENCE, BLS_LAUS_EVIDENCE),
        source_id="laus",
        provider="bls",
        product="laus",
        native_geo="metro",
        first_year=1990,
        last_year=None,
        notes=(
            "Annual-average labor force and unemployment estimates. Most metro series "
            "start in 1990; verify individual year, metro definition, and series availability."
        ),
    ),
    "zori": SourceCoverageSpec(
        redistribution=ZORI_OUTPUT_TERMS,
        redistribution_evidence=(ZILLOW_ZORI_RESEARCH_EVIDENCE, ZILLOW_TERMS_EVIDENCE),
        source_id="zori",
        provider="zillow",
        product="zori",
        native_geo="county",
        first_year=2015,
        last_year=None,
        notes="ZORI All Homes county monthly series begins in January 2015.",
    ),
    "right_to_shelter": SourceCoverageSpec(
        source_id="right_to_shelter",
        provider="curated",
        product="reviewed baseline plus dated policy exceptions",
        native_geo="jurisdiction",
        first_year=2010,
        last_year=2024,
        notes=(
            "Generated annual coding uses the January 31 reference date. Availability "
            "is limited to the versioned baseline's explicit jurisdiction/year coverage. "
            "The 2010-2024 research baseline provisionally codes no identified qualifying "
            "protection outside listed exceptions, including uncovered populations within "
            "listed jurisdictions, by researcher decision. This is not an exhaustive legal "
            "review. Explicit policy uncertainties remain unknown and fail closed."
        ),
    ),
}

# Study-specific identities are separate from the core ingest product IDs. In
# particular, permissions for a named FRED LAUS supplement do not authorize
# any other FRED series, and unresolved HHP/local inputs remain unknown.
STUDY_SOURCE_COVERAGE_SPECS: dict[str, SourceCoverageSpec] = {
    "census/tiger": SourceCoverageSpec(
        source_id="census/tiger", provider="census", product="tiger",
        native_geo="geography", first_year=2010, last_year=None,
        notes="Census TIGER/Line geography products.",
        redistribution=PUBLIC_DATA_TERMS, redistribution_evidence=(CENSUS_TIGER_EVIDENCE,),
    ),
    "hud/coc_boundaries": SourceCoverageSpec(
        source_id="hud/coc_boundaries", provider="hud", product="coc_boundaries",
        native_geo="coc", first_year=2024, last_year=2025,
        notes="HUD-authored annual CoC boundary geometry; preserve vintage and disclaimer.",
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(
            HUD_COC_BOUNDARY_EVIDENCE, HUD_COC_BOUNDARY_PRODUCT_EVIDENCE,
        ),
    ),
    "census/tiger_county": SourceCoverageSpec(
        source_id="census/tiger_county", provider="census", product="tiger_county",
        native_geo="county", first_year=2010, last_year=None,
        notes="Census TIGER/Line county geography products.",
        redistribution=PUBLIC_DATA_TERMS, redistribution_evidence=(CENSUS_TIGER_EVIDENCE,),
    ),
    "census/blocks_2020": SourceCoverageSpec(
        source_id="census/blocks_2020", provider="census", product="blocks_2020",
        native_geo="block", first_year=2020, last_year=2020,
        notes="2020 Census block geography and population used for boundary assignment.",
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(CENSUS_DATA_EVIDENCE, CENSUS_TIGER_EVIDENCE),
    ),
    "census/msa_2023": SourceCoverageSpec(
        source_id="census/msa_2023", provider="census", product="msa_2023",
        native_geo="msa", first_year=2023, last_year=2023,
        notes="2023 Census metropolitan statistical area definitions and membership.",
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(CENSUS_DATA_EVIDENCE, CENSUS_TIGER_EVIDENCE),
    ),
    "census/pep_subcounty": SourceCoverageSpec(
        source_id="census/pep_subcounty", provider="census", product="pep_subcounty",
        native_geo="county_subdivision", first_year=2010, last_year=None,
        notes="Census county-subdivision population estimates.",
        redistribution=PUBLIC_DATA_TERMS, redistribution_evidence=(CENSUS_DATA_EVIDENCE,),
    ),
    "usda/ers_county_laus": SourceCoverageSpec(
        source_id="usda/ers_county_laus", provider="usda", product="ers_county_laus",
        native_geo="county", first_year=2000, last_year=2023,
        notes="ERS county unemployment republication of BLS LAUS; cite both agencies.",
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(ERS_COUNTY_LAUS_EVIDENCE, ERS_LAUS_SOURCE_EVIDENCE,
                                  BLS_DATA_EVIDENCE),
    ),
    "fred/bls_laus_supplement": SourceCoverageSpec(
        source_id="fred/bls_laus_supplement", provider="fred", product="bls_laus_supplement",
        native_geo="county", first_year=2023, last_year=2025,
        notes="Only the named BLS LAUS series accessed via FRED; cite BLS and FRED.",
        redistribution=PUBLIC_DATA_TERMS,
        redistribution_evidence=(FRED_BLS_LAUS_EVIDENCE, FRED_BLS_ORIGIN_EVIDENCE,
                                 BLS_LAUS_EVIDENCE),
    ),
    "hhplab/augmented_msa_count_curation": SourceCoverageSpec(
        source_id="hhplab/augmented_msa_count_curation", provider="hhplab",
        product="augmented_msa_count_curation", native_geo="coc", first_year=2007,
        last_year=None, notes="HHP-Lab count comparability curation; CC BY 4.0.",
        redistribution=PUBLIC_DATA_TERMS, redistribution_evidence=(HHP_CURATION_LICENSE_EVIDENCE,),
    ),
    "hhplab/augmented_msa_roster": SourceCoverageSpec(
        source_id="hhplab/augmented_msa_roster", provider="hhplab",
        product="augmented_msa_roster", native_geo="augmented_msa", first_year=2010,
        last_year=2025, notes="HHP-Lab augmented-MSA roster; CC BY 4.0.",
        redistribution=PUBLIC_DATA_TERMS, redistribution_evidence=(HHP_CURATION_LICENSE_EVIDENCE,),
    ),
    "local/hha_pit_override": SourceCoverageSpec(
        source_id="local/hha_pit_override", provider="local", product="hha_pit_override",
        native_geo="coc", first_year=2025, last_year=2025,
        notes="HHA Okaloosa Walton local PIT count; redistribution terms unconfirmed. "
        "Not used by the shelter study since 2026-12-10 (HUD's count is used instead).",
        redistribution=UNKNOWN_TERMS, redistribution_evidence=(HHA_PIT_OVERRIDE_EVIDENCE,),
    ),
}


def list_core_source_coverage() -> list[SourceCoverageSpec]:
    """Return core source coverage specs in stable source_id order."""
    return [
        CORE_SOURCE_COVERAGE_SPECS[source_id] for source_id in sorted(CORE_SOURCE_COVERAGE_SPECS)
    ]


class CreditProduct(Protocol):
    """Public catalog fields without importing a domain catalog into contracts."""

    @property
    def provider(self) -> str: ...

    @property
    def product(self) -> str: ...

    @property
    def source_page(self) -> str: ...


_CORE_ALIASES = {f"{s.provider}/{s.product}": k for k, s in CORE_SOURCE_COVERAGE_SPECS.items()}
# These aliases already appear in recipes and historical artifact metadata.
_CORE_ALIASES.update({
    "bls/cpi_u": "bls/cpi_u_all_items",
    "bls_cpi_u": "bls/cpi_u_all_items",
})


def canonical_source_id(source_id: str) -> str:
    """Return the stable source ID for an exact, supported product alias."""
    return _CORE_ALIASES.get(source_id, source_id)


def source_id_aliases(source_id: str) -> frozenset[str]:
    """Return a product's stable ID and exact supported aliases."""
    canonical = canonical_source_id(source_id)
    return frozenset({
        source_id,
        canonical,
        *(alias for alias, target in _CORE_ALIASES.items() if target == canonical),
    })


_PRODUCERS = {
    "bls": "U.S. Bureau of Labor Statistics",
    "census": "U.S. Census Bureau",
    "hud": "U.S. Department of Housing and Urban Development",
    "hhplab": "HHP-Lab",
    "curated": "HHP-Lab",
    "local": "Okaloosa Walton HHA",
    "zillow": "Zillow",
    "california_department_of_education": "California Department of Education",
    "eviction_lab": "Eviction Lab",
    "kff": "KFF",
    "prism": "PRISM Climate Group",
    "cdc": "Centers for Disease Control and Prevention",
    "vera": "Vera Institute of Justice",
    "migration_policy_institute": "Migration Policy Institute",
    "irs": "Internal Revenue Service",
    "saiz": "Albert Saiz",
}
_ACS = "https://www.census.gov/programs-surveys/acs.html"
_PEP = "https://www.census.gov/programs-surveys/popest.html"
_LAUS = "Local Area Unemployment Statistics"
# A product page and terms are separate references. A product-only link
# (e.g. local PIT) must never become a license by position in an evidence list.
_DATASETS = {
    "bls/cpi_u_all_items": (
        "Consumer Price Index for All Urban Consumers, U.S. city average, all items",
        "https://www.bls.gov/cpi/",
    ),
    "bls/cpi_u_local_rent": (
        "Consumer Price Index for All Urban Consumers, Rent of Primary Residence",
        "https://www.bls.gov/cpi/",
    ),
    "pit": ("Point-in-Time Counts", HUD_COUNT_PRODUCT_EVIDENCE.url),
    "hic": ("Housing Inventory Counts", HUD_COUNT_PRODUCT_EVIDENCE.url),
    "acs1": ("American Community Survey, 1-year estimates", _ACS),
    "acs5": ("American Community Survey, 5-year estimates", _ACS),
    "pep": ("Population Estimates Program, county estimates", _PEP),
    "laus": (_LAUS, BLS_LAUS_EVIDENCE.url),
    "zori": ("Zillow Observed Rent Index", ZILLOW_ZORI_RESEARCH_EVIDENCE.url),
    "right_to_shelter": ("Right-to-shelter jurisdiction coding", ""),
    "hud/coc_boundaries": ("Continuum of Care boundaries", HUD_COC_BOUNDARY_PRODUCT_EVIDENCE.url),
    "census/tiger": ("TIGER/Line geography", CENSUS_TIGER_EVIDENCE.url),
    "census/tiger_county": ("TIGER/Line counties", CENSUS_TIGER_EVIDENCE.url),
    "census/blocks_2020": ("2020 Census blocks", CENSUS_TIGER_EVIDENCE.url),
    "census/msa_2023": ("2023 metropolitan area delineations",
                        "https://www.census.gov/programs-surveys/metro-micro.html"),
    "census/pep_subcounty": ("Subcounty population estimates", _PEP),
    "usda/ers_county_laus": (_LAUS, ERS_COUNTY_LAUS_EVIDENCE.url),
    "fred/bls_laus_supplement": (_LAUS, BLS_LAUS_EVIDENCE.url),
    "local/hha_pit_override": ("Local PIT count", HHA_PIT_OVERRIDE_EVIDENCE.url),
    "hhplab/augmented_msa_count_curation": ("Augmented MSA count curation", ""),
    "hhplab/augmented_msa_roster": ("Augmented MSA roster", ""),
}
_DISTRIBUTORS = {
    "usda/ers_county_laus": "USDA Economic Research Service",
    "fred/bls_laus_supplement": "FRED, Federal Reserve Bank of St. Louis",
}
_POLICIES = {
    "census": ("Census Data Dissemination Policy", CENSUS_DATA_EVIDENCE.url, "requested"),
    "hud": ("HUD Web Publication Standards", HUD_COUNT_EVIDENCE.url, "courtesy"),
    "bls": ("BLS copyright information", BLS_DATA_EVIDENCE.url, "requested"),
    "fred": ("FRED Terms of Use", FRED_BLS_LAUS_EVIDENCE.url, "requested"),
    "hhplab": ("CC BY 4.0", HHP_CURATION_LICENSE_EVIDENCE.url, "required"),
    "zillow": ("Zillow Terms of Use", ZILLOW_TERMS_EVIDENCE.url, "required"),
}


def source_policy_basis(source_id: str) -> str:
    """Distinguish the owner's decisions from third-party declarations."""
    key = canonical_source_id(source_id)
    if key in REVIEWED_RESEARCH_PRODUCTS:
        return "owner_restriction"
    if key == "zori":
        return "owner_decision"
    if key in {"hhplab/augmented_msa_count_curation", "hhplab/augmented_msa_roster"}:
        return "owner_license"
    spec = CORE_SOURCE_COVERAGE_SPECS.get(key) or STUDY_SOURCE_COVERAGE_SPECS.get(key)
    return "reviewed_evidence" if spec and spec.redistribution != UNKNOWN_TERMS else "unknown"


def source_credit(
    source_id: str, *, catalog: Mapping[str, CreditProduct] | None = None,
) -> dict[str, str]:
    """Public credits only. Release and access dates belong to individual inputs."""
    key = canonical_source_id(source_id)
    if key == "vera":
        return {
            "producer": "Vera Institute of Justice",
            "title": "Incarceration Trends (county data)",
            "source_url": "https://github.com/vera-institute/incarceration-trends",
            "license_name": "Incarceration Trends Data Access License",
            "license_url": VERA_EVIDENCE.url,
            "credit_type": "courtesy",
            "credit": "Vera Institute of Justice. Incarceration Trends, county data.",
        }
    spec = CORE_SOURCE_COVERAGE_SPECS.get(key) or STUDY_SOURCE_COVERAGE_SPECS.get(key)
    if spec:
        title, url = _DATASETS[key]
        provider = "bls" if key in _DISTRIBUTORS else spec.provider
    else:
        entry = next((s for name, s in (catalog or {}).items()
                      if key in (name, f"{s.provider}/{s.product}")), None)
        if not entry:
            return {}
        if entry.provider == "vera" and entry.product in {
            "incarceration_trends_jail", "incarceration_trends_prison",
        }:
            kind = "jail" if entry.product.endswith("_jail") else "prison"
            return {
                "producer": "Vera Institute of Justice",
                "title": f"Incarceration Trends ({kind})",
                "version": "3.1",
                "source_url": entry.source_page,
                "license_name": "Incarceration Trends Data Access License",
                "license_url": VERA_EVIDENCE.url,
                "credit_type": "courtesy",
                "credit": f"Vera Institute of Justice. Incarceration Trends, v3.1 ({kind}).",
            }
        if (entry.provider, entry.product) == (
            "migration_policy_institute", "unauthorized_immigrant_topline_estimates",
        ):
            return {
                "producer": "Migration Policy Institute",
                "title": "National and County Estimates of the Unauthorized Immigrant Population",
                "vintage": "Mid-2023",
                "source_url": entry.source_page,
                "license_name": "MPI Copyright and Use Policy",
                "license_url": MPI_EVIDENCE.url,
                "credit_type": "required",
                "placement": "source_list",
                "credit": (
                    "Originally published by the Migration Policy Institute. Julia Gelatt, "
                    "Ariel G. Ruiz Soto, and James D. Bachmeier, Changing Origins, Rising "
                    "Numbers: Unauthorized Immigrants in the United States (Washington, DC, "
                    "October 2025), companion workbook, mid-2023 estimates."
                ),
            }
        provider, title, url = entry.provider, entry.product.replace("_", " "), entry.source_page
    producer = _PRODUCERS.get(provider, provider)
    distributor = _DISTRIBUTORS.get(key)
    credit = f"{producer}. {title}."
    if distributor:
        credit += f" Distributed by {distributor}."
    result = {"producer": producer, "title": title, "credit": credit, "credit_type": "courtesy"}
    if key == "zori":
        result.update(credit=ZORI_CREDIT, placement="source_list")
    if url:
        result["source_url"] = url
    if distributor:
        result["distributor"] = distributor
    policy = _POLICIES.get("fred" if key == "fred/bls_laus_supplement" else provider)
    if policy and (spec or (provider, title) in {
        ("bls", "quarterly census of employment and wages"),
        ("census", "building permits survey"),
    }):
        result["license_name"], result["license_url"], result["credit_type"] = policy
    return result
