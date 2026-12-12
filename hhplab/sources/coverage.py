"""Machine-readable temporal coverage for core panel sources."""

from __future__ import annotations

from dataclasses import asdict, dataclass

from hhplab.schema.redistribution import (
    PUBLIC_DATA_TERMS,
    UNKNOWN_TERMS,
    RedistributionEvidence,
    SourceRedistribution,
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
ZILLOW_ZORI_RESEARCH_EVIDENCE = RedistributionEvidence(
    "https://www.zillow.com/research/data/",
    "2026-12-12",
    "Zillow Research identifies the downloadable Zillow Observed Rent Index (ZORI). "
    "HHP-Lab owner decision: ZORI values and derived area aggregates are restricted "
    "for redistribution unless written permission or applicable terms expressly allow it.",
)
ZILLOW_TERMS_EVIDENCE = RedistributionEvidence(
    "https://www.zillow.com/corporate/terms-of-use/",
    "2026-12-12",
    "Zillow Terms of Use §4(C), consulted for the HHP-Lab owner's dated decision to "
    "restrict ZORI values and derived area aggregates absent written permission or "
    "applicable terms allowing redistribution.",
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
        return asdict(self)


CORE_SOURCE_COVERAGE_SPECS: dict[str, SourceCoverageSpec] = {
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
        redistribution=SourceRedistribution("restricted", "restricted"),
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
