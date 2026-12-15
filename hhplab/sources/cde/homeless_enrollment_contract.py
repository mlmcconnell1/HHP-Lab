"""Source contract for California CDE homeless enrollment by dwelling type."""

from __future__ import annotations

from typing import Final

CA_CDE_HSE_SOURCE_ID: Final = "ca_cde_homeless_enrollment"
CA_CDE_HSE_PROVIDER: Final = "california_department_of_education"
CA_CDE_HSE_PRODUCT: Final = "homeless_student_enrollment_by_dwelling_type"
CA_CDE_HSE_FIRST_YEAR: Final = 2020
CA_CDE_HSE_SOURCE_PAGE: Final = "https://www.cde.ca.gov/ds/ad/fileshse.asp"
CA_CDE_HSE_DOWNLOAD_URL_TEMPLATE: Final = (
    "https://www3.cde.ca.gov/demo-downloads/homeless/hse{school_year}.txt"
)
CA_CDE_HSE_REQUIRED_COLUMNS: Final = (
    "county_fips",
    "year",
    "reporting_category",
)
CA_CDE_HSE_MEASURE_COLUMNS: Final = (
    "cumulative_enrollment",
    "homeless_student_enrollment",
    "temporarily_doubled_up",
    "temporary_shelters",
    "hotels_motels",
    "temporarily_unsheltered",
    "missing_unknown",
)
CA_CDE_HSE_DWELLING_COLUMNS: Final = CA_CDE_HSE_MEASURE_COLUMNS[2:]
CA_CDE_HSE_RAW_COUNT_COLUMNS: Final = {
    "cumulative_enrollment": "Cumulative Enrollment",
    "homeless_student_enrollment": "Homeless Student Enrollment",
    "temporarily_doubled_up": "Temporarily Doubled Up",
    "temporary_shelters": "Temporary Shelters",
    "hotels_motels": "Hotels/Motels",
    "temporarily_unsheltered": "Temporarily Unsheltered",
    "missing_unknown": "Missing/Unknown",
}
