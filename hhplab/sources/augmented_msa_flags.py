"""Tier and validate flags attached to augmented MSA comparisons."""

from __future__ import annotations

# Informational flags record a verified check, source correction, or bookkeeping fact.
INFO_FLAGS = frozenset(
    {
        "boundary_archive_defect_confirmed",
        "boundary_population_measured",
        "boundary_residual_negligible",
        "county_based_membership_scope_verified",
        "hic_2018_curated_endpoint_project_rows_bracketed",
        "hic_published_summary_corrected",
        "hic_project_rows_reviewed",
        "local_hic_count_override",
        "local_pit_count_override",
        "local_pit_unsheltered_confirmed",
        "minor_map_difference",
        "post_2014_merged_footprint_verified",
        "pre_current_boundary_regime_reconciled",
        "resolved_missing_reporting_scope_evidence",
        "reviewed_material_geometry_change",
        "va_domiciliary_scope_harmonized",
        "hic_predecessor_sum",
        "ny603_predecessor_reconciliation",
        "pit_by_name_list_in_both_years",
        "pit_local_report_reconciled",
        "hic_2013_rrh_subtracted",
        "hic_rrh_classification_2013",
        "hic_rrh_separate_component",
        "hic_safe_haven_to_th_included_categories_KY-501",
        "pit_access_hub_callbacks_2022",
        "ok504_early_pit_school_records",
        "repeated_unsheltered_count",
        "repeated_year_round_beds",
        "repeated_value_verified",
        "hic_source_set_change",
        "pit_source_set_change",
        "hic_predecessor_auto_sum",
        "merger_predecessor_hic_sum",
    }
)

# Caution flags mark accepted comparisons with a specific remaining sensitivity.
CAUTION_FLAGS = frozenset(
    {
        "bed_count_sensitivity",
        "matched_category_sensitivity",
        "hic_column_move_below_threshold",
        "hic_new_reporting_project_below_threshold",
        "documented_reporting_footprint_exception",
        "pandemic_noncongregate_shelter_through_march_2022",
        "pandemic_noncongregate_shelter_wind_down",
        "pandemic_2021_unsheltered_reporting_exception_outside_pair",
        "pandemic_2022_endpoint",
        "local_pit_trend_caution",
        "historical_pit_method_caution",
        "pit_count_sensitivity",
        "pit_count_night_weather",
        "pit_count_date_outside_january",
        "repeated_value_unresolved",
        "pit_extreme_cold",
        "sheltered_exceeds_year_round_beds",
        "sheltered_non_year_round_capacity",
        "pit_heavy_rain",
        "pit_severe_weather_classification_inferred",
        "pit_two_date_count_method_caution",
        "interview_participation_sensitivity",
        "early_field_coverage_unverified",
        "early_pit_field_coverage_unverified",
        "early_pit_police_estimate",
        "pit_field_effort_unverified",
        "pit_reference_month_changed",
        "local_pit_vintage_difference",
        "masked_2021",
        "pit_displacement_event",
        "pit_youth_outreach_expanded",
        "pit_street_outreach_coverage_changed",
        "pit_reported_zero",
        "pit_local_hud_count_difference",
        "local_count_minor_discrepancy",
        "local_count_discrepancy",
        "state_hud_count_discrepancy",
        "ok502_local_hud_pit_discrepancy",
        "2024_weather_may_have_affected_unsheltered_count",
        "survey_implementation_changed",
        "supplemental_survey_changed",
        "pit-cold-night-shelter-fl-513-2025#r1",
        "hic_change_partially_reconciled",
        "hic_change_MI-506",
        "hic_change_MI-519",
        "hic_change_over_15pct_or_300_beds",
        "hic_change_over_300_beds",
        "hic_large_change_AL-500",
        "hic_large_change_AZ-501",
        "hic_large_change_FL-519",
        "hic_large_change_MO-604",
        "hic_large_change_OK-502",
        "hic_large_change_nyc",
        "hic_large_year_round_change_UT-500",
        "hic_seasonal_overflow_change_OH-503",
        "hic_seasonal_overflow_change_UT-500",
        "hic_seasonal_overflow_change_VA-500",
        "hic_new_overflow_FL-507",
        "hic_project_composition_AL-500",
        "hic_project_composition_MO-604",
        "hic_project_composition_change_FL-519",
        "hic_project_location_unresolved",
        "hic_occupancy_capacity_uncertain",
        "hic_household_type_mismatch",
        "hic_drm_overflow_reclassification",
        "hic_family_cold_weather_reclassification",
        "overflow_bed_classification_change",
        "massachusetts_ea_shelter",
        "ea_family_shelter",
        "ea_non_year_round_inventory",
        "large_hic_capacity_change",
        "large_hic_change",
        "large_hic_change_pa500",
        "large_hic_change_pa505",
        "shelter_capacity_expansion",
        "seasonal_shelter_capacity_change",
        "shelter_provider_coverage_change",
        "temporary_shelters_reported_year_round",
        "count_night_timing_difference",
        "count_night_weather_capacity",
        "count_night_facility_occupancy_unverified",
        "check_count_night_dates",
        "fl_510_baker_later_state_label",
        "local_pit_shelter_scope_difference",
        "sheltered_pit_exceeds_year_round_beds",
        "count_method_change",
        "pre_current_boundary_regime",
        "nj_annual_count_completeness",
        "newcomer_unsheltered_status_unreported",
        "mn503_post_merger_scope",
        "bed_inventory_mix_change",
        "new_arrival_shelter_system_change",
        "post_2023_pit_method",
        "fl510_baker_reporting_unverified",
        "nj515_sheltered_only_discontinuity",
        "targeted_youth_count_change",
        "safe_haven_closures",
        "transitional_housing_policy_shift",
        "whole_coc_extends_past_anchor",
        "md601_2013_geometry_dropout_assumption",
    }
)

# Material flags identify missing counts, unresolved scope, or a substantive break.
MATERIAL_FLAGS = frozenset(
    {
        "2017_coverage_unresolved",
        "biennial_sheltered_only",
        "boundary_residual_material",
        "boundary_residual_over_1pct",
        "ca524_reporting_scope_review_needed",
        "ca524_scope_unresolved",
        "confirmed_count_coverage_change",
        "conflicting_2013_local_pit",
        "ct503_historical_scope_unresolved",
        "ct503_reporting_footprint_unresolved",
        "documented_msa_coverage_74_1_percent",
        "family_emergency_shelter_scope_unresolved",
        "fl512_unsheltered_likely_carried_forward",
        "hic_2018_rrh_reporting_anomaly",
        "hic_2018_vshape_source_unavailable",
        "hic_column_move_over_threshold",
        "hic_column_move_over_threshold_OK-502",
        "hic_endpoint_unavailable",
        "hic_shelter_classification_change",
        "historical_boundary_change_unreconciled",
        "historical_boundary_scope_unreconciled",
        "historical_scope_sum_predecessors",
        "historical_successor_and_predecessor_scope",
        "historical_successor_scope",
        "king_count_not_annual",
        "legacy_study_exclusion",
        "likely_count_coverage_change",
        "local_method_evidence_incomplete",
        "local_method_evidence_pending",
        "sheltered_change_review_required",
        "sheltered_count_repeated",
        "material_geometry_change",
        "merger_predecessor_count_missing",
        "montgomery_county_added",
        "new_arrival_shelter_coverage",
        "nj515_new_survey_process_2014",
        "no_selected_memberships",
        "nyc_hope_shadow_count_adjustment",
        "ok504_early_pit_scope_unverified",
        "pit_deduplication_issue",
        "pit_method_break",
        "pit_scope_change",
        "pit_unsheltered_method_change",
        "pit_method_change_MO-501",
        "pit_severe_weather_shelter_reclassification",
        "king_2012_unsheltered_coverage_change",
        "king_2017_unsheltered_method_change",
        "unsheltered_method_change",
        "possible_provider_reporting_gap",
        "post_pandemic_pit_method",
        "pre_2021_coc_coverage_gap",
        "pre_standard_pit_scope",
        "reporting_area_merger",
        "reporting_scope_review_needed",
        "sheltered_unsheltered_reclassification",
        "snohomish_2019_unsheltered_method_change",
        "transitional_housing_reclassification",
        "missing_annual_scope_evidence",
        "biennial_evidence_review_incomplete",
        "count_method_review_required",
        "unresolved_source_scope",
        "middle_year_scope_change",
        "middle_year_boundary_review_required",
    }
)

FLAG_LEVELS: dict[str, str] = {
    **{flag: "info" for flag in INFO_FLAGS},
    **{flag: "caution" for flag in CAUTION_FLAGS},
    **{flag: "material" for flag in MATERIAL_FLAGS},
}

FLAG_DESCRIPTIONS = {
    "hic_new_reporting_project_below_threshold": (
        "A newly listed HIC shelter project is below the study's 10% area-bed threshold "
        "and is not a verified year-round category move."
    ),
    "documented_reporting_footprint_exception": (
        "Dated sources establish a stable reporting footprint that differs from the mapped "
        "B2024 service-area coverage; controls are aligned to the documented footprint."
    ),
}

# These encoded flags vary by CoC and year; their shared prefix determines severity.
FLAG_PREFIX_LEVELS = {
    "unsheltered_count_carried_forward": "material",
    "unsheltered_count_not_observed": "material",
    "no_pit_count": "material",
    "hud_historical_member_scope_unavailable": "material",
    "unsheltered_count_not_reported": "material",
    "biennial_sheltered_only": "material",
}

FLAG_LEVEL_ORDER = {"none": 0, "info": 1, "caution": 2, "material": 3}


def flag_level(flag: str) -> str:
    """Return a flag's level or explain how to register a new flag."""
    normalized = flag.strip()
    if not normalized:
        return "none"
    if normalized in FLAG_LEVELS:
        return FLAG_LEVELS[normalized]
    prefix = normalized.split(":", 1)[0]
    if prefix in FLAG_PREFIX_LEVELS:
        return FLAG_PREFIX_LEVELS[prefix]
    raise ValueError(
        f"Unknown augmented MSA flag {normalized!r}; add it to FLAG_LEVELS or "
        "FLAG_PREFIX_LEVELS in hhplab/sources/augmented_msa_flags.py."
    )


def max_flag_level(flags: object) -> str:
    """Return the strongest level across pipe-separated flags."""
    import pandas as pd

    if flags is None or pd.isna(flags):
        return "none"
    levels = [flag_level(value) for value in str(flags).split("|") if value.strip()]
    return max(levels, key=FLAG_LEVEL_ORDER.__getitem__, default="none")
