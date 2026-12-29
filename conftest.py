"""Label every test file with a category, so one group can be run at a time.

For example, `uv run pytest -m pasda` runs only the PASDA tests. docs/tests.md
explains the categories. A file that is not listed here still runs on GitHub.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parent

CATEGORIES = {
    "harvests": "regular harvests and upload files",
    "pasda": "PASDA records and its S3 files",
    "metadata": "shared metadata cleanup",
    "dashboard": "task dashboard reports and GitHub issue syncing",
    "occasional": "harvesters that run once in a while",
    "pages": "web pages and the addresses their buttons call",
    "curation": "everything in curation/tests (GitHub runs these only when needed)",
    "one_off": "one-off scripts (not run on GitHub)",
}

# File names in tests/, without "test_" and ".py".
FILES = {
    "harvests": """
        arcgis_harvester arcgis_parent_context base_harvester build_uploads
        ckan_harvester dataframe_priority harvester_template hdx_harvester run_harvest
        run_arcgis_review socrata_harvester standalone_websites_harvester
    """,
    "pasda": "pasda_harvester pasda_s3_dashboard reprocess_pasda s3_xml",
    "metadata": """
        creator_fields derive_themes dspace_bitstreams geometry_repair issued_year
        language_codes local_ids marc_coordinates metadata_reconciliation
        scale_statements spatial_cleaner spatial_coverage_match spatial_match
        subject_fields validation
    """,
    "dashboard": """
        build_dashboard_pages_site harvest_task_dashboard sync_issue_project_iteration
    """,
    "occasional": """
        chicago_luna_harvester hyrax_harvester oai_list_sets oai_pmh_pipeline oai_qdc
        ogm_aardvark_harvester ogm_wisc_harvester pasda_portal_harvester pgc_harvester umd_oai_rdf
        umedia_harvester umich_oai
    """,
    "pages": """
        arcgis_curation_browser ckan_curation_browser oai_pmh_browser
        home_page socrata_curation_browser static_admin_pages page_addresses
    """,
    "one_off": """
        arcgis_landing_page_thumbnails arcgis_to_openindexmap
        build_distribution_upload_from_compare compare_gdrs_archives
        enrich_arcgis_service_projections inventory_gdrs oregon_estuary_boxes
        pgc_cog_pilot pgc_display_derivatives pgc_thumbnail_bounds
        query_psu_distribution_metadata set_reference_type_from_distribution_url
    """,
}
CATEGORY_BY_PATH = {
    ROOT / "tests" / f"test_{name}.py": category
    for category, names in FILES.items()
    for name in names.split()
}


def pytest_configure(config):
    for category, description in CATEGORIES.items():
        config.addinivalue_line("markers", f"{category}: {description}")


def pytest_collection_modifyitems(items):
    for item in items:
        if item.path.is_relative_to(ROOT / "curation"):
            item.add_marker("curation")
        elif item.path in CATEGORY_BY_PATH:
            item.add_marker(CATEGORY_BY_PATH[item.path])
