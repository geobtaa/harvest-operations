"""Work out what the three lists show. Each one groups its records by institution."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd

from dashboard.geoportal_counts import item_count_for_code
from dashboard.record_details import harvest_record_links, link
from dashboard.records import (
    build_display_name,
    clean_value,
    filter_harvest_records_by_subject,
    harvest_record_url,
    institution_label_for_code,
    institution_label_for_standalone_website,
    record_code_sort_value,
    slugify,
    standalone_catalog_url,
    standalone_website_source_url,
)

if TYPE_CHECKING:
    from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob


# Names in schemas/code-schema-map.csv that are not BTAA universities, plus Other.
# The lists show these after the universities.
OTHER_SOURCES = {
    "BTAA-GIN curated datasets",
    "Federal government sources",
    "Licensed database",
    "OpenGeoMetadata",
    "Other",
}


def build_institutions(job: HarvestTaskDashboardJob, harvest_df: pd.DataFrame) -> dict[str, Any]:
    return {
        "intro": "Every Harvest record, grouped by the institution in its code. "
        "Codes that do not match an institution are under Other." + count_source(job),
        "columns": ["Record", "Geoportal items", "Last harvested", "Periodicity"],
        "groups": group_by_institution(describe_harvest_records(job, harvest_df, True)),
        "new_issues": [],
    }


def build_map_collections(
    job: HarvestTaskDashboardJob, harvest_df: pd.DataFrame
) -> dict[str, Any]:
    maps = filter_harvest_records_by_subject(harvest_df, "Maps")
    return {
        "intro": "Harvest records with Maps as a Subject, grouped by the institution in their "
        "code. Codes that do not match an institution are under Other." + count_source(job),
        "columns": ["Record", "Geoportal items", "Last harvested"],
        "groups": group_by_institution(describe_harvest_records(job, maps, False)),
        "new_issues": [],
    }


def build_standalone_websites(
    job: HarvestTaskDashboardJob, websites_df: pd.DataFrame
) -> dict[str, Any]:
    return {
        "intro": "Websites that are listed in the Geoportal but not harvested, grouped by the "
        "institution in their ID. IDs that do not match an institution are under Other.",
        "columns": ["Website", "GitHub issue"],
        "groups": group_by_institution([describe_website(job, row) for row in websites_df.to_dict("records")]
        ),
        "new_issues": [
            {
                "label": "Create issue on GitHub for new website",
                "url": job.issues.new_website_url(repository),
            }
            for repository in job.issues.repositories
        ],
    }


def describe_harvest_records(
    job: HarvestTaskDashboardJob, harvest_df: pd.DataFrame, show_periodicity: bool
) -> list[dict[str, Any]]:
    counts = job.geoportal_counts if len(harvest_df) else None
    records = []
    for row in harvest_df.to_dict("records"):
        record_id, code = clean_value(row.get("ID")), clean_value(row.get("Code"))
        cells = [
            count_items(job, code, counts),
            clean_value(row.get("Last Harvested")) or "Not yet harvested",
        ]
        if show_periodicity:
            cells.append(clean_value(row.get("Accrual Periodicity")) or "Not provided")
        records.append(
            {
                "name": build_display_name(row),
                "institution": institution_label_for_code(job.institution_map, code),
                "code": code,
                "id": record_id,
                "links": harvest_record_links(row),
                "cells": cells,
                "issues": None,
            }
        )
    return records


def describe_website(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    website_id = clean_value(row.get("ID"))
    address = standalone_website_source_url(row)
    return {
        "name": build_display_name(row),
        "institution": institution_label_for_standalone_website(job.institution_map, row),
        "code": clean_value(row.get("Code")),
        "id": website_id,
        "links": [
            link("Website record", website_id, harvest_record_url(website_id), True),
            link("Catalog page", website_id, standalone_catalog_url(website_id)),
            link("Website", address, address),
        ],
        "cells": [],
        "issues": job.issues.website_links(row),
    }


def count_source(job: HarvestTaskDashboardJob) -> str:
    if not job.geoportal_api_facet_url:
        return ""
    return " Item counts come from the Geoportal's development metadata API."


def count_items(job: HarvestTaskDashboardJob, code: str, counts: dict[str, int] | None) -> str:
    if not code:
        return "Not available"
    if counts is None:
        return "Unavailable" if job.geoportal_api_facet_url else "Not configured"
    return f"{item_count_for_code(code, counts):,}"


def group_by_institution(
    records: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    def by_code(record):
        return record_code_sort_value(record["code"]), record["name"], record["id"]

    def by_institution(label):
        """Universities, then other sources, then Other. "The Ohio State" goes under O."""
        return label in OTHER_SOURCES, label == "Other", label.casefold().removeprefix("the ")

    return [
        {
            "label": label,
            "id": slugify(label),
            "university": label not in OTHER_SOURCES,
            "records": sorted((r for r in records if r["institution"] == label), key=by_code),
        }
        for label in sorted({record["institution"] for record in records}, key=by_institution)
    ]
