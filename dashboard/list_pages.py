"""Work out what the three lists show. Each one groups its records by institution."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd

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
        "groups": group_by_institution(job, describe_harvest_records(job, harvest_df, True)),
        "new_issues": [],
    }


def build_map_collections(
    job: HarvestTaskDashboardJob, harvest_df: pd.DataFrame
) -> dict[str, Any]:
    maps = job._filter_harvest_records_by_subject(harvest_df, "Maps")
    return {
        "intro": "Harvest records with Maps as a Subject, grouped by the institution in their "
        "code. Codes that do not match an institution are under Other." + count_source(job),
        "columns": ["Record", "Geoportal items", "Last harvested"],
        "groups": group_by_institution(job, describe_harvest_records(job, maps, False)),
        "new_issues": [],
    }


def build_standalone_websites(
    job: HarvestTaskDashboardJob, websites_df: pd.DataFrame
) -> dict[str, Any]:
    return {
        "intro": "Websites that are listed in the Geoportal but not harvested, grouped by the "
        "institution in their ID. IDs that do not match an institution are under Other.",
        "columns": ["Website", "GitHub issue"],
        "groups": group_by_institution(
            job, [describe_website(job, row) for row in websites_df.to_dict("records")]
        ),
        "new_issues": [
            {
                "label": "Create issue on GitHub for new website",
                "url": job._build_new_standalone_website_issue_url(repository),
            }
            for repository in job.issue_repositories
        ],
    }


def describe_harvest_records(
    job: HarvestTaskDashboardJob, harvest_df: pd.DataFrame, show_periodicity: bool
) -> list[dict[str, Any]]:
    counts = job._geoportal_code_counts() if len(harvest_df) else None
    records = []
    for row in harvest_df.to_dict("records"):
        record_id, code = job._clean_value(row.get("ID")), job._clean_value(row.get("Code"))
        identifiers = [
            link("Identifier", value, job._geoportal_resource_url(value))
            for value in job._extract_identifier_values(row.get("Identifier", ""))
        ]
        cells = [
            count_items(job, code, counts),
            job._clean_value(row.get("Last Harvested")) or "Not yet harvested",
        ]
        if show_periodicity:
            cells.append(job._clean_value(row.get("Accrual Periodicity")) or "Not provided")
        records.append(
            {
                "name": job._build_display_name(row),
                "institution": job._institution_label_for_code(code),
                "code": code,
                "id": record_id,
                "links": [
                    link("Harvest record", record_id, job._harvest_record_url(record_id), True),
                    *identifiers,
                    link("Geoportal", code, job._public_site_url(code)),
                ],
                "cells": cells,
                "issues": None,
            }
        )
    return records


def describe_website(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    website_id = job._clean_value(row.get("ID"))
    address = job._standalone_website_source_url(row)
    return {
        "name": job._build_display_name(row),
        "institution": job._institution_label_for_standalone_website(row),
        "code": job._clean_value(row.get("Code")),
        "id": website_id,
        "links": [
            link("Website record", website_id, job._harvest_record_url(website_id), True),
            link("Catalog page", website_id, job._standalone_catalog_url(website_id)),
            link("Website", address, address),
        ],
        "cells": [],
        "issues": job._standalone_issue_links(row),
    }


def link(label: str, text: str, url: str | None, restricted: bool = False) -> dict[str, Any]:
    return {"label": label, "text": text, "url": url, "restricted": restricted}


def count_source(job: HarvestTaskDashboardJob) -> str:
    if not job.geoportal_api_facet_url:
        return ""
    return " Item counts come from the Geoportal's development metadata API."


def count_items(job: HarvestTaskDashboardJob, code: str, counts: dict[str, int] | None) -> str:
    if not code:
        return "Not available"
    if counts is None:
        return "Unavailable" if job.geoportal_api_facet_url else "Not configured"
    return f"{job._geoportal_match_count_for_code(code, counts):,}"


def group_by_institution(
    job: HarvestTaskDashboardJob, records: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    def by_code(record):
        return job._record_code_sort_value(record["code"]), record["name"], record["id"]

    def by_institution(label):
        """Universities, then other sources, then Other. "The Ohio State" goes under O."""
        return label in OTHER_SOURCES, label == "Other", label.casefold().removeprefix("the ")

    return [
        {
            "label": label,
            "id": job._slugify(label),
            "university": label not in OTHER_SOURCES,
            "records": sorted((r for r in records if r["institution"] == label), key=by_code),
        }
        for label in sorted({record["institution"] for record in records}, key=by_institution)
    ]
