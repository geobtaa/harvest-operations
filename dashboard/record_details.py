"""Describe one Harvest record for the Triage and To do pages."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob

TITLE_MAX_LENGTH = 72


def describe_record(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    name = job._build_display_name(row)
    code = job._first_non_empty(row.get("Code", ""), row.get("Website Code", ""))
    return {
        "name": shorten(name, TITLE_MAX_LENGTH),
        "full_name": name,
        "identifiers": [
            {"label": value, "url": job._geoportal_resource_url(value)}
            for value in job._extract_identifier_values(row.get("Identifier", ""))
        ],
        "code": code,
        "code_url": job._public_site_url(code),
        "record_url": job._harvest_record_url(row["ID"]),
        "note": job._first_non_empty(
            row.get("Admin Note", ""), row.get("Admin Notes", ""), row.get("Website Admin Note", "")
        ),
    }


def shorten(value: str, max_length: int) -> str:
    if len(value) <= max_length:
        return value

    candidate = value[: max_length - 1].rstrip()
    word_boundary = candidate.rfind(" ")
    if word_boundary >= max_length // 2:
        candidate = candidate[:word_boundary].rstrip()
    return f"{candidate}…"
