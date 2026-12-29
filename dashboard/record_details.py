"""Describe one Harvest record for the saved pages."""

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


def harvest_record_links(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> list[dict[str, Any]]:
    record_id, code = job._clean_value(row.get("ID")), job._clean_value(row.get("Code"))
    return [
        link("Harvest record", record_id, job._harvest_record_url(record_id), True),
        *(
            link("Identifier", value, job._geoportal_resource_url(value))
            for value in job._extract_identifier_values(row.get("Identifier", ""))
        ),
        link("Geoportal", code, job._public_site_url(code)),
    ]


def link(label: str, text: str, url: str | None, restricted: bool = False) -> dict[str, Any]:
    return {"label": label, "text": text, "url": url, "restricted": restricted}


def shorten(value: str, max_length: int) -> str:
    if len(value) <= max_length:
        return value

    candidate = value[: max_length - 1].rstrip()
    word_boundary = candidate.rfind(" ")
    if word_boundary >= max_length // 2:
        candidate = candidate[:word_boundary].rstrip()
    return f"{candidate}…"
