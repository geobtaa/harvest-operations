"""Work out what an ArcGIS, Socrata, or CKAN harvest report shows, and the list of reports."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode

import pandas as pd

from dashboard.record_details import harvest_record_links

if TYPE_CHECKING:
    from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob

COUNTS = ("Total Records Found", "New Records", "Unpublished Records")
# Errors come first. Any other result is listed last, as Unknown.
RESULTS = {"error": "Errors", "success": "Harvested", "": "Unknown"}


def build_harvest_report(
    job: HarvestTaskDashboardJob, harvest_df: pd.DataFrame, report_path: Path | None
) -> dict[str, Any]:
    """Describe one harvest. Without a report file, list the records with no results."""
    rows = sort_records(job, harvest_df)
    totals: dict[str, str] = {}
    if report_path is not None:
        rows = match_results(job, rows, job._load_harvest_report(report_path))
        totals = job._harvest_report_totals_for_path(report_path)

    portals = [describe_portal(job, row) for row in rows]
    groups = [
        {"label": label, "portals": [p for p in portals if p["result"] == result]}
        for result, label in RESULTS.items()
    ]
    return {
        "report_date": job._harvest_report_date_from_path(report_path) or "Unknown date",
        "columns": COUNTS,
        "groups": [group for group in groups if group["portals"]],
        "portal_count": len(portals),
        "totals": [
            {"label": column, "value": show_count(job, totals.get(column))} for column in COUNTS
        ],
    }


def build_report_list(job: HarvestTaskDashboardJob, workflow: str) -> dict[str, Any]:
    reports = []
    for report_date, path in job._harvest_report_paths(workflow):
        day = report_date.strftime("%Y-%m-%d")
        totals = job._harvest_report_totals_for_path(path)
        results = [clean_result(job, r) for r in job._load_harvest_report(path)["Harvest Run"]]
        address = urlencode({"workflow": workflow, "report_date": day})
        reports.append(
            {
                "date": day,
                "url": f"/jobs/harvest-task-dashboard/view?{address}",
                "portals": len(results),
                "errors": results.count("error"),
                "counts": [show_count(job, totals.get(column)) for column in COUNTS],
                "file_name": path.name,
            }
        )
    return {"reports": reports, "columns": COUNTS}


def sort_records(job: HarvestTaskDashboardJob, harvest_df: pd.DataFrame) -> list[dict[str, Any]]:
    """Newest Last Harvested first, then by name."""

    def last_harvested(row):
        value = pd.to_datetime(job._clean_value(row.get("Last Harvested")), errors="coerce")
        return pd.Timestamp.min if pd.isna(value) else value

    rows = harvest_df.to_dict("records")
    rows.sort(key=lambda row: (job._build_display_name(row), job._clean_value(row.get("ID"))))
    rows.sort(key=last_harvested, reverse=True)
    return rows


def match_results(
    job: HarvestTaskDashboardJob, rows: list[dict[str, Any]], report_df: pd.DataFrame
) -> list[dict[str, Any]]:
    """Add each portal's results to its record.

    The report decides which portals are listed. The current records only supply names and links,
    so a portal that has since been removed is still listed, from the report alone.
    """
    results: dict[str, dict[str, Any]] = {}
    for result in report_df.to_dict("records"):
        for key in match_keys(job, result):
            results.setdefault(key, result)

    matched_keys: set[str] = set()
    matched = []
    for row in rows:
        keys = match_keys(job, row)
        result = next((results[key] for key in keys if key in results), None)
        if result is None:
            continue
        matched_keys.update(keys)
        columns = ("Harvest Run", "Harvest Message", *COUNTS)
        matched.append({**row, **{column: result.get(column) for column in columns}})

    for result in report_df.to_dict("records"):
        if matched_keys.isdisjoint(match_keys(job, result)):
            code = job._first_non_empty(result.get("Identifier"), result.get("Code"))
            record_id = job._first_non_empty(result.get("ID"), f"harvest_{code}")
            matched.append({**result, "ID": record_id})
    return matched


def match_keys(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> list[str]:
    keys = [
        job._clean_value(row.get("Identifier")),
        job._clean_value(row.get("ID")).removeprefix("harvest_"),
        job._clean_value(row.get("Code")),
    ]
    return [key for key in keys if key]


def describe_portal(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    result = clean_result(job, row.get("Harvest Run"))
    return {
        "name": job._build_display_name(row),
        "links": harvest_record_links(job, row),
        "result": result,
        "message": job._clean_value(row.get("Harvest Message")) if result == "error" else "",
        "counts": [show_count(job, row.get(column)) for column in COUNTS],
    }


def clean_result(job: HarvestTaskDashboardJob, value: Any) -> str:
    result = job._clean_value(value).lower()
    return result if result in RESULTS else ""


def show_count(job: HarvestTaskDashboardJob, value: Any) -> str:
    text = job._clean_value(value)
    return f"{int(text):,}" if text.isdigit() else text or "Not available"
