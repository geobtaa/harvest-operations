"""Work out what the Retrospective shows: every recorded task, newest month first."""

from __future__ import annotations

from collections import Counter
from itertools import groupby
from typing import TYPE_CHECKING, Any

import pandas as pd

from dashboard.record_details import harvest_record_links
from harvesters.standalone_websites import count_broken_links

if TYPE_CHECKING:
    from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob

# The color of each kind of action. Any other kind is purple.
TONES = {
    "harvest": "harvest",
    "harvested": "harvest",
    "review": "review",
    "reviewed": "review",
    "ingest": "ingest",
    "ingested": "ingest",
}


def build_retrospective(
    job: HarvestTaskDashboardJob, harvest_df: pd.DataFrame, report_workflows: list[str]
) -> dict[str, Any]:
    actions = [
        *(a for workflow in report_workflows for a in harvest_report_actions(job, workflow)),
        *link_check_actions(job),
        *(a for row in harvest_df.to_dict("records") for a in record_actions(job, row)),
    ]
    actions.sort(key=lambda action: (action["type"], action["name"]))
    actions.sort(key=lambda action: action["date"], reverse=True)
    counts = Counter((action["date"].year, action["date"].month) for action in actions)
    return {
        "months": [
            {"label": label, "id": month_id(year, month), "actions": list(group)}
            for (year, month, label), group in groupby(
                actions,
                key=lambda a: (a["date"].year, a["date"].month, a["date"].strftime("%B %Y")),
            )
        ],
        "years": [
            {
                "year": year,
                "months": [
                    {"id": month_id(year, month), "count": counts[year, month]}
                    for month in range(1, 13)
                ],
            }
            for year in sorted({year for year, _ in counts}, reverse=True)
        ],
        "month_names": [pd.Timestamp(2000, month, 1).strftime("%B") for month in range(1, 13)],
    }


def harvest_report_actions(job: HarvestTaskDashboardJob, workflow: str) -> list[dict[str, Any]]:
    """One action for each saved ArcGIS, Socrata, or CKAN harvest report."""
    actions = []
    for report_date, path in job._harvest_report_paths(workflow):
        day = report_date.strftime("%Y-%m-%d")
        totals = job._harvest_report_totals_for_path(path)
        actions.append(
            describe_action(
                report_date,
                "Harvest",
                f"{job._harvest_report_title(workflow)} - {day}",
                job._harvest_report_totals_details(totals),
                url=job._harvest_report_href(workflow, day),
            )
        )
    return actions


def link_check_actions(job: HarvestTaskDashboardJob) -> list[dict[str, Any]]:
    """One action for each saved check of the Standalone Websites links."""
    actions = []
    for report_date, path in job._standalone_website_report_paths():
        report_df = job._load_csv(path)
        if report_df.empty:
            continue
        summary = report_df.iloc[-1]
        checked = job._clean_value(summary.get("Sites Checked", ""))
        broken = job._clean_value(summary.get("Broken Links", ""))
        if broken.isdigit():
            broken = str(count_broken_links(path, int(broken)))
        actions.append(
            describe_action(
                report_date,
                "Review",
                f"Standalone Website Link Check Report - {report_date:%Y-%m-%d}",
                f"Sites Checked: {checked or 'Not available'}; "
                f"Broken Links: {broken or 'Not available'}",
                links=harvest_record_links(
                    job, {"ID": "harvest_standalone_websites", "Code": "w00_01"}
                ),
            )
        )
    return actions


def record_actions(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> list[dict[str, Any]]:
    """The dated notes in a record's Provenance, plus Last Harvested if no note covers it."""
    name = job._build_display_name(row)
    links = harvest_record_links(job, row)
    entries = job._extract_provenance_entries(row.get("Provenance", ""))
    actions = []

    harvested = pd.to_datetime(job._clean_value(row.get("Last Harvested", "")), errors="coerce")
    if not pd.isna(harvested) and not job._has_provenance_entry_for_month(entries, harvested):
        action_type = job._select_month_provenance_action_type(entries, harvested) or "Harvested"
        details = job._select_month_provenance_note(entries, harvested)
        actions.append(describe_action(harvested, action_type, name, details, links=links))

    for entry in entries:
        entry_date = job._extract_dated_entry_date(entry)
        if entry_date is None:
            continue
        action_type = job._extract_provenance_action_type(entry) or "Reviewed"
        details = job._extract_provenance_details(entry)
        actions.append(describe_action(entry_date, action_type, name, details, links=links))
    return actions


def describe_action(
    date: Any,
    action_type: str,
    name: str,
    details: str,
    url: str = "",
    links: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "date": pd.Timestamp(date),
        "type": action_type,
        "tone": TONES.get(action_type.strip().lower(), "other"),
        "name": name,
        "details": "" if details == "Not provided" else details,
        "url": url,
        "links": links or [],
    }


def month_id(year: int, month: int) -> str:
    return f"month-{year}-{month:02d}"
