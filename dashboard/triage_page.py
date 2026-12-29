"""Work out what the Triage page shows: harvests and reviews that are not queued yet."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd

from dashboard.due_dates import (
    find_review_interval_years,
    normalize_periodicity,
    periodicity_group_label,
    periodicity_group_sort_key,
)
from dashboard.record_details import describe_record
from dashboard.records import clean_value, ensure_columns

if TYPE_CHECKING:
    from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob

# These run through every site at once, so their records are not triaged one by one.
SCANNED_WORKFLOWS = {"py_arcgis_hub", "py_socrata", "py_ckan"}
COLUMNS = [
    "ID", "Title", "Accrual Periodicity", "Effective Harvest Workflow", "Review Date",
    "Review Status", "Schedule Due Date", "Schedule Due Status", "Tag Due Status",
]


def build_triage(job: HarvestTaskDashboardJob, task_df: pd.DataFrame) -> dict[str, Any]:
    tasks = task_df.copy()
    ensure_columns(tasks, COLUMNS)
    queued = tasks["Tag Due Status"].isin(["Due", "Scheduled"])
    tasks = tasks[~queued & ~tasks["Effective Harvest Workflow"].isin(SCANNED_WORKFLOWS)]
    irregular = tasks["Accrual Periodicity"].map(normalize_periodicity) == "irregular"

    harvests = tasks[~irregular].assign(
        date=lambda rows: pd.to_datetime(rows["Schedule Due Date"], errors="coerce")
    ).sort_values(["date", "Title"])
    due = harvests["Schedule Due Status"] == "Due"
    upcoming = harvests["Schedule Due Status"] == "Scheduled"
    harvest_sections = [
        ("Reharvest due", harvests[due]),
        ("Reharvest upcoming", harvests[upcoming]),
        ("Periodicity needs attention", harvests[~due & ~upcoming]),
    ]

    reviews = tasks[irregular].assign(
        date=lambda rows: pd.to_datetime(rows["Review Date"], errors="coerce")
    ).sort_values(["date", "Title"])
    review_due = reviews["Review Status"] == "Due"
    review_upcoming = reviews["Review Status"] == "Scheduled"
    review_groups = [
        ("Review due", reviews[review_due]),
        ("Review scheduled", reviews[review_upcoming]),
        ("Review as needed", reviews[~review_due & ~review_upcoming]),
    ]
    return {
        "harvest_count": len(harvests),
        "review_count": len(reviews),
        "workload": count_workload(job.today, harvests[due], harvests[upcoming]),
        "attention_count": int((~due & ~upcoming).sum()),
        "harvest_sections": [
            {
                "label": label,
                "id": "triage-" + label.lower().replace(" ", "-"),
                "count": len(rows),
                "groups": group_by_periodicity(job, rows),
            }
            for label, rows in harvest_sections
            if len(rows)
        ],
        "review_groups": [
            {"label": label, "records": describe_records(job, rows, describe_review)}
            for label, rows in review_groups
            if len(rows)
        ],
    }


def count_workload(
    today: pd.Timestamp, due: pd.DataFrame, upcoming: pd.DataFrame
) -> list[dict[str, Any]]:
    days = (upcoming["date"] - today).dt.days
    return [
        {"kind": "due", "label": "Due now", "count": len(due)},
        {"kind": "soon", "label": "Next 30 days", "count": int((days <= 30).sum())},
        {"kind": "next", "label": "31–90 days", "count": int(days.between(31, 90).sum())},
        {"kind": "current", "label": "Current", "count": int((days > 90).sum())},
    ]


def group_by_periodicity(
    job: HarvestTaskDashboardJob, rows: pd.DataFrame
) -> list[dict[str, Any]]:
    labels = rows["Accrual Periodicity"].map(periodicity_group_label)
    return [
        {"label": label, "records": describe_records(job, rows[labels == label], describe_harvest)}
        for label in sorted(labels.unique(), key=periodicity_group_sort_key)
    ]


def describe_records(job: HarvestTaskDashboardJob, rows: pd.DataFrame, describe_timing) -> list:
    return [
        {**describe_record(row), **describe_timing(job, row)}
        for row in rows.to_dict("records")
    ]


def describe_harvest(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    due_date = clean_value(row["Schedule Due Date"])
    return {
        "timing": f"Next reharvest: {due_date}" if due_date else "Set a periodicity",
        "state": "due" if row["Schedule Due Status"] == "Due" else "",
        "details": [
            f"Last harvested: {clean_value(row.get('Last Harvested', '')) or 'Not yet harvested'}",
            f"Reharvest interval: {clean_value(row['Accrual Periodicity']) or 'Not provided'}",
        ],
    }


def describe_review(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    years = find_review_interval_years(row)
    date = clean_value(row["Review Date"])
    if row["Review Status"] == "Due":
        today = date == job.today.strftime("%Y-%m-%d")
        timing, state = f"Review {'due today' if today else 'overdue'} · {date}", "due"
    elif row["Review Status"] == "Scheduled":
        timing, state = f"Next review · {date}", "upcoming"
    else:
        timing, state = "Review as needed", ""
    details = [
        f"Last reviewed: {clean_value(row.get('Last Reviewed', '')) or 'Not yet reviewed'}",
        f"Last harvested: {clean_value(row.get('Last Harvested', '')) or 'Not yet harvested'}",
    ]
    if years is not None:
        details.append(f"Review interval: every {years} year{'' if years == 1 else 's'}")
    return {"timing": timing, "state": state, "details": details}
