"""Work out what the Triage page shows: harvests and reviews that are not queued yet."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd

if TYPE_CHECKING:
    from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob

TITLE_MAX_LENGTH = 72
# These run through every site at once, so their records are not triaged one by one.
SCANNED_WORKFLOWS = {"py_arcgis_hub", "py_socrata", "py_ckan"}
COLUMNS = [
    "ID", "Title", "Accrual Periodicity", "Effective Harvest Workflow", "Review Date",
    "Review Status", "Schedule Due Date", "Schedule Due Status", "Tag Due Status",
]


def build_triage(job: HarvestTaskDashboardJob, task_df: pd.DataFrame) -> dict[str, Any]:
    tasks = task_df.copy()
    job._ensure_columns(tasks, COLUMNS)
    queued = tasks["Tag Due Status"].isin(["Due", "Scheduled"])
    tasks = tasks[~queued & ~tasks["Effective Harvest Workflow"].isin(SCANNED_WORKFLOWS)]
    irregular = tasks["Accrual Periodicity"].map(job._normalize_periodicity) == "irregular"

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
    labels = rows["Accrual Periodicity"].map(job._periodicity_group_label)
    return [
        {"label": label, "records": describe_records(job, rows[labels == label], describe_harvest)}
        for label in sorted(labels.unique(), key=job._periodicity_group_sort_key)
    ]


def describe_records(job: HarvestTaskDashboardJob, rows: pd.DataFrame, describe_timing) -> list:
    return [
        {**describe_record(job, row), **describe_timing(job, row)}
        for row in rows.to_dict("records")
    ]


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


def describe_harvest(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    due_date = job._clean_value(row["Schedule Due Date"])
    return {
        "timing": f"Next reharvest: {due_date}" if due_date else "Set a periodicity",
        "state": "due" if row["Schedule Due Status"] == "Due" else "",
        "details": [
            f"Last harvested: {job._clean_value(row.get('Last Harvested', '')) or 'Not yet harvested'}",
            f"Reharvest interval: {job._clean_value(row['Accrual Periodicity']) or 'Not provided'}",
        ],
    }


def describe_review(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    years = job._review_interval_years(row)
    date = job._clean_value(row["Review Date"])
    if row["Review Status"] == "Due":
        today = date == job.today.strftime("%Y-%m-%d")
        timing, state = f"Review {'due today' if today else 'overdue'} · {date}", "due"
    elif row["Review Status"] == "Scheduled":
        timing, state = f"Next review · {date}", "upcoming"
    else:
        timing, state = "Review as needed", ""
    details = [
        f"Last reviewed: {job._clean_value(row.get('Last Reviewed', '')) or 'Not yet reviewed'}",
        f"Last harvested: {job._clean_value(row.get('Last Harvested', '')) or 'Not yet harvested'}",
    ]
    if years is not None:
        details.append(f"Review interval: every {years} year{'' if years == 1 else 's'}")
    return {"timing": timing, "state": state, "details": details}


def shorten(value: str, max_length: int) -> str:
    if len(value) <= max_length:
        return value

    candidate = value[: max_length - 1].rstrip()
    word_boundary = candidate.rfind(" ")
    if word_boundary >= max_length // 2:
        candidate = candidate[:word_boundary].rstrip()
    return f"{candidate}…"
