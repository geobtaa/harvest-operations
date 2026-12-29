"""Work out what the To do page shows: records with a queue tag."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pandas as pd

from dashboard.record_details import describe_record
from dashboard.records import clean_value, ensure_columns

if TYPE_CHECKING:
    from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob

COLUMNS = ["ID", "Title", "Tags", "Tag Due Date", "Tag Due Status"]


def build_todo(job: HarvestTaskDashboardJob, task_df: pd.DataFrame) -> dict[str, Any]:
    tasks = task_df.copy()
    ensure_columns(tasks, COLUMNS)
    tasks = tasks.sort_values(["Tag Due Date", "Title"])
    groups = [
        {
            "label": label,
            "records": [
                describe_task(job, row)
                for row in tasks[tasks["Tag Due Status"] == status].to_dict("records")
            ],
        }
        for label, status in (("Due now", "Due"), ("Scheduled", "Scheduled"))
    ]
    return {"groups": [group for group in groups if group["records"]]}


def describe_task(job: HarvestTaskDashboardJob, row: dict[str, Any]) -> dict[str, Any]:
    due = row["Tag Due Status"] == "Due"
    return {
        **describe_record(row),
        "timing": f"{'Due' if due else 'Scheduled'} · {row['Tag Due Date']}",
        "state": "due" if due else "upcoming",
        "details": [
            f"Last harvested: {clean_value(row.get('Last Harvested', '')) or 'Not yet harvested'}",
            f"Periodicity: {clean_value(row.get('Accrual Periodicity', '')) or 'Not provided'}",
            f"Tags: {clean_value(row['Tags'])}",
        ],
        "issues": job.issues.task_links(row),
    }
