"""Decide what is due, from Last Harvested, Accrual Periodicity, and the queue: and due: tags."""

from __future__ import annotations

import re
from typing import Any

import pandas as pd

from dashboard.provenance import (
    extract_dated_entry_date,
    extract_provenance_action_type,
    extract_provenance_entries,
)
from dashboard.records import (
    build_display_name,
    clean_value,
    ensure_columns,
    extract_identifier_values,
    first_non_empty,
    normalize_key,
)

UNSCHEDULED_PERIODICITIES = {
    "",
    "ad hoc",
    "as needed",
    "irregular",
    "not planned",
    "none",
    "one time",
    "once",
    "unknown",
}


def build_task_dataframe(
    today: pd.Timestamp,
    harvest_df: pd.DataFrame,
    websites_df: pd.DataFrame,
) -> pd.DataFrame:
    """Add due and review dates to every Harvest record, and join it to its Website record."""
    harvest_df = harvest_df.copy()
    websites_df = websites_df.copy()

    ensure_columns(
        harvest_df,
        [
            "ID",
            "Identifier",
            "Harvest Workflow",
            "Last Harvested",
            "Accrual Periodicity",
            "Provenance",
        ],
    )
    ensure_columns(websites_df, ["ID", "Harvest Workflow"])

    website_columns = list(websites_df.columns)
    prefixed_website_columns = [f"Website {column}" for column in website_columns]

    websites_df["__normalized_id"] = websites_df["ID"].map(normalize_key)
    website_lookup = {}
    for _, website_row in websites_df.iterrows():
        website_key = website_row["__normalized_id"]
        if website_key:
            website_lookup.setdefault(website_key, []).append(website_row)

    task_rows: list[dict[str, Any]] = []

    for _, harvest_row in harvest_df.iterrows():
        row_dict = harvest_row.to_dict()
        base_task = row_dict.copy()

        schedule_due_date = calculate_due_date(
            today,
            row_dict.get("Last Harvested", ""),
            row_dict.get("Accrual Periodicity", ""),
        )
        tag_due_date = find_tag_due_date(today, row_dict)
        due_date = schedule_due_date
        if has_pending_queue_tag(row_dict):
            due_date = tag_due_date or today
        base_task["Schedule Due Date"] = (
            schedule_due_date.strftime("%Y-%m-%d") if schedule_due_date is not None else ""
        )
        base_task["Schedule Due Status"] = determine_due_status(today, schedule_due_date)
        base_task["Tag Due Date"] = (
            tag_due_date.strftime("%Y-%m-%d") if tag_due_date is not None else ""
        )
        base_task["Tag Due Status"] = determine_tag_due_status(today, tag_due_date)
        base_task["Due Date"] = due_date.strftime("%Y-%m-%d") if due_date is not None else ""
        base_task["Due Status"] = determine_due_status(today, due_date)
        base_task["Days Until Due"] = str((due_date - today).days) if due_date is not None else ""
        review_date = calculate_review_date(
            today,
            row_dict.get("Last Harvested", ""),
            row_dict.get("Accrual Periodicity", ""),
            row_dict,
        )
        last_reviewed = last_reviewed_date(row_dict)
        base_task["Last Reviewed"] = (
            last_reviewed.strftime("%Y-%m-%d") if last_reviewed is not None else ""
        )
        base_task["Review Date"] = (
            review_date.strftime("%Y-%m-%d") if review_date is not None else ""
        )
        base_task["Review Status"] = determine_review_status(today, review_date)

        identifier_values = extract_identifier_values(row_dict.get("Identifier", ""))
        matched_websites = []
        for identifier in identifier_values:
            matched_websites.extend(website_lookup.get(identifier, []))

        unique_matches = []
        seen_match_ids = set()
        for match in matched_websites:
            website_id = normalize_key(match.get("ID", ""))
            if website_id and website_id not in seen_match_ids:
                seen_match_ids.add(website_id)
                unique_matches.append(match)

        if not unique_matches:
            task_row = base_task.copy()
            for website_column in prefixed_website_columns:
                task_row[website_column] = ""
            task_row["Effective Harvest Workflow"] = clean_value(
                row_dict.get("Harvest Workflow", "")
            )
            task_row["Website Match Count"] = "0"
            task_rows.append(task_row)
            continue

        for website_match in unique_matches:
            task_row = base_task.copy()
            for website_column in website_columns:
                task_row[f"Website {website_column}"] = clean_value(
                    website_match.get(website_column, "")
                )
            task_row["Effective Harvest Workflow"] = first_non_empty(
                row_dict.get("Harvest Workflow", ""),
                website_match.get("Harvest Workflow", ""),
            )
            task_row["Website Match Count"] = str(len(unique_matches))
            task_rows.append(task_row)

    task_df = pd.DataFrame(task_rows)

    for column in prefixed_website_columns:
        if column not in task_df.columns:
            task_df[column] = ""

    if task_df.empty:
        return task_df

    task_df["Effective Harvest Workflow"] = task_df["Effective Harvest Workflow"].map(
        lambda value: clean_value(value) or "unspecified"
    )
    task_df["__due_sort"] = pd.to_datetime(task_df["Due Date"], errors="coerce")
    task_df["__display_name"] = task_df.apply(build_display_name, axis=1)

    task_df = task_df.sort_values(
        by=["__due_sort", "Effective Harvest Workflow", "__display_name"],
        ascending=[True, True, True],
        na_position="last",
    ).reset_index(drop=True)

    return task_df.drop(columns=["__due_sort", "__display_name"])


def calculate_due_date(
    today: pd.Timestamp, last_harvested: str, periodicity: str
) -> pd.Timestamp | None:
    periodicity_offset = periodicity_to_offset(periodicity)
    if periodicity_offset is None:
        return None

    last_harvested_date = pd.to_datetime(last_harvested, errors="coerce")
    if pd.isna(last_harvested_date):
        return today

    return (last_harvested_date + periodicity_offset).normalize()


def periodicity_to_offset(value: str) -> pd.DateOffset | pd.Timedelta | None:
    normalized = normalize_periodicity(value)
    if normalized in UNSCHEDULED_PERIODICITIES:
        return None

    every_match = re.fullmatch(
        r"every\s+(\d+)\s+(day|week|month|year)s?",
        normalized,
    )
    if every_match:
        interval = int(every_match.group(1))
        unit = every_match.group(2)
        return offset_from_unit(interval, unit)

    periodicity_map: list[tuple[tuple[str, ...], pd.DateOffset | pd.Timedelta | None]] = [
        (("continual", "continuous", "daily"), pd.Timedelta(days=1)),
        (("weekly",), pd.Timedelta(weeks=1)),
        (("biweekly", "fortnightly"), pd.Timedelta(days=14)),
        (("semimonthly", "semi monthly"), pd.Timedelta(days=15)),
        (("monthly",), pd.DateOffset(months=1)),
        (("bimonthly",), pd.DateOffset(months=2)),
        (("quarterly",), pd.DateOffset(months=3)),
        (("semiannual", "semi annual", "biannual", "twice a year"), pd.DateOffset(months=6)),
        (("annual", "annually", "yearly"), pd.DateOffset(years=1)),
    ]

    for aliases, offset in periodicity_map:
        if normalized in aliases:
            return offset

    return None


def offset_from_unit(interval: int, unit: str) -> pd.DateOffset | pd.Timedelta:
    if unit == "day":
        return pd.Timedelta(days=interval)
    if unit == "week":
        return pd.Timedelta(weeks=interval)
    if unit == "month":
        return pd.DateOffset(months=interval)
    return pd.DateOffset(years=interval)


def determine_due_status(today: pd.Timestamp, due_date: pd.Timestamp | None) -> str:
    if due_date is None:
        return "No Schedule"
    if due_date <= today:
        return "Due"
    return "Scheduled"


def determine_tag_due_status(today: pd.Timestamp, due_date: pd.Timestamp | None) -> str:
    if due_date is None:
        return ""
    if due_date <= today:
        return "Due"
    return "Scheduled"


def calculate_review_date(
    today: pd.Timestamp,
    last_harvested: str,
    periodicity: str,
    row: pd.Series | dict[str, Any] | None = None,
) -> pd.Timestamp | None:
    if has_pending_review_tag(row):
        return find_tag_due_date(today, row) or today

    if normalize_periodicity(periodicity) != "irregular":
        return None

    review_interval_years = find_review_interval_years(row)
    if review_interval_years is None:
        return None

    review_base_date = last_reviewed_date(row)
    if review_base_date is None:
        last_harvested_date = pd.to_datetime(last_harvested, errors="coerce")
        if not pd.isna(last_harvested_date):
            review_base_date = last_harvested_date.normalize()

    if review_base_date is None:
        return None

    return review_base_date + pd.DateOffset(years=review_interval_years)


def last_reviewed_date(
    row: pd.Series | dict[str, Any] | None,
) -> pd.Timestamp | None:
    if row is None:
        return None

    review_dates = []
    for entry in extract_provenance_entries(row.get("Provenance", "")):
        action_type = extract_provenance_action_type(entry).lower()
        if action_type != "review":
            continue
        entry_date = extract_dated_entry_date(entry)
        if entry_date is not None:
            review_dates.append(entry_date)

    return max(review_dates) if review_dates else None


def determine_review_status(today: pd.Timestamp, review_date: pd.Timestamp | None) -> str:
    if review_date is None:
        return "No Review"
    if review_date <= today:
        return "Due"
    return "Scheduled"


def has_pending_updates_tag(row: pd.Series | dict[str, Any] | None) -> bool:
    if row is None:
        return False

    return "queue:pending_updates" in extract_tag_values(row)


def has_pending_harvest_tag(row: pd.Series | dict[str, Any] | None) -> bool:
    if row is None:
        return False

    return "queue:pending_harvest" in extract_tag_values(row)


def has_pending_review_tag(row: pd.Series | dict[str, Any] | None) -> bool:
    if row is None:
        return False

    return "queue:pending_review" in extract_tag_values(row)


def has_pending_queue_tag(row: pd.Series | dict[str, Any] | None) -> bool:
    return (
        has_pending_harvest_tag(row) or has_pending_updates_tag(row) or has_pending_review_tag(row)
    )


def find_tag_due_date(
    today: pd.Timestamp, row: pd.Series | dict[str, Any] | None
) -> pd.Timestamp | None:
    if row is None:
        return None

    if not has_pending_queue_tag(row):
        return None
    return queue_due_date(today, row) or today


def queue_due_date(
    today: pd.Timestamp, row: pd.Series | dict[str, Any] | None
) -> pd.Timestamp | None:
    if row is None or not has_pending_queue_tag(row):
        return None

    for tag in extract_tag_values(row):
        match = re.fullmatch(r"(?:harvest_due|due):(\d{4}-\d{2}-\d{2})", tag)
        if not match:
            continue
        due_date = pd.to_datetime(match.group(1), errors="coerce")
        if not pd.isna(due_date):
            return due_date.normalize()

    return today


def find_review_interval_years(row: pd.Series | dict[str, Any] | None) -> int | None:
    if row is None:
        return None

    review_intervals = []
    for tag in extract_tag_values(row):
        match = re.fullmatch(r"review:(\d+)y", tag)
        if match:
            review_intervals.append(int(match.group(1)))

    if not review_intervals:
        return None
    return min(review_intervals)


def extract_tag_values(row: pd.Series | dict[str, Any] | None) -> set[str]:
    if row is None:
        return set()

    raw_values = [
        clean_value(row.get("Tag", "")),
        clean_value(row.get("Tags", "")),
    ]
    tags: set[str] = set()
    for raw_value in raw_values:
        if not raw_value:
            continue
        for tag in re.split(r"[|;,]", raw_value):
            cleaned_tag = clean_value(tag).lower()
            if cleaned_tag:
                tags.add(cleaned_tag)
    return tags


def normalize_periodicity(value: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", " ", clean_value(value).lower()).strip()
    return normalized


def periodicity_group_label(value: str) -> str:
    cleaned_value = clean_value(value)
    if not cleaned_value:
        return "Not provided"
    normalized = normalize_periodicity(cleaned_value)
    label_map = {
        "ad hoc": "Ad hoc",
        "as needed": "As needed",
        "irregular": "Irregular",
        "not planned": "Not planned",
    }
    if normalized in label_map:
        return label_map[normalized]
    return " ".join(word.capitalize() for word in cleaned_value.split())


def periodicity_group_sort_key(value: str) -> tuple[int, str]:
    normalized = normalize_periodicity(value)
    order = {
        "continual": 0,
        "continuous": 0,
        "daily": 0,
        "weekly": 1,
        "biweekly": 2,
        "fortnightly": 2,
        "semimonthly": 3,
        "semi monthly": 3,
        "monthly": 4,
        "bimonthly": 5,
        "quarterly": 6,
        "semiannual": 7,
        "semi annual": 7,
        "biannual": 7,
        "twice a year": 7,
        "annual": 8,
        "annually": 8,
        "yearly": 8,
        "irregular": 9,
        "ad hoc": 10,
        "as needed": 10,
        "not planned": 11,
        "none": 11,
        "one time": 11,
        "once": 11,
        "unknown": 11,
        "": 11,
    }
    return (order.get(normalized, 12), periodicity_group_label(value).lower())
