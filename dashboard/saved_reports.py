"""Find and read the saved harvest reports and link checks."""

from __future__ import annotations

from pathlib import Path
import re

import pandas as pd

from dashboard.records import clean_value, ensure_columns, load_csv

HARVEST_REPORT_FILE_PATTERNS = {
    "py_arcgis_hub": re.compile(r"^(\d{4}-\d{2}-\d{2})_arcgis_report\.csv$"),
    "py_socrata": re.compile(r"^(\d{4}-\d{2}-\d{2})_socrata_report\.csv$"),
    "py_ckan": re.compile(r"^(\d{4}-\d{2}-\d{2})_ckan_report\.csv$"),
}

STANDALONE_WEBSITES_REPORT_FILENAME_PATTERN = re.compile(
    r"^(\d{4}-\d{2}-\d{2})_standalone_websites_report\.csv$"
)

REPORT_COUNT_COLUMNS = (
    "Total Records Found",
    "New Records",
    "Unpublished Records",
)

REPORT_STATUS_COLUMNS = ("Harvest Run", "Harvest Message")

HARVEST_REPORT_TITLES = {
    "py_arcgis_hub": "ArcGIS Hubs Harvest Report",
    "py_socrata": "Socrata Harvest Report",
    "py_ckan": "CKAN Harvest Report",
}


def latest_harvest_report_path(harvest_report_dirs: dict[str, Path], workflow: str) -> Path | None:
    candidates = harvest_report_paths(harvest_report_dirs, workflow)
    if not candidates:
        return None
    return max(candidates, key=lambda item: (item[0], item[1].name))[1]


def harvest_report_paths(
    harvest_report_dirs: dict[str, Path], workflow: str
) -> list[tuple[pd.Timestamp, Path]]:
    workflow_name = clean_value(workflow)
    reports_dir = harvest_report_dirs.get(workflow_name)
    filename_pattern = HARVEST_REPORT_FILE_PATTERNS.get(workflow_name)
    if reports_dir is None or filename_pattern is None or not reports_dir.exists():
        return []

    candidates: list[tuple[pd.Timestamp, Path]] = []
    for report_path in reports_dir.glob("*.csv"):
        match = filename_pattern.match(report_path.name)
        if match is None:
            continue
        report_date = pd.to_datetime(match.group(1), errors="coerce")
        if pd.isna(report_date):
            continue
        candidates.append((report_date, report_path))
    return sorted(candidates, key=lambda item: (item[0], item[1].name), reverse=True)


def harvest_report_path_for_date(
    harvest_report_dirs: dict[str, Path], workflow: str, report_date: str
) -> Path | None:
    normalized_date = clean_value(report_date)
    for date_value, report_path in harvest_report_paths(harvest_report_dirs, workflow):
        if date_value.strftime("%Y-%m-%d") == normalized_date:
            return report_path
    return None


def standalone_website_report_paths(
    standalone_websites_reports_dir: Path,
) -> list[tuple[pd.Timestamp, Path]]:
    if not standalone_websites_reports_dir.exists():
        return []

    candidates: list[tuple[pd.Timestamp, Path]] = []
    for report_path in standalone_websites_reports_dir.glob("*.csv"):
        match = STANDALONE_WEBSITES_REPORT_FILENAME_PATTERN.match(report_path.name)
        if match is None:
            continue
        report_date = pd.to_datetime(match.group(1), errors="coerce")
        if pd.isna(report_date):
            continue
        candidates.append((report_date, report_path))
    return sorted(candidates, key=lambda item: (item[0], item[1].name), reverse=True)


def harvest_report_date_from_path(report_path: Path | None) -> str:
    if report_path is None:
        return ""
    match = re.match(r"^(\d{4}-\d{2}-\d{2})_", report_path.name)
    return match.group(1) if match else ""


def load_harvest_report(report_path: Path) -> pd.DataFrame:
    report_df = load_csv(report_path)
    ensure_columns(
        report_df,
        ["Code", "Identifier", *REPORT_COUNT_COLUMNS, *REPORT_STATUS_COLUMNS],
    )
    return report_df.loc[report_df["Code"].map(clean_value).str.upper() != "TOTAL"].copy()


def harvest_report_totals_for_path(report_path: Path) -> dict[str, str]:
    report_df = load_csv(report_path)
    ensure_columns(report_df, ["Code", *REPORT_COUNT_COLUMNS])
    total_rows = report_df.loc[report_df["Code"].map(clean_value).str.upper() == "TOTAL"]
    if not total_rows.empty:
        total_row = total_rows.iloc[-1]
        return {column: clean_value(total_row.get(column, "")) for column in REPORT_COUNT_COLUMNS}

    non_total_rows = report_df.loc[report_df["Code"].map(clean_value).str.upper() != "TOTAL"]
    totals: dict[str, str] = {}
    for column in REPORT_COUNT_COLUMNS:
        values = pd.to_numeric(non_total_rows.get(column, pd.Series(dtype=str)), errors="coerce")
        totals[column] = str(int(values.sum())) if values.notna().any() else ""
    return totals


def harvest_report_totals_details(totals: dict[str, str]) -> str:
    return "; ".join(
        f"{column}: {clean_value(totals.get(column, '')) or 'Not available'}"
        for column in REPORT_COUNT_COLUMNS
    )
