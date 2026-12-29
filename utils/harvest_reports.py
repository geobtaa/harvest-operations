"""Write the dated harvest report shared by the ArcGIS, CKAN, and Socrata harvesters."""

import time
from pathlib import Path

import pandas as pd

from utils.harvester_helpers import first_non_empty
from utils.registry_uploads import (
    active_registry_rows,
    item_rows_for_registry,
    load_primary_registry,
)


REPORT_FIELDS = [
    "Code",
    "Title",
    "Identifier",
    "Harvest Run",
    "Harvest Message",
    "Total Records Found",
    "New Records",
    "Unpublished Records",
]


def build_harvest_report_run_row(
    harvest_record: dict,
    status: str,
    message: str,
    total_found: int,
) -> dict:
    """Capture one portal's outcome: success or error."""
    return {
        "Code": first_non_empty(harvest_record.get("Code", ""), harvest_record.get("ID", "")),
        "Title": harvest_record.get("Title", ""),
        "Identifier": harvest_record.get("Identifier", ""),
        "Harvest Run": status,
        "Harvest Message": message,
        "Total Records Found": total_found,
    }


def write_harvest_report(
    report_rows: list[dict],
    current_primary_csv: str,
    primary_registry_csv: str,
    configured_report_csv: str,
    *,
    source_label: str,
) -> str:
    """Compare the harvest with the shared registry and write its report."""
    configured_path = Path(configured_report_csv)
    report_dir = (
        configured_path.parent
        if configured_path.parent != Path(".")
        else Path("reports") / source_label.lower()
    )
    report_path = report_dir / f"{time.strftime('%Y-%m-%d')}_{configured_path.name}"
    report_df = build_harvest_report_dataframe(
        report_rows,
        Path(current_primary_csv),
        Path(primary_registry_csv),
    )
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_df.to_csv(report_path, index=False, encoding="utf-8")
    print(f"[{source_label}] Wrote harvest report: {report_path}")
    return str(report_path)


def build_harvest_report_dataframe(
    report_rows: list[dict],
    current_primary_path: Path,
    primary_registry_path: Path,
) -> pd.DataFrame:
    """Combine portal outcomes with new and unpublished record counts."""
    current = report_item_codes(
        pd.read_csv(current_primary_path, dtype=str, keep_default_na=False)
        if current_primary_path.exists()
        else pd.DataFrame()
    )
    previous = report_item_codes(
        active_registry_rows(load_primary_registry(primary_registry_path))
        if primary_registry_path.exists()
        else pd.DataFrame()
    )
    new_counts = current[~current.index.isin(previous.index)].value_counts()
    unpublished_counts = previous[~previous.index.isin(current.index)].value_counts()

    rows = []
    for report_row in report_rows:
        code = str(report_row.get("Code", "")).strip()
        rows.append(
            {
                **report_row,
                "Total Records Found": int(report_row.get("Total Records Found", 0)),
                "New Records": int(new_counts.get(code, 0)),
                "Unpublished Records": int(unpublished_counts.get(code, 0)),
            }
        )
    report_df = pd.DataFrame(rows, columns=REPORT_FIELDS)

    statuses = report_df["Harvest Run"].value_counts()
    tally = f"success: {statuses.get('success', 0)}; error: {statuses.get('error', 0)}"
    total_row = {name: "" for name in REPORT_FIELDS}
    total_row.update({"Code": "TOTAL", "Harvest Run": tally})
    for name in ("Total Records Found", "New Records", "Unpublished Records"):
        total_row[name] = int(report_df[name].sum())
    return pd.concat([report_df, pd.DataFrame([total_row])], ignore_index=True)


def report_item_codes(df: pd.DataFrame) -> pd.Series:
    """Return each dataset's portal code, indexed by dataset ID."""
    work = item_rows_for_registry(df)
    for column in ("Code", "Is Part Of"):
        if column not in work.columns:
            work[column] = ""
        work[column] = work[column].astype(str).str.strip()
    codes = work["Code"].where(work["Code"].ne(""), work["Is Part Of"])
    codes.index = pd.Index(work["ID"].astype(str).str.strip())
    codes = codes[codes.ne("")]
    return codes[~codes.index.duplicated()]
