from datetime import date
from pathlib import Path

import pandas as pd

from scripts.build_uploads import (
    build_distribution_delta_files,
    load_distribution_csv_norm,
    load_primary_csv_norm,
)
from utils.field_order import PRIMARY_FIELD_ORDER
from utils.harvester_helpers import first_non_empty
from utils.output_naming import infer_upload_source_prefix


PRIMARY_REGISTRY_FIELDS = [
    "Title",
    "Alternative Title",
    "Creator",
    "Publisher",
    "Resource Class",
    "Temporal Coverage",
    "Date Issued",
    "Date Accessioned",
    "ID",
    "Identifier",
    "Code",
]

DISTRIBUTION_REGISTRY_FIELDS = [
    "friendlier_id",
    "reference_type",
    "distribution_url",
    "label",
]


def build_uploads_from_registry(
    results: dict,
    config: dict,
    *,
    source_label: str,
    default_source: str,
    retired_resource_class: str,
    hold_plan=None,
) -> dict | None:
    """Compare current outputs with compact registry snapshots and update them.

    Records in ``hold_plan`` (see ``utils.portal_review``) are missing from this
    harvest but stay published, and their registry rows are kept.
    """
    if not config.get("build_uploads"):
        return None

    primary_csv = results.get("primary_csv")
    distributions_csv = results.get("distributions_csv")
    if not primary_csv or not distributions_csv:
        return {
            "status": "skipped",
            "reason": (
                f"{source_label} registry uploads require primary_csv "
                "and distributions_csv results."
            ),
        }

    primary_registry_path = Path(config["primary_registry_csv"])
    distributions_registry_path = Path(config["distributions_registry_csv"])
    if not primary_registry_path.exists():
        return {
            "status": "skipped",
            "reason": f"{source_label} primary registry not found: {primary_registry_path}",
        }

    today = date.today().isoformat()
    source = infer_upload_source_prefix(
        config.get("output_primary_csv", f"{default_source}_primary.csv")
    )
    primary_path = Path(primary_csv).resolve()
    distributions_path = Path(distributions_csv).resolve()
    upload_dir = primary_path.parent / "to_upload"
    upload_dir.mkdir(parents=True, exist_ok=True)

    current_primary_df = load_primary_csv_norm(primary_path)
    current_distribution_df = load_distribution_csv_norm(distributions_path)
    registry_primary_df = load_primary_registry(primary_registry_path)
    registry_distribution_df = load_distribution_registry(distributions_registry_path)

    current_item_df = item_rows_for_registry(current_primary_df)
    registry_item_df = item_rows_for_registry(registry_primary_df)
    active_registry_df = active_registry_rows(registry_item_df)

    current_ids = set(current_item_df["ID"].astype(str).str.strip())
    active_registry_ids = set(active_registry_df["ID"].astype(str).str.strip())
    new_ids = current_ids - active_registry_ids
    shared_ids = current_ids.intersection(active_registry_ids)

    refresh_rows = harvest_record_rows_for_upload(current_primary_df)
    new_primary_rows = current_item_df[current_item_df["ID"].isin(new_ids)].copy()
    held_ids = (hold_plan.held_ids if hold_plan else set()) - current_ids
    retired_registry_rows = active_registry_df[
        ~active_registry_df["ID"].isin(current_ids | held_ids)
    ].copy()
    retired_primary_rows = build_retired_upload_rows(
        retired_registry_rows,
        today,
        retired_resource_class,
    )

    primary_upload_df = build_primary_upload_dataframe(
        current_primary_df,
        refresh_rows,
        new_primary_rows,
        retired_primary_rows,
    )
    dist_new_df, dist_delete_df, changed_distribution_ids = (
        build_distribution_delta_files(
            current_distribution_df,
            registry_distribution_df,
            new_ids=new_ids,
            shared_ids=shared_ids,
        )
    )

    run_number, (primary_upload_path, dist_new_path, dist_delete_path) = next_upload_paths(
        upload_dir, today, source
    )

    primary_upload_df.to_csv(primary_upload_path, index=False, encoding="utf-8")
    dist_new_df.to_csv(dist_new_path, index=False, encoding="utf-8")
    dist_delete_df.to_csv(dist_delete_path, index=False, encoding="utf-8")

    updated_primary_registry = build_updated_primary_registry(
        current_item_df,
        registry_item_df,
        today,
        held_ids,
    )
    updated_distribution_registry = build_updated_distribution_registry(
        pd.concat(
            [
                current_distribution_df,
                registry_distribution_df[
                    registry_distribution_df["friendlier_id"].isin(held_ids)
                ],
            ],
            ignore_index=True,
        )
    )
    write_registry(primary_registry_path, updated_primary_registry)
    write_registry(distributions_registry_path, updated_distribution_registry)
    if hold_plan:
        hold_plan.finish()

    return {
        "status": "created",
        "source": source,
        "run_number": run_number,
        "held_portals": {
            code: {"reason": hold["reason"], "count": len(hold["ids"])}
            for code, hold in (hold_plan.holds if hold_plan else {}).items()
        },
        "primary_upload_csv": str(primary_upload_path),
        "distributions_new_csv": str(dist_new_path),
        "distributions_delete_csv": str(dist_delete_path),
        "primary_registry_csv": str(primary_registry_path),
        "distributions_registry_csv": str(distributions_registry_path),
        "new_count": len(new_primary_rows),
        "retired_count": len(retired_primary_rows),
        "distribution_new_count": len(dist_new_df),
        "distribution_delete_count": len(dist_delete_df),
        "changed_distribution_ids": sorted(changed_distribution_ids),
    }


def build_retired_portal_upload(
    codes: set[str],
    *,
    source: str,
    primary_registry_path: Path,
    distributions_registry_path: Path,
    upload_dir: Path,
    retired_resource_class: str,
) -> dict | None:
    """Unpublish every record from retired portals without running a harvest.

    Returns None when those portals have no records left in the registry.
    """
    registry_df = load_primary_registry(primary_registry_path)
    items = active_registry_rows(item_rows_for_registry(registry_df))
    retired_items = items[items["Code"].isin(codes)]
    if retired_items.empty:
        return None

    today = date.today().isoformat()
    upload_df = build_retired_upload_rows(retired_items, today, retired_resource_class)
    upload_df = upload_df[[name for name in PRIMARY_FIELD_ORDER if name in upload_df.columns]]
    upload_dir.mkdir(parents=True, exist_ok=True)
    _, (upload_path,) = next_upload_paths(upload_dir, today, source, ("retired_upload",))
    # Write the upload first, so records never leave the registry without one.
    upload_df.to_csv(upload_path, index=False, encoding="utf-8")

    retired_ids = set(retired_items["ID"])
    write_registry(primary_registry_path, registry_df[~registry_df["ID"].isin(retired_ids)])
    if distributions_registry_path.exists():
        distributions_df = load_distribution_registry(distributions_registry_path)
        write_registry(
            distributions_registry_path,
            distributions_df[~distributions_df["friendlier_id"].isin(retired_ids)],
        )
    return {
        "upload_csv": upload_path,
        "retired_count": len(retired_ids),
        "portal_count": retired_items["Code"].nunique(),
    }


def next_upload_paths(
    upload_dir: Path,
    today: str,
    source: str,
    kinds: tuple[str, ...] = ("primary_upload", "distributions_new", "distributions_delete"),
) -> tuple[int, tuple[Path, ...]]:
    """Choose upload filenames that do not replace an earlier run from the same day.

    Each run's files contain only what changed since the run before it, so an
    earlier set must survive until it has been uploaded.
    """
    run_number = 1
    while True:
        suffix = "" if run_number == 1 else f"_run{run_number}"
        paths = tuple(
            upload_dir / f"{today}_{source}_{kind}{suffix}.csv"
            for kind in kinds
        )
        if not any(path.exists() for path in paths):
            return run_number, paths
        run_number += 1


def upload_notes(summary: dict) -> list[str]:
    """Explain anything in an upload summary that a person needs to act on."""
    notes = []
    run_number = summary.get("run_number", 1)
    if run_number > 1:
        notes.append(
            f"This is run {run_number} today. It contains only changes since the earlier "
            "run, so upload the earlier files first, then these."
        )
    held = summary.get("held_portals", {})
    if held:
        total = sum(hold["count"] for hold in held.values())
        listed = ", ".join(
            f"{code} ({hold['reason']}, {hold['count']})" for code, hold in held.items()
        )
        notes.append(
            f"Kept {total} missing records published for {len(held)} portals: {listed}. "
            "See Portals needing review on this harvester's page."
        )
    return notes


def load_primary_registry(path: Path) -> pd.DataFrame:
    return load_registry(path, PRIMARY_REGISTRY_FIELDS, required_column="ID")


def load_distribution_registry(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame(columns=DISTRIBUTION_REGISTRY_FIELDS)
    return load_registry(
        path,
        DISTRIBUTION_REGISTRY_FIELDS,
        required_column="friendlier_id",
    )


def load_registry(path: Path, fields: list[str], required_column: str) -> pd.DataFrame:
    df = pd.read_csv(path, dtype=str, keep_default_na=False).fillna("")
    for column in fields:
        if column not in df.columns:
            df[column] = ""
    for column in df.columns:
        if df[column].dtype == object:
            df[column] = df[column].astype(str).str.strip()
    df = df[df[required_column].astype(str).str.strip().ne("")].copy()
    if required_column == "ID":
        return df.drop_duplicates(subset=[required_column], keep="first")
    return df


def item_rows_for_registry(df: pd.DataFrame) -> pd.DataFrame:
    work = df.copy()
    if "Resource Class" not in work.columns:
        work["Resource Class"] = ""
    if "ID" not in work.columns:
        work["ID"] = ""
    mask = ~is_harvest_record_row(work)
    return work[mask & work["ID"].astype(str).str.strip().ne("")].copy()


def harvest_record_rows_for_upload(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df.copy()
    return df[is_harvest_record_row(df)].copy()


def is_harvest_record_row(df: pd.DataFrame) -> pd.Series:
    resource_class = (
        df.get("Resource Class", pd.Series("", index=df.index))
        .astype(str)
        .str.strip()
        .str.casefold()
    )
    ids = df.get("ID", pd.Series("", index=df.index)).astype(str).str.strip()
    return resource_class.eq("websites") | ids.str.startswith("harvest_")


def active_registry_rows(df: pd.DataFrame) -> pd.DataFrame:
    work = df.copy()
    if "registry_status" not in work.columns:
        work["registry_status"] = ""
    status = work["registry_status"].astype(str).str.strip().str.casefold()
    return work[status.ne("retired")].copy()


def build_retired_upload_rows(
    registry_rows: pd.DataFrame,
    retired_on: str,
    retired_resource_class: str,
) -> pd.DataFrame:
    if registry_rows.empty:
        return pd.DataFrame(columns=PRIMARY_REGISTRY_FIELDS)

    retired_rows = registry_rows.copy()
    for column in PRIMARY_REGISTRY_FIELDS:
        if column not in retired_rows.columns:
            retired_rows[column] = ""

    title_fallback = retired_rows["Title"].astype(str).str.strip().eq("")
    retired_rows.loc[title_fallback, "Title"] = retired_rows.loc[
        title_fallback,
        "Alternative Title",
    ]
    retired_rows["Display Note"] = (
        f"Danger: Record not found during verification on {retired_on}; marked as retired."
    )
    retired_rows["Date Retired"] = retired_on
    retired_rows["Resource Class"] = retired_rows["Resource Class"].replace(
        "",
        retired_resource_class,
    )
    retired_rows["Publication State"] = "unpublished"
    retired_rows["Access Rights"] = "Public"
    return retired_rows


def build_primary_upload_dataframe(
    current_primary_df: pd.DataFrame,
    refresh_rows: pd.DataFrame,
    new_primary_rows: pd.DataFrame,
    retired_primary_rows: pd.DataFrame,
) -> pd.DataFrame:
    parts = [
        part
        for part in [refresh_rows, new_primary_rows, retired_primary_rows]
        if part is not None and not part.empty
    ]
    upload_columns = list(
        dict.fromkeys(
            list(current_primary_df.columns)
            + ["Display Note", "Date Retired", "Publication State", "Access Rights"]
            + PRIMARY_REGISTRY_FIELDS
        )
    )
    if not parts:
        return pd.DataFrame(columns=upload_columns)

    upload_df = pd.concat(parts, ignore_index=True)
    upload_df = upload_df.drop_duplicates(subset=["ID"], keep="first")
    return upload_df.reindex(columns=upload_columns, fill_value="")


def build_updated_primary_registry(
    current_item_df: pd.DataFrame,
    existing_registry_df: pd.DataFrame,
    run_date: str,
    held_ids: set[str] = frozenset(),
) -> pd.DataFrame:
    existing_by_id = {
        str(row.get("ID", "")).strip(): row
        for row in existing_registry_df.to_dict("records")
        if str(row.get("ID", "")).strip()
    }
    rows = []

    for current_row in current_item_df.to_dict("records"):
        row_id = str(current_row.get("ID", "")).strip()
        if not row_id:
            continue
        existing_row = existing_by_id.get(row_id, {})
        registry_row = {
            field: str(current_row.get(field, "") or "").strip()
            for field in PRIMARY_REGISTRY_FIELDS
        }
        registry_row["Date Accessioned"] = first_non_empty(
            existing_row.get("Date Accessioned", ""),
            current_row.get("Date Accessioned", ""),
            run_date,
        )
        rows.append(registry_row)

    rows.extend(row for row_id, row in existing_by_id.items() if row_id in held_ids)
    return pd.DataFrame(rows, columns=PRIMARY_REGISTRY_FIELDS)


def build_updated_distribution_registry(
    current_distribution_df: pd.DataFrame,
) -> pd.DataFrame:
    registry_df = current_distribution_df.copy()
    for column in DISTRIBUTION_REGISTRY_FIELDS:
        if column not in registry_df.columns:
            registry_df[column] = ""
    registry_df = registry_df[
        registry_df["friendlier_id"].astype(str).str.strip().ne("")
    ]
    registry_df = registry_df.drop_duplicates(
        subset=["friendlier_id", "reference_type", "distribution_url", "label"],
        keep="first",
    )
    return registry_df.reindex(columns=DISTRIBUTION_REGISTRY_FIELDS, fill_value="")


def write_registry(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8")
