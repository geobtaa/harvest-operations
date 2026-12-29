"""Read the GBL Admin files, and work out each record's name, codes, institution, and links."""

from __future__ import annotations

import csv
from pathlib import Path
import re
from typing import Any
from urllib.parse import quote

import pandas as pd

ADMIN_BASE_URL = "https://geomg.lib.umn.edu/admin"

STANDALONE_WEBSITE_CODE = "w00_01"

HARVEST_RECORD_LINKS = {
    "py_arcgis_hub": f"{ADMIN_BASE_URL}/documents?f%5Bb1g_harvestWorkflow_s%5D%5B%5D=py_arcgis_hub&f%5Bgbl_resourceClass_sm%5D%5B%5D=Series&rows=20&sort=score+desc",
    "py_socrata": f"{ADMIN_BASE_URL}/documents?f%5Bb1g_websitePlatform_s%5D%5B%5D=Socrata&f%5Bgbl_resourceClass_sm%5D%5B%5D=Series&rows=20&sort=score+desc",
}

OTHER_INSTITUTION_LABEL = "Other"


def load_csv(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path, dtype=str).fillna("")
    df.columns = [str(column).strip() for column in df.columns]
    return df


def ensure_columns(df: pd.DataFrame, required_columns: list[str]) -> None:
    for column in required_columns:
        if column not in df.columns:
            df[column] = ""


def clean_value(value: Any) -> str:
    if value is None:
        return ""
    if pd.isna(value):
        return ""
    return str(value).strip()


def first_non_empty(*values: Any) -> str:
    for value in values:
        cleaned = clean_value(value)
        if cleaned:
            return cleaned
    return ""


def normalize_key(value: str) -> str:
    return clean_value(value).strip().lower()


def slugify(value: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    return slug or "unspecified"


def build_display_name(row: pd.Series | dict[str, Any]) -> str:
    candidates = [
        "Title",
        "Name",
        "Collection Name",
        "Site Name",
        "Website Name",
        "ID",
        "Identifier",
    ]
    for candidate in candidates:
        value = clean_value(row.get(candidate, ""))
        if value:
            return re.sub(r"^\s*Harvest record for\s+", "", value, flags=re.IGNORECASE) or value
    return "Unnamed task"


def extract_identifier_values(value: str) -> list[str]:
    candidates = re.split(r"[|;,]", clean_value(value))
    return [normalized for candidate in candidates if (normalized := normalize_key(candidate))]


def filter_standalone_websites(websites_df: pd.DataFrame) -> pd.DataFrame:
    working_df = websites_df.copy()
    ensure_columns(working_df, ["ID", "Title", "Code"])
    return working_df[working_df["Code"].map(clean_value).eq(STANDALONE_WEBSITE_CODE)].reset_index(
        drop=True
    )


def subject_values(value: Any) -> list[str]:
    cleaned_value = clean_value(value)
    if not cleaned_value:
        return []
    return [part.strip() for part in cleaned_value.split("|") if part.strip()]


def has_subject_value(value: Any, subject: str) -> bool:
    normalized_subject = clean_value(subject).lower()
    if not normalized_subject:
        return False
    return any(
        clean_value(subject_value).lower() == normalized_subject
        for subject_value in subject_values(value)
    )


def filter_harvest_records_by_subject(
    harvest_df: pd.DataFrame,
    subject: str,
) -> pd.DataFrame:
    if harvest_df.empty:
        return harvest_df.copy()

    view_df = harvest_df.copy()
    ensure_columns(view_df, ["Subject"])
    subject_mask = view_df["Subject"].map(lambda value: has_subject_value(value, subject))
    return view_df.loc[subject_mask].copy()


def load_institution_map(code_schema_map_path: Path) -> dict[str, str]:
    if not code_schema_map_path.exists():
        return {}

    institution_map: dict[str, str] = {}

    with code_schema_map_path.open(encoding="utf-8", newline="") as map_file:
        reader = csv.reader(map_file)
        next(reader, None)
        for row in reader:
            if len(row) < 2:
                continue
            normalized_prefix = normalize_code_prefix(row[0])
            institution_label = clean_value(row[1])
            if not normalized_prefix or not institution_label:
                continue
            institution_map[normalized_prefix] = institution_label

    return institution_map


def institution_label_for_code(institution_map: dict[str, str], code: Any) -> str:
    prefix = code_prefix(code)
    if not prefix:
        return OTHER_INSTITUTION_LABEL
    return institution_map.get(prefix, OTHER_INSTITUTION_LABEL)


def institution_label_for_standalone_website(
    institution_map: dict[str, str], row: pd.Series | dict[str, Any]
) -> str:
    for candidate in (row.get("ID", ""), row.get("Code", "")):
        prefix = standalone_code_prefix(candidate)
        if prefix:
            return institution_map.get(prefix, OTHER_INSTITUTION_LABEL)
    return OTHER_INSTITUTION_LABEL


def standalone_code_prefix(value: Any) -> str:
    cleaned_value = clean_value(value)
    if not cleaned_value:
        return ""
    match = re.match(r"^(\d{2})(?=[A-Za-z]-)", cleaned_value)
    if not match:
        return ""
    return normalize_code_prefix(match.group(1))


def code_prefix(code: Any) -> str:
    cleaned_code = clean_value(code)
    if not cleaned_code:
        return ""
    match = re.match(r"^(\d+)", cleaned_code)
    if match:
        return normalize_code_prefix(match.group(1))

    match = re.match(r"^([A-Za-z][A-Za-z0-9]*)", cleaned_code)
    if not match:
        return ""
    return normalize_code_prefix(match.group(1))


def normalize_code_prefix(prefix: Any) -> str:
    cleaned_prefix = clean_value(prefix)
    if not cleaned_prefix:
        return ""

    alphanumeric = re.sub(r"[^A-Za-z0-9]+", "", cleaned_prefix).lower()
    if not alphanumeric:
        return ""
    return alphanumeric


def normalize_code_value(code: Any) -> str:
    return clean_value(code).lower()


def record_code_sort_value(code: Any) -> str:
    cleaned_code = clean_value(code)
    if not cleaned_code:
        return "~"
    return cleaned_code.lower()


def harvest_record_url(record_id: str) -> str | None:
    cleaned_id = clean_value(record_id)
    if not cleaned_id:
        return None
    if cleaned_id in HARVEST_RECORD_LINKS:
        return HARVEST_RECORD_LINKS[cleaned_id]
    return admin_document_url(cleaned_id)


def admin_document_url(record_id: str) -> str:
    return f"{ADMIN_BASE_URL}/documents/{quote(clean_value(record_id), safe='')}/edit"


def geoportal_resource_url(record_id: str) -> str:
    return f"https://geo.btaa.org/resources/{quote(clean_value(record_id), safe='')}"


def public_site_url(code: str) -> str | None:
    cleaned_code = clean_value(code)
    if not cleaned_code:
        return None
    return (
        "https://geo.btaa.org/search?include_filters%5Bb1g_code_s%5D%5B%5D="
        f"{quote(cleaned_code, safe='')}"
    )


def standalone_catalog_url(record_id: str) -> str | None:
    cleaned_id = clean_value(record_id)
    if not cleaned_id:
        return None
    return f"https://geo.btaa.org/catalog/{quote(cleaned_id, safe='')}"


def standalone_website_source_url(row: pd.Series | dict[str, Any]) -> str:
    return first_non_empty(
        row.get("Identifier", ""),
        row.get("Endpoint URL", ""),
        row.get("Source", ""),
    )
