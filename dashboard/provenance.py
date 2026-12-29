"""Read the dated notes in a record's Provenance."""

from __future__ import annotations

import re

import pandas as pd

from dashboard.records import clean_value


def extract_provenance_entries(value: str) -> list[str]:
    cleaned_value = clean_value(value)
    if not cleaned_value:
        return []
    entries = re.split(r"\|(?=\d{4}-\d{2}-\d{2}\b)", cleaned_value)
    return [cleaned_entry for entry in entries if (cleaned_entry := clean_value(entry))]


def extract_dated_entry_date(value: str) -> pd.Timestamp | None:
    cleaned_value = clean_value(value)
    if not cleaned_value:
        return None
    match = re.match(r"^(\d{4}-\d{2}-\d{2})\b", cleaned_value)
    if not match:
        return None
    parsed_date = pd.to_datetime(match.group(1), errors="coerce")
    if pd.isna(parsed_date):
        return None
    return parsed_date.normalize()


def strip_dated_entry_prefix(value: str) -> str:
    cleaned_value = clean_value(value)
    stripped_value = re.sub(r"^\d{4}-\d{2}-\d{2}\s*", "", cleaned_value)
    stripped_value = re.sub(r"^[|/\-]+\s*", "", stripped_value)
    return stripped_value or cleaned_value


def extract_provenance_action_type(value: str) -> str:
    content = strip_dated_entry_prefix(value)
    if not content:
        return ""
    parts = [clean_value(part) for part in content.split("/")]
    for part in parts:
        if part:
            return part
    return ""


def extract_provenance_details(value: str) -> str:
    content = strip_dated_entry_prefix(value)
    if not content:
        return ""
    parts = [clean_value(part) for part in content.split("/")]
    non_empty_parts = [part for part in parts if part]
    if len(non_empty_parts) <= 1:
        return ""
    return " / ".join(non_empty_parts[1:])


def select_month_provenance_note(
    provenance_entries: list[str], target_date: pd.Timestamp | None
) -> str:
    if target_date is None:
        return "Not provided"

    target_period = target_date.to_period("M")
    matched_notes: list[str] = []
    for provenance_entry in provenance_entries:
        provenance_date = extract_dated_entry_date(provenance_entry)
        if provenance_date is None or provenance_date.to_period("M") != target_period:
            continue
        note = extract_provenance_details(provenance_entry)
        if note:
            matched_notes.append(note)

    if not matched_notes:
        return ""

    unique_notes = list(dict.fromkeys(matched_notes))
    return " | ".join(unique_notes)


def select_month_provenance_action_type(
    provenance_entries: list[str], target_date: pd.Timestamp | None
) -> str:
    if target_date is None:
        return ""

    target_period = target_date.to_period("M")
    for provenance_entry in provenance_entries:
        provenance_date = extract_dated_entry_date(provenance_entry)
        if provenance_date is None or provenance_date.to_period("M") != target_period:
            continue
        action_type = extract_provenance_action_type(provenance_entry)
        if action_type:
            return action_type
    return ""


def has_provenance_entry_for_month(
    provenance_entries: list[str], target_date: pd.Timestamp | None
) -> bool:
    if target_date is None:
        return False

    target_period = target_date.to_period("M")
    for provenance_entry in provenance_entries:
        provenance_date = extract_dated_entry_date(provenance_entry)
        if provenance_date is not None and provenance_date.to_period("M") == target_period:
            return True
    return False
