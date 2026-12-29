"""Join and split repeatable values using the separators in the GeoBTAA schema."""

import csv
import re


def load_field_separators(schema_csv_path):
    """Map each schema field name to its separator, or to a blank if it has none."""
    with open(schema_csv_path, newline="", encoding="utf-8") as handle:
        return {
            row["name"]: row.get("separator", "") or ""
            for row in csv.DictReader(handle)
        }


def normalize_space(value):
    return re.sub(r"\s+", " ", str(value or "")).strip()


def unique_values(values):
    seen = set()
    cleaned_values = []
    for value in values:
        clean_value = normalize_space(value)
        if not clean_value or clean_value in seen:
            continue
        seen.add(clean_value)
        cleaned_values.append(clean_value)
    return cleaned_values


def join_field_values(field, values, field_separators, distribution_fields=()):
    cleaned_values = unique_values(values if isinstance(values, list) else [values])
    if not cleaned_values:
        return ""

    if field in distribution_fields:
        return cleaned_values[0] if len(cleaned_values) == 1 else cleaned_values

    separator = field_separators.get(field, "")
    if separator:
        return separator.join(str(item) for item in cleaned_values)
    if len(cleaned_values) == 1:
        return cleaned_values[0]
    return "|".join(str(item) for item in cleaned_values)


def split_field_values(field, value, field_separators):
    if isinstance(value, list):
        return unique_values(value)

    text = normalize_space(value)
    if not text:
        return []

    separator = field_separators.get(field, "")
    if separator:
        return unique_values(text.split(separator))

    return [text]
