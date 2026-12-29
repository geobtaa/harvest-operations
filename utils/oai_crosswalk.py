"""Load and apply the field crosswalks and value rules in OAI-PMH job settings."""

import csv

import pandas as pd

from utils.field_values import (
    join_field_values,
    normalize_space,
    split_field_values,
    unique_values,
)
from utils.oai_records import record_values


def build_target_aliases(distribution_types, configured_aliases):
    """Let a crosswalk name a distribution column by its key or display name."""
    aliases = {}
    for dist in distribution_types or []:
        variables = dist.get("variables", [])
        if len(variables) != 1:
            continue

        variable = variables[0]
        aliases[variable] = variable
        for alias in (dist.get("key", ""), dist.get("name", "")):
            alias = str(alias).strip()
            if alias:
                aliases[alias] = variable

    aliases.update(configured_aliases)
    return aliases


def load_inline_crosswalk(crosswalk_config, target_aliases, allowed_targets):
    """Read crosswalk mappings written directly in the job settings."""
    if isinstance(crosswalk_config, dict):
        entries = [
            (source, target, "replace") for source, target in crosswalk_config.items()
        ]
    elif isinstance(crosswalk_config, list):
        entries = [_inline_crosswalk_entry(entry) for entry in crosswalk_config]
    else:
        raise ValueError(
            "[OAI_QDC] metadata_crosswalk must be a list of mappings or a dict."
        )
    mappings = _crosswalk_mappings(entries, target_aliases, allowed_targets)
    print(f"[OAI_QDC] Loaded {len(mappings)} inline crosswalk mappings from config.")
    return mappings


def load_crosswalk_csv(
    crosswalk_path,
    source_column,
    target_column,
    target_aliases,
    allowed_targets,
    has_header=True,
):
    """Read crosswalk mappings from a CSV, by column name or column number."""
    if not crosswalk_path.exists():
        raise FileNotFoundError(f"[OAI_QDC] Crosswalk CSV not found: {crosswalk_path}")

    with crosswalk_path.open(newline="", encoding="utf-8-sig") as handle:
        rows = csv.DictReader(handle) if has_header else csv.reader(handle)
        entries = [
            (
                _crosswalk_cell(row, source_column),
                _crosswalk_cell(row, target_column),
                "replace",
            )
            for row in rows
        ]
    mappings = _crosswalk_mappings(entries, target_aliases, allowed_targets)
    print(f"[OAI_QDC] Loaded {len(mappings)} crosswalk mappings from {crosswalk_path}.")
    return mappings


def apply_crosswalk(
    schema_df, context_df, crosswalk_mappings, field_separators, distribution_fields=()
):
    for mapping in crosswalk_mappings:
        target = mapping["target"]
        if mapping.get("mode") == "append":
            schema_df[target] = [
                join_field_values(
                    target,
                    split_field_values(target, existing_value, field_separators)
                    + _crosswalk_source_values(context_row, mapping["source"]),
                    field_separators,
                    distribution_fields,
                )
                for existing_value, (_, context_row) in zip(
                    schema_df.get(target, pd.Series([""] * len(schema_df))),
                    context_df.iterrows(),
                )
            ]
            continue

        schema_df[target] = context_df.apply(
            lambda row: join_field_values(
                target,
                _crosswalk_source_values(row, mapping["source"]),
                field_separators,
                distribution_fields,
            ),
            axis=1,
        )

    return schema_df


def route_identifier_values(
    df, prefix_field_map, field_separators, distribution_fields=()
):
    """Move identifiers that start with a configured prefix into another field."""
    if (
        df.empty
        or "Identifier" not in df.columns
        or not isinstance(prefix_field_map, dict)
        or not prefix_field_map
    ):
        return df

    normalized_rules = []
    for target_field, raw_prefixes in prefix_field_map.items():
        clean_field = normalize_space(target_field)
        if not clean_field:
            continue

        if isinstance(raw_prefixes, str):
            raw_prefixes = [raw_prefixes]
        elif not isinstance(raw_prefixes, list):
            continue

        prefixes = [
            normalize_space(prefix)
            for prefix in raw_prefixes
            if normalize_space(prefix)
        ]
        if prefixes:
            normalized_rules.append((clean_field, prefixes))

    if not normalized_rules:
        return df

    for target_field, _ in normalized_rules:
        if target_field not in df.columns:
            df[target_field] = ""

    updated_identifiers = []
    routed_values_by_field = {target_field: [] for target_field, _ in normalized_rules}

    for _, row in df.iterrows():
        remaining_identifiers = []
        routed_for_row = {target_field: [] for target_field, _ in normalized_rules}

        for value in split_field_values(
            "Identifier", row.get("Identifier", ""), field_separators
        ):
            matched_field = None
            lowered_value = value.lower()
            for target_field, prefixes in normalized_rules:
                if any(lowered_value.startswith(prefix.lower()) for prefix in prefixes):
                    matched_field = target_field
                    break

            if matched_field is None:
                remaining_identifiers.append(value)
                continue

            routed_for_row[matched_field].append(value)

        updated_identifiers.append(
            join_field_values(
                "Identifier",
                remaining_identifiers,
                field_separators,
                distribution_fields,
            )
        )

        for target_field, _ in normalized_rules:
            existing_values = split_field_values(
                target_field, row.get(target_field, ""), field_separators
            )
            routed_values_by_field[target_field].append(
                join_field_values(
                    target_field,
                    existing_values + routed_for_row[target_field],
                    field_separators,
                    distribution_fields,
                )
            )

    df["Identifier"] = updated_identifiers
    for target_field, values in routed_values_by_field.items():
        df[target_field] = values

    return df


def apply_hardcoded_values(df, hardcoded_values):
    if df.empty or not hardcoded_values:
        return df

    for field_name, value in hardcoded_values.items():
        df[field_name] = value

    return df


def clear_output_fields(df, field_names):
    if df.empty or not field_names:
        return df

    for field_name in field_names:
        df[field_name] = ""

    return df


def append_values_by_title_prefix(df, rules, field_separators, distribution_fields=()):
    """Add configured values to records whose titles start with a given phrase."""
    if df.empty or not rules or "Title" not in df.columns:
        return df

    title_series = df["Title"].fillna("").astype(str)

    for rule in rules:
        if not isinstance(rule, dict):
            continue

        title_prefix = normalize_space(
            rule.get("title_startswith", rule.get("title_prefix", ""))
        ).lower()
        append_values = rule.get("append_values", rule.get("values", {}))

        if not title_prefix or not isinstance(append_values, dict):
            continue

        matching_rows = title_series.str.lower().str.startswith(title_prefix)
        if not matching_rows.any():
            continue

        for field_name, raw_value in append_values.items():
            values_to_append = split_field_values(
                field_name, raw_value, field_separators
            )
            if not values_to_append:
                continue

            if field_name not in df.columns:
                df[field_name] = ""

            df.loc[matching_rows, field_name] = df.loc[matching_rows, field_name].apply(
                lambda existing_value: join_field_values(
                    field_name,
                    split_field_values(field_name, existing_value, field_separators)
                    + values_to_append,
                    field_separators,
                    distribution_fields,
                )
            )

    return df


def _inline_crosswalk_entry(entry):
    if isinstance(entry, dict):
        return (
            entry.get("source", ""),
            entry.get("target", ""),
            entry.get("mode", "replace"),
        )
    if isinstance(entry, (list, tuple)) and len(entry) >= 2:
        return entry[0], entry[1], entry[2] if len(entry) >= 3 else "replace"
    raise ValueError(
        "[OAI_QDC] Each metadata_crosswalk entry must provide source and target."
    )


def _crosswalk_mappings(entries, target_aliases, allowed_targets):
    mappings = [
        _normalize_crosswalk_mapping(
            source, target, mode, target_aliases, allowed_targets
        )
        for source, target, mode in entries
    ]
    return [mapping for mapping in mappings if mapping is not None]


def _crosswalk_cell(row, column):
    if isinstance(row, dict):
        if isinstance(column, int):
            values = list(row.values())
            if 0 <= column < len(values):
                return values[column]
            return ""
        return row.get(str(column), "")

    if isinstance(column, str):
        try:
            column = int(column)
        except ValueError:
            return ""

    if 0 <= column < len(row):
        return row[column]
    return ""


def _normalize_crosswalk_mapping(source, target, mode, target_aliases, allowed_targets):
    source_key = normalize_space(source)
    target_key = normalize_space(target)
    if not source_key or not target_key:
        return None

    mode_key = normalize_space(mode or "replace").lower()
    if mode_key not in {"replace", "append"}:
        raise ValueError(
            f"[OAI_QDC] Unsupported crosswalk mode '{mode}'. Use 'replace' or 'append'."
        )

    resolved_target = target_aliases.get(target_key, target_key)
    if resolved_target not in allowed_targets:
        print(
            f"[OAI_QDC] Skipping crosswalk target '{target_key}' "
            f"(resolved as '{resolved_target}') because it is not a known output field."
        )
        return None

    return {"source": source_key, "target": resolved_target, "mode": mode_key}


def _crosswalk_source_values(context, source_key):
    source_key = normalize_space(source_key)
    record = context["record"]

    special_sources = {
        "identifier": [context["landing_page"] or record.get("oai_identifier", "")],
        "oai_identifier": [record.get("oai_identifier", "")],
        "datestamp": [record.get("datestamp", "")],
        "set": [record.get("set_spec", "")],
        "set_spec": [record.get("set_spec", "")],
        "set_title": [record.get("set_title", "")],
        "landing_page": [context["landing_page"]],
    }
    if source_key in special_sources:
        return unique_values(special_sources[source_key])

    candidates = [source_key]
    if ":" not in source_key:
        candidates.extend([f"dc:{source_key}", f"dcterms:{source_key}"])

    values = []
    for candidate in candidates:
        values.extend(record_values(record, candidate))

    return unique_values(values)
