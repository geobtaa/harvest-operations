import re

import pandas as pd

from utils.field_values import (
    join_field_values,
    split_field_values,
    unique_values,
)


def load_city_spatial_lookup(cities_csv_path, state):
    city_lookup = {}
    city_alias_lookup = {}

    if not state:
        return city_lookup, city_alias_lookup

    cities_df = pd.read_csv(cities_csv_path, encoding="utf-8", dtype=str).fillna("")
    state_prefix = f"{state}--"
    state_df = cities_df[cities_df["City"].str.startswith(state_prefix)].copy()

    for _, row in state_df.iterrows():
        full_name = _normalize_space(row.get("City", ""))
        if not full_name:
            continue

        city_lookup[full_name] = {
            "full_name": full_name,
            "bounding_box": _normalize_space(row.get("Bounding Box", "")),
            "geometry": _normalize_space(row.get("Geometry", "")),
            "geonames": _normalize_space(row.get("GeoNames", "")),
        }

        short_name = full_name.split("--")[-1].strip()
        aliases = {
            full_name,
            short_name,
            f"{state}--{short_name}",
        }
        for alias in aliases:
            alias_key = _normalize_space(alias)
            if alias_key:
                city_alias_lookup[alias_key] = full_name

    return city_lookup, city_alias_lookup


def match_city_spatial(normalized_values, city_lookup, city_alias_lookup):
    empty_match = {
        "full_name": "",
        "bounding_box": "",
        "geometry": "",
        "geonames": "",
    }
    if not city_lookup or not city_alias_lookup:
        return empty_match

    values = normalized_values if isinstance(normalized_values, list) else [normalized_values]
    for value in values:
        lookup_key = _resolve_city_lookup_key(value, city_lookup, city_alias_lookup)
        if lookup_key:
            return city_lookup.get(lookup_key, empty_match)

    return empty_match


def load_county_spatial_lookup(counties_csv_path, state):
    county_lookup = {}
    county_alias_lookup = {}

    if not state:
        return county_lookup, county_alias_lookup

    counties_df = pd.read_csv(counties_csv_path, encoding="utf-8", dtype=str).fillna("")
    state_prefix = f"{state}--"
    state_df = counties_df[counties_df["County"].str.startswith(state_prefix)].copy()

    for _, row in state_df.iterrows():
        full_name = _normalize_space(row.get("County", ""))
        if not full_name:
            continue

        county_lookup[full_name] = {
            "full_name": full_name,
            "bounding_box": _normalize_space(row.get("Bounding Box", "")),
            "geometry": _normalize_space(row.get("Geometry", "")),
            "geonames": _normalize_space(row.get("GeoNames", "")),
        }

        short_name = full_name.split("--")[-1].strip()
        aliases = {
            full_name,
            short_name,
        }
        for alias in aliases:
            alias_key = _normalize_space(alias)
            if alias_key:
                county_alias_lookup[alias_key] = full_name

    return county_lookup, county_alias_lookup


def match_county_spatial(normalized_values, county_lookup, county_alias_lookup):
    empty_match = {
        "full_name": "",
        "bounding_box": "",
        "geometry": "",
        "geonames": "",
    }
    if not county_lookup or not county_alias_lookup:
        return empty_match

    values = normalized_values if isinstance(normalized_values, list) else [normalized_values]
    for value in values:
        lookup_key = _resolve_county_lookup_key(value, county_lookup, county_alias_lookup)
        if lookup_key:
            return county_lookup.get(lookup_key, empty_match)

    return empty_match


def derive_county_spatial_from_titles(df, county_lookup):
    """Fill blank spatial coverage when a title names one known county."""
    if df.empty or not county_lookup or "Title" not in df.columns:
        return df

    county_names = sorted(
        (
            (full_name.split("--")[-1].strip(), full_name)
            for full_name in county_lookup
        ),
        key=lambda pair: len(pair[0]),
        reverse=True,
    )

    def derive(row):
        existing = _normalize_space(row.get("Spatial Coverage", ""))
        if existing:
            return existing
        title = _normalize_space(row.get("Title", ""))
        matches = [
            full_name
            for county_name, full_name in county_names
            if re.search(rf"(?<!\w){re.escape(county_name)}(?!\w)", title, re.I)
        ]
        unique_matches = list(dict.fromkeys(matches))
        return unique_matches[0] if len(unique_matches) == 1 else ""

    result = df.copy()
    result["Spatial Coverage"] = result.apply(derive, axis=1)
    return result


def load_state_spatial_lookup(states_csv_path):
    state_lookup = {}
    state_alias_lookup = {}

    states_df = pd.read_csv(states_csv_path, encoding="utf-8", dtype=str).fillna("")
    for _, row in states_df.iterrows():
        label = _normalize_space(row.get("Label", ""))
        if not label:
            continue

        state_lookup[label] = {
            "full_name": label,
            "bounding_box": _normalize_space(row.get("Bounding Box", "")),
            "geometry": _normalize_space(row.get("Geometry", "")),
            "geonames": _normalize_space(row.get("GeoNames ID", "")),
        }

        aliases = {
            label,
            _normalize_space(row.get("STUSPS", "")),
            f"United States--{label}",
        }
        for alias in aliases:
            alias_key = _normalize_space(alias)
            if alias_key:
                state_alias_lookup[alias_key] = label

    return state_lookup, state_alias_lookup


def match_state_spatial(normalized_values, state_lookup, state_alias_lookup):
    empty_match = {
        "full_name": "",
        "bounding_box": "",
        "geometry": "",
        "geonames": "",
    }
    if not state_lookup or not state_alias_lookup:
        return empty_match

    values = normalized_values if isinstance(normalized_values, list) else [normalized_values]
    for value in values:
        lookup_key = _resolve_state_lookup_key(value, state_lookup, state_alias_lookup)
        if lookup_key:
            return state_lookup.get(lookup_key, empty_match)

    return empty_match


def load_nation_spatial_lookup(nations_csv_path):
    """Build a lookup of country rows keyed by lowercase name and alternate name."""
    lookup = {}
    nations_df = pd.read_csv(nations_csv_path, encoding="utf-8", dtype=str).fillna("")
    for _, row in nations_df.iterrows():
        nation = {
            "bounding_box": row.get("Bounding Box", ""),
            "geometry": row.get("Geometry", ""),
            "geonames": row.get("GeoNames ID", ""),
        }
        for name in (row.get("Label", ""), row.get("altLabel", "")):
            if name.strip():
                lookup[name.strip().lower()] = nation
    return lookup


def match_nation_spatial_values(place_names, nation_lookup, key):
    """Return one field for each known country in a pipe-separated list of names."""
    values = [
        nation_lookup.get(name.strip().lower(), {}).get(key, "")
        for name in str(place_names or "").split("|")
    ]
    return "|".join(value for value in values if value)


def combine_bounding_boxes(bounding_boxes):
    """Return one bounding box around all boxes in a pipe-separated list."""
    boxes = [
        coordinates
        for coordinates in map(_bbox_coordinates, str(bounding_boxes or "").split("|"))
        if coordinates
    ]
    if not boxes:
        return ""

    west, south, east, north = zip(*boxes)
    return f"{min(west)},{min(south)},{max(east)},{max(north)}"


def load_plss_bbox_lookup(plss_csv_path, state_abbr):
    plss_lookup = {}
    if not state_abbr:
        return plss_lookup

    plss_df = pd.read_csv(plss_csv_path, encoding="utf-8", dtype=str).fillna("")
    state_df = plss_df[plss_df["STATEABBR"].str.upper() == state_abbr.upper()].copy()

    for _, row in state_df.iterrows():
        key = (
            row.get("Township", "").zfill(3),
            _normalize_space(row.get("Township Direction", "")).upper(),
            row.get("Range", "").zfill(3),
            _normalize_space(row.get("Range Direction", "")).upper(),
        )
        if not all(key):
            continue

        bbox = _normalize_bbox_string(row.get("Bounding Box", ""))
        if not bbox:
            continue

        existing_bbox = plss_lookup.get(key, "")
        plss_lookup[key] = _merge_bboxes(existing_bbox, bbox) if existing_bbox else bbox

    return plss_lookup


def match_plss_bbox(normalized_values, plss_lookup):
    if not plss_lookup:
        return {"has_plss": False, "bounding_box": ""}

    plss_key = _extract_plss_key(normalized_values)
    if not plss_key:
        return {"has_plss": False, "bounding_box": ""}

    return {
        "has_plss": True,
        "bounding_box": plss_lookup.get(plss_key, ""),
    }


def normalize_spatial_coverage(
    df,
    field_separators,
    state="",
    append_state="",
    default_when_blank="",
    replacements=None,
):
    """Rewrite place names as "State--Place" so they can match the lookup tables."""
    if df.empty or "Spatial Coverage" not in df.columns:
        return df

    def normalize(value):
        places = unique_values(
            place
            for raw_value in split_field_values(
                "Spatial Coverage", value, field_separators
            )
            for place in _normalize_spatial_value(raw_value, state, replacements or {})
        )
        if not places and default_when_blank:
            places = [default_when_blank]
        places = _append_spatial_state(places, append_state)
        return join_field_values("Spatial Coverage", places, field_separators)

    df["Spatial Coverage"] = df["Spatial Coverage"].apply(normalize)
    return df


def add_spatial_matches(
    df,
    field_separators,
    city_lookups,
    county_lookups,
    state_lookups,
    plss_lookup,
    use_geometry=True,
):
    """Fill blank Bounding Box, Geometry, and GeoNames from matched place names.

    Each of the city, county, and state lookups is the pair of tables returned by
    its load function.
    """
    if df.empty or "Spatial Coverage" not in df.columns:
        return df

    places = df["Spatial Coverage"].apply(
        lambda value: split_field_values("Spatial Coverage", value, field_separators)
    )
    city_matches = places.apply(
        lambda values: match_city_spatial(values, *city_lookups)
    )
    plss_matches = places.apply(
        lambda values: match_plss_bbox(values, plss_lookup)
    )
    county_matches = places.apply(
        lambda values: match_county_spatial(values, *county_lookups)
    )
    state_matches = places.apply(
        lambda values: match_state_spatial(values, *state_lookups)
    )

    existing_bboxes = df.get("Bounding Box", pd.Series([""] * len(df)))
    df["Bounding Box"] = [
        _normalize_space(existing_value)
        or plss_match.get("bounding_box", "")
        or city_match.get("bounding_box", "")
        or county_match.get("bounding_box", "")
        or state_match.get("bounding_box", "")
        for existing_value, city_match, county_match, plss_match, state_match in zip(
            existing_bboxes,
            city_matches,
            county_matches,
            plss_matches,
            state_matches,
        )
    ]

    existing_geometry = df.get("Geometry", pd.Series([""] * len(df)))
    df["Geometry"] = [
        _normalize_space(existing_value)
        or (
            city_match.get("geometry", "")
            or (
                ""
                if plss_match.get("has_plss")
                else county_match.get("geometry", "")
                or state_match.get("geometry", "")
            )
            if use_geometry
            else ""
        )
        for existing_value, city_match, county_match, plss_match, state_match in zip(
            existing_geometry,
            city_matches,
            county_matches,
            plss_matches,
            state_matches,
        )
    ]

    existing_geonames = df.get("GeoNames", pd.Series([""] * len(df)))
    df["GeoNames"] = [
        _normalize_space(existing_value)
        or city_match.get("geonames", "")
        or county_match.get("geonames", "")
        or state_match.get("geonames", "")
        for existing_value, city_match, county_match, state_match in zip(
            existing_geonames,
            city_matches,
            county_matches,
            state_matches,
        )
    ]

    return df


def _normalize_spatial_value(value, state, replacements):
    clean_value = _normalize_space(value)
    if not clean_value:
        return []

    parts = [
        part
        for raw_part in re.split(r"\s*--\s*", clean_value)
        if (part := replacements.get(raw_part, raw_part))
    ]
    if parts and parts[0].lower() == "united states":
        parts = parts[1:]

    if not parts:
        return []

    if len(parts) == 1:
        single_value = parts[0]
        if state and single_value.endswith(" County"):
            return [f"{state}--{single_value}"]
        return [single_value]

    parent_place = parts[0]
    child_parts = parts[1:]
    if child_parts[0].endswith("County") and len(child_parts) > 1:
        return [
            f"{parent_place}--{child_parts[0]}",
            f"{parent_place}--{'--'.join(child_parts[1:])}",
        ]

    return [f"{parent_place}--{'--'.join(child_parts)}"]


def _append_spatial_state(values, append_state):
    append_state = _normalize_space(append_state)
    if not append_state:
        return values

    normalized_values = unique_values(values)
    append_state_lower = append_state.lower()
    if any(value.lower() == append_state_lower for value in normalized_values):
        return normalized_values

    state_pattern = re.compile(rf"\b{re.escape(append_state_lower)}\b")
    if any(
        value.lower().startswith(f"{append_state_lower}--")
        or state_pattern.search(value.lower())
        for value in normalized_values
    ):
        normalized_values.append(append_state)

    return unique_values(normalized_values)


def _resolve_city_lookup_key(value, city_lookup, city_alias_lookup):
    spatial_key = _normalize_space(value)
    if not spatial_key:
        return ""

    if spatial_key in city_lookup:
        return spatial_key

    return city_alias_lookup.get(spatial_key, "")


def _resolve_county_lookup_key(value, county_lookup, county_alias_lookup):
    spatial_key = _normalize_space(value)
    if not spatial_key:
        return ""

    if spatial_key in county_lookup:
        return spatial_key

    return county_alias_lookup.get(spatial_key, "")


def _resolve_state_lookup_key(value, state_lookup, state_alias_lookup):
    spatial_key = _normalize_space(value)
    if not spatial_key:
        return ""

    if spatial_key in state_lookup:
        return spatial_key

    return state_alias_lookup.get(spatial_key, "")


def _extract_plss_key(normalized_values):
    values = normalized_values if isinstance(normalized_values, list) else [normalized_values]
    township_number = ""
    township_direction = ""
    range_number = ""
    range_direction = ""

    for value in values:
        clean_value = _normalize_space(value).lower()
        township_match = re.fullmatch(r"t(\d{1,3})([ns])", clean_value)
        if township_match:
            township_number = township_match.group(1).zfill(3)
            township_direction = township_match.group(2).upper()
            continue

        range_match = re.fullmatch(r"r(\d{1,3})([ew])", clean_value)
        if range_match:
            range_number = range_match.group(1).zfill(3)
            range_direction = range_match.group(2).upper()

    if not all([township_number, township_direction, range_number, range_direction]):
        return None

    return (
        township_number,
        township_direction,
        range_number,
        range_direction,
    )


def _normalize_bbox_string(value):
    clean_value = _normalize_space(value)
    if not clean_value:
        return ""

    parts = [_normalize_space(part) for part in clean_value.split(",")]
    if len(parts) != 4:
        return ""
    return ",".join(parts)


def _merge_bboxes(bbox_a, bbox_b):
    coords_a = _bbox_coordinates(bbox_a)
    coords_b = _bbox_coordinates(bbox_b)
    if not coords_a:
        return bbox_b
    if not coords_b:
        return bbox_a

    west = min(coords_a[0], coords_b[0])
    south = min(coords_a[1], coords_b[1])
    east = max(coords_a[2], coords_b[2])
    north = max(coords_a[3], coords_b[3])
    return f"{west},{south},{east},{north}"


def _bbox_coordinates(value):
    parts = _normalize_bbox_string(value).split(",")
    if len(parts) != 4:
        return None

    try:
        return [float(part) for part in parts]
    except ValueError:
        return None


def _normalize_space(value):
    return re.sub(r"\s+", " ", str(value or "")).strip()
