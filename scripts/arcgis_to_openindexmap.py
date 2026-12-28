#!/usr/bin/env python3
"""Convert a point ArcGIS imagery index to OpenIndexMaps 1.0.0; metadata only.

Run from the repository root. See scripts/arcgis_to_openindexmap.md.
Uses only the Python standard library; never requests photograph URLs.
"""

import argparse
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timezone
import json
import math
from pathlib import Path
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / "config/isgs_openindexmap.json"
SPECIFICATION = "https://openindexmaps.org/specification/1.0.0"
MISSING = {"", "na", "n/a", "null", "none", "unknown", "no file", "not scanned"}


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                    encoding="utf-8")


def request_json(url, params, attempts=3):
    """Retry transient HTTP failures; surface ArcGIS errors even on HTTP 200."""
    request = Request(url + "?" + urlencode(params), headers={
        "User-Agent": "ArcGIS-OpenIndexMaps-converter/1.0", "Accept": "application/json"})
    for attempt in range(attempts):
        try:
            with urlopen(request, timeout=90) as response:
                data = json.load(response)
            if "error" in data:
                raise ValueError(f"ArcGIS error: {data['error']}")
            return data
        except (URLError, TimeoutError) as error:
            if isinstance(error, HTTPError) and error.code < 500 and error.code != 429:
                raise
            if attempt == attempts - 1:
                raise
            time.sleep(2 ** attempt)


def fetch_layer(service_url, batch_size=200):
    """Snapshot IDs, then fetch bounded batches (no offset pagination omissions).

    Every batch must return exactly its requested IDs. Recheck count and ID set
    afterwards to detect concurrent insertions/deletions. Attribute edits during
    a run cannot be detected without service support for a historic snapshot.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    service_url = service_url.rstrip("/")
    metadata = request_json(service_url, {"f": "json"})
    if metadata.get("geometryType") != "esriGeometryPoint":
        raise ValueError("This converter expects photo-center Point layers")
    query = service_url + "/query"
    common = {"f": "json", "where": "1=1"}
    count = request_json(query, {**common, "returnCountOnly": "true"})["count"]
    snapshot = request_json(query, {**common, "returnIdsOnly": "true"})
    ids = sorted(snapshot.get("objectIds") or [])
    oid = snapshot["objectIdFieldName"]
    if len(ids) != count or len(set(ids)) != count:
        raise ValueError("Service count and ID snapshot differ")
    size = min(batch_size, metadata.get("maxRecordCount", batch_size))
    features = []

    def fetch_batch(batch):
        page = request_json(query, {
            "f": "geojson", "objectIds": ",".join(map(str, batch)),
            "outFields": "*", "returnGeometry": "true", "outSR": "4326",
            "returnZ": "false", "returnM": "false",
        })
        if page.get("exceededTransferLimit"):
            if len(batch) == 1:
                raise ValueError("Service truncated a single-feature response")
            mid = len(batch) // 2
            return fetch_batch(batch[:mid]) + fetch_batch(batch[mid:])
        if page.get("type") != "FeatureCollection":
            raise ValueError("Service did not return GeoJSON")
        rows = page["features"]
        actual = [f["properties"][oid] for f in rows]
        if len(actual) != len(batch) or set(actual) != set(batch):
            raise ValueError("Incomplete or duplicate IDs in GeoJSON batch")
        return sorted(rows, key=lambda f: f["properties"][oid])

    for offset in range(0, count, size):
        features.extend(fetch_batch(ids[offset:offset + size]))
    end_count = request_json(query, {**common, "returnCountOnly": "true"})["count"]
    end_ids = request_json(query, {**common, "returnIdsOnly": "true"})
    if end_count != count or set(end_ids.get("objectIds") or []) != set(ids):
        raise ValueError("Service changed during retrieval; rerun")
    return {"type": "FeatureCollection", "features": features}, metadata, count


def clean_text(value):
    if value is None:
        return None
    text = str(value).strip()
    return None if text.lower() in MISSING else text


def normalize_date(value):
    """Return ISO/EDTF-compatible precision without inventing unknown days.

    The source's 1927090? means September with an unresolved day. Use 1927-09;
    retain the exact source date separately. Invalid/unknown dates are omitted.
    """
    text = clean_text(value)
    if text is None:
        return None
    if re.fullmatch(r"\d{8}", text):
        try:
            return datetime.strptime(text, "%Y%m%d").date().isoformat()
        except ValueError:
            return None
    if re.fullmatch(r"\d{6}[0-9?Xx]{2}", text) and re.search(r"[?Xx]", text):
        text = text[:4] + "-" + text[4:6]
    try:
        if re.fullmatch(r"\d{4}", text):
            date(int(text), 1, 1)
        elif re.fullmatch(r"\d{4}-\d{2}", text):
            date.fromisoformat(text + "-01")
        elif re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
            date.fromisoformat(text)
        else:
            return None
    except ValueError:
        return None
    return text


def valid_url(value):
    text = clean_text(value)
    if not text or any(c.isspace() for c in text):
        return None
    parsed = urlsplit(text)
    return text if parsed.scheme in {"https", "http"} and parsed.netloc else None


def convert_collection(original, config):
    """Emit standardized properties only; keep raw attributes in the source file."""
    result = {"type": "FeatureCollection", "features": []}
    for source in original["features"]:
        feature = deepcopy(source)
        raw = source["properties"]
        props = {}
        notes = []
        for target, field in config["field_crosswalk"].items():
            value = raw.get(field)
            if target in config.get("date_properties", ["date"]):
                normalized = normalize_date(value)
                if value is not None and (normalized is None or len(normalized) < 10):
                    if str(value).strip():
                        notes.append(f"Original {field}: {str(value).strip()}")
                value = normalized
            elif target == "location":
                pool = clean_text(value)
                value = [config["location_name"]]
                if pool:
                    value.append(config["pool_template"].format(value=pool))
            elif target in config.get("url_properties", []):
                value = valid_url(value)
            else:
                value = clean_text(value)
            if value is not None:
                props[target] = value
        props.update(config.get("constant_properties", {}))
        elevation = clean_text(raw.get(config["elevation_field"]))
        if elevation:
            notes.append(f"Flight elevation (source {config['elevation_field']}): {elevation} (units unspecified)")
        if props.get("note"):
            notes.append(props.pop("note"))
        scan = str(raw.get(config["scan_field"], "")).strip().upper()
        online = {str(v).upper() for v in config["online_values"]}
        offline = {str(v).upper() for v in config["offline_values"]}
        if scan not in online:
            props.pop("digHold", None)
            props.pop("download", None)
            props.pop("thumbUrl", None)
            notes.append("Not digitized / not available online (source scan flag)."
                         if scan in offline else "Digitization status unknown (source scan flag).")
        # Collection codes alone are not evidence of current physical holdings.
        physical = config.get("confirmed_physical_sources", {}).get(
            str(raw.get(config["physical_source_field"], "")).strip())
        if clean_text(physical):
            props["physHold"] = physical.strip()
        if props.get("digHold") or props.get("download") or props.get("physHold"):
            props["available"] = True
        if notes:
            props["note"] = " | ".join(notes)
        feature["properties"] = {k: v for k, v in props.items()
                                 if v is not None and v != [] and v != ""
                                 and (not isinstance(v, str) or v.strip())}
        result["features"].append(feature)
    return result


# Element names and native types transcribed from specification 1.0.0 Tables 1–4.
OIM_STRINGS = set("""label labelAlt labelAlt2 datePub date scale color title titleAlt
    dateSurvey datePhoto dateReprnt overprint edition publisher overlays projection
    lcCallNo contInterv bathInterv primeMer bands rectificn rollNo inst sheetId physHold
    digHold instCallNo recId download websiteUrl thumbUrl iiifUrl fileName note""".split())
OIM_BOOLEANS = {"photomos", "available", "contLines", "bathLines"}
OIM_NUMBERS = {"west", "east", "north", "south"}


def validate_properties(props):
    for key, value in props.items():
        if key in OIM_STRINGS:
            valid = isinstance(value, str) and bool(value.strip())
        elif key in OIM_BOOLEANS:
            valid = type(value) is bool
        elif key in OIM_NUMBERS:
            valid = type(value) in (int, float) and math.isfinite(value)
        elif key == "location":
            valid = (isinstance(value, list) and bool(value)
                     and all(isinstance(v, str) and v.strip() for v in value))
        else:
            raise ValueError(f"Nonstandard OpenIndexMaps property: {key}")
        if not valid:
            raise ValueError(f"Invalid OpenIndexMaps type or empty value: {key}")


def validate_collection(collection, original, expected_count, config):
    """Validate the supported Point GeoJSON profile and OIM property types."""
    if collection.get("type") != "FeatureCollection" or "crs" in collection:
        raise ValueError("Expected RFC 7946 FeatureCollection without legacy CRS")
    features = collection["features"]
    if len(features) != expected_count or len(original["features"]) != expected_count:
        raise ValueError("Feature count differs from service")
    identifiers = []
    for feature, source in zip(features, original["features"]):
        if feature.get("type") != "Feature" or not isinstance(feature.get("properties"), dict):
            raise ValueError("Invalid GeoJSON Feature")
        if feature.get("id") != source.get("id") or feature["geometry"] != source["geometry"]:
            raise ValueError("Feature identity or geometry changed")
        geometry = feature["geometry"]
        coords = geometry.get("coordinates", [])
        if geometry.get("type") != "Point" or len(coords) != 2:
            raise ValueError("Expected a two-dimensional photo-center Point")
        if any(type(v) not in (int, float) or not math.isfinite(v) for v in coords):
            raise ValueError("Non-finite or non-numeric coordinate")
        if not (-180 <= coords[0] <= 180 and -90 <= coords[1] <= 90):
            raise ValueError("Coordinate outside EPSG:4326 bounds")
        props = feature["properties"]
        identifiers.append(props.get(config["id_field"], feature.get("id")))
        validate_properties(props)
        for key in set(config["url_properties"] + ["download"]) & props.keys():
            if not valid_url(props[key]):
                raise ValueError(f"Invalid URL in {key}")
        for key in set(config.get("date_properties", ["date"])) & props.keys():
            if normalize_date(props[key]) != props[key]:
                raise ValueError(f"Invalid normalized date in {key}")
    if None in identifiers or len(set(identifiers)) != len(identifiers):
        raise ValueError("Missing or duplicate feature identifiers")
    json.dumps(collection, allow_nan=False)


def inspect_example(path):
    example = read_json(path)
    properties = sorted({k for f in example["features"] for k in f["properties"]})
    return {"path": str(path), "feature_count": len(example["features"]),
            "properties": properties,
            "uses_oim_labels": "label" in properties,
            "comment": "Raw attributes retained only in separate source file."}


def manual_review(original, config):
    """Report original values with feature IDs so review is actionable."""
    issues = []
    for f in original["features"]:
        raw = f["properties"]
        reasons = []
        date_value = raw.get(config["field_crosswalk"]["date"])
        normalized = normalize_date(date_value)
        if normalized is None or len(normalized) < 10:
            reasons.append(f"Incomplete/uncertain/unknown acquisition date: {date_value}")
        physical = str(raw.get(config["physical_source_field"], "")).strip()
        if physical not in config.get("confirmed_physical_sources", {}):
            reasons.append(f"Physical holdings not confirmed by source code: {physical}")
        note = clean_text(raw.get(config["field_crosswalk"]["note"]))
        if note:
            reasons.append(f"Review source note: {note}")
        if reasons:
            issues.append({"feature_id": f.get("id"), "label": raw.get("EXPOSURE"),
                           "reasons": reasons})
    return {"features": issues,
            "flight_elevation_units": "Not specified in source field; no units inferred.",
            "physical_source_values": dict(Counter(
                str(f["properties"].get(config["physical_source_field"]))
                for f in original["features"]))}


def summarize(original, result, count, metadata, config):
    raw = [f["properties"] for f in original["features"]]
    props = [f["properties"] for f in result["features"]]
    return {
        "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
        "service_url": config["service_url"], "specification": SPECIFICATION,
        "attribution": metadata.get("copyrightText"),
        "service_feature_count": count, "original_feature_count": len(raw),
        "output_feature_count": len(props),
        "validation": {"passed": True, "all_geometries_unchanged": True,
                       "unique_ids": True, "coordinate_system": "EPSG:4326"},
        "scan_values": dict(Counter(str(p.get(config["scan_field"])) for p in raw)),
        "digitized": sum(str(p.get(config["scan_field"], "")).strip().upper() in config["online_values"] for p in raw),
        "not_digitized": sum(str(p.get(config["scan_field"], "")).strip().upper() in config["offline_values"] for p in raw),
        "digitization_unknown": sum(str(p.get(config["scan_field"], "")).strip().upper() not in config["online_values"] + config["offline_values"] for p in raw),
        "download_links": {k: sum(bool(p.get(k)) for p in props)
                           for k in ["digHold", "download"]},
        "source_link_counts": {field: sum(valid_url(p.get(field)) is not None for p in raw)
                               for field in config["download_fields"]},
        "missing_source_attributes": {k: sum(clean_text(p.get(k)) is None for p in raw)
                                      for k in sorted({k for p in raw for k in p})},
        "missing_mapped_attributes": {k: sum(k not in p for p in props)
                                      for k in config["field_crosswalk"]},
        "date_normalization": {
            key: {
                "source_values": dict(Counter(str(p.get(config["field_crosswalk"][key]))
                                              for p in raw)),
                "normalized_values": dict(Counter(p.get(key, "omitted") for p in props)),
            }
            for key in config.get("date_properties", ["date"])
            if key in config["field_crosswalk"]
        },
        "resulting_properties": dict(Counter(k for p in props for k in p)),
        "unmapped_source_attributes": sorted(
            {k for p in raw for k in p} - set(config["field_crosswalk"].values())
            - {config["scan_field"], config["elevation_field"], config["physical_source_field"]}),
        "manual_review": manual_review(original, config),
        "notes": [
            "Point geometry retained by request; OIM recommends photo-extent polygons.",
            "available=true establishes digital holdings; omitted for unscanned frames, whose physical holdings are unknown.",
            "Uncertain days reduced to month precision; original notation retained in note and source file.",
            "URL availability means a source-supplied valid HTTP(S) URL, not verified remote availability.",
            "No aerial photographs requested or copied.",
        ],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--service-url", help="Override configured ArcGIS layer URL")
    parser.add_argument("--output", type=Path, help="Override configured output path")
    parser.add_argument("--example", type=Path, help="Inspect an example's property conventions")
    args = parser.parse_args(argv)
    config = read_json(args.config)
    if args.service_url:
        config["service_url"] = args.service_url
    output = args.output or Path(config["output"])
    original_path = output.with_suffix(".original.geojson")
    metadata_path = output.with_suffix(".service.json")
    summary_path = output.with_suffix(".summary.json")
    original, metadata, count = fetch_layer(config["service_url"], config.get("batch_size", 200))
    # Save all original attributes and returned geometries before any transformation.
    write_json(original_path, original)
    write_json(metadata_path, metadata)
    available_fields = {f["name"] for f in metadata["fields"]}
    required = set(config["field_crosswalk"].values()) | {config["scan_field"], config["id_field"], config["elevation_field"], config["physical_source_field"]}
    if missing := required - available_fields:
        raise ValueError(f"Configured fields absent from service: {sorted(missing)}")
    result = convert_collection(original, config)
    validate_collection(result, original, count, config)
    write_json(output, result)
    # Validate serialized output too, rather than only the in-memory representation.
    validate_collection(read_json(output), read_json(original_path), count, config)
    summary = summarize(original, result, count, metadata, config)
    example = args.example or (Path(config["example"]) if config.get("example") else None)
    if example:
        summary["example_inspection"] = inspect_example(example)
    write_json(summary_path, summary)
    print(json.dumps({"output": str(output), "original": str(original_path),
                      "summary": str(summary_path), "features": count,
                      "digitized": summary["digitized"],
                      "not_digitized": summary["not_digitized"],
                      "download_links": summary["download_links"],
                      "validation": "passed"}, indent=2))


if __name__ == "__main__":
    main()
