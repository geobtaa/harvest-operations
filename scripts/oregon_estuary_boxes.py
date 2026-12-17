#!/usr/bin/env python3
"""Apply approximate estuary boxes from the retained OCMP/PMEP boundary snapshot.

Run from the repository root after scripts/download_oregon_estuary_extents.py.
This uses place extents, not verified historical map footprints. Source polygons
include current and historical tidal wetlands and were simplified by the host.
"""

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import sys
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from utils.geometry_repair import repair_geometry_fields
from utils.validation import geometry_validation_error


SOURCE = "https://services2.arcgis.com/Uq9r85Potqm3MfRV/ArcGIS/rest/services/biosds2872_fpu/FeatureServer/0"

# Explicit identity crosswalk; no fuzzy matching or title-derived locations.
ESTUARIES = {
    2052: ("Alsea Bay", ["9881895", "5711125"]),
    2085: ("Chetco River", ["9881897"]),
    2065: ("Coos Bay", ["9881898"]),
    2067: ("Coquille River", ["9881899"]),
    2034: ("Necanicum River", ["9881900"]),
    2036: ("Nehalem River", ["9881901", "5742565"]),
    2042: ("Nestucca Bay", ["9881902", "5742664"]),
    2040: ("Netarts Bay", ["9881903"]),
    2079: ("Rogue River", ["9881906"]),
    2045: ("Salmon River", ["9881907"]),
    2041: ("Sand Lake", ["9881908"]),
    2047: ("Siletz Bay", ["9881909", "5751911"]),
    2060: ("Siuslaw River", ["9881910"]),
    2039: ("Tillamook Bay", ["9881911"]),
    2063: ("Umpqua River", ["9881912"]),
    2050: ("Yaquina Bay", ["9881914"]),
}
BY_GEONAMES = {uri_id: estuary_id for estuary_id, (_, ids) in ESTUARIES.items() for uri_id in ids}


def outward_box(bounds):
    """Round away from the boundary so the box still contains the polygons."""
    west, south, east, north = bounds
    if not all(math.isfinite(v) for v in bounds) or not (-125 < west < east < -123 and 41 < south < north < 47):
        raise ValueError(f"Not a plausible Oregon coastal extent: {bounds}")
    return (math.floor(west * 1000) / 1000, math.floor(south * 1000) / 1000,
            math.ceil(east * 1000) / 1000, math.ceil(north * 1000) / 1000)


def load_bounds(folder):
    folder = Path(folder)
    manifest = json.loads((folder / "manifest.json").read_text())
    required = {"attributes.json", "object-ids.json", "layer.json", "service.json"}
    required.update(f"extent-{estuary_id}.json" for estuary_id in ESTUARIES)
    if not required.issubset({item["file"] for item in manifest}):
        raise ValueError("Boundary snapshot manifest is incomplete.")
    for item in manifest:
        if hashlib.sha256((folder / item["file"]).read_bytes()).hexdigest() != item["sha256"]:
            raise ValueError(f"Snapshot checksum mismatch: {item['file']}")
    data = json.loads((folder / "attributes.json").read_text())
    expected = json.loads((folder / "object-ids.json").read_text())["objectIds"]
    features = data["features"]
    actual = [f["attributes"]["OBJECTID"] for f in features]
    if data.get("exceededTransferLimit") or len(actual) != len(set(actual)) or set(actual) != set(expected):
        raise ValueError("Boundary snapshot is incomplete or has duplicate features.")
    groups = {}
    for feature in features:
        attr = feature["attributes"]
        estuary_id = attr["PMEP_EstuaryID"]
        if estuary_id not in ESTUARIES or attr["Estuary_Name"] != ESTUARIES[estuary_id][0]:
            raise ValueError(f"Unrecognized estuary identity: {attr}")
        if attr["Data_Source"] != "OCMP" or attr["Extent_Type"] != "approximate extent of tidal wetlands":
            raise ValueError(f"Unexpected boundary source or extent type: {attr}")
        groups.setdefault(estuary_id, []).append(attr["OBJECTID"])
    if set(groups) != set(ESTUARIES):
        raise ValueError("Boundary snapshot does not cover all 16 expected estuaries.")
    boxes = {}
    for estuary_id, object_ids in groups.items():
        extent = json.loads((folder / f"extent-{estuary_id}.json").read_text())["extent"]
        if extent["spatialReference"].get("latestWkid", extent["spatialReference"].get("wkid")) != 4326:
            raise ValueError("Extent must be in WGS84.")
        bounds = tuple(extent[key] for key in ["xmin", "ymin", "xmax", "ymax"])
        boxes[estuary_id] = (outward_box(bounds), sorted(object_ids))
    receipt = {"retrieved_at": max(item["retrieved_at"] for item in manifest),
               "sha256": hashlib.sha256((folder / "manifest.json").read_bytes()).hexdigest()}
    return boxes, receipt


def apply_boxes(rows, boxes, receipt):
    results, audit = [], []
    for original in rows:
        row = dict(original)
        uris = list(dict.fromkeys(v.strip() for v in row["GeoNames"].split("|") if v.strip()))
        estuary_id = None
        if len(uris) == 1:
            uri = urlsplit(uris[0])
            if uri.hostname in {"sws.geonames.org", "www.geonames.org", "geonames.org"}:
                estuary_id = BY_GEONAMES.get(uri.path.strip("/"))
        status = "unchanged"
        note = "No approved estuary match; existing spatial fields retained."
        object_ids = []
        if estuary_id is not None:
            (west, south, east, north), object_ids = boxes[estuary_id]
            bbox = ",".join(f"{value:.3f}" for value in (west, south, east, north))
            row["Bounding Box"] = bbox
            row["Geometry"] = repair_geometry_fields(bbox, "").geometry
            row["Centroid"] = f"{(south + north) / 2:.6f},{(west + east) / 2:.6f}"
            error = geometry_validation_error(row["Bounding Box"], row["Geometry"])
            if error:
                raise ValueError(error)
            status = "updated"
            note = "Approximate named-estuary extent from simplified current/historical tidal-wetland polygons; not a verified map footprint."
        else:
            repaired = repair_geometry_fields(row["Bounding Box"], row["Geometry"])
            if repaired.action == "replace_rectangle_with_envelope":
                row["Geometry"] = repaired.geometry
                status = "geometry normalized"
                note = "Existing box and centroid retained; rectangular polygon replaced by envelope using stored bounding-box coordinates."
        results.append(row)
        entry = {"ID": row["ID"], "Title": row["Title"], "Spatial Coverage": row["Spatial Coverage"],
                 "GeoNames": row["GeoNames"], "Status": status,
                 "Estuary": ESTUARIES[estuary_id][0] if estuary_id else "",
                 "PMEP Estuary ID": estuary_id or "", "Source Feature IDs": "|".join(map(str, object_ids)),
                 "Source URL": SOURCE if estuary_id else "", "Source Agency": "OCMP via PMEP" if estuary_id else "",
                 "Retrieved At": receipt["retrieved_at"] if estuary_id else "",
                 "Source Snapshot SHA256": receipt["sha256"] if estuary_id else "", "Note": note}
        for field in ["Bounding Box", "Geometry", "Centroid"]:
            entry["Previous " + field] = original[field]
            entry["New " + field] = row[field]
        audit.append(entry)
    return results, audit


def write_csv(path, fields, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with Path(path).open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="outputs/oregon-maps-place-names.csv")
    parser.add_argument("--boundaries", default="inputs/oregon-estuary-extents")
    parser.add_argument("--output", default="outputs/oregon-maps-place-names-and-boxes.csv")
    parser.add_argument("--review", default="outputs/oregon-maps-boxes-review.csv")
    args = parser.parse_args()
    if len({Path(p).resolve() for p in [args.input, args.output, args.review]}) != 3:
        parser.error("Input, output, and review files must be distinct.")
    with Path(args.input).open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        fields, rows = reader.fieldnames, list(reader)
    if not rows or len({r["ID"] for r in rows}) != len(rows) or any(not r["ID"] for r in rows):
        raise ValueError("Expected nonempty records with unique IDs.")
    boxes, receipt = load_bounds(args.boundaries)
    results, audit = apply_boxes(rows, boxes, receipt)
    write_csv(args.output, fields, results)
    write_csv(args.review, list(audit[0]), audit)
    print(f"Records: {len(rows)}; updated boxes: {sum(r['Status'] == 'updated' for r in audit)}")
    print(f"Unchanged boxes with normalized geometry: {sum(r['Status'] == 'geometry normalized' for r in audit)}")
    print(f"Metadata: {args.output}\nReview: {args.review}")


if __name__ == "__main__":
    main()
