#!/usr/bin/env python3
"""Apply cached GeoNames place names to an Oregon export, with a review CSV.

Run from the repository root. No network access is needed. Only Spatial
Coverage changes, plus removal of publication-place URIs from four reviewed
records. Other ambiguous or excluded places retain their existing values.
"""

import argparse
import csv
from pathlib import Path
from urllib.parse import urlsplit


# Operator-approved publication-place removals, limited to the reviewed records.
PUBLICATION_PLACES = {
    "oredig-m326m3181": {"4887398", "5128581"},
    "oredig-1r66j282n": {"4887398", "5128581"},
    "oredig-td96k408c": {"4887398"},
    "oredig-x059c8848": {"4887398"},
}
APPROVED_COVERAGE = {
    "oredig-td96k408c": ["5744337", "5815135"],
    "oredig-x059c8848": ["5744337", "5815135"],
}


def read_csv(path):
    with Path(path).open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        fields = reader.fieldnames
        rows = list(reader)
    if not fields or len(fields) != len(set(fields)):
        raise ValueError(f"Missing or duplicate columns: {path}")
    return fields, rows


def geonames_id(uri):
    parsed = urlsplit(uri.strip())
    value = parsed.path.strip("/")
    if parsed.hostname not in {"sws.geonames.org", "www.geonames.org", "geonames.org"} or not value.isdigit():
        raise ValueError(f"Unexpected GeoNames URI: {uri}")
    return value


def write_csv(path, fields, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="inputs/oregon-maps-all.csv")
    parser.add_argument("--lookup", default="outputs/oregon-maps-geonames-lookup.csv")
    parser.add_argument("--output", default="outputs/oregon-maps-place-names.csv")
    parser.add_argument("--review", default="outputs/oregon-maps-place-names-review.csv")
    parser.add_argument("--exclude-geonames-id", action="append", default=["5749213"],
                        help="Retain existing coverage for this ID; repeat as needed. "
                             "The mismatched Rogue River town ID 5749213 is excluded by default.")
    args = parser.parse_args()
    paths = [Path(p).resolve() for p in [args.input, args.lookup, args.output, args.review]]
    if len(set(paths)) != len(paths):
        parser.error("Input, lookup, output, and review paths must be distinct.")
    fields, rows = read_csv(args.input)
    _, lookup_rows = read_csv(args.lookup)
    lookup = {row["geonames_id"]: row for row in lookup_rows}
    if len(lookup) != len(lookup_rows):
        raise ValueError("Duplicate GeoNames IDs in lookup.")
    if not {"ID", "Title", "GeoNames", "Spatial Coverage"}.issubset(fields):
        raise ValueError("Input lacks required fields.")
    ids = [row["ID"] for row in rows]
    if any(not value for value in ids) or len(set(ids)) != len(ids):
        raise ValueError("Input IDs must be nonblank and unique.")
    audit = []
    for row in rows:
        before = row["Spatial Coverage"]
        original_geonames = row["GeoNames"]
        places = list(dict.fromkeys(geonames_id(uri) for uri in row["GeoNames"].split("|") if uri.strip()))
        labels = [lookup.get(place, {}).get("place_name", "") for place in places]
        publication_places = PUBLICATION_PLACES.get(row["ID"], set())
        coverage = APPROVED_COVERAGE.get(row["ID"], ["5744337"])
        reviewed = bool(publication_places) and set(places) == publication_places | set(coverage)
        if reviewed:
            row["GeoNames"] = "|".join(f"https://sws.geonames.org/{place}/" for place in coverage)
            places = coverage
        status = "unchanged"
        reason = "Existing Oregon coverage retained; URI alone gives no finer place."
        if len(places) != 1:
            status = "needs review"
            reason = "Multiple or missing places; distinguish map coverage from publication locations."
        elif places[0] in args.exclude_geonames_id:
            status = "needs review"
            reason = "Excluded GeoNames ID; verify that it identifies the place covered by this map."
        elif not labels[0]:
            status = "needs review"
            reason = "No resolved place name in lookup."
        elif places[0] != "5744337":
            place = lookup[places[0]]
            name = place["place_name"]
            state = place["admin_name"]
            row["Spatial Coverage"] = f"{state}--{name}" if state and state != name else name
            status = "updated" if row["Spatial Coverage"] != before else "unchanged"
            reason = "Used cached GeoNames name, qualified by state where available; coverage extent not verified."
        if reviewed:
            row["Spatial Coverage"] = "|".join(lookup[place]["place_name"] for place in coverage)
            status = "reviewed"
            reason = "Operator approved removing publication-place URIs; retained map coverage: " + row["Spatial Coverage"] + "."
        audit.append({"ID": row["ID"], "Title": row["Title"], "GeoNames": original_geonames,
                      "New GeoNames": row["GeoNames"],
                      "GeoNames Names": "|".join(labels), "Previous Spatial Coverage": before,
                      "New Spatial Coverage": row["Spatial Coverage"], "Status": status, "Reason": reason})
    write_csv(args.output, fields, rows)
    write_csv(args.review, list(audit[0]), audit)
    for status in ["updated", "unchanged", "reviewed", "needs review"]:
        print(f"{status}: {sum(row['Status'] == status for row in audit)}")
    print(f"Metadata: {args.output}\nReview: {args.review}")


if __name__ == "__main__":
    main()
