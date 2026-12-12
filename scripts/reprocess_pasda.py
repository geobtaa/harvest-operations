"""Regenerate title/place fields in a saved PASDA upload batch, entirely offline."""

import argparse
import csv
import json
import shutil
from collections import Counter
from datetime import date
from pathlib import Path

import pandas as pd
import yaml

from harvesters.pasda import (
    build_pasda_county_lookup,
    build_pasda_series_review_records,
    clean_text,
    load_pasda_metadata_registry,
    load_pasda_normalized_registry,
    pasda_alternative_title,
    pasda_record_id_from_source,
    pasda_series_context_by_record_id,
    pasda_spatial_coverage_value,
    pasda_title,
    pasda_title_with_series_date,
)


REPROCESSED_FIELDS = ("Title", "Alternative Title", "Spatial Coverage")


def read_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        return reader.fieldnames or [], list(reader)


def reprocess_pasda_batch(config, harvest_date, output_dir=None):
    """Reuse source metadata and exported rows without fetching or writing registries."""
    if date.fromisoformat(harvest_date).isoformat() != harvest_date:
        raise ValueError("Harvest date must use YYYY-MM-DD")
    source_dir = Path(config["output_dir"]) / "upload"
    destination = (
        Path(output_dir)
        if output_dir
        else Path(config["output_dir"]) / "reprocessed" / harvest_date
    )
    registry = load_pasda_metadata_registry(config["metadata_registry_path"])
    normalized = load_pasda_normalized_registry(config["normalized_registry_path"])
    records_by_id = {}
    snapshot = []
    for filename, record in normalized.items():
        if registry.get(filename, {}).get("last_seen") != harvest_date:
            continue
        public_id = pasda_record_id_from_source(record.get("source_record_id", ""))
        records_by_id.setdefault(public_id, []).append(record)
        snapshot.append(record)
    if not records_by_id:
        raise ValueError(
            f"No saved normalized metadata matches harvest date {harvest_date}"
        )

    # Use the complete saved harvest for series dates, not just the delta batch.
    contexts = pasda_series_context_by_record_id(
        build_pasda_series_review_records(snapshot)
    )
    counties_path = config.get(
        "spatial_counties_csv", "reference_data/spatial_counties.csv"
    )
    county_lookup = build_pasda_county_lookup(pd.read_csv(counties_path, dtype=str))
    batches = []
    distributions = []
    seen = set()
    review = []
    counts = Counter()
    for kind in ("new", "changed"):
        source = source_dir / f"{harvest_date}_pasda_aardvark_{kind}.csv"
        if not source.is_file():
            continue
        target = destination / "upload" / source.name
        if source.resolve() == target.resolve():
            raise ValueError(
                "Reprocessing output must be separate from the original batch"
            )
        fields, rows = read_csv(source)
        if not {"ID", *REPROCESSED_FIELDS}.issubset(fields):
            raise ValueError(f"Missing required metadata columns in {source}")
        updated_rows = []
        for row in rows:
            public_id = row["ID"]
            if public_id in seen:
                raise ValueError(f"Duplicate ID in saved upload batch: {public_id}")
            seen.add(public_id)
            candidates = records_by_id.get(public_id, [])
            if not candidates:
                raise ValueError(f"No {harvest_date} source metadata for {public_id}")
            if len(candidates) != 1:
                raise ValueError(
                    f"Ambiguous source metadata for selected ID {public_id}"
                )
            record = candidates[0]
            entry = registry[record["metadata_filename"]]
            source_hash = clean_text(record.get("xml_sha256", ""))
            if not source_hash or source_hash != clean_text(
                entry.get("xml_sha256", "")
            ):
                raise ValueError(f"Saved metadata registries disagree for {public_id}")
            updated = dict(row)
            updated.update(
                {
                    "Title": pasda_title_with_series_date(
                        pasda_title(record, county_lookup=county_lookup),
                        record,
                        contexts.get(record.get("source_record_id", ""), {}),
                    ),
                    "Alternative Title": pasda_alternative_title(
                        record, clean_text(record.get("title", ""))
                    ),
                    "Spatial Coverage": pasda_spatial_coverage_value(
                        record, county_lookup
                    ),
                }
            )
            changed = [
                field for field in REPROCESSED_FIELDS if row[field] != updated[field]
            ]
            counts.update(changed)
            counts["modified_records"] += bool(changed)
            review.append(
                {
                    "ID": public_id,
                    "batch": kind,
                    "changed_fields": "|".join(changed),
                    **{f"Previous {field}": row[field] for field in REPROCESSED_FIELDS},
                    **{field: updated[field] for field in REPROCESSED_FIELDS},
                }
            )
            updated_rows.append(updated)
        batches.append((kind, target, fields, updated_rows))
        distribution = source_dir / f"{harvest_date}_pasda_distributions_{kind}.csv"
        if distribution.is_file():
            distributions.append(distribution)
    if not batches:
        raise ValueError(
            f"No saved upload CSVs found for {harvest_date} in {source_dir}"
        )

    # Complete validation before writing any regenerated files.
    files = {}
    for kind, target, fields, rows in batches:
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        files[f"{kind}_primary_csv"] = str(target)
        counts[f"{kind}_records"] = len(rows)
    for source in distributions:
        target = destination / "upload" / source.name
        shutil.copyfile(source, target)
        files[source.stem] = str(target)
    review_path = (
        destination
        / "reports"
        / f"{harvest_date}_pasda_metadata_reprocessing_review.csv"
    )
    review_path.parent.mkdir(parents=True, exist_ok=True)
    with review_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=list(review[0]) if review else ["ID", "batch", "changed_fields"],
        )
        writer.writeheader()
        writer.writerows(review)
    summary = {
        "harvest_date": harvest_date,
        "counts": dict(counts),
        "files": files,
        "review_csv": str(review_path),
    }
    summary_path = (
        destination
        / "reports"
        / f"{harvest_date}_pasda_metadata_reprocessing_summary.json"
    )
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config/pasda.yaml")
    parser.add_argument("--harvest-date", required=True)
    parser.add_argument(
        "--output-dir",
        help="Separate destination; defaults to outputs/pasda/reprocessed/DATE",
    )
    args = parser.parse_args()
    config = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))
    summary = reprocess_pasda_batch(config, args.harvest_date, args.output_dir)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
