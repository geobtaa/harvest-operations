"""Compare the saved PASDA registry with S3 without harvesting or uploading."""

import argparse
import csv
from pathlib import Path

import yaml

from utils.s3_xml import write_s3_comparison


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config/pasda.yaml")
    parser.add_argument("--profile", help="AWS profile for this run; overrides YAML")
    args = parser.parse_args()
    config = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))
    if args.profile:
        config["s3_profile"] = args.profile
    with Path(config["metadata_registry_path"]).open(
        newline="", encoding="utf-8"
    ) as handle:
        records = list(csv.DictReader(handle))
    if not records:
        parser.error("The metadata registry is empty; run the PASDA harvester first")
    results = write_s3_comparison(
        records, config, Path(config["output_dir"]) / "reports"
    )
    print(f"Read-only S3 comparison written: {results['s3_comparison_csv']}")
    return 1 if results["s3_comparison_counts"]["error"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
