"""Preview or upload missing PASDA XMLs from an S3 comparison report."""

import argparse
import csv
from collections import Counter
from pathlib import Path

import yaml

from utils.s3_xml import UPLOAD_REPORT_FIELDS, build_s3_client, upload_xml_to_s3


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config/pasda.yaml")
    parser.add_argument("--profile", help="AWS profile for this run; overrides YAML")
    parser.add_argument(
        "--report", help="Comparison CSV; defaults to the configured reports directory"
    )
    parser.add_argument(
        "--apply", action="store_true", help="Perform uploads (default: preview only)"
    )
    parser.add_argument(
        "--include-changed",
        action="store_true",
        help="Also replace changed XMLs after rechecking their contents",
    )
    args = parser.parse_args()
    config = yaml.safe_load(Path(args.config).read_text(encoding="utf-8"))
    if args.profile:
        config["s3_profile"] = args.profile
    reports_dir = Path(config["output_dir"]) / "reports"
    report_path = (
        Path(args.report) if args.report else reports_dir / "pasda_s3_comparison.csv"
    )
    with report_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        required = {
            "metadata_filename",
            "bucket",
            "key",
            "source_sha256",
            "s3_sha256",
            "status",
        }
        if not required.issubset(reader.fieldnames or []):
            parser.error("Input is not a valid S3 comparison report")
        candidates = [row for row in reader if row["status"] in {"missing", "changed"}]
    print(
        f"{'UPLOAD' if args.apply else 'PREVIEW'}: {len(candidates)} candidates; "
        f"replacements {'enabled' if args.include_changed else 'disabled'}"
    )
    reports_dir.mkdir(parents=True, exist_ok=True)
    result_path = reports_dir / (
        "pasda_s3_upload_results.csv" if args.apply else "pasda_s3_upload_preview.csv"
    )
    if report_path.resolve() == result_path.resolve():
        parser.error("Input comparison report must differ from the results path")
    client = build_s3_client(config.get("s3_profile")) if candidates else None
    with result_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=UPLOAD_REPORT_FIELDS)
        writer.writeheader()

        def checkpoint(row):
            writer.writerow(row)
            handle.flush()
            print(
                f"{row['metadata_filename']}: {row['result']}"
                + (f" ({row['error']})" if row["error"] else "")
            )

        results = upload_xml_to_s3(
            candidates,
            config.get("s3_destinations", []),
            config["cache_dir"],
            client=client,
            apply=args.apply,
            include_changed=args.include_changed,
            on_result=checkpoint,
        )
    print(f"Results: {dict(Counter(row['result'] for row in results))}")
    print(f"Report: {result_path}")
    return 1 if any(row["result"] == "error" for row in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
