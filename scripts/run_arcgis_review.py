"""Run the regular ArcGIS pipeline for review without building uploads or registries.

The Check an ArcGIS Portal page uses this script. To run it yourself, from the repository
root: ``python -m scripts.run_arcgis_review --input-csv ...``.
"""

import argparse
import csv
import json
import os
from pathlib import Path
import re
import signal
import sys
import tempfile
import traceback
from urllib.parse import urlsplit

import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from harvesters.arcgis import ArcGISHarvester  # noqa: E402
from scripts.run_harvest import (  # noqa: E402
    finish_saving_before_stopping,
    keep_mac_awake,
    summarize_results,
)
from utils.registry_uploads import item_rows_for_registry  # noqa: E402

HUB_FEED_PATH = "/api/feed/dcat-us/1.1.json"


def feed_url(address: str) -> str:
    """Return a hub's data feed, given either the feed or the hub's home page."""
    parts = urlsplit(address.strip())
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise ValueError("The address must start with https:// or http://.")
    if parts.path in ("", "/"):
        return f"{parts.scheme}://{parts.netloc}{HUB_FEED_PATH}"
    return address.strip()


def run_review(
    input_csv: Path, harvest_id: str | None = None, endpoint_url: str | None = None
) -> dict:
    if endpoint_url and harvest_id is None:
        raise ValueError("Choose one portal to try a different address.")
    if not input_csv.is_file():
        raise FileNotFoundError(f"ArcGIS input CSV not found: {input_csv}")

    with open("config/arcgis.yaml", encoding="utf-8") as handle:
        config = yaml.safe_load(handle)

    # BaseHarvester writes primary/distribution files directly under outputs/,
    # using the configured basename. Separate basenames protect regular outputs.
    prefix = f"review_{input_csv.stem}"
    selected_rows = None
    if harvest_id is not None:
        with input_csv.open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            fieldnames = reader.fieldnames
            if not fieldnames or "ID" not in fieldnames:
                raise ValueError(f"ArcGIS input CSV is missing the ID column: {input_csv}")
            selected_rows = [row for row in reader if row["ID"].strip() == harvest_id]
        if len(selected_rows) != 1:
            raise ValueError(
                f"Expected exactly one row for ID {harvest_id!r}; found {len(selected_rows)}."
            )
        prefix += "_" + re.sub(r"[^A-Za-z0-9_-]", "_", harvest_id)
        if endpoint_url:
            selected_rows[0]["Endpoint URL"] = feed_url(endpoint_url)
            print(f"[Review] Using {selected_rows[0]['Endpoint URL']} for this check only.")
    config.update(
        input_csv=str(input_csv),
        build_uploads=False,
        output_primary_csv=f"outputs/{prefix}_primary.csv",
        output_distributions_csv=f"outputs/{prefix}_distributions.csv",
        output_report_csv=f"reports/arcgis/review/{prefix}_report.csv",
    )
    scope = f"ID {harvest_id} from" if harvest_id is not None else "portals in"
    print(f"[Review] Harvesting only {scope} {input_csv}.")
    print("[Review] Upload generation disabled; registries will not be changed.")
    # All pipeline stages, including appended harvest records, see only the
    # selected input. Keep the source CSV intact and remove the temporary copy.
    with tempfile.TemporaryDirectory(prefix="arcgis-review-") as temp_dir:
        if selected_rows is not None:
            selected_csv = Path(temp_dir) / "selected.csv"
            with selected_csv.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(selected_rows)
            config["input_csv"] = str(selected_csv)
        harvester = ArcGISHarvester(config)
        finish_saving_before_stopping(harvester)
        results = harvester.harvest_pipeline()
    for kind, path in results.items():
        print(f"[Review] {kind}: {path}")
    return results


def summarize_review(results: dict) -> tuple[dict, list[str]]:
    """Return the files and counts for a web page, and a message for each unread portal."""
    report = pd.read_csv(results["report_csv"], dtype=str, keep_default_na=False)
    total = report.iloc[-1]
    primary = pd.read_csv(results["primary_csv"], dtype=str, keep_default_na=False)
    summary = summarize_results(results)
    summary["counts"] = {
        "Datasets in the portal": total["Total Records Found"],
        "Records kept": len(item_rows_for_registry(primary)),
        "New": total["New Records"],
        "No longer found": total["Unpublished Records"],
    }
    errors = report.loc[report["Harvest Run"].eq("error"), "Harvest Message"].tolist()
    return summary, errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-csv", type=Path, required=True)
    parser.add_argument("--harvest-id", help="Harvest only the row with this exact ID.")
    parser.add_argument(
        "--endpoint-url", help="Try this address for the portal instead of its usual one."
    )
    parser.add_argument(
        "--json-result", action="store_true", help="Print the results for a web page"
    )
    args = parser.parse_args()

    # Exit normally when asked to stop, so temporary files are removed.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    os.chdir(ROOT)
    keep_mac_awake()
    try:
        results = run_review(args.input_csv, args.harvest_id, args.endpoint_url)
        summary, errors = summarize_review(results)
    except Exception as exc:
        traceback.print_exc()
        print(f"ERROR: {type(exc).__name__}: {exc}")
        return 1
    if args.json_result:
        print("RESULT " + json.dumps(summary))
    for error in errors:
        print(f"ERROR: {error}")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
