#!/usr/bin/env python3
"""Run one harvest from its settings file in config/.

The harvester pages use this script. To run it yourself:

    uv run python scripts/run_harvest.py ckan
    uv run python scripts/run_harvest.py arcgis --test-run
    uv run python scripts/run_harvest.py umedia --date-added-on-or-after 2026-01-31
"""

import argparse
import csv
from datetime import date
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import tempfile
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from routers.jobs import HARVESTER_REGISTRY, load_job_config  # noqa: E402


def create_arcgis_test_input_csv(source_csv: str, sample_size: int = 3) -> tuple[str, int]:
    """
    Create a temporary ArcGIS workflow input CSV containing a random subset of rows.
    Returns the temp file path and the number of sampled rows written.
    """
    with open(source_csv, newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        fieldnames = reader.fieldnames or []
        rows = list(reader)

    if not fieldnames:
        raise ValueError(f"ArcGIS input CSV is missing headers: {source_csv}")
    if not rows:
        raise ValueError(f"ArcGIS input CSV has no rows to sample: {source_csv}")

    selected_rows = random.sample(rows, k=min(sample_size, len(rows)))
    with tempfile.NamedTemporaryFile(
        mode="w", newline="", encoding="utf-8", suffix=".csv", delete=False
    ) as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(selected_rows)
    return handle.name, len(selected_rows)


def arcgis_test_run_config(config: dict, temp_input_path: str) -> dict:
    """Keep a test run's files apart from the day's real outputs, report, and registry."""
    return {
        **config,
        "input_csv": temp_input_path,
        "build_uploads": False,
        "output_primary_csv": "outputs/test_arcgis_primary.csv",
        "output_distributions_csv": "outputs/test_arcgis_distributions.csv",
        "output_report_csv": "outputs/test_arcgis_report.csv",
    }


def run_harvest(
    job_id: str, test_run: bool = False, date_added_on_or_after: date | None = None
) -> dict:
    config = load_job_config(job_id)
    harvester_type = config.get("type")
    if harvester_type not in HARVESTER_REGISTRY:
        raise ValueError(f"{job_id} is not a harvest job.")
    if test_run and harvester_type != "arcgis":
        raise ValueError("Only the ArcGIS harvest has a test run.")
    if date_added_on_or_after and harvester_type != "umedia":
        raise ValueError("Only the uMedia harvest can be limited by date added.")

    temp_input_path = None
    try:
        if test_run:
            temp_input_path, count = create_arcgis_test_input_csv(config["input_csv"])
            config = arcgis_test_run_config(config, temp_input_path)
            print(f"Test run: using {count} hubs picked at random.")
        if date_added_on_or_after:
            config["date_added_on_or_after"] = date_added_on_or_after.isoformat()

        harvester = HARVESTER_REGISTRY[harvester_type](config)
        finish_saving_before_stopping(harvester)
        return harvester.harvest_pipeline()
    finally:
        if temp_input_path:
            os.unlink(temp_input_path)


def finish_saving_before_stopping(harvester) -> None:
    """Closing the page stops a harvest, but not once it has started saving files."""
    write_outputs = harvester.write_outputs

    def write_outputs_without_stopping(*args, **kwargs):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        return write_outputs(*args, **kwargs)

    harvester.write_outputs = write_outputs_without_stopping


def keep_mac_awake() -> None:
    """Stop a Mac from sleeping when idle until this harvest ends."""
    if sys.platform != "darwin":
        return
    try:
        subprocess.Popen(
            ["caffeinate", "-i", "-w", str(os.getpid())],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except OSError as exc:
        print(f"Could not keep the computer awake: {exc}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run one harvest.")
    parser.add_argument("job_id", help="Name of a settings file in config/, such as ckan")
    parser.add_argument(
        "--test-run", action="store_true", help="ArcGIS only: harvest three random hubs"
    )
    parser.add_argument(
        "--date-added-on-or-after",
        type=date.fromisoformat,
        help="uMedia only: harvest records added on or after this date (YYYY-MM-DD)",
    )
    args = parser.parse_args()

    # Exit normally when asked to stop, so temporary files are removed.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    os.chdir(ROOT)
    keep_mac_awake()
    try:
        run_harvest(args.job_id, args.test_run, args.date_added_on_or_after)
    except Exception as exc:
        traceback.print_exc()
        print(f"ERROR: {type(exc).__name__}: {exc}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
