"""Print the progress of a harvest, for the terminal and the web pages."""

from inspect import isgenerator


def collect_fetched_records(fetched):
    """Print the status messages a harvester yields while fetching; keep the records.

    Harvesters that return their records all at once are passed through unchanged.
    """
    if not isgenerator(fetched):
        return fetched

    records = []
    for item in fetched:
        if isinstance(item, str):
            print(item)
        else:
            records.append(item)
    return records


def print_results(results):
    """List each file a harvest wrote."""
    for name, value in results.items():
        if isinstance(value, str) and value:
            print(f"[Pipeline] Output {name}: {value}")


def print_upload_summary(summary):
    """Say which upload files were built, or why they were not."""
    if summary is None:
        print("[Pipeline] Upload files are not built for this harvest.")
        return
    if summary.get("status") != "created":
        reason = str(summary.get("reason") or "No reason provided").rstrip(".")
        print(f"[Pipeline] Upload files not built: {reason}.")
        return

    print(
        "[Pipeline] Upload files built: "
        f"{summary.get('new_count', 0)} new and "
        f"{summary.get('retired_count', 0)} retired records; "
        f"{summary.get('distribution_new_count', 0)} distribution rows added and "
        f"{summary.get('distribution_delete_count', 0)} deleted; "
        f"{len(summary.get('changed_distribution_ids', []))} existing records with "
        "distribution changes."
    )
    for name, value in summary.items():
        if name.endswith("_csv") and value:
            print(f"[Pipeline] Upload {name}: {value}")
