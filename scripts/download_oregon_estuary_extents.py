#!/usr/bin/env python3
"""Cache OCMP/PMEP estuary extents for scripts/oregon_estuary_boxes.py.

Run from the repository root. Reuses checksum-verified cached responses. API
errors are failures even with HTTP 200; rate limits get bounded retries.
"""

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
import time

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.oregon_estuary_boxes import ESTUARIES, SOURCE, load_bounds


def main():
    folder = Path("inputs/oregon-estuary-extents")
    folder.mkdir(parents=True, exist_ok=True)
    manifest_path = folder / "manifest.json"
    receipts = json.loads(manifest_path.read_text()) if manifest_path.exists() else []
    session = requests.Session()

    def fetch(filename, url, params):
        target = folder / filename
        previous = next((item for item in receipts if item["file"] == filename), None)
        request_url = requests.Request("GET", url, params=params).prepare().url
        if (previous and target.exists() and previous["url"] == request_url
                and previous["sha256"] == hashlib.sha256(target.read_bytes()).hexdigest()):
            return json.loads(target.read_text())
        for attempt in range(4):
            response = session.get(url, params=params, timeout=(15, 45))
            if response.status_code == 429:
                error = {"code": 429}
                data = {}
            else:
                response.raise_for_status()
                data = response.json()
                error = data.get("error")
            if not error:
                break
            if str(error.get("code")) != "429" or attempt == 3:
                raise RuntimeError(f"GIS request failed: {error}")
            print("GIS rate limit: waiting 60 seconds before retrying.", flush=True)
            time.sleep(30)
            time.sleep(30)
        if data.get("exceededTransferLimit"):
            raise ValueError("Partial GIS response; refusing to use incomplete data.")
        raw = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
        temporary = target.with_suffix(target.suffix + ".tmp")
        temporary.write_text(raw)
        temporary.replace(target)
        receipts[:] = [item for item in receipts if item["file"] != filename]
        receipts.append({"file": filename, "url": response.url,
                         "retrieved_at": datetime.now(timezone.utc).isoformat(),
                         "sha256": hashlib.sha256(raw.encode()).hexdigest()})
        manifest_path.write_text(json.dumps(receipts, indent=2) + "\n")
        print("Saved", filename, flush=True)
        time.sleep(1)
        return data

    fetch("service.json", SOURCE.rsplit("/", 1)[0], {"f": "json"})
    fetch("layer.json", SOURCE, {"f": "json"})
    where = "PMEP_EstuaryID IN (" + ",".join(map(str, ESTUARIES)) + ")"
    fetch("attributes.json", SOURCE + "/query", {
        "f": "json", "where": where, "returnGeometry": "false",
        "outFields": "OBJECTID,Estuary_Name,PMEP_EstuaryID,Data_Source,Extent_Type",
        "resultRecordCount": 2000})
    fetch("object-ids.json", SOURCE + "/query", {
        "f": "json", "where": where, "returnIdsOnly": "true"})
    for estuary_id in ESTUARIES:
        fetch(f"extent-{estuary_id}.json", SOURCE + "/query", {
            "f": "json", "where": f"PMEP_EstuaryID={estuary_id}",
            "returnExtentOnly": "true", "outSR": 4326})
    boxes, _ = load_bounds(folder)
    print(f"Verified complete snapshot: {len(boxes)} estuaries.", flush=True)


if __name__ == "__main__":
    main()
