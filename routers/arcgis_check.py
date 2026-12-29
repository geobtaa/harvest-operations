"""The page that checks ArcGIS portals without changing the regular harvest."""

import csv
from pathlib import Path
import re

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse

from routers.harvester_pages import templates
from routers.run_stream import stream_script
from scripts.run_arcgis_review import feed_url

router = APIRouter()

REPO_ROOT = Path(__file__).resolve().parents[1]
LISTS_FOLDER = REPO_ROOT / "inputs" / "harvest-workflow-inputs"
REGULAR_LIST = "py-arcgis-hub"


def load_portal_lists() -> dict[str, list[dict[str, str]]]:
    """Read each ArcGIS Hub list on this computer. The regular list goes last."""
    lists = {}
    paths = sorted(LISTS_FOLDER.glob(f"{REGULAR_LIST}*.csv"))
    for path in sorted(paths, key=lambda path: path.stem == REGULAR_LIST):
        with path.open(newline="", encoding="utf-8-sig") as handle:
            portals = [
                {
                    "id": row["ID"].strip(),
                    "code": row.get("Code", ""),
                    "title": re.sub(r"^(Harvest|Set) record for ", "", row.get("Title", "")),
                }
                for row in csv.DictReader(handle)
                if (row.get("ID") or "").strip()
            ]
        lists[path.stem] = sorted(portals, key=lambda portal: portal["title"].casefold())
    return lists


@router.get("/arcgis-portal-check", response_class=HTMLResponse)
def arcgis_check_page(request: Request):
    return templates.TemplateResponse(
        request,
        "arcgis_check.html",
        {"lists": load_portal_lists(), "regular_list": REGULAR_LIST},
    )


@router.get("/run-arcgis-portal-check-stream")
def run_arcgis_check(portal: str = Query(...), address: str = Query(default="")):
    """Check one portal, given as list:ID, or a whole list, given as list:all."""
    list_name, _, harvest_id = portal.partition(":")
    portals = load_portal_lists().get(list_name, [])
    whole_list = harvest_id == "all" and list_name != REGULAR_LIST
    if not portals or not (whole_list or harvest_id in {item["id"] for item in portals}):
        raise HTTPException(status_code=404, detail="Choose a portal from the list.")

    arguments = [f"--input-csv={LISTS_FOLDER / list_name}.csv", "--json-result"]
    if not whole_list:
        arguments.append(f"--harvest-id={harvest_id}")
    if address.strip():
        if whole_list:
            raise HTTPException(
                status_code=400, detail="Choose one portal to try a different address."
            )
        try:
            arguments.append(f"--endpoint-url={feed_url(address)}")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    return stream_script("arcgis-portal-check", "scripts/run_arcgis_review.py", *arguments)
