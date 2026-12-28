"""List one harvester's portals that need a person's decision and record that decision."""

from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

import yaml
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from utils.harvester_helpers import read_csv_rows
from utils.portal_review import (
    ACCEPT_DROP,
    LARGE_DROP,
    MOVED,
    RETIRED,
    delete_portal_decision,
    load_portal_decisions,
    portal_code,
    save_portal_decision,
    summarize_portals,
)
from utils.registry_uploads import build_retired_portal_upload


router = APIRouter(prefix="/portal-review")
REPO_ROOT = Path(__file__).resolve().parents[1]
Source = Literal["arcgis", "ckan", "socrata"]
# Used only for records with no Resource Class, as in each harvester.
RETIRED_RESOURCE_CLASS = {"arcgis": "Web services", "ckan": "Datasets", "socrata": "Web services"}


class DecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source: Source
    code: str = Field(min_length=1, max_length=200)
    decision: Literal["temporary", "moved", "retired", "accept_drop"]
    new_endpoint_url: str = Field(default="", max_length=2000)


def load_source_config(source: str) -> dict:
    with (REPO_ROOT / "config" / f"{source}.yaml").open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def registry_path(source: str, config: dict, kind: str) -> Path:
    default = f"registry/{source}_{kind}_registry.csv"
    return REPO_ROOT / config.get(f"{kind}_registry_csv", default)


def load_portals(source: str) -> list[dict]:
    config = load_source_config(source)
    endpoints = {
        portal_code(row): str(row.get("Endpoint URL") or "").strip()
        for row in read_csv_rows(str(REPO_ROOT / config["input_csv"]))
    }
    websites = {
        portal_code(row): str(row.get("Identifier") or "").strip()
        for row in read_csv_rows(str(REPO_ROOT / config["hub_metadata_csv"]))
    }
    portals = summarize_portals(
        source,
        (REPO_ROOT / config["output_report_csv"]).parent,
        str(registry_path(source, config, "primary")),
        load_portal_decisions(str(REPO_ROOT / config["portal_decisions_csv"]), source),
        endpoints,
    )
    for portal in portals:
        link = websites.get(portal["code"], "")
        portal["site_url"] = link if is_web_address(link) else portal["endpoint_url"]
    return portals


def is_web_address(value: str) -> bool:
    parsed = urlparse(value)
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


@router.get("/{source}")
def portal_review(source: Source):
    return {"portals": load_portals(source)}


@router.post("/decisions")
def record_decision(request: DecisionRequest):
    portal = next(
        (item for item in load_portals(request.source) if item["code"] == request.code), None
    )
    if portal is None:
        raise HTTPException(status_code=404, detail="That portal is not in any harvest report.")

    new_url = request.new_endpoint_url.strip()
    if request.decision == MOVED:
        if not is_web_address(new_url):
            raise HTTPException(
                status_code=422, detail="Enter the full new address, starting with https://."
            )
        config = load_source_config(request.source)
        old_url = next(
            (
                str(row.get("Endpoint URL") or "").strip()
                for row in read_csv_rows(str(REPO_ROOT / config["input_csv"]))
                if portal_code(row) == request.code
            ),
            "",
        )
        if not old_url:
            raise HTTPException(
                status_code=409,
                detail="This portal's current address is not on this computer. "
                "Run Generate Workflow Inputs first.",
            )
        if new_url == old_url:
            raise HTTPException(
                status_code=422,
                detail="That address is already in the harvest list. "
                "To cancel an earlier change, choose Undo.",
            )
    else:
        old_url = ""
    if request.decision == ACCEPT_DROP and portal["problem"] != LARGE_DROP:
        raise HTTPException(status_code=409, detail="This portal has no drop to accept.")

    return save_portal_decision(
        str(REPO_ROOT / load_source_config(request.source)["portal_decisions_csv"]),
        request.source,
        request.code,
        request.decision,
        endpoint_url=old_url,
        new_endpoint_url=new_url if request.decision == MOVED else "",
        accepted_records=portal["found"] if request.decision == ACCEPT_DROP else None,
    )


@router.delete("/decisions/{source}/{code}")
def undo_decision(source: Source, code: str):
    path = REPO_ROOT / load_source_config(source)["portal_decisions_csv"]
    if not delete_portal_decision(str(path), source, code):
        raise HTTPException(status_code=404, detail="No decision is recorded for that portal.")
    return {"status": "removed"}


@router.post("/{source}/retired-upload")
def build_retired_upload(source: Source):
    config = load_source_config(source)
    decisions = load_portal_decisions(str(REPO_ROOT / config["portal_decisions_csv"]), source)
    result = build_retired_portal_upload(
        {code for code, decision in decisions.items() if decision["Decision"] == RETIRED},
        source=source,
        primary_registry_path=registry_path(source, config, "primary"),
        distributions_registry_path=registry_path(source, config, "distributions"),
        upload_dir=(REPO_ROOT / config["output_primary_csv"]).parent / "to_upload",
        retired_resource_class=RETIRED_RESOURCE_CLASS[source],
    )
    if result is None:
        raise HTTPException(
            status_code=409, detail="The retired portals have no records left to unpublish."
        )
    return {**result, "upload_csv": str(result["upload_csv"].relative_to(REPO_ROOT))}
