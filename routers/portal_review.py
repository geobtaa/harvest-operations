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
    delete_portal_decision,
    load_portal_decisions,
    portal_code,
    save_portal_decision,
    summarize_portals,
)


router = APIRouter(prefix="/portal-review")
REPO_ROOT = Path(__file__).resolve().parents[1]
Source = Literal["arcgis", "ckan", "socrata"]


class DecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    source: Source
    code: str = Field(min_length=1, max_length=200)
    decision: Literal["temporary", "moved", "retired", "accept_drop"]
    new_endpoint_url: str = Field(default="", max_length=2000)


def load_source_config(source: str) -> dict:
    with (REPO_ROOT / "config" / f"{source}.yaml").open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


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
    registry = config.get("primary_registry_csv", f"registry/{source}_primary_registry.csv")
    portals = summarize_portals(
        source,
        (REPO_ROOT / config["output_report_csv"]).parent,
        str(REPO_ROOT / registry),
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
