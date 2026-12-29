"""The OAI-PMH harvester page and its endpoints. Each library has its own settings file."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
import yaml

from routers.harvester_pages import templates
from routers.run_stream import is_running, stream_script
from routers.yaml_jobs import (
    CreateJobRequest,
    SaveJobRequest,
    load_job_yaml,
    replace_job_config,
    validate_job_id,
    write_new_job_config,
    yaml_content_sha256,
)
from utils.oai_pmh import (
    ALL_RECORDS_SET,
    OaiPmhConfigError,
    load_configured_sets,
    oai_download_directory,
    oai_status_path,
    resolve_repo_path,
    validate_oai_job_config,
)


router = APIRouter()

REPO_ROOT = Path(__file__).resolve().parents[1]
JOBS_ROOT = REPO_ROOT / "config"
JOB_TEMPLATE_PATH = JOBS_ROOT / "templates" / "oai_pmh.yaml"
PIPELINE_SCRIPT = "scripts/oai_pmh_pipeline.py"
PIPELINE_STAGES = frozenset(
    {"validate", "identify", "discover", "download", "harvest", "all"}
)


def job_config_path(job_id: str) -> Path:
    cleaned = validate_job_id(job_id)
    path = (JOBS_ROOT / f"{cleaned}.yaml").resolve()
    if path.parent != JOBS_ROOT.resolve():
        raise HTTPException(status_code=400, detail="Invalid OAI-PMH job path.")
    return path


def resolve_job_config(job_id: str) -> Path:
    path = job_config_path(job_id)
    if not path.is_file():
        raise HTTPException(
            status_code=404,
            detail=f"OAI-PMH job {job_id!r} was not found.",
        )
    config = load_job_yaml(path)
    if config.get("type") != "oai_qdc":
        raise HTTPException(status_code=404, detail=f"{path.name} is not an OAI-PMH job.")
    return path


def validate_job_yaml_content(content: str, job_id: str) -> dict[str, Any]:
    try:
        config = yaml.safe_load(content) or {}
    except yaml.YAMLError as exc:
        raise HTTPException(status_code=400, detail=f"YAML syntax error: {exc}") from exc
    try:
        validate_oai_job_config(
            config,
            REPO_ROOT,
            job_id=job_id,
            require_sets=False,
            allow_placeholders=True,
        )
    except OaiPmhConfigError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return config


def summarize_job(config_path: Path) -> dict[str, Any]:
    config = load_job_yaml(config_path)
    rdf_companion = config.get("rdf_companion", {}) or {}
    if not isinstance(rdf_companion, dict):
        rdf_companion = {}
    companion_download_dir = rdf_companion.get("download_dir", "")
    try:
        sets = load_configured_sets(
            config,
            REPO_ROOT,
            config_path,
            required=False,
        )
        configuration_error = ""
    except OaiPmhConfigError as exc:
        sets = []
        configuration_error = str(exc)
    return {
        "id": config_path.stem,
        "label": config.get("source_name") or config.get("name") or config_path.stem,
        "config_path": str(config_path.relative_to(REPO_ROOT)),
        "base_url": str(config.get("oai_base_url", "")),
        "metadata_prefix": str(config.get("metadata_prefix", "")),
        "download_directory": str(oai_download_directory(config, REPO_ROOT)),
        "companion_metadata_prefix": str(rdf_companion.get("metadata_prefix", "")),
        "companion_download_directory": (
            str(resolve_repo_path(companion_download_dir, REPO_ROOT, config_path))
            if companion_download_dir
            else ""
        ),
        "companion_aggregation_uri": str(rdf_companion.get("aggregation_uri", "")),
        "companion_manifest_base_url": str(
            rdf_companion.get("manifest_base_url", "")
        ),
        "set_count": len(sets),
        "sets": sets,
        "error": configuration_error,
    }


@router.get("/harvesters/oai-pmh", response_class=HTMLResponse)
def oai_page(request: Request):
    return templates.TemplateResponse(request, "oai_pmh.html")


@router.get("/static/oai-qdc.html", include_in_schema=False)
def old_oai_page():
    return RedirectResponse("/harvesters/oai-pmh")


@router.get("/jobs/oai-pmh/jobs")
async def list_oai_jobs():
    jobs = []
    for config_path in sorted(JOBS_ROOT.glob("*.yaml")):
        if config_path.resolve().parent != JOBS_ROOT.resolve():
            continue
        try:
            config = load_job_yaml(config_path)
        except HTTPException:
            continue
        if config.get("type") != "oai_qdc":
            continue
        try:
            jobs.append(summarize_job(config_path))
        except HTTPException as exc:
            jobs.append(
                {
                    "id": config_path.stem,
                    "label": config_path.stem,
                    "config_path": str(config_path.relative_to(REPO_ROOT)),
                    "base_url": "",
                    "metadata_prefix": "",
                    "download_directory": "",
                    "companion_metadata_prefix": "",
                    "companion_download_directory": "",
                    "companion_aggregation_uri": "",
                    "companion_manifest_base_url": "",
                    "set_count": 0,
                    "sets": [],
                    "error": exc.detail,
                }
            )
    return {"jobs": jobs}


@router.post("/jobs/oai-pmh/jobs", status_code=201)
async def create_oai_job(request: CreateJobRequest):
    job_id = validate_job_id(request.job_id)
    config_path = job_config_path(job_id)
    if not JOB_TEMPLATE_PATH.is_file():
        raise HTTPException(status_code=500, detail="The OAI-PMH job template is missing.")
    try:
        content = JOB_TEMPLATE_PATH.read_text(encoding="utf-8").replace("<job-id>", job_id)
    except OSError as exc:
        raise HTTPException(status_code=500, detail=f"Could not read the job template: {exc}") from exc
    validate_job_yaml_content(content, job_id)
    write_new_job_config(config_path, content)
    return {
        "status": "created",
        "job": summarize_job(config_path),
        "content": content,
        "sha256": yaml_content_sha256(content),
    }


@router.get("/jobs/oai-pmh/yaml")
async def load_oai_yaml(job_id: str = Query(...)):
    config_path = resolve_job_config(job_id)
    content = config_path.read_text(encoding="utf-8")
    return {
        "job_id": config_path.stem,
        "config_path": str(config_path.relative_to(REPO_ROOT)),
        "content": content,
        "sha256": yaml_content_sha256(content),
    }


@router.put("/jobs/oai-pmh/yaml")
async def save_oai_yaml(request: SaveJobRequest):
    job_id = validate_job_id(request.job_id)
    config_path = resolve_job_config(job_id)
    if is_running(job_id):
        raise HTTPException(
            status_code=409,
            detail="The YAML cannot be changed while this job is running.",
        )
    existing_content = config_path.read_text(encoding="utf-8")
    if yaml_content_sha256(existing_content) != request.expected_sha256:
        raise HTTPException(
            status_code=409,
            detail=(
                "This YAML changed after it was loaded. Reload it before saving so "
                "newer changes are not overwritten."
            ),
        )
    validate_job_yaml_content(request.content, job_id)
    replace_job_config(config_path, request.content)
    return {
        "status": "saved",
        "job": summarize_job(config_path),
        "sha256": yaml_content_sha256(request.content),
    }


@router.get("/jobs/oai-pmh/status")
async def oai_job_status(job_id: str = Query(...)):
    config_path = resolve_job_config(job_id)
    config = load_job_yaml(config_path)
    status_path = oai_status_path(config, REPO_ROOT)
    status: dict[str, Any] | None = None
    if status_path.is_file():
        try:
            value = json.loads(status_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise HTTPException(
                status_code=500,
                detail=f"Could not read {status_path}: {exc}",
            ) from exc
        if isinstance(value, dict):
            status = value
    current_hash = yaml_content_sha256(config_path.read_text(encoding="utf-8"))
    return {
        "job": summarize_job(config_path),
        "status_path": str(status_path),
        "status": status,
        "configuration_current": not status or status.get("config_sha256") == current_hash,
        "running": is_running(job_id),
    }


@router.get("/jobs/oai-pmh/run-stream")
async def run_oai_stage(
    job_id: str = Query(...),
    stage: str = Query(...),
    set_spec: str = Query(default=ALL_RECORDS_SET),
):
    config_path = resolve_job_config(job_id)
    if stage not in PIPELINE_STAGES:
        raise HTTPException(status_code=400, detail=f"Unsupported OAI-PMH stage {stage!r}.")
    arguments = [str(config_path), stage, "--json-result"]
    if stage in {"download", "harvest", "all"} and set_spec != ALL_RECORDS_SET:
        summary = summarize_job(config_path)
        if not any(item["set_spec"] == set_spec for item in summary["sets"]):
            raise HTTPException(
                status_code=404,
                detail=f"Set {set_spec!r} is not configured for {job_id!r}.",
            )
        arguments.append(f"--set-spec={set_spec}")
    return stream_script(config_path.stem, PIPELINE_SCRIPT, *arguments)
