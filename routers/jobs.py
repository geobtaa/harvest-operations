import asyncio
import csv
from datetime import date
import os
from pathlib import Path
import re

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, HTMLResponse
import yaml

from harvesters.arcgis import ArcGISHarvester
from harvesters.ckan import CkanHarvester
from harvesters.socrata import SocrataHarvester
from harvesters.pasda import PasdaHarvester
from harvesters.ogm_aardvark import OgmAardvarkHarvester
from harvesters.ogmWisc import OgmWiscHarvester
from harvesters.hdx import HdxHarvester
from harvesters.chicago_luna import ChicagoLunaHarvester
from harvesters.hyrax import HyraxHarvester
from harvesters.oai_qdc import OaiQdcHarvester
from harvesters.pgc import PgcHarvester
from harvesters.standalone_websites import StandaloneWebsiteLinkChecker
from harvesters.umedia import UmediaHarvester
from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob
from routers.run_stream import stream_script


HARVESTER_REGISTRY = {
    "arcgis": ArcGISHarvester,
    "ckan": CkanHarvester,
    "socrata": SocrataHarvester,
    "pasda": PasdaHarvester,
    "ogm_aardvark": OgmAardvarkHarvester,
    "ogmWisc": OgmWiscHarvester,
    "hdx": HdxHarvester,
    "chicago-luna": ChicagoLunaHarvester,
    "hyrax": HyraxHarvester,
    "oai_qdc": OaiQdcHarvester,
    "standalone_websites": StandaloneWebsiteLinkChecker,
    "umedia": UmediaHarvester,
    "pgc": PgcHarvester,
    "task_dashboard": HarvestTaskDashboardJob,
}


router = APIRouter()
_dashboard_task_lock = asyncio.Lock()


OGM_OPTIONS = {
    "source_mode",
    "github_owner",
    "github_repo",
    "github_ref",
    "github_branch",
    "github_recent_commits",
    "github_since",
    "github_until",
    "github_path",
    "github_token_env",
}
# Settings that a page, or the command line, may change for one run.
HARVEST_OPTIONS = {
    "arcgis": {"test_run"},
    "umedia": {"date_added_on_or_after"},
    "ogmWisc": OGM_OPTIONS,
    "ogm_aardvark": OGM_OPTIONS | {"preserve_source_metadata"},
}


def load_job_config(job_id: str) -> dict:
    config_path = os.path.join("config", f"{job_id}.yaml")
    if not os.path.exists(config_path):
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")

    with open(config_path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_ogm_repo_options(csv_path: str = "config/ogm-repos.csv") -> list[dict]:
    if not os.path.exists(csv_path):
        raise HTTPException(status_code=404, detail="OGM repository CSV not found")

    repositories = []
    with open(csv_path, newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            repository = str(row.get("Repository", "")).strip()
            if not repository:
                continue

            repositories.append(
                {
                    "repository": repository,
                    "code": str(row.get("Code", "")).strip(),
                    "member_of": str(row.get("Member Of", "")).strip(),
                }
            )

    return repositories


def parse_harvest_options(harvester_type: str, options: dict[str, str]) -> dict:
    """Check the options for one run and convert them from text. Blank ones are dropped."""
    unknown = sorted(set(options) - HARVEST_OPTIONS.get(harvester_type, set()))
    if unknown:
        raise ValueError(f"Not an option for {harvester_type}: {', '.join(unknown)}.")

    parsed = {name: value.strip() for name, value in options.items() if value.strip()}
    for name in ("test_run", "preserve_source_metadata"):
        if name in parsed:
            if parsed[name] not in ("true", "false"):
                raise ValueError(f"{name} must be true or false.")
            parsed[name] = parsed[name] == "true"

    if harvester_type == "umedia":
        try:
            date.fromisoformat(parsed.get("date_added_on_or_after", ""))
        except ValueError:
            raise ValueError("Choose a date for the uMedia harvest.") from None

    modes = {"local_json", "github_tarball", "github_commits"}
    if parsed.get("source_mode", "local_json") not in modes:
        raise ValueError(f"source_mode must be one of: {', '.join(sorted(modes))}.")
    if "github_recent_commits" in parsed:
        if not re.fullmatch(r"[1-9]\d*", parsed["github_recent_commits"]):
            raise ValueError("The commit count must be a whole number of at least 1.")
        parsed["github_recent_commits"] = int(parsed["github_recent_commits"])
    for name in ("github_since", "github_until"):
        # GitHub needs a time as well as the date that the page asks for.
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", parsed.get(name, "")):
            parsed[name] += "T00:00:00Z"
    return parsed


@router.get("/jobs")
async def list_jobs():
    """
    List available harvesting jobs by scanning the config/ folder.
    """
    config_files = sorted(f for f in os.listdir("config") if f.endswith(".yaml"))
    jobs = []
    for filename in config_files:
        job_id = os.path.splitext(filename)[0]
        config_path = os.path.join("config", filename)
        with open(config_path, encoding="utf-8") as f:
            config = yaml.safe_load(f)
        jobs.append({
            "id": job_id,
            "name": config.get("name", job_id)
        })
    return jobs


@router.post("/jobs/{job_id}/run")
async def run_dashboard_task(job_id: str):
    """
    Run a dashboard task, such as Triage or Reports, and return its results.
    """
    job_cfg = load_job_config(job_id)
    if job_cfg.get("type") != "task_dashboard":
        raise HTTPException(
            status_code=400,
            detail=f"'{job_id}' is not a dashboard task. Reload the page and try again.",
        )
    # The tasks share files, so they take turns. Other pages keep working meanwhile.
    async with _dashboard_task_lock:
        results = await run_in_threadpool(HarvestTaskDashboardJob(job_cfg).harvest_pipeline)
    return {"status": "completed", **results}


@router.get("/jobs/{job_id}/stream")
async def stream_job(job_id: str, request: Request):
    """
    Run a harvest in the background and stream its messages to the page.
    The options in the address are listed in HARVEST_OPTIONS.
    """
    harvester_type = load_job_config(job_id).get("type")
    if harvester_type not in HARVESTER_REGISTRY:
        raise HTTPException(status_code=400, detail=f"'{job_id}' is not a harvest job.")
    options = dict(request.query_params)
    try:
        parse_harvest_options(harvester_type, options)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    return stream_script(
        job_id,
        "scripts/run_harvest.py",
        job_id,
        "--json-result",
        *(f"--option={name}={value}" for name, value in options.items()),
    )


@router.get("/jobs/harvest-task-dashboard/view", response_class=HTMLResponse)
async def view_harvest_task_dashboard(
    embedded: bool = Query(default=False),
    report: str = Query(default="full"),
    workflow: str = Query(default=""),
    report_date: str = Query(default=""),
):
    job_cfg = load_job_config("harvest-task-dashboard")
    dashboard_job = HarvestTaskDashboardJob(job_cfg)
    try:
        return HTMLResponse(
            content=dashboard_job.render_dashboard_view(
                embedded=embedded,
                report_type=report,
                workflow=workflow,
                report_date=report_date,
            )
        )
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/reports/{filename:path}")
async def view_report_file(filename: str):
    return file_response("reports", filename)


@router.get("/outputs/{filename:path}")
async def download_output_file(filename: str):
    return file_response("outputs", filename)


def file_response(folder: str, filename: str) -> FileResponse:
    root = Path(folder).resolve()
    path = (root / filename).resolve()
    if root not in path.parents or not path.is_file():
        raise HTTPException(status_code=404, detail="File not found")
    return FileResponse(path)


@router.get("/jobs/harvest-task-dashboard/workflow-queue")
async def harvest_task_dashboard_workflow_queue():
    job_cfg = load_job_config("harvest-task-dashboard")
    dashboard_job = HarvestTaskDashboardJob(job_cfg)
    try:
        return dashboard_job.build_workflow_queue()
    except FileNotFoundError as exc:
        missing_file = exc.filename or str(exc)
        raise HTTPException(
            status_code=400,
            detail=f"Missing dashboard input file: {missing_file}",
        ) from exc


@router.get("/jobs/harvest-task-dashboard/reports/{workflow}", response_class=HTMLResponse)
async def view_harvest_workflow_report_archive(workflow: str):
    job_cfg = load_job_config("harvest-task-dashboard")
    dashboard_job = HarvestTaskDashboardJob(job_cfg)
    try:
        return HTMLResponse(content=dashboard_job.render_workflow_report_archive(workflow))
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/jobs/harvest-task-dashboard/frequent-harvesters")
async def frequent_harvesters():
    job_cfg = load_job_config("harvest-task-dashboard")
    return HarvestTaskDashboardJob(job_cfg).build_frequent_harvesters()
