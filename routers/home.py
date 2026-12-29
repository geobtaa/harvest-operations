"""The home page, which is the Harvest Task Dashboard."""

from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

from dashboard.build_pages_site import DEFAULT_COLLECTION_CYCLES_PATH, load_collection_cycle
from dashboard.harvest_task_dashboard import HarvestTaskDashboardJob
from dashboard.harvester_list import build_harvester_list, link_check_reports
from routers.harvester_pages import templates
from routers.jobs import load_job_config

router = APIRouter()


def harvester_rows() -> dict:
    job = HarvestTaskDashboardJob(load_job_config("harvest-task-dashboard"))
    return {
        "harvesters": build_harvester_list(job),
        "has_records": job.harvest_records_path.is_file(),
    }


@router.get("/", response_class=HTMLResponse)
def home(request: Request):
    priorities = load_collection_cycle(DEFAULT_COLLECTION_CYCLES_PATH)
    return templates.TemplateResponse(
        request, "home.html", {**harvester_rows(), "priorities": priorities}
    )


@router.get("/harvesters", response_class=HTMLResponse)
def all_harvesters(request: Request):
    return templates.TemplateResponse(request, "harvester_list.html", harvester_rows())


@router.get("/standalone-website-reports", response_class=HTMLResponse)
def standalone_website_reports(request: Request):
    job = HarvestTaskDashboardJob(load_job_config("harvest-task-dashboard"))
    return templates.TemplateResponse(
        request, "link_check_reports.html", {"reports": link_check_reports(job)}
    )


@router.get("/static/task-dashboard.html", include_in_schema=False)
@router.get("/static/index.html", include_in_schema=False)
async def old_home():
    return RedirectResponse("/")


async def missing_file(request: Request, error: FileNotFoundError):
    """Explain a missing local file, which is often on someone else's computer."""
    message = str(error)
    if error.filename:
        message = (
            f"{Path(error.filename).name} is not on this computer. If it is one of the two "
            "CSVs in step 1 of the dashboard, download it. Otherwise, it may be on another "
            "computer."
        )
    if "text/html" in request.headers.get("accept", ""):
        return templates.TemplateResponse(
            request, "missing_file.html", {"message": message}, status_code=404
        )
    return JSONResponse({"detail": message}, status_code=404)
