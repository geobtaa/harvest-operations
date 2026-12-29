"""Build a page for each harvester from the page section of its settings file."""

from pathlib import Path
import re

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from markupsafe import Markup, escape

from routers.jobs import load_job_config, load_ogm_repo_options

router = APIRouter()
templates = Jinja2Templates(directory=Path(__file__).resolve().parents[1] / "templates")

# Extra form fields for harvesters that have options, by harvester type.
OPTIONS_TEMPLATES = {
    "arcgis": "options/arcgis.html",
    "umedia": "options/umedia.html",
    "ogm_aardvark": "options/ogm.html",
    "ogmWisc": "options/ogm.html",
}

# Old page addresses, kept for bookmarks and past reports.
OLD_PAGES = {
    "arcgis": "arcgis",
    "chicago-luna": "chicago-luna",
    "ckan": "ckan",
    "hdx": "hdx",
    "ogm-aardvark": "ogm-aardvark",
    "ogmWisc": "ogmWisc",
    "pasda-metadata": "pasda",
    "socrata": "socrata",
    "standalone-websites": "standalone-websites",
    "umedia": "umedia",
}


def format_text(value: str) -> Markup:
    """Turn `code`, **bold**, and [links](address) in a settings file into HTML."""
    html = str(escape(value))
    html = re.sub(r"`([^`]+)`", r"<code>\1</code>", html)
    html = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", html)
    html = re.sub(r"\[([^\]]+)\]\((https?://[^)\s]+)\)", r'<a href="\2">\1</a>', html)
    return Markup(html)


templates.env.filters["text"] = format_text


@router.get("/harvesters/{job_id}", response_class=HTMLResponse)
async def harvester_page(request: Request, job_id: str):
    config = load_job_config(job_id)
    if "page" not in config:
        raise HTTPException(status_code=404, detail=f"'{job_id}' does not have a page.")
    harvester_type = config["type"]
    return templates.TemplateResponse(
        request,
        "harvester.html",
        {
            "job_id": job_id,
            "page": config["page"],
            "options_template": OPTIONS_TEMPLATES.get(harvester_type),
            "repositories": load_ogm_repo_options()
            if harvester_type == "ogm_aardvark"
            else [],
        },
    )


def redirect_to_page(job_id: str):
    async def redirect():
        return RedirectResponse(f"/harvesters/{job_id}")

    return redirect


for old_name, new_job_id in OLD_PAGES.items():
    router.add_api_route(
        f"/static/{old_name}.html",
        redirect_to_page(new_job_id),
        methods=["GET"],
        include_in_schema=False,
    )
