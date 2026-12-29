from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from dashboard.build_pages_site import (
    DEFAULT_COLLECTION_CYCLES_PATH,
    load_collection_cycle,
    render_collection_cycle_page,
)
from routers import arcgis_check as arcgis_check_router
from routers import curation as curation_router
from routers import harvester_pages as harvester_pages_router
from routers import home as home_router
from routers import jobs as jobs_router
from routers import oai_pmh as oai_pmh_router
from routers import pasda_s3 as pasda_s3_router
from routers.run_stream import stream_script

# Initialize app
app = FastAPI()

# Register routers
app.include_router(home_router.router)
app.include_router(jobs_router.router)
# Before the harvester pages, whose address would match /harvesters/oai-pmh first.
app.include_router(oai_pmh_router.router)
app.include_router(harvester_pages_router.router)
app.include_router(arcgis_check_router.router)
app.include_router(curation_router.router)
app.include_router(pasda_s3_router.router)

app.add_exception_handler(FileNotFoundError, home_router.missing_file)


class CurrentStaticFiles(StaticFiles):
    """Have browsers check for a newer copy, so a page never uses an old style or script."""

    def file_response(self, *args, **kwargs):
        response = super().file_response(*args, **kwargs)
        response.headers["Cache-Control"] = "no-cache"
        return response


# Mount static files at /static
app.mount("/static", CurrentStaticFiles(directory="static"), name="static")


@app.get("/collection-priorities", response_class=HTMLResponse)
async def collection_priorities():
    collection_cycle = load_collection_cycle(DEFAULT_COLLECTION_CYCLES_PATH)
    if collection_cycle is None:
        raise HTTPException(status_code=404, detail="Collection priorities are not configured.")
    return HTMLResponse(
        render_collection_cycle_page(
            collection_cycle,
            back_href="/",
        )
    )


@app.get("/run-hdx-download-stream")
async def run_hdx_download_stream():
    return stream_script("hdx-download", "scripts/hdx_download.py")
