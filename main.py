import os

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from dashboard.build_pages_site import (
    DEFAULT_COLLECTION_CYCLES_PATH,
    load_collection_cycle,
    render_collection_cycle_page,
)
from routers import arcgis_curation as arcgis_curation_router
from routers import ckan_curation as ckan_curation_router
from routers import harvester_pages as harvester_pages_router
from routers import jobs as jobs_router
from routers import oai_pmh as oai_pmh_router
from routers import pasda_s3 as pasda_s3_router
from routers import socrata_curation as socrata_curation_router
from routers.run_stream import stream_script

# Initialize app
app = FastAPI()

# Register routers
app.include_router(jobs_router.router)
app.include_router(harvester_pages_router.router)
app.include_router(arcgis_curation_router.router)
app.include_router(ckan_curation_router.router)
app.include_router(socrata_curation_router.router)
app.include_router(oai_pmh_router.router)
app.include_router(pasda_s3_router.router)

# Mount static files at /static
app.mount("/static", StaticFiles(directory="static"), name="static")

# Serve index.html manually at root
@app.get("/", response_class=FileResponse)
async def root():
    return FileResponse(os.path.join("static", "index.html"))


@app.get("/collection-priorities", response_class=HTMLResponse)
async def collection_priorities():
    collection_cycle = load_collection_cycle(DEFAULT_COLLECTION_CYCLES_PATH)
    if collection_cycle is None:
        raise HTTPException(status_code=404, detail="Collection priorities are not configured.")
    return HTMLResponse(
        render_collection_cycle_page(
            collection_cycle,
            back_href="/static/task-dashboard.html",
        )
    )


@app.get("/collection-priorities/data")
async def collection_priorities_data():
    collection_cycle = load_collection_cycle(DEFAULT_COLLECTION_CYCLES_PATH)
    if collection_cycle is None:
        raise HTTPException(status_code=404, detail="Collection priorities are not configured.")
    return collection_cycle


@app.get("/run-hdx-download-stream")
async def run_hdx_download_stream():
    return stream_script("hdx-download", "scripts/hdx_download.py")
