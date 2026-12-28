import asyncio
import contextlib
import csv
from datetime import date
from html import escape
import os
from pathlib import Path
import random
import sys
import tempfile

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.responses import HTMLResponse
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
import yaml

from dashboard.build_pages_site import (
    DEFAULT_COLLECTION_CYCLES_PATH,
    load_collection_cycle,
    render_collection_cycle_page,
)
from harvesters.oai_qdc import OaiQdcHarvester
from routers import arcgis_curation as arcgis_curation_router
from routers import ckan_curation as ckan_curation_router
from routers import jobs as jobs_router
from routers import oai_pmh as oai_pmh_router
from routers import pasda_s3 as pasda_s3_router
from routers import portal_review as portal_review_router
from routers import schema as schema_router
from routers import socrata_curation as socrata_curation_router
from utils.oai_pmh import load_configured_sets
from utils.registry_uploads import upload_notes

# Initialize app
app = FastAPI()

def resolve_config_path(path_value: str, config_path: str | None = None) -> str:
    candidate = os.path.expanduser(path_value)
    if os.path.isabs(candidate):
        return candidate

    project_candidate = os.path.abspath(candidate)
    if os.path.exists(project_candidate):
        return project_candidate

    if config_path:
        config_candidate = os.path.abspath(
            os.path.join(os.path.dirname(config_path), candidate)
        )
        if os.path.exists(config_candidate):
            return config_candidate

    return project_candidate


def load_yaml_config(config_path: str) -> dict:
    with open(config_path, encoding="utf-8") as handle:
        return yaml.safe_load(handle) or {}


def format_sse_message(message: str) -> str:
    lines = str(message).splitlines() or [""]
    return "".join(f"data: {line}\n" for line in lines) + "\n"


class QueueLogWriter:
    def __init__(self, queue: asyncio.Queue, loop: asyncio.AbstractEventLoop):
        self.queue = queue
        self.loop = loop
        self.buffer = ""

    def write(self, text: str) -> int:
        self.buffer += text
        while "\n" in self.buffer:
            line, self.buffer = self.buffer.split("\n", 1)
            self.loop.call_soon_threadsafe(self.queue.put_nowait, line)
        return len(text)

    def flush(self) -> None:
        if self.buffer:
            self.loop.call_soon_threadsafe(self.queue.put_nowait, self.buffer)
            self.buffer = ""


def create_arcgis_test_input_csv(source_csv: str, sample_size: int = 3) -> tuple[str, int]:
    """
    Create a temporary ArcGIS workflow input CSV containing a random subset of rows.
    Returns the temp file path and the number of sampled rows written.
    """
    with open(source_csv, newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        fieldnames = reader.fieldnames or []
        rows = list(reader)

    if not fieldnames:
        raise ValueError(f"ArcGIS input CSV is missing headers: {source_csv}")
    if not rows:
        raise ValueError(f"ArcGIS input CSV has no rows to sample: {source_csv}")

    selected_rows = random.sample(rows, k=min(sample_size, len(rows)))
    temp_handle = tempfile.NamedTemporaryFile(
        mode="w",
        newline="",
        encoding="utf-8",
        suffix=".csv",
        delete=False,
    )
    try:
        writer = csv.DictWriter(temp_handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(selected_rows)
    finally:
        temp_handle.close()

    return temp_handle.name, len(selected_rows)


def arcgis_test_run_config(config: dict, temp_input_path: str) -> dict:
    """Keep a test run's files apart from the day's real outputs, report, and registry."""
    return {
        **config,
        "input_csv": temp_input_path,
        "build_uploads": False,
        "output_primary_csv": "outputs/test_arcgis_primary.csv",
        "output_distributions_csv": "outputs/test_arcgis_distributions.csv",
        "output_report_csv": "outputs/test_arcgis_report.csv",
    }


def load_sets_from_csv(
    csv_path: str,
    set_column: str = "set",
    title_column: str = "title",
) -> list[dict]:
    sets: list[dict] = []
    with open(csv_path, newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            set_spec = str(row.get(set_column, "")).strip()
            set_title = str(row.get(title_column, "")).strip()
            if not set_spec:
                continue
            sets.append({"set_spec": set_spec, "set_title": set_title})
    return sets


def build_oai_qdc_ui_sources() -> list[dict]:
    sources: list[dict] = []

    for config_path_obj in sorted(Path("config").glob("*.yaml")):
        config_path = str(config_path_obj)
        config = load_yaml_config(config_path)
        if config.get("type") != "oai_qdc":
            continue
        job_id = config_path_obj.stem
        sets = load_configured_sets(
            config,
            Path(__file__).resolve().parent,
            config_path_obj.resolve(),
            required=False,
        )

        sources.append(
            {
                "job_id": job_id,
                "label": config.get("source_name") or config.get("name") or job_id,
                "base_url": config.get("oai_base_url", ""),
                "metadata_prefix": config.get("metadata_prefix", "oai_qdc"),
                "download_dir": config.get("oai_download_dir", ""),
                "sets": sets,
            }
        )

    return sources

# Register routers
app.include_router(schema_router.router)
app.include_router(jobs_router.router)
app.include_router(arcgis_curation_router.router)
app.include_router(ckan_curation_router.router)
app.include_router(socrata_curation_router.router)
app.include_router(oai_pmh_router.router)
app.include_router(pasda_s3_router.router)
app.include_router(portal_review_router.router)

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


@app.get("/oai-qdc-sources")
async def oai_qdc_sources():
    return {"sources": build_oai_qdc_ui_sources()}

# Manual trigger for ArcGIS harvester
@app.post("/run-arcgis")
async def run_arcgis_harvester(test_run: bool = Query(default=False)):
    from harvesters.arcgis import ArcGISHarvester

    config_path = "config/arcgis.yaml"
    with open(config_path, "r") as f:
        config = yaml.safe_load(f)

    temp_input_path = None
    test_run_message = ""
    upload_message = ""
    if test_run:
        temp_input_path, selected_count = create_arcgis_test_input_csv(config["input_csv"])
        config = arcgis_test_run_config(config, temp_input_path)
        test_run_message = f"<p>Test run used {selected_count} randomly selected hubs.</p>"

    try:
        harvester = ArcGISHarvester(config)
        harvester.load_reference_data()

        records = harvester.fetch()
        parsed = harvester.parse(records)
        flat = harvester.flatten(parsed)
        df = harvester.build_dataframe(flat)
        df = harvester.derive_fields(df)
        df = harvester.add_defaults(df)
        df = harvester.add_provenance(df)
        df = harvester.clean(df)
        harvester.validate(df)
        results = harvester.write_outputs(df)
        upload_summary = harvester.build_uploads(results)
        if upload_summary is not None:
            results["upload_summary"] = upload_summary
            if upload_summary.get("status") == "created":
                upload_message = (
                    "<p>Built upload files: "
                    f"{upload_summary['primary_upload_csv']}, "
                    f"{upload_summary['distributions_new_csv']}, "
                    f"{upload_summary['distributions_delete_csv']}.</p>"
                )
                upload_message += "".join(
                    f"<p>{escape(note)}</p>" for note in upload_notes(upload_summary)
                )
            else:
                upload_message = (
                    "<p>Upload files not built: "
                    f"{upload_summary.get('reason', 'No reason provided.')}.</p>"
                )
    finally:
        if temp_input_path and os.path.exists(temp_input_path):
            os.unlink(temp_input_path)

    return HTMLResponse(content=f"""
        <html>
          <head><title>Harvester Run Complete</title></head>
          <body>
            <h2>Harvester completed!</h2>
            {test_run_message}
            {upload_message}
            <p>Check the output folder for results.</p>
            <p><a href="/static/arcgis.html">Back</a></p>
          </body>
        </html>
    """, status_code=200)

@app.get("/run-arcgis-stream")
async def run_arcgis_stream(test_run: bool = Query(default=False)):
    from harvesters.arcgis import ArcGISHarvester
    import yaml

    async def event_stream():
        config_path = "config/arcgis.yaml"
        with open(config_path, "r") as f:
            config = yaml.safe_load(f)

        temp_input_path = None
        if test_run:
            temp_input_path, selected_count = create_arcgis_test_input_csv(config["input_csv"])
            config = arcgis_test_run_config(config, temp_input_path)
            yield (
                f"data: Test run enabled. Using {selected_count} randomly selected hubs "
                f"from py-arcgis-hub.csv.\n\n"
            )

        try:
            harvester = ArcGISHarvester(config)
            harvester.load_reference_data()

            fetched_records = []
            for item in harvester.fetch():
                if isinstance(item, str):
                    # Just yield the message — it was already formatted in arcgis.py
                    yield f"data: {item}\n\n"
                else:
                    fetched_records.append(item)

                await asyncio.sleep(0.1)  # <— allow the event loop to yield control


            # Proceed with the remaining steps
            yield f"data: Finished fetching {len(fetched_records)} records. Now parsing...\n\n"
            parsed = harvester.parse(fetched_records)
            flat = harvester.flatten(parsed)
            df = harvester.build_dataframe(flat)
            df = harvester.derive_fields(df)
            df = harvester.add_defaults(df)
            df = harvester.add_provenance(df)
            df = harvester.clean(df)
            harvester.validate(df)
            results = harvester.write_outputs(df)
            upload_summary = harvester.build_uploads(results)
            if upload_summary is not None:
                results["upload_summary"] = upload_summary
                if upload_summary.get("status") == "created":
                    yield (
                        "data: Built upload files: "
                        f"{upload_summary['primary_upload_csv']}, "
                        f"{upload_summary['distributions_new_csv']}, "
                        f"{upload_summary['distributions_delete_csv']}.\n\n"
                    )
                    for note in upload_notes(upload_summary):
                        yield format_sse_message(note)
                else:
                    yield (
                        "data: Upload files not built: "
                        f"{upload_summary.get('reason', 'No reason provided.')}.\n\n"
                    )

            yield "data: Harvester complete! Check the output folder.\n\n"
            yield "data: DONE\n\n"
        finally:
            if temp_input_path and os.path.exists(temp_input_path):
                os.unlink(temp_input_path)

    return StreamingResponse(event_stream(), media_type="text/event-stream")\
    
@app.get("/run-socrata-stream")
async def run_socrata_stream():
    from harvesters.socrata import SocrataHarvester

    async def event_stream():
        stage = "loading configuration"
        try:
            yield format_sse_message(
                "Starting Socrata harvest. Progress and output paths will appear here."
            )
            config = load_yaml_config("config/socrata.yaml")
            harvester = SocrataHarvester(config)

            stage = "loading reference data"
            yield format_sse_message("Loading themes and website metadata defaults...")
            harvester.load_reference_data()

            stage = "fetching Socrata portals"
            fetched_records = []
            for item in harvester.fetch():
                if isinstance(item, str):
                    yield format_sse_message(item)
                else:
                    fetched_records.append(item)
                await asyncio.sleep(0.1)

            yield format_sse_message(
                f"Finished fetching {len(fetched_records)} portal responses. "
                "Flattening dataset metadata..."
            )
            stage = "flattening fetched metadata"
            parsed = harvester.parse(fetched_records)
            flat = harvester.flatten(parsed)
            yield format_sse_message(
                f"Found {len(flat)} dataset candidates across the fetched portals."
            )

            stage = "mapping and deriving metadata"
            df = harvester.build_dataframe(flat)
            yield format_sse_message(
                f"Kept {len(df)} GIS/map datasets after Socrata filtering. "
                "Deriving normalized metadata fields..."
            )
            df = harvester.derive_fields(df)
            df = harvester.add_defaults(df)
            df = harvester.add_provenance(df)

            stage = "cleaning and validating metadata"
            yield format_sse_message(
                f"Cleaning and validating {len(df)} primary output rows..."
            )
            df = harvester.clean(df)
            harvester.validate(df)

            stage = "checking GeoJSON links and writing outputs"
            yield format_sse_message(
                "Checking GeoJSON links and writing full output files. "
                "This network-validation stage can take several minutes."
            )
            results = harvester.write_outputs(df)
            output_lines = [
                f"Primary output ({len(df)} rows): {results['primary_csv']}",
            ]
            if results.get("distributions_csv"):
                output_lines.append(
                    f"Distribution output: {results['distributions_csv']}"
                )
            if results.get("report_csv"):
                output_lines.append(f"Harvest report: {results['report_csv']}")
            yield format_sse_message("\n".join(output_lines))

            stage = "building registry upload deltas"
            yield format_sse_message(
                "Comparing current outputs with the Socrata registries..."
            )
            upload_summary = harvester.build_uploads(results)
            if upload_summary is not None:
                results["upload_summary"] = upload_summary
                if upload_summary.get("status") == "created":
                    changed_count = len(
                        upload_summary.get("changed_distribution_ids", [])
                    )
                    yield format_sse_message(
                        "Upload deltas created: "
                        f"{upload_summary.get('new_count', 0)} new primary, "
                        f"{upload_summary.get('retired_count', 0)} retired primary, "
                        f"{upload_summary.get('distribution_new_count', 0)} "
                        "distribution rows added, "
                        f"{upload_summary.get('distribution_delete_count', 0)} "
                        "distribution rows deleted, "
                        f"{changed_count} existing records with distribution changes."
                    )
                    yield format_sse_message(
                        "Upload files:\n"
                        f"{upload_summary['primary_upload_csv']}\n"
                        f"{upload_summary['distributions_new_csv']}\n"
                        f"{upload_summary['distributions_delete_csv']}"
                    )
                    yield format_sse_message(
                        "Registry snapshots updated:\n"
                        f"{upload_summary['primary_registry_csv']}\n"
                        f"{upload_summary['distributions_registry_csv']}"
                    )
                    for note in upload_notes(upload_summary):
                        yield format_sse_message(note)
                else:
                    yield format_sse_message(
                        "Upload files not built: "
                        f"{upload_summary.get('reason', 'No reason provided.')}."
                    )
            else:
                yield format_sse_message(
                    "Registry upload delta generation is disabled for this run."
                )

            yield format_sse_message("Socrata harvest completed successfully.")
        except Exception as exc:
            message = (
                f"ERROR during {stage}: {type(exc).__name__}: {exc}"
            )
            print(f"[Socrata stream] {message}")
            yield format_sse_message(message)
        finally:
            yield format_sse_message("DONE")

    return StreamingResponse(event_stream(), media_type="text/event-stream")

@app.get("/run-ckan-stream")
async def run_ckan_stream():
    from harvesters.ckan import CkanHarvester

    async def event_stream():
        config_path = "config/ckan.yaml"
        with open(config_path, "r") as f:
            config = yaml.safe_load(f)

        harvester = CkanHarvester(config)
        harvester.load_reference_data()

        fetched_records = []
        for item in harvester.fetch():
            if isinstance(item, str):
                yield format_sse_message(item)
            else:
                fetched_records.append(item)

            await asyncio.sleep(0.1)

        yield format_sse_message(
            f"Finished fetching {len(fetched_records)} records. Now parsing..."
        )
        parsed = harvester.parse(fetched_records)
        flat = harvester.flatten(parsed)
        df = harvester.build_dataframe(flat)
        df = harvester.derive_fields(df)
        df = harvester.add_defaults(df)
        df = harvester.add_provenance(df)
        df = harvester.clean(df)
        harvester.validate(df)
        results = harvester.write_outputs(df)
        upload_summary = harvester.build_uploads(results)
        if upload_summary is not None:
            results["upload_summary"] = upload_summary
            if upload_summary.get("status") == "created":
                yield format_sse_message(
                    "Built upload files: "
                    f"{upload_summary['primary_upload_csv']}, "
                    f"{upload_summary['distributions_new_csv']}, "
                    f"{upload_summary['distributions_delete_csv']}."
                )
                for note in upload_notes(upload_summary):
                    yield format_sse_message(note)
            else:
                yield format_sse_message(
                    "Upload files not built: "
                    f"{upload_summary.get('reason', 'No reason provided.')}."
                )

        yield format_sse_message("CKAN harvest complete. Check output folder.")
        yield format_sse_message("DONE")

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/run-standalone-websites-stream")
async def run_standalone_websites_stream():
    from harvesters.standalone_websites import StandaloneWebsiteLinkChecker

    async def event_stream():
        queue: asyncio.Queue = asyncio.Queue()
        loop = asyncio.get_running_loop()

        def run_link_check():
            writer = QueueLogWriter(queue, loop)
            try:
                with contextlib.redirect_stdout(writer), contextlib.redirect_stderr(writer):
                    config = load_yaml_config("config/standalone-websites.yaml")
                    results = StandaloneWebsiteLinkChecker(config).harvest_pipeline()
                    print(
                        "[Standalone websites] Complete: "
                        f"{results['active_count']} active, "
                        f"{results['inactive_count']} inactive, "
                        f"{results['skipped_count']} skipped."
                    )
                    print(f"[Standalone websites] Output: {results['primary_csv']}")
                    print(f"[Standalone websites] Report: {results['report_csv']}")
            except Exception as exc:
                print(f"[Standalone websites] ERROR: {exc}")
            finally:
                writer.flush()
                loop.call_soon_threadsafe(queue.put_nowait, "DONE")

        task = asyncio.create_task(asyncio.to_thread(run_link_check))
        while True:
            message = await queue.get()
            yield format_sse_message(message)
            if message == "DONE":
                break
        await task

    return StreamingResponse(event_stream(), media_type="text/event-stream")

@app.get("/run-pasda-stream")
async def run_pasda_stream():
    from harvesters.pasda import PasdaHarvester

    async def event_stream():
        queue: asyncio.Queue = asyncio.Queue()
        loop = asyncio.get_running_loop()

        def run_harvest_with_streamed_logs():
            writer = QueueLogWriter(queue, loop)
            try:
                with contextlib.redirect_stdout(writer), contextlib.redirect_stderr(writer):
                    config_path = "config/pasda.yaml"
                    with open(config_path, encoding="utf-8") as f:
                        config = yaml.safe_load(f)

                    harvester = PasdaHarvester(config)
                    harvester.load_reference_data()

                    print("[PASDA] Starting PASDA metadata-directory harvest...")
                    raw_metadata = harvester.fetch()
                    print("[PASDA] Built metadata manifest and cached XML files, now parsing...")

                    parsed = harvester.parse(raw_metadata)
                    flat = harvester.flatten(parsed)
                    df = harvester.build_dataframe(flat)
                    df = harvester.derive_fields(df)
                    df = harvester.add_defaults(df)
                    df = harvester.add_provenance(df)
                    df = harvester.clean(df)
                    harvester.validate(df)
                    results = harvester.write_outputs(df)
                    upload_summary = harvester.build_uploads(results)
                    if upload_summary is not None:
                        results["upload_summary"] = upload_summary
                        if upload_summary.get("status") == "created":
                            print(
                                "[PASDA] Built upload files: "
                                f"{upload_summary['primary_upload_csv']}, "
                                f"{upload_summary['distributions_new_csv']}, "
                                f"{upload_summary['distributions_delete_csv']}."
                            )
                        else:
                            print(
                                "[PASDA] Upload files not built: "
                                f"{upload_summary.get('reason', 'No reason provided.')}."
                            )
                    for label, path in results.items():
                        if isinstance(path, str):
                            print(f"[PASDA] Output {label}: {path}")

                    print("[PASDA] PASDA harvest complete. Check output folder.")
            except Exception as exc:
                print(f"[PASDA] ERROR: {exc}")
            finally:
                writer.flush()
                loop.call_soon_threadsafe(queue.put_nowait, "DONE")

        task = asyncio.create_task(asyncio.to_thread(run_harvest_with_streamed_logs))
        while True:
            message = await queue.get()
            yield format_sse_message(message)
            if message == "DONE":
                break
        await task

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/run-pasda-portal-stream")
async def run_pasda_portal_stream():
    from harvesters.pasda_portal import PasdaPortalHarvester

    async def event_stream():
        config_path = "config/pasda-portal.yaml"
        with open(config_path, "r") as f:
            config = yaml.safe_load(f)

        harvester = PasdaPortalHarvester(config)
        harvester.load_reference_data()

        yield "data: Starting PASDA portal harvest...\n\n"
        raw_html = harvester.fetch()
        yield "data: Fetched saved PASDA portal HTML, now parsing...\n\n"

        parsed = harvester.parse(raw_html)
        flat = harvester.flatten(parsed)
        df = harvester.build_dataframe(flat)
        df = harvester.derive_fields(df)
        df = harvester.add_defaults(df)
        df = harvester.add_provenance(df)
        df = harvester.clean(df)
        harvester.validate(df)
        results = harvester.write_outputs(df)
        upload_summary = harvester.build_uploads(results)
        if upload_summary is not None:
            results["upload_summary"] = upload_summary
            if upload_summary.get("status") == "created":
                yield (
                    "data: Built upload files: "
                    f"{upload_summary['primary_upload_csv']}, "
                    f"{upload_summary['distributions_new_csv']}, "
                    f"{upload_summary['distributions_delete_csv']}.\n\n"
                )
            else:
                yield (
                    "data: Upload files not built: "
                    f"{upload_summary.get('reason', 'No reason provided.')}.\n\n"
                )

        yield "data: PASDA portal harvest complete. Check output folder.\n\n"
        yield "data: DONE\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/run-hdx-stream")
async def run_hsx_stream():
    from harvesters.hdx import HdxHarvester

    async def event_stream():
        config_path = "config/hdx.yaml"
        with open(config_path, "r") as f:
            config = yaml.safe_load(f)

        harvester = HdxHarvester(config)
        harvester.load_reference_data()

        yield "data: Starting HDX harvest...\n\n"
        raw_html = harvester.fetch()
        yield "data: Fetched JSON, now parsing...\n\n"

        parsed = harvester.parse(raw_html)
        flat = harvester.flatten(parsed)
        df = harvester.build_dataframe(flat)
        df = harvester.derive_fields(df)
        df = harvester.add_defaults(df)
        df = harvester.add_provenance(df)
        df = harvester.clean(df)
        harvester.validate(df)
        results = harvester.write_outputs(df)
        upload_summary = harvester.build_uploads(results)
        if upload_summary is not None:
            results["upload_summary"] = upload_summary
            if upload_summary.get("status") == "created":
                yield (
                    "data: Built upload files: "
                    f"{upload_summary['primary_upload_csv']}, "
                    f"{upload_summary['distributions_new_csv']}, "
                    f"{upload_summary['distributions_delete_csv']}.\n\n"
                )
            else:
                yield (
                    "data: Upload files not built: "
                    f"{upload_summary.get('reason', 'No reason provided.')}.\n\n"
                )

        yield "data: HDX harvest complete. Check output folder.\n\n"
        yield "data: DONE\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/run-hdx-download-stream")
async def run_hdx_download_stream():
    async def event_stream():
        project_root = os.path.dirname(os.path.abspath(__file__))
        script_path = os.path.join(project_root, "scripts", "hdx_download.py")

        yield format_sse_message("Starting HDX metadata download...")
        try:
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-u",
                script_path,
                cwd=project_root,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
        except Exception as exc:
            yield format_sse_message(f"ERROR: Could not start hdx_download.py: {exc}")
            yield format_sse_message("DONE")
            return

        if process.stdout is not None:
            while True:
                line = await process.stdout.readline()
                if not line:
                    break
                yield format_sse_message(line.decode("utf-8", errors="replace").rstrip())

        return_code = await process.wait()
        if return_code == 0:
            yield format_sse_message("HDX metadata download complete.")
        else:
            yield format_sse_message(
                f"ERROR: hdx_download.py exited with status {return_code}."
            )
        yield format_sse_message("DONE")

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/run-umedia-stream")
async def run_umedia_stream(
    date_added_on_or_after: date = Query(
        ...,
        description="Harvest records whose date_added value is on or after this date.",
    ),
):
    from harvesters.umedia import UmediaHarvester

    async def event_stream():
        stage = "loading configuration"
        try:
            cutoff = date_added_on_or_after.isoformat()
            yield format_sse_message(
                f"Starting uMedia harvest for records added on or after {cutoff}."
            )

            config = dict(load_yaml_config("config/umedia.yaml"))
            config["date_added_on_or_after"] = cutoff
            harvester = UmediaHarvester(config)

            stage = "loading reference data"
            yield format_sse_message("Loading schemas, themes, and language mappings...")
            harvester.load_reference_data()

            stage = "fetching uMedia metadata"
            yield format_sse_message(
                "Fetching paginated uMedia metadata. Date filtering is applied from "
                "each record's date_added field after retrieval."
            )
            raw = harvester.fetch()
            yield format_sse_message(f"Fetched {len(raw)} source record(s).")

            stage = "filtering and mapping metadata"
            parsed = harvester.parse(raw)
            flat = harvester.flatten(parsed)
            yield format_sse_message(
                f"Kept {len(flat)} record(s) added on or after {cutoff}. "
                "Building schema fields..."
            )
            df = harvester.build_dataframe(flat)
            df = harvester.derive_fields(df)
            df = harvester.add_defaults(df)
            df = harvester.add_provenance(df)

            stage = "cleaning and validating metadata"
            yield format_sse_message(f"Cleaning and validating {len(df)} row(s)...")
            df = harvester.clean(df)
            harvester.validate(df)

            stage = "writing outputs"
            results = harvester.write_outputs(df)
            output_lines = [f"Primary output: {results['primary_csv']}"]
            if results.get("distributions_csv"):
                output_lines.append(
                    f"Distribution output: {results['distributions_csv']}"
                )
            output_lines.append(
                "Upload deltas were skipped because this is a date-filtered partial harvest."
            )
            yield format_sse_message("\n".join(output_lines))
            yield format_sse_message("uMedia harvest completed successfully.")
        except Exception as exc:
            message = f"ERROR during {stage}: {type(exc).__name__}: {exc}"
            print(f"[uMedia stream] {message}")
            yield format_sse_message(message)
        finally:
            yield format_sse_message("DONE")

    return StreamingResponse(event_stream(), media_type="text/event-stream")

@app.get("/run-isgs-stream")
async def run_isgs_stream():
    from harvesters.isgs import IsgsHarvester
    import yaml

    async def event_stream():
        config_path = "config/isgs.yaml"
        with open(config_path, "r") as f:
            config = yaml.safe_load(f)

        harvester = IsgsHarvester(config)
        harvester.load_reference_data()

        fetched_records = []
        # This loop works because fetch() is a generator
        for item in harvester.fetch():
            # The ISGS harvester only yields data tuples, not status strings,
            # but we keep the structure for consistency.
            if isinstance(item, str):
                yield f"data: {item}\n\n"
            else:
                fetched_records.append(item)

            # A small sleep helps keep the stream responsive
            await asyncio.sleep(0.01)


        # Proceed with the remaining steps, which now work correctly
        yield f"data: Finished fetching {len(fetched_records)} records. Now parsing...\n\n"
        
        # The parse method now correctly accepts the full list
        parsed = harvester.parse(fetched_records)
        
        flat = harvester.flatten(parsed)
        df = harvester.build_dataframe(flat)
        df = harvester.derive_fields(df)
        df = harvester.add_defaults(df)
        df = harvester.add_provenance(df)
        df = harvester.clean(df)
        harvester.validate(df)
        harvester.write_outputs(df)

        yield "data: Harvester complete! Check the output folder.\n\n"
        yield "data: DONE\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/run-oai-qdc-stream")
async def run_oai_qdc_stream(
    source: str = Query(..., description="OAI QDC job id."),
    set_spec: str = Query(..., description="OAI set spec to harvest, or '__all__'."),
):
    source_map = {item["job_id"]: item for item in build_oai_qdc_ui_sources()}
    selected_source = source_map.get(source)
    if not selected_source:
        raise HTTPException(status_code=404, detail=f"Unknown OAI QDC source '{source}'.")

    run_all_sets = set_spec == "__all__"
    selected_set = None if run_all_sets else next(
        (item for item in selected_source["sets"] if item["set_spec"] == set_spec),
        None,
    )
    if not run_all_sets and not selected_set:
        raise HTTPException(
            status_code=404,
            detail=f"Set '{set_spec}' was not found for source '{source}'.",
        )

    async def event_stream():
        temp_sets_path = None

        try:
            config_path = os.path.join("config", f"{source}.yaml")
            config = load_yaml_config(config_path)
            config = dict(config)

            if not run_all_sets:
                set_column = config.get("sets_csv_set_column", "set")
                title_column = config.get("sets_csv_title_column", "title")

                fd, temp_sets_path = tempfile.mkstemp(
                    prefix=f"{source}-",
                    suffix="-sets.csv",
                )
                os.close(fd)

                with open(temp_sets_path, "w", newline="", encoding="utf-8") as handle:
                    writer = csv.DictWriter(handle, fieldnames=[set_column, title_column])
                    writer.writeheader()
                    writer.writerow(
                        {
                            set_column: selected_set["set_spec"],
                            title_column: selected_set["set_title"],
                        }
                    )

                config.pop("sets", None)
                config["sets_csv"] = temp_sets_path

            harvester = OaiQdcHarvester(config)
            harvester.load_reference_data()

            if run_all_sets:
                yield (
                    f"data: Running OAI QDC harvest for {selected_source['label']} "
                    f"across all configured sets ({len(selected_source['sets'])}).\n\n"
                )
            else:
                set_label = selected_set["set_title"] or selected_set["set_spec"]
                yield f"data: Running OAI QDC harvest for {selected_source['label']} -> {set_label}.\n\n"
            yield (
                "data: This job reads previously downloaded local XML. "
                "If files are missing, run scripts/oai_download.py first.\n\n"
            )
            await asyncio.sleep(0.01)

            raw = harvester.fetch()
            yield f"data: Loaded {len(raw)} local XML page(s). Now parsing...\n\n"
            await asyncio.sleep(0.01)

            parsed = harvester.parse(raw)
            flat = harvester.flatten(parsed)
            yield f"data: Prepared {len(flat)} record(s). Now building outputs...\n\n"
            await asyncio.sleep(0.01)

            df = harvester.build_dataframe(flat)
            df = harvester.derive_fields(df)
            df = harvester.add_defaults(df)
            df = harvester.add_provenance(df)
            df = harvester.clean(df)
            harvester.validate(df)
            results = harvester.write_outputs(df)

            yield f"data: Wrote primary CSV to {results['primary_csv']}\n\n"
            if "distributions_csv" in results:
                yield f"data: Wrote distributions CSV to {results['distributions_csv']}\n\n"
            yield "data: OAI QDC harvest complete.\n\n"
            yield "data: DONE\n\n"
        except Exception as exc:
            yield f"data: ERROR: {exc}\n\n"
            yield "data: DONE\n\n"
        finally:
            if temp_sets_path and os.path.exists(temp_sets_path):
                os.remove(temp_sets_path)

    return StreamingResponse(event_stream(), media_type="text/event-stream")
