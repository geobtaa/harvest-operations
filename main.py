import asyncio
import contextlib
import csv
from datetime import date
import os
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
from routers import arcgis_curation as arcgis_curation_router
from routers import ckan_curation as ckan_curation_router
from routers import jobs as jobs_router
from routers import oai_pmh as oai_pmh_router
from routers import pasda_s3 as pasda_s3_router
from routers import portal_review as portal_review_router
from routers import socrata_curation as socrata_curation_router
from utils.registry_uploads import upload_notes

# Initialize app
app = FastAPI()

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


# Register routers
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
