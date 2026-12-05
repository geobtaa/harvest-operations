"""Dashboard controls for the PASDA S3 comparison and upload scripts."""

import asyncio
import csv
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import yaml
from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from filelock import FileLock, Timeout
from pydantic import BaseModel, ConfigDict, Field


router = APIRouter(prefix="/jobs/pasda/s3")
REPO_ROOT = Path(__file__).resolve().parents[1]
REPORTS = {
    "comparison": "pasda_s3_comparison.csv",
    "preview": "pasda_s3_upload_preview.csv",
    "uploads": "pasda_s3_upload_results.csv",
}


class S3RunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["compare", "preview", "upload"]
    profile: str | None = Field(default=None, max_length=200, pattern=r"^[^\r\n\x00]*$")
    include_changed: bool = False


def load_config():
    with (REPO_ROOT / "config/pasda.yaml").open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def reports_directory(config):
    return REPO_ROOT / config["output_dir"] / "reports"


def script_command(request):
    module = (
        "scripts.compare_pasda_s3"
        if request.action == "compare"
        else "scripts.upload_pasda_s3"
    )
    command = [sys.executable, "-u", "-m", module, "--config", "config/pasda.yaml"]
    if request.profile and request.profile.strip():
        command.extend(["--profile", request.profile.strip()])
    if request.action == "upload":
        command.append("--apply")
    if request.include_changed:
        command.append("--include-changed")
    return command


def event(kind, **values):
    return "data: " + json.dumps({"type": kind, **values}) + "\n\n"


@router.get("/summary")
async def summary():
    config = load_config()
    reports = {}
    for name, filename in REPORTS.items():
        path = reports_directory(config) / filename
        report = {"exists": path.is_file()}
        if report["exists"]:
            with path.open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            field = "status" if name == "comparison" else "result"
            report.update(
                counts=dict(Counter(row.get(field, "unknown") for row in rows)),
                rows=len(rows),
                updated_at=datetime.fromtimestamp(
                    path.stat().st_mtime, timezone.utc
                ).isoformat(),
                url=f"/jobs/pasda/s3/reports/{name}",
            )
        reports[name] = report
    return {
        "profile": config.get("s3_profile") or os.environ.get("AWS_PROFILE", ""),
        "destinations": config.get("s3_destinations", []),
        "reports": reports,
    }


@router.get("/reports/{name}")
async def download_report(name: str):
    if name not in REPORTS:
        raise HTTPException(404, "Unknown S3 report")
    path = reports_directory(load_config()) / REPORTS[name]
    if not path.is_file():
        raise HTTPException(404, "Run this step first to generate its report")
    return FileResponse(path, media_type="text/csv", filename=path.name)


@router.post("/run")
async def run(request: S3RunRequest):
    if request.action == "compare" and request.include_changed:
        raise HTTPException(400, "Replacement option applies only to preview or upload")
    reports_dir = reports_directory(load_config())
    if (
        request.action != "compare"
        and not (reports_dir / REPORTS["comparison"]).is_file()
    ):
        raise HTTPException(400, "Compare with S3 first")
    reports_dir.mkdir(parents=True, exist_ok=True)
    lock = FileLock(reports_dir / ".s3-dashboard.lock")
    try:
        lock.acquire(timeout=0)
    except Timeout as exc:
        raise HTTPException(
            409, "An S3 operation is already running; wait for it to finish"
        ) from exc

    async def stream():
        process = None
        try:
            yield event("log", message=f"Starting S3 {request.action}...")
            process = await asyncio.create_subprocess_exec(
                *script_command(request),
                cwd=REPO_ROOT,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            while True:
                line = await process.stdout.readline()
                if not line:
                    break
                yield event(
                    "log", message=line.decode("utf-8", errors="replace").rstrip()
                )
            code = await process.wait()
            yield event("complete", success=code == 0, exit_code=code)
        except Exception as exc:
            yield event("log", message=f"Could not run S3 operation: {exc}")
            yield event("complete", success=False, exit_code=None)
        finally:
            try:
                if process is not None and process.returncode is None:
                    process.terminate()
                    try:
                        await asyncio.wait_for(process.wait(), timeout=5)
                    except asyncio.TimeoutError:
                        process.kill()
                        await process.wait()
            finally:
                lock.release()

    return StreamingResponse(
        stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"}
    )
