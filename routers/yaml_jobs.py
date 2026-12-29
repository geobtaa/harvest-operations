"""Read, create, and save the YAML job files that people edit in the browser."""

import hashlib
import os
from pathlib import Path
import tempfile
from typing import Any

from fastapi import HTTPException
from pydantic import BaseModel
import yaml

from utils.oai_pmh import JOB_ID_PATTERN


class CreateJobRequest(BaseModel):
    job_id: str


class SaveJobRequest(BaseModel):
    job_id: str
    content: str
    expected_sha256: str


def validate_job_id(job_id: str) -> str:
    cleaned_job_id = job_id.strip()
    if not JOB_ID_PATTERN.fullmatch(cleaned_job_id):
        raise HTTPException(
            status_code=400,
            detail=(
                "Job ID must start with a letter or number and contain only "
                "letters, numbers, periods, underscores, or hyphens."
            ),
        )
    return cleaned_job_id


def yaml_content_sha256(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def load_job_yaml(config_path: Path) -> dict[str, Any]:
    try:
        config = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError) as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Could not read {config_path.name}: {exc}",
        ) from exc
    if not isinstance(config, dict):
        raise HTTPException(
            status_code=400,
            detail=f"{config_path.name} must contain a YAML mapping.",
        )
    return config


def write_new_job_config(config_path: Path, content: str) -> None:
    """Create a job without overwriting a file created by another request."""
    config_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        descriptor = os.open(
            config_path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o644,
        )
    except FileExistsError as exc:
        raise HTTPException(
            status_code=409,
            detail=f"A job named '{config_path.stem}' already exists.",
        ) from exc
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(content)
    except OSError:
        config_path.unlink(missing_ok=True)
        raise


def replace_job_config(config_path: Path, content: str) -> None:
    """Atomically replace a job file after its conflict check succeeds."""
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=config_path.parent,
            prefix=f".{config_path.stem}-",
            suffix=".yaml.tmp",
            delete=False,
        ) as handle:
            handle.write(content)
            temporary_path = Path(handle.name)
        temporary_path.chmod(0o644)
        os.replace(temporary_path, config_path)
    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()
