"""The steps that every curation pipeline shares.

The ArcGIS, Socrata, and CKAN pipelines each find and download their own data. The steps here
do the rest: checking the job file, writing metadata, recording the manual review, embedding
metadata, making thumbnails and PMTiles, zipping, and saving a run record.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pandas as pd


REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from utils.geometry_repair import repair_geometry_fields  # noqa: E402
from utils.harvester_helpers import read_csv_rows  # noqa: E402

from curation.embed_qgis_metadata import (  # noqa: E402
    embed_metadata_directory,
    get_default_template_path,
)
from curation.thumbnails import create_vector_thumbnail  # noqa: E402
from curation.zip_geopackages import zip_one_geopackage  # noqa: E402


LOGGER = logging.getLogger(__name__)
RUN_RECORDS_ROOT = REPO_ROOT / "curation" / "run_records"
DEFAULT_REQUIRED_REVIEW_FIELDS = (
    "filename",
    "ID",
    "Title",
    "Description",
    "Creator",
    "Publisher",
    "Provider",
    "Resource Class",
    "Rights",
    "Access Rights",
)
NANOID_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
NANOID_LENGTH = 12
DICTIONARY_COLUMNS = (
    "friendlier_id",
    "field_name",
    "field_type",
    "values",
    "definition",
    "definition_source",
    "parent_field_name",
    "position",
)
SNAPSHOT_REQUIRED_STAGES = (
    "metadata",
    "download",
    "enrich",
    "dictionaries",
    "embed",
    "thumbnails",
    "derivatives",
    "zip",
)
RESOURCE_ARTIFACT_ROLES = {
    ".gpkg": "geopackage",
    ".fgb": "flatgeobuf",
    ".pmtiles": "pmtiles",
    ".png": "thumbnail",
    ".csv": "data_dictionary",
    ".zip": "geopackage_archive",
}


class CurationConfigError(ValueError):
    """Raised when a curation YAML file does not satisfy the input contract."""


class CurationJob:
    """What the shared steps need from a job, and where its files go.

    Each pipeline's JobConfig is one of these, with its own settings added.
    """

    config_path: Path
    job_id: str
    work_dir: Path
    hub_name: str
    hub_landing_page: str
    website_reference_id: str
    websites_csv: Path
    records: tuple[Any, ...]
    required_review_fields: tuple[str, ...]
    pmtiles_config: Path | None

    @property
    def metadata_path(self) -> Path:
        return self.work_dir / "metadata" / "metadata.csv"

    @property
    def manifest_path(self) -> Path:
        return self.work_dir / "manifest.json"

    def resource_dir(self, filename: str) -> Path:
        return self.work_dir / Path(filename).stem

    def gpkg_path(self, filename: str) -> Path:
        return self.resource_dir(filename) / filename

    def dictionary_path(self, filename: str) -> Path:
        stem = Path(filename).stem
        return self.resource_dir(filename) / f"{stem}.csv"

    def thumbnail_path(self, filename: str) -> Path:
        stem = Path(filename).stem
        return self.resource_dir(filename) / f"{stem}.png"

    @property
    def report_dir(self) -> Path:
        return self.work_dir / "reports"


@dataclass(frozen=True)
class FileNaming:
    """The prefix and download year shared by every output filename in a job."""

    city_abbreviation: str
    download_year: str

    def filename_stem(self, theme: str) -> str:
        return f"{self.city_abbreviation}_{theme}_{self.download_year}"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def require_mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise CurationConfigError(f"{label} must be a mapping")
    return value


def required_text(mapping: dict[str, Any], key: str, label: str) -> str:
    value = str(mapping.get(key, "")).strip()
    if not value:
        raise CurationConfigError(f"Missing required value: {label}.{key}")
    return value


def required_string(mapping: dict[str, Any], key: str, label: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        raise CurationConfigError(
            f"{label}.{key} must be a quoted, non-empty YAML string"
        )
    return value.strip()


def http_origin(value: str, label: str) -> str:
    parsed = urlsplit(value.strip())
    if (
        parsed.scheme.casefold() not in {"http", "https"}
        or not parsed.netloc
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
    ):
        raise CurationConfigError(f"{label} must be an HTTP(S) origin without a path")
    return urlunsplit((parsed.scheme, parsed.netloc, "", "", ""))


def resolve_path(value: str, config_path: Path) -> Path:
    path = Path(value).expanduser()
    return (
        path.resolve() if path.is_absolute() else (config_path.parent / path).resolve()
    )


def load_export_date(metadata_raw: dict[str, Any]) -> date:
    try:
        return date.fromisoformat(
            required_text(metadata_raw, "export_date", "metadata")
        )
    except CurationConfigError:
        raise
    except ValueError as exc:
        raise CurationConfigError("metadata.export_date must use YYYY-MM-DD") from exc


def load_file_naming(value: Any, export_date: date) -> FileNaming:
    """Validate the file_naming section that all three pipelines share."""
    naming_raw = require_mapping(value, "file_naming")
    city_abbreviation = required_text(naming_raw, "city_abbreviation", "file_naming")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", city_abbreviation):
        raise CurationConfigError(
            "file_naming.city_abbreviation must contain only letters, numbers, or hyphens"
        )
    download_year = required_string(naming_raw, "download_year", "file_naming")
    if not re.fullmatch(r"(?:19|20)\d{2}", download_year):
        raise CurationConfigError(
            "file_naming.download_year must be a quoted four-digit year"
        )
    if download_year != str(export_date.year):
        raise CurationConfigError(
            "file_naming.download_year must match the year in metadata.export_date"
        )
    return FileNaming(city_abbreviation, download_year)


def load_filename_theme(record_raw: dict[str, Any], label: str) -> str:
    theme = required_text(record_raw, "filename_theme", label)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", theme):
        raise CurationConfigError(
            f"{label}.filename_theme must contain only letters, numbers, "
            "underscores, or hyphens"
        )
    return theme


def load_website_defaults(job: CurationJob) -> dict[str, str]:
    """Load the selected website row from shared reference data."""
    for row in read_csv_rows(str(job.websites_csv)):
        candidates = {
            str(row.get(key, "")).strip() for key in ("ID", "Code", "Identifier")
        }
        if job.website_reference_id in candidates:
            return row
    raise RuntimeError(
        f"Website reference {job.website_reference_id!r} was not found in {job.websites_csv}"
    )


def load_theme_map(path: Path) -> dict[str, str]:
    dataframe = pd.read_csv(path, dtype=str).fillna("")
    theme_map: dict[str, str] = {}
    for _, row in dataframe.iterrows():
        for keyword in str(row.get("Keyword", "")).split("|"):
            normalized = keyword.strip().lower()
            if normalized:
                theme_map[normalized] = str(row.get("Theme", ""))
    return theme_map


def archive_display_note(job: CurationJob) -> str:
    return (
        "Warning: This dataset is an archived copy held by the BTAA-GIN. "
        f"For the most current layer, consult {job.hub_name} at {job.hub_landing_page}"
    )


def generate_curated_id(existing_ids: set[str]) -> str:
    """Generate a unique, URL-safe Nano ID with the GeoBTAA prefix."""
    while True:
        suffix = "".join(secrets.choice(NANOID_ALPHABET) for _ in range(NANOID_LENGTH))
        candidate = f"b1g_{suffix}"
        if candidate not in existing_ids:
            existing_ids.add(candidate)
            return candidate


def existing_curated_ids(job: CurationJob) -> dict[str, str]:
    """Reuse IDs from saved run records, preferring the current work manifest."""
    reused: dict[str, str] = {}
    run_record_dir = RUN_RECORDS_ROOT / job.job_id
    saved_manifests = sorted(run_record_dir.glob("*/manifest.json"), reverse=True)
    for manifest_path in saved_manifests:
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            continue
        if manifest.get("job_id") != job.job_id:
            continue
        for source_id, curated_id in curated_ids_from_manifest(manifest).items():
            reused.setdefault(source_id, curated_id)

    if job.manifest_path.is_file():
        try:
            manifest = json.loads(job.manifest_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            manifest = {}
        if manifest.get("job_id") == job.job_id:
            reused.update(curated_ids_from_manifest(manifest))
    return reused


def curated_ids_from_manifest(manifest: dict[str, Any]) -> dict[str, str]:
    return {
        str(record.get("source_id", "")): str(record.get("curated_id", ""))
        for record in manifest.get("records", [])
        if str(record.get("source_id", "")).strip()
        and str(record.get("curated_id", "")).startswith("b1g_")
    }


def assign_curated_ids(job: CurationJob) -> dict[str, str]:
    reused = existing_curated_ids(job)
    used_ids = set(reused.values())
    return {
        record.source_id: reused.get(record.source_id) or generate_curated_id(used_ids)
        for record in job.records
    }


def formatted_export_date(value: date) -> str:
    return f"{value.strftime('%B')} {value.day}, {value.year}"


def temporal_coverage_year(value: Any) -> str:
    """Extract the first four-digit year from a Temporal Coverage value."""
    match = re.search(r"\b(?:19|20)\d{2}\b", str(value or ""))
    return match.group(0) if match else ""


def humanize_spatial_coverage(value: Any) -> str:
    """Convert an Aardvark hierarchical place into a readable phrase."""
    controlled_place = str(value or "").split("|")[0].strip()
    parts = [part.strip() for part in controlled_place.split("--") if part.strip()]
    return ", ".join(reversed(parts)) if parts else controlled_place


def apply_historical_title_and_description(
    dataframe: pd.DataFrame,
    selected: list[tuple[Any, dict[str, Any]]],
    source_ids: pd.Series,
) -> pd.DataFrame:
    """Apply the curated historical title and description convention."""
    basic_themes = {
        record.source_id: record.basic_theme or str(resource.get("title", "")).strip()
        for record, resource in selected
    }
    configured_years = {
        record.source_id: record.temporal_year
        for record, _ in selected
        if record.temporal_year
    }

    for index in dataframe.index:
        source_id = str(source_ids.loc[index])
        basic_theme = basic_themes.get(source_id, "").strip()
        controlled_place = (
            str(dataframe.loc[index, "Spatial Coverage"]).split("|")[0].strip()
        )
        description_place = humanize_spatial_coverage(controlled_place)
        year = configured_years.get(source_id) or temporal_coverage_year(
            dataframe.loc[index, "Temporal Coverage"]
        )
        if not basic_theme or not controlled_place or not year:
            raise RuntimeError(
                "Historical title inputs are incomplete for "
                f"{source_id}: basic_theme={basic_theme!r}, place={controlled_place!r}, "
                f"temporal_year={year!r}"
            )

        dataframe.loc[index, "Title"] = f"{basic_theme} [{controlled_place}] {{{year}}}"
        prefix = (
            f"Historical dataset of {basic_theme} in {description_place} as of {year}."
        )
        existing_description = str(dataframe.loc[index, "Description"] or "").strip()
        dataframe.loc[index, "Description"] = (
            f"{prefix} {existing_description}" if existing_description else prefix
        )
        if source_id in configured_years:
            dataframe.loc[index, "Temporal Coverage"] = year
            dataframe.loc[index, "Date Range"] = f"{year}-{year}"

    return dataframe


def write_metadata_csv(dataframe: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    dataframe.to_csv(path, index=False, encoding="utf-8")


def write_manifest(job: CurationJob, manifest: dict[str, Any]) -> None:
    job.work_dir.mkdir(parents=True, exist_ok=True)
    manifest["updated_at"] = utc_now()
    portable_manifest = portable_manifest_value(job, manifest)
    manifest.clear()
    manifest.update(portable_manifest)
    temporary_path = job.manifest_path.with_suffix(".json.tmp")
    temporary_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    temporary_path.replace(job.manifest_path)


def portable_manifest_value(job: CurationJob, value: Any) -> Any:
    """Recursively convert local paths to portable POSIX paths."""
    if isinstance(value, dict):
        return {key: portable_manifest_value(job, item) for key, item in value.items()}
    if isinstance(value, list):
        return [portable_manifest_value(job, item) for item in value]
    if not isinstance(value, str):
        return value

    path = Path(value)
    if not path.is_absolute():
        return value
    if path.resolve() == job.work_dir.resolve():
        try:
            return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
        except ValueError:
            return value
    try:
        return path.resolve().relative_to(job.work_dir.resolve()).as_posix()
    except ValueError:
        pass
    try:
        return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()
    except ValueError:
        return value


def load_manifest(job: CurationJob) -> dict[str, Any]:
    if not job.manifest_path.is_file():
        raise RuntimeError(
            f"Run the metadata stage first; manifest not found: {job.manifest_path}"
        )
    return json.loads(job.manifest_path.read_text(encoding="utf-8"))


def mark_stage(
    job: CurationJob,
    stage: str,
    *,
    details: dict[str, Any] | None = None,
) -> None:
    manifest = load_manifest(job)
    stage_value = {"status": "completed", "completed_at": utc_now()}
    if details:
        stage_value.update(details)
    manifest.setdefault("stages", {})[stage] = stage_value
    write_manifest(job, manifest)


def mark_validation_stage(job: CurationJob) -> None:
    """Persist successful YAML validation even before metadata is harvested."""
    completed_at = utc_now()
    if job.manifest_path.is_file():
        try:
            manifest = load_manifest(job)
        except (json.JSONDecodeError, OSError, RuntimeError):
            manifest = {}
    else:
        manifest = {}

    current_config_sha256 = file_sha256(job.config_path)
    if manifest.get("job_id") != job.job_id:
        manifest = {
            "version": 1,
            "job_id": job.job_id,
            "config_path": str(job.config_path),
            "created_at": completed_at,
            "manual_review": {"status": "pending"},
            "stages": {},
            "records": [],
        }
    elif (
        manifest.get("config_sha256")
        and manifest.get("config_sha256") != current_config_sha256
    ):
        manifest["manual_review"] = {"status": "pending"}
        manifest["stages"] = {}
    manifest["config_sha256"] = current_config_sha256
    manifest.setdefault("stages", {})["validate"] = {
        "status": "completed",
        "completed_at": completed_at,
    }
    write_manifest(job, manifest)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def collect_artifact_records(job: CurationJob) -> list[dict[str, Any]]:
    """Describe generated artifacts without copying them into the run record."""
    artifacts: list[dict[str, Any]] = []
    artifact_locations: list[tuple[Path, str]] = []
    for record in job.records:
        directory = job.resource_dir(record.filename)
        if not directory.is_dir():
            continue
        for artifact_path in sorted(
            path for path in directory.rglob("*") if path.is_file()
        ):
            if artifact_path.name == ".DS_Store":
                continue
            role = RESOURCE_ARTIFACT_ROLES.get(artifact_path.suffix.casefold())
            if role:
                artifact_locations.append((artifact_path, role))
    if job.report_dir.is_dir():
        artifact_locations.extend(
            (path, "report")
            for path in sorted(job.report_dir.rglob("*"))
            if path.is_file() and path.name != ".DS_Store"
        )

    for artifact_path, role in artifact_locations:
        relative_path = artifact_path.relative_to(job.work_dir).as_posix()
        size_bytes = artifact_path.stat().st_size
        LOGGER.info(
            "Recording %s artifact (%s bytes): %s",
            role,
            size_bytes,
            relative_path,
        )
        artifacts.append(
            {
                "role": role,
                "path": relative_path,
                "size_bytes": size_bytes,
                "sha256": file_sha256(artifact_path),
            }
        )
    return artifacts


def git_run_information() -> dict[str, Any]:
    """Record the root repository revision and whether local changes were present."""
    revision = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=REPO_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    status = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=normal"],
        cwd=REPO_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    return {
        "revision": revision.stdout.strip() if revision.returncode == 0 else "",
        "dirty": bool(status.stdout.strip()) if status.returncode == 0 else None,
    }


def next_run_record_id(job: CurationJob) -> str:
    base_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    job_dir = RUN_RECORDS_ROOT / job.job_id
    candidate = base_id
    suffix = 2
    while (job_dir / candidate).exists():
        candidate = f"{base_id}-{suffix:02d}"
        suffix += 1
    return candidate


def save_run_record(job: CurationJob) -> Path:
    """Save an immutable, Git-friendly record of a completed curation run."""
    manifest = require_confirmed_review(job)
    # Backfill portable location fields for manifests created by older pipeline versions.
    manifest["config_path"] = str(job.config_path)
    manifest["work_directory"] = str(job.work_dir)
    manifest["metadata_path"] = str(job.metadata_path)
    stages = manifest.get("stages", {})
    missing_stages = [
        stage
        for stage in SNAPSHOT_REQUIRED_STAGES
        if stages.get(stage, {}).get("status") != "completed"
    ]
    if missing_stages:
        raise RuntimeError(
            "Complete all postprocess stages before saving a run record; missing: "
            + ", ".join(missing_stages)
        )
    if not job.metadata_path.is_file():
        raise RuntimeError(f"Metadata CSV not found: {job.metadata_path}")

    run_id = next_run_record_id(job)
    saved_at = utc_now()
    run_record_parent = RUN_RECORDS_ROOT / job.job_id
    run_record_parent.mkdir(parents=True, exist_ok=True)
    run_record_path = run_record_parent / run_id
    temporary_path = Path(tempfile.mkdtemp(prefix=f".{run_id}-", dir=run_record_parent))

    try:
        snapshot = portable_manifest_value(job, json.loads(json.dumps(manifest)))
        snapshot["run_record"] = {
            "run_id": run_id,
            "saved_at": saved_at,
            "record_path": run_record_path.relative_to(REPO_ROOT).as_posix(),
            "metadata_csv": "metadata.csv",
            "job_config": "job.yaml",
            "git": git_run_information(),
        }
        snapshot["artifacts"] = collect_artifact_records(job)
        snapshot.setdefault("stages", {})["snapshot"] = {
            "status": "completed",
            "completed_at": saved_at,
        }
        shutil.copy2(job.metadata_path, temporary_path / "metadata.csv")
        shutil.copy2(job.config_path, temporary_path / "job.yaml")
        (temporary_path / "manifest.json").write_text(
            json.dumps(snapshot, indent=2) + "\n",
            encoding="utf-8",
        )
        temporary_path.replace(run_record_path)
    except Exception:
        if temporary_path.exists():
            shutil.rmtree(temporary_path)
        raise

    manifest.setdefault("stages", {})["snapshot"] = {
        "status": "completed",
        "completed_at": saved_at,
        "run_id": run_id,
        "record_path": str(run_record_path),
    }
    manifest["latest_run_record"] = {
        "run_id": run_id,
        "record_path": str(run_record_path),
    }
    write_manifest(job, manifest)
    return run_record_path


def validate_reviewed_metadata(job: CurationJob) -> pd.DataFrame:
    """Validate row identity and the fields required at the manual checkpoint."""
    if not job.metadata_path.is_file():
        raise RuntimeError(f"Metadata CSV not found: {job.metadata_path}")
    dataframe = pd.read_csv(job.metadata_path, dtype=str, keep_default_na=False).fillna(
        ""
    )
    missing_columns = [
        column
        for column in job.required_review_fields
        if column not in dataframe.columns
    ]
    if missing_columns:
        raise RuntimeError(
            f"Metadata CSV is missing review columns: {', '.join(missing_columns)}"
        )

    expected_filenames = {record.filename for record in job.records}
    actual_filenames = set(dataframe["filename"].astype(str).str.strip())
    if actual_filenames != expected_filenames:
        raise RuntimeError(
            "Metadata filenames must exactly match the YAML records. "
            f"Expected {sorted(expected_filenames)}; found {sorted(actual_filenames)}"
        )
    if dataframe["filename"].duplicated().any():
        raise RuntimeError("Metadata CSV contains duplicate filename values")

    blank_messages: list[str] = []
    for _, row in dataframe.iterrows():
        blank_fields = [
            field_name
            for field_name in job.required_review_fields
            if not str(row.get(field_name, "")).strip()
        ]
        if blank_fields:
            blank_messages.append(f"{row['filename']}: {', '.join(blank_fields)}")
    if blank_messages:
        raise RuntimeError(
            "Manual review fields are blank: " + " | ".join(blank_messages)
        )
    return dataframe


def validate_enriched_metadata(job: CurationJob) -> pd.DataFrame:
    """Require the fields added from the downloaded/service data before embedding."""
    dataframe = validate_reviewed_metadata(job)
    missing = []
    for _, row in dataframe.iterrows():
        blank_fields = [
            field_name
            for field_name in ("Resource Type", "Bounding Box")
            if not str(row.get(field_name, "")).strip()
        ]
        if blank_fields:
            missing.append(f"{row['filename']}: {', '.join(blank_fields)}")
    if missing:
        raise RuntimeError(
            "Run the enrich stage before embedding; derived fields are blank: "
            + " | ".join(missing)
        )
    return dataframe


def confirm_manual_review(job: CurationJob, *, confirmed: bool) -> None:
    if not confirmed:
        raise RuntimeError(
            "Manual review was not confirmed; pass --confirm after editing the CSV"
        )
    manifest = load_manifest(job)
    recorded_config_sha256 = manifest.get("config_sha256")
    if (
        recorded_config_sha256
        and file_sha256(job.config_path) != recorded_config_sha256
    ):
        raise RuntimeError(
            "The YAML job changed after metadata was harvested; run the metadata "
            "stage again before confirming review."
        )
    validate_reviewed_metadata(job)
    manifest["manual_review"] = {
        "status": "confirmed",
        "confirmed_at": utc_now(),
        "metadata_sha256": file_sha256(job.metadata_path),
    }
    write_manifest(job, manifest)


def require_confirmed_review(job: CurationJob) -> dict[str, Any]:
    manifest = load_manifest(job)
    recorded_config_sha256 = manifest.get("config_sha256")
    if (
        recorded_config_sha256
        and file_sha256(job.config_path) != recorded_config_sha256
    ):
        raise RuntimeError(
            "The YAML job changed after metadata was harvested; run the metadata "
            "stage again before confirming review."
        )
    review = manifest.get("manual_review", {})
    if review.get("status") != "confirmed":
        raise RuntimeError(
            "Manual review is pending. Edit metadata/metadata.csv, then run the review command."
        )
    actual_hash = file_sha256(job.metadata_path)
    if actual_hash != review.get("metadata_sha256"):
        raise RuntimeError(
            "Metadata CSV changed after review confirmation; review and confirm it again."
        )
    return manifest


def refresh_review_checksum(job: CurationJob) -> None:
    manifest = load_manifest(job)
    if manifest.get("manual_review", {}).get("status") == "confirmed":
        manifest["manual_review"]["metadata_sha256"] = file_sha256(job.metadata_path)
        manifest["manual_review"]["pipeline_updated_at"] = utc_now()
        write_manifest(job, manifest)


def run_command(command: list[str]) -> None:
    completed = subprocess.run(command, check=False, capture_output=True, text=True)
    if completed.returncode != 0:
        raise RuntimeError(
            f"Command failed ({completed.returncode}): {' '.join(command)}\n"
            f"{completed.stderr.strip()}"
        )


def format_bbox(values: tuple[float, float, float, float]) -> str:
    return ",".join(f"{value:.4f}" for value in values)


def bbox_geometry(values: tuple[float, float, float, float]) -> str:
    return repair_geometry_fields(format_bbox(values), "").geometry


def run_embed_stage(job: CurationJob) -> None:
    require_confirmed_review(job)
    validate_enriched_metadata(job)
    expected = {record.filename for record in job.records}
    missing = sorted(
        record.filename
        for record in job.records
        if not job.gpkg_path(record.filename).is_file()
    )
    if missing:
        raise RuntimeError(
            f"GeoPackages are missing before metadata embedding: {', '.join(missing)}"
        )
    summary = embed_metadata_directory(
        job.work_dir,
        job.metadata_path,
        get_default_template_path(),
        match_column="filename",
    )
    processed = set(summary.processed_files)
    if not expected.issubset(processed):
        raise RuntimeError(
            f"Metadata was not embedded in every selected GeoPackage: "
            f"{sorted(expected - processed)}"
        )
    outputs = [str(job.gpkg_path(record.filename)) for record in job.records]
    mark_stage(job, "embed", details={"outputs": outputs})


def run_thumbnail_stage(job: CurationJob) -> None:
    require_confirmed_review(job)
    outputs = []
    for record in job.records:
        gpkg_path = job.gpkg_path(record.filename)
        if not gpkg_path.is_file():
            raise RuntimeError(
                f"GeoPackage is missing before thumbnail creation: {gpkg_path}"
            )
        thumbnail_path = job.thumbnail_path(record.filename)
        thumbnail_path.parent.mkdir(parents=True, exist_ok=True)
        create_vector_thumbnail(gpkg_path, thumbnail_path)
        outputs.append(str(thumbnail_path))
    mark_stage(job, "thumbnails", details={"outputs": outputs})


def run_derivatives_stage(job: CurationJob, *, overwrite: bool = False) -> None:
    require_confirmed_review(job)
    script_path = REPO_ROOT / "curation" / "scripts" / "build_pmtiles_from_gpkg.py"
    report_path = job.report_dir / "pmtiles_build_report.csv"
    command = [
        sys.executable,
        str(script_path),
        "--input-dir",
        str(job.work_dir),
        "--fgb-dir",
        str(job.work_dir),
        "--pmtiles-dir",
        str(job.work_dir),
        "--report",
        str(report_path),
        "--resource-layout",
    ]
    if job.pmtiles_config:
        command.extend(["--config", str(job.pmtiles_config)])
    command.append("--overwrite" if overwrite else "--skip-existing")
    run_command(command)
    mark_stage(job, "derivatives", details={"report": str(report_path)})


def run_zip_stage(job: CurationJob, *, overwrite: bool = False) -> None:
    """Create one upload-ready ZIP archive for each selected GeoPackage."""
    require_confirmed_review(job)
    outputs: list[str] = []
    for record in job.records:
        gpkg_path = job.gpkg_path(record.filename)
        if not gpkg_path.is_file():
            raise RuntimeError(
                f"GeoPackage is missing before ZIP creation: {gpkg_path}"
            )
        result = zip_one_geopackage(
            gpkg_path,
            gpkg_path.parent,
            gpkg_path.parent,
            overwrite=overwrite,
            delete_original=False,
        )
        archive_path = gpkg_path.with_name(f"{gpkg_path.name}.zip")
        if not archive_path.is_file():
            raise RuntimeError(f"GeoPackage ZIP was not created: {archive_path}")
        outputs.append(str(archive_path))
        if result is None:
            LOGGER.info("Using existing GeoPackage ZIP: %s", archive_path)
    mark_stage(job, "zip", details={"outputs": outputs})
