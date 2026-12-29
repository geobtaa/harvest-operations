"""Check the data curation page and its endpoints for each source."""

import asyncio
from dataclasses import replace
import json
from pathlib import Path
import re
import sys

import pytest
from fastapi import HTTPException

from routers import curation
from tests.page_helpers import get

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE_JOBS = {
    "arcgis": "stpaul-2026",
    "ckan": "ann-arbor-ckan-2026",
    "socrata": "bloomington-socrata-2026",
}
each_source = pytest.mark.parametrize("source_id", curation.SOURCES)


@pytest.fixture
def source(monkeypatch, tmp_path, request) -> curation.CurationSource:
    """One source whose jobs and work files are in a temporary folder."""
    original = curation.SOURCES[request.param]
    jobs_root = tmp_path / original.jobs_root.relative_to(ROOT)
    jobs_root.mkdir(parents=True)
    template_path = jobs_root / original.template_path.name
    template_path.write_text(original.template_path.read_text(encoding="utf-8"), "utf-8")
    monkeypatch.setattr(curation, "REPO_ROOT", tmp_path)
    return replace(original, jobs_root=jobs_root, template_path=template_path)


in_each_source = pytest.mark.parametrize("source", curation.SOURCES, indirect=True)
in_one_source = pytest.mark.parametrize("source", ["arcgis"], indirect=True)


def create(source, job_id="duluth-2027"):
    request = curation.CreateCurationJobRequest(job_id=job_id)
    return asyncio.run(curation.create_curation_job(request, source))


def load(source, job_id="duluth-2027"):
    return asyncio.run(curation.load_curation_yaml(job_id, source))


def save(source, content, sha256, job_id="duluth-2027"):
    request = curation.SaveCurationJobRequest(
        job_id=job_id, content=content, expected_sha256=sha256
    )
    return asyncio.run(curation.save_curation_yaml(request, source))


@each_source
def test_job_list_leaves_out_the_template(source_id) -> None:
    result = asyncio.run(curation.list_curation_jobs(curation.SOURCES[source_id]))
    job_ids = {job["id"] for job in result["jobs"]}

    assert EXAMPLE_JOBS[source_id] in job_ids
    assert not any(job_id.endswith("_template") for job_id in job_ids)


@each_source
def test_job_id_cannot_leave_the_jobs_folder(source_id) -> None:
    source = curation.SOURCES[source_id]
    for job_id in (f"../{EXAMPLE_JOBS[source_id]}", source.template_path.stem):
        with pytest.raises(HTTPException) as error:
            curation.resolve_job_config(source, job_id)
        assert error.value.status_code == 400


@in_each_source
def test_create_load_and_save_a_job(source) -> None:
    created = create(source)
    config_path = source.jobs_root / "duluth-2027.yaml"
    loaded = load(source)

    assert created["job"]["id"] == "duluth-2027"
    assert 'id: "duluth-2027"' in loaded["content"]
    assert "<job-id>" not in loaded["content"]
    assert created["sha256"] == loaded["sha256"]

    edited = loaded["content"] + "\n# checked\n"
    saved = save(source, edited, loaded["sha256"])
    assert saved["status"] == "saved"
    assert config_path.read_text(encoding="utf-8") == edited


@in_one_source
def test_save_keeps_newer_changes_and_the_job_id(source) -> None:
    create(source)
    loaded = load(source)

    with pytest.raises(HTTPException) as error:
        save(source, loaded["content"].replace("duluth", "other"), loaded["sha256"])
    assert error.value.status_code == 400
    assert "job.id must remain 'duluth-2027'" in error.value.detail

    config_path = source.jobs_root / "duluth-2027.yaml"
    config_path.write_text(loaded["content"] + "# changed elsewhere\n", encoding="utf-8")
    with pytest.raises(HTTPException) as error:
        save(source, loaded["content"], loaded["sha256"])
    assert error.value.status_code == 409
    assert "changed after it was loaded" in error.value.detail


@in_each_source
def test_status_reads_the_manifest_and_metadata(source, tmp_path) -> None:
    created = create(source)
    work_dir = tmp_path / "curation" / "work" / "duluth-2027"
    (work_dir / "metadata").mkdir(parents=True)
    (work_dir / "metadata" / "metadata.csv").touch()
    manifest = {
        "config_sha256": created["sha256"],
        "stages": {"metadata": {"status": "completed"}},
    }
    (work_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    status = asyncio.run(curation.curation_status("duluth-2027", source))
    assert status["metadata_exists"] is True
    assert status["configuration_current"] is True
    assert status["manifest"] == manifest

    save(source, created["content"] + "\n# checked\n", created["sha256"])
    status = asyncio.run(curation.curation_status("duluth-2027", source))
    assert status["configuration_current"] is False


@each_source
def test_pipeline_command_uses_the_sources_script(source_id) -> None:
    source = curation.SOURCES[source_id]
    config_path = source.jobs_root / f"{EXAMPLE_JOBS[source_id]}.yaml"

    def command(stage, **options):
        return curation.build_pipeline_command(
            source, config_path, stage, uv_executable="/usr/local/bin/uv", **options
        )

    assert source.script.is_file()
    assert command("review", confirm=True) == [
        "/usr/local/bin/uv",
        "run",
        "--project",
        str(curation.CURATION_ROOT),
        "python",
        str(ROOT / "curation" / "scripts" / f"{source_id}_curation_pipeline.py"),
        str(config_path),
        "review",
        "--confirm",
    ]
    assert command("zip", overwrite=True)[-2:] == ["zip", "--overwrite"]
    assert command("snapshot", overwrite=True)[-1] == "snapshot"


def test_failed_pipeline_stream_includes_the_last_error_line() -> None:
    async def collect_stream() -> str:
        code = "import sys; print('ERROR: specific failure'); raise SystemExit(1)"
        command = [sys.executable, "-c", code]
        stream = curation.stream_pipeline_process("test-failure-job", command, "download")
        return "".join([chunk async for chunk in stream])

    body = asyncio.run(collect_stream())

    assert "PIPELINE_FAILED: download failed: ERROR: specific failure" in body
    assert "data: DONE" in body


@each_source
def test_curation_page_has_every_stage(source_id) -> None:
    status, _, html = get(f"/curation/{source_id}")
    source = curation.SOURCES[source_id]

    assert status == 200
    assert f'<body data-source="{source_id}">' in html
    assert f'href="/curation/{source_id}" aria-current="page"' in html
    assert all(step in html for step in source.steps.values())
    assert 'id="yaml-editor"' in html
    # People confirm their review and run each later stage themselves.
    stages = re.findall(r"""onclick="runStage\('(\w+)'\)""", html)
    assert set(stages) == curation.PIPELINE_STAGES - {"review", "postprocess"}
    assert "confirmReview()" in html


def test_curation_addresses() -> None:
    for source_id in curation.SOURCES:
        _, headers, _ = get(f"/static/{source_id}-curation-pipeline.html")
        assert headers["location"] == f"/curation/{source_id}"
    assert get("/curation/other")[0] == 404
    assert get("/jobs/curation/other/jobs")[0] == 404
