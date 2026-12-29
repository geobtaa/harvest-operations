import asyncio
from pathlib import Path
import re

import pytest
from fastapi import HTTPException

from routers import oai_pmh, run_stream
from scripts.oai_pmh_pipeline import build_parser, summarize_stage
from tests.page_helpers import get


def test_oai_job_list_discovers_existing_sources_dynamically() -> None:
    result = asyncio.run(oai_pmh.list_oai_jobs())
    job_ids = {job["id"] for job in result["jobs"]}

    assert {"iowa-library", "university-washington"} <= job_ids


def configure_temporary_jobs(monkeypatch, tmp_path: Path) -> Path:
    jobs_root = tmp_path / "config"
    templates_root = jobs_root / "templates"
    templates_root.mkdir(parents=True)
    template_path = templates_root / "oai_pmh.yaml"
    template_path.write_text(
        "\n".join(
            [
                "name: <job-id>",
                "type: oai_qdc",
                "feed_type: oai_dc",
                'oai_base_url: "https://<repository-host>/oai"',
                "metadata_prefix: oai_dc",
                'provider: "<university-name>"',
                'source_name: "<university-library-name>"',
                'source_id_prefix: "<prefix>"',
                "sets: []",
                "output_primary_csv: outputs/<job-id>_primary.csv",
                "output_distributions_csv: outputs/<job-id>_distributions.csv",
                "",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(oai_pmh, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(oai_pmh, "JOBS_ROOT", jobs_root)
    monkeypatch.setattr(oai_pmh, "JOB_TEMPLATE_PATH", template_path)
    return jobs_root


def test_browser_can_create_load_and_save_oai_source_job(monkeypatch, tmp_path) -> None:
    jobs_root = configure_temporary_jobs(monkeypatch, tmp_path)

    created = asyncio.run(
        oai_pmh.create_oai_job(
            oai_pmh.CreateJobRequest(job_id="example-university")
        )
    )
    loaded = asyncio.run(oai_pmh.load_oai_yaml("example-university"))
    edited = loaded["content"].replace(
        "sets: []",
        'sets:\n  - set: maps\n    title: "Map Collection"',
    )
    edited += "\n".join(
        [
            "rdf_companion:",
            "  metadata_prefix: rdf",
            "  download_dir: inputs/oai-downloads/example-university-rdf",
            '  aggregation_uri: "http://example.org/sets#maps"',
            '  manifest_base_url: "https://iiif.example.org/manifests"',
            "",
        ]
    )
    saved = asyncio.run(
        oai_pmh.save_oai_yaml(
            oai_pmh.SaveJobRequest(
                job_id="example-university",
                content=edited,
                expected_sha256=loaded["sha256"],
            )
        )
    )

    assert (jobs_root / "example-university.yaml").is_file()
    assert created["job"]["id"] == "example-university"
    assert saved["job"]["set_count"] == 1
    assert saved["job"]["sets"][0]["set_spec"] == "maps"
    assert saved["job"]["companion_metadata_prefix"] == "rdf"
    assert saved["job"]["companion_download_directory"] == str(
        tmp_path / "inputs" / "oai-downloads" / "example-university-rdf"
    )
    assert saved["job"]["companion_aggregation_uri"] == "http://example.org/sets#maps"
    assert "rdf_companion:" in (jobs_root / "example-university.yaml").read_text(
        encoding="utf-8"
    )


def test_browser_oai_save_rejects_changed_file(monkeypatch, tmp_path) -> None:
    jobs_root = configure_temporary_jobs(monkeypatch, tmp_path)
    asyncio.run(
        oai_pmh.create_oai_job(
            oai_pmh.CreateJobRequest(job_id="example-university")
        )
    )
    loaded = asyncio.run(oai_pmh.load_oai_yaml("example-university"))
    path = jobs_root / "example-university.yaml"
    path.write_text(loaded["content"] + "# external edit\n", encoding="utf-8")

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(
            oai_pmh.save_oai_yaml(
                oai_pmh.SaveJobRequest(
                    job_id="example-university",
                    content=loaded["content"],
                    expected_sha256=loaded["sha256"],
                )
            )
        )

    assert exc_info.value.status_code == 409
    assert "changed after it was loaded" in exc_info.value.detail


def test_settings_cannot_be_saved_during_a_run(monkeypatch, tmp_path) -> None:
    configure_temporary_jobs(monkeypatch, tmp_path)
    created = asyncio.run(
        oai_pmh.create_oai_job(oai_pmh.CreateJobRequest(job_id="example-university"))
    )
    monkeypatch.setattr(run_stream, "_running", {"example-university"})

    with pytest.raises(HTTPException, match="while this job is running"):
        asyncio.run(
            oai_pmh.save_oai_yaml(
                oai_pmh.SaveJobRequest(
                    job_id="example-university",
                    content=created["content"],
                    expected_sha256=created["sha256"],
                )
            )
        )


def test_page_runs_the_chosen_stage_and_collection(monkeypatch) -> None:
    calls = []
    monkeypatch.setattr(oai_pmh, "stream_script", lambda *arguments: calls.append(arguments))

    def run(stage, set_spec):
        asyncio.run(oai_pmh.run_oai_stage("iowa-library", stage, set_spec))
        job_id, script, *arguments = calls.pop()
        assert (job_id, script) == ("iowa-library", "scripts/oai_pmh_pipeline.py")
        return build_parser().parse_args(arguments)

    one_set = run("download", "node:3186")
    assert one_set.config == oai_pmh.JOBS_ROOT / "iowa-library.yaml"
    assert (one_set.stage, one_set.set_spec, one_set.json_result) == ("download", "node:3186", True)
    assert run("all", "__all__").set_spec == "__all__"
    # Checks cover the whole library, whichever collection is chosen.
    assert run("validate", "node:3186").set_spec == "__all__"

    for stage, set_spec, status in (("other", "__all__", 400), ("all", "node:0", 404)):
        with pytest.raises(HTTPException) as exc_info:
            asyncio.run(oai_pmh.run_oai_stage("iowa-library", stage, set_spec))
        assert exc_info.value.status_code == status


def test_page_results_list_counts_and_files() -> None:
    harvest = {"primary_csv": "outputs/2026-12-29_example_primary.csv"}
    download = {"page_count": 12, "companion_page_count": 0, "dspace_file_count": 3}

    assert summarize_stage("validate", {"set_count": 1}) is None
    assert summarize_stage("discover", {"set_count": 5})["counts"] == {"Sets found": 5}
    assert summarize_stage("download", download) == {
        "files": [],
        "counts": {"Pages downloaded": 12, "Files listed": 3},
        "note": "",
    }
    both = summarize_stage("all", {"download": download, "harvest": harvest})
    assert both["counts"]["Pages downloaded"] == 12
    assert both["files"] == [
        {"label": "Primary", "path": "outputs/2026-12-29_example_primary.csv"}
    ]


def test_oai_page_has_every_stage() -> None:
    status, _, html = get("/harvesters/oai-pmh")

    assert status == 200
    stages = re.findall(r'data-stage="(\w+)"', html)
    assert sorted(stages) == sorted(oai_pmh.PIPELINE_STAGES)
    assert html.count('data-stream="/jobs/oai-pmh/run-stream"') == len(stages)
    assert "/static/oai-pmh.js" in html
    assert get("/static/oai-qdc.html")[1]["location"] == "/harvesters/oai-pmh"
