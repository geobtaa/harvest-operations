from __future__ import annotations

import asyncio
from pathlib import Path

from routers import ckan_curation


def test_browser_job_list_includes_ann_arbor_but_not_template() -> None:
    result = asyncio.run(ckan_curation.list_ckan_curation_jobs())
    job_ids = {job["id"] for job in result["jobs"]}

    assert "ann-arbor-ckan-2026" in job_ids
    assert "ckan_curation_pipeline_template" not in job_ids


def test_ckan_curation_page_exposes_browser_workflow() -> None:
    html = Path("static/ckan-curation-pipeline.html").read_text(encoding="utf-8")
    dashboard_html = Path("static/task-dashboard.html").read_text(encoding="utf-8")

    assert "ckan_curation_pipeline" in html
    assert "/jobs/ckan-curation-pipeline" in html
    assert 'id="yaml-editor"' in html
    assert "expected_sha256" in html
    for stage in (
        "validate",
        "metadata",
        "download",
        "enrich",
        "dictionaries",
        "embed",
        "thumbnails",
        "derivatives",
        "zip",
        "snapshot",
    ):
        assert f'"{stage}"' in html
    assert 'runStage(\'postprocess\')' not in html
    assert html.count('class="run-button"') == 9
    assert "/static/ckan-curation-pipeline.html" in dashboard_html
