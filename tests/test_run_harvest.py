import asyncio
import csv
from datetime import date
import os
from pathlib import Path
import subprocess
import sys
import textwrap
import time
from unittest.mock import Mock

from fastapi import HTTPException
import pandas as pd
import pytest

from harvesters.base import BaseHarvester
from routers import jobs, run_stream
from scripts import run_harvest
from scripts.build_uploads import run_build_uploads
from scripts.run_harvest import create_arcgis_test_input_csv

ROOT = Path(__file__).resolve().parents[1]


def test_arcgis_test_mode_skips_uploads_and_registry_writes(monkeypatch, tmp_path, capsys):
    import utils.registry_uploads

    source = tmp_path / "sample.csv"
    source.touch()
    monkeypatch.setattr(
        run_harvest, "create_arcgis_test_input_csv", lambda _: (str(source), 3)
    )
    registry_write = Mock(side_effect=AssertionError("Test mode reached the registries"))
    monkeypatch.setattr(utils.registry_uploads, "write_registry", registry_write)
    original = run_harvest.HARVESTER_REGISTRY["arcgis"]
    used = {}

    class FakeArcGIS(original):
        def harvest_pipeline(self):
            used.update(self.config)
            assert source.exists()
            return self.build_uploads(
                {"primary_csv": "primary.csv", "distributions_csv": "distributions.csv"}
            )

    monkeypatch.setitem(run_harvest.HARVESTER_REGISTRY, "arcgis", FakeArcGIS)

    run_harvest.run_harvest("arcgis", {"test_run": "true"})

    assert "Test run: using 3 hubs" in capsys.readouterr().out
    assert used["input_csv"] == str(source)
    assert used["build_uploads"] is False
    # Test files must not share a name with the day's real outputs or report.
    assert used["output_primary_csv"] == "outputs/test_arcgis_primary.csv"
    assert used["output_distributions_csv"] == "outputs/test_arcgis_distributions.csv"
    assert used["output_report_csv"] == "outputs/test_arcgis_report.csv"
    registry_write.assert_not_called()
    assert not source.exists()


def test_create_arcgis_test_input_csv_writes_three_sampled_rows(tmp_path: Path) -> None:
    source_csv = tmp_path / "py-arcgis-hub.csv"
    source_csv.write_text(
        "\n".join(
            [
                "Title,Endpoint URL,Harvest Workflow,ID,Identifier,Code",
                "Hub One,https://example.org/1,py_arcgis_hub,harvest_01,01,01",
                "Hub Two,https://example.org/2,py_arcgis_hub,harvest_02,02,02",
                "Hub Three,https://example.org/3,py_arcgis_hub,harvest_03,03,03",
                "Hub Four,https://example.org/4,py_arcgis_hub,harvest_04,04,04",
            ]
        ),
        encoding="utf-8",
    )

    temp_path, selected_count = create_arcgis_test_input_csv(str(source_csv))

    try:
        assert selected_count == 3

        with open(temp_path, newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            rows = list(reader)

        assert reader.fieldnames == [
            "Title",
            "Endpoint URL",
            "Harvest Workflow",
            "ID",
            "Identifier",
            "Code",
        ]
        assert len(rows) == 3
        assert {row["Title"] for row in rows}.issubset(
            {"Hub One", "Hub Two", "Hub Three", "Hub Four"}
        )
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)


def test_umedia_date_reaches_the_harvester_and_turns_uploads_off(monkeypatch) -> None:
    used = []
    monkeypatch.setattr(
        run_harvest.HARVESTER_REGISTRY["umedia"],
        "harvest_pipeline",
        lambda self: used.append(self),
    )

    run_harvest.run_harvest("umedia", {"date_added_on_or_after": "2024-05-15"})

    assert used[0].date_added_on_or_after == date(2024, 5, 15)
    # A partial harvest must not unpublish the records it left out.
    assert used[0].build_uploads({}) is None


def test_pipeline_prints_fetch_messages_and_steps(monkeypatch, tmp_path, capsys) -> None:
    monkeypatch.chdir(tmp_path)

    class Sample(BaseHarvester):
        def load_reference_data(self):
            pass

        def fetch(self):
            yield "[Sample] Error fetching one portal"
            yield {"ID": "a", "Title": "A map"}

        def flatten(self, records):
            assert records == [{"ID": "a", "Title": "A map"}]
            return records

        def build_dataframe(self, records):
            return pd.DataFrame(records)

        def clean(self, df):
            return df

        def validate(self, df):
            return df

    results = Sample({"output_primary_csv": "sample_primary.csv"}).harvest_pipeline()

    printed = capsys.readouterr().out
    assert "[Sample] Error fetching one portal" in printed
    assert "Building metadata for 1 record(s)" in printed
    assert f"Output primary_csv: {results['primary_csv']}" in printed
    assert printed.rstrip().endswith("[Pipeline] Harvest complete.")


def test_stream_route_passes_each_sources_options(monkeypatch) -> None:
    monkeypatch.setattr(jobs, "stream_script", lambda *arguments: arguments)

    def stream(job_id, **options):
        return asyncio.run(jobs.stream_job(job_id, Mock(query_params=options)))

    script = "scripts/run_harvest.py"
    assert stream("ckan") == ("ckan", script, "ckan", "--json-result")
    assert stream("arcgis", test_run="true")[-1] == "--option=test_run=true"
    assert stream("umedia", date_added_on_or_after="2024-05-15")[-1] == (
        "--option=date_added_on_or_after=2024-05-15"
    )
    for job_id, options in (
        ("ckan", {"test_run": "true"}),
        ("arcgis", {"input_csv": "/etc/hosts"}),
        ("umedia", {}),
        ("umedia", {"date_added_on_or_after": "last week"}),
        ("ogmWisc", {"source_mode": "elsewhere"}),
        ("ogmWisc", {"github_recent_commits": "0"}),
        ("pgc-inferred-bounding-boxes", {}),
        ("missing-job", {}),
    ):
        with pytest.raises(HTTPException):
            stream(job_id, **options)


def test_ogm_options_are_converted_for_the_harvester() -> None:
    assert jobs.parse_harvest_options(
        "ogm_aardvark",
        {
            "source_mode": "github_commits",
            "github_repo": " edu.utexas ",
            "github_path": "",
            "github_recent_commits": "4",
            "github_since": "2026-06-01",
            "preserve_source_metadata": "true",
        },
    ) == {
        "source_mode": "github_commits",
        "github_repo": "edu.utexas",
        "github_recent_commits": 4,
        "github_since": "2026-06-01T00:00:00Z",
        "preserve_source_metadata": True,
    }


def test_results_list_files_and_counts_for_the_page() -> None:
    summary = run_harvest.summarize_results(
        {
            "primary_csv": "outputs/a_primary.csv",
            "active_count": 0,
            "upload_summary": {
                "primary_upload_csv": str(ROOT / "outputs/to_upload/a.csv"),
                "distribution_delete_csv": None,
                "new_count": 2,
            },
        }
    )

    assert summary == {
        "files": [
            {"label": "Primary", "path": "outputs/a_primary.csv"},
            {"label": "Upload: records", "path": "outputs/to_upload/a.csv"},
        ],
        "counts": {"New records": 2, "Active websites": 0},
        "note": "",
    }
    assert run_harvest.summarize_results({"upload_summary": {"reason": "First run"}})["note"]


@pytest.mark.parametrize(
    ("job_id", "options", "message"),
    [
        ("hdx", {}, "Download the metadata first"),
        ("chicago-luna", {}, "chicago_luna_download.py"),
        ("ogmWisc", {"source_mode": "local_json"}, "No JSON records"),
        ("ogm-aardvark", {"source_mode": "local_json"}, "Set json_path"),
    ],
)
def test_harvest_with_missing_input_stops(monkeypatch, job_id, options, message) -> None:
    load_config = jobs.load_job_config

    def without_inputs(job):
        config = load_config(job)
        missing = {name: "inputs/missing-test-input" for name in config
                   if name in ("input_json", "input_csv", "json_path")}
        return {**config, **missing}

    monkeypatch.setattr(run_harvest, "load_job_config", without_inputs)
    # An empty harvest would list every record to unpublish.
    monkeypatch.setattr(BaseHarvester, "write_outputs", Mock(side_effect=AssertionError))

    with pytest.raises((FileNotFoundError, ValueError), match=message):
        run_harvest.run_harvest(job_id, options)


def test_only_dashboard_tasks_use_the_run_address() -> None:
    with pytest.raises(HTTPException) as error:
        asyncio.run(jobs.run_dashboard_task("ckan"))
    assert error.value.status_code == 400


def test_output_files_open_only_from_their_folder(monkeypatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "outputs").mkdir()
    (tmp_path / "outputs" / "a.csv").touch()
    (tmp_path / "secret.csv").touch()

    assert jobs.file_response("outputs", "a.csv").path == tmp_path.resolve() / "outputs/a.csv"
    for name in ("../secret.csv", "missing.csv", "", str(tmp_path / "secret.csv")):
        with pytest.raises(HTTPException):
            jobs.file_response("outputs", name)


def stream_python(code: str) -> str:
    async def collect():
        command = [sys.executable, "-u", "-c", code]
        return "".join([m async for m in run_stream.script_messages("sample", command)])

    return asyncio.run(collect())


def test_stream_reports_messages_and_failures() -> None:
    assert stream_python("print('one'); print('two')") == (
        "data: one\n\ndata: two\n\ndata: DONE\n\n"
    )
    crashed = stream_python("import sys; print('one'); sys.exit(3)")
    assert "data: ERROR: The run stopped before it finished (status 3)" in crashed
    explained = stream_python("import sys; print('ERROR: no input'); sys.exit(1)")
    assert explained.count("ERROR") == 1
    assert all(body.endswith("data: DONE\n\n") for body in (crashed, explained))


def test_job_runs_once_at_a_time_and_stops_when_the_page_closes() -> None:
    async def run():
        command = [sys.executable, "-u", "-c", "import time; print('go'); time.sleep(60)"]
        first = run_stream.script_messages("sample", command)
        assert await anext(first) == "data: go\n\n"

        second = "".join([m async for m in run_stream.script_messages("sample", command)])
        assert "ERROR: sample is already running" in second

        await first.aclose()
        for _ in range(100):
            if "sample" not in run_stream._running:
                return
            await asyncio.sleep(0.05)
        raise AssertionError("The script was still running after the page closed.")

    asyncio.run(run())


@pytest.mark.parametrize("saving", [False, True])
def test_harvest_can_be_stopped_only_before_it_saves(tmp_path, saving) -> None:
    code = textwrap.dedent(
        """
        import sys, time
        from pathlib import Path
        from scripts import run_harvest

        class Slow:
            def __init__(self, config): pass
            def harvest_pipeline(self):
                if sys.argv.pop() == "False":
                    print("ready", flush=True); time.sleep(30)
                self.write_outputs()
            def write_outputs(self):
                print("ready", flush=True); time.sleep(1)
                Path(sys.argv.pop()).write_text("complete")

        run_harvest.HARVESTER_REGISTRY["ckan"] = Slow
        extra = sys.argv[1:]
        sys.argv = ["run_harvest", "ckan"]
        original = run_harvest.run_harvest
        def run(*arguments):
            sys.argv = extra
            return original(*arguments)
        run_harvest.run_harvest = run
        raise SystemExit(run_harvest.main())
        """
    )
    output = tmp_path / "registry.csv"
    process = subprocess.Popen(
        [sys.executable, "-c", code, str(output), str(saving)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout.readline() == "ready\n"
        started = time.monotonic()
        process.terminate()
        status = process.wait(timeout=20)
    finally:
        process.kill()

    assert output.exists() is saving
    assert status == (0 if saving else 143)
    assert time.monotonic() - started < 15


def test_the_page_shows_why_the_upload_files_were_not_made(monkeypatch, tmp_path, capsys) -> None:
    for day in ("2026-01-01", "2026-01-02"):
        (tmp_path / f"{day}_sample_primary.csv").write_text("Title\nNo ID column\n")

    monkeypatch.chdir(ROOT)
    monkeypatch.setattr(run_harvest, "keep_mac_awake", lambda: None)
    monkeypatch.setattr(run_harvest.signal, "signal", lambda *_: None)
    monkeypatch.setattr(sys, "argv", ["run_harvest", "sample"])
    monkeypatch.setattr(
        run_harvest, "run_harvest", lambda *_: run_build_uploads("sample", tmp_path)
    )

    assert run_harvest.main() == 1
    assert "ERROR: UploadError: Missing 'ID' column" in capsys.readouterr().out
