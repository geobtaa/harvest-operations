import asyncio
import json

import pytest
import yaml
from fastapi import HTTPException
from pydantic import ValidationError

from routers import pasda_s3


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    monkeypatch.setattr(pasda_s3, "REPO_ROOT", tmp_path)
    (tmp_path / "config").mkdir()
    (tmp_path / "config/pasda.yaml").write_text(
        yaml.safe_dump(
            {
                "output_dir": "outputs/pasda",
                "s3_destinations": [{"bucket": "test-bucket", "prefix": "xml"}],
            }
        )
    )
    reports = tmp_path / "outputs/pasda/reports"
    reports.mkdir(parents=True)
    (reports / "pasda_s3_comparison.csv").write_text(
        "metadata_filename,status\na.xml,missing\nb.xml,changed\nc.xml,identical\n"
    )
    return reports


class FakeProcess:
    def __init__(self, code):
        self.code = code
        self.returncode = None
        self.terminated = False
        self.stdout = asyncio.StreamReader()
        self.stdout.feed_data(b"Checking objects...\n")
        self.stdout.feed_eof()

    async def wait(self):
        self.returncode = self.code
        return self.code

    def terminate(self):
        self.terminated = True
        self.returncode = -15


async def messages(response):
    return [
        json.loads(chunk.removeprefix("data: "))
        async for chunk in response.body_iterator
    ]


@pytest.mark.parametrize(
    "action,flags",
    [
        ("compare", []),
        ("preview", []),
        ("upload", ["--apply"]),
    ],
)
@pytest.mark.parametrize("exit_code", [0, 1])
def test_dashboard_launches_scripts_with_correct_write_mode_and_failure_status(
    workspace,
    monkeypatch,
    action,
    flags,
    exit_code,
):
    calls = []

    async def spawn(*args, **kwargs):
        calls.append((args, kwargs))
        return FakeProcess(exit_code)

    monkeypatch.setattr(pasda_s3.asyncio, "create_subprocess_exec", spawn)

    async def collect():
        return await messages(
            await pasda_s3.run(
                pasda_s3.S3RunRequest(action=action, profile="local-profile")
            )
        )

    events = asyncio.run(collect())
    command, kwargs = calls[0]
    assert command[:3] == (pasda_s3.sys.executable, "-u", "-m")
    assert command[3] == (
        "scripts.compare_pasda_s3" if action == "compare" else "scripts.upload_pasda_s3"
    )
    assert ("--apply" in command) == ("--apply" in flags)
    assert command[command.index("--profile") + 1] == "local-profile"
    assert "--include-changed" not in command
    assert kwargs["cwd"] == workspace.parents[2]
    assert events[-1] == {
        "type": "complete",
        "success": exit_code == 0,
        "exit_code": exit_code,
    }


def test_replacement_option_is_explicit_and_post_only(workspace):
    from main import app

    request = pasda_s3.S3RunRequest(action="upload", include_changed=True)
    command = pasda_s3.script_command(request)
    assert "--apply" in command
    assert "--include-changed" in command
    assert any(
        route.path == "/jobs/pasda/s3/run" and route.methods == {"POST"}
        for route in app.routes
    )


def test_dashboard_lock_rejects_overlapping_operations_and_releases(
    workspace, monkeypatch
):
    async def spawn(*args, **kwargs):
        return FakeProcess(0)

    monkeypatch.setattr(pasda_s3.asyncio, "create_subprocess_exec", spawn)

    async def check():
        request = pasda_s3.S3RunRequest(action="compare")
        first = await pasda_s3.run(request)
        with pytest.raises(HTTPException) as exc:
            await pasda_s3.run(request)
        assert exc.value.status_code == 409
        await messages(first)
        assert (await messages(await pasda_s3.run(request)))[-1]["success"] is True

    asyncio.run(check())


def test_disconnect_terminates_child_and_releases_lock(workspace, monkeypatch):
    processes = []

    async def spawn(*args, **kwargs):
        process = FakeProcess(0)
        processes.append(process)
        return process

    monkeypatch.setattr(pasda_s3.asyncio, "create_subprocess_exec", spawn)

    async def check():
        response = await pasda_s3.run(pasda_s3.S3RunRequest(action="compare"))
        await anext(response.body_iterator)  # Initial status.
        await anext(response.body_iterator)  # Child process has started.
        await response.body_iterator.aclose()
        assert processes[0].terminated
        await messages(await pasda_s3.run(pasda_s3.S3RunRequest(action="compare")))

    asyncio.run(check())


def test_start_failure_reports_failure_and_releases_lock(workspace, monkeypatch):
    async def spawn(*args, **kwargs):
        raise OSError("Cannot start process")

    monkeypatch.setattr(pasda_s3.asyncio, "create_subprocess_exec", spawn)

    async def check():
        for _ in range(2):
            events = await messages(
                await pasda_s3.run(pasda_s3.S3RunRequest(action="compare"))
            )
            assert events[-1]["success"] is False
            assert "Cannot start process" in events[-2]["message"]

    asyncio.run(check())


def test_missing_comparison_blocks_upload(workspace):
    (workspace / "pasda_s3_comparison.csv").unlink()
    with pytest.raises(HTTPException, match="Compare with S3 first"):
        asyncio.run(pasda_s3.run(pasda_s3.S3RunRequest(action="upload")))


def test_summary_and_downloads_use_fixed_report_paths(workspace):
    result = asyncio.run(pasda_s3.summary())
    assert result["reports"]["comparison"]["counts"] == {
        "missing": 1,
        "changed": 1,
        "identical": 1,
    }
    assert result["reports"]["uploads"]["exists"] is False
    response = asyncio.run(pasda_s3.download_report("comparison"))
    assert response.path == workspace / "pasda_s3_comparison.csv"
    for name in ("../config/pasda.yaml", "uploads"):
        with pytest.raises(HTTPException) as exc:
            asyncio.run(pasda_s3.download_report(name))
        assert exc.value.status_code == 404


def test_unsupported_actions_and_options_are_rejected():
    for values in (
        {"action": "shell"},
        {"action": "compare", "command": "anything"},
        {"action": "upload", "profile": "x\nanything"},
    ):
        with pytest.raises(ValidationError):
            pasda_s3.S3RunRequest(**values)


def test_comparison_cli_returns_failure_when_report_contains_errors(
    tmp_path, monkeypatch
):
    from scripts import compare_pasda_s3

    config = tmp_path / "pasda.yaml"
    registry = tmp_path / "registry.csv"
    registry.write_text("metadata_filename,xml_sha256\na.xml,hash\n")
    config.write_text(
        yaml.safe_dump(
            {"metadata_registry_path": str(registry), "output_dir": str(tmp_path)}
        )
    )
    captured = []

    def compare(records, settings, output_dir):
        captured.append(settings)
        return {"s3_comparison_csv": "report.csv", "s3_comparison_counts": {"error": 1}}

    monkeypatch.setattr(compare_pasda_s3, "write_s3_comparison", compare)
    monkeypatch.setattr(
        "sys.argv", ["compare", "--config", str(config), "--profile", "browser-profile"]
    )
    assert compare_pasda_s3.main() == 1
    assert captured[0]["s3_profile"] == "browser-profile"
