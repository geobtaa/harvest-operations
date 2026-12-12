import base64
import csv
import hashlib
import io
import json
from datetime import datetime, timezone

import boto3
import pytest
from botocore.stub import Stubber

from utils.s3_xml import (
    compare_xml_to_s3,
    load_fingerprints,
    write_s3_comparison,
    upload_xml_to_s3,
)


XML = b"<metadata>roads</metadata>"
SHA256 = hashlib.sha256(XML).hexdigest()
RECORD = {"metadata_filename": "roads.xml", "xml_sha256": SHA256}
DESTINATIONS = [{"bucket": "test-bucket", "prefix": "store/asset/pasda/"}]
ARGS = {"Bucket": "test-bucket", "Key": "store/asset/pasda/roads.xml"}
HEAD = {
    "ETag": '"opaque-multipart-etag-2"',
    "ContentLength": len(XML),
    "LastModified": datetime(2026, 12, 1, tzinfo=timezone.utc),
}


@pytest.fixture
def s3():
    # Explicit dummy credentials ensure tests never contact credential services.
    client = boto3.client(
        "s3",
        region_name="us-east-2",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    with Stubber(client) as stub:
        yield client, stub
        stub.assert_no_pending_responses()


def add_read(stub, content=XML, head=None):
    head = dict(HEAD if head is None else head)
    stub.add_response("head_object", head, ARGS)
    args = {**ARGS, "IfMatch": head["ETag"]}
    if head.get("VersionId"):
        args["VersionId"] = head["VersionId"]
    body = io.BytesIO(content)
    stub.add_response("get_object", {"Body": body}, args)
    return body


def test_legacy_object_hashed_then_reused_without_local_xml(s3):
    client, stub = s3
    body = add_read(stub)
    rows, cache = compare_xml_to_s3([RECORD], DESTINATIONS, client=client)
    assert rows[0]["status"] == "identical"
    assert rows[0]["action"] == "skip"
    assert rows[0]["s3_sha256"] == SHA256
    assert body.closed

    stub.add_response("head_object", HEAD, ARGS)
    rows, _ = compare_xml_to_s3(
        [RECORD], DESTINATIONS, client=client, fingerprints=cache
    )
    assert rows[0]["status"] == "identical"


def test_changed_object_and_cache_invalidation_with_same_size(s3):
    client, stub = s3
    add_read(stub)
    _, cache = compare_xml_to_s3([RECORD], DESTINATIONS, client=client)
    changed = XML.replace(b"roads", b"lakes")
    # Even if ETag and size match, modified headers invalidate the fingerprint.
    head = {**HEAD, "LastModified": datetime(2026, 12, 2, tzinfo=timezone.utc)}
    add_read(stub, content=changed, head=head)
    rows, _ = compare_xml_to_s3(
        [RECORD], DESTINATIONS, client=client, fingerprints=cache
    )
    assert rows[0]["status"] == "changed"
    assert rows[0]["action"] == "replace"


@pytest.mark.parametrize(
    "code,http,status",
    [
        ("404", 404, "missing"),
        ("NoSuchKey", 404, "missing"),
        ("AccessDenied", 403, "error"),
        ("NoSuchBucket", 404, "error"),
        ("InternalError", 500, "error"),
    ],
)
def test_missing_and_service_errors_are_distinct(s3, code, http, status):
    client, stub = s3
    stub.add_client_error(
        "head_object",
        service_error_code=code,
        http_status_code=http,
        expected_params=ARGS,
    )
    rows, _ = compare_xml_to_s3([RECORD], DESTINATIONS, client=client)
    assert rows[0]["status"] == status
    assert rows[0]["action"] == ("upload" if status == "missing" else "review")


def test_failed_conditional_read_does_not_cache_or_recommend_replace(s3):
    client, stub = s3
    stub.add_response("head_object", HEAD, ARGS)
    stub.add_client_error(
        "get_object",
        service_error_code="PreconditionFailed",
        http_status_code=412,
        expected_params={**ARGS, "IfMatch": HEAD["ETag"]},
    )
    rows, cache = compare_xml_to_s3([RECORD], DESTINATIONS, client=client)
    assert rows[0]["status"] == "error"
    assert rows[0]["action"] == "review"
    assert cache == {}


def test_versions_are_read_explicitly(s3):
    client, stub = s3
    add_read(stub, head={**HEAD, "VersionId": "version-1"})
    rows, _ = compare_xml_to_s3([RECORD], DESTINATIONS, client=client)
    assert rows[0]["status"] == "identical"


def test_missing_source_hash_requires_review_without_s3_calls(s3):
    client, _ = s3
    rows, _ = compare_xml_to_s3(
        [{"metadata_filename": "roads.xml"}], DESTINATIONS, client=client
    )
    assert rows[0]["status"] == "error"
    assert "Source SHA-256 unavailable" in rows[0]["error"]


def test_destinations_are_independent_and_generator_is_reusable(s3):
    client, stub = s3
    add_read(stub)
    stub.add_client_error(
        "head_object",
        service_error_code="404",
        http_status_code=404,
        expected_params={**ARGS, "Bucket": "second-bucket"},
    )
    destinations = DESTINATIONS + [
        {"bucket": "second-bucket", "prefix": "store/asset/pasda"}
    ]
    rows, _ = compare_xml_to_s3(iter([RECORD]), destinations, client=client)
    assert [row["status"] for row in rows] == ["identical", "missing"]


def test_report_and_cache_can_be_reloaded(s3, tmp_path):
    client, stub = s3
    add_read(stub)
    config = {"s3_destinations": DESTINATIONS}
    results = write_s3_comparison([RECORD], config, tmp_path, client=client)
    with open(results["s3_comparison_csv"], newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert rows[0]["status"] == "identical"
    cache = load_fingerprints(results["s3_fingerprint_cache"])
    assert next(iter(cache.values()))["sha256"] == SHA256
    stub.add_response("head_object", HEAD, ARGS)
    write_s3_comparison([RECORD], config, tmp_path, client=client)


def test_corrupt_cache_is_disposable(tmp_path):
    path = tmp_path / "cache.json"
    assert load_fingerprints(path) == {}
    path.write_text("invalid JSON")
    assert load_fingerprints(path) == {}
    path.write_text(json.dumps([]))
    assert load_fingerprints(path) == {}


def test_comparison_requires_destination(tmp_path):
    with pytest.raises(ValueError, match="s3_destinations"):
        write_s3_comparison([RECORD], {}, tmp_path)


def test_standalone_command_compares_registry_without_harvesting(
    s3, tmp_path, monkeypatch
):
    import yaml

    from scripts.compare_pasda_s3 import main

    client, stub = s3
    add_read(stub)
    registry = tmp_path / "registry.csv"
    with registry.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(RECORD))
        writer.writeheader()
        writer.writerow(RECORD)
    config = tmp_path / "pasda.yaml"
    config.write_text(
        yaml.safe_dump(
            {
                "metadata_registry_path": str(registry),
                "output_dir": str(tmp_path / "outputs"),
                "s3_destinations": DESTINATIONS,
            }
        )
    )
    monkeypatch.setattr("utils.s3_xml.build_s3_client", lambda profile: client)
    monkeypatch.setattr("sys.argv", ["compare_pasda_s3", "--config", str(config)])
    main()
    report = tmp_path / "outputs" / "reports" / "pasda_s3_comparison.csv"
    with report.open(newline="") as handle:
        assert next(csv.DictReader(handle))["status"] == "identical"


@pytest.mark.parametrize("enabled", [True, False])
def test_harvester_compares_selected_registry_reused_records(
    s3,
    tmp_path,
    monkeypatch,
    enabled,
):
    import pandas as pd

    from harvesters.pasda import PasdaHarvester

    client, stub = s3
    monkeypatch.setattr("utils.s3_xml.build_s3_client", lambda profile: client)
    config = {
        "output_dir": str(tmp_path),
        "use_registry": False,
        "write_report_outputs": False,
        "s3_compare_enabled": enabled,
        "s3_destinations": DESTINATIONS,
    }
    harvester = PasdaHarvester(config)
    harvester.manifest_rows = [
        {**RECORD, "xml_fetch_status": "registry", "raw_xml_path": ""}
    ]
    if enabled:
        add_read(stub)
    results = harvester.write_outputs(pd.DataFrame())
    assert ("s3_comparison_csv" in results) == enabled
    if enabled:
        with open(results["s3_comparison_csv"], newline="") as handle:
            assert next(csv.DictReader(handle))["status"] == "identical"


def upload_candidate(status="missing", old_content=b"old"):
    return {
        "metadata_filename": RECORD["metadata_filename"],
        "source_sha256": SHA256,
        "s3_sha256": hashlib.sha256(old_content).hexdigest()
        if status == "changed"
        else "",
        "bucket": ARGS["Bucket"],
        "key": ARGS["Key"],
        "status": status,
    }


def add_missing(stub):
    stub.add_client_error(
        "head_object",
        service_error_code="404",
        http_status_code=404,
        expected_params=ARGS,
    )


def add_put(stub, *, replacing=False, error=None):
    params = {
        **ARGS,
        "Body": XML,
        "ContentType": "application/xml",
        "ChecksumSHA256": base64.b64encode(bytes.fromhex(SHA256)).decode("ascii"),
        "Metadata": {"sha256": SHA256, "source-system": "PASDA"},
        **({"IfMatch": HEAD["ETag"]} if replacing else {"IfNoneMatch": "*"}),
    }
    if error:
        stub.add_client_error(
            "put_object",
            service_error_code=error,
            http_status_code=412,
            expected_params=params,
        )
    else:
        stub.add_response("put_object", {"ETag": '"uploaded"'}, params)


@pytest.fixture
def local_xml(tmp_path):
    path = tmp_path / RECORD["metadata_filename"]
    path.write_bytes(XML)
    return tmp_path


def test_upload_preview_never_writes(s3, local_xml):
    client, stub = s3
    add_missing(stub)
    rows = upload_xml_to_s3(
        [upload_candidate()], DESTINATIONS, local_xml, client=client
    )
    assert rows[0]["result"] == "preview_upload"


def test_upload_missing_conditionally_and_verify(s3, local_xml):
    client, stub = s3
    add_missing(stub)
    add_put(stub)
    add_read(stub)
    rows = upload_xml_to_s3(
        [upload_candidate()], DESTINATIONS, local_xml, client=client, apply=True
    )
    assert rows[0]["result"] == "uploaded"
    assert rows[0]["s3_sha256"] == SHA256


def test_upload_rerun_skips_identical(s3, local_xml):
    client, stub = s3
    add_read(stub)
    rows = upload_xml_to_s3(
        [upload_candidate()], DESTINATIONS, local_xml, client=client, apply=True
    )
    assert rows[0]["result"] == "skipped_identical"


def test_upload_missing_only_leaves_changes_untouched(s3, local_xml):
    client, stub = s3
    add_read(stub, content=b"old")
    rows = upload_xml_to_s3(
        [upload_candidate("changed")],
        DESTINATIONS,
        local_xml,
        client=client,
        apply=True,
    )
    assert rows[0]["result"] == "skipped_changed"


@pytest.mark.parametrize("apply", [True, False])
def test_upload_replacements_require_flag_and_match_reviewed_content(
    s3, local_xml, apply
):
    client, stub = s3
    add_read(stub, content=b"old")
    if apply:
        add_put(stub, replacing=True)
        add_read(stub)
    rows = upload_xml_to_s3(
        [upload_candidate("changed")],
        DESTINATIONS,
        local_xml,
        client=client,
        apply=apply,
        include_changed=True,
    )
    assert rows[0]["result"] == ("replaced" if apply else "preview_replace")


@pytest.mark.parametrize("status", ["missing", "changed"])
def test_upload_rejects_s3_changes_since_report(s3, local_xml, status):
    client, stub = s3
    add_read(stub, content=b"a newer change")
    rows = upload_xml_to_s3(
        [upload_candidate(status)],
        DESTINATIONS,
        local_xml,
        client=client,
        apply=True,
        include_changed=True,
    )
    assert rows[0]["result"] == "error"
    assert "changed since the report" in rows[0]["error"]


@pytest.mark.parametrize(
    "change", ["hash", "missing", "destination", "path", "symlink"]
)
def test_upload_rejects_invalid_local_files_and_destinations(
    s3, local_xml, tmp_path, change
):
    client, _ = s3
    candidate = upload_candidate()
    path = local_xml / RECORD["metadata_filename"]
    if change == "hash":
        path.write_bytes(b"new local contents")
    elif change == "missing":
        path.unlink()
    elif change == "destination":
        candidate["bucket"] = "unconfigured-bucket"
    elif change == "path":
        candidate["metadata_filename"] = "../roads.xml"
    elif change == "symlink":
        path.unlink()
        path.symlink_to(tmp_path.parent / "outside.xml")
    rows = upload_xml_to_s3(
        [candidate], DESTINATIONS, local_xml, client=client, apply=True
    )
    assert rows[0]["result"] == "error"


def test_upload_conditional_write_failure_is_reported(s3, local_xml):
    client, stub = s3
    add_missing(stub)
    add_put(stub, error="PreconditionFailed")
    rows = upload_xml_to_s3(
        [upload_candidate()], DESTINATIONS, local_xml, client=client, apply=True
    )
    assert rows[0]["result"] == "error"
    assert "PreconditionFailed" in rows[0]["error"]


def test_upload_verification_failure_is_not_success(s3, local_xml):
    client, stub = s3
    add_missing(stub)
    add_put(stub)
    add_read(stub, content=b"unexpected contents")
    rows = upload_xml_to_s3(
        [upload_candidate()], DESTINATIONS, local_xml, client=client, apply=True
    )
    assert rows[0]["result"] == "error"
    assert "verification failed" in rows[0]["error"]


def test_upload_only_selects_missing_and_changed_rows_and_checkpoints_errors(
    s3, local_xml
):
    client, stub = s3
    add_missing(stub)
    checkpoints = []
    candidates = [
        upload_candidate("identical"),
        upload_candidate("error"),
        upload_candidate(),
        {**upload_candidate(), "source_sha256": "bad"},
    ]
    rows = upload_xml_to_s3(
        candidates, DESTINATIONS, local_xml, client=client, on_result=checkpoints.append
    )
    assert [row["result"] for row in rows] == ["preview_upload", "error"]
    assert checkpoints == rows


def test_upload_access_denied_never_becomes_missing(s3, local_xml):
    client, stub = s3
    stub.add_client_error(
        "head_object",
        service_error_code="AccessDenied",
        http_status_code=403,
        expected_params=ARGS,
    )
    rows = upload_xml_to_s3(
        [upload_candidate()], DESTINATIONS, local_xml, client=client, apply=True
    )
    assert rows[0]["result"] == "error"
    assert "AccessDenied" in rows[0]["error"]


@pytest.mark.parametrize(
    "flags,expected",
    [
        ([], "preview_upload"),
        (["--apply"], "uploaded"),
        (["--apply", "--include-changed"], "replaced"),
        (["--apply", "--include-changed"], "error"),
    ],
)
def test_uploader_cli_modes_and_error_exit(s3, local_xml, monkeypatch, flags, expected):
    import yaml

    from scripts.upload_pasda_s3 import main
    from utils.s3_xml import REPORT_FIELDS

    client, stub = s3
    reports_dir = local_xml / "reports"
    reports_dir.mkdir()
    report_path = reports_dir / "pasda_s3_comparison.csv"
    row = upload_candidate("changed" if expected == "replaced" else "missing")
    with report_path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=REPORT_FIELDS)
        writer.writeheader()
        writer.writerow(row)
    original_report = report_path.read_bytes()
    config = local_xml / "pasda.yaml"
    config.write_text(
        yaml.safe_dump(
            {
                "output_dir": str(local_xml),
                "cache_dir": str(local_xml),
                "s3_destinations": DESTINATIONS,
            }
        )
    )
    if expected == "error":
        (local_xml / RECORD["metadata_filename"]).unlink()
    elif expected == "replaced":
        add_read(stub, content=b"old")
        add_put(stub, replacing=True)
        add_read(stub)
    else:
        add_missing(stub)
        if expected == "uploaded":
            add_put(stub)
            add_read(stub)
    monkeypatch.setattr(
        "scripts.upload_pasda_s3.build_s3_client", lambda profile: client
    )
    monkeypatch.setattr(
        "sys.argv", ["upload_pasda_s3", "--config", str(config), *flags]
    )
    assert main() == (1 if expected == "error" else 0)
    name = (
        "pasda_s3_upload_results.csv"
        if "--apply" in flags
        else "pasda_s3_upload_preview.csv"
    )
    with (reports_dir / name).open(newline="") as handle:
        assert next(csv.DictReader(handle))["result"] == expected
    assert report_path.read_bytes() == original_report


def test_expired_credentials_fail_before_processing_objects(monkeypatch):
    from unittest.mock import Mock

    from botocore.exceptions import TokenRetrievalError

    from utils.s3_xml import build_s3_client

    session = Mock()
    session.get_credentials.return_value.get_frozen_credentials.side_effect = (
        TokenRetrievalError(
            provider="sso", error_msg="Token has expired and refresh failed"
        )
    )
    monkeypatch.setattr("boto3.Session", lambda **kwargs: session)
    with pytest.raises(TokenRetrievalError):
        build_s3_client("test")
    session.client.assert_not_called()
