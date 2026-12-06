"""Compare source XML hashes with S3 and upload selected, verified XMLs."""

import base64
import hashlib
import json
import re
from pathlib import Path


REPORT_FIELDS = [
    "metadata_filename",
    "bucket",
    "key",
    "source_sha256",
    "s3_sha256",
    "s3_etag",
    "status",
    "action",
    "error",
]


def build_s3_client(profile=None):
    import boto3
    from botocore.exceptions import NoCredentialsError

    session = boto3.Session(profile_name=profile)
    credentials = session.get_credentials()
    if credentials is None:
        raise NoCredentialsError()
    # Resolve or refresh SSO once, before processing thousands of report rows.
    credentials.get_frozen_credentials()
    return session.client("s3")


def valid_sha256(value):
    return bool(re.fullmatch(r"[0-9a-fA-F]{64}", str(value or "")))


def s3_xml_key(destination, filename):
    return "/".join(filter(None, [destination.get("prefix", "").strip("/"), filename]))


def load_fingerprints(path):
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def compare_xml_to_s3(records, destinations, *, client, fingerprints=None):
    """Return report rows and verified fingerprints; never write to S3.

    Source records must provide metadata_filename and xml_sha256. A registry
    record is sufficient: local XML files are not required. Cached fingerprints
    are scoped by bucket/key and invalidated by the object's current identity.
    """
    records = list(records)
    fingerprints = dict(fingerprints or {})
    reports = []
    for destination in destinations:
        bucket = destination["bucket"]
        if not bucket:
            raise ValueError("S3 destination requires a bucket")
        for record in records:
            filename = record.get("metadata_filename", "")
            source_hash = str(record.get("xml_sha256", "")).lower()
            key = s3_xml_key(destination, filename)
            cache_key = json.dumps([bucket, key])
            report = dict.fromkeys(REPORT_FIELDS, "")
            report.update(
                metadata_filename=filename,
                bucket=bucket,
                key=key,
                source_sha256=source_hash,
                status="error",
                action="review",
            )
            reports.append(report)
            try:
                if not filename or "/" in filename or "\\" in filename:
                    raise ValueError("Expected a plain XML filename")
                if not valid_sha256(source_hash):
                    raise ValueError(
                        "Source SHA-256 unavailable; harvest this record first"
                    )
                try:
                    head = client.head_object(Bucket=bucket, Key=key)
                except Exception as exc:
                    # AccessDenied (403) must never be treated as a missing file.
                    code = getattr(exc, "response", {}).get("Error", {}).get("Code")
                    if code not in {"404", "NoSuchKey", "NotFound"}:
                        raise
                    fingerprints.pop(cache_key, None)
                    report.update(status="missing", action="upload")
                    continue
                identity = {
                    field: str(head.get(field, ""))
                    for field in ("ETag", "VersionId", "ContentLength", "LastModified")
                }
                report["s3_etag"] = head.get("ETag", "")
                cached = fingerprints.get(cache_key, {})
                if not isinstance(cached, dict):
                    cached = {}
                can_reuse = (
                    identity["ETag"]
                    and identity["LastModified"]
                    and cached.get("identity") == identity
                    and valid_sha256(cached.get("sha256"))
                )
                if can_reuse:
                    remote_hash = cached["sha256"]
                else:
                    args = {"Bucket": bucket, "Key": key}
                    if head.get("ETag"):
                        args["IfMatch"] = head["ETag"]
                    if head.get("VersionId"):
                        args["VersionId"] = head["VersionId"]
                    response = client.get_object(**args)
                    body = response["Body"]
                    try:
                        digest = hashlib.sha256()
                        for chunk in iter(lambda: body.read(1024 * 1024), b""):
                            digest.update(chunk)
                        remote_hash = digest.hexdigest()
                    finally:
                        body.close()
                    fingerprints[cache_key] = {
                        "identity": identity,
                        "sha256": remote_hash,
                    }
                same = remote_hash == source_hash
                report.update(
                    s3_sha256=remote_hash,
                    status="identical" if same else "changed",
                    action="skip" if same else "replace",
                )
            except Exception as exc:
                report["error"] = str(exc)
    return reports, fingerprints


UPLOAD_REPORT_FIELDS = REPORT_FIELDS + ["local_path", "result"]


def upload_xml_to_s3(
    comparison_rows,
    destinations,
    cache_dir,
    *,
    client,
    apply=False,
    include_changed=False,
    on_result=None,
):
    """Recheck report candidates, conditionally upload, and read back to verify.

    Preview and missing-only are the defaults. The input report defines the
    candidate set, but neither its status nor its destination is blindly trusted.
    Results can be checkpointed by on_result after each object.
    """
    destinations = list(destinations)
    if not destinations:
        raise ValueError("Configure at least one s3_destinations entry")
    root = Path(cache_dir).resolve()
    results = []
    seen = set()
    for candidate in comparison_rows:
        if candidate.get("status") not in {"missing", "changed"}:
            continue
        result = {field: candidate.get(field, "") for field in REPORT_FIELDS}
        result.update(local_path="", result="error", error="")
        try:
            filename = candidate["metadata_filename"]
            if (
                not filename
                or filename in {".", ".."}
                or "/" in filename
                or "\\" in filename
                or not filename.lower().endswith(".xml")
            ):
                raise ValueError("Expected a plain XML filename")
            bucket, key = candidate["bucket"], candidate["key"]
            destination = next(
                (
                    destination
                    for destination in destinations
                    if bucket == destination["bucket"]
                    and key == s3_xml_key(destination, filename)
                ),
                None,
            )
            if destination is None:
                raise ValueError(
                    "Report destination does not match configured S3 destinations"
                )
            if (bucket, key) in seen:
                raise ValueError("Duplicate destination in comparison report")
            seen.add((bucket, key))
            local_path = (root / filename).resolve()
            result["local_path"] = str(local_path)
            if not local_path.is_relative_to(root):
                raise ValueError(
                    "XML path points outside the configured cache directory"
                )
            source_hash = candidate["source_sha256"].lower()
            if not valid_sha256(source_hash):
                raise ValueError("Comparison report has no valid source SHA-256")
            # Upload the exact bytes hashed here, even if the file changes later.
            content = local_path.read_bytes()
            if hashlib.sha256(content).hexdigest() != source_hash:
                raise ValueError(
                    "Local XML differs from the comparison report; compare again"
                )
            record = {"metadata_filename": filename, "xml_sha256": source_hash}
            checked, _ = compare_xml_to_s3([record], [destination], client=client)
            current = checked[0]
            result.update(current)
            if current["status"] == "error":
                raise ValueError(current["error"])
            if current["status"] == "identical":
                result["result"] = "skipped_identical"
            elif current["status"] == "changed" and not include_changed:
                result["result"] = "skipped_changed"
            else:
                if current["status"] == "changed" and (
                    candidate["status"] != "changed"
                    or candidate.get("s3_sha256") != current["s3_sha256"]
                ):
                    raise ValueError(
                        "S3 content changed since the report; compare and review again"
                    )
                replacing = current["status"] == "changed"
                if not apply:
                    result["result"] = (
                        "preview_replace" if replacing else "preview_upload"
                    )
                else:
                    condition = {"IfNoneMatch": "*"}
                    if replacing:
                        if not current["s3_etag"]:
                            raise ValueError(
                                "Cannot replace an object without its current ETag"
                            )
                        condition = {"IfMatch": current["s3_etag"]}
                    client.put_object(
                        Bucket=bucket,
                        Key=key,
                        Body=content,
                        ContentType="application/xml",
                        ChecksumSHA256=base64.b64encode(
                            bytes.fromhex(source_hash)
                        ).decode("ascii"),
                        Metadata={"sha256": source_hash, "source-system": "PASDA"},
                        **condition,
                    )
                    # A failed read-back is not recorded as a successful upload.
                    verified, _ = compare_xml_to_s3(
                        [record], [destination], client=client
                    )
                    result.update(verified[0])
                    if verified[0]["status"] != "identical":
                        raise ValueError(
                            "Upload submitted but read-back verification failed: "
                            + (verified[0]["error"] or verified[0]["status"])
                        )
                    result["result"] = "replaced" if replacing else "uploaded"
        except Exception as exc:
            result.update(result="error", error=str(exc))
        results.append(result)
        if on_result is not None:
            on_result(result)
    return results


def write_s3_comparison(records, config, output_dir, *, client=None):
    """Write comparison CSV and a local fingerprint cache; return output paths."""
    import csv

    destinations = config.get("s3_destinations", [])
    if not destinations:
        raise ValueError("Configure at least one s3_destinations entry")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    cache_path = Path(
        config.get("s3_fingerprint_cache", output_dir / "s3_fingerprints.json")
    )
    rows, fingerprints = compare_xml_to_s3(
        list(records),
        destinations,
        client=client
        if client is not None
        else build_s3_client(config.get("s3_profile")),
        fingerprints=load_fingerprints(cache_path),
    )
    report_path = output_dir / "pasda_s3_comparison.csv"
    with report_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=REPORT_FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(json.dumps(fingerprints, indent=2) + "\n", encoding="utf-8")
    counts = {
        status: sum(row["status"] == status for row in rows)
        for status in ("missing", "identical", "changed", "error")
    }
    print(f"[S3 comparison] {counts}")
    return {
        "s3_comparison_csv": str(report_path),
        "s3_fingerprint_cache": str(cache_path),
        "s3_comparison_counts": counts,
    }
