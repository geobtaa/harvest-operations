import csv
import hashlib
import json
from pathlib import Path

import pytest

from scripts.reprocess_pasda import reprocess_pasda_batch


HARVEST_DATE = "2026-11-18"


@pytest.fixture
def saved_batch(tmp_path, monkeypatch):
    def no_network(*args, **kwargs):
        raise AssertionError("Offline reprocessing must not access the network")

    monkeypatch.setattr("requests.sessions.Session.request", no_network)
    monkeypatch.setattr("utils.s3_xml.build_s3_client", no_network)
    root = tmp_path / "pasda"
    upload = root / "upload"
    upload.mkdir(parents=True)
    records = [
        {
            "source_record_id": "AdamsCounty_AgSecurityAreas202610",
            "title": "Adams County - Agriculture Security Areas",
            "creator": "Adams County, Pennsylvania",
        },
        {
            "source_record_id": "AlleghenyCounty_Parcels20261109",
            "title": "Allegheny County Parcels 20261109",
            "creator": "Allegheny County GIS",
        },
        {
            "source_record_id": "AdamsCounty_AgSecurityAreas202609",
            "title": "Adams County - Agriculture Security Areas",
            "creator": "Adams County, Pennsylvania",
        },
    ]
    for record in records:
        record.update(
            metadata_filename=record["source_record_id"] + ".xml",
            xml_sha256="a" * 64,
            place_keywords=[],
        )
    metadata = tmp_path / "metadata.csv"
    with metadata.open("w", newline="") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=["metadata_filename", "last_seen", "xml_sha256"]
        )
        writer.writeheader()
        writer.writerows(
            {
                "metadata_filename": r["metadata_filename"],
                "last_seen": HARVEST_DATE,
                "xml_sha256": r["xml_sha256"],
            }
            for r in records
        )
    normalized = tmp_path / "normalized.jsonl"
    normalized.write_text("".join(json.dumps(record) + "\n" for record in records))
    counties = tmp_path / "counties.csv"
    counties.write_text(
        "County\nPennsylvania--Adams County\nPennsylvania--Allegheny County\n"
    )
    for kind, record in zip(("new", "changed"), records):
        with (upload / f"{HARVEST_DATE}_pasda_aardvark_{kind}.csv").open(
            "w", newline=""
        ) as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=[
                    "ID",
                    "Title",
                    "Spatial Coverage",
                    "Alternative Title",
                    "Date Accessioned",
                    "Provenance",
                    "Custom Note",
                ],
            )
            writer.writeheader()
            writer.writerow(
                {
                    "ID": "pasda-" + record["source_record_id"],
                    "Title": record["title"],
                    "Spatial Coverage": "",
                    "Alternative Title": record["title"],
                    "Date Accessioned": HARVEST_DATE,
                    "Provenance": "Original harvest provenance.",
                    "Custom Note": "Keep this local edit.",
                }
            )
        (upload / f"{HARVEST_DATE}_pasda_distributions_{kind}.csv").write_bytes(
            b"friendlier_id,reference_type,distribution_url,label\r\npasda-test,download,https://example.com/test.zip,Shapefile\r\n"
        )
    config = {
        "output_dir": str(root),
        "metadata_registry_path": str(metadata),
        "normalized_registry_path": str(normalized),
        "spatial_counties_csv": str(counties),
        "s3_compare_enabled": True,
    }
    return config, upload


def fingerprints(paths):
    return {
        str(path): hashlib.sha256(Path(path).read_bytes()).hexdigest() for path in paths
    }


def test_reprocesses_saved_batch_only_preserving_other_fields_and_sources(saved_batch):
    config, upload = saved_batch
    sources = list(upload.glob("*.csv")) + [
        Path(config[key])
        for key in ("metadata_registry_path", "normalized_registry_path")
    ]
    before = fingerprints(sources)
    result = reprocess_pasda_batch(config, HARVEST_DATE)
    assert result["counts"]["new_records"] == 1
    assert result["counts"]["changed_records"] == 1
    assert result["counts"]["modified_records"] == 2
    for kind, expected in (
        ("new", "Agriculture Security Areas [Pennsylvania--Adams County] {2026-10}"),
        ("changed", "Parcels [Pennsylvania--Allegheny County] {2026-11-09}"),
    ):
        source = upload / f"{HARVEST_DATE}_pasda_aardvark_{kind}.csv"
        with source.open(newline="") as handle:
            original = list(csv.DictReader(handle))
        with Path(result["files"][f"{kind}_primary_csv"]).open(newline="") as handle:
            reader = csv.DictReader(handle)
            rows = list(reader)
        assert list(rows[0]) == list(original[0])
        assert len(rows) == 1
        assert rows[0]["ID"] == original[0]["ID"]
        assert rows[0]["Title"] == expected
        assert rows[0]["Spatial Coverage"].startswith("Pennsylvania--")
        for key in set(original[0]) - {
            "Title",
            "Alternative Title",
            "Spatial Coverage",
        }:
            assert rows[0][key] == original[0][key]
        distribution = upload / f"{HARVEST_DATE}_pasda_distributions_{kind}.csv"
        assert (
            Path(result["files"][distribution.stem]).read_bytes()
            == distribution.read_bytes()
        )
    assert fingerprints(sources) == before
    regenerated = fingerprints(Path(result["files"][key]) for key in result["files"])
    reprocess_pasda_batch(config, HARVEST_DATE)
    assert fingerprints(Path(path) for path in regenerated) == regenerated


@pytest.mark.parametrize("selected_duplicate", [False, True])
def test_only_duplicate_ids_in_selected_batch_block_reprocessing(
    saved_batch, selected_duplicate
):
    config, _ = saved_batch
    records = [
        json.loads(line)
        for line in Path(config["normalized_registry_path"]).read_text().splitlines()
    ]
    new_records = []
    source_id = (
        records[0]["source_record_id"] if selected_duplicate else "unrelated-duplicate"
    )
    for index in range(2):
        new_records.append(
            {
                **records[0],
                "source_record_id": source_id,
                "metadata_filename": f"unrelated-{index}.xml",
            }
        )
    with Path(config["normalized_registry_path"]).open("a") as handle:
        handle.write("".join(json.dumps(record) + "\n" for record in new_records))
    with Path(config["metadata_registry_path"]).open("a", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerows(
            [record["metadata_filename"], HARVEST_DATE, record["xml_sha256"]]
            for record in new_records
        )
    if selected_duplicate:
        with pytest.raises(ValueError, match="Ambiguous source metadata"):
            reprocess_pasda_batch(config, HARVEST_DATE)
    else:
        result = reprocess_pasda_batch(config, HARVEST_DATE)
        assert result["counts"]["new_records"] == 1
        assert result["counts"]["changed_records"] == 1


@pytest.mark.parametrize(
    "problem", ["missing_record", "hash_mismatch", "wrong_snapshot", "original_output"]
)
def test_reprocessing_preflights_inputs_before_writing(saved_batch, tmp_path, problem):
    config, upload = saved_batch
    output = tmp_path / "reprocessed"
    if problem == "missing_record":
        path = upload / f"{HARVEST_DATE}_pasda_aardvark_changed.csv"
        path.write_text(
            path.read_text().replace(
                "pasda-AlleghenyCounty_Parcels20261109", "pasda-missing"
            )
        )
    elif problem == "hash_mismatch":
        path = Path(config["normalized_registry_path"])
        path.write_text(
            path.read_text().replace('"' + "a" * 64 + '"', '"' + "b" * 64 + '"')
        )
    elif problem == "wrong_snapshot":
        path = Path(config["metadata_registry_path"])
        path.write_text(path.read_text().replace(HARVEST_DATE, "2026-12-01"))
    else:
        output = upload.parent
    with pytest.raises(ValueError):
        reprocess_pasda_batch(config, HARVEST_DATE, output)
    if problem != "original_output":
        assert not output.exists()
