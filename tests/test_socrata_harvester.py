from pathlib import Path
from datetime import date
import io
import time
from unittest.mock import patch

import pandas as pd
import pytest
import requests

from harvesters.socrata import SocrataHarvester
from harvesters.socrata import (
    filter_valid_socrata_geojson_distributions,
    socrata_check_geojson,
    keep_socrata_harvest_records_in_primary_upload,
    socrata_map_resource_fields,
)
from utils.harvest_reports import build_harvest_report_dataframe


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


def test_socrata_uses_workflow_lifecycle_fields_and_website_defaults(tmp_path: Path) -> None:
    workflow_csv = tmp_path / "py-socrata.csv"
    metadata_csv = tmp_path / "websites.csv"

    pd.DataFrame(
        [
            {
                "Title": "Harvest record for Example Socrata",
                "Resource Class": "Series",
                "Publication State": "draft",
                "Website Platform": "Socrata Workflow",
                "Endpoint URL": "https://data.example.org/data.json",
                "Endpoint Description": "Workflow DCAT API",
                "Is Harvested": "true",
                "Last Harvested": "2026-01-01",
                "Accrual Method": "Workflow retrieval",
                "Accrual Periodicity": "Daily",
                "Harvest Workflow": "py_socrata",
                "Access Rights": "Public",
                "Suppressed Record": "true",
                "ID": "harvest_site-1",
                "Identifier": "site-1",
                "Code": "site-1",
            }
        ]
    ).to_csv(workflow_csv, index=False)

    pd.DataFrame(
        [
            {
                "Title": "Example Socrata Portal",
                "Provider": "Example Provider",
                "Spatial Coverage": "Example County|Example State",
                "Bounding Box": "-10.000,20.000,-9.000,21.000",
                "Member Of": "example-member",
                "ID": "site-1",
                "Identifier": "https://data.example.org",
                "Code": "site-1",
            }
        ]
    ).to_csv(metadata_csv, index=False)

    config = {
        "input_csv": str(workflow_csv),
        "hub_metadata_csv": str(metadata_csv),
        "output_primary_csv": "outputs/socrata_primary.csv",
        "output_distributions_csv": "outputs/socrata_distributions.csv",
    }
    harvester = SocrataHarvester(config)
    assert harvester.config["build_uploads"] is True
    assert harvester.config["use_registry"] is True

    payload = {
        "dataset": [
            {
                "title": "Parcels 2024",
                "description": "GIS polygon parcels.",
                "publisher": {"name": "Dataset Creator"},
                "keyword": ["GIS", "polygon"],
                "theme": ["GIS/Maps"],
                "issued": "2024-01-01T00:00:00",
                "modified": "2024-02-02T00:00:00",
                "license": "Open",
                "identifier": "https://data.example.org/views/abcd-1234",
                "landingPage": "https://data.example.org/d/abcd-1234",
            }
        ]
    }

    with patch("requests.get", return_value=FakeResponse(payload)) as mock_get:
        fetched = list(harvester.fetch())

    assert mock_get.call_args.args == ("https://data.example.org/data.json",)
    assert mock_get.call_args.kwargs == {"timeout": 30}

    df = harvester.flatten(fetched)
    df = harvester.build_dataframe(df)
    df = harvester.derive_fields(df)
    df = harvester.add_defaults(df)
    df = harvester.add_provenance(df)

    dataset_row = df.loc[df["ID"] == "abcd-1234"].iloc[0]
    assert dataset_row["Title"] == "Parcels 2024 [Example County]"
    assert dataset_row["Publisher"] == "Example Socrata Portal"
    assert dataset_row["Provider"] == "Example Provider"
    assert dataset_row["Spatial Coverage"] == "Example County|Example State"
    assert dataset_row["Bounding Box"] == "-10.000,20.000,-9.000,21.000"
    assert dataset_row["Member Of"] == "example-member"
    assert dataset_row["Is Part Of"] == "site-1"
    assert dataset_row["Code"] == "site-1"
    assert dataset_row["Website Platform"] == "Socrata Workflow"
    assert dataset_row["Endpoint URL"] == "https://data.example.org/data.json"
    assert dataset_row["Endpoint Description"] == "Workflow DCAT API"
    assert dataset_row["Accrual Method"] == "Workflow retrieval"
    assert dataset_row["Accrual Periodicity"] == "Daily"
    assert dataset_row["Harvest Workflow"] == "py_socrata"

    harvest_record_row = df.loc[df["ID"] == "harvest_site-1"].iloc[0]
    assert harvest_record_row["Resource Class"] == "Series"
    assert harvest_record_row["Last Harvested"] == time.strftime("%Y-%m-%d")


def test_socrata_registry_uploads_keep_new_retired_and_changed_records(
    tmp_path: Path,
) -> None:
    outputs_dir = tmp_path / "outputs"
    registry_dir = tmp_path / "registry"
    outputs_dir.mkdir()
    registry_dir.mkdir()
    workflow_csv = tmp_path / "py-socrata.csv"
    metadata_csv = tmp_path / "websites.csv"
    workflow_csv.write_text("ID\n", encoding="utf-8")
    metadata_csv.write_text("ID\n", encoding="utf-8")
    current_primary_path = outputs_dir / "2026-07-15_socrata_primary.csv"
    current_distributions_path = outputs_dir / "2026-07-15_socrata_distributions.csv"
    primary_registry_path = registry_dir / "socrata_primary_registry.csv"
    distributions_registry_path = registry_dir / "socrata_distributions_registry.csv"
    today = date.today().isoformat()

    pd.DataFrame(
        [
            {
                "Title": "Shared Old Title",
                "Alternative Title": "Shared",
                "Creator": "Shared Creator",
                "Publisher": "Shared Publisher",
                "Resource Class": "Web services",
                "Temporal Coverage": "2020",
                "Date Issued": "2020-01-01",
                "Date Accessioned": "2026-01-08",
                "ID": "shared-id",
                "Identifier": "https://example.org/views/shared-id",
                "Code": "site-1",
            },
            {
                "Title": "Retired Title",
                "Alternative Title": "Retired",
                "Creator": "Retired Creator",
                "Publisher": "Retired Publisher",
                "Resource Class": "Web services",
                "Temporal Coverage": "2019",
                "Date Issued": "2019-01-01",
                "Date Accessioned": "2026-01-09",
                "ID": "retired-id",
                "Identifier": "https://example.org/views/retired-id",
                "Code": "site-1",
            },
        ]
    ).to_csv(primary_registry_path, index=False)
    pd.DataFrame(
        [
            {
                "friendlier_id": "shared-id",
                "reference_type": "geo_json",
                "distribution_url": "https://example.org/old.geojson",
                "label": "",
            },
            {
                "friendlier_id": "retired-id",
                "reference_type": "documentation_external",
                "distribution_url": "https://example.org/retired",
                "label": "",
            },
        ]
    ).to_csv(distributions_registry_path, index=False)

    pd.DataFrame(
        [
            {
                "Title": "Harvest record for Site",
                "Resource Class": "Series",
                "Publication State": "draft",
                "Access Rights": "Public",
                "Date Accessioned": "2026-07-15",
                "ID": "harvest_site-1",
                "Identifier": "site-1",
                "Code": "site-1",
            },
            {
                "Title": "Shared New Title",
                "Alternative Title": "Shared",
                "Creator": "Shared Creator",
                "Publisher": "Shared Publisher",
                "Resource Class": "Web services",
                "Temporal Coverage": "2021",
                "Date Issued": "2021-01-01",
                "Publication State": "published",
                "Access Rights": "Public",
                "Date Accessioned": "2026-07-15",
                "ID": "shared-id",
                "Identifier": "https://example.org/views/shared-id",
                "Code": "site-1",
            },
            {
                "Title": "New Title",
                "Alternative Title": "New",
                "Creator": "New Creator",
                "Publisher": "New Publisher",
                "Resource Class": "Web services",
                "Temporal Coverage": "2022",
                "Date Issued": "2022-01-01",
                "Publication State": "published",
                "Access Rights": "Public",
                "Date Accessioned": "2026-07-15",
                "ID": "new-id",
                "Identifier": "https://example.org/views/new-id",
                "Code": "site-1",
            },
        ]
    ).to_csv(current_primary_path, index=False)
    pd.DataFrame(
        [
            {
                "friendlier_id": "shared-id",
                "reference_type": "geo_json",
                "distribution_url": "https://example.org/new.geojson",
                "label": "",
            },
            {
                "friendlier_id": "new-id",
                "reference_type": "documentation_external",
                "distribution_url": "https://example.org/new",
                "label": "",
            },
        ]
    ).to_csv(current_distributions_path, index=False)

    harvester = SocrataHarvester(
        {
            "input_csv": str(workflow_csv),
            "hub_metadata_csv": str(metadata_csv),
            "output_primary_csv": "outputs/socrata_primary.csv",
            "output_distributions_csv": "outputs/socrata_distributions.csv",
            "primary_registry_csv": str(primary_registry_path),
            "distributions_registry_csv": str(distributions_registry_path),
        }
    )
    summary = harvester.build_uploads(
        {
            "primary_csv": str(current_primary_path),
            "distributions_csv": str(current_distributions_path),
        }
    )

    assert summary["status"] == "created"
    assert summary["new_count"] == 1
    assert summary["retired_count"] == 1
    assert summary["distribution_new_count"] == 2
    assert summary["distribution_delete_count"] == 1
    assert summary["changed_distribution_ids"] == ["shared-id"]

    primary_upload = pd.read_csv(
        summary["primary_upload_csv"],
        dtype=str,
        keep_default_na=False,
    ).fillna("")
    assert set(primary_upload["ID"]) == {
        "harvest_site-1",
        "new-id",
        "retired-id",
    }
    retired_row = primary_upload.loc[primary_upload["ID"] == "retired-id"].iloc[0]
    assert retired_row["Date Accessioned"] == "2026-01-09"
    assert retired_row["Publication State"] == "unpublished"
    assert retired_row["Date Retired"] == today
    assert retired_row["Resource Class"] == "Web services"

    updated_registry = pd.read_csv(
        primary_registry_path,
        dtype=str,
        keep_default_na=False,
    ).fillna("")
    assert set(updated_registry["ID"]) == {"shared-id", "new-id"}
    assert (
        updated_registry.loc[
            updated_registry["ID"] == "shared-id",
            "Date Accessioned",
        ].iloc[0]
        == "2026-01-08"
    )
    assert "Date Retired" not in updated_registry.columns

    updated_distributions_registry = pd.read_csv(
        distributions_registry_path,
        dtype=str,
        keep_default_na=False,
    ).fillna("")
    assert set(updated_distributions_registry["friendlier_id"]) == {
        "shared-id",
        "new-id",
    }


def test_socrata_filters_invalid_geojson_distributions() -> None:
    distributions_df = pd.DataFrame(
        [
            {
                "friendlier_id": "valid",
                "reference_type": "geo_json",
                "distribution_url": "https://example.org/valid.geojson",
                "label": "",
            },
            {
                "friendlier_id": "invalid",
                "reference_type": "geo_json",
                "distribution_url": "https://example.org/invalid.geojson",
                "label": "",
            },
            {
                "friendlier_id": "doc",
                "reference_type": "documentation_external",
                "distribution_url": "https://example.org/doc",
                "label": "",
            },
        ]
    )

    with patch(
        "harvesters.socrata.socrata_check_geojson",
        side_effect=lambda url: url.endswith("/valid.geojson"),
    ):
        filtered_df = filter_valid_socrata_geojson_distributions(distributions_df)

    assert filtered_df["friendlier_id"].tolist() == ["valid", "doc"]


def test_socrata_write_outputs_writes_cleaned_distributions(tmp_path: Path, monkeypatch) -> None:
    workflow_csv = tmp_path / "py-socrata.csv"
    metadata_csv = tmp_path / "websites.csv"
    workflow_csv.write_text("ID\n", encoding="utf-8")
    metadata_csv.write_text("ID\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    harvester = SocrataHarvester(
        {
            "input_csv": str(workflow_csv),
            "hub_metadata_csv": str(metadata_csv),
            "output_primary_csv": "outputs/socrata_primary.csv",
            "output_distributions_csv": "outputs/socrata_distributions.csv",
            "output_report_csv": "reports/socrata/socrata_report.csv",
        }
    )
    harvester.distribution_types = [
        {"key": "geo_json", "variables": ["geo_json"]},
        {"key": "documentation_external", "variables": ["information"]},
    ]
    primary_df = pd.DataFrame(
        [
            {
                "ID": "valid",
                "Title": "Valid GeoJSON",
                "geo_json": "https://example.org/valid.geojson",
                "information": "https://example.org/valid",
            },
            {
                "ID": "invalid",
                "Title": "Invalid GeoJSON",
                "geo_json": "https://example.org/invalid.geojson",
                "information": "https://example.org/invalid",
            },
        ]
    )

    with patch(
        "harvesters.socrata.socrata_check_geojson",
        side_effect=lambda url: url.endswith("/valid.geojson"),
    ):
        results = harvester.write_outputs(primary_df)

    distributions_df = pd.read_csv(results["distributions_csv"], dtype=str).fillna("")
    geojson_rows = distributions_df.loc[distributions_df["reference_type"] == "geo_json"]
    doc_rows = distributions_df.loc[distributions_df["reference_type"] == "documentation_external"]

    assert geojson_rows["friendlier_id"].tolist() == ["valid"]
    assert set(doc_rows["friendlier_id"]) == {"valid", "invalid"}
    assert results["report_csv"] == f"reports/socrata/{time.strftime('%Y-%m-%d')}_socrata_report.csv"
    assert Path(results["report_csv"]).exists()


def test_socrata_harvest_report_counts_new_and_unpublished_records(tmp_path: Path) -> None:
    primary_registry = tmp_path / "socrata_primary_registry.csv"
    current_primary = tmp_path / "2026-05-01_socrata_primary.csv"

    pd.DataFrame(
        [
            {"ID": "shared", "Code": "site-1", "Resource Class": "Web services"},
            {"ID": "retired", "Code": "site-1", "Resource Class": "Web services"},
            {"ID": "harvest_site-1", "Is Part Of": "", "Resource Class": "Series"},
        ]
    ).to_csv(primary_registry, index=False)
    pd.DataFrame(
        [
            {"ID": "shared", "Is Part Of": "site-1", "Resource Class": "Web services"},
            {"ID": "new", "Is Part Of": "site-1", "Resource Class": "Web services"},
            {"ID": "harvest_site-1", "Is Part Of": "", "Resource Class": "Series"},
        ]
    ).to_csv(current_primary, index=False)

    report_df = build_harvest_report_dataframe(
        [
            {
                "Code": "site-1",
                "Title": "Harvest record for Example Socrata",
                "Identifier": "site-1",
                "Harvest Run": "success",
                "Harvest Message": "[Socrata] Fetched site-1",
                "Total Records Found": 2,
            }
        ],
        current_primary,
        primary_registry,
    )

    site_row = report_df.loc[report_df["Code"] == "site-1"].iloc[0]
    total_row = report_df.loc[report_df["Code"] == "TOTAL"].iloc[0]

    assert site_row["New Records"] == 1
    assert site_row["Unpublished Records"] == 1
    assert total_row["Harvest Run"] == "success: 1; error: 0"


def test_socrata_primary_upload_filter_keeps_only_harvest_records(tmp_path: Path) -> None:
    upload_path = tmp_path / "2026-05-05_socrata_primary_upload.csv"
    pd.DataFrame(
        [
            {
                "ID": "harvest_site-1",
                "Title": "Harvest record for Site 1",
                "Last Harvested": "2026-05-05",
            },
            {
                "ID": "new-dataset",
                "Title": "New dataset",
                "Last Harvested": "2026-05-05",
            },
            {
                "ID": "retired-dataset",
                "Title": "Retired dataset",
                "Publication State": "unpublished",
            },
        ]
    ).to_csv(upload_path, index=False)

    kept_count = keep_socrata_harvest_records_in_primary_upload(str(upload_path))

    upload_df = pd.read_csv(upload_path, dtype=str, keep_default_na=False).fillna("")
    assert kept_count == 1
    assert upload_df["ID"].tolist() == ["harvest_site-1"]
    assert upload_df.loc[0, "Last Harvested"] == "2026-05-05"


def test_socrata_keywords_keep_spaces() -> None:
    fields = socrata_map_resource_fields(pd.Series([{"keyword": ["gis", "inland waters"]}]))
    assert fields.loc[0, "Keyword"] == "gis|inland waters"


def geojson_response(status=200, body=b""):
    response = requests.Response()
    response.status_code = status
    response.raw = io.BytesIO(body)
    return response


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        (geojson_response(body=b'{"type":"FeatureCollection","features":[{"geometry":{}}]}'), False),
        (
            geojson_response(
                body=b'{"type":"FeatureCollection","features":[{"geometry":{"type":"Point"}}]}'
            ),
            True,
        ),
        (geojson_response(body=b"<html>"), False),
        (geojson_response(body=b"[]"), False),
        (geojson_response(404), False),
        (geojson_response(503), None),
        (geojson_response(429), None),
        (requests.ConnectionError("offline"), None),
        (requests.Timeout("slow"), None),
    ],
)
def test_geojson_check_tells_bad_links_from_unreachable_ones(answer, expected) -> None:
    with patch("harvesters.socrata.requests.get", side_effect=[answer]):
        assert socrata_check_geojson("https://example.org/a.geojson") is expected


def geojson_rows(*names: str) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "friendlier_id": name,
                "reference_type": "geo_json",
                "distribution_url": f"https://example.org/{name}.geojson",
                "label": "",
            }
            for name in names
        ]
    )


def test_unreachable_geojson_links_are_kept_only_if_in_the_registry(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    registry = tmp_path / "registry.csv"
    geojson_rows("known", "broken").to_csv(registry, index=False)
    waits = []
    monkeypatch.setattr("harvesters.socrata.time.sleep", waits.append)

    with patch(
        "harvesters.socrata.socrata_check_geojson",
        side_effect=lambda url: False if "broken" in url else None,
    ):
        kept = filter_valid_socrata_geojson_distributions(
            geojson_rows("known", "broken", "new"), registry
        )

    assert kept["friendlier_id"].tolist() == ["known"]
    assert waits == [30, 60, 120]
    printed = capsys.readouterr().out
    assert "1 GeoJSON link(s) that are already in the registry" in printed
    assert "1 new GeoJSON link(s)" in printed
    assert "https://example.org/new.geojson" in printed


def test_geojson_links_recover_after_a_short_interruption(monkeypatch) -> None:
    monkeypatch.setattr("harvesters.socrata.time.sleep", lambda _: None)
    answers = {"https://example.org/a.geojson": iter([None, None, True])}

    with patch(
        "harvesters.socrata.socrata_check_geojson",
        side_effect=lambda url: next(answers[url]),
    ):
        kept = filter_valid_socrata_geojson_distributions(geojson_rows("a"))

    assert kept["friendlier_id"].tolist() == ["a"]
