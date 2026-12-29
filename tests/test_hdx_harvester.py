import json

from harvesters.hdx import HdxHarvester


def _config() -> dict:
    return {
        "input_json": "inputs/hdx_geodata.json",
        "output_primary_csv": "outputs/hdx_primary.csv",
        "output_distributions_csv": "outputs/hdx_distributions.csv",
    }


def test_hdx_harvester_enables_build_uploads_by_default() -> None:
    harvester = HdxHarvester(_config())
    assert harvester.config["build_uploads"] is True


def test_hdx_harvester_allows_build_uploads_to_be_disabled() -> None:
    config = _config()
    config["build_uploads"] = False

    harvester = HdxHarvester(config)
    assert harvester.config["build_uploads"] is False


def test_hdx_fields_come_from_the_dataset(tmp_path) -> None:
    nations = tmp_path / "nations.csv"
    nations.write_text(
        "Label,altLabel,Bounding Box,Geometry,GeoNames ID\n"
        'Chad,Tchad,"13,7,24,23",chad-shape,1\n'
        'Niger,,"0,11,15,23",niger-shape,2\n'
    )
    datasets = [
        {
            "id": "a",
            "title": "Roads",
            "last_modified": "2026-02-03T10:00:00",
            "metadata_created": "2025-01-02T10:00:00",
            "dataset_date": "[2024-01-01T00:00:00 TO 2025-06-30T23:59:59]",
            "tags": [{"display_name": "roads"}, {"display_name": "inland waters"}],
            "solr_additions": json.dumps({"countries": ["TCHAD", "Niger", "Unknown"]}),
        },
        {
            "id": "b",
            "title": "No details",
            "last_modified": "2026-02-03",
            "metadata_created": "2025-01-02",
            "dataset_date": "[2024-01-01T00:00:00 TO 2024-01-01T23:59:59]",
            "tags": None,
            "solr_additions": "not json",
        },
    ]
    harvester = HdxHarvester({**_config(), "nations_csv": str(nations)})
    harvester.load_reference_data()
    items = harvester.flatten(["[HDX] Loaded 2 records", *datasets])
    df = harvester.build_dataframe(items).pipe(harvester.derive_fields)

    first, second = df.to_dict("records")
    expected = {
        "Keyword": "roads|inland waters",
        "Spatial Coverage": "TCHAD|Niger|Unknown",
        "Bounding Box": "0.0,7.0,24.0,23.0",
        "Geometry": "chad-shape|niger-shape",
        "GeoNames ID": "1|2",
        "Date Issued": "2025-01-02",
        "Date Modified": "2026-02-03",
        "Date Range": "2024-2025",
        "Temporal Coverage": "2024-01-01 to 2025-06-30",
        "information": "https://data.humdata.org/dataset/a",
    }
    assert {name: first[name] for name in expected} == expected
    assert [second[name] for name in ("Keyword", "Spatial Coverage", "Bounding Box")] == [""] * 3
    assert (second["Date Range"], second["Temporal Coverage"]) == ("2024-2024", "2024-01-01")
    assert "dataset_date_raw" not in df.columns
