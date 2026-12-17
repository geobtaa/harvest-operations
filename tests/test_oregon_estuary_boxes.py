import pytest

from scripts.oregon_estuary_boxes import apply_boxes, load_bounds, outward_box
from utils.validation import geometry_validation_error


def record(place_id):
    return {"ID": "test-map", "Title": "A coastal map", "Spatial Coverage": "Oregon",
            "GeoNames": f"https://sws.geonames.org/{place_id}/", "Bounding Box": "old box",
            "Geometry": "old geometry", "Centroid": "old centroid", "Description": "Keep this."}


def test_rounding_does_not_cut_off_source_polygons():
    bounds = (-124.073516, 44.418867, -124.012614, 44.44266)
    west, south, east, north = outward_box(bounds)
    assert west <= bounds[0] and south <= bounds[1]
    assert east >= bounds[2] and north >= bounds[3]


def test_reject_non_oregon_extent():
    with pytest.raises(ValueError, match="Oregon coastal"):
        outward_box((144, -39, 145, -38))


@pytest.mark.parametrize("place_id", ["9881895", "5711125"])
def test_estuary_and_bay_aliases_update_consistent_spatial_fields(place_id):
    original = record(place_id)
    boxes = {2052: ((-124.074, 44.418, -124.012, 44.443), [12, 14])}
    results, audit = apply_boxes([original], boxes, {"retrieved_at": "test", "sha256": "test"})
    result = results[0]
    assert result["Bounding Box"] == "-124.074,44.418,-124.012,44.443"
    assert result["Centroid"] == "44.430500,-124.043000"
    assert not geometry_validation_error(result["Bounding Box"], result["Geometry"])
    assert original["Geometry"] == "old geometry"
    assert result["Description"] == original["Description"]
    assert audit[0]["Source Feature IDs"] == "12|14"
    assert "not a verified map footprint" in audit[0]["Note"]


@pytest.mark.parametrize("place_id", ["5744337", "9881913", "5749213"])
def test_state_watershed_and_wrong_town_keep_original_fields(place_id):
    original = record(place_id)
    results, audit = apply_boxes([original], {}, {})
    assert results == [original]
    assert audit[0]["Status"] == "unchanged"


def test_incomplete_snapshot_is_rejected(tmp_path):
    import json

    (tmp_path / "manifest.json").write_text("[]")
    feature = {"attributes": {"OBJECTID": 1}}
    (tmp_path / "attributes.json").write_text(json.dumps({"features": [feature]}))
    (tmp_path / "object-ids.json").write_text(json.dumps({"objectIds": [1, 2]}))
    with pytest.raises(ValueError, match="incomplete"):
        load_bounds(tmp_path)
