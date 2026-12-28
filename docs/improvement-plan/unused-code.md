# Unused code and one-off scripts

Part of the [improvement plan](../improvement-plan.md).

## Deleted

**Status:** Done on 2026-12-28. Nothing in the repository used these.

| Item | Location |
| --- | --- |
| Whole file | `utils/add_defaults.py` |
| `resolve_dated_path`, `normalize_prefixed_title` | `utils/harvester_helpers.py` |
| `resolve_config_path` | `main.py` |
| `pasda_index_year` | `harvesters/pasda.py` |
| `write_archive_index_page` | `dashboard/build_pages_site.py` |
| `_joined_layer_values` | `curation/src/curation/mncommons_curation_pipeline.py` |
| Old set lists | `config/temp-iowa-sets.csv`, `config/oai-sets-discovered.csv` |
| Unused imports | Several files; `ruff check --fix` removes them |

## Old dashboard routes

**Status:** Removed on 2026-12-28, with the code only they used (`routers/schema.py`,
`utils/file_io.py`, and two helper functions in `main.py`).

No dashboard page called these.

- `/run-arcgis` (replaced by `/run-arcgis-stream`)
- `/run-oai-qdc-stream` and `/oai-qdc-sources` (replaced by the OAI-PMH page)
- `/schema` and `/distribution-types`

## One-off scripts to document

**Status:** Done on 2026-12-28. Every script is now listed in
[scripts/readme.md](../../scripts/readme.md) or
[curation/README.md](../../curation/README.md#find-a-script), and the 28 below have a
note at the top.

All one-off scripts are staying for now. These 28 needed documentation most, because
no code, test, or document mentioned them.

For each script:

1. Add a short note at the top of the file: what it does, what files it needs, what
   it creates, and an example command.
2. Add one line to a table in `scripts/readme.md` or `curation/README.md`, grouped
   by task (download, compare, convert, inspect, thumbnails).
3. Where two scripts do similar jobs, say which one to use.

**In `scripts/`**

| Script | Note |
| --- | --- |
| `chicago_luna_download.py` | Downloads the source data for the Chicago Luna harvester |
| `pgc_geotiff_download.py` | Added in October |
| `chicago_luna_social_science_crosswalk.py` | |
| `extract_ohio_image_ids.py` | |
| `matching_compare.py`, `nonmatching_compare.py` | |
| `compare_id.py`, `compare_codes.py` | |
| `json_dir_to_csv.py`, `json2yaml.py`, `yaml2csv.py` | |
| `check_geojsons.py` | |

**In `curation/scripts/`**

| Script | Note |
| --- | --- |
| `create_pm_tiles.py`, `create_pm_tiles_from_gpkg.py` | `build_pmtiles_from_gpkg.py` looks like the replacement |
| `create_COG_multiple.py` | `create_geotiff_cogs.py` looks like the replacement; there is also a notebook version |
| `create_cog_thumbnails.py`, `get_thumbs.py` | |
| `crop_cog_black_collars.py` | Updated in August |
| `extract_cog_bboxes.py` | |
| `extract_gpkg_fields.py`, `extract_gpkg_metadata.py` | |
| `extract_rest_service_fields.py`, `extract_attribute_table_fgdc.py` | |
| `open_gdb.py`, `parse_gdb_metadata_xml.py` | |
| `export_gdb_feature_classes_to_gpkg.py` | |
| `rename_gpkg.py`, `shapefileInventory.py` | |

Document these the same way: the two files in `experiments/`, and the notebooks
`scripts/populate_thumbnails.ipynb` and `curation/scripts/create_COG_multiple.ipynb`.

## Keep

The dated files in `reports/` look repetitive, but the public dashboard archive is
built from them.

## Leftover Git data

**Status:** Cleared on 2026-12-28. This affected one computer, not GitHub.

`.git` held about 130 GB of files that were staged but never committed. Nearly all
were images from the University of Maryland maps (04d-02). Git tried to compress them
after a commit, which used most of the computer's memory.

Only the 04d-02 images were removed. The final images are on S3, and the 04d-02 work
is on an external drive. About 1.9 GB of smaller leftovers remains.

Git's automatic tidying is turned off for this project on that computer. To turn it
back on, run `git config --unset maintenance.auto` and `git config --unset gc.auto`.

To prevent this, Git now ignores TIFF and ZIP files anywhere in `curation/`. Keep other
large files in ignored folders such as `inputs/`, `outputs/`, or `curation/work/`.
