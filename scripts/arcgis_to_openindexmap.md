# ArcGIS photo-center index → OpenIndexMaps 1.0.0

Run from the repository root with Python 3.12+ (standard library only):

```sh
python3 scripts/arcgis_to_openindexmap.py
```

Optional arguments: `--config config/my_index.json`, `--service-url URL`,
`--output PATH`, and `--example PATH`. Configuration paths are relative to the
working directory. Copy `config/isgs_openindexmap.json` to reuse the crosswalk
for another point imagery index. No photograph URLs are requested, even with HEAD.

## Files

The default run replaces these local, gitignored files under `outputs/`:

- `isgs-1927-mississippi-river.geojson`: standardized OpenIndexMap properties only.
- `isgs-1927-mississippi-river.original.geojson`: all original ISGS attributes and
  service-returned EPSG:4326 geometries, assembled from query batches.
- `isgs-1927-mississippi-river.service.json`: source metadata and attribution.
- `isgs-1927-mississippi-river.summary.json`: counts, property inventory, missing
  attributes, unmapped fields, original/normalized date values, and manual review
  issues linked to feature IDs.

## Standard properties

| Source | Published properties | Interpretation |
| --- | --- | --- |
| EXPOSURE | label | Exact exposure string, preserving leading zeros. |
| FILE_NAME | labelAlt, fileName, sheetId | Omitted for the `no file` sentinel. |
| DATE_FLOWN | date, note | Known date precision; incomplete/uncertain/unknown original notation in note. |
| POOL | location | Array, e.g. `["Mississippi River", "Pool 18"]`. |
| SCALE | scale | Original scale statement. |
| FLT_ELEV, NOTES | note | Elevation with source field identified; nonblank source notes. |
| JPG_URL | digHold, thumbUrl | JPEG URL, only for a source-flagged online record. |
| TIF_URL | download | TIFF URL, only for a source-flagged online record. |
| IMAGE_SRC | physHold | Only through an explicitly confirmed source-code mapping. |
| IMAGE_SCAN and confirmed holdings | available | True for established digital or physical holdings; omitted when unknown. |
| Configured constants | color, photomos, rectificn, inst | `Black and white`, native `false`, `Not georeferenced`, `Illinois State Geological Survey`. |

Every published property name and type is checked against Tables 1–4 of the
[OpenIndexMaps 1.0.0 specification](https://openindexmaps.org/specification/1.0.0.html).
No raw attributes or local extensions are published. Empty/null/whitespace
values are omitted; Boolean false is retained. The GeoJSON feature ID is
preserved independently of properties. All original points are retained;
no footprints are synthesized. This follows the explicit point-preservation
requirement in place of the specification's polygon recommendation.

`19270827` becomes `1927-08-27`; `1927090?` becomes `1927-09` and is also recorded
verbatim in `note`. Unknown or invalid dates are omitted from `date` but their
original notation is retained in `note`. Other supported date inputs are ISO
year, month, and day strings. New encodings require extending `normalize_date`.

The elevation field has no units in the layer schema, so notes explicitly say
units are unspecified. Notes such as `missing` and `original missing - scanned
copy` are preserved without inferring holdings status.

`available` describes holdings in any format, not digital availability alone.
The current data supplies digital holdings for 497 records. The six unscanned
records leave `available` unset; an unscanned photograph is not assumed absent.
`physHold` is currently omitted everywhere: `USACE_RI` is a source code, not
sufficient evidence of current item-level physical holdings. Once holdings are
verified, add code → confirmed access/holdings text entries to
`confirmed_physical_sources`. A confirmed physical holding sets `available`
even without digital links. Do not add entries based solely on scan status.

Unmapped attributes `CD_ROM`, `URL`, and `MrSID_URL` remain in the separate source
file; `OBJECTID` is preserved as feature identity rather than a published
property. MrSID links remain available in that source file. `IMAGE_SCAN` is
used for availability logic and `IMAGE_SRC` for conditional holdings logic.

## Retrieval and validation

The converter snapshots IDs, fetches batches with `outFields=*`, `f=geojson`,
`outSR=4326`, and rechecks service count and IDs afterwards. Transfer-limited
batches are split; missing or duplicate IDs fail the run. Concurrent attribute
edits cannot be detected without a server-side historic snapshot.

Validation checks standard property names/native types, omitted empty values,
normalized date strings, URL syntax, finite EPSG:4326 coordinate bounds,
unchanged geometry/identity, unique IDs, and service/source/output feature
counts. The serialized files are read and checked again. This is a local
validator, not an official certification or a BTAA viewer integration test.
Link counts reflect source-supplied HTTP(S) URLs, not remote file verification.

Initial refined result: **503/503** points; **497** JPEG digital holdings and
TIFF download links; **6** unscanned records; **330** uncertain-day dates and
**12** unknown dates. Physical holdings for all records, elevation units, and
nonblank source notes are flagged for review in the summary.

```sh
.venv/bin/python -m pytest tests/test_arcgis_to_openindexmap.py -q
```
