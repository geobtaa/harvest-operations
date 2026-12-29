# Curation

Python scripts replacing the original notebooks for the curation pipeline.

Staged source workflows:

- `scripts/arcgis_curation_pipeline.py` curates selected ArcGIS layers.
- `scripts/socrata_curation_pipeline.py` curates selected Socrata datasets,
  including paged exports beyond the platform's 1,000-row default. See the
  [Bloomington example and Socrata reference](jobs/socrata/socrata_curation_pipeline_reference.md).
- `scripts/ckan_curation_pipeline.py` curates selected CKAN datasets, including
  PortalJS sites whose public frontend and CKAN API use different hosts.
- `scripts/mncommons_curation_pipeline.py` inventories and curates selected
  longitudinal series from local Minnesota Geospatial Commons snapshots.

## Find a script

Each script is in `curation/scripts/`. The note at the top of each file says what it
needs and creates. Several older ones have folder names written in the script, which
you change before running it.

### Curation pipelines

| Script | What it does |
| --- | --- |
| `arcgis_curation_pipeline.py`, `ckan_curation_pipeline.py`, `socrata_curation_pipeline.py` | Collect and package selected datasets. They also run from the dashboard. |
| `mncommons_curation_pipeline.py` | Curates selected Minnesota Geospatial Commons series |

The ArcGIS, CKAN, and Socrata pipelines share their review, thumbnail, PMTiles, zip,
and run record steps. That code is in `src/curation/shared_steps.py`, so a change there
affects all three.

### GeoPackages, shapefiles, and geodatabases

| Script | What it does |
| --- | --- |
| `convert_shapefiles_to_geopackage.py` | Converts a folder of shapefiles to GeoPackages |
| `export_gdb_feature_classes_to_gpkg.py` | Exports each geodatabase layer to its own GeoPackage |
| `rename_gpkg.py` | Renames GeoPackages and the layers inside them |
| `embed_qgis_metadata.py` | Writes metadata into GeoPackages |
| `zip_geopackages.py` | Zips each GeoPackage |
| `shapefileInventory.py` | Reports on a folder of shapefiles |
| `open_gdb.py` | Lists the layers and fields in a geodatabase |

### Metadata and data dictionaries

| Script | What it does |
| --- | --- |
| `extract_metadata.py` | Lists projections, extents, and fields for a folder of mixed formats |
| `extract_gpkg_metadata.py` | A simpler version for GeoPackages only |
| `extract_gpkg_fields.py` | Starts a data dictionary for each GeoPackage |
| `extract_rest_service_fields.py` | Starts a data dictionary for each ArcGIS REST service |
| `extract_attribute_table_fgdc.py` | Extracts field definitions from FGDC XML files |
| `parse_gdb_metadata_xml.py` | Extracts field definitions from a geodatabase. Try `open_gdb.py` first. |
| `inventory_geotiffs.py` | Lists the metadata of a folder of GeoTIFFs |
| `extract_cog_bboxes.py` | Lists the bounding box of each COG |
| `group_csv_rows.py` | Combines every few CSV rows into one |
| `merge_csvs.py` | Merges two CSVs and marks the rows without a match |

### Web-ready images, tiles, and thumbnails

A COG is a GeoTIFF arranged to load quickly on the web. PMTiles do the same for vector
data.

| Task | Use this | Older version |
| --- | --- | --- |
| Make PMTiles from GeoPackages | `build_pmtiles_from_gpkg.py` | `create_pm_tiles_from_gpkg.py` |
| Make PMTiles from shapefiles | `convert_shapefiles_to_geopackage.py`, then `build_pmtiles_from_gpkg.py` | `create_pm_tiles.py` |
| Make COGs | `create_geotiff_cogs.py` | `create_COG_multiple.py` and `create_COG_multiple.ipynb` |
| Make COGs from ZIP batches | `process_geotiff_zip_batches.py` | |
| Fix COGs that viewers cannot show | `rebuild_cogs_for_viewers.py` | |
| Crop black borders from COGs | `crop_cog_black_collars.py` | |
| Make thumbnails of COGs | `create_cog_thumbnails.py` | |
| Make thumbnails of vector files | `get_thumbs.py` | |

## `mncommons_curation_pipeline`

The MnCommons pipeline treats local GDRS resource packages as read-only source
material. Its initial stages validate every configured File Geodatabase, decide
inventory supplied GDRS GeoPackages as reproducible derivatives, record fixity
and ArcGIS layer files, and crosswalk FGDC metadata into a B1G Aardvark review
CSV. Publication, content, metadata, and snapshot dates remain separate review
columns. Curated access GeoPackages are always generated from the File
Geodatabase; supplied GDRS GeoPackages are never adopted or preserved.

The pilot job covers the Dakota County Road Centerlines series across the
December 2017, February 2020, February 2021, September 2024, and January 2026
snapshots. It also contains two 2017-only resources that disappeared from later
Commons snapshots: Areas of Concentrated Poverty and Historic Residential Per
Capita Demand. Legacy source screenshots are optional because the pipeline
always creates new geometry-based PNG thumbnails:

```sh
uv run --locked python curation/scripts/mncommons_curation_pipeline.py \
  curation/jobs/mncommons-pilot.yaml validate

uv run --locked python curation/scripts/mncommons_curation_pipeline.py \
  curation/jobs/mncommons-pilot.yaml inventory

uv run --locked python curation/scripts/mncommons_curation_pipeline.py \
  curation/jobs/mncommons-pilot.yaml metadata
```

Review both `curation/work/mncommons-pilot/metadata/metadata.csv` and
`curation/work/mncommons-pilot/metadata/collection_metadata.csv`. The latter is
the collection-level record for the pilot; its ID is assigned to `Member Of` on
every dataset record. In the dataset CSV, pay particular attention to `Temporal
Coverage`, `Date Issued`, the raw FGDC/GDRS date columns, and
`snapshot_date`, `proposed_temporal_source`, and `metadata_review_flags`.
Configured metadata overrides preserve curator decisions made during the pilot.
The public `Temporal Coverage` remains the best supported content date rather
than being changed to the later snapshot date; both dates stay visible in the
review CSV. `Local Collection` groups snapshots with the shared label `Dakota
County Road Centerlines`, while `Is Version Of` remains blank because the pilot
does not create a parent record for the series.

Confirm the checkpoint after reviewing both files:

```sh
uv run --locked python curation/scripts/mncommons_curation_pipeline.py \
  curation/jobs/mncommons-pilot.yaml review --confirm
```

The confirmation records SHA-256 checksums for both metadata CSVs. Later
automated stages will reject either file if it changes after confirmation. Run
the complete automated portion after confirmation:

```sh
uv run --locked python curation/scripts/mncommons_curation_pipeline.py \
  curation/jobs/mncommons-pilot.yaml postprocess
```

Postprocess preserves source masters while excluding generated source
GeoPackages, creates every access GeoPackage from its File Geodatabase,
generates FGDC-backed data dictionaries, embeds both reviewed QGIS metadata and
the original FGDC XML, renders geometry-based PNG thumbnails, builds PMTiles,
verifies the results, and creates upload packages. `preserve`, `convert`, `dictionaries`,
`embed`, `thumbnails`, `derivatives`, `verify`, and `package` are also available
individually. Use `status` to inspect the current manifest. Generated work
remains isolated under the ignored `curation/work/<job-id>/` directory.

For a GeoPackage containing multiple feature layers, the dictionary stage also
creates `layer-guide.txt`. The guide records the source FGDC explanation for
each layer, its feature count and geometry type, and the corresponding data
dictionary and PMTiles filename. The embed stage writes these source-supplied
explanations to `gpkg_contents.description`, and the package stage copies the
guide into the item's upload directory.

The `package` stage writes two archives per item under
`curation/work/<job-id>/uploads/<item>/`: `<filename>.gpkg.zip` contains only the
curated access GeoPackage, while `<item>_original.zip` contains the preserved
source files except any GeoPackage. Both archives include `SHA256SUMS.txt`. The
same per-item upload directory also receives the unzipped PMTiles file,
generated PNG thumbnail, and one CSV per data dictionary. Upload dictionary
CSVs are flattened into the item directory and omit the internal-only
`layer_name` and `match_status` columns. The original ArcGIS Desktop
`preview.jpg` remains only inside the preservation ZIP and is not used as the
catalog thumbnail. The stage also writes `reports/upload_manifest.csv` with
artifact roles, sizes, checksums, and contents.

Legacy ArcGIS `.lyr` files are retained byte-for-byte under each item's
`original/` tree and recorded in the fixity inventory. Conversion to QML/QLR and
MapLibre style JSON remains a separate cartographic-review step; PMTiles are
web-access derivatives and do not replace the original layer files.

## Setup

Run setup once from the `harvest-operations` repository root:

```sh
uv sync --locked
```

Notes:

- Curation uses the repository root `.venv`, `pyproject.toml`, and `uv.lock`.
  It does not have a separate Python environment or lockfile.
- Python 3.12 is recommended. Python 3.13+ (including 3.14) may try to build `fiona` from source and require a local GDAL install.
- GDAL is required for `osgeo` bindings and for CLI tools like `ogr2ogr`.

### System dependencies

Install GDAL (includes `ogr2ogr`) before installing Python deps:

```sh
# macOS
brew install gdal

# Ubuntu/Debian
sudo apt-get install -y gdal-bin libgdal-dev
```

The ArcGIS curation pipeline uses GDAL command-line tools and does not require
Python `osgeo` bindings. A few retained legacy scripts do require those
bindings. Install a version matching the system library only when running those
scripts:

```sh
uv run --with "gdal==$(gdal-config --version)" python curation/scripts/<legacy-script>.py
```

## `arcgis_curation_pipeline`

`scripts/arcgis_curation_pipeline.py` is the staged workflow for archiving selected
ArcGIS Hub datasets. It imports the mapping, derivation, cleaning, and
validation rules from `harvesters/arcgis.py`, plus the shared schema and website
reference data from the parent repository.

The workflow deliberately has two phases:

1. Harvest selected DCAT records into an Aardvark CSV.
2. Stop for manual cleanup and explicit review confirmation.
3. Download, enrich, and derive files only after that confirmation.

The review confirmation records a SHA-256 checksum in `manifest.json`. If the
metadata CSV changes later, automated stages stop until it is reviewed and
confirmed again. Changes made by the pipeline's enrichment stage refresh the
recorded checksum.

### YAML input contract

Use `jobs/stpaul-2026.yaml` as the first working example. A job defines:

- a job ID and generated work directory;
- Hub name, landing page, DCAT endpoint, and a website reference ID from
  `reference_data/websites.csv`;
- an output CRS authority string for GDAL and its metadata URI;
- curation metadata defaults for `Code`, `Member Of`, and the export date;
- allowed vector resource types (`Polygon data`, `Line data`, and/or
  `Point data`);
- fields that must be populated at the manual-review checkpoint;
- the filename prefix and download year, entered once under `file_naming`;
- one unique ArcGIS item/sublayer ID and `filename_theme` per selected record;
- an optional source-specific `basic_theme` used in curated titles and
  descriptions (falling back to the DCAT title when omitted); and
- an optional four-digit `temporal_year` for records whose source title does
  not identify the archived dataset year;
- an optional direct ArcGIS REST or named GeoPackage layer source, with source
  metadata overrides, for vector layers absent from the Hub catalog; and
- an optional PMTiles field-selection configuration.

The records list must not be empty. Record IDs and filenames must be unique.
Each filename is assembled as `<city_abbreviation>_<filename_theme>_<download_year>`.
A record can give a full `filename` instead, as older jobs do. Numeric-looking codes containing underscores must be quoted in YAML
(for example, `code: "27_58000"`) so the YAML parser does not treat them as
numbers.

By default, service URLs are not entered in YAML. The metadata stage resolves
the matching DCAT records and records each current `ArcGIS GeoService` URL in
the generated manifest.

For a vector layer that exists on ArcGIS REST but is absent from the Hub DCAT
catalog, add a `source` mapping to that record:

```yaml
- id: "<service-item-id>_<layer-number>"
  filename_theme: "<filename-theme>"
  basic_theme: "<basic-theme>"
  temporal_year: "YYYY"
  source:
    type: arcgis_rest
    service_url: "https://<host>/arcgis/rest/services/<service>/FeatureServer/0"
  metadata_overrides:
    description: "<description used when REST/item metadata is blank>"
    creator: "<creator>"
    rights: "<rights statement>"
```

The URL must identify a numbered `FeatureServer` or `MapServer` vector layer,
not a service root. The pipeline loads layer and service metadata, follows the
ArcGIS `serviceItemId` through `https://www.arcgis.com` when available, then
applies the optional overrides. Set `source.portal_url` for ArcGIS Enterprise
items or `source.item_id` when REST does not expose the item ID. Supported
override keys are `title`, `description`, `creator`, `rights`, `keywords`, and
`landing_page`. DCAT and direct REST records can be mixed in the same job.

For a layer inside an ArcGIS GeoPackage item, use its exact internal name:

```yaml
- id: "21881eeccd734bdc9a20624bdeabc4b3:Zoning"
  filename_theme: zoning
  basic_theme: Zoning
  temporal_year: "2026"
  source:
    type: geopackage
    item_id: "21881eeccd734bdc9a20624bdeabc4b3"
    layer: "Zoning"
```

GeoPackage sources support `source.portal_url` and the same metadata overrides
as direct REST sources. The metadata stage downloads each item once and checks
the selected layers. Keep the generated `sources/` cache: after manual review,
the download stage extracts each layer into a separate GeoPackage in the job's
CRS. A recorded SHA-256 keeps extraction tied to the reviewed snapshot. The
dictionary stage reads field names and types from the extracted data. All
three source types can be mixed in one job. See the
[source configuration reference](jobs/arcgis_curation_pipeline_reference.md#layers-in-a-downloadable-geopackage)
for cache refresh behavior and metadata details.

For DCAT sources, an eligible record must pass the existing ArcGIS
harvester distribution filter, expose a vector FeatureServer or MapServer layer
through its `ArcGIS GeoService` distribution, and derive to one of the resource
types allowed by the YAML job. Explicit direct REST records bypass the broad
harvester distribution filter but must expose a queryable supported vector
geometry. GeoPackage sources validate the named vector layer directly.
Raster/ImageServer curation remains outside this pipeline.

### Start a new harvest

Copy the compact template and give the new batch its own job ID:

```sh
cp curation/jobs/arcgis_curation_pipeline_template.yaml \
  curation/jobs/<job-id>.yaml
```

Detailed field notes and optional direct-REST examples are in
[`jobs/arcgis_curation_pipeline_reference.md`](jobs/arcgis_curation_pipeline_reference.md).
Fill every value in angle brackets, set the export date, delete unused starter
themes, and add a `records` block for each additional ArcGIS item or sublayer.
In particular, verify:

- the Hub has a matching row in `reference_data/websites.csv` and enter its
  `ID` or `Code` as `website_reference_id`;
- the preferred CRS is available to GDAL/PROJ and has the correct public URI;
- `code` is quoted, especially when it contains underscores or hyphens;
- `basic_theme` contains the topic only, without place or date;
- `file_naming` holds the right prefix and year, and each `filename_theme` is unique;
  and
- the manual-review required fields are appropriate for the batch.

Validate the completed job before contacting the source:

```sh
uv run --locked python curation/scripts/arcgis_curation_pipeline.py \
  curation/jobs/<job-id>.yaml validate
```

Then replace `<job-id>` in the remaining commands below. Each job writes to its
own ignored `curation/work/<job-id>/` directory, so its manifest, review
checksum, downloads, and derivatives remain isolated from other harvests. Live
manifests use repository- and work-relative paths so they do not contain a
particular user's home directory.

### Run the Saint Paul example

Run commands from the `harvest-operations` repository root:

```sh
uv run --locked python curation/scripts/arcgis_curation_pipeline.py \
  curation/jobs/stpaul-2026.yaml validate

uv run --locked python curation/scripts/arcgis_curation_pipeline.py \
  curation/jobs/stpaul-2026.yaml metadata
```

The metadata command writes:

```text
curation/work/stpaul-2026/
├── manifest.json
└── metadata/
    └── metadata.csv
```

The browser page shows this full metadata CSV path directly in the Metadata
step. Each task card is driven by `manifest.json`: completed tasks have a green
button and card with a checkmark and completion time, the active task is amber,
and a failed browser run is red. The Postprocess card is complete only when all
six of its component stages are complete.

Edit `metadata/metadata.csv` manually. The generated records use the ArcGIS
harvester rules with these curation overrides:

- `Provider`: `BTAA-GIN`
- `Resource Class`: `Datasets`
- `Publication State`: `draft`
- `Format`: `GeoPackage`
- `Display Note`: the archived-copy warning containing the configured Hub name
  and landing page
- `Coordinate Reference System`: the configured CRS URI
- `Code`: the configured urban base layer code
- `Member Of`: the configured collection ID
- `ID`: `b1g_` followed by a stable 12-character alphanumeric Nano ID
- `Provenance`: `Exported from {web service link} as GeoPackage on {date}.`
  GeoPackage sources instead record the extracted layer, download URL, date,
  and source file checksum.
- `Source`: blank
- `Is Part Of`: blank
- `Harvest Workflow`: `curation_datasets`
- `Title`: `{basic theme} [{controlled place}] {yyyy}`, using the first year in
  `Temporal Coverage`
- `Description`: begins `Historical dataset of {basic theme} in {readable
  place} as of {yyyy}.`, followed by the cleaned source description

`Resource Type` and `Bounding Box` are not required at this checkpoint because
the later enrichment stage derives them from the local GeoPackage.

After reviewing the CSV, record the checkpoint:

```sh
uv run --locked python curation/scripts/arcgis_curation_pipeline.py \
  curation/jobs/stpaul-2026.yaml review --confirm
```

Run the remaining stages together:

```sh
uv run --locked python curation/scripts/arcgis_curation_pipeline.py \
  curation/jobs/stpaul-2026.yaml postprocess
```

`postprocess` performs the following operations in order:

1. Pages each FeatureServer layer, downloads GeoJSON in EPSG:4326, and uses
   `ogr2ogr` to create the named GeoPackage in the configured preferred CRS.
   For GeoPackage sources, extracts the selected layer from the reviewed cache
   into a single-layer output in that CRS.
2. Derives controlled `Resource Type`, decimal-degree `Bounding Box`,
   bbox geometry, and centroid values from each local GeoPackage.
3. Writes one field-level data dictionary per layer, including ArcGIS coded
   value domains when the REST definition is available. If it is unavailable,
   the dictionary falls back to the local GeoPackage field names and types;
   aliases, definitions, and coded-value domains remain blank.
4. Embeds selected CSV metadata into each GeoPackage using the existing QGIS
   metadata template.
5. Renders a PNG thumbnail from each GeoPackage.
6. Calls `build_pmtiles_from_gpkg.py` to create EPSG:4326 FlatGeoBuf and PMTiles
   derivatives and a build report.
7. Creates one upload-ready ZIP archive per GeoPackage, alongside the source
   file and without deleting it.

Each operation is also available as an individual command: `download`,
`enrich`, `dictionaries`, `embed`, `thumbnails`, `derivatives`, and `zip`. Use
`status` to print the manifest, and use `--overwrite` with `download`,
`derivatives`, `zip`, or `postprocess` when generated outputs should be replaced.
Without `--overwrite`, Download skips GeoPackages that already exist and
continues downloading any missing records. This supports adding records to an
existing job without rebuilding its earlier GeoPackages. If an ArcGIS service
cannot be downloaded, Download records the error in `manifest.json` and
continues with the remaining records. Put a manually downloaded GeoPackage at
the recorded output path and rerun Download or Postprocess; the existing file
will be recognized automatically. Postprocess pauses after all download
attempts when any records still need this manual step.

Generated work is kept under `curation/work/` and ignored by Git. The YAML job
definitions remain versioned inputs. Dataset artifacts are grouped by resource
filename rather than artifact type:

```text
curation/work/stpaul-2026/
├── manifest.json
├── metadata/
│   └── metadata.csv
├── reports/
│   ├── pmtiles_build_report.csv
│   └── pmtiles_build_report_fields.csv
├── stp_boundary_2026/
│   ├── stp_boundary_2026.csv
│   ├── stp_boundary_2026.fgb
│   ├── stp_boundary_2026.gpkg
│   ├── stp_boundary_2026.pmtiles
│   ├── stp_boundary_2026.png
│   └── stp_boundary_2026.gpkg.zip
└── <next-resource-filename-stem>/
    └── ...
```

The manifest, reviewed metadata CSV, and aggregate derivative reports remain
job-level files. After Postprocess, save a portable run record from the browser
or command line:

```sh
uv run --locked python curation/scripts/arcgis_curation_pipeline.py \
  curation/jobs/stpaul-2026.yaml snapshot
```

The snapshot writes only small, versionable files:

```text
curation/run_records/stpaul-2026/<UTC-run-id>/
├── job.yaml
├── manifest.json
└── metadata.csv
```

The saved manifest lists every generated artifact using a work-relative path,
file size, and SHA-256 checksum. It does not copy GeoPackages, FlatGeoBuf,
PMTiles, thumbnails, dictionaries, or reports out of the ignored work
directory. Hashing large artifacts may take some time, but it provides a record
of the exact files produced by the run.

Commit `curation/jobs/` and `curation/run_records/` to GitHub. Keep
`curation/work/` ignored. A typical shared workflow is to pull before starting
a job, run and save the record, then commit and push the job YAML and new run
record. Avoid having two people generate new IDs for the same job concurrently.

### Generated IDs and checksums

Generated `b1g_` IDs are stable across metadata reruns as long as the ArcGIS
source ID is unchanged. The metadata stage first searches saved run records,
then lets the current work manifest override them. It generates a new
12-character NanoID only when neither source contains that ArcGIS source ID.
Adding records therefore does not change IDs for records already in the job.
Because all saved records are searched newest-first, an ID can still be
recovered when a previously removed record is added back later.

Rerunning Metadata replaces `metadata/metadata.csv`, resets manual review to
pending, and clears downstream stage completion because the generated input
must be reviewed again. It preserves existing IDs before replacing the
manifest. Keep `manifest.json` with the working job; deleting it, corrupting it,
or moving to another computer does not affect ID reuse once at least one run
record has been saved and synced. Changing the job ID starts a separate run
history.

The workflow uses two SHA-256 checksums for different safeguards:

- The manual-review checksum records the exact bytes of `metadata.csv` when
  review is confirmed. Post-review stages stop if the CSV changes. The Enrich
  stage intentionally changes the CSV and refreshes this checksum itself.
- The job-configuration checksum connects the manifest to the YAML used for
  the metadata harvest. If the YAML changes, the workflow requires Metadata to
  run again before review or postprocessing. The browser editor also uses a
  YAML content checksum to prevent overwriting changes made in another editor.

### Run the pipeline from the harvest dashboard

Start the FastAPI harvest dashboard from the repository root:

```sh
./start-fastapi.command
```

Open `http://localhost:8000/`, then choose ArcGIS, CKAN, or Socrata under
**Data curation pipelines**. All three use the same page, and links at the top
switch between them. The page lists the YAML jobs in `curation/jobs/` for ArcGIS,
or in its `ckan/` or `socrata/` folder. It leaves out the templates.

From the browser page you can:

- create a new job by entering a safe job ID and copying the canonical YAML
  template;
- edit and save existing job YAML directly in the browser;
- validate the selected YAML job;
- harvest metadata;
- explicitly confirm the manual CSV review checkpoint;
- run `download`, `enrich`, `dictionaries`, `embed`, `thumbnails`,
  `derivatives`, and `zip` separately; and
- select **Save run record** to create a Git-friendly provenance snapshot after
  the last step.

The live log is streamed to the browser. The dashboard launches each task in
the `curation` uv project so it uses the same geospatial dependencies as the
command-line workflow. The metadata CSV still needs to be opened and edited in
an external editor before confirming review in the browser.

The browser editor leaves the templates read-only. Creating a job replaces the
`<job-id>` placeholders and writes a new `<job-id>.yaml` in that source's folder. Saves check YAML syntax and require `job.id` to
match the filename. They also use a content checksum to prevent overwriting a
file that changed in another editor after it was loaded. Saving a partially
filled template is allowed; run **Validate** when it is complete to check all
pipeline-specific requirements.

## `ckan_curation_pipeline`

The CKAN pipeline follows the same metadata-review-postprocess workflow as the
ArcGIS and Socrata pipelines. It resolves each configured package through
`package_show`, reuses the CKAN harvester for draft Aardvark metadata, and pins
the selected GeoJSON resource UUID in the job and manifest. The download stage
checks the package and resource revisions before converting the GeoJSON to a
projected GeoPackage.

The Ann Arbor PortalJS job contains the seven selected urban base layers:

```sh
uv run --project curation python curation/scripts/ckan_curation_pipeline.py \
  curation/jobs/ckan/ann-arbor-ckan-2026.yaml metadata

uv run --project curation python curation/scripts/ckan_curation_pipeline.py \
  curation/jobs/ckan/ann-arbor-ckan-2026.yaml review --confirm

uv run --project curation python curation/scripts/ckan_curation_pipeline.py \
  curation/jobs/ckan/ann-arbor-ckan-2026.yaml postprocess
```

The dashboard offers the same stages when CKAN is chosen under **Data curation
pipelines**. Runnable jobs are read from `curation/jobs/ckan/`; the
canonical template is available to the browser job editor but excluded from
the run list.

## Embed QGIS Metadata in GeoPackages

Use `scripts/embed_qgis_metadata.py` to write QGIS-style XML metadata into every
GeoPackage in a directory. The script reads one CSV row per GeoPackage, renders
`scripts/templates/qgis-metadata.xml` with values from that row, fills the CRS
and bounding box from the GeoPackage itself, and stores the XML in the
GeoPackage metadata extension tables.

For the Milwaukee urban base layers:

```sh
uv run --locked python curation/scripts/embed_qgis_metadata.py \
  mke-ubl \
  mke-ubl/b1g_55-53000_primary.csv
```

The third positional argument is optional and can point to a different XML
template:

```sh
uv run --locked python curation/scripts/embed_qgis_metadata.py \
  path/to/geopackages \
  path/to/metadata.csv \
  path/to/qgis-metadata.xml
```

### CSV Structure

The default match column is `filename`. Each value in that column must exactly
match a GeoPackage filename in the target directory, including the `.gpkg`
extension:

```csv
filename,Title,Description,ID,Date Range,Theme,Provenance,Rights,License,Source
mke_boundary_2026.gpkg,Municipal boundary [Wisconsin--Milwaukee] {2026},...,b1g_5XPUIjJ9q7Z8,2026-2026,Boundaries,...,...,https://example.org/license,...
```

The script accepts OpenGeoMetadata-style CSVs like
`mke-ubl/b1g_55-53000_primary.csv`. Extra columns are ignored unless the XML
template references them.

Use `--match-column` if the filename is stored in a different column:

```sh
uv run --locked python curation/scripts/embed_qgis_metadata.py \
  path/to/geopackages \
  path/to/metadata.csv \
  --match-column "Identifier"
```

The match column must be unique. Blank match values are ignored, and duplicate
values stop the run with an error.

### XML Template Tokens

The default template is `scripts/templates/qgis-metadata.xml`. Any text or
attribute value in the template can include tokens in braces. Tokens are
case-insensitive CSV column names:

```xml
<identifier>{ID}</identifier>
<title>{Title}</title>
<abstract>{Description}</abstract>
<rights>{Rights}</rights>
<license>{License}</license>
```

The default template currently uses these CSV columns:

- `ID`
- `Source`
- `Title`
- `Description`
- `Theme`
- `Provenance`
- `Rights`
- `License`
- `Date Range`

Two special token forms are available for range-like fields:

```xml
<start>{Date Range first value}</start>
<end>{Date Range last value}</end>
```

For a value like `2024-2026`, the first token resolves to `2024` and the last
token resolves to `2026`. The resolver first looks for four-digit years. If no
years are present, it splits on `|`, `;`, `,`, or `/`.

The special `{now}` token resolves to the current date in `YYYY-MM-DD` format.

### GeoPackage Behavior

For each matched GeoPackage, the script:

- reads the first feature table in `gpkg_contents` to get the extent and SRS;
- replaces the template `<crs><spatialrefsys>` block with values from
  `gpkg_spatial_ref_sys`;
- replaces the template `<extent><spatial>` attributes with the GeoPackage
  bounding box;
- drops and recreates existing `gpkg_metadata` and
  `gpkg_metadata_reference` tables;
- inserts one dataset metadata record and references it from every feature table
  in the GeoPackage;
- refreshes `gpkg_extensions` rows for the GeoPackage metadata extension when
  `gpkg_extensions` exists.

Unmatched GeoPackages are skipped and left unchanged. Metadata rows that do not
match any GeoPackage are reported at the end of the run.

## Convert local shapefile batches

Run the shapefile converter from the repository root:

```sh
uv run --locked python curation/scripts/convert_shapefiles_to_geopackage.py \
  --input-dir inputs/shapefiles \
  --output-dir curation/work/shapefiles/gpkg \
  --skip-existing
```

The converter discovers `.shp` files recursively (including uppercase extensions)
and preserves their relative folders under the output directory, so matching
filenames in different source folders stay separate. It uses GDAL's `ogr2ogr`
without loading entire datasets into a Python dataframe. Source files, attributes,
and the source CRS are retained; the PMTiles builder handles reprojection later.

Rerun the same command after adding more shapefiles. `--skip-existing` skips
nonempty GeoPackages without validating freshness or contents; use `--overwrite`
instead to rebuild them after source changes. Without either flag, existing
outputs count as failures. Conversion uses temporary files so a failed rebuild
does not replace an existing GeoPackage. Failures are reported per file and the
batch continues, returning a nonzero exit status if any conversion failed or no
shapefiles were found.

Then build PMTiles for the batch:

```sh
uv run --locked python curation/scripts/build_pmtiles_from_gpkg.py \
  --input-dir curation/work/shapefiles/gpkg \
  --fgb-dir curation/work/shapefiles/fgb \
  --pmtiles-dir curation/work/shapefiles/pmtiles \
  --report curation/work/shapefiles/pmtiles_build_report.csv \
  --skip-existing
```

If you rebuild GeoPackages after source changes, also use `--overwrite` instead
of `--skip-existing` for the PMTiles build to refresh the derivatives.

## Build PMTiles from GeoPackages

Use `build_pmtiles_from_gpkg.py` to recursively convert GeoPackage vector layers
to EPSG:4326 FlatGeoBuf files, then to PMTiles with Tippecanoe. The script
supports multi-layer GeoPackages, configurable field dropping, resumable runs,
and CSV or JSON reports.

Install the required command-line tools first:

```sh
brew install gdal tippecanoe
```

Start with a field inventory report so you can review large attribute tables:

```sh
uv run --locked python curation/scripts/build_pmtiles_from_gpkg.py \
  --input-dir ./gpkg \
  --fgb-dir ./fgb \
  --pmtiles-dir ./pmtiles \
  --config pmtiles_config.json \
  --report pmtiles_build_report.csv \
  --field-report-only
```

Copy `pmtiles_config.sample.json` to `pmtiles_config.json`, then edit layer
rules and field keep/drop settings.

Run the conversion:

```sh
uv run --locked python curation/scripts/build_pmtiles_from_gpkg.py \
  --input-dir ./gpkg \
  --fgb-dir ./fgb \
  --pmtiles-dir ./pmtiles \
  --config pmtiles_config.json \
  --report pmtiles_build_report.csv
```

Rerun without rebuilding completed outputs:

```sh
uv run --locked python curation/scripts/build_pmtiles_from_gpkg.py \
  --input-dir ./gpkg \
  --fgb-dir ./fgb \
  --pmtiles-dir ./pmtiles \
  --config pmtiles_config.json \
  --report pmtiles_build_report.csv \
  --skip-existing
```

For the curation pipeline's resource-centric layout, place each GeoPackage at
`<input-dir>/<resource>/<resource>.gpkg`, use the input directory as both
derivative output roots, and add `--resource-layout`. FlatGeoBuf and PMTiles
outputs will be written beside their source GeoPackage.

## Rebuild Viewer-Compatible COGs

Use `scripts/rebuild_cogs_for_viewers.py` when an existing JPEG COG has useful
alpha transparency but is band-interleaved. The workflow leaves the existing
COGs and source ZIPs unchanged. See `04d-02_cogs/README.md` for the concise
collection-specific method, commands, validation output, and file-size
tradeoff. The workflow:

- reads RGB pixels from the original lossless GeoTIFF inside each ZIP;
- reuses the existing COG's alpha footprint, thresholding JPEG ringing at 128;
- preserves the existing output dimensions, geotransform, and CRS; and
- creates a pixel-interleaved COG with transparency stored either as an
  internal dataset mask or as an explicit fourth alpha band.

Audit inputs and source ZIP matches without creating COGs:

```sh
uv run --locked python curation/scripts/rebuild_cogs_for_viewers.py \
  curation/04d-02_cogs/04d-02-alpha-cogs-thumbs/uploaded \
  curation/04d-02_cogs/04d-02-alpha-work/downloads \
  curation/04d-02_cogs/04d-02-viewer-compatible \
  --report curation/04d-02_cogs/04d-02-alpha-reports/04d-02-viewer-audit.csv \
  --dry-run
```

Build one pilot for upload and viewer testing:

```sh
uv run --locked python curation/scripts/rebuild_cogs_for_viewers.py \
  curation/04d-02_cogs/04d-02-alpha-cogs-thumbs/uploaded \
  curation/04d-02_cogs/04d-02-alpha-work/downloads \
  curation/04d-02_cogs/04d-02-viewer-compatible-pilot \
  --report curation/04d-02_cogs/04d-02-alpha-reports/04d-02-viewer-pilot.csv \
  --include mdu-057202
```

The default JPEG profile uses YCbCr. If a legacy viewer renders that color
space incorrectly (often as a pink image), use DEFLATE. The broadest
compatibility profile is lossless three-band RGB with an internal mask: it
avoids both JPEG/YCbCr and viewer assumptions about a fourth display band.

```sh
uv run --locked python curation/scripts/rebuild_cogs_for_viewers.py \
  curation/04d-02_cogs/04d-02-alpha-cogs-thumbs/uploaded \
  curation/04d-02_cogs/04d-02-alpha-work/downloads \
  curation/04d-02_cogs/04d-02-viewer-compatible-rgb-mask-pilot \
  --report curation/04d-02_cogs/04d-02-alpha-reports/04d-02-rgb-mask-pilot.csv \
  --compression DEFLATE \
  --alpha-storage mask \
  --include mdu-057200
```

An explicit RGBA pilot is also available for clients known to support four
display bands:

```sh
uv run --locked python curation/scripts/rebuild_cogs_for_viewers.py \
  curation/04d-02_cogs/04d-02-alpha-cogs-thumbs/uploaded \
  curation/04d-02_cogs/04d-02-alpha-work/downloads \
  curation/04d-02_cogs/04d-02-viewer-compatible-rgba-pilot \
  --report curation/04d-02_cogs/04d-02-alpha-reports/04d-02-rgba-pilot.csv \
  --compression DEFLATE \
  --include mdu-057200
```

After the pilot renders in the target viewer, rebuild the full collection:

```sh
uv run --locked python curation/scripts/rebuild_cogs_for_viewers.py \
  curation/04d-02_cogs/04d-02-alpha-cogs-thumbs/uploaded \
  curation/04d-02_cogs/04d-02-alpha-work/downloads \
  curation/04d-02_cogs/04d-02-viewer-compatible \
  --report curation/04d-02_cogs/04d-02-alpha-reports/04d-02-viewer-full.csv \
  --compression DEFLATE \
  --alpha-storage mask
```

The script checkpoints both CSV and JSON reports after every item, skips
existing outputs by default, and accepts `--overwrite` when an output
intentionally needs replacement.
