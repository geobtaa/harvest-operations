# ArcGIS curation job reference

Copy `arcgis_curation_pipeline_template.yaml` to `<job-id>.yaml`, or create a
job from the dashboard's Data Curation page. Fill every value in angle
brackets, set the export date, and delete any starter record that the Hub does
not provide.

Run commands from the `harvest-operations` repository root. Validate the job
before harvesting metadata:

```sh
uv run --locked python curation/scripts/arcgis_curation_pipeline.py \
  curation/jobs/<job-id>.yaml validate
```

## Job and Hub fields

- `job.id` is a unique, filesystem-friendly name for the batch. The dashboard
  fills it when creating a job.
- `job.work_directory` holds generated files. Paths are relative to the job
  YAML; the standard value creates one ignored directory per job.
- `provider` is the organization serving the archived datasets. Keep
  `BTAA-GIN` for this workflow.
- `hub.name` and `hub.landing_page` appear in the archived-copy display note.
- `hub.dcat_api` is the ArcGIS Hub DCAT-US 1.1 catalog containing the selected
  records.
- `hub.website_reference_id` is the Hub's `ID` or `Code` in
  `reference_data/websites.csv`.
- `hub.websites_csv` normally keeps the supplied repository-relative path.

## CRS and shared metadata

- `coordinate_reference_system.authority` is the GDAL/PROJ authority code used
  for the archived GeoPackages, such as `EPSG:3435`.
- `coordinate_reference_system.uri` is the matching public URI written to the
  Aardvark metadata.
- `metadata.code` is the urban base layer code shared by the batch. Keep it
  quoted so YAML preserves numeric-looking values containing underscores or
  hyphens.
- `metadata.member_of` normally remains `b1g_urbanBaseLayers`.
- `metadata.export_date` is the archive export date in `YYYY-MM-DD` form.

## File naming

Enter the filename prefix and download year once:

```yaml
file_naming:
  city_abbreviation: stp
  download_year: "2026"
```

Each record then supplies only its `filename_theme`. With the settings above,
`filename_theme: zoning` becomes `stp_zoning_2026.gpkg`. The download year must
be quoted and must match the year in `metadata.export_date`. Use `temporal_year`
on a record when the data describe a different year.

When a name does not fit this pattern, give that record a full `filename`, without
`.gpkg`, instead of a `filename_theme`. Jobs made before `file_naming` was added
use `filename` for every record and still work.

## Selection, review, and derivatives

`selection_criteria.allowed_resource_types` lists the vector geometries that
the job may accept. Delete a type only when it should be rejected for the
batch.

`manual_review.required_fields` controls the metadata review checkpoint. The
pipeline stops when any listed CSV field is blank. Add or remove fields when a
batch has different acceptance criteria.

`derivatives.pmtiles_config` points to the PMTiles field-selection rules. Copy
the sample configuration and change this path when layers need source-specific
field filtering.

## Records

The template includes common urban base layer themes. For each layer that is
available, fill these fields:

- `id`: the ArcGIS item ID followed by `_<layer-number>` for service layers,
  or a unique `<item-id>:<layer-name>` label for GeoPackage layers;
- `filename_theme`: the middle part of the filename, such as `parks`, using only
  letters, numbers, underscores, or hyphens; and
- `basic_theme`: the topic only, without a place or date. The supplied theme
  can be changed to match a more specific layer, such as `Major Streets`.

Delete unused starter rows and duplicate a three-line row for additional
themes:

```yaml
- id: "<arcgis-item-id>_<layer-number>"
  filename_theme: "<filename-theme>"
  basic_theme: "<theme>"
```

Add `temporal_year` when the source title does not identify the dataset year:

```yaml
- id: "<arcgis-item-id>_<layer-number>"
  filename_theme: parcels
  basic_theme: Parcels
  temporal_year: "2024"
```

Record IDs and filenames must be unique. A filename cannot include a directory
path. If `basic_theme` is omitted, the pipeline falls back to the DCAT title.

For DCAT records, use the identifier's `id` and `sublayer` query parameters:
`item.html?id=<item-id>&sublayer=1` becomes `<item-id>_1`. Some feeds supply an
ArcGIS GeoService URL ending at `/FeatureServer` or `/MapServer`; the pipeline
appends the explicit `sublayer` from the identifier. It does not assume layer
`0` when no sublayer is provided.

## Layers in a downloadable GeoPackage

For an ArcGIS item containing a GeoPackage, select an internal layer by its
exact, case-sensitive name. No REST service or DCAT entry is required:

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

`source.item_id` must identify an ArcGIS GeoPackage item. `source.portal_url`
defaults to `https://www.arcgis.com`; set it for an Enterprise portal. The item
data endpoint supplies the file. `source.service_url` is not accepted for this
source type. The record `id` is a unique curation label, not a REST layer ID.

The metadata stage downloads each distinct item once, checks the selected
layers, and caches the package under `work_directory/sources/<sha256>.gpkg`.
Keep this cache through manual review and postprocessing. The item supplies
the creator, description, dates, and license; the layer name supplies the
default title, and its actual geometry supplies the resource type. The same
`metadata_overrides` keys as direct REST sources are supported. Set
`temporal_year` when the layer title has no year.

After manual review, the download stage extracts each selected layer into its
own output GeoPackage in the configured CRS. It uses the cached snapshot and
records its SHA-256 and layer name in the manifest and provenance. If a missing
cache is downloaded again and the checksum differs, extraction fails; rerun
metadata and review the new snapshot before continuing. Rerunning metadata
fetches the current package. Use `--overwrite` to replace existing outputs.

Dictionaries use the extracted GeoPackage's field names and types. They do not
invent aliases, definitions, or coded-value domains. Enrichment, embedding,
thumbnails, derivatives, and packaging use the usual single-layer outputs.
DCAT, direct REST, and GeoPackage records can be mixed in one job.

## Layers outside the Hub catalog

A vector layer omitted from the Hub catalog can be curated from its numbered
ArcGIS REST layer endpoint. Use the service item ID when REST supplies one:

```yaml
- id: "<service-item-id>_<layer-number>"
  filename_theme: "<filename-theme>"
  basic_theme: "<theme>"
  temporal_year: "YYYY"
  source:
    type: arcgis_rest
    service_url: "https://<host>/arcgis/rest/services/<service>/FeatureServer/0"
```

The URL must end in a numbered `FeatureServer` or `MapServer` layer, not a
service root. ArcGIS Online is the default portal. For other cases, add one or
both optional values under `source`:

```yaml
portal_url: "https://<enterprise-portal-host>"
item_id: "<service-item-id>"
```

REST and item metadata are used first. Supply overrides only for missing or
incorrect values; the generated CSV still requires manual review:

```yaml
metadata_overrides:
  description: "<description>"
  creator: "<creator>"
  rights: "<rights>"
  keywords:
    - "<keyword>"
  landing_page: "https://<public-information-page>"
```

Supported overrides are `title`, `description`, `creator`, `rights`,
`keywords`, and `landing_page`.
