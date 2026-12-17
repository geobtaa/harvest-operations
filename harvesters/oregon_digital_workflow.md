# Oregon Digital maps: harvest reconstruction and proposed workflow

Design and endpoint checks: December 16, 2026. Collection:
[Oregon Maps](https://oregondigital.org/collections/ormaps), whose public landing
page reported **213 items** on that date.

This document separates the historical workflow supported by repository evidence
from the proposed acquisition and verification steps. The design retains the
existing Hyrax JSON crosswalk and uses OAI-PMH for discovery and comparison when
its coverage can be established. A browser extension is not required.

## What we can reconstruct

The operator recalls using a browser extension to collect map landing-page URLs,
then downloading JSON because the OAI metadata lacked IIIF links. The repository
supports the following sequence, but does not establish the original run date,
exact URL selection procedure, or record count:

1. A URL list was stored as `inputs/oregon-maps.csv`.
2. `scripts/download_json_list.py` downloaded JSON into
   `inputs/oregon-maps-json/oregondigital.org/concern/images/`.
   It records downloads in a manifest and supports requests and Playwright.
3. `config/oregon-digital-maps.yaml` selected local `concern/**/*.json` files.
4. `harvesters/hyrax.py` crosswalked those records, resolved linked-data labels
   using a local cache, applied configured defaults, and wrote metadata and
   distribution CSVs.

The configured JSON directory, original URL CSV, and label cache were absent
from the checkout inspected for this design. Restore the preserved downloads
before attempting a historical rebuild. Do not describe a new download as the
original snapshot.

**IIIF qualification:** the current crosswalk constructs a candidate manifest
URL by appending `/manifest.json` to the landing-page URL. It does not extract
the manifest from a JSON field or verify that it resolves. The `iiif` and
`thumbnail` outputs depend on templates, which this job does not configure.
Thus the repository supports the need for a companion IIIF step, but does not
prove that the downloaded work JSON itself supplied IIIF links. It is possible
to retain the JSON for descriptive metadata and discover manifests separately.

## Metadata crosswalk

This table documents the **current JSON crosswalk**, using
[`hyrax.py`](hyrax.py), [`base.py`](base.py), and the
[Oregon job configuration](../config/oregon-digital-maps.yaml). It describes
mapping and derivation before shared dataframe cleaning, spatial normalization,
and validation. OAI comparison and validated IIIF enrichment remain proposed
steps; they do not currently supply fields to this job.

For ordinary JSON values, the harvester trims text and drops blank values.
Arrays are deduplicated within each source field, preserving order; objects use
the first available `label`, `name`, or `id`. Multiple output values are usually
joined with a pipe (`|`). Combining different fields does not always remove
duplicates across those fields. The creator role group below is, in order,
`creator_display`, `creator`, `author`, `cartographer`, `contributor`,
`photographer`, and `publisher`.

| GeoBTAA output field | Source JSON field or other input | Mapping, fallback, or qualification |
| --- | --- | --- |
| `ID` | `id`; configuration `source_id_prefix` | Prefix the work ID with `oredig-`. |
| `Title` | `title` | First nonblank extracted title. |
| `Alternative Title` | Remaining `title` values; `alternative` | Append alternatives to additional titles; join with pipes. |
| `Description` | `description`; `abstract` | Append abstract values to description values; join with pipes. |
| `Language` | `language`; configuration `default_language` | Retain three-letter codes or extract a three-letter final URI segment; otherwise retain the source text. Default to `eng` when blank. |
| `Creator` | Creator role group | Combine and deduplicate role values; resolve authority URIs to labels using the linked-data cache and resolver. Preserve the original value if resolution fails. Includes source `publisher` values under the current mapping. |
| `Creator ID` | Creator role group | Preserve the combined original role values, including any plain names; the current mapping does not limit this field to URIs. |
| `Publisher` | Configuration `publisher` | Constant `Oregon Digital`; source `publisher` is handled in the creator role group. |
| `Provider` | Configuration `provider` | Constant `University of Oregon`. |
| `Resource Class` | `workType`; `resource_type`; configured default | Recognized Getty map URI `http://vocab.getty.edu/aat/300028094` yields `Maps`. Otherwise map normalized resource type to a class, falling back to `Maps`. |
| `Resource Type` | `workType`; `resource_type`; configured default | Recognized Getty map URI yields `Maps`; otherwise use the normalized final resource-type URI segment, splitting camel case and underscores and applying title case. Default to `Maps`. |
| `Subject` | `subject` | Resolve authority values to labels; retain unresolved source values. |
| `Keyword` | `keyword` | Extract values and join with pipes. |
| `Local Collection` | `local_collection_name` | Extract values and join with pipes; no linked-label lookup is applied here. |
| `Temporal Coverage` | `date` | Extract values and join with pipes; retain source date wording. |
| `Date Issued` | `issued`, then `date`, then `date_uploaded` | First nonblank extracted `issued`, else first extracted `date`, else upload date before `T`. The upload fallback describes ingestion rather than publication. |
| `Index Year` | Mapped `Temporal Coverage` | First regex match in the ranges 1000–1999 or 2000–2099; blank when none matches. |
| `Date Range` | Mapped `Temporal Coverage`; fallback `Date Issued` | Shared `create_date_range` converts a single 1900–2099 year to a repeated-year range, or retains a supported year range. Otherwise it uses the first four numeric characters of `Date Issued` as a repeated-year range. |
| `Theme` | Mapped `Title`, `Keyword`, `Subject`; `reference_data/themes.csv` | Shared keyword matching derives sorted, unique themes when a theme lookup is available. |
| `Spatial Coverage` | Configuration `default_spatial_coverage` | Constant `Oregon`; not extracted from item geography. |
| `Bounding Box` | Configuration `default_bbox` | Constant `-124.703541,41.992082,-116.463262,46.299099`; collection-level extent rather than an item-specific footprint. |
| `GeoNames` | `location`; `publication_place`; configured default | Combine and deduplicate original values. If blank, use `https://sws.geonames.org/5744337/`. The initial mapping does not verify that source values are GeoNames URIs. |
| `Rights` | `rights_statement`; `use_restrictions` | Append use restrictions to rights statements; join with pipes. |
| `License` | `license` | Extract values and join with pipes. |
| `Rights Holder` | `rights_holder` | Extract values and join with pipes. |
| `Access Rights` | Shared base default | Constant `Public`; not inferred from source access controls. |
| `Publication State` | Shared base default | Constant `published`. |
| `Identifier` | `identifier`; derived landing URL | Append landing URL to source identifiers and deduplicate. |
| `Code` | Configuration `code` | Constant `16d-01`. |
| `Member Of` | Configuration `member_of` | Constant `64bd8c4c-8e60-4956-b43d-bdc3f93db488`, identifying the destination collection. |
| `Is Part Of` | Configuration `is_part_of`, falling back to `code` | This job uses `16d-01`; not the Oregon Digital public collection ID or an OAI set spec. |
| `information` | Derived landing URL; fallback `replaces_url` | Reconstruct JSON URL from `base_url` and relative source-file path, then remove `.json` to obtain landing URL. Use `replaces_url` only when no landing URL is available. Stored as a URL list. |
| `manifest` | Configuration `manifest_url_template`; derived landing URL | Use a configured template, else append `/manifest.json` to landing URL. This job has no template; the resulting candidate is not validated. |
| `thumbnail` | Configuration `thumbnail_url_template` | Blank for this job because no template is configured. |
| `iiif` | Configuration `iiif_url_template` | Blank for this job because no Image API service template is configured. Distinct from the Presentation manifest. |
| `Date Accessioned` | Current build date | Shared base provenance uses the date the pipeline runs. |
| `Website Platform` | Harvester constant | `Hyrax`. |
| `Accrual Method` | Harvester constant | `Automated retrieval`. |
| `Harvest Workflow` | Harvester constant | `py_hyrax`. |
| `Endpoint Description` | Harvester constant | `Hyrax JSON`. |
| `Endpoint URL` | Configuration `base_url` | `https://oregondigital.org`; not the individual work JSON URL or OAI endpoint. |
| `Provenance` | Configuration `source_name`; current build date | Generated sentence naming Oregon Digital and the build date as the retrieval date. With cached inputs, that date does not establish when the JSON was downloaded. |

The shared distribution writer converts nonblank `information`, `manifest`,
`thumbnail`, and `iiif` values into distribution rows using
[`distribution_types.yaml`](../schemas/distribution_types.yaml). Each row links
back to the mapped `ID` through `friendlier_id`. This step formats distributions;
it does not verify their URLs. Blank thumbnail and image-service fields therefore
do not produce corresponding distribution rows.

## What the public interfaces establish

| Interface | Evidence on December 16, 2026 | Consequence |
| --- | --- | --- |
| Collection landing page | 213 items; “View all” links to `/catalog?locale=en&f[non_user_collections_ssim][]=ormaps` | Use this collection filter to define the intended public scope. The landing page itself shows only selected works. |
| OAI `Identify` | Valid XML; repository base URL `https://oregondigital.org/catalog/oai`; second-level granularity; `deletedRecord=transient` | Preserve OAI headers and response dates. Periodic complete reconciliation is needed for removals. |
| OAI `ListMetadataFormats` | Valid XML advertising only `oai_dc` | Do not configure a presumed qualified DC or RDF format. |
| OAI `ListSets` | HTTP 500 | Set membership could not be enumerated during these checks. |
| OAI `GetRecord` using a guessed identifier | HTTP 500 | No record payload or identifier convention was verified; this does not establish that a correctly identified record would fail. |
| Collection-filtered catalog HTML and `.json` search | HTTP 200 with a “Bot Detection” HTML page | Neither response was a usable enumeration. `.json` search support remains unverified. |
| One work `.json` and candidate `/manifest.json` | HTTP 200 with the same bot-detection HTML | HTTP success is insufficient; validate the body before storing or exporting a link. |

The sample work was `df70nf239`, linked by the collection landing page. Checks
were small read-only probes, not a harvest of the 213 works.

The [current OAI documentation](https://github.com/OregonDigital/OD2/wiki/OAI)
says OAI collections are a separate collection type, conventionally using IDs
ending in `_oai`, and may be private in the main interface. A work's public
collection therefore does not establish its OAI set. **Do not assume
`set=ormaps`, or even `set=ormaps_oai`, without inspecting a successful feed.**
The same documentation says only the parent of a compound object is returned.

The public [DC mapping](https://github.com/OregonDigital/OD2/blob/master/app/models/solr_document.rb)
maps identifiers from `identifier_tesim` and relations from descriptive relation
fields; it does not explicitly map a IIIF manifest or image service. This is
consistent with the operator's recollection, but a current successful record
still needs to be inspected. The public
[OAI configuration](https://github.com/OregonDigital/OD2/blob/master/app/controllers/concerns/oregon_digital/blacklight_config_behavior.rb)
uses `system_create_dtsi` / `system_created` for datestamps. Until the Oregon
team confirms deployed behavior, do not rely on OAI `from` / `until` to detect
edits to existing works. Public source is evidence of implementation intent,
not proof of the exact production version.

## Recommended workflow

### 1. Preserve and inventory the existing JSON

Keep an unchanged copy of the original archive and download manifest. Record
the repository commit, configuration, file checksums, and label-cache checksum.
Record unknown historical acquisition dates as unknown; a filesystem timestamp
is not reliable evidence of retrieval time.

For every cached record, inventory its work ID, relative path, SHA-256 checksum,
landing URL, JSON URL, and any recorded collection membership. Require a JSON
object and a nonblank work ID matching the filename; report invalid JSON,
duplicate IDs, and conflicting records. Exclude auxiliary JSON such as the
download manifest and linked-data cache.

The following local-only command reconstructs the downloader's URL input from
the restored archive. It deliberately stops if the cached record count differs
from the historical target. A matching count alone does not prove membership.
Run from the repository root after restoring the archive:

```sh
uv run python - <<'PY'
import csv
import hashlib
import json
from pathlib import Path

root = Path("inputs/oregon-maps-json/oregondigital.org")
rows = []
seen = set()
for path in sorted(root.glob("concern/**/*.json")):
    raw = path.read_bytes()
    record = json.loads(raw)
    work_id = record.get("id") if isinstance(record, dict) else None
    if not isinstance(work_id, str) or work_id != path.stem or work_id in seen:
        raise SystemExit(f"Review invalid, mismatched, or duplicate ID: {path}")
    seen.add(work_id)
    relative = path.relative_to(root).as_posix()
    json_url = f"https://oregondigital.org/{relative}"
    rows.append((work_id, json_url[:-5], json_url, relative,
                 hashlib.sha256(raw).hexdigest()))
if len(rows) != 213:
    raise SystemExit(f"Found {len(rows)} cached works; expected 213. Review scope.")
with Path("inputs/oregon-maps-inventory.csv").open("w", newline="") as handle:
    writer = csv.writer(handle)
    writer.writerow(["work_id", "landing_url", "json_url", "relative_path", "sha256"])
    writer.writerows(rows)
with Path("inputs/oregon-maps.csv").open("w", newline="") as handle:
    writer = csv.writer(handle)
    writer.writerow(["json_url"])
    writer.writerows((row[2],) for row in rows)
print(f"Inventoried {len(rows)} cached works; no network requests made.")
PY
```

Retain the original URL CSV separately if available before generating this
replacement. This reconstructs the cached selection, not current membership.

### 2. Enumerate current collection membership automatically

Preferred discovery is a verified OAI set whose active work IDs match the public
Oregon Maps collection. First obtain `Identify`, `ListMetadataFormats`, and all
`ListSets` pages. Inspect actual `setSpec` values and obtain a complete
`ListRecords` snapshot for the candidate set, following every resumption token.
Send only the verb and token on subsequent requests. Treat OAI `<error>` elements
as failures even when HTTP status is 200.

If the OAI set is broader, intersect it with the public collection membership;
if narrower, report the missing IDs and use catalog discovery for them. Do not
let an incomplete OAI feed silently shrink the collection.

The public catalog provides the repeatable alternative to the browser extension:

1. Start from the collection page's actual “View all” link, retaining
   `f[non_user_collections_ssim][]=ormaps` on every request.
2. Parse work links from the search result entries, ignoring navigation,
   collection, download, and file-set links. Retain each work's actual model
   path, such as `/concern/images/{id}`; do not assume every work is an image.
3. Follow the returned next-page link until exhausted; save each response,
   deduplicate by work ID, and reject repeated pages or a pagination link that
   loses the collection filter. Prefer a supported stable sort with a unique
   tie-breaker; compare complete ID sets across runs if only nonunique sorts
   are available.
4. Compare unique IDs with the displayed total, and with the cached inventory.
   Record added, missing, and unchanged IDs. For this reconstruction, investigate
   any difference from 213 rather than truncating or padding to 213.

This catalog enumerator is proposed work, not an existing repository script.
Do not assume a Blacklight JSON response schema until a real search JSON
response is available. A paginated HTML parser is sufficient once machine access
is enabled. An incomplete crawl must not replace the last complete inventory.

### 3. Reuse JSON first; download selectively

Join the confirmed inventory to the local cache by work ID and canonical landing
path, never title. For a historical rebuild, use the saved JSON without refreshing
it. For a current refresh, download missing works and deliberately refresh the
selected existing records into a separate snapshot directory. A file's existence
does not establish that it is current or valid.

Generate `inputs/oregon-maps.csv` from the confirmed inventory, with one work
JSON URL per row. The existing downloader can preview or resume that plan:

```sh
uv run python scripts/download_json_list.py --dry-run
uv run python scripts/download_json_list.py --backend requests --skip-existing --delay 1
```

The second command is conditional on restoring and validating the cache and
obtaining working machine access. Its `--skip-existing` checks existence only;
the inventory validation must happen first. Archive its manifest after each
run because a subsequent run may replace it. Use a delay of at least one second
for new acquisition (`--delay 1`) and bounded retries; stop on challenge pages.

Do not change the historical archive in place for a current refresh. Point a
copy of the job YAML at the new snapshot when building current outputs. Select
only the confirmed collection records for the build: the current harvester
otherwise loads every matching file, including cached works later removed from
the collection.

### 4. Add OAI as a companion, with explicit joins

Use the existing set-discovery helper once OAI access is repaired:

```sh
uv run python scripts/oai_list_sets.py \
  --base-url https://oregondigital.org/catalog/oai \
  --name oregon-digital --match ormaps --match 'Oregon Maps' \
  --output-csv inputs/oregon-oai-candidate-sets.csv
```

An empty name match is not proof that no relevant set exists; inspect the full
set list and ask the team which set covers these works. After confirming its
exact ID, download it with the existing snapshot downloader (replace the
placeholder before running):

```sh
uv run python scripts/oai_download.py \
  --base-url https://oregondigital.org/catalog/oai \
  --metadata-prefix oai_dc --set CONFIRMED_SET_SPEC \
  --output-dir inputs/oai-downloads/oregon-maps --delay 1
```

Preserve the opaque OAI header identifier, datestamp, deletion status, set specs,
and raw XML for each record. Establish a work-ID crosswalk from actual landing
URLs or a verified identifier rule. Do not construct OAI identifiers by guessing
a prefix. Conflicting, ambiguous, or absent joins belong in an exception report.

For the first reconstruction, keep JSON as the descriptive metadata source to
preserve existing behavior; use OAI labels and dates for comparison. Do not
silently overwrite JSON fields with OAI values. OAI-first descriptive metadata
would be a later, reviewed crosswalk change. OAI's explicit parent-only scope
may also explain count differences for compound works.

### 5. Discover and validate IIIF separately

For each confirmed work, inspect saved JSON for an explicit manifest reference.
If absent, inspect the landing page's viewer configuration or manifest link.
The current `{landing_url}/manifest.json` convention is a candidate requiring
validation. Oregon Digital also declares an
[`/iiif_manifest_v2/:id` route](https://github.com/OregonDigital/OD2/blob/master/config/routes.rb);
its presence alone does not establish the right URL for a particular work.

Fetch the actual candidate with GET and require parseable IIIF Presentation JSON:
verify context/version, Manifest type, canonical `id` or `@id`, and canvas
structure. Preserve all canvases for compound maps. Extract image-service URLs
and thumbnails from the manifest if required, distinguishing a Presentation
manifest from an Image API service or image file. Do not infer image-server
paths from the work ID or confuse canvas/file-set IDs with work IDs.

Save manifest JSON, checksum, retrieval time, resolved URL, and validation status
in a companion inventory keyed by work ID. Report separately the number of works
with valid work JSON, OAI matches, valid manifests, and image services. A
bot-detection page, inaccessible work, or non-IIIF resource needs an explicit
status; do not export a guessed manifest as a verified distribution.

### 6. Build and audit outputs

The current crosswalk can rebuild the historical outputs after input restoration:

```sh
uv run python - <<'PY'
import yaml
from harvesters.hyrax import HyraxHarvester
with open("config/oregon-digital-maps.yaml") as handle:
    config = yaml.safe_load(handle)
print(HyraxHarvester(config).harvest_pipeline())
PY
```

This command writes dated CSVs using the current code and defaults. It does not
perform the proposed inventory reconciliation or IIIF validation. External
linked-data lookups can occur because `resolve_linked_labels` is enabled; retain
the original cache and record any new resolutions. For a strictly offline
rebuild, label resolution needs an explicit cache-only mode, which is not
currently implemented. Disabling resolution retains authority URIs and changes
the labels, so it is not an equivalent reproduction.

Before releasing results, compare the input inventory and output IDs, require
unique `oredig-{work_id}` identifiers, and account for all 213 historical target
works or explain changes in current membership. Compare descriptive fields
against earlier outputs if those are recovered. Distinguish source values from
configured defaults: the Oregon bounding box and default spatial coverage are
collection-level assumptions, not item-level georeferencing. Also distinguish
the new build date in provenance from the original JSON retrieval date.

The proposed production build should consume the validated IIIF companion
inventory before writing distribution CSVs. That integration is not implemented
by this document. Keep shared parsing and reconciliation in `utils/` and preserve
the `BaseHarvester` template-method pipeline when implementing it.

## What remains to make this operational

1. Recover the original JSON snapshot, download manifest, and linked-label cache.
2. Have the Oregon team confirm the appropriate OAI set and investigate the 500s.
3. Arrange machine access to collection search, work JSON, and manifests; the
   observed HTTP-200 bot challenges prevent a verified unattended harvest today.
   An allowlist or team-supplied collection export would also support reproducible
   acquisition. Record that export's scope and acquisition date.
4. Implement and verify catalog enumeration, cache/OAI reconciliation, and the
   IIIF companion inventory against representative real records, then check all
   collection members before publishing the final instructions as a tested runbook.

Retain each complete run's collection responses, OAI XML, work JSON, manifests,
inventories, exception report, exact YAML, code revision, checksums, and output
CSVs. These artifacts make the selection and transformation reviewable without
the original browser extension or a repeat visit to the live service.

## Batch place names and approximate estuary boxes

The completed collection export is `inputs/oregon-maps-all.csv` (213 records).
Cached GeoNames results are in `outputs/oregon-maps-geonames-lookup.csv` and
`inputs/geonames-cache/`. The place-name step updates 49 records, removes approved
publication-place URIs from four records, retains Washington alongside Oregon
on the two Rand McNally pocket-map records that cover both states, and leaves the mismatched Rogue River
town URI for review. It changes no boxes:

```sh
uv run python scripts/oregon_place_names.py
```

For batch boxes, the direct Oregon GIS host was unavailable. The working source
is the hosted [West Coast Estuaries layer](https://services2.arcgis.com/Uq9r85Potqm3MfRV/ArcGIS/rest/services/biosds2872_fpu/FeatureServer/0),
which represents simplified current and historical tidal-wetland extents. The
16 selected estuaries have `Data_Source=OCMP`. These are approximate place extents,
not verified historical map footprints.

```sh
uv run python scripts/download_oregon_estuary_extents.py
uv run python scripts/oregon_estuary_boxes.py
```

The downloader saves source metadata, feature IDs, attributes, and server-calculated
WGS84 extents in `inputs/oregon-estuary-extents/`. Its manifest records request URLs,
retrieval times, and checksums. It reuses verified cached responses and waits when
the server returns a rate limit, including errors inside HTTP-200 JSON responses.
The build checks snapshot completeness, source identity, coordinates, and hashes
before writing output.

An explicit crosswalk connects GeoNames IDs to PMEP estuary IDs and names. It
does not use fuzzy title matching. A river watershed is not treated as its
estuary, and the incorrect Rogue River town URI is excluded. Boxes are rounded
outward to three decimals, so rounding does not cut off the source extent.
Geometry is regenerated as an envelope; Centroid uses the box midpoint in
latitude,longitude order. Other metadata, including Georeferenced, is retained.

The resulting `outputs/oregon-maps-place-names-and-boxes.csv` contains all 213
records, with 28 boxes updated and 185 boxes retained from the place-name
output. Rectangular polygons on the retained boxes are converted to envelopes
using their stored bounding-box coordinates; their boxes and centroids are
unchanged. `outputs/oregon-maps-boxes-review.csv` records old and new spatial fields,
the source estuary and feature IDs, retrieval date, snapshot checksum, and the
approximation note. Review the report before importing; exact map extents remain
future work for the source institution.
