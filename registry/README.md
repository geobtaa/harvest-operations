# Harvest Registries

This folder is for compact, Git-trackable harvest state that helps rerun large
harvests without syncing bulky `inputs/` caches or dated `outputs/` files.

PASDA writes these files here by default:

- `pasda_metadata_registry.csv`
- `pasda_normalized_registry.jsonl`

The raw PASDA XML cache remains local in `inputs/pasda/metadata_xml/`.

### PASDA Spatial Coverage

PASDA output uses county labels from `reference_data/spatial_counties.csv`,
such as `Pennsylvania--Chester County|Pennsylvania`. In addition to matching
place keywords, it recognizes Creator values beginning with a known Pennsylvania
county name followed by `County`, including county departments and commissions.
Semicolon- and pipe-separated Creators are checked independently. Unqualified
county organizations use PASDA's Pennsylvania context; explicit other-state
context prevents that inference. Incidental mentions such as `Created for
Chester County` do not establish a county Creator.

Existing place keywords are retained, with matched counties normalized and
duplicate values removed. Creator strings and source XMLs are preserved.
For example, `Chester County Planning Commission` with no place keywords
produces `Pennsylvania--Chester County|Pennsylvania`.

The metadata registry saves the last exported `spatial_coverage` value. Spatial
Coverage changes appear in the changed-record upload CSV even when the XML hash
is unchanged. Older registries are migrated using the previous keyword-only
value as the baseline; unchanged XMLs continue to be reused. Once an updated
value is recorded, subsequent identical runs do not emit it again.

### PASDA titles

For a title beginning with a single recognized Pennsylvania county, the county
prefix moves into a bracketed reference label after the theme. For example,
`Adams County - Agriculture Security Areas {2026-10}` becomes
`Agriculture Security Areas [Pennsylvania--Adams County] {2026-10}`.
Generic titles can use a single county inferred from Creator or place keywords.
Existing brace suffixes stay after the place. The original title is retained
in Alternative Title.

Other-state county prefixes, titles naming multiple counties, and county-only
titles are left to the existing county title rules.

Valid eight-digit dates (`YYYYMMDD`) are normalized to `YYYY-MM-DD`. A single
leading or trailing full date moves into a brace suffix after the place label.
For example, `Allegheny County Parcels 20261109` becomes
`Parcels [Pennsylvania--Allegheny County] {2026-11-09}`. An explicit full date
in the brace suffix takes precedence over an inferred series metadata/publication date.
Original titles remain available in Alternative Title.

Calendar validation recognizes leap days and rejects impossible dates such as
`20260230`. Longer numeric identifiers are left intact. Multiple-date ranges
and dates embedded in prose are normalized without rearranging that text.
Existing six-digit year-month formatting remains unchanged.

The metadata registry stores `aardvark_title` alongside `spatial_coverage`, so
title-only changes are included in changed-record uploads even when the XML
hash matches. For older registries, the previous title rules and current series
context supply the baseline for county title improvements. Subsequent identical
runs do not emit the same title updates again.

### Reprocessing an existing PASDA upload batch offline

To apply the current title and place rules to a saved new/changed upload batch:

```sh
uv run python -m scripts.reprocess_pasda --harvest-date 2026-11-18
```

This processes only IDs in that date's existing `pasda_aardvark_new.csv` and
`pasda_aardvark_changed.csv`. It uses the normalized and metadata registries,
checks that the selected records belong to the requested harvest date and have
matching source hashes, and uses the complete saved snapshot for series dates.
It does not fetch XMLs, crawl link inventories, access S3, or update registries.

Regenerated CSVs go under `outputs/pasda/reprocessed/2026-11-18/upload/` by
default; `--output-dir` selects a different, separate destination. Only Title,
Alternative Title, and Spatial Coverage are recalculated. All other exported
fields, column order, IDs, and record membership are preserved. Existing
distribution CSVs are copied byte for byte because metadata display changes do
not change their links. The original upload batch remains in place.

The adjacent `reports/` folder contains a before/after review CSV and a JSON
summary with row counts and output paths. Missing source metadata, a registry
hash mismatch, or a mismatched snapshot date stops processing before output
files are written. If the registries have since advanced to another harvest,
use saved copies of the matching registries via `--config`.

### Comparing PASDA XMLs with S3

From the repository root, run:

```sh
uv sync
uv run python -m scripts.compare_pasda_s3 --config config/pasda.yaml
```

This read-only command compares the saved metadata registry's SHA-256 hashes
with the configured S3 destinations, without harvesting PASDA or uploading files.
It works when the local XML cache is missing. It reflects the last harvest;
run a fresh harvest first if you need to detect newer changes on PASDA.

Configure `s3_destinations` in `config/pasda.yaml` with a bucket and prefix for
each destination. The initial destination matches the existing public XML URLs.
Set `s3_profile` to use a named AWS profile, or leave it unset to use the normal
AWS credential chain. Credentials stay outside the YAML file. The comparison
needs `s3:GetObject`; `s3:ListBucket` allows missing objects to be distinguished
from access-denied responses. Encrypted objects may require KMS read permission.

The report is `outputs/pasda/reports/pasda_s3_comparison.csv`. Each source XML
has one row per destination: `missing`/`upload`, `identical`/`skip`,
`changed`/`replace`, or `error`/`review`. These actions are recommendations only.
Access errors are never classified as missing files. Objects unrelated to the
source registry are not listed or marked for deletion.

The first comparison reads existing S3 objects to calculate SHA-256 hashes.
Subsequent comparisons check object headers and reuse a local fingerprint cache
when ETag, version, size, and modification time match. ETags are used as change
identifiers, not content hashes. Losing this cache requires reading S3 objects
again; it does not cause uploads. The cache path is configurable with
`s3_fingerprint_cache`. It is currently local; a shared S3 manifest is not yet
implemented.

To also produce the report during harvesting, set `s3_compare_enabled: true`.
This compares only records selected for that run (including registry reuse),
so a sampled harvest produces a sampled S3 report. The standalone command
compares the entire saved registry. Normal harvesting defaults to leaving the
S3 comparison disabled.

### Uploading PASDA XMLs to S3

The uploader selects `missing` and `changed` rows from the comparison CSV. Run
from the repository root, using your local AWS profile (no credentials in Git):

```sh
export AWS_PROFILE=your-profile
aws sso login --profile "$AWS_PROFILE"

# Preview; does not write to S3.
uv run python -m scripts.upload_pasda_s3

# Upload missing XMLs only; changed XMLs are skipped.
uv run python -m scripts.upload_pasda_s3 --apply

# Preview replacements too, after reviewing the changed XMLs.
uv run python -m scripts.upload_pasda_s3 --include-changed

# Upload missing XMLs and replace reviewed, changed XMLs.
uv run python -m scripts.upload_pasda_s3 --apply --include-changed
```

If `s3_profile` is explicitly set in YAML, it takes precedence over `AWS_PROFILE`.
The uploader defaults to `outputs/pasda/reports/pasda_s3_comparison.csv`; use
`--report` or `--config` to choose other inputs. It does not run a harvest or
download missing local XMLs. If a needed XML is absent from the configured
`cache_dir`, or differs from the report's source hash, the row records an error.
Refresh the local XML and comparison report before retrying.

Each candidate's destination must match the configured bucket/prefix and XML
filename. The uploader rechecks S3 contents directly, without trusting the
fingerprint cache. Identical objects are skipped, including files uploaded by
an earlier attempt. Replacements require `--include-changed` and the S3 content
hash recorded in the comparison report. If that content changed again, refresh
and review the comparison first. Conditional PUT requests also prevent writes
when an object appears or changes between the check and the upload.

Uploads include an S3 SHA-256 checksum, `application/xml` content type, and
`sha256`/`source-system` object metadata. The script reads each object back to
verify its contents before reporting success. It uses the bucket's default
encryption and access settings; replacements do not copy custom metadata,
tags, or object ACLs from the previous object. Review those settings before
using replacements if your workflow depends on them. No objects are deleted.
In addition to comparison permissions, uploads need `s3:PutObject`, and KMS
permissions if required by the bucket's encryption configuration.

Preview results go to `outputs/pasda/reports/pasda_s3_upload_preview.csv`;
actual upload results go to `outputs/pasda/reports/pasda_s3_upload_results.csv`.
Each row is flushed as it completes. Results distinguish uploaded, replaced,
skipped identical, skipped changed, preview actions, and errors. The command
exits with status 1 if any selected row fails. Other rows continue processing;
rerun the same command to retry, automatically skipping verified identical
files. A verification error can mean the write succeeded but its read-back
failed, so inspect that row before assuming nothing was uploaded.

After uploading, rerun `python -m scripts.compare_pasda_s3` to refresh the full
comparison and fingerprint cache. The uploader leaves the input comparison
report unchanged.

### PASDA dashboard workflow

The S3 controls are on `/static/pasda-metadata.html`.
Use that page, the Metadata Directory Harvester, for the XML harvest too. On
subsequent runs:

1. Run the XML harvest and wait for it to finish.
2. Enter your local AWS profile in the S3 panel. The browser remembers the
   profile name; it is passed to that run without modifying the YAML file.
3. Click **Compare with S3**, then review the counts and comparison CSV.
4. Click **Preview uploads**, then **Upload missing XMLs**.
5. Compare again to refresh the inventory and confirm the results.

To replace changed XMLs, review the comparison CSV, select **Include replacements
for changed XMLs**, and preview before uploading. The checkbox starts unchecked.
The panel shows report timestamps, downloadable CSVs, and a live operation log.
Failures appear as failures rather than successful completion. Comparison and
upload operations are serialized across dashboard requests. Keep the page open
during a run; a disconnected request stops its child process. Uploads already
completed remain in S3 and are skipped when the command is retried.

The FastAPI process must run on the computer where the AWS profile and XML
cache exist. If an SSO session expires, renew it in a terminal on that computer
with `aws sso login --profile YOUR_PROFILE`, then retry from the dashboard.
You do not need to put credentials or your profile name in Git. Dashboard
profile selection overrides a profile configured in YAML for that run only.

ArcGIS uses these compact registries as the previous-run state for upload deltas:

- `arcgis_primary_registry.csv`
- `arcgis_distributions_registry.csv`

The ArcGIS harvester reads these files before building upload CSVs, then updates
them from the current full local outputs. The registries are current snapshots,
not history tables: records and distribution rows missing from the current
harvest are pruned after upload deltas are written. `Date Accessioned` is
preserved from the existing primary registry.

CKAN follows the same current-snapshot registry model:

- `ckan_primary_registry.csv`
- `ckan_distributions_registry.csv`

The CKAN registries are initialized from the 2026-06-30 dated outputs. Each
subsequent CKAN harvest compares its full outputs with these snapshots to
produce new and retired primary records and added/deleted distribution rows,
then replaces the snapshots while preserving `Date Accessioned`.

Socrata also uses current-snapshot registries:

- `socrata_primary_registry.csv`
- `socrata_distributions_registry.csv`

The Socrata registries are initialized from the 2026-07-05 primary and
distribution outputs. Subsequent runs produce new and retired primary records
and added/deleted distribution rows before updating the snapshots while
preserving `Date Accessioned`.

## When a portal's records go missing

ArcGIS, CKAN, and Socrata harvests follow the same rules:

| Situation | What happens |
| --- | --- |
| A portal cannot be reached, or fails partway through | Its records stay published and stay in the registry. `Last Harvested` is not updated. |
| It fails 3 harvests in a row, and the first failure was at least 30 days ago | The same, and it is listed under **Portals needing review** on that harvester's page. |
| It responds with at least 25% fewer records than the registry has | New records are added. The missing ones stay published, and it is listed for review. |
| It has records in the registry but is not in the harvest list | Its records stay published, and it is listed for review. |

A successful harvest resets the failure count. The count comes from the dated
reports in `reports/<source>/`, so commit those reports. Several runs on one day
count once, because they share one report.

The ArcGIS, Socrata, and CKAN pages each list their own portals. All three save their
choices in `portal_decisions.csv`, where the `Source` column names the harvester.
The Standalone Websites check is a separate process and does not use this file. Commit that file
so both computers use the same decisions.

- **Remind me in 30 days:** keep the records published and hide the portal from the
  review list for 30 days. Each harvest still tries it. If the problem is still there
  after 30 days, it is listed again. (Saved as `temporary` in the file.)
- **Update Endpoint URL:** harvest from a new address. See
  [Updating a portal's Endpoint URL](#updating-a-portals-endpoint-url). (Saved as
  `moved` in the file.)
- **Retired:** skip the portal and unpublish its records. Choose **Build upload for
  retired portals** to do this right away, or it happens at the next harvest.
- **Drop is correct:** unpublish the missing records at the next harvest. If the
  portal then returns far fewer records than were accepted, it is held again.

Removing a portal from the harvest list does not unpublish its records. Only
**Retired** unpublishes a whole portal. A retired portal stays retired, even if it is
still in the harvest list, until someone chooses **Undo**.

### Unpublishing retired portals without a harvest

1. Run the harvester, then review its portals and mark any as **Retired**.
2. Choose **Build upload for retired portals**. It appears when a retired portal still
   has records in the registry. No portals are contacted.
3. Upload `outputs/to_upload/YYYY-MM-DD_<source>_retired_upload.csv` to GBL Admin, after
   any earlier upload files from the same harvester.
4. Commit `portal_decisions.csv` and that harvester's two registry files.

Pull the latest changes first, and do not build the file while a harvest is running.
The records leave the registry as soon as the file is created, so later harvests will
not include them again. If the file is lost before it is uploaded, restore the two
registry files with Git and build it again.

If another portal also publishes one of the records, the next harvest adds it back.

### Updating a portal's Endpoint URL

Use this when a portal has a new address on the same platform. The Endpoint URL is the
data feed that the harvester reads, not the landing page. The app does not connect to
GBL Admin, so the new address gets there through the upload file.

| Step | Where the new address is | Status shown on the page |
| --- | --- | --- |
| 1. Choose **Update Endpoint URL** and enter the address | `portal_decisions.csv` | Waiting for a harvest |
| 2. Commit and push `portal_decisions.csv` | On GitHub, for the other computer to pull | Waiting for a harvest |
| 3. Run the harvest and commit its report | The portal's harvest record in the primary upload CSV | Ready to upload |
| 4. Upload that CSV | GBL Admin | Ready to upload |
| 5. Download the harvest records and run **Generate Workflow Inputs** | The harvest list | Already in your harvest list |

If the harvest cannot reach the new address, the page says so and the harvest record is
left out of the upload. If step 4 is missed, later uploads include the address again.

After step 5 on both computers, choose **Undo** to clear the entry. If you undo it
sooner, a computer with an older harvest list goes back to the old address.

If the landing page changed too, update the website record in GBL Admin by hand. If the
portal changed platforms, such as from Socrata to ArcGIS, it needs a harvest record for
the new platform instead. If its items have new IDs, they arrive as new records and the
old ones are unpublished, or held if the total drops by 25% or more.
