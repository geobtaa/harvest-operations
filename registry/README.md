# Harvest Registries

This folder is for compact, Git-trackable harvest state that helps rerun large
harvests without syncing bulky `inputs/` caches or dated `outputs/` files.

PASDA writes these files here by default:

- `pasda_metadata_registry.csv`
- `pasda_normalized_registry.jsonl`

The raw PASDA XML cache remains local in `inputs/pasda/metadata_xml/`.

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

Both `/static/pasda.html` and `/static/pasda-metadata.html` have S3 controls.
Use the Metadata Directory Harvester page for the XML harvest; the portal
harvester is a separate workflow. On subsequent runs:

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
