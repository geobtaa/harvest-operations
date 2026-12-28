# Bugs and failing tests

Part of the [improvement plan](../improvement-plan.md).

"Reproduced" means the problem was triggered in a temporary folder or measured in
real output. "From reading" means the code shows it, but it was not triggered.

**Status:** Items 1 to 6 were fixed on 2026-12-28 and are waiting for review. The
descriptions below show how things worked before. The current rules are in
[registry/README.md](../../registry/README.md#when-a-portals-records-go-missing).

## Fix first: these affect uploads

### 1. A portal outage is treated as deleted records

*Reproduced in past reports. ArcGIS, CKAN, and Socrata.*

When a site fails to respond, the harvester skips it. The upload step then finds
that site's records missing, marks them "unpublished," and removes them from the
registry. The harvest record still gets a new "Last Harvested" date.

| Date | Site | What happened |
| --- | --- | --- |
| 2026-06-22 | Western Pennsylvania (CKAN) | Site error; 370 records reported as unpublished |
| 2026-09-24 | Western Pennsylvania (CKAN) | Failed partway; the committed registry dropped from 370 to 300 records for this site |
| 2026-10-29 | U.S. Fish and Wildlife (ArcGIS) | Bad response; 2,599 records reported as unpublished. The committed registry kept them, so this one appears to have been caught by hand |

**Fix (agreed 2026-12-28):** Hold the records, count the failures, and let a person
decide. An unreachable portal's records are never unpublished automatically.

| Situation | What happens |
| --- | --- |
| 1st or 2nd failure in a row | Records and registry rows stay as they are. "Last Harvested" is not updated. The report shows "Not reached." |
| 3rd failure in a row, at least 30 days after the first | Records are still held. The site is listed under "Portals needing review" on its harvester's page. |
| Site responds with at least 25% fewer records than last time | Nothing is unpublished for that site until someone reviews it. |
| Site has records but is missing from the harvest list (added 2026-12-28) | Records are held, and the site is listed for review. |

A site that fails partway through counts as a failure. A successful harvest resets
the count.

The review list shows the error, the date the site last worked, its record count,
and a link to open it. The reviewer then chooses:

- **Remind me in 30 days:** keep holding the records and ask again later.
- **Update Endpoint URL:** harvest from the new address. Records match up if the item IDs are the same.
  On a new platform they usually arrive as new records, and the old ones are retired.
- **Retired:** unpublish the site's records. This can be chosen at any time.
- **Drop is correct** (for a site with fewer records): accept the change.

Why these limits: in the 25 ArcGIS reports since April, 7 of the 8 outages that
ended lasted one harvest. Ten of the 11 sites failing now have failed at least 12
times in a row. The error message alone does not show which kind of failure it is.

Where: `utils/registry_uploads.py`, `harvesters/arcgis.py`

### 2. A second run on the same day replaces the upload file

*Reproduced. ArcGIS, CKAN, and Socrata.*

The first run writes the upload file and updates the registry. A second run finds
no differences and writes an empty file with the same name. The first set of
changes is lost unless it was already uploaded.

**Fix:** Do not overwrite an existing upload file; add a run number instead.
Longer term, add a "Mark as uploaded" button so the registry changes only after
the upload is done.

Where: `utils/registry_uploads.py`, `harvesters/arcgis.py`

### 3. An ArcGIS test run overwrites that day's real files

*Reproduced.*

The December 11 fix stopped test runs from changing the registry. A test run still
writes to the same dated output and report files as a full harvest.

**Fix:** Give test files their own prefix, as `scripts/run_arcgis_review.py`
already does.

Where: `main.py`, `run_arcgis_stream`

## Fix next: metadata quality

### 4. Themes ignore titles

*Reproduced. ArcGIS, CKAN, and Socrata. ISGS has the same problem but is being
deprecated.*

Themes are assigned before the Title field is filled in, so only keywords and
subjects are checked. In the October 29 ArcGIS output, 1,932 of the 8,904 records
without a theme would get one from the title.

**Fix:** Fill in the title first, or let the theme step use Alternative Title.
Upload files contain only new records, so already published records will need a
separate one-time update.

### 5. ArcGIS keywords lose their spaces

*Reproduced.*

"Inland Waters" becomes "InlandWaters." This also prevents multi-word keywords
from matching a theme. Only 14 of 21,049 rows with keywords still contain a space.

**Fix (agreed 2026-12-28):** Keep the spaces. As with themes, already published
records will need a separate one-time update.

Where: `harvesters/arcgis.py`, `arcgis_map_resource_fields`

### 6. CKAN and Socrata reports depend on whose computer is used

*From reading.*

These reports compare against the previous output file on the local computer.
ArcGIS compares against the shared registry. With two people harvesting, the
"new" and "unpublished" counts can be wrong.

**Fix:** Compare all three against the registry.

## Fix with the dashboard work

- **The dashboard freezes during some jobs.** *Reproduced.* Jobs started through
  `/jobs/{id}/run`, including Triage and Reports, block every other page until
  they finish. Several harvest pages do the same while waiting on a slow site.
- **Errors are hidden.** *From reading.* If an ArcGIS, CKAN, or HDX harvest
  crashes, the page says only "Stream closed."
- **PGC and uMedia cannot run through the shared job route.** *Reproduced.*
  Neither is in the harvester list in `routers/jobs.py`. uMedia has its own page;
  PGC works only from the terminal.
- **Logs can mix.** *From reading.* Running PASDA and the website link check
  together can send messages to the wrong page.

## Smaller items

- Socrata keywords lost their spaces the same way ArcGIS keywords did. *Fixed
  2026-12-28.*
- A second harvest on the same day replaces that day's report, so its "new" and
  "unpublished" counts cover only the second run. *From reading.*

- If the HDX download file is missing, the harvester writes an empty output and
  then fails with a confusing message. *Reproduced.*
- `scripts/build_uploads.py` stops the whole program on some errors. When the
  dashboard calls it, that could stop the server. *From reading.*
- A creator-name pattern in `arcgis_clean_creator_values` can never match. It is
  harmless and can be removed. *From reading.*
- `registry/pasda_normalized_registry.jsonl` is about 68 MB. GitHub rejects files
  over 100 MB, so it needs a smaller format before it grows much more.

## Failing tests

**Status:** Fixed on 2026-12-28.

| Tests | Cause | Fix |
| --- | --- | --- |
| 4 in `tests/test_static_admin_pages.py` | They expected links on the old home page, which now only redirects | They check the task dashboard instead, and that every page it links to exists |
| 2 in `curation/tests/test_embed_qgis_metadata.py` | The sample GeoPackage files were never committed | The tests create small samples. One also expected a License value that the sample keeps in Rights |
| 3 in `tests/test_run_arcgis_review.py` and 1 in `tests/test_pgc_harvester.py` | They passed only on computers with certain files in `inputs/` | They create small samples |

Each test file now has a category, and 25 low-value tests were removed or merged.
GitHub runs the main categories and `ruff` on every pull request, the curation tests
only when related code changes, and the one-off script tests never. The
[test guide](../tests.md) has the details. The 30 ruff issues are cleared.
