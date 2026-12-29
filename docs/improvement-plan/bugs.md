# Bugs and failing tests

Part of the [improvement plan](../improvement-plan.md).

"Reproduced" means the problem was triggered in a temporary folder or measured in
real output. "From reading" means the code shows it, but it was not triggered.

**Status:** Items 3 to 6 were fixed on 2026-12-28, and their descriptions below show
how things worked before. Items 1 and 2 are **on hold** and still happen.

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

**On hold (2026-12-28):** A fix was built that holds these records until a person
decides. It was judged too complex, and GBL Admin may be a better place for it. GBL
Admin is about to change, so this will be revisited then.

The working version is on the `unpublishing-review` branch. Its rules are in the
`registry/README.md` file on that branch.

**Until then:** check the harvest report for errors and large "Unpublished Records"
counts before uploading. If a site was only down, do not upload that run's files. Restore
that harvester's two registry files with Git, and harvest again when the site is back.

In the 25 ArcGIS reports since April, 7 of the 8 outages that ended lasted one
harvest. Ten of the 11 sites failing now have failed at least 12 times in a row.

Where: `utils/registry_uploads.py`, `harvesters/arcgis.py`

### 2. A second run on the same day replaces the upload file

*Reproduced. ArcGIS, CKAN, and Socrata.*

The first run writes the upload file and updates the registry. A second run finds
no differences and writes an empty file with the same name. The first set of
changes is lost unless it was already uploaded.

**On hold (2026-12-28):** The `unpublishing-review` branch adds a run number instead
of replacing the file. Until then, upload or rename the first files before running the
same harvester again that day.

Where: `utils/registry_uploads.py`, `harvesters/arcgis.py`

### 3. An ArcGIS test run overwrites that day's real files

*Reproduced.*

The December 11 fix stopped test runs from changing the registry. A test run still
writes to the same dated output and report files as a full harvest.

**Fix:** Give test files their own prefix, as `scripts/run_arcgis_review.py`
already does.

Where: `scripts/run_harvest.py`, `arcgis_test_run_config`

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

**Fix:** Compare all three against the registry. *Done.*

## Fix with the dashboard work

- **The dashboard freezes during some jobs.** *Reproduced.* Jobs started through
  `/jobs/{id}/run`, including Triage and Reports, block every other page until
  they finish. Several harvest pages did the same while waiting on a slow site;
  *all were fixed 2026-12-28.*
- **Errors are hidden.** *From reading.* If an ArcGIS, CKAN, or HDX harvest
  crashes, the page says only "Stream closed." *Fixed 2026-12-28.*
- **PGC and uMedia cannot run through the shared job route.** *Reproduced.*
  Neither is in the harvester list in `routers/jobs.py`. uMedia has its own page;
  PGC works only from the terminal. *Both were added 2026-12-28, and PGC has
  a page.*
- **Logs can mix.** *From reading.* Running PASDA and the website link check
  together can send messages to the wrong page. *Fixed 2026-12-28.*

## Smaller items

- When a computer went to sleep during a Socrata harvest, every GeoJSON link it could
  not reach was treated as bad and removed from the registry. *Reported and fixed
  2026-12-28.* The same loss of connection while portals are being fetched can still
  report their records as unpublished; that waits for the GBL Admin changes.
- Socrata keywords lost their spaces the same way ArcGIS keywords did. *Fixed
  2026-12-28.*
- A second harvest on the same day replaces that day's report, so its "new" and
  "unpublished" counts cover only the second run. *From reading. On hold with item 2.*
- If the HDX download file was missing, the harvester wrote an empty output and could
  list every record to unpublish. Chicago Luna and the two OpenGeoMetadata harvesters
  also handled missing local files badly. *Reproduced and fixed 2026-12-28: they stop
  and say what is missing.*
- `scripts/build_uploads.py` stops the whole program on some errors. When the
  dashboard calls it, that could stop the server. *Fixed 2026-12-29. Harvests already ran
  separately from the server by then, but the page hid the reason for the error. It now
  shows it.*
- A creator-name pattern in `arcgis_clean_creator_values` can never match. It is
  harmless and can be removed. *Removed 2026-12-29.*
- **Open:** `registry/pasda_normalized_registry.jsonl` is about 68 MB. GitHub rejects
  files over 100 MB, so it needs a smaller format before it grows much more. Plan to do
  this with the PASDA refactor.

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
