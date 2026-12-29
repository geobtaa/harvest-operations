# Aligning the harvesters

Part of the [improvement plan](../improvement-plan.md).

## Current status

`AGENTS.md` says harvester classes should contain only the template methods. Other
functions belong in `utils/` or at the end of the file.

| Harvester | Follows the template? | What to change |
| --- | --- | --- |
| ArcGIS | Yes | Done: uses the shared upload and report code |
| CKAN | Yes | Done: uses the shared report code |
| Socrata | Yes | Done: uses the shared report code |
| uMedia | Yes | Done: added to the harvester list |
| PGC | Yes | Done: in the harvester list, with a page |
| OGM Wisconsin | Mostly | Default values are set in the wrong step |
| PASDA | Partly | Most template steps are empty; the work happens in `write_outputs` |
| Standalone websites | Partly | A link checker, not a harvester; document it as an exception |
| HDX | Yes | Done on 2026-12-28 |
| OGM Aardvark | Yes | Done on 2026-12-28 |
| Hyrax | Yes | Methods moved on 2026-12-28; still in use for Oregon Digital, which has a page |
| Chicago Luna | Yes | Done on 2026-12-28 |
| OAI | Yes | Done on 2026-12-28; used for several sites |

ISGS and PASDA Portal are not listed because they are being
[deprecated](#deprecated-harvesters).

## Work to do

### 1. Share the copied code

**Status:** Done on 2026-12-28.

- **Registry and uploads.** 19 ArcGIS functions are copies, or near copies, of
  functions in `utils/registry_uploads.py` and `utils/harvester_helpers.py`.
  Switch ArcGIS to the shared versions. Do this before fixing the upload bugs, so
  each fix is made once.
- **Harvest reports.** ArcGIS, CKAN, and Socrata each have their own copy of the
  report code. Combine them in a new `utils/harvest_reports.py`.

### 2. Use one path to run a harvest

**Status:** Done on 2026-12-28 for the seven harvests that had copies in `main.py`. They
now use `/jobs/{job_id}/stream`, which runs `scripts/run_harvest.py`. Small samples from
real portals gave identical files through the old and new routes.

`main.py` repeats the pipeline steps for each harvester instead of calling
`harvest_pipeline()`. A change to the pipeline has to be made in every copy.

Add progress messages to `harvest_pipeline()`, then replace the separate routes
with one, such as `/jobs/{job_id}/stream`. Each source's special options, such as
the ArcGIS test run and the uMedia date, become settings passed to that route.

### 3. Move the extra methods

Move them out of the class, one harvester per pull request, from smallest to
largest: HDX, OGM Aardvark, Hyrax, Chicago Luna, OAI. Compare the output
files before and after each move; they should match.

**Status:** HDX was done on 2026-12-28. A run on the real HDX download (14,568 records)
gave identical files before and after.

OGM Aardvark was done on 2026-12-28. Runs on the Texas, Wisconsin-Milwaukee, Cornell,
and Princeton repositories gave identical results before and after, in every mode.

Hyrax was done on 2026-12-28. The saved Oregon Digital records and 600 made-up records
gave identical results before and after.

Chicago Luna was done on 2026-12-28. Its saved data was not on this computer, so 8,300
made-up records were used, many with real map titles. The results were identical before
and after.

OAI was done on 2026-12-28. The saved Maryland, Michigan, and Minnesota (UDC) records
and about 5,200 made-up records gave identical results before and after. The made-up
records covered Iowa, Washington, and settings that no current site uses.

### 4. Keep them aligned

**Status:** Added on 2026-12-28 as `tests/test_harvester_template.py`. It fails if a
harvester class has a method outside the template.

## Deprecated harvesters

**Status:** Done on 2026-12-28. See
[harvesters/deprecated/README.md](../../harvesters/deprecated/README.md). Their pages
were moved there too, not deleted. One harvest record, `harvest_02a-01` (Illinois
Geospatial Data Clearinghouse), still uses the `py_isgs` workflow. It stays on the
task lists, but without a link to a harvester page.

ISGS and PASDA Portal are kept for reference but will no longer run from the
dashboard. The PASDA metadata directory harvester (`harvesters/pasda.py`) is the
active one and stays where it is.

1. Move `isgs.py` and `pasda_portal.py` to `harvesters/deprecated/`, with a short
   README saying when and why each was retired and how to bring it back.
2. Move their settings, `config/isgs.yaml` and `config/pasda-portal.yaml`, to
   `config/deprecated/`. Leave `config/isgs_openindexmap.json` in place; the
   OpenIndexMaps script uses it.
3. Remove their pages, their routes in `main.py`, and their entries in
   `routers/jobs.py`.
4. Point the dashboard's PASDA link to `pasda-metadata.html`. It currently opens
   the portal page. The S3 controls are already on both pages, so none are lost.
5. Remove the dashboard's ISGS link, and check whether any harvest record still
   uses the `py_isgs` workflow.
6. Change the default source in `scripts/build_uploads.py`, which is `isgs`.
7. Update the tests. Keep the PASDA Portal parsing test, pointed at the new folder.

`utils/creator_match.py` and `utils/title_formatter.py` are used only by PASDA
Portal. Keep them, with a note saying so.

## Later: the largest files

| File | Lines | Suggested split |
| --- | --- | --- |
| `dashboard/harvest_task_dashboard.py` | 418 | Done. See the [task dashboard plan](task-dashboard.md) |
| `harvesters/pasda.py` | 4,632 | XML parsing, file matching, and registry |
| `curation/src/curation/mncommons_curation_pipeline.py` | 2,419 | Leave as is. Most of its steps differ from the other pipelines |
| `curation/src/curation/arcgis_curation_pipeline.py` | 1,579 | Done. The shared steps have their own file |

The steps that the ArcGIS, CKAN, and Socrata curation pipelines share are in
`curation/src/curation/shared_steps.py`. Each pipeline file keeps only what is
specific to its source. *Done 2026-12-29.*
