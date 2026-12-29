# Refreshing the dashboard

Part of the [improvement plan](../improvement-plan.md).

**Status:** The harvester pages were finished on 2026-12-28 (steps 1, 2, and 4 below, and
the PGC and Hyrax pages), and so was the home page. The
curation pages were combined and the OAI-PMH page was rebuilt on 2026-12-29. The page
for checking one ArcGIS portal followed, which finishes this step.

## What was there before

- There are 19 HTML pages, each with its own styles and scripts.
- 10 harvester pages have no link back to the dashboard.
- The ArcGIS, CKAN, and Socrata curation pages are 1,211 lines each and differ by
  about 13 lines.
- Harvesters report progress in different ways, and some hide errors.

## Home page

*Done 2026-12-28.* The list of harvesters is in `dashboard/harvester_list.py`.

The page has two columns, so the harvesters show without scrolling:

| Section | Contents |
| --- | --- |
| **Start here** (left) | The four Triage steps |
| **Reports and lists** (left) | Run Reports, Run Lists, and links to what they make |
| **Harvesters** (right) | Every harvester, with its last run date and any errors |
| **Data curation pipelines** (right) | ArcGIS, CKAN, and Socrata |

A second page, `/harvesters`, has results and harvest records. A result appears only for ArcGIS, Socrata,
CKAN, and Standalone Websites, because only they save shared reports.

## Proposed harvester page

Every harvester page would have the same parts in the same order:

1. Header with a link back to the dashboard
2. One or two sentences on what it harvests
3. What to do before running it, such as files to download
4. Options, if any
5. Run button
6. Progress log, ending in a clear "Completed" or "Failed" message
7. Links to the output files, with counts of new and unpublished records
8. What to do next, such as updating the harvest record

## Work to do

1. **Create shared styles and scripts.** Add one `static/dashboard.css` and one
   `static/run-job.js`. Start from the styles on the task dashboard page. *Done.*
2. **Create one harvester page template.** Fill it in from each harvester's YAML
   file. A new harvester then gets a page without new HTML. *Done. The text is in the
   `page:` section of each settings file, and old page addresses still work.*
3. **Combine the three curation pages** into one, with the source as a setting.
   Combine their three route files the same way. *Done. The job templates now all
   enter the filename prefix and download year once.*
4. **Run jobs in the background** so other pages keep working, and allow only one
   run of the same harvester at a time. *Done.*
5. **Add pages for terminal-only tasks:** PGC, Hyrax, and single-portal ArcGIS
   review. *Done. The review is now the Check an ArcGIS Portal page.*
6. **Update the README.** It still describes the old home page and a CSV upload
   step that no longer exists. *Done.*

Step 2 uses Jinja2, a common Python page template tool.
