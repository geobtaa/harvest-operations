# Refreshing the dashboard

Part of the [improvement plan](../improvement-plan.md).

This is based on the page code. The pages were not reviewed in a browser.

## What is there now

- There are 19 HTML pages, each with its own styles and scripts.
- 10 harvester pages have no link back to the dashboard.
- The ArcGIS, CKAN, and Socrata curation pages are 1,211 lines each and differ by
  about 13 lines.
- Harvesters report progress in different ways, and some hide errors.

## Proposed home page

Keep the four-step Triage workflow at the top, since it is the daily starting
point. Reorganize the rest into three groups:

| Group | Contents |
| --- | --- |
| **Harvest** | All harvesters in one list, with last run date and status |
| **Curate** | ArcGIS, CKAN, and Socrata curation pipelines |
| **Report** | Triage, To do, retrospective, institution lists, and past reports |

The curation pipelines are currently listed under "Other Harvesters," which makes
them hard to find.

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
   `static/run-job.js`. Start from the styles on the task dashboard page.
2. **Create one harvester page template.** Fill it in from each harvester's YAML
   file. A new harvester then gets a page without new HTML.
3. **Combine the three curation pages** into one, with the source as a setting.
   Combine their three route files the same way.
4. **Run jobs in the background** so other pages keep working, and allow only one
   run of the same harvester at a time.
5. **Add pages for terminal-only tasks:** PGC, Hyrax, and single-portal ArcGIS
   review.
6. **Restyle the "Portals needing review" list.** A simple version was added in
   step 1 to the ArcGIS, Socrata, and CKAN pages, each showing only its own
   portals. Standalone Websites is a separate process and does not use it.
7. **Update the README.** It still describes the old home page and a CSV upload
   step that no longer exists.

Step 2 can use Jinja2, a common Python page template tool. It is already installed
through another package but should be added to `pyproject.toml`.
