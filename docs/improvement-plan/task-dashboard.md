# Simplifying the task dashboard

Part of the [improvement plan](../improvement-plan.md).

The task dashboard builds Triage, the harvest reports, and the record lists. All of
it is in one file, `dashboard/harvest_task_dashboard.py`, which had 5,083 lines when
this work started.

## What makes it hard to change

- **Every page is described twice:** once for saving it as a file, and once for
  showing it on screen.
- **Every button builds all nine pages,** then keeps only the ones it needs.
- **Five page builders each have their own copy of the styles,** about 290 lines in
  all.
- **Some pages have no links to them:** the old full dashboard, the "due only" page,
  and the "records" page.
- **Unused code was left behind,** mostly from when reports were only for ArcGIS.

## Steps

Each step is one commit.

| Step | What changes | Visible change? | Status |
| --- | --- | --- | --- |
| 1 | Remove unused code | None | Done 2026-12-29 |
| 2 | Retire the pages with no links | Those pages go away | Done 2026-12-29 |
| 3 | Describe each page once, and have each button build only its own pages | None | Done 2026-12-29 |
| 4 | Use one template and one set of styles, matching the rest of the dashboard | Pages look different | Done 2026-12-29 |
| 5 | Split what is left into smaller files | None | Done 2026-12-29 |

### Step 2: what was retired

No one used these files in `reports/`, so they are no longer made. Older versions stay
in the Git history.

- `harvest-task-dashboard.html`, the old full dashboard
- `harvest-task-dashboard-due.html`, which was also on the public site at `latest/due/`
- `harvest-task-dashboard-records.html`
- `harvest-task-dashboard.csv`

The workflow run queue and the single combined rows for ArcGIS, Socrata, and CKAN only
appeared in those files, so that code is gone too.

### Step 3: where pages are described

`PAGES` in `dashboard/harvest_task_dashboard.py` lists every page with its title, the
button that saves it, and its file name. Saving a page and showing it on screen now use
the same code. File names are no longer in the settings files.

### Step 4: how the new pages are built

- `templates/saved_page.html` is the shared layout, and each page has its own template,
  such as `templates/triage.html`.
- `static/task-pages.css` has the extra styles. Each saved page carries a copy of its
  styles, because it is also published on the public site.
- `dashboard/triage_page.py` and `dashboard/todo_page.py` work out what those pages show.
  Both use `dashboard/record_details.py`.
- `dashboard/list_pages.py` does the same for Institutions, Map collections, and
  Websites, which share `templates/list.html`.
- `dashboard/retrospective_page.py` does the same for the Retrospective.
- `dashboard/harvest_report_page.py` does the same for the ArcGIS, Socrata, and CKAN
  reports, and for the page that lists them by date.

### Step 5: the smaller files

All of these are in `dashboard/`. `harvest_task_dashboard.py` now only decides what each
button does.

| File | What it does |
| --- | --- |
| `records.py` | Reads the GBL Admin files, and works out names, codes, institutions, and links |
| `provenance.py` | Reads the dated notes in Provenance |
| `due_dates.py` | Decides what is due, including the `queue:` and `due:` tags |
| `github_issues.py` | Finds existing issues, and fills in new ones |
| `geoportal_counts.py` | Looks up how many items the Geoportal has for each code |
| `saved_reports.py` | Finds and reads the saved harvest reports and link checks |

The files that end in `_page.py` or `_pages.py` work out what each page shows.

## Preparing for the harvester refactor

- **Replacing GBL Admin:** The task dashboard's reading of the GBL Admin files is all in
  `dashboard/records.py`. Switching to the new tool's API should mostly mean changing
  that file, for the task dashboard.
- **The `queue:` and `due:` tags:** Move these rules without redesigning them, because
  the new tool may replace them.

## Checking each step

Build every page from the real records before and after the change, then compare
them. Steps 1, 3, and 5 should produce identical pages. In step 2, the remaining pages
should be identical.
