# Refreshing the live dashboard and Collection Cycles

Part of the [improvement plan](../improvement-plan.md).

**Status:** Started on 2026-12-29. The Edit Collection Cycles page is built. The redesign
of the live pages is next.

This covers the public GitHub Pages site: its homepage and its Collection Cycles page
(`/priorities/`). The local dashboard shows the same Collection Cycles page.

## What is there now

- Several boxes stack a small capitals label on top of a heading, such as "Current
  collection focus" above "Collection Cycles — Q3-Q4 2026".
- The site has its own styles, so it does not match the local dashboard.
- The homepage opens with notes about how the site is published, which most visitors
  do not need.
- `dashboard/collection_cycles.json` holds one cycle and is edited by hand. Adding the
  next cycle would mean overwriting the current one.

## New design

Use the local dashboard's look: compact boxes with colored headings.

**Homepage**

- A short header with the title and the date it was last updated.
- A Collection Cycles strip like the local one: the current cycle, its focus areas, and
  their statuses. The next cycle appears below it once it has been added.
- Three colored boxes for Triage, Reports, and Lists, each with one heading.
- Publishing notes move to the README.

**Collection Cycles page**

- One heading per box. The small capitals labels and "Focus area 1" numbering go away.
- The status sits beside each heading, and the dates sit below it.
- Finished items show a check mark.
- The current cycle comes first, then the next one, then past cycles, folded closed.

Page addresses stay the same.

## Adding the next cycle

Add an **Edit Collection Cycles** page to the local dashboard:

1. Choose **Add the next cycle**. The title and dates are filled in, such as
   January-June 2027.
2. Choose any unfinished focus areas to carry over from the current cycle.
3. Add focus areas, each with a goal, dates, a status, and a list of items. A focus area
   can also have smaller parts, such as Cohort 2 and Cohort 3.
4. Save, look at the preview, then commit and push with GitHub Desktop. The live site
   updates after the push reaches `main`.

The same page is used during a cycle to check off items and change statuses.

Each cycle has a start and end date, which decide whether it shows as current, next, or
past. The live site only updates when something is pushed, so a new cycle becomes
"current" at the first push after it starts.

## Work to do

1. **Let the file hold several cycles.** Add start and end dates, and keep the current
   cycle's text as it is. *Done 2026-12-29.*
2. **Build the Edit Collection Cycles page**, then use it to add January-June 2027. *The page
   was built on 2026-12-29. The new cycle has not been added yet.*
3. **Redesign the Collection Cycles page.**
4. **Redesign the live homepage** and the pages that list past harvest reports.
5. **Update the publishing workflow** so that changes to the shared styles and templates
   also republish the site.
