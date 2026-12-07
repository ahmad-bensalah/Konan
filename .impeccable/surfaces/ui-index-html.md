---
version: 1
slug: "ui-index-html"
primary_target: "ui/index.html"
related_targets: ["ui/style.css","ui/app.js"]
---

# Konan web UI

Scope: the whole web app in `ui/` (Copilot with graph panel, Unified map, Integrations, Executions, dialogs). Visitor mode: Operate.

Audience and job: data engineers debugging a broken pipeline or dashboard, or checking impact before a change. Primary screen: Copilot plus graph. Constraints: plain HTML/CSS/JS, English and French, light and dark themes, element IDs used by app.js and assets/src/screenshots.py, detective logo, platform colors (Airflow indigo, Spark amber, dbt teal).

User complaints about the old UI: generic SaaS look (teal accent, rounded cards, pill chips) and the "Connected" pill in the header.

## Direction contract

THESIS: Lineage is a route. Every answer and every graph is drawn as a transit diagram: one line per platform, a station per node, an interchange ring where a dataset crosses platforms. Refuses the category default of rounded node cards joined by grey bezier curves on a neutral canvas with a teal accent.

OWN-WORLD: Midnight enamel rail (#0B1230) as the shell in both themes; porcelain ground (#F4F4F0) in light, deep enamel (#0E1736) in dark. Line inks: Airflow indigo, Spark amber, dbt teal; scarlet (#E21D2D) only for broken, failed, PII and the active tab. Overpass for UI, Overpass Mono for codes, times and IDs. Square corners, 2px rules in enamel, thick round-capped lines bent only at 45 and 90 degrees, station ticks and interchange rings.

STORY: The engineer asks a question, reads a short answer, sees the path as a line of stops with the broken stop marked, and the same path drawn as a route on the right. Integrations read as line status; executions read as a service board.

FIRST VIEWPORT: Enamel rail 56px: logo and name, tabs with scarlet underline on the active one, then line status for Airflow, Spark and dbt as colored line swatches with counts (replaces the Connected pill), project button, map, theme. Below: thread column left (560px, white in light), graph panel right taking the rest. Empty state: line-status legend plus suggested questions as a list of stops, not a centered hero with cards. Composer pinned at the bottom of the thread.

FORM: Midnight Transit Diagram (catalog challenger, won its round), chosen over the assigned candidate 4 (flight strips). seed:78935b29b48a525a. Signature move: lineage graphs rendered as transit diagrams with orthogonal and 45-degree routing, station ticks, interchange rings at cross-platform nodes, and a scarlet suspended station for failures.

FINISH: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance
