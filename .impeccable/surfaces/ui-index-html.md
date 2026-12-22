---
version: 1
slug: "ui-index-html"
primary_target: "ui/index.html"
related_targets: ["ui/style.css","ui/app.js"]
---

# Konan web UI

Scope: the whole web app in `ui/` (Copilot with graph panel, Unified map, Integrations, Executions, dialogs). Visitor mode: Operate.

Audience and job: data engineers debugging a broken pipeline or dashboard, or checking impact before a change. The README screenshots are read first by recruiters and supervisors, who should see a polished, credible product. Constraints: plain HTML/CSS/JS, English and French, light and dark themes, element IDs used by app.js and assets/src/screenshots.py, detective logo and name, platform colors (Airflow indigo, Spark amber, dbt teal).

User verdict on the previous build: the metro-map theme was rejected ("very bad looking"). Do not bring back lines, stations, interchanges or "in service" wording.

## Direction contract

THESIS: A hands-on engineering lesson sheet, the look the user pinned. Lineage is explained like a system-design walkthrough: outlined boxes, ink wires, pastel tiles and small facts. Refuses both the rejected transit map and the grey observability console.

OWN-WORLD: Warm paper ground (#F4EBE0) with lighter sheets and cards (#F8F0E6), ink #1D1B18, 0.8px ink outlines, 8-12px radii, hard 1.5px x 2.5px ink drop shadow on primary buttons and graph nodes. Pastel fills: green #CFE3B2 for the primary action, and platform tints for Airflow indigo, Spark amber and dbt teal, each with its saturated colour as a stripe. JetBrains Mono for all text, 800 weight titles with slight negative tracking. Dark theme: near-black #0B0C11 with the same structure.

STORY: The engineer sees the project and its three platforms as stat tiles, picks or types a question, reads a short answer, and sees the path as outlined boxes joined by ink wires, with the broken node in rust red. Integrations read as platform cards, executions as a clean table.

FIRST VIEWPORT: Paper top bar with logo and "Konan" wordmark with a green highlighter mark, tabs, project select, map and theme buttons. Centre column: 30px mono title, a row of pill tags (project, adapter, AI), a row of HUD tiles (DAGs, Spark apps, dbt models, datasets, columns, links, PII, failed runs), platform cards, numbered example questions with category tags, composer pinned at the bottom with a green pop send button.

FORM: Pinned by the user, no roll. seed: none (pinned) "use this theme https://designed-to-scale.vercel.app/". Signature move: the lineage graph drawn as the site's outlined, shadowed boxes on a faint grid, joined by ink wires with arrowheads.

FINISH: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance
