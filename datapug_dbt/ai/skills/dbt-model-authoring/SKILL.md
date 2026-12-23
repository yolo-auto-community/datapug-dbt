---
name: dbt-model-authoring
description: Create, edit, or convert native SQL into dbt models and companion properties/sources.
---

# dbt Model Authoring

1. Start from `<datapug-context>.dbt` (active resource, mentioned `@resources`, DAG neighbors, live diagnostics, recent runs) and call `dbt_project_graph`, `dbt_project_health` (for project-wide audits), and `inspect_schema` before scanning files — avoid redundant `glob`/`grep` sweeps.
2. Honor the workspace dbt preferences (model config, CTE style, comments) and repository SQL style guidance. Only infer `source()` bindings from explicitly referenced physical tables backed by permitted schema metadata.
3. Edit or create files directly with `edit` / `write` using explicit column projections (do not replace `SELECT *` without verified full schema evidence).
4. Immediately verify your edits with `dbt_analyze_model` (catches Jinja/SQL errors, unresolved refs/sources, YAML type mismatches, and join fanout risks in milliseconds) and `dbt_impact` (checks downstream breaking columns), then run a focused `dbt_run_command` (e.g. `compile`, `build`, or `test` on the affected selection) and report exact per-node outcomes honestly.
