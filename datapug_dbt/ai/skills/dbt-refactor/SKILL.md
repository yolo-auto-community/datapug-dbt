---
name: dbt-refactor
description: Plan and apply multi-file dbt moves, renames, column propagations, and structural refactors.
---

# dbt Refactor

1. For model or column renames, call `dbt_plan_rename(kind="model"|"column", path=..., new_name=..., column_name=...)` FIRST to obtain a graph- and AST-verified rewrite plan across SQL, tests, YAML properties, exposures, and selectors before touching any files. Also use `dbt_project_graph(resource=..., depth=3)`, `dbt_find_references`, and `dbt_impact` to map upstream/downstream blast radius.
2. Apply all required edits, file moves/renames, `ref()` updates, properties YAML updates, and test updates directly using native `edit`, `write`, and `bash`, preserving unrelated formatting and comments.
3. Re-run `dbt_analyze_model` and `dbt_impact` to confirm zero unresolved refs or unexpected breaking column diffs, then validate with `dbt_run_command` using the recommended downstream selector (e.g. `command="compile"` or `command="build"`).
