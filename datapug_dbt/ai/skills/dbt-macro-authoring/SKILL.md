---
name: dbt-macro-authoring
description: Create or refine dbt Jinja macros and update call sites directly.
---

# dbt Macro Authoring

1. Inspect existing macros via `dbt_project_graph(kind="macro")` and callers via `dbt_find_references` / `grep` + `read` to preserve naming, signatures, and dialect compatibility.
2. Edit macros and call sites directly via `edit` / `write`.
3. Validate affected models with `dbt_compile_sql` / `dbt_analyze_model` and `dbt_run_command(command="compile", select=...)`. Report unverified macros honestly.
