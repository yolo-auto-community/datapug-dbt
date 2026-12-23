---
name: dbt-documentation
description: Write or revise dbt model, column, and source documentation in properties YAML.
---

# dbt Documentation

1. Call `dbt_project_graph(resource=...)` and `dbt_analyze_model(path=...)` to inspect exact inferred columns, types, upstream column origins, join/filter logic, and existing YAML docs — plus `inspect_schema` if needed.
2. Distinguish prose description edits from structural YAML/schema changes (adding/removing columns or sources). Preserve existing user-authored descriptions unless revision was explicitly requested.
3. Never fabricate business semantics, column meanings, or grain not supported by project code, lineage origins, schema metadata, or user input; mark unknowns clearly or ask via `ask`.
4. Never propose removing columns or sources without complete verified evidence; verify valid YAML with `dbt_analyze_model`.
