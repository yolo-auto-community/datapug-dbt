---
name: dbt-test-authoring
description: Author singular data tests, generic YAML data_tests, and dbt unit tests directly in the project.
---

# dbt Test Authoring

1. Inspect the target model with `dbt_project_graph` (existing tests, declared columns, upstream/downstream) and `dbt_analyze_model` (inferred columns, types, join fanout risks, grain) plus `inspect_schema`.
2. Author tests directly with `write` and `edit`. Prioritize high-signal grain/key tests (`unique`, `not_null`, `relationships`) especially on join keys flagged for fanout risk, plus business-rule singular SQL tests (returning failing rows, not scalar counts, using proper `ref()`/`source()`).
3. Produce distinct, meaningful assertions backed by model/schema evidence; never pad duplicate assertions. Ask via `ask` only if a business rule is genuinely unspecified.
4. Verify with `dbt_analyze_model` and `dbt_run_command(command="test", select=...)`. Never delete, weaken, or manipulate a test to hide a real data-quality failure.
