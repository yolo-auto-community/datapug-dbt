"""First-class dbt IDE tools, Turn-1 DAG/lineage context, and runtime env for DataPug's AI."""
from __future__ import annotations

import asyncio
from collections import Counter, deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
import difflib
from functools import lru_cache
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import shlex
import threading
from time import monotonic
from typing import Any

import yaml

from datapug.ai.omp_rpc import HostToolSpec
from datapug.fs import ProjectError as DbtError
from datapug.sql import SchemaContext, line_column

from datapug_dbt.dbt import DbtProject
from datapug_dbt.dbt_analysis import analyze_file
from datapug_dbt.dbt_column_rename import plan_column_rename
from datapug_dbt.dbt_files import DbtFiles
from datapug_dbt.dbt_index import DbtIndex, DbtResource
from datapug_dbt.dbt_jinja import render_template
from datapug_dbt.dbt_profiles import DbtTarget, DbtTargetSettings
from datapug_dbt.dbt_references import find_references
from datapug_dbt.dbt_rename import plan_rename
from datapug_dbt.dbt_run import (
    DbtRun,
    DbtRunResult,
    find_dbt_runtime,
    full_refresh_incremental_blast_radius,
    prepare_dbt_query_preview,
    prepare_dbt_run,
    read_run_artifact_details,
)
from datapug_dbt.dbt_run_status import is_failed_node_status
from datapug_dbt.dbt_selector import SelectorScope, generate_dbt_build_plan
from datapug_dbt.lineage_diff import analyze_lineage_diff

DBT_HOST_TOOLS: tuple[str, ...] = (
    "dbt_project_graph",
    "dbt_analyze_model",
    "dbt_impact",
    "dbt_compile_sql",
    "dbt_find_references",
    "dbt_project_health",
    "dbt_investigate_failure",
    "dbt_plan_rename",
    "dbt_run_command",
    "dbt_recent_runs",
)

_MAX_CONTEXT_BYTES = 9_500
_MAX_TOOL_NODES = 80
_MAX_OUTPUT_LINES = 60
_MENTION_RE = re.compile(r"(?<![A-Za-z0-9_])@([A-Za-z0-9_./-]{2,120})")
_WRITE_DBT_COMMANDS = frozenset({"run", "build", "seed", "snapshot"})
_ALLOWED_DBT_COMMANDS = frozenset({
    "compile", "run", "build", "test", "seed", "snapshot", "show", "ls", "parse", "debug",
})


@dataclass(frozen=True)
class DbtToolContext:
    """Live workspace handles passed by DataPug into dbt AI host tools."""

    home: str
    dialect: str
    session: Any
    source: Any
    target_settings: DbtTargetSettings | None = None
    runtime_path: str = ""
    active_file: str = ""
    allow_dbt_exec: bool = True
    cached_index_getter: Callable[[], DbtIndex | None] | None = None
    drafts_getter: Callable[[str], dict[str, str]] | None = None
    diff_manager_getter: Callable[[str], Any] | None = None
    runs_getter: Callable[[], Any] | None = None
    on_run_completed: Callable[..., None] | None = None


def dbt_host_tool_specs(*, allow_dbt_exec: bool = True) -> list[HostToolSpec]:
    """Return HostToolSpec definitions for DataPug's dbt IDE superpower tools."""
    specs = [
        HostToolSpec(
            "dbt_project_graph",
            "Query DataPug's instant in-memory dbt DAG index (zero subprocess). "
            "Pass `resource` (model/source name, source.table, path, or unique key) to inspect full metadata, "
            "declared columns, attached tests, and upstream/downstream neighbors with file paths; "
            "or pass `query`/`kind` to search models, sources, seeds, snapshots, macros, tests, exposures, or vars.",
            {
                "type": "object",
                "properties": {
                    "resource": {"type": "string"},
                    "query": {"type": "string"},
                    "kind": {
                        "type": "string",
                        "enum": [
                            "model", "source", "seed", "snapshot", "test", "unit_test",
                            "macro", "exposure", "semantic_model", "metric", "analysis", "var",
                        ],
                    },
                    "depth": {"type": "integer", "minimum": 1, "maximum": 4},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                },
            },
        ),
        HostToolSpec(
            "dbt_analyze_model",
            "Run DataPug's offline dbt SQL+Jinja static analyzer on a project file (`path`) or draft `sql`. "
            "Returns exact diagnostics (syntax, Jinja, unresolved refs/sources, column binding & YAML type mismatches), "
            "inferred output columns with column-level lineage origins, join fanout / grain risks, missing sources, "
            "and verified SELECT * expansions — in milliseconds without hitting the warehouse.",
            {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "sql": {"type": "string"},
                },
            },
        ),
        HostToolSpec(
            "dbt_impact",
            "Compute downstream blast radius, breaking column/type diffs, incremental full-refresh impact, "
            "and optimal `dbt build --select ...` selector for a specific `model` or all modified files in the workspace.",
            {
                "type": "object",
                "properties": {
                    "model": {"type": "string"},
                    "include_full_refresh": {"type": "boolean"},
                },
            },
        ),
        HostToolSpec(
            "dbt_compile_sql",
            "Render dbt Jinja (`ref()`, `source()`, `var()`) offline into native SQL for a project file (`path`) "
            "or inline `sql` snippet using DataPug's resolved dbt target — fast without full `dbt compile` startup.",
            {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "sql": {"type": "string"},
                },
            },
        ),
        HostToolSpec(
            "dbt_find_references",
            "Find exact graph-verified references across SQL models, tests, and YAML files for a `resource` name "
            "or a cursor location (`path`, `line`, `column`).",
            {
                "type": "object",
                "properties": {
                    "resource": {"type": "string"},
                    "path": {"type": "string"},
                    "line": {"type": "integer", "minimum": 1},
                    "column": {"type": "integer", "minimum": 1},
                },
            },
        ),
        HostToolSpec(
            "dbt_recent_runs",
            "Inspect recent dbt runs from DataPug's Runs panel, including per-node pass/fail status, "
            "row counts, execution times, failure reasons, and exact compiled SQL of failed tests.",
            {
                "type": "object",
                "properties": {
                    "limit": {"type": "integer", "minimum": 1, "maximum": 15},
                    "only_failures": {"type": "boolean"},
                },
            },
        ),
        HostToolSpec(
            "dbt_project_health",
            "Run a fast 1-call offline health audit across the entire dbt project: broken refs/sources, "
            "models missing schema YAML or unique/not_null key tests, documentation coverage %, "
            "join fanout risks across models, leaf/unexposed models, and index warnings.",
            {
                "type": "object",
                "properties": {
                    "max_models_scan": {"type": "integer", "minimum": 1, "maximum": 120},
                    "include_fanout_scan": {"type": "boolean"},
                },
            },
        ),
        HostToolSpec(
            "dbt_investigate_failure",
            "Investigate a failed dbt test or model in 1 call: gathers the failed node's reason, compiled SQL, "
            "upstream parent models & tests, live offline SQL diagnostics and join fanout risks on both the "
            "failing resource and its direct upstream models, plus a concrete diagnostic action plan.",
            {
                "type": "object",
                "properties": {
                    "unique_id": {"type": "string"},
                    "model": {"type": "string"},
                },
            },
        ),
        HostToolSpec(
            "dbt_plan_rename",
            "Preview a graph- and AST-verified rename of a dbt model (`kind='model'`) or an authored output "
            "column (`kind='column'`) across SQL models, tests, YAML schema/properties, exposures, and selectors "
            "without writing files. Refuses ambiguous or dynamic bindings cleanly.",
            {
                "type": "object",
                "properties": {
                    "kind": {"type": "string", "enum": ["model", "column"]},
                    "path": {"type": "string"},
                    "new_name": {"type": "string"},
                    "column_name": {"type": "string"},
                },
                "required": ["kind", "path", "new_name"],
            },
        ),
    ]
    if allow_dbt_exec:
        specs.append(
            HostToolSpec(
                "dbt_run_command",
                "Run a structured, target-guarded dbt command using DataPug's exact resolved dbt runtime, "
                "profiles_dir, and target (never runs writes on protected targets). Returns structured JSON with "
                "per-node pass/fail results, row counts, timing, compiled SQL of failed tests, and clean logs, "
                "and updates DataPug's Runs panel and model badges.",
                {
                    "type": "object",
                    "properties": {
                        "command": {
                            "type": "string",
                            "enum": sorted(_ALLOWED_DBT_COMMANDS),
                        },
                        "select": {"type": "string"},
                        "exclude": {"type": "string"},
                        "full_refresh": {"type": "boolean"},
                        "vars": {},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 200},
                        "inline": {"type": "string"},
                        "fail_fast": {"type": "boolean"},
                    },
                    "required": ["command"],
                },
            )
        )
    return specs


def _norm_path(path: str) -> str:
    return path.replace("\\", "/").lstrip("./").strip()


def _read_live_text(ctx: DbtToolContext, index: DbtIndex, path: str) -> str:
    """Read live open editor draft when available, falling back to project disk."""
    norm = _norm_path(path)
    if ctx.drafts_getter is not None:
        try:
            drafts = ctx.drafts_getter(ctx.home) or {}
        except Exception:
            drafts = {}
        if norm in drafts:
            return drafts[norm]
        for k, v in drafts.items():
            if _norm_path(k) == norm:
                return v
    return index.read(norm)


_INDEX_CACHE_LOCK = threading.Lock()
_INDEX_CACHE: dict[tuple[Any, ...], tuple[float, DbtIndex]] = {}
_INDEX_CACHE_MAX = 8
_INDEX_CACHE_TTL_S = 8.0

_ANALYSIS_CACHE_LOCK = threading.Lock()
_ANALYSIS_CACHE: dict[tuple[Any, ...], Any] = {}
_ANALYSIS_CACHE_MAX = 256


@lru_cache(maxsize=256)
def _resolved_root_str(path: str) -> str:
    if not path:
        return ""
    try:
        return str(Path(path).expanduser().resolve()).casefold()
    except OSError:
        return path.replace("\\", "/").casefold()


def _dir_mtime_stamp(root: Path) -> tuple[int, ...]:
    """Cheap O(dirs) stat signature to detect file edits/additions under a dbt project."""
    stamps: list[int] = []
    for rel in ("dbt_project.yml", "models", "macros", "tests", "seeds", "snapshots"):
        try:
            st = (root / rel).stat()
            stamps.append(st.st_mtime_ns)
        except OSError:
            stamps.append(0)
    return tuple(stamps)


def _cached_analyze_file(
    index: DbtIndex, path: str, text: str, dialect: str, schema: SchemaContext,
) -> Any:
    text_hash = hashlib.blake2b(text.encode("utf-8", errors="replace"), digest_size=16).digest()
    key = (id(index), id(schema), dialect, path, text_hash)
    with _ANALYSIS_CACHE_LOCK:
        hit = _ANALYSIS_CACHE.get(key)
        if hit is not None:
            return hit
    result = analyze_file(index, path, text, dialect, schema)
    with _ANALYSIS_CACHE_LOCK:
        if len(_ANALYSIS_CACHE) >= _ANALYSIS_CACHE_MAX:
            _ANALYSIS_CACHE.pop(next(iter(_ANALYSIS_CACHE)))
        _ANALYSIS_CACHE[key] = result
    return result


def _load_index(ctx: DbtToolContext) -> DbtIndex:
    if ctx.cached_index_getter is not None:
        cached = ctx.cached_index_getter()
        if cached is not None and _same_root(str(cached.project.root), ctx.home):
            return cached
    drafts = ctx.drafts_getter(ctx.home) if ctx.drafts_getter is not None else {}
    resolved = _resolved_root_str(ctx.home)
    root_path = Path(ctx.home).expanduser()
    drafts_sig = tuple(sorted((k, len(v), hash(v)) for k, v in drafts.items())) if drafts else ()
    target_sig = (
        (ctx.target_settings.profiles_path, ctx.target_settings.override)
        if ctx.target_settings is not None
        else ("", "")
    )
    dir_stamp = _dir_mtime_stamp(root_path)
    cache_key = (resolved, ctx.dialect, target_sig, drafts_sig, dir_stamp)
    now = monotonic()
    with _INDEX_CACHE_LOCK:
        entry = _INDEX_CACHE.get(cache_key)
        if entry is not None and (now - entry[0]) <= _INDEX_CACHE_TTL_S:
            return entry[1]
    built = DbtIndex(
        DbtFiles(ctx.home),
        drafts,
        dialect=ctx.dialect,
        target_settings=ctx.target_settings,
    )
    with _INDEX_CACHE_LOCK:
        if len(_INDEX_CACHE) >= _INDEX_CACHE_MAX:
            _INDEX_CACHE.pop(next(iter(_INDEX_CACHE)))
        _INDEX_CACHE[cache_key] = (now, built)
    return built


def _get_cached_index_only(home: str, dialect: str = "postgres") -> DbtIndex | None:
    """Return an already-built cached DbtIndex if fresh, without doing disk I/O."""
    resolved = _resolved_root_str(home)
    if not resolved:
        return None
    now = monotonic()
    with _INDEX_CACHE_LOCK:
        for (c_root, c_dialect, *_), (ts, idx) in _INDEX_CACHE.items():
            if c_root == resolved and c_dialect == dialect and (now - ts) <= _INDEX_CACHE_TTL_S * 4:
                return idx
    return None


def _same_root(a: str, b: str) -> bool:
    if not a or not b:
        return False
    return _resolved_root_str(a) == _resolved_root_str(b)


def _resolve_resource(index: DbtIndex, query: str) -> DbtResource | None:
    q = query.strip()
    if not q:
        return None
    if q in index.resources:
        return index.resources[q]
    norm = _norm_path(q)
    by_path = index.for_path(norm)
    if len(by_path) == 1:
        return by_path[0]
    if by_path:
        preferred = next((r for r in by_path if r.kind in {"model", "seed", "snapshot", "analysis", "test"}), by_path[0])
        return preferred
    folded = q.casefold()
    # Match source.table notation
    if "." in q:
        src_name, _, tbl_name = q.partition(".")
        hit = index.resolve("source", (src_name, tbl_name), {})
        if hit is not None:
            return hit
    # Exact ref match
    ref_hit = index.resolve("ref", (q,), {})
    if ref_hit is not None:
        return ref_hit
    # Case-insensitive name or stem match
    for res in index.resources.values():
        if res.name.casefold() == folded:
            return res
        if res.kind == "source" and f"{res.source}.{res.name}".casefold() == folded:
            return res
        if res.path and Path(res.path).stem.casefold() == folded:
            return res
    return None


def _resource_summary(index: DbtIndex, res: DbtResource) -> dict[str, Any]:
    rec: dict[str, Any] = {
        "key": res.key,
        "kind": res.kind,
        "name": f"{res.source}.{res.name}" if res.kind == "source" and res.source else res.name,
        "path": res.path,
    }
    if res.relation or res.artifact_relation:
        rec["relation"] = res.relation or res.artifact_relation
    if res.artifact_materialized:
        rec["materialized"] = res.artifact_materialized
    if res.properties_path and res.properties_path != res.path:
        rec["properties_path"] = res.properties_path
    rec["upstream_count"] = len(index.upstream.get(res.key, ()))
    rec["downstream_count"] = len(index.downstream.get(res.key, ()))
    tests = index.tests.get(res.key, ())
    if tests:
        rec["test_count"] = len(tests)
    if res.columns:
        rec["column_count"] = len(res.columns)
    return rec


def _bfs_neighbors(
    index: DbtIndex,
    start_key: str,
    edges: Mapping[str, tuple[str, ...]],
    depth: int,
    limit: int = 40,
) -> list[dict[str, Any]]:
    seen: set[str] = {start_key}
    queue: deque[tuple[str, int]] = deque((k, 1) for k in edges.get(start_key, ()))
    out: list[dict[str, Any]] = []
    while queue and len(out) < limit:
        key, hop = queue.popleft()
        if key in seen or key not in index.resources:
            continue
        seen.add(key)
        res = index.resources[key]
        out.append({
            "hop": hop,
            "key": res.key,
            "kind": res.kind,
            "name": f"{res.source}.{res.name}" if res.kind == "source" and res.source else res.name,
            "path": res.path,
            "relation": res.relation or res.artifact_relation,
        })
        if hop < depth:
            for nxt in edges.get(key, ()):
                if nxt not in seen:
                    queue.append((nxt, hop + 1))
    return out


def _tool_project_graph(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    index = _load_index(ctx)
    resource_q = str(args.get("resource") or "").strip()
    query = str(args.get("query") or "").strip().casefold()
    kind = str(args.get("kind") or "").strip().lower()
    depth = max(1, min(4, int(args.get("depth") or 2)))
    limit = max(1, min(100, int(args.get("limit") or 40)))

    if resource_q:
        res = _resolve_resource(index, resource_q)
        if res is None:
            # Also check macros
            macro = next((m for m in index.macros if m.name.casefold() == resource_q.casefold()), None)
            if macro is not None:
                return {
                    "kind": "macro",
                    "name": macro.name,
                    "package": macro.package,
                    "path": macro.path,
                    "line": macro.row + 1,
                    "signature": getattr(macro, "signature", ""),
                }
            return {"error": f"Resource {resource_q!r} not found in dbt project {index.package!r}."}
        tests = [
            {
                "key": t.key,
                "type": t.type,
                "column": t.column,
                "path": t.path,
                "line": t.row + 1,
            }
            for t in index.tests.get(res.key, ())[:40]
        ]
        unresolved = [
            {"kind": c.kind, "args": list(c.args), "dynamic": c.dynamic}
            for c in index.unresolved.get(res.key, ())[:20]
        ]
        return {
            "project": index.package,
            "resource": {
                **_resource_summary(index, res),
                "columns": [
                    {"name": c.name, "type": c.type, "doc": c.doc[:200]}
                    for c in res.columns[:120]
                ],
                "tests": tests,
                "unresolved_calls": unresolved,
            },
            "upstream": _bfs_neighbors(index, res.key, index.upstream, depth),
            "downstream": _bfs_neighbors(index, res.key, index.downstream, depth),
        }

    if kind == "macro":
        macros = [
            {
                "name": m.name,
                "package": m.package,
                "path": m.path,
                "line": m.row + 1,
            }
            for m in index.macros
            if not query or query in m.name.casefold() or query in m.path.casefold()
        ]
        return {"project": index.package, "total": len(macros), "macros": macros[:limit]}

    if kind == "var":
        items = [
            {"name": name, "origin": origin}
            for name, origin in sorted(index.variables.items())
            if not query or query in name.casefold() or query in origin.casefold()
        ]
        return {"project": index.package, "total": len(items), "variables": items[:limit]}

    counts = Counter(r.kind for r in index.resources.values())
    counts["macro"] = len(index.macros)
    counts["var"] = len(index.variables)

    matches = []
    for res in sorted(index.resources.values(), key=lambda r: (r.kind, r.path or r.name)):
        if kind and res.kind != kind:
            continue
        haystack = f"{res.name} {res.source} {res.path} {res.relation}".casefold()
        if query and query not in haystack:
            continue
        matches.append(_resource_summary(index, res))
    return {
        "project": index.package,
        "counts": dict(counts),
        "matched_total": len(matches),
        "resources": matches[:limit],
        "truncated": len(matches) > limit,
        "index_warnings": [n.label for n in index.warning_notes[:10]],
    }


def _tool_analyze_model(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    index = _load_index(ctx)
    path = _norm_path(str(args.get("path") or ctx.active_file or ""))
    sql_arg = args.get("sql")
    if isinstance(sql_arg, str) and sql_arg.strip():
        text = sql_arg
        if not path:
            path = "models/draft.sql"
    else:
        if not path:
            return {"error": "Provide `path` (project-relative file path) or inline `sql`."}
        # Allow passing a bare model name too
        if not Path(path).suffix and (res := _resolve_resource(index, path)) is not None and res.path:
            path = res.path
        try:
            text = _read_live_text(ctx, index, path)
        except DbtError as exc:
            return {"error": str(exc)}

    schema = ctx.session.schema_for(ctx.source.id) if ctx.session.ai_allow_schema_refreshes else SchemaContext()
    analysis = _cached_analyze_file(index, path, text, ctx.dialect, schema)

    diags = []
    for d in analysis.diagnostics[:40]:
        line_no, col_no = line_column(text, d.start)
        diags.append({
            "line": line_no,
            "column": col_no,
            "severity": d.severity,
            "source": d.source,
            "message": d.message,
        })

    columns = []
    for col in analysis.columns[:120]:
        rec: dict[str, Any] = {
            "name": col.column.name,
            "type": col.column.type,
            "transformation": col.transformation,
        }
        if col.operation:
            rec["operation"] = col.operation
        if col.origins:
            rec["origins"] = [f"{o.relation}.{o.column}" for o in col.origins[:6]]
        columns.append(rec)

    influences = [
        {
            "kind": inf.kind,
            "detail": inf.detail,
            "relation": inf.relation,
            "fanout_risk": inf.fanout_risk,
            "group_by": list(inf.group_by),
        }
        for inf in analysis.row_influences[:24]
    ]

    missing_sources = [
        {"source": h.missing_source.source, "table": h.missing_source.table, "physical": h.missing_source.physical}
        for h in analysis.hovers
        if h.missing_source is not None
    ][:20]

    stars = [
        {
            "line": line_column(text, s.start)[0],
            "columns": list(s.columns[:60]),
            "has_replacement": bool(s.replacement),
        }
        for s in analysis.stars[:10]
    ]

    return {
        "path": path,
        "dialect": ctx.dialect,
        "complete": analysis.complete,
        "coverage_note": analysis.coverage_note,
        "diagnostics": diags,
        "output_columns": columns,
        "row_influences": influences,
        "missing_sources": missing_sources,
        "expandable_stars": stars,
        "dynamic_jinja_constructs": list(analysis.dynamic_jinja_constructs),
    }


def _tool_impact(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    index = _load_index(ctx)
    model_q = str(args.get("model") or "").strip()
    include_fr = bool(args.get("include_full_refresh", False))

    result: dict[str, Any] = {"project": index.package}

    if model_q:
        res = _resolve_resource(index, model_q)
        if res is None:
            return {"error": f"Model/resource {model_q!r} not found in project."}
        downstream = _bfs_neighbors(index, res.key, index.downstream, depth=4, limit=60)
        attached_tests = [
            {"key": t.key, "type": t.type, "column": t.column, "path": t.path}
            for t in index.tests.get(res.key, ())[:30]
        ]
        result["target_resource"] = _resource_summary(index, res)
        result["downstream_affected"] = downstream
        result["attached_tests"] = attached_tests
        result["recommended_select"] = f"{res.name}+"
        if include_fr and res.path:
            blast = full_refresh_incremental_blast_radius(index, model_path=res.path, include_upstream=True)
            result["full_refresh_incremental_blast_radius"] = list(blast)

    # Include live workspace diff impact & build selector when ShadowGit/Git diff manager is available
    mgr = ctx.diff_manager_getter(ctx.home) if ctx.diff_manager_getter is not None else None
    if mgr is not None:
        try:
            report = analyze_lineage_diff(
                mgr,
                index=index,
                dialect=ctx.dialect,
                target_settings=ctx.target_settings,
            )
            plan = generate_dbt_build_plan(
                mgr,
                report=report,
                index=index,
                scope=SelectorScope.DOWNSTREAM,
                target_settings=ctx.target_settings,
            )
            changed = []
            breaking_cols = []
            for key, imp in list(report.node_impacts.items())[:50]:
                changed.append({
                    "key": key,
                    "name": imp.name,
                    "kind": imp.kind,
                    "path": imp.path,
                    "status": imp.status.value,
                    "impacted_by": list(imp.impacted_by[:8]),
                })
                for cd in imp.column_diffs:
                    if cd.breaking:
                        breaking_cols.append({
                            "model": imp.name,
                            "column": cd.name,
                            "status": cd.status,
                            "old_type": cd.old_type,
                            "new_type": cd.new_type,
                        })
            result["workspace_diff"] = {
                "label": report.label,
                "changed_or_impacted_nodes": changed,
                "breaking_column_changes": breaking_cols[:30],
                "deleted_nodes": [n.name for n in report.deleted_nodes[:20]],
                "recommended_build_command": plan.command,
                "recommended_select_arg": plan.select_arg,
                "warnings": list(plan.warnings[:10]),
            }
        except Exception as exc:
            result["workspace_diff_note"] = f"Diff impact unavailable: {exc}"
    elif not model_q:
        result["note"] = "Pass `model` (name or path) to trace downstream impact, or initialize Git for workspace diff impact."

    return result


def _offline_preview_compile(
    ctx: DbtToolContext,
    project_files: DbtFiles,
    doc: str,
    path: str,
) -> tuple[str, list[str]]:
    """Sandboxed offline Jinja render using DbtIndex when no target manifest.json exists."""
    index = _load_index(ctx)
    raw_vars: dict[str, Any] = {}
    cfg_vars = project_files.config.get("vars")
    if isinstance(cfg_vars, dict):
        raw_vars.update(cfg_vars)

    resolved_notes: list[str] = []

    def _ref(*args: Any, **kwargs: Any) -> str:
        if len(args) == 1 and isinstance(args[0], str):
            name = args[0]
            pkg = index.package
        elif len(args) == 2 and all(isinstance(a, str) for a in args):
            pkg, name = args[0], args[1]
        else:
            raise DbtError("ref() requires literal model (and optional package) names.")
        version = kwargs.get("v", kwargs.get("version"))
        matches = [
            r for r in index.resources.values()
            if r.kind in {"model", "seed", "snapshot"}
            and r.name == name
            and (not pkg or not r.package or r.package == pkg)
            and (version is None or r.version == version)
        ]
        if not matches:
            raise DbtError(f"Unresolved ref({', '.join(map(repr, args))}) — model not found in project.")
        res = matches[0]
        rel = res.relation or res.artifact_relation
        if rel:
            return rel
        resolved_notes.append(name)
        return res.name

    def _source(*args: Any) -> str:
        if len(args) != 2 or not all(isinstance(a, str) for a in args):
            raise DbtError("source() requires two literal names.")
        src, tbl = args
        matches = [
            r for r in index.resources.values()
            if r.kind == "source" and r.source == src and r.name == tbl
        ]
        if not matches:
            raise DbtError(f"Unresolved source({src!r}, {tbl!r}) — source not found in project YAML.")
        res = matches[0]
        return res.relation or res.artifact_relation or f"{src}.{tbl}"

    _SENTINEL = object()

    def _var(name: str, default: Any = _SENTINEL) -> Any:
        if name in raw_vars:
            return raw_vars[name]
        if default is not _SENTINEL:
            return default
        raise DbtError(f"Undefined dbt var({name!r}).")

    def _config(**_kwargs: Any) -> str:
        return ""

    this_name = Path(path).stem if path else "this_model"
    rendered = render_template(
        doc,
        ref=_ref,
        source=_source,
        var=_var,
        config=_config,
        is_incremental=lambda: False,
        this=this_name,
    )
    return rendered, resolved_notes


def _tool_compile_sql(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    path = _norm_path(str(args.get("path") or ""))
    sql_arg = args.get("sql")
    project_files = DbtFiles(ctx.home)
    target = None
    if ctx.target_settings is not None:
        try:
            target = ctx.target_settings.resolve(project_files.root, project_files.config, for_artifacts=True)
        except DbtError:
            target = None
    dbt_proj = DbtProject(project_files.root, dialect=ctx.dialect, target=target)
    if isinstance(sql_arg, str) and sql_arg.strip():
        doc = sql_arg
    elif path:
        index = _load_index(ctx)
        if not Path(path).suffix:
            res = _resolve_resource(index, path)
            if res is not None and res.path:
                path = res.path
        doc = _read_live_text(ctx, index, path)
    elif ctx.active_file:
        path = _norm_path(ctx.active_file)
        doc = _read_live_text(ctx, _load_index(ctx), path)
    else:
        return {"error": "Provide `path` or inline `sql` to compile."}

    database = ""
    if ctx.source.dialect == "postgres":
        profile = ctx.source.postgres or ctx.session.saved_source_profile(ctx.source.id) or {}
        database = str(profile.get("database") or "")
    try:
        rendered = dbt_proj.render_query(doc, database=database, path=path)
        return {
            "compiled": True,
            "mode": "authoritative",
            "path": path,
            "dialect": ctx.dialect,
            "target": target.destination if target is not None else "",
            "compiled_sql": rendered[:32_000],
            "truncated": len(rendered) > 32_000,
        }
    except DbtError as auth_exc:
        try:
            rendered, logical_refs = _offline_preview_compile(ctx, project_files, doc, path)
        except Exception as preview_exc:
            return {
                "compiled": False,
                "path": path,
                "error": str(preview_exc) or str(auth_exc),
                "hint": "For complex macros or incremental is_incremental() blocks, run `dbt_run_command(command='compile', select=...)`.",
            }
        note = (
            "Offline preview (no target manifest.json): logical model names used for ref() "
            f"({', '.join(dict.fromkeys(logical_refs))}). Run `dbt_run_command(command='compile')` for exact target schemas."
            if logical_refs
            else "Offline preview (no target manifest.json). Run `dbt_run_command(command='compile')` for exact target schemas."
        )
        return {
            "compiled": True,
            "mode": "offline_preview",
            "note": note,
            "path": path,
            "dialect": ctx.dialect,
            "target": target.destination if target is not None else "",
            "compiled_sql": rendered[:32_000],
            "truncated": len(rendered) > 32_000,
        }


def _tool_find_references(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    index = _load_index(ctx)
    resource_q = str(args.get("resource") or "").strip()
    path = _norm_path(str(args.get("path") or ""))
    line = args.get("line")
    col = args.get("column")

    if resource_q and (line is None):
        res = _resolve_resource(index, resource_q)
        if res is None:
            return {"error": f"Resource {resource_q!r} not found in project."}
        callers = []
        for down_key in index.downstream.get(res.key, ()):
            down = index.resources.get(down_key)
            if down is not None:
                callers.append({
                    "key": down.key,
                    "kind": down.kind,
                    "name": down.name,
                    "path": down.path,
                    "line": down.row + 1,
                })
        tests = [
            {"key": t.key, "type": t.type, "column": t.column, "path": t.path, "line": t.row + 1}
            for t in index.tests.get(res.key, ())
        ]
        return {
            "resource": _resource_summary(index, res),
            "referenced_by": callers[:60],
            "tests": tests[:40],
        }

    if not path:
        path = _norm_path(ctx.active_file)
    if not path:
        return {"error": "Provide `resource` or `path` (with optional `line` and `column`)."}
    try:
        text = _read_live_text(ctx, index, path)
    except DbtError as exc:
        return {"error": str(exc)}
    offset = 0
    if line is not None:
        target_line = max(1, int(line))
        target_col = max(1, int(col or 1))
        lines = text.splitlines(keepends=True)
        if target_line <= len(lines):
            offset = sum(len(l) for l in lines[: target_line - 1]) + min(target_col - 1, len(lines[target_line - 1]))
    schema = ctx.session.schema_for(ctx.source.id) if ctx.session.ai_allow_schema_refreshes else SchemaContext()
    analysis = _cached_analyze_file(index, path, text, ctx.dialect, schema)
    refs = find_references(index, path, text, offset, analysis, schema)
    return {
        "symbol": refs.label,
        "path": path,
        "count": len(refs.locations),
        "limited": refs.limited,
        "references": [
            {"path": item.path, "line": item.row + 1, "column": item.column + 1, "detail": item.detail}
            for item in refs.locations[:80]
        ],
    }


def _tool_recent_runs(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    runs = ctx.runs_getter() if ctx.runs_getter is not None else None
    if runs is None or not getattr(runs, "records", ()):
        return {"runs": [], "note": "No dbt runs recorded yet in this workspace."}
    limit = max(1, min(15, int(args.get("limit") or 5)))
    only_failures = bool(args.get("only_failures", False))
    records = [r for r in runs.records if getattr(r, "kind", "dbt") == "dbt"]
    out = []
    for rec in records:
        failed_nodes = [n for n in rec.nodes.values() if is_failed_node_status(n.status)]
        if only_failures and not failed_nodes and rec.status not in {"failed", "error"}:
            continue
        counts = Counter(n.status for n in rec.nodes.values())
        failed_details = []
        for node in failed_nodes[:15]:
            item: dict[str, Any] = {
                "unique_id": node.unique_id,
                "status": node.status,
                "path": node.path,
                "line": node.row + 1 if node.row is not None and node.row >= 0 else None,
                "reason": node.reason[:600],
            }
            if rec.artifact_dir and rec.invocation_id:
                try:
                    compiled_sql, err_detail = read_run_artifact_details(
                        rec.project, rec.artifact_dir, rec.invocation_id, node.unique_id,
                    )
                    if compiled_sql:
                        item["compiled_sql"] = compiled_sql[:4000]
                    if err_detail and err_detail != node.reason:
                        item["error_detail"] = err_detail[:1500]
                except Exception:
                    pass
            failed_details.append(item)
        out.append({
            "run_id": rec.id,
            "label": rec.label,
            "status": rec.status,
            "exit_code": rec.exit_code,
            "target": rec.target,
            "node_counts": dict(counts),
            "failed_nodes": failed_details,
            "messages": list(rec.messages[-12:]),
        })
        if len(out) >= limit:
            break
    return {"runs": out}


async def _tool_run_command(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    if not ctx.allow_dbt_exec:
        return {"ok": False, "error": "dbt command execution is disabled by the workspace's tool permissions."}
    cmd = str(args.get("command") or "").strip().lower()
    if cmd not in _ALLOWED_DBT_COMMANDS:
        return {"ok": False, "error": f"Unsupported dbt command {cmd!r}. Allowed: {', '.join(sorted(_ALLOWED_DBT_COMMANDS))}."}

    select = str(args.get("select") or "").strip()
    exclude = str(args.get("exclude") or "").strip()
    full_refresh = bool(args.get("full_refresh", False))
    fail_fast = bool(args.get("fail_fast", False))
    inline = str(args.get("inline") or "").strip()
    limit = max(1, min(200, int(args.get("limit") or 20)))
    raw_vars = args.get("vars")
    vars_override = ""
    if isinstance(raw_vars, dict):
        vars_override = json.dumps(raw_vars)
    elif isinstance(raw_vars, str) and raw_vars.strip():
        vars_override = raw_vars.strip()

    settings = ctx.target_settings or ctx.session.dbt_target_settings(ctx.home)
    runtime_path = ctx.runtime_path or ctx.session.dbt_runtime_path

    def _prepare_and_execute() -> tuple[DbtRun, DbtRunResult, list[str], float]:
        if cmd == "show" and inline:
            plan = prepare_dbt_query_preview(
                ctx.home,
                ctx.active_file or "",
                inline,
                settings,
                runtime_path=runtime_path,
                limit=limit,
                vars_override=vars_override,
            )
        else:
            mapped: Any = {
                "compile": "compile-project",
                "run": "run-selection" if select else "run-project",
                "build": "build-selection" if select else "build-project",
                "test": "test-selection" if select else "test-project",
                "seed": "seed-selection" if select else "seed-project",
                "snapshot": "snapshot-selection" if select else "snapshot-project",
                "show": "preview",
                "ls": "compile-project",
                "parse": "compile-project",
                "debug": "debug",
            }[cmd]
            if cmd == "show":
                if not select:
                    raise DbtError("`dbt_run_command(command='show')` requires either `inline` SQL or a `select` model.")
                index = _load_index(ctx)
                res = _resolve_resource(index, select)
                if res is None or not res.path:
                    raise DbtError(f"Could not resolve model {select!r} for `dbt show`.")
                text = index.read(res.path)
                plan = prepare_dbt_query_preview(
                    ctx.home,
                    res.path,
                    f"SELECT * FROM {{{{ ref('{res.name}') }}}}",
                    settings,
                    runtime_path=runtime_path,
                    limit=limit,
                    vars_override=vars_override,
                )
            elif cmd in {"ls", "parse"}:
                base = prepare_dbt_run(
                    ctx.home, "", "", settings, "compile-project",
                    runtime_path=runtime_path,
                    select=select,
                    exclude=exclude,
                    vars_override=vars_override,
                    allow_unselected=True,
                )
                from dataclasses import replace

                plan = replace(base, verb=cmd, selector=select)
            else:
                plan = prepare_dbt_run(
                    ctx.home,
                    "",
                    "",
                    settings,
                    mapped,
                    runtime_path=runtime_path,
                    select=select,
                    exclude=exclude,
                    vars_override=vars_override,
                    full_refresh=full_refresh,
                    fail_fast=fail_fast,
                    allow_unselected=not bool(select),
                )

        # Enforce protected-target safety guard before any write/build command!
        if cmd in _WRITE_DBT_COMMANDS or cmd == "debug":
            ctx.session.check_dbt_dispatch(plan.target)
        # Attach paired password ONLY if user already granted explicit interactive consent.
        plan = ctx.session.with_dbt_password(plan)

        lines: list[str] = []

        def on_progress(msg: str) -> None:
            text = " ".join(msg.split())
            if text:
                if len(lines) >= _MAX_OUTPUT_LINES:
                    lines.pop(0)
                lines.append(text[:300])

        started = monotonic()
        result = plan.execute(on_progress)
        elapsed = round(monotonic() - started, 2)
        return plan, result, lines, elapsed

    try:
        plan, result, lines, elapsed = await asyncio.to_thread(_prepare_and_execute)
    except DbtError as exc:
        return {"ok": False, "command": cmd, "select": select, "error": str(exc)}
    except Exception as exc:
        return {"ok": False, "command": cmd, "select": select, "error": f"dbt execution failed: {type(exc).__name__}"}

    if ctx.on_run_completed is not None:
        try:
            params = inspect.signature(ctx.on_run_completed).parameters
            if len(params) >= 3:
                ctx.on_run_completed(plan, result, tuple(lines))
            else:
                ctx.on_run_completed(plan, result)
        except Exception:
            pass

    counts = Counter(n.status for n in result.nodes)
    nodes_out = []
    failed_tests = []
    for node in result.nodes[:_MAX_TOOL_NODES]:
        rec: dict[str, Any] = {
            "unique_id": node.unique_id,
            "status": node.status,
            "path": node.path,
        }
        if node.rows_affected is not None:
            rec["rows_affected"] = node.rows_affected
        if node.execution_time is not None:
            rec["execution_time"] = round(node.execution_time, 3)
        if node.reason:
            rec["reason"] = node.reason[:600]
        nodes_out.append(rec)
        if is_failed_node_status(node.status):
            ft: dict[str, Any] = {
                "unique_id": node.unique_id,
                "status": node.status,
                "path": node.path,
                "reason": node.reason[:600],
            }
            if node.compiled_sql:
                ft["compiled_sql"] = node.compiled_sql[:4000]
            if node.error_detail:
                ft["error_detail"] = node.error_detail[:1500]
            failed_tests.append(ft)

    payload: dict[str, Any] = {
        "ok": result.exit_code == 0,
        "exit_code": result.exit_code,
        "command": cmd,
        "select": select,
        "target": plan.target.destination if plan.target is not None else "",
        "duration_s": elapsed,
        "summary": {
            "total": len(result.nodes),
            **dict(counts),
        },
        "nodes": nodes_out,
        "nodes_truncated": len(result.nodes) > _MAX_TOOL_NODES,
        "output_tail": lines[-25:],
    }
    if result.message:
        payload["message"] = result.message[:1000]
    if result.error_detail:
        payload["error_detail"] = result.error_detail[:2000]
    if failed_tests:
        payload["failed_nodes"] = failed_tests[:15]
    if result.compiled_sql:
        payload["compiled_sql"] = result.compiled_sql[:16_000]
    if cmd == "show" and result.preview_available:
        if ctx.session.ai_allow_sample_data:
            payload["preview_rows"] = list(result.preview[:limit])
        else:
            payload["preview_row_count"] = len(result.preview)
            payload["preview_note"] = "Row values withheld: enable Allow Sample Data in Settings to inspect preview values."
    return payload


def _tool_project_health(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    index = _load_index(ctx)
    max_scan = max(1, min(120, int(args.get("max_models_scan") or 50)))
    include_fanout = bool(args.get("include_fanout_scan", True))
    schema = ctx.session.schema_for(ctx.source.id) if ctx.session.ai_allow_schema_refreshes else SchemaContext()

    models = sorted((r for r in index.resources.values() if r.kind == "model"), key=lambda r: r.path or r.name)
    broken_refs: list[dict[str, Any]] = []
    untested_models: list[dict[str, Any]] = []
    missing_key_tests: list[dict[str, Any]] = []
    missing_yaml: list[str] = []
    undocumented_models: list[str] = []
    leaf_models: list[str] = []
    fanout_risks: list[dict[str, Any]] = []
    sql_diagnostics: list[dict[str, Any]] = []

    # Read model descriptions from referenced properties YAML files (fast, bounded).
    yaml_model_docs: dict[str, bool] = {}
    for prop_path in sorted({r.properties_path for r in models if r.properties_path}):
        try:
            doc = yaml.safe_load(_read_live_text(ctx, index, prop_path))
        except Exception:
            continue
        if isinstance(doc, dict) and isinstance(doc.get("models"), list):
            for entry in doc["models"]:
                if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                    desc = entry.get("description")
                    yaml_model_docs[entry["name"]] = bool(isinstance(desc, str) and desc.strip())

    documented_models = 0
    total_declared_cols = 0
    documented_cols = 0

    for res in models:
        unres = index.unresolved.get(res.key, ())
        for c in unres[:5]:
            broken_refs.append({
                "model": res.name,
                "path": res.path,
                "call": c.kind,
                "args": list(c.args),
                "dynamic": c.dynamic,
            })
        if not res.properties_path:
            missing_yaml.append(res.name)
        tests = index.tests.get(res.key, ())
        test_types = {t.type.lower() for t in tests}
        if not tests:
            untested_models.append({"model": res.name, "path": res.path, "downstream": len(index.downstream.get(res.key, ()))})
        elif not ({"unique", "not_null"} <= test_types):
            missing_key_tests.append({
                "model": res.name,
                "path": res.path,
                "existing_tests": sorted(test_types),
            })
        if yaml_model_docs.get(res.name, False):
            documented_models += 1
        else:
            undocumented_models.append(res.name)
        for col in res.columns:
            total_declared_cols += 1
            if col.doc and col.doc.strip():
                documented_cols += 1
        if not index.downstream.get(res.key, ()):
            leaf_models.append(res.name)

    scanned_models = 0
    if include_fanout:
        for res in models[:max_scan]:
            if not res.path or not res.path.lower().endswith(".sql"):
                continue
            try:
                text = _read_live_text(ctx, index, res.path)
            except DbtError:
                continue
            scanned_models += 1
            analysis = _cached_analyze_file(index, res.path, text, ctx.dialect, schema)
            for inf in analysis.row_influences:
                if inf.fanout_risk:
                    fanout_risks.append({
                        "model": res.name,
                        "path": res.path,
                        "relation": inf.relation,
                        "detail": inf.detail,
                    })
            for d in analysis.diagnostics[:3]:
                if d.severity in {"error", "warning"}:
                    sql_diagnostics.append({
                        "model": res.name,
                        "path": res.path,
                        "severity": d.severity,
                        "message": d.message,
                    })

    model_count = len(models)
    return {
        "project": index.package,
        "summary": {
            "models": model_count,
            "sources": sum(1 for r in index.resources.values() if r.kind == "source"),
            "macros": len(index.macros),
            "models_scanned_for_sql": scanned_models,
            "model_doc_coverage_pct": round(100.0 * documented_models / model_count, 1) if model_count else 100.0,
            "column_doc_coverage_pct": round(100.0 * documented_cols / total_declared_cols, 1) if total_declared_cols else 100.0,
            "untested_model_count": len(untested_models),
            "broken_ref_count": len(broken_refs),
            "fanout_risk_count": len(fanout_risks),
            "sql_diagnostic_count": len(sql_diagnostics),
        },
        "broken_refs": broken_refs[:25],
        "fanout_risks": fanout_risks[:25],
        "sql_diagnostics": sql_diagnostics[:25],
        "untested_models": sorted(untested_models, key=lambda x: -x["downstream"])[:25],
        "missing_key_tests": missing_key_tests[:25],
        "missing_yaml": missing_yaml[:25],
        "undocumented_models": undocumented_models[:25],
        "leaf_models": leaf_models[:25],
        "index_warnings": [n.label for n in index.warning_notes[:10]],
    }


def _tool_investigate_failure(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    index = _load_index(ctx)
    schema = ctx.session.schema_for(ctx.source.id) if ctx.session.ai_allow_schema_refreshes else SchemaContext()
    wanted_uid = str(args.get("unique_id") or "").strip()
    wanted_model = str(args.get("model") or "").strip()

    runs = ctx.runs_getter() if ctx.runs_getter is not None else None
    records = [r for r in getattr(runs, "records", ()) if getattr(r, "kind", "dbt") == "dbt"]

    selected_rec = None
    selected_node = None
    for rec in records:
        for node in rec.nodes.values():
            if not is_failed_node_status(node.status):
                continue
            if wanted_uid and node.unique_id != wanted_uid:
                continue
            if wanted_model and wanted_model.casefold() not in node.unique_id.casefold() and wanted_model.casefold() not in (node.path or "").casefold():
                continue
            selected_rec = rec
            selected_node = node
            break
        if selected_node is not None:
            break

    if selected_node is None or selected_rec is None:
        # Even without a failed run record, analyze the specified or active model for static root causes.
        target_q = wanted_model or ctx.active_file
        res = _resolve_resource(index, target_q) if target_q else None
        if res is None:
            return {
                "found_failed_run": False,
                "note": "No matching failed dbt run found in Runs history. Run `dbt_run_command(command='test')` or pass `model` to inspect static diagnostics.",
            }
        analysis = _tool_analyze_model(ctx, {"path": res.path}) if res.path else {}
        return {
            "found_failed_run": False,
            "note": "No failed run record found in Runs history; returning offline static analysis & upstream graph.",
            "model": _resource_summary(index, res),
            "analysis": analysis,
            "upstream": _bfs_neighbors(index, res.key, index.upstream, depth=2, limit=20),
        }

    compiled_sql = ""
    error_detail = ""
    if selected_rec.artifact_dir and selected_rec.invocation_id:
        try:
            compiled_sql, error_detail = read_run_artifact_details(
                selected_rec.project, selected_rec.artifact_dir, selected_rec.invocation_id, selected_node.unique_id,
            )
        except Exception:
            pass

    # Identify the primary model(s) associated with this failed node
    candidate_models: list[DbtResource] = []
    if selected_node.unique_id in index.resources:
        res = index.resources[selected_node.unique_id]
        if res.kind == "model":
            candidate_models.append(res)
        for up_key in index.upstream.get(res.key, ()):
            up = index.resources.get(up_key)
            if up is not None and up.kind == "model":
                candidate_models.append(up)
    if not candidate_models:
        # Match by test path or resource name substring
        for res in index.resources.values():
            if res.kind == "model" and (
                (selected_node.path and res.properties_path == selected_node.path and res.name in selected_node.unique_id)
                or (res.path and res.path == selected_node.path)
                or (res.name and f"_{res.name}_" in f"_{selected_node.unique_id}_")
            ):
                candidate_models.append(res)

    inspected_models: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for res in candidate_models[:4]:
        if res.key in seen_keys:
            continue
        seen_keys.add(res.key)
        entry: dict[str, Any] = {
            **_resource_summary(index, res),
            "upstream": [
                {"name": index.resources[k].name, "kind": index.resources[k].kind, "path": index.resources[k].path}
                for k in index.upstream.get(res.key, ())[:12]
                if k in index.resources
            ],
        }
        if res.path and res.path.lower().endswith(".sql"):
            try:
                text = _read_live_text(ctx, index, res.path)
                analysis = _cached_analyze_file(index, res.path, text, ctx.dialect, schema)
                entry["diagnostics"] = [
                    {"line": line_column(text, d.start)[0], "severity": d.severity, "message": d.message}
                    for d in analysis.diagnostics[:12]
                ]
                entry["fanout_risks"] = [
                    {"relation": inf.relation, "detail": inf.detail}
                    for inf in analysis.row_influences
                    if inf.fanout_risk
                ][:8]
            except DbtError:
                pass
        inspected_models.append(entry)

    next_steps = [
        "Inspect the failing compiled SQL and upstream model joins/filters above — fix the upstream data/SQL root cause rather than weakening the test.",
    ]
    if compiled_sql and ctx.session.ai_allow_sql_execution:
        next_steps.append("Run a bounded read-only `test_query` against the failing compiled SQL (or an upstream CTE) to inspect exact failing keys.")
    if candidate_models:
        next_steps.append(f"After editing, verify with `dbt_run_command(command='build', select='{candidate_models[0].name}')`.")

    return {
        "found_failed_run": True,
        "run": {
            "run_id": selected_rec.id,
            "label": selected_rec.label,
            "target": selected_rec.target,
            "status": selected_rec.status,
        },
        "failure": {
            "unique_id": selected_node.unique_id,
            "status": selected_node.status,
            "path": selected_node.path,
            "line": selected_node.row + 1 if selected_node.row is not None and selected_node.row >= 0 else None,
            "reason": selected_node.reason[:800],
            "error_detail": error_detail[:2000] if error_detail and error_detail != selected_node.reason else "",
            "compiled_sql": compiled_sql[:6000],
        },
        "related_models": inspected_models,
        "next_steps": next_steps,
    }


def _tool_plan_rename(ctx: DbtToolContext, args: dict[str, Any]) -> dict[str, Any]:
    kind = str(args.get("kind") or "").strip().lower()
    path = _norm_path(str(args.get("path") or ""))
    new_name = str(args.get("new_name") or "").strip()
    column_name = str(args.get("column_name") or "").strip()
    if kind not in {"model", "column"}:
        return {"ok": False, "error": "Specify `kind` as 'model' or 'column'."}
    if not path or not new_name:
        return {"ok": False, "error": "Provide `path` and `new_name`."}

    index = _load_index(ctx)
    if not Path(path).suffix and (res := _resolve_resource(index, path)) is not None and res.path:
        path = res.path

    project = DbtFiles(ctx.home)
    try:
        if kind == "model":
            plan = plan_rename(project, path, new_name)
        else:
            if not column_name:
                return {"ok": False, "error": "Provide `column_name` when `kind='column'`."}
            plan = plan_column_rename(
                project,
                path,
                None,
                new_name,
                dialect=ctx.dialect,
                column_name=column_name,
            )
    except DbtError as exc:
        return {"ok": False, "error": str(exc)}

    edits_out = []
    for edit in plan.edits[:40]:
        diff_lines = list(
            difflib.unified_diff(
                edit.before.text.splitlines(),
                edit.text.splitlines(),
                fromfile=edit.path,
                tofile=edit.destination,
                n=2,
                lineterm="",
            )
        )
        edits_out.append({
            "path": edit.path,
            "destination": edit.destination,
            "renamed_file": edit.path != edit.destination,
            "diff": "\n".join(diff_lines[:60]),
            "diff_truncated": len(diff_lines) > 60,
        })

    return {
        "ok": True,
        "kind": kind,
        "old_name": plan.old_name,
        "new_name": plan.new_name,
        "old_path": plan.old_path,
        "new_path": plan.new_path,
        "affected_file_count": len(plan.edits),
        "edits": edits_out,
        "edits_truncated": len(plan.edits) > 40,
        "note": "Preview only — no files were written. Apply these verified edits (and move the renamed file if kind='model') cleanly.",
    }


async def execute_dbt_host_tool(ctx: DbtToolContext, name: str, args: dict[str, Any]) -> dict[str, Any]:
    """Execute one dbt extension host tool cleanly."""
    if not ctx.home:
        return {"error": "No dbt project is configured in this workspace."}
    if name == "dbt_project_graph":
        return await asyncio.to_thread(_tool_project_graph, ctx, args)
    if name == "dbt_analyze_model":
        return await asyncio.to_thread(_tool_analyze_model, ctx, args)
    if name == "dbt_impact":
        return await asyncio.to_thread(_tool_impact, ctx, args)
    if name == "dbt_compile_sql":
        return await asyncio.to_thread(_tool_compile_sql, ctx, args)
    if name == "dbt_find_references":
        return await asyncio.to_thread(_tool_find_references, ctx, args)
    if name == "dbt_project_health":
        return await asyncio.to_thread(_tool_project_health, ctx, args)
    if name == "dbt_investigate_failure":
        return await asyncio.to_thread(_tool_investigate_failure, ctx, args)
    if name == "dbt_plan_rename":
        return await asyncio.to_thread(_tool_plan_rename, ctx, args)
    if name == "dbt_recent_runs":
        return _tool_recent_runs(ctx, args)
    if name == "dbt_run_command":
        return await _tool_run_command(ctx, args)
    return {"error": f"Unknown dbt host tool: {name}"}


def extract_dbt_mentions(prompt: str) -> list[str]:
    """Extract unique @resource / @path tokens referenced by the user in a prompt."""
    seen: list[str] = []
    for match in _MENTION_RE.finditer(prompt or ""):
        token = match.group(1).rstrip(".,;:?!)")
        if token and token not in seen:
            seen.append(token)
        if len(seen) >= 8:
            break
    return seen


def list_dbt_mention_candidates(
    home: str,
    *,
    query: str = "",
    dialect: str = "postgres",
    cached_index: DbtIndex | None = None,
    allow_disk: bool = True,
    limit: int = 12,
) -> list[tuple[str, str, str]]:
    """Return ``(insert_token, label, detail)`` candidates for the composer ``@`` mention popup."""
    if not home:
        return []
    index = cached_index
    if index is None or not _same_root(str(index.project.root), home):
        index = _get_cached_index_only(home, dialect=dialect)
    if index is None:
        if not allow_disk:
            return []
        try:
            index = DbtIndex(DbtFiles(home), {}, dialect=dialect)
            with _INDEX_CACHE_LOCK:
                if len(_INDEX_CACHE) >= _INDEX_CACHE_MAX:
                    _INDEX_CACHE.pop(next(iter(_INDEX_CACHE)))
                _INDEX_CACHE[(_resolved_root_str(home), dialect, ("", ""), (), _dir_mtime_stamp(Path(home).expanduser()))] = (
                    monotonic(),
                    index,
                )
        except Exception:
            return []
    q = query.strip().casefold()
    ranked: list[tuple[int, str, str, str]] = []
    kind_order = {"model": 0, "source": 1, "macro": 2, "seed": 3, "snapshot": 4, "test": 5, "exposure": 6}
    for res in index.resources.values():
        token = f"{res.source}.{res.name}" if res.kind == "source" and res.source else res.name
        if not token:
            continue
        hay = f"{token} {res.path} {res.kind}".casefold()
        if q and q not in hay:
            continue
        score = (0 if token.casefold().startswith(q) else 1) * 10 + kind_order.get(res.kind, 8)
        ranked.append((score, token, f"@{token}", f"{res.kind} · {res.path or res.relation}"))
    for macro in index.macros:
        token = macro.name
        hay = f"{token} {macro.path} macro".casefold()
        if q and q not in hay:
            continue
        score = (0 if token.casefold().startswith(q) else 1) * 10 + 2
        ranked.append((score, token, f"@{token}", f"macro · {macro.path}"))
    ranked.sort(key=lambda item: (item[0], item[1].casefold()))
    seen: set[str] = set()
    out: list[tuple[str, str, str]] = []
    for _, token, label, detail in ranked:
        if token.casefold() in seen:
            continue
        seen.add(token.casefold())
        out.append((token, label, detail))
        if len(out) >= limit:
            break
    return out


def build_dbt_status_summary(
    home: str,
    *,
    active_file: str = "",
    dialect: str = "postgres",
    cached_index: DbtIndex | None = None,
    active_analysis: Any = None,
    runs: Any = None,
) -> dict[str, Any]:
    """Return compact instant live dbt badges for the AI panel context strip."""
    if not home:
        return {}
    summary: dict[str, Any] = {}
    index = cached_index
    if index is not None and _same_root(str(index.project.root), home):
        summary["project"] = index.package
        if active_file:
            norm = _norm_path(active_file)
            own = index.for_path(norm)
            if own:
                res = next((r for r in own if r.kind in {"model", "seed", "snapshot", "test", "analysis"}), own[0])
                summary["resource"] = res.name
                summary["upstream"] = len(index.upstream.get(res.key, ()))
                summary["downstream"] = len(index.downstream.get(res.key, ()))
                summary["tests"] = len(index.tests.get(res.key, ()))
    if active_analysis is not None:
        diags = getattr(active_analysis, "diagnostics", ())
        summary["diagnostics"] = len(diags)
        fanouts = sum(1 for inf in getattr(active_analysis, "row_influences", ()) if getattr(inf, "fanout_risk", False))
        summary["fanout_risks"] = fanouts
    if runs is not None and getattr(runs, "records", ()):
        latest = next((r for r in runs.records if getattr(r, "kind", "dbt") == "dbt"), None)
        if latest is not None:
            failed = sum(1 for n in latest.nodes.values() if is_failed_node_status(n.status))
            summary["latest_run_status"] = latest.status
            summary["failed_nodes"] = failed
    return summary


def recommended_dbt_build_select(
    home: str,
    paths: tuple[str, ...],
    *,
    dialect: str = "postgres",
    cached_index: DbtIndex | None = None,
) -> str:
    """Compute a clean `dbt build --select ...` expression covering the given modified project files."""
    if not home or not paths:
        return ""
    index = cached_index
    if index is None or not _same_root(str(index.project.root), home):
        try:
            index = DbtIndex(DbtFiles(home), {}, dialect=dialect)
        except Exception:
            return ""
    selectors: list[str] = []
    for raw in paths:
        norm = _norm_path(raw)
        own = index.for_path(norm)
        if own:
            for res in own:
                if res.kind in {"model", "seed", "snapshot"} and res.name:
                    token = f"{res.name}+"
                    if token not in selectors:
                        selectors.append(token)
        elif norm.startswith("models/") and norm.endswith(".sql"):
            token = f"{Path(norm).stem}+"
            if token not in selectors:
                selectors.append(token)
    return " ".join(selectors[:12])


def build_dbt_turn_context(
    ctx: DbtToolContext,
    *,
    active_analysis: Any = None,
    prompt: str = "",
) -> dict[str, Any]:
    """Build a compact, instant Turn-1 dbt workspace snapshot for <datapug-context>."""
    if not ctx.home:
        return {}
    out: dict[str, Any] = {}
    try:
        index = _load_index(ctx)
    except Exception:
        return {}

    counts = Counter(r.kind for r in index.resources.values())
    counts["macro"] = len(index.macros)
    counts["var"] = len(index.variables)

    target_info: dict[str, Any] = {}
    try:
        if ctx.target_settings is not None:
            resolved = ctx.target_settings.resolve(index.project.root, index.project.config, for_artifacts=True)
            if resolved is not None:
                target_info = {
                    "profile": resolved.profile,
                    "name": resolved.name,
                    "adapter": resolved.adapter,
                    "database": resolved.database,
                    "schema": resolved.schema,
                }
    except Exception:
        pass

    out["project"] = {
        "name": index.package,
        "counts": dict(counts),
        **({"target": target_info} if target_info else {}),
    }

    # Active resource neighborhood (saves 3-6 tool turns immediately!)
    if ctx.active_file:
        norm = _norm_path(ctx.active_file)
        own = index.for_path(norm)
        if own:
            res = next((r for r in own if r.kind in {"model", "seed", "snapshot", "test", "analysis"}), own[0])
            out["active_resource"] = {
                **_resource_summary(index, res),
                "upstream": [
                    {"name": index.resources[k].name, "kind": index.resources[k].kind, "path": index.resources[k].path}
                    for k in index.upstream.get(res.key, ())[:20]
                    if k in index.resources
                ],
                "downstream": [
                    {"name": index.resources[k].name, "kind": index.resources[k].kind, "path": index.resources[k].path}
                    for k in index.downstream.get(res.key, ())[:20]
                    if k in index.resources
                ],
                "tests": [
                    {"key": t.key, "type": t.type, "column": t.column}
                    for t in index.tests.get(res.key, ())[:20]
                ],
            }

    # Current offline diagnostics & join fanout risks already computed by DbtAuthoring!
    if active_analysis is not None:
        diags = getattr(active_analysis, "diagnostics", ())
        if diags:
            out["active_diagnostics"] = [
                {"severity": d.severity, "source": d.source, "message": d.message}
                for d in diags[:12]
            ]
        influences = getattr(active_analysis, "row_influences", ())
        fanouts = [inf.detail for inf in influences if getattr(inf, "fanout_risk", False)][:6]
        if fanouts:
            out["active_fanout_risks"] = fanouts

    # Latest dbt run summary (especially failed nodes!)
    runs = ctx.runs_getter() if ctx.runs_getter is not None else None
    if runs is not None and getattr(runs, "records", ()):
        latest = next((r for r in runs.records if getattr(r, "kind", "dbt") == "dbt"), None)
        if latest is not None:
            failed = [
                {"unique_id": n.unique_id, "status": n.status, "path": n.path, "reason": n.reason[:240]}
                for n in latest.nodes.values()
                if is_failed_node_status(n.status)
            ][:8]
            out["latest_run"] = {
                "label": latest.label,
                "status": latest.status,
                "target": latest.target,
                "node_counts": dict(Counter(n.status for n in latest.nodes.values())),
                **({"failed_nodes": failed} if failed else {}),
            }

    # Compact model directory for small/medium projects (skip if huge to stay inside budget)
    models = sorted((r for r in index.resources.values() if r.kind == "model" and r.path), key=lambda r: r.path)
    if models and len(models) <= 35:
        out["models"] = {m.name: m.path for m in models}
    elif models:
        out["models_note"] = f"{len(models)} models indexed — call dbt_project_graph to search or inspect DAG neighborhoods."

    # Resolve explicit @model / @source / @file mentions in the prompt into Turn-1 context!
    mentions = extract_dbt_mentions(prompt)
    if mentions:
        mentioned: list[dict[str, Any]] = []
        for token in mentions:
            res = _resolve_resource(index, token)
            if res is None:
                continue
            item: dict[str, Any] = {
                **_resource_summary(index, res),
                "columns": [c.name for c in res.columns[:40]],
                "upstream": [
                    index.resources[k].name for k in index.upstream.get(res.key, ())[:10] if k in index.resources
                ],
                "downstream": [
                    index.resources[k].name for k in index.downstream.get(res.key, ())[:10] if k in index.resources
                ],
            }
            if res.path and res.path != _norm_path(ctx.active_file) and res.path.lower().endswith((".sql", ".yml", ".yaml")):
                try:
                    snippet = _read_live_text(ctx, index, res.path)
                    if snippet and len(snippet) <= 3_000:
                        item["content"] = snippet
                except DbtError:
                    pass
            mentioned.append(item)
        if mentioned:
            out["mentioned_resources"] = mentioned

    # Enforce strict byte budget
    if len(json.dumps(out, ensure_ascii=False).encode("utf-8")) > _MAX_CONTEXT_BYTES:
        out.pop("models", None)
    if len(json.dumps(out, ensure_ascii=False).encode("utf-8")) > _MAX_CONTEXT_BYTES and "mentioned_resources" in out:
        for item in out["mentioned_resources"]:
            item.pop("content", None)
    return out


def build_dbt_omp_env(
    home: str,
    target_settings: DbtTargetSettings | None = None,
    runtime_path: str = "",
) -> dict[str, str]:
    """Return safe, secret-free dbt env additions so OMP's bash inherits the workspace dbt runtime & target."""
    if not home:
        return {}
    extra: dict[str, str] = {}
    root = Path(home).expanduser()
    try:
        runtime = find_dbt_runtime(root, override=runtime_path)
    except Exception:
        runtime = None
    if runtime is not None:
        bin_dirs: list[str] = []
        if runtime.argv:
            exe = Path(runtime.argv[0])
            if exe.is_absolute() and exe.parent.is_dir():
                bin_dirs.append(str(exe.parent))
        if runtime.environment is not None and runtime.environment.is_dir():
            for sub in ("Scripts", "bin"):
                cand = runtime.environment / sub
                if cand.is_dir() and str(cand) not in bin_dirs:
                    bin_dirs.append(str(cand))
        if bin_dirs:
            cur_path = os.environ.get("PATH", "")
            extra["PATH"] = os.pathsep.join([*bin_dirs, cur_path]) if cur_path else os.pathsep.join(bin_dirs)
    if target_settings is not None:
        if target_settings.profiles_path:
            p = Path(target_settings.profiles_path).expanduser()
            extra["DBT_PROFILES_DIR"] = str(p.parent if p.is_file() else p)
        if target_settings.override:
            extra["DBT_TARGET"] = target_settings.override
    return extra


def format_dbt_cli_hint(
    home: str,
    target_settings: DbtTargetSettings | None = None,
    runtime_path: str = "",
) -> str:
    """Return a safely shell-quoted dbt CLI command hint matching the workspace's runtime & target."""
    if not home:
        return ""
    try:
        runtime = find_dbt_runtime(Path(home), override=runtime_path)
        argv = list(runtime.argv)
    except Exception:
        argv = ["dbt"]
    if target_settings is not None:
        if target_settings.profiles_path:
            p = Path(target_settings.profiles_path).expanduser()
            argv.extend(["--profiles-dir", str(p.parent if p.is_file() else p)])
        if target_settings.override:
            argv.extend(["--target", target_settings.override])
    if os.name == "nt":
        def _win_quote(arg: str) -> str:
            return f'"{arg}"' if any(c in arg for c in ' \t"') else arg
        return " ".join(_win_quote(a) for a in argv)
    return shlex.join(argv)
