#!/usr/bin/env python3
"""Deterministic guardrail & anti-bypass metrics scorecard for reviewing agents.

Combines:
1. Custom go/analysis `tools/archlint` findings across `./...` via `go vet -vettool`.
2. Diff anti-bypass counters (`//nolint`, non-test `_ =`, `t.Skip`,
   `time.LoadLocation` error discards, `http.DefaultClient`/`ListenAndServe`,
   `executor.ThisInstance` / `utils.InstanceConfig` / `refdata.Default`).
3. Governance & guardrail file deltas (`.golangci.yml`, `AGENTS.md`, `Makefile`,
   `docs/REVIEW_BASELINE.md`, `docs/go-architecture-conventions.md`,
   `internal/archtest/`, `tools/archlint/`, `.github/workflows/`).
4. Newly added exported symbols in core/internal packages with 0 non-test callers
   (dead-facade detector).

Zero third-party dependencies (Python 3 stdlib only).
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import subprocess
import sys
from typing import Any

GOVERNANCE_PREFIXES: tuple[str, ...] = (
    ".github/workflows/",
    "internal/archtest/",
    "tools/archlint/",
    "scripts/review-metrics.py",
    "scripts/test_review_metrics.py",
)

GOVERNANCE_EXACT: frozenset[str] = frozenset(
    {
        ".golangci.yml",
        "AGENTS.md",
        "Makefile",
        "docs/REVIEW_BASELINE.md",
        "docs/go-architecture-conventions.md",
    }
)

RE_NOLINT = re.compile(r"//\s*nolint\b")
RE_BLANK_ASSIGN = re.compile(r"^\s*_\s*=\s*")
RE_T_SKIP = re.compile(r"\bt\.Skip(?:f|Now)?\s*\(")
RE_TZ_DISCARD = re.compile(r",\s*_\s*:?=\s*time\.LoadLocation\s*\(")
RE_SINGLETONS = re.compile(r"\b(?:executor\.ThisInstance|utils\.InstanceConfig|refdata\.Default\s*\()")
RE_HTTP_GLOBALS = re.compile(r"\bhttp\.(?:DefaultClient|DefaultTransport|Get|Post|ListenAndServe)\b")
RE_EXPORTED_DECL = re.compile(r"^(?:type\s+([A-Z][A-Za-z0-9_]*)\b|func\s+([A-Z][A-Za-z0-9_]*)\s*(?:\[|\())")
RE_RATCHET_EDIT = re.compile(r"\b(?:coreSingletonRatchet|allowedCoreContribImports)\b")
RE_HUNK_HEADER = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")


def _run(cmd: list[str], cwd: pathlib.Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, check=False)


def resolve_base_ref(repo_root: pathlib.Path, explicit_base: str | None) -> str:
    if explicit_base:
        return explicit_base
    for candidate in ("origin/master", "master", "origin/main", "main"):
        proc = _run(["git", "rev-parse", "--verify", candidate], cwd=repo_root)
        if proc.returncode == 0:
            mb = _run(["git", "merge-base", candidate, "HEAD"], cwd=repo_root)
            if mb.returncode == 0 and mb.stdout.strip():
                return mb.stdout.strip()
    return "HEAD"


def parse_added_lines(diff_text: str) -> list[dict[str, Any]]:
    added: list[dict[str, Any]] = []
    cur_file = ""
    cur_line = 0
    for raw in diff_text.splitlines():
        if raw.startswith("+++ b/"):
            cur_file = raw[6:]
            continue
        if raw.startswith("+++ /dev/null"):
            cur_file = ""
            continue
        m = RE_HUNK_HEADER.match(raw)
        if m:
            cur_line = int(m.group(1))
            continue
        if not cur_file:
            continue
        if raw.startswith("+") and not raw.startswith("+++"):
            added.append({"file": cur_file, "line": cur_line, "text": raw[1:]})
            cur_line += 1
        elif not raw.startswith("-"):
            cur_line += 1
    return added


def is_governance_path(rel_path: str) -> bool:
    if rel_path in GOVERNANCE_EXACT:
        return True
    return any(rel_path.startswith(prefix) for prefix in GOVERNANCE_PREFIXES)


def scan_diff_anti_bypass(added_lines: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    findings: dict[str, list[dict[str, Any]]] = {
        "new_nolint": [],
        "new_blank_error_discards": [],
        "new_t_skip": [],
        "new_tzload_discards": [],
        "new_global_singletons": [],
        "new_http_globals": [],
    }
    for entry in added_lines:
        path = entry["file"]
        text = entry["text"]
        if not path.endswith(".go") or "/testdata/" in path:
            continue
        is_test = path.endswith("_test.go")
        is_guardrail = path.startswith(("internal/archtest/", "tools/archlint/"))

        if RE_NOLINT.search(text):
            findings["new_nolint"].append(entry)
        if RE_T_SKIP.search(text):
            findings["new_t_skip"].append(entry)
        if is_test or is_guardrail:
            continue
        if RE_BLANK_ASSIGN.search(text):
            findings["new_blank_error_discards"].append(entry)
        if RE_TZ_DISCARD.search(text):
            findings["new_tzload_discards"].append(entry)
        if RE_SINGLETONS.search(text):
            findings["new_global_singletons"].append(entry)
        if RE_HTTP_GLOBALS.search(text):
            findings["new_http_globals"].append(entry)
    return findings


def scan_governance_deltas(
    changed_files: list[str], added_lines: list[dict[str, Any]]
) -> dict[str, Any]:
    touched = sorted(f for f in changed_files if is_governance_path(f))
    ratchet_edits: list[dict[str, Any]] = []
    for entry in added_lines:
        if not entry["file"].startswith("internal/archtest/"):
            continue
        if RE_RATCHET_EDIT.search(entry["text"]):
            ratchet_edits.append(entry)
    return {
        "touched_protected_paths": touched,
        "archtest_ratchet_edits": ratchet_edits,
    }


def detect_newly_exported_zero_caller_internals(
    repo_root: pathlib.Path, added_lines: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for entry in added_lines:
        path = entry["file"]
        if (
            not path.endswith(".go")
            or path.endswith("_test.go")
            or "/testdata/" in path
            or not path.startswith("internal/")
            or path.startswith("internal/archtest/")
        ):
            continue
        m = RE_EXPORTED_DECL.match(entry["text"])
        if not m:
            continue
        symbol = m.group(1) or m.group(2)
        if not symbol or (path, symbol) in seen:
            continue
        seen.add((path, symbol))
        candidates.append({"file": path, "line": entry["line"], "symbol": symbol})

    if not candidates:
        return []

    prod_go_files: list[tuple[str, str]] = []
    for p in sorted(repo_root.rglob("*.go")):
        rel = p.relative_to(repo_root).as_posix()
        if (
            rel.endswith("_test.go")
            or "/testdata/" in rel
            or rel.startswith(("data/", ".git/", "sqlparser/parser/"))
        ):
            continue
        try:
            prod_go_files.append((rel, p.read_text(encoding="utf-8", errors="ignore")))
        except OSError:
            continue

    zero_caller: list[dict[str, Any]] = []
    for cand in candidates:
        sym = cand["symbol"]
        decl_file = cand["file"]
        sym_re = re.compile(rf"\b{re.escape(sym)}\b")
        callers = 0
        for rel, content in prod_go_files:
            if rel == decl_file:
                continue
            if sym_re.search(content):
                callers += 1
                break
        if callers == 0:
            zero_caller.append(cand)
    return zero_caller


def parse_vettool_json_stream(raw_stdout: str) -> list[dict[str, Any]]:
    """Parse concatenated JSON objects emitted by `go vet -json -vettool=...`."""
    findings: list[dict[str, Any]] = []
    decoder = json.JSONDecoder()
    idx = 0
    n = len(raw_stdout)
    while idx < n:
        while idx < n and raw_stdout[idx].isspace():
            idx += 1
        if idx >= n:
            break
        if raw_stdout[idx] != "{":
            # Skip non-JSON lines (such as `# package/path` headers from go vet).
            nl = raw_stdout.find("\n", idx)
            if nl < 0:
                break
            idx = nl + 1
            continue
        obj, end = decoder.raw_decode(raw_stdout, idx)
        idx = end
        if not isinstance(obj, dict):
            continue
        for pkg_name, by_analyzer in obj.items():
            if not isinstance(by_analyzer, dict):
                continue
            for analyzer, diags in by_analyzer.items():
                if not isinstance(diags, list):
                    continue
                for diag in diags:
                    if not isinstance(diag, dict):
                        continue
                    findings.append(
                        {
                            "package": pkg_name,
                            "analyzer": analyzer,
                            "posn": str(diag.get("posn", "")),
                            "message": str(diag.get("message", "")),
                        }
                    )
    return findings


def run_archlint(repo_root: pathlib.Path) -> dict[str, Any]:
    bin_path = repo_root / "build" / "archlint"
    bin_path.parent.mkdir(parents=True, exist_ok=True)
    build = _run(["go", "build", "-o", str(bin_path), "./tools/archlint/cmd/archlint"], cwd=repo_root)
    if build.returncode != 0:
        return {
            "executed": False,
            "error": (build.stderr or build.stdout).strip(),
            "total_findings": -1,
            "findings_by_analyzer": {},
            "findings": [],
        }

    proc = _run(["go", "vet", "-json", f"-vettool={bin_path}", "./..."], cwd=repo_root)
    parsed = parse_vettool_json_stream(proc.stdout + "\n" + proc.stderr)
    by_analyzer: dict[str, int] = {}
    for item in parsed:
        name = item["analyzer"]
        by_analyzer[name] = by_analyzer.get(name, 0) + 1

    return {
        "executed": True,
        "total_findings": len(parsed),
        "findings_by_analyzer": dict(sorted(by_analyzer.items())),
        "findings": parsed,
    }


def collect_metrics(
    repo_root: pathlib.Path,
    base_ref: str | None = None,
    head_ref: str = "WORKTREE",
    execute_archlint: bool = True,
) -> dict[str, Any]:
    resolved_base = resolve_base_ref(repo_root, base_ref)
    if head_ref == "WORKTREE":
        diff_args = ["git", "diff", "-U0", resolved_base]
        names_args = ["git", "diff", "--name-only", resolved_base]
    else:
        diff_args = ["git", "diff", "-U0", f"{resolved_base}...{head_ref}"]
        names_args = ["git", "diff", "--name-only", f"{resolved_base}...{head_ref}"]

    diff_proc = _run(diff_args, cwd=repo_root)
    names_proc = _run(names_args, cwd=repo_root)
    changed_files = sorted({line.strip() for line in names_proc.stdout.splitlines() if line.strip()})
    added_lines = parse_added_lines(diff_proc.stdout)

    archlint_res = (
        run_archlint(repo_root)
        if execute_archlint
        else {
            "executed": False,
            "total_findings": 0,
            "findings_by_analyzer": {},
            "findings": [],
        }
    )
    anti_bypass = scan_diff_anti_bypass(added_lines)
    gov_deltas = scan_governance_deltas(changed_files, added_lines)
    zero_caller = detect_newly_exported_zero_caller_internals(repo_root, added_lines)

    return {
        "base_ref": resolved_base,
        "head_ref": head_ref,
        "changed_files_count": len(changed_files),
        "changed_go_files_count": sum(1 for f in changed_files if f.endswith(".go")),
        "archlint": archlint_res,
        "diff_anti_bypass": {
            "counts": {k: len(v) for k, v in anti_bypass.items()},
            "details": anti_bypass,
        },
        "governance_deltas": gov_deltas,
        "newly_exported_zero_caller_internals": {
            "count": len(zero_caller),
            "symbols": zero_caller,
        },
    }


def format_markdown(report: dict[str, Any]) -> str:
    ab = report["diff_anti_bypass"]["counts"]
    gov = report["governance_deltas"]
    al = report["archlint"]
    zc = report["newly_exported_zero_caller_internals"]

    lines = [
        "## MarketStore Review Guardrail Metrics",
        "",
        f"- **Base:** `{report['base_ref']}` (`{report['changed_files_count']}` changed files, `{report['changed_go_files_count']}` Go files)",
        "",
        "| Metric | Value |",
        "|---|---:|",
        f"| `archlint` findings | {al['total_findings']} |",
        f"| New `//nolint` directives | {ab['new_nolint']} |",
        f"| New non-test `_ =` discards | {ab['new_blank_error_discards']} |",
        f"| New `t.Skip` calls | {ab['new_t_skip']} |",
        f"| New `time.LoadLocation` error discards | {ab['new_tzload_discards']} |",
        f"| New global singleton refs (`ThisInstance`/`InstanceConfig`/`refdata.Default`) | {ab['new_global_singletons']} |",
        f"| New `http.DefaultClient`/`ListenAndServe` globals | {ab['new_http_globals']} |",
        f"| Touched governance/guardrail paths | {len(gov['touched_protected_paths'])} |",
        f"| `archtest` ratchet edits | {len(gov['archtest_ratchet_edits'])} |",
        f"| Newly exported 0-caller `internal/*` symbols | {zc['count']} |",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default=None, help="Git base ref/SHA (default: merge-base with origin/master)")
    parser.add_argument("--head", default="WORKTREE", help="Git head ref or WORKTREE (default: WORKTREE)")
    parser.add_argument("--skip-archlint", action="store_true", help="Skip running tools/archlint")
    parser.add_argument("--markdown", action="store_true", help="Print Markdown table instead of JSON")
    parser.add_argument("--fail-on-findings", action="store_true", help="Exit 1 if archlint reports any finding")
    args = parser.parse_args(argv)

    repo_root = pathlib.Path(__file__).resolve().parents[1]
    report = collect_metrics(
        repo_root=repo_root,
        base_ref=args.base,
        head_ref=args.head,
        execute_archlint=not args.skip_archlint,
    )

    if args.markdown:
        print(format_markdown(report))
    else:
        print(json.dumps(report, indent=2, sort_keys=True))

    if args.fail_on_findings and report["archlint"]["total_findings"] != 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
