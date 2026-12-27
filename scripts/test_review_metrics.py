#!/usr/bin/env python3
"""Unit tests for scripts/review-metrics.py."""

from __future__ import annotations

import importlib.util
import pathlib
import tempfile
import unittest

SCRIPT_PATH = pathlib.Path(__file__).resolve().with_name("review-metrics.py")
SPEC = importlib.util.spec_from_file_location("review_metrics", SCRIPT_PATH)
assert SPEC and SPEC.loader
RM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RM)


class ReviewMetricsTests(unittest.TestCase):
    def test_scan_diff_anti_bypass_detects_violations(self) -> None:
        added = [
            {"file": "replication/foo.go", "line": 10, "text": "x := 1 //nolint:errcheck"},
            {"file": "replication/foo.go", "line": 11, "text": "\t_ = doThing()"},
            {"file": "replication/foo.go", "line": 12, "text": "var ny, _ = time.LoadLocation(\"America/New_York\")"},
            {"file": "replication/foo.go", "line": 13, "text": "\t_ = executor.ThisInstance.CatalogDir"},
            {"file": "replication/foo.go", "line": 14, "text": "\t_, _ = http.DefaultClient.Get(u)"},
            {"file": "refdata/store_test.go", "line": 20, "text": "\tt.Skip(\"no db\")"},
            {"file": "tools/archlint/analyzers/testdata/src/tzload/tzload.go", "line": 5, "text": "var bad, _ = time.LoadLocation(\"UTC\")"},
        ]
        res = RM.scan_diff_anti_bypass(added)
        self.assertEqual(len(res["new_nolint"]), 1)
        self.assertEqual(len(res["new_blank_error_discards"]), 2)
        self.assertEqual(len(res["new_t_skip"]), 1)
        self.assertEqual(len(res["new_tzload_discards"]), 1)
        self.assertEqual(len(res["new_global_singletons"]), 1)
        self.assertEqual(len(res["new_http_globals"]), 1)

    def test_parse_vettool_json_stream_skips_headers_and_parses_findings(self) -> None:
        stream = (
            "# github.com/alpacahq/marketstore/v4/refdata\n"
            '{"refdata":{"masteronlymigrate":[{"posn":"a.go:10:2","message":"bad migrate"}]}}\n'
        )
        parsed = RM.parse_vettool_json_stream(stream)
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["analyzer"], "masteronlymigrate")

    def test_detect_newly_exported_zero_caller_internals(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            pkg_a = root / "internal" / "di"
            pkg_b = root / "cmd" / "start"
            pkg_a.mkdir(parents=True)
            pkg_b.mkdir(parents=True)
            (pkg_a / "extra.go").write_text(
                "package di\ntype DeadHelper struct{}\ntype LiveHelper struct{}\n",
                encoding="utf-8",
            )
            (pkg_b / "main.go").write_text(
                "package start\nfunc run() { _ = LiveHelper{} }\n",
                encoding="utf-8",
            )
            added = [
                {"file": "internal/di/extra.go", "line": 2, "text": "type DeadHelper struct{}"},
                {"file": "internal/di/extra.go", "line": 3, "text": "type LiveHelper struct{}"},
            ]
            dead = RM.detect_newly_exported_zero_caller_internals(root, added)
            self.assertEqual(len(dead), 1)
            self.assertEqual(dead[0]["symbol"], "DeadHelper")


if __name__ == "__main__":
    unittest.main()
