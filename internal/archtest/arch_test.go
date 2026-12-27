package archtest_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const modulePrefix = "github.com/alpacahq/marketstore/v4/"

// coreTopLevelDirs are the core MarketStore directories governed by
// core-no-contrib and singleton-contraction ratchets.
var coreTopLevelDirs = []string{
	"catalog",
	"corpaction",
	"executor",
	"frontend",
	"internal/di",
	"metrics",
	"models",
	"planner",
	"plugins",
	"refdata",
	"replication",
	"sqlparser",
	"uda",
	"utils",
}

// allowedCoreContribImports is a strict fail-closed contraction ratchet of the
// only remaining core -> contrib imports (legacy sqlparser candlers). Adding
// any new core -> contrib import fails immediately; removing a legacy import
// without deleting its ratchet entry also fails immediately.
var allowedCoreContribImports = map[string][]string{
	"sqlparser/registry.go": {
		"contrib/candler/candlecandler",
		"contrib/candler/tickcandler",
	},
}

// coreSingletonRatchet is a strict monotonic contraction ratchet of non-test
// core references to legacy global singletons (executor.ThisInstance,
// utils.InstanceConfig, and refdata.Default) outside their defining files
// (executor/instance.go, utils/config.go, refdata/default.go).
//
// Modern packages (refdata, replication, corpaction, utils/agg, utils/wscodec,
// plugins) MUST remain at 0. New files may never be added here; when existing
// files are migrated to internal/di injection, tighten their count or remove
// them.
var coreSingletonRatchet = map[string]int{
	"cmd/start/main.go":         2,
	"executor/readvariable.go":  2,
	"executor/scanner.go":       1,
	"executor/writer.go":        5,
	"frontend/grpc.go":          1,
	"frontend/list_symbols.go":  1,
	"frontend/query.go":         1,
	"frontend/session_facts.go": 1,
	"frontend/write.go":         1,
	"planner/planner.go":        2,
	"utils/io/timeindex.go":     2,
}

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func walkNonTestGoFiles(t *testing.T, root string, dirs []string) []string {
	t.Helper()
	var files []string
	for _, dir := range dirs {
		absDir := filepath.Join(root, dir)
		if _, err := os.Stat(absDir); err != nil {
			continue
		}
		err := filepath.WalkDir(absDir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				base := d.Name()
				if base == "testdata" || base == "parser" || base == ".git" {
					return filepath.SkipDir
				}
				return nil
			}
			name := d.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return nil
			}
			if name == "sqlparsetree_old.go" || name == "visitorcodegenerated.go" {
				return nil
			}
			files = append(files, path)
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", dir, err)
		}
	}
	sort.Strings(files)
	return files
}

func relSlash(t *testing.T, root, path string) string {
	t.Helper()
	rel, err := filepath.Rel(root, path)
	if err != nil {
		t.Fatalf("rel path %s: %v", path, err)
	}
	return filepath.ToSlash(rel)
}

// TestArch_CoreNoContribImports enforces that core MarketStore packages never
// import contrib/ plugins, except the explicitly ratcheted legacy sqlparser
// candler entries.
func TestArch_CoreNoContribImports(t *testing.T) {
	root := repoRoot(t)
	files := walkNonTestGoFiles(t, root, coreTopLevelDirs)
	fset := token.NewFileSet()

	actual := make(map[string][]string)
	for _, file := range files {
		parsed, err := parser.ParseFile(fset, file, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		var contribImps []string
		for _, imp := range parsed.Imports {
			unq, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				continue
			}
			if relImp, ok := strings.CutPrefix(unq, modulePrefix); ok && strings.HasPrefix(relImp, "contrib/") {
				contribImps = append(contribImps, relImp)
			}
		}
		if len(contribImps) > 0 {
			sort.Strings(contribImps)
			actual[relSlash(t, root, file)] = contribImps
		}
	}

	violations := evaluateImportRatchet(actual, allowedCoreContribImports)
	if len(violations) > 0 {
		t.Fatalf("core -> contrib import boundary violations:\n- %s", strings.Join(violations, "\n- "))
	}

	t.Run("RatchetFailsClosed", func(t *testing.T) {
		errs := evaluateImportRatchet(
			map[string][]string{
				"replication/driver.go": {"contrib/massive/worker"},
				"sqlparser/registry.go": {"contrib/candler/candlecandler"},
			},
			map[string][]string{
				"sqlparser/registry.go": {"contrib/candler/candlecandler", "contrib/candler/tickcandler"},
				"uda/adjust/old.go":     {"contrib/ice/enum"},
			},
		)
		if len(errs) != 3 {
			t.Fatalf("expected 3 violations (new import, stale entry, stale file), got %d: %v", len(errs), errs)
		}
	})
}

func evaluateImportRatchet(actual, allowed map[string][]string) []string {
	var violations []string
	for file, got := range actual {
		want, ok := allowed[file]
		if !ok {
			violations = append(violations, fmt.Sprintf("forbidden core -> contrib import in %s: %v", file, got))
			continue
		}
		for _, imp := range got {
			if !slices.Contains(want, imp) {
				violations = append(violations, fmt.Sprintf("new forbidden core -> contrib import in %s: %s", file, imp))
			}
		}
		for _, imp := range want {
			if !slices.Contains(got, imp) {
				violations = append(violations, fmt.Sprintf("stale allowedCoreContribImports entry in %s: %s (remove it)", file, imp))
			}
		}
	}
	for file := range allowed {
		if _, ok := actual[file]; !ok {
			violations = append(violations, fmt.Sprintf("stale allowedCoreContribImports file %s: no longer imports contrib (remove it)", file))
		}
	}
	sort.Strings(violations)
	return violations
}

// TestArch_FrontendUsesInjectedWriter enforces that frontend handlers never
// bypass the DI-injected frontend.Writer (which on a replica is ErrorWriter,
// refusing writes) by calling executor.WriteCSM directly.
func TestArch_FrontendUsesInjectedWriter(t *testing.T) {
	root := repoRoot(t)
	files := walkNonTestGoFiles(t, root, []string{"frontend"})
	fset := token.NewFileSet()

	var violations []string
	for _, file := range files {
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		execAliases := importAliases(parsed, modulePrefix+"executor")
		if len(execAliases) == 0 {
			continue
		}
		ast.Inspect(parsed, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "WriteCSM" {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if ok && execAliases[ident.Name] {
				pos := fset.Position(sel.Pos())
				violations = append(violations, fmt.Sprintf("%s:%d: frontend must write via injected s.writer.WriteCSM, never %s.WriteCSM (bypasses replica ErrorWriter)",
					relSlash(t, root, file), pos.Line, ident.Name))
			}
			return true
		})
	}
	if len(violations) > 0 {
		t.Fatalf("frontend replica-write-guard violations:\n- %s", strings.Join(violations, "\n- "))
	}
}

// TestArch_CoreSingletonRatchet enforces a monotonic contraction ratchet on
// legacy global singleton references (executor.ThisInstance,
// utils.InstanceConfig, refdata.Default) across core packages and cmd/start.
func TestArch_CoreSingletonRatchet(t *testing.T) {
	root := repoRoot(t)
	dirs := append(slices.Clone(coreTopLevelDirs), "cmd/start")
	files := walkNonTestGoFiles(t, root, dirs)
	fset := token.NewFileSet()

	// Defining files where the legacy globals themselves are declared/initialized.
	definingFiles := map[string]bool{
		"executor/instance.go": true,
		"utils/config.go":      true,
		"refdata/default.go":   true,
	}

	actual := make(map[string]int)
	for _, file := range files {
		rel := relSlash(t, root, file)
		if definingFiles[rel] {
			continue
		}
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		execAliases := importAliases(parsed, modulePrefix+"executor")
		utilsAliases := importAliases(parsed, modulePrefix+"utils")
		refdataAliases := importAliases(parsed, modulePrefix+"refdata")
		inExecutorPkg := strings.HasPrefix(rel, "executor/") && !strings.Contains(strings.TrimPrefix(rel, "executor/"), "/")
		inUtilsPkg := strings.HasPrefix(rel, "utils/") && !strings.Contains(strings.TrimPrefix(rel, "utils/"), "/")

		count := 0
		ast.Inspect(parsed, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.SelectorExpr:
				ident, ok := node.X.(*ast.Ident)
				if !ok {
					return true
				}
				switch {
				case execAliases[ident.Name] && node.Sel.Name == "ThisInstance":
					count++
				case utilsAliases[ident.Name] && node.Sel.Name == "InstanceConfig":
					count++
				case refdataAliases[ident.Name] && node.Sel.Name == "Default":
					count++
				}
			case *ast.Ident:
				if inExecutorPkg && node.Name == "ThisInstance" {
					count++
				}
				if inUtilsPkg && node.Name == "InstanceConfig" {
					count++
				}
			}
			return true
		})
		if count > 0 {
			actual[rel] = count
		}
	}

	violations := evaluateCountRatchet(actual, coreSingletonRatchet)
	if len(violations) > 0 {
		t.Fatalf("core singleton ratchet failed:\n- %s", strings.Join(violations, "\n- "))
	}

	t.Run("RatchetFailsClosed", func(t *testing.T) {
		errs := evaluateCountRatchet(
			map[string]int{
				"a.go":   2,
				"b.go":   3,
				"c.go":   1,
				"new.go": 1,
			},
			map[string]int{
				"a.go":     2,
				"b.go":     2,
				"c.go":     2,
				"clean.go": 1,
			},
		)
		if len(errs) != 4 {
			t.Fatalf("expected 4 ratchet violations (new file, regression, tighten, stale), got %d: %v", len(errs), errs)
		}
	})
}

func evaluateCountRatchet(actual, expected map[string]int) []string {
	var violations []string
	for file, got := range actual {
		want, ok := expected[file]
		switch {
		case !ok:
			violations = append(violations, fmt.Sprintf("new global singleton reference in %s (%d); inject dependency via internal/di.Container instead", file, got))
		case got > want:
			violations = append(violations, fmt.Sprintf("global singleton references increased in %s: got %d > ratchet %d", file, got, want))
		case got < want:
			violations = append(violations, fmt.Sprintf("stale coreSingletonRatchet ceiling in %s: got %d < ratchet %d (tighten to %d)", file, got, want, got))
		}
	}
	for file := range expected {
		if _, ok := actual[file]; !ok {
			violations = append(violations, fmt.Sprintf("stale coreSingletonRatchet entry %s: file is now clean (remove it)", file))
		}
	}
	sort.Strings(violations)
	return violations
}

// TestArch_PluginBuildABIConsistency verifies every active contrib plugin
// Makefile propagates GOFLAGS (preserving -tags=netgo -trimpath) and builds
// with -buildmode=plugin so plugin.Open() never fails with build-ID drift.
func TestArch_PluginBuildABIConsistency(t *testing.T) {
	root := repoRoot(t)
	activePlugins := []string{
		"contrib/massive/Makefile",
		"contrib/ondiskagg/Makefile",
		"contrib/stream/Makefile",
		"contrib/streamreplay/Makefile",
		"contrib/watchlist/Makefile",
	}
	for _, rel := range activePlugins {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		text := string(raw)
		if !strings.Contains(text, "-buildmode=plugin") {
			t.Errorf("%s must build with -buildmode=plugin", rel)
		}
		if !strings.Contains(text, `GOFLAGS="$(GOFLAGS)"`) {
			t.Errorf(`%s must propagate GOFLAGS="$(GOFLAGS)" to preserve -tags=netgo -trimpath ABI compatibility`, rel)
		}
	}
}

func importAliases(f *ast.File, targetPath string) map[string]bool {
	aliases := make(map[string]bool)
	for _, imp := range f.Imports {
		unq, err := strconv.Unquote(imp.Path.Value)
		if err != nil || unq != targetPath {
			continue
		}
		if imp.Name != nil {
			if imp.Name.Name != "_" && imp.Name.Name != "." {
				aliases[imp.Name.Name] = true
			}
		} else {
			parts := strings.Split(targetPath, "/")
			aliases[parts[len(parts)-1]] = true
		}
	}
	return aliases
}
