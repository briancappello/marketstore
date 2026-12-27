package analyzers

import (
	"go/ast"
	"go/token"
	"go/types"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// UngatedRefdataSkipAnalyzer flags t.Skip/t.Skipf/t.SkipNow calls in refdata
// Postgres tests that check REFDATA_TEST_DSN without also honoring
// REFDATA_REQUIRE_POSTGRES_TESTS=1 fail-closed.
var UngatedRefdataSkipAnalyzer = &analysis.Analyzer{
	Name:     "ungatedrefdataskip",
	Doc:      "forbids ungated t.Skip in refdata Postgres tests that omit REFDATA_REQUIRE_POSTGRES_TESTS",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runUngatedRefdataSkip,
}

func runUngatedRefdataSkip(pass *analysis.Pass) (any, error) {
	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.FuncDecl)(nil)}, func(n ast.Node) {
		fd, ok := n.(*ast.FuncDecl)
		if !ok || fd.Body == nil {
			return
		}
		isRefdataHelper := strings.HasSuffix(pass.Pkg.Path(), "/refdata/refdatatest") || pass.Pkg.Path() == "refdatatest"
		if !isRefdataHelper && !isTestFile(pass, fd.Pos()) {
			return
		}
		mentionsDSN := blockContainsStringLiteral(fd.Body, "REFDATA_TEST_DSN") ||
			blockReferencesIdent(fd.Body, "EnvDSN")
		if !mentionsDSN {
			return
		}
		if blockContainsStringLiteral(fd.Body, "REFDATA_REQUIRE_POSTGRES_TESTS") ||
			blockReferencesIdent(fd.Body, "EnvRequirePostgres") {
			return
		}

		ast.Inspect(fd.Body, func(child ast.Node) bool {
			call, ok := child.(*ast.CallExpr)
			if !ok {
				return true
			}
			if isTestingSkipCall(pass.TypesInfo, call) {
				pass.Report(analysis.Diagnostic{
					Pos: call.Pos(),
					End: call.End(),
					Message: "refdata Postgres test calls t.Skip without checking REFDATA_REQUIRE_POSTGRES_TESTS; " +
						"fail closed with t.Fatalf when REFDATA_REQUIRE_POSTGRES_TESTS=1 (AGENTS.md)",
				})
			}
			return true
		})
	})
	return nil, nil
}

func blockContainsStringLiteral(root ast.Node, needle string) bool {
	found := false
	ast.Inspect(root, func(n ast.Node) bool {
		if found {
			return false
		}
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		if val, err := strconv.Unquote(lit.Value); err == nil && strings.Contains(val, needle) {
			found = true
			return false
		}
		return true
	})
	return found
}

func blockReferencesIdent(root ast.Node, name string) bool {
	found := false
	ast.Inspect(root, func(n ast.Node) bool {
		if found {
			return false
		}
		if id, ok := n.(*ast.Ident); ok && id.Name == name {
			found = true
			return false
		}
		return true
	})
	return found
}

func isTestingSkipCall(info *types.Info, call *ast.CallExpr) bool {
	sel, ok := unwrapParens(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	switch sel.Sel.Name {
	case "Skip", "Skipf", "SkipNow":
	default:
		return false
	}
	selInfo := info.Selections[sel]
	if selInfo == nil {
		return false
	}
	named := derefNamed(selInfo.Recv())
	if named == nil || named.Obj() == nil || named.Obj().Pkg() == nil {
		return false
	}
	if named.Obj().Pkg().Path() != "testing" {
		return false
	}
	switch named.Obj().Name() {
	case "T", "B", "F", "TB", "common":
		return true
	default:
		return false
	}
}
