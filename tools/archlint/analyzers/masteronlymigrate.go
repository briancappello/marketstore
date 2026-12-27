package analyzers

import (
	"go/ast"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// MasterOnlyMigrateAnalyzer enforces that refdata.OpenAndMigrate is only
// invoked from the master startup wiring in internal/di (and refdata itself).
// Replicas and tools must use refdata.Open + CheckVersion.
var MasterOnlyMigrateAnalyzer = &analysis.Analyzer{
	Name:     "masteronlymigrate",
	Doc:      "forbids calling refdata.OpenAndMigrate outside internal/di (master startup path)",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runMasterOnlyMigrate,
}

func runMasterOnlyMigrate(pass *analysis.Pass) (any, error) {
	pkgPath := pass.Pkg.Path()
	if strings.HasSuffix(pkgPath, "/internal/di") ||
		strings.HasSuffix(pkgPath, "/refdata") ||
		pkgPath == "refdata" {
		return nil, nil
	}

	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.SelectorExpr)(nil)}, func(n ast.Node) {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok || isTestFile(pass, sel.Pos()) || sel.Sel.Name != "OpenAndMigrate" {
			return
		}
		fn, ok := pass.TypesInfo.Uses[sel.Sel].(*types.Func)
		if !ok || fn.Pkg() == nil {
			return
		}
		if fn.Pkg().Path() == "refdata" || strings.HasSuffix(fn.Pkg().Path(), "/refdata") {
			pass.Report(analysis.Diagnostic{
				Pos: sel.Pos(),
				End: sel.End(),
				Message: "refdata.OpenAndMigrate may only be called by the master startup path (internal/di); " +
					"use refdata.Open + CheckVersion everywhere else (docs/go-architecture-conventions.md)",
			})
		}
	})
	return nil, nil
}
