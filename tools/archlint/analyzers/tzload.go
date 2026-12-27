package analyzers

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// TZLoadAnalyzer flags discarded errors from time.LoadLocation(...) in
// non-test code (e.g. `var ny, _ = time.LoadLocation("America/New_York")`).
// A nil *time.Location later panics inside time.Time.In(loc).
var TZLoadAnalyzer = &analysis.Analyzer{
	Name:     "tzload",
	Doc:      "forbids discarding the error return from time.LoadLocation",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runTZLoad,
}

func runTZLoad(pass *analysis.Pass) (any, error) {
	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.ValueSpec)(nil), (*ast.AssignStmt)(nil)}, func(n ast.Node) {
		if isTestFile(pass, n.Pos()) {
			return
		}
		switch node := n.(type) {
		case *ast.ValueSpec:
			if len(node.Names) == 2 && len(node.Values) == 1 && node.Names[1].Name == "_" {
				if isTimeLoadLocationCall(pass.TypesInfo, node.Values[0]) {
					reportTZLoad(pass, node.Values[0])
				}
			}
		case *ast.AssignStmt:
			if len(node.Lhs) == 2 && len(node.Rhs) == 1 {
				if ident, ok := node.Lhs[1].(*ast.Ident); ok && ident.Name == "_" {
					if isTimeLoadLocationCall(pass.TypesInfo, node.Rhs[0]) {
						reportTZLoad(pass, node.Rhs[0])
					}
				}
			}
		}
	})
	return nil, nil
}

func isTimeLoadLocationCall(info *types.Info, expr ast.Expr) bool {
	call, ok := unwrapParens(expr).(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := unwrapParens(call.Fun).(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "LoadLocation" {
		return false
	}
	fn, ok := info.Uses[sel.Sel].(*types.Func)
	return ok && fn.Pkg() != nil && fn.Pkg().Path() == "time"
}

func reportTZLoad(pass *analysis.Pass, expr ast.Expr) {
	pass.Report(analysis.Diagnostic{
		Pos: expr.Pos(),
		End: expr.End(),
		Message: "do not discard time.LoadLocation error; handle the error or fail explicitly " +
			"so missing tzdata cannot cause a nil *time.Location panic (docs/go-architecture-conventions.md)",
	})
}
