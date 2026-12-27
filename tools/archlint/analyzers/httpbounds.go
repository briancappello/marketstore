package analyzers

import (
	"go/ast"
	"go/token"
	"go/types"
	"strconv"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// HTTPBoundsAnalyzer flags zero-value http.Client{} literals and http.Server{}
// literals omitting ReadHeaderTimeout in non-test code, with -fix support.
var HTTPBoundsAnalyzer = &analysis.Analyzer{
	Name:     "httpbounds",
	Doc:      "forbids zero-value http.Client{} and http.Server{} missing ReadHeaderTimeout",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runHTTPBounds,
}

func runHTTPBounds(pass *analysis.Pass) (any, error) {
	fileHasTimeImport := make(map[*token.File]bool, len(pass.Files))
	for _, f := range pass.Files {
		tf := pass.Fset.File(f.Pos())
		if tf == nil {
			continue
		}
		for _, imp := range f.Imports {
			if unq, err := strconv.Unquote(imp.Path.Value); err == nil && unq == "time" && imp.Name == nil {
				fileHasTimeImport[tf] = true
				break
			}
		}
	}

	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.CompositeLit)(nil)}, func(n ast.Node) {
		lit, ok := n.(*ast.CompositeLit)
		if !ok || isTestFile(pass, lit.Pos()) {
			return
		}
		named := derefNamed(pass.TypesInfo.TypeOf(lit))
		if named == nil || named.Obj() == nil || named.Obj().Pkg() == nil {
			return
		}
		if named.Obj().Pkg().Path() != "net/http" {
			return
		}

		switch named.Obj().Name() {
		case "Client":
			if len(lit.Elts) == 0 {
				pass.Report(analysis.Diagnostic{
					Pos: lit.Pos(),
					End: lit.End(),
					Message: "zero-value http.Client{} has no timeout or transport bounds; " +
						"set an explicit Timeout or Transport (docs/go-architecture-conventions.md)",
				})
			}
		case "Server":
			if !compositeLitHasField(lit, "ReadHeaderTimeout") {
				diag := analysis.Diagnostic{
					Pos: lit.Pos(),
					End: lit.End(),
					Message: "http.Server literal omits ReadHeaderTimeout; " +
						"set ReadHeaderTimeout explicitly to guard against slowloris stalls (docs/go-architecture-conventions.md)",
				}
				if tf := pass.Fset.File(lit.Pos()); tf != nil && fileHasTimeImport[tf] {
					diag.SuggestedFixes = []analysis.SuggestedFix{suggestReadHeaderTimeout(pass, lit)}
				}
				pass.Report(diag)
			}
		}
	})
	return nil, nil
}

func derefNamed(t types.Type) *types.Named {
	if t == nil {
		return nil
	}
	if ptr, ok := t.(*types.Pointer); ok {
		t = ptr.Elem()
	}
	named, _ := t.(*types.Named)
	return named
}

func compositeLitHasField(lit *ast.CompositeLit, field string) bool {
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if ident, ok := kv.Key.(*ast.Ident); ok && ident.Name == field {
			return true
		}
	}
	return false
}

func suggestReadHeaderTimeout(pass *analysis.Pass, lit *ast.CompositeLit) analysis.SuggestedFix {
	if len(lit.Elts) == 0 {
		return analysis.SuggestedFix{
			Message: "add ReadHeaderTimeout: 10 * time.Second",
			TextEdits: []analysis.TextEdit{{
				Pos:     lit.Lbrace + 1,
				End:     lit.Rbrace,
				NewText: []byte("ReadHeaderTimeout: 10 * time.Second"),
			}},
		}
	}
	lLine := pass.Fset.Position(lit.Lbrace).Line
	rLine := pass.Fset.Position(lit.Rbrace).Line
	last := lit.Elts[len(lit.Elts)-1]
	if lLine == rLine {
		return analysis.SuggestedFix{
			Message: "add ReadHeaderTimeout: 10 * time.Second",
			TextEdits: []analysis.TextEdit{{
				Pos:     last.End(),
				End:     lit.Rbrace,
				NewText: []byte(", ReadHeaderTimeout: 10 * time.Second"),
			}},
		}
	}
	return analysis.SuggestedFix{
		Message: "add ReadHeaderTimeout: 10 * time.Second",
		TextEdits: []analysis.TextEdit{{
			Pos:     lit.Rbrace,
			End:     lit.Rbrace,
			NewText: []byte("\tReadHeaderTimeout: 10 * time.Second,\n"),
		}},
	}
}
