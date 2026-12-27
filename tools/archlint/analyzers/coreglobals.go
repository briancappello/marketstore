package analyzers

import (
	"fmt"
	"go/ast"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// CoreGlobalsAnalyzer enforces dakimura's internal/di dependency-injection
// discipline on modern core packages by forbidding direct access to legacy
// global singletons (executor.ThisInstance, utils.InstanceConfig, refdata.Default).
var CoreGlobalsAnalyzer = &analysis.Analyzer{
	Name:     "coreglobals",
	Doc:      "forbids global singleton access (ThisInstance, InstanceConfig, refdata.Default) in modern core packages",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runCoreGlobals,
}

func isModernCorePkg(pkgPath string) bool {
	if pkgPath == "coreglobals" {
		return true
	}
	const modPrefix = "github.com/alpacahq/marketstore/v4/"
	rel, ok := strings.CutPrefix(pkgPath, modPrefix)
	if !ok {
		return false
	}
	for _, prefix := range []string{
		"refdata",
		"replication",
		"corpaction",
		"utils/agg",
		"utils/wscodec",
		"plugins",
	} {
		if rel == prefix || strings.HasPrefix(rel, prefix+"/") {
			return true
		}
	}
	return false
}

func runCoreGlobals(pass *analysis.Pass) (any, error) {
	if !isModernCorePkg(pass.Pkg.Path()) {
		return nil, nil
	}
	// refdata itself defines Default() and SetDefault() for plugin compatibility.
	isRefdataRoot := pass.Pkg.Path() == "github.com/alpacahq/marketstore/v4/refdata"

	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.SelectorExpr)(nil)}, func(n ast.Node) {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok || isTestFile(pass, sel.Pos()) {
			return
		}
		obj := pass.TypesInfo.Uses[sel.Sel]
		if obj == nil || obj.Pkg() == nil {
			return
		}
		pkg := obj.Pkg().Path()
		name := obj.Name()

		switch {
		case (pkg == "executor" || strings.HasSuffix(pkg, "/executor")) && name == "ThisInstance":
			reportCoreGlobal(pass, sel, "executor.ThisInstance")
		case (pkg == "utils" || strings.HasSuffix(pkg, "/utils")) && name == "InstanceConfig":
			reportCoreGlobal(pass, sel, "utils.InstanceConfig")
		case !isRefdataRoot && (pkg == "refdata" || strings.HasSuffix(pkg, "/refdata")) && name == "Default":
			reportCoreGlobal(pass, sel, "refdata.Default()")
		}
	})
	return nil, nil
}

func reportCoreGlobal(pass *analysis.Pass, node ast.Node, sym string) {
	pass.Report(analysis.Diagnostic{
		Pos: node.Pos(),
		End: node.End(),
		Message: fmt.Sprintf(
			"do not access global singleton %s in modern core packages; inject the dependency explicitly via internal/di.Container constructor parameters (docs/go-architecture-conventions.md)",
			sym,
		),
	})
}
