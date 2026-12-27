// Package analyzers implements custom go/analysis checks enforcing
// MarketStore's dakimura-aligned architectural conventions (DI via internal/di,
// master-only refdata migrations, bounded HTTP clients/servers, checked tzdata
// loads, and fail-closed Postgres test skips) with actionable remediation
// diagnostics and SuggestedFixes (-fix).
package analyzers

import (
	"go/ast"
	"go/token"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// All returns the canonical ordered set of MarketStore archlint analyzers.
func All() []*analysis.Analyzer {
	return []*analysis.Analyzer{
		MasterOnlyMigrateAnalyzer,
		HTTPBoundsAnalyzer,
		TZLoadAnalyzer,
		UngatedRefdataSkipAnalyzer,
		CoreGlobalsAnalyzer,
	}
}

func isTestFile(pass *analysis.Pass, pos token.Pos) bool {
	if !pos.IsValid() {
		return false
	}
	return strings.HasSuffix(pass.Fset.Position(pos).Filename, "_test.go")
}

func unwrapParens(expr ast.Expr) ast.Expr {
	for {
		p, ok := expr.(*ast.ParenExpr)
		if !ok {
			return expr
		}
		expr = p.X
	}
}
