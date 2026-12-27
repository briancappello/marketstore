// Command archlint runs MarketStore's custom go/analysis architectural
// analyzers across Go packages. Supports -fix (SuggestedFixes) and -json
// (for reviewing-agent metrics) via multichecker.
package main

import (
	"golang.org/x/tools/go/analysis/multichecker"

	"github.com/alpacahq/marketstore/v4/tools/archlint/analyzers"
)

func main() {
	multichecker.Main(analyzers.All()...)
}
