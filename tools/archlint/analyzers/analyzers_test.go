package analyzers_test

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"

	"github.com/alpacahq/marketstore/v4/tools/archlint/analyzers"
)

func TestMasterOnlyMigrateAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.MasterOnlyMigrateAnalyzer, "masteronlymigrate")
}

func TestHTTPBoundsAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.RunWithSuggestedFixes(t, testdata, analyzers.HTTPBoundsAnalyzer, "httpbounds")
}

func TestTZLoadAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.TZLoadAnalyzer, "tzload")
}

func TestUngatedRefdataSkipAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.UngatedRefdataSkipAnalyzer, "ungatedrefdataskip")
}

func TestCoreGlobalsAnalyzer(t *testing.T) {
	testdata := analysistest.TestData()
	analysistest.Run(t, testdata, analyzers.CoreGlobalsAnalyzer, "coreglobals")
}
