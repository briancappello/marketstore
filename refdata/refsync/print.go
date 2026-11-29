package refsync

import (
	"fmt"
	"io"
	"sort"
	"strings"
)

// Print writes the report for a person: every count, and the affected
// tickers.
func (rep Report) Print(w io.Writer) {
	title := "Reference-data sync"
	if rep.Dry {
		title += " (dry run: nothing written)"
	}
	fmt.Fprintln(w, title)
	fmt.Fprintf(w, "vendor sizes: %s\n", kv(rep.VendorSizes))

	fmt.Fprintln(w, "\nuniverse:")
	if rep.Aborted != "" {
		fmt.Fprintf(w, "  aborted, nothing changed: %s\n", rep.Aborted)
	} else {
		fmt.Fprintf(w, "  counts: %s\n", kv(rep.UniverseCounts))
		list(w, "new", rep.New)
		list(w, "delisted or reused", rep.Closed)
		list(w, "renamed or returned", rep.Renamed)
		list(w, "deactivated", rep.Deactivated)
		list(w, "reactivated", rep.Reactivated)
		list(w, "skipped (unknown exchange)", rep.SkippedExchange)
	}

	if rep.Dry && (rep.Classification != nil || len(rep.Indexes) > 0) {
		fmt.Fprintln(w, "\n(classification and indexes below are computed on today's universe: the dry run applied none of the changes above)")
	}
	if c := rep.Classification; c != nil {
		fmt.Fprintln(w, "\nclassification:")
		fmt.Fprintf(w, "  equities %d, yahoo fetched %d, sic fetched %d\n", c.Equities, c.YahooFetched, c.SICFetched)
		status := map[string]int{}
		for k, v := range c.YahooStatus {
			status[string(k)] = v
		}
		fmt.Fprintf(w, "  yahoo: %s\n", kv(status))
		sources := map[string]int{}
		for k, v := range c.Apply.Sources {
			if k == "" {
				k = "none"
			}
			sources[k] = v
		}
		fmt.Fprintf(w, "  sources: %s\n", kv(sources))
		fmt.Fprintf(w, "  changed %d, cleared %d\n", c.Apply.Changed, c.Apply.Cleared)
		list(w, "removed sectors", c.Apply.RemovedSectors)
		list(w, "removed industries", c.Apply.RemovedIndustries)
	}

	if len(rep.Indexes) > 0 {
		fmt.Fprintln(w, "\nindexes:")
		for _, ix := range rep.Indexes {
			if ix.Err != nil {
				fmt.Fprintf(w, "  %-7s unchanged: %v\n", ix.Ticker, ix.Err)
				continue
			}
			fmt.Fprintf(w, "  %-7s members %d, added %d, ended %d", ix.Ticker, ix.Members, ix.Added, ix.Ended)
			if len(ix.Unresolved) > 0 {
				fmt.Fprintf(w, ", unresolved %s", strings.Join(ix.Unresolved, " "))
			}
			fmt.Fprintln(w)
		}
	}

	if len(rep.Errors) > 0 {
		fmt.Fprintln(w, "\nerrors:")
		for _, e := range rep.Errors {
			fmt.Fprintf(w, "  %s\n", e)
		}
	}
}

func list(w io.Writer, label string, tickers []string) {
	if len(tickers) == 0 {
		return
	}
	fmt.Fprintf(w, "  %s (%d): %s\n", label, len(tickers), strings.Join(tickers, " "))
}

func kv(m map[string]int) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%d", k, m[k])
	}
	return strings.Join(parts, " ")
}
