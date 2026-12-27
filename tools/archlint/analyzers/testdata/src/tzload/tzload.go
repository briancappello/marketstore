package tzload

import "time"

var badPkgLoc, _ = time.LoadLocation("America/New_York") // want "do not discard time.LoadLocation error"

func badAssign() *time.Location {
	loc, _ := time.LoadLocation("America/New_York") // want "do not discard time.LoadLocation error"
	return loc
}

func goodLoad() (*time.Location, error) {
	return time.LoadLocation("America/New_York")
}
