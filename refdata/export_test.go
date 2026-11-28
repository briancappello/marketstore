package refdata

// MigrateFS and StatusFS run against a given migration history instead of the
// embedded one.
var (
	MigrateFS = migrate
	StatusFS  = status
)
