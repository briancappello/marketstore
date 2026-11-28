package refdata

import _ "embed" // for BootstrapSQL

// BootstrapSQL is refdata/bootstrap.sql: the one-off superuser setup of roles,
// the schema and table ownership that precedes the first migration.
//
//go:embed bootstrap.sql
var BootstrapSQL string

// Roles the bootstrap creates, and the Python stack's existing role, which
// the migrations grant read access to.
const (
	OwnerRole  = "marketstore"
	ReaderRole = "market_reader"
	AppRole    = "fa_techan"
)
