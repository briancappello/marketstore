package masteronlymigrate

import (
	"context"
	"refdata"
)

func badCaller(ctx context.Context) {
	_, _ = refdata.OpenAndMigrate(ctx, "dsn") // want "refdata.OpenAndMigrate may only be called by the master startup path"
}

func goodCaller(ctx context.Context) {
	_, _ = refdata.Open(ctx, "dsn")
}
