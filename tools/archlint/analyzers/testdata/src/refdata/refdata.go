package refdata

import "context"

func OpenAndMigrate(_ context.Context, _ string) (any, error) { return nil, nil }
func Open(_ context.Context, _ string) (any, error)           { return nil, nil }
func Default() any                                            { return nil }
