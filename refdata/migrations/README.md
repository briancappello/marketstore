# market schema migrations

Migrations of the `market` schema, applied by marketstore on the master at
startup and by `marketstore tool refdata migrate`. They are embedded in the
binary.

- One file per version: `NNNNN_description.sql`, numbered without gaps.
  Version 1, `00001_adopt`, is a Go migration in `../adopt.go`, because it
  branches between adopting existing tables and creating them.
- goose's SQL format: a `-- +goose Up` section. Migrations are never reverted
  (no `Down` section): roll back by restoring a backup.
- Qualify every object with the schema (`market.security`), since the role's
  `search_path` is not changed.
- Never edit a migration that has been applied to taichi. Add a new one.
