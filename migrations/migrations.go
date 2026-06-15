// Package migrations holds the Postgres schema as numbered SQL files,
// embedded into the binary.
package migrations

import "embed"

// FS contains every NNNN_name.sql file in this directory.
//
//go:embed *.sql
var FS embed.FS
