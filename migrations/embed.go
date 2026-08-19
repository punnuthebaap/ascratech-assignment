// Package migrations embeds the SQL schema migrations into the binary.
//
// Embedding rather than shipping a directory alongside the binary means the
// container image cannot drift from the schema it expects: there is exactly one
// artefact, and it carries its own migrations.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
