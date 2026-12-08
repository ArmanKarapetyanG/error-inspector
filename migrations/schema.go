// Package migrations embeds the forward-only application schema.
package migrations

import "embed"

//go:embed inspector/*.sql
var Files embed.FS
