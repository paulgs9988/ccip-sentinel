// Package db exposes the database migrations compiled into the sentinel binary.
package db

import "embed"

// Migrations contains every forward-only database migration.
//
//go:embed migrations/*.sql
var Migrations embed.FS
