package sqlite

import (
	"context"
	"database/sql"
)

// migration moves the structure from To-1 to To inside one transaction
// (foreign keys off, so a rebuild does not cascade; foreign_key_check
// before commit).
type migration struct {
	Fn func(ctx context.Context, b *Backend, tx *sql.Tx) error
	To int
}

// migrations are the structural steps from the oldest supported schema up to
// the current schema, numbered consecutively. The schema is at its
// baseline, so there are none; a schema change adds its step here and the
// release after it removes the step again.
func migrations() []migration { return nil }
