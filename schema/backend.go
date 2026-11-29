package schema

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// FS provides the lock and directory operations used by file backends.
type FS interface {
	Lock(name string) (io.Closer, error)
	Glob(pattern string) ([]string, error)
	Remove(name string) error
}

// Meta is what a backend reports of its data: the schema version (0 = a
// new, empty store), the cluster epoch and the last lsn. Images carry the
// same three in their header.
type Meta struct {
	Schema int
	Epoch  uint64
	LSN    uint64
}

// Backend persists rows. It does no validation,
// cascades, id issuing, usage merging or change capture: those are the
// engine's. Write transactions are atomic and durable on Commit; read
// transactions see one committed state; Range follows index order; Open
// excludes other processes.
type Backend interface {
	// Open takes the exclusive lock, checks integrity and creates the
	// tables of a new store (Meta.Schema 0). An existing store at an older
	// schema is left for Migrate.
	Open(ctx context.Context, fsys FS, d *Desc) (Meta, error)
	// Load reads the given tables in table order, each in key order, in
	// one read transaction.
	Load(ctx context.Context, tables []uint16, fn func(t uint16, row []any) error) error
	// Begin starts the single write transaction (the engine's writer
	// goroutine owns it); a second one while it is open is an error, not
	// a wait. ctx bounds only Begin and the statements of the
	// transaction: Commit and Rollback never depend on it,
	// so a cancelled caller always leaves the backend writable.
	Begin(ctx context.Context) (WTx, error)
	// Read runs fn in one consistent read transaction; reads may run
	// concurrently with each other and with the writer.
	Read(ctx context.Context, fn func(RTx) error) error
	// Export writes a consistent image.
	Export(ctx context.Context, w io.Writer) (Meta, error)
	// Import replaces every table with an image atomically, after the
	// image checksum has been verified.
	Import(ctx context.Context, r io.Reader, check ImageCheck) error
	// Migrate changes the structure between the given schema versions.
	// The storage engine rewrites the data.
	Migrate(ctx context.Context, from, to int) error
	Close() error
	// Drop deletes the data of the open backend for good and closes it
	// after any required export. The next
	// Open finds a new store. Each backend removes what it owns.
	Drop() error
}

// RTx reads. Rows returned belong to the caller.
type RTx interface {
	// Get returns the row with primary key pk, nil when none.
	Get(t uint16, pk []any) ([]any, error)
	// Range calls fn with the rows of index idx (0 = primary key) whose
	// key lies within the inclusive prefix bounds lo..hi (InRange), in
	// index then primary-key order, descending when desc, at most limit
	// rows (≤ 0: all), until fn returns false.
	Range(t uint16, idx uint16, lo, hi []any, desc bool, limit int, fn func(row []any) bool) error
}

// LoadTables reads the requested tables in order from one read transaction.
func LoadTables(r RTx, tables []uint16, fn func(uint16, []any) error) error {
	for _, t := range tables {
		var rowErr error
		if err := r.Range(t, 0, nil, nil, false, 0, func(row []any) bool {
			rowErr = fn(t, row)
			return rowErr == nil
		}); err != nil {
			return err
		}
		if rowErr != nil {
			return rowErr
		}
	}
	return nil
}

// WTx is the write transaction; reads see its own writes.
type WTx interface {
	RTx
	// Put inserts or replaces the row with the row's primary key.
	Put(t uint16, row []any) error
	// Delete removes the row with primary key pk (none: no-op).
	Delete(t uint16, pk []any) error
	// Commit makes the writes durable. An error that wraps
	// ErrNotCommitted means the transaction is rolled back and the
	// backend takes the next Begin; any other leaves the outcome unknown
	// and requires recovery. Commit does not use Begin's context.
	Commit() error
	// Rollback ends the transaction without its writes, whatever Begin's
	// ctx did; the backend then takes the next Begin.
	Rollback()
}

// Driver names a backend factory for applications that select a driver explicitly.
type Driver struct {
	Open func(dsn string) (Backend, error)
	Name string
}

// Errors a backend wraps so the engine can classify them.
var (
	// ErrConstraint means a unique index or a reference would be violated
	// (the engine's validation missed it).
	// It wraps ErrNotCommitted on Commit.
	ErrConstraint = fmt.Errorf("store backend: constraint violated: %w", ErrNotCommitted)
	// ErrNotCommitted means Commit failed and the transaction is rolled back
	// (a constraint, a full disk, a busy database): not committed, the
	// backend writable again.
	ErrNotCommitted = errors.New("store backend: not committed")
	// ErrDisk means the medium is full or failing; the engine turns read-only.
	ErrDisk = errors.New("store backend: disk error")
	// ErrLocked means another process holds the store.
	ErrLocked = errors.New("store backend: in use")
)
