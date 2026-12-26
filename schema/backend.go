package schema

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// FS provides the lock and directory operations used by file backends.
type FS interface {
	// Lock takes the lock called name for this process alone, until the
	// returned handle is closed. It fails while another process has it.
	Lock(name string) (io.Closer, error)
	Glob(pattern string) ([]string, error)
	Remove(name string) error
}

// Meta holds the schema version. Zero denotes a new, empty store.
type Meta struct {
	Schema int
}

// Backend persists rows. It does no validation,
// cascades, id issuing, usage merging or change capture: those are the
// application's. Write transactions are atomic and durable on Commit; read
// transactions see one committed state; Range follows index order; Open
// excludes other processes.
type Backend interface {
	// Open takes the exclusive lock, checks integrity and creates the
	// tables of a new store (Meta.Schema 0). The application then writes the
	// meta row with id 1 and d.Schema. An existing store at an older schema
	// is left for Migrate: call it before reading or writing rows.
	Open(ctx context.Context, fsys FS, d *Desc) (Meta, error)
	// Load reads the given tables in table order, each in key order, in
	// one read transaction.
	Load(ctx context.Context, tables []uint16, fn func(t uint16, row []any) error) error
	// Begin starts the single write transaction; a second one while it is open is an error, not
	// a wait. ctx bounds only Begin and the statements of the
	// transaction: Commit and Rollback never depend on it,
	// so a canceled caller always leaves the backend writable.
	Begin(ctx context.Context) (WTx, error)
	// Read runs fn in one consistent read transaction; reads may run
	// concurrently with each other and with the writer.
	Read(ctx context.Context, fn func(RTx) error) error
	// Export writes a consistent image. position, when not nil, derives
	// the image's opaque position from the meta row of the same read.
	Export(ctx context.Context, w io.Writer, position PositionFunc) (Meta, error)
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

// RestoreBackend replaces its contents with a staged copy in one write
// transaction.
type RestoreBackend interface {
	Backend
	// Candidate returns a new, unopened backend of the same kind for
	// staging a replacement. It uses neither this backend's location nor
	// its lock; Open it with the same descriptor, fill it, and pass it to
	// InstallCandidate. Closing it releases its resources, including any
	// temporary storage.
	Candidate() Backend
	// InstallCandidate atomically replaces every table of the open backend
	// with the rows of the open candidate. check runs inside the replacing
	// transaction before any row changes: target reads the current
	// contents, and candidate is the single read transaction the installed
	// rows come from. An error from check or from the copy leaves the
	// contents unchanged and is returned. A commit failure that does not
	// wrap ErrNotCommitted wraps ErrCommitUnknown.
	InstallCandidate(ctx context.Context, candidate Backend, check func(target, candidate RTx) error) error
}

// ColdBackend reads and replaces a stopped store, one that no process has
// open. Both methods take the backend's lock for as long as they use it.
type ColdBackend interface {
	RestoreBackend
	// OfflineRead runs fn in one read transaction of the stored data
	// without opening the backend and without changing the stored files;
	// recovery a durable backend would perform runs on a private copy. fn
	// is not called when no store or meta table exists.
	OfflineRead(ctx context.Context, fsys FS, d *Desc, fn func(RTx) error) error
	// OpenColdTarget opens the backend as Open does, then runs check on
	// the stored contents in one read transaction. On success the backend
	// is open for InstallCandidate and the other methods; finish closes
	// it and, unless preserve is set, removes a store this call created.
	// Only the first finish call acts; later ones return its result. On
	// error the backend is already finished without preserving.
	OpenColdTarget(ctx context.Context, fsys FS, d *Desc, check func(RTx) error) (finish func(preserve bool) error, err error)
}

// RTx reads. Rows returned belong to the caller.
type RTx interface {
	// Get returns the row with primary key pk, nil when none.
	Get(t uint16, pk []any) ([]any, error)
	// Range calls fn with the rows of index idx (0 = primary key) whose
	// key lies within the inclusive prefix bounds lo through hi (InRange), in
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
			return fmt.Errorf("schema: scan rows: %w", err)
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
	// backend accepts the next Begin call; any other leaves the outcome unknown
	// and requires recovery. Commit does not use Begin's context.
	Commit() error
	// Rollback ends the transaction without its writes, whatever Begin's
	// ctx did; the backend then accepts the next Begin call.
	Rollback()
}

// Driver names a backend factory for applications that select a driver explicitly.
type Driver struct {
	Open func(dsn string) (Backend, error)
	Name string
}

// Errors a backend wraps so the application can classify them.
var (
	// ErrConstraint means a unique index or a reference would be violated.
	// It wraps ErrNotCommitted on Commit.
	ErrConstraint = fmt.Errorf("store backend: constraint violated: %w", ErrNotCommitted)
	// ErrNotCommitted means Commit failed and the transaction is rolled back
	// (a constraint, a full disk, a busy database): not committed, the
	// backend writable again.
	ErrNotCommitted = errors.New("store backend: not committed")
	// ErrDisk means the medium is full or failing.
	ErrDisk = errors.New("store backend: disk error")
	// ErrCommitUnknown means a whole-store replacement (Import,
	// InstallCandidate) reached Commit but its outcome is unknown: reopen
	// and inspect the durable state before retrying.
	ErrCommitUnknown = errors.New("store backend: commit outcome unknown")
	// ErrLocked means another process holds the store.
	ErrLocked = errors.New("store backend: in use")
)
