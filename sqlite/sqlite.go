// Package sqlite is the SQLite store backend, using a pure Go driver.
// DDL and statements are generated from the table description.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/djylb/rowstore/schema"
)

var (
	errAlreadyOpen          = errors.New("sqlite: backend already open")
	errDriverUnavailable    = errors.New("sqlite: driver unavailable on this platform")
	errDropClosed           = errors.New("sqlite: drop of a closed backend")
	errForeignKeyViolations = errors.New("foreign key violations")
	errInvalidIndexBounds   = errors.New("bounds")
	errInvalidTable         = errors.New("sqlite: table")
	errMissingCapture       = errors.New("written but not captured")
	errMissingFS            = errors.New("sqlite: FS is required")
	errMissingPath          = errors.New("sqlite: Path is required")
	errNoMigration          = errors.New("sqlite: no migration")
	errOldSQLite            = errors.New("older than 3.35")
	errQuickCheck           = errors.New("sqlite: quick_check")
	errSameCandidate        = errors.New("sqlite: candidate is the target")
	errTransactionFinished  = errors.New("sqlite: transaction finished")
	errWriteOpen            = errors.New("sqlite: write transaction already open")
)

// Config configures a backend.
type Config struct {
	// Path is the database file.
	Path string
	// LockName is the FS name of the lock; "" = Path + ".lock" (an FS
	// rooted at the data directory takes relative names only). Copies made
	// before a migration are pruned under this name without ".lock", so keep
	// it parallel to Path.
	LockName string
	// Migrations lists the supported upgrade steps in ascending order by To.
	// An empty list supports opening databases at the current schema.
	Migrations []Migration
	ReadConns  int // 0 = 4
	// CheckCapture keeps TEMP triggers that record every changed key and
	// fails a commit whose writes differ from them: a cascade the
	// application did not write shows up. Tests only.
	CheckCapture bool
}

// Migration upgrades the schema to version To from the version before it,
// in a SQLite transaction.
// Run must be set. It executes with foreign keys disabled and returns an
// error to roll the step back and leaves transaction control and the schema
// version update to the backend.
type Migration struct {
	Run func(ctx context.Context, tx *sql.Tx) error
	To  int
}

// File is the backend of the database file path, locked by the FS
// name lockName ("" = path + ".lock"; an FS rooted at the data directory
// takes a relative name).
func File(path, lockName string) *Backend { return New(Config{Path: path, LockName: lockName}) }

// Driver returns the SQLite driver; dsn is
// the database file.
func Driver() schema.Driver {
	return schema.Driver{Name: "sqlite", Open: func(dsn string) (schema.Backend, error) { return File(dsn, ""), nil }}
}

// Backend is one SQLite database.
type Backend struct {
	maintenance writeSession
	lock        io.Closer
	fs          schema.FS
	d           *schema.Desc
	wdb         *sql.DB
	wc          *sql.Conn
	rdb         *sql.DB
	stmts       map[string]*sql.Stmt
	// tempDir holds an open candidate's database; Close removes it.
	tempDir    string
	sql        []tableSQL
	c          Config
	mu         sync.Mutex
	life       sync.RWMutex
	generation uint64 // guarded by life; invalidates handles across Close
	writing    atomic.Bool
	// temporary marks a candidate: Open creates a private temporary database.
	temporary bool
}

// New returns a backend for c; Open opens it.
func New(c Config) *Backend {
	if c.ReadConns <= 0 {
		c.ReadConns = 4
	}
	if c.LockName == "" {
		c.LockName = c.Path + ".lock"
	}
	c.Migrations = slices.Clone(c.Migrations)
	return &Backend{c: c, stmts: map[string]*sql.Stmt{}}
}

var _ schema.ColdBackend = (*Backend)(nil)

// Candidate returns a backend whose Open creates a new database in a
// private temporary directory, removed when it closes. It needs no lock;
// Open accepts a nil FS for it.
func (b *Backend) Candidate() schema.Backend {
	c := New(Config{ReadConns: b.c.ReadConns, CheckCapture: b.c.CheckCapture})
	c.temporary = true
	return c
}

// fileURI escapes path, which may hold literal URI delimiters.
func fileURI(path string) string {
	u := url.URL{Path: filepath.ToSlash(path)}
	return "file:" + u.EscapedPath()
}

func dsn(path string, read bool) string {
	q := url.Values{}
	q.Add("_pragma", "journal_mode=WAL")
	q.Add("_pragma", "synchronous=FULL")
	q.Add("_pragma", "journal_size_limit=67108864")
	q.Add("_pragma", "temp_store=MEMORY")
	q.Add("_pragma", "trusted_schema=OFF")
	q.Add("_pragma", "recursive_triggers=OFF")
	if read {
		q.Add("_pragma", "query_only=ON")
		q.Add("_pragma", "busy_timeout=5000")
	}
	q.Add("_pragma", "foreign_keys=ON")
	return fileURI(path) + "?" + q.Encode()
}

// Result codes the backend classifies.
const (
	primaryCodeMask = 0xff
	codeBusy        = 5
	codeLocked      = 6
	codeNoMem       = 7
	codeInterrupt   = 9
	codeIOErr       = 10
	codeFull        = 13
	codeConstraint  = 19
	// codeIOErrShmSize is SQLITE_IOERR_SHMSIZE: growing the WAL index
	// (-shm) failed. It is the first allocating write of a new WAL
	// database, so a full disk shows up as this code, not SQLITE_FULL.
	codeIOErrShmSize = codeIOErr | 19<<8
)

// classify wraps driver errors into the schema errors.
func classify(err error) error { return classifyIn(nil, err) }

// classifyIn is classify with the descriptor that names the unique index
// a constraint error reports by its columns; d may be nil.
func classifyIn(d *schema.Desc, err error) error {
	if err == nil {
		return nil
	}
	code := sqliteCode(err)
	switch code & primaryCodeMask {
	case codeConstraint:
		return constraintError(d, code, err)
	case codeFull, codeIOErr:
		if code == codeIOErrShmSize {
			return fmt.Errorf("%w: cannot grow the -shm file (disk full?): %w", schema.ErrDisk, err)
		}
		return fmt.Errorf("%w: %w", schema.ErrDisk, err)
	}
	return err
}

// Open locks the file, checks it (version, quick_check) and creates the
// tables of a new database.
func (b *Backend) Open(ctx context.Context, fsys schema.FS, d *schema.Desc) (schema.Meta, error) {
	if err := driverError(); err != nil {
		return schema.Meta{}, err
	}
	b.life.Lock()
	defer b.life.Unlock()
	if err := b.checkClosed(); err != nil {
		return schema.Meta{}, err
	}
	if b.temporary {
		dir, err := os.MkdirTemp("", "rowstore-candidate-*")
		if err != nil {
			return schema.Meta{}, fmt.Errorf("sqlite: create temporary directory: %w", err)
		}
		b.tempDir, b.c.Path = dir, filepath.Join(dir, "candidate.db")
		return b.open(ctx, fsys, d)
	}
	if fsys == nil {
		return schema.Meta{}, errMissingFS
	}
	l, err := fsys.Lock(b.c.LockName)
	if err != nil {
		return schema.Meta{}, fmt.Errorf("%w: %w", schema.ErrLocked, err)
	}
	b.lock = l
	return b.open(ctx, fsys, d)
}

func (b *Backend) checkClosed() error {
	if b.wc != nil {
		return errAlreadyOpen
	}
	return nil
}

// open opens the database once the caller holds the lock; on error it
// closes the backend, which releases b.lock.
func (b *Backend) open(ctx context.Context, fsys schema.FS, d *schema.Desc) (schema.Meta, error) {
	// The driver is selected by build tags; on MIPS it is absent.
	if err := driverError(); err != nil {
		return schema.Meta{}, err
	}
	b.d, b.fs = d, fsys
	b.maintenance = b.writeSession(context.WithoutCancel(ctx))
	m, err := b.openDatabase(ctx, d)
	if err != nil {
		_ = b.closeLocked()
		return m, fmt.Errorf("sqlite: open %s: %w", b.c.Path, classify(err))
	}
	return m, nil
}

func (b *Backend) openDatabase(ctx context.Context, d *schema.Desc) (schema.Meta, error) {
	var m schema.Meta
	var err error
	if b.c.Path == "" {
		return m, errMissingPath
	}
	b.sql = make([]tableSQL, 0, len(d.Tables))
	for i := range d.Tables {
		b.sql = append(b.sql, tableStatements(&d.Tables[i]))
	}
	if b.wdb, err = sql.Open("sqlite", dsn(b.c.Path, false)); err != nil {
		return m, fmt.Errorf("sqlite: open write database: %w", err)
	}
	b.wdb.SetMaxOpenConns(1)
	if b.wc, err = b.wdb.Conn(ctx); err != nil {
		return m, fmt.Errorf("sqlite: connect writer: %w", err)
	}
	if m, err = b.inspectDatabase(ctx); err != nil {
		return m, err
	}
	if captureErr := b.captureAtOpen(ctx, m); captureErr != nil {
		return m, captureErr
	}
	if b.rdb, err = sql.Open("sqlite", dsn(b.c.Path, true)); err != nil {
		return m, fmt.Errorf("sqlite: open read database: %w", err)
	}
	b.rdb.SetMaxOpenConns(b.c.ReadConns)
	b.rdb.SetMaxIdleConns(b.c.ReadConns) // database/sql keeps only 2 by default and reopens the rest
	return m, nil
}

func (b *Backend) captureAtOpen(ctx context.Context, m schema.Meta) error {
	if b.c.CheckCapture && (m.Schema == 0 || m.Schema == b.d.Schema) {
		return b.capture(ctx)
	}
	return nil
}

func (b *Backend) inspectDatabase(ctx context.Context) (schema.Meta, error) {
	var err error
	var m schema.Meta
	var ver, qc string
	if err = b.wc.QueryRowContext(ctx, `SELECT sqlite_version()`).Scan(&ver); err != nil {
		return m, fmt.Errorf("sqlite: read SQLite version: %w", err)
	}
	const minMajor, minMinor = 3, 35
	if !versionAtLeast(ver, minMajor, minMinor) {
		return m, fmt.Errorf("sqlite: SQLite %s %w", ver, errOldSQLite)
	}
	if err = b.wc.QueryRowContext(ctx, `PRAGMA quick_check`).Scan(&qc); err != nil {
		return m, fmt.Errorf("sqlite: check database integrity: %w", err)
	}
	if qc != "ok" {
		return m, fmt.Errorf("%w: %s", errQuickCheck, qc)
	}
	var n int
	if err = b.wc.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='meta'`).Scan(&n); err != nil {
		return m, fmt.Errorf("sqlite: find meta table: %w", err)
	}
	if n == 0 {
		if err = b.create(ctx); err != nil {
			return m, err
		}
	} else {
		qerr := b.wc.QueryRowContext(ctx, `SELECT schema FROM meta WHERE id=1`).Scan(&m.Schema)
		if qerr != nil && !errors.Is(qerr, sql.ErrNoRows) {
			return m, fmt.Errorf("sqlite: read schema version: %w", qerr)
		}
	}
	return m, nil
}

func versionAtLeast(v string, major, minor int) bool {
	var a, c int
	if _, err := fmt.Sscanf(v, "%d.%d", &a, &c); err != nil {
		return false
	}
	return a > major || a == major && c >= minor
}

func (b *Backend) create(ctx context.Context) error {
	tx, err := b.wc.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin SQL transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, q := range ddl(b.d) {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("sqlite: %s: %w", q, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit transaction: %w", err)
	}
	return nil
}

// CheckpointIdle makes a best-effort WAL checkpoint while the writer is
// idle. PASSIVE copies only the frames readers allow and leaves the rest.
func (b *Backend) CheckpointIdle(ctx context.Context) error {
	b.life.RLock()
	defer b.life.RUnlock()
	if b.wc == nil {
		return errNotOpen
	}
	var busy, frames, checkpointed int
	if err := b.wc.QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&busy, &frames, &checkpointed); err != nil {
		return fmt.Errorf("sqlite: checkpoint WAL: %w", err)
	}
	return nil
}

// Close checkpoints the WAL, closes the database and unlocks.
func (b *Backend) Close() error {
	b.life.Lock()
	defer b.life.Unlock()
	return b.closeLocked()
}

func (b *Backend) closeLocked() error {
	b.generation++
	b.writing.Store(false)
	var err error
	b.mu.Lock()
	for _, st := range b.stmts {
		err = errors.Join(err, st.Close())
	}
	clear(b.stmts)
	b.mu.Unlock()
	if b.rdb != nil {
		err = errors.Join(err, b.rdb.Close())
		b.rdb = nil
	}
	if b.wc != nil {
		_ = b.maintenance.control(`PRAGMA wal_checkpoint(TRUNCATE)`)
		err = errors.Join(err, b.wc.Close())
		b.wc = nil
	}
	if b.wdb != nil {
		err = errors.Join(err, b.wdb.Close())
		b.wdb = nil
	}
	if b.lock != nil {
		err = errors.Join(err, b.lock.Close())
		b.lock = nil
	}
	if b.tempDir != "" {
		err = errors.Join(err, os.RemoveAll(b.tempDir))
		b.tempDir, b.c.Path = "", ""
	}
	return err
}

// stmt returns the operations for the prepared write-connection statement of q.
func (b *Backend) stmt(ctx context.Context, q string) (*sql.Stmt, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.stmts[q]; ok {
		return st, nil
	}
	st, err := b.wc.PrepareContext(ctx, q) //nolint:sqlclosecheck // cached for the life of the backend; Close closes every cached statement
	if err != nil {
		return nil, fmt.Errorf("sqlite: prepare statement: %w", err)
	}
	b.stmts[q] = st
	return st, nil
}

// queryer binds SQL statements to a transaction and its caller’s context.
type queryer struct {
	query func(string, ...any) (*sql.Rows, error)
	exec  func(string, ...any) (sql.Result, error)
}

type rtx struct {
	b     *Backend
	d     *schema.Desc
	q     queryer
	sql   []tableSQL
	write bool
}

func (r *rtx) table(t uint16) (*schema.Table, error) {
	if int(t) >= len(r.d.Tables) {
		return nil, fmt.Errorf("%w %d", errInvalidTable, t)
	}
	return r.d.T(t), nil
}

func (r *rtx) scan(t *schema.Table, rows *sql.Rows) ([]any, error) {
	vals := make([]any, len(t.Cols))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, fmt.Errorf("sqlite: scan row: %w", err)
	}
	for i, c := range t.Cols {
		v, err := schema.Conform(c, vals[i])
		if err != nil {
			return nil, fmt.Errorf("sqlite: %s.%s: %w", t.Name, c.Name, err)
		}
		vals[i] = v
	}
	return vals, nil
}

func (r *rtx) Get(t uint16, pk []any) ([]any, error) {
	tb, err := r.table(t)
	if err != nil {
		return nil, err
	}
	rows, err := r.q.query(r.sql[t].get, pk...)
	if err != nil {
		return nil, classify(err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		return nil, classify(rows.Err())
	}
	return r.scan(tb, rows)
}

func (r *rtx) Range(t uint16, idx uint16, lo, hi []any, desc bool, limit int, fn func([]any) bool) error {
	tb, rows, err := r.rangeRows(t, idx, lo, hi, desc, limit)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	if r.write {
		return r.visitWriteRows(tb, rows, fn)
	}
	for rows.Next() {
		row, err := r.scan(tb, rows)
		if err != nil {
			return err
		}
		if !fn(row) {
			break
		}
	}
	return classify(rows.Err())
}

func (r *rtx) rangeRows(t uint16, idx uint16, lo, hi []any, desc bool, limit int) (*schema.Table, *sql.Rows, error) {
	tb, err := r.table(t)
	if err != nil {
		return nil, nil, err
	}
	if int(idx) > len(tb.Index) {
		return nil, nil, fmt.Errorf("sqlite: %s: index %d %w", tb.Name, idx, errInvalidIndexBounds)
	}
	cols := tb.IndexCols(idx)
	if len(lo) > len(cols) || len(hi) > len(cols) {
		return nil, nil, fmt.Errorf("sqlite: %s: index %d %w", tb.Name, idx, errInvalidIndexBounds)
	}
	eq := commonPrefix(lo, hi)
	args := rangeArgs(lo, hi, eq, limit)
	query := rangeSQL(tb, idx, eq, len(lo), len(hi), desc)
	if nullableBounds(tb, idx, lo, hi) {
		query, args = nullableRangeSQL(tb, idx, lo, hi, desc, limit)
	}
	rows, err := r.q.query(query, args...)
	if err != nil {
		return nil, nil, classify(err)
	}
	return tb, rows, nil
}

func commonPrefix(lo, hi []any) int {
	eq := 0
	for eq < min(len(lo), len(hi)) && schema.Compare(lo[eq], hi[eq]) == 0 {
		eq++
	}
	return eq
}

func rangeArgs(lo, hi []any, eq, limit int) []any {
	args := make([]any, 0, len(lo)+len(hi)-eq+1)
	args = append(args, lo...)
	args = append(args, hi[eq:]...)
	if limit <= 0 {
		limit = -1
	}
	return append(args, int64(limit))
}

func (r *rtx) visitWriteRows(tb *schema.Table, rows *sql.Rows, fn func([]any) bool) error {
	all, err := r.collectWriteRows(tb, rows)
	if err != nil {
		return err
	}
	for _, row := range all {
		if !fn(row) {
			break
		}
	}
	return nil
}

func (r *rtx) collectWriteRows(tb *schema.Table, rows *sql.Rows) ([][]any, error) {
	// fn may read or write on the one write connection: collect first.
	defer func() { _ = rows.Close() }()
	var all [][]any
	for rows.Next() {
		row, err := r.scan(tb, rows)
		if err != nil {
			return nil, err
		}
		all = append(all, row)
	}
	if err := rows.Err(); err != nil {
		return nil, classify(err)
	}
	if err := rows.Close(); err != nil {
		return nil, classify(err)
	}
	return all, nil
}

func readQueryer(ctx context.Context, tx *sql.Tx) queryer {
	return queryer{
		query: func(s string, args ...any) (*sql.Rows, error) {
			rows, err := tx.QueryContext(ctx, s, args...)
			if err != nil {
				return rows, fmt.Errorf("sqlite: query database: %w", err)
			}
			return rows, nil
		},
	}
}

// Read runs fn in one read transaction (a WAL snapshot).
func (b *Backend) Read(ctx context.Context, fn func(schema.RTx) error) error {
	b.life.RLock()
	if b.rdb == nil {
		b.life.RUnlock()
		return errNotOpen
	}
	pool, d, statements := b.rdb, b.d, b.sql
	b.life.RUnlock()
	tx, err := pool.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return classify(err)
	}
	defer func() { _ = tx.Rollback() }()
	return fn(&rtx{b: b, d: d, sql: statements, q: readQueryer(ctx, tx)})
}

// Load reads tables in one read transaction.
func (b *Backend) Load(ctx context.Context, tables []uint16, fn func(uint16, []any) error) error {
	return b.Read(ctx, func(r schema.RTx) error { return schema.LoadTables(r, tables, fn) })
}

// writeSession executes statements and transaction control on the writer.
type writeSession struct {
	queryer
	control  func(string) error
	canceled func() bool
}

func (b *Backend) writeSession(ctx context.Context) writeSession {
	return writeSession{
		query: func(s string, args ...any) (*sql.Rows, error) {
			return b.queryWrite(ctx, s, args...)
		},
		exec: func(s string, args ...any) (sql.Result, error) {
			return b.execWrite(ctx, s, args...)
		},
		control: func(s string) error {
			_, err := b.wc.ExecContext(ctx, s)
			if err != nil {
				return fmt.Errorf("sqlite: %s: %w", s, err)
			}
			return nil
		},
		canceled: func() bool { return ctx.Err() != nil },
	}
}

func (b *Backend) queryWrite(ctx context.Context, s string, args ...any) (*sql.Rows, error) {
	st, err := b.stmt(ctx, s) //nolint:sqlclosecheck // cached statement, owned and closed by Backend.Close
	if err != nil {
		return nil, err
	}
	rows, err := st.QueryContext(ctx, args...)
	if err != nil {
		return rows, fmt.Errorf("sqlite: query database: %w", err)
	}
	return rows, nil
}

func (b *Backend) execWrite(ctx context.Context, s string, args ...any) (sql.Result, error) {
	st, err := b.stmt(ctx, s) //nolint:sqlclosecheck // cached statement, owned and closed by Backend.Close
	if err != nil {
		return nil, err
	}
	result, err := st.ExecContext(ctx, args...)
	if err != nil {
		return result, fmt.Errorf("sqlite: execute SQL: %w", err)
	}
	return result, nil
}

type wtx struct {
	keys    capKeys
	failure error
	rtx
	generation uint64
	done       bool
}

// Begin starts BEGIN IMMEDIATE on the write connection. A statement that fails
// for lack of disk space or memory, on an I/O error or by an interruption ends
// the transaction: roll it back and look at the error before the next Begin.
func (b *Backend) Begin(ctx context.Context) (schema.WTx, error) {
	w, err := b.beginWrite(b.writeSession(ctx))
	if err != nil {
		return nil, err
	}
	return w, nil
}

func (b *Backend) beginWrite(session writeSession) (*wtx, error) {
	b.life.RLock()
	defer b.life.RUnlock()
	if b.wc == nil {
		return nil, errNotOpen
	}
	if !b.writing.CompareAndSwap(false, true) {
		return nil, errWriteOpen
	}
	if err := session.control(`BEGIN IMMEDIATE`); err != nil {
		defer b.writing.Store(false)
		if session.canceled() {
			// a BEGIN that ran while ctx ended must not stay open (with a
			// live ctx the error is the BEGIN's own: nothing began)
			_ = b.maintenance.control(`ROLLBACK`)
		}
		return nil, classify(err)
	}
	w := &wtx{b: b, d: b.d, sql: b.sql, q: session.queryer, write: true, generation: b.generation}
	if b.c.CheckCapture {
		w.keys = capKeys{}
	}
	return w, nil
}

// active is called with life held. Statement handles never outlive their
// transaction or operate on a later opening of the same Backend.
func (w *wtx) active() error {
	if w.done || w.generation != w.b.generation || w.b.wc == nil {
		if w.failure != nil {
			return fmt.Errorf("%w: %w", errTransactionFinished, w.failure)
		}
		return errTransactionFinished
	}
	return nil
}

func (w *wtx) Get(t uint16, pk []any) ([]any, error) {
	w.b.life.RLock()
	defer w.b.life.RUnlock()
	if err := w.active(); err != nil {
		return nil, err
	}
	row, err := w.rtx.Get(t, pk)
	w.abortAfterError(err)
	return row, err
}

func (w *wtx) Range(t uint16, idx uint16, lo, hi []any, desc bool, limit int, fn func([]any) bool) error {
	// Collect under the lifetime lease, then release it before callbacks.
	// A callback may write again or close the backend.
	all, err := func() ([][]any, error) {
		w.b.life.RLock()
		defer w.b.life.RUnlock()
		if err := w.active(); err != nil {
			return nil, err
		}
		tb, rows, err := w.rangeRows(t, idx, lo, hi, desc, limit)
		if err != nil {
			w.abortAfterError(err)
			return nil, err
		}
		all, err := w.collectWriteRows(tb, rows)
		w.abortAfterError(err)
		return all, err
	}()
	if err != nil {
		return err
	}
	for _, row := range all {
		if !fn(row) {
			break
		}
	}
	return nil
}

func (w *wtx) exec(query string, args ...any) error {
	w.b.life.RLock()
	defer w.b.life.RUnlock()
	if err := w.active(); err != nil {
		return err
	}
	_, err := w.q.exec(query, args...)
	w.abortAfterError(err)
	return err
}

// SQLite may roll back the whole transaction after these statement errors.
// Explicitly end it in either case; a subsequent statement must never run
// in autocommit mode through the old WTx. life is held by the caller.
func (w *wtx) abortAfterError(err error) {
	if err == nil {
		return
	}
	abort := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	switch sqliteCode(err) & primaryCodeMask {
	case codeFull, codeIOErr, codeInterrupt, codeNoMem:
		abort = true
	}
	if !abort {
		return
	}
	w.done = true
	w.failure = classifyIn(w.d, err)
	_ = w.b.maintenance.control(`ROLLBACK`)
	w.b.writing.Store(false)
}

func (w *wtx) Put(t uint16, row []any) error {
	w.b.life.RLock()
	defer w.b.life.RUnlock()
	if err := w.active(); err != nil {
		return err
	}
	tb, err := w.table(t)
	if err != nil {
		return err
	}
	if err := tb.Check(row); err != nil {
		return fmt.Errorf("sqlite: validate row: %w", err)
	}
	if _, err := w.q.exec(w.b.sql[t].put, row...); err != nil {
		w.abortAfterError(err)
		return fmt.Errorf("sqlite: put %s: %w", tb.Name, classifyIn(w.b.d, err))
	}
	w.note(t, tb.Key(row))
	return nil
}

func (w *wtx) Delete(t uint16, pk []any) error {
	w.b.life.RLock()
	defer w.b.life.RUnlock()
	if err := w.active(); err != nil {
		return err
	}
	tb, err := w.table(t)
	if err != nil {
		return err
	}
	res, err := w.q.exec(w.b.sql[t].del, pk...)
	if err != nil {
		w.abortAfterError(err)
		return fmt.Errorf("sqlite: delete %s: %w", tb.Name, classify(err))
	}
	if n, _ := res.RowsAffected(); n > 0 {
		w.note(t, pk)
	}
	return nil
}

func (w *wtx) Commit() error {
	w.b.life.RLock()
	defer w.b.life.RUnlock()
	if err := w.active(); err != nil {
		return err
	}
	defer w.b.writing.Store(false)
	if w.keys != nil {
		if err := w.checkCapture(); err != nil {
			w.done = true
			_ = w.b.maintenance.control(`ROLLBACK`)
			return err
		}
	}
	w.done = true
	// COMMIT and ROLLBACK run on the backend's context, never the
	// caller's: a canceled caller must not leave the
	// one write connection inside a transaction.
	err := w.b.maintenance.control(`COMMIT`)
	if err == nil {
		return nil
	}
	code := sqliteCode(err) & primaryCodeMask
	err = classifyIn(w.b.d, err)
	// Whatever COMMIT left (SQLite keeps the transaction open after
	// BUSY, may or may not after FULL or IOERR), the connection must be
	// out of it; "no transaction is active" is fine.
	_ = w.b.maintenance.control(`ROLLBACK`)
	switch code {
	case codeConstraint, codeBusy, codeLocked, codeFull:
		// the commit record was not written: rolled back
		if !errors.Is(err, schema.ErrNotCommitted) {
			err = fmt.Errorf("%w: %w", schema.ErrNotCommitted, err)
		}
	}
	return err
}

func (w *wtx) Rollback() {
	w.b.life.RLock()
	defer w.b.life.RUnlock()
	if w.done {
		return
	}
	w.done = true
	if w.generation != w.b.generation || w.b.wc == nil {
		return
	}
	defer w.b.writing.Store(false)
	_ = w.b.maintenance.control(`ROLLBACK`)
}

// Drop drops every table in one transaction, shrinks the file and
// closes the backend: the next Open creates a new store in the same file.
func (b *Backend) Drop() (err error) {
	if b.wc == nil {
		return errDropClosed
	}
	defer func() {
		if closeErr := b.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	w, err := b.beginWrite(b.maintenance)
	if err != nil {
		return err
	}
	defer w.Rollback()
	for i := range slices.Backward(w.d.Tables) {
		if err := w.exec("DROP TABLE IF EXISTS " + quote(w.d.Tables[i].Name)); err != nil {
			return classify(err)
		}
	}
	if err := w.Commit(); err != nil {
		return err
	}
	verr := b.maintenance.control(`VACUUM`)
	return classify(verr)
}

// Export writes a consistent image; position, when not nil, derives the
// image position from the meta row of the same read.
func (b *Backend) Export(ctx context.Context, w io.Writer, position schema.PositionFunc) (schema.Meta, error) {
	var meta schema.Meta
	err := b.Read(ctx, func(reader schema.RTx) error {
		r, ok := reader.(*rtx)
		if !ok {
			return fmt.Errorf("%w %T", errForeignReader, reader)
		}
		var err error
		if meta, err = schema.WriteImage(w, r.d, reader, position); err != nil {
			return fmt.Errorf("write: %w", err)
		}
		return nil
	})
	if err != nil {
		return meta, fmt.Errorf("sqlite: export image: %w", err)
	}
	return meta, nil
}

// Import replaces every table with the image in one write transaction:
// the old rows go, the image's rows come, and only a verified checksum
// commits.
func (b *Backend) Import(ctx context.Context, r io.Reader, check schema.ImageCheck) error {
	return b.replaceRows(ctx, func(w *wtx, put func(uint16, []any) error) error {
		if err := b.deleteAll(w); err != nil {
			return err
		}
		if _, err := schema.ReadImage(r, w.d, check, put); err != nil {
			return fmt.Errorf("sqlite: import image: %w", err)
		}
		return nil
	})
}

// InstallCandidate copies every table from one read transaction of
// candidate into the write transaction Import uses.
func (b *Backend) InstallCandidate(ctx context.Context, candidate schema.Backend, check func(target, candidate schema.RTx) error) error {
	if c, ok := candidate.(*Backend); ok && (c == b || c.c.Path == b.c.Path) {
		return errSameCandidate
	}
	return b.replaceRows(ctx, func(w *wtx, put func(uint16, []any) error) error {
		tables := make([]uint16, len(w.d.Tables))
		for i := range tables {
			tables[i] = w.d.Tables[i].ID
		}
		return candidate.Read(ctx, func(src schema.RTx) error {
			if err := check(w, src); err != nil {
				return err
			}
			if err := b.deleteAll(w); err != nil {
				return err
			}
			return schema.LoadTables(src, tables, put)
		})
	})
}

// replaceRows runs load in one write transaction and commits; load
// removes the old rows with deleteAll before it puts the new ones.
func (b *Backend) replaceRows(ctx context.Context, load func(w *wtx, put func(uint16, []any) error) error) error {
	w, err := b.beginWrite(b.writeSession(ctx))
	if err != nil {
		return err
	}
	defer w.Rollback()
	if err := load(w, func(t uint16, row []any) error {
		return w.Put(t, row)
	}); err != nil {
		return err
	}
	if w.keys != nil {
		if err := w.exec(`DELETE FROM temp.chg`); err != nil {
			return err
		}
		w.keys = nil
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sqlite: check replacement context: %w", err)
	}
	if err := w.Commit(); err != nil {
		if errors.Is(err, schema.ErrNotCommitted) {
			return err
		}
		return fmt.Errorf("%w: %w", schema.ErrCommitUnknown, err)
	}
	return nil
}

func (b *Backend) deleteAll(w *wtx) error {
	for i := range slices.Backward(w.d.Tables) {
		if err := w.exec("DELETE FROM " + quote(w.d.Tables[i].Name)); err != nil {
			return classify(err)
		}
	}
	return nil
}

// Migrate runs the structural migrations from → to, each in its own
// transaction with foreign keys off, after a copy of the file at
// <path>.pre-<from>.db (a native copy: the image format needs the
// description of the schema it writes, which this program has only for
// the current one). The newest PreMigrateKeep copies stay.
// Call Migrate after Open and before using the database. Config.Migrations
// must cover from+1 through to. If a step fails, earlier committed steps
// remain in place.
func (b *Backend) Migrate(ctx context.Context, from, to int) error {
	if from == to {
		return nil
	}
	steps, planErr := b.migrationSteps(from, to)
	if planErr != nil {
		return planErr
	}
	if _, err := b.wc.ExecContext(ctx, `VACUUM INTO ?`, fmt.Sprintf("%s.pre-%d.db", b.c.Path, from)); err != nil {
		return fmt.Errorf("sqlite: back up database before migration: %w", err)
	}
	if b.fs != nil {
		prunePreMigrate(b.fs, strings.TrimSuffix(b.c.LockName, ".lock"))
	}
	for _, m := range steps {
		if err := b.runMigration(ctx, m); err != nil {
			return fmt.Errorf("sqlite: migration to %d: %w", m.To, err)
		}
	}
	if b.c.CheckCapture {
		return b.capture(ctx)
	}
	return nil
}

func (b *Backend) migrationSteps(from, to int) ([]Migration, error) {
	var steps []Migration
	version := from
	for _, step := range b.c.Migrations {
		if step.To <= from || step.To > to {
			continue
		}
		if step.To-1 != version {
			return nil, fmt.Errorf("%w %d → %d", errNoMigration, from, to)
		}
		steps = append(steps, step)
		version = step.To
	}
	if version != to {
		return nil, fmt.Errorf("%w %d → %d", errNoMigration, from, to)
	}
	return steps, nil
}

func (b *Backend) runMigration(ctx context.Context, m Migration) (err error) {
	if _, err = b.wc.ExecContext(ctx, `PRAGMA foreign_keys=OFF`); err != nil {
		return fmt.Errorf("sqlite: disable foreign keys: %w", err)
	}
	defer func() {
		if _, e := b.wc.ExecContext(context.WithoutCancel(ctx), `PRAGMA foreign_keys=ON`); e != nil && err == nil {
			err = e
		}
	}()
	// The transaction must not watch ctx: database/sql would roll it back
	// asynchronously on cancellation, and the deferred foreign_keys=ON
	// above is a silent no-op while a transaction is still open. Statements
	// still run on ctx; Rollback below is synchronous.
	tx, err := b.wc.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return fmt.Errorf("sqlite: begin SQL transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := m.Run(ctx, tx); err != nil {
		return err
	}
	var bad int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM pragma_foreign_key_check`).Scan(&bad); err != nil {
		return fmt.Errorf("sqlite: check foreign keys: %w", err)
	}
	if bad != 0 {
		return fmt.Errorf("%d %w", bad, errForeignKeyViolations)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE meta SET schema=? WHERE id=1`, m.To); err != nil {
		return fmt.Errorf("sqlite: update schema version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit transaction: %w", err)
	}
	return nil
}

// capKey identifies one changed row: its table and schema.KeyString of
// its primary key.
type capKey struct {
	pk string
	t  uint16
}

// capKeys maps the changed rows to their primary key values.
type capKeys map[capKey][]any

// add records the key pk of table t. Negative zero counts as zero, as
// SQLite stores it.
func (k capKeys) add(t uint16, pk []any) {
	pk = slices.Clone(pk)
	for i, v := range pk {
		if x, ok := v.(float64); ok && x == 0 {
			pk[i] = 0.0
		}
	}
	k[capKey{t: t, pk: schema.KeyString(pk)}] = pk
}

func (w *wtx) note(t uint16, pk []any) {
	if w.keys != nil {
		w.keys.add(t, pk)
	}
}

// captureCols lists the capture table's key columns, enough for the
// widest primary key. They have no declared type, so a key value keeps
// its storage class.
func (b *Backend) captureCols() []string {
	n := 0
	for i := range b.d.Tables {
		n = max(n, len(b.d.Tables[i].PK))
	}
	cols := make([]string, n)
	for i := range cols {
		cols[i] = "k" + strconv.Itoa(i)
	}
	return cols
}

// capture creates the TEMP triggers on every table.
func (b *Backend) capture(ctx context.Context) error {
	cols := b.captureCols()
	qs := append(make([]string, 0, 1+3*len(b.d.Tables)), "CREATE TEMP TABLE IF NOT EXISTS chg(t INTEGER NOT NULL, "+strings.Join(cols, ", ")+")")
	for i := range b.d.Tables {
		t := &b.d.Tables[i]
		key := func(row string) string {
			parts := make([]string, len(t.PK))
			for j, c := range t.PK {
				parts[j] = row + "." + quote(t.Cols[c].Name)
			}
			return strings.Join(parts, ", ")
		}
		into := strings.Join(cols[:len(t.PK)], ", ")
		ins := func(row string) string {
			return fmt.Sprintf("INSERT INTO temp.chg(t, %s) VALUES(%d, %s);", into, t.ID, key(row))
		}
		qs = append(qs,
			fmt.Sprintf("CREATE TEMP TRIGGER IF NOT EXISTS %s AFTER INSERT ON main.%s BEGIN %s END", quote("chg_"+t.Name+"_i"), quote(t.Name), ins("NEW")),
			fmt.Sprintf("CREATE TEMP TRIGGER IF NOT EXISTS %s AFTER UPDATE ON main.%s BEGIN %s %s END", quote("chg_"+t.Name+"_u"), quote(t.Name), ins("OLD"), ins("NEW")),
			fmt.Sprintf("CREATE TEMP TRIGGER IF NOT EXISTS %s AFTER DELETE ON main.%s BEGIN %s END", quote("chg_"+t.Name+"_d"), quote(t.Name), ins("OLD")))
	}
	for _, q := range qs {
		if _, err := b.wc.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("sqlite: create capture trigger: %w", err)
		}
	}
	return nil
}

// scanCaptured reads the keys of the capture table and closes rows.
func (b *Backend) scanCaptured(rows *sql.Rows) (capKeys, error) {
	got, err := b.readCaptured(rows)
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	return got, err
}

func (b *Backend) readCaptured(rows *sql.Rows) (capKeys, error) {
	got := capKeys{}
	var t uint16
	vals := make([]any, len(b.captureCols()))
	ptrs := append(make([]any, 0, 1+len(vals)), &t)
	for i := range vals {
		ptrs = append(ptrs, &vals[i])
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("sqlite: scan row: %w", err)
		}
		got.add(t, vals[:len(b.d.T(t).PK)])
	}
	if err := rows.Err(); err != nil {
		return got, fmt.Errorf("sqlite: iterate captured rows: %w", err)
	}
	return got, nil
}

// checkCapture compares the triggers' keys with the keys written through
// Put and Delete and clears the capture table.
func (w *wtx) checkCapture() error {
	q := w.b.maintenance // part of Commit: not the caller's ctx
	rows, err := q.query("SELECT t, " + strings.Join(w.b.captureCols(), ", ") + " FROM temp.chg")
	if err != nil {
		return err
	}
	got, err := w.b.scanCaptured(rows)
	if err != nil {
		return err
	}
	if _, err := q.exec(`DELETE FROM temp.chg`); err != nil {
		return err
	}
	for k, pk := range got {
		if _, ok := w.keys[k]; !ok {
			return fmt.Errorf("sqlite: %s %#v changed without an engine write (cascade missed): %w", w.b.d.T(k.t).Name, pk, schema.ErrConstraint)
		}
	}
	for k, pk := range w.keys {
		if _, ok := got[k]; !ok {
			return fmt.Errorf("sqlite: %s %#v %w", w.b.d.T(k.t).Name, pk, errMissingCapture)
		}
	}
	return nil
}

// PreMigrateKeep is how many pre-migration copies (<path>.pre-<schema>.db)
// are kept, the newest by schema.
const PreMigrateKeep = 3

// prunePreMigrate removes the pre-migration copies of the database
// beyond the newest PreMigrateKeep; name is the database's FS name
// (its lock's name without ".lock", the copies lying beside it). A copy
// that cannot be removed stays.
func prunePreMigrate(fsys schema.FS, name string) {
	ms, _ := fsys.Glob(name + ".pre-*.db")
	type cp struct {
		name   string
		schema int
	}
	var cs []cp
	for _, m := range ms {
		n, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(m, name+".pre-"), ".db"))
		if err == nil {
			cs = append(cs, cp{m, n})
		}
	}
	slices.SortFunc(cs, func(a, b cp) int { return b.schema - a.schema })
	for _, c := range cs[min(len(cs), PreMigrateKeep):] {
		_ = fsys.Remove(c.name)
	}
}
