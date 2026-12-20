// Package memory is an in-memory backend: ordered tables behind one
// writer, no dependencies, not durable. It serves as the reference
// backend for conformance tests and as the backend of tests and dry runs.
// Its data outlives Close, so a closed backend reopens with the same rows;
// Handle gives another handle on the same data.
package memory

import (
	"context"
	"errors"
	"fmt"
	"io"
	maps0 "maps"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/djylb/rowstore/schema"
)

var (
	errDropClosed          = errors.New("memory: drop of a closed backend")
	errDropDuringWrite     = errors.New("memory: drop during a write transaction")
	errInvalidIndex        = errors.New("index")
	errInvalidTable        = errors.New("memory: table")
	errMissingMeta         = errors.New("memory: missing meta table")
	errNoMigration         = errors.New("memory: no migration from schema")
	errNotOpen             = errors.New("memory: backend not open")
	errReplaceDuringWrite  = errors.New("memory: replacement during a write transaction")
	errSameCandidate       = errors.New("memory: candidate is the target")
	errSchemaMismatch      = errors.New("memory: data of schema")
	errTransactionFinished = errors.New("memory: transaction finished")
	errMissingRow          = errors.New("memory: missing referenced row")
	errWriteOpen           = errors.New("memory: write transaction already open")
)

// Backend is a handle on one in-memory store. Only one handle at a time
// holds the store open; Open on another handle meets schema.ErrLocked.
type Backend struct {
	*data
	open bool // this handle holds the lock; guarded by data.mu
}

type data struct {
	d          *schema.Desc // guarded by mu
	state      atomic.Pointer[state]
	mu         sync.Mutex
	locked     bool   // guarded by mu
	writing    bool   // guarded by mu
	generation uint64 // changes when the owning handle closes
}

// New returns a handle on a new, empty store.
func New() *Backend { return &Backend{data: &data{}} }

// Handle returns another handle on b's data.
func (b *Backend) Handle() *Backend { return &Backend{data: b.data} }

var _ schema.ColdBackend = (*Backend)(nil)

// Candidate returns a handle on a new, empty store.
func (*Backend) Candidate() schema.Backend { return New() }

// InstallCandidate replaces the state with a copy of what one read
// transaction of candidate holds, after check and the constraints pass.
func (b *Backend) InstallCandidate(ctx context.Context, candidate schema.Backend, check func(target, candidate schema.RTx) error) error {
	if c, ok := candidate.(*Backend); ok && c.data == b.data {
		return errSameCandidate
	}
	d, generation, release, err := b.beginReplace()
	if err != nil {
		return err
	}
	defer release()
	var st *state
	if err := candidate.Read(ctx, func(src schema.RTx) error {
		if err := check(&rtx{st: b.state.Load(), ctxErr: ctxChecker(ctx)}, src); err != nil {
			return err
		}
		st = newState(d)
		return schema.LoadTables(src, tableIDs(d), func(t uint16, row []any) error {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("memory: check candidate copy context: %w", err)
			}
			st.tables[t].rows[schema.KeyString(d.T(t).Key(row))] = row
			return nil
		})
	}); err != nil {
		return fmt.Errorf("memory: read candidate: %w", err)
	}
	return b.publish(ctx, st, d, generation)
}

// OfflineRead reads the committed state while no handle holds the store.
func (b *Backend) OfflineRead(ctx context.Context, _ schema.FS, _ *schema.Desc, fn func(schema.RTx) error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("memory: check offline read context: %w", err)
	}
	b.mu.Lock()
	if b.locked {
		b.mu.Unlock()
		return schema.ErrLocked
	}
	st := b.state.Load()
	b.mu.Unlock()
	if st == nil {
		return nil
	}
	return fn(&rtx{st: st, ctxErr: ctxChecker(ctx)})
}

// OpenColdTarget opens the store and runs check on its committed state.
// Finishing without preserve drops a store this call created.
func (b *Backend) OpenColdTarget(ctx context.Context, _ schema.FS, d *schema.Desc, check func(schema.RTx) error) (func(bool) error, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("memory: check cold target context: %w", err)
	}
	b.mu.Lock()
	created := b.state.Load() == nil
	_, err := b.openLocked(d)
	generation := b.generation
	b.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var once sync.Once
	finish := func(preserve bool) error {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			if !b.open || b.generation != generation {
				return
			}
			if created && !preserve {
				b.state.Store(nil)
				b.d = nil
			}
			b.open, b.locked = false, false
			b.writing = false
			b.generation++
		})
		return nil
	}
	if err := b.Read(ctx, check); err != nil {
		return nil, errors.Join(err, finish(false))
	}
	return finish, nil
}

// state is one committed version; it is never modified once published.
type state struct{ tables []*table }

type table struct {
	t    *schema.Table
	rows map[string][]any
	once []sync.Once
	ord  [][][]any // per index, built on first Range
}

func newTable(t *schema.Table, rows map[string][]any) *table {
	n := len(t.Index) + 1
	return &table{t: t, rows: rows, once: make([]sync.Once, n), ord: make([][][]any, n)}
}

// sorted returns the rows of index idx in index order; cache is false for
// a table a write transaction is changing.
func (tb *table) sorted(idx uint16, cache bool) [][]any {
	build := func() [][]any {
		out := make([][]any, 0, len(tb.rows))
		for _, r := range tb.rows {
			if tb.t.InIndex(idx, r) {
				out = append(out, r)
			}
		}
		slices.SortFunc(out, func(a, b []any) int { return schema.CompareKeys(tb.t.IndexKey(idx, a), tb.t.IndexKey(idx, b)) })
		return out
	}
	if !cache {
		return build()
	}
	tb.once[idx].Do(func() { tb.ord[idx] = build() })
	return tb.ord[idx]
}

// Open takes the backend (one opener at a time) and creates the tables of
// a new store.
func (b *Backend) Open(ctx context.Context, _ schema.FS, d *schema.Desc) (schema.Meta, error) {
	if err := ctx.Err(); err != nil {
		return schema.Meta{}, fmt.Errorf("memory: check open context: %w", err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.openLocked(d)
}

func (b *Backend) openLocked(d *schema.Desc) (schema.Meta, error) {
	if b.locked {
		return schema.Meta{}, schema.ErrLocked
	}
	meta := d.ByName("meta")
	if meta == nil {
		return schema.Meta{}, errMissingMeta
	}
	st := b.state.Load()
	if st == nil {
		st = newState(d)
		b.state.Store(st)
	} else if b.d != nil && b.d.Schema != d.Schema {
		return schema.Meta{}, fmt.Errorf("%w %d, want %d", errSchemaMismatch, b.d.Schema, d.Schema)
	}
	b.d, b.open, b.locked = d, true, true
	m := schema.Meta{}
	for _, r := range st.tables[meta.ID].rows {
		m = d.MetaOf(r)
	}
	return m, nil
}

// Close releases the backend; the data stays for the next Open.
func (b *Backend) Close() error {
	b.mu.Lock()
	if b.open {
		b.open, b.locked = false, false
		b.writing = false
		b.generation++
	}
	b.mu.Unlock()
	return nil
}

// Drop deletes the data and closes the backend: the next Open finds a
// new store.
func (b *Backend) Drop() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.open {
		return errDropClosed
	}
	if b.writing {
		return errDropDuringWrite
	}
	b.state.Store(nil)
	b.d = nil
	b.open, b.locked = false, false
	return nil
}

// Migrate supports no older schema (the data never outlives the process).
func (b *Backend) Migrate(_ context.Context, from, to int) error {
	if from == to {
		return nil
	}
	return fmt.Errorf("%w %d", errNoMigration, from)
}

func (b *Backend) check() error {
	if !b.open {
		return errNotOpen
	}
	return nil
}

type rtx struct {
	st     *state
	dirty  map[uint16]*table
	ctxErr func() error
}

// ctxChecker returns ctx.Err as a function; a nil ctx never fails.
func ctxChecker(ctx context.Context) func() error {
	if ctx == nil {
		return nil
	}
	return ctx.Err
}

func (r *rtx) contextError() error {
	if r.ctxErr != nil {
		if err := r.ctxErr(); err != nil {
			return fmt.Errorf("memory: check transaction context: %w", err)
		}
	}
	return nil
}

func (r *rtx) table(t uint16) (*table, bool, error) {
	if int(t) >= len(r.st.tables) {
		return nil, false, fmt.Errorf("%w %d", errInvalidTable, t)
	}
	if tb, ok := r.dirty[t]; ok {
		return tb, false, nil
	}
	return r.st.tables[t], true, nil
}

func (r *rtx) Get(t uint16, pk []any) ([]any, error) {
	if err := r.contextError(); err != nil {
		return nil, err
	}
	tb, _, err := r.table(t)
	if err != nil {
		return nil, err
	}
	if row, ok := tb.rows[schema.KeyString(pk)]; ok {
		return schema.CloneRow(row), nil
	}
	return nil, nil
}

func (r *rtx) Range(t uint16, idx uint16, lo, hi []any, desc bool, limit int, fn func([]any) bool) error {
	if err := r.contextError(); err != nil {
		return err
	}
	tb, cache, err := r.table(t)
	if err != nil {
		return err
	}
	if int(idx) > len(tb.t.Index) {
		return fmt.Errorf("memory: %s %w %d", tb.t.Name, errInvalidIndex, idx)
	}
	rows := tb.sorted(idx, cache)
	start, end := rangeBounds(tb.t, idx, rows, lo, hi)
	n := 0
	var contextErr error
	visit := func(row []any) bool {
		if contextErr = r.contextError(); contextErr != nil {
			return false
		}
		n++
		return fn(schema.CloneRow(row)) && (limit <= 0 || n < limit)
	}
	walkRows(rows, start, end, desc, visit)
	return contextErr
}

// walkRows calls visit for rows[start:end] in the given direction until it
// returns false.
func walkRows(rows [][]any, start, end int, desc bool, visit func([]any) bool) {
	if desc {
		for i := end - 1; i >= start; i-- {
			if !visit(rows[i]) {
				return
			}
		}
		return
	}
	for i := start; i < end; i++ {
		if !visit(rows[i]) {
			return
		}
	}
}

func rangeBounds(t *schema.Table, idx uint16, rows [][]any, lo, hi []any) (int, int) {
	key := func(i int) []any { return t.IndexKey(idx, rows[i]) }
	prefix := func(k, b []any) int { return schema.CompareKeys(k[:min(len(b), len(k))], b) }
	// rows are in index order: the bounds are found by binary search, so a
	// page costs O(log n + rows) on a committed state.
	start, end := 0, len(rows)
	if len(lo) > 0 {
		start = sort.Search(len(rows), func(i int) bool { return prefix(key(i), lo) >= 0 })
	}
	if len(hi) > 0 {
		end = sort.Search(len(rows), func(i int) bool { return prefix(key(i), hi) > 0 })
	}
	return start, end
}

func (b *Backend) readState() (*state, *schema.Desc, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.check(); err != nil {
		return nil, nil, err
	}
	return b.state.Load(), b.d, nil
}

// Read runs fn on the current committed state.
func (b *Backend) Read(ctx context.Context, fn func(schema.RTx) error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("memory: check read context: %w", err)
	}
	st, _, err := b.readState()
	if err != nil {
		return err
	}
	return fn(&rtx{st: st, ctxErr: ctxChecker(ctx)})
}

// Load reads tables from the current state.
func (b *Backend) Load(ctx context.Context, tables []uint16, fn func(uint16, []any) error) error {
	return b.Read(ctx, func(r schema.RTx) error { return schema.LoadTables(r, tables, fn) })
}

type wtx struct {
	rtx
	b          *data
	d          *schema.Desc
	generation uint64
	done       bool
}

// Begin starts the write transaction; a second concurrent one is an error.
func (b *Backend) Begin(ctx context.Context) (schema.WTx, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("memory: check begin context: %w", err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.check(); err != nil {
		return nil, err
	}
	if b.writing {
		return nil, errWriteOpen
	}
	b.writing = true
	return &wtx{st: b.state.Load(), dirty: map[uint16]*table{}, ctxErr: ctxChecker(ctx), b: b.data, d: b.d, generation: b.generation}, nil
}

// active prevents a finished or superseded transaction from touching its
// staged maps. Once committed, those maps belong to immutable readers.
func (w *wtx) active() error {
	if err := w.contextError(); err != nil {
		return err
	}
	w.b.mu.Lock()
	defer w.b.mu.Unlock()
	if w.done || !w.b.locked || w.generation != w.b.generation {
		return errTransactionFinished
	}
	return nil
}

func (w *wtx) Get(t uint16, pk []any) ([]any, error) {
	if err := w.active(); err != nil {
		return nil, err
	}
	return w.rtx.Get(t, pk)
}

func (w *wtx) Range(t uint16, idx uint16, lo, hi []any, desc bool, limit int, fn func([]any) bool) error {
	if err := w.active(); err != nil {
		return err
	}
	return w.rtx.Range(t, idx, lo, hi, desc, limit, fn)
}

func (w *wtx) mutable(t uint16) (*table, error) {
	tb, _, err := w.table(t)
	if err != nil {
		return nil, err
	}
	if _, ok := w.dirty[t]; !ok {
		tb = newTable(tb.t, maps(tb.rows))
		w.dirty[t] = tb
	}
	return tb, nil
}

func maps(m map[string][]any) map[string][]any {
	out := make(map[string][]any, len(m)+1)
	maps0.Copy(out, m)
	return out
}

func (w *wtx) Put(t uint16, row []any) error {
	if err := w.active(); err != nil {
		return err
	}
	tb, err := w.mutable(t)
	if err != nil {
		return err
	}
	if err := tb.t.Check(row); err != nil {
		return fmt.Errorf("memory: validate row: %w", err)
	}
	k := schema.KeyString(tb.t.Key(row))
	if err := checkUnique(tb, k, row); err != nil {
		return err
	}
	tb.rows[k] = schema.CloneRow(row)
	return nil
}

// checkUnique reports the first unique index of tb that row (stored under
// key k) would violate.
func checkUnique(tb *table, k string, row []any) error {
	for i, x := range tb.t.Index {
		if !x.Unique || !tb.t.InIndex(uint16(i+1), row) {
			continue
		}
		for ok, o := range tb.rows {
			if ok != k && tb.t.InIndex(uint16(i+1), o) && sameCols(x.Cols, row, o) {
				return uniqueError(tb.t, i)
			}
		}
	}
	return nil
}

// uniqueError reports unique index i of t (Index[i]) violated.
func uniqueError(t *schema.Table, i int) error {
	x := t.Index[i]
	cols := make([]string, len(x.Cols))
	for j, c := range x.Cols {
		cols[j] = t.Cols[c].Name
	}
	return &schema.ConstraintError{Table: t.Name, Name: x.Name, Columns: cols, Kind: schema.ConstraintUnique}
}

func sameCols(cols []int, a, b []any) bool {
	for _, c := range cols {
		if schema.Compare(a[c], b[c]) != 0 {
			return false
		}
	}
	return true
}

func (w *wtx) Delete(t uint16, pk []any) error {
	if err := w.active(); err != nil {
		return err
	}
	tb, err := w.mutable(t)
	if err != nil {
		return err
	}
	delete(tb.rows, schema.KeyString(pk))
	return nil
}

// Commit checks the references of the changed tables and publishes the
// new state.
func (w *wtx) Commit() error {
	if w.done {
		return errTransactionFinished
	}
	w.b.mu.Lock()
	defer w.b.mu.Unlock()
	if !w.b.locked || w.generation != w.b.generation {
		w.done = true
		return fmt.Errorf("%w: %w", schema.ErrNotCommitted, errTransactionFinished)
	}
	defer func() { w.done = true; w.b.writing = false }()
	if err := w.checkRefs(); err != nil {
		return err
	}
	next := &state{tables: slices.Clone(w.st.tables)}
	for t, tb := range w.dirty {
		next.tables[t] = newTable(tb.t, tb.rows)
	}
	w.b.state.Store(next)
	return nil
}

// checkRefs is the foreign key back-up: every reference of a changed
// table, and every reference to a changed table, names an existing row.
func (w *wtx) checkRefs() error {
	d := w.d
	for i := range d.Tables {
		tb := d.T(uint16(i))
		_, self := w.dirty[tb.ID]
		for ci, c := range tb.Cols {
			if c.Ref == "" {
				continue
			}
			p := d.ByName(c.Ref)
			// schema.Build validates every foreign-key table name.
			//goland:noinspection GoMaybeNil
			if _, pd := w.dirty[p.ID]; !self && !pd {
				continue
			}
			child, _, _ := w.table(tb.ID)
			parent, _, _ := w.table(p.ID)
			for _, row := range child.rows {
				if row[ci] == nil {
					continue
				}
				if _, ok := parent.rows[schema.KeyString([]any{row[ci]})]; !ok {
					return &schema.ConstraintError{
						Err:   fmt.Errorf("%w: %s.%s = %v has no %s row", errMissingRow, tb.Name, c.Name, row[ci], p.Name),
						Table: tb.Name, Name: c.Name, Columns: []string{c.Name}, Kind: schema.ConstraintReference,
					}
				}
			}
		}
	}
	return nil
}

func (w *wtx) Rollback() {
	if w.done {
		return
	}
	w.done = true
	w.b.mu.Lock()
	if w.generation == w.b.generation {
		w.b.writing = false
	}
	w.b.mu.Unlock()
}

// Export writes the image of the current state; position, when not nil,
// derives the image position from the meta row of the same read.
func (b *Backend) Export(ctx context.Context, w io.Writer, position schema.PositionFunc) (schema.Meta, error) {
	if err := ctx.Err(); err != nil {
		return schema.Meta{}, fmt.Errorf("memory: check export context: %w", err)
	}
	st, d, err := b.readState()
	if err != nil {
		return schema.Meta{}, err
	}
	meta, err := schema.WriteImage(w, d, &rtx{st: st, ctxErr: ctxChecker(ctx)}, position)
	if err != nil {
		return meta, fmt.Errorf("memory: export image: %w", err)
	}
	return meta, nil
}

// Import replaces the state with an image once its checksum verified.
func (b *Backend) Import(ctx context.Context, r io.Reader, check schema.ImageCheck) error {
	d, generation, release, err := b.beginReplace()
	if err != nil {
		return err
	}
	defer release()
	st := newState(d)
	if _, err := schema.ReadImage(r, d, check, func(t uint16, row []any) error {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("memory: check import context: %w", err)
		}
		st.tables[t].rows[schema.KeyString(d.T(t).Key(row))] = row
		return nil
	}); err != nil {
		return fmt.Errorf("memory: import image: %w", err)
	}
	return b.publish(ctx, st, d, generation)
}

// beginReplace reserves the writer for a whole-store replacement.
func (b *Backend) beginReplace() (*schema.Desc, uint64, func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.check(); err != nil {
		return nil, 0, nil, err
	}
	if b.writing {
		return nil, 0, nil, errReplaceDuringWrite
	}
	b.writing = true
	generation := b.generation
	return b.d, generation, func() {
		b.mu.Lock()
		if b.generation == generation {
			b.writing = false
		}
		b.mu.Unlock()
	}, nil
}

// publish installs a replacement state once the constraints a write
// transaction keeps hold for it too: unique indexes, then references.
func (b *Backend) publish(ctx context.Context, st *state, d *schema.Desc, generation uint64) error {
	all := map[uint16]*table{}
	for _, tb := range st.tables {
		if err := tb.checkUnique(); err != nil {
			return err
		}
		all[tb.t.ID] = tb
	}
	if err := (&wtx{st: st, dirty: all, b: b.data, d: d}).checkRefs(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("memory: check replacement context: %w", err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.open || b.generation != generation {
		return fmt.Errorf("%w: %w", schema.ErrNotCommitted, errTransactionFinished)
	}
	b.state.Store(st)
	return nil
}

func newState(d *schema.Desc) *state {
	st := &state{tables: make([]*table, len(d.Tables))}
	for i := range d.Tables {
		st.tables[i] = newTable(&d.Tables[i], map[string][]any{})
	}
	return st
}

func tableIDs(d *schema.Desc) []uint16 {
	ids := make([]uint16, len(d.Tables))
	for i := range d.Tables {
		ids[i] = d.Tables[i].ID
	}
	return ids
}

// checkUnique fails when two rows share a unique index key.
func (tb *table) checkUnique() error {
	for i, x := range tb.t.Index {
		if !x.Unique {
			continue
		}
		seen := make(map[string]struct{}, len(tb.rows))
		for _, row := range tb.rows {
			if !tb.t.InIndex(uint16(i+1), row) {
				continue
			}
			var k []byte
			for _, c := range x.Cols {
				k = schema.AppendValue(k, row[c])
			}
			if _, dup := seen[string(k)]; dup {
				return uniqueError(tb.t, i)
			}
			seen[string(k)] = struct{}{}
		}
	}
	return nil
}
