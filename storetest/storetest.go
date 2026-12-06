// Package storetest is the conformance suite for schema.Backend
// implementations. Run checks the backend contract on a fixed fixture
// schema and compares images with the memory backend; restore and cold
// restore cases run when the backend implements schema.RestoreBackend or
// schema.ColdBackend.
package storetest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

var (
	errChecksumWrite = errors.New("checksum write failed")
	errReadMoved     = errors.New("read moved")
	errRefused       = errors.New("refused")
	errRoundTrip     = errors.New("round trip")
)

// Factory makes backends of one kind.
type Factory struct {
	// New prepares one new, empty location (a directory, a database) and
	// returns a constructor of backends on it together with the FS they
	// open with. Every backend the constructor returns reaches the same
	// data, so a second open meets the first one's lock.
	New func(t testing.TB) (newBackend func() schema.Backend, fsys schema.FS)
}

// Table IDs of the fixture schema.
const (
	Meta uint16 = iota
	Groups
	Items
	Events
)

const (
	bitsPerByte         = 8
	secondGroupID       = 2
	fixtureEventTime    = 10
	rolledBackGroupID   = 9
	deletedItemID       = 40
	replacementItemID   = 42
	nextGroupID         = 3
	reopenItemCount     = 5
	dropItemCount       = 3
	eventKindTimeIndex  = 2
	taggedItemID        = 2
	duplicateNameID     = 5
	duplicateTagID      = 6
	secondSparseItemID  = 7
	stagedItemCount     = 9
	coldItemCount       = 4
	firstSparseItemID   = 3
	expectedItemCount   = 4
	largeValueShift     = 12
	checksumWriteNumber = 2
	imageItemCount      = 6
	targetItemCount     = 4
	candidateGeneration = 2
	uncommittedGroupID  = 7
	coldGeneration      = 3
)

// Desc returns the fixture schema: a meta table (id, schema, gen, note),
// groups (id, unique name), items (id, group_id referencing groups,
// unique name, sparse unique tag, score) and events (composite key kind,
// id; indexes on at and on kind, at). Some names are SQL keywords.
func Desc() *schema.Desc {
	const nameColumn = "name"
	return schema.MustBuild(1, []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int},
			{Name: "gen", Kind: schema.Int}, {Name: "note", Kind: schema.Text},
		}},
		{Name: "groups", PK: []int{0}, Seq: true, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: nameColumn, Kind: schema.Text},
		}, Index: []schema.Index{{Name: "group_name", Cols: []int{1}, Unique: true}}},
		{Name: "items", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "group_id", Kind: schema.Int, Ref: "groups"},
			{Name: nameColumn, Kind: schema.Text}, {Name: "tag", Kind: schema.Blob, Null: true},
			{Name: "score", Kind: schema.Real},
		}, Index: []schema.Index{
			{Name: "group", Cols: []int{1}},
			{Name: "item_name", Cols: []int{2}, Unique: true},
			{Name: "item_tag", Cols: []int{3}, Sparse: []int{3}, Unique: true},
		}},
		{Name: "events", PK: []int{0, 1}, Cols: []schema.Col{
			{Name: "kind", Kind: schema.Text}, {Name: "id", Kind: schema.Int},
			{Name: "at", Kind: schema.Int}, {Name: "body", Kind: schema.Text},
		}, Index: []schema.Index{
			{Name: "event_at", Cols: []int{2}},
			{Name: "event_kind_at", Cols: []int{0, 2}},
		}},
	})
}

// MetaRow is the fixture's meta row with the given generation.
func MetaRow(gen int64) []any { return []any{int64(1), int64(1), gen, "meta"} }

// GroupRow is a groups row.
func GroupRow(id int64) []any { return []any{id, fmt.Sprintf("g%03d", id)} }

// ItemRow is an items row in group gid; even ids carry a tag, odd ids
// none, so the sparse tag index holds only the even ones.
func ItemRow(id, gid int64) []any {
	var tag any
	if id%2 == 0 {
		tag = []byte{byte(id & math.MaxUint8), byte((id >> bitsPerByte) & math.MaxUint8)}
	}
	return []any{id, gid, fmt.Sprintf("i%03d", id), tag, float64(id) / 4}
}

// OSFS is an FS of operating-system paths. Lock creates the named file
// exclusively and removes it on release.
type OSFS struct{}

// lockFileMode keeps the lock file private to its owner.
const lockFileMode = 0o600

// Lock reserves name until the returned closer is closed.
func (OSFS) Lock(name string) (io.Closer, error) {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, lockFileMode)
	if err != nil {
		return nil, fmt.Errorf("storetest: open file: %w", err)
	}
	return lockFile{f}, nil
}

// Glob returns the paths that match pattern.
func (OSFS) Glob(pattern string) ([]string, error) {
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return matches, fmt.Errorf("storetest: glob files: %w", err)
	}
	return matches, nil
}

// Remove removes name.
func (OSFS) Remove(name string) error {
	if err := os.Remove(name); err != nil {
		return fmt.Errorf("storetest: remove file: %w", err)
	}
	return nil
}

type lockFile struct{ f *os.File }

func (l lockFile) Close() error { return errors.Join(l.f.Close(), os.Remove(l.f.Name())) }

// Dump returns every table of b, one line per row in key order.
func Dump(tb testing.TB, d *schema.Desc, b schema.Backend) map[string]string {
	tb.Helper()
	var out map[string]string
	if err := b.Read(tb.Context(), func(r schema.RTx) error {
		var err error
		out, err = dumpTx(d, r)
		return err
	}); err != nil {
		tb.Fatal(err)
	}
	return out
}

func dumpTx(d *schema.Desc, r schema.RTx) (map[string]string, error) {
	out := map[string]string{}
	for i := range d.Tables {
		tb := &d.Tables[i]
		var s strings.Builder
		if err := r.Range(tb.ID, 0, nil, nil, false, 0, func(row []any) bool {
			_, _ = fmt.Fprintf(&s, "%#v\n", row)
			return true
		}); err != nil {
			return nil, fmt.Errorf("storetest: scan rows: %w", err)
		}
		out[tb.Name] = s.String()
	}
	return out, nil
}

// SameData fails when two backends hold different rows.
func SameData(tb testing.TB, d *schema.Desc, a, b schema.Backend) {
	tb.Helper()
	da, db := Dump(tb, d, a), Dump(tb, d, b)
	for name, rows := range da {
		if db[name] != rows {
			tb.Fatalf("table %s differs:\n%s\n---\n%s", name, rows, db[name])
		}
	}
}

// Reimage rewrites a valid image of d, passing every row to edit and
// keeping the header. edit may change a row in place, return nil to drop
// it, or return a replacement; the result keeps the image's row order and
// carries a valid checksum.
func Reimage(tb testing.TB, d *schema.Desc, img []byte, edit func(table *schema.Table, row []any) []any) []byte {
	tb.Helper()
	type row struct {
		cols  []any
		table uint16
	}
	var rows []row
	hdr, err := schema.ReadImage(bytes.NewReader(img), d, nil, func(table uint16, cols []any) error {
		rows = append(rows, row{cols, table})
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	out := d.AppendImageHeader(nil, hdr)
	for _, r := range rows {
		table := d.T(r.table)
		if cols := edit(table, r.cols); cols != nil {
			out = schema.AppendRow(out, r.table, table.Key(cols), cols)
		}
	}
	const imageEnd = 0xFF
	out = append(out, imageEnd)
	sum := sha256.Sum256(out)
	return append(out, sum[:]...)
}

// Run runs the suite.
func Run(t *testing.T, f Factory) {
	t.Helper()
	s := suite{f: f, d: Desc()}
	t.Run("Lock", s.testLock)
	t.Run("AtomicAndRollback", s.testAtomic)
	t.Run("CancelAndCommit", s.testCancelAndCommit)
	t.Run("Reopen", s.testReopen)
	t.Run("Drop", s.testDrop)
	t.Run("ReadConsistency", s.testReadConsistency)
	t.Run("Range", s.testRange)
	t.Run("Unique", s.testUnique)
	t.Run("Kinds", s.testKinds)
	t.Run("Image", s.testImage)
	t.Run("Restore", s.testRestore)
	t.Run("Cold", s.testCold)
}

type suite struct {
	f Factory
	d *schema.Desc
}

func (s suite) mustOpen(tb testing.TB, b schema.Backend, fsys schema.FS) schema.Meta {
	tb.Helper()
	m, err := b.Open(tb.Context(), fsys, s.d)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = b.Close() })
	return m
}

func write(ctx context.Context, b schema.Backend, fn func(w schema.WTx) error) error {
	w, err := b.Begin(ctx)
	if err != nil {
		return fmt.Errorf("storetest: begin write: %w", err)
	}
	if err := fn(w); err != nil {
		w.Rollback()
		return err
	}
	if err := w.Commit(); err != nil {
		return fmt.Errorf("storetest: commit transaction: %w", err)
	}
	return nil
}

func mustWrite(tb testing.TB, b schema.Backend, fn func(w schema.WTx) error) {
	tb.Helper()
	if err := write(tb.Context(), b, fn); err != nil {
		tb.Fatal(err)
	}
}

func putAll(t schema.WTx, table uint16, rows ...[]any) error {
	for _, row := range rows {
		if err := t.Put(table, row); err != nil {
			return fmt.Errorf("storetest: put row: %w", err)
		}
	}
	return nil
}

// fill writes a meta row of generation gen, two groups and n items.
func fill(tb testing.TB, b schema.Backend, gen int64, n int) {
	tb.Helper()
	mustWrite(tb, b, func(w schema.WTx) error {
		if err := putAll(w, Meta, MetaRow(gen)); err != nil {
			return err
		}
		if err := putAll(w, Groups, GroupRow(1), GroupRow(secondGroupID)); err != nil {
			return err
		}
		for i := range n {
			if err := w.Put(Items, ItemRow(int64(i+1), int64(i%2+1))); err != nil {
				return fmt.Errorf("storetest: put row: %w", err)
			}
		}
		return w.Put(Events, []any{"k", gen, int64(fixtureEventTime), fmt.Sprint("gen ", gen)})
	})
}

func (s suite) testLock(t *testing.T) {
	ctor, fsys := s.f.New(t)
	s.mustOpen(t, ctor(), fsys)
	second := ctor()
	if _, err := second.Open(t.Context(), fsys, s.d); !errors.Is(err, schema.ErrLocked) {
		_ = second.Close()
		t.Fatalf("second open: %v, want ErrLocked", err)
	}
}

func (s suite) testAtomic(t *testing.T) {
	ctx := t.Context()
	ctor, fsys := s.f.New(t)
	b := ctor()
	s.mustOpen(t, b, fsys)
	w, err := b.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(Groups, GroupRow(rolledBackGroupID)); err != nil {
		t.Fatal(err)
	}
	if row, err := w.Get(Groups, []any{int64(rolledBackGroupID)}); err != nil || row == nil {
		t.Fatalf("own write not visible: %v %v", row, err)
	}
	w.Rollback()
	mustWrite(t, b, func(w schema.WTx) error {
		if err := putAll(w, Groups, GroupRow(1), GroupRow(secondGroupID)); err != nil {
			return err
		}
		return w.Delete(Groups, []any{int64(secondGroupID)})
	})
	s.checkDeletedIndexEntry(t, b)
}

func (s suite) checkDeletedIndexEntry(t *testing.T, b schema.Backend) {
	t.Helper()
	// An indexed row put and deleted in one transaction leaves no index
	// entry: its unique key is free in the next one.
	mustWrite(t, b, func(w schema.WTx) error {
		if err := w.Put(Items, ItemRow(deletedItemID, 1)); err != nil {
			return fmt.Errorf("storetest: put row: %w", err)
		}
		return w.Delete(Items, []any{int64(deletedItemID)})
	})
	mustWrite(t, b, func(w schema.WTx) error {
		if row, err := w.Get(Items, []any{int64(deletedItemID)}); err != nil || row != nil {
			return fmt.Errorf("deleted row visible: %v %w", row, err)
		}
		r := ItemRow(replacementItemID, 1)
		r[2], r[3] = ItemRow(deletedItemID, 1)[2], ItemRow(deletedItemID, 1)[3]
		return w.Put(Items, r)
	})
	if got := Dump(t, s.d, b); got["groups"] != fmt.Sprintf("%#v\n", GroupRow(1)) || strings.Count(got["items"], "\n") != 1 {
		t.Fatalf("after rollback and commit:\n%s%s", got["groups"], got["items"])
	}
	if err := b.Migrate(t.Context(), s.d.Schema, s.d.Schema); err != nil {
		t.Fatalf("migrate to the same schema: %v", err)
	}
}

// Begin's ctx bounds Begin and the statements only: Commit and Rollback
// never depend on it, a failed commit that rolled back wraps
// ErrNotCommitted, and afterward the backend accepts the next Begin call. A
// second Begin while one is open is an error.
func (s suite) testCancelAndCommit(t *testing.T) {
	ctx := t.Context()
	ctor, fsys := s.f.New(t)
	b := ctor()
	s.mustOpen(t, b, fsys)
	c1, cancel1 := context.WithCancel(ctx)
	w, beginErr := b.Begin(c1)
	if beginErr != nil {
		t.Fatal(beginErr)
	}
	if err := w.Put(Groups, GroupRow(1)); err != nil {
		t.Fatal(err)
	}
	cancel1()
	w.Rollback()

	c2, cancel2 := context.WithCancel(ctx)
	w, beginErr = b.Begin(c2)
	if beginErr != nil {
		t.Fatal(beginErr)
	}
	if err := w.Put(Groups, GroupRow(secondGroupID)); err != nil {
		t.Fatal(err)
	}
	if second, err := b.Begin(ctx); err == nil {
		second.Rollback()
		t.Fatal("a second write transaction began while one is open")
	}
	cancel2()
	if err := w.Commit(); err != nil {
		t.Fatalf("commit after the caller's ctx ended: %v", err)
	}

	s.checkWriteAfterRefusal(t, b)
}

func (s suite) checkWriteAfterRefusal(t *testing.T, b schema.Backend) {
	t.Helper()
	const missingGroup = 99
	err := write(t.Context(), b, func(w schema.WTx) error { return w.Put(Items, ItemRow(1, missingGroup)) })
	if !errors.Is(err, schema.ErrConstraint) || !errors.Is(err, schema.ErrNotCommitted) {
		t.Fatalf("dangling reference: %v", err)
	}
	mustWrite(t, b, func(w schema.WTx) error { return w.Put(Groups, GroupRow(nextGroupID)) })
	got := Dump(t, s.d, b)
	if want := fmt.Sprintf("%#v\n%#v\n", GroupRow(secondGroupID), GroupRow(nextGroupID)); got["groups"] != want || got["items"] != "" {
		t.Fatalf("after cancel, commit and refusal:\n%s%s", got["groups"], got["items"])
	}
}

func (s suite) testReopen(t *testing.T) {
	ctor, fsys := s.f.New(t)
	b := ctor()
	if m := s.mustOpen(t, b, fsys); m.Schema != 0 {
		t.Fatalf("new store reports schema %d", m.Schema)
	}
	fill(t, b, 1, reopenItemCount)
	before := Dump(t, s.d, b)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b2 := ctor()
	if m := s.mustOpen(t, b2, fsys); m.Schema != s.d.Schema {
		t.Fatalf("reopened store reports schema %d", m.Schema)
	}
	if got := Dump(t, s.d, b2); fmt.Sprint(got) != fmt.Sprint(before) {
		t.Fatalf("reopened data differs:\n%v\n---\n%v", got, before)
	}
}

func (s suite) testDrop(t *testing.T) {
	ctor, fsys := s.f.New(t)
	b := ctor()
	if _, err := b.Open(t.Context(), fsys, s.d); err != nil {
		t.Fatal(err)
	}
	fill(t, b, 1, dropItemCount)
	if err := b.Drop(); err != nil {
		t.Fatal(err)
	}
	b2 := ctor()
	m := s.mustOpen(t, b2, fsys)
	if got := Dump(t, s.d, b2); m.Schema != 0 || got["meta"] != "" || got["items"] != "" {
		t.Fatalf("store after drop: %+v %v", m, got)
	}
}

func (s suite) testReadConsistency(t *testing.T) {
	ctor, fsys := s.f.New(t)
	b := ctor()
	s.mustOpen(t, b, fsys)
	mustWrite(t, b, func(w schema.WTx) error { return w.Put(Groups, GroupRow(1)) })
	err := b.Read(t.Context(), func(r schema.RTx) error {
		before, getErr := r.Get(Groups, []any{int64(1)})
		if getErr != nil {
			return fmt.Errorf("storetest: get row: %w", getErr)
		}
		if err := write(t.Context(), b, func(w schema.WTx) error {
			return putAll(w, Groups, []any{int64(1), "renamed"}, GroupRow(secondGroupID))
		}); err != nil {
			return err
		}
		after, err := r.Get(Groups, []any{int64(1)})
		if err != nil {
			return fmt.Errorf("storetest: get row: %w", err)
		}
		n := 0
		if err := r.Range(Groups, 0, nil, nil, false, 0, func([]any) bool { n++; return true }); err != nil {
			return fmt.Errorf("storetest: scan rows: %w", err)
		}
		if fmt.Sprint(before) != fmt.Sprint(after) || n != 1 {
			return fmt.Errorf("%w: %v → %v, %d rows", errReadMoved, before, after, n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (s suite) testRange(t *testing.T) {
	const (
		groupCount      = 4
		itemCount       = 60
		eventCount      = 200
		firstEventTime  = -5
		eventTimes      = 20
		queryCount      = 100
		prefixPageSize  = 5
		timePageSize    = 10
		kindPageSize    = 30
		groupPageSize   = 4
		timeSpan        = 4
		kindTimeSpan    = 6
		reversePageSize = 2
	)
	kinds := [...]string{"a", "b", "c"}
	ctor, fsys := s.f.New(t)
	b := ctor()
	s.mustOpen(t, b, fsys)
	var items, events [][]any
	mustWrite(t, b, func(w schema.WTx) error {
		for g := int64(1); g <= groupCount; g++ {
			if err := w.Put(Groups, GroupRow(g)); err != nil {
				return fmt.Errorf("storetest: put row: %w", err)
			}
		}
		for i := range itemCount {
			row := ItemRow(int64(i+1), int64((i+i/groupCount)%groupCount+1))
			items = append(items, row)
			if err := w.Put(Items, row); err != nil {
				return fmt.Errorf("storetest: put row: %w", err)
			}
		}
		for i := range eventCount {
			row := []any{kinds[i%len(kinds)], int64(i), int64(i%eventTimes + firstEventTime), ""}
			events = append(events, row)
			if err := w.Put(Events, row); err != nil {
				return fmt.Errorf("storetest: put row: %w", err)
			}
		}
		return nil
	})

	for i := range queryCount {
		kind, at := kinds[i%len(kinds)], int64(i%eventTimes+firstEventTime)
		phase := i / eventTimes
		const directions = 2
		desc := (i+phase)%directions == 0
		s.checkRange(t, b, Events, events, 0, []any{kind}, []any{kind}, desc, (i+phase)%prefixPageSize)
		s.checkRange(t, b, Events, events, 1, []any{at}, []any{at + int64(phase%timeSpan)}, desc, (i+phase)%timePageSize)
		s.checkRange(t, b, Events, events, eventKindTimeIndex, []any{kind, at}, []any{kind, at + int64((i+phase)%kindTimeSpan)}, true, i%prefixPageSize)
		s.checkRange(t, b, Events, events, eventKindTimeIndex, []any{kind}, nil, false, i%kindPageSize)
		s.checkRange(t, b, Events, events, 1, nil, []any{at}, desc, 0)
		g := int64(i%groupCount + 1)
		s.checkRange(t, b, Items, items, 1, []any{g}, []any{g}, desc, (i/groupCount)%groupPageSize)
	}
	s.checkItemIndexes(t, b, items, reversePageSize)
}

func (s suite) checkItemIndexes(t *testing.T, b schema.Backend, items [][]any, reversePageSize int) {
	t.Helper()
	for i := range len(s.d.T(Items).Index) + 1 {
		if i > math.MaxUint16 {
			t.Fatal("too many indexes")
		}
		s.checkRange(t, b, Items, items, uint16(i), nil, nil, false, 0)
		s.checkRange(t, b, Items, items, uint16(i), nil, nil, true, reversePageSize)
	}
}

func (s suite) checkRange(t *testing.T, b schema.Backend, table uint16, all [][]any, idx uint16, lo, hi []any, desc bool, limit int) {
	t.Helper()
	tb := s.d.T(table)
	var want [][]any
	for _, row := range all {
		if tb.InIndex(idx, row) && schema.InRange(tb.IndexKey(idx, row), lo, hi) {
			want = append(want, row)
		}
	}
	slices.SortStableFunc(want, func(a, c []any) int {
		if n := schema.CompareKeys(tb.IndexKey(idx, a), tb.IndexKey(idx, c)); n != 0 {
			return n
		}
		return schema.CompareKeys(tb.Key(a), tb.Key(c))
	})
	if desc {
		slices.Reverse(want)
	}
	if limit > 0 && len(want) > limit {
		want = want[:limit]
	}
	var got [][]any
	if err := b.Read(t.Context(), func(rt schema.RTx) error {
		return rt.Range(table, idx, lo, hi, desc, limit, func(row []any) bool { got = append(got, row); return true })
	}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s idx %d %v..%v desc %v limit %d:\n got %v\nwant %v", tb.Name, idx, lo, hi, desc, limit, got, want)
	}
}

func (s suite) testUnique(t *testing.T) {
	ctor, fsys := s.f.New(t)
	b := ctor()
	s.mustOpen(t, b, fsys)
	mustWrite(t, b, func(w schema.WTx) error {
		return errors.Join(w.Put(Groups, GroupRow(1)), w.Put(Items, ItemRow(1, 1)), w.Put(Items, ItemRow(taggedItemID, 1)))
	})
	dupName := ItemRow(duplicateNameID, 1)
	dupName[2] = ItemRow(1, 1)[2]
	dupTag := ItemRow(duplicateTagID, 1)
	dupTag[3] = ItemRow(taggedItemID, 1)[3]
	for index, row := range map[string][]any{"item_name": dupName, "item_tag": dupTag} {
		err := write(t.Context(), b, func(w schema.WTx) error { return w.Put(Items, row) })
		checkUnique(t, err, index)
	}
	// Sparse: rows without a tag do not collide.
	mustWrite(t, b, func(w schema.WTx) error {
		return errors.Join(w.Put(Items, ItemRow(firstSparseItemID, 1)), w.Put(Items, ItemRow(secondSparseItemID, 1)))
	})
	if got := Dump(t, s.d, b)["items"]; strings.Count(got, "\n") != expectedItemCount {
		t.Fatalf("items:\n%s", got)
	}
}

func (s suite) testKinds(t *testing.T) {
	ctor, fsys := s.f.New(t)
	b := ctor()
	s.mustOpen(t, b, fsys)
	rows := [][]any{
		{int64(math.MinInt64), int64(1), "", []byte{1}, -1.5},
		{int64(-1), int64(1), "é\x00ü", []byte{0, 255}, math.MaxFloat64},
		{int64(0), int64(1), strings.Repeat("x", 1<<largeValueShift), nil, math.SmallestNonzeroFloat64},
		{int64(math.MaxInt64), int64(1), "\u4e2d", bytes.Repeat([]byte{7}, 1<<largeValueShift), 0.0},
	}
	mustWrite(t, b, func(w schema.WTx) error {
		if err := w.Put(Groups, GroupRow(1)); err != nil {
			return fmt.Errorf("storetest: put row: %w", err)
		}
		return putAll(w, Items, rows...)
	})
	if err := b.Read(t.Context(), func(r schema.RTx) error {
		for _, want := range rows {
			got, err := r.Get(Items, []any{want[0]})
			if err != nil {
				return fmt.Errorf("storetest: get row: %w", err)
			}
			if fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", want) {
				return fmt.Errorf("%w:\n got %#v\nwant %#v", errRoundTrip, got, want)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// checksumErrorWriter fails the write that carries the checksum.
type checksumErrorWriter struct {
	err    error
	writes int
}

func (w *checksumErrorWriter) Write(b []byte) (int, error) {
	w.writes++
	if w.writes == checksumWriteNumber {
		return 0, w.err
	}
	return len(b), nil
}

func (s suite) testImage(t *testing.T) {
	ctx := t.Context()
	ctor, fsys := s.f.New(t)
	b := ctor()
	s.mustOpen(t, b, fsys)
	const imageGeneration = 7
	fill(t, b, imageGeneration, imageItemCount)
	var position []byte
	positionOf := func(meta []any) []byte { return fmt.Appendf(nil, "pos-%v", meta[2]) }
	var img bytes.Buffer
	m, err := b.Export(ctx, &img, func(meta []any) ([]byte, error) {
		position = positionOf(meta)
		return position, nil
	})
	if err != nil || m.Schema != s.d.Schema {
		t.Fatalf("export: %+v %v", m, err)
	}
	stop := errChecksumWrite
	if _, err := b.Export(ctx, &checksumErrorWriter{err: stop}, func(meta []any) ([]byte, error) { return positionOf(meta), nil }); !errors.Is(err, stop) {
		t.Fatalf("checksum write error: %v", err)
	}
	if _, err := b.Export(ctx, io.Discard, func([]any) ([]byte, error) { return nil, stop }); !errors.Is(err, stop) {
		t.Fatalf("position error: %v", err)
	}
	s.checkImageImports(t, b, &img, position, imageGeneration, positionOf)
}

func (s suite) checkImageImports(t *testing.T, b schema.Backend, img *bytes.Buffer, position []byte, imageGeneration int64, positionOf func([]any) []byte) {
	t.Helper()
	ctx := t.Context()
	// Into the reference backend and into a new backend of this kind.
	ref := memory.New()
	s.mustOpen(t, ref, nil)
	otherCtor, otherFS := s.f.New(t)
	other := otherCtor()
	s.mustOpen(t, other, otherFS)
	for _, other := range []schema.Backend{ref, other} {
		var hdr schema.ImageHeader
		var meta []any
		if err := other.Import(ctx, bytes.NewReader(img.Bytes()), func(h schema.ImageHeader, row []any) error {
			hdr, meta = h, row
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(hdr.Position, position) || hdr.Schema != s.d.Schema || fmt.Sprint(meta) != fmt.Sprint(MetaRow(imageGeneration)) {
			t.Fatalf("image check got %+v %v", hdr, meta)
		}
		SameData(t, s.d, b, other)
		var again bytes.Buffer
		if _, err := other.Export(ctx, &again, func(meta []any) ([]byte, error) { return positionOf(meta), nil }); err != nil || !bytes.Equal(again.Bytes(), img.Bytes()) {
			t.Fatalf("re-export differs (%v)", err)
		}
	}
	s.checkRejectedImages(t, b, ref, img)
}

func (s suite) checkRejectedImages(t *testing.T, b, ref schema.Backend, img *bytes.Buffer) {
	t.Helper()
	ctx := t.Context()
	before := Dump(t, s.d, b)
	refused := errRefused
	if err := b.Import(ctx, bytes.NewReader(img.Bytes()), func(schema.ImageHeader, []any) error { return refused }); !errors.Is(err, refused) {
		t.Fatalf("refusing check: %v", err)
	}
	bad := slices.Clone(img.Bytes())
	bad[len(bad)/2] ^= 1
	if err := b.Import(ctx, bytes.NewReader(bad), nil); err == nil {
		t.Fatal("damaged image imported")
	}
	if err := b.Import(ctx, bytes.NewReader(img.Bytes()[:img.Len()-5]), nil); err == nil {
		t.Fatal("truncated image imported")
	}
	s.checkInvalidImageRows(t, b, ref, img)
	SameData(t, s.d, b, ref)
	if after := Dump(t, s.d, b); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatal("failed import changed data")
	}
}

func (s suite) checkInvalidImageRows(t *testing.T, b, ref schema.Backend, img *bytes.Buffer) {
	t.Helper()
	ctx := t.Context()
	// Well-formed images whose rows break a rule change nothing in any
	// backend.
	dupName := Reimage(t, s.d, img.Bytes(), func(tb *schema.Table, row []any) []any {
		if tb.ID == Items {
			row[2] = "same"
		}
		return row
	})
	dangling := Reimage(t, s.d, img.Bytes(), func(tb *schema.Table, row []any) []any {
		if tb.ID == Groups {
			return nil
		}
		return row
	})
	noMeta := Reimage(t, s.d, img.Bytes(), func(tb *schema.Table, row []any) []any {
		if tb.ID == Meta {
			return nil
		}
		return row
	})
	for name, bad := range map[string][]byte{"duplicate unique key": dupName, "dangling reference": dangling, "no meta row": noMeta} {
		for _, other := range []schema.Backend{b, ref} {
			checkImportError(t, name, other.Import(ctx, bytes.NewReader(bad), nil))
		}
	}
}

// checkImportError wants the import of the invalid image name refused,
// a broken constraint reported as one.
func checkImportError(t *testing.T, name string, err error) {
	t.Helper()
	switch {
	case err == nil:
		t.Fatalf("%s: imported", name)
	case name == "duplicate unique key":
		checkUnique(t, err, "item_name")
	case name == "dangling reference":
		if ce, ok := errors.AsType[*schema.ConstraintError](err); !ok || ce.Kind != schema.ConstraintReference {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// checkUnique wants err to report the unique index of items named index.
func checkUnique(t *testing.T, err error, index string) {
	t.Helper()
	ce, ok := errors.AsType[*schema.ConstraintError](err)
	if !ok || !errors.Is(err, schema.ErrConstraint) || ce.Kind != schema.ConstraintUnique || ce.Table != "items" || ce.Name != index || len(ce.Columns) != 1 {
		t.Fatalf("duplicate %s: %v (%+v)", index, err, ce)
	}
}

func (s suite) testRestore(t *testing.T) {
	ctx := t.Context()
	ctor, fsys := s.f.New(t)
	target, ok := ctor().(schema.RestoreBackend)
	if !ok {
		t.Skip("not a RestoreBackend")
	}
	s.mustOpen(t, target, fsys)
	fill(t, target, 1, targetItemCount)
	candidate := target.Candidate()
	s.fillCandidate(t, candidate, fsys, candidateGeneration, stagedItemCount)
	checkCandidateIsolation(t, candidate)
	if err := target.InstallCandidate(ctx, target, func(schema.RTx, schema.RTx) error { return nil }); err == nil {
		t.Fatal("installed the target into itself")
	}
	before := Dump(t, s.d, target)
	refused := errRefused
	err := target.InstallCandidate(ctx, candidate, func(tgt, cand schema.RTx) error {
		if gen(t, tgt) != 1 || gen(t, cand) != candidateGeneration {
			t.Errorf("check sees target %d, candidate %d", gen(t, tgt), gen(t, cand))
		}
		return refused
	})
	if !errors.Is(err, refused) {
		t.Fatalf("refusing check: %v", err)
	}
	if got := Dump(t, s.d, target); fmt.Sprint(got) != fmt.Sprint(before) {
		t.Fatal("refused install changed data")
	}
	if err := target.InstallCandidate(ctx, candidate, func(schema.RTx, schema.RTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	SameData(t, s.d, candidate, target)
	if err := candidate.Close(); err != nil {
		t.Fatal(err)
	}
	s.checkInstalledRows(t, target, ctor, fsys)
}

func (s suite) checkInstalledRows(t *testing.T, target schema.Backend, ctor func() schema.Backend, fsys schema.FS) {
	t.Helper()
	// The installed rows are the target's own: writes and reopen keep them.
	mustWrite(t, target, func(w schema.WTx) error { return w.Put(Groups, GroupRow(nextGroupID)) })
	want := Dump(t, s.d, target)
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	again := ctor()
	s.mustOpen(t, again, fsys)
	if got := Dump(t, s.d, again); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatal("installed data lost on reopen")
	}
}

func checkCandidateIsolation(t *testing.T, candidate schema.Backend) {
	t.Helper()
	ctx := t.Context()
	// A candidate is a backend like any other: it reads beside its writer.
	w, beginErr := candidate.Begin(ctx)
	if beginErr != nil {
		t.Fatal(beginErr)
	}
	if err := w.Put(Groups, GroupRow(uncommittedGroupID)); err != nil {
		t.Fatal(err)
	}
	if err := candidate.Read(ctx, func(r schema.RTx) error {
		row, err := r.Get(Groups, []any{int64(uncommittedGroupID)})
		if row != nil {
			t.Error("candidate read sees an uncommitted row")
		}
		if err != nil {
			return fmt.Errorf("storetest: get row: %w", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("candidate read beside its writer: %v", err)
	}
	w.Rollback()
}

// fillCandidate opens a candidate and fills it with generation g.
func (s suite) fillCandidate(t *testing.T, candidate schema.Backend, fsys schema.FS, g int64, n int) {
	t.Helper()
	if m := s.mustOpen(t, candidate, fsys); m.Schema != 0 {
		t.Fatalf("candidate is not new: %+v", m)
	}
	fill(t, candidate, g, n)
}

func gen(tb testing.TB, r schema.RTx) int64 {
	tb.Helper()
	row, err := r.Get(Meta, []any{int64(1)})
	if err != nil {
		tb.Fatal(err)
	}
	if row == nil {
		return 0
	}
	g, ok := row[2].(int64)
	if !ok {
		tb.Fatalf("generation has type %T", row[2])
	}
	return g
}

func (s suite) testCold(t *testing.T) {
	ctx := t.Context()
	ctor, fsys := s.f.New(t)
	cold, ok := ctor().(schema.ColdBackend)
	if !ok {
		t.Skip("not a ColdBackend")
	}
	offlineGen := func() (int64, bool) {
		t.Helper()
		var g int64
		var called bool
		if err := cold.OfflineRead(ctx, fsys, s.d, func(r schema.RTx) error {
			g, called = gen(t, r), true
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return g, called
	}
	if _, called := offlineGen(); called {
		t.Fatal("OfflineRead read a store that does not exist")
	}

	// A refused check on a new location leaves no store behind.
	refused := errRefused
	if _, err := cold.OpenColdTarget(ctx, fsys, s.d, func(r schema.RTx) error {
		if g := gen(t, r); g != 0 {
			t.Errorf("new target generation %d", g)
		}
		return refused
	}); !errors.Is(err, refused) {
		t.Fatalf("refusing check: %v", err)
	}
	if _, called := offlineGen(); called {
		t.Fatal("refused cold target left a store")
	}

	finish, openErr := cold.OpenColdTarget(ctx, fsys, s.d, func(schema.RTx) error { return nil })
	if openErr != nil {
		t.Fatal(openErr)
	}
	candidate := cold.Candidate()
	s.fillCandidate(t, candidate, fsys, coldGeneration, coldItemCount)
	s.discardInstalledCandidate(t, cold, candidate, finish)
	if _, called := offlineGen(); called {
		t.Fatal("unpreserved cold target left a store")
	}
	s.checkPreservedColdTarget(t, cold, candidate, ctor, fsys, offlineGen)
}

func (s suite) discardInstalledCandidate(t *testing.T, cold schema.ColdBackend, candidate schema.Backend, finish func(bool) error) {
	t.Helper()
	ctx := t.Context()
	// Restore into a new location, finish without preserving: nothing stays.
	if err := cold.InstallCandidate(ctx, candidate, func(schema.RTx, schema.RTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := finish(false); err != nil {
		t.Fatal(err)
	}
}

func (s suite) checkPreservedColdTarget(t *testing.T, cold schema.ColdBackend, candidate schema.Backend, ctor func() schema.Backend, fsys schema.FS, offlineGen func() (int64, bool)) {
	t.Helper()
	ctx := t.Context()
	// Again, preserving: the store holds the candidate.
	finish, openErr := cold.OpenColdTarget(ctx, fsys, s.d, func(schema.RTx) error { return nil })
	if openErr != nil {
		t.Fatal(openErr)
	}
	if err := cold.InstallCandidate(ctx, candidate, func(schema.RTx, schema.RTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	want := Dump(t, s.d, cold)
	if err := finish(true); err != nil {
		t.Fatal(err)
	}
	// Only the first finish acts: a stale one neither closes another
	// opener nor removes the preserved store.
	other := ctor()
	s.mustOpen(t, other, fsys)
	if err := finish(false); err != nil {
		t.Fatal(err)
	}
	if got := Dump(t, s.d, other); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatal("a second finish changed the store")
	}
	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
	checkOfflineGeneration(t, offlineGen)
	s.checkExistingColdTarget(t, cold, fsys, offlineGen)
	s.checkLiveColdTarget(t, cold, candidate, ctor, fsys, want)
}

func (s suite) checkExistingColdTarget(t *testing.T, cold schema.ColdBackend, fsys schema.FS, offlineGen func() (int64, bool)) {
	t.Helper()
	ctx := t.Context()
	// Finishing without preserve keeps a store the call did not create.
	finish, openErr := cold.OpenColdTarget(ctx, fsys, s.d, func(schema.RTx) error { return nil })
	if openErr != nil {
		t.Fatal(openErr)
	}
	if err := finish(false); err != nil {
		t.Fatal(err)
	}
	if g, called := offlineGen(); !called || g != coldGeneration {
		t.Fatalf("existing store after finish(false): generation %d (read %v)", g, called)
	}

	// An existing store survives a refused check, and the check sees it.
	if _, err := cold.OpenColdTarget(ctx, fsys, s.d, func(r schema.RTx) error {
		if g := gen(t, r); g != coldGeneration {
			t.Errorf("existing target generation %d", g)
		}
		return errRefused
	}); !errors.Is(err, errRefused) {
		t.Fatalf("refusing check: %v", err)
	}
}

func (s suite) checkLiveColdTarget(t *testing.T, cold schema.ColdBackend, candidate schema.Backend, ctor func() schema.Backend, fsys schema.FS, want map[string]string) {
	t.Helper()
	ctx := t.Context()
	live := ctor()
	s.mustOpen(t, live, fsys)
	if got := Dump(t, s.d, live); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatal("cold restore data differs after reopen")
	}

	// A running store excludes both cold operations.
	if err := cold.OfflineRead(ctx, fsys, s.d, func(schema.RTx) error { return nil }); !errors.Is(err, schema.ErrLocked) {
		t.Fatalf("OfflineRead of an open store: %v", err)
	}
	if fin, err := cold.OpenColdTarget(ctx, fsys, s.d, func(schema.RTx) error { return nil }); !errors.Is(err, schema.ErrLocked) {
		if err == nil {
			_ = fin(true)
		}
		t.Fatalf("OpenColdTarget of an open store: %v", err)
	}
	if err := live.Close(); err != nil {
		t.Fatal(err)
	}
	if err := candidate.Close(); err != nil {
		t.Fatal(err)
	}
}

func checkOfflineGeneration(t *testing.T, offlineGen func() (int64, bool)) {
	t.Helper()
	if g, called := offlineGen(); !called || g != coldGeneration {
		t.Fatalf("offline generation %d (read %v), want 3", g, called)
	}
}
