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
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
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

// Desc returns the fixture schema: a meta table (id, schema, gen, note),
// groups (id, unique name), items (id, group_id referencing groups,
// unique name, sparse unique tag, score) and events (composite key kind,
// id; indexes on at and on kind, at). Some names are SQL keywords.
func Desc() *schema.Desc {
	return schema.MustBuild(1, []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int},
			{Name: "gen", Kind: schema.Int}, {Name: "note", Kind: schema.Text},
		}},
		{Name: "groups", PK: []int{0}, Seq: true, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "name", Kind: schema.Text},
		}, Index: []schema.Index{{Name: "group_name", Cols: []int{1}, Unique: true}}},
		{Name: "items", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "group_id", Kind: schema.Int, Ref: "groups"},
			{Name: "name", Kind: schema.Text}, {Name: "tag", Kind: schema.Blob, Null: true},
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
		tag = []byte{byte(id), byte(id >> 8)}
	}
	return []any{id, gid, fmt.Sprintf("i%03d", id), tag, float64(id) / 4}
}

// OSFS is an FS of operating-system paths. Lock creates the named file
// exclusively and removes it on release.
type OSFS struct{}

// Lock reserves name until the returned closer is closed.
func (OSFS) Lock(name string) (io.Closer, error) {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	return lockFile{f}, nil
}

// Glob returns the paths that match pattern.
func (OSFS) Glob(pattern string) ([]string, error) { return filepath.Glob(pattern) }

// Remove removes name.
func (OSFS) Remove(name string) error { return os.Remove(name) }

type lockFile struct{ f *os.File }

func (l lockFile) Close() error { return errors.Join(l.f.Close(), os.Remove(l.f.Name())) }

// Dump returns every table of b, one line per row in key order.
func Dump(t testing.TB, d *schema.Desc, b schema.Backend) map[string]string {
	t.Helper()
	var out map[string]string
	if err := b.Read(t.Context(), func(r schema.RTx) (err error) {
		out, err = dumpTx(d, r)
		return err
	}); err != nil {
		t.Fatal(err)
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
			return nil, err
		}
		out[tb.Name] = s.String()
	}
	return out, nil
}

// SameData fails when two backends hold different rows.
func SameData(t testing.TB, d *schema.Desc, a, b schema.Backend) {
	t.Helper()
	da, db := Dump(t, d, a), Dump(t, d, b)
	for name, rows := range da {
		if db[name] != rows {
			t.Fatalf("table %s differs:\n%s\n---\n%s", name, rows, db[name])
		}
	}
}

// Reimage rewrites a valid image of d, passing every row to edit and
// keeping the header. edit may change a row in place, return nil to drop
// it, or return a replacement; the result keeps the image's row order and
// carries a valid checksum.
func Reimage(t testing.TB, d *schema.Desc, img []byte, edit func(tb *schema.Table, row []any) []any) []byte {
	t.Helper()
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
		t.Fatal(err)
	}
	out := d.AppendImageHeader(nil, hdr)
	for _, r := range rows {
		tb := d.T(r.table)
		if cols := edit(tb, r.cols); cols != nil {
			out = schema.AppendRow(out, r.table, tb.Key(cols), cols)
		}
	}
	out = append(out, 0xFF)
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

// open opens a new backend at a new location; Cleanup closes it.
func (s suite) open(t testing.TB) schema.Backend {
	t.Helper()
	ctor, fsys := s.f.New(t)
	b := ctor()
	s.mustOpen(t, b, fsys)
	return b
}

func (s suite) mustOpen(t testing.TB, b schema.Backend, fsys schema.FS) schema.Meta {
	t.Helper()
	m, err := b.Open(t.Context(), fsys, s.d)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return m
}

func write(ctx context.Context, b schema.Backend, fn func(w schema.WTx) error) error {
	w, err := b.Begin(ctx)
	if err != nil {
		return err
	}
	if err := fn(w); err != nil {
		w.Rollback()
		return err
	}
	return w.Commit()
}

func mustWrite(t testing.TB, b schema.Backend, fn func(w schema.WTx) error) {
	t.Helper()
	if err := write(t.Context(), b, fn); err != nil {
		t.Fatal(err)
	}
}

func putAll(t schema.WTx, table uint16, rows ...[]any) error {
	for _, row := range rows {
		if err := t.Put(table, row); err != nil {
			return err
		}
	}
	return nil
}

// fill writes a meta row of generation gen, two groups and n items.
func fill(t testing.TB, b schema.Backend, gen int64, n int) {
	t.Helper()
	mustWrite(t, b, func(w schema.WTx) error {
		if err := putAll(w, Meta, MetaRow(gen)); err != nil {
			return err
		}
		if err := putAll(w, Groups, GroupRow(1), GroupRow(2)); err != nil {
			return err
		}
		for i := range n {
			if err := w.Put(Items, ItemRow(int64(i+1), int64(i%2+1))); err != nil {
				return err
			}
		}
		return w.Put(Events, []any{"k", gen, int64(10), fmt.Sprint("gen ", gen)})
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
	b := s.open(t)
	w, err := b.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(Groups, GroupRow(9)); err != nil {
		t.Fatal(err)
	}
	if row, err := w.Get(Groups, []any{int64(9)}); err != nil || row == nil {
		t.Fatalf("own write not visible: %v %v", row, err)
	}
	w.Rollback()
	mustWrite(t, b, func(w schema.WTx) error {
		if err := putAll(w, Groups, GroupRow(1), GroupRow(2)); err != nil {
			return err
		}
		return w.Delete(Groups, []any{int64(2)})
	})
	// An indexed row put and deleted in one transaction leaves no index
	// entry: its unique key is free in the next one.
	mustWrite(t, b, func(w schema.WTx) error {
		if err := w.Put(Items, ItemRow(40, 1)); err != nil {
			return err
		}
		return w.Delete(Items, []any{int64(40)})
	})
	mustWrite(t, b, func(w schema.WTx) error {
		if row, err := w.Get(Items, []any{int64(40)}); err != nil || row != nil {
			return fmt.Errorf("deleted row visible: %v %w", row, err)
		}
		r := ItemRow(42, 1)
		r[2], r[3] = ItemRow(40, 1)[2], ItemRow(40, 1)[3]
		return w.Put(Items, r)
	})
	if got := Dump(t, s.d, b); got["groups"] != fmt.Sprintf("%#v\n", GroupRow(1)) || strings.Count(got["items"], "\n") != 1 {
		t.Fatalf("after rollback and commit:\n%s%s", got["groups"], got["items"])
	}
	if err := b.Migrate(ctx, s.d.Schema, s.d.Schema); err != nil {
		t.Fatalf("migrate to the same schema: %v", err)
	}
}

// Begin's ctx bounds Begin and the statements only: Commit and Rollback
// never depend on it, a failed commit that rolled back wraps
// ErrNotCommitted, and afterward the backend accepts the next Begin call. A
// second Begin while one is open is an error.
func (s suite) testCancelAndCommit(t *testing.T) {
	ctx := t.Context()
	b := s.open(t)
	c1, cancel1 := context.WithCancel(ctx)
	w, err := b.Begin(c1)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(Groups, GroupRow(1)); err != nil {
		t.Fatal(err)
	}
	cancel1()
	w.Rollback()

	c2, cancel2 := context.WithCancel(ctx)
	w, err = b.Begin(c2)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(Groups, GroupRow(2)); err != nil {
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

	err = write(ctx, b, func(w schema.WTx) error { return w.Put(Items, ItemRow(1, 99)) })
	if !errors.Is(err, schema.ErrConstraint) || !errors.Is(err, schema.ErrNotCommitted) {
		t.Fatalf("dangling reference: %v", err)
	}
	mustWrite(t, b, func(w schema.WTx) error { return w.Put(Groups, GroupRow(3)) })
	got := Dump(t, s.d, b)
	if want := fmt.Sprintf("%#v\n%#v\n", GroupRow(2), GroupRow(3)); got["groups"] != want || got["items"] != "" {
		t.Fatalf("after cancel, commit and refusal:\n%s%s", got["groups"], got["items"])
	}
}

func (s suite) testReopen(t *testing.T) {
	ctor, fsys := s.f.New(t)
	b := ctor()
	if m := s.mustOpen(t, b, fsys); m.Schema != 0 {
		t.Fatalf("new store reports schema %d", m.Schema)
	}
	fill(t, b, 1, 5)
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
	fill(t, b, 1, 3)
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
	b := s.open(t)
	mustWrite(t, b, func(w schema.WTx) error { return w.Put(Groups, GroupRow(1)) })
	err := b.Read(t.Context(), func(r schema.RTx) error {
		before, err := r.Get(Groups, []any{int64(1)})
		if err != nil {
			return err
		}
		if err := write(t.Context(), b, func(w schema.WTx) error {
			return putAll(w, Groups, []any{int64(1), "renamed"}, GroupRow(2))
		}); err != nil {
			return err
		}
		after, err := r.Get(Groups, []any{int64(1)})
		if err != nil {
			return err
		}
		n := 0
		if err := r.Range(Groups, 0, nil, nil, false, 0, func([]any) bool { n++; return true }); err != nil {
			return err
		}
		if fmt.Sprint(before) != fmt.Sprint(after) || n != 1 {
			return fmt.Errorf("read moved: %v → %v, %d rows", before, after, n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (s suite) testRange(t *testing.T) {
	ctx := t.Context()
	b := s.open(t)
	r := rand.New(rand.NewPCG(5, 6))
	var items, events [][]any
	mustWrite(t, b, func(w schema.WTx) error {
		for g := int64(1); g <= 4; g++ {
			if err := w.Put(Groups, GroupRow(g)); err != nil {
				return err
			}
		}
		for i := range 60 {
			row := ItemRow(int64(i+1), int64(r.IntN(4)+1))
			items = append(items, row)
			if err := w.Put(Items, row); err != nil {
				return err
			}
		}
		for i := range 200 {
			row := []any{[]string{"a", "b", "c"}[r.IntN(3)], int64(i), int64(r.IntN(20) - 5), ""}
			events = append(events, row)
			if err := w.Put(Events, row); err != nil {
				return err
			}
		}
		return nil
	})
	check := func(table uint16, all [][]any, idx uint16, lo, hi []any, desc bool, limit int) {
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
		if err := b.Read(ctx, func(rt schema.RTx) error {
			return rt.Range(table, idx, lo, hi, desc, limit, func(row []any) bool { got = append(got, row); return true })
		}); err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s idx %d %v..%v desc %v limit %d:\n got %v\nwant %v", tb.Name, idx, lo, hi, desc, limit, got, want)
		}
	}
	for range 100 {
		kind, at := []string{"a", "b", "c"}[r.IntN(3)], int64(r.IntN(20)-5)
		check(Events, events, 0, []any{kind}, []any{kind}, r.IntN(2) == 0, r.IntN(5))
		check(Events, events, 1, []any{at}, []any{at + int64(r.IntN(4))}, r.IntN(2) == 0, r.IntN(10))
		check(Events, events, 2, []any{kind, at}, []any{kind, at + int64(r.IntN(6))}, true, r.IntN(5))
		check(Events, events, 2, []any{kind}, nil, false, r.IntN(30))
		check(Events, events, 1, nil, []any{at}, r.IntN(2) == 0, 0)
		g := int64(r.IntN(4) + 1)
		check(Items, items, 1, []any{g}, []any{g}, r.IntN(2) == 0, r.IntN(4))
	}
	for i := range len(s.d.T(Items).Index) + 1 {
		if i > math.MaxUint16 {
			t.Fatal("too many indexes")
		}
		check(Items, items, uint16(i), nil, nil, false, 0)
		check(Items, items, uint16(i), nil, nil, true, 2)
	}
}

func (s suite) testUnique(t *testing.T) {
	b := s.open(t)
	mustWrite(t, b, func(w schema.WTx) error {
		return errors.Join(w.Put(Groups, GroupRow(1)), w.Put(Items, ItemRow(1, 1)), w.Put(Items, ItemRow(2, 1)))
	})
	dupName := ItemRow(5, 1)
	dupName[2] = ItemRow(1, 1)[2]
	dupTag := ItemRow(6, 1)
	dupTag[3] = ItemRow(2, 1)[3]
	for name, row := range map[string][]any{"name": dupName, "tag": dupTag} {
		if err := write(t.Context(), b, func(w schema.WTx) error { return w.Put(Items, row) }); !errors.Is(err, schema.ErrConstraint) {
			t.Fatalf("duplicate %s: %v", name, err)
		}
	}
	// Sparse: rows without a tag do not collide.
	mustWrite(t, b, func(w schema.WTx) error { return errors.Join(w.Put(Items, ItemRow(3, 1)), w.Put(Items, ItemRow(7, 1))) })
	if got := Dump(t, s.d, b)["items"]; strings.Count(got, "\n") != 4 {
		t.Fatalf("items:\n%s", got)
	}
}

func (s suite) testKinds(t *testing.T) {
	b := s.open(t)
	rows := [][]any{
		{int64(math.MinInt64), int64(1), "", []byte{1}, -1.5},
		{int64(-1), int64(1), "é\x00ü", []byte{0, 255}, math.MaxFloat64},
		{int64(0), int64(1), strings.Repeat("x", 1<<12), nil, math.SmallestNonzeroFloat64},
		{int64(math.MaxInt64), int64(1), "\u4e2d", bytes.Repeat([]byte{7}, 1<<12), 0.0},
	}
	mustWrite(t, b, func(w schema.WTx) error {
		if err := w.Put(Groups, GroupRow(1)); err != nil {
			return err
		}
		return putAll(w, Items, rows...)
	})
	if err := b.Read(t.Context(), func(r schema.RTx) error {
		for _, want := range rows {
			got, err := r.Get(Items, []any{want[0]})
			if err != nil {
				return err
			}
			if fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", want) {
				return fmt.Errorf("round trip:\n got %#v\nwant %#v", got, want)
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
	if w.writes == 2 {
		return 0, w.err
	}
	return len(b), nil
}

func (s suite) testImage(t *testing.T) {
	ctx := t.Context()
	b := s.open(t)
	fill(t, b, 7, 6)
	var position []byte
	positionOf := func(meta []any) ([]byte, error) { return fmt.Appendf(nil, "pos-%v", meta[2]), nil }
	var img bytes.Buffer
	m, err := b.Export(ctx, &img, func(meta []any) ([]byte, error) {
		var err error
		position, err = positionOf(meta)
		return position, err
	})
	if err != nil || m.Schema != s.d.Schema {
		t.Fatalf("export: %+v %v", m, err)
	}
	stop := errors.New("checksum write failed")
	if _, err := b.Export(ctx, &checksumErrorWriter{err: stop}, positionOf); !errors.Is(err, stop) {
		t.Fatalf("checksum write error: %v", err)
	}
	if _, err := b.Export(ctx, io.Discard, func([]any) ([]byte, error) { return nil, stop }); !errors.Is(err, stop) {
		t.Fatalf("position error: %v", err)
	}
	// Into the reference backend and into a new backend of this kind.
	ref := memory.New()
	s.mustOpen(t, ref, nil)
	for _, other := range []schema.Backend{ref, s.open(t)} {
		var hdr schema.ImageHeader
		var meta []any
		if err := other.Import(ctx, bytes.NewReader(img.Bytes()), func(h schema.ImageHeader, row []any) error {
			hdr, meta = h, row
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(hdr.Position, position) || hdr.Schema != s.d.Schema || fmt.Sprint(meta) != fmt.Sprint(MetaRow(7)) {
			t.Fatalf("image check got %+v %v", hdr, meta)
		}
		SameData(t, s.d, b, other)
		var again bytes.Buffer
		if _, err := other.Export(ctx, &again, positionOf); err != nil || !bytes.Equal(again.Bytes(), img.Bytes()) {
			t.Fatalf("re-export differs (%v)", err)
		}
	}
	before := Dump(t, s.d, b)
	refused := errors.New("refused")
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
			if err := other.Import(ctx, bytes.NewReader(bad), nil); err == nil {
				t.Fatalf("%s: imported", name)
			}
		}
	}
	SameData(t, s.d, b, ref)
	if after := Dump(t, s.d, b); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Fatal("failed import changed data")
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
	fill(t, target, 1, 4)
	candidate := s.stage(t, target, fsys, 2, 9)
	// A candidate is a backend like any other: it reads beside its writer.
	w, err := candidate.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(Groups, GroupRow(7)); err != nil {
		t.Fatal(err)
	}
	if err := candidate.Read(ctx, func(r schema.RTx) error {
		row, err := r.Get(Groups, []any{int64(7)})
		if row != nil {
			t.Error("candidate read sees an uncommitted row")
		}
		return err
	}); err != nil {
		t.Fatalf("candidate read beside its writer: %v", err)
	}
	w.Rollback()
	if err := target.InstallCandidate(ctx, target, func(schema.RTx, schema.RTx) error { return nil }); err == nil {
		t.Fatal("installed the target into itself")
	}
	before := Dump(t, s.d, target)
	refused := errors.New("refused")
	err = target.InstallCandidate(ctx, candidate, func(tgt, cand schema.RTx) error {
		if gen(t, tgt) != 1 || gen(t, cand) != 2 {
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
	// The installed rows are the target's own: writes and reopen keep them.
	mustWrite(t, target, func(w schema.WTx) error { return w.Put(Groups, GroupRow(3)) })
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

// stage opens a candidate of target and fills it with generation g.
func (s suite) stage(t testing.TB, target schema.RestoreBackend, fsys schema.FS, g int64, n int) schema.Backend {
	t.Helper()
	candidate := target.Candidate()
	if m := s.mustOpen(t, candidate, fsys); m.Schema != 0 {
		t.Fatalf("candidate is not new: %+v", m)
	}
	fill(t, candidate, g, n)
	return candidate
}

func gen(t testing.TB, r schema.RTx) int64 {
	t.Helper()
	row, err := r.Get(Meta, []any{int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if row == nil {
		return 0
	}
	return row[2].(int64)
}

func (s suite) testCold(t *testing.T) {
	ctx := t.Context()
	ctor, fsys := s.f.New(t)
	cold, ok := ctor().(schema.ColdBackend)
	if !ok {
		t.Skip("not a ColdBackend")
	}
	offlineGen := func() (g int64, called bool) {
		t.Helper()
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
	refused := errors.New("refused")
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

	// Restore into a new location, finish without preserving: nothing stays.
	finish, err := cold.OpenColdTarget(ctx, fsys, s.d, func(schema.RTx) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	candidate := s.stage(t, cold, fsys, 3, 4)
	if err := cold.InstallCandidate(ctx, candidate, func(schema.RTx, schema.RTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := finish(false); err != nil {
		t.Fatal(err)
	}
	if _, called := offlineGen(); called {
		t.Fatal("unpreserved cold target left a store")
	}

	// Again, preserving: the store holds the candidate.
	if finish, err = cold.OpenColdTarget(ctx, fsys, s.d, func(schema.RTx) error { return nil }); err != nil {
		t.Fatal(err)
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
	if g, called := offlineGen(); !called || g != 3 {
		t.Fatalf("offline generation %d (read %v), want 3", g, called)
	}

	// Finishing without preserve keeps a store the call did not create.
	if finish, err = cold.OpenColdTarget(ctx, fsys, s.d, func(schema.RTx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := finish(false); err != nil {
		t.Fatal(err)
	}
	if g, called := offlineGen(); !called || g != 3 {
		t.Fatalf("existing store after finish(false): generation %d (read %v)", g, called)
	}

	// An existing store survives a refused check, and the check sees it.
	if _, err := cold.OpenColdTarget(ctx, fsys, s.d, func(r schema.RTx) error {
		if g := gen(t, r); g != 3 {
			t.Errorf("existing target generation %d", g)
		}
		return refused
	}); !errors.Is(err, refused) {
		t.Fatalf("refusing check: %v", err)
	}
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
