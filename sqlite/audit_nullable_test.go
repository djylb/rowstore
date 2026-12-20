//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

func auditNullableBackend(t *testing.T, kind schema.Kind, unique bool) *sqlite.Backend {
	t.Helper()
	d := schema.MustBuild(1, []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int}}},
		{Name: "items", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "value", Kind: kind, Null: true}, {Name: "suffix", Kind: schema.Int}}, Index: []schema.Index{{Name: "item_value", Cols: []int{1}, Unique: unique}, {Name: "item_pair", Cols: []int{1, 2}}}},
	})
	dir := t.TempDir()
	b := sqlite.File(filepath.Join(dir, "test.db"), "test.lock")
	if _, err := b.Open(context.Background(), fileSystem(dir), d); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func TestAuditUniqueNullDiffersFromZero(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind schema.Kind
		zero any
	}{
		{"integer", schema.Int, int64(0)}, {"real", schema.Real, float64(0)}, {"text", schema.Text, ""}, {"blob", schema.Blob, []byte{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := auditNullableBackend(t, tc.kind, true)
			w, err := b.Begin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer w.Rollback()
			if err := w.Put(1, []any{int64(1), nil, int64(0)}); err != nil {
				t.Fatal(err)
			}
			if err := w.Put(1, []any{int64(2), tc.zero, int64(0)}); err != nil {
				t.Fatalf("NULL incorrectly conflicts with zero: %v", err)
			}
			if err := w.Put(1, []any{int64(3), nil, int64(0)}); err == nil {
				t.Fatal("two NULLs must still conflict")
			}
			if err := w.Put(1, []any{int64(4), tc.zero, int64(0)}); err == nil {
				t.Fatal("two zeros must still conflict")
			}
			if err := w.Commit(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAuditNullableRangesFollowSchemaOrder(t *testing.T) {
	b := auditNullableBackend(t, schema.Int, false)
	w, err := b.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Rollback()
	rows := [][]any{{int64(1), nil, int64(1)}, {int64(2), nil, int64(2)}, {int64(3), int64(0), int64(1)}, {int64(4), int64(0), int64(2)}, {int64(5), int64(1), int64(0)}}
	for _, row := range rows {
		if err := w.Put(1, row); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		idx    uint16
		lo, hi []any
		want   []int64
	}{
		{"equal_null", 1, []any{nil}, []any{nil}, []int64{1, 2}},
		{"from_null", 1, []any{nil}, nil, []int64{1, 2, 3, 4, 5}},
		{"through_zero", 1, nil, []any{int64(0)}, []int64{1, 2, 3, 4}},
		{"composite", 2, []any{nil, int64(2)}, []any{int64(0), int64(1)}, []int64{2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []int64
			if err := b.Read(context.Background(), func(r schema.RTx) error {
				return r.Range(1, tc.idx, tc.lo, tc.hi, false, 0, func(row []any) bool { got = append(got, row[0].(int64)); return true })
			}); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Range = %v, want %v", got, tc.want)
			}
		})
	}
}
