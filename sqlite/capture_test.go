//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

// Table IDs of captureDesc.
const (
	captureBlobs uint16 = iota + 1
	captureMixed
	captureReals
	captureTexts
)

func captureDesc() *schema.Desc {
	value := schema.Col{Name: "v", Kind: schema.Int}
	return schema.MustBuild(1, []schema.Table{
		{Name: testMetaTable, PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: testSchemaColumn, Kind: schema.Int},
		}},
		{Name: "blobs", PK: []int{0}, Cols: []schema.Col{{Name: "k", Kind: schema.Blob}, value}},
		{Name: "mixed", PK: []int{0, 1, 2}, Cols: []schema.Col{
			{Name: "a", Kind: schema.Int}, {Name: "b", Kind: schema.Text}, {Name: "c", Kind: schema.Blob}, value,
		}},
		{Name: "reals", PK: []int{0}, Cols: []schema.Col{{Name: "k", Kind: schema.Real}, value}},
		{Name: "texts", PK: []int{0}, Cols: []schema.Col{{Name: "k", Kind: schema.Text}, value}},
	})
}

func openCapture(t *testing.T) *sqlite.Backend {
	t.Helper()
	dir := t.TempDir()
	b := sqlite.New(sqlite.Config{Path: filepath.Join(dir, "test.db"), LockName: "test.lock", CheckCapture: true})
	if _, err := b.Open(t.Context(), fileSystem(dir), captureDesc()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func captureWrite(t *testing.T, b *sqlite.Backend, fn func(tx schema.WTx) error) error {
	t.Helper()
	tx, err := b.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return fmt.Errorf("write rows: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit rows: %w", err)
	}
	return nil
}

// Inserts, updates, deletes and imports of keys of every storage class
// pass the capture check.
func TestCheckCaptureKeys(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		keys  [][]any
		table uint16
	}{
		{"blob", [][]any{{[]byte{}}, {[]byte{0}}, {[]byte{0, 0xff, 0x80}}, {[]byte("text")}}, captureBlobs},
		{"mixed", [][]any{
			{int64(math.MinInt64), "", []byte{}},
			{int64(1), "a", []byte("b")},
			{int64(1), "61", []byte("a")},
			{int64(1), "a", []byte("61")},
			{int64(math.MaxInt64), `",x'00'`, []byte{0, '"', ','}},
		}, captureMixed},
		{"real", [][]any{
			{math.Copysign(0, -1)},
			{1.0},
			{0.1},
			{-1e21},
			{float64(1 << 53)},
			{math.MaxFloat64},
			{math.SmallestNonzeroFloat64},
			{math.Inf(1)},
			{math.Inf(-1)},
		}, captureReals},
		{"text", [][]any{
			{""},
			{"1"},
			{"1.0"},
			{"NULL"},
			{"00ff"},
			{"x'00ff'"},
			{"\"\\/\b\f\n\r\t\x01\x7f"},
			{"a\x00b"},
			{"\u4e2d\u2028\U0001f600"},
			{"\xff\xfe"},
		}, captureTexts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkCaptureKeys(t, tc.table, tc.keys)
		})
	}
}

func checkCaptureKeys(t *testing.T, table uint16, keys [][]any) {
	t.Helper()
	b := openCapture(t)
	for _, step := range []struct {
		write func(tx schema.WTx) error
		name  string
	}{
		{putKeys(0, [][]any{{int64(1)}}, 1), "meta"},
		{putKeys(table, keys, 0), "insert"},
		{putKeys(table, keys, 1), "update"},
	} {
		if err := captureWrite(t, b, step.write); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
	}
	var image bytes.Buffer
	if _, err := b.Export(t.Context(), &image, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Import(t.Context(), &image, nil); err != nil {
		t.Fatal(err)
	}
	if err := captureWrite(t, b, deleteKeys(table, keys)); err != nil {
		t.Fatalf("delete: %v", err)
	}
	var left int
	if err := sqlite.WriterForTest(b).QueryRowContext(t.Context(),
		"SELECT count(*) FROM "+captureDesc().T(table).Name).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("%d rows left", left)
	}
}

// putKeys writes a row with value v under every key.
func putKeys(table uint16, keys [][]any, v int64) func(tx schema.WTx) error {
	return func(tx schema.WTx) error {
		for _, k := range keys {
			if err := tx.Put(table, append(append([]any{}, k...), v)); err != nil {
				return fmt.Errorf("put %#v: %w", k, err)
			}
		}
		return nil
	}
}

func deleteKeys(table uint16, keys [][]any) func(tx schema.WTx) error {
	return func(tx schema.WTx) error {
		for _, k := range keys {
			if err := tx.Delete(table, k); err != nil {
				return fmt.Errorf("delete %#v: %w", k, err)
			}
		}
		return nil
	}
}

// A row written behind the backend's back is reported even when a key
// with the same bytes in another storage class, or the same bytes split
// differently, was written through it.
func TestCheckCaptureDistinguishesKeys(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, hidden string
		row          []any
		table        uint16
	}{
		{"blob and other blob", `INSERT INTO blobs VALUES(x'00fe', 0)`, []any{[]byte{0, 0xff}, int64(0)}, captureBlobs},
		{"text in blob column", `INSERT INTO blobs VALUES('a', 0)`, []any{[]byte("a"), int64(0)}, captureBlobs},
		{"hex text in blob column", `INSERT INTO blobs VALUES('00FF', 0)`, []any{[]byte{0, 0xff}, int64(0)}, captureBlobs},
		{"blob in text column", `INSERT INTO texts VALUES(x'00ff', 0)`, []any{"00FF", int64(0)}, captureTexts},
		{"number in blob column", `INSERT INTO blobs VALUES(1, 0)`, []any{[]byte("1"), int64(0)}, captureBlobs},
		{"shifted composite", `INSERT INTO mixed VALUES(1, 'ab', x'63', 0)`, []any{int64(1), "a", []byte("bc"), int64(0)}, captureMixed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := openCapture(t)
			err := captureWrite(t, b, func(tx schema.WTx) error {
				if err := tx.Put(tc.table, tc.row); err != nil {
					return fmt.Errorf("put row: %w", err)
				}
				if _, err := sqlite.WriterForTest(b).ExecContext(t.Context(), tc.hidden); err != nil {
					t.Fatal(err)
				}
				return nil
			})
			if !errors.Is(err, schema.ErrConstraint) {
				t.Fatalf("commit with a hidden write: %v", err)
			}
		})
	}
}
