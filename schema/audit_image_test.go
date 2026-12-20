package schema_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

type auditTrailerWriter struct{ bytes.Buffer }

func (w *auditTrailerWriter) Write(p []byte) (int, error) {
	if len(p) == 32 {
		return w.Buffer.Write(p[:len(p)-1])
	}
	return w.Buffer.Write(p)
}

func TestAuditExportRejectsShortChecksumWrite(t *testing.T) {
	d := schema.MustBuild(1, []schema.Table{{Name: "meta", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int}}}})
	b := memory.New()
	if _, err := b.Open(context.Background(), nil, d); err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	w, err := b.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(0, []any{int64(1), int64(1)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Export(context.Background(), new(auditTrailerWriter), nil); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("Export = %v, want io.ErrShortWrite", err)
	}
}

func FuzzAuditRowRoundTrip(f *testing.F) {
	f.Add(int64(1), "hello", []byte{1, 2, 3})
	f.Add(int64(-1), "", []byte{})
	d := schema.MustBuild(1, []schema.Table{{Name: "rows", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "text", Kind: schema.Text}, {Name: "blob", Kind: schema.Blob}}}})
	f.Fuzz(func(t *testing.T, id int64, text string, blob []byte) {
		if len(text) > 4096 || len(blob) > 4096 {
			t.Skip()
		}
		after := []any{id, text, blob}
		encoded := schema.AppendRow(nil, 0, []any{id}, after)
		r := bytes.NewReader(encoded[1:])
		key, got, err := schema.ReadRow(r, d, 0)
		if err != nil {
			t.Fatal(err)
		}
		if r.Len() != 0 || key[0] != id || got[0] != id || got[1] != text || !bytes.Equal(got[2].([]byte), blob) {
			t.Fatalf("round trip mismatch: key=%v row=%v remain=%d", key, got, r.Len())
		}
	})
}
