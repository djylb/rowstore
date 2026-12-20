package memory_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

const (
	auditBefore = "before"
	auditItems  = "items"
)

func auditDesc() *schema.Desc {
	return schema.MustBuild(1, []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int}}},
		{Name: auditItems, PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "name", Kind: schema.Text}}},
	})
}

// auditOpened returns a backend opened on d and closed when the test ends.
func auditOpened(t *testing.T, d *schema.Desc) *memory.Backend {
	t.Helper()
	b := memory.New()
	if _, err := b.Open(context.Background(), nil, d); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func auditBegin(t *testing.T, b *memory.Backend) schema.WTx {
	t.Helper()
	return auditBeginContext(context.Background(), t, b)
}

func auditBeginContext(ctx context.Context, t *testing.T, b *memory.Backend) schema.WTx {
	t.Helper()
	w, err := b.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func auditPut(t *testing.T, w schema.WTx, table uint16, row ...any) {
	t.Helper()
	if err := w.Put(table, row); err != nil {
		t.Fatal(err)
	}
}

func auditCommit(t *testing.T, w schema.WTx) {
	t.Helper()
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
}

// auditGet reads one row and wraps the interface error.
func auditGet(r schema.RTx, pk ...any) ([]any, error) {
	row, err := r.Get(1, pk)
	if err != nil {
		return nil, fmt.Errorf("get items row: %w", err)
	}
	return row, nil
}

func auditExport(t *testing.T, b *memory.Backend) []byte {
	t.Helper()
	var image bytes.Buffer
	if _, err := b.Export(context.Background(), &image, nil); err != nil {
		t.Fatal(err)
	}
	return image.Bytes()
}
