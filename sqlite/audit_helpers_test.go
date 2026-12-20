//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"fmt"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

const auditBefore = "before"

func auditBegin(t *testing.T, b *sqlite.Backend) schema.WTx {
	t.Helper()
	w, err := b.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func auditPut(t *testing.T, w schema.WTx, id int64, name string) {
	t.Helper()
	if err := w.Put(1, []any{id, name}); err != nil {
		t.Fatal(err)
	}
}

func auditCommit(t *testing.T, w schema.WTx) {
	t.Helper()
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
}

// auditGet reads one items row and wraps the interface error.
func auditGet(r schema.RTx, id int64) ([]any, error) {
	row, err := r.Get(1, []any{id})
	if err != nil {
		return nil, fmt.Errorf("get items row %d: %w", id, err)
	}
	return row, nil
}

// auditReadRow runs fn on the items row id in a read transaction.
func auditReadRow(t *testing.T, b *sqlite.Backend, id int64, fn func(row []any)) {
	t.Helper()
	if err := b.Read(t.Context(), func(r schema.RTx) error {
		row, err := auditGet(r, id)
		if err != nil {
			return err
		}
		fn(row)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
