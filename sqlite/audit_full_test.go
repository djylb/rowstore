//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

func TestAuditFullStatementCannotEscapeTransaction(t *testing.T) {
	b, _ := openTest(t, t.TempDir(), "test.lock")
	conn := sqlite.WriterForTest(b)
	var pages int
	if err := conn.QueryRowContext(context.Background(), "PRAGMA page_count").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	// A per-database page limit deterministically raises SQLITE_FULL. It
	// does not fill the host disk or depend on file-system free space.
	if _, err := conn.ExecContext(context.Background(), "PRAGMA max_page_count="+fmt.Sprint(pages+1)); err != nil {
		t.Fatal(err)
	}
	w, err := b.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Rollback()
	if err := w.Put(1, []any{int64(1), "pending"}); err != nil {
		t.Fatal(err)
	}
	err = w.Put(1, []any{int64(2), strings.Repeat("x", 1<<20)})
	if !errors.Is(err, schema.ErrDisk) {
		t.Fatalf("large Put = %v, want SQLITE_FULL classified as ErrDisk", err)
	}
	if err := w.Put(1, []any{int64(3), "after-full"}); err == nil {
		t.Error("Put accepted the transaction SQLite had automatically rolled back")
	}
	w.Rollback()
	if err := b.Read(context.Background(), func(r schema.RTx) error {
		row, err := r.Get(1, []any{int64(3)})
		if row != nil {
			t.Errorf("statement escaped transaction and committed: %v", row)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	next, err := b.Begin(context.Background())
	if err != nil {
		t.Fatalf("fatal statement left the writer reserved: %v", err)
	}
	defer next.Rollback()
	if err := next.Put(1, []any{int64(4), "new-transaction"}); err != nil {
		t.Fatal(err)
	}
	if err := next.Commit(); err != nil {
		t.Fatal(err)
	}
}
