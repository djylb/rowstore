//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

// auditLimitPages caps the database at one page beyond its current size.
// A per-database page limit deterministically raises SQLITE_FULL. It does
// not fill the host disk or depend on file-system free space.
func auditLimitPages(t *testing.T, b *sqlite.Backend) {
	t.Helper()
	conn := sqlite.WriterForTest(b)
	var pages int
	if err := conn.QueryRowContext(t.Context(), "PRAGMA page_count").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(t.Context(), "PRAGMA max_page_count="+strconv.Itoa(pages+1)); err != nil {
		t.Fatal(err)
	}
}

func TestAuditFullStatementCannotEscapeTransaction(t *testing.T) {
	t.Parallel()

	b, _ := openTest(t, t.TempDir(), "test.lock")
	auditLimitPages(t, b)
	w := auditBegin(t, b)
	defer w.Rollback()
	auditPut(t, w, 1, "pending")
	err := w.Put(1, []any{int64(2), strings.Repeat("x", 1<<20)})
	if !errors.Is(err, schema.ErrDisk) {
		t.Fatalf("large Put = %v, want SQLITE_FULL classified as ErrDisk", err)
	}
	if err = w.Put(1, []any{int64(3), "after-full"}); err == nil {
		t.Error("Put accepted the transaction SQLite had automatically rolled back")
	}
	w.Rollback()
	auditReadRow(t, b, 3, func(row []any) {
		if row != nil {
			t.Errorf("statement escaped transaction and committed: %v", row)
		}
	})
	next, err := b.Begin(t.Context())
	if err != nil {
		t.Fatalf("fatal statement left the writer reserved: %v", err)
	}
	defer next.Rollback()
	auditPut(t, next, 4, "new-transaction")
	auditCommit(t, next)
}
