//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"testing"

	"github.com/djylb/rowstore/schema"
)

func TestAuditFinishedWriteCannotAutocommit(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		commit bool
	}{{"rollback", false}, {"commit", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			auditFinishedWrite(t, tc.commit)
		})
	}
}

// auditFinishedWrite ends a write by commit or rollback and checks that the
// finished transaction can neither write nor change the durable row.
func auditFinishedWrite(t *testing.T, commit bool) {
	t.Helper()
	b, _ := openTest(t, t.TempDir(), "test.lock")
	if err := putItem(t.Context(), b, 1, auditBefore); err != nil {
		t.Fatal(err)
	}
	w := auditBegin(t, b)
	if commit {
		auditCommit(t, w)
	} else {
		w.Rollback()
	}
	if err := w.Put(1, []any{int64(1), "after"}); err == nil {
		t.Error("Put accepted a finished transaction")
	}
	if err := w.Delete(1, []any{int64(1)}); err == nil {
		t.Error("Delete accepted a finished transaction")
	}
	auditReadRow(t, b, 1, func(row []any) {
		if row == nil || row[1] != auditBefore {
			t.Errorf("finished transaction changed durable row: %v", row)
		}
	})
}

func TestAuditCanceledSecondBeginKeepsFirstWrite(t *testing.T) {
	t.Parallel()

	b, _ := openTest(t, t.TempDir(), "test.lock")
	w := auditBegin(t, b)
	defer w.Rollback()
	auditPut(t, w, 1, "first")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if second, err := b.Begin(canceled); err == nil {
		second.Rollback()
		t.Fatal("second Begin accepted while first is active")
	}
	if err := w.Commit(); err != nil {
		t.Fatalf("second Begin ended first transaction: %v", err)
	}
	auditReadRow(t, b, 1, func(row []any) {
		if row == nil {
			t.Error("first write disappeared")
		}
	})
}

func TestAuditRangeRejectsUnknownIndex(t *testing.T) {
	t.Parallel()

	defer func() {
		if err := recover(); err != nil {
			t.Errorf("Range panicked instead of rejecting the index: %v", err)
		}
	}()
	b, _ := openTest(t, t.TempDir(), "test.lock")
	if err := b.Read(t.Context(), func(r schema.RTx) error {
		if err := r.Range(1, 1, nil, nil, false, 0, func([]any) bool { return true }); err == nil {
			t.Error("invalid index accepted")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAuditClosedWriteCannotAffectReopenedBackend(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	b, fsys := openTest(t, dir, "test.lock")
	old := auditBegin(t, b)
	auditPut(t, old, 1, "old")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Open(t.Context(), fsys, testDesc()); err != nil {
		t.Fatal(err)
	}
	next := auditBegin(t, b)
	defer next.Rollback()
	auditPut(t, next, 2, "new")
	if err := old.Put(1, []any{int64(3), "stale"}); err == nil {
		t.Error("old transaction wrote into reopened backend")
	}
	old.Rollback()
	if err := next.Commit(); err != nil {
		t.Errorf("old rollback ended new transaction: %v", err)
	}
}

func TestAuditCallbacksMayCloseBackend(t *testing.T) {
	t.Parallel()

	t.Run("read", func(t *testing.T) {
		t.Parallel()

		b, _ := openTest(t, t.TempDir(), "test.lock")
		if err := b.Read(t.Context(), func(schema.RTx) error { return b.Close() }); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("write_range", func(t *testing.T) {
		t.Parallel()

		b, _ := openTest(t, t.TempDir(), "test.lock")
		w := auditBegin(t, b)
		defer w.Rollback()
		auditPut(t, w, 1, "row")
		var closeErr error
		if err := w.Range(1, 0, nil, nil, false, 0, func([]any) bool { closeErr = b.Close(); return false }); err != nil {
			t.Fatal(err)
		}
		if closeErr != nil {
			t.Fatal(closeErr)
		}
		if err := w.Put(1, []any{int64(2), "closed"}); err == nil {
			t.Fatal("write accepted after callback closed backend")
		}
	})
}
