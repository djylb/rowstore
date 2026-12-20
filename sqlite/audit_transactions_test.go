//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"testing"

	"github.com/djylb/rowstore/schema"
)

func TestAuditFinishedWriteCannotAutocommit(t *testing.T) {
	for _, commit := range []bool{false, true} {
		name := "rollback"
		if commit {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			b, _ := openTest(t, t.TempDir(), "test.lock")
			if err := putItem(context.Background(), b, 1, "before"); err != nil {
				t.Fatal(err)
			}
			w, err := b.Begin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if commit {
				if err := w.Commit(); err != nil {
					t.Fatal(err)
				}
			} else {
				w.Rollback()
			}
			if err := w.Put(1, []any{int64(1), "after"}); err == nil {
				t.Error("Put accepted a finished transaction")
			}
			if err := w.Delete(1, []any{int64(1)}); err == nil {
				t.Error("Delete accepted a finished transaction")
			}
			if err := b.Read(context.Background(), func(r schema.RTx) error {
				row, err := r.Get(1, []any{int64(1)})
				if err != nil {
					return err
				}
				if row == nil || row[1] != "before" {
					t.Errorf("finished transaction changed durable row: %v", row)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAuditCanceledSecondBeginKeepsFirstWrite(t *testing.T) {
	b, _ := openTest(t, t.TempDir(), "test.lock")
	w, err := b.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Rollback()
	if err := w.Put(1, []any{int64(1), "first"}); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if second, err := b.Begin(canceled); err == nil {
		second.Rollback()
		t.Fatal("second Begin accepted while first is active")
	}
	if err := w.Commit(); err != nil {
		t.Fatalf("second Begin ended first transaction: %v", err)
	}
	if err := b.Read(context.Background(), func(r schema.RTx) error {
		row, err := r.Get(1, []any{int64(1)})
		if err != nil {
			return err
		}
		if row == nil {
			t.Error("first write disappeared")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAuditRangeRejectsUnknownIndex(t *testing.T) {
	defer func() {
		if err := recover(); err != nil {
			t.Errorf("Range panicked instead of rejecting the index: %v", err)
		}
	}()
	b, _ := openTest(t, t.TempDir(), "test.lock")
	if err := b.Read(context.Background(), func(r schema.RTx) error {
		if err := r.Range(1, 1, nil, nil, false, 0, func([]any) bool { return true }); err == nil {
			t.Error("invalid index accepted")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAuditClosedWriteCannotAffectReopenedBackend(t *testing.T) {
	dir := t.TempDir()
	b, fsys := openTest(t, dir, "test.lock")
	old, err := b.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Put(1, []any{int64(1), "old"}); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Open(context.Background(), fsys, testDesc()); err != nil {
		t.Fatal(err)
	}
	next, err := b.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer next.Rollback()
	if err := next.Put(1, []any{int64(2), "new"}); err != nil {
		t.Fatal(err)
	}
	if err := old.Put(1, []any{int64(3), "stale"}); err == nil {
		t.Error("old transaction wrote into reopened backend")
	}
	old.Rollback()
	if err := next.Commit(); err != nil {
		t.Errorf("old rollback ended new transaction: %v", err)
	}
}

func TestAuditCallbacksMayCloseBackend(t *testing.T) {
	t.Run("read", func(t *testing.T) {
		b, _ := openTest(t, t.TempDir(), "test.lock")
		if err := b.Read(context.Background(), func(schema.RTx) error { return b.Close() }); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("write_range", func(t *testing.T) {
		b, _ := openTest(t, t.TempDir(), "test.lock")
		w, err := b.Begin(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer w.Rollback()
		if err := w.Put(1, []any{int64(1), "row"}); err != nil {
			t.Fatal(err)
		}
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
