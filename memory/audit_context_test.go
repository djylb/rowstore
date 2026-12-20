package memory_test

import (
	"context"
	"errors"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

func TestAuditMemoryContextBoundsOperations(t *testing.T) {
	t.Parallel()

	b := auditOpened(t, auditDesc())
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if w, err := b.Begin(canceled); !errors.Is(err, context.Canceled) {
		if w != nil {
			w.Rollback()
		}
		t.Errorf("Begin with canceled context = %v", err)
	}
	called := false
	if err := b.Read(canceled, func(schema.RTx) error { called = true; return nil }); !errors.Is(err, context.Canceled) || called {
		t.Errorf("Read with canceled context = %v; callback invoked = %v", err, called)
	}
	ctx, stop := context.WithCancel(context.Background())
	w := auditBeginContext(ctx, t, b)
	auditPut(t, w, 1, int64(1), auditBefore)
	stop()
	if err := w.Put(1, []any{int64(2), "after"}); !errors.Is(err, context.Canceled) {
		t.Errorf("Put after cancellation = %v", err)
	}
	w.Rollback()
}

func TestAuditMemoryCanceledOpenDoesNotAcquireStore(t *testing.T) {
	t.Parallel()

	b := memory.New()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.Open(ctx, nil, auditDesc()); !errors.Is(err, context.Canceled) {
		t.Errorf("Open with canceled context = %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	other := b.Handle()
	if _, err := other.Open(context.Background(), nil, auditDesc()); err != nil {
		t.Fatalf("canceled Open acquired the store: %v", err)
	}
	t.Cleanup(func() { _ = other.Close() })
}
