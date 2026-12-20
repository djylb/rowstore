package memory_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

func auditBenchmarkStore(b *testing.B) *memory.Backend {
	b.Helper()
	store := memory.New()
	if _, err := store.Open(context.Background(), nil, auditDesc()); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })
	w, err := store.Begin(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	if err := w.Put(1, []any{int64(1), "row"}); err != nil {
		b.Fatal(err)
	}
	if err := w.Commit(); err != nil {
		b.Fatal(err)
	}
	return store
}

func BenchmarkAuditMemoryRead(b *testing.B) {
	store := auditBenchmarkStore(b)
	key := []any{int64(1)}
	read := func(r schema.RTx) error {
		if _, err := r.Get(1, key); err != nil {
			return fmt.Errorf("get row: %w", err)
		}
		return nil
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := store.Read(context.Background(), read); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAuditMemoryCommit(b *testing.B) {
	store := auditBenchmarkStore(b)
	row := []any{int64(1), "row"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w, err := store.Begin(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		if err := w.Put(1, row); err != nil {
			b.Fatal(err)
		}
		if err := w.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}
