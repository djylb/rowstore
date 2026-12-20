//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

func auditBenchmarkSQLite(b *testing.B) *sqlite.Backend {
	b.Helper()
	dir := b.TempDir()
	store := sqlite.File(filepath.Join(dir, "bench.db"), "bench.lock")
	if _, err := store.Open(context.Background(), fileSystem(dir), testDesc()); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })
	if err := putItem(context.Background(), store, 1, "row"); err != nil {
		b.Fatal(err)
	}
	return store
}

func BenchmarkAuditSQLiteRead(b *testing.B) {
	store := auditBenchmarkSQLite(b)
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

func BenchmarkAuditSQLiteRollback(b *testing.B) {
	store := auditBenchmarkSQLite(b)
	row := []any{int64(1), "updated"}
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
		w.Rollback()
	}
}
