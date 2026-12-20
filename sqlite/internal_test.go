//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

// Tests in this file reach the write connection to set up states the public
// API cannot produce (closed connections, pragmas, a pinned WAL).

const (
	testMetaTable    = "meta"
	testSchemaColumn = "schema"
	testItemsTable   = "items"
	testNameColumn   = "name"
)

func testDesc() *schema.Desc {
	return schema.MustBuild(1, []schema.Table{
		{Name: testMetaTable, PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: testSchemaColumn, Kind: schema.Int},
		}},
		{Name: testItemsTable, PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: testNameColumn, Kind: schema.Text},
		}},
	})
}

// openTest opens a backend on dir/test.db with the lock name lockName.
func openTest(t *testing.T, dir, lockName string) (*sqlite.Backend, fileSystem) {
	t.Helper()
	fsys := fileSystem(dir)
	b := sqlite.File(filepath.Join(dir, "test.db"), lockName)
	if _, err := b.Open(t.Context(), fsys, testDesc()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b, fsys
}

// putItem commits one items row (and the meta row, once).
func putItem(ctx context.Context, b *sqlite.Backend, id int64, name string) error {
	tx, err := b.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin item write: %w", err)
	}
	defer tx.Rollback()
	if err := tx.Put(0, []any{int64(1), int64(1)}); err != nil {
		return fmt.Errorf("sqlite: put row: %w", err)
	}
	if err := tx.Put(1, []any{id, name}); err != nil {
		return fmt.Errorf("sqlite: put row: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: commit transaction: %w", err)
	}
	return nil
}

func countItems(ctx context.Context, q interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}) (int, error) {
	var n int
	err := q.QueryRowContext(ctx, "SELECT count(*) FROM items").Scan(&n)
	if err != nil {
		return n, fmt.Errorf("sqlite: scan row: %w", err)
	}
	return n, nil
}

// mainFileItems counts the items visible in the database file alone,
// ignoring the WAL: the pages a checkpoint has backfilled.
func mainFileItems(t *testing.T, dir string) int {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	image, err := root.ReadFile("test.db")
	if err != nil {
		t.Fatal(err)
	}
	copyDir := t.TempDir()
	copyRoot, err := os.OpenRoot(copyDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = copyRoot.Close() }()
	const copyName = "main.db"
	if writeErr := copyRoot.WriteFile(copyName, image, 0o600); writeErr != nil {
		t.Fatal(writeErr)
	}
	db, err := sql.Open("sqlite", sqlite.FileURIForTest(filepath.Join(copyDir, copyName))+"?immutable=1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	n, err := countItems(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDropReleasesLockAfterBeginFailure(t *testing.T) {
	t.Parallel()

	const lockName = "drop.lock"
	b, fsys := openTest(t, t.TempDir(), lockName)
	if err := sqlite.WriterForTest(b).Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Drop(); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("drop with closed writer: %v", err)
	}
	lock, err := fsys.Lock(lockName)
	if err != nil {
		t.Fatalf("drop left the backend locked: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointIdleDoesNotBlock(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	dir := t.TempDir()
	b, _ := openTest(t, dir, "test.lock")
	// Start with an empty WAL, and a busy handler that would wait on a reader
	// if the idle checkpoint used a blocking mode.
	for _, q := range []string{"PRAGMA wal_checkpoint(TRUNCATE)", "PRAGMA busy_timeout=600000"} {
		if _, err := sqlite.WriterForTest(b).ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := putItem(ctx, b, 1, "a"); err != nil {
		t.Fatal(err)
	}
	if n := mainFileItems(t, dir); n != 0 {
		t.Fatalf("main file holds %d items before any checkpoint", n)
	}
	if err := b.CheckpointIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if n := mainFileItems(t, dir); n != 1 {
		t.Fatalf("main file holds %d items after an idle checkpoint, want 1", n)
	}

	checkPinnedWAL(t, b, dir)
}

func checkPinnedWAL(t *testing.T, b *sqlite.Backend, dir string) {
	t.Helper()
	ctx := t.Context()
	reader, err := sqlite.ReadPoolForTest(b).BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback() }()
	if n, err := countItems(ctx, reader); err != nil || n != 1 {
		t.Fatalf("reader sees %d items, err %v", n, err)
	}
	checkpointBehindReader(t, b)
	if n := mainFileItems(t, dir); n != 1 {
		t.Fatalf("main file holds %d items past a pinned reader, want 1", n)
	}
	if n, err := countItems(ctx, reader); err != nil || n != 1 {
		t.Fatalf("reader snapshot changed: %d items, err %v", n, err)
	}
	if err := reader.Rollback(); err != nil {
		t.Fatal(err)
	}
	checkUnpinnedWAL(t, b, dir)
}

func checkpointBehindReader(t *testing.T, b *sqlite.Backend) {
	t.Helper()
	ctx := t.Context()
	// The reader pins the WAL: a blocking checkpoint would wait for it
	// (the test would hang); the idle one returns and leaves the new frames.
	for _, id := range []int64{2, 3} {
		if err := putItem(ctx, b, id, "x"); err != nil {
			t.Fatal(err)
		}
		if err := b.CheckpointIdle(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func checkUnpinnedWAL(t *testing.T, b *sqlite.Backend, dir string) {
	t.Helper()
	ctx := t.Context()
	if err := b.CheckpointIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if n := mainFileItems(t, dir); n != 3 {
		t.Fatalf("main file holds %d items after the reader left, want 3", n)
	}
}
