//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
)

// Tests in this file reach the write connection to set up states the public
// API cannot produce (closed connections, pragmas, a pinned WAL).

type dirFS string

func (f dirFS) Lock(name string) (io.Closer, error) {
	path := filepath.Join(string(f), name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return lockFile{file}, nil
}

func (f dirFS) Glob(pattern string) ([]string, error) {
	paths, err := filepath.Glob(filepath.Join(string(f), pattern))
	for i := range paths {
		paths[i] = filepath.Base(paths[i])
	}
	return paths, err
}

func (f dirFS) Remove(name string) error { return os.Remove(filepath.Join(string(f), name)) }

type lockFile struct{ file *os.File }

func (l lockFile) Close() error {
	return errors.Join(l.file.Close(), os.Remove(l.file.Name()))
}

func testDesc() *schema.Desc {
	return schema.MustBuild(1, []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int},
		}},
		{Name: "items", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "name", Kind: schema.Text},
		}},
	})
}

// openTest opens a backend on dir/test.db with the lock name lockName.
func openTest(t *testing.T, ctx context.Context, dir, lockName string) (*Backend, dirFS) {
	t.Helper()
	fsys := dirFS(dir)
	b := File(filepath.Join(dir, "test.db"), lockName)
	if _, err := b.Open(ctx, fsys, testDesc()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b, fsys
}

// putItem commits one items row (and the meta row, once).
func putItem(ctx context.Context, b *Backend, id int64, name string) error {
	tx, err := b.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := tx.Put(0, []any{int64(1), int64(1)}); err != nil {
		return err
	}
	if err := tx.Put(1, []any{id, name}); err != nil {
		return err
	}
	return tx.Commit()
}

func countItems(ctx context.Context, q interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}) (n int, err error) {
	err = q.QueryRowContext(ctx, "SELECT count(*) FROM items").Scan(&n)
	return n, err
}

// mainFileItems counts the items visible in the database file alone,
// ignoring the WAL: the pages a checkpoint has backfilled.
func mainFileItems(t *testing.T, ctx context.Context, path string) int {
	t.Helper()
	image, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	copyPath := filepath.Join(t.TempDir(), "main.db")
	if err := os.WriteFile(copyPath, image, 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", fileURI(copyPath)+"?immutable=1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	n, err := countItems(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDropReleasesLockAfterBeginFailure(t *testing.T) {
	const lockName = "drop.lock"
	ctx := t.Context()
	b, fsys := openTest(t, ctx, t.TempDir(), lockName)
	if err := b.wc.Close(); err != nil {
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
	ctx := t.Context()
	b, _ := openTest(t, ctx, t.TempDir(), "test.lock")
	path := b.c.Path
	// Start with an empty WAL, and a busy handler that would wait on a reader
	// if the idle checkpoint used a blocking mode.
	for _, q := range []string{"PRAGMA wal_checkpoint(TRUNCATE)", "PRAGMA busy_timeout=600000"} {
		if _, err := b.wc.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := putItem(ctx, b, 1, "a"); err != nil {
		t.Fatal(err)
	}
	if n := mainFileItems(t, ctx, path); n != 0 {
		t.Fatalf("main file holds %d items before any checkpoint", n)
	}
	if err := b.CheckpointIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if n := mainFileItems(t, ctx, path); n != 1 {
		t.Fatalf("main file holds %d items after an idle checkpoint, want 1", n)
	}

	reader, err := b.rdb.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback() }()
	if n, err := countItems(ctx, reader); err != nil || n != 1 {
		t.Fatalf("reader sees %d items, err %v", n, err)
	}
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
	if n := mainFileItems(t, ctx, path); n != 1 {
		t.Fatalf("main file holds %d items past a pinned reader, want 1", n)
	}
	if n, err := countItems(ctx, reader); err != nil || n != 1 {
		t.Fatalf("reader snapshot changed: %d items, err %v", n, err)
	}
	if err := reader.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := b.CheckpointIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if n := mainFileItems(t, ctx, path); n != 3 {
		t.Fatalf("main file holds %d items after the reader left, want 3", n)
	}
}
