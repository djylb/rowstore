//go:build unix && !(mips || mipsle || mips64 || mips64le)

package sqlite

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	sqlite3 "modernc.org/sqlite/lib"

	"github.com/djylb/rowstore/schema"
)

func TestCommitWriteFailure(t *testing.T) {
	// RLIMIT_FSIZE applies to every write in the process: run in a child with
	// its own temporary database so the limit stays local.
	const child = "ROWSTORE_TEST_COMMIT_WRITE_FAILURE"
	if os.Getenv(child) != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), child+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("child: %v\n%s", err, out)
		}
		return
	}
	ctx := t.Context()
	var old syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old); err != nil {
		t.Skip("RLIMIT_FSIZE unsupported:", err)
	}
	b, _ := openTest(t, ctx, t.TempDir(), "test.lock")
	if err := putItem(ctx, b, 1, "committed"); err != nil {
		t.Fatal(err)
	}
	// Keep dirty pages in cache until COMMIT. With an empty WAL, the size
	// limit below permits the WAL header but not the first page frame.
	if _, err := b.wc.ExecContext(ctx, "PRAGMA cache_spill=OFF"); err != nil {
		t.Fatal(err)
	}
	var busy, frames, checkpointed int
	if err := b.wc.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &checkpointed); err != nil {
		t.Fatal(err)
	}
	if busy != 0 || frames != 0 || checkpointed != 0 {
		t.Fatalf("WAL truncate returned %d, %d, %d", busy, frames, checkpointed)
	}
	limit := old
	limit.Cur = 512
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Skip("RLIMIT_FSIZE cannot be lowered:", err)
	}
	commitErr := putItem(ctx, b, 2, "uncommitted")
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old); err != nil {
		t.Fatal(err)
	}
	if commitErr == nil || sqliteCode(commitErr) != sqlite3.SQLITE_IOERR_WRITE || !errors.Is(commitErr, schema.ErrDisk) {
		t.Fatalf("commit = %v, want a disk error with SQLITE_IOERR_WRITE", commitErr)
	}
	// The connection left the transaction, and only the first row is visible.
	if n, err := countItems(ctx, b.wc); err != nil || n != 1 {
		t.Fatalf("writer sees %d items after the failed commit, err %v", n, err)
	}
	if n, err := countItems(ctx, b.rdb); err != nil || n != 1 {
		t.Fatalf("reader sees %d items after the failed commit, err %v", n, err)
	}
	if err := putItem(ctx, b, 3, "after"); err != nil {
		t.Fatalf("write after the failed commit: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, _ := openTest(t, ctx, filepath.Dir(b.c.Path), "test.lock")
	if n, err := countItems(ctx, reopened.rdb); err != nil || n != 2 {
		t.Fatalf("reopened database holds %d items, err %v, want 2", n, err)
	}
}
