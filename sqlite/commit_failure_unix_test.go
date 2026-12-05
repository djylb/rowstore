//go:build unix && !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	sqlite3 "modernc.org/sqlite/lib"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

func TestCommitWriteFailure(t *testing.T) {
	t.Parallel()

	// RLIMIT_FSIZE applies to every write in the process: run in a child with
	// its own temporary database so the limit stays local.
	const child = "ROWSTORE_TEST_COMMIT_WRITE_FAILURE"
	if os.Getenv(child) != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestCommitWriteFailure$")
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
	dir := t.TempDir()
	b, _ := openTest(t, dir, "test.lock")
	if err := putItem(ctx, b, 1, "committed"); err != nil {
		t.Fatal(err)
	}
	prepareCommitFailure(t, b)
	checkFailedCommit(t, b, old)
	checkWritesAfterFailedCommit(t, b, dir)
}

func prepareCommitFailure(t *testing.T, b *sqlite.Backend) {
	t.Helper()
	ctx := t.Context()
	// Keep dirty pages in cache until COMMIT. With an empty WAL, the size
	// limit below permits the WAL header but not the first page frame.
	if _, err := sqlite.WriterForTest(b).ExecContext(ctx, "PRAGMA cache_spill=OFF"); err != nil {
		t.Fatal(err)
	}
	var busy, frames, checkpointed int
	if err := sqlite.WriterForTest(b).QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &checkpointed); err != nil {
		t.Fatal(err)
	}
	if busy != 0 || frames != 0 || checkpointed != 0 {
		t.Fatalf("WAL truncate returned %d, %d, %d", busy, frames, checkpointed)
	}
}

func checkFailedCommit(t *testing.T, b *sqlite.Backend, old syscall.Rlimit) {
	t.Helper()
	ctx := t.Context()
	limit := old
	limit.Cur = 512
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Skip("RLIMIT_FSIZE cannot be lowered:", err)
	}
	commitErr := putItem(ctx, b, 2, "uncommitted")
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old); err != nil {
		t.Fatal(err)
	}
	if commitErr == nil || sqlite.SQLiteCodeForTest(commitErr) != sqlite3.SQLITE_IOERR_WRITE || !errors.Is(commitErr, schema.ErrDisk) {
		t.Fatalf("commit = %v, want a disk error with SQLITE_IOERR_WRITE", commitErr)
	}
	// The connection left the transaction, and only the first row is visible.
	if n, err := countItems(ctx, sqlite.WriterForTest(b)); err != nil || n != 1 {
		t.Fatalf("writer sees %d items after the failed commit, err %v", n, err)
	}
	if n, err := countItems(ctx, sqlite.ReadPoolForTest(b)); err != nil || n != 1 {
		t.Fatalf("reader sees %d items after the failed commit, err %v", n, err)
	}
}

func checkWritesAfterFailedCommit(t *testing.T, b *sqlite.Backend, dir string) {
	t.Helper()
	ctx := t.Context()
	if err := putItem(ctx, b, 3, "after"); err != nil {
		t.Fatalf("write after the failed commit: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, _ := openTest(t, dir, "test.lock")
	if n, err := countItems(ctx, sqlite.ReadPoolForTest(reopened)); err != nil || n != 2 {
		t.Fatalf("reopened database holds %d items, err %v, want 2", n, err)
	}
}
