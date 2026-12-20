//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
	"github.com/djylb/rowstore/storetest"
)

// A database left with a nonempty WAL (a crashed process) is read with
// its committed rows, and its files stay byte for byte as they were.
func TestOfflineReadRecoversPrivately(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	d := storetest.Desc()
	const filename = "store.db"
	liveDir := t.TempDir()
	live := filepath.Join(liveDir, filename)
	b := sqlite.File(live, "")
	if _, err := b.Open(ctx, storetest.OSFS{}, d); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	writeOfflineFixture(t, b)

	// Copy the files of the open database, as a crash would leave them.
	crashedDir := t.TempDir()
	crashed := filepath.Join(crashedDir, filename)
	files := copyOfflineFixture(t, liveDir, crashedDir, filename)

	var got []any
	if err := sqlite.File(crashed, "").OfflineRead(ctx, storetest.OSFS{}, d, func(r schema.RTx) error {
		row, err := r.Get(storetest.Meta, []any{int64(1)})
		if err != nil {
			return fmt.Errorf("sqlite: get row: %w", err)
		}
		got = row
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 || got[2] != int64(5) {
		t.Fatalf("offline meta row %v", got)
	}
	checkOfflineFixture(t, crashedDir, filename, files)

	if _, err := os.Stat(crashed + "-shm"); !os.IsNotExist(err) {
		t.Fatalf("OfflineRead created a -shm file: %v", err)
	}
}

func writeOfflineFixture(t *testing.T, b *sqlite.Backend) {
	t.Helper()
	ctx := t.Context()
	w, err := b.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(storetest.Meta, storetest.MetaRow(5)); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
}

func openFixtureRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

func copyOfflineFixture(t *testing.T, liveDir, crashedDir, filename string) map[string][]byte {
	t.Helper()
	live := openFixtureRoot(t, liveDir)
	crashed := openFixtureRoot(t, crashedDir)
	files := map[string][]byte{}
	for _, suffix := range []string{"", "-wal"} {
		data, err := live.ReadFile(filename + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := crashed.WriteFile(filename+suffix, data, 0o600); err != nil {
			t.Fatal(err)
		}
		files[suffix] = data
	}
	if len(files["-wal"]) == 0 {
		t.Fatal("the commit left no WAL frames")
	}
	return files
}

func checkOfflineFixture(t *testing.T, dir, filename string, files map[string][]byte) {
	t.Helper()
	root := openFixtureRoot(t, dir)
	for suffix, want := range files {
		if data, err := root.ReadFile(filename + suffix); err != nil || !bytes.Equal(data, want) {
			t.Fatalf("%q changed (%v)", suffix, err)
		}
	}
}
