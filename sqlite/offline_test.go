package sqlite_test

import (
	"bytes"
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
	ctx := t.Context()
	d := storetest.Desc()
	live := filepath.Join(t.TempDir(), "store.db")
	b := sqlite.File(live, "")
	if _, err := b.Open(ctx, storetest.OSFS{}, d); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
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
	// Copy the files of the open database, as a crash would leave them.
	crashed := filepath.Join(t.TempDir(), "store.db")
	files := map[string][]byte{}
	for _, suffix := range []string{"", "-wal"} {
		data, err := os.ReadFile(live + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(crashed+suffix, data, 0o600); err != nil {
			t.Fatal(err)
		}
		files[suffix] = data
	}
	if len(files["-wal"]) == 0 {
		t.Fatal("the commit left no WAL frames")
	}
	var got []any
	if err := sqlite.File(crashed, "").OfflineRead(ctx, storetest.OSFS{}, d, func(r schema.RTx) (err error) {
		got, err = r.Get(storetest.Meta, []any{int64(1)})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 || got[2] != int64(5) {
		t.Fatalf("offline meta row %v", got)
	}
	for suffix, want := range files {
		if data, err := os.ReadFile(crashed + suffix); err != nil || !bytes.Equal(data, want) {
			t.Fatalf("%q changed (%v)", suffix, err)
		}
	}
	if _, err := os.Stat(crashed + "-shm"); !os.IsNotExist(err) {
		t.Fatalf("OfflineRead created a -shm file: %v", err)
	}
}
