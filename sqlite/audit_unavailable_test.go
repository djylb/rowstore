package sqlite_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
	"github.com/djylb/rowstore/storetest"
)

// Run natively on a driver-less target, or on the host with an overlay
// selecting driver_none.go's constants. Ordinary supported builds skip it.
func TestAuditUnavailableDriverDoesNotAcquireResources(t *testing.T) {
	t.Parallel()

	if sqlite.DriverOKForTest {
		t.Skip("run with the unavailable-driver overlay or on MIPS")
	}
	d := schema.MustBuild(1, []schema.Table{{Name: "meta", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int}}}})
	unavailable := sqlite.DriverUnavailableErrorForTest()
	t.Run("file_lock", func(t *testing.T) {
		t.Parallel()

		path := filepath.Join(t.TempDir(), "store.db")
		b := sqlite.File(path, "")
		t.Cleanup(func() { _ = b.Close() })
		if _, err := b.Open(t.Context(), storetest.OSFS{}, d); !errors.Is(err, unavailable) {
			t.Fatalf("Open = %v, want unavailable driver", err)
		}
		if _, err := os.Stat(path + ".lock"); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("failed Open retained its process lock: %v", err)
		}
	})
	t.Run("candidate_directory", func(t *testing.T) {
		t.Parallel()

		b, ok := sqlite.CandidateForTest(sqlite.Config{})
		if !ok {
			t.Fatal("candidate is not a *sqlite.Backend")
		}
		t.Cleanup(func() { _ = b.Close() })
		if _, err := b.Open(t.Context(), nil, d); !errors.Is(err, unavailable) {
			t.Fatalf("Open = %v, want unavailable driver", err)
		}
		if sqlite.TempDirForTest(b) != "" {
			t.Error("failed Open retained its candidate directory")
		}
	})
}
