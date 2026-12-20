package sqlite

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/storetest"
)

// Run natively on a driver-less target, or on the host with an overlay
// selecting driver_none.go's constants. Ordinary supported builds skip it.
func TestAuditUnavailableDriverDoesNotAcquireResources(t *testing.T) {
	if driverOK {
		t.Skip("run with the unavailable-driver overlay or on MIPS")
	}
	d := schema.MustBuild(1, []schema.Table{{Name: "meta", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int}}}})
	t.Run("file_lock", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "store.db")
		b := File(path, "")
		defer b.Close()
		if _, err := b.Open(context.Background(), storetest.OSFS{}, d); !errors.Is(err, errDriverUnavailable) {
			t.Fatalf("Open = %v, want unavailable driver", err)
		}
		if _, err := os.Stat(path + ".lock"); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("failed Open retained its process lock: %v", err)
		}
	})
	t.Run("candidate_directory", func(t *testing.T) {
		b := New(Config{}).Candidate().(*Backend)
		defer b.Close()
		if _, err := b.Open(context.Background(), nil, d); !errors.Is(err, errDriverUnavailable) {
			t.Fatalf("Open = %v, want unavailable driver", err)
		}
		if b.tempDir != "" {
			t.Error("failed Open retained its candidate directory")
		}
	})
}
