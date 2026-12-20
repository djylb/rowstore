//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
	"github.com/djylb/rowstore/storetest"
)

func factory(c sqlite.Config) storetest.Factory {
	return storetest.Factory{New: func(tb testing.TB) (func() schema.Backend, schema.FS) {
		tb.Helper()
		c := c
		c.Path = filepath.Join(tb.TempDir(), "store.db")
		return func() schema.Backend { return sqlite.New(c) }, storetest.OSFS{}
	}}
}

func TestConformance(t *testing.T) {
	t.Parallel()
	storetest.Run(t, factory(sqlite.Config{}))
}

// With the capture triggers on, a row written behind the backend's back
// fails the commit; the suite must pass unchanged.
func TestConformanceCheckCapture(t *testing.T) {
	t.Parallel()

	storetest.Run(t, factory(sqlite.Config{CheckCapture: true}))
}

// Every statement generated for the fixture descriptor uses an index.
func TestCheckPlans(t *testing.T) {
	t.Parallel()

	b := sqlite.New(sqlite.Config{Path: filepath.Join(t.TempDir(), "plans.db")})
	if err := b.CheckPlans(t.Context()); err == nil {
		t.Fatal("CheckPlans on a closed backend succeeded")
	}
	if _, err := b.Open(t.Context(), storetest.OSFS{}, storetest.Desc()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if err := b.CheckPlans(t.Context()); err != nil {
		t.Fatal(err)
	}
}
