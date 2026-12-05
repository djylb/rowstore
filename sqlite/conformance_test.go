package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
	"github.com/djylb/rowstore/storetest"
)

func factory(c sqlite.Config) storetest.Factory {
	return storetest.Factory{New: func(t testing.TB) (func() schema.Backend, schema.FS) {
		c := c
		c.Path = filepath.Join(t.TempDir(), "store.db")
		return func() schema.Backend { return sqlite.New(c) }, storetest.OSFS{}
	}}
}

func TestConformance(t *testing.T) { storetest.Run(t, factory(sqlite.Config{})) }

// With the capture triggers on, a row written behind the backend's back
// fails the commit; the suite must pass unchanged.
func TestConformanceCheckCapture(t *testing.T) {
	storetest.Run(t, factory(sqlite.Config{CheckCapture: true}))
}
