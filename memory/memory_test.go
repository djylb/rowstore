package memory_test

import (
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/storetest"
)

func TestConformance(t *testing.T) {
	t.Parallel()

	storetest.Run(t, storetest.Factory{New: func(testing.TB) (func() schema.Backend, schema.FS) {
		b := memory.New()
		return func() schema.Backend { return b.Handle() }, nil
	}})
}
