package memory_test

import (
	"bytes"
	"context"
	"strconv"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

func TestAuditEveryTruncatedImageKeepsOldState(t *testing.T) {
	t.Parallel()

	source := auditOpened(t, auditDesc())
	target := auditOpened(t, auditDesc())
	for i, b := range []*memory.Backend{source, target} {
		w := auditBegin(t, b)
		auditPut(t, w, 0, int64(1), int64(1))
		auditPut(t, w, 1, int64(i+1), strconv.Itoa(i))
		auditCommit(t, w)
	}
	image := auditExport(t, source)
	for cut := range image {
		if err := target.Import(context.Background(), bytes.NewReader(image[:cut]), nil); err == nil {
			t.Fatalf("truncated image at byte %d accepted", cut)
		}
		auditExpectOldState(t, target, cut)
	}
}

// auditExpectOldState checks that the target still holds its own row and
// none of the incoming image's.
func auditExpectOldState(t *testing.T, target *memory.Backend, cut int) {
	t.Helper()
	if err := target.Read(context.Background(), func(r schema.RTx) error {
		old, err := auditGet(r, int64(2))
		if err != nil {
			return err
		}
		incoming, err := auditGet(r, int64(1))
		if old == nil || incoming != nil {
			t.Errorf("cut %d changed state: old=%v incoming=%v", cut, old, incoming)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
