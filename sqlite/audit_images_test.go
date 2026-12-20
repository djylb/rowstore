//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/djylb/rowstore/schema"
)

func TestAuditEveryTruncatedImageKeepsOldSQLiteState(t *testing.T) {
	source, _ := openTest(t, t.TempDir(), "test.lock")
	target, _ := openTest(t, t.TempDir(), "test.lock")
	if err := putItem(context.Background(), source, 1, "incoming"); err != nil {
		t.Fatal(err)
	}
	if err := putItem(context.Background(), target, 2, "existing"); err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if _, err := source.Export(context.Background(), &image, nil); err != nil {
		t.Fatal(err)
	}
	for cut := 0; cut < image.Len(); cut++ {
		if err := target.Import(context.Background(), bytes.NewReader(image.Bytes()[:cut]), nil); err == nil {
			t.Fatalf("truncation %d was accepted", cut)
		}
		if err := target.Read(context.Background(), func(r schema.RTx) error {
			old, err := r.Get(1, []any{int64(2)})
			if err != nil {
				return err
			}
			incoming, err := r.Get(1, []any{int64(1)})
			if old == nil || incoming != nil {
				t.Errorf("cut %d changed state: old=%v incoming=%v", cut, old, incoming)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
}
