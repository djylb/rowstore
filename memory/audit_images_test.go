package memory_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

func TestAuditEveryTruncatedImageKeepsOldState(t *testing.T) {
	source := memory.New()
	target := memory.New()
	for i, b := range []*memory.Backend{source, target} {
		if _, err := b.Open(context.Background(), nil, auditDesc()); err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		w, err := b.Begin(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Put(0, []any{int64(1), int64(1)}); err != nil {
			t.Fatal(err)
		}
		if err := w.Put(1, []any{int64(i + 1), fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
		if err := w.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	var image bytes.Buffer
	if _, err := source.Export(context.Background(), &image, nil); err != nil {
		t.Fatal(err)
	}
	for cut := 0; cut < image.Len(); cut++ {
		if err := target.Import(context.Background(), bytes.NewReader(image.Bytes()[:cut]), nil); err == nil {
			t.Fatalf("truncated image at byte %d accepted", cut)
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
