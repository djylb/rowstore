package memory_test

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

func auditDesc() *schema.Desc {
	return schema.MustBuild(1, []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int}}},
		{Name: "items", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "name", Kind: schema.Text}}},
	})
}

func TestAuditFinishedWriteCannotMutateCommittedState(t *testing.T) {
	b := memory.New()
	if _, err := b.Open(context.Background(), nil, auditDesc()); err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	w, err := b.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(1, []any{int64(1), "before"}); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := w.Put(1, []any{int64(1), "after"}); err == nil {
		t.Error("Put accepted a finished transaction")
	}
	if err := w.Delete(1, []any{int64(1)}); err == nil {
		t.Error("Delete accepted a finished transaction")
	}
	if err := b.Read(context.Background(), func(r schema.RTx) error {
		row, err := r.Get(1, []any{int64(1)})
		if err != nil {
			return err
		}
		if row == nil || row[1] != "before" {
			t.Errorf("published row changed after Commit: %v", row)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAuditCloseDoesNotLeaveWriterReserved(t *testing.T) {
	b := memory.New()
	if _, err := b.Open(context.Background(), nil, auditDesc()); err != nil {
		t.Fatal(err)
	}
	w, err := b.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(1, []any{int64(1), "pending"}); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Open(context.Background(), nil, auditDesc()); err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	next, err := b.Begin(context.Background())
	if err != nil {
		t.Fatalf("Close left writer reserved: %v", err)
	}
	defer next.Rollback()
	if err := w.Commit(); err == nil {
		t.Fatal("old transaction committed after close/reopen")
	}
}

// A blocked input reader is an explicit event boundary: Close/reopen occurs
// after replacement reserved the writer but before any image bytes arrive.
func TestAuditCloseInvalidatesInFlightImport(t *testing.T) {
	d := auditDesc()
	source := memory.New()
	if _, err := source.Open(context.Background(), nil, d); err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	w, err := source.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Put(0, []any{int64(1), int64(1)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Put(1, []any{int64(1), "candidate"}); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if _, err := source.Export(context.Background(), &image, nil); err != nil {
		t.Fatal(err)
	}
	target := memory.New()
	if _, err := target.Open(context.Background(), nil, d); err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	entered := make(chan struct{})
	proceed := make(chan struct{})
	input := &auditGateReader{Reader: bytes.NewReader(image.Bytes()), entered: entered, proceed: proceed}
	done := make(chan error, 1)
	go func() { done <- target.Import(context.Background(), input, nil) }()
	<-entered
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Open(context.Background(), nil, d); err != nil {
		t.Fatal(err)
	}
	next, beginErr := target.Begin(context.Background())
	close(proceed)
	importErr := <-done
	if beginErr != nil {
		t.Fatalf("replacement kept writer reserved across close: %v", beginErr)
	}
	defer next.Rollback()
	if importErr == nil {
		t.Error("in-flight old import published into reopened backend")
	}
	if err := next.Put(1, []any{int64(2), "new"}); err != nil {
		t.Fatal(err)
	}
	if err := next.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := target.Read(context.Background(), func(r schema.RTx) error {
		old, err := r.Get(1, []any{int64(1)})
		if old != nil {
			t.Errorf("old import published: %v", old)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

type auditGateReader struct {
	*bytes.Reader
	entered chan struct{}
	proceed chan struct{}
	once    sync.Once
}

func (r *auditGateReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered); <-r.proceed })
	return r.Reader.Read(p)
}
