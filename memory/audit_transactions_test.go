package memory_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

func TestAuditFinishedWriteCannotMutateCommittedState(t *testing.T) {
	t.Parallel()

	b := auditOpened(t, auditDesc())
	w := auditBegin(t, b)
	auditPut(t, w, 1, int64(1), auditBefore)
	auditCommit(t, w)
	if err := w.Put(1, []any{int64(1), "after"}); err == nil {
		t.Error("Put accepted a finished transaction")
	}
	if err := w.Delete(1, []any{int64(1)}); err == nil {
		t.Error("Delete accepted a finished transaction")
	}
	if err := b.Read(context.Background(), func(r schema.RTx) error {
		row, err := auditGet(r, int64(1))
		if err != nil {
			return err
		}
		if row == nil || row[1] != auditBefore {
			t.Errorf("published row changed after Commit: %v", row)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAuditCloseDoesNotLeaveWriterReserved(t *testing.T) {
	t.Parallel()

	b := auditOpened(t, auditDesc())
	w := auditBegin(t, b)
	auditPut(t, w, 1, int64(1), "pending")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Open(context.Background(), nil, auditDesc()); err != nil {
		t.Fatal(err)
	}
	next, err := b.Begin(context.Background())
	if err != nil {
		t.Fatalf("Close left writer reserved: %v", err)
	}
	defer next.Rollback()
	if err = w.Commit(); err == nil {
		t.Fatal("old transaction committed after close/reopen")
	}
}

// auditSourceImage returns an image holding the row that the in-flight
// import below must never publish.
func auditSourceImage(t *testing.T, d *schema.Desc) []byte {
	t.Helper()
	source := auditOpened(t, d)
	w := auditBegin(t, source)
	auditPut(t, w, 0, int64(1), int64(1))
	auditPut(t, w, 1, int64(1), "candidate")
	auditCommit(t, w)
	return auditExport(t, source)
}

// A blocked input reader is an explicit event boundary: Close/reopen occurs
// after replacement reserved the writer but before any image bytes arrive.
func TestAuditCloseInvalidatesInFlightImport(t *testing.T) {
	t.Parallel()

	d := auditDesc()
	image := auditSourceImage(t, d)
	target := auditOpened(t, d)
	entered := make(chan struct{})
	proceed := make(chan struct{})
	input := &auditGateReader{Reader: bytes.NewReader(image), entered: entered, proceed: proceed}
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
	auditPut(t, next, 1, int64(2), "new")
	auditCommit(t, next)
	auditExpectMissing(t, target, 1)
}

// auditExpectMissing checks that table 1 holds no row with the given id.
func auditExpectMissing(t *testing.T, b *memory.Backend, id int64) {
	t.Helper()
	if err := b.Read(context.Background(), func(r schema.RTx) error {
		old, err := auditGet(r, id)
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
	n, err := r.Reader.Read(p)
	if errors.Is(err, io.EOF) {
		return n, io.EOF
	}
	if err != nil {
		return n, fmt.Errorf("read image: %w", err)
	}
	return n, nil
}
