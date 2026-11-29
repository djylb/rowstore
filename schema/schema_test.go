package schema_test

import (
	"bytes"
	"testing"

	"github.com/djylb/rowstore/schema"
)

func TestInRange(t *testing.T) {
	key := []any{int64(5), "b"}
	for _, c := range []struct {
		lo, hi []any
		want   bool
	}{
		{nil, nil, true},
		{[]any{int64(5)}, []any{int64(5)}, true},
		{[]any{int64(6)}, nil, false},
		{nil, []any{int64(4)}, false},
		{[]any{int64(5), "a"}, []any{int64(5), "b"}, true},
		{[]any{int64(5), "c"}, nil, false},
	} {
		if got := schema.InRange(key, c.lo, c.hi); got != c.want {
			t.Errorf("InRange(%v, %v, %v) = %v, want %v", key, c.lo, c.hi, got, c.want)
		}
	}
}

func TestCloneRowCopiesBlobs(t *testing.T) {
	row := []any{int64(1), []byte("ab"), "x", nil}
	out := schema.CloneRow(row)
	row[1].([]byte)[0] = 'z'
	if got := out[1].([]byte); !bytes.Equal(got, []byte("ab")) {
		t.Fatalf("clone shares the blob: %q", got)
	}
	if out[0] != int64(1) || out[2] != "x" || out[3] != nil {
		t.Fatalf("clone changed scalars: %v", out)
	}
}

func TestKeyStringOrdersAndDistinguishes(t *testing.T) {
	a := schema.KeyString([]any{int64(1), "a"})
	b := schema.KeyString([]any{int64(1), "b"})
	if a == b || a != schema.KeyString([]any{int64(1), "a"}) {
		t.Fatal("KeyString does not identify keys")
	}
	if schema.KeyString([]any{int64(1)}) == schema.KeyString([]any{"1"}) {
		t.Fatal("KeyString conflates storage classes")
	}
}

func TestRowSizeMatchesEncoding(t *testing.T) {
	key := []any{int64(7)}
	after := []any{int64(7), "name", []byte{1, 2, 3}, nil, 1.5}
	for _, c := range []struct {
		t          uint16
		key, after []any
	}{{3, key, after}, {300, key, nil}} {
		if got, want := schema.RowSize(c.t, c.key, c.after), len(schema.AppendRow(nil, c.t, c.key, c.after)); got != want {
			t.Errorf("RowSize(%d) = %d, encoding is %d", c.t, got, want)
		}
	}
}

func TestImageHeaderRoundTrip(t *testing.T) {
	m := schema.Meta{Schema: 44, Epoch: 1 << 40, LSN: 123456789}
	b := schema.AppendImageHeader(nil, m)
	if len(b) != schema.ImageHeaderSize {
		t.Fatalf("header is %d bytes, want %d", len(b), schema.ImageHeaderSize)
	}
	got, err := schema.ParseImageHeader(b)
	if err != nil || got != m {
		t.Fatalf("ParseImageHeader = %+v, %v", got, err)
	}
	b[0] ^= 0xFF
	if _, err := schema.ParseImageHeader(b); err == nil {
		t.Fatal("wrong magic accepted")
	}
	if _, err := schema.ParseImageHeader(b[:schema.ImageHeaderSize-1]); err == nil {
		t.Fatal("short header accepted")
	}
}
