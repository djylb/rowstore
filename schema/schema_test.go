package schema_test

import (
	"bytes"
	"encoding/binary"
	"math"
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
		key, after []any
		t          uint16
	}{{key, after, 3}, {key, nil, 300}} {
		if got, want := schema.RowSize(c.t, c.key, c.after), len(schema.AppendRow(nil, c.t, c.key, c.after)); got != want {
			t.Errorf("RowSize(%d) = %d, encoding is %d", c.t, got, want)
		}
	}
}

func TestImageHeaderRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name     string
		position []byte
	}{
		{"opaque", bytes.Repeat([]byte{0xff, 0, 0x80}, 50)},
		{"nil", nil},
		{"empty", []byte{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hdr := schema.ImageHeader{Schema: 44, Position: tc.position}
			b := schema.AppendImageHeader(nil, hdr)
			if string(b[:8]) != "ROWIMG01" {
				t.Fatalf("image magic = %q, want ROWIMG01", b[:8])
			}
			got, err := schema.ParseImageHeader(append(b, 0xff))
			if err != nil || got.Schema != hdr.Schema || !bytes.Equal(got.Position, hdr.Position) {
				t.Fatalf("ParseImageHeader = %+v, %v", got, err)
			}
			if len(tc.position) == 0 && got.Position != nil {
				t.Fatal("empty position must decode to nil")
			}
		})
	}
}

func TestParseImageHeaderRejectsDamage(t *testing.T) {
	hdr := schema.AppendImageHeader(nil, schema.ImageHeader{Schema: 44, Position: []byte{7}})
	prefix := hdr[:len(schema.ImageMagic)+4]
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"wrong magic", append([]byte("ROWIMG02"), hdr[len(schema.ImageMagic):]...)},
		{"short prefix", prefix[:len(prefix)-1]},
		{"missing length", prefix},
		{"short length", append(bytes.Clone(prefix), 0x80)},
		{"overflowing length", append(bytes.Clone(prefix), bytes.Repeat([]byte{0xff}, 10)...)},
		{"unrepresentable length", binary.AppendUvarint(bytes.Clone(prefix), uint64(math.MaxInt)+1)},
		{"short position", hdr[:len(hdr)-1]},
		{"huge truncated position", binary.AppendUvarint(bytes.Clone(prefix), math.MaxInt)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := schema.ParseImageHeader(tc.data); err == nil {
				t.Fatal("accepted damaged header")
			}
		})
	}
}
