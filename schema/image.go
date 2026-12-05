package schema

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
)

// Value tags of the row encoding.
const (
	tagNull = iota
	tagInt
	tagReal
	tagText
	tagBlob
)

// maxValue bounds one TEXT or BLOB value read from an image or record, so
// a corrupt length cannot exhaust memory.
const maxValue = 256 << 20

// AppendValue appends one encoded value.
func AppendValue(b []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(b, tagNull)
	case int64:
		return binary.AppendVarint(append(b, tagInt), x)
	case float64:
		return binary.BigEndian.AppendUint64(append(b, tagReal), math.Float64bits(x))
	case string:
		return append(binary.AppendUvarint(append(b, tagText), uint64(len(x))), x...)
	case []byte:
		return append(binary.AppendUvarint(append(b, tagBlob), uint64(len(x))), x...)
	}
	panic(fmt.Sprintf("schema: value %T", v))
}

// KeyString encodes the ordered key values for use as a map key.
func KeyString(key []any) string {
	var b []byte
	for _, v := range key {
		b = AppendValue(b, v)
	}
	return string(b)
}

// AppendRow appends a row: table, op (0 delete, 1 after-image), the key
// and, for an after-image, every column.
func AppendRow(b []byte, t uint16, key, after []any) []byte {
	b = binary.AppendUvarint(b, uint64(t))
	if after == nil {
		b = append(b, 0)
	} else {
		b = append(b, 1)
	}
	b = binary.AppendUvarint(b, uint64(len(key)))
	for _, v := range key {
		b = AppendValue(b, v)
	}
	if after != nil {
		b = binary.AppendUvarint(b, uint64(len(after)))
		for _, v := range after {
			b = AppendValue(b, v)
		}
	}
	return b
}

// ValueSize is len(AppendValue(nil, v)), computed without encoding.
func ValueSize(v any) int {
	switch x := v.(type) {
	case nil:
		return 1
	case int64:
		return 1 + varintLen(x)
	case float64:
		return 9
	case string:
		return 1 + uvarintLen(uint64(len(x))) + len(x)
	case []byte:
		return 1 + uvarintLen(uint64(len(x))) + len(x)
	}
	panic(fmt.Sprintf("schema: value %T", v))
}

// RowSize is len(AppendRow(nil, t, key, after)), computed without
// encoding.
func RowSize(t uint16, key, after []any) int {
	n := uvarintLen(uint64(t)) + 1 + uvarintLen(uint64(len(key)))
	for _, v := range key {
		n += ValueSize(v)
	}
	if after != nil {
		n += uvarintLen(uint64(len(after)))
		for _, v := range after {
			n += ValueSize(v)
		}
	}
	return n
}

func uvarintLen(x uint64) int {
	n := 1
	for x >= 0x80 {
		x >>= 7
		n++
	}
	return n
}

func varintLen(x int64) int {
	ux := uint64(x) << 1
	if x < 0 {
		ux = ^ux
	}
	return uvarintLen(ux)
}

// ByteReader is what ReadRow reads from.
type ByteReader interface {
	io.Reader
	io.ByteReader
}

// ReadValue reads one encoded value.
func ReadValue(r ByteReader) (any, error) {
	tag, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	switch tag {
	case tagNull:
		return nil, nil
	case tagInt:
		return binary.ReadVarint(r)
	case tagReal:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b[:])), nil
	case tagText, tagBlob:
		n, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		if n > maxValue {
			return nil, fmt.Errorf("schema: value of %d bytes", n)
		}
		if limited, ok := r.(*bytes.Reader); ok && n > uint64(limited.Len()) {
			return nil, io.ErrUnexpectedEOF
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		if tag == tagText {
			return string(b), nil
		}
		return b, nil
	}
	return nil, fmt.Errorf("schema: value tag %d", tag)
}

func readValues(r ByteReader, maxN int) ([]any, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if n > uint64(maxN) {
		return nil, fmt.Errorf("schema: %d values", n)
	}
	out := make([]any, n)
	for i := range out {
		if out[i], err = ReadValue(r); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ReadRow reads one row of d after its table number t was read; after is
// nil for a deletion. The values are checked against the table.
func ReadRow(r ByteReader, d *Desc, t uint64) (key, after []any, err error) {
	if t >= uint64(len(d.Tables)) {
		return nil, nil, fmt.Errorf("schema: table %d", t)
	}
	tb := d.T(uint16(t))
	op, err := r.ReadByte()
	if err != nil {
		return nil, nil, err
	}
	if op > 1 {
		return nil, nil, fmt.Errorf("schema: row op %d", op)
	}
	if key, err = readValues(r, len(tb.PK)); err != nil {
		return nil, nil, err
	}
	if err = tb.CheckKey(key); err != nil {
		return nil, nil, err
	}
	if op == 0 {
		return key, nil, nil
	}
	if after, err = readValues(r, len(tb.Cols)); err != nil {
		return nil, nil, err
	}
	if err := tb.Check(after); err != nil {
		return nil, nil, err
	}
	if CompareKeys(tb.Key(after), key) != 0 {
		return nil, nil, errors.New("schema: row key differs from its columns")
	}
	return key, after, nil
}

// Image format: magic, schema u32 (big endian), position length uvarint,
// position bytes, rows in table then key order, 0xFF, SHA-256 of every byte
// before the checksum.
const (
	// ImageMagic is the default eight-byte image format identifier.
	ImageMagic = "ROWIMG01"

	imagePrefixSize = len(ImageMagic) + 4
	imageEnd        = 0xFF
)

// ImageHeader holds the schema version and the caller's opaque position.
type ImageHeader struct {
	Position []byte
	Schema   int
}

// PositionFunc derives an image position from the meta row of the read
// being exported, so the position always describes the exported state.
// A nil PositionFunc, or a nil or empty result, writes no position.
type PositionFunc func(meta []any) ([]byte, error)

// AppendImageHeader appends h to b with d's image magic. A nil or empty
// position encodes as zero bytes.
func (d *Desc) AppendImageHeader(b []byte, h ImageHeader) []byte {
	b = appendImagePrefix(b, h.Schema, len(h.Position), d.magic())
	return append(b, h.Position...)
}

func appendImagePrefix(b []byte, schemaVersion, positionLen int, magic string) []byte {
	b = append(b, magic...)
	b = binary.BigEndian.AppendUint32(b, uint32(schemaVersion))
	return binary.AppendUvarint(b, uint64(positionLen))
}

// ParseImageHeader reads a header written by AppendImageHeader with d's
// image magic. It accepts trailing bytes and returns a caller-owned
// position, nil when empty.
func (d *Desc) ParseImageHeader(b []byte) (ImageHeader, error) {
	return readImageHeader(bytes.NewReader(b), d.magic())
}

func readImageHeader(r interface {
	io.Reader
	io.ByteReader
}, magic string) (ImageHeader, error) {
	var prefix [imagePrefixSize]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return ImageHeader{}, fmt.Errorf("schema: image header: %w", err)
	}
	if string(prefix[:len(ImageMagic)]) != magic {
		return ImageHeader{}, errors.New("schema: not a store image")
	}
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return ImageHeader{}, fmt.Errorf("schema: image position length: %w", err)
	}
	if n > math.MaxInt {
		return ImageHeader{}, errors.New("schema: image position length exceeds int")
	}
	hdr := ImageHeader{Schema: int(binary.BigEndian.Uint32(prefix[len(ImageMagic):]))}
	if n == 0 {
		return hdr, nil
	}
	// Grow only as bytes arrive so a truncated image cannot force an
	// allocation based on the declared length alone.
	var position bytes.Buffer
	if _, err := io.CopyN(&position, r, int64(n)); err != nil {
		return ImageHeader{}, fmt.Errorf("schema: image position: %w", err)
	}
	hdr.Position = position.Bytes()
	return hdr, nil
}

// MetaOf returns the schema version of a meta table row.
func (d *Desc) MetaOf(row []any) Meta {
	version, _ := row[d.ByName("meta").Col("schema")].(int64)
	return Meta{Schema: int(version)}
}

// ExportImage writes an image within one consistent backend read.
// The descriptor is taken only after the backend has started the read.
func ExportImage(ctx context.Context, w io.Writer, position PositionFunc, read func(context.Context, func(RTx) error) error, desc func() *Desc) (Meta, error) {
	var m Meta
	err := read(ctx, func(r RTx) error {
		var err error
		m, err = WriteImage(w, desc(), r, position)
		return err
	})
	return m, err
}

// WriteImage writes the image of what r reads: every table of d in table
// then key order. The caller supplies one read transaction and an optional
// PositionFunc, called with the meta row r reads; its result is written
// verbatim.
func WriteImage(w io.Writer, d *Desc, r RTx, position PositionFunc) (Meta, error) {
	meta := d.ByName("meta")
	if meta == nil {
		return Meta{}, errors.New("schema: image requires a meta table")
	}
	var metaRow []any
	if err := r.Range(meta.ID, 0, nil, nil, false, 1, func(row []any) bool { metaRow = row; return false }); err != nil {
		return Meta{}, err
	}
	if metaRow == nil {
		return Meta{}, errors.New("schema: image of a store without meta")
	}
	m := d.MetaOf(metaRow)
	if m.Schema != d.Schema {
		return m, fmt.Errorf("schema: image meta schema %d, want %d", m.Schema, d.Schema)
	}
	var pos []byte
	if position != nil {
		var err error
		if pos, err = position(metaRow); err != nil {
			return Meta{}, err
		}
	}
	h := sha256.New()
	bw := bufio.NewWriterSize(io.MultiWriter(w, h), 64<<10)
	buf := appendImagePrefix(nil, m.Schema, len(pos), d.magic())
	if _, err := bw.Write(buf); err != nil {
		return Meta{}, err
	}
	if _, err := bw.Write(pos); err != nil {
		return Meta{}, err
	}
	buf = buf[:0]
	var werr error
	for i := range d.Tables {
		t := &d.Tables[i]
		if err := r.Range(t.ID, 0, nil, nil, false, 0, func(row []any) bool {
			buf = AppendRow(buf, t.ID, t.Key(row), row)
			if len(buf) >= 32<<10 {
				_, werr = bw.Write(buf)
				buf = buf[:0]
			}
			return werr == nil
		}); err != nil {
			return Meta{}, err
		}
		if werr != nil {
			return Meta{}, werr
		}
	}
	buf = append(buf, imageEnd)
	if _, err := bw.Write(buf); err != nil {
		return Meta{}, err
	}
	if err := bw.Flush(); err != nil {
		return Meta{}, err
	}
	_, err := w.Write(h.Sum(nil))
	return m, err
}

// hashReader hashes what it reads until the checksum.
type hashReader struct {
	br *bufio.Reader
	h  hash.Hash
}

func (r *hashReader) ReadByte() (byte, error) {
	b, err := r.br.ReadByte()
	if err == nil {
		r.h.Write([]byte{b})
	}
	return b, err
}

func (r *hashReader) Read(p []byte) (int, error) {
	n, err := r.br.Read(p)
	r.h.Write(p[:n])
	return n, err
}

// ImageCheck validates the image header and meta row before an import commits.
type ImageCheck func(ImageHeader, []any) error

// ReadImage reads an image of schema d.Schema, calling fn with every row
// in order, and fails at the end when the checksum does not match; a
// caller stages the rows and keeps them only when ReadImage returns nil.
func ReadImage(r io.Reader, d *Desc, check ImageCheck, fn func(t uint16, row []any) error) (ImageHeader, error) {
	hr := &hashReader{br: bufio.NewReaderSize(r, 64<<10), h: sha256.New()}
	hdr, err := readImageHeader(hr, d.magic())
	if err != nil {
		return ImageHeader{}, err
	}
	if hdr.Schema != d.Schema {
		return hdr, fmt.Errorf("schema: image of schema %d, want %d", hdr.Schema, d.Schema)
	}
	last := -1
	var lastKey []any
	meta := d.ByName("meta")
	if meta == nil {
		return hdr, errors.New("schema: image requires a meta table")
	}
	var metaRow []any
	for {
		b, err := hr.br.Peek(1)
		if err != nil {
			return hdr, fmt.Errorf("schema: image truncated: %w", err)
		}
		if b[0] == imageEnd {
			_, _ = hr.ReadByte()
			break
		}
		t, err := binary.ReadUvarint(hr)
		if err != nil {
			return hdr, err
		}
		key, after, err := ReadRow(hr, d, t)
		if err != nil {
			return hdr, err
		}
		if after == nil {
			return hdr, errors.New("schema: delete in an image")
		}
		if int(t) < last || int(t) == last && CompareKeys(lastKey, key) >= 0 {
			return hdr, errors.New("schema: image rows out of order")
		}
		last, lastKey = int(t), key
		if uint16(t) == meta.ID {
			metaRow = after
		}
		if err := fn(uint16(t), after); err != nil {
			return hdr, err
		}
	}
	want := hr.h.Sum(nil)
	got := make([]byte, len(want))
	if _, err := io.ReadFull(hr.br, got); err != nil {
		return hdr, fmt.Errorf("schema: image checksum: %w", err)
	}
	if string(got) != string(want) {
		return hdr, errors.New("schema: image checksum mismatch")
	}
	// The header is what backups and standbys trust before reading the
	// rows: it must be the meta row it summarizes.
	if metaRow == nil {
		return hdr, errors.New("schema: image without a meta row")
	}
	inner := d.MetaOf(metaRow)
	if inner.Schema != hdr.Schema {
		return hdr, fmt.Errorf("schema: image header schema %d, meta row schema %d", hdr.Schema, inner.Schema)
	}
	if _, err := hr.br.Peek(1); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("schema: trailing image bytes")
		}
		return hdr, err
	}
	if check != nil {
		if err := check(hdr, metaRow); err != nil {
			return hdr, err
		}
	}
	return hdr, nil
}
