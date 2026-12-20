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

var (
	errImageChecksum       = errors.New("schema: image checksum mismatch")
	errImageDelete         = errors.New("schema: delete in an image")
	errImageHeaderSchema   = errors.New("schema: image header schema")
	errImageMagic          = errors.New("schema: not a store image")
	errImageMetaSchema     = errors.New("schema: image meta schema")
	errImageMissingMeta    = errors.New("schema: image without a meta row")
	errImageNeedsMetaRow   = errors.New("schema: image of a store without meta")
	errImageNeedsMetaTable = errors.New("schema: image requires a meta table")
	errImageOrder          = errors.New("schema: image rows out of order")
	errImagePositionLength = errors.New("schema: image position length exceeds int")
	errImageRowKey         = errors.New("schema: row key differs from its columns")
	errImageRowOperation   = errors.New("schema: row op")
	errImageSchema         = errors.New("schema: image of schema")
	errImageTable          = errors.New("schema: table")
	errImageTrailingBytes  = errors.New("schema: trailing image bytes")
	errImageValueCount     = errors.New("values")
	errImageValueSize      = errors.New("schema: value of")
	errImageValueTag       = errors.New("schema: value tag")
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
const (
	maxValue            = 256 << 20
	realValueBytes      = 8
	imageBufferSize     = 64 << 10
	imageWriteChunkSize = 32 << 10
)

// AppendValue appends one encoded value.
func AppendValue(b []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(b, tagNull)
	case int64:
		return binary.AppendVarint(append(b, tagInt), x)
	case float64:
		// SQLite and Compare treat both zero signs as one value. Their
		// encoded keys must also agree in maps and unique-index checks.
		if x == 0 {
			x = 0
		}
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
		return 1 + realValueBytes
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
	// The high bit is discarded by the shift. For a negative value,
	// complement the shifted bits to produce the zigzag representation.
	ux := uint64(x&math.MaxInt64) << 1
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
		return nil, fmt.Errorf("schema: read value tag: %w", err)
	}
	var value any
	switch tag {
	case tagNull:
		// The tag carries no value bytes.
	case tagInt:
		integer, readErr := binary.ReadVarint(r)
		if readErr != nil {
			return integer, fmt.Errorf("schema: read integer: %w", readErr)
		}
		value = integer
	case tagReal:
		var b [realValueBytes]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, fmt.Errorf("schema: read real value: %w", err)
		}
		value = math.Float64frombits(binary.BigEndian.Uint64(b[:]))
	case tagText, tagBlob:
		return readBytesValue(r, tag)
	default:
		return nil, fmt.Errorf("%w %d", errImageValueTag, tag)
	}
	return value, nil
}

func readBytesValue(r ByteReader, tag byte) (any, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, fmt.Errorf("schema: read value length: %w", err)
	}
	if n > maxValue {
		return nil, fmt.Errorf("%w %d bytes", errImageValueSize, n)
	}
	if limited, ok := r.(*bytes.Reader); ok && int(n) > limited.Len() {
		return nil, io.ErrUnexpectedEOF
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, fmt.Errorf("schema: read value bytes: %w", err)
	}
	if tag == tagText {
		return string(b), nil
	}
	return b, nil
}

func readValues(r ByteReader, maxN int) ([]any, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, fmt.Errorf("schema: read value count: %w", err)
	}
	if n > math.MaxInt || int(n) > maxN {
		return nil, fmt.Errorf("schema: %d %w", n, errImageValueCount)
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
func ReadRow(r ByteReader, d *Desc, t uint64) ([]any, []any, error) {
	if t >= uint64(len(d.Tables)) {
		return nil, nil, fmt.Errorf("%w %d", errImageTable, t)
	}
	tb := d.T(uint16(t & math.MaxUint16))
	op, err := r.ReadByte()
	if err != nil {
		return nil, nil, fmt.Errorf("schema: read row operation: %w", err)
	}
	if op > 1 {
		return nil, nil, fmt.Errorf("%w %d", errImageRowOperation, op)
	}
	key, err := readValues(r, len(tb.PK))
	if err != nil {
		return nil, nil, err
	}
	if err = tb.CheckKey(key); err != nil {
		return nil, nil, err
	}
	if op == 0 {
		return key, nil, nil
	}
	after, err := readValues(r, len(tb.Cols))
	if err != nil {
		return nil, nil, err
	}
	if err := tb.Check(after); err != nil {
		return nil, nil, err
	}
	if CompareKeys(tb.Key(after), key) != 0 {
		return nil, nil, errImageRowKey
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
	imageTableLimit = imageEnd >> 1 // reserve the end marker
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
	b = appendImagePrefix(b, h.Schema, uint64(len(h.Position)), d.magic())
	return append(b, h.Position...)
}

func appendImagePrefix(b []byte, schemaVersion int, positionLen uint64, magic string) []byte {
	b = append(b, magic...)
	b = binary.BigEndian.AppendUint32(b, uint32(int64(schemaVersion)&math.MaxUint32))
	return binary.AppendUvarint(b, positionLen)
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
		return ImageHeader{}, errImageMagic
	}
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return ImageHeader{}, fmt.Errorf("schema: image position length: %w", err)
	}
	if n > math.MaxInt {
		return ImageHeader{}, errImagePositionLength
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
	m, pos, metaErr := imageMetadata(d, r, position)
	if metaErr != nil {
		return m, metaErr
	}
	h := sha256.New()
	bw := bufio.NewWriterSize(io.MultiWriter(w, h), imageBufferSize)
	buf := appendImagePrefix(nil, m.Schema, uint64(len(pos)), d.magic())
	if _, err := bw.Write(buf); err != nil {
		return Meta{}, fmt.Errorf("schema: write image header: %w", err)
	}
	if _, err := bw.Write(pos); err != nil {
		return Meta{}, fmt.Errorf("schema: write image position: %w", err)
	}
	buf, rowsErr := writeImageRows(bw, d, r, buf[:0])
	if rowsErr != nil {
		return Meta{}, rowsErr
	}
	buf = append(buf, imageEnd)
	if _, err := bw.Write(buf); err != nil {
		return Meta{}, fmt.Errorf("schema: write image end: %w", err)
	}
	if err := bw.Flush(); err != nil {
		return Meta{}, fmt.Errorf("schema: flush image: %w", err)
	}
	checksum := h.Sum(nil)
	n, err := w.Write(checksum)
	if err == nil && n != len(checksum) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return m, fmt.Errorf("schema: write image checksum: %w", err)
	}
	return m, nil
}

func writeImageRows(bw *bufio.Writer, d *Desc, r RTx, buf []byte) ([]byte, error) {
	var werr error
	for i := range d.Tables {
		t := &d.Tables[i]
		if err := r.Range(t.ID, 0, nil, nil, false, 0, func(row []any) bool {
			buf = AppendRow(buf, t.ID, t.Key(row), row)
			if len(buf) >= imageWriteChunkSize {
				_, werr = bw.Write(buf)
				buf = buf[:0]
			}
			return werr == nil
		}); err != nil {
			return nil, fmt.Errorf("schema: scan image table: %w", err)
		}
		if werr != nil {
			return nil, fmt.Errorf("schema: write image rows: %w", werr)
		}
	}
	return buf, nil
}

func imageMetadata(d *Desc, r RTx, position PositionFunc) (Meta, []byte, error) {
	meta := d.ByName("meta")
	if meta == nil {
		return Meta{}, nil, errImageNeedsMetaTable
	}
	var metaRow []any
	if err := r.Range(meta.ID, 0, nil, nil, false, 1, func(row []any) bool { metaRow = row; return false }); err != nil {
		return Meta{}, nil, fmt.Errorf("schema: read image meta: %w", err)
	}
	if metaRow == nil {
		return Meta{}, nil, errImageNeedsMetaRow
	}
	m := d.MetaOf(metaRow)
	if m.Schema != d.Schema {
		return m, nil, fmt.Errorf("%w %d, want %d", errImageMetaSchema, m.Schema, d.Schema)
	}
	var pos []byte
	if position != nil {
		var err error
		if pos, err = position(metaRow); err != nil {
			return Meta{}, nil, err
		}
	}
	return m, pos, nil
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
	if err == io.EOF {
		return b, io.EOF
	}
	if err != nil {
		return b, fmt.Errorf("schema: read byte: %w", err)
	}
	return b, nil
}

func (r *hashReader) Read(p []byte) (int, error) {
	n, err := r.br.Read(p)
	r.h.Write(p[:n])
	if err == io.EOF {
		return n, io.EOF
	}
	if err != nil {
		return n, fmt.Errorf("schema: read candidate: %w", err)
	}
	return n, nil
}

// ImageCheck validates the image header and meta row before an import commits.
type ImageCheck func(ImageHeader, []any) error

// ReadImage reads an image of schema d.Schema, calling fn with every row
// in order, and fails at the end when the checksum does not match; a
// caller stages the rows and keeps them only when ReadImage returns nil.
func ReadImage(r io.Reader, d *Desc, check ImageCheck, fn func(t uint16, row []any) error) (ImageHeader, error) {
	hr := &hashReader{br: bufio.NewReaderSize(r, imageBufferSize), h: sha256.New()}
	hdr, err := readImageHeader(hr, d.magic())
	if err != nil {
		return ImageHeader{}, err
	}
	if hdr.Schema != d.Schema {
		return hdr, fmt.Errorf("%w %d, want %d", errImageSchema, hdr.Schema, d.Schema)
	}
	meta := d.ByName("meta")
	if meta == nil {
		return hdr, errImageNeedsMetaTable
	}
	metaRow, err := readImageRows(hr, d, meta.ID, fn)
	if err != nil {
		return hdr, err
	}
	if err := checkImageChecksum(hr); err != nil {
		return hdr, err
	}
	if err := validateImageMeta(d, hdr, metaRow); err != nil {
		return hdr, err
	}
	if err := checkImageEnd(hr); err != nil {
		return hdr, err
	}
	if check != nil {
		if err := check(hdr, metaRow); err != nil {
			return hdr, err
		}
	}
	return hdr, nil
}

func validateImageMeta(d *Desc, hdr ImageHeader, metaRow []any) error {
	// The header is what backups and standbys trust before reading the
	// rows: it must be the meta row it summarizes.
	if metaRow == nil {
		return errImageMissingMeta
	}
	inner := d.MetaOf(metaRow)
	if inner.Schema != hdr.Schema {
		return fmt.Errorf("%w %d, meta row schema %d", errImageHeaderSchema, hdr.Schema, inner.Schema)
	}
	return nil
}

func checkImageChecksum(hr *hashReader) error {
	want := hr.h.Sum(nil)
	got := make([]byte, len(want))
	if _, err := io.ReadFull(hr.br, got); err != nil {
		return fmt.Errorf("schema: image checksum: %w", err)
	}
	if string(got) != string(want) {
		return errImageChecksum
	}
	return nil
}

func checkImageEnd(hr *hashReader) error {
	if _, err := hr.br.Peek(1); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errImageTrailingBytes
		}
		return err
	}
	return nil
}

func readImageRows(hr *hashReader, d *Desc, metaID uint16, fn func(uint16, []any) error) ([]any, error) {
	var last uint64
	var lastKey []any
	var metaRow []any
	for {
		end, err := imageRowsEnd(hr)
		if err != nil {
			return nil, err
		}
		if end {
			return metaRow, nil
		}
		t, err := binary.ReadUvarint(hr)
		if err != nil {
			return nil, fmt.Errorf("schema: read image table number: %w", err)
		}
		key, after, err := ReadRow(hr, d, t)
		if err != nil {
			return nil, err
		}
		if after == nil {
			return nil, errImageDelete
		}
		if !imageRowFollows(last, lastKey, t, key) {
			return nil, errImageOrder
		}
		last, lastKey = t, key
		table := uint16(t & math.MaxUint16)
		if table == metaID {
			metaRow = after
		}
		if err := fn(table, after); err != nil {
			return nil, err
		}
	}
}

func imageRowsEnd(hr *hashReader) (bool, error) {
	b, err := hr.br.Peek(1)
	if err != nil {
		return false, fmt.Errorf("schema: image truncated: %w", err)
	}
	if b[0] != imageEnd {
		return false, nil
	}
	_, _ = hr.ReadByte()
	return true, nil
}

func imageRowFollows(last uint64, lastKey []any, table uint64, key []any) bool {
	return lastKey == nil || table > last || (table == last && CompareKeys(lastKey, key) < 0)
}
