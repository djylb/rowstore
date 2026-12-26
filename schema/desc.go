// Package schema is the store's table description,
// the backend contract and the backend-neutral row and image
// encodings. The application owns the description; backends derive
// their layout (SQLite DDL, in-memory indexes) from it.
package schema

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

var (
	errDuplicateTable        = errors.New("twice")
	errInvalidColumnName     = errors.New("column name")
	errInvalidIndexName      = errors.New("is invalid or not unique")
	errInvalidMinimum        = errors.New("minimum on a non-integer column")
	errInvalidReferenceKey   = errors.New("without an id key")
	errInvalidSequenceKey    = errors.New("sequence needs an integer id key")
	errInvalidTableName      = errors.New("schema: table name")
	errMissingPrimaryKey     = errors.New("has no primary key")
	errMissingReferenceIndex = errors.New("has no index")
	errNullValue             = errors.New("NULL in a NOT NULL column")
	errBelowMin              = errors.New("value below the column minimum")
	errNullableKey           = errors.New("nullable key column")
	errTooManyTables         = errors.New("tables (image end marker needs < 127)")
	errUnknownReference      = errors.New("references")
	errWrongColumnCount      = errors.New("values for")
	errWrongKeyCount         = errors.New("key values for")
	errWrongValueType        = errors.New("column")
	errInvalidColumn         = errors.New("invalid or repeated column position")
	errDuplicateColumn       = errors.New("duplicate column name")
	errInvalidKind           = errors.New("invalid column kind")
)

// Kind is a column's storage class. Values are int64, float64, string,
// []byte or nil (Col.Null only).
type Kind uint8

// Storage classes.
const (
	Int Kind = iota
	Real
	Text
	Blob
)

func (k Kind) String() string {
	if k > Blob {
		return fmt.Sprintf("Kind(%d)", uint8(k))
	}
	return [...]string{"INTEGER", "REAL", "TEXT", "BLOB"}[k]
}

// Col is one column. Ref names the parent table whose id the column holds;
// deleting the parent deletes the row (the application writes that cascade, a
// backend's foreign key only backs it up). Min, on an integer column, is
// the lowest value a row may hold (a SQL backend's CHECK backs it up).
// Display marks a column of a Desired table that is not desired state
// (last_seen_at and similar fields): telemetry may change it.
type Col struct {
	Min     *int64
	Name    string
	Ref     string
	Kind    Kind
	Null    bool
	Display bool
}

// Index is an ordered secondary index. Sparse columns leave a row out of
// the index when they are NULL or zero (0, "", empty blob); a unique
// index treats NULL as an ordinary value otherwise (an index that is only
// there for that uniqueness may not serve Range efficiently on SQL
// backends, whose unique indexes keep NULLs apart).
type Index struct {
	Name   string
	Cols   []int
	Sparse []int
	Unique bool
}

// Table is one table. Index number 0 is the primary key; i ≥ 1 is
// Index[i-1]. Seq marks tables whose id the application issues. Desired marks
// desired state: a telemetry transaction may change
// only its Display columns of existing rows.
type Table struct {
	Name    string
	Cols    []Col
	PK      []int
	Index   []Index
	ID      uint16
	Seq     bool
	Desired bool
}

// Child is a column of Table that references a parent id, with an index
// whose first column it is.
type Child struct {
	Table uint16
	Index uint16
	Col   int
}

// Desc is the description of one schema version.
type Desc struct {
	children   map[uint16][]Child
	imageMagic string
	Tables     []Table
	Schema     int
}

// WithImageMagic returns a descriptor that reads and writes images for
// the supplied eight-byte format identifier.
func (d *Desc) WithImageMagic(magic [8]byte) *Desc {
	clone := *d
	clone.imageMagic = string(magic[:])
	return &clone
}

func (d *Desc) magic() string {
	if d.imageMagic == "" {
		return ImageMagic
	}
	return d.imageMagic
}

// Build fixes the table numbers (position) and checks the description:
// names, primary keys, references and that every reference has an index
// starting with it. Names are ASCII letters, digits and underscores, not
// starting with a digit; index names are unique across all tables, as
// in SQL databases.
//
// Backends need a table "meta" with the integer columns "id", its primary key,
// and "schema", the version of the description. Build does not ask for it.
func Build(schema int, ts []Table) (*Desc, error) {
	d := &Desc{Schema: schema, Tables: ts, children: map[uint16][]Child{}}
	if len(ts) >= imageTableLimit {
		return nil, fmt.Errorf("schema: %d %w", len(ts), errTooManyTables)
	}
	names := map[string]uint16{}
	indexes := map[string]bool{}
	for i := range ts {
		t := &ts[i]
		t.ID = uint16(i)
		if err := validateTable(t, names, indexes); err != nil {
			return nil, err
		}
	}
	if err := d.buildReferences(names); err != nil {
		return nil, err
	}
	return d, nil
}

func validateTable(t *Table, names map[string]uint16, indexes map[string]bool) error {
	if !validName(t.Name) {
		return fmt.Errorf("%w %q", errInvalidTableName, t.Name)
	}
	columns := make(map[string]bool, len(t.Cols))
	for _, c := range t.Cols {
		if !validName(c.Name) {
			return fmt.Errorf("schema: %s: %w %q", t.Name, errInvalidColumnName, c.Name)
		}
		name := strings.ToLower(c.Name)
		if columns[name] {
			return fmt.Errorf("schema: %s: %w %q", t.Name, errDuplicateColumn, c.Name)
		}
		columns[name] = true
		if c.Kind > Blob {
			return fmt.Errorf("schema: %s.%s: %w %d", t.Name, c.Name, errInvalidKind, c.Kind)
		}
	}
	for _, x := range t.Index {
		if !validName(x.Name) || indexes[x.Name] {
			return fmt.Errorf("schema: %s: index name %q %w", t.Name, x.Name, errInvalidIndexName)
		}
		indexes[x.Name] = true
	}
	if _, dup := names[t.Name]; dup {
		return fmt.Errorf("schema: table %s %w", t.Name, errDuplicateTable)
	}
	names[t.Name] = t.ID
	return validateColumns(t)
}

func validateColumns(t *Table) error {
	if len(t.PK) == 0 {
		return fmt.Errorf("schema: %s %w", t.Name, errMissingPrimaryKey)
	}
	if err := checkPositions(t, "primary key", t.PK); err != nil {
		return err
	}
	if err := validateIndexColumns(t); err != nil {
		return err
	}
	return validateKeyColumns(t)
}

// checkPositions requires cols to be distinct column positions of t.
func checkPositions(t *Table, name string, cols []int) error {
	seen := make(map[int]bool, len(cols))
	for _, c := range cols {
		if c < 0 || c >= len(t.Cols) || seen[c] {
			return fmt.Errorf("schema: %s %s: %w %d", t.Name, name, errInvalidColumn, c)
		}
		seen[c] = true
	}
	return nil
}

func validateIndexColumns(t *Table) error {
	for _, x := range t.Index {
		if len(x.Cols) == 0 {
			return fmt.Errorf("schema: %s index %s: %w", t.Name, x.Name, errMissingPrimaryKey)
		}
		if err := checkPositions(t, x.Name, x.Cols); err != nil {
			return err
		}
		if err := checkPositions(t, x.Name+" sparse", x.Sparse); err != nil {
			return err
		}
	}
	return nil
}

// validateKeyColumns checks the sequence, nullability and minimum rules
// that depend on the column positions already being valid.
func validateKeyColumns(t *Table) error {
	if t.Seq && (len(t.PK) != 1 || t.Cols[t.PK[0]].Kind != Int) {
		return fmt.Errorf("schema: %s: %w", t.Name, errInvalidSequenceKey)
	}
	for _, c := range t.PK {
		if t.Cols[c].Null {
			return fmt.Errorf("schema: %s: %w", t.Name, errNullableKey)
		}
	}
	for _, c := range t.Cols {
		if c.Min != nil && c.Kind != Int {
			return fmt.Errorf("schema: %s.%s: %w (%s)", t.Name, c.Name, errInvalidMinimum, c.Kind)
		}
	}
	return nil
}

func (d *Desc) buildReferences(names map[string]uint16) error {
	for i := range d.Tables {
		t := &d.Tables[i]
		for ci, c := range t.Cols {
			if c.Ref == "" {
				continue
			}
			p, ok := names[c.Ref]
			if !ok {
				return fmt.Errorf("schema: %s.%s %w %s", t.Name, c.Name, errUnknownReference, c.Ref)
			}
			if pt := &d.Tables[p]; len(pt.PK) != 1 || pt.Cols[pt.PK[0]].Kind != Int {
				return fmt.Errorf("schema: %s.%s references %s %w", t.Name, c.Name, c.Ref, errInvalidReferenceKey)
			}
			ix := referenceIndex(t, ci)
			if ix < 0 {
				return fmt.Errorf("schema: %s.%s %w", t.Name, c.Name, errMissingReferenceIndex)
			}
			d.children[p] = append(d.children[p], Child{Table: t.ID, Col: ci, Index: uint16(ix & math.MaxUint16)})
		}
	}
	return nil
}

// referenceIndex finds a full, ordered index that can serve reference checks.
func referenceIndex(t *Table, col int) int {
	for n := range len(t.Index) + 1 {
		idx := uint16(n & math.MaxUint16)
		if t.IndexCols(idx)[0] == col && len(t.sparse(idx)) == 0 && !t.uniqueNull(idx) {
			return n
		}
	}
	return -1
}

// validName reports whether name is a nonempty run of ASCII letters,
// digits and underscores that does not start with a digit.
func validName(name string) bool {
	for i, r := range name {
		if r != '_' && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (i == 0 || r < '0' || r > '9') {
			return false
		}
	}
	return name != ""
}

// MustBuild is Build for package-level descriptions.
func MustBuild(schema int, ts []Table) *Desc {
	d, err := Build(schema, ts)
	if err != nil {
		panic(err)
	}
	return d
}

// T returns table id.
func (d *Desc) T(id uint16) *Table { return &d.Tables[id] }

// ByName returns the table called name, nil when none.
func (d *Desc) ByName(name string) *Table {
	for i := range d.Tables {
		if d.Tables[i].Name == name {
			return &d.Tables[i]
		}
	}
	return nil
}

// Children lists the columns referencing table id.
func (d *Desc) Children(id uint16) []Child { return d.children[id] }

// Col returns the position of a column; it panics when there is none (the
// description is static).
func (t *Table) Col(name string) int {
	for i, c := range t.Cols {
		if c.Name == name {
			return i
		}
	}
	panic("schema: no column " + t.Name + "." + name)
}

// IndexID returns the number of a named index; it panics when there is
// none.
func (t *Table) IndexID(name string) uint16 {
	for i, x := range t.Index {
		if x.Name == name {
			return uint16(i + 1)
		}
	}
	panic("schema: no index " + t.Name + "." + name)
}

// IndexCols returns the columns of index n (0 = the primary key).
func (t *Table) IndexCols(n uint16) []int {
	if n == 0 {
		return t.PK
	}
	return t.Index[n-1].Cols
}

// uniqueNull reports a unique index over a nullable, non-sparse column:
// SQL backends keep it as an expression index that orders nothing.
func (t *Table) uniqueNull(n uint16) bool {
	if n == 0 || !t.Index[n-1].Unique {
		return false
	}
	x := t.Index[n-1]
	for _, c := range x.Cols {
		if t.Cols[c].Null && !slices.Contains(x.Sparse, c) {
			return true
		}
	}
	return false
}

func (t *Table) sparse(n uint16) []int {
	if n == 0 {
		return nil
	}
	return t.Index[n-1].Sparse
}

// InIndex reports whether row has an entry in index n (sparse columns).
func (t *Table) InIndex(n uint16, row []any) bool {
	for _, c := range t.sparse(n) {
		if IsZero(row[c]) {
			return false
		}
	}
	return true
}

// Key returns the primary key values of row.
func (t *Table) Key(row []any) []any {
	k := make([]any, len(t.PK))
	for i, c := range t.PK {
		k[i] = row[c]
	}
	return k
}

// IndexKey returns the values of index n followed by the primary key,
// the order Range returns rows in.
func (t *Table) IndexKey(n uint16, row []any) []any {
	cs := t.IndexCols(n)
	k := make([]any, 0, len(cs)+len(t.PK))
	for _, c := range cs {
		k = append(k, row[c])
	}
	if n != 0 {
		for _, c := range t.PK {
			k = append(k, row[c])
		}
	}
	return k
}

// Check reports whether row fits the table: column count, storage classes,
// NULLs and lower bounds (the last a [ConstraintError] of kind
// ConstraintCheck, as a SQL CHECK reports).
func (t *Table) Check(row []any) error {
	if len(row) != len(t.Cols) {
		return fmt.Errorf("schema: %s: %d %w %d columns", t.Name, len(row), errWrongColumnCount, len(t.Cols))
	}
	for i, c := range t.Cols {
		if err := t.checkCol(c, row[i]); err != nil {
			return err
		}
	}
	return nil
}

// checkCol checks one value of column c.
func (t *Table) checkCol(c Col, v any) error {
	err := checkVal(c, v)
	if errors.Is(err, errBelowMin) {
		return &ConstraintError{Err: err, Table: t.Name, Name: c.Name, Columns: []string{c.Name}, Kind: ConstraintCheck}
	}
	if err != nil {
		return fmt.Errorf("schema: %s.%s: %w", t.Name, c.Name, err)
	}
	return nil
}

// CheckKey checks primary key values.
func (t *Table) CheckKey(pk []any) error {
	if len(pk) != len(t.PK) {
		return fmt.Errorf("schema: %s: %d %w %d", t.Name, len(pk), errWrongKeyCount, len(t.PK))
	}
	for i, c := range t.PK {
		if err := t.checkCol(t.Cols[c], pk[i]); err != nil {
			return fmt.Errorf("schema: %s key: %w", t.Name, err)
		}
	}
	return nil
}

func checkVal(c Col, v any) error {
	if v == nil {
		if c.Null {
			return nil
		}
		return errNullValue
	}
	kind, ok := valueKind(v)
	if !ok || kind != c.Kind {
		return fmt.Errorf("%T in a %s %w", v, c.Kind, errWrongValueType)
	}
	if x, ok := v.(int64); ok && c.Min != nil && x < *c.Min {
		return fmt.Errorf("%w: %d below %d", errBelowMin, x, *c.Min)
	}
	return nil
}

func valueKind(v any) (Kind, bool) {
	switch v.(type) {
	case int64:
		return Int, true
	case float64:
		return Real, true
	case string:
		return Text, true
	case []byte:
		return Blob, true
	}
	return 0, false
}

// Conform converts a value a backend returned to the column's class
// (TEXT read as bytes and the like); it fails on values it cannot convert.
func Conform(c Col, v any) (any, error) {
	v = conformClass(c, v)
	return v, checkVal(c, v)
}

// conformClass converts v to the class of column c where a lossless
// conversion exists and returns it unchanged otherwise.
func conformClass(c Col, v any) any {
	switch x := v.(type) {
	case []byte:
		if c.Kind == Text {
			v = string(x)
		} else {
			v = slices.Clone(x)
		}
	case string:
		if c.Kind == Blob {
			v = []byte(x)
		}
	case int:
		v = int64(x)
	case float64:
		if c.Kind == Int && integral(x) {
			v = int64(x)
		}
	}
	return v
}

// integral reports whether x is a whole number that fits in an int64.
func integral(x float64) bool {
	return x == math.Trunc(x) && x >= -0x1p63 && x < 0x1p63
}

// IsZero reports NULL, 0, 0.0, "" and an empty blob.
func IsZero(v any) bool {
	switch x := v.(type) {
	case nil:
		return true
	case int64:
		return x == 0
	case float64:
		return x == 0
	case string:
		return x == ""
	case []byte:
		return len(x) == 0
	}
	return false
}

const (
	nullRank = iota
	numberRank
	textRank
	blobRank
	unknownRank
)

func rank(v any) int {
	switch v.(type) {
	case nil:
		return nullRank
	case int64, float64:
		return numberRank
	case string:
		return textRank
	case []byte:
		return blobRank
	}
	return unknownRank
}

// Compare orders values like SQLite: NULL, numbers, text (bytewise),
// blobs (bytewise).
func Compare(a, b any) int {
	ra, rb := rank(a), rank(b)
	if ra != rb {
		return cmp.Compare(ra, rb)
	}
	switch x := a.(type) {
	case int64:
		switch y := b.(type) {
		case int64:
			return cmp.Compare(x, y)
		case float64:
			return cmp.Compare(float64(x), y)
		}
	case float64:
		switch y := b.(type) {
		case int64:
			return cmp.Compare(x, float64(y))
		case float64:
			return cmp.Compare(x, y)
		}
	case string:
		y, _ := b.(string) // equal ranks establish the type
		return cmp.Compare(x, y)
	case []byte:
		y, _ := b.([]byte) // equal ranks establish the type
		return bytes.Compare(x, y)
	}
	return 0
}

// CompareKeys compares value lists element by element; a shorter list
// that is a prefix of the other sorts first.
func CompareKeys(a, b []any) int {
	for i := range min(len(a), len(b)) {
		if c := Compare(a[i], b[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

// InRange reports whether an index key lies within the inclusive prefix
// bounds of Range: the first len(lo) values ≥ lo and the first len(hi)
// values ≤ hi; nil bounds are open.
func InRange(key, lo, hi []any) bool {
	if len(lo) > 0 && CompareKeys(key[:min(len(lo), len(key))], lo) < 0 {
		return false
	}
	return len(hi) == 0 || CompareKeys(key[:min(len(hi), len(key))], hi) <= 0
}

// CloneRow copies a row so the caller may keep it.
func CloneRow(row []any) []any {
	out := make([]any, len(row))
	for i, v := range row {
		if b, ok := v.([]byte); ok {
			v = slices.Clone(b)
		}
		out[i] = v
	}
	return out
}
