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

func (k Kind) String() string { return [...]string{"INTEGER", "REAL", "TEXT", "BLOB"}[k] }

// Col is one column. Ref names the parent table whose id the column holds;
// deleting the parent deletes the row (the engine writes that cascade, a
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
// Index[i-1]. Seq marks tables whose id the engine issues. Desired marks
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
func Build(schema int, ts []Table) (*Desc, error) {
	d := &Desc{Schema: schema, Tables: ts, children: map[uint16][]Child{}}
	if len(ts) >= 127 {
		return nil, fmt.Errorf("schema: %d tables (image end marker needs < 127)", len(ts))
	}
	names := map[string]uint16{}
	indexes := map[string]bool{}
	for i := range ts {
		t := &ts[i]
		t.ID = uint16(i)
		if !validName(t.Name) {
			return nil, fmt.Errorf("schema: table name %q", t.Name)
		}
		for _, c := range t.Cols {
			if !validName(c.Name) {
				return nil, fmt.Errorf("schema: %s: column name %q", t.Name, c.Name)
			}
		}
		for _, x := range t.Index {
			if !validName(x.Name) || indexes[x.Name] {
				return nil, fmt.Errorf("schema: %s: index name %q is invalid or not unique", t.Name, x.Name)
			}
			indexes[x.Name] = true
		}
		if _, dup := names[t.Name]; dup {
			return nil, fmt.Errorf("schema: table %s twice", t.Name)
		}
		names[t.Name] = t.ID
		if len(t.PK) == 0 {
			return nil, fmt.Errorf("schema: %s has no primary key", t.Name)
		}
		if t.Seq && (len(t.PK) != 1 || t.Cols[t.PK[0]].Kind != Int) {
			return nil, fmt.Errorf("schema: %s: Seq needs an integer id key", t.Name)
		}
		for _, c := range t.PK {
			if t.Cols[c].Null {
				return nil, fmt.Errorf("schema: %s: nullable key column", t.Name)
			}
		}
		for _, c := range t.Cols {
			if c.Min != nil && c.Kind != Int {
				return nil, fmt.Errorf("schema: %s.%s: Min on a %s column", t.Name, c.Name, c.Kind)
			}
		}
	}
	for i := range ts {
		t := &ts[i]
		for ci, c := range t.Cols {
			if c.Ref == "" {
				continue
			}
			p, ok := names[c.Ref]
			if !ok {
				return nil, fmt.Errorf("schema: %s.%s references %s", t.Name, c.Name, c.Ref)
			}
			if pt := &ts[p]; len(pt.PK) != 1 || pt.Cols[pt.PK[0]].Kind != Int {
				return nil, fmt.Errorf("schema: %s.%s references %s without an id key", t.Name, c.Name, c.Ref)
			}
			ix := -1 // a full, ordered index: a partial one cannot serve a backend's reference check
			for n := range len(t.Index) + 1 {
				if t.IndexCols(uint16(n))[0] == ci && len(t.sparse(uint16(n))) == 0 && !t.uniqueNull(uint16(n)) {
					ix = n
					break
				}
			}
			if ix < 0 {
				return nil, fmt.Errorf("schema: %s.%s has no index", t.Name, c.Name)
			}
			d.children[p] = append(d.children[p], Child{Table: t.ID, Col: ci, Index: uint16(ix)})
		}
	}
	return d, nil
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
// NULLs and lower bounds (the last wrap ErrConstraint, as a SQL CHECK
// does).
func (t *Table) Check(row []any) error {
	if len(row) != len(t.Cols) {
		return fmt.Errorf("schema: %s: %d values for %d columns", t.Name, len(row), len(t.Cols))
	}
	for i, c := range t.Cols {
		if err := checkVal(c, row[i]); err != nil {
			return fmt.Errorf("schema: %s.%s: %w", t.Name, c.Name, err)
		}
	}
	return nil
}

// CheckKey checks primary key values.
func (t *Table) CheckKey(pk []any) error {
	if len(pk) != len(t.PK) {
		return fmt.Errorf("schema: %s: %d key values for %d", t.Name, len(pk), len(t.PK))
	}
	for i, c := range t.PK {
		if err := checkVal(t.Cols[c], pk[i]); err != nil {
			return fmt.Errorf("schema: %s key: %w", t.Name, err)
		}
	}
	return nil
}

func checkVal(c Col, v any) error {
	switch x := v.(type) {
	case nil:
		if !c.Null {
			return errors.New("NULL in a NOT NULL column")
		}
		return nil
	case int64:
		if c.Kind == Int {
			if c.Min != nil && x < *c.Min {
				return fmt.Errorf("%w: %d below %d", ErrConstraint, x, *c.Min)
			}
			return nil
		}
	case float64:
		if c.Kind == Real {
			return nil
		}
	case string:
		if c.Kind == Text {
			return nil
		}
	case []byte:
		if c.Kind == Blob {
			return nil
		}
	}
	return fmt.Errorf("%T in a %s column", v, c.Kind)
}

// Conform converts a value a backend returned to the column's class
// (TEXT read as bytes and the like); it fails on values it cannot convert.
func Conform(c Col, v any) (any, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case []byte:
		if c.Kind == Text {
			return string(x), nil
		}
		return slices.Clone(x), nil
	case string:
		if c.Kind == Blob {
			return []byte(x), nil
		}
	case int:
		return int64(x), nil
	case float64:
		if c.Kind == Int && x == math.Trunc(x) {
			return int64(x), nil
		}
	}
	return v, checkVal(c, v)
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

func rank(v any) int {
	switch v.(type) {
	case nil:
		return 0
	case int64, float64:
		return 1
	case string:
		return 2
	case []byte:
		return 3
	}
	return 4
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
		return cmp.Compare(x, b.(string))
	case []byte:
		return bytes.Compare(x, b.([]byte))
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
