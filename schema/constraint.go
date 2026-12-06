package schema

import (
	"strconv"
	"strings"
)

// ConstraintKind classifies a violated constraint.
type ConstraintKind uint8

// Constraint kinds.
const (
	// ConstraintUnique is a unique index (or the primary key) that two
	// rows would share.
	ConstraintUnique ConstraintKind = iota + 1
	// ConstraintReference is a foreign key naming a missing row.
	ConstraintReference
	// ConstraintCheck is a column value outside its declared range.
	ConstraintCheck
)

// String returns the kind's lower-case name.
func (k ConstraintKind) String() string {
	switch k {
	case ConstraintUnique:
		return "unique"
	case ConstraintReference:
		return "reference"
	case ConstraintCheck:
		return "check"
	}
	return "ConstraintKind(" + strconv.Itoa(int(k)) + ")"
}

// A ConstraintError reports which constraint a write or an imported image
// violated. It matches [ErrConstraint] (and so [ErrNotCommitted]) with
// errors.Is; take it with errors.As. A field the backend cannot tell is
// empty: SQLite, for example, does not name the foreign key it found
// broken at commit.
type ConstraintError struct {
	// Err is the backend's own error, if any.
	Err error
	// Table is the table of the violating row.
	Table string
	// Name is the constraint: the unique index's name (empty for the
	// primary key), or the column of a reference or a check.
	Name string
	// Columns are the constrained columns, when known.
	Columns []string
	// Kind is the kind of constraint.
	Kind ConstraintKind
}

// Error describes the constraint.
func (e *ConstraintError) Error() string {
	var b strings.Builder
	b.WriteString("store backend: ")
	b.WriteString(e.Kind.String())
	b.WriteString(" constraint")
	if e.Table != "" {
		b.WriteString(" " + e.Table)
		if e.Name != "" {
			b.WriteString("." + e.Name)
		}
	}
	if len(e.Columns) > 0 {
		b.WriteString(" (" + strings.Join(e.Columns, ", ") + ")")
	}
	b.WriteString(" violated")
	if e.Err != nil {
		b.WriteString(": " + e.Err.Error())
	}
	return b.String()
}

// Unwrap returns ErrConstraint and the backend's error.
func (e *ConstraintError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrConstraint}
	}
	return []error{ErrConstraint, e.Err}
}

// IndexColumns returns the column names of index idx of t (0 = the
// primary key).
func (t *Table) IndexColumns(idx uint16) []string {
	cols := t.IndexCols(idx)
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = t.Cols[c].Name
	}
	return names
}
