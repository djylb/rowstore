package sqlite

import (
	"slices"
	"strings"

	"github.com/djylb/rowstore/schema"
)

// Extended result codes of SQLITE_CONSTRAINT.
const (
	codeConstraintCheck      = codeConstraint | 1<<8
	codeConstraintForeignKey = codeConstraint | 3<<8
	codeConstraintNotNull    = codeConstraint | 5<<8
	codeConstraintPrimaryKey = codeConstraint | 6<<8
	codeConstraintUnique     = codeConstraint | 8<<8
)

// constraintError turns a SQLITE_CONSTRAINT error into a
// schema.ConstraintError. SQLite names the violated columns in its
// message ("UNIQUE constraint failed: t.a, t.b", "NOT NULL constraint
// failed: t.a"), or an expression index by name ("index 'x'"); d, if not
// nil, maps the columns to the index they make up. A broken foreign key
// is not named.
func constraintError(d *schema.Desc, code int, err error) error {
	e := &schema.ConstraintError{Err: err, Kind: schema.ConstraintCheck}
	switch code {
	case codeConstraintUnique, codeConstraintPrimaryKey:
		e.Kind = schema.ConstraintUnique
	case codeConstraintForeignKey:
		e.Kind = schema.ConstraintReference
		return e
	case codeConstraintCheck, codeConstraintNotNull:
	}
	_, detail, ok := strings.CutLast(err.Error(), "constraint failed: ")
	if !ok {
		return e
	}
	if i := strings.LastIndex(detail, " ("); i >= 0 {
		detail = detail[:i] // the driver's "(code)" suffix
	}
	parseDetail(e, detail)
	nameIndex(d, e)
	return e
}

// parseDetail reads the index or the columns the message names.
func parseDetail(e *schema.ConstraintError, detail string) {
	if name, ok := strings.CutPrefix(detail, "index '"); ok {
		e.Name = strings.TrimSuffix(name, "'")
		return
	}
	for col := range strings.SplitSeq(detail, ", ") {
		table, column, ok := strings.Cut(col, ".")
		if !ok {
			continue
		}
		e.Table = table
		e.Columns = append(e.Columns, column)
	}
	if e.Kind == schema.ConstraintCheck && len(e.Columns) == 1 {
		e.Name = e.Columns[0]
	}
}

// nameIndex completes a unique constraint from the descriptor: the index
// of e.Table over e.Columns, or the table and columns of index e.Name.
func nameIndex(d *schema.Desc, e *schema.ConstraintError) {
	if d == nil || e.Kind != schema.ConstraintUnique {
		return
	}
	for i := range d.Tables {
		t := &d.Tables[i]
		for idx := uint16(0); int(idx) <= len(t.Index); idx++ {
			if matchIndex(t, idx, e) {
				e.Table, e.Name, e.Columns = t.Name, indexName(t, idx), t.IndexColumns(idx)
				return
			}
		}
	}
}

// matchIndex reports whether index idx of t is the one e names, by name
// or by table and columns.
func matchIndex(t *schema.Table, idx uint16, e *schema.ConstraintError) bool {
	if e.Name != "" {
		return idx > 0 && indexName(t, idx) == e.Name
	}
	return t.Name == e.Table && slices.Equal(t.IndexColumns(idx), e.Columns)
}

// indexName is the name of index idx of t; the primary key's is empty.
func indexName(t *schema.Table, idx uint16) string {
	if idx == 0 {
		return ""
	}
	return t.Index[idx-1].Name
}
