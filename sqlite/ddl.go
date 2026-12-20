package sqlite

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/djylb/rowstore/schema"
)

// tableDDL is the CREATE TABLE of t under name (a rebuild creates it under
// a temporary name). A single integer key is the row ID; other keys make a
// WITHOUT ROWID table. References are deferred, so replayed rows may come
// in any order within a transaction.
func tableDDL(t *schema.Table, name string) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE " + quote(name) + "(")
	rowid := len(t.PK) == 1 && t.Cols[t.PK[0]].Kind == schema.Int
	for i, c := range t.Cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quote(c.Name) + " " + c.Kind.String())
		if rowid && t.PK[0] == i {
			b.WriteString(" PRIMARY KEY")
		} else if !c.Null {
			b.WriteString(" NOT NULL")
		}
		if c.Ref != "" {
			b.WriteString(" REFERENCES " + quote(c.Ref) + " ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED")
		}
		if c.Min != nil {
			b.WriteString(" CHECK(" + quote(c.Name) + " >= " + strconv.FormatInt(*c.Min, 10) + ")")
		}
	}
	if !rowid {
		b.WriteString(", PRIMARY KEY(" + colList(t, t.PK) + ")) WITHOUT ROWID")
	} else {
		b.WriteString(")")
	}
	return b.String()
}

func colList(t *schema.Table, cols []int) string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = quote(t.Cols[c].Name)
	}
	return strings.Join(names, ", ")
}

// sparseWhere is the partial-index condition of sparse columns.
func sparseWhere(t *schema.Table, cols []int) string {
	parts := make([]string, 0, len(cols))
	for _, c := range cols {
		col := t.Cols[c]
		name := quote(col.Name)
		switch col.Kind {
		case schema.Int, schema.Real:
			parts = append(parts, name+"<>0")
		case schema.Text:
			parts = append(parts, name+"<>''")
		default:
			parts = append(parts, "length("+name+")>0")
		}
	}
	return strings.Join(parts, " AND ") // NULL fails every comparison
}

// indexDDL is the CREATE INDEX of index i ≥ 1. A unique index that is
// not sparse on a nullable column compares NULL as a value (ifnull), as
// the memory backend does.
func indexDDL(t *schema.Table, i int) string {
	x := t.Index[i-1]
	kind := "INDEX"
	if x.Unique {
		kind = "UNIQUE INDEX"
	}
	unique := indexHasNullableKey(t, x)
	cols := make([]string, len(x.Cols))
	for j, c := range x.Cols {
		col := t.Cols[c]
		cols[j] = quote(col.Name)
		if unique && col.Null && !contains(x.Sparse, c) {
			cols[j] = fmt.Sprintf("(%s IS NOT NULL), ifnull(%s, %s)", cols[j], cols[j], zeroLit(col.Kind))
		}
	}
	q := fmt.Sprintf("CREATE %s %s ON %s(%s)", kind, quote(x.Name), quote(t.Name), strings.Join(cols, ", "))
	if len(x.Sparse) > 0 {
		q += " WHERE " + sparseWhere(t, x.Sparse)
	}
	return q
}

// quote is the SQL identifier of a name; schema.Build admits only names
// of letters, digits and underscores, so no escaping is needed.
func quote(name string) string { return `"` + name + `"` }

func zeroLit(k schema.Kind) string {
	switch k {
	case schema.Text:
		return "''"
	case schema.Blob:
		return "x''"
	case schema.Int, schema.Real:
		return "0"
	}
	return "0"
}

func contains(s []int, v int) bool {
	return slices.Contains(s, v)
}

// ddl is the schema of d: tables then their indexes.
func ddl(d *schema.Desc) []string {
	var out []string
	for i := range d.Tables {
		t := d.T(uint16(i))
		out = append(out, tableDDL(t, t.Name))
		for j := range t.Index {
			out = append(out, indexDDL(t, j+1))
		}
	}
	return out
}

// statements of one table, generated from its description.
type tableSQL struct {
	get, put, del string
}

func tableStatements(t *schema.Table) tableSQL {
	where := make([]string, len(t.PK))
	for i, c := range t.PK {
		where[i] = quote(t.Cols[c].Name) + "=?"
	}
	w := strings.Join(where, " AND ")
	all := colList(t, allCols(t))
	var set []string
	for i, c := range t.Cols {
		if !contains(t.PK, i) {
			set = append(set, quote(c.Name)+"=excluded."+quote(c.Name))
		}
	}
	conflict := "DO NOTHING"
	if len(set) > 0 {
		conflict = "DO UPDATE SET " + strings.Join(set, ", ")
	}
	name := quote(t.Name)
	return tableSQL{
		get: "SELECT " + all + " FROM " + name + " WHERE " + w,
		put: "INSERT INTO " + name + "(" + all + ") VALUES(?" + strings.Repeat(", ?", len(t.Cols)-1) + ") ON CONFLICT(" +
			colList(t, t.PK) + ") " + conflict,
		del: "DELETE FROM " + name + " WHERE " + w,
	}
}

func allCols(t *schema.Table) []int {
	out := make([]int, len(t.Cols))
	for i := range out {
		out[i] = i
	}
	return out
}

// rangeSQL is the query of Range on index idx with eq leading columns
// fixed by equality, nlo/nhi bound columns and the order; LIMIT is the
// last parameter.
func rangeSQL(t *schema.Table, idx uint16, eq, nlo, nhi int, desc bool) string {
	cols := t.IndexCols(idx)
	var where []string
	for i := range eq {
		where = append(where, quote(t.Cols[cols[i]].Name)+"=?")
	}
	bound := func(n int, op string) {
		if n <= eq {
			return
		}
		if n-eq == 1 {
			where = append(where, quote(t.Cols[cols[eq]].Name)+op+"?")
			return
		}
		where = append(where, "("+colList(t, cols[eq:n])+")"+op+"("+strings.TrimSuffix(strings.Repeat("?, ", n-eq), ", ")+")")
	}
	bound(nlo, ">=")
	bound(nhi, "<=")
	if idx != 0 {
		if sp := t.Index[idx-1].Sparse; len(sp) > 0 {
			where = append(where, sparseWhere(t, sp))
		}
	}

	q := "SELECT " + colList(t, allCols(t)) + " FROM " + quote(t.Name)
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	return q + " ORDER BY " + rangeOrder(t, cols, desc) + " LIMIT ?"
}

func rangeOrder(t *schema.Table, cols []int, desc bool) string {
	order := append([]int(nil), cols...)
	for _, c := range t.PK {
		if !contains(order, c) {
			order = append(order, c)
		}
	}
	dir := ""
	if desc {
		dir = " DESC"
	}
	ob := make([]string, len(order))
	for i, c := range order {
		ob[i] = quote(t.Cols[c].Name) + dir
	}
	return strings.Join(ob, ", ")
}
