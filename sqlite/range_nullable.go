package sqlite

import (
	"strings"

	"github.com/djylb/rowstore/schema"
)

// Ordinary SQL comparisons do not order NULL as schema.Compare does. Keep
// the simple indexed query for non-nullable bounds and expand only the
// bounds that can involve NULL. Sparse columns already exclude NULL.
func nullableBounds(t *schema.Table, idx uint16, lo, hi []any) bool {
	cols := t.IndexCols(idx)
	for _, bound := range [][]any{lo, hi} {
		for i, v := range bound {
			if v == nil || t.Cols[cols[i]].Null && (idx == 0 || !contains(t.Index[idx-1].Sparse, cols[i])) {
				return true
			}
		}
	}
	return false
}

func nullableRangeSQL(t *schema.Table, idx uint16, lo, hi []any, desc bool, limit int) (string, []any) {
	cols := t.IndexCols(idx)
	var where []string
	var args []any
	for i, bound := range [][]any{lo, hi} {
		if len(bound) == 0 {
			continue
		}
		q, values := nullableBound(t, cols, bound, i == 0)
		where = append(where, "("+q+")")
		args = append(args, values...)
	}
	if idx != 0 && len(t.Index[idx-1].Sparse) > 0 {
		where = append(where, sparseWhere(t, t.Index[idx-1].Sparse))
	}
	q := "SELECT " + colList(t, allCols(t)) + " FROM " + quote(t.Name)
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	q += " ORDER BY " + rangeOrder(t, cols, desc) + " LIMIT ?"
	if limit <= 0 {
		limit = -1
	}
	return q, append(args, int64(limit))
}

// A strict difference at a position wins; equality advances to the next
// position. IS supplies NULL-safe equality and NULL sorts before values.
func nullableBound(t *schema.Table, cols []int, bound []any, lower bool) (string, []any) {
	var q string
	var args []any
	for i := len(bound) - 1; i >= 0; i-- {
		col, value := quote(t.Cols[cols[i]].Name), bound[i]
		if i == len(bound)-1 {
			switch {
			case lower && value == nil:
				q = "1"
			case value == nil:
				q = col + " IS NULL"
			case lower:
				q, args = col+">=?", []any{value}
			default:
				q, args = "("+col+" IS NULL OR "+col+"<=?)", []any{value}
			}
			continue
		}
		strict := "0"
		var prefix []any
		switch {
		case lower && value == nil:
			strict = col + " IS NOT NULL"
		case value == nil:
			// No value sorts before NULL.
		case lower:
			strict, prefix = col+">?", []any{value}
		default:
			strict, prefix = "("+col+" IS NULL OR "+col+"<?)", []any{value}
		}
		q = "(" + strict + " OR (" + col + " IS ? AND " + q + "))"
		prefix = append(prefix, value)
		args = append(prefix, args...)
	}
	return q, args
}
