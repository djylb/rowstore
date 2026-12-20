package sqlite

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/djylb/rowstore/schema"
)

var (
	errNotOpen             = errors.New("sqlite: backend not open")
	errForeignReader       = errors.New("sqlite: reader is not a sqlite transaction")
	errUnexpectedQueryPlan = errors.New("unexpected query plan")
)

// CheckPlans asks SQLite for the query plan of every statement the
// backend generates for the open descriptor: key reads, writes and
// deletes, and Range with equality, lower-bound and prefix bounds on each
// index. It reports each statement whose plan scans (SCAN), builds an
// automatic index or sorts in a temporary B-tree. Unique indexes over
// nullable, non-sparse columns order by an expression and serve
// uniqueness only, so their ranges are skipped. Cascaded deletes do not
// appear in query plans. Use it in tests to catch descriptors whose
// indexes do not cover their reads; do not call it concurrently with
// Close.
func (b *Backend) CheckPlans(ctx context.Context) error {
	if b.rdb == nil {
		return errNotOpen
	}
	var errs []error
	check := func(name, q string) {
		if err := b.checkPlan(ctx, q); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	for i := range b.d.Tables {
		t := &b.d.Tables[i]
		s := tableStatements(t)
		check(t.Name+" get", s.get)
		check(t.Name+" put", s.put)
		check(t.Name+" delete", s.del)
		for idx := range uint16((len(t.Index) + 1) & math.MaxUint16) {
			if uniqueNull(t, idx) {
				continue
			}
			n := len(t.IndexCols(idx))
			check(fmt.Sprintf("%s range %d eq", t.Name, idx), rangeSQL(t, idx, 1, 1, 1, false))
			check(fmt.Sprintf("%s range %d lo", t.Name, idx), rangeSQL(t, idx, 0, 1, 0, true))
			check(fmt.Sprintf("%s range %d prefix", t.Name, idx), rangeSQL(t, idx, n-1, n, n, true))
			if n > 1 {
				check(fmt.Sprintf("%s range %d row value", t.Name, idx), rangeSQL(t, idx, 0, n, n, false))
			}
		}
	}
	return errors.Join(errs...)
}

func (b *Backend) checkPlan(ctx context.Context, q string) (err error) {
	rows, err := b.rdb.QueryContext(ctx, "EXPLAIN QUERY PLAN "+q, make([]any, strings.Count(q, "?"))...)
	if err != nil {
		return fmt.Errorf("sqlite: query database: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var id, parent, aux int
		var detail string
		if err := rows.Scan(&id, &parent, &aux, &detail); err != nil {
			return fmt.Errorf("sqlite: scan row: %w", err)
		}
		if strings.HasPrefix(detail, "SCAN") || strings.Contains(detail, "AUTOMATIC") || strings.Contains(detail, "TEMP B-TREE") {
			return fmt.Errorf("%w: %s in %s", errUnexpectedQueryPlan, detail, q)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("sqlite: iterate query plan: %w", err)
	}
	return nil
}

// uniqueNull reports a unique index over a nullable, non-sparse column:
// indexDDL keeps it as an expression index that orders nothing.
func uniqueNull(t *schema.Table, idx uint16) bool {
	if idx == 0 {
		return false
	}
	return indexHasNullableKey(t, t.Index[idx-1])
}

func indexHasNullableKey(t *schema.Table, x schema.Index) bool {
	if !x.Unique {
		return false
	}
	for _, c := range x.Cols {
		if t.Cols[c].Null && !contains(x.Sparse, c) {
			return true
		}
	}
	return false
}
