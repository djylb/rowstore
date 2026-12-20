package memory_test

import (
	"math"
	"testing"

	"github.com/djylb/rowstore/schema"
)

func TestAuditRealZeroHasOnePrimaryKey(t *testing.T) {
	t.Parallel()

	d := schema.MustBuild(1, []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int}}},
		{Name: "items", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Real}, {Name: "value", Kind: schema.Text}}},
	})
	b := auditOpened(t, d)
	w := auditBegin(t, b)
	defer w.Rollback()
	if err := w.Put(1, []any{math.Copysign(0, -1), "first"}); err != nil {
		t.Fatal(err)
	}
	if row, err := w.Get(1, []any{float64(0)}); err != nil || row == nil {
		t.Errorf("equivalent key could not read row: %v, %v", row, err)
	}
	if err := w.Put(1, []any{float64(0), "second"}); err != nil {
		t.Fatal(err)
	}
	count := 0
	if err := w.Range(1, 0, nil, nil, false, 0, func([]any) bool { count++; return true }); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Errorf("negative and positive zero created %d distinct rows", count)
	}
}
