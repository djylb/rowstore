package schema_test

import (
	"math"
	"testing"

	"github.com/djylb/rowstore/schema"
)

func TestAuditConformAlwaysValidatesNormalizedValue(t *testing.T) {
	min := int64(1)
	for _, tc := range []struct {
		name  string
		col   schema.Col
		value any
	}{
		{"null_not_null", schema.Col{Kind: schema.Int}, nil},
		{"blob_as_integer", schema.Col{Kind: schema.Int}, []byte{1}},
		{"integer_as_text", schema.Col{Kind: schema.Text}, int(1)},
		{"converted_integer_below_min", schema.Col{Kind: schema.Int, Min: &min}, float64(0)},
		{"integer_overflow", schema.Col{Kind: schema.Int}, math.Exp2(63)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := schema.Conform(tc.col, tc.value); err == nil {
				t.Fatalf("Conform(%v) accepted invalid value %v", tc.value, got)
			}
		})
	}
}

func TestAuditBuildRejectsInvalidColumnReferences(t *testing.T) {
	for _, tc := range []struct {
		name  string
		table schema.Table
	}{
		{"negative_pk", schema.Table{Name: "items", Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{-1}}},
		{"outside_pk", schema.Table{Name: "items", Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{1}}},
		{"empty_index", schema.Table{Name: "items", Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{0}, Index: []schema.Index{{Name: "items_i"}}}},
		{"outside_index", schema.Table{Name: "items", Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{0}, Index: []schema.Index{{Name: "items_i", Cols: []int{1}}}}},
		{"outside_sparse", schema.Table{Name: "items", Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{0}, Index: []schema.Index{{Name: "items_i", Cols: []int{0}, Sparse: []int{-1}}}}},
		{"duplicate_column", schema.Table{Name: "items", Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "ID", Kind: schema.Int}}, PK: []int{0}}},
		{"invalid_kind", schema.Table{Name: "items", Cols: []schema.Col{{Name: "id", Kind: schema.Kind(99)}}, PK: []int{0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("Build panicked instead of returning validation error: %v", r)
				}
			}()
			if _, err := schema.Build(1, []schema.Table{tc.table}); err == nil {
				t.Error("Build accepted invalid descriptor")
			}
		})
	}
}
