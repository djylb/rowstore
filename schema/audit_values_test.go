package schema_test

import (
	"math"
	"testing"

	"github.com/djylb/rowstore/schema"
)

const (
	auditItems = "items"
	auditIndex = "items_i"
)

func TestAuditConformAlwaysValidatesNormalizedValue(t *testing.T) {
	t.Parallel()

	minimum := int64(1)
	for _, tc := range []struct {
		name  string
		value any
		col   schema.Col
	}{
		{"null_not_null", nil, schema.Col{Kind: schema.Int}},
		{"blob_as_integer", []byte{1}, schema.Col{Kind: schema.Int}},
		{"integer_as_text", int(1), schema.Col{Kind: schema.Text}},
		{"converted_integer_below_min", float64(0), schema.Col{Kind: schema.Int, Min: &minimum}},
		{"integer_overflow", math.Exp2(63), schema.Col{Kind: schema.Int}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got, err := schema.Conform(tc.col, tc.value); err == nil {
				t.Fatalf("Conform(%v) accepted invalid value %v", tc.value, got)
			}
		})
	}
}

func TestAuditBuildRejectsInvalidColumnReferences(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		table schema.Table
	}{
		{"negative_pk", schema.Table{Name: auditItems, Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{-1}}},
		{"outside_pk", schema.Table{Name: auditItems, Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{1}}},
		{"empty_index", schema.Table{Name: auditItems, Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{0}, Index: []schema.Index{{Name: auditIndex}}}},
		{"outside_index", schema.Table{Name: auditItems, Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{0}, Index: []schema.Index{{Name: auditIndex, Cols: []int{1}}}}},
		{"outside_sparse", schema.Table{Name: auditItems, Cols: []schema.Col{{Name: "id", Kind: schema.Int}}, PK: []int{0}, Index: []schema.Index{{Name: auditIndex, Cols: []int{0}, Sparse: []int{-1}}}}},
		{"duplicate_column", schema.Table{Name: auditItems, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "ID", Kind: schema.Int}}, PK: []int{0}}},
		{"invalid_kind", schema.Table{Name: auditItems, Cols: []schema.Col{{Name: "id", Kind: schema.Kind(99)}}, PK: []int{0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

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
