package rations

import (
	"fmt"
	"io"
	"slices"
	"testing"
)

const missingStock = "Could not find the value for a parameter name, consider using exists() if applicable for stock"

// gaps is an engine with the index "ix" over six documents by price; the fourth has no stock.
func gaps(t *testing.T) *Engine {
	t.Helper()
	e := New()
	t.Cleanup(func() { _ = e.Close() })
	if err := e.CreateIndex(IndexDefinition{Name: "ix", Prefixes: []string{"d:"}, Fields: []IndexField{
		{Name: "price", Type: NumericField, Sortable: true},
		{Name: "stock", Type: NumericField, Sortable: true},
	}}); err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		fields := []Field{{"price", []byte(fmt.Sprint(i))}}
		if i != 3 {
			fields = append(fields, Field{"stock", []byte("10")})
		}
		if _, err := e.HashSet(fmt.Sprintf("d:%d", i), fields...); err != nil {
			t.Fatal(err)
		}
	}
	return e
}

func sortedThen(steps ...Step) *AggregateOptions {
	return &AggregateOptions{Steps: append([]Step{SortBy(0, Asc("price"))}, steps...)}
}

// A document without a field that a step reads ends the rows, and the result says so.
func TestMissingFieldWarnings(t *testing.T) {
	e := gaps(t)
	why := []string{missingStock}
	reads := sortedThen(Apply("@stock * 2", "double"))
	guarded := sortedThen(Filter("exists(@stock) && @stock > 1"))
	for _, c := range []struct {
		name, query string
		opts        *AggregateOptions
		rows        int
		warnings    []string
	}{
		{"rows before it", "*", reads, 3, why},
		{"no row before it", "@price:[3 3]", reads, 0, why},
		{"guarded", "*", guarded, 5, nil},
	} {
		got, err := e.Aggregate("ix", c.query, c.opts)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		// The name of the index comes before the warnings in the reply: both have to be right.
		if len(got.Rows) != c.rows || !slices.Equal(got.Warnings, c.warnings) || got.Index != "ix" {
			t.Errorf("%s: %+v", c.name, got)
		}
	}
	// Three rows fill the first batch; the last is empty and has the warning.
	first, err := e.AggregateCursor("ix", "*", 3, reads)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == 0 || len(first.Result.Rows) != 3 || len(first.Result.Warnings) != 0 {
		t.Fatalf("first batch: %+v", first.Result)
	}
	last, err := e.CursorRead("ix", first.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if last.ID != 0 || len(last.Result.Rows) != 0 || !slices.Equal(last.Result.Warnings, why) {
		t.Fatalf("last batch: %+v", last.Result)
	}
	only, err := e.AggregateCursor("ix", "@price:[3 3]", 3, reads)
	if err != nil {
		t.Fatal(err)
	}
	if only.ID != 0 || !slices.Equal(only.Result.Warnings, why) {
		t.Fatalf("the first batch is the last: %+v", only.Result)
	}
	// The reader of batches ends with io.EOF after the empty last batch, not with an error.
	cur, err := e.OpenCursor("ix", "*", 3, reads)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for {
		batch, err := cur.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		rows += len(batch)
	}
	if rows != 3 {
		t.Fatalf("the reader gave %d rows", rows)
	}
}
