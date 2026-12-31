package client_test

import (
	"context"
	"fmt"
	"io"
	"slices"
	"testing"

	"github.com/zinde-ai/rations/go/client"
)

const missingStock = "Could not find the value for a parameter name, consider using exists() if applicable for stock"

// A document without a field that a step reads ends the rows, and the result says so.
func TestMissingFieldWarnings(t *testing.T) {
	ctx := context.Background()
	c := connect(t, startPartitions(t, 3).target())
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{Name: "ix", Prefixes: []string{"d:"}, Fields: []client.IndexField{
		{Name: "price", Type: client.NumericField, Sortable: true},
		{Name: "stock", Type: client.NumericField, Sortable: true},
	}}))
	// Six documents by price; the fourth has no stock.
	for i := range 6 {
		fields := []client.Field{{Name: "price", Value: []byte(fmt.Sprint(i))}}
		if i != 3 {
			fields = append(fields, client.Field{Name: "stock", Value: []byte("10")})
		}
		must(c.HashSet(ctx, fmt.Sprintf("d:%d", i), fields...))
	}
	sortedThen := func(step client.Step) *client.AggregateOptions {
		return &client.AggregateOptions{Steps: []client.Step{client.SortBy(0, client.Asc("price")), step}}
	}
	why := []string{missingStock}
	reads := sortedThen(client.Apply("@stock * 2", "double"))
	guarded := sortedThen(client.Filter("exists(@stock) && @stock > 1"))
	for _, tc := range []struct {
		name, query string
		opts        *client.AggregateOptions
		rows        int
		warnings    []string
	}{
		{"rows before it", "*", reads, 3, why},
		{"no row before it", "@price:[3 3]", reads, 0, why},
		{"guarded", "*", guarded, 5, nil},
	} {
		got, err := c.Aggregate(ctx, "ix", tc.query, tc.opts)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if len(got.Rows) != tc.rows || !slices.Equal(got.Warnings, tc.warnings) {
			t.Errorf("%s: %+v", tc.name, got)
		}
	}
	// Three rows fill the first batch; the last is empty and has the warning.
	first := must(c.AggregateCursor(ctx, "ix", "*", 3, reads))
	if first.ID == 0 || len(first.Result.Rows) != 3 || len(first.Result.Warnings) != 0 {
		t.Fatalf("first batch: %+v", first.Result)
	}
	last := must(c.CursorRead(ctx, "ix", first.ID, 0))
	if last.ID != 0 || len(last.Result.Rows) != 0 || !slices.Equal(last.Result.Warnings, why) {
		t.Fatalf("last batch: %+v", last.Result)
	}
	only := must(c.AggregateCursor(ctx, "ix", "@price:[3 3]", 3, reads))
	if only.ID != 0 || !slices.Equal(only.Result.Warnings, why) {
		t.Fatalf("the first batch is the last: %+v", only.Result)
	}
	// The reader of batches ends with io.EOF after the empty last batch, not with an error.
	cur := must(c.OpenCursor(ctx, "ix", "*", 3, reads))
	rows := 0
	for {
		batch, err := cur.Next(ctx)
		if err == io.EOF {
			break
		}
		ok(t, err)
		rows += len(batch)
	}
	if rows != 3 {
		t.Fatalf("the reader gave %d rows", rows)
	}
}
