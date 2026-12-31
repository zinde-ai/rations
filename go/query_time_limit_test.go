package rations

import (
	"errors"
	"reflect"
	"regexp"
	"strconv"
	"testing"
	"time"
)

func TestTimeLimit(t *testing.T) {
	const rows = 60_000
	e := New()
	t.Cleanup(func() { _ = e.Close() })
	if err := e.CreateIndex(IndexDefinition{
		Name:     "timed",
		Prefixes: []string{"item:"},
		Fields: []IndexField{
			{Name: "title", Type: TextField},
			{Name: "price", Type: NumericField, Sortable: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < rows; start += 2_000 {
		entries := make([]HashEntry, 2_000)
		for i := range entries {
			key := strconv.Itoa(start + i)
			entries[i] = HashEntry{
				Key:    "item:" + key,
				Fields: []Field{{"title", []byte("red shoes")}, {"price", []byte(key)}},
			}
		}
		report, err := e.HashSetMany(entries)
		if err != nil || report.Written != int64(len(entries)) || len(report.Rejected) != 0 {
			t.Fatalf("load records: %+v, %v", report, err)
		}
	}

	checkTimeout := func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, ErrQueryTimeout) {
			t.Fatalf("expected ErrQueryTimeout, got %v", err)
		}
		if !regexp.MustCompile(`\b1\b`).MatchString(err.Error()) {
			t.Fatalf("expected the 1 ms limit in the error, got %v", err)
		}
	}

	t.Run("search", func(t *testing.T) {
		// Every row is returned: a top ten of these rows takes well under 1 ms.
		opts := SearchOptions{WithScores: true, SortBy: &SortKey{Field: "price"}, Limit: &Limit{Count: rows}}
		complete, err := e.Search("timed", "red", &opts)
		if err != nil || complete == nil || complete.Total != rows {
			t.Fatalf("zero limit: got %+v, %v", complete, err)
		}
		opts.Timeout = time.Second * 30
		generous, err := e.Search("timed", "red", &opts)
		if err != nil || !reflect.DeepEqual(generous, complete) {
			t.Fatalf("generous time limit changed the search reply: %v", err)
		}
		opts.Timeout = time.Nanosecond
		reply, err := e.SearchPrefix("item:", "red", &opts)
		if reply != nil {
			t.Fatal("timed-out search returned a reply")
		}
		checkTimeout(t, err)
	})

	opts := AggregateOptions{Steps: []Step{LoadAll(), SortBy(rows, SortKey{Field: "price"})}}
	t.Run("aggregation", func(t *testing.T) {
		complete, err := e.Aggregate("timed", "*", &opts)
		if err != nil || complete == nil || len(complete.Rows) != rows {
			t.Fatalf("zero time limit did not return all rows: %v", err)
		}
		timed := opts
		timed.Timeout = time.Nanosecond
		reply, err := e.AggregatePrefix("item:", "*", &timed)
		if reply != nil {
			t.Fatal("timed-out aggregation returned a reply")
		}
		checkTimeout(t, err)
	})

	t.Run("open cursor", func(t *testing.T) {
		timed := opts
		timed.Timeout = time.Nanosecond
		reply, err := e.AggregateCursor("timed", "*", 1, &timed)
		if reply != nil {
			t.Fatal("timed-out cursor opening returned a batch")
		}
		checkTimeout(t, err)
		first, err := e.AggregateCursor("timed", "*", 1, &opts)
		if err != nil || first == nil || first.ID == 0 || first.Result == nil || len(first.Result.Rows) != 1 {
			t.Fatalf("zero time limit did not open a cursor: %v", err)
		}
		if err := e.CursorDelete("timed", first.ID); err != nil {
			t.Fatal(err)
		}
	})
}
