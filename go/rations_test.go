package rations

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
)

func shop(t *testing.T) *Engine {
	t.Helper()
	e := New()
	t.Cleanup(func() { _ = e.Close() })
	if err := e.CreateIndex(IndexDefinition{
		Name:     "shop",
		Prefixes: []string{"item:"},
		Fields: []IndexField{
			{Name: "title", Type: TextField},
			{Name: "cat", Type: TagField},
			{Name: "price", Type: NumericField, Sortable: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	for i, item := range []struct{ title, cat, price string }{
		{"red shoes", "shoes", "30"}, {"blue shoes", "shoes", "20"}, {"red hat", "hats", "10"},
	} {
		_, err := e.HashSet(fmt.Sprintf("item:%d", i+1),
			Field{"title", []byte(item.title)}, Field{"cat", []byte(item.cat)}, Field{"price", []byte(item.price)})
		if err != nil {
			t.Fatal(err)
		}
	}
	return e
}

func keysOf(r *SearchResult) []string {
	var keys []string
	for _, d := range r.Documents {
		keys = append(keys, d.Key)
	}
	return keys
}

func TestSearch(t *testing.T) {
	e := shop(t)
	got, err := e.Search("shop", "@cat:{shoes}", &SearchOptions{
		SortBy:       &SortKey{Field: "price"},
		Limit:        &Limit{Offset: 0, Count: 10},
		Return:       []ReturnField{{Name: "price"}},
		WithSortKeys: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Total != 2 || len(got.Documents) != 2 || got.Documents[0].Key != "item:2" {
		t.Fatalf("unexpected result: %+v", got)
	}
	doc := got.Documents[0]
	if doc.SortKind != SortKeyNumber || doc.SortNumber != 20 {
		t.Fatalf("sort key: %+v", doc)
	}
	if v, ok := doc.Field("price"); len(doc.Fields) != 1 || !ok || string(v) != "20" {
		t.Fatalf("fields: %+v", doc.Fields)
	}
	if _, ok := doc.Field("title"); ok {
		t.Fatal("a field that was not returned is shown")
	}

	// Without options: every field of every match, no score, no sort key.
	plain, err := e.Search("shop", "red", nil)
	if err != nil || plain.Total != 2 || len(plain.Documents) != 2 {
		t.Fatalf("plain search: %+v %v", plain, err)
	}
	if d := plain.Documents[0]; d.HasScore || d.SortKind != SortKeyNone || len(d.Fields) != 3 {
		t.Fatalf("plain document: %+v", d)
	}

	// Keys only, with scores.
	scored, err := e.Search("shop", "red", &SearchOptions{NoContent: true, WithScores: true})
	if err != nil || scored.Total != 2 || !scored.Documents[0].HasScore || scored.Documents[0].Score <= 0 ||
		len(scored.Documents[0].Fields) != 0 {
		t.Fatalf("scored search: %+v %v", scored, err)
	}

	// A return field under another name.
	named, err := e.Search("shop", "@cat:{hats}", &SearchOptions{Return: []ReturnField{{Name: "price", Alias: "cost"}}})
	if err != nil || len(named.Documents) != 1 {
		t.Fatalf("return as: %+v %v", named, err)
	}
	if v, ok := named.Documents[0].Field("cost"); !ok || string(v) != "10" {
		t.Fatalf("return as: %+v", named.Documents[0].Fields)
	}
}

func TestSearchOptions(t *testing.T) {
	e := shop(t)
	search := func(query string, o *SearchOptions) *SearchResult {
		t.Helper()
		got, err := e.Search("shop", query, o)
		if err != nil {
			t.Fatalf("%q: %v", query, err)
		}
		return got
	}

	// Sort, descending, and a page of it.
	page := search("*", &SearchOptions{SortBy: &SortKey{Field: "price", Desc: true}, Limit: &Limit{Offset: 1, Count: 1}, NoContent: true})
	if page.Total != 3 || fmt.Sprint(keysOf(page)) != "[item:2]" {
		t.Fatalf("sorted page: %+v", page)
	}
	desc := search("*", &SearchOptions{SortBy: func() *SortKey { k := Desc("price"); return &k }(), NoContent: true})
	asc := search("*", &SearchOptions{SortBy: func() *SortKey { k := Asc("price"); return &k }(), NoContent: true})
	if fmt.Sprint(keysOf(desc)) != "[item:1 item:2 item:3]" || fmt.Sprint(keysOf(asc)) != "[item:3 item:2 item:1]" {
		t.Fatalf("desc %v asc %v", keysOf(desc), keysOf(asc))
	}

	// Sort keys: a number for a numeric field.
	keyed := search("*", &SearchOptions{SortBy: &SortKey{Field: "price"}, WithSortKeys: true, NoContent: true})
	if d := keyed.Documents[2]; d.SortKind != SortKeyNumber || d.SortNumber != 30 {
		t.Fatalf("sort key: %+v", d)
	}

	// Explain: the scores come with an account of them.
	explained := search("red", &SearchOptions{ExplainScore: true, NoContent: true})
	if d := explained.Documents[0]; !d.HasScore || d.Explanation == nil || d.Explanation.Text == "" {
		t.Fatalf("explanation: %+v", d)
	}
	if search("red", &SearchOptions{NoContent: true}).Documents[0].Explanation != nil {
		t.Fatal("an explanation nobody asked for")
	}
	if got := search("red", &SearchOptions{NoContent: true, WithScores: true, Scorer: "BM25STD"}); !got.Documents[0].HasScore {
		t.Fatalf("scorer: %+v", got)
	}

	// In fields and in keys.
	if got := search("red", &SearchOptions{InFields: []string{"title"}, NoContent: true}); got.Total != 2 {
		t.Fatalf("in fields: %+v", got)
	}
	if got := search("shoes", &SearchOptions{InFields: []string{"cat"}, NoContent: true}); got.Total != 0 {
		t.Fatalf("in fields on a tag: %+v", got)
	}
	if got := search("red", &SearchOptions{InKeys: []string{"item:3", "item:2"}, NoContent: true}); fmt.Sprint(keysOf(got)) != "[item:3]" {
		t.Fatalf("in keys: %+v", got)
	}

	// Numeric filters: inclusive, exclusive and unbounded.
	filtered := func(f NumericFilter) string {
		got := search("*", &SearchOptions{Filters: []NumericFilter{f}, SortBy: &SortKey{Field: "price"}, NoContent: true})
		return fmt.Sprint(keysOf(got))
	}
	if got := filtered(NumericFilter{Field: "price", Min: "10", Max: "20"}); got != "[item:3 item:2]" {
		t.Fatalf("inclusive: %s", got)
	}
	if got := filtered(NumericFilter{Field: "price", Min: "(10", Max: "+inf"}); got != "[item:2 item:1]" {
		t.Fatalf("exclusive: %s", got)
	}
	if got := filtered(NumericFilter{Field: "price", Min: "-inf", Max: "(30"}); got != "[item:3 item:2]" {
		t.Fatalf("exclusive max: %s", got)
	}
	if got := filtered(NumericFilter{Field: "price"}); got != "[item:3 item:2 item:1]" {
		t.Fatalf("no bounds: %s", got)
	}

	// Params and dialect.
	byParam := search("@price:[$lo $hi]", &SearchOptions{
		Params: map[string][]byte{"lo": []byte("15"), "hi": []byte("35")}, Dialect: 2, NoContent: true,
	})
	if byParam.Total != 2 {
		t.Fatalf("params: %+v", byParam)
	}

	// Verbatim: no stemming, so "shoe" finds no "shoes".
	if got := search("shoe", &SearchOptions{NoContent: true}); got.Total != 2 {
		t.Fatalf("stemmed: %+v", got)
	}
	if got := search("shoe", &SearchOptions{NoContent: true, Verbatim: true}); got.Total != 0 {
		t.Fatalf("verbatim: %+v", got)
	}

	// Language and timeout are accepted.
	if got := search("red", &SearchOptions{Language: "english", Timeout: 30 * time.Second, NoContent: true}); got.Total != 2 {
		t.Fatalf("language and timeout: %+v", got)
	}
}

func TestSearchPhrases(t *testing.T) {
	e := New()
	t.Cleanup(func() { _ = e.Close() })
	if err := e.CreateIndex(IndexDefinition{Name: "docs", Prefixes: []string{"d:"},
		Fields: []IndexField{{Name: "body", Type: TextField}}}); err != nil {
		t.Fatal(err)
	}
	for key, body := range map[string]string{
		"d:1": "the quick brown fox jumps over the lazy dog and then runs far away from the farm",
		"d:2": "quick red fox",
		"d:3": "fox quick",
	} {
		if _, err := e.HashSet(key, Field{"body", []byte(body)}); err != nil {
			t.Fatal(err)
		}
	}
	total := func(query string, o *SearchOptions) uint64 {
		t.Helper()
		got, err := e.Search("docs", query, o)
		if err != nil {
			t.Fatalf("%q: %v", query, err)
		}
		return got.Total
	}
	// Slop and in order.
	if n := total(`quick fox`, &SearchOptions{Slop: new(int), NoContent: true}); n != 1 {
		t.Fatalf("slop 0: %d", n)
	}
	two := 2
	if n := total(`quick fox`, &SearchOptions{Slop: &two, NoContent: true}); n != 3 {
		t.Fatalf("slop 2: %d", n)
	}
	if n := total(`quick fox`, &SearchOptions{Slop: &two, InOrder: true, NoContent: true}); n != 2 {
		t.Fatalf("slop 2 in order: %d", n)
	}

	// Summarize and highlight.
	got, err := e.Search("docs", "lazy", &SearchOptions{
		Limit:     &Limit{Offset: 0, Count: 1},
		Summarize: &Summarize{Fields: []string{"body"}, Frags: 1, Len: 5, Separator: "~"},
		Highlight: &Highlight{Fields: []string{"body"}, Open: "[", Close: "]"},
	})
	if err != nil || len(got.Documents) != 1 {
		t.Fatalf("summarize: %+v %v", got, err)
	}
	body, _ := got.Documents[0].Field("body")
	if !strings.Contains(string(body), "[lazy]") || len(body) >= 70 {
		t.Fatalf("summarized body: %q", body)
	}
	// The defaults of highlight are <b> and </b>.
	got, err = e.Search("docs", "lazy", &SearchOptions{Highlight: &Highlight{}})
	if err != nil || len(got.Documents) != 1 {
		t.Fatalf("highlight: %+v %v", got, err)
	}
	if body, _ := got.Documents[0].Field("body"); !strings.Contains(string(body), "<b>lazy</b>") {
		t.Fatalf("highlighted body: %q", body)
	}
}

func TestSearchErrors(t *testing.T) {
	e := shop(t)
	for name, run := range map[string]func() error{
		"missing index": func() error { _, err := e.Search("nope", "*", nil); return err },
		"bad query":     func() error { _, err := e.Search("shop", "@cat:{", nil); return err },
		"bad scorer":    func() error { _, err := e.Search("shop", "red", &SearchOptions{Scorer: "TFIDF.DOCNORM"}); return err },
		"bad bound": func() error {
			_, err := e.Search("shop", "*", &SearchOptions{Filters: []NumericFilter{{Field: "price", Min: "ten"}}})
			return err
		},
		"nan bound": func() error {
			_, err := e.Search("shop", "*", &SearchOptions{Filters: []NumericFilter{{Field: "price", Min: "nan"}}})
			return err
		},
		"bad dialect": func() error { _, err := e.Search("shop", "*", &SearchOptions{Dialect: 1000}); return err },
		"two aliases": func() error {
			_, err := e.Search("shop", "*", &SearchOptions{Return: []ReturnField{{Name: "a", Alias: "x"}, {Name: "b", Alias: "y"}}})
			return err
		},
		"sort by a missing field": func() error {
			_, err := e.Search("shop", "*", &SearchOptions{SortBy: &SortKey{Field: "nope"}})
			return err
		},
		"missing param": func() error {
			_, err := e.Search("shop", "@price:[$lo 5]", &SearchOptions{Dialect: 2})
			return err
		},
		"bad aggregation": func() error {
			_, err := e.Aggregate("shop", "*", &AggregateOptions{Steps: []Step{Filter("@@")}})
			return err
		},
		"unknown reducer": func() error {
			_, err := e.Aggregate("shop", "*", &AggregateOptions{Steps: []Step{GroupBy([]string{"@cat"}, Reduce("NOPE", "x"))}})
			return err
		},
		"empty step":    func() error { _, err := e.Aggregate("shop", "*", &AggregateOptions{Steps: []Step{{}}}); return err },
		"bad cursor":    func() error { _, err := e.AggregateCursor("nope", "*", 1, nil); return err },
		"cursor unread": func() error { _, err := e.CursorRead("shop", 12345, 0); return err },
	} {
		err := run()
		if err == nil {
			t.Errorf("%s: no error", name)
			continue
		}
		if _, ok := err.(*Error); !ok || err.Error() == "" {
			t.Errorf("%s: error %T %q", name, err, err)
		}
		// An error names no command or option word.
		if word := commandWord(err.Error()); word != "" {
			t.Errorf("%s: the error %q names %s", name, err, word)
		}
	}
	// The engine still works after each of them.
	if got, err := e.Search("shop", "red", nil); err != nil || got.Total != 2 {
		t.Fatalf("after the errors: %+v %v", got, err)
	}
}

// keysByToken gives the keys of every page of a search, each token copied as a stored one is.
func keysByToken(t *testing.T, e *Engine, query string, opts SearchOptions, total int) []string {
	t.Helper()
	var keys []string
	opts.WithPageToken = true
	for {
		page, err := e.Search("pages", query, &opts)
		if err != nil || page.Total != uint64(total) {
			t.Fatalf("a page of %d matches: %+v %v", total, page, err)
		}
		keys = append(keys, keysOf(page)...)
		if len(keys) > total {
			t.Fatalf("a page came again: %v", keys)
		}
		if len(page.PageToken) == 0 {
			return keys
		}
		opts.After = PageToken(string(page.PageToken))
	}
}

func TestSearchPagesByToken(t *testing.T) {
	e := New()
	t.Cleanup(func() { _ = e.Close() })
	if err := e.CreateIndex(IndexDefinition{
		Name:     "pages",
		Prefixes: []string{"page:"},
		Fields: []IndexField{
			{Name: "title", Type: TextField},
			{Name: "price", Type: NumericField, Sortable: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	const total = 23
	for i := range total {
		// Prices and scores repeat, so that pages end between equal ones.
		if _, err := e.HashSet(fmt.Sprintf("page:%02d", i),
			Field{"title", []byte("red" + strings.Repeat(" hat", i%4))},
			Field{"price", []byte(fmt.Sprint(i % 5))}); err != nil {
			t.Fatal(err)
		}
	}

	byPrice := SearchOptions{SortBy: &SortKey{Field: "price", Desc: true}}
	for _, search := range []struct {
		query string
		opts  SearchOptions
	}{{"*", byPrice}, {"red", SearchOptions{}}} {
		opts := search.opts
		opts.Limit = &Limit{Count: 100}
		all, err := e.Search("pages", search.query, &opts)
		if err != nil || len(all.Documents) != total || all.PageToken != nil {
			t.Fatalf("%s: %+v %v", search.query, all, err)
		}
		for _, size := range []uint64{1, 4, total, total + 1} {
			opts.Limit = &Limit{Count: size}
			if got := keysByToken(t, e, search.query, opts, total); !slices.Equal(got, keysOf(all)) {
				t.Fatalf("%s by %d: %v, want %v", search.query, size, got, keysOf(all))
			}
		}
	}

	first, err := e.Search("pages", "red", &SearchOptions{WithPageToken: true})
	if err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]struct {
		query string
		opts  SearchOptions
	}{
		"damaged":       {"red", SearchOptions{After: PageToken("not a token")}},
		"empty":         {"red", SearchOptions{After: PageToken{}}},
		"another query": {"hat", SearchOptions{After: first.PageToken}},
		"offset":        {"red", SearchOptions{After: first.PageToken, Limit: &Limit{Offset: 5, Count: 5}}},
	} {
		_, err := e.Search("pages", bad.query, &bad.opts)
		if err == nil || !strings.Contains(err.Error(), "token") {
			t.Errorf("%s token: %v", name, err)
		}
	}
}

func TestAggregate(t *testing.T) {
	e := shop(t)
	got, err := e.Aggregate("shop", "*", &AggregateOptions{Steps: []Step{
		GroupBy([]string{"@cat"}, Reduce("SUM", "total", "@price"), Count("n")),
		Apply("@total * 2", "double"),
		SortBy(0, Desc("@double")),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if got.Total != 2 || len(got.Rows) != 2 {
		t.Fatalf("unexpected result: %+v", got)
	}
	first := got.Rows[0]
	if first.Get("cat").String() != "shoes" || first.Get("total").Num != 50 || first.Get("double").Num != 100 {
		t.Fatalf("first row: %+v", first)
	}
	if n, ok := first.Get("n").Float(); !ok || n != 2 {
		t.Fatalf("count: %+v", first.Get("n"))
	}
	if first.Get("nope").Kind != Nil {
		t.Fatal("a column that is not there is not nil")
	}

	// Load and filter and sort and limit, one row each.
	loaded, err := e.Aggregate("shop", "*", &AggregateOptions{Steps: []Step{
		Load("title", "price"),
		Filter("@price > 10"),
		SortBy(0, Asc("@price")),
		LimitRows(1, 1),
	}})
	if err != nil || len(loaded.Rows) != 1 {
		t.Fatalf("loaded: %+v %v", loaded, err)
	}
	if row := loaded.Rows[0]; row.Get("title").String() != "red shoes" || row.Get("price").String() != "30" {
		t.Fatalf("loaded row: %+v", row)
	}
	every, err := e.Aggregate("shop", "red", &AggregateOptions{Steps: []Step{LoadAll(), SortBy(0, Asc("@price"))}})
	if err != nil || len(every.Rows) != 2 || every.Rows[0].Get("cat").String() != "hats" ||
		every.Rows[0].Get("title").String() != "red hat" {
		t.Fatalf("every field: %+v %v", every, err)
	}

	// Reducers: each of the kinds that change the shape of a value.
	reduced, err := e.Aggregate("shop", "*", &AggregateOptions{Steps: []Step{
		GroupBy(nil,
			Reduce("AVG", "avg", "@price"),
			Reduce("MIN", "low", "@price"),
			Reduce("MAX", "high", "@price"),
			Reduce("COUNT_DISTINCT", "kinds", "@cat"),
			Reduce("TOLIST", "cats", "@cat"),
			Reduce("QUANTILE", "median", "@price", "0.5"),
		),
	}})
	if err != nil || len(reduced.Rows) != 1 {
		t.Fatalf("reduced: %+v %v", reduced, err)
	}
	row := reduced.Rows[0]
	for name, want := range map[string]float64{"avg": 20, "low": 10, "high": 30, "kinds": 2, "median": 20} {
		if x, ok := row.Get(name).Float(); !ok || x != want {
			t.Errorf("%s: %+v, want %v", name, row.Get(name), want)
		}
	}
	if v := row.Get("cats"); v.Kind != List || len(v.List) != 2 {
		t.Errorf("tolist: %+v", v)
	}

	// Scores, params and dialect.
	scored, err := e.Aggregate("shop", "@price:[$lo $hi]", &AggregateOptions{
		Params: map[string][]byte{"lo": []byte("15"), "hi": []byte("35")}, Dialect: 2, AddScores: true,
		Steps: []Step{Load("price")},
	})
	if err != nil || len(scored.Rows) != 2 {
		t.Fatalf("scored: %+v %v", scored, err)
	}
	if _, ok := scored.Rows[0].Get("__score").Float(); !ok {
		t.Fatalf("no score in %+v", scored.Rows[0])
	}
	// Verbatim.
	if got, err := e.Aggregate("shop", "shoe", &AggregateOptions{Verbatim: true}); err != nil || got.Total != 0 {
		t.Fatalf("verbatim: %+v %v", got, err)
	}
	// Words in some fields only, as in a search.
	for field, want := range map[string]int{"title": 2, "cat": 0} {
		if got, err := e.Aggregate("shop", "red", &AggregateOptions{InFields: []string{field}, Steps: []Step{Load("price")}}); err != nil || len(got.Rows) != want {
			t.Fatalf("in fields %s: %+v %v", field, got, err)
		}
	}
	// No options at all: the rows of the matches.
	if got, err := e.Aggregate("shop", "*", nil); err != nil || len(got.Rows) != 3 {
		t.Fatalf("no options: %+v %v", got, err)
	}
}

func TestCursors(t *testing.T) {
	e := shop(t)
	for i, price := range []string{"40", "50"} {
		_, err := e.HashSet(fmt.Sprintf("item:%d", i+4), Field{"cat", []byte("hats")}, Field{"price", []byte(price)})
		if err != nil {
			t.Fatal(err)
		}
	}
	steps := &AggregateOptions{Steps: []Step{Load("price"), SortBy(0, Asc("@price"))}}
	// Five rows in batches of two: two, two and the short one that ends the cursor.
	first, err := e.AggregateCursor("shop", "*", 2, steps)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == 0 || len(first.Result.Rows) != 2 || first.Result.Total != 5 {
		t.Fatalf("first batch: %+v", first)
	}
	var prices []string
	for _, row := range first.Result.Rows {
		prices = append(prices, row.Get("price").String())
	}
	id, batches := first.ID, 1
	for id != 0 {
		next, err := e.CursorRead("shop", id, 0)
		if err != nil {
			t.Fatal(err)
		}
		batches++
		for _, row := range next.Result.Rows {
			prices = append(prices, row.Get("price").String())
		}
		id = next.ID
	}
	if batches != 3 || fmt.Sprint(prices) != "[10 20 30 40 50]" {
		t.Fatalf("batches %d, prices %v", batches, prices)
	}
	// The cursor ended with its last batch: reading it again fails.
	if _, err := e.CursorRead("shop", first.ID, 0); err == nil {
		t.Fatal("a finished cursor was read")
	}

	// A read can name its own batch size.
	wide, err := e.AggregateCursor("shop", "*", 1, steps)
	if err != nil || wide.ID == 0 || len(wide.Result.Rows) != 1 {
		t.Fatalf("wide: %+v %v", wide, err)
	}
	rest, err := e.CursorRead("shop", wide.ID, 10)
	if err != nil || rest.ID != 0 || len(rest.Result.Rows) != 4 {
		t.Fatalf("rest: %+v %v", rest, err)
	}

	// The default batch holds every row of a small result, and no cursor is left.
	small, err := e.AggregateCursor("shop", "*", 0, nil)
	if err != nil || small.ID != 0 || len(small.Result.Rows) != 5 {
		t.Fatalf("default batch: %+v %v", small, err)
	}

	// A cursor can be deleted, and the sweep says how many went (none are idle).
	again, err := e.AggregateCursor("shop", "*", 1, steps)
	if err != nil || again.ID == 0 {
		t.Fatalf("second cursor: %+v %v", again, err)
	}
	if n, err := e.CursorSweep("shop"); err != nil || n != 0 {
		t.Fatalf("sweep: %d %v", n, err)
	}
	if err := e.CursorDelete("shop", again.ID); err != nil {
		t.Fatal(err)
	}
	if err := e.CursorDelete("shop", again.ID); err == nil {
		t.Fatal("a deleted cursor was deleted again")
	}
	if _, err := e.CursorRead("nope", 1, 0); err == nil {
		t.Fatal("an unknown index was read")
	}

	// A cursor on an index that was dropped fails.
	gone, err := e.AggregateCursor("shop", "*", 1, steps)
	if err != nil || gone.ID == 0 {
		t.Fatalf("third cursor: %+v %v", gone, err)
	}
	if err := e.DropIndex("shop", false); err != nil {
		t.Fatal(err)
	}
	if _, err := e.CursorRead("shop", gone.ID, 0); err == nil {
		t.Fatal("a cursor of a dropped index was read")
	}
}

func TestCursorReader(t *testing.T) {
	e := shop(t)
	opts := &AggregateOptions{Steps: []Step{Load("price"), SortBy(0, Asc("@price"))}}
	cur, err := e.OpenCursor("shop", "*", 2, opts)
	if err != nil {
		t.Fatal(err)
	}
	if cur.Total() != 3 {
		t.Fatalf("total %d", cur.Total())
	}
	var prices []string
	batches := 0
	for {
		rows, err := cur.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		batches++
		for _, row := range rows {
			prices = append(prices, row.Get("price").String())
		}
	}
	if batches != 2 || fmt.Sprint(prices) != "[10 20 30]" {
		t.Fatalf("batches %d, prices %v", batches, prices)
	}
	if _, err := cur.Next(); err != io.EOF {
		t.Fatalf("after the end: %v", err)
	}
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}

	// Closing before the end deletes the cursor in the engine; closing twice is fine.
	open, err := e.OpenCursor("shop", "*", 1, opts)
	if err != nil {
		t.Fatal(err)
	}
	id := open.id
	if err := open.Close(); err != nil || open.Close() != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := e.CursorRead("shop", id, 0); err == nil {
		t.Fatal("a closed cursor was read")
	}
	if _, err := e.OpenCursor("nope", "*", 1, nil); err == nil {
		t.Fatal("a cursor on an unknown index opened")
	}
}

func TestHashes(t *testing.T) {
	e := shop(t)
	if v, ok, err := e.HashGet("item:1", "title"); err != nil || !ok || string(v) != "red shoes" {
		t.Fatalf("get: %q %v %v", v, ok, err)
	}
	if _, ok, err := e.HashGet("item:1", "nope"); err != nil || ok {
		t.Fatalf("a missing field is not there: %v %v", ok, err)
	}
	if _, ok, err := e.HashGet("nope", "title"); err != nil || ok {
		t.Fatalf("a missing hash is not there: %v %v", ok, err)
	}
	// Setting two fields at once: one is new, one is replaced.
	n, err := e.HashSet("item:1", Field{"title", []byte("green shoes")}, Field{"color", []byte("green")})
	if err != nil || n != 1 {
		t.Fatalf("set: %d %v", n, err)
	}
	if v, _, _ := e.HashGet("item:1", "title"); string(v) != "green shoes" {
		t.Fatalf("title: %q", v)
	}
	if n, err := e.HashIncrement("item:1", "price", 5); err != nil || n != 35 {
		t.Fatalf("increment: %d %v", n, err)
	}
	if n, err := e.HashRemove("item:1", "title", "nope"); err != nil || n != 1 {
		t.Fatalf("remove: %d %v", n, err)
	}
	fields, err := e.HashGetAll("item:1")
	if err != nil || len(fields) != 3 {
		t.Fatalf("get all: %+v %v", fields, err)
	}
	if n, err := e.Delete("item:1", "item:2", "nope"); err != nil || n != 2 {
		t.Fatalf("delete: %d %v", n, err)
	}
	if n, err := e.Exists("item:1", "item:3", "item:3"); err != nil || n != 2 {
		t.Fatalf("exists: %d %v", n, err)
	}
	names, err := e.ListIndexes()
	if err != nil || len(names) != 1 || names[0] != "shop" {
		t.Fatalf("list: %v %v", names, err)
	}
	// A value that is not a number cannot go into a NUMERIC field.
	if _, err := e.HashSet("item:9", Field{"price", []byte("dear")}); err == nil {
		t.Fatal("a numeric field refuses text")
	}
}

func TestHashSetManyMatchesHashSetOneByOne(t *testing.T) {
	many, single := shop(t), shop(t)
	var entries []HashEntry
	for i := 0; i < 500; i++ {
		// Keys come back, so entries change hashes of the same call and of the engine.
		entries = append(entries, HashEntry{Key: fmt.Sprintf("item:%d", i%300), Fields: []Field{
			{"title", []byte([]string{"red shoes", "blue hat", "red boots"}[i%3])},
			{"price", []byte(fmt.Sprint(i))},
			{fmt.Sprintf("extra%d", i%7), nil},
		}})
	}
	entries = append(entries, HashEntry{Key: "plain", Fields: []Field{{"a", []byte("1")}}})
	var added int64
	for _, entry := range entries {
		n, err := single.HashSet(entry.Key, entry.Fields...)
		if err != nil {
			t.Fatal(err)
		}
		added += n
	}
	report, err := many.HashSetMany(entries)
	if err != nil || report.Written != 501 || report.NewFields != added || report.Rejected != nil {
		t.Fatalf("report %+v %v, want 501 written and %d new fields", report, err, added)
	}
	for _, entry := range entries {
		got, err := many.HashGetAll(entry.Key)
		want, err2 := single.HashGetAll(entry.Key)
		if err != nil || err2 != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s = %q %v, want %q %v", entry.Key, got, err, want, err2)
		}
	}
	sortBy := Asc("price")
	options := &SearchOptions{SortBy: &sortBy, Limit: &Limit{Count: 1000}}
	for _, query := range []string{"*", "red", "hat", "@price:[100 350]"} {
		got, err := many.Search("shop", query, options)
		want, err2 := single.Search("shop", query, options)
		if err != nil || err2 != nil || got.Total == 0 || !reflect.DeepEqual(got, want) {
			t.Fatalf("search %q: %+v %v, want %+v %v", query, got, err, want, err2)
		}
	}
	if report, err := many.HashSetMany(nil); err != nil || !reflect.DeepEqual(report, HashSetManyReport{}) {
		t.Fatalf("no entries: %+v %v", report, err)
	}
}

func TestHashSetManyReportsRejected(t *testing.T) {
	e := shop(t)
	title := func(text string) []Field { return []Field{{"title", []byte(text)}} }
	report, err := e.HashSetMany([]HashEntry{
		{Key: "item:7", Fields: title("green shoes")},
		{Key: "item:8", Fields: []Field{{"title", []byte("green hat")}, {"price", []byte("dear")}}},
		{Key: "bad\xff", Fields: title("green")},
		{Key: "item:10", Fields: []Field{{"bad\xff", nil}}},
		{Key: "item:7", Fields: []Field{{"price", []byte("dear")}}},
		{Key: "\xff"},
		{Key: "item:7", Fields: []Field{{"price", []byte("cheap")}}},
		{Key: "item:11", Fields: title("green boots")},
	})
	if err != nil || report.Written != 2 || report.NewFields != 2 {
		t.Fatalf("report %+v %v", report, err)
	}
	reason := report.Rejected[0].Reason
	var keys []string
	for _, r := range report.Rejected {
		keys = append(keys, r.Key)
	}
	if want := []string{"item:8", "bad\xff", "item:10", "item:7", "\xff", "item:7"}; !reflect.DeepEqual(keys, want) {
		t.Fatalf("rejected %q, want %q", keys, want)
	}
	// A key that is written first and refused later keeps its place in the list.
	report, err = e.HashSetMany([]HashEntry{
		{Key: "item:7", Fields: title("green shoes")}, {Key: "\xff"}, {Key: "item:7", Fields: []Field{{"price", []byte("dear")}}},
	})
	if err != nil || len(report.Rejected) != 2 || report.Rejected[0].Key != "\xff" || report.Rejected[1].Key != "item:7" {
		t.Fatalf("report %+v %v", report, err)
	}
	if _, err := e.HashSet("item:8", Field{"price", []byte("dear")}); err == nil || err.Error() != reason {
		t.Fatalf("reason %q, want %v", reason, err)
	}
	found, err := e.Search("shop", "green", nil)
	if err != nil || found.Total != 2 {
		t.Fatalf("search: %+v %v", found, err)
	}
}

// Odd keys, names and values, and a hash that expires: the same as HashSet for each entry.
func TestHashSetManyMatchesHashSetForOddEntries(t *testing.T) {
	entries := []HashEntry{
		{Key: "", Fields: []Field{{"f", []byte("1")}}},
		{Key: "k", Fields: []Field{{"", nil}, {"f", []byte("\xff\x00")}}},
		{Key: "ключ:\U0001f45f\x00", Fields: []Field{{"поле\u0301", []byte("é")}}},
		{Key: "twice", Fields: []Field{{"f", []byte("1")}, {"f", []byte("2")}}},
		{Key: "none"},
		{Key: "ttl", Fields: []Field{{"f", []byte("2")}}},
		{Key: "big", Fields: []Field{{"v", make([]byte, 20<<20)}}},
		{Key: "item:1", Fields: []Field{{"price", []byte("NaN")}}},
		{Key: "bad\xff", Fields: []Field{{"f", nil}}},
	}
	many, single := shop(t), shop(t)
	for _, e := range []*Engine{many, single} {
		if _, err := e.HashSet("ttl", Field{"old", nil}); err != nil {
			t.Fatal(err)
		}
		if set, err := e.Expire("ttl", time.Hour); err != nil || !set {
			t.Fatal(set, err)
		}
	}
	var want HashSetManyReport
	var refused []string
	for _, entry := range entries {
		n, err := single.HashSet(entry.Key, entry.Fields...)
		if err != nil {
			refused = append(refused, entry.Key)
			continue
		}
		want.Written++
		want.NewFields += n
	}
	report, err := many.HashSetMany(entries)
	if err != nil || report.Written != want.Written || report.NewFields != want.NewFields {
		t.Fatalf("written %d, new %d, %v, want %d, %d", report.Written, report.NewFields, err, want.Written, want.NewFields)
	}
	var keys []string
	for _, r := range report.Rejected {
		keys = append(keys, r.Key)
	}
	if !reflect.DeepEqual(keys, refused) {
		t.Fatalf("rejected %q, want %q", keys, refused)
	}
	for _, entry := range entries[:len(entries)-1] {
		got, err := many.HashGetAll(entry.Key)
		want, err2 := single.HashGetAll(entry.Key)
		if err != nil || err2 != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%q differs (%v, %v)", entry.Key, err, err2)
		}
	}
	_, got, _ := many.TTL("ttl")
	if _, want, _ := single.TTL("ttl"); got != want {
		t.Fatalf("the hash expires: %v, want %v", got, want)
	}
}

// Every second entry is not UTF-8, so each of the others goes in a call of its own.
func TestHashSetManyWithManyBadEntries(t *testing.T) {
	e := New()
	defer e.Close()
	var entries []HashEntry
	for i := 0; i < 50_000; i++ {
		entries = append(entries,
			HashEntry{Key: fmt.Sprint(i), Fields: []Field{{"f", nil}}},
			HashEntry{Key: fmt.Sprintf("%d\xff", i), Fields: []Field{{"f", nil}}})
	}
	report, err := e.HashSetMany(entries)
	if err != nil || report.Written != 50_000 || report.NewFields != 50_000 || len(report.Rejected) != 50_000 {
		t.Fatalf("written %d, new %d, rejected %d, %v", report.Written, report.NewFields, len(report.Rejected), err)
	}
	for i, r := range report.Rejected {
		if r.Key != entries[2*i+1].Key {
			t.Fatalf("rejected[%d] = %q", i, r.Key)
		}
	}
}

// Writers of the same keys and a search at the same time, then a Close in the middle.
func TestHashSetManyFromConcurrentWriters(t *testing.T) {
	e := shop(t)
	load := func(writer, round int) error {
		value := []byte(fmt.Sprint(100*writer + round))
		var entries []HashEntry
		for i := 0; i < 200; i++ {
			entries = append(entries, HashEntry{Key: fmt.Sprintf("item:c%d", i),
				Fields: []Field{{"title", []byte("green")}, {"price", value}, {"copy", value}}})
		}
		report, err := e.HashSetMany(entries)
		if err == nil && report.Written != 200 {
			err = fmt.Errorf("report %+v", report)
		}
		return err
	}
	errs := make(chan error, 8)
	for w := 0; w < 8; w++ {
		go func() {
			for round := 0; round < 10; round++ {
				if err := load(w, round); err != nil {
					errs <- err
					return
				}
				if _, err := e.Search("shop", "green", nil); err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
	}
	for w := 0; w < 8; w++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	found, err := e.Search("shop", "green", nil)
	if err != nil || found.Total != 200 {
		t.Fatalf("search: %+v %v", found, err)
	}
	for i := 0; i < 200; i++ {
		got, err := e.HashGetMany(fmt.Sprintf("item:c%d", i), "price", "copy")
		if err != nil || got[0] == nil || string(got[0]) != string(got[1]) {
			t.Fatalf("item:c%d mixes two entries: %q %v", i, got, err)
		}
	}
	for w := 0; w < 4; w++ {
		go func() {
			for {
				if err := load(w, 0); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	_ = e.Close()
	for w := 0; w < 4; w++ {
		if err := <-errs; err != ErrClosed {
			t.Fatalf("a closed engine: %v", err)
		}
	}
}

func TestMoreHashOperations(t *testing.T) {
	e := New()
	defer e.Close()
	if n, err := e.HashSet("h", Field{"a", []byte("1")}, Field{"b", []byte("xy")}, Field{"e", nil}); err != nil || n != 3 {
		t.Fatalf("set: %d %v", n, err)
	}
	if ok, err := e.HashSetIfAbsent("h", "a", []byte("9")); err != nil || ok {
		t.Fatalf("set if absent must not overwrite: %v %v", ok, err)
	}
	if ok, err := e.HashSetIfAbsent("h", "c", []byte("3")); err != nil || !ok {
		t.Fatalf("set if absent sets a new field: %v %v", ok, err)
	}
	got, err := e.HashGetMany("h", "a", "nope", "b", "e")
	if err != nil || len(got) != 4 || string(got[0]) != "1" || got[1] != nil || string(got[2]) != "xy" {
		t.Fatalf("get many: %q %v", got, err)
	}
	if got[3] == nil || len(got[3]) != 0 {
		t.Fatalf("an empty value is not a missing one: %#v", got[3])
	}
	if ok, _ := e.HashHas("h", "a"); !ok {
		t.Fatal("has a")
	}
	if ok, _ := e.HashHas("h", "nope"); ok {
		t.Fatal("has nope")
	}
	if n, _ := e.HashLen("h"); n != 4 {
		t.Fatalf("len: %d", n)
	}
	if n, _ := e.HashFieldLen("h", "b"); n != 2 {
		t.Fatalf("field len: %d", n)
	}
	if n, _ := e.HashFieldLen("h", "nope"); n != 0 {
		t.Fatalf("field len of a missing field: %d", n)
	}
	names, _ := e.HashFieldNames("h")
	values, _ := e.HashFieldValues("h")
	if len(names) != 4 || names[0] != "a" || len(values) != 4 || string(values[1]) != "xy" {
		t.Fatalf("names and values: %v %q", names, values)
	}
	if s, err := e.HashIncrementFloat("h", "f", 1.5); err != nil || s != "1.5" {
		t.Fatalf("increment float: %q %v", s, err)
	}
	if s, err := e.HashIncrementFloat("h", "f", 0.25); err != nil || s != "1.75" {
		t.Fatalf("increment float again: %q %v", s, err)
	}
	if _, err := e.HashIncrement("h", "b", 1); err == nil {
		t.Fatal("incrementing text fails")
	}
	repeats := int64(-7)
	if fields, err := e.HashRandomFields("h", &repeats); err != nil || len(fields) != 7 {
		t.Fatalf("random fields with repeats: %v %v", fields, err)
	}
	distinct := int64(3)
	if fields, err := e.HashRandomFields("h", &distinct); err != nil || len(fields) != 3 {
		t.Fatalf("random distinct fields: %v %v", fields, err)
	}
	if fields, err := e.HashRandomFields("h", nil); err != nil || len(fields) != 1 {
		t.Fatalf("one random field: %v %v", fields, err)
	}
	if fields, _ := e.HashFieldsMatching("h", "[ab]"); len(fields) != 2 {
		t.Fatalf("fields matching: %v", fields)
	}
	if fields, _ := e.HashFieldsMatching("h", ""); len(fields) != 5 {
		t.Fatalf("all fields: %v", fields)
	}
	if n, _ := e.Exists("h", "nope"); n != 1 {
		t.Fatalf("exists: %d", n)
	}
	if all, _ := e.ListKeys("*"); len(all) != 1 || all[0] != "h" {
		t.Fatalf("list keys: %v", all)
	}
	if n, _ := e.Delete("h"); n != 1 {
		t.Fatalf("delete: %d", n)
	}
	if n, _ := e.Delete("h"); n != 0 {
		t.Fatalf("delete of a missing hash: %d", n)
	}
}

func TestFreeUnusedMemory(t *testing.T) {
	e := New()
	defer e.Close()
	const hashes = 5000
	for i := range hashes {
		if _, err := e.HashSet(fmt.Sprintf("h%d", i), Field{"n", fmt.Append(nil, i)}); err != nil {
			t.Fatal(err)
		}
	}
	if freed, err := e.FreeUnusedMemory(); err != nil || freed {
		t.Fatalf("nothing was deleted: %v %v", freed, err)
	}
	for i := range hashes - 1000 {
		if _, err := e.Delete(fmt.Sprintf("h%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	parts := 0
	for {
		freed, err := e.FreeUnusedMemory()
		if err != nil {
			t.Fatal(err)
		}
		if !freed {
			break
		}
		parts++
	}
	if parts == 0 {
		t.Fatal("nothing was freed")
	}
	if keys, err := e.ListKeys("*"); err != nil || len(keys) != 1000 {
		t.Fatalf("%d keys are left: %v", len(keys), err)
	}
	_ = e.Close()
	if _, err := e.FreeUnusedMemory(); err != ErrClosed {
		t.Fatalf("a closed engine: %v", err)
	}
}

func TestExpiry(t *testing.T) {
	e := New()
	defer e.Close()
	if ok, err := e.Expire("nope", time.Minute); err != nil || ok {
		t.Fatalf("expire of a missing key: %v %v", ok, err)
	}
	if _, ok, err := e.TTL("nope"); err != nil || ok {
		t.Fatalf("ttl of a missing key: %v %v", ok, err)
	}
	if _, err := e.HashSet("k", Field{"a", []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := e.TTL("k"); ok {
		t.Fatal("a key without expiry has no ttl")
	}
	if ok, _ := e.Persist("k"); ok {
		t.Fatal("persist without an expiry")
	}
	if ok, err := e.Expire("k", 1500*time.Millisecond); err != nil || !ok {
		t.Fatalf("expire: %v %v", ok, err)
	}
	if left, ok, err := e.TTL("k"); err != nil || !ok || left <= 500*time.Millisecond || left > 1500*time.Millisecond {
		t.Fatalf("ttl: %v %v %v", left, ok, err)
	}
	if ok, _ := e.Persist("k"); !ok {
		t.Fatal("persist")
	}
	if _, ok, _ := e.TTL("k"); ok {
		t.Fatal("persist removes the expiry")
	}
	if ok, err := e.ExpireAt("k", time.Now().Add(time.Hour)); err != nil || !ok {
		t.Fatalf("expire at: %v %v", ok, err)
	}
	if left, ok, _ := e.TTL("k"); !ok || left < 59*time.Minute || left > time.Hour {
		t.Fatalf("ttl after expire at: %v %v", left, ok)
	}
	// A time in the past removes the key.
	if ok, _ := e.ExpireAt("k", time.Now().Add(-time.Hour)); !ok {
		t.Fatal("expire at a past time")
	}
	if n, _ := e.Exists("k"); n != 0 {
		t.Fatal("the key is gone")
	}
	// A key that expires goes by itself.
	_, _ = e.HashSet("short", Field{"a", []byte("1")})
	_, _ = e.Expire("short", 50*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	if n, _ := e.Exists("short"); n != 0 {
		t.Fatal("the key expired")
	}
	// A zero or negative duration deletes at once.
	_, _ = e.HashSet("zero", Field{"a", []byte("1")})
	if ok, _ := e.Expire("zero", -time.Second); !ok {
		t.Fatal("expire with a negative duration")
	}
	if n, _ := e.Exists("zero"); n != 0 {
		t.Fatal("the key is gone")
	}
}

func TestIndexInfoSize(t *testing.T) {
	e := New()
	defer e.Close()
	if err := e.CreateIndex(IndexDefinition{Name: "idx", Fields: []IndexField{{Name: "t", Type: TagField}}}); err != nil {
		t.Fatal(err)
	}
	empty, err := e.IndexInfo("idx")
	if err != nil || empty.DataBytes != 0 || empty.IndexBytes != 0 {
		t.Fatalf("empty: %+v %v", empty, err)
	}
	for i := 0; i < 50; i++ {
		if _, err := e.HashSet(fmt.Sprintf("k:%d", i), Field{"t", []byte(fmt.Sprint(i % 5))}); err != nil {
			t.Fatal(err)
		}
	}
	info, err := e.IndexInfo("idx")
	if err != nil || info.DataBytes == 0 || info.IndexBytes == 0 {
		t.Fatalf("size: %+v %v", info, err)
	}
}

func TestIndexManagement(t *testing.T) {
	e := New()
	defer e.Close()
	weight, score := 2.5, 0.5
	def := IndexDefinition{
		Name:         "docs",
		Prefixes:     []string{"doc:", "page:"},
		Filter:       "@price > 0",
		DefaultScore: &score,
		Language:     "english",
		StorageOptions: []StorageOption{
			MaxTextFields, NoOffsets, NoHL, NoFields, NoFreqs,
		},
		Fields: []IndexField{
			{Name: "title", Alias: "t", Type: TextField, Weight: &weight, NoStem: true, WithSuffixTrie: true, Sortable: true, Unf: true},
			{Name: "tags", Type: TagField, Separator: ";", CaseSensitive: true, IndexEmpty: true, IndexMissing: true},
			{Name: "price", Type: NumericField, Sortable: true},
			{Name: "note", Type: TextField, NoIndex: true},
		},
	}
	if err := e.CreateIndex(def); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateIndex(def); err == nil {
		t.Fatal("creating an index twice fails")
	}
	info, err := e.IndexInfo("docs")
	if err != nil {
		t.Fatal(err)
	}
	if info.Name != "docs" || fmt.Sprint(info.Prefixes) != "[doc: page:]" || info.Filter != "@price > 0" ||
		info.DefaultScore != 0.5 || info.NumDocs != 0 || fmt.Sprint(info.Attributes) != "[t tags price note]" {
		t.Fatalf("info: %+v", info)
	}
	names, _ := e.ListIndexes()
	if fmt.Sprint(names) != "[docs]" {
		t.Fatalf("list: %v", names)
	}

	if _, err := e.HashSet("doc:1", Field{"t", nil}, Field{"title", []byte("Red Shoes")},
		Field{"tags", []byte("a;B")}, Field{"price", []byte("12")}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.HashSet("other:1", Field{"title", []byte("x")}, Field{"price", []byte("1")}); err != nil {
		t.Fatal(err)
	}
	if info, _ := e.IndexInfo("docs"); info.NumDocs != 1 {
		t.Fatalf("documents: %+v", info)
	}
	tags, err := e.TagValues("docs", "tags")
	if err != nil || fmt.Sprint(tags) != "[B a]" {
		t.Fatalf("tag values: %v %v", tags, err)
	}

	// Aliases.
	if err := e.AddAlias("live", "docs"); err != nil {
		t.Fatal(err)
	}
	if err := e.AddAlias("live", "docs"); err == nil {
		t.Fatal("adding an alias twice fails")
	}
	if info, err := e.IndexInfo("live"); err != nil || info.Name != "docs" {
		t.Fatalf("info by alias: %+v %v", info, err)
	}
	if got, err := e.Search("live", "*", nil); err != nil || got.Total != 1 {
		t.Fatalf("search by alias: %+v %v", got, err)
	}
	if err := e.UpdateAlias("live", "docs"); err != nil {
		t.Fatal(err)
	}
	if err := e.UpdateAlias("fresh", "docs"); err != nil {
		t.Fatal(err)
	}
	if err := e.DeleteAlias("fresh"); err != nil {
		t.Fatal(err)
	}
	if err := e.DeleteAlias("fresh"); err == nil {
		t.Fatal("deleting a missing alias fails")
	}
	if err := e.AddAlias("ghost", "nope"); err == nil {
		t.Fatal("an alias of a missing index fails")
	}

	// Alter adds a field.
	if err := e.AlterIndex("docs", IndexField{Name: "stock", Type: NumericField}); err != nil {
		t.Fatal(err)
	}
	if info, _ := e.IndexInfo("docs"); fmt.Sprint(info.Attributes) != "[t tags price note stock]" {
		t.Fatalf("attributes after alter: %v", info.Attributes)
	}
	if err := e.AlterIndex("nope", IndexField{Name: "x", Type: TagField}); err == nil {
		t.Fatal("altering a missing index fails")
	}

	// Drop without documents: the hash stays. Drop with documents: they go.
	if err := e.DropIndex("docs", false); err != nil {
		t.Fatal(err)
	}
	if n, _ := e.Exists("doc:1"); n != 1 {
		t.Fatal("the hash stays after the index goes")
	}
	if names, _ := e.ListIndexes(); len(names) != 0 {
		t.Fatalf("list after drop: %v", names)
	}
	if err := e.DropIndex("docs", false); err == nil {
		t.Fatal("dropping a missing index fails")
	}
	if err := e.CreateIndex(IndexDefinition{Name: "again", Prefixes: []string{"doc:"},
		Fields: []IndexField{{Name: "price", Type: NumericField}}}); err != nil {
		t.Fatal(err)
	}
	if err := e.DropIndex("again", true); err != nil {
		t.Fatal(err)
	}
	if n, _ := e.Exists("doc:1"); n != 0 {
		t.Fatal("the hash goes with its index")
	}

	// A definition that cannot be sent is refused with a text before it reaches the engine.
	for name, bad := range map[string]IndexDefinition{
		"no field type":     {Name: "a", Fields: []IndexField{{Name: "x"}}},
		"long separator":    {Name: "a", Fields: []IndexField{{Name: "x", Type: TagField, Separator: "ab"}}},
		"storage option":    {Name: "a", StorageOptions: []StorageOption{0}, Fields: []IndexField{{Name: "x", Type: TagField}}},
		"no fields at all":  {Name: "a"},
		"weight on numeric": {Name: "a", Fields: []IndexField{{Name: "x", Type: NumericField, Weight: &weight}}},
	} {
		if err := e.CreateIndex(bad); err == nil {
			t.Errorf("%s: the definition was accepted", name)
		} else if _, ok := err.(*Error); !ok {
			t.Errorf("%s: error type %T", name, err)
		}
	}
}

func TestSuggestions(t *testing.T) {
	e := New()
	defer e.Close()
	if n, err := e.SuggestAdd("d", "hello", 1, false, []byte("p")); err != nil || n != 1 {
		t.Fatalf("add: %d %v", n, err)
	}
	if n, _ := e.SuggestAdd("d", "help", 3, false, nil); n != 2 {
		t.Fatalf("add a second: %d", n)
	}
	if n, _ := e.SuggestAdd("d", "help", 2, true, nil); n != 2 {
		t.Fatalf("add with incr does not grow the dictionary: %d", n)
	}
	if n, err := e.SuggestLen("d"); err != nil || n != 2 {
		t.Fatalf("len: %d %v", n, err)
	}
	got, err := e.SuggestGet("d", "hel", nil)
	if err != nil || len(got) != 2 || got[0].Text != "help" || got[1].Text != "hello" || got[0].HasScore || got[0].Payload != nil {
		t.Fatalf("get: %+v %v", got, err)
	}
	got, err = e.SuggestGet("d", "hel", &SuggestGetOptions{WithScores: true, WithPayloads: true})
	if err != nil || len(got) != 2 {
		t.Fatalf("get with scores and payloads: %+v %v", got, err)
	}
	if !got[0].HasScore || got[0].Score <= got[1].Score || got[0].Payload != nil || string(got[1].Payload) != "p" {
		t.Fatalf("scores and payloads: %+v", got)
	}
	got, err = e.SuggestGet("d", "hel", &SuggestGetOptions{Max: 1})
	if err != nil || len(got) != 1 || got[0].Text != "help" {
		t.Fatalf("get with max: %+v %v", got, err)
	}
	got, err = e.SuggestGet("d", "helo", &SuggestGetOptions{Fuzzy: true, Trim: true})
	if err != nil || len(got) == 0 {
		t.Fatalf("fuzzy get: %+v %v", got, err)
	}
	if got, _ := e.SuggestGet("d", "zzz", nil); len(got) != 0 {
		t.Fatalf("no match: %+v", got)
	}
	if got, err := e.SuggestGet("none", "ab", &SuggestGetOptions{WithScores: true}); err != nil || len(got) != 0 {
		t.Fatalf("a missing dictionary is empty: %+v %v", got, err)
	}
	if ok, err := e.SuggestDelete("d", "hello"); err != nil || !ok {
		t.Fatalf("delete: %v %v", ok, err)
	}
	if ok, _ := e.SuggestDelete("d", "hello"); ok {
		t.Fatal("deleting twice")
	}
	if n, _ := e.SuggestLen("d"); n != 1 {
		t.Fatalf("len after delete: %d", n)
	}
	if n, _ := e.SuggestLen("none"); n != 0 {
		t.Fatalf("len of a missing dictionary: %d", n)
	}
}

func TestErrorsAreTextsAndClosedEnginesRefuse(t *testing.T) {
	e := shop(t)
	if _, err := e.Search("nope", "*", nil); err == nil {
		t.Fatal("a search on a missing index fails")
	} else if _, ok := err.(*Error); !ok {
		t.Fatalf("error type: %T", err)
	}
	err := e.CreateIndex(IndexDefinition{Name: "shop", Fields: []IndexField{{Name: "a", Type: TagField}}})
	if err == nil {
		t.Fatal("creating an index twice fails")
	}
	if _, ok := err.(*Error); !ok || err.Error() == "" {
		t.Fatalf("error: %T %q", err, err)
	}
	if _, err := e.IndexInfo("nope"); err == nil {
		t.Fatal("info of a missing index fails")
	}
	_ = e.Close()
	if _, err := e.HashSetMany(nil); err != ErrClosed {
		t.Fatalf("closed engine: %v", err)
	}
	if _, err := e.HashSet("k", Field{"a", []byte("1")}); err != ErrClosed {
		t.Fatalf("closed engine: %v", err)
	}
	if err := e.CreateIndex(IndexDefinition{Name: "x"}); err != ErrClosed {
		t.Fatalf("closed engine: %v", err)
	}
	if _, _, err := e.TTL("k"); err != ErrClosed {
		t.Fatalf("closed engine: %v", err)
	}
	if _, err := e.Exists("k"); err != ErrClosed {
		t.Fatalf("closed engine: %v", err)
	}
	if _, err := e.SuggestLen("d"); err != ErrClosed {
		t.Fatalf("closed engine: %v", err)
	}
}

// Everything the native library hands out is freed: engines, replies and error texts.
func TestNothingLeaks(t *testing.T) {
	before := LiveObjects()
	for i := 0; i < 2000; i++ {
		e := New()
		name := fmt.Sprintf("ix%d", i)
		if err := e.CreateIndex(IndexDefinition{Name: name, Prefixes: []string{"d:"},
			Fields: []IndexField{{Name: "a", Type: TagField}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.HashSet("d:1", Field{"a", []byte("x")}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Search(name, "@a:{x}", nil); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Search("missing", "*", nil); err == nil {
			t.Fatal("expected an error")
		}
		if _, err := e.IndexInfo("missing"); err == nil {
			t.Fatal("expected an error")
		}
		if _, err := e.SuggestGet("d", "ab", &SuggestGetOptions{WithScores: true}); err != nil {
			t.Fatal(err)
		}
		if err := e.DropIndex(name, true); err != nil {
			t.Fatal(err)
		}
		_ = e.Close()
	}
	if after := LiveObjects(); after != before {
		t.Fatalf("live objects: %d before, %d after", before, after)
	}
}

// acceptance makes the indexes of the acceptance cases: goods with a custom analyzer, texts with
// languages.
func acceptance(t *testing.T, e *Engine) {
	t.Helper()
	fail := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	fail(e.CreateIndex(IndexDefinition{
		Name:     "goods",
		Prefixes: []string{"g:"},
		Fields: []IndexField{
			{Name: "brand", Type: TagField},
			{Name: "color", Type: TagField},
			{Name: "price", Type: NumericField},
			{Name: "category", Type: TextField},
			{Name: "description", Type: TextField},
			{Name: "title", Type: TextField, Analyzer: "prefixes"},
		},
		Analyzers: []NamedAnalyzer{{Name: "prefixes", Definition: AnalyzerDef{
			Tokenizer: Tokenizer{Kind: EdgeNgramTokenizer, Min: 2, Max: 6},
			Filters:   []AnalyzerFilter{Lowercase},
		}}},
	}))
	set := func(key string, pairs ...string) {
		t.Helper()
		var fields []Field
		for i := 0; i < len(pairs); i += 2 {
			fields = append(fields, Field{Name: pairs[i], Value: []byte(pairs[i+1])})
		}
		_, err := e.HashSet(key, fields...)
		fail(err)
	}
	for i, g := range [][4]string{
		{"x", "y", "shoe", "of leather"},
		{"x", "y", "sport", "red shoes"},
		{"x", "z", "shoes", "blue"},
		{"w", "y", "shoes", "green"},
		{"x", "y", "hats", "warm"},
		{"a|b", "y", "shoes", "white"},
	} {
		set(fmt.Sprintf("g:%d", i), "brand", g[0], "color", g[1], "category", g[2], "description", g[3],
			"title", "Search", "price", fmt.Sprint(i))
	}
	fail(e.CreateIndex(IndexDefinition{
		Name:     "texts",
		Prefixes: []string{"t:"},
		Fields: []IndexField{{Name: "description", Type: TextField, Languages: []FieldLanguage{
			{Code: "en", Analyzer: "english"}, {Code: "es", Analyzer: "standard"},
		}}},
	}))
	set("t:1", "description.en", "running shoes", "description.es", "zapatillas para correr")
	set("t:2", "description.es", "shoes para correr")
}

func TestAcceptanceCases(t *testing.T) {
	e := New()
	defer e.Close()
	acceptance(t, e)

	tags := []FieldFilter{TagFilter("brand", "x"), TagFilter("color", "y")}
	both := []string{"category", "description"}
	title := func(words string) SearchOptions {
		return SearchOptions{Text: &TextQuery{Words: words, Fields: []string{"title"}}}
	}
	version := func(language string) SearchOptions {
		return SearchOptions{Text: &TextQuery{Words: "shoes", Fields: []string{"description"}, Language: language}}
	}
	for _, c := range []struct {
		name, index, query string
		opts               SearchOptions
		want               string
	}{
		{"two tags and an English text in two fields", "goods", "", SearchOptions{FieldFilters: tags,
			Text: &TextQuery{Words: "shoes", Fields: both, Analyzer: BuiltinAnalyzer("english")}}, "[g:0 g:1]"},
		{"the same as a query string", "goods", "@brand:{x} @color:{y} @category|description:(shoes)", SearchOptions{}, "[g:0 g:1]"},
		{"the same without stems", "goods", "", SearchOptions{FieldFilters: tags,
			Text: &TextQuery{Words: "shoes", Fields: both, Analyzer: BuiltinAnalyzer("standard")}}, "[g:1]"},
		{"filters next to a query string", "goods", "@description:(red | warm)", SearchOptions{
			FieldFilters: append(tags[:2:2], RangeFilter("price", "-inf", "(4"))}, "[g:1]"},
		{"a range from a bound that counts", "goods", "", SearchOptions{
			FieldFilters: []FieldFilter{RangeFilter("price", "4", "")}}, "[g:4 g:5]"},
		{"a value is data", "goods", "", SearchOptions{FieldFilters: []FieldFilter{TagFilter("brand", "a|b")}}, "[g:5]"},
		{"one of two values", "goods", "", SearchOptions{FieldFilters: []FieldFilter{TagFilter("brand", "a|b", "w")}}, "[g:3 g:5]"},
		{"the start of a word", "goods", "", title("sea"), "[g:0 g:1 g:2 g:3 g:4 g:5]"},
		{"another part of a word", "goods", "", title("arc"), "[]"},
		{"English", "texts", "", version("en"), "[t:1]"},
		{"Spanish", "texts", "", version("es"), "[t:2]"},
		{"every language", "texts", "", version(""), "[t:1 t:2]"},
		{"a version by its full name", "texts", "@description.en:(shoes)", SearchOptions{}, "[t:1]"},
	} {
		found, err := e.Search(c.index, c.query, &c.opts)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		keys := []string{}
		for _, d := range found.Documents {
			keys = append(keys, d.Key)
		}
		slices.Sort(keys)
		if fmt.Sprint(keys) != c.want {
			t.Errorf("%s: found %v, want %s", c.name, keys, c.want)
		}
	}

	for name, opts := range map[string]SearchOptions{
		"a bound that is no number":    {FieldFilters: []FieldFilter{RangeFilter("price", "ten", "")}},
		"a field the index lacks":      {FieldFilters: []FieldFilter{TagFilter("nothing", "x")}},
		"no value":                     {FieldFilters: []FieldFilter{TagFilter("brand")}},
		"a filter of no kind":          {FieldFilters: []FieldFilter{{}}},
		"an unknown analyzer":          {Text: &TextQuery{Words: "a", Analyzer: BuiltinAnalyzer("klingon")}},
		"a language no field declares": {Text: &TextQuery{Words: "a", Language: "en"}},
	} {
		if _, err := e.Search("goods", "", &opts); err == nil {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

// The directory does not matter to an engine without an index that needs it, and a path that is not UTF-8
// is refused.
func TestNewWithOptions(t *testing.T) {
	for _, dir := range []string{"", "/no/dictionaries"} {
		e, err := NewWithOptions(Options{DictionaryDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.HashSet("h", Field{Name: "a", Value: []byte("1")}); err != nil {
			t.Error(err)
		}
		_, err = e.Analyze(BuiltinAnalyzer("japanese"), []byte("本"))
		if err == nil || !strings.Contains(err.Error(), "not in this build") {
			t.Errorf("japanese: %v", err)
		}
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	}
	if e, err := NewWithOptions(Options{DictionaryDir: "/\xff"}); err == nil || e != nil {
		t.Errorf("a path that is not UTF-8: %v", err)
	}
}

// The library is built without the Cargo feature "chinese" (go/README.md says how to have it): the name
// is known, and the error says what is missing.
func TestChineseIsNotInTheDefaultBuild(t *testing.T) {
	e := New()
	defer e.Close()
	_, analyzed := e.Analyze(BuiltinAnalyzer("chinese"), []byte("大学"))
	created := e.CreateIndex(IndexDefinition{Name: "zh", Fields: []IndexField{
		{Name: "t", Type: TextField, Analyzer: "chinese"},
	}})
	for call, err := range map[string]error{"Analyze": analyzed, "CreateIndex": created} {
		if err == nil || !strings.Contains(err.Error(), "not in this build") {
			t.Errorf("%s: %v", call, err)
		}
	}
}

func TestAnalyze(t *testing.T) {
	e := New()
	defer e.Close()
	acceptance(t, e)
	terms, err := e.Analyze(BuiltinAnalyzer("english"), []byte("the red shoes"))
	want := []Term{
		{Text: []byte("red"), Position: 0, Start: 4, End: 7},
		{Text: []byte("shoes"), Position: 1, Start: 8, End: 13},
		{Text: []byte("+shoe"), Position: 1, Start: 8, End: 13},
	}
	if err != nil || !reflect.DeepEqual(terms, want) {
		t.Fatalf("english: %+v %v", terms, err)
	}

	inline := func(tokenizer Tokenizer, filters ...AnalyzerFilter) AnalyzerRef {
		return InlineAnalyzer(AnalyzerDef{Tokenizer: tokenizer, Filters: filters})
	}
	for _, c := range []struct {
		analyzer AnalyzerRef
		text     string
		want     string
	}{
		{IndexAnalyzer("goods", "prefixes"), "Sear", "[se sea sear]"},
		{inline(Tokenizer{Kind: StandardTokenizer}, Lowercase, EnglishStopwords, EnglishStem), "The Shoes", "[shoes +shoe]"},
		{inline(Tokenizer{Kind: KeywordTokenizer}), "Ab", "[Ab]"},
		{inline(Tokenizer{Kind: NgramTokenizer, Min: 2, Max: 3}), "abc", "[ab bc abc]"},
		{inline(Tokenizer{Kind: EdgeNgramTokenizer, Min: 1, Max: 2}), "abc", "[a ab]"},
		{inline(Tokenizer{Kind: RegexSplitTokenizer, Pattern: "[-_]+"}), "a-b_c", "[a b c]"},
		{inline(Tokenizer{Kind: RegexCaptureTokenizer, Pattern: `(\w+)@(\w+)`, Group: 2}), "me@home you@work", "[home work]"},
		{BuiltinAnalyzer("english"), "", "[]"},
		{BuiltinAnalyzer("spanish"), "¿Los zapatos?", "[zapatos +zapat]"},
		{BuiltinAnalyzer("turkish"), "Kitap'ta ve KİTAPLAR", "[kitap +kitap kitaplar +kitap]"},
	} {
		terms, err := e.Analyze(c.analyzer, []byte(c.text))
		if err != nil {
			t.Fatalf("%q: %v", c.text, err)
		}
		texts := []string{}
		for _, term := range terms {
			texts = append(texts, string(term.Text))
		}
		if fmt.Sprint(texts) != c.want {
			t.Errorf("%q: %v, want %s", c.text, texts, c.want)
		}
	}

	for name, analyzer := range map[string]AnalyzerRef{
		"no analyzer":            {},
		"an unknown built-in":    BuiltinAnalyzer("klingon"),
		"an unknown name":        IndexAnalyzer("goods", "nothing"),
		"an unknown tokenizer":   inline(Tokenizer{}),
		"an unknown filter":      inline(Tokenizer{Kind: StandardTokenizer}, 9),
		"grams that are too big": inline(Tokenizer{Kind: NgramTokenizer, Min: 1, Max: 16}),
	} {
		if _, err := e.Analyze(analyzer, []byte("a")); err == nil {
			t.Errorf("%s: got %v", name, err)
		}
	}
	if _, err := e.Analyze(IndexAnalyzer("nothing", "prefixes"), []byte("a")); err == nil {
		t.Error("an unknown index is not refused")
	}
}

// TestOtherLanguages: each language finds another form of a word, and one field can hold several.
func TestOtherLanguages(t *testing.T) {
	e := New()
	defer e.Close()
	if err := e.CreateIndex(IndexDefinition{
		Name:     "shop",
		Prefixes: []string{"s:"},
		Fields: []IndexField{
			{Name: "title", Type: TextField, Analyzer: "spanish"},
			{Name: "text", Type: TextField, Languages: []FieldLanguage{
				{Code: "es", Analyzer: "spanish"}, {Code: "tr", Analyzer: "turkish"},
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][3]string{
		{"s:1", "title", "¿Los zapatos rojos?"},
		{"s:2", "text.es", "Zapatos de cuero"},
		{"s:3", "text.tr", "Kitaplar"},
	} {
		if _, err := e.HashSet(c[0], Field{Name: c[1], Value: []byte(c[2])}); err != nil {
			t.Fatal(err)
		}
	}
	for query, want := range map[string]string{
		"@title:zapato":  "[s:1]",
		"zapato":         "[s:1 s:2]",
		"@text.tr:kitap": "[s:3]",
		// A stopword is not looked for, and only a Spanish field cuts a Spanish word.
		"@title:(los zapato)": "[s:1]",
		"@text.tr:zapato":     "[]",
	} {
		found, err := e.Search("shop", query, nil)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		keys := []string{}
		for _, d := range found.Documents {
			keys = append(keys, d.Key)
		}
		slices.Sort(keys)
		if fmt.Sprint(keys) != want {
			t.Errorf("%s: found %v, want %s", query, keys, want)
		}
	}
}

// TestTextIsPagedWithTokens: the pages of a text with filters are the one long page, and a token is
// of its text.
func TestTextIsPagedWithTokens(t *testing.T) {
	e := New()
	defer e.Close()
	acceptance(t, e)
	asked := func(analyzer string) SearchOptions {
		return SearchOptions{
			WithScores:   true,
			FieldFilters: []FieldFilter{RangeFilter("price", "-inf", "+inf")},
			Text: &TextQuery{Words: "shoes", Fields: []string{"category", "description"},
				Analyzer: BuiltinAnalyzer(analyzer)},
		}
	}
	opts := asked("english")
	whole, err := e.Search("goods", "", &opts)
	if err != nil || whole.Total != 5 {
		t.Fatalf("the whole: %+v %v", whole, err)
	}
	var paged []Document
	var token PageToken
	for range 10 {
		opts := asked("english")
		opts.Limit = &Limit{Count: 2}
		opts.WithPageToken = true
		opts.After = token
		page, err := e.Search("goods", "", &opts)
		if err != nil {
			t.Fatal(err)
		}
		paged = append(paged, page.Documents...)
		if token = page.PageToken; token == nil {
			break
		}
		other := asked("standard")
		other.After = token
		if _, err := e.Search("goods", "", &other); err == nil {
			t.Errorf("a token of another text: got %v", err)
		}
	}
	if !reflect.DeepEqual(paged, whole.Documents) {
		t.Errorf("pages %+v, want %+v", paged, whole.Documents)
	}
}

// TestEdgesOfAnalyzers: limits, bytes that are no text, and one analyzer used by many goroutines.
func TestEdgesOfAnalyzers(t *testing.T) {
	e := New()
	defer e.Close()
	acceptance(t, e)
	keyword := BuiltinAnalyzer("keyword")
	terms, err := e.Analyze(keyword, []byte{0xff, 0, 'a'})
	if err != nil || len(terms) != 1 || !slices.Equal(terms[0].Text, []byte{0xff, 0, 'a'}) {
		t.Errorf("bytes: %+v %v", terms, err)
	}
	terms, err = e.Analyze(keyword, []byte(strings.Repeat("a", 65536)))
	if err != nil || len(terms) != 1 || terms[0].End != 65536 {
		t.Errorf("64 KiB: %d terms, %v", len(terms), err)
	}
	if terms, err = e.Analyze(keyword, nil); err != nil || len(terms) != 0 {
		t.Errorf("no text: %+v %v", terms, err)
	}
	if _, err := e.Analyze(keyword, make([]byte, 65537)); err == nil {
		t.Errorf("over 64 KiB: got %v", err)
	}
	pattern := func(p string, group uint32) AnalyzerRef {
		return InlineAnalyzer(AnalyzerDef{Tokenizer: Tokenizer{
			Kind: RegexCaptureTokenizer, Pattern: p, Group: group}})
	}
	for name, bad := range map[string]AnalyzerRef{
		"a broken pattern": pattern("(", 0), "an empty match": pattern("a*", 0),
		"a group that is not there": pattern("(a)", 4294967295),
	} {
		if _, err := e.Analyze(bad, []byte("a")); err == nil {
			t.Errorf("%s: got %v", name, err)
		}
	}

	for name, field := range map[string]IndexField{
		"an analyzer and languages": {Name: "a", Type: TextField, Analyzer: "english",
			Languages: []FieldLanguage{{Code: "en", Analyzer: "english"}}},
		"no stem too":             {Name: "a", Type: TextField, Analyzer: "english", NoStem: true},
		"a tag with an analyzer":  {Name: "a", Type: TagField, Analyzer: "english"},
		"a language of no kind":   {Name: "a", Type: TextField, Languages: []FieldLanguage{{}}},
		"an analyzer not defined": {Name: "a", Type: TextField, Analyzer: "own"},
	} {
		if err := e.CreateIndex(IndexDefinition{Name: "bad", Fields: []IndexField{field}}); err == nil {
			t.Errorf("%s: got %v", name, err)
		}
	}
	for name, opts := range map[string]SearchOptions{
		"words over 4 KiB": {Text: &TextQuery{Words: strings.Repeat("a", 4097)}},
		"a NaN bound":      {FieldFilters: []FieldFilter{RangeFilter("price", "nan", "")}},
	} {
		if _, err := e.Search("goods", "", &opts); err == nil {
			t.Errorf("%s: got %v", name, err)
		}
	}
	// A text without words finds nothing alone and changes nothing next to a filter.
	for want, filters := range map[uint64][]FieldFilter{0: nil, 1: {TagFilter("brand", "w")}} {
		found, err := e.Search("goods", "", &SearchOptions{FieldFilters: filters, Text: &TextQuery{Words: " the "}})
		if err != nil || found.Total != want {
			t.Errorf("only a stopword, %d filters: %+v %v", len(filters), found, err)
		}
	}

	// The same options and analyzer from many goroutines.
	shared := SearchOptions{FieldFilters: []FieldFilter{TagFilter("brand", "x")},
		Text: &TextQuery{Words: "SEARCH", Analyzer: IndexAnalyzer("goods", "prefixes"), Fields: []string{"title"}}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				found, err := e.Search("goods", "", &shared)
				if err != nil || found.Total != 4 {
					t.Errorf("shared options: %+v %v", found, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// ---- source scan below ----

// commandWord returns the first command or option word that text names, or "". Command names
// count as whole words in any case, the other texts wherever they are written.
func commandWord(text string) string {
	for _, word := range strings.FieldsFunc(text, func(c rune) bool {
		return c != '_' && !unicode.IsLetter(c) && !unicode.IsDigit(c)
	}) {
		for _, name := range strings.Fields(`HSET HMSET HSETNX HGET HMGET HGETALL HDEL HEXISTS HLEN HKEYS
			HVALS HSTRLEN HINCRBY HINCRBYFLOAT HRANDFIELD HSCAN PEXPIRE EXPIREAT PEXPIREAT PTTL
			rations_command`) {
			// ExpireAt is a method of the library too: only the upper-case word is the command.
			if word == name || (name != "EXPIREAT" && strings.EqualFold(word, name)) {
				return word
			}
		}
	}
	for _, needle := range strings.Fields(`FT. Redis SORTBY GROUPBY WITHCURSOR WITHSCORES WITHSORTKEYS
		EXPLAINSCORE NOCONTENT INFIELDS INKEYS MAXTEXTFIELDS NOOFFSETS NOHL NOFIELDS NOFREQS`) {
		if strings.Contains(text, needle) {
			return needle
		}
	}
	return ""
}

// Every Go file of the module, code and comments, and its README name no command or option word.
// The scan of this file stops at the word lists (the mark above).
func TestNoCommandWordsInTheModule(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 9 {
		t.Fatalf("only %v were found: is this the module's directory?", files)
	}
	for _, name := range append(files, "README.md") {
		source, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		text := string(source)
		if name == "rations_test.go" {
			before, _, found := strings.Cut(text, "\n// ---- source scan below ----\n")
			if !found {
				t.Fatal("the mark of the source scan is gone")
			}
			text = before
		}
		for i, line := range strings.Split(text, "\n") {
			if word := commandWord(line); word != "" {
				t.Errorf("%s:%d names %s: %s", name, i+1, word, line)
			}
		}
	}
	// The scan sees what it looks for.
	for _, line := range []string{"FT.SEARCH shop", "// hset sets", "`HGETALL` key", "a Redis name", "SORTBY price"} {
		if commandWord(line) == "" {
			t.Errorf("the scan misses %q", line)
		}
	}
}

// The exported names of the package are Rations names: none starts with FT and none is the name
// of a hash or key command.
func TestNoRedisNamesInTheExportedAPI(t *testing.T) {
	banned := map[string]bool{}
	for _, name := range strings.Fields(`HSet HSetNX HGet HGetAll HMGet HMSet HDel HExists HLen
		HStrLen HKeys HVals HIncrBy HIncrByFloat HRandField HScan Del Keys PExpire PTTL`) {
		banned[name] = true
	}
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(info os.FileInfo) bool {
		return !strings.HasSuffix(info.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	check := func(id *ast.Ident) {
		if id == nil || !id.IsExported() {
			return
		}
		checked++
		if strings.HasPrefix(id.Name, "FT") || banned[id.Name] {
			t.Errorf("%s: %s is a Redis name", fset.Position(id.Pos()), id.Name)
		}
	}
	for _, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				switch d := decl.(type) {
				case *ast.FuncDecl:
					check(d.Name)
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						switch s := spec.(type) {
						case *ast.TypeSpec:
							check(s.Name)
						case *ast.ValueSpec:
							for _, name := range s.Names {
								check(name)
							}
						}
					}
				}
			}
		}
	}
	if checked < 50 {
		t.Fatalf("only %d exported names were checked: is the package parsed?", checked)
	}
}

// Each call by key prefix answers like the call on the index it names.
func TestCallsByPrefix(t *testing.T) {
	e := shop(t)
	if err := e.CreateIndex(IndexDefinition{
		Name:     "cats",
		Prefixes: []string{"item:"},
		Fields:   []IndexField{{Name: "cat", Type: TagField}},
		Priority: -2,
	}); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]int32{"cats": -2, "shop": 0} {
		if info, err := e.IndexInfo(name); err != nil || info.Priority != want {
			t.Fatalf("%s: %+v %v", name, info, err)
		}
	}
	for _, c := range []struct{ query, index string }{
		// shop has the higher priority, and all the fields.
		{"@cat:{shoes}", "shop"}, {"red", "shop"}, {"@price:[5 25]", "shop"},
	} {
		opts := &SearchOptions{SortBy: &SortKey{Field: "cat"}, WithSortKeys: true}
		picked, err := e.SearchPrefix("item:", c.query, opts)
		if err != nil {
			t.Fatalf("%s: %v", c.query, err)
		}
		named, err := e.Search(c.index, c.query, opts)
		if err != nil || picked.Index != c.index || picked.Total == 0 || !reflect.DeepEqual(picked, named) {
			t.Errorf("%s: %+v, by name %+v %v", c.query, picked, named, err)
		}
	}
	if err := e.DropIndex("cats", false); err != nil {
		t.Fatal(err)
	}
	if err := e.CreateIndex(IndexDefinition{
		Name:     "cats",
		Prefixes: []string{"item:"},
		Fields:   []IndexField{{Name: "cat", Type: TagField}},
		Priority: 1,
	}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ field, index string }{{"cat", "cats"}, {"price", "shop"}} {
		opts := &AggregateOptions{Steps: []Step{GroupBy([]string{c.field}, Count("n")), SortBy(0, Asc(c.field))}}
		picked, err := e.AggregatePrefix("item:", "*", opts)
		if err != nil {
			t.Fatalf("%s: %v", c.field, err)
		}
		named, err := e.Aggregate(c.index, "*", opts)
		if err != nil || picked.Index != c.index || len(picked.Rows) < 2 || !reflect.DeepEqual(picked, named) {
			t.Errorf("%s: %+v, by name %+v %v", c.field, picked, named, err)
		}
		batch, err := e.AggregatePrefixCursor("item:", "*", 1, opts)
		if err != nil {
			t.Fatalf("%s: %v", c.field, err)
		}
		rows := batch.Result.Rows
		for batch.ID != 0 {
			if batch, err = e.CursorRead(batch.Result.Index, batch.ID, 0); err != nil {
				t.Fatalf("%s: %v", c.field, err)
			}
			rows = append(rows, batch.Result.Rows...)
		}
		if batch.Result.Index != c.index || !reflect.DeepEqual(rows, named.Rows) {
			t.Errorf("%s: a cursor on %q gave %v", c.field, batch.Result.Index, rows)
		}
	}
	if _, err := e.SearchPrefix("item:", "@size:{9}", nil); err == nil || !strings.Contains(err.Error(), "`size`") {
		t.Errorf("a field that no index has: %v", err)
	}
	if _, err := e.AggregatePrefix("shoe:", "*", nil); err == nil || !strings.Contains(err.Error(), "`shoe:`") {
		t.Errorf("a prefix that no index has: %v", err)
	}
}

func TestSynonyms(t *testing.T) {
	e := New()
	defer e.Close()
	if err := e.CreateIndex(IndexDefinition{Name: "ads", Fields: []IndexField{{Name: "title", Type: TextField}}}); err != nil {
		t.Fatal(err)
	}
	for key, title := range map[string]string{"1": "used car", "2": "old auto"} {
		if _, err := e.HashSet(key, Field{"title", []byte(title)}); err != nil {
			t.Fatal(err)
		}
	}
	found := func() uint64 {
		result, err := e.Search("ads", "car", nil)
		if err != nil {
			t.Fatal(err)
		}
		return result.Total
	}
	for _, group := range [][]string{{"cars", "car", "auto"}, {"a", "red", "rot"}} {
		if err := e.SetSynonymGroup("ads", group[0], group[1:]...); err != nil {
			t.Fatal(err)
		}
	}
	want := []SynonymGroup{{Name: "a", Words: []string{"red", "rot"}}, {Name: "cars", Words: []string{"car", "auto"}}}
	if got, err := e.SynonymGroups("ads"); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("groups: %v %v", got, err)
	}
	if got := found(); got != 2 {
		t.Fatalf("with the group: %d", got)
	}
	if err := e.SetSynonymGroup("ads", "cars"); err == nil {
		t.Fatal("a group without words was taken")
	}
	for _, name := range []string{"cars", "a"} {
		if err := e.DeleteSynonymGroup("ads", name); err != nil {
			t.Fatal(err)
		}
	}
	if got := found(); got != 1 {
		t.Fatalf("without the group: %d", got)
	}
	if got, err := e.SynonymGroups("ads"); err != nil || len(got) != 0 {
		t.Fatalf("groups after the delete: %v %v", got, err)
	}
	if _, err := e.SynonymGroups("nope"); err == nil {
		t.Fatal("a missing index listed groups")
	}
}

func TestShouldWords(t *testing.T) {
	e := New()
	defer e.Close()
	err := e.CreateIndex(IndexDefinition{Name: "shop", Fields: []IndexField{{Name: "title", Type: TextField}}})
	if err != nil {
		t.Fatal(err)
	}
	for i, title := range []string{"red shoes", "blue shoes", "red hat"} {
		if _, err := e.HashSet(fmt.Sprintf("item:%d", i+1), Field{Name: "title", Value: []byte(title)}); err != nil {
			t.Fatal(err)
		}
	}
	words := func(words string) *TextQuery {
		return &TextQuery{Words: words, Fields: []string{"title"}}
	}
	keyword := words("Blue")
	keyword.Analyzer = BuiltinAnalyzer("keyword")
	english := words("Blue")
	english.Analyzer = BuiltinAnalyzer("english")
	for _, c := range []struct {
		name  string
		opts  SearchOptions
		total uint64
		first string
	}{
		{"red first", SearchOptions{Text: words("shoes"), Should: words("red")}, 2, "item:1"},
		{"blue first", SearchOptions{Text: words("shoes"), Should: words("blue")}, 2, "item:2"},
		{"alone it finds everything", SearchOptions{Should: words("hat")}, 3, "item:3"},
		{"an analyzer of its own", SearchOptions{Text: words("shoes"), Should: english}, 2, "item:2"},
		{"one that keeps the case", SearchOptions{Text: words("shoes"), Should: keyword}, 2, "item:1"},
	} {
		found, err := e.Search("shop", "", &c.opts)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if found.Total != c.total || found.Documents[0].Key != c.first {
			t.Errorf("%s: got %+v, want %d and %s first", c.name, found, c.total, c.first)
		}
	}
	_, err = e.Search("shop", "", &SearchOptions{Should: &TextQuery{Words: "red", Fields: []string{"nope"}}})
	if err == nil || !strings.Contains(err.Error(), "`should`") {
		t.Errorf("an unknown field: got %v", err)
	}
}

func TestAggregateWarnings(t *testing.T) {
	e := New()
	defer func() { _ = e.Close() }()
	if err := e.CreateIndex(IndexDefinition{Name: "ix", Prefixes: []string{"d:"}, Fields: []IndexField{
		{Name: "price", Type: NumericField},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.HashSet("d:1", Field{"price", []byte("1")}); err != nil {
		t.Fatal(err)
	}
	opts := &AggregateOptions{Steps: []Step{Load("stock")}}
	got, err := e.Aggregate("ix", "*", opts)
	if err != nil || len(got.Warnings) != 0 {
		t.Fatalf("no step read the field: %+v, %v", got, err)
	}
	opts.Steps = append(opts.Steps, Filter("@stock > 1"))
	why := []string{"Could not find the value for a parameter name, consider using exists() if applicable for stock"}
	got, err = e.Aggregate("ix", "*", opts)
	if err != nil || !slices.Equal(got.Warnings, why) {
		t.Fatalf("warnings: %+v, %v", got, err)
	}
	last, err := e.AggregateCursor("ix", "*", 5, opts)
	if err != nil || last.ID != 0 || !slices.Equal(last.Result.Warnings, why) {
		t.Fatalf("last batch: %+v, %v", last, err)
	}
	cur, err := e.OpenCursor("ix", "*", 5, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cur.Next(); err != nil || !slices.Equal(cur.Warnings(), why) {
		t.Fatalf("the reader's warnings: %v, %v", cur.Warnings(), err)
	}
}
