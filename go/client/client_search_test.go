package client_test

import (
	"context"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/zinde-ai/rations/go/client"
)

// shop makes the index and the three hashes of go/rations_test.go on a cluster, through its
// first pod (the hashes land on every partition).
func shop(t *testing.T, cl *cluster) *client.Client {
	t.Helper()
	c := connect(t, cl.target())
	ctx := context.Background()
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{
		Name:     "shop",
		Prefixes: []string{"item:"},
		Fields: []client.IndexField{
			{Name: "title", Type: client.TextField},
			{Name: "cat", Type: client.TagField},
			{Name: "price", Type: client.NumericField, Sortable: true},
		},
	}))
	for i, item := range []struct{ title, cat, price string }{
		{"red shoes", "shoes", "30"}, {"blue shoes", "shoes", "20"}, {"red hat", "hats", "10"},
	} {
		must(c.HashSet(ctx, fmt.Sprintf("item:%d", i+1),
			client.Field{Name: "title", Value: []byte(item.title)},
			client.Field{Name: "cat", Value: []byte(item.cat)},
			client.Field{Name: "price", Value: []byte(item.price)}))
	}
	return c
}

// eachCluster runs a test on a single pod and on three partitions.
func eachCluster(t *testing.T, test func(t *testing.T, cl *cluster)) {
	t.Run("one pod", func(t *testing.T) { test(t, startPartitions(t, 1)) })
	t.Run("three partitions", func(t *testing.T) { test(t, startPartitions(t, 3)) })
}

func TestSearch(t *testing.T) {
	eachCluster(t, func(t *testing.T, cl *cluster) {
		c := shop(t, cl)
		ctx := context.Background()

		got := must(c.Search(ctx, "shop", "@cat:{shoes}", &client.SearchOptions{
			SortBy:       &client.SortKey{Field: "price"},
			Limit:        &client.Limit{Offset: 0, Count: 10},
			Return:       []client.ReturnField{{Name: "price"}},
			WithSortKeys: true,
		}))
		if got.Total != 2 || len(got.Documents) != 2 || got.Documents[0].Key != "item:2" {
			t.Fatalf("unexpected result: %+v", got)
		}
		doc := got.Documents[0]
		if doc.SortKind != client.SortKeyNumber || doc.SortNumber != 20 {
			t.Fatalf("sort key: %+v", doc)
		}
		if v, found := doc.Field("price"); len(doc.Fields) != 1 || !found || string(v) != "20" {
			t.Fatalf("fields: %+v", doc.Fields)
		}

		words := must(c.Search(ctx, "shop", "red", &client.SearchOptions{NoContent: true, WithScores: true}))
		if words.Total != 2 || !words.Documents[0].HasScore || words.Documents[0].Score <= 0 || len(words.Documents[0].Fields) != 0 {
			t.Fatalf("word search: %+v", words)
		}

		// Everything, through each option that changes the page.
		all := must(c.Search(ctx, "shop", "*", nil))
		if all.Total != 3 || len(all.Documents) != 3 {
			t.Fatalf("search with no options: %+v", all)
		}
		page := must(c.Search(ctx, "shop", "*", &client.SearchOptions{SortBy: &client.SortKey{Field: "price", Desc: true}, Limit: &client.Limit{Offset: 1, Count: 1}}))
		if page.Total != 3 || len(page.Documents) != 1 || page.Documents[0].Key != "item:2" {
			t.Fatalf("a page: %+v", page)
		}
		filtered := must(c.Search(ctx, "shop", "*", &client.SearchOptions{
			NoContent: true,
			Filters:   []client.NumericFilter{{Field: "price", Min: "(10", Max: "+inf"}},
		}))
		if filtered.Total != 2 {
			t.Fatalf("filter (10 +inf: %+v", filtered)
		}
		keys := must(c.Search(ctx, "shop", "*", &client.SearchOptions{NoContent: true, InKeys: []string{"item:1", "item:3"}}))
		if keys.Total != 2 {
			t.Fatalf("in keys: %+v", keys)
		}
		inFields := must(c.Search(ctx, "shop", "red", &client.SearchOptions{NoContent: true, InFields: []string{"title"}}))
		if inFields.Total != 2 {
			t.Fatalf("in fields: %+v", inFields)
		}
		params := must(c.Search(ctx, "shop", "@cat:{$c}", &client.SearchOptions{NoContent: true, Dialect: 2, Params: map[string][]byte{"c": []byte("hats")}}))
		if params.Total != 1 || params.Documents[0].Key != "item:3" {
			t.Fatalf("params: %+v", params)
		}
		slop := 0
		phrase := must(c.Search(ctx, "shop", "red shoes", &client.SearchOptions{NoContent: true, Slop: &slop, InOrder: true}))
		if phrase.Total != 1 || phrase.Documents[0].Key != "item:1" {
			t.Fatalf("slop: %+v", phrase)
		}

		explained := must(c.Search(ctx, "shop", "red", &client.SearchOptions{ExplainScore: true, NoContent: true}))
		if len(explained.Documents) == 0 || !explained.Documents[0].HasScore || explained.Documents[0].Explanation == nil ||
			!strings.Contains(explained.Documents[0].Explanation.Text, "BM25") {
			t.Fatalf("explain: %+v", explained)
		}
		marked := must(c.Search(ctx, "shop", "red", &client.SearchOptions{
			Return:    []client.ReturnField{{Name: "title"}},
			Highlight: &client.Highlight{Fields: []string{"title"}, Open: "[", Close: "]"},
			Limit:     &client.Limit{Count: 10},
			SortBy:    &client.SortKey{Field: "price", Desc: true},
		}))
		if v, _ := marked.Documents[0].Field("title"); string(v) != "[red] shoes" {
			t.Fatalf("highlight: %+v", marked.Documents)
		}
		summarized := must(c.Search(ctx, "shop", "red", &client.SearchOptions{
			Return:    []client.ReturnField{{Name: "title"}},
			Summarize: &client.Summarize{Fields: []string{"title"}, Frags: 1, Len: 3},
			SortBy:    &client.SortKey{Field: "price", Desc: true},
		}))
		if len(summarized.Documents) != 2 {
			t.Fatalf("summarize: %+v", summarized)
		}

		// The index can be searched by its alias, and whichever pod is asked sees the same.
		ok(t, c.AddAlias(ctx, "live", "shop"))
		for _, addr := range cl.addrs() {
			one := connect(t, "dns:///"+addr)
			if got := must(one.Search(ctx, "live", "*", &client.SearchOptions{NoContent: true})); got.Total != 3 {
				t.Fatalf("pod %s: search by alias: %+v", addr, got)
			}
		}
	})
}

func TestSearchErrors(t *testing.T) {
	cl := startPartitions(t, 1)
	c := shop(t, cl)
	ctx := context.Background()
	if _, err := c.Search(ctx, "nope", "*", nil); !client.IsNotFound(err) {
		t.Fatalf("unknown index: want NOT_FOUND, got %v", err)
	}
	if _, err := c.Search(ctx, "shop", "@cat:{", nil); !client.IsInvalidArgument(err) {
		t.Fatalf("a syntax error: want INVALID_ARGUMENT, got %v", err)
	}
	_, err := c.Search(ctx, "shop", "*", &client.SearchOptions{Filters: []client.NumericFilter{{Field: "price", Min: "ten"}}})
	if !client.IsInvalidArgument(err) || !strings.Contains(err.Error(), "ten") {
		t.Fatalf("a bad filter bound: want INVALID_ARGUMENT naming it, got %v", err)
	}
	_, err = c.Search(ctx, "shop", "*", &client.SearchOptions{Scorer: "TFIDF"})
	if !client.IsInvalidArgument(err) {
		t.Fatalf("an unknown scorer: want INVALID_ARGUMENT, got %v", err)
	}
}

// keysByToken gives the keys of every page of a search, each token copied as a stored one is.
func keysByToken(t *testing.T, c *client.Client, query string, opts client.SearchOptions, total int) []string {
	t.Helper()
	var keys []string
	opts.WithPageToken = true
	for {
		page := must(c.Search(context.Background(), "pages", query, &opts))
		if page.Total != uint64(total) {
			t.Fatalf("a page counts %d matches, want %d", page.Total, total)
		}
		for _, d := range page.Documents {
			keys = append(keys, d.Key)
		}
		if len(keys) > total {
			t.Fatalf("a page came again: %v", keys)
		}
		if len(page.PageToken) == 0 {
			return keys
		}
		opts.After = client.PageToken(string(page.PageToken))
	}
}

func TestSearchPagesByToken(t *testing.T) {
	eachCluster(t, func(t *testing.T, cl *cluster) {
		c := connect(t, cl.target())
		ctx := context.Background()
		ok(t, c.CreateIndex(ctx, client.IndexDefinition{
			Name:     "pages",
			Prefixes: []string{"page:"},
			Fields: []client.IndexField{
				{Name: "title", Type: client.TextField},
				{Name: "price", Type: client.NumericField, Sortable: true},
			},
		}))
		const total = 23
		for i := range total {
			// Prices and scores repeat, so that pages end between equal ones.
			must(c.HashSet(ctx, fmt.Sprintf("page:%02d", i),
				client.Field{Name: "title", Value: []byte("red" + strings.Repeat(" hat", i%4))},
				client.Field{Name: "price", Value: []byte(fmt.Sprint(i % 5))}))
		}

		byPrice := client.SearchOptions{SortBy: &client.SortKey{Field: "price", Desc: true}}
		for _, search := range []struct {
			query string
			opts  client.SearchOptions
		}{{"*", byPrice}, {"red", client.SearchOptions{}}} {
			opts := search.opts
			opts.Limit = &client.Limit{Count: 100}
			all := must(c.Search(ctx, "pages", search.query, &opts))
			if len(all.Documents) != total || all.PageToken != nil {
				t.Fatalf("%s: %d documents, token %q", search.query, len(all.Documents), all.PageToken)
			}
			var want []string
			for _, d := range all.Documents {
				want = append(want, d.Key)
			}
			for _, size := range []uint64{1, 4, total, total + 1} {
				opts.Limit = &client.Limit{Count: size}
				if got := keysByToken(t, c, search.query, opts, total); !slices.Equal(got, want) {
					t.Fatalf("%s by %d: %v, want %v", search.query, size, got, want)
				}
			}
		}

		token := must(c.Search(ctx, "pages", "red", &client.SearchOptions{WithPageToken: true})).PageToken
		for name, bad := range map[string]struct {
			query string
			opts  client.SearchOptions
		}{
			"damaged":       {"red", client.SearchOptions{After: client.PageToken("not a token")}},
			"empty":         {"red", client.SearchOptions{After: client.PageToken{}}},
			"another query": {"hat", client.SearchOptions{After: token}},
			"offset":        {"red", client.SearchOptions{After: token, Limit: &client.Limit{Offset: 5, Count: 5}}},
		} {
			if _, err := c.Search(ctx, "pages", bad.query, &bad.opts); !client.IsInvalidArgument(err) {
				t.Errorf("%s token: want INVALID_ARGUMENT, got %v", name, err)
			}
		}
	})
}

func TestAggregate(t *testing.T) {
	eachCluster(t, func(t *testing.T, cl *cluster) {
		c := shop(t, cl)
		ctx := context.Background()
		got := must(c.Aggregate(ctx, "shop", "*", &client.AggregateOptions{Steps: []client.Step{
			client.GroupBy([]string{"@cat"}, client.Reduce("SUM", "total", "@price"), client.Count("n")),
			client.Apply("@total * 2", "double"),
			client.SortBy(0, client.Desc("@double")),
		}}))
		if got.Total != 2 || len(got.Rows) != 2 {
			t.Fatalf("unexpected result: %+v", got)
		}
		first := got.Rows[0]
		total, _ := first.Get("total").Float()
		double, _ := first.Get("double").Float()
		count, _ := first.Get("n").Float()
		if first.Get("cat").String() != "shoes" || total != 50 || double != 100 || count != 2 {
			t.Fatalf("first row: %+v", first)
		}
		if first.Get("nope").Kind != client.Nil {
			t.Fatal("a missing column is not Nil")
		}

		// LOAD, FILTER, LIMIT and a list reducer.
		loaded := must(c.Aggregate(ctx, "shop", "*", &client.AggregateOptions{Steps: []client.Step{
			client.Load("price"),
			client.Filter("@price > 10"),
			client.SortBy(0, client.Asc("@price")),
			client.LimitRows(0, 1),
		}}))
		if len(loaded.Rows) != 1 || loaded.Rows[0].Get("price").String() != "20" {
			t.Fatalf("loaded: %+v", loaded)
		}
		lists := must(c.Aggregate(ctx, "shop", "*", &client.AggregateOptions{Steps: []client.Step{
			client.GroupBy([]string{"cat"}, client.Reduce("TOLIST", "titles", "@title")),
			client.SortBy(0, client.Asc("cat")),
		}}))
		if v := lists.Rows[1].Get("titles"); v.Kind != client.List || len(v.List) != 2 {
			t.Fatalf("a list reducer: %+v", lists.Rows)
		}
		all := must(c.Aggregate(ctx, "shop", "*", &client.AggregateOptions{Steps: []client.Step{client.LoadAll()}, AddScores: true}))
		if len(all.Rows) != 3 || all.Rows[0].Get("__score").Kind != client.Text {
			t.Fatalf("load all: %+v", all.Rows)
		}
		withParams := must(c.Aggregate(ctx, "shop", "@cat:{$c}", &client.AggregateOptions{Dialect: 2, Params: map[string][]byte{"c": []byte("hats")}}))
		if withParams.Total != 1 {
			t.Fatalf("params: %+v", withParams)
		}

		for field, want := range map[string]int{"title": 2, "cat": 0} {
			inFields := must(c.Aggregate(ctx, "shop", "red", &client.AggregateOptions{InFields: []string{field}, Steps: []client.Step{client.Load("price")}}))
			if len(inFields.Rows) != want {
				t.Fatalf("in fields %s: %+v", field, inFields)
			}
		}

		if _, err := c.Aggregate(ctx, "nope", "*", nil); !client.IsNotFound(err) {
			t.Fatalf("unknown index: want NOT_FOUND, got %v", err)
		}
		_, err := c.Aggregate(ctx, "shop", "*", &client.AggregateOptions{Steps: []client.Step{client.GroupBy([]string{"cat"}, client.Reduce("NOSUCH", "x"))}})
		if !client.IsInvalidArgument(err) {
			t.Fatalf("an unknown reducer: want INVALID_ARGUMENT, got %v", err)
		}
	})
}

func shown(v client.Value) string { return v.String() }

func TestCursors(t *testing.T) {
	eachCluster(t, func(t *testing.T, cl *cluster) {
		c := shop(t, cl)
		ctx := context.Background()
		for i, price := range []string{"40", "50"} {
			must(c.HashSet(ctx, fmt.Sprintf("item:%d", i+4),
				client.Field{Name: "cat", Value: []byte("hats")}, client.Field{Name: "price", Value: []byte(price)}))
		}
		steps := &client.AggregateOptions{Steps: []client.Step{client.Load("price"), client.SortBy(100, client.Asc("@price"))}}

		// Five rows in batches of two: two, two and the short one that ends the cursor. The
		// batches are read through the other pods, each in turn.
		first := must(c.AggregateCursor(ctx, "shop", "*", 2, steps))
		if first.ID == 0 || len(first.Result.Rows) != 2 || first.Result.Total != 5 {
			t.Fatalf("first batch: %+v", first)
		}
		var prices []string
		for _, row := range first.Result.Rows {
			prices = append(prices, shown(row.Get("price")))
		}
		id, batches := first.ID, 1
		for i := 0; id != 0; i++ {
			other := connect(t, "dns:///"+cl.addrs()[i%len(cl.addrs())])
			next := must(other.CursorRead(ctx, "shop", id, 0))
			batches++
			for _, row := range next.Result.Rows {
				prices = append(prices, shown(row.Get("price")))
			}
			id = next.ID
		}
		if batches != 3 || fmt.Sprint(prices) != "[10 20 30 40 50]" {
			t.Fatalf("batches %d, prices %v", batches, prices)
		}
		// The cursor ended with its last batch: reading it again fails.
		if _, err := c.CursorRead(ctx, "shop", first.ID, 0); !client.IsNotFound(err) {
			t.Fatalf("a finished cursor was read: %v", err)
		}

		// A cursor can be deleted, and the sweep says how many went (none are idle).
		again := must(c.AggregateCursor(ctx, "shop", "*", 1, &client.AggregateOptions{Steps: []client.Step{client.Load("price")}}))
		if again.ID == 0 {
			t.Fatalf("second cursor: %+v", again)
		}
		if n := must(c.CursorSweep(ctx, "shop")); n != 0 {
			t.Fatalf("gc: %d", n)
		}
		ok(t, c.CursorDelete(ctx, "shop", again.ID))
		if err := c.CursorDelete(ctx, "shop", again.ID); !client.IsNotFound(err) {
			t.Fatalf("a deleted cursor was deleted again: %v", err)
		}
		if _, err := c.CursorRead(ctx, "nope", 1, 0); !client.IsNotFound(err) {
			t.Fatalf("an unknown index was read: %v", err)
		}
	})
}

func TestCursorType(t *testing.T) {
	cl := startPartitions(t, 3)
	c := shop(t, cl)
	ctx := context.Background()
	steps := &client.AggregateOptions{Steps: []client.Step{client.Load("price"), client.SortBy(100, client.Asc("@price"))}}

	cur := must(c.OpenCursor(ctx, "shop", "*", 2, steps))
	if cur.Total() != 3 {
		t.Fatalf("Total = %d", cur.Total())
	}
	var prices []string
	batches := 0
	for {
		rows, err := cur.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		batches++
		for _, row := range rows {
			prices = append(prices, shown(row.Get("price")))
		}
	}
	if batches != 2 || fmt.Sprint(prices) != "[10 20 30]" {
		t.Fatalf("batches %d, prices %v", batches, prices)
	}
	if _, err := cur.Next(ctx); err != io.EOF {
		t.Fatalf("Next after the end = %v", err)
	}
	ok(t, cur.Close(ctx)) // nothing is open any more

	// Closing a cursor that is still open frees it on the server.
	open := must(c.OpenCursor(ctx, "shop", "*", 1, steps))
	if _, err := open.Next(ctx); err != nil {
		t.Fatal(err)
	}
	ok(t, open.Close(ctx))
	ok(t, open.Close(ctx))
	if _, err := open.Next(ctx); err != io.EOF {
		t.Fatalf("Next after Close = %v", err)
	}

	// An aggregation that fits one batch has no cursor to close.
	small := must(c.OpenCursor(ctx, "shop", "*", 10, steps))
	rows, err := small.Next(ctx)
	if err != nil || len(rows) != 3 {
		t.Fatalf("one batch: %v %v", rows, err)
	}
	if _, err := small.Next(ctx); err != io.EOF {
		t.Fatalf("Next after the only batch = %v", err)
	}
	if _, err := c.OpenCursor(ctx, "nope", "*", 1, nil); !client.IsNotFound(err) {
		t.Fatalf("unknown index: %v", err)
	}
}

func TestSuggestions(t *testing.T) {
	eachCluster(t, func(t *testing.T, cl *cluster) {
		c := connect(t, cl.target())
		ctx := context.Background()
		if n := must(c.SuggestAdd(ctx, "d", "hello", 1, false, []byte("p"))); n != 1 {
			t.Fatalf("sugadd: %d", n)
		}
		must(c.SuggestAdd(ctx, "d", "help", 2, false, nil))
		got := must(c.SuggestGet(ctx, "d", "hel", &client.SuggestGetOptions{WithPayloads: true, WithScores: true}))
		if len(got) != 2 || got[0].Text != "help" || !got[0].HasScore || got[0].Score <= got[1].Score || got[1].Score <= 0 || got[1].Text != "hello" || string(got[1].Payload) != "p" {
			t.Fatalf("sugget: %+v", got)
		}
		if got := must(c.SuggestGet(ctx, "d", "hel", &client.SuggestGetOptions{Max: 1})); len(got) != 1 || got[0].HasScore {
			t.Fatalf("sugget max 1: %+v", got)
		}
		if got := must(c.SuggestGet(ctx, "d", "hxl", &client.SuggestGetOptions{Fuzzy: true})); len(got) != 2 {
			t.Fatalf("fuzzy sugget: %+v", got)
		}
		if got := must(c.SuggestGet(ctx, "d", "zzz", nil)); len(got) != 0 {
			t.Fatalf("sugget with no match: %+v", got)
		}
		before := must(c.SuggestGet(ctx, "d", "hel", &client.SuggestGetOptions{WithScores: true, Max: 1}))
		must(c.SuggestAdd(ctx, "d", "help", 3, true, nil))
		if after := must(c.SuggestGet(ctx, "d", "hel", &client.SuggestGetOptions{WithScores: true, Max: 1})); after[0].Score <= before[0].Score {
			t.Fatalf("incr: %+v then %+v", before, after)
		}
		if n := must(c.SuggestLen(ctx, "d")); n != 2 {
			t.Fatalf("suglen: %d", n)
		}
		if !must(c.SuggestDelete(ctx, "d", "hello")) || must(c.SuggestDelete(ctx, "d", "hello")) {
			t.Fatal("sugdel")
		}
		if n := must(c.SuggestLen(ctx, "d")); n != 1 {
			t.Fatalf("suglen after del: %d", n)
		}
	})
}

// Each call by key prefix answers like the call on the index it names, through every pod.
func TestCallsByPrefix(t *testing.T) {
	eachCluster(t, func(t *testing.T, cl *cluster) {
		c := shop(t, cl)
		ctx := context.Background()
		ok(t, c.CreateIndex(ctx, client.IndexDefinition{
			Name:     "cats",
			Prefixes: []string{"item:"},
			Fields:   []client.IndexField{{Name: "cat", Type: client.TagField}},
			Priority: 3,
		}))
		for name, want := range map[string]int32{"cats": 3, "shop": 0} {
			if info := must(c.IndexInfo(ctx, name)); info.Priority != want {
				t.Errorf("%s has priority %d", name, info.Priority)
			}
		}
		for _, call := range []struct{ query, index string }{
			{"@cat:{shoes}", "cats"}, {"red", "shop"}, {"@price:[5 25]", "shop"},
		} {
			opts := &client.SearchOptions{SortBy: &client.SortKey{Field: "cat"}, WithSortKeys: true}
			picked := must(c.SearchPrefix(ctx, "item:", call.query, opts))
			named := must(c.Search(ctx, call.index, call.query, opts))
			if picked.Index != call.index || picked.Total == 0 || !reflect.DeepEqual(picked, named) {
				t.Errorf("%s: %+v, by name %+v", call.query, picked, named)
			}
		}
		for _, call := range []struct{ field, index string }{{"cat", "cats"}, {"price", "shop"}} {
			opts := &client.AggregateOptions{Steps: []client.Step{
				client.GroupBy([]string{call.field}, client.Count("n")), client.SortBy(0, client.Asc(call.field)),
			}}
			picked := must(c.AggregatePrefix(ctx, "item:", "*", opts))
			named := must(c.Aggregate(ctx, call.index, "*", opts))
			if picked.Index != call.index || len(picked.Rows) < 2 || !reflect.DeepEqual(picked, named) {
				t.Errorf("%s: %+v, by name %+v", call.field, picked, named)
			}
			batch := must(c.AggregatePrefixCursor(ctx, "item:", "*", 1, opts))
			rows := batch.Result.Rows
			for batch.ID != 0 {
				batch = must(c.CursorRead(ctx, batch.Result.Index, batch.ID, 0))
				rows = append(rows, batch.Result.Rows...)
			}
			if batch.Result.Index != call.index || !reflect.DeepEqual(rows, named.Rows) {
				t.Errorf("%s: a cursor on %q gave %v", call.field, batch.Result.Index, rows)
			}
		}
		if _, err := c.SearchPrefix(ctx, "item:", "@size:{9}", nil); !client.IsInvalidArgument(err) {
			t.Errorf("a field that no index has: %v", err)
		}
		if _, err := c.AggregatePrefix(ctx, "shoe:", "*", nil); !client.IsNotFound(err) {
			t.Errorf("a prefix that no index has: %v", err)
		}
	})
}

func TestShouldWords(t *testing.T) {
	cl := shop(t, startPartitions(t, 3))
	ctx := context.Background()
	words := func(words string) *client.TextQuery {
		return &client.TextQuery{Words: words, Fields: []string{"title"}}
	}
	keyword := words("Blue")
	keyword.Analyzer = client.BuiltinAnalyzer("keyword")
	english := words("Blue")
	english.Analyzer = client.BuiltinAnalyzer("english")
	for _, c := range []struct {
		name  string
		opts  client.SearchOptions
		total uint64
		first string
	}{
		{"red first", client.SearchOptions{Text: words("shoes"), Should: words("red")}, 2, "item:1"},
		{"blue first", client.SearchOptions{Text: words("shoes"), Should: words("blue")}, 2, "item:2"},
		{"alone it finds everything", client.SearchOptions{Should: words("hat")}, 3, "item:3"},
		{"an analyzer of its own", client.SearchOptions{Text: words("shoes"), Should: english}, 2, "item:2"},
		{"one that keeps the case", client.SearchOptions{Text: words("shoes"), Should: keyword}, 2, "item:1"},
	} {
		found, err := cl.Search(ctx, "shop", "", &c.opts)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if found.Total != c.total || found.Documents[0].Key != c.first {
			t.Errorf("%s: got %+v, want %d and %s first", c.name, found, c.total, c.first)
		}
	}
	_, err := cl.Search(ctx, "shop", "", &client.SearchOptions{Should: &client.TextQuery{Words: "red", Fields: []string{"nope"}}})
	if err == nil || !strings.Contains(err.Error(), "`should`") {
		t.Errorf("an unknown field: got %v", err)
	}
}
