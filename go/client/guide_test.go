package client_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/zinde-ai/rations/go/client"
)

// The functions below hold the Go examples of docs/CLIENTS.md. TestGuideMatchesTheDocument
// checks that each example of the document is in this file word for word, and TestGuideRuns runs
// them against real pods, so the document cannot show code that does not work.

func guideConnectAndSearch(ctx context.Context, target string) error {
	// guide: connect and search
	// target is "dns:///rations-headless.rations.svc:50051"
	c, err := client.New(ctx, target, client.WithTimeout(2*time.Second))
	if err != nil {
		return err
	}
	defer c.Close()

	err = c.CreateIndex(ctx, client.IndexDefinition{
		Name:     "shop",
		Prefixes: []string{"item:"},
		Fields: []client.IndexField{
			{Name: "title", Type: client.TextField},
			{Name: "price", Type: client.NumericField, Sortable: true},
		},
	})
	if err != nil && !client.IsAlreadyExists(err) {
		return err
	}
	_, err = c.HashSet(ctx, "item:1",
		client.Field{Name: "title", Value: []byte("red shoes")},
		client.Field{Name: "price", Value: []byte("30")})
	if err != nil {
		return err
	}
	found, err := c.Search(ctx, "shop", "red", &client.SearchOptions{SortBy: &client.SortKey{Field: "price"}})
	if err != nil {
		return err
	}
	fmt.Println(found.Total, found.Documents[0].Key) // 1 item:1
	// end of the example
	if found.Total != 1 || found.Documents[0].Key != "item:1" {
		return fmt.Errorf("unexpected result %+v", found)
	}
	return nil
}

func guideSaveManyHashes(ctx context.Context, c *client.Client) error {
	// guide: save many hashes
	report, err := c.HashSetMany(ctx, []client.HashEntry{
		{Key: "item:1", Fields: []client.Field{{Name: "price", Value: []byte("30")}}},
		{Key: "item:2", Fields: []client.Field{{Name: "price", Value: []byte("20")}}},
	})
	if err != nil {
		return err
	}
	for _, r := range report.Rejected {
		fmt.Println(r.Key, "was not saved:", r.Reason)
	}
	fmt.Println(report.Written) // 2
	// end of the example
	if report.Written != 2 {
		return fmt.Errorf("unexpected report %+v", report)
	}
	return nil
}

func guideHandleErrors(ctx context.Context, c *client.Client) error {
	// guide: handle errors
	_, err := c.IndexInfo(ctx, "missing")
	switch {
	case client.IsNotFound(err):
		// No such index: create it, or fix its name.
	case client.IsUnavailable(err):
		// No pod answered, after the retries: reload what you need from your source of truth.
	case err != nil:
		return err
	}
	// end of the example
	if !client.IsNotFound(err) {
		return fmt.Errorf("want NOT_FOUND, got %v", err)
	}
	return nil
}

func guideFilterAndSearchAText(ctx context.Context, c *client.Client) error {
	// guide: filter and search a text
	err := c.CreateIndex(ctx, client.IndexDefinition{
		Name: "goods",
		Fields: []client.IndexField{
			{Name: "brand", Type: client.TagField},
			{Name: "title", Type: client.TextField, Analyzer: "prefixes"},
			{Name: "description", Type: client.TextField, Languages: []client.FieldLanguage{
				{Code: "en", Analyzer: "english"}, {Code: "es", Analyzer: "spanish"},
			}},
		},
		Analyzers: []client.NamedAnalyzer{{Name: "prefixes", Definition: client.AnalyzerDef{
			Tokenizer: client.Tokenizer{Kind: client.EdgeNgramTokenizer, Min: 2, Max: 6},
			Filters:   []client.AnalyzerFilter{client.Lowercase},
		}}},
	})
	if err != nil {
		return err
	}
	_, err = c.HashSet(ctx, "goods:1",
		client.Field{Name: "brand", Value: []byte("a|b")},
		client.Field{Name: "title", Value: []byte("Search")},
		client.Field{Name: "description.en", Value: []byte("red shoes")})
	if err != nil {
		return err
	}
	byTitle, err := c.Search(ctx, "goods", "", &client.SearchOptions{
		FieldFilters: []client.FieldFilter{client.TagFilter("brand", "a|b")},
		Text:         &client.TextQuery{Words: "sea", Fields: []string{"title"}},
	})
	if err != nil {
		return err
	}
	inEnglish, err := c.Search(ctx, "goods", "", &client.SearchOptions{
		Text: &client.TextQuery{Words: "shoe", Fields: []string{"description"}, Language: "en"},
	})
	if err != nil {
		return err
	}
	fmt.Println(byTitle.Total, inEnglish.Total) // 1 1

	// Should words never change what is found: they move the documents that have them up.
	_, err = c.HashSet(ctx, "goods:2", client.Field{Name: "description.en", Value: []byte("blue shoes")})
	if err != nil {
		return err
	}
	blueFirst, err := c.Search(ctx, "goods", "", &client.SearchOptions{
		Text:   &client.TextQuery{Words: "shoes", Fields: []string{"description"}},
		Should: &client.TextQuery{Words: "blue", Fields: []string{"description"}},
	})
	if err != nil {
		return err
	}
	fmt.Println(blueFirst.Total, blueFirst.Documents[0].Key) // 2 goods:2

	// The terms an analyzer makes of a text.
	terms, err := c.Analyze(ctx, client.IndexAnalyzer("goods", "prefixes"), []byte("Sea"))
	if err != nil {
		return err
	}
	for _, term := range terms {
		fmt.Println(string(term.Text)) // se, then sea
	}
	// end of the example
	if blueFirst.Total != 2 || blueFirst.Documents[0].Key != "goods:2" {
		return fmt.Errorf("want goods:2 first of 2, got %+v", blueFirst)
	}
	if byTitle.Total != 1 || inEnglish.Total != 1 || len(terms) != 2 {
		return fmt.Errorf("want 1, 1 and 2 terms, got %d, %d and %v", byTitle.Total, inEnglish.Total, terms)
	}
	return nil
}

func guideReadPageAfterPage(ctx context.Context, c *client.Client) error {
	// guide: read page after page
	options := client.SearchOptions{
		SortBy:        &client.SortKey{Field: "price"},
		Limit:         &client.Limit{Count: 100},
		WithPageToken: true,
	}
	for {
		page, err := c.Search(ctx, "shop", "*", &options)
		if err != nil {
			return err
		}
		for _, document := range page.Documents {
			fmt.Println(document.Key)
		}
		if len(page.PageToken) == 0 {
			break
		}
		options.After = page.PageToken
	}
	// end of the example
	return nil
}

func guideReadACursor(ctx context.Context, c *client.Client) error {
	// guide: read a cursor
	cur, err := c.OpenCursor(ctx, "shop", "*", 500, &client.AggregateOptions{
		Steps: []client.Step{client.Load("price"), client.SortBy(100000, client.Asc("@price"))},
	})
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	for {
		rows, err := cur.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		for _, row := range rows {
			fmt.Println(row.Get("price").String())
		}
	}
	// end of the example
	return nil
}

func TestGuideRuns(t *testing.T) {
	cl := startPartitions(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := guideConnectAndSearch(ctx, cl.target()); err != nil {
		t.Fatalf("connect and search: %v", err)
	}
	c := connect(t, cl.target())
	if err := guideSaveManyHashes(ctx, c); err != nil {
		t.Fatalf("save many hashes: %v", err)
	}
	if err := guideHandleErrors(ctx, c); err != nil {
		t.Fatalf("handle errors: %v", err)
	}
	if err := guideFilterAndSearchAText(ctx, c); err != nil {
		t.Fatalf("filter and search a text: %v", err)
	}
	// More than the 100 rows of a page, so that the example has to follow a token.
	many := make([]client.HashEntry, 150)
	for i := range many {
		many[i] = client.HashEntry{
			Key:    fmt.Sprintf("item:%d", i+1),
			Fields: []client.Field{{Name: "price", Value: []byte(fmt.Sprint(i))}},
		}
	}
	if report, err := c.HashSetMany(ctx, many); err != nil || report.Written != int64(len(many)) {
		t.Fatalf("save the hashes to page through: %+v, %v", report, err)
	}
	if err := guideReadPageAfterPage(ctx, c); err != nil {
		t.Fatalf("read page after page: %v", err)
	}
	if err := guideReadACursor(ctx, c); err != nil {
		t.Fatalf("read a cursor: %v", err)
	}
}

// examples returns the Go code blocks of the document that start with a "// guide:" line, as
// text with every line trimmed and the empty lines left out.
func examples(t *testing.T, document string) map[string]string {
	t.Helper()
	text, err := os.ReadFile(document)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, block := range regexp.MustCompile("(?s)```go\n(.*?)```").FindAllStringSubmatch(string(text), -1) {
		body := block[1]
		if !strings.HasPrefix(body, "// guide: ") {
			continue
		}
		name := strings.TrimSpace(strings.SplitN(strings.TrimPrefix(body, "// guide: "), "\n", 2)[0])
		out[name] = normalize(body)
	}
	return out
}

func normalize(code string) string {
	var lines []string
	for _, line := range strings.Split(code, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}

func TestGuideMatchesTheDocument(t *testing.T) {
	source, err := os.ReadFile("guide_test.go")
	if err != nil {
		t.Fatal(err)
	}
	// The part of each function between its "// guide:" line and "// end of the example", or
	// the end of the function.
	have := map[string]string{}
	for _, block := range regexp.MustCompile("(?s)(// guide: [^\n]*\n.*?)(?:// end of the example|\n}\n)").FindAllStringSubmatch(string(source), -1) {
		body := block[1]
		if strings.Contains(body, `"// guide: `) { // this very function
			continue
		}
		name := strings.TrimSpace(strings.TrimPrefix(strings.SplitN(body, "\n", 2)[0], "// guide: "))
		have[name] = normalize(body)
	}
	want := examples(t, "../../docs/CLIENTS.md")
	if len(want) != 6 {
		t.Fatalf("docs/CLIENTS.md has %d Go examples marked with // guide:, want 6: %v", len(want), want)
	}
	for name, code := range want {
		if have[name] != code {
			t.Errorf("example %q of docs/CLIENTS.md differs from guide_test.go.\ndocument:\n%s\n\nguide_test.go:\n%s", name, code, have[name])
		}
	}
}
