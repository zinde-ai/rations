package client_test

import (
	"context"
	"slices"
	"testing"

	"github.com/zinde-ai/rations/go/client"
	"github.com/zinde-ai/rations/go/client/pb"
)

func TestFoldAccents(t *testing.T) {
	if int(client.FoldAccents) != 4 || pb.AnalyzerFilter_ANALYZER_FILTER_FOLD_ACCENTS != 4 {
		t.Fatal("fold_accents must use protobuf value 4")
	}
	ctx := context.Background()
	cl := connect(t, startPartitions(t, 3).target())
	definition := client.AnalyzerDef{
		Tokenizer: client.Tokenizer{Kind: client.StandardTokenizer},
		Filters:   []client.AnalyzerFilter{client.Lowercase, client.FoldAccents},
	}
	terms, err := cl.Analyze(ctx, client.InlineAnalyzer(definition), []byte("CAFÉ"))
	if err != nil || len(terms) != 1 || string(terms[0].Text) != "cafe" || terms[0].End != 5 {
		t.Fatalf("Analyze CAFÉ = %+v, %v", terms, err)
	}
	if err := cl.CreateIndex(ctx, client.IndexDefinition{
		Name:      "coffee",
		Fields:    []client.IndexField{{Name: "title", Type: client.TextField, Analyzer: "folded"}},
		Analyzers: []client.NamedAnalyzer{{Name: "folded", Definition: definition}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, entry := range [][2]string{{"accented", "café"}, {"plain", "cafe"}} {
		if _, err := cl.HashSet(ctx, entry[0], client.Field{Name: "title", Value: []byte(entry[1])}); err != nil {
			t.Fatal(err)
		}
	}
	for _, spelling := range []string{"cafe", "café"} {
		page, err := cl.Search(ctx, "coffee", spelling, &client.SearchOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var keys []string
		for _, doc := range page.Documents {
			keys = append(keys, doc.Key)
		}
		slices.Sort(keys)
		if !slices.Equal(keys, []string{"accented", "plain"}) {
			t.Fatalf("search %q = %v", spelling, keys)
		}
	}
}
