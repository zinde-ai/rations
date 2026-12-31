package rations

import (
	"slices"
	"testing"
)

func TestFoldAccents(t *testing.T) {
	e := New()
	t.Cleanup(func() { _ = e.Close() })
	definition := AnalyzerDef{
		Tokenizer: Tokenizer{Kind: StandardTokenizer},
		Filters:   []AnalyzerFilter{Lowercase, FoldAccents},
	}
	terms, err := e.Analyze(InlineAnalyzer(definition), []byte("CAFÉ"))
	if err != nil || len(terms) != 1 || string(terms[0].Text) != "cafe" || terms[0].End != 5 {
		t.Fatalf("Analyze CAFÉ = %+v, %v", terms, err)
	}
	if err := e.CreateIndex(IndexDefinition{
		Name:      "coffee",
		Fields:    []IndexField{{Name: "title", Type: TextField, Analyzer: "folded"}},
		Analyzers: []NamedAnalyzer{{Name: "folded", Definition: definition}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, entry := range [][2]string{{"accented", "café"}, {"plain", "cafe"}} {
		if _, err := e.HashSet(entry[0], Field{Name: "title", Value: []byte(entry[1])}); err != nil {
			t.Fatal(err)
		}
	}
	for _, spelling := range []string{"cafe", "café"} {
		page, err := e.Search("coffee", spelling, &SearchOptions{})
		if err != nil {
			t.Fatal(err)
		}
		keys := keysOf(page)
		slices.Sort(keys)
		if !slices.Equal(keys, []string{"accented", "plain"}) {
			t.Fatalf("search %q = %v", spelling, keys)
		}
	}
}
