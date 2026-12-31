package rations

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// Should gives what the equal query string gives, by the index and by a key prefix, with every
// option of its own and next to the options before it in the request.
func TestShouldIsTheEqualQueryString(t *testing.T) {
	e := New()
	defer e.Close()
	const index = "объявления"
	err := e.CreateIndex(IndexDefinition{Name: index, Prefixes: []string{"d:"}, Fields: []IndexField{
		{Name: "title", Type: TextField},
		{Name: "d", Type: TextField, Languages: []FieldLanguage{{Code: "en", Analyzer: "english"}, {Code: "es", Analyzer: "spanish"}}},
		{Name: "g", Type: TagField},
	}})
	if err != nil {
		t.Fatal(err)
	}
	titles := []string{"red shoes", "blue shoes", "the hat", "靴 été shoes", "a\x00b"}
	for i := range 30 {
		fields := []Field{
			{"title", []byte(titles[i%len(titles)])},
			{"g", []byte([]string{"x", "y"}[i%2])},
			{"d.en", []byte([]string{"red leather", "shoes"}[i%2])},
		}
		if i%3 == 0 {
			fields = append(fields, Field{"d.es", []byte("zapatos red")})
		}
		if _, err := e.HashSet(fmt.Sprintf("d:%02d", i), fields...); err != nil {
			t.Fatal(err)
		}
	}
	text := func(words string, fields ...string) *TextQuery { return &TextQuery{Words: words, Fields: fields} }
	in := func(language, words string) *TextQuery {
		return &TextQuery{Words: words, Fields: []string{"d"}, Language: language}
	}
	for _, c := range []struct {
		query string
		opts  SearchOptions
		equal string
	}{
		{"", SearchOptions{Text: text("shoes", "title"), Should: text("red été", "title", "d")}, "@title:(shoes) ~@title|d:(red) ~@title|d:(été)"},
		{"", SearchOptions{Should: text("靴", "title")}, "~@title:(靴)"},
		{"shoes | hat", SearchOptions{Should: text("red")}, "(shoes | hat) ~red"},
		{"", SearchOptions{Should: text("red"), FieldFilters: []FieldFilter{TagFilter("g", "x")}}, "@g:{x} ~red"},
		{"", SearchOptions{Text: in("en", "red"), Should: in("en", "leather")}, "@d.en:(red) ~@d.en:(leather)"},
		{"", SearchOptions{Text: in("en", "red"), Should: in("es", "zapatos")}, "@d.en:(red) ~@d.es:(zapatos)"},
		{"", SearchOptions{Should: in("es", "zapatos")}, "~@d.es:(zapatos)"},
		{"", SearchOptions{Text: text("the", "title"), Should: text("red")}, "@title:(the) ~red"},
	} {
		c.opts.WithScores, c.opts.Dialect = true, 2
		c.opts.Highlight = &Highlight{}
		plain := SearchOptions{WithScores: true, Dialect: 2, Highlight: &Highlight{}}
		want, err := e.Search(index, c.equal, &plain)
		if err != nil {
			t.Fatalf("%s: %v", c.equal, err)
		}
		found, err := e.Search(index, c.query, &c.opts)
		if err != nil || !reflect.DeepEqual(found, want) {
			t.Errorf("%s: got %+v %v, want %+v", c.equal, found, err, want)
		}
		found, err = e.SearchPrefix("d:", c.query, &c.opts)
		if err != nil || !reflect.DeepEqual(found, want) {
			t.Errorf("%s by prefix: got %+v %v, want %+v", c.equal, found, err, want)
		}
	}
	for _, words := range []string{"", " ", "\x00", "~", "|", "\"", "🚗", strings.Repeat("a ", 2048)} {
		found, err := e.Search(index, "", &SearchOptions{Should: text(words)})
		if err != nil || found.Total != 30 {
			t.Errorf("%.10q: got %v %v", words, found, err)
		}
	}
	for _, bad := range []*TextQuery{
		text(strings.Repeat("a", 4097)), text("red", "g"), text("\xff"), text("red", "\xff"), in("fr", "red"), in("\xff", "red"),
	} {
		if _, err := e.Search(index, "", &SearchOptions{Should: bad}); err == nil {
			t.Errorf("%.10q in %q was taken", bad.Words, bad.Fields)
		}
	}
}
