package rations

import (
	"fmt"
	"strings"
	"testing"
)

// TestIndexLanguage: a text field without an analyzer follows the language of its index, also one that is added later.
func TestIndexLanguage(t *testing.T) {
	e := New()
	defer e.Close()
	if err := e.CreateIndex(IndexDefinition{
		Name:     "shop",
		Language: "spanish",
		Fields: []IndexField{
			{Name: "title", Type: TextField},
			{Name: "name", Type: TextField, Analyzer: "english"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.HashSet("s:1", Field{"title", []byte("zapatos")}, Field{"name", []byte("zapatos")},
		Field{"body", []byte("gatos")}); err != nil {
		t.Fatal(err)
	}
	if err := e.AlterIndex("shop", IndexField{Name: "body", Type: TextField}); err != nil {
		t.Fatal(err)
	}
	for query, want := range map[string]string{
		"zapato": "[s:1]",
		// The Spanish stem finds it, the English one does not.
		"@title:zapata": "[s:1]",
		"@name:zapata":  "[]",
		"@body:gata":    "[s:1]",
	} {
		found, err := e.Search("shop", query, nil)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		if got := fmt.Sprint(keysOf(found)); got != want {
			t.Errorf("%s: found %v, want %s", query, got, want)
		}
	}
}

func TestUnknownIndexLanguage(t *testing.T) {
	e := New()
	defer e.Close()
	err := e.CreateIndex(IndexDefinition{Name: "shop", Language: "klingon", Fields: []IndexField{{Name: "t", Type: TagField}}})
	if err == nil || !strings.Contains(err.Error(), "the language klingon is not supported by Rations") {
		t.Fatalf("got %v", err)
	}
	if names, err := e.ListIndexes(); err != nil || len(names) != 0 {
		t.Fatalf("indexes: %v %v", names, err)
	}
}
