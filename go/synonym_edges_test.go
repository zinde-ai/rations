package rations

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func synonymEngine(t *testing.T) *Engine {
	t.Helper()
	e := New()
	t.Cleanup(func() { _ = e.Close() })
	if err := e.CreateIndex(IndexDefinition{Name: "объявления", Fields: []IndexField{{Name: "title", Type: TextField}}}); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestSynonymsWithOddNamesAndWords(t *testing.T) {
	e := synonymEngine(t)
	const index = "объявления"
	for key, title := range map[string]string{"1": "東京タワー", "2": "used car", "3": "ÉCOLE"} {
		if _, err := e.HashSet(key, Field{"title", []byte(title)}); err != nil {
			t.Fatal(err)
		}
	}
	want := []SynonymGroup{
		{Name: "", Words: []string{"a1"}},
		{Name: " two words ", Words: []string{"a|(b", "@title:x", "-x", "*", "!!!"}},
		{Name: "nul\x00", Words: []string{"a\x00b"}},
		{Name: "nul\x00\x00", Words: []string{"x", "x"}},
		{Name: "東京 🚗", Words: []string{"東京タワー", "🚗", "car", "école"}},
	}
	for i := len(want) - 1; i >= 0; i-- {
		if err := e.SetSynonymGroup(index, want[i].Name, want[i].Words...); err != nil {
			t.Fatalf("%q: %v", want[i].Name, err)
		}
	}
	if got, err := e.SynonymGroups(index); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("groups: %q %v", got, err)
	}
	result, err := e.Search(index, "car", nil)
	if err != nil || result.Total != 3 {
		t.Fatalf("search: %v %v", result, err)
	}
	for _, word := range []string{"a\u00a0b", "a\u3000b", "a\u2028b", "a\tb", ""} {
		if err := e.SetSynonymGroup(index, "bad", "ok", word); err == nil {
			t.Fatalf("%q was taken", word)
		}
	}
	// Bytes that are not UTF-8 are refused, wherever they stand.
	for _, call := range []error{
		e.SetSynonymGroup(index, "\xff", "a"),
		e.SetSynonymGroup(index, "g", "\xff"),
		e.SetSynonymGroup("\xff", "g", "a"),
		e.DeleteSynonymGroup(index, "\xff"),
	} {
		if call == nil {
			t.Fatal("bytes that are not UTF-8 were taken")
		}
	}
	if _, err := e.SynonymGroups("\xff"); err == nil {
		t.Fatal("bytes that are not UTF-8 were taken")
	}
	if got, err := e.SynonymGroups(index); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("groups after the refused calls: %q %v", got, err)
	}
}

func TestSynonymGroupsOverFourMebibytes(t *testing.T) {
	e := synonymEngine(t)
	const index = "объявления"
	want := make([]SynonymGroup, 50)
	for g := range want {
		words := make([]string, 100)
		for w := range words {
			words[w] = fmt.Sprintf("g%02dw%02d%s", g, w, strings.Repeat("x", 1000))
		}
		want[g] = SynonymGroup{Name: fmt.Sprintf("g%02d", g), Words: words}
		if err := e.SetSynonymGroup(index, want[g].Name, words...); err != nil {
			t.Fatal(err)
		}
	}
	got, err := e.SynonymGroups(index)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%d groups, %v", len(got), err)
	}
	if err := e.SetSynonymGroup(index, "g00", make([]string, 101)...); err == nil {
		t.Fatal("101 words were taken")
	}
}

func TestSynonymsChangeWhileSearchesRun(t *testing.T) {
	e := synonymEngine(t)
	const index = "объявления"
	for i := 0; i < 20; i++ {
		title := []string{"car", "auto"}[i%2]
		if _, err := e.HashSet(fmt.Sprint(i), Field{"title", []byte(title)}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for n := 0; n < 4; n++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				name := fmt.Sprint(n)
				if err := e.SetSynonymGroup(index, name, "car", "auto"); err != nil {
					t.Error(err)
				}
				if err := e.DeleteSynonymGroup(index, name); err != nil {
					t.Error(err)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				result, err := e.Search(index, "car", nil)
				if err != nil || (result.Total != 10 && result.Total != 20) {
					t.Errorf("search: %v %v", result, err)
					return
				}
				if _, err := e.SynonymGroups(index); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	if got, err := e.SynonymGroups(index); err != nil || len(got) != 0 {
		t.Fatalf("groups left: %v %v", got, err)
	}
}
