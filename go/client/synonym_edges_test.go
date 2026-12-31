package client_test

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	client "github.com/zinde-ai/rations/go/client"
)

// Groups whose list and definition are over 4 MiB, through three partitions, and odd names.
func TestSynonymGroupsOverFourMebibytes(t *testing.T) {
	cl := startPartitions(t, 3)
	c := connect(t, cl.target(), client.WithTimeout(time.Minute))
	ctx := context.Background()
	const index = "объявления 🚗"
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{
		Name: index, Fields: []client.IndexField{{Name: "title", Type: client.TextField}},
	}))
	word := func(g, w int) string { return fmt.Sprintf("g%02dw%02d%s", g, w, strings.Repeat("x", 1000)) }
	for i := 0; i < 30; i++ {
		must(c.HashSet(ctx, fmt.Sprintf("k:%d", i), client.Field{Name: "title", Value: []byte(word(49, 99))}))
	}
	want := make([]client.SynonymGroup, 50)
	for g := range want {
		words := make([]string, 100)
		for w := range words {
			words[w] = word(g, w)
		}
		want[g] = client.SynonymGroup{Name: fmt.Sprintf("né %02d", g), Words: words}
		ok(t, c.SetSynonymGroup(ctx, index, want[g].Name, words...))
	}
	if got := must(c.SynonymGroups(ctx, index)); !reflect.DeepEqual(got, want) {
		t.Fatalf("%d groups", len(got))
	}
	if got := must(c.Search(ctx, index, word(49, 0), nil)).Total; got != 30 {
		t.Fatalf("with the group: %d", got)
	}
	ok(t, c.DeleteSynonymGroup(ctx, index, "né 49"))
	if got := must(c.Search(ctx, index, word(49, 0), nil)).Total; got != 0 {
		t.Fatalf("without the group: %d", got)
	}
	if err := c.DeleteSynonymGroup(ctx, index, "né 49"); !client.IsInvalidArgument(err) {
		t.Fatalf("a second delete: %v", err)
	}
	if err := c.SetSynonymGroup(ctx, index, "g", "a\u3000b"); !client.IsInvalidArgument(err) {
		t.Fatalf("a word with an ideographic space: %v", err)
	}
	if err := c.SetSynonymGroup(ctx, index, "g", "\xff"); err == nil {
		t.Fatal("bytes that are not UTF-8 were taken")
	}
}
