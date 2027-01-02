package client_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/zinde-ai/rations/go/client"
)

// TestIndexLanguage: a text field without an analyzer follows the language of its index, also one that is added later.
func TestIndexLanguage(t *testing.T) {
	ctx := context.Background()
	cl := connect(t, startPartitions(t, 3).target())
	ok(t, cl.CreateIndex(ctx, client.IndexDefinition{
		Name:     "shop",
		Prefixes: []string{"s:"},
		Language: "spanish",
		Fields: []client.IndexField{
			{Name: "title", Type: client.TextField},
			{Name: "name", Type: client.TextField, Analyzer: "english"},
		},
	}))
	const count = 20
	for i := range count {
		must(cl.HashSet(ctx, fmt.Sprintf("s:%d", i),
			client.Field{Name: "title", Value: []byte("zapatos")},
			client.Field{Name: "name", Value: []byte("zapatos")},
			client.Field{Name: "body", Value: []byte("gatos")}))
	}
	ok(t, cl.AlterIndex(ctx, "shop", client.IndexField{Name: "body", Type: client.TextField}))

	info := must(cl.IndexInfo(ctx, "shop"))
	shown := ""
	for _, field := range info.Fields {
		shown += field.Name + "=" + field.Analyzer + " "
	}
	if shown != "title=spanish name=english body=spanish " {
		t.Errorf("fields: %s", shown)
	}
	for query, want := range map[string]uint64{
		"zapato": count,
		// The Spanish stem finds it, the English one does not.
		"@title:zapata": count,
		"@name:zapata":  0,
		"@body:gata":    count,
	} {
		if found := must(cl.Search(ctx, "shop", query, nil)); found.Total != want {
			t.Errorf("%s: found %d, want %d", query, found.Total, want)
		}
	}
}

func TestUnknownIndexLanguage(t *testing.T) {
	ctx := context.Background()
	cl := connect(t, startPartitions(t, 1).target())
	err := cl.CreateIndex(ctx, client.IndexDefinition{
		Name: "shop", Language: "klingon", Fields: []client.IndexField{{Name: "t", Type: client.TagField}},
	})
	if err == nil || !strings.Contains(err.Error(), "the language klingon is not supported by Rations") {
		t.Fatalf("got %v", err)
	}
	if names := must(cl.ListIndexes(ctx)); len(names) != 0 {
		t.Fatalf("indexes: %v", names)
	}
}
