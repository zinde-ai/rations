package client_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/zinde-ai/rations/go/client"
	"github.com/zinde-ai/rations/go/client/pb"
)

func connect(t *testing.T, target string, opts ...client.Option) *client.Client {
	t.Helper()
	opts = append([]client.Option{client.WithWaitForConnection(), client.WithTimeout(5 * time.Second)}, opts...)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := client.New(ctx, target, opts...)
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// must returns the value of a call that has to succeed; a failure panics, which fails the test
// with the error (this lets a call be written inside an expression).
func must[T any](v T, err error) T {
	if err != nil {
		panic(fmt.Sprintf("call failed: %v", err))
	}
	return v
}

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
}

func TestSingleNodeIndexesAndAliases(t *testing.T) {
	cl := startPartitions(t, 1)
	c := connect(t, cl.target())
	ctx := context.Background()

	weight := 2.0
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{
		Name:     "shop",
		Prefixes: []string{"item:"},
		Fields: []client.IndexField{
			{Name: "title", Type: client.TextField, Weight: &weight},
			{Name: "cat", Type: client.TagField, Separator: "|", Sortable: true},
			{Name: "price", Type: client.NumericField, Sortable: true},
		},
	}))
	err := c.CreateIndex(ctx, client.IndexDefinition{Name: "shop", Fields: []client.IndexField{{Name: "x", Type: client.TextField}}})
	if !client.IsAlreadyExists(err) {
		t.Fatalf("creating twice: want ALREADY_EXISTS, got %v", err)
	}
	err = c.CreateIndex(ctx, client.IndexDefinition{Name: "bad"})
	if !client.IsInvalidArgument(err) {
		t.Fatalf("an index without fields: want INVALID_ARGUMENT, got %v", err)
	}

	ok(t, c.AlterIndex(ctx, "shop", client.IndexField{Name: "brand", Type: client.TagField}))
	names := must(c.ListIndexes(ctx))
	if len(names) != 1 || names[0] != "shop" {
		t.Fatalf("ListIndexes = %v", names)
	}

	for i, cat := range []string{"shoes", "hats", "shoes"} {
		must(c.HashSet(ctx, fmt.Sprintf("item:%d", i),
			client.Field{Name: "title", Value: []byte("red " + cat)},
			client.Field{Name: "cat", Value: []byte(cat)},
			client.Field{Name: "price", Value: []byte(fmt.Sprint(10 * (i + 1)))}))
	}
	info := must(c.IndexInfo(ctx, "shop"))
	if info.Name != "shop" || info.NumDocs != 3 || len(info.Prefixes) != 1 || info.Prefixes[0] != "item:" {
		t.Fatalf("IndexInfo = %+v", info)
	}
	if len(info.Fields) != 4 || info.Fields[0].Name != "title" || info.Fields[0].Type != client.TextField ||
		info.Fields[0].Weight == nil || *info.Fields[0].Weight != 2 || info.Fields[1].Separator != "|" || !info.Fields[1].Sortable {
		t.Fatalf("IndexInfo fields = %+v", info.Fields)
	}

	vals := must(c.TagValues(ctx, "shop", "cat"))
	if fmt.Sprint(vals) != "[hats shoes]" {
		t.Fatalf("TagValues = %v", vals)
	}
	_, err = c.TagValues(ctx, "shop", "nope")
	if !client.IsNotFound(err) {
		t.Fatalf("tag values of an unknown field: want NOT_FOUND, got %v", err)
	}

	ok(t, c.AddAlias(ctx, "store", "shop"))
	if info := must(c.IndexInfo(ctx, "store")); info.Name != "shop" {
		t.Fatalf("IndexInfo through the alias = %+v", info)
	}
	if err := c.AddAlias(ctx, "store", "shop"); !client.IsAlreadyExists(err) {
		t.Fatalf("adding an alias twice: want ALREADY_EXISTS, got %v", err)
	}
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{Name: "shop2", Fields: []client.IndexField{{Name: "t", Type: client.TextField}}}))
	ok(t, c.UpdateAlias(ctx, "store", "shop2"))
	if info := must(c.IndexInfo(ctx, "store")); info.Name != "shop2" {
		t.Fatalf("alias after the update = %+v", info)
	}
	ok(t, c.DeleteAlias(ctx, "store"))
	if _, err := c.IndexInfo(ctx, "store"); !client.IsNotFound(err) {
		t.Fatalf("IndexInfo of a deleted alias: want NOT_FOUND, got %v", err)
	}

	ok(t, c.DropIndex(ctx, "shop2", false))
	ok(t, c.DropIndex(ctx, "shop", true))
	if err := c.DropIndex(ctx, "shop", false); !client.IsNotFound(err) {
		t.Fatalf("dropping twice: want NOT_FOUND, got %v", err)
	}
	if n := must(c.Exists(ctx, "item:0", "item:1", "item:2")); n != 0 {
		t.Fatalf("DD left %d hashes", n)
	}
}

func TestSingleNodeHashesAndKeys(t *testing.T) {
	cl := startPartitions(t, 1)
	c := connect(t, cl.target())
	ctx := context.Background()

	added := must(c.HashSet(ctx, "h", client.Field{Name: "a", Value: []byte("1")}, client.Field{Name: "b", Value: []byte("two")}))
	if added != 2 {
		t.Fatalf("HashSet added %d", added)
	}
	if v, found := must2(c.HashGet(ctx, "h", "b")); !found || string(v) != "two" {
		t.Fatalf("HashGet = %q %v", v, found)
	}
	if _, found := must2(c.HashGet(ctx, "h", "zzz")); found {
		t.Fatal("HashGet found a missing field")
	}
	if _, found := must2(c.HashGet(ctx, "missing", "a")); found {
		t.Fatal("HashGet found a missing key")
	}
	got := must(c.HashGetMany(ctx, "h", "a", "nope", "b"))
	if len(got) != 3 || string(got[0]) != "1" || got[1] != nil || string(got[2]) != "two" {
		t.Fatalf("HashGetMany = %q", got)
	}
	all := must(c.HashGetAll(ctx, "h"))
	sort.Slice(all, func(i, j int) bool { return all[i].Name < all[j].Name })
	if len(all) != 2 || all[0].Name != "a" || string(all[1].Value) != "two" {
		t.Fatalf("HashGetAll = %v", all)
	}
	if !must(c.HashHas(ctx, "h", "a")) || must(c.HashHas(ctx, "h", "x")) {
		t.Fatal("HashHas")
	}
	if n := must(c.HashLen(ctx, "h")); n != 2 {
		t.Fatalf("HashLen = %d", n)
	}
	keys := must(c.HashFieldNames(ctx, "h"))
	sort.Strings(keys)
	if fmt.Sprint(keys) != "[a b]" {
		t.Fatalf("HashFieldNames = %v", keys)
	}
	if vals := must(c.HashFieldValues(ctx, "h")); len(vals) != 2 {
		t.Fatalf("HashFieldValues = %q", vals)
	}
	if n := must(c.HashFieldLen(ctx, "h", "b")); n != 3 {
		t.Fatalf("HashFieldLen = %d", n)
	}
	if !must(c.HashSetIfAbsent(ctx, "h", "c", []byte("x"))) || must(c.HashSetIfAbsent(ctx, "h", "c", []byte("y"))) {
		t.Fatal("HashSetIfAbsent")
	}
	if n := must(c.HashIncrement(ctx, "h", "n", 5)); n != 5 {
		t.Fatalf("HashIncrement = %d", n)
	}
	if n := must(c.HashIncrement(ctx, "h", "n", -2)); n != 3 {
		t.Fatalf("HashIncrement = %d", n)
	}
	if s := must(c.HashIncrementFloat(ctx, "h", "f", 1.5)); s != "1.5" {
		t.Fatalf("HashIncrementFloat = %q", s)
	}
	count := int64(2)
	if f := must(c.HashRandomFields(ctx, "h", &count)); len(f) != 2 || f[0].Value == nil {
		t.Fatalf("HashRandomFields = %v", f)
	}
	if f := must(c.HashRandomFields(ctx, "h", nil)); len(f) != 1 {
		t.Fatalf("HashRandomFields without count = %v", f)
	}
	if f := must(c.HashFieldsMatching(ctx, "h", "[ab]")); len(f) != 2 {
		t.Fatalf("HashFieldsMatching = %v", f)
	}
	if n := must(c.HashRemove(ctx, "h", "a", "zzz")); n != 1 {
		t.Fatalf("HashRemove = %d", n)
	}

	// A write to a hash that does not exist yet and a wrong type are errors of the call.
	if _, err := c.HashIncrement(ctx, "h", "b", 1); !client.IsInvalidArgument(err) {
		t.Fatalf("HINCRBY on text: want INVALID_ARGUMENT, got %v", err)
	}

	must(c.HashSet(ctx, "item:x", client.Field{Name: "k", Value: []byte("v")}))
	if n := must(c.Exists(ctx, "h", "item:x", "gone")); n != 2 {
		t.Fatalf("Exists = %d", n)
	}
	found := must(c.ListKeys(ctx, "item:*"))
	if len(found) != 1 || found[0] != "item:x" {
		t.Fatalf("Keys = %v", found)
	}

	if _, hasTTL, err := c.TTL(ctx, "h"); err != nil || hasTTL {
		t.Fatalf("TTL of a key with no expiry = %v %v", hasTTL, err)
	}
	if !must(c.Expire(ctx, "h", 100*time.Second)) {
		t.Fatal("Expire on an existing key")
	}
	if left, hasTTL, err := c.TTL(ctx, "h"); err != nil || !hasTTL || left <= 90*time.Second || left > 100*time.Second {
		t.Fatalf("TTL = %v %v %v", left, hasTTL, err)
	}
	if !must(c.Persist(ctx, "h")) || must(c.Persist(ctx, "h")) {
		t.Fatal("Persist")
	}
	if !must(c.ExpireAt(ctx, "h", time.Now().Add(time.Hour))) {
		t.Fatal("ExpireAt on an existing key")
	}
	if must(c.Expire(ctx, "nokey", time.Minute)) {
		t.Fatal("Expire on a missing key")
	}
	if n := must(c.Delete(ctx, "h", "item:x", "gone")); n != 2 {
		t.Fatalf("Del = %d", n)
	}
}

func TestHashSetManyThenSearch(t *testing.T) {
	cl := startPartitions(t, 3)
	c := connect(t, cl.target())
	ctx := context.Background()
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{
		Name:     "shop",
		Prefixes: []string{"item:"},
		Fields: []client.IndexField{
			{Name: "title", Type: client.TextField},
			{Name: "price", Type: client.NumericField, Sortable: true},
		},
	}))
	field := func(name, value string) client.Field {
		return client.Field{Name: name, Value: []byte(value)}
	}
	report := must(c.HashSetMany(ctx, []client.HashEntry{
		{Key: "item:1", Fields: []client.Field{field("title", "red shoes"), field("price", "30")}},
		{Key: "item:2", Fields: []client.Field{field("title", "blue shoes"), field("price", "20")}},
		{Key: "item:3", Fields: []client.Field{field("title", "red hat"), field("price", "cheap")}},
		{Key: "item:4"},
		{Key: "item:2", Fields: []client.Field{field("title", "red boots")}},
		{Key: "other", Fields: []client.Field{field("title", "red")}},
	}))
	if report.Written != 4 || report.NewFields != 5 || len(report.Rejected) != 2 {
		t.Fatalf("HashSetMany = %+v", report)
	}
	if report.Rejected[0].Key != "item:3" || report.Rejected[1].Key != "item:4" {
		t.Fatalf("rejected %+v", report.Rejected)
	}
	_, err := c.HashSet(ctx, "item:3", field("price", "cheap"))
	if want := status.Convert(err).Message(); err == nil || report.Rejected[0].Reason != want {
		t.Fatalf("rejected because %q, want %q", report.Rejected[0].Reason, want)
	}
	found := must(c.Search(ctx, "shop", "red", &client.SearchOptions{SortBy: &client.SortKey{Field: "price"}}))
	if found.Total != 2 || found.Documents[0].Key != "item:2" || found.Documents[1].Key != "item:1" {
		t.Fatalf("Search = %+v", found)
	}
	// Text that is not UTF-8 cannot be sent: it is refused here, and listed in input order.
	report = must(c.HashSetMany(ctx, []client.HashEntry{
		{Key: "item:5"},
		{Key: "bad\xff", Fields: []client.Field{field("title", "red")}},
		{Key: "item:6", Fields: []client.Field{field("title", "green shoes")}},
		{Key: "item:7", Fields: []client.Field{field("title", "red"), field("bad\xff", "x")}},
		{Key: "item:8", Fields: []client.Field{field("price", "cheap")}},
	}))
	var refused []string
	for _, r := range report.Rejected {
		refused = append(refused, r.Key)
	}
	if want := []string{"item:5", "bad\xff", "item:7", "item:8"}; report.Written != 1 || !slices.Equal(refused, want) {
		t.Fatalf("HashSetMany with text that is not UTF-8 = %+v", report)
	}
	report = must(c.HashSetMany(ctx, []client.HashEntry{{Key: "\xff", Fields: []client.Field{field("a", "1")}}}))
	if report.Written != 0 || len(report.Rejected) != 1 {
		t.Fatalf("HashSetMany with nothing to send = %+v", report)
	}
	if report := must(c.HashSetMany(ctx, nil)); report.Written != 0 || report.Rejected != nil {
		t.Fatalf("HashSetMany of nothing = %+v", report)
	}
}

func TestHashSetManySplitsBigInputs(t *testing.T) {
	cl := startPartitions(t, 3)
	c := connect(t, cl.target())
	ctx := context.Background()
	value := []client.Field{{Name: "v", Value: bytes.Repeat([]byte("x"), 100_000)}}
	var entries []client.HashEntry
	for i := range 100 {
		entries = append(entries, client.HashEntry{Key: fmt.Sprintf("big:%d", i), Fields: value})
	}
	// The last entry changes the first hash, in another request.
	entries = append(entries, client.HashEntry{Key: "big:0", Fields: []client.Field{{Name: "v", Value: []byte("last")}}})
	report := must(c.HashSetMany(ctx, entries))
	if report.Written != 101 || report.NewFields != 100 || report.Rejected != nil {
		t.Fatalf("HashSetMany = %+v", report)
	}
	if v, _ := must2(c.HashGet(ctx, "big:0", "v")); string(v) != "last" {
		t.Fatalf("big:0 has %d bytes, want the last value", len(v))
	}
	for i := 1; i < 100; i++ {
		if n := must(c.HashFieldLen(ctx, fmt.Sprintf("big:%d", i), "v")); n != 100_000 {
			t.Fatalf("big:%d has %d bytes", i, n)
		}
	}

	// An entry too big for any request fails, and the report and the error tell what was done.
	huge := []client.Field{{Name: "v", Value: bytes.Repeat([]byte("x"), 5<<20)}}
	report, err := c.HashSetMany(ctx, []client.HashEntry{
		{Key: "small", Fields: []client.Field{{Name: "v", Value: []byte("1")}}},
		{Key: "huge", Fields: huge},
	})
	s := status.Convert(err)
	if done := "(the first 1 of 2 entries are done, 1 of them written)"; s.Code() != codes.OutOfRange || !strings.HasSuffix(s.Message(), done) {
		t.Fatalf("an entry of 5 MiB: %v", err)
	}
	if report.Written != 1 {
		t.Fatalf("the report of a failed call = %+v", report)
	}
}

// Tens of thousands of refused entries over two requests, some refused by the client and some by
// the server, with an answer of more than 4 MiB.
func TestHashSetManyReportsManyRejectedInOrder(t *testing.T) {
	cl := startPartitions(t, 3)
	c := connect(t, cl.target(), client.WithTimeout(time.Minute))
	var entries []client.HashEntry
	var want []string
	for i := range 70_000 {
		e := client.HashEntry{Key: fmt.Sprintf("%040d", i)}
		switch {
		case i%1000 == 0:
			e.Fields = []client.Field{{Name: "f", Value: []byte("1")}}
		case i%7 == 0:
			e.Key += "\xff"
		}
		if i%1000 != 0 {
			want = append(want, e.Key)
		}
		entries = append(entries, e)
	}
	report := must(c.HashSetMany(context.Background(), entries))
	if report.Written != 70 || report.NewFields != 70 || len(report.Rejected) != len(want) {
		t.Fatalf("written %d, new %d, rejected %d, want 70, 70, %d", report.Written, report.NewFields, len(report.Rejected), len(want))
	}
	for i, r := range report.Rejected {
		if r.Key != want[i] || r.Reason == "" {
			t.Fatalf("rejected[%d] = %q, want the key %q", i, r, want[i])
		}
	}
}

// Entries over the split size and under the server's limit, also after a broken connection.
func TestHashSetManyTakesEntriesBetweenTheSplitAndTheLimit(t *testing.T) {
	cl := startPartitions(t, 3)
	proxy := newFlakyProxy(t, cl.addrs()[0])
	c := connect(t, "dns:///"+proxy.addr)
	ctx := context.Background()
	field := func(name, value string) client.Field {
		return client.Field{Name: name, Value: []byte(value)}
	}
	big := strings.Repeat("x", 4<<20-1000)
	var entries []client.HashEntry
	for i := range 6 {
		key := fmt.Sprintf("k:%d", i)
		entries = append(entries,
			client.HashEntry{Key: key, Fields: []client.Field{field("v", "before"), field("w", "before")}},
			client.HashEntry{Key: key, Fields: []client.Field{field("v", big), field("w", "big")}},
			client.HashEntry{Key: key, Fields: []client.Field{field("w", "after")}})
	}
	must(c.HashSet(ctx, "warm", field("a", "1")))
	report := must(c.HashSetMany(ctx, entries))
	if report.Written != 18 || report.NewFields != 12 || report.Rejected != nil {
		t.Fatalf("HashSetMany = %+v", report)
	}
	proxy.dropNext(1)
	if report := must(c.HashSetMany(ctx, entries[1:2])); report.Written != 1 || proxy.dropped.Load() != 1 {
		t.Fatalf("after a broken connection: %+v, %d dropped", report, proxy.dropped.Load())
	}
	for i := range 6 {
		key, w := fmt.Sprintf("k:%d", i), "after"
		if i == 0 {
			w = "big"
		}
		if n := must(c.HashFieldLen(ctx, key, "v")); n != int64(len(big)) {
			t.Fatalf("%s has %d bytes", key, n)
		}
		if v, _ := must2(c.HashGet(ctx, key, "w")); string(v) != w {
			t.Fatalf("%s w = %q, want %q", key, v, w)
		}
	}
}

// A context cancelled in the middle of a load: the report and the error count the same entries,
// all of them are stored, and the load can be made again.
func TestHashSetManyCancelledInTheMiddle(t *testing.T) {
	cl := startPartitions(t, 1)
	c := connect(t, cl.target())
	bg := context.Background()
	value := []client.Field{{Name: "v", Value: bytes.Repeat([]byte("x"), 2<<20)}}
	var entries []client.HashEntry
	for i := range 40 {
		entries = append(entries, client.HashEntry{Key: fmt.Sprintf("big:%d", i), Fields: value})
	}
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	go func() {
		// Once the third request is stored the second is certainly done.
		for bg.Err() == nil {
			if n, err := c.HashLen(bg, "big:2"); err != nil || n > 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		cancel()
	}()
	report, err := c.HashSetMany(ctx, entries)
	if status.Code(err) != codes.Canceled {
		t.Fatalf("a cancelled load: %+v %v", report, err)
	}
	done := report.Written
	want := fmt.Sprintf("(the first %d of 40 entries are done, %d of them written)", done, done)
	if done < 2 || done >= 40 || !strings.HasSuffix(status.Convert(err).Message(), want) {
		t.Fatalf("report %+v, error %v", report, err)
	}
	for i := range done {
		if n := must(c.HashFieldLen(bg, fmt.Sprintf("big:%d", i), "v")); n != 2<<20 {
			t.Fatalf("big:%d has %d bytes", i, n)
		}
	}
	if report := must(c.HashSetMany(bg, entries)); report.Written != 40 || report.NewFields > 40-done {
		t.Fatalf("the load made again = %+v", report)
	}
}

// must2 is must for a call with two values.
func must2[A, B any](a A, b B, err error) (A, B) {
	if err != nil {
		panic(fmt.Sprintf("call failed: %v", err))
	}
	return a, b
}

// TestIndexInfoSize reads the estimated size of an index, which grows with its records.
func TestIndexInfoSize(t *testing.T) {
	cl := startPartitions(t, 2)
	c := connect(t, cl.target())
	ctx := context.Background()
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{
		Name: "idx", Fields: []client.IndexField{{Name: "t", Type: client.TagField}},
	}))
	empty := must(c.IndexInfo(ctx, "idx"))
	for i := 0; i < 50; i++ {
		must(c.HashSet(ctx, fmt.Sprintf("k:%d", i), client.Field{Name: "t", Value: []byte(fmt.Sprint(i % 5))}))
	}
	info := must(c.IndexInfo(ctx, "idx"))
	if info.DataBytes <= empty.DataBytes || info.IndexBytes <= empty.IndexBytes {
		t.Fatalf("size: %+v, and %+v when empty", info, empty)
	}
}

// TestPartitionsAnyPodAnswers writes through the client (which spreads calls over the pods)
// and reads every key back through each pod on its own.
func TestPartitionsAnyPodAnswers(t *testing.T) {
	cl := startPartitions(t, 3)
	all := connect(t, cl.target())
	ctx := context.Background()

	ok(t, all.CreateIndex(ctx, client.IndexDefinition{
		Name: "idx", Prefixes: []string{"k:"},
		Fields: []client.IndexField{{Name: "n", Type: client.NumericField}},
	}))
	const keys = 60
	for i := 0; i < keys; i++ {
		must(all.HashSet(ctx, fmt.Sprintf("k:%d", i), client.Field{Name: "n", Value: []byte(fmt.Sprint(i))}))
	}
	for _, addr := range cl.addrs() {
		one := connect(t, "dns:///"+addr)
		for i := 0; i < keys; i++ {
			v, found := must2(one.HashGet(ctx, fmt.Sprintf("k:%d", i), "n"))
			if !found || string(v) != fmt.Sprint(i) {
				t.Fatalf("pod %s: k:%d = %q %v", addr, i, v, found)
			}
		}
		// The index spans every partition, whichever pod is asked.
		if info := must(one.IndexInfo(ctx, "idx")); info.NumDocs != keys {
			t.Fatalf("pod %s: NumDocs = %d, want %d", addr, info.NumDocs, keys)
		}
		if names := must(one.ListIndexes(ctx)); len(names) != 1 {
			t.Fatalf("pod %s: ListIndexes = %v", addr, names)
		}
		if got := must(one.ListKeys(ctx, "k:*")); len(got) != keys {
			t.Fatalf("pod %s: Keys = %d", addr, len(got))
		}
		if n := must(one.Exists(ctx, "k:1", "k:2", "k:3", "nope")); n != 3 {
			t.Fatalf("pod %s: Exists = %d", addr, n)
		}
	}
}

// TestStoppedPodIsSkipped stops a pod of a partition with replicas and keeps calling: reads,
// repeatable writes and writes that must not repeat all go on through the pods left.
func TestStoppedPodIsSkipped(t *testing.T) {
	cl := startReplicated(t, 2)
	c := connect(t, cl.target(), client.WithBackoff(20*time.Millisecond, 200*time.Millisecond))
	ctx := context.Background()

	ok(t, c.CreateIndex(ctx, client.IndexDefinition{Name: "idx", Prefixes: []string{"k:"}, Fields: []client.IndexField{{Name: "n", Type: client.NumericField}}}))
	for i := 0; i < 20; i++ {
		must(c.HashSet(ctx, fmt.Sprintf("k:%d", i), client.Field{Name: "n", Value: []byte(fmt.Sprint(i))}))
	}

	cl.pods[2].stop() // a replica

	for round := 0; round < 3; round++ {
		for i := 0; i < 20; i++ {
			key := fmt.Sprintf("k:%d", i)
			if v, found := must2(c.HashGet(ctx, key, "n")); !found || string(v) != fmt.Sprint(i) {
				t.Fatalf("round %d: %s = %q %v", round, key, v, found)
			}
			must(c.HashSet(ctx, key, client.Field{Name: "m", Value: []byte("1")}))
			must(c.HashIncrement(ctx, key, "count", 1))
		}
	}
	for i := 0; i < 20; i++ {
		if n := must(c.HashIncrement(ctx, fmt.Sprintf("k:%d", i), "count", 0)); n != 3 {
			t.Fatalf("k:%d counted %d, want 3: a write that must not repeat was repeated or lost", i, n)
		}
	}
}

// TestUnreachableCluster fails fast with UNAVAILABLE, and a client closed fails too.
func TestUnreachableCluster(t *testing.T) {
	addrs := freeAddrs(t, 2)
	c, err := client.New(context.Background(), "dns:///"+addrs[0]+","+addrs[1],
		client.WithTimeout(3*time.Second), client.WithBackoff(10*time.Millisecond, 50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.HashGet(context.Background(), "k", "f"); !client.IsUnavailable(err) {
		t.Fatalf("a call with no pod reachable: want UNAVAILABLE, got %v", err)
	}
	ok(t, c.Close())
	ok(t, c.Close())
	if _, _, err := c.HashGet(context.Background(), "k", "f"); err == nil {
		t.Fatal("a call on a closed client succeeded")
	}

	// With WithWaitForConnection, New itself fails when no pod answers in time.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := client.New(ctx, "dns:///"+addrs[0], client.WithWaitForConnection()); err == nil {
		t.Fatal("New with no pod reachable succeeded")
	}
}

func TestOptionsAreChecked(t *testing.T) {
	ctx := context.Background()
	for name, opt := range map[string]client.Option{
		"zero attempts": client.WithMaxAttempts(0),
		"101 attempts":  client.WithMaxAttempts(101),
		"bad backoff":   client.WithBackoff(time.Second, time.Millisecond),
		"no size":       client.WithMaxMessageBytes(0),
	} {
		if _, err := client.New(ctx, "dns:///127.0.0.1:1", opt); err == nil {
			t.Errorf("%s: New accepted it", name)
		}
	}
	if _, err := client.New(ctx, ""); err == nil {
		t.Error("New accepted an empty target")
	}
}

func TestErrorHelpers(t *testing.T) {
	err := status.Error(codes.NotFound, "no such index")
	if !client.IsNotFound(err) || client.IsUnavailable(err) || client.Code(err) != codes.NotFound || client.Message(err) != "no such index" {
		t.Fatal("error helpers")
	}
	if client.IsNotFound(nil) || client.Code(nil) != codes.OK || client.Message(nil) != "" {
		t.Fatal("error helpers on nil")
	}
	if client.IsNotFound(client.ErrClosed) {
		t.Fatal("ErrClosed is not a status")
	}
}

// TestRetriesAfterABrokenConnection breaks the connection after a request was sent: a read and
// a write that can be repeated are tried again and succeed, a write that must not repeat fails
// with UNAVAILABLE and is sent once.
func TestRetriesAfterABrokenConnection(t *testing.T) {
	cl := startPartitions(t, 1)
	proxy := newFlakyProxy(t, cl.addrs()[0])
	c := connect(t, "dns:///"+proxy.addr, client.WithBackoff(20*time.Millisecond, 200*time.Millisecond))
	ctx := context.Background()
	must(c.HashSet(ctx, "h", client.Field{Name: "a", Value: []byte("1")}))

	// A read.
	proxy.dropNext(1)
	if v, found := must2(c.HashGet(ctx, "h", "a")); !found || string(v) != "1" {
		t.Fatalf("HashGet after a broken connection = %q %v", v, found)
	}
	if proxy.dropped.Load() != 1 {
		t.Fatalf("the proxy dropped %d requests, want 1", proxy.dropped.Load())
	}

	// A write that gives the same result when done twice.
	proxy.dropNext(2)
	must(c.HashSet(ctx, "h", client.Field{Name: "b", Value: []byte("2")}))
	if proxy.dropped.Load() != 3 {
		t.Fatalf("the proxy dropped %d requests, want 3", proxy.dropped.Load())
	}
	if v, _ := must2(c.HashGet(ctx, "h", "b")); string(v) != "2" {
		t.Fatalf("HashSet after a broken connection left %q", v)
	}

	// A write of many hashes, more than gRPC keeps for another try by default.
	proxy.dropNext(1)
	report := must(c.HashSetMany(ctx, []client.HashEntry{
		{Key: "m1", Fields: []client.Field{{Name: "v", Value: bytes.Repeat([]byte("x"), 1<<20)}}},
		{Key: "m2", Fields: []client.Field{{Name: "v", Value: []byte("2")}}},
	}))
	if report.Written != 2 {
		t.Fatalf("HashSetMany after a broken connection = %+v", report)
	}
	if proxy.dropped.Load() != 4 {
		t.Fatalf("the proxy dropped %d requests, want 4", proxy.dropped.Load())
	}

	// A write that must not repeat is sent once and the error says so.
	proxy.dropNext(1)
	_, err := c.HashIncrement(ctx, "h", "n", 1)
	if !client.IsUnavailable(err) {
		t.Fatalf("HashIncrement after a broken connection: want UNAVAILABLE, got %v", err)
	}
	if proxy.dropped.Load() != 5 {
		t.Fatalf("the proxy dropped %d requests, want 5 (HashIncrement sent once)", proxy.dropped.Load())
	}
	if n := must(c.HashIncrement(ctx, "h", "n", 1)); n != 1 {
		t.Fatalf("the next HashIncrement = %d, want 1", n)
	}

	// With one attempt nothing is repeated.
	one := connect(t, "dns:///"+proxy.addr, client.WithMaxAttempts(1))
	proxy.dropNext(1)
	if _, _, err := one.HashGet(ctx, "h", "a"); !client.IsUnavailable(err) {
		t.Fatalf("HashGet with one attempt: want UNAVAILABLE, got %v", err)
	}
}

// fullPartition answers every HashSet and HashGet like a partition that is nearly full, and counts
// them.
type fullPartition struct {
	pb.UnimplementedRationsServer
	calls atomic.Int32
}

func (f *fullPartition) refuse() error {
	f.calls.Add(1)
	return status.Error(codes.ResourceExhausted, "partition 0 is nearly full")
}

func (f *fullPartition) HashSet(context.Context, *pb.HashSetRequest) (*pb.HashSetResponse, error) {
	return nil, f.refuse()
}

func (f *fullPartition) HashGet(context.Context, *pb.HashGetRequest) (*pb.HashGetResponse, error) {
	return nil, f.refuse()
}

// TestARefusalByAFullPartitionIsNotRetried: RESOURCE_EXHAUSTED reaches the caller after one try,
// also for the calls that are retried after UNAVAILABLE. A real server that is full refuses a
// HashSet that way and still answers a HashGet.
func TestARefusalByAFullPartitionIsNotRetried(t *testing.T) {
	ctx := context.Background()
	field := client.Field{Name: "a", Value: []byte("1")}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	ok(t, err)
	fake, server := &fullPartition{}, grpc.NewServer()
	pb.RegisterRationsServer(server, fake)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	c := connect(t, "dns:///"+listener.Addr().String())
	if _, err := c.HashSet(ctx, "h", field); client.Code(err) != codes.ResourceExhausted {
		t.Fatalf("HashSet: want RESOURCE_EXHAUSTED, got %v", err)
	}
	if _, _, err := c.HashGet(ctx, "h", "a"); client.Code(err) != codes.ResourceExhausted {
		t.Fatalf("HashGet: want RESOURCE_EXHAUSTED, got %v", err)
	}
	if n := fake.calls.Load(); n != 2 {
		t.Fatalf("two calls were sent %d times", n)
	}

	addr := freeAddrs(t, 1)[0]
	startPod(t, addr, "--memory-limit-bytes", "1000", "--memory-guard-percent", "50")
	c = connect(t, "dns:///"+addr)
	_, err = c.HashSet(ctx, "h", field)
	if client.Code(err) != codes.ResourceExhausted || !strings.Contains(client.Message(err), "partition 0 is nearly full") {
		t.Fatalf("HashSet on a full pod: want RESOURCE_EXHAUSTED, got %v", err)
	}
	if _, found, err := c.HashGet(ctx, "h", "a"); err != nil || found {
		t.Fatalf("HashGet on a full pod = %v %v", found, err)
	}
}

// TestACallAboveTheLimitIsNotRetried: a pod with too many calls at once refuses a call, and the client
// gives that to the caller after one try, whatever the call does.
func TestACallAboveTheLimitIsNotRetried(t *testing.T) {
	ctx := context.Background()
	field := client.Field{Name: "a", Value: []byte("1")}
	calls := map[string]func(c *client.Client) error{
		"HashGet":       func(c *client.Client) error { _, _, err := c.HashGet(ctx, "h", "a"); return err },
		"HashSet":       func(c *client.Client) error { _, err := c.HashSet(ctx, "h", field); return err },
		"HashIncrement": func(c *client.Client) error { _, err := c.HashIncrement(ctx, "h", "n", 1); return err },
	}

	// A real pod that runs as many calls as it may: a batch that waits for more records.
	addr := freeAddrs(t, 1)[0]
	startPod(t, addr, "--max-calls", "1")
	conn, err := grpc.NewClient("dns:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	ok(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	admin := pb.NewAdminClient(conn)
	must(admin.CreateCollection(ctx, &pb.CreateCollectionRequest{Name: "items"}, grpc.WaitForReady(true)))
	lsn := func() uint64 {
		return must(admin.ClusterStatus(ctx, &pb.ClusterStatusRequest{})).Partitions[0].MasterLsn
	}
	before := lsn()
	batch := must(pb.NewDataClient(conn).WriteBatch(ctx))
	ok(t, batch.Send(&pb.WriteBatchRequest{Collection: "items", Records: []*pb.BatchRecord{{Key: "k"}}}))
	for deadline := time.Now().Add(20 * time.Second); lsn() == before; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the pod does not run the batch")
		}
	}
	c := connect(t, "dns:///"+addr)
	for name, call := range calls {
		err := call(c)
		if client.Code(err) != codes.ResourceExhausted || !strings.HasPrefix(client.Message(err), "too many calls at once on this pod (at most 1)") {
			t.Fatalf("%s above the limit: want RESOURCE_EXHAUSTED, got %v", name, err)
		}
	}
	// When it ends the next call is taken.
	must(batch.CloseAndRecv())
	for name, call := range calls {
		if err := call(c); err != nil {
			t.Fatalf("%s after the batch: %v", name, err)
		}
	}

	// How often the client sends a call that is refused so.
	target, requests := startFailing(t, func(context.Context) error {
		return status.Error(codes.ResourceExhausted, "too many calls at once on this pod (at most 1); nothing was done, retry later")
	})
	c = connect(t, target, client.WithBackoff(5*time.Millisecond, 20*time.Millisecond))
	for name, call := range calls {
		requests.Store(0)
		if err := call(c); client.Code(err) != codes.ResourceExhausted {
			t.Fatalf("%s: want RESOURCE_EXHAUSTED, got %v", name, err)
		}
		if n := requests.Load(); n != 1 {
			t.Fatalf("%s was sent %d times", name, n)
		}
	}
}

// startFailing starts a server that takes every call and fails it with what answer returns, and
// gives its target and the number of requests it took.
func startFailing(t *testing.T, answer func(ctx context.Context) error) (string, *atomic.Int32) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	// The interceptor runs after the whole request was read.
	s := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		requests.Add(1)
		return nil, answer(ctx)
	}))
	pb.RegisterRationsServer(s, pb.UnimplementedRationsServer{})
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
	return "dns:///" + l.Addr().String(), &requests
}

// TestRetryRule makes a read, a repeatable write and writes that count against a server that is
// unavailable, one that says the time is over and one that does not answer in time.
func TestRetryRule(t *testing.T) {
	ctx := context.Background()
	suggestAdd := func(incr bool) func(c *client.Client) error {
		return func(c *client.Client) error {
			_, err := c.SuggestAdd(ctx, "d", "shoes", 1, incr, nil)
			return err
		}
	}
	calls := []struct {
		name string
		call func(c *client.Client) error
		// tries is how often the call is sent when the server is unavailable. If the server says
		// that it did not start the call, that is 4 times for every call.
		tries int32
	}{
		{"HashGet", func(c *client.Client) error { _, _, err := c.HashGet(ctx, "k", "f"); return err }, 4},
		{"HashSet", func(c *client.Client) error {
			_, err := c.HashSet(ctx, "k", client.Field{Name: "f", Value: []byte("v")})
			return err
		}, 4},
		{"SuggestAdd without incr", suggestAdd(false), 4},
		{"SuggestAdd with incr", suggestAdd(true), 1},
		{"HashIncrement", func(c *client.Client) error { _, err := c.HashIncrement(ctx, "k", "n", 1); return err }, 1},
	}
	const loading = "loading"
	servers := []struct {
		name    string
		answer  func(ctx context.Context) error
		timeout time.Duration
		code    codes.Code
	}{
		{"unavailable", func(context.Context) error { return status.Error(codes.Unavailable, "failing over") }, 5 * time.Second, codes.Unavailable},
		{loading, func(ctx context.Context) error { return notStarted(ctx) }, 5 * time.Second, codes.Unavailable},
		{"server deadline", func(context.Context) error { return status.Error(codes.DeadlineExceeded, "no acks") }, 5 * time.Second, codes.DeadlineExceeded},
		{"client deadline", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, 200 * time.Millisecond, codes.DeadlineExceeded},
	}
	for _, server := range servers {
		target, requests := startFailing(t, server.answer)
		c := connect(t, target, client.WithTimeout(server.timeout), client.WithMaxAttempts(4),
			client.WithBackoff(5*time.Millisecond, 20*time.Millisecond))
		for _, call := range calls {
			want := int32(1)
			if server.code == codes.Unavailable {
				want = call.tries
			}
			if server.name == loading {
				want = 4
			}
			requests.Store(0)
			err := call.call(c)
			if got := requests.Load(); client.Code(err) != server.code || got != want {
				t.Errorf("%s, %s: %v after %d requests, want %v after %d", server.name, call.name, err, got, server.code, want)
			}
		}
	}
}

// TestBigWritesAreRetried: writes above the 256 KiB that gRPC keeps by default are tried again like small
// ones, and those that would count twice are not.
func TestBigWritesAreRetried(t *testing.T) {
	ctx := context.Background()
	big := bytes.Repeat([]byte("x"), 1<<20)
	target, requests := startFailing(t, func(context.Context) error {
		return status.Error(codes.Unavailable, "failing over")
	})
	c := connect(t, target, client.WithMaxAttempts(4), client.WithBackoff(5*time.Millisecond, 20*time.Millisecond))
	for _, call := range []struct {
		name  string
		call  func() error
		tries int32
	}{
		{"HashSet", func() error { _, err := c.HashSet(ctx, "k", client.Field{Name: "f", Value: big}); return err }, 4},
		{"SuggestAdd without incr", func() error { _, err := c.SuggestAdd(ctx, "d", "shoes", 1, false, big); return err }, 4},
		{"SuggestAdd with incr", func() error { _, err := c.SuggestAdd(ctx, "d", "shoes", 1, true, big); return err }, 1},
	} {
		requests.Store(0)
		err := call.call()
		if got := requests.Load(); client.Code(err) != codes.Unavailable || got != call.tries {
			t.Errorf("%s of 1 MiB: %v after %d requests, want UNAVAILABLE after %d", call.name, err, got, call.tries)
		}
	}
}

// notStarted is the refusal of a pod that is loading its snapshot.
func notStarted(ctx context.Context) error {
	_ = grpc.SetTrailer(ctx, metadata.Pairs("rations-not-started", "true"))
	return status.Error(codes.Unavailable, "this pod is loading its snapshot; retry")
}

// TestEveryKindOfCallPassesAPodThatLoads: the calls take the pods in turn, so half of them come to
// the one that loads first. Each runs once, on the other.
func TestEveryKindOfCallPassesAPodThatLoads(t *testing.T) {
	ctx := context.Background()
	loads, refused := startFailing(t, notStarted)
	target := startPartitions(t, 1).target() + "," + strings.TrimPrefix(loads, "dns:///")
	c := connect(t, target, client.WithBackoff(5*time.Millisecond, 20*time.Millisecond))
	must(c.HashSet(ctx, "h", client.Field{Name: "a", Value: []byte("1")}))
	// Until both pods are connected.
	for deadline := time.Now().Add(5 * time.Second); refused.Load() == 0; {
		if time.Now().After(deadline) {
			t.Fatal("no call came to the pod that loads")
		}
		must2(c.HashGet(ctx, "h", "a"))
	}
	refused.Store(0)
	for i := int64(1); i <= 10; i++ {
		if n := must(c.HashIncrement(ctx, "h", "n", 1)); n != i {
			t.Fatalf("HashIncrement number %d = %d", i, n)
		}
		if n := must(c.SuggestAdd(ctx, "d", "shoes", 1, true, nil)); n != 1 {
			t.Fatalf("SuggestAdd = %d", n)
		}
	}
	if refused.Load() == 0 {
		t.Fatal("no call came to the pod that loads")
	}

	// The time of the call covers the waits.
	c = connect(t, loads, client.WithTimeout(100*time.Millisecond), client.WithBackoff(10*time.Second, 10*time.Second))
	if _, err := c.HashIncrement(ctx, "h", "n", 1); client.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("HashIncrement out of time: want DEADLINE_EXCEEDED, got %v", err)
	}
}

// acceptance makes the indexes of the acceptance cases: goods with a custom analyzer, texts with
// languages.
func acceptance(t *testing.T, ctx context.Context, cl *client.Client) {
	t.Helper()
	fail := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	fail(cl.CreateIndex(ctx, client.IndexDefinition{
		Name:     "goods",
		Prefixes: []string{"g:"},
		Fields: []client.IndexField{
			{Name: "brand", Type: client.TagField},
			{Name: "color", Type: client.TagField},
			{Name: "price", Type: client.NumericField},
			{Name: "category", Type: client.TextField},
			{Name: "description", Type: client.TextField},
			{Name: "title", Type: client.TextField, Analyzer: "prefixes"},
		},
		Analyzers: []client.NamedAnalyzer{{Name: "prefixes", Definition: client.AnalyzerDef{
			Tokenizer: client.Tokenizer{Kind: client.EdgeNgramTokenizer, Min: 2, Max: 6},
			Filters:   []client.AnalyzerFilter{client.Lowercase},
		}}},
	}))
	set := func(key string, pairs ...string) {
		t.Helper()
		var fields []client.Field
		for i := 0; i < len(pairs); i += 2 {
			fields = append(fields, client.Field{Name: pairs[i], Value: []byte(pairs[i+1])})
		}
		_, err := cl.HashSet(ctx, key, fields...)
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
	fail(cl.CreateIndex(ctx, client.IndexDefinition{
		Name:     "texts",
		Prefixes: []string{"t:"},
		Fields: []client.IndexField{{Name: "description", Type: client.TextField, Languages: []client.FieldLanguage{
			{Code: "en", Analyzer: "english"}, {Code: "es", Analyzer: "standard"},
		}}},
	}))
	set("t:1", "description.en", "running shoes", "description.es", "zapatillas para correr")
	set("t:2", "description.es", "shoes para correr")
}

func TestAcceptanceCasesOverTheClient(t *testing.T) {
	ctx := context.Background()
	cl := connect(t, startPartitions(t, 3).target())
	acceptance(t, ctx, cl)

	tags := []client.FieldFilter{client.TagFilter("brand", "x"), client.TagFilter("color", "y")}
	both := []string{"category", "description"}
	title := func(words string) client.SearchOptions {
		return client.SearchOptions{Text: &client.TextQuery{Words: words, Fields: []string{"title"}}}
	}
	version := func(language string) client.SearchOptions {
		return client.SearchOptions{Text: &client.TextQuery{Words: "shoes", Fields: []string{"description"}, Language: language}}
	}
	for _, c := range []struct {
		name, index, query string
		opts               client.SearchOptions
		want               string
	}{
		{"two tags and an English text in two fields", "goods", "", client.SearchOptions{FieldFilters: tags,
			Text: &client.TextQuery{Words: "shoes", Fields: both, Analyzer: client.BuiltinAnalyzer("english")}}, "[g:0 g:1]"},
		{"the same as a query string", "goods", "@brand:{x} @color:{y} @category|description:(shoes)", client.SearchOptions{}, "[g:0 g:1]"},
		{"the same without stems", "goods", "", client.SearchOptions{FieldFilters: tags,
			Text: &client.TextQuery{Words: "shoes", Fields: both, Analyzer: client.BuiltinAnalyzer("standard")}}, "[g:1]"},
		{"filters next to a query string", "goods", "@description:(red | warm)", client.SearchOptions{
			FieldFilters: append(tags[:2:2], client.RangeFilter("price", "-inf", "(4"))}, "[g:1]"},
		{"a range from a bound that counts", "goods", "", client.SearchOptions{
			FieldFilters: []client.FieldFilter{client.RangeFilter("price", "4", "")}}, "[g:4 g:5]"},
		{"a value is data", "goods", "", client.SearchOptions{FieldFilters: []client.FieldFilter{client.TagFilter("brand", "a|b")}}, "[g:5]"},
		{"one of two values", "goods", "", client.SearchOptions{FieldFilters: []client.FieldFilter{client.TagFilter("brand", "a|b", "w")}}, "[g:3 g:5]"},
		{"the start of a word", "goods", "", title("sea"), "[g:0 g:1 g:2 g:3 g:4 g:5]"},
		{"another part of a word", "goods", "", title("arc"), "[]"},
		{"English", "texts", "", version("en"), "[t:1]"},
		{"Spanish", "texts", "", version("es"), "[t:2]"},
		{"every language", "texts", "", version(""), "[t:1 t:2]"},
		{"a version by its full name", "texts", "@description.en:(shoes)", client.SearchOptions{}, "[t:1]"},
	} {
		found, err := cl.Search(ctx, c.index, c.query, &c.opts)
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

	for name, opts := range map[string]client.SearchOptions{
		"a bound that is no number":    {FieldFilters: []client.FieldFilter{client.RangeFilter("price", "ten", "")}},
		"a field the index lacks":      {FieldFilters: []client.FieldFilter{client.TagFilter("nothing", "x")}},
		"no value":                     {FieldFilters: []client.FieldFilter{client.TagFilter("brand")}},
		"a filter of no kind":          {FieldFilters: []client.FieldFilter{{}}},
		"an unknown analyzer":          {Text: &client.TextQuery{Words: "a", Analyzer: client.BuiltinAnalyzer("klingon")}},
		"a language no field declares": {Text: &client.TextQuery{Words: "a", Language: "en"}},
	} {
		if _, err := cl.Search(ctx, "goods", "", &opts); !client.IsInvalidArgument(err) {
			t.Errorf("%s: got %v", name, err)
		}
	}

	// IndexInfo gives the definition back: the custom analyzers, and a field for each version.
	info := must(cl.IndexInfo(ctx, "goods"))
	if len(info.Analyzers) != 1 || info.Analyzers[0].Name != "prefixes" || !reflect.DeepEqual(info.Analyzers[0].Definition, client.AnalyzerDef{
		Tokenizer: client.Tokenizer{Kind: client.EdgeNgramTokenizer, Min: 2, Max: 6},
		Filters:   []client.AnalyzerFilter{client.Lowercase},
	}) || info.Fields[5].Analyzer != "prefixes" {
		t.Errorf("IndexInfo of goods = %+v", info)
	}
	info = must(cl.IndexInfo(ctx, "texts"))
	if len(info.Fields) != 2 || info.Fields[0].Name != "description.en" || info.Fields[0].Language != "en" ||
		info.Fields[1].Language != "es" || info.Fields[1].Analyzer != "standard" {
		t.Errorf("IndexInfo of texts = %+v", info)
	}
}

func TestAnalyzeOverTheClient(t *testing.T) {
	ctx := context.Background()
	cl := connect(t, startPartitions(t, 3).target())
	acceptance(t, ctx, cl)
	terms, err := cl.Analyze(ctx, client.BuiltinAnalyzer("english"), []byte("the red shoes"))
	want := []client.Term{
		{Text: []byte("red"), Position: 0, Start: 4, End: 7},
		{Text: []byte("shoes"), Position: 1, Start: 8, End: 13},
		{Text: []byte("+shoe"), Position: 1, Start: 8, End: 13},
	}
	if err != nil || !reflect.DeepEqual(terms, want) {
		t.Fatalf("english: %+v %v", terms, err)
	}

	inline := func(tokenizer client.Tokenizer, filters ...client.AnalyzerFilter) client.AnalyzerRef {
		return client.InlineAnalyzer(client.AnalyzerDef{Tokenizer: tokenizer, Filters: filters})
	}
	for _, c := range []struct {
		analyzer client.AnalyzerRef
		text     string
		want     string
	}{
		{client.IndexAnalyzer("goods", "prefixes"), "Sear", "[se sea sear]"},
		{inline(client.Tokenizer{Kind: client.StandardTokenizer}, client.Lowercase, client.EnglishStopwords, client.EnglishStem), "The Shoes", "[shoes +shoe]"},
		{inline(client.Tokenizer{Kind: client.KeywordTokenizer}), "Ab", "[Ab]"},
		{inline(client.Tokenizer{Kind: client.NgramTokenizer, Min: 2, Max: 3}), "abc", "[ab bc abc]"},
		{inline(client.Tokenizer{Kind: client.EdgeNgramTokenizer, Min: 1, Max: 2}), "abc", "[a ab]"},
		{inline(client.Tokenizer{Kind: client.RegexSplitTokenizer, Pattern: "[-_]+"}), "a-b_c", "[a b c]"},
		{inline(client.Tokenizer{Kind: client.RegexCaptureTokenizer, Pattern: `(\w+)@(\w+)`, Group: 2}), "me@home you@work", "[home work]"},
		{client.BuiltinAnalyzer("english"), "", "[]"},
		{client.BuiltinAnalyzer("spanish"), "¿Los zapatos?", "[zapatos +zapat]"},
		{client.BuiltinAnalyzer("chinese"), "北京的图书馆", "[北京 图书 书馆 图书馆]"},
		{client.BuiltinAnalyzer("turkish"), "Kitap'ta ve KİTAPLAR", "[kitap +kitap kitaplar +kitap]"},
	} {
		terms, err := cl.Analyze(ctx, c.analyzer, []byte(c.text))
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

	for name, analyzer := range map[string]client.AnalyzerRef{
		"no analyzer":            {},
		"an unknown built-in":    client.BuiltinAnalyzer("klingon"),
		"an unknown name":        client.IndexAnalyzer("goods", "nothing"),
		"an unknown tokenizer":   inline(client.Tokenizer{}),
		"an unknown filter":      inline(client.Tokenizer{Kind: client.StandardTokenizer}, 9),
		"grams that are too big": inline(client.Tokenizer{Kind: client.NgramTokenizer, Min: 1, Max: 16}),
	} {
		if _, err := cl.Analyze(ctx, analyzer, []byte("a")); !client.IsInvalidArgument(err) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	if _, err := cl.Analyze(ctx, client.IndexAnalyzer("nothing", "prefixes"), []byte("a")); !client.IsNotFound(err) {
		t.Errorf("an unknown index: got %v", err)
	}
}

// TestOtherLanguages: each language finds another form of a word, and one field can hold several.
func TestOtherLanguages(t *testing.T) {
	ctx := context.Background()
	cl := connect(t, startPartitions(t, 3).target())
	if err := cl.CreateIndex(ctx, client.IndexDefinition{
		Name:     "shop",
		Prefixes: []string{"s:"},
		Fields: []client.IndexField{
			{Name: "title", Type: client.TextField, Analyzer: "spanish"},
			{Name: "text", Type: client.TextField, Languages: []client.FieldLanguage{
				{Code: "es", Analyzer: "spanish"}, {Code: "tr", Analyzer: "turkish"}, {Code: "zh", Analyzer: "chinese"},
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][3]string{
		{"s:1", "title", "¿Los zapatos rojos?"},
		{"s:2", "text.es", "Zapatos de cuero"},
		{"s:3", "text.tr", "Kitaplar"},
		{"s:4", "text.zh", "我来到北京清华大学"},
	} {
		if _, err := cl.HashSet(ctx, c[0], client.Field{Name: c[1], Value: []byte(c[2])}); err != nil {
			t.Fatal(err)
		}
	}
	for query, want := range map[string]string{
		"@title:zapato":  "[s:1]",
		"zapato":         "[s:1 s:2]",
		"@text.tr:kitap": "[s:3]",
		"@text.zh:大学":    "[s:4]",
		// A stopword is not looked for, and only a Spanish field cuts a Spanish word.
		"@title:(los zapato)": "[s:1]",
		"@text.tr:zapato":     "[]",
	} {
		found, err := cl.Search(ctx, "shop", query, nil)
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
	ctx := context.Background()
	cl := connect(t, startPartitions(t, 3).target())
	acceptance(t, ctx, cl)
	asked := func(analyzer string) client.SearchOptions {
		return client.SearchOptions{
			WithScores:   true,
			FieldFilters: []client.FieldFilter{client.RangeFilter("price", "-inf", "+inf")},
			Text: &client.TextQuery{Words: "shoes", Fields: []string{"category", "description"},
				Analyzer: client.BuiltinAnalyzer(analyzer)},
		}
	}
	opts := asked("english")
	whole, err := cl.Search(ctx, "goods", "", &opts)
	if err != nil || whole.Total != 5 {
		t.Fatalf("the whole: %+v %v", whole, err)
	}
	var paged []client.Document
	var token client.PageToken
	for range 10 {
		opts := asked("english")
		opts.Limit = &client.Limit{Count: 2}
		opts.WithPageToken = true
		opts.After = token
		page, err := cl.Search(ctx, "goods", "", &opts)
		if err != nil {
			t.Fatal(err)
		}
		paged = append(paged, page.Documents...)
		if token = page.PageToken; token == nil {
			break
		}
		other := asked("standard")
		other.After = token
		if _, err := cl.Search(ctx, "goods", "", &other); !client.IsInvalidArgument(err) {
			t.Errorf("a token of another text: got %v", err)
		}
	}
	if !reflect.DeepEqual(paged, whole.Documents) {
		t.Errorf("pages %+v, want %+v", paged, whole.Documents)
	}
}

// TestEdgesOfAnalyzers: limits, bytes that are no text, and one analyzer used by many goroutines.
func TestEdgesOfAnalyzers(t *testing.T) {
	ctx := context.Background()
	cl := connect(t, startPartitions(t, 3).target())
	acceptance(t, ctx, cl)
	keyword := client.BuiltinAnalyzer("keyword")
	terms, err := cl.Analyze(ctx, keyword, []byte{0xff, 0, 'a'})
	if err != nil || len(terms) != 1 || !slices.Equal(terms[0].Text, []byte{0xff, 0, 'a'}) {
		t.Errorf("bytes: %+v %v", terms, err)
	}
	terms, err = cl.Analyze(ctx, keyword, []byte(strings.Repeat("a", 65536)))
	if err != nil || len(terms) != 1 || terms[0].End != 65536 {
		t.Errorf("64 KiB: %d terms, %v", len(terms), err)
	}
	if terms, err = cl.Analyze(ctx, keyword, nil); err != nil || len(terms) != 0 {
		t.Errorf("no text: %+v %v", terms, err)
	}
	if _, err := cl.Analyze(ctx, keyword, make([]byte, 65537)); !client.IsInvalidArgument(err) {
		t.Errorf("over 64 KiB: got %v", err)
	}
	pattern := func(p string, group uint32) client.AnalyzerRef {
		return client.InlineAnalyzer(client.AnalyzerDef{Tokenizer: client.Tokenizer{
			Kind: client.RegexCaptureTokenizer, Pattern: p, Group: group}})
	}
	for name, bad := range map[string]client.AnalyzerRef{
		"a broken pattern": pattern("(", 0), "an empty match": pattern("a*", 0),
		"a group that is not there": pattern("(a)", 4294967295),
	} {
		if _, err := cl.Analyze(ctx, bad, []byte("a")); !client.IsInvalidArgument(err) {
			t.Errorf("%s: got %v", name, err)
		}
	}

	for name, field := range map[string]client.IndexField{
		"an analyzer and languages": {Name: "a", Type: client.TextField, Analyzer: "english",
			Languages: []client.FieldLanguage{{Code: "en", Analyzer: "english"}}},
		"no stem too":             {Name: "a", Type: client.TextField, Analyzer: "english", NoStem: true},
		"a tag with an analyzer":  {Name: "a", Type: client.TagField, Analyzer: "english"},
		"a language of no kind":   {Name: "a", Type: client.TextField, Languages: []client.FieldLanguage{{}}},
		"an analyzer not defined": {Name: "a", Type: client.TextField, Analyzer: "own"},
	} {
		if err := cl.CreateIndex(ctx, client.IndexDefinition{Name: "bad", Fields: []client.IndexField{field}}); !client.IsInvalidArgument(err) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	for name, opts := range map[string]client.SearchOptions{
		"words over 4 KiB": {Text: &client.TextQuery{Words: strings.Repeat("a", 4097)}},
		"a NaN bound":      {FieldFilters: []client.FieldFilter{client.RangeFilter("price", "nan", "")}},
	} {
		if _, err := cl.Search(ctx, "goods", "", &opts); !client.IsInvalidArgument(err) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	// A text without words finds nothing alone and changes nothing next to a filter.
	for want, filters := range map[uint64][]client.FieldFilter{0: nil, 1: {client.TagFilter("brand", "w")}} {
		found, err := cl.Search(ctx, "goods", "", &client.SearchOptions{FieldFilters: filters, Text: &client.TextQuery{Words: " the "}})
		if err != nil || found.Total != want {
			t.Errorf("only a stopword, %d filters: %+v %v", len(filters), found, err)
		}
	}

	// The same options and analyzer from many goroutines.
	shared := client.SearchOptions{FieldFilters: []client.FieldFilter{client.TagFilter("brand", "x")},
		Text: &client.TextQuery{Words: "SEARCH", Analyzer: client.IndexAnalyzer("goods", "prefixes"), Fields: []string{"title"}}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				found, err := cl.Search(ctx, "goods", "", &shared)
				if err != nil || found.Total != 4 {
					t.Errorf("shared options: %+v %v", found, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestSynonyms(t *testing.T) {
	cl := startPartitions(t, 3)
	c := connect(t, cl.target())
	ctx := context.Background()
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{
		Name: "ads", Fields: []client.IndexField{{Name: "title", Type: client.TextField}},
	}))
	for i := 0; i < 20; i++ {
		title := []string{"used car", "old auto"}[i%2]
		must(c.HashSet(ctx, fmt.Sprintf("k:%d", i), client.Field{Name: "title", Value: []byte(title)}))
	}
	found := func() uint64 {
		return must(c.Search(ctx, "ads", "car", nil)).Total
	}
	ok(t, c.SetSynonymGroup(ctx, "ads", "cars", "car", "auto"))
	want := []client.SynonymGroup{{Name: "cars", Words: []string{"car", "auto"}}}
	if got := must(c.SynonymGroups(ctx, "ads")); !reflect.DeepEqual(got, want) {
		t.Fatalf("groups: %v", got)
	}
	if got := found(); got != 20 {
		t.Fatalf("with the group: %d", got)
	}
	if err := c.SetSynonymGroup(ctx, "ads", "cars", "used car"); !client.IsInvalidArgument(err) {
		t.Fatalf("a word with a space: %v", err)
	}
	ok(t, c.DeleteSynonymGroup(ctx, "ads", "cars"))
	if got := found(); got != 10 {
		t.Fatalf("without the group: %d", got)
	}
	if got := must(c.SynonymGroups(ctx, "ads")); len(got) != 0 {
		t.Fatalf("groups after the delete: %v", got)
	}
	if err := c.SetSynonymGroup(ctx, "nope", "cars", "car"); !client.IsNotFound(err) {
		t.Fatalf("a missing index: %v", err)
	}
}

func TestAggregateWarnings(t *testing.T) {
	ctx := context.Background()
	c := connect(t, startPartitions(t, 3).target())
	ok(t, c.CreateIndex(ctx, client.IndexDefinition{Name: "ix", Prefixes: []string{"d:"}, Fields: []client.IndexField{
		{Name: "price", Type: client.NumericField},
	}}))
	must(c.HashSet(ctx, "d:1", client.Field{Name: "price", Value: []byte("1")}))
	opts := &client.AggregateOptions{Steps: []client.Step{client.Load("stock")}}
	if got := must(c.Aggregate(ctx, "ix", "*", opts)); len(got.Warnings) != 0 {
		t.Fatalf("no step read the field: %+v", got)
	}
	opts.Steps = append(opts.Steps, client.Filter("@stock > 1"))
	why := []string{"Could not find the value for a parameter name, consider using exists() if applicable for stock"}
	if got := must(c.Aggregate(ctx, "ix", "*", opts)); !slices.Equal(got.Warnings, why) {
		t.Fatalf("warnings: %+v", got)
	}
	last := must(c.AggregateCursor(ctx, "ix", "*", 5, opts))
	if last.ID != 0 || !slices.Equal(last.Result.Warnings, why) {
		t.Fatalf("last batch: %+v", last.Result)
	}
	cur := must(c.OpenCursor(ctx, "ix", "*", 5, opts))
	must(cur.Next(ctx))
	if !slices.Equal(cur.Warnings(), why) {
		t.Fatalf("the reader's warnings: %v", cur.Warnings())
	}
}
