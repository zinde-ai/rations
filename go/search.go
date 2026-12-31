package rations

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// SortKey is a field to sort by and the direction.
type SortKey struct {
	Field string
	// Desc sorts from the highest value down; the default is ascending.
	Desc bool
}

// Asc sorts by a field, lowest first.
func Asc(field string) SortKey { return SortKey{Field: field} }

// Desc sorts by a field, highest first.
func Desc(field string) SortKey { return SortKey{Field: field, Desc: true} }

// order writes the direction of the key: 0 ascending, 1 descending.
func (k SortKey) order(w *request) { w.flag(k.Desc) }

// Limit is a page of the matches: the first Offset are skipped, then at most Count are returned.
type Limit struct {
	Offset, Count uint64
}

// ReturnField is a field to return: its name and, when not empty, the name it is shown under.
// The engine takes either a list of names with no alias, or one field with an alias; any other
// mix is an error.
type ReturnField struct {
	Name, Alias string
}

// NumericFilter keeps the documents whose numeric field is between Min and Max. A bound is a number,
// "(5" to leave 5 out, "-inf" or "+inf" (or empty) for no bound.
type NumericFilter struct {
	Field    string
	Min, Max string
}

// FieldFilter is a condition on one field (SearchOptions.FieldFilters): build one with TagFilter or
// RangeFilter. The values are data, not query syntax: nothing in them needs an escape.
type FieldFilter struct{ write func(*request) }

// TagFilter keeps the documents whose field has one of the values: a tag of a tag field, or one word
// of a text field as it is written. At least one value is needed.
func TagFilter(field string, values ...string) FieldFilter {
	return FieldFilter{func(w *request) {
		w.u8(0)
		w.str(field)
		w.strings(values)
	}}
}

// RangeFilter keeps the documents whose numeric field is from min to max, written as the bounds of
// NumericFilter.
func RangeFilter(field, min, max string) FieldFilter {
	return FieldFilter{func(w *request) {
		w.u8(1)
		w.str(field)
		w.bound(min)
		w.bound(max)
	}}
}

// TextQuery is words that must all be found, each in any of the fields (SearchOptions.Text), or that
// only raise the score (SearchOptions.Should). The words are data, not query syntax. White space
// separates them, and each field reads a word as it reads a stored value.
type TextQuery struct {
	// Words are the words to look for, at most 4 KiB.
	Words string
	// Fields are the text fields to look in; none means every text field of the index.
	Fields []string
	// Analyzer reads the words in place of the analyzer of each field; the zero value leaves each
	// field its own.
	Analyzer AnalyzerRef
	// Language is the code of a language that the fields declare ("en"): only that version of each
	// field is searched, and a document without it is not found. Empty means all the versions.
	// SearchOptions.Language is something else: the language of the stems of the query.
	Language string
}

// Summarize cuts the text fields down to the fragments around the query's
// words. Without Fields every text field is. Zero values mean the engine's defaults.
type Summarize struct {
	Fields    []string
	Frags     int
	Len       int
	Separator string
}

// Highlight wraps the query's words in tags ("<b>" and "</b>" when Open
// and Close are empty). Without Fields every text field is.
type Highlight struct {
	Fields      []string
	Open, Close string
}

// PageToken is where a page of a search ended: SearchResult.PageToken of a search with
// SearchOptions.WithPageToken, for SearchOptions.After. It is opaque bytes that may be stored and
// sent anywhere. It is not encrypted: it holds the key of the last document and its sort value, or
// its score and the word statistics behind it.
//
// The last page has no token, and a search with a nil After starts from the first page. So stop
// when the token is empty:
//
//	opts := &rations.SearchOptions{SortBy: &rations.SortKey{Field: "price"}, WithPageToken: true}
//	page, err := engine.Search("shop", "*", opts)
//	for err == nil {
//		show(page.Documents)
//		if len(page.PageToken) == 0 {
//			break
//		}
//		opts.After = page.PageToken
//		page, err = engine.Search("shop", "*", opts)
//	}
type PageToken []byte

// SearchOptions are the options of Search; the zero value (or nil) asks for the first ten
// matches with their fields. Each field is the option of that name in docs/FEATURES.md.
type SearchOptions struct {
	// Limit is the page to return; nil means the first 10 matches.
	Limit *Limit
	// SortBy is the field to sort by; nil leaves the order open.
	SortBy *SortKey
	// Return shows only these fields, under these names; none means every field.
	Return []ReturnField
	// NoContent returns the keys only.
	NoContent bool
	// WithScores adds each document's score.
	WithScores bool
	// ExplainScore adds how each score came about (and implies WithScores).
	ExplainScore bool
	// WithSortKeys adds the value each document was sorted by.
	WithSortKeys bool
	// Scorer is a scorer name; empty is BM25STD, the only one.
	Scorer string
	// InFields looks for words in these text fields only.
	InFields []string
	// InKeys limits the search to these documents.
	InKeys  []string
	Filters []NumericFilter
	// Params are the $names of the query (dialect 2 and later); a value is UTF-8 text.
	Params map[string][]byte
	// Dialect is the version of the query language; 0 means the engine's default.
	Dialect  int
	Verbatim bool
	// Slop is how far apart the words of a plain query may be; nil means the default.
	Slop    *int
	InOrder bool
	// Summarize shortens the text fields and Highlight marks the query's words in them.
	Summarize *Summarize
	Highlight *Highlight
	// Language is the language of the query's stems; empty means english, the only one. It does not
	// choose the language of the text that is searched: TextQuery.Language does.
	Language string
	// Timeout limits the search, including shard waits. Zero is unlimited.
	// Positive durations below one millisecond are rounded up to one millisecond.
	Timeout time.Duration
	// WithPageToken asks for SearchResult.PageToken, to continue after the page with After. An
	// index without a text field then lists by key when there is no SortBy.
	WithPageToken bool
	// After continues after the page that this token came with, and asks for the next token; nil
	// starts from the first page. A token that is empty and not nil is refused. The query and the
	// options that choose or order the documents must be those of that page; Limit.Count, what is
	// returned of each document and Timeout may change. A damaged token, one of another search, one
	// made before the definition of the index changed and one with a Limit.Offset above 0 are errors.
	After PageToken
	// FieldFilters are conditions that must all hold, next to Text and the query string if they are
	// given (an empty query string is not). A field that the index does not have, or whose type does
	// not fit the filter, is an error.
	FieldFilters []FieldFilter
	// Text is words to look for in chosen fields, next to FieldFilters and the query string if they
	// are given (an empty query string is not). A field that is not a text field of the index, an
	// unknown analyzer and a language that a field does not have are errors.
	Text *TextQuery
	// Should is words that only raise the score of the documents that have them, each on its own. They
	// never decide which documents are found: next to a query string, FieldFilters or Text the Total
	// stays as it is, and alone they find every document. The limit and the errors are those of Text;
	// the fields, the analyzer and the language may be others.
	Should *TextQuery
}

// bound writes one bound of a numeric filter: 0 for none, or 1 (inclusive) or 2 (exclusive) and
// the number.
func (w *request) bound(text string) {
	text = strings.TrimSpace(text)
	if text == "" {
		w.u8(0)
		return
	}
	exclusive := strings.HasPrefix(text, "(")
	// ParseFloat reads "inf", "+inf" and "-inf" too.
	x, err := strconv.ParseFloat(strings.TrimPrefix(text, "("), 64)
	if err != nil || math.IsNaN(x) {
		w.fail(fmt.Errorf("rations: the filter bound %q is not a number", text))
		w.u8(0)
		return
	}
	switch {
	case math.IsInf(x, 0) && !exclusive:
		w.u8(0)
	case exclusive:
		w.u8(2)
		w.f64(x)
	default:
		w.u8(1)
		w.f64(x)
	}
}

// optU32 writes an optional count: absent when n is not above 0.
func (w *request) optU32(n int) {
	w.flag(n > 0)
	if n > 0 {
		w.u32(uint32(min(uint64(n), math.MaxUint32)))
	}
}

func (w *request) strings(items []string) {
	w.count(len(items))
	for _, s := range items {
		w.str(s)
	}
}

// params writes the named values of a query, by name so that the request is the same each time.
func (w *request) params(params map[string][]byte) {
	names := make([]string, 0, len(params))
	for name := range params {
		names = append(names, name)
	}
	sort.Strings(names)
	w.count(len(names))
	for _, name := range names {
		w.str(name)
		w.bytes(params[name])
	}
}

// target is what a call runs on: an index, or the hashes under a key prefix.
type target struct {
	name     string
	isPrefix bool
}

func onIndex(name string) target { return target{name: name} }

func onPrefix(prefix string) target { return target{name: prefix, isPrefix: true} }

// target writes a target: 0 and an index, or 1 and a key prefix.
func (w *request) target(on target) {
	w.flag(on.isPrefix)
	w.str(on.name)
}

// searchRequest writes a search request of the native library (rations.h).
func searchRequest(on target, query string, o *SearchOptions) *request {
	if o == nil {
		o = &SearchOptions{}
	}
	w := &request{}
	w.target(on)
	w.str(query)
	var flags uint16
	for bit, on := range []bool{o.NoContent, o.WithScores, o.ExplainScore, o.WithSortKeys, o.Verbatim, o.InOrder, o.WithPageToken} {
		if on {
			flags |= 1 << bit
		}
	}
	w.u16(flags)
	w.flag(o.Limit != nil)
	if o.Limit != nil {
		w.u64(o.Limit.Offset)
		w.u64(o.Limit.Count)
	}
	w.flag(o.SortBy != nil)
	if o.SortBy != nil {
		w.str(o.SortBy.Field)
		o.SortBy.order(w)
	}
	w.count(len(o.Return))
	for _, f := range o.Return {
		w.str(f.Name)
		w.str(f.Alias)
	}
	w.str(o.Scorer)
	w.strings(o.InFields)
	w.strings(o.InKeys)
	w.count(len(o.Filters))
	for _, f := range o.Filters {
		w.str(f.Field)
		w.bound(f.Min)
		w.bound(f.Max)
	}
	w.params(o.Params)
	w.optU32(o.Dialect)
	w.flag(o.Slop != nil)
	if o.Slop != nil {
		w.u32(uint32(min(uint64(max(*o.Slop, 0)), math.MaxUint32)))
	}
	w.str(o.Language)
	w.queryTimeout(o.Timeout)
	w.flag(o.Summarize != nil)
	if s := o.Summarize; s != nil {
		w.strings(s.Fields)
		w.optU32(s.Frags)
		w.optU32(s.Len)
		w.flag(s.Separator != "")
		if s.Separator != "" {
			w.str(s.Separator)
		}
	}
	w.flag(o.Highlight != nil)
	if h := o.Highlight; h != nil {
		w.strings(h.Fields)
		w.str(h.Open)
		w.str(h.Close)
	}
	w.flag(o.After != nil)
	if o.After != nil {
		if len(o.After) == 0 {
			w.fail(errors.New("rations: the page token is empty"))
		}
		w.bytes(o.After)
	}
	w.count(len(o.FieldFilters))
	for _, f := range o.FieldFilters {
		if f.write == nil {
			w.fail(errors.New("rations: a field filter was not built with TagFilter or RangeFilter"))
			break
		}
		f.write(w)
	}
	w.text(o.Text)
	w.text(o.Should)
	return w
}

// text writes the words of a text, or that there is none.
func (w *request) text(t *TextQuery) {
	w.flag(t != nil)
	if t == nil {
		return
	}
	w.str(t.Words)
	w.strings(t.Fields)
	w.flag(t.Analyzer.write != nil)
	if t.Analyzer.write != nil {
		t.Analyzer.write(w)
	}
	w.flag(t.Language != "")
	if t.Language != "" {
		w.str(t.Language)
	}
}

// Search returns the documents of an index (or alias) that match a query. opts may be nil.
func (e *Engine) Search(index, query string, opts *SearchOptions) (*SearchResult, error) {
	return e.search(onIndex(index), query, opts)
}

// SearchPrefix is Search over the hashes whose key starts with prefix, on an index that Rations picks;
// SearchResult.Index names it. The empty prefix stands for all keys.
//
// An index can answer if prefix is its one key prefix, it has no filter, and it has every field that the
// search names; a word without a field needs an index with all the text fields of the indexes over the
// prefix. Of those it is the one with the highest IndexDefinition.Priority, then with the fewest indexed
// fields, then the first by name. The next page (SearchOptions.After) comes from the index of the page
// before it.
//
// It fails if prefix is not the one prefix of any index, or if none has all the fields: the error names
// them.
func (e *Engine) SearchPrefix(prefix, query string, opts *SearchOptions) (*SearchResult, error) {
	return e.search(onPrefix(prefix), query, opts)
}

func (e *Engine) search(on target, query string, opts *SearchOptions) (*SearchResult, error) {
	reply, err := e.run(opSearch, searchRequest(on, query, opts))
	if err != nil {
		return nil, err
	}
	return decodeSearch(reply)
}
