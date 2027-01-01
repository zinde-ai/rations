package client

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/zinde-ai/rations/go/client/pb"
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

func (k SortKey) proto() *pb.SortField {
	order := pb.Order_ORDER_ASC
	if k.Desc {
		order = pb.Order_ORDER_DESC
	}
	return &pb.SortField{Field: k.Field, Order: order}
}

// Limit is a page: the first Offset matches are skipped, then at most Count are
// returned.
type Limit struct {
	Offset, Count uint64
}

// ReturnField is a field to return: its name and, when not empty, the name it is shown under.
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
type FieldFilter struct {
	tag    *pb.TagFilter
	number *NumericFilter
}

// TagFilter keeps the documents whose field has one of the values: a tag of a tag field, or one word
// of a text field as it is written. At least one value is needed.
func TagFilter(field string, values ...string) FieldFilter {
	return FieldFilter{tag: &pb.TagFilter{Field: field, Values: values}}
}

// RangeFilter keeps the documents whose numeric field is from min to max, written as the bounds of
// NumericFilter.
func RangeFilter(field, min, max string) FieldFilter {
	return FieldFilter{number: &NumericFilter{Field: field, Min: min, Max: max}}
}

func (f FieldFilter) proto() (*pb.FieldFilter, error) {
	switch {
	case f.tag != nil:
		return &pb.FieldFilter{Kind: &pb.FieldFilter_Tag{Tag: f.tag}}, nil
	case f.number != nil:
		number, err := f.number.proto()
		if err != nil {
			return nil, err
		}
		return &pb.FieldFilter{Kind: &pb.FieldFilter_Range{Range: number}}, nil
	default:
		return nil, errors.New("rations client: a field filter was not built with TagFilter or RangeFilter")
	}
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

func (t *TextQuery) proto() *pb.TextQuery {
	if t == nil {
		return nil
	}
	return &pb.TextQuery{Words: t.Words, Fields: t.Fields, Analyzer: t.Analyzer.ref, Language: optionalString(t.Language)}
}

// Summarize asks for summaries: the text fields are cut down to the fragments around the query's
// words. Without Fields every text field is. Zero values mean the server's defaults.
type Summarize struct {
	Fields    []string
	Frags     int
	Len       int
	Separator string
}

// Highlight asks for highlighting: the query's words are wrapped in tags ("<b>" and "</b>" when Open
// and Close are empty). Without Fields every text field is.
type Highlight struct {
	Fields      []string
	Open, Close string
}

// PageToken is where a page of a search ended: SearchResult.PageToken of a search with
// SearchOptions.WithPageToken, for SearchOptions.After. It is opaque bytes that may be stored and
// sent anywhere, and any pod takes it. It is not encrypted: it holds the key of the last document
// and its sort value, or its score and the word statistics behind it.
//
// The last page has no token, and a search with a nil After starts from the first page. So stop
// when the token is empty:
//
//	opts := &client.SearchOptions{SortBy: &client.SortKey{Field: "price"}, WithPageToken: true}
//	page, err := c.Search(ctx, "shop", "*", opts)
//	for err == nil {
//		show(page.Documents)
//		if len(page.PageToken) == 0 {
//			break
//		}
//		opts.After = page.PageToken
//		page, err = c.Search(ctx, "shop", "*", opts)
//	}
type PageToken []byte

// SearchOptions are the options of Search; the zero value (or nil) asks for the first ten
// matches with their fields. Each field is the option of that name in docs/FEATURES.md.
type SearchOptions struct {
	// Limit is the page; nil means the first 10 matches.
	Limit *Limit
	// SortBy is the one field to sort by; nil leaves the order open.
	SortBy *SortKey
	// Return names what comes back: only these fields, under these names; none means every field.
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
	// Params are the $names of the query (dialect 2 and later).
	Params map[string][]byte
	// Dialect is the dialect of the query, 1 to 4; 0 means the server's default.
	Dialect  int
	Verbatim bool
	// Slop is how far apart the words of a plain query may be; nil means the default.
	Slop    *int
	InOrder bool
	// Summarize cuts the text fields down; Highlight marks the query's words.
	Summarize *Summarize
	Highlight *Highlight
	// Language is the language of the query's stems; empty means english, the only one. It does not
	// choose the language of the text that is searched: TextQuery.Language does.
	Language string
	// Timeout is the longest the server works on the query, waiting included. When it passes, the call
	// fails without a result and IsQueryTimeout is true for the error; the call is not tried again.
	// Positive durations below one millisecond are sent as one millisecond. Zero leaves it out.
	Timeout time.Duration
	// WithPageToken asks for SearchResult.PageToken, to continue after the page with After. An
	// index without a text field then lists by key when there is no SortBy.
	WithPageToken bool
	// After continues after the page that this token came with, and asks for the next token; nil
	// starts from the first page. A token that is empty and not nil is refused. The query and the
	// options that choose or order the documents must be those of that page; Limit.Count, what is
	// returned of each document and Timeout may change. A damaged token, one of another search, one
	// made before the definition of the index changed and one with a Limit.Offset above 0 are
	// refused as INVALID_ARGUMENT.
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
	// Use it once every pod runs a server that knows it: an older one ignores it without an error.
	Should *TextQuery
}

func bound(text string) (*pb.Bound, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, nil
	}
	exclusive := strings.HasPrefix(text, "(")
	// ParseFloat reads "inf", "+inf" and "-inf" too.
	x, err := strconv.ParseFloat(strings.TrimPrefix(text, "("), 64)
	if err != nil || math.IsNaN(x) {
		return nil, fmt.Errorf("rations client: the filter bound %q is not a number", text)
	}
	switch {
	case math.IsInf(x, 0) && !exclusive:
		return nil, nil
	case exclusive:
		return &pb.Bound{Kind: &pb.Bound_Exclusive{Exclusive: x}}, nil
	default:
		return &pb.Bound{Kind: &pb.Bound_Inclusive{Inclusive: x}}, nil
	}
}

func (f NumericFilter) proto() (*pb.NumericFilter, error) {
	min, err := bound(f.Min)
	if err != nil {
		return nil, err
	}
	max, err := bound(f.Max)
	if err != nil {
		return nil, err
	}
	return &pb.NumericFilter{Field: f.Field, Min: min, Max: max}, nil
}

func optionalUint32(n int) *uint32 {
	if n <= 0 {
		return nil
	}
	v := uint32(n)
	return &v
}

// request makes the request for query, which names no index or key prefix yet.
func (o *SearchOptions) request(query string) (*pb.SearchRequest, error) {
	request := &pb.SearchRequest{Query: query}
	if o == nil {
		return request, nil
	}
	if o.Limit != nil {
		request.Limit = &pb.SearchLimit{Offset: o.Limit.Offset, Count: o.Limit.Count}
	}
	if o.SortBy != nil {
		request.SortBy = o.SortBy.proto()
	}
	for _, f := range o.Return {
		request.ReturnFields = append(request.ReturnFields, &pb.ReturnField{Name: f.Name, Alias: f.Alias})
	}
	request.NoContent = o.NoContent
	request.WithScores = o.WithScores
	request.ExplainScore = o.ExplainScore
	request.WithSortKeys = o.WithSortKeys
	request.Scorer = o.Scorer
	request.InFields = o.InFields
	request.InKeys = o.InKeys
	for _, f := range o.Filters {
		filter, err := f.proto()
		if err != nil {
			return nil, err
		}
		request.Filters = append(request.Filters, filter)
	}
	for _, f := range o.FieldFilters {
		filter, err := f.proto()
		if err != nil {
			return nil, err
		}
		request.FieldFilters = append(request.FieldFilters, filter)
	}
	request.Text = o.Text.proto()
	request.Should = o.Should.proto()
	request.Params = o.Params
	request.Dialect = optionalUint32(o.Dialect)
	request.Verbatim = o.Verbatim
	if o.Slop != nil {
		slop := uint32(max(*o.Slop, 0))
		request.Slop = &slop
	}
	request.InOrder = o.InOrder
	if s := o.Summarize; s != nil {
		request.Summarize = &pb.Summarize{Fields: s.Fields, Frags: optionalUint32(s.Frags), Len: optionalUint32(s.Len)}
		if s.Separator != "" {
			request.Summarize.Separator = &s.Separator
		}
	}
	if h := o.Highlight; h != nil {
		request.Highlight = &pb.Highlight{Fields: h.Fields, Open: h.Open, Close: h.Close}
	}
	request.Language = o.Language
	request.TimeoutMs = queryTimeout(o.Timeout)
	if o.After != nil && len(o.After) == 0 {
		return nil, errors.New("rations client: the page token is empty")
	}
	request.WithPageToken = o.WithPageToken
	request.After = o.After
	return request, nil
}

// SortKeyKind says what a document's sort key is.
type SortKeyKind int

// The kinds of sort key (SearchOptions.WithSortKeys).
const (
	// SortKeyNone: the search did not ask for sort keys.
	SortKeyNone SortKeyKind = iota
	// SortKeyMissing: the document has no value in the field sorted by.
	SortKeyMissing
	// SortKeyNumber: the number in SortNumber.
	SortKeyNumber
	// SortKeyText: the text in SortText.
	SortKeyText
)

// Explanation is how a score came about: a text and the parts it is made of.
type Explanation struct {
	Text     string
	Children []Explanation
}

func explanationOf(e *pb.ScoreExplanation) *Explanation {
	if e == nil {
		return nil
	}
	out := &Explanation{Text: e.GetText()}
	for _, c := range e.GetChildren() {
		out.Children = append(out.Children, *explanationOf(c))
	}
	return out
}

// Document is one result of a search.
type Document struct {
	Key string
	// Score is set when the search asked for scores (1 on an index without a text field).
	Score    float64
	HasScore bool
	// Explanation is set when the search asked for it.
	Explanation *Explanation
	// SortKind says which of SortNumber and SortText holds the sort key.
	SortKind   SortKeyKind
	SortNumber float64
	SortText   []byte
	// Fields are the fields the document shows (none for NoContent), as Return, Summarize and
	// Highlight made them.
	Fields []Field
}

// Field returns the value of the field name, and whether the document shows it.
func (d Document) Field(name string) ([]byte, bool) {
	for _, f := range d.Fields {
		if f.Name == name {
			return f.Value, true
		}
	}
	return nil, false
}

// SearchResult is the result of Search: how many documents matched and the page.
type SearchResult struct {
	// Total is how many documents matched, not only those of the page.
	Total     uint64
	Documents []Document
	// PageToken is where the page ended, if the search asked for it (WithPageToken or After) and
	// the page is full. Without one nothing follows: do not search again with it as After.
	PageToken PageToken
	// Index is the name of the index that answered, also if the call named an alias. A server of a
	// version that does not tell leaves it empty.
	Index string
}

func documentOf(d *pb.SearchDocument) Document {
	doc := Document{
		Key:         d.GetKey(),
		Explanation: explanationOf(d.GetExplanation()),
		Fields:      fieldsOf(d.GetFields()),
	}
	if d.Score != nil {
		doc.HasScore, doc.Score = true, d.GetScore()
	}
	if k := d.GetSortKey(); k != nil {
		switch kind := k.GetKind().(type) {
		case *pb.SortKey_Number:
			doc.SortKind, doc.SortNumber = SortKeyNumber, kind.Number
		case *pb.SortKey_Text:
			doc.SortKind, doc.SortText = SortKeyText, kind.Text
		default:
			doc.SortKind = SortKeyMissing
		}
	}
	return doc
}

// Search returns the documents of an index (or alias) that match a query. opts may be nil.
// The index spans every partition of the cluster, whichever pod is asked.
func (c *Client) Search(ctx context.Context, index, query string, opts *SearchOptions) (*SearchResult, error) {
	request, err := opts.request(query)
	if err != nil {
		return nil, &invalidError{err}
	}
	request.Index = index
	return c.search(ctx, request)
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
// It fails with NOT_FOUND (see [IsNotFound]) if prefix is not the one prefix of any index, and with
// INVALID_ARGUMENT if none has all the fields: the error names them.
func (c *Client) SearchPrefix(ctx context.Context, prefix, query string, opts *SearchOptions) (*SearchResult, error) {
	request, err := opts.request(query)
	if err != nil {
		return nil, &invalidError{err}
	}
	request.KeyPrefix = &prefix
	return c.search(ctx, request)
}

func (c *Client) search(ctx context.Context, request *pb.SearchRequest) (*SearchResult, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.Search(ctx, request)
	if err != nil {
		return nil, err
	}
	result := &SearchResult{Total: reply.GetTotal(), PageToken: reply.GetPageToken(), Index: reply.GetIndex()}
	for _, d := range reply.GetDocuments() {
		result.Documents = append(result.Documents, documentOf(d))
	}
	return result, nil
}

// queryTimeout encodes the query option in whole milliseconds.
func queryTimeout(d time.Duration) *uint64 {
	if d <= 0 {
		return nil
	}
	ms := uint64(max(1, d/time.Millisecond))
	return &ms
}
