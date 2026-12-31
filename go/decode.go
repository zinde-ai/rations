package rations

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
)

// The reply tags of the native library (crates/rations-ffi/src/reply.rs).
const (
	tagOK        = 0
	tagInteger   = 1
	tagBytes     = 2
	tagNil       = 3
	tagPairs     = 4
	tagSearch    = 5
	tagAggregate = 6
	tagList      = 7
	tagNullable  = 8
	tagCursor    = 9
	tagReport    = 10
	tagTerms     = 11
)

var errShort = errors.New("rations: the reply is cut short")

type reader struct {
	data []byte
	err  error
}

func (r *reader) take(n int) []byte {
	if r.err != nil || n < 0 || len(r.data) < n {
		r.err = errShort
		return nil
	}
	out := r.data[:n]
	r.data = r.data[n:]
	return out
}

func (r *reader) u8() byte {
	b := r.take(1)
	if b == nil {
		return 0
	}
	return b[0]
}

func (r *reader) u32() int {
	b := r.take(4)
	if b == nil {
		return 0
	}
	return int(binary.LittleEndian.Uint32(b))
}

func (r *reader) u64() uint64 {
	b := r.take(8)
	if b == nil {
		return 0
	}
	return binary.LittleEndian.Uint64(b)
}

func (r *reader) f64() float64 { return math.Float64frombits(r.u64()) }

func (r *reader) bytes() []byte {
	n := r.u32()
	b := r.take(n)
	if b == nil {
		return nil
	}
	// Never nil for a value that is there, even an empty one: nil means no value.
	return append(make([]byte, 0, n), b...)
}

func (r *reader) str() string { return string(r.bytes()) }

func expect(reply []byte, want byte) (*reader, error) {
	r := &reader{data: reply}
	if got := r.u8(); r.err != nil || got != want {
		return nil, fmt.Errorf("rations: unexpected reply (tag %d, want %d)", got, want)
	}
	return r, nil
}

func decodeOK(reply []byte) error {
	r, err := expect(reply, tagOK)
	if err != nil {
		return err
	}
	if len(r.data) != 0 {
		return errors.New("rations: the reply has bytes after its end")
	}
	return nil
}

func decodeInteger(reply []byte) (int64, error) {
	r, err := expect(reply, tagInteger)
	if err != nil {
		return 0, err
	}
	n := int64(r.u64())
	return n, r.err
}

func decodeBytes(reply []byte) ([]byte, bool, error) {
	if len(reply) == 1 && reply[0] == tagNil {
		return nil, false, nil
	}
	r, err := expect(reply, tagBytes)
	if err != nil {
		return nil, false, err
	}
	b := r.bytes()
	return b, true, r.err
}

func decodePairs(reply []byte) ([]Field, error) {
	r, err := expect(reply, tagPairs)
	if err != nil {
		return nil, err
	}
	n := r.u32()
	fields := make([]Field, 0, n)
	for i := 0; i < n && r.err == nil; i++ {
		name := r.str()
		fields = append(fields, Field{Name: name, Value: r.bytes()})
	}
	return fields, r.err
}

func decodeList(reply []byte) ([]string, error) {
	r, err := expect(reply, tagList)
	if err != nil {
		return nil, err
	}
	n := r.u32()
	out := make([]string, 0, n)
	for i := 0; i < n && r.err == nil; i++ {
		out = append(out, r.str())
	}
	return out, r.err
}

func decodeReport(reply []byte) (HashSetManyReport, error) {
	r, err := expect(reply, tagReport)
	if err != nil {
		return HashSetManyReport{}, err
	}
	report := HashSetManyReport{Written: int64(r.u64()), NewFields: int64(r.u64())}
	n := r.u32()
	for i := 0; i < n && r.err == nil; i++ {
		key := r.str()
		report.Rejected = append(report.Rejected, RejectedHash{Key: key, Reason: r.str()})
	}
	return report, r.err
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

// Explanation is the account of a score: a line of text and what it was made of.
type Explanation struct {
	Text     string
	Children []Explanation
}

// explanation reads an explanation: its text, the number of its parts and the parts.
func (r *reader) explanation() *Explanation {
	e := &Explanation{Text: r.str()}
	n := r.u32()
	for i := 0; i < n && r.err == nil; i++ {
		if part := r.explanation(); part != nil {
			e.Children = append(e.Children, *part)
		}
	}
	return e
}

// Document is one result of a search.
type Document struct {
	Key string
	// Score is set when the search asked for scores.
	Score    float64
	HasScore bool
	// Explanation says how the score came about; it is set when the search asked for it.
	Explanation *Explanation
	// SortKind says which of SortNumber and SortText holds the sort key.
	SortKind   SortKeyKind
	SortNumber float64
	SortText   []byte
	// Fields are the fields the document shows (none for NoContent).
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
	// Index is the name of the index that answered, also if the call named an alias.
	Index string
}

func decodeSearch(reply []byte) (*SearchResult, error) {
	r, err := expect(reply, tagSearch)
	if err != nil {
		return nil, err
	}
	result := &SearchResult{Total: r.u64()}
	n := r.u32()
	for i := 0; i < n && r.err == nil; i++ {
		doc := Document{Key: r.str()}
		if r.u8() == 1 {
			doc.HasScore = true
			doc.Score = r.f64()
		}
		if r.u8() == 1 {
			doc.Explanation = r.explanation()
		}
		switch r.u8() {
		case 1:
			doc.SortKind = SortKeyMissing
		case 2:
			doc.SortKind = SortKeyNumber
			doc.SortNumber = r.f64()
		case 3:
			doc.SortKind = SortKeyText
			doc.SortText = r.bytes()
		}
		fields := r.u32()
		for j := 0; j < fields && r.err == nil; j++ {
			name := r.str()
			doc.Fields = append(doc.Fields, Field{Name: name, Value: r.bytes()})
		}
		result.Documents = append(result.Documents, doc)
	}
	if r.u8() == 1 {
		result.PageToken = r.bytes()
	}
	result.Index = r.str()
	if r.err == nil && len(r.data) != 0 {
		return nil, errors.New("rations: the reply has bytes after its end")
	}
	return result, r.err
}

// ValueKind says what a Value holds.
type ValueKind int

// The kinds of value of an aggregation row.
const (
	// Nil: no value.
	Nil ValueKind = iota
	// Number: Num.
	Number
	// Text: Text.
	Text
	// List: List.
	List
)

// Value is one column of an aggregation row.
type Value struct {
	Kind ValueKind
	Num  float64
	Text []byte
	List [][]byte
}

// Float reads a number, or a text that is one, as a number; false for any other value.
func (v Value) Float() (float64, bool) {
	switch v.Kind {
	case Number:
		return v.Num, true
	case Text:
		x, err := strconv.ParseFloat(string(v.Text), 64)
		return x, err == nil
	}
	return 0, false
}

// String is the text of a text value, a number written out for a number, and empty for any other.
func (v Value) String() string {
	switch v.Kind {
	case Number:
		return strconv.FormatFloat(v.Num, 'f', -1, 64)
	case Text:
		return string(v.Text)
	}
	return ""
}

// Row is a row of an aggregation: its columns in the order the pipeline gives them.
type Row []Column

// Column is a named value.
type Column struct {
	Name  string
	Value Value
}

// Get returns the value of a column by name (Nil when the row has none).
func (r Row) Get(name string) Value {
	for _, c := range r {
		if c.Name == name {
			return c.Value
		}
	}
	return Value{}
}

// AggregateResult is the result of an aggregation.
type AggregateResult struct {
	Total uint64
	Rows  []Row
	// Index is the name of the index that answered, also if the call named an alias.
	Index string
	// Warnings says why the rows ended early: an apply or filter read a field that a document
	// lacks, so the rows stop before it. Empty (or nil) when nothing did; at most one text today.
	// Of a cursor, only the last batch has it, also when it has no row.
	Warnings []string
}

func decodeAggregate(reply []byte) (*AggregateResult, error) {
	r, err := expect(reply, tagAggregate)
	if err != nil {
		return nil, err
	}
	return r.aggregate()
}

// CursorBatch is one batch of the rows of an aggregation read through a cursor.
type CursorBatch struct {
	// ID is the cursor to read the next batch by; 0 when this is the last batch, and the
	// cursor is gone.
	ID int64
	// Result holds the batch's rows. Total is the number of groups in the first batch and
	// 0 after it.
	Result *AggregateResult
}

func decodeCursor(reply []byte) (*CursorBatch, error) {
	r, err := expect(reply, tagCursor)
	if err != nil {
		return nil, err
	}
	id := int64(r.u64())
	result, err := r.aggregate()
	if err != nil {
		return nil, err
	}
	return &CursorBatch{ID: id, Result: result}, nil
}

// aggregate reads an aggregate result after its tag.
func (r *reader) aggregate() (*AggregateResult, error) {
	result := &AggregateResult{Total: r.u64()}
	rows := r.u32()
	for i := 0; i < rows && r.err == nil; i++ {
		cols := r.u32()
		row := make(Row, 0, cols)
		for j := 0; j < cols && r.err == nil; j++ {
			c := Column{Name: r.str()}
			switch r.u8() {
			case 1:
				c.Value = Value{Kind: Number, Num: r.f64()}
			case 2:
				c.Value = Value{Kind: Text, Text: r.bytes()}
			case 3:
				n := r.u32()
				items := make([][]byte, 0, n)
				for k := 0; k < n && r.err == nil; k++ {
					items = append(items, r.bytes())
				}
				c.Value = Value{Kind: List, List: items}
			}
			row = append(row, c)
		}
		result.Rows = append(result.Rows, row)
	}
	result.Index = r.str()
	warnings := r.u32()
	for i := 0; i < warnings && r.err == nil; i++ {
		result.Warnings = append(result.Warnings, r.str())
	}
	return result, r.err
}

func decodeByteList(reply []byte) ([][]byte, error) {
	r, err := expect(reply, tagList)
	if err != nil {
		return nil, err
	}
	n := r.u32()
	out := make([][]byte, 0, n)
	for i := 0; i < n && r.err == nil; i++ {
		out = append(out, r.bytes())
	}
	return out, r.err
}

func decodeNullable(reply []byte) ([][]byte, error) {
	r, err := expect(reply, tagNullable)
	if err != nil {
		return nil, err
	}
	n := r.u32()
	out := make([][]byte, 0, n)
	for i := 0; i < n && r.err == nil; i++ {
		if r.u8() == 1 {
			out = append(out, r.bytes())
		} else {
			out = append(out, nil)
		}
	}
	return out, r.err
}
