package client

import (
	"context"
	"io"
	"strconv"
	"time"

	"github.com/zinde-ai/rations/go/client/pb"
)

// Step is a step of an aggregation pipeline: build one with Load, LoadAll, GroupBy, Apply,
// Filter, SortBy or LimitRows.
type Step struct{ step *pb.AggregateStep }

// Load loads document fields into the rows.
func Load(fields ...string) Step {
	load := &pb.AggregateLoad{}
	for _, f := range fields {
		load.Fields = append(load.Fields, &pb.ReturnField{Name: f})
	}
	return Step{&pb.AggregateStep{Kind: &pb.AggregateStep_Load{Load: load}}}
}

// LoadAll loads every field of the documents into the rows.
func LoadAll() Step {
	return Step{&pb.AggregateStep{Kind: &pb.AggregateStep_Load{Load: &pb.AggregateLoad{All: true}}}}
}

// Reducer is a reducer of a GroupBy: a function, its arguments and the name of its result.
// docs/FEATURES.md lists the functions: COUNT, SUM, AVG, MIN, MAX, STDDEV, TOLIST, FIRST_VALUE,
// RANDOM_SAMPLE, COUNT_DISTINCT, COUNT_DISTINCTISH, QUANTILE. Arguments are field names with "@" ("@price").
type Reducer struct {
	Function string
	Args     []string
	// Alias is the name the result is shown under.
	Alias string
}

// Reduce makes a reducer: Reduce("SUM", "total", "@price").
func Reduce(function, alias string, args ...string) Reducer {
	return Reducer{Function: function, Args: args, Alias: alias}
}

// Count is the reducer COUNT shown as alias.
func Count(alias string) Reducer { return Reducer{Function: "COUNT", Alias: alias} }

// GroupBy makes one row for each distinct value of the fields (with or without "@"),
// holding the results of the reducers.
func GroupBy(fields []string, reducers ...Reducer) Step {
	group := &pb.AggregateGroupBy{Fields: fields}
	for _, r := range reducers {
		group.Reducers = append(group.Reducers, &pb.AggregateReducer{Function: r.Function, Args: r.Args, Alias: r.Alias})
	}
	return Step{&pb.AggregateStep{Kind: &pb.AggregateStep_GroupBy{GroupBy: group}}}
}

// Apply sets alias on every row to the value of an expression.
func Apply(expression, alias string) Step {
	return Step{&pb.AggregateStep{Kind: &pb.AggregateStep_Apply{Apply: &pb.AggregateApply{Expression: expression, Alias: alias}}}}
}

// Filter keeps the rows the expression is true for.
func Filter(expression string) Step {
	return Step{&pb.AggregateStep{Kind: &pb.AggregateStep_Filter{Filter: expression}}}
}

// SortBy sorts the rows by the keys (field names with or without "@") and keeps at
// most max of them when max is more than 0. Without a maximum only the first ten
// rows are kept.
func SortBy(max uint64, keys ...SortKey) Step {
	sort := &pb.AggregateSort{}
	for _, k := range keys {
		sort.Keys = append(sort.Keys, &pb.AggregateSortKey{Field: k.Field, Order: k.proto().Order})
	}
	if max > 0 {
		sort.Max = &max
	}
	return Step{&pb.AggregateStep{Kind: &pb.AggregateStep_SortBy{SortBy: sort}}}
}

// LimitRows skips the first offset rows and keeps at most count.
func LimitRows(offset, count uint64) Step {
	return Step{&pb.AggregateStep{Kind: &pb.AggregateStep_Limit{Limit: &pb.SearchLimit{Offset: offset, Count: count}}}}
}

// AggregateOptions are the options of an aggregation: the pipeline and what is around it. nil
// means no steps.
type AggregateOptions struct {
	// Timeout is the longest the server works on the query, waiting included. When it passes, the call
	// fails without rows or a cursor and IsQueryTimeout is true for the error; the call is not tried
	// again. Reading an open cursor has no such limit.
	// Positive durations below one millisecond are sent as one millisecond. Zero leaves it out.
	Timeout time.Duration
	// Steps run in this order.
	Steps []Step
	// Params are the $names of the query (dialect 2 and later).
	Params map[string][]byte
	// Dialect is the dialect of the query, 1 to 4; 0 means the server's default.
	Dialect  int
	Verbatim bool
	// AddScores starts each row with its document's score as __score.
	AddScores bool
	// InFields looks for words in these text fields only.
	InFields []string
}

// request makes the request for query on an index.
func (o *AggregateOptions) request(index, query string) *pb.AggregateRequest {
	request := &pb.AggregateRequest{Index: index, Query: query}
	if o == nil {
		return request
	}
	for _, s := range o.Steps {
		request.Steps = append(request.Steps, s.step)
	}
	request.Params = o.Params
	request.Dialect = optionalUint32(o.Dialect)
	request.Verbatim = o.Verbatim
	request.AddScores = o.AddScores
	request.InFields = o.InFields
	request.TimeoutMs = queryTimeout(o.Timeout)
	return request
}

// prefixRequest makes the request for query over the keys under a prefix.
func (o *AggregateOptions) prefixRequest(prefix, query string) *pb.AggregateRequest {
	request := o.request("", query)
	request.KeyPrefix = &prefix
	return request
}

// ValueKind says what a Value holds.
type ValueKind int

// The kinds of value of an aggregation row.
const (
	// Nil: no value.
	Nil ValueKind = iota
	// Text: Text (a number is written as decimal text; see Value.Float).
	Text
	// List: List.
	List
)

// Value is one column of an aggregation row.
type Value struct {
	Kind ValueKind
	Text []byte
	List [][]byte
}

// Float reads a text value as a number; false for any other value or a text that is no number.
func (v Value) Float() (float64, bool) {
	if v.Kind != Text {
		return 0, false
	}
	x, err := strconv.ParseFloat(string(v.Text), 64)
	return x, err == nil
}

// String is the text of a text value and empty for any other.
func (v Value) String() string {
	if v.Kind != Text {
		return ""
	}
	return string(v.Text)
}

// Column is a named value.
type Column struct {
	Name  string
	Value Value
}

// Row is a row of an aggregation: its columns in the order the pipeline gives them.
type Row []Column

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
	// Total is how many groups (or documents, once sorted) there are.
	Total uint64
	Rows  []Row
	// Index is the name of the index that answered, also if the call named an alias. A server of a
	// version that does not tell leaves it empty.
	Index string
	// Warnings says why the rows ended early: an apply or filter read a field that a document
	// lacks, so the rows stop before it. Empty (or nil) when nothing did; at most one text today.
	// Of a cursor, only the last batch has it, also when it has no row. A server of a version
	// that does not tell leaves it empty.
	Warnings []string
}

func rowsOf(rows []*pb.AggregateRow) []Row {
	out := make([]Row, 0, len(rows))
	for _, r := range rows {
		row := make(Row, 0, len(r.GetFields()))
		for _, f := range r.GetFields() {
			col := Column{Name: f.GetName()}
			switch v := f.GetValue().GetKind().(type) {
			case *pb.AggregateValue_Text:
				col.Value = Value{Kind: Text, Text: v.Text}
			case *pb.AggregateValue_List:
				col.Value = Value{Kind: List, List: v.List.GetItems()}
			}
			row = append(row, col)
		}
		out = append(out, row)
	}
	return out
}

// Aggregate runs an aggregation: all the rows the pipeline gives. The aggregation covers every
// partition of the cluster, whichever pod is asked. opts may be nil.
func (c *Client) Aggregate(ctx context.Context, index, query string, opts *AggregateOptions) (*AggregateResult, error) {
	return c.aggregate(ctx, opts.request(index, query))
}

// AggregatePrefix is Aggregate over the hashes whose key starts with prefix, on an index that Rations
// picks as SearchPrefix does; AggregateResult.Index names it. The index has every field that a step
// reads from the documents.
func (c *Client) AggregatePrefix(ctx context.Context, prefix, query string, opts *AggregateOptions) (*AggregateResult, error) {
	return c.aggregate(ctx, opts.prefixRequest(prefix, query))
}

func (c *Client) aggregate(ctx context.Context, request *pb.AggregateRequest) (*AggregateResult, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.Aggregate(ctx, request)
	if err != nil {
		return nil, err
	}
	return &AggregateResult{Total: reply.GetTotal(), Rows: rowsOf(reply.GetRows()), Index: reply.GetIndex(), Warnings: reply.GetWarnings()}, nil
}

// CursorBatch is one batch of the rows of an aggregation read through a cursor.
type CursorBatch struct {
	// ID is the cursor to read the next batch by; 0 when this is the last batch, and the cursor
	// is gone.
	ID int64
	// Result holds the batch's rows. Total is the number of groups in the first batch and 0 after
	// it.
	Result *AggregateResult
}

func batchOf(reply *pb.CursorBatchResponse) *CursorBatch {
	return &CursorBatch{
		ID:     reply.GetId(),
		Result: &AggregateResult{Total: reply.GetTotal(), Rows: rowsOf(reply.GetRows()), Index: reply.GetIndex(), Warnings: reply.GetWarnings()},
	}
}

// AggregateCursor runs an aggregation with a cursor: the first batch holds count rows (1000 when
// count is 0), and CursorRead gets the rest. A cursor is kept for 300 seconds after each read,
// and an index has at most 128 open. A cursor lives on the pod that was asked, and any pod can
// read it. opts may be nil. [Client.OpenCursor] wraps this in a [Cursor].
func (c *Client) AggregateCursor(ctx context.Context, index, query string, count int, opts *AggregateOptions) (*CursorBatch, error) {
	return c.aggregateCursor(ctx, opts.request(index, query), count)
}

// AggregatePrefixCursor is AggregateCursor over the hashes whose key starts with prefix, on an index
// that Rations picks as AggregatePrefix does. Read the rest through that index: CursorBatch.Result.Index.
func (c *Client) AggregatePrefixCursor(ctx context.Context, prefix, query string, count int, opts *AggregateOptions) (*CursorBatch, error) {
	return c.aggregateCursor(ctx, opts.prefixRequest(prefix, query), count)
}

func (c *Client) aggregateCursor(ctx context.Context, request *pb.AggregateRequest, count int) (*CursorBatch, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.AggregateCursor(ctx, &pb.AggregateCursorRequest{
		Aggregate: request,
		Count:     optionalUint32(count),
	})
	if err != nil {
		return nil, err
	}
	return batchOf(reply), nil
}

// CursorRead reads the next batch of the cursor id, count rows (0: as many as the
// last batch). A cursor that was read to its end, deleted or idle too long is an error (NOT_FOUND).
func (c *Client) CursorRead(ctx context.Context, index string, id int64, count int) (*CursorBatch, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.CursorRead(ctx, &pb.CursorReadRequest{Index: index, Id: id, Count: optionalUint32(count)})
	if err != nil {
		return nil, err
	}
	return batchOf(reply), nil
}

// CursorDelete forgets the cursor id.
func (c *Client) CursorDelete(ctx context.Context, index string, id int64) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	_, err := c.rpc.CursorDelete(ctx, &pb.CursorRequest{Index: index, Id: id})
	return err
}

// CursorSweep frees the cursors of the index that went idle for too long and says
// how many.
func (c *Client) CursorSweep(ctx context.Context, index string) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.CursorSweep(ctx, &pb.CursorSweepRequest{Index: index})
	if err != nil {
		return 0, err
	}
	return int64(reply.GetFreed()), nil
}

// Cursor reads the rows of an aggregation batch by batch.
//
//	cur, err := c.OpenCursor(ctx, "shop", "*", 500, opts)
//	if err != nil { ... }
//	defer cur.Close(ctx)
//	for {
//		rows, err := cur.Next(ctx)
//		if err == io.EOF { break }
//		if err != nil { ... }
//		...
//	}
//
// The server frees a cursor that sits idle for too long, so read it, or Close it, soon. A
// Cursor is not safe for concurrent use.
type Cursor struct {
	client *Client
	index  string
	id     int64
	total  uint64
	first  *CursorBatch
	done   bool
	// The warnings of the batch that Next gave last.
	warnings []string
}

// OpenCursor starts an aggregation with a cursor of count rows a batch (1000 when 0).
func (c *Client) OpenCursor(ctx context.Context, index, query string, count int, opts *AggregateOptions) (*Cursor, error) {
	first, err := c.AggregateCursor(ctx, index, query, count, opts)
	if err != nil {
		return nil, err
	}
	return &Cursor{client: c, index: index, id: first.ID, total: first.Result.Total, first: first, done: first.ID == 0}, nil
}

// Total is how many groups the aggregation has, as the first batch counted them.
func (cur *Cursor) Total() uint64 { return cur.total }

// Warnings says why the rows ended early, as [AggregateResult.Warnings]: of the batch that Next
// gave last, so only after the last batch, which may have no row. Ask when Next gave io.EOF.
func (cur *Cursor) Warnings() []string { return cur.warnings }

// Next returns the rows of the next batch, and io.EOF after the last one. The first call
// returns the batch the aggregation answered with.
func (cur *Cursor) Next(ctx context.Context) ([]Row, error) {
	if cur.first != nil {
		batch := cur.first
		cur.first = nil
		cur.warnings = batch.Result.Warnings
		return batch.Result.Rows, nil
	}
	if cur.done {
		return nil, io.EOF
	}
	batch, err := cur.client.CursorRead(ctx, cur.index, cur.id, 0)
	if err != nil {
		return nil, err
	}
	cur.id, cur.done = batch.ID, batch.ID == 0
	cur.warnings = batch.Result.Warnings
	return batch.Result.Rows, nil
}

// Close deletes the cursor on the server if it is still open. Closing twice is fine.
func (cur *Cursor) Close(ctx context.Context) error {
	cur.first = nil
	if cur.done {
		return nil
	}
	cur.done = true
	return cur.client.CursorDelete(ctx, cur.index, cur.id)
}
