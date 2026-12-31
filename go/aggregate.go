package rations

import (
	"errors"
	"io"
	"time"
)

var errEmptyStep = errors.New("rations: an aggregation step was not built with Load, GroupBy, ...")

// Step is a step of an aggregation pipeline: build one with Load, LoadAll, GroupBy, Apply,
// Filter, SortBy or LimitRows.
type Step struct{ write func(*request) }

// Load puts fields of the documents into the rows.
func Load(fields ...string) Step {
	return Step{func(w *request) {
		w.u8(0)
		w.u8(0)
		w.count(len(fields))
		for _, f := range fields {
			w.str(f)
			w.str("")
		}
	}}
}

// LoadAll puts every field of the documents into the rows.
func LoadAll() Step {
	return Step{func(w *request) {
		w.u8(0)
		w.u8(1)
	}}
}

// Reducer is a reducer of GroupBy: a function over the rows of a group. docs/FEATURES.md lists
// them: COUNT, SUM, AVG, MIN, MAX, STDDEV, TOLIST, FIRST_VALUE, RANDOM_SAMPLE, COUNT_DISTINCT,
// COUNT_DISTINCTISH, QUANTILE. Arguments are field names with "@" ("@price").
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

// GroupBy gives one row for each distinct value of the fields (with or without "@"),
// holding the results of the reducers.
func GroupBy(fields []string, reducers ...Reducer) Step {
	return Step{func(w *request) {
		w.u8(1)
		w.strings(fields)
		w.count(len(reducers))
		for _, r := range reducers {
			w.str(r.Function)
			w.strings(r.Args)
			w.str(r.Alias)
		}
	}}
}

// Apply adds a column named alias with the value of the expression.
func Apply(expression, alias string) Step {
	return Step{func(w *request) {
		w.u8(2)
		w.str(expression)
		w.str(alias)
	}}
}

// Filter keeps the rows the expression is true for.
func Filter(expression string) Step {
	return Step{func(w *request) {
		w.u8(3)
		w.str(expression)
	}}
}

// SortBy sorts the rows by the keys (field names with or without "@") and keeps at
// most max of them when max is more than 0. Without a maximum only the first ten
// rows are kept.
func SortBy(max uint64, keys ...SortKey) Step {
	return Step{func(w *request) {
		w.u8(4)
		w.count(len(keys))
		for _, k := range keys {
			w.str(k.Field)
			k.order(w)
		}
		w.flag(max > 0)
		if max > 0 {
			w.u64(max)
		}
	}}
}

// LimitRows skips the first offset rows and keeps at most count.
func LimitRows(offset, count uint64) Step {
	return Step{func(w *request) {
		w.u8(5)
		w.u64(offset)
		w.u64(count)
	}}
}

// AggregateOptions are the options of an aggregation: the pipeline and what is around it. nil
// means no steps.
type AggregateOptions struct {
	// Timeout limits aggregation and cursor opening, including shard waits. Zero is unlimited.
	// Positive durations below one millisecond are rounded up to one millisecond.
	// An opened cursor has no query time limit on later reads.
	Timeout time.Duration
	// Steps run in this order.
	Steps []Step
	// Params are the $names of the query (dialect 2 and later); a value is UTF-8 text.
	Params map[string][]byte
	// Dialect is the version of the query language; 0 means the engine's default.
	Dialect  int
	Verbatim bool
	// AddScores starts each row with its document's score as __score.
	AddScores bool
	// InFields looks for words in these text fields only.
	InFields []string
}

// aggregateRequest writes an aggregate request of the native library (rations.h).
func aggregateRequest(on target, query string, o *AggregateOptions) *request {
	if o == nil {
		o = &AggregateOptions{}
	}
	w := &request{}
	w.target(on)
	w.str(query)
	var flags byte
	if o.Verbatim {
		flags |= 1
	}
	if o.AddScores {
		flags |= 2
	}
	w.u8(flags)
	w.optU32(o.Dialect)
	w.params(o.Params)
	w.queryTimeout(o.Timeout)
	w.strings(o.InFields)
	w.count(len(o.Steps))
	for _, s := range o.Steps {
		if s.write == nil {
			w.fail(errEmptyStep)
			break
		}
		s.write(w)
	}
	return w
}

// Aggregate runs an aggregation: all the rows the pipeline gives. opts may be nil.
func (e *Engine) Aggregate(index, query string, opts *AggregateOptions) (*AggregateResult, error) {
	return e.aggregate(onIndex(index), query, opts)
}

// AggregatePrefix is Aggregate over the hashes whose key starts with prefix, on an index that Rations
// picks as SearchPrefix does; AggregateResult.Index names it. The index has every field that a step
// reads from the documents.
func (e *Engine) AggregatePrefix(prefix, query string, opts *AggregateOptions) (*AggregateResult, error) {
	return e.aggregate(onPrefix(prefix), query, opts)
}

func (e *Engine) aggregate(on target, query string, opts *AggregateOptions) (*AggregateResult, error) {
	reply, err := e.run(opAggregate, aggregateRequest(on, query, opts))
	if err != nil {
		return nil, err
	}
	return decodeAggregate(reply)
}

// AggregateCursor runs an aggregation with a cursor: the first batch holds count rows (1000 when
// count is 0), and CursorRead gets the rest. A cursor is kept for 300 seconds after each read,
// and an index has at most 128 open. opts may be nil.
func (e *Engine) AggregateCursor(index, query string, count int, opts *AggregateOptions) (*CursorBatch, error) {
	return e.aggregateCursor(onIndex(index), query, count, opts)
}

// AggregatePrefixCursor is AggregateCursor over the hashes whose key starts with prefix, on an index
// that Rations picks as AggregatePrefix does. Read the rest through that index: CursorBatch.Result.Index.
func (e *Engine) AggregatePrefixCursor(prefix, query string, count int, opts *AggregateOptions) (*CursorBatch, error) {
	return e.aggregateCursor(onPrefix(prefix), query, count, opts)
}

func (e *Engine) aggregateCursor(on target, query string, count int, opts *AggregateOptions) (*CursorBatch, error) {
	w := aggregateRequest(on, query, opts)
	w.optU32(count)
	w.flag(false) // the idle time stays the default
	reply, err := e.run(opAggregateCursor, w)
	if err != nil {
		return nil, err
	}
	return decodeCursor(reply)
}

// CursorRead reads the next batch of the cursor id, count rows (0: as many as the last batch). A
// cursor that was read to its end, deleted or idle too long is an error.
func (e *Engine) CursorRead(index string, id int64, count int) (*CursorBatch, error) {
	w := keyRequest(index)
	w.i64(id)
	w.optU32(count)
	reply, err := e.run(opCursorRead, w)
	if err != nil {
		return nil, err
	}
	return decodeCursor(reply)
}

// CursorDelete forgets the cursor id.
func (e *Engine) CursorDelete(index string, id int64) error {
	w := keyRequest(index)
	w.i64(id)
	return e.runDone(opCursorDelete, w)
}

// CursorSweep frees the cursors that went idle for too long and says how many. The engine sweeps
// the cursors of every index, so index (kept so that the call is the client's) does not narrow it.
func (e *Engine) CursorSweep(index string) (int64, error) {
	return e.runInteger(opCursorSweep, &request{})
}

// Cursor reads the rows of an aggregation batch by batch.
//
//	cur, err := e.OpenCursor("shop", "*", 500, opts)
//	if err != nil { ... }
//	defer cur.Close()
//	for {
//		rows, err := cur.Next()
//		if err == io.EOF { break }
//		if err != nil { ... }
//		...
//	}
//
// The engine frees a cursor that sits idle for too long, so read it, or Close it, soon. A
// Cursor is not safe for concurrent use.
type Cursor struct {
	engine *Engine
	index  string
	id     int64
	total  uint64
	first  *CursorBatch
	done   bool
	// The warnings of the batch that Next gave last.
	warnings []string
}

// OpenCursor starts an aggregation with a cursor of count rows a batch (1000 when 0).
func (e *Engine) OpenCursor(index, query string, count int, opts *AggregateOptions) (*Cursor, error) {
	first, err := e.AggregateCursor(index, query, count, opts)
	if err != nil {
		return nil, err
	}
	return &Cursor{engine: e, index: index, id: first.ID, total: first.Result.Total, first: first, done: first.ID == 0}, nil
}

// Total is how many groups the aggregation has, as the first batch counted them.
func (cur *Cursor) Total() uint64 { return cur.total }

// Warnings says why the rows ended early, as [AggregateResult.Warnings]: of the batch that Next
// gave last, so only after the last batch, which may have no row. Ask when Next gave io.EOF.
func (cur *Cursor) Warnings() []string { return cur.warnings }

// Next returns the rows of the next batch, and io.EOF after the last one. The first call
// returns the batch the aggregation answered with.
func (cur *Cursor) Next() ([]Row, error) {
	if cur.first != nil {
		batch := cur.first
		cur.first = nil
		cur.warnings = batch.Result.Warnings
		return batch.Result.Rows, nil
	}
	if cur.done {
		return nil, io.EOF
	}
	batch, err := cur.engine.CursorRead(cur.index, cur.id, 0)
	if err != nil {
		return nil, err
	}
	cur.id, cur.done = batch.ID, batch.ID == 0
	cur.warnings = batch.Result.Warnings
	return batch.Result.Rows, nil
}

// Close deletes the cursor in the engine if it is still open. Closing twice is fine.
func (cur *Cursor) Close() error {
	cur.first = nil
	if cur.done {
		return nil
	}
	cur.done = true
	return cur.engine.CursorDelete(cur.index, cur.id)
}
