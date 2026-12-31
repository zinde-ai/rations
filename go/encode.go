package rations

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"
)

// The operations of the native library (the table in crates/rations-ffi/include/rations.h).
const (
	opHashSet          = 100
	opHashGet          = 101
	opHashGetMany      = 102
	opHashGetAll       = 103
	opHashRemove       = 104
	opHashSetIfAbsent  = 105
	opHashHas          = 106
	opHashLen          = 107
	opHashFieldNames   = 108
	opHashFieldValues  = 109
	opHashFieldLen     = 110
	opHashIncrement    = 111
	opHashIncrementFlt = 112
	opHashRandomFields = 113
	opHashFieldsMatch  = 114
	opHashSetMany      = 115
	opDelete           = 200
	opExists           = 201
	opListKeys         = 202
	opExpire           = 203
	opExpireAt         = 204
	opTTL              = 205
	opPersist          = 206
	opCreateIndex      = 300
	opAlterIndex       = 301
	opDropIndex        = 302
	opListIndexes      = 303
	opIndexInfo        = 304
	opAddAlias         = 305
	opUpdateAlias      = 306
	opDeleteAlias      = 307
	opTagValues        = 308
	opAnalyze          = 309
	opSetSynonymGroup  = 310
	opDelSynonymGroup  = 311
	opSynonymGroups    = 312
	opSuggestAdd       = 400
	opSuggestGet       = 401
	opSuggestDelete    = 402
	opSuggestLen       = 403
	opSearch           = 500
	opAggregate        = 501
	opAggregateCursor  = 502
	opCursorRead       = 503
	opCursorDelete     = 504
	opCursorSweep      = 505
	opFreeUnusedMemory = 600
)

// request builds the bytes of one request of the native library: integers little-endian, bytes
// and strings with a u32 length in front. A value that cannot be written (too long) is kept as
// the first error.
type request struct {
	data []byte
	err  error
}

func (w *request) u8(v byte) { w.data = append(w.data, v) }

func (w *request) u16(v uint16) { w.data = binary.LittleEndian.AppendUint16(w.data, v) }

func (w *request) u32(v uint32) { w.data = binary.LittleEndian.AppendUint32(w.data, v) }

func (w *request) u64(v uint64) { w.data = binary.LittleEndian.AppendUint64(w.data, v) }

func (w *request) i64(v int64) { w.u64(uint64(v)) }

func (w *request) f64(v float64) { w.u64(math.Float64bits(v)) }

func (w *request) flag(v bool) {
	if v {
		w.u8(1)
	} else {
		w.u8(0)
	}
}

// count writes the number of items that follow.
func (w *request) count(n int) {
	if uint64(n) > math.MaxUint32 {
		w.fail(fmt.Errorf("rations: %d items are more than a request holds", n))
		n = 0
	}
	w.u32(uint32(n))
}

func (w *request) bytes(v []byte) {
	w.count(len(v))
	w.data = append(w.data, v...)
}

func (w *request) str(v string) {
	w.count(len(v))
	w.data = append(w.data, v...)
}

// fields writes the number of fields, then the name and the value of each.
func (w *request) fields(fields []Field) {
	w.count(len(fields))
	for _, f := range fields {
		w.str(f.Name)
		w.bytes(f.Value)
	}
}

func (w *request) fail(err error) {
	if w.err == nil {
		w.err = err
	}
}

// duration writes a time as u64 seconds and u32 nanoseconds; a negative one is 0.
func (w *request) duration(d time.Duration) {
	if d < 0 {
		d = 0
	}
	w.u64(uint64(d / time.Second))
	w.u32(uint32(d % time.Second))
}

// queryTimeout writes a positive query time limit in whole milliseconds.
func (w *request) queryTimeout(d time.Duration) {
	w.flag(d > 0)
	if d > 0 {
		w.u64(uint64(max(1, d/time.Millisecond)))
	}
}

// run sends the request as operation op.
func (e *Engine) run(op uint32, w *request) ([]byte, error) {
	if w.err != nil {
		return nil, &Error{Message: w.err.Error()}
	}
	return e.call(op, w.data)
}

// runInteger runs an operation whose reply is an integer.
func (e *Engine) runInteger(op uint32, w *request) (int64, error) {
	reply, err := e.run(op, w)
	if err != nil {
		return 0, err
	}
	return decodeInteger(reply)
}

// runFlag runs an operation whose reply is 1 or 0.
func (e *Engine) runFlag(op uint32, w *request) (bool, error) {
	n, err := e.runInteger(op, w)
	return n == 1, err
}

// runList runs an operation whose reply is a list of strings.
func (e *Engine) runList(op uint32, w *request) ([]string, error) {
	reply, err := e.run(op, w)
	if err != nil {
		return nil, err
	}
	return decodeList(reply)
}

// runDone runs an operation whose reply is ok.
func (e *Engine) runDone(op uint32, w *request) error {
	reply, err := e.run(op, w)
	if err != nil {
		return err
	}
	return decodeOK(reply)
}
