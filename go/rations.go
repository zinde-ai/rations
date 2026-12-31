// Package rations embeds the Rust search engine of Rations in a Go program through cgo.
//
// An Engine holds an in-memory database with its indexes and hashes. Hashes, keys, indexes,
// aliases and suggestions are used through typed methods (HashSet, Expire, CreateIndex,
// SuggestAdd, ...) whose names and types are those of the Go client (module go/client), without
// the context argument, so code moves between the embedded engine and the client. Search and
// aggregation take typed options too (SearchOptions, AggregateOptions and the steps).
//
// Build the native library first (see the README of this directory):
//
//	cargo build --release -p rations-ffi
package rations

/*
#cgo CFLAGS: -I${SRCDIR}/../crates/rations-ffi/include
#cgo LDFLAGS: ${SRCDIR}/../target/release/librations_ffi.a -lm -lpthread
#cgo linux LDFLAGS: -ldl
#cgo darwin LDFLAGS: -framework Security -framework CoreFoundation
#include <stdlib.h>
#include "rations.h"
*/
import "C"

import (
	"errors"
	"runtime"
	"sync"
	"unsafe"
)

// Engine is an in-memory database with its indexes and hashes. It is safe for concurrent use;
// Close it when done.
type Engine struct {
	mu     sync.RWMutex
	handle *C.RationsEngine
}

// New creates an engine over a new in-memory database.
func New() *Engine {
	e := &Engine{handle: C.rations_engine_new()}
	runtime.SetFinalizer(e, func(e *Engine) { _ = e.Close() })
	return e
}

// Options are the settings of an engine. The zero value is what New uses.
type Options struct {
	// DictionaryDir is the directory that holds the dictionaries of the analyzers "japanese" (the
	// folder lindera-ipadic) and "korean" (lindera-ko-dic). Empty refuses both. The library must be
	// built with the Cargo features of these names; see the README.
	DictionaryDir string
}

// NewWithOptions creates an engine over a new in-memory database with these options. It fails if a
// path is not valid UTF-8. Whether a dictionary is there is known when an index first needs it.
func NewWithOptions(options Options) (*Engine, error) {
	var dir C.RationsBytes
	if len(options.DictionaryDir) > 0 {
		path := C.CBytes([]byte(options.DictionaryDir))
		defer C.free(path)
		dir = C.RationsBytes{ptr: (*C.uint8_t)(path), len: C.size_t(len(options.DictionaryDir))}
	}
	var text *C.char
	handle := C.rations_engine_new_with(dir, &text)
	if handle == nil {
		defer C.rations_string_free(text)
		return nil, errors.New("rations: " + C.GoString(text))
	}
	e := &Engine{handle: handle}
	runtime.SetFinalizer(e, func(e *Engine) { _ = e.Close() })
	return e, nil
}

// FreeUnusedMemory gives back the memory that deleted and expired hashes left behind in one part of
// the data (a shard) and says whether it did: call it again until it returns false.
//
//	for {
//		freed, err := e.FreeUnusedMemory()
//		if err != nil { ... }
//		if !freed { break }
//	}
//
// The engine never does it by itself. A part is worth it when a fifth of its tables is unused. The
// call copies it, which keeps a CPU busy for some seconds per million hashes and needs memory for the
// copy meanwhile. Other calls go on, but Close waits for it. Writes wait for a few milliseconds at a
// time, and longer, up to about a second, if they change the part faster than it is copied. If that is
// not enough either, the call gives up and returns false, and so does every call in the minute after
// it: false does not always mean that nothing is left to free.
//
// ListKeys and the pages of a search with a PageToken miss no key because of it.
func (e *Engine) FreeUnusedMemory() (bool, error) {
	freed, err := e.runInteger(opFreeUnusedMemory, &request{})
	return freed != 0, err
}

// ErrClosed is returned by calls on an engine that was closed.
var ErrClosed = errors.New("rations: the engine is closed")

// ErrQueryTimeout identifies an expired search, aggregation, or cursor opening.
var ErrQueryTimeout = errors.New("rations: query time limit expired")

// Close frees the engine and everything it holds. Closing twice is fine.
func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.handle != nil {
		C.rations_engine_free(e.handle)
		e.handle = nil
	}
	runtime.SetFinalizer(e, nil)
	return nil
}

// LiveObjects is how many engines, replies and error texts the native library has handed out
// and not had freed: 0 when everything was freed (for tests).
func LiveObjects() int { return int(C.rations_live_objects()) }

// Error is an error of the engine: the text it gives for the call that failed.
type Error struct{ Message string }

func (e *Error) Error() string { return e.Message }

type queryTimeoutError struct{ cause *Error }

func (e *queryTimeoutError) Error() string { return e.cause.Error() }

func (e *queryTimeoutError) Unwrap() []error { return []error{ErrQueryTimeout, e.cause} }

// call runs one typed operation of the native library (the table of rations.h) with its
// request, and returns its reply as the bytes the library encodes (see decode.go).
func (e *Engine) call(op uint32, request []byte) ([]byte, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.handle == nil {
		return nil, ErrClosed
	}
	var in C.RationsBytes
	if len(request) > 0 {
		p := C.CBytes(request)
		defer C.free(p)
		in = C.RationsBytes{ptr: (*C.uint8_t)(p), len: C.size_t(len(request))}
	}
	var out C.RationsBuf
	var errText *C.char
	if status := C.rations_call(e.handle, C.uint32_t(op), in, &out, &errText); status != 0 {
		message := "rations: unknown error"
		if errText != nil {
			message = C.GoString(errText)
			C.rations_string_free(errText)
		}
		err := &Error{Message: message}
		if status == C.RATIONS_QUERY_TIMEOUT {
			return nil, &queryTimeoutError{err}
		}
		return nil, err
	}
	reply := C.GoBytes(unsafe.Pointer(out.ptr), C.int(out.len))
	C.rations_buf_free(out)
	return reply, nil
}
