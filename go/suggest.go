package rations

import (
	"errors"
	"math"
	"strconv"
)

// SuggestAdd adds a string to a suggestion dictionary and returns the size of the dictionary.
// With incr the score is added to the string's score; payload is kept with the string when not
// nil.
func (e *Engine) SuggestAdd(dict, text string, score float64, incr bool, payload []byte) (int64, error) {
	w := &request{}
	w.str(dict)
	w.str(text)
	w.f64(score)
	w.u8(flagByte(incr, 1))
	w.flag(payload != nil)
	if payload != nil {
		w.bytes(payload)
	}
	return e.runInteger(opSuggestAdd, w)
}

func flagByte(on bool, bit byte) byte {
	if on {
		return bit
	}
	return 0
}

// SuggestGetOptions are the options of SuggestGet; the zero value (or nil) asks for the best 5.
type SuggestGetOptions struct {
	// Fuzzy also finds strings within one edit of the prefix.
	Fuzzy bool
	// Max is at most this many strings; 0 means 5.
	Max          int
	WithScores   bool
	WithPayloads bool
	// Trim drops the strings that score far below the best.
	Trim bool
}

// Suggestion is a string of a suggestion dictionary.
type Suggestion struct {
	Text string
	// Score is set when the call asked for scores.
	Score    float64
	HasScore bool
	// Payload is set when the call asked for payloads and the string has one.
	Payload []byte
}

// SuggestGet returns the strings of a dictionary that start with prefix, best first. opts may be
// nil.
func (e *Engine) SuggestGet(dict, prefix string, opts *SuggestGetOptions) ([]Suggestion, error) {
	if opts == nil {
		opts = &SuggestGetOptions{}
	}
	w := &request{}
	w.str(dict)
	w.str(prefix)
	w.u8(flagByte(opts.Fuzzy, 1) | flagByte(opts.WithScores, 2) | flagByte(opts.Trim, 4) | flagByte(opts.WithPayloads, 8))
	w.flag(opts.Max > 0)
	if opts.Max > 0 {
		w.u32(uint32(min(uint64(opts.Max), math.MaxUint32)))
	}
	reply, err := e.run(opSuggestGet, w)
	if err != nil {
		return nil, err
	}
	items, err := decodeNullable(reply)
	if err != nil {
		return nil, err
	}
	stride := 1 + int(flagByte(opts.WithScores, 1)) + int(flagByte(opts.WithPayloads, 1))
	if len(items)%stride != 0 {
		return nil, errors.New("rations: the reply is cut short")
	}
	out := make([]Suggestion, 0, len(items)/stride)
	for i := 0; i < len(items); i += stride {
		s := Suggestion{Text: string(items[i])}
		next := i + 1
		if opts.WithScores {
			if s.Score, err = strconv.ParseFloat(string(items[next]), 64); err != nil {
				return nil, errors.New("rations: a score in the reply is not a number")
			}
			s.HasScore = true
			next++
		}
		if opts.WithPayloads {
			s.Payload = items[next]
		}
		out = append(out, s)
	}
	return out, nil
}

// SuggestDelete removes a string from a dictionary and says whether it was there.
func (e *Engine) SuggestDelete(dict, text string) (bool, error) {
	w := &request{}
	w.str(dict)
	w.str(text)
	return e.runFlag(opSuggestDelete, w)
}

// SuggestLen returns the number of strings in a dictionary.
func (e *Engine) SuggestLen(dict string) (int64, error) {
	return e.runInteger(opSuggestLen, keyRequest(dict))
}
