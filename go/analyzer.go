package rations

import (
	"errors"
	"fmt"
)

// TokenizerKind says how a Tokenizer cuts a text into terms.
type TokenizerKind int

// The kinds of tokenizer.
const (
	// StandardTokenizer cuts words, at white space and punctuation. Case is kept.
	StandardTokenizer TokenizerKind = iota + 1
	// KeywordTokenizer makes the whole value one term.
	KeywordTokenizer
	// NgramTokenizer makes every run of Min to Max characters inside each word.
	NgramTokenizer
	// EdgeNgramTokenizer makes only the runs from the start of the word: se, sea, sear for search
	// with Min 2 and Max 4.
	EdgeNgramTokenizer
	// RegexSplitTokenizer makes terms of the text between the matches of Pattern: [-_/]+ cuts
	// a-b_c/d into a, b, c, d.
	RegexSplitTokenizer
	// RegexCaptureTokenizer makes a term of each match of Group of Pattern: (\w+)@(\w+)\.com with
	// Group 2 gives the domain of every address.
	RegexCaptureTokenizer
)

// Tokenizer is what an analyzer does first: it cuts a text into terms. Only the fields that its
// Kind names are used.
type Tokenizer struct {
	Kind TokenizerKind
	// Min and Max are the sizes of the grams in characters: 1 <= Min <= Max <= 15.
	Min, Max uint32
	// Pattern is in the syntax of the Rust regex crate and has at most 1000 bytes. It may not match
	// the empty string. Finding all its matches in a text takes at worst time that is quadratic in
	// the length of the text (a[^b]*b|a on many a), and nothing limits it: keep patterns simple
	// where values are long.
	Pattern string
	// Group is the group of Pattern whose text is the term; 0 is the whole match.
	Group uint32
}

// AnalyzerFilter is a step of an analyzer that rewrites, drops or adds terms.
type AnalyzerFilter int

// The filters of an analyzer.
const (
	// Lowercase writes every term in lower case.
	Lowercase AnalyzerFilter = iota + 1
	// EnglishStopwords drops the English stopwords.
	EnglishStopwords
	// EnglishStem adds the English stem of a term, written "+stem", after it. The stemmer reads
	// lower case, so list Lowercase before it.
	EnglishStem
	// FoldAccents folds Latin accents and expands letters such as ß to ss, preserving case.
	FoldAccents
)

// AnalyzerDef is a custom analyzer: a Tokenizer and the filters that run on its terms.
type AnalyzerDef struct {
	Tokenizer Tokenizer
	// Filters run in this order.
	Filters []AnalyzerFilter
}

// NamedAnalyzer is a custom analyzer of an index (IndexDefinition.Analyzers).
type NamedAnalyzer struct {
	// Name is what IndexField.Analyzer and FieldLanguage.Analyzer name it by. It may not be the
	// name of a built-in analyzer.
	Name       string
	Definition AnalyzerDef
}

// FieldLanguage is a language of a text field (IndexField.Languages).
type FieldLanguage struct {
	// Code is two or three lower-case letters, then parts of letters and digits after a "-" ("en",
	// "pt-br").
	Code string
	// Analyzer is the analyzer of the text in the language: a built-in one or a custom one of the
	// index.
	Analyzer string
}

// encode writes the analyzer definition of a request.
func (d AnalyzerDef) encode(w *request) {
	t := d.Tokenizer
	if t.Kind < StandardTokenizer || t.Kind > RegexCaptureTokenizer {
		w.fail(fmt.Errorf("rations: unknown kind of tokenizer %d", int(t.Kind)))
	}
	w.u8(byte(t.Kind - 1))
	switch t.Kind {
	case NgramTokenizer, EdgeNgramTokenizer:
		w.u32(t.Min)
		w.u32(t.Max)
	case RegexSplitTokenizer:
		w.str(t.Pattern)
	case RegexCaptureTokenizer:
		w.str(t.Pattern)
		w.u32(t.Group)
	}
	w.count(len(d.Filters))
	for _, f := range d.Filters {
		if f < Lowercase || f > FoldAccents {
			w.fail(fmt.Errorf("rations: unknown analyzer filter %d", int(f)))
		}
		w.u8(byte(f - 1))
	}
}

// AnalyzerRef says which analyzer a call uses: build one with BuiltinAnalyzer, IndexAnalyzer or
// InlineAnalyzer. The zero value names none.
type AnalyzerRef struct{ write func(*request) }

// BuiltinAnalyzer is a built-in analyzer by its name: "english", "standard", "keyword", another
// language, such as "spanish", or "chinese", "japanese" or "korean". These three need a
// librations_ffi.a built with the Cargo feature of that name, and the last two Options.DictionaryDir.
func BuiltinAnalyzer(name string) AnalyzerRef {
	return AnalyzerRef{func(w *request) {
		w.u8(0)
		w.str(name)
	}}
}

// IndexAnalyzer is an analyzer by the name that the text fields of an index (or alias) use: a
// custom analyzer of the index or a built-in one.
func IndexAnalyzer(index, name string) AnalyzerRef {
	return AnalyzerRef{func(w *request) {
		w.u8(1)
		w.str(index)
		w.str(name)
	}}
}

// InlineAnalyzer is a definition given in place; no index needs to have it.
func InlineAnalyzer(definition AnalyzerDef) AnalyzerRef {
	return AnalyzerRef{func(w *request) {
		w.u8(2)
		definition.encode(w)
	}}
}

// Term is one term an analyzer makes of a text.
type Term struct {
	// Text is the term as an index stores it: a word, a gram, a "+stem" or the whole value.
	Text []byte
	// Position is which of the words that are kept the term comes from, counted from 0. The grams
	// and the stem of a word have the position of the word.
	Position uint32
	// Start and End are where its word starts in the text and where it ends (after its last byte),
	// in bytes.
	Start, End uint64
}

func decodeTerms(reply []byte) ([]Term, error) {
	r, err := expect(reply, tagTerms)
	if err != nil {
		return nil, err
	}
	n := r.u32()
	var terms []Term
	for i := 0; i < n && r.err == nil; i++ {
		terms = append(terms, Term{Text: r.bytes(), Position: uint32(r.u32()), Start: r.u64(), End: r.u64()})
	}
	return terms, r.err
}

var errNoAnalyzer = errors.New("rations: no analyzer: use BuiltinAnalyzer, IndexAnalyzer or InlineAnalyzer")

// Analyze returns the terms an analyzer makes of a text, in the order they stand in it; nothing is
// stored. A text over 64 KiB, an unknown analyzer and an unknown index are errors.
func (e *Engine) Analyze(analyzer AnalyzerRef, text []byte) ([]Term, error) {
	w := &request{}
	if analyzer.write == nil {
		w.fail(errNoAnalyzer)
	} else {
		analyzer.write(w)
	}
	w.bytes(text)
	reply, err := e.run(opAnalyze, w)
	if err != nil {
		return nil, err
	}
	return decodeTerms(reply)
}
