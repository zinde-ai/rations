package client

import (
	"context"
	"errors"

	"github.com/zinde-ai/rations/go/client/pb"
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
	// Filters run in this order; at most 16.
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

func (d AnalyzerDef) proto() *pb.AnalyzerDefinition {
	t := d.Tokenizer
	sizes := &pb.GramSizes{Min: t.Min, Max: t.Max}
	// A kind that is not in the list stays empty, which the server refuses.
	tokenizer := &pb.AnalyzerTokenizer{}
	switch t.Kind {
	case StandardTokenizer:
		tokenizer.Kind = &pb.AnalyzerTokenizer_Standard{Standard: true}
	case KeywordTokenizer:
		tokenizer.Kind = &pb.AnalyzerTokenizer_Keyword{Keyword: true}
	case NgramTokenizer:
		tokenizer.Kind = &pb.AnalyzerTokenizer_Ngram{Ngram: sizes}
	case EdgeNgramTokenizer:
		tokenizer.Kind = &pb.AnalyzerTokenizer_EdgeNgram{EdgeNgram: sizes}
	case RegexSplitTokenizer:
		tokenizer.Kind = &pb.AnalyzerTokenizer_RegexSplit{RegexSplit: &pb.RegexSplit{Pattern: t.Pattern}}
	case RegexCaptureTokenizer:
		tokenizer.Kind = &pb.AnalyzerTokenizer_RegexCapture{RegexCapture: &pb.RegexCapture{Pattern: t.Pattern, Group: t.Group}}
	}
	out := &pb.AnalyzerDefinition{Tokenizer: tokenizer}
	for _, f := range d.Filters {
		out.Filters = append(out.Filters, pb.AnalyzerFilter(f))
	}
	return out
}

func analyzerDefOf(d *pb.AnalyzerDefinition) AnalyzerDef {
	var out AnalyzerDef
	switch kind := d.GetTokenizer().GetKind().(type) {
	case *pb.AnalyzerTokenizer_Standard:
		out.Tokenizer.Kind = StandardTokenizer
	case *pb.AnalyzerTokenizer_Keyword:
		out.Tokenizer.Kind = KeywordTokenizer
	case *pb.AnalyzerTokenizer_Ngram:
		out.Tokenizer = Tokenizer{Kind: NgramTokenizer, Min: kind.Ngram.GetMin(), Max: kind.Ngram.GetMax()}
	case *pb.AnalyzerTokenizer_EdgeNgram:
		out.Tokenizer = Tokenizer{Kind: EdgeNgramTokenizer, Min: kind.EdgeNgram.GetMin(), Max: kind.EdgeNgram.GetMax()}
	case *pb.AnalyzerTokenizer_RegexSplit:
		out.Tokenizer = Tokenizer{Kind: RegexSplitTokenizer, Pattern: kind.RegexSplit.GetPattern()}
	case *pb.AnalyzerTokenizer_RegexCapture:
		out.Tokenizer = Tokenizer{Kind: RegexCaptureTokenizer, Pattern: kind.RegexCapture.GetPattern(), Group: kind.RegexCapture.GetGroup()}
	}
	for _, f := range d.GetFilters() {
		out.Filters = append(out.Filters, AnalyzerFilter(f))
	}
	return out
}

// AnalyzerRef says which analyzer a call uses: build one with BuiltinAnalyzer, IndexAnalyzer or
// InlineAnalyzer. The zero value names none.
type AnalyzerRef struct{ ref *pb.AnalyzerRef }

// BuiltinAnalyzer is a built-in analyzer by its name: "english", "standard", "keyword" or
// another language, such as "spanish" or "japanese".
func BuiltinAnalyzer(name string) AnalyzerRef {
	return AnalyzerRef{&pb.AnalyzerRef{Kind: &pb.AnalyzerRef_Builtin{Builtin: name}}}
}

// IndexAnalyzer is an analyzer by the name that the text fields of an index (or alias) use: a
// custom analyzer of the index or a built-in one.
func IndexAnalyzer(index, name string) AnalyzerRef {
	return AnalyzerRef{&pb.AnalyzerRef{Kind: &pb.AnalyzerRef_Index{Index: &pb.IndexAnalyzer{Index: index, Name: name}}}}
}

// InlineAnalyzer is a definition given in place; no index needs to have it.
func InlineAnalyzer(definition AnalyzerDef) AnalyzerRef {
	return AnalyzerRef{&pb.AnalyzerRef{Kind: &pb.AnalyzerRef_Inline{Inline: definition.proto()}}}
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

var errNoAnalyzer = errors.New("rations client: no analyzer: use BuiltinAnalyzer, IndexAnalyzer or InlineAnalyzer")

// Analyze returns the terms an analyzer makes of a text, in the order they stand in it; nothing is
// stored. A text over 64 KiB, or one whose terms take more than 4 MiB, fails with
// INVALID_ARGUMENT, and so does an unknown analyzer. An unknown index is NOT_FOUND.
func (c *Client) Analyze(ctx context.Context, analyzer AnalyzerRef, text []byte) ([]Term, error) {
	if analyzer.ref == nil {
		return nil, &invalidError{errNoAnalyzer}
	}
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.Analyze(ctx, &pb.AnalyzeRequest{Analyzer: analyzer.ref, Text: text})
	if err != nil {
		return nil, err
	}
	terms := make([]Term, 0, len(reply.GetTerms()))
	for _, t := range reply.GetTerms() {
		terms = append(terms, Term{Text: t.GetText(), Position: t.GetPosition(), Start: t.GetStart(), End: t.GetEnd()})
	}
	return terms, nil
}
