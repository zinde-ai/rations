package rations

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// FieldType is the type of an index field.
type FieldType int

// The types of an index field.
const (
	// TextField is matched by its words.
	TextField FieldType = iota + 1
	// TagField is a list of tags matched whole.
	TagField
	// NumericField is a number matched by range.
	NumericField
)

// IndexField is a field of an index schema: the hash field it reads, its name for queries, its
// type and options. Only the options that fit the type are used.
type IndexField struct {
	// Name is the hash field it reads.
	Name string
	// Alias is the name queries use; empty means Name.
	Alias string
	Type  FieldType
	// Sortable lets results be sorted by the field; Unf keeps its value unnormalized (with
	// Sortable).
	Sortable, Unf bool
	// NoIndex stores the field without indexing it.
	NoIndex bool
	// Separator is the separator of a tag field, one character; empty means ",".
	Separator string
	// CaseSensitive makes a tag field match with case.
	CaseSensitive bool
	// IndexEmpty also indexes empty values; IndexMissing also indexes hashes without the field.
	IndexEmpty, IndexMissing bool
	// NoStem turns stemming off for a text field.
	NoStem bool
	// Weight is the weight of a text field in scores; nil means 1.
	Weight *float64
	// WithSuffixTrie is kept on a text or tag field and changes nothing.
	WithSuffixTrie bool
	// Analyzer is the analyzer of a text field: a built-in one ("english", "standard", "keyword" or
	// another language, such as "spanish" or "japanese") or one of IndexDefinition.Analyzers. Empty means
	// that of IndexDefinition.Language, or standard with NoStem; the two cannot be given together.
	Analyzer string
	// Languages are the languages of a text field, at most 64. Each is a version of the field: a
	// text field of its own that reads the hash field "name.code". The hash field Name itself is
	// then not indexed. A query reaches one version by its full name (@description.en:(shoes)) or
	// with TextQuery.Language, and all of them by the name of the field. Analyzer and NoStem cannot
	// be given with it.
	Languages []FieldLanguage
}

// The bits of a field definition's flags (crates/rations-ffi/include/rations.h).
const (
	flagSortable      = 1 << 0
	flagUnf           = 1 << 1
	flagNoIndex       = 1 << 2
	flagCaseSensitive = 1 << 3
	flagIndexEmpty    = 1 << 4
	flagIndexMissing  = 1 << 5
	flagNoStem        = 1 << 6
	flagSuffixTrie    = 1 << 7
	flagSeparator     = 1 << 8
	flagWeight        = 1 << 9
	flagAnalyzer      = 1 << 10
	flagLanguages     = 1 << 11
)

// encode writes the field definition of a request.
func (f IndexField) encode(w *request) {
	var kind byte
	switch f.Type {
	case TextField:
		kind = 0
	case TagField:
		kind = 1
	case NumericField:
		kind = 2
	default:
		w.fail(fmt.Errorf("the field %q has no type: use TextField, TagField or NumericField", f.Name))
	}
	var flags uint16
	for _, option := range []struct {
		on  bool
		bit uint16
	}{
		{f.Sortable, flagSortable}, {f.Unf, flagUnf}, {f.NoIndex, flagNoIndex},
		{f.CaseSensitive, flagCaseSensitive}, {f.IndexEmpty, flagIndexEmpty},
		{f.IndexMissing, flagIndexMissing}, {f.NoStem, flagNoStem},
		{f.WithSuffixTrie, flagSuffixTrie}, {f.Analyzer != "", flagAnalyzer},
		{len(f.Languages) > 0, flagLanguages},
	} {
		if option.on {
			flags |= option.bit
		}
	}
	separator := rune(0)
	if f.Separator != "" {
		r, size := utf8.DecodeRuneInString(f.Separator)
		if size != len(f.Separator) || r == utf8.RuneError {
			w.fail(fmt.Errorf("the separator of the field %q is one character", f.Name))
		}
		separator = r
		flags |= flagSeparator
	}
	if f.Weight != nil {
		flags |= flagWeight
	}
	w.str(f.Name)
	w.str(f.Alias)
	w.u8(kind)
	w.u16(flags)
	if flags&flagSeparator != 0 {
		w.u32(uint32(separator))
	}
	if f.Weight != nil {
		w.f64(*f.Weight)
	}
	if f.Analyzer != "" {
		w.str(f.Analyzer)
	}
	if len(f.Languages) > 0 {
		w.count(len(f.Languages))
		for _, l := range f.Languages {
			w.str(l.Code)
			w.str(l.Analyzer)
		}
	}
}

// StorageOption is a storage option of an index. NoOffsets and NoHL change what a search can do;
// the others change nothing.
type StorageOption int

// The storage options.
const (
	// MaxTextFields is accepted and changes nothing.
	MaxTextFields StorageOption = iota + 1
	// NoOffsets makes the index refuse phrases, Slop and InOrder, and Highlight marks no word.
	NoOffsets
	// NoHL makes Highlight mark no word.
	NoHL
	// NoFields is accepted and changes nothing.
	NoFields
	// NoFreqs is accepted and changes nothing.
	NoFreqs
)

// IndexDefinition is an index to create: its name, the hashes it holds and its schema.
type IndexDefinition struct {
	Name string
	// Prefixes are the key prefixes whose hashes the index holds; none means every hash.
	Prefixes []string
	// Filter is an expression such as "@price > 10"; only the hashes it is true for are indexed.
	Filter string
	// DefaultScore is the score of a document, from 0 to 1; nil means 1.
	DefaultScore *float64
	// Language is the language of the index; empty means english. It is the built-in analyzer, such as
	// "spanish", of each text field without Analyzer, NoStem and Languages, also of one that is added later.
	Language       string
	StorageOptions []StorageOption
	Fields         []IndexField
	// Analyzers are the custom analyzers, which text fields name.
	Analyzers []NamedAnalyzer
	// Priority decides where a call names a key prefix (SearchPrefix) and several indexes can answer
	// it: the index with the highest priority does. 0 is that of an index without one. It cannot be
	// changed later.
	Priority int32
}

// CreateIndex creates an index over the hashes under its prefixes. It fails if the name is
// taken.
func (e *Engine) CreateIndex(index IndexDefinition) error {
	w := &request{}
	w.str(index.Name)
	w.count(len(index.Prefixes))
	for _, p := range index.Prefixes {
		w.str(p)
	}
	w.str(index.Filter)
	w.flag(index.DefaultScore != nil)
	if index.DefaultScore != nil {
		w.f64(*index.DefaultScore)
	}
	w.str(index.Language)
	w.count(len(index.StorageOptions))
	for _, o := range index.StorageOptions {
		if o < MaxTextFields || o > NoFreqs {
			w.fail(fmt.Errorf("unknown storage option %d", int(o)))
		}
		w.u8(byte(o - 1))
	}
	w.count(len(index.Fields))
	for _, f := range index.Fields {
		f.encode(w)
	}
	w.count(len(index.Analyzers))
	for _, a := range index.Analyzers {
		w.str(a.Name)
		a.Definition.encode(w)
	}
	w.i64(int64(index.Priority))
	return e.runDone(opCreateIndex, w)
}

// AlterIndex adds fields to an index, which is rebuilt over the hashes it holds.
func (e *Engine) AlterIndex(index string, add ...IndexField) error {
	w := &request{}
	w.str(index)
	w.count(len(add))
	for _, f := range add {
		f.encode(w)
	}
	return e.runDone(opAlterIndex, w)
}

// DropIndex drops an index; its hashes stay unless deleteDocuments is set.
func (e *Engine) DropIndex(index string, deleteDocuments bool) error {
	w := &request{}
	w.str(index)
	w.flag(deleteDocuments)
	return e.runDone(opDropIndex, w)
}

// SynonymGroup is a named group of words that a search takes for each other.
type SynonymGroup struct {
	Name string
	// Words are the words as they were set.
	Words []string
}

// SetSynonymGroup sets the synonym group of the index (its name, not an alias) to words, in place
// of the words it had: a search for one of them then finds the others too. It fails, and changes
// nothing, if the index is missing, there are no words, a word is empty or has white space, the
// group has more than 100 words, or it would be the 1,001st group.
func (e *Engine) SetSynonymGroup(index, group string, words ...string) error {
	w := &request{}
	w.str(index)
	w.str(group)
	w.count(len(words))
	for _, word := range words {
		w.str(word)
	}
	return e.runDone(opSetSynonymGroup, w)
}

// DeleteSynonymGroup deletes a synonym group of the index (its name, not an alias). It fails if
// either is missing.
func (e *Engine) DeleteSynonymGroup(index, group string) error {
	return e.runDone(opDelSynonymGroup, aliasRequest(index, group))
}

// SynonymGroups returns the synonym groups of an index (by name or alias), in the order of their
// names.
func (e *Engine) SynonymGroups(index string) ([]SynonymGroup, error) {
	reply, err := e.run(opSynonymGroups, keyRequest(index))
	if err != nil {
		return nil, err
	}
	words, err := decodePairs(reply)
	if err != nil {
		return nil, err
	}
	groups := []SynonymGroup{}
	for _, word := range words {
		if n := len(groups); n == 0 || groups[n-1].Name != word.Name {
			groups = append(groups, SynonymGroup{Name: word.Name})
		}
		last := &groups[len(groups)-1]
		last.Words = append(last.Words, string(word.Value))
	}
	return groups, nil
}

// ListIndexes returns the names of the indexes.
func (e *Engine) ListIndexes() ([]string, error) {
	return e.runList(opListIndexes, &request{})
}

// IndexInfo is what an index tells of itself.
type IndexInfo struct {
	Name         string
	Prefixes     []string
	Filter       string
	DefaultScore float64
	// Priority is the priority the index was created with, 0 without one.
	Priority int32
	// Attributes are the schema's field names (the alias where there is one), in order.
	Attributes []string
	// NumDocs is how many hashes the index holds.
	NumDocs uint64
	// DataBytes is about how many bytes of memory the index's own copy of its records takes.
	// It and IndexBytes are estimates from a sample, and can be too low if a few values among
	// many small ones are very large. They leave out the write log, field names and open cursors.
	DataBytes uint64
	// IndexBytes is about how many bytes only searches use: record sets, words, tags and number
	// ranges.
	IndexBytes uint64
}

func splitList(text string) []string {
	if text == "" {
		return nil
	}
	return strings.Split(text, ",")
}

// IndexInfo returns the definition of an index (by name or alias), its document count and its size.
func (e *Engine) IndexInfo(index string) (*IndexInfo, error) {
	reply, err := e.run(opIndexInfo, keyRequest(index))
	if err != nil {
		return nil, err
	}
	fields, err := decodePairs(reply)
	if err != nil {
		return nil, err
	}
	info := &IndexInfo{}
	for _, f := range fields {
		value := string(f.Value)
		switch f.Name {
		case "index_name":
			info.Name = value
		case "prefixes":
			info.Prefixes = splitList(value)
		case "default_score":
			info.DefaultScore, err = strconv.ParseFloat(value, 64)
		case "priority":
			var priority int64
			priority, err = strconv.ParseInt(value, 10, 32)
			info.Priority = int32(priority)
		case "filter":
			info.Filter = value
		case "attributes":
			info.Attributes = splitList(value)
		case "num_docs":
			info.NumDocs, err = strconv.ParseUint(value, 10, 64)
		case "data_bytes":
			info.DataBytes, err = strconv.ParseUint(value, 10, 64)
		case "index_bytes":
			info.IndexBytes, err = strconv.ParseUint(value, 10, 64)
		}
		if err != nil {
			return nil, errors.New("rations: the index information is malformed")
		}
	}
	return info, nil
}

func aliasRequest(alias, index string) *request {
	w := &request{}
	w.str(alias)
	w.str(index)
	return w
}

// AddAlias gives an index another name. It fails if the alias exists.
func (e *Engine) AddAlias(alias, index string) error {
	return e.runDone(opAddAlias, aliasRequest(alias, index))
}

// UpdateAlias adds the alias, or moves it to another index.
func (e *Engine) UpdateAlias(alias, index string) error {
	return e.runDone(opUpdateAlias, aliasRequest(alias, index))
}

// DeleteAlias removes an alias. It fails if there is none.
func (e *Engine) DeleteAlias(alias string) error {
	return e.runDone(opDeleteAlias, keyRequest(alias))
}

// TagValues returns the distinct values of a tag field, sorted.
func (e *Engine) TagValues(index, field string) ([]string, error) {
	return e.runList(opTagValues, aliasRequest(index, field))
}
