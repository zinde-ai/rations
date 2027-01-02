package client

import (
	"context"

	"github.com/zinde-ai/rations/go/client/pb"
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

// IndexField is a field of an index schema. Only the options that fit the type are used.
type IndexField struct {
	// Name is the hash field it reads.
	Name string
	// Alias is the name queries use; empty means Name.
	Alias string
	Type  FieldType
	// Sortable marks the field as sortable; Unf makes a sortable field sort by its value as
	// written, not lower-cased.
	Sortable, Unf bool
	// NoIndex stores the field without indexing it.
	NoIndex bool
	// Separator is the separator of a tag field, one byte; empty means ",".
	Separator string
	// CaseSensitive makes a tag field match with case.
	CaseSensitive bool
	// IndexEmpty also indexes empty values; IndexMissing also indexes hashes without the field.
	IndexEmpty, IndexMissing bool
	// NoStem turns stemming off for a text field.
	NoStem bool
	// Weight is the weight of a text field in scores; nil means 1.
	Weight *float64
	// WithSuffixTrie is kept and shown on a text or tag field and changes nothing.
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
	// Language is set by IndexInfo only, on a version of a field with Languages: its code. IndexInfo
	// shows each version as a field, and Languages is empty there.
	Language string
}

func (f IndexField) proto() *pb.IndexField {
	field := &pb.IndexField{
		Name:           f.Name,
		Alias:          f.Alias,
		Type:           pb.IndexFieldType(f.Type),
		Sortable:       f.Sortable,
		Unf:            f.Unf,
		NoIndex:        f.NoIndex,
		Separator:      f.Separator,
		CaseSensitive:  f.CaseSensitive,
		IndexEmpty:     f.IndexEmpty,
		IndexMissing:   f.IndexMissing,
		NoStem:         f.NoStem,
		Weight:         f.Weight,
		WithSuffixTrie: f.WithSuffixTrie,
		Analyzer:       optionalString(f.Analyzer),
		// The server refuses it: only IndexInfo gives it.
		Language: optionalString(f.Language),
	}
	for _, l := range f.Languages {
		field.Languages = append(field.Languages, &pb.FieldLanguage{Code: l.Code, Analyzer: l.Analyzer})
	}
	return field
}

// optionalString leaves an empty text out of a request.
func optionalString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func indexFieldOf(f *pb.IndexField) IndexField {
	return IndexField{
		Name:           f.GetName(),
		Alias:          f.GetAlias(),
		Type:           FieldType(f.GetType()),
		Sortable:       f.GetSortable(),
		Unf:            f.GetUnf(),
		NoIndex:        f.GetNoIndex(),
		Separator:      f.GetSeparator(),
		CaseSensitive:  f.GetCaseSensitive(),
		IndexEmpty:     f.GetIndexEmpty(),
		IndexMissing:   f.GetIndexMissing(),
		NoStem:         f.GetNoStem(),
		Weight:         f.Weight,
		WithSuffixTrie: f.GetWithSuffixTrie(),
		Analyzer:       f.GetAnalyzer(),
		Language:       f.GetLanguage(),
	}
}

// StorageOption is a storage option of an index. IndexInfo shows it. NoOffsets and NoHL also
// change what a search can do; the others change nothing.
type StorageOption int

// The storage options.
const (
	// MaxTextFields is accepted and changes nothing.
	MaxTextFields StorageOption = StorageOption(pb.IndexStorageOption_INDEX_STORAGE_OPTION_MAX_TEXT_FIELDS)
	// NoOffsets makes the index refuse phrases, Slop and InOrder, and Highlight marks no word.
	NoOffsets = StorageOption(pb.IndexStorageOption_INDEX_STORAGE_OPTION_NO_OFFSETS)
	// NoHL makes Highlight mark no word.
	NoHL = StorageOption(pb.IndexStorageOption_INDEX_STORAGE_OPTION_NO_HL)
	// NoFields is accepted and changes nothing.
	NoFields = StorageOption(pb.IndexStorageOption_INDEX_STORAGE_OPTION_NO_FIELDS)
	// NoFreqs is accepted and changes nothing.
	NoFreqs = StorageOption(pb.IndexStorageOption_INDEX_STORAGE_OPTION_NO_FREQS)
)

// IndexDefinition is an index to create: its name, the hashes it holds and its schema.
type IndexDefinition struct {
	Name string
	// Prefixes are the key prefixes whose hashes the index holds; none means every hash.
	Prefixes []string
	// Filter is an expression such as "@price > 10"; only the hashes it is true for are
	// indexed.
	Filter string
	// DefaultScore is the score of a document, from 0 to 1; nil means 1.
	DefaultScore *float64
	// Language is the language of the index; empty means english. It is the built-in analyzer, such as
	// "spanish", of each text field without Analyzer, NoStem and Languages, also of one that is added later.
	Language       string
	StorageOptions []StorageOption
	Fields         []IndexField
	// Analyzers are the custom analyzers, which text fields name; at most 64.
	Analyzers []NamedAnalyzer
	// Priority decides where a call names a key prefix (SearchPrefix) and several indexes can answer
	// it: the index with the highest priority does. 0 is that of an index without one. It cannot be
	// changed later. Give one only when every pod runs a version that knows priorities.
	Priority int32
}

func storageOptionsProto(options []StorageOption) []pb.IndexStorageOption {
	var out []pb.IndexStorageOption
	for _, o := range options {
		out = append(out, pb.IndexStorageOption(o))
	}
	return out
}

// CreateIndex creates an index over the hashes under its prefixes. It fails with
// ALREADY_EXISTS (see [IsAlreadyExists]) if the name is taken.
func (c *Client) CreateIndex(ctx context.Context, index IndexDefinition) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	request := &pb.CreateIndexRequest{
		Name:           index.Name,
		Prefixes:       index.Prefixes,
		Filter:         index.Filter,
		DefaultScore:   index.DefaultScore,
		Language:       index.Language,
		StorageOptions: storageOptionsProto(index.StorageOptions),
		Priority:       index.Priority,
	}
	for _, f := range index.Fields {
		request.Fields = append(request.Fields, f.proto())
	}
	for _, a := range index.Analyzers {
		request.Analyzers = append(request.Analyzers, &pb.NamedAnalyzer{Name: a.Name, Definition: a.Definition.proto()})
	}
	_, err := c.rpc.CreateIndex(ctx, request)
	return err
}

// AlterIndex adds fields to an index, which is rebuilt over the
// hashes it holds.
func (c *Client) AlterIndex(ctx context.Context, index string, add ...IndexField) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	request := &pb.AlterIndexRequest{Name: index}
	for _, f := range add {
		request.AddFields = append(request.AddFields, f.proto())
	}
	_, err := c.rpc.AlterIndex(ctx, request)
	return err
}

// DropIndex drops an index; its hashes stay unless deleteDocuments is set.
func (c *Client) DropIndex(ctx context.Context, index string, deleteDocuments bool) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	_, err := c.rpc.DropIndex(ctx, &pb.DropIndexRequest{Name: index, DeleteDocuments: deleteDocuments})
	return err
}

// SynonymGroup is a named group of words that a search takes for each other.
type SynonymGroup struct {
	Name string
	// Words are the words as they were set.
	Words []string
}

// SetSynonymGroup sets the synonym group of the index (its name, not an alias) to words, in place
// of the words it had: a search for one of them then finds the others too. It fails with
// InvalidArgument, and changes nothing, without words, with a word that is empty or has white
// space, with more than 100 words or for a 1,001st group, and with NotFound if there is no such
// index.
func (c *Client) SetSynonymGroup(ctx context.Context, index, group string, words ...string) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	_, err := c.rpc.SetSynonymGroup(ctx, &pb.SetSynonymGroupRequest{Index: index, Group: group, Words: words})
	return err
}

// DeleteSynonymGroup deletes a synonym group of the index (its name, not an alias). It fails with
// InvalidArgument if there is no such group.
func (c *Client) DeleteSynonymGroup(ctx context.Context, index, group string) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	_, err := c.rpc.DeleteSynonymGroup(ctx, &pb.DeleteSynonymGroupRequest{Index: index, Group: group})
	return err
}

// SynonymGroups returns the synonym groups of an index (by name or alias), in the order of their
// names.
func (c *Client) SynonymGroups(ctx context.Context, index string) ([]SynonymGroup, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.SynonymGroups(ctx, &pb.SynonymGroupsRequest{Index: index})
	if err != nil {
		return nil, err
	}
	groups := make([]SynonymGroup, 0, len(reply.GetGroups()))
	for _, g := range reply.GetGroups() {
		groups = append(groups, SynonymGroup{Name: g.GetName(), Words: g.GetWords()})
	}
	return groups, nil
}

// ListIndexes returns the names of the indexes, sorted.
func (c *Client) ListIndexes(ctx context.Context) ([]string, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.ListIndexes(ctx, &pb.ListIndexesRequest{})
	if err != nil {
		return nil, err
	}
	return reply.GetNames(), nil
}

// IndexInfo describes an index.
type IndexInfo struct {
	Name           string
	Prefixes       []string
	Filter         string
	DefaultScore   float64
	StorageOptions []StorageOption
	Fields         []IndexField
	// Analyzers are the custom analyzers, in the order they were given.
	Analyzers []NamedAnalyzer
	// NumDocs is how many hashes the index holds, over every partition.
	NumDocs uint64
	// DataBytes is about how many bytes of memory the index's own copy of its records takes, over
	// every partition.
	// It and IndexBytes are estimates from a sample, and can be too low if a few values among
	// many small ones are very large. Both are 0 when unknown, while a pod runs an older version.
	DataBytes uint64
	// IndexBytes is about how many bytes only searches use: record sets, words, tags and number
	// ranges.
	IndexBytes uint64
	// Priority is the priority the index was created with, 0 without one.
	Priority int32
}

// IndexInfo returns the definition of an index (by name or alias), its document count and its size.
func (c *Client) IndexInfo(ctx context.Context, index string) (*IndexInfo, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.GetIndex(ctx, &pb.GetIndexRequest{Name: index})
	if err != nil {
		return nil, err
	}
	info := &IndexInfo{
		Name:         reply.GetName(),
		Prefixes:     reply.GetPrefixes(),
		Filter:       reply.GetFilter(),
		DefaultScore: reply.GetDefaultScore(),
		NumDocs:      reply.GetNumDocs(),
		DataBytes:    reply.GetDataBytes(),
		IndexBytes:   reply.GetIndexBytes(),
		Priority:     reply.GetPriority(),
	}
	for _, o := range reply.GetStorageOptions() {
		info.StorageOptions = append(info.StorageOptions, StorageOption(o))
	}
	for _, f := range reply.GetFields() {
		info.Fields = append(info.Fields, indexFieldOf(f))
	}
	for _, a := range reply.GetAnalyzers() {
		info.Analyzers = append(info.Analyzers, NamedAnalyzer{Name: a.GetName(), Definition: analyzerDefOf(a.GetDefinition())})
	}
	return info, nil
}

// AddAlias gives another name for an index.
func (c *Client) AddAlias(ctx context.Context, alias, index string) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	_, err := c.rpc.AddAlias(ctx, &pb.AliasRequest{Alias: alias, Index: index})
	return err
}

// UpdateAlias adds the alias, or moves it to another index.
func (c *Client) UpdateAlias(ctx context.Context, alias, index string) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	_, err := c.rpc.UpdateAlias(ctx, &pb.AliasRequest{Alias: alias, Index: index})
	return err
}

// DeleteAlias removes an alias.
func (c *Client) DeleteAlias(ctx context.Context, alias string) error {
	ctx, cancel := c.context(ctx)
	defer cancel()
	_, err := c.rpc.DeleteAlias(ctx, &pb.AliasRequest{Alias: alias})
	return err
}

// TagValues returns the distinct values of a tag field, sorted.
func (c *Client) TagValues(ctx context.Context, index, field string) ([]string, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.TagValues(ctx, &pb.TagValuesRequest{Index: index, Field: field})
	if err != nil {
		return nil, err
	}
	values := make([]string, 0, len(reply.GetValues()))
	for _, v := range reply.GetValues() {
		values = append(values, string(v))
	}
	return values, nil
}
