// rations gRPC API, version 1.
//
// rations is a cache: after a failure the client checks what it needs
// and reloads from its own source of truth. Every response therefore carries the
// generation of each partition it touched; a client that sees a generation change
// knows recent writes may be missing. A single node is partition 0; its generation starts
// at 1 and increases on every failover, also as seen by every replica.
//
// Status code mapping (library error -> gRPC status):
//
//   UnknownCollection                     NOT_FOUND
//   CollectionExists (different schema)   ALREADY_EXISTS
//   UnknownField, WrongFieldType,
//     DuplicateField, InvalidNumber,
//     missing or malformed request field  INVALID_ARGUMENT
//   TooManyFields, DictionaryFull         RESOURCE_EXHAUSTED
//   a call that adds data to a partition
//     that is nearly full                 RESOURCE_EXHAUSTED; NOT applied, see below
//   any call of Data or Rations to a pod
//     that runs as many as it may
//     (--max-calls)                       RESOURCE_EXHAUSTED; nothing was done, retry later. The
//                                         message starts with "too many calls at once"
//   AggregateCursor on a pod whose open
//     cursors take as much memory as they
//     may (--max-cursor-bytes)            RESOURCE_EXHAUSTED; the message starts with
//                                         "too many open cursors on this pod"
//   Search, Data.Query or ListKeys whose
//     reply is larger than the server
//     allows (--max-reply-bytes)          RESOURCE_EXHAUSTED; the message starts with
//                                         "the reply is larger than"; nothing is cut short
//   Io, Corrupt*, InvalidQueryParts,
//     a failed server task                INTERNAL
//   ALL write with fewer than min_insync_replicas replicas in sync
//                                         UNAVAILABLE, message starts with
//                                         "NOT_ENOUGH_REPLICAS"; the write was NOT applied
//   ALL write whose acks did not arrive in time (server ack timeout or
//     the client's deadline)              DEADLINE_EXCEEDED; the write may still have
//                                         been applied
//   unknown acks value                    INVALID_ARGUMENT
//   write or MASTER read sent to a
//     replica                             FAILED_PRECONDITION; while no master leads, the
//                                         pods have a replica answer the read
//   REPLICA_OK read on a replica that
//     has not caught up yet               UNAVAILABLE
//   write to a master that cannot renew
//     its lease               UNAVAILABLE; the write was NOT applied, retry it
//                                         (the partition is failing over)
//   any call but a health check to a pod
//     that is loading its snapshot        UNAVAILABLE with the metadata key
//                                         "rations-not-started"; the call was NOT started
//
// "rations-not-started" (any value) says that sending the call to another pod cannot run it twice,
// so do that for every kind of call, as after a connection that could not be opened. Only a pod
// that is loading its snapshot sends it, and pods do not pass it on.
//
// Time limit of a query: Search, Aggregate and AggregateCursor end on every partition once their
// `timeout_ms` or the deadline of the call has passed, whichever comes first. The answer is then
// DEADLINE_EXCEEDED, without rows and without an open cursor. The metadata key "rations-time-limit" says
// which one passed: "timeout_ms" or "client_deadline". A DEADLINE_EXCEEDED without the key says that
// something else took too long, such as a pod that did not answer.
//
// Message size: gRPC's default decode limit of 4 MiB applies; a larger message fails with
// OUT_OF_RANGE and nothing in it is stored. Keep WriteBatch messages small and stream
// several. A WriteBatch that ends in an error (unknown collection, bad acks, a cancelled
// call) gives no count: some records of earlier messages may be applied.
//
// Replica nodes reject every write and CreateCollection/DropCollection with
// FAILED_PRECONDITION. They serve reads with read preference REPLICA_OK; MASTER (or
// unspecified) reads get FAILED_PRECONDITION, and REPLICA_OK reads get UNAVAILABLE until
// the replica has caught up with its master once. A master serves both preferences.
// While no master leads, a replica that had caught up also answers the MASTER reads that
// another pod passes on to it. Such an answer may miss the last writes. Writes fail until a
// new master leads, and reads go to that one as soon as it does.
//
// A nearly full partition: while the memory in use on a partition's master is above a share of its
// memory limit (--memory-guard-percent), it refuses every call that adds data or may, an
// overwrite included, with RESOURCE_EXHAUSTED. The write log and the room set aside for it
// (--log-buffer-bytes) count on neither side:
//
//   Data      Insert, Replace, SetFields, WriteBatch
//   Rations   HashSet, HashSetMany, HashSetIfAbsent, HashIncrement, HashIncrementFloat,
//             SuggestAdd, CreateIndex, AlterIndex, SetSynonymGroup
//   Admin     CreateCollection
//
// The message names the partition, the memory in use and the threshold. A refused call changes
// nothing, except the two that write many: a WriteBatch checks before each message, and for each
// partition that has records in it, and a HashSetMany keeps what was written by then. An index or
// a collection is created, and an index altered, on no partition if one is full. Only if a
// partition fills up between that check and the change do the others keep a new collection, or the
// fields that AlterIndex adds. When there is room, CreateCollection or AlterIndex, sent again,
// does the rest. A collection that exists with the same schema, and an index that has the fields,
// take nothing more, so a full partition that has them does not refuse the call.
// Every other call works: reads, removals, expiry changes, aliases. The partition takes data
// again by itself once enough of it is deleted or has expired, so retry later, not at once.
//
// A missing key is not an error: Get, Exists, Ttl, Expire, Persist and Delete report it
// in their response. CreateCollection with the same name and schema succeeds again
// (idempotent); DropCollection of an unknown name succeeds with dropped = false.

// Code generated by protoc-gen-go. DO NOT EDIT.
// versions:
// 	protoc-gen-go v1.36.10
// 	protoc        v7.36.2
// source: rations/v1/rations.proto

package pb

import (
	protoreflect "google.golang.org/protobuf/reflect/protoreflect"
	protoimpl "google.golang.org/protobuf/runtime/protoimpl"
	reflect "reflect"
	sync "sync"
	unsafe "unsafe"
)

const (
	// Verify that this generated code is sufficiently up-to-date.
	_ = protoimpl.EnforceVersion(20 - protoimpl.MinVersion)
	// Verify that runtime/protoimpl is sufficiently up-to-date.
	_ = protoimpl.EnforceVersion(protoimpl.MaxVersion - 20)
)

// How many replicas must confirm a write. UNSPECIFIED means the server
// default (LEADER unless configured otherwise).
//
//	NONE    returns once the master has received the request, before it is applied.
//	        Fire and forget: no error is reported (an unknown collection, a bad number,
//	        a full dictionary, a partition that is nearly full are all silent and the
//	        write is dropped), and the response carries no outcome:
//	        counts are 0 or false, and a WriteBatch reports the records it accepted as
//	        `written` and rejects none. NONE writes are applied in the order received,
//	        but a later LEADER or ALL write may overtake an earlier NONE write.
//	LEADER  returns once the master has applied the write; errors are reported.
//	ALL     applies the write on the master, then returns once every in-sync replica has
//	        applied it as well. Before applying it checks that at least
//	        min_insync_replicas replicas are in sync. A replica that falls out of sync
//	        while the call waits is no longer waited for.
//
// For ALL the call waits at most the server's ack timeout, or the client's deadline
// (grpc-timeout) if that is shorter.
type Acks int32

const (
	Acks_ACKS_UNSPECIFIED Acks = 0
	Acks_ACKS_NONE        Acks = 1
	Acks_ACKS_LEADER      Acks = 2
	Acks_ACKS_ALL         Acks = 3
)

// Enum value maps for Acks.
var (
	Acks_name = map[int32]string{
		0: "ACKS_UNSPECIFIED",
		1: "ACKS_NONE",
		2: "ACKS_LEADER",
		3: "ACKS_ALL",
	}
	Acks_value = map[string]int32{
		"ACKS_UNSPECIFIED": 0,
		"ACKS_NONE":        1,
		"ACKS_LEADER":      2,
		"ACKS_ALL":         3,
	}
)

func (x Acks) Enum() *Acks {
	p := new(Acks)
	*p = x
	return p
}

func (x Acks) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (Acks) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[0].Descriptor()
}

func (Acks) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[0]
}

func (x Acks) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use Acks.Descriptor instead.
func (Acks) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{0}
}

// Where a read may be served from. Single node: only UNSPECIFIED (MASTER)
// and MASTER are accepted. Cluster: a MASTER read may miss the last writes while no master
// leads, because a replica answers it then.
type ReadPreference int32

const (
	ReadPreference_READ_PREFERENCE_UNSPECIFIED ReadPreference = 0
	ReadPreference_READ_PREFERENCE_MASTER      ReadPreference = 1
	ReadPreference_READ_PREFERENCE_REPLICA_OK  ReadPreference = 2
)

// Enum value maps for ReadPreference.
var (
	ReadPreference_name = map[int32]string{
		0: "READ_PREFERENCE_UNSPECIFIED",
		1: "READ_PREFERENCE_MASTER",
		2: "READ_PREFERENCE_REPLICA_OK",
	}
	ReadPreference_value = map[string]int32{
		"READ_PREFERENCE_UNSPECIFIED": 0,
		"READ_PREFERENCE_MASTER":      1,
		"READ_PREFERENCE_REPLICA_OK":  2,
	}
)

func (x ReadPreference) Enum() *ReadPreference {
	p := new(ReadPreference)
	*p = x
	return p
}

func (x ReadPreference) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (ReadPreference) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[1].Descriptor()
}

func (ReadPreference) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[1]
}

func (x ReadPreference) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use ReadPreference.Descriptor instead.
func (ReadPreference) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{1}
}

type FieldType int32

const (
	FieldType_FIELD_TYPE_UNSPECIFIED FieldType = 0 // rejected with INVALID_ARGUMENT
	FieldType_FIELD_TYPE_TEXT        FieldType = 1
	FieldType_FIELD_TYPE_NUMERIC     FieldType = 2
	FieldType_FIELD_TYPE_TAG         FieldType = 3 // comma-separated, case-insensitive tokens
)

// Enum value maps for FieldType.
var (
	FieldType_name = map[int32]string{
		0: "FIELD_TYPE_UNSPECIFIED",
		1: "FIELD_TYPE_TEXT",
		2: "FIELD_TYPE_NUMERIC",
		3: "FIELD_TYPE_TAG",
	}
	FieldType_value = map[string]int32{
		"FIELD_TYPE_UNSPECIFIED": 0,
		"FIELD_TYPE_TEXT":        1,
		"FIELD_TYPE_NUMERIC":     2,
		"FIELD_TYPE_TAG":         3,
	}
)

func (x FieldType) Enum() *FieldType {
	p := new(FieldType)
	*p = x
	return p
}

func (x FieldType) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (FieldType) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[2].Descriptor()
}

func (FieldType) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[2]
}

func (x FieldType) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use FieldType.Descriptor instead.
func (FieldType) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{2}
}

type Order int32

const (
	Order_ORDER_UNSPECIFIED Order = 0 // ascending
	Order_ORDER_ASC         Order = 1
	Order_ORDER_DESC        Order = 2
)

// Enum value maps for Order.
var (
	Order_name = map[int32]string{
		0: "ORDER_UNSPECIFIED",
		1: "ORDER_ASC",
		2: "ORDER_DESC",
	}
	Order_value = map[string]int32{
		"ORDER_UNSPECIFIED": 0,
		"ORDER_ASC":         1,
		"ORDER_DESC":        2,
	}
)

func (x Order) Enum() *Order {
	p := new(Order)
	*p = x
	return p
}

func (x Order) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (Order) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[3].Descriptor()
}

func (Order) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[3]
}

func (x Order) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use Order.Descriptor instead.
func (Order) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{3}
}

type IndexFieldType int32

const (
	IndexFieldType_INDEX_FIELD_TYPE_UNSPECIFIED IndexFieldType = 0 // rejected with INVALID_ARGUMENT
	IndexFieldType_INDEX_FIELD_TYPE_TEXT        IndexFieldType = 1
	IndexFieldType_INDEX_FIELD_TYPE_TAG         IndexFieldType = 2
	IndexFieldType_INDEX_FIELD_TYPE_NUMERIC     IndexFieldType = 3
)

// Enum value maps for IndexFieldType.
var (
	IndexFieldType_name = map[int32]string{
		0: "INDEX_FIELD_TYPE_UNSPECIFIED",
		1: "INDEX_FIELD_TYPE_TEXT",
		2: "INDEX_FIELD_TYPE_TAG",
		3: "INDEX_FIELD_TYPE_NUMERIC",
	}
	IndexFieldType_value = map[string]int32{
		"INDEX_FIELD_TYPE_UNSPECIFIED": 0,
		"INDEX_FIELD_TYPE_TEXT":        1,
		"INDEX_FIELD_TYPE_TAG":         2,
		"INDEX_FIELD_TYPE_NUMERIC":     3,
	}
)

func (x IndexFieldType) Enum() *IndexFieldType {
	p := new(IndexFieldType)
	*p = x
	return p
}

func (x IndexFieldType) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (IndexFieldType) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[4].Descriptor()
}

func (IndexFieldType) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[4]
}

func (x IndexFieldType) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use IndexFieldType.Descriptor instead.
func (IndexFieldType) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{4}
}

// A step that rewrites, drops or adds terms.
type AnalyzerFilter int32

const (
	AnalyzerFilter_ANALYZER_FILTER_UNSPECIFIED AnalyzerFilter = 0 // rejected with INVALID_ARGUMENT
	// Writes every term in lower case.
	AnalyzerFilter_ANALYZER_FILTER_LOWERCASE AnalyzerFilter = 1
	// Drops the English stopwords.
	AnalyzerFilter_ANALYZER_FILTER_ENGLISH_STOPWORDS AnalyzerFilter = 2
	// Adds the English stem of a term, written `+stem`, after it. The stemmer reads lower case, so
	// the filter for it comes first.
	AnalyzerFilter_ANALYZER_FILTER_ENGLISH_STEM AnalyzerFilter = 3
	// Writes Latin letters without their accents, and `ß`, `æ`, `œ`, `ø`, `ł`, `đ`, `ð` and `þ` as
	// `ss`, `ae`, `oe`, `o`, `l`, `d`, `d` and `th`. It goes after the English stopwords and before
	// the English stem. A gram tokenizer cuts the word after its accents are folded.
	AnalyzerFilter_ANALYZER_FILTER_FOLD_ACCENTS AnalyzerFilter = 4
)

// Enum value maps for AnalyzerFilter.
var (
	AnalyzerFilter_name = map[int32]string{
		0: "ANALYZER_FILTER_UNSPECIFIED",
		1: "ANALYZER_FILTER_LOWERCASE",
		2: "ANALYZER_FILTER_ENGLISH_STOPWORDS",
		3: "ANALYZER_FILTER_ENGLISH_STEM",
		4: "ANALYZER_FILTER_FOLD_ACCENTS",
	}
	AnalyzerFilter_value = map[string]int32{
		"ANALYZER_FILTER_UNSPECIFIED":       0,
		"ANALYZER_FILTER_LOWERCASE":         1,
		"ANALYZER_FILTER_ENGLISH_STOPWORDS": 2,
		"ANALYZER_FILTER_ENGLISH_STEM":      3,
		"ANALYZER_FILTER_FOLD_ACCENTS":      4,
	}
)

func (x AnalyzerFilter) Enum() *AnalyzerFilter {
	p := new(AnalyzerFilter)
	*p = x
	return p
}

func (x AnalyzerFilter) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (AnalyzerFilter) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[5].Descriptor()
}

func (AnalyzerFilter) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[5]
}

func (x AnalyzerFilter) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use AnalyzerFilter.Descriptor instead.
func (AnalyzerFilter) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{5}
}

// The storage options of an index. GetIndex shows them. An index with NO_OFFSETS refuses
// phrases, `slop` and `in_order`. With NO_OFFSETS or NO_HL `highlight` marks no word. The others
// change nothing.
type IndexStorageOption int32

const (
	IndexStorageOption_INDEX_STORAGE_OPTION_UNSPECIFIED     IndexStorageOption = 0 // rejected with INVALID_ARGUMENT
	IndexStorageOption_INDEX_STORAGE_OPTION_MAX_TEXT_FIELDS IndexStorageOption = 1
	IndexStorageOption_INDEX_STORAGE_OPTION_NO_OFFSETS      IndexStorageOption = 2
	IndexStorageOption_INDEX_STORAGE_OPTION_NO_HL           IndexStorageOption = 3
	IndexStorageOption_INDEX_STORAGE_OPTION_NO_FIELDS       IndexStorageOption = 4
	IndexStorageOption_INDEX_STORAGE_OPTION_NO_FREQS        IndexStorageOption = 5
)

// Enum value maps for IndexStorageOption.
var (
	IndexStorageOption_name = map[int32]string{
		0: "INDEX_STORAGE_OPTION_UNSPECIFIED",
		1: "INDEX_STORAGE_OPTION_MAX_TEXT_FIELDS",
		2: "INDEX_STORAGE_OPTION_NO_OFFSETS",
		3: "INDEX_STORAGE_OPTION_NO_HL",
		4: "INDEX_STORAGE_OPTION_NO_FIELDS",
		5: "INDEX_STORAGE_OPTION_NO_FREQS",
	}
	IndexStorageOption_value = map[string]int32{
		"INDEX_STORAGE_OPTION_UNSPECIFIED":     0,
		"INDEX_STORAGE_OPTION_MAX_TEXT_FIELDS": 1,
		"INDEX_STORAGE_OPTION_NO_OFFSETS":      2,
		"INDEX_STORAGE_OPTION_NO_HL":           3,
		"INDEX_STORAGE_OPTION_NO_FIELDS":       4,
		"INDEX_STORAGE_OPTION_NO_FREQS":        5,
	}
)

func (x IndexStorageOption) Enum() *IndexStorageOption {
	p := new(IndexStorageOption)
	*p = x
	return p
}

func (x IndexStorageOption) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (IndexStorageOption) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[6].Descriptor()
}

func (IndexStorageOption) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[6]
}

func (x IndexStorageOption) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use IndexStorageOption.Descriptor instead.
func (IndexStorageOption) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{6}
}

type Reducer_Kind int32

const (
	Reducer_KIND_UNSPECIFIED Reducer_Kind = 0 // rejected with INVALID_ARGUMENT
	Reducer_KIND_COUNT       Reducer_Kind = 1
	Reducer_KIND_SUM         Reducer_Kind = 2
	Reducer_KIND_MIN         Reducer_Kind = 3
	Reducer_KIND_MAX         Reducer_Kind = 4
	Reducer_KIND_AVG         Reducer_Kind = 5
)

// Enum value maps for Reducer_Kind.
var (
	Reducer_Kind_name = map[int32]string{
		0: "KIND_UNSPECIFIED",
		1: "KIND_COUNT",
		2: "KIND_SUM",
		3: "KIND_MIN",
		4: "KIND_MAX",
		5: "KIND_AVG",
	}
	Reducer_Kind_value = map[string]int32{
		"KIND_UNSPECIFIED": 0,
		"KIND_COUNT":       1,
		"KIND_SUM":         2,
		"KIND_MIN":         3,
		"KIND_MAX":         4,
		"KIND_AVG":         5,
	}
)

func (x Reducer_Kind) Enum() *Reducer_Kind {
	p := new(Reducer_Kind)
	*p = x
	return p
}

func (x Reducer_Kind) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (Reducer_Kind) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[7].Descriptor()
}

func (Reducer_Kind) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[7]
}

func (x Reducer_Kind) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use Reducer_Kind.Descriptor instead.
func (Reducer_Kind) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{31, 0}
}

type SplitStatus_Step int32

const (
	SplitStatus_STEP_UNSPECIFIED SplitStatus_Step = 0
	// The new partition copies the records; this one answers for all of them.
	SplitStatus_COPYING SplitStatus_Step = 1
	// Writes to the moving keys wait until the slot table is replaced.
	SplitStatus_SWITCHING SplitStatus_Step = 2
	// The new partition has the keys; this one deletes what it handed over.
	SplitStatus_CLEANING SplitStatus_Step = 3
)

// Enum value maps for SplitStatus_Step.
var (
	SplitStatus_Step_name = map[int32]string{
		0: "STEP_UNSPECIFIED",
		1: "COPYING",
		2: "SWITCHING",
		3: "CLEANING",
	}
	SplitStatus_Step_value = map[string]int32{
		"STEP_UNSPECIFIED": 0,
		"COPYING":          1,
		"SWITCHING":        2,
		"CLEANING":         3,
	}
)

func (x SplitStatus_Step) Enum() *SplitStatus_Step {
	p := new(SplitStatus_Step)
	*p = x
	return p
}

func (x SplitStatus_Step) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (SplitStatus_Step) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[8].Descriptor()
}

func (SplitStatus_Step) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[8]
}

func (x SplitStatus_Step) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use SplitStatus_Step.Descriptor instead.
func (SplitStatus_Step) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{168, 0}
}

type CopyStepRequest_Step int32

const (
	// Only answer.
	CopyStepRequest_ASK CopyStepRequest_Step = 0
	// Once the copy has everything up to `lsn`, apply nothing more of it, and answer when the
	// replicas in sync have it too.
	CopyStepRequest_END CopyStepRequest_Step = 1
	// Go on after an END with the same `id`: the slots stay where they are.
	CopyStepRequest_RESUME CopyStepRequest_Step = 2
	// The slots have changed owner in version `table_version` of the slot table.
	CopyStepRequest_MOVED CopyStepRequest_Step = 3
)

// Enum value maps for CopyStepRequest_Step.
var (
	CopyStepRequest_Step_name = map[int32]string{
		0: "ASK",
		1: "END",
		2: "RESUME",
		3: "MOVED",
	}
	CopyStepRequest_Step_value = map[string]int32{
		"ASK":    0,
		"END":    1,
		"RESUME": 2,
		"MOVED":  3,
	}
)

func (x CopyStepRequest_Step) Enum() *CopyStepRequest_Step {
	p := new(CopyStepRequest_Step)
	*p = x
	return p
}

func (x CopyStepRequest_Step) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

func (CopyStepRequest_Step) Descriptor() protoreflect.EnumDescriptor {
	return file_rations_v1_rations_proto_enumTypes[9].Descriptor()
}

func (CopyStepRequest_Step) Type() protoreflect.EnumType {
	return &file_rations_v1_rations_proto_enumTypes[9]
}

func (x CopyStepRequest_Step) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// Deprecated: Use CopyStepRequest_Step.Descriptor instead.
func (CopyStepRequest_Step) EnumDescriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{172, 0}
}

// The generation of one partition.
type PartitionGeneration struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Partition     uint32                 `protobuf:"varint,1,opt,name=partition,proto3" json:"partition,omitempty"`
	Generation    uint64                 `protobuf:"varint,2,opt,name=generation,proto3" json:"generation,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PartitionGeneration) Reset() {
	*x = PartitionGeneration{}
	mi := &file_rations_v1_rations_proto_msgTypes[0]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PartitionGeneration) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PartitionGeneration) ProtoMessage() {}

func (x *PartitionGeneration) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[0]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PartitionGeneration.ProtoReflect.Descriptor instead.
func (*PartitionGeneration) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{0}
}

func (x *PartitionGeneration) GetPartition() uint32 {
	if x != nil {
		return x.Partition
	}
	return 0
}

func (x *PartitionGeneration) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

// A field name and its value. Values are raw bytes; numeric fields are given as
// decimal text (for example "12.50") and come back in canonical form ("12.5").
type Field struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Value         []byte                 `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Field) Reset() {
	*x = Field{}
	mi := &file_rations_v1_rations_proto_msgTypes[1]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Field) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Field) ProtoMessage() {}

func (x *Field) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[1]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Field.ProtoReflect.Descriptor instead.
func (*Field) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{1}
}

func (x *Field) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *Field) GetValue() []byte {
	if x != nil {
		return x.Value
	}
	return nil
}

type FieldDef struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Type          FieldType              `protobuf:"varint,2,opt,name=type,proto3,enum=rations.v1.FieldType" json:"type,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FieldDef) Reset() {
	*x = FieldDef{}
	mi := &file_rations_v1_rations_proto_msgTypes[2]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FieldDef) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FieldDef) ProtoMessage() {}

func (x *FieldDef) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[2]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FieldDef.ProtoReflect.Descriptor instead.
func (*FieldDef) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{2}
}

func (x *FieldDef) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *FieldDef) GetType() FieldType {
	if x != nil {
		return x.Type
	}
	return FieldType_FIELD_TYPE_UNSPECIFIED
}

type InsertRequest struct {
	state      protoimpl.MessageState `protogen:"open.v1"`
	Collection string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Key        string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	Fields     []*Field               `protobuf:"bytes,3,rep,name=fields,proto3" json:"fields,omitempty"`
	// Optional time to live in milliseconds; absent means the record never expires.
	TtlMs         *uint64 `protobuf:"varint,4,opt,name=ttl_ms,json=ttlMs,proto3,oneof" json:"ttl_ms,omitempty"`
	Acks          Acks    `protobuf:"varint,5,opt,name=acks,proto3,enum=rations.v1.Acks" json:"acks,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InsertRequest) Reset() {
	*x = InsertRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[3]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InsertRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InsertRequest) ProtoMessage() {}

func (x *InsertRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[3]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InsertRequest.ProtoReflect.Descriptor instead.
func (*InsertRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{3}
}

func (x *InsertRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *InsertRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *InsertRequest) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *InsertRequest) GetTtlMs() uint64 {
	if x != nil && x.TtlMs != nil {
		return *x.TtlMs
	}
	return 0
}

func (x *InsertRequest) GetAcks() Acks {
	if x != nil {
		return x.Acks
	}
	return Acks_ACKS_UNSPECIFIED
}

type SetFieldsRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Collection    string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Key           string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	Fields        []*Field               `protobuf:"bytes,3,rep,name=fields,proto3" json:"fields,omitempty"`
	Acks          Acks                   `protobuf:"varint,4,opt,name=acks,proto3,enum=rations.v1.Acks" json:"acks,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SetFieldsRequest) Reset() {
	*x = SetFieldsRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[4]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SetFieldsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SetFieldsRequest) ProtoMessage() {}

func (x *SetFieldsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[4]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SetFieldsRequest.ProtoReflect.Descriptor instead.
func (*SetFieldsRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{4}
}

func (x *SetFieldsRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *SetFieldsRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *SetFieldsRequest) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *SetFieldsRequest) GetAcks() Acks {
	if x != nil {
		return x.Acks
	}
	return Acks_ACKS_UNSPECIFIED
}

type RemoveFieldsRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Collection    string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Key           string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	Names         []string               `protobuf:"bytes,3,rep,name=names,proto3" json:"names,omitempty"`
	Acks          Acks                   `protobuf:"varint,4,opt,name=acks,proto3,enum=rations.v1.Acks" json:"acks,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RemoveFieldsRequest) Reset() {
	*x = RemoveFieldsRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[5]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RemoveFieldsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RemoveFieldsRequest) ProtoMessage() {}

func (x *RemoveFieldsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[5]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RemoveFieldsRequest.ProtoReflect.Descriptor instead.
func (*RemoveFieldsRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{5}
}

func (x *RemoveFieldsRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *RemoveFieldsRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *RemoveFieldsRequest) GetNames() []string {
	if x != nil {
		return x.Names
	}
	return nil
}

func (x *RemoveFieldsRequest) GetAcks() Acks {
	if x != nil {
		return x.Acks
	}
	return Acks_ACKS_UNSPECIFIED
}

// Request for Delete and Persist.
type KeyRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Collection    string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Key           string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	Acks          Acks                   `protobuf:"varint,3,opt,name=acks,proto3,enum=rations.v1.Acks" json:"acks,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *KeyRequest) Reset() {
	*x = KeyRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[6]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *KeyRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*KeyRequest) ProtoMessage() {}

func (x *KeyRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[6]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use KeyRequest.ProtoReflect.Descriptor instead.
func (*KeyRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{6}
}

func (x *KeyRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *KeyRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *KeyRequest) GetAcks() Acks {
	if x != nil {
		return x.Acks
	}
	return Acks_ACKS_UNSPECIFIED
}

type GetRequest struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Collection     string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Key            string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	ReadPreference ReadPreference         `protobuf:"varint,3,opt,name=read_preference,json=readPreference,proto3,enum=rations.v1.ReadPreference" json:"read_preference,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *GetRequest) Reset() {
	*x = GetRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[7]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetRequest) ProtoMessage() {}

func (x *GetRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[7]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetRequest.ProtoReflect.Descriptor instead.
func (*GetRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{7}
}

func (x *GetRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *GetRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *GetRequest) GetReadPreference() ReadPreference {
	if x != nil {
		return x.ReadPreference
	}
	return ReadPreference_READ_PREFERENCE_UNSPECIFIED
}

type ExistsRequest struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Collection     string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Key            string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	ReadPreference ReadPreference         `protobuf:"varint,3,opt,name=read_preference,json=readPreference,proto3,enum=rations.v1.ReadPreference" json:"read_preference,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *ExistsRequest) Reset() {
	*x = ExistsRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[8]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExistsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExistsRequest) ProtoMessage() {}

func (x *ExistsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[8]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExistsRequest.ProtoReflect.Descriptor instead.
func (*ExistsRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{8}
}

func (x *ExistsRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *ExistsRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *ExistsRequest) GetReadPreference() ReadPreference {
	if x != nil {
		return x.ReadPreference
	}
	return ReadPreference_READ_PREFERENCE_UNSPECIFIED
}

type TtlRequest struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Collection     string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Key            string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	ReadPreference ReadPreference         `protobuf:"varint,3,opt,name=read_preference,json=readPreference,proto3,enum=rations.v1.ReadPreference" json:"read_preference,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *TtlRequest) Reset() {
	*x = TtlRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[9]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TtlRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TtlRequest) ProtoMessage() {}

func (x *TtlRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[9]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use TtlRequest.ProtoReflect.Descriptor instead.
func (*TtlRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{9}
}

func (x *TtlRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *TtlRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *TtlRequest) GetReadPreference() ReadPreference {
	if x != nil {
		return x.ReadPreference
	}
	return ReadPreference_READ_PREFERENCE_UNSPECIFIED
}

type ExpireRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Collection    string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Key           string                 `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	TtlMs         uint64                 `protobuf:"varint,3,opt,name=ttl_ms,json=ttlMs,proto3" json:"ttl_ms,omitempty"`
	Acks          Acks                   `protobuf:"varint,4,opt,name=acks,proto3,enum=rations.v1.Acks" json:"acks,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExpireRequest) Reset() {
	*x = ExpireRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[10]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExpireRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExpireRequest) ProtoMessage() {}

func (x *ExpireRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[10]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExpireRequest.ProtoReflect.Descriptor instead.
func (*ExpireRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{10}
}

func (x *ExpireRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *ExpireRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *ExpireRequest) GetTtlMs() uint64 {
	if x != nil {
		return x.TtlMs
	}
	return 0
}

func (x *ExpireRequest) GetAcks() Acks {
	if x != nil {
		return x.Acks
	}
	return Acks_ACKS_UNSPECIFIED
}

type WriteResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Generations   []*PartitionGeneration `protobuf:"bytes,1,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WriteResponse) Reset() {
	*x = WriteResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[11]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WriteResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WriteResponse) ProtoMessage() {}

func (x *WriteResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[11]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use WriteResponse.ProtoReflect.Descriptor instead.
func (*WriteResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{11}
}

func (x *WriteResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type RemoveFieldsResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// How many distinct requested fields the record had.
	Removed       uint64                 `protobuf:"varint,1,opt,name=removed,proto3" json:"removed,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RemoveFieldsResponse) Reset() {
	*x = RemoveFieldsResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[12]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RemoveFieldsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RemoveFieldsResponse) ProtoMessage() {}

func (x *RemoveFieldsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[12]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RemoveFieldsResponse.ProtoReflect.Descriptor instead.
func (*RemoveFieldsResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{12}
}

func (x *RemoveFieldsResponse) GetRemoved() uint64 {
	if x != nil {
		return x.Removed
	}
	return 0
}

func (x *RemoveFieldsResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type DeleteResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Deleted       bool                   `protobuf:"varint,1,opt,name=deleted,proto3" json:"deleted,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteResponse) Reset() {
	*x = DeleteResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[13]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteResponse) ProtoMessage() {}

func (x *DeleteResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[13]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteResponse.ProtoReflect.Descriptor instead.
func (*DeleteResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{13}
}

func (x *DeleteResponse) GetDeleted() bool {
	if x != nil {
		return x.Deleted
	}
	return false
}

func (x *DeleteResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type GetResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Found         bool                   `protobuf:"varint,1,opt,name=found,proto3" json:"found,omitempty"`
	Fields        []*Field               `protobuf:"bytes,2,rep,name=fields,proto3" json:"fields,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,3,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetResponse) Reset() {
	*x = GetResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[14]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetResponse) ProtoMessage() {}

func (x *GetResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[14]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetResponse.ProtoReflect.Descriptor instead.
func (*GetResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{14}
}

func (x *GetResponse) GetFound() bool {
	if x != nil {
		return x.Found
	}
	return false
}

func (x *GetResponse) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *GetResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type ExistsResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Exists        bool                   `protobuf:"varint,1,opt,name=exists,proto3" json:"exists,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExistsResponse) Reset() {
	*x = ExistsResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[15]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExistsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExistsResponse) ProtoMessage() {}

func (x *ExistsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[15]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExistsResponse.ProtoReflect.Descriptor instead.
func (*ExistsResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{15}
}

func (x *ExistsResponse) GetExists() bool {
	if x != nil {
		return x.Exists
	}
	return false
}

func (x *ExistsResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type ExpireResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// False if there was no live record; nothing changed.
	Found         bool                   `protobuf:"varint,1,opt,name=found,proto3" json:"found,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExpireResponse) Reset() {
	*x = ExpireResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[16]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExpireResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExpireResponse) ProtoMessage() {}

func (x *ExpireResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[16]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExpireResponse.ProtoReflect.Descriptor instead.
func (*ExpireResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{16}
}

func (x *ExpireResponse) GetFound() bool {
	if x != nil {
		return x.Found
	}
	return false
}

func (x *ExpireResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type PersistResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// True only if a live record had an expiry.
	HadExpiry     bool                   `protobuf:"varint,1,opt,name=had_expiry,json=hadExpiry,proto3" json:"had_expiry,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PersistResponse) Reset() {
	*x = PersistResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[17]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PersistResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PersistResponse) ProtoMessage() {}

func (x *PersistResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[17]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PersistResponse.ProtoReflect.Descriptor instead.
func (*PersistResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{17}
}

func (x *PersistResponse) GetHadExpiry() bool {
	if x != nil {
		return x.HadExpiry
	}
	return false
}

func (x *PersistResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type TtlResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Found bool                   `protobuf:"varint,1,opt,name=found,proto3" json:"found,omitempty"`
	// False if the record never expires (remaining_ms is then 0).
	HasExpiry     bool                   `protobuf:"varint,2,opt,name=has_expiry,json=hasExpiry,proto3" json:"has_expiry,omitempty"`
	RemainingMs   uint64                 `protobuf:"varint,3,opt,name=remaining_ms,json=remainingMs,proto3" json:"remaining_ms,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,4,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TtlResponse) Reset() {
	*x = TtlResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[18]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TtlResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TtlResponse) ProtoMessage() {}

func (x *TtlResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[18]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use TtlResponse.ProtoReflect.Descriptor instead.
func (*TtlResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{18}
}

func (x *TtlResponse) GetFound() bool {
	if x != nil {
		return x.Found
	}
	return false
}

func (x *TtlResponse) GetHasExpiry() bool {
	if x != nil {
		return x.HasExpiry
	}
	return false
}

func (x *TtlResponse) GetRemainingMs() uint64 {
	if x != nil {
		return x.RemainingMs
	}
	return 0
}

func (x *TtlResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type BatchRecord struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Fields        []*Field               `protobuf:"bytes,2,rep,name=fields,proto3" json:"fields,omitempty"`
	TtlMs         *uint64                `protobuf:"varint,3,opt,name=ttl_ms,json=ttlMs,proto3,oneof" json:"ttl_ms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *BatchRecord) Reset() {
	*x = BatchRecord{}
	mi := &file_rations_v1_rations_proto_msgTypes[19]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *BatchRecord) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*BatchRecord) ProtoMessage() {}

func (x *BatchRecord) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[19]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use BatchRecord.ProtoReflect.Descriptor instead.
func (*BatchRecord) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{19}
}

func (x *BatchRecord) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *BatchRecord) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *BatchRecord) GetTtlMs() uint64 {
	if x != nil && x.TtlMs != nil {
		return *x.TtlMs
	}
	return 0
}

type WriteBatchRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Collection    string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Records       []*BatchRecord         `protobuf:"bytes,2,rep,name=records,proto3" json:"records,omitempty"`
	Acks          Acks                   `protobuf:"varint,3,opt,name=acks,proto3,enum=rations.v1.Acks" json:"acks,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WriteBatchRequest) Reset() {
	*x = WriteBatchRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[20]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WriteBatchRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WriteBatchRequest) ProtoMessage() {}

func (x *WriteBatchRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[20]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use WriteBatchRequest.ProtoReflect.Descriptor instead.
func (*WriteBatchRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{20}
}

func (x *WriteBatchRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *WriteBatchRequest) GetRecords() []*BatchRecord {
	if x != nil {
		return x.Records
	}
	return nil
}

func (x *WriteBatchRequest) GetAcks() Acks {
	if x != nil {
		return x.Acks
	}
	return Acks_ACKS_UNSPECIFIED
}

type RejectedRecord struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Position of the record in the whole stream, counting from 0.
	Index uint64 `protobuf:"varint,1,opt,name=index,proto3" json:"index,omitempty"`
	Key   string `protobuf:"bytes,2,opt,name=key,proto3" json:"key,omitempty"`
	// A gRPC status code number (for example 3 for INVALID_ARGUMENT).
	Code          int32  `protobuf:"varint,3,opt,name=code,proto3" json:"code,omitempty"`
	Message       string `protobuf:"bytes,4,opt,name=message,proto3" json:"message,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RejectedRecord) Reset() {
	*x = RejectedRecord{}
	mi := &file_rations_v1_rations_proto_msgTypes[21]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RejectedRecord) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RejectedRecord) ProtoMessage() {}

func (x *RejectedRecord) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[21]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RejectedRecord.ProtoReflect.Descriptor instead.
func (*RejectedRecord) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{21}
}

func (x *RejectedRecord) GetIndex() uint64 {
	if x != nil {
		return x.Index
	}
	return 0
}

func (x *RejectedRecord) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *RejectedRecord) GetCode() int32 {
	if x != nil {
		return x.Code
	}
	return 0
}

func (x *RejectedRecord) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

type WriteBatchResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Written       uint64                 `protobuf:"varint,1,opt,name=written,proto3" json:"written,omitempty"`
	Rejected      []*RejectedRecord      `protobuf:"bytes,2,rep,name=rejected,proto3" json:"rejected,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,3,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *WriteBatchResponse) Reset() {
	*x = WriteBatchResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[22]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *WriteBatchResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*WriteBatchResponse) ProtoMessage() {}

func (x *WriteBatchResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[22]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use WriteBatchResponse.ProtoReflect.Descriptor instead.
func (*WriteBatchResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{22}
}

func (x *WriteBatchResponse) GetWritten() uint64 {
	if x != nil {
		return x.Written
	}
	return 0
}

func (x *WriteBatchResponse) GetRejected() []*RejectedRecord {
	if x != nil {
		return x.Rejected
	}
	return nil
}

func (x *WriteBatchResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type Filter struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Kind:
	//
	//	*Filter_Eq
	//	*Filter_OneOf
	//	*Filter_Range
	//	*Filter_Exists
	//	*Filter_Missing
	//	*Filter_AllOf
	//	*Filter_AnyOf
	//	*Filter_Negated
	//	*Filter_MatchAll
	Kind          isFilter_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Filter) Reset() {
	*x = Filter{}
	mi := &file_rations_v1_rations_proto_msgTypes[23]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Filter) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Filter) ProtoMessage() {}

func (x *Filter) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[23]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Filter.ProtoReflect.Descriptor instead.
func (*Filter) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{23}
}

func (x *Filter) GetKind() isFilter_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *Filter) GetEq() *EqFilter {
	if x != nil {
		if x, ok := x.Kind.(*Filter_Eq); ok {
			return x.Eq
		}
	}
	return nil
}

func (x *Filter) GetOneOf() *InFilter {
	if x != nil {
		if x, ok := x.Kind.(*Filter_OneOf); ok {
			return x.OneOf
		}
	}
	return nil
}

func (x *Filter) GetRange() *RangeFilter {
	if x != nil {
		if x, ok := x.Kind.(*Filter_Range); ok {
			return x.Range
		}
	}
	return nil
}

func (x *Filter) GetExists() string {
	if x != nil {
		if x, ok := x.Kind.(*Filter_Exists); ok {
			return x.Exists
		}
	}
	return ""
}

func (x *Filter) GetMissing() string {
	if x != nil {
		if x, ok := x.Kind.(*Filter_Missing); ok {
			return x.Missing
		}
	}
	return ""
}

func (x *Filter) GetAllOf() *FilterList {
	if x != nil {
		if x, ok := x.Kind.(*Filter_AllOf); ok {
			return x.AllOf
		}
	}
	return nil
}

func (x *Filter) GetAnyOf() *FilterList {
	if x != nil {
		if x, ok := x.Kind.(*Filter_AnyOf); ok {
			return x.AnyOf
		}
	}
	return nil
}

func (x *Filter) GetNegated() *Filter {
	if x != nil {
		if x, ok := x.Kind.(*Filter_Negated); ok {
			return x.Negated
		}
	}
	return nil
}

func (x *Filter) GetMatchAll() bool {
	if x != nil {
		if x, ok := x.Kind.(*Filter_MatchAll); ok {
			return x.MatchAll
		}
	}
	return false
}

type isFilter_Kind interface {
	isFilter_Kind()
}

type Filter_Eq struct {
	Eq *EqFilter `protobuf:"bytes,1,opt,name=eq,proto3,oneof"`
}

type Filter_OneOf struct {
	OneOf *InFilter `protobuf:"bytes,2,opt,name=one_of,json=oneOf,proto3,oneof"`
}

type Filter_Range struct {
	Range *RangeFilter `protobuf:"bytes,3,opt,name=range,proto3,oneof"`
}

type Filter_Exists struct {
	Exists string `protobuf:"bytes,4,opt,name=exists,proto3,oneof"` // field name
}

type Filter_Missing struct {
	Missing string `protobuf:"bytes,5,opt,name=missing,proto3,oneof"` // field name
}

type Filter_AllOf struct {
	AllOf *FilterList `protobuf:"bytes,6,opt,name=all_of,json=allOf,proto3,oneof"`
}

type Filter_AnyOf struct {
	AnyOf *FilterList `protobuf:"bytes,7,opt,name=any_of,json=anyOf,proto3,oneof"`
}

type Filter_Negated struct {
	Negated *Filter `protobuf:"bytes,8,opt,name=negated,proto3,oneof"`
}

type Filter_MatchAll struct {
	MatchAll bool `protobuf:"varint,9,opt,name=match_all,json=matchAll,proto3,oneof"` // every record; the value is ignored
}

func (*Filter_Eq) isFilter_Kind() {}

func (*Filter_OneOf) isFilter_Kind() {}

func (*Filter_Range) isFilter_Kind() {}

func (*Filter_Exists) isFilter_Kind() {}

func (*Filter_Missing) isFilter_Kind() {}

func (*Filter_AllOf) isFilter_Kind() {}

func (*Filter_AnyOf) isFilter_Kind() {}

func (*Filter_Negated) isFilter_Kind() {}

func (*Filter_MatchAll) isFilter_Kind() {}

type EqFilter struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Field         string                 `protobuf:"bytes,1,opt,name=field,proto3" json:"field,omitempty"`
	Value         []byte                 `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *EqFilter) Reset() {
	*x = EqFilter{}
	mi := &file_rations_v1_rations_proto_msgTypes[24]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *EqFilter) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*EqFilter) ProtoMessage() {}

func (x *EqFilter) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[24]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use EqFilter.ProtoReflect.Descriptor instead.
func (*EqFilter) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{24}
}

func (x *EqFilter) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *EqFilter) GetValue() []byte {
	if x != nil {
		return x.Value
	}
	return nil
}

type InFilter struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Field         string                 `protobuf:"bytes,1,opt,name=field,proto3" json:"field,omitempty"`
	Values        [][]byte               `protobuf:"bytes,2,rep,name=values,proto3" json:"values,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *InFilter) Reset() {
	*x = InFilter{}
	mi := &file_rations_v1_rations_proto_msgTypes[25]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *InFilter) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*InFilter) ProtoMessage() {}

func (x *InFilter) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[25]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use InFilter.ProtoReflect.Descriptor instead.
func (*InFilter) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{25}
}

func (x *InFilter) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *InFilter) GetValues() [][]byte {
	if x != nil {
		return x.Values
	}
	return nil
}

type FilterList struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Filters       []*Filter              `protobuf:"bytes,1,rep,name=filters,proto3" json:"filters,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FilterList) Reset() {
	*x = FilterList{}
	mi := &file_rations_v1_rations_proto_msgTypes[26]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FilterList) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FilterList) ProtoMessage() {}

func (x *FilterList) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[26]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FilterList.ProtoReflect.Descriptor instead.
func (*FilterList) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{26}
}

func (x *FilterList) GetFilters() []*Filter {
	if x != nil {
		return x.Filters
	}
	return nil
}

// A numeric bound. No bound set means unbounded.
type Bound struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Kind:
	//
	//	*Bound_Inclusive
	//	*Bound_Exclusive
	Kind          isBound_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Bound) Reset() {
	*x = Bound{}
	mi := &file_rations_v1_rations_proto_msgTypes[27]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Bound) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Bound) ProtoMessage() {}

func (x *Bound) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[27]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Bound.ProtoReflect.Descriptor instead.
func (*Bound) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{27}
}

func (x *Bound) GetKind() isBound_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *Bound) GetInclusive() float64 {
	if x != nil {
		if x, ok := x.Kind.(*Bound_Inclusive); ok {
			return x.Inclusive
		}
	}
	return 0
}

func (x *Bound) GetExclusive() float64 {
	if x != nil {
		if x, ok := x.Kind.(*Bound_Exclusive); ok {
			return x.Exclusive
		}
	}
	return 0
}

type isBound_Kind interface {
	isBound_Kind()
}

type Bound_Inclusive struct {
	Inclusive float64 `protobuf:"fixed64,1,opt,name=inclusive,proto3,oneof"`
}

type Bound_Exclusive struct {
	Exclusive float64 `protobuf:"fixed64,2,opt,name=exclusive,proto3,oneof"`
}

func (*Bound_Inclusive) isBound_Kind() {}

func (*Bound_Exclusive) isBound_Kind() {}

type RangeFilter struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Field         string                 `protobuf:"bytes,1,opt,name=field,proto3" json:"field,omitempty"`
	Min           *Bound                 `protobuf:"bytes,2,opt,name=min,proto3" json:"min,omitempty"`
	Max           *Bound                 `protobuf:"bytes,3,opt,name=max,proto3" json:"max,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RangeFilter) Reset() {
	*x = RangeFilter{}
	mi := &file_rations_v1_rations_proto_msgTypes[28]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RangeFilter) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RangeFilter) ProtoMessage() {}

func (x *RangeFilter) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[28]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RangeFilter.ProtoReflect.Descriptor instead.
func (*RangeFilter) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{28}
}

func (x *RangeFilter) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *RangeFilter) GetMin() *Bound {
	if x != nil {
		return x.Min
	}
	return nil
}

func (x *RangeFilter) GetMax() *Bound {
	if x != nil {
		return x.Max
	}
	return nil
}

type SortField struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Field         string                 `protobuf:"bytes,1,opt,name=field,proto3" json:"field,omitempty"`
	Order         Order                  `protobuf:"varint,2,opt,name=order,proto3,enum=rations.v1.Order" json:"order,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SortField) Reset() {
	*x = SortField{}
	mi := &file_rations_v1_rations_proto_msgTypes[29]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SortField) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SortField) ProtoMessage() {}

func (x *SortField) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[29]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SortField.ProtoReflect.Descriptor instead.
func (*SortField) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{29}
}

func (x *SortField) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *SortField) GetOrder() Order {
	if x != nil {
		return x.Order
	}
	return Order_ORDER_UNSPECIFIED
}

type GroupSort struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Key:
	//
	//	*GroupSort_Field
	//	*GroupSort_Reducer
	Key           isGroupSort_Key `protobuf_oneof:"key"`
	Order         Order           `protobuf:"varint,3,opt,name=order,proto3,enum=rations.v1.Order" json:"order,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GroupSort) Reset() {
	*x = GroupSort{}
	mi := &file_rations_v1_rations_proto_msgTypes[30]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GroupSort) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GroupSort) ProtoMessage() {}

func (x *GroupSort) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[30]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GroupSort.ProtoReflect.Descriptor instead.
func (*GroupSort) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{30}
}

func (x *GroupSort) GetKey() isGroupSort_Key {
	if x != nil {
		return x.Key
	}
	return nil
}

func (x *GroupSort) GetField() string {
	if x != nil {
		if x, ok := x.Key.(*GroupSort_Field); ok {
			return x.Field
		}
	}
	return ""
}

func (x *GroupSort) GetReducer() uint32 {
	if x != nil {
		if x, ok := x.Key.(*GroupSort_Reducer); ok {
			return x.Reducer
		}
	}
	return 0
}

func (x *GroupSort) GetOrder() Order {
	if x != nil {
		return x.Order
	}
	return Order_ORDER_UNSPECIFIED
}

type isGroupSort_Key interface {
	isGroupSort_Key()
}

type GroupSort_Field struct {
	Field string `protobuf:"bytes,1,opt,name=field,proto3,oneof"` // a group_by field
}

type GroupSort_Reducer struct {
	Reducer uint32 `protobuf:"varint,2,opt,name=reducer,proto3,oneof"` // position in reducers
}

func (*GroupSort_Field) isGroupSort_Key() {}

func (*GroupSort_Reducer) isGroupSort_Key() {}

type Reducer struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          Reducer_Kind           `protobuf:"varint,1,opt,name=kind,proto3,enum=rations.v1.Reducer_Kind" json:"kind,omitempty"`
	Field         string                 `protobuf:"bytes,2,opt,name=field,proto3" json:"field,omitempty"` // unused for the reducer COUNT
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Reducer) Reset() {
	*x = Reducer{}
	mi := &file_rations_v1_rations_proto_msgTypes[31]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Reducer) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Reducer) ProtoMessage() {}

func (x *Reducer) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[31]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Reducer.ProtoReflect.Descriptor instead.
func (*Reducer) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{31}
}

func (x *Reducer) GetKind() Reducer_Kind {
	if x != nil {
		return x.Kind
	}
	return Reducer_KIND_UNSPECIFIED
}

func (x *Reducer) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

type Projection struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Kind:
	//
	//	*Projection_AllFields
	//	*Projection_Fields
	//	*Projection_KeysOnly
	//	*Projection_CountOnly
	Kind          isProjection_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Projection) Reset() {
	*x = Projection{}
	mi := &file_rations_v1_rations_proto_msgTypes[32]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Projection) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Projection) ProtoMessage() {}

func (x *Projection) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[32]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Projection.ProtoReflect.Descriptor instead.
func (*Projection) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{32}
}

func (x *Projection) GetKind() isProjection_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *Projection) GetAllFields() bool {
	if x != nil {
		if x, ok := x.Kind.(*Projection_AllFields); ok {
			return x.AllFields
		}
	}
	return false
}

func (x *Projection) GetFields() *FieldList {
	if x != nil {
		if x, ok := x.Kind.(*Projection_Fields); ok {
			return x.Fields
		}
	}
	return nil
}

func (x *Projection) GetKeysOnly() bool {
	if x != nil {
		if x, ok := x.Kind.(*Projection_KeysOnly); ok {
			return x.KeysOnly
		}
	}
	return false
}

func (x *Projection) GetCountOnly() bool {
	if x != nil {
		if x, ok := x.Kind.(*Projection_CountOnly); ok {
			return x.CountOnly
		}
	}
	return false
}

type isProjection_Kind interface {
	isProjection_Kind()
}

type Projection_AllFields struct {
	AllFields bool `protobuf:"varint,1,opt,name=all_fields,json=allFields,proto3,oneof"` // default: every field of each record
}

type Projection_Fields struct {
	Fields *FieldList `protobuf:"bytes,2,opt,name=fields,proto3,oneof"` // the named fields; an empty list gives keys only
}

type Projection_KeysOnly struct {
	KeysOnly bool `protobuf:"varint,3,opt,name=keys_only,json=keysOnly,proto3,oneof"`
}

type Projection_CountOnly struct {
	CountOnly bool `protobuf:"varint,4,opt,name=count_only,json=countOnly,proto3,oneof"` // no rows, only the total
}

func (*Projection_AllFields) isProjection_Kind() {}

func (*Projection_Fields) isProjection_Kind() {}

func (*Projection_KeysOnly) isProjection_Kind() {}

func (*Projection_CountOnly) isProjection_Kind() {}

type FieldList struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Names         []string               `protobuf:"bytes,1,rep,name=names,proto3" json:"names,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FieldList) Reset() {
	*x = FieldList{}
	mi := &file_rations_v1_rations_proto_msgTypes[33]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FieldList) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FieldList) ProtoMessage() {}

func (x *FieldList) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[33]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FieldList.ProtoReflect.Descriptor instead.
func (*FieldList) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{33}
}

func (x *FieldList) GetNames() []string {
	if x != nil {
		return x.Names
	}
	return nil
}

type QueryRequest struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Collection     string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Filter         *Filter                `protobuf:"bytes,2,opt,name=filter,proto3" json:"filter,omitempty"` // absent means every record
	Sort           []*SortField           `protobuf:"bytes,3,rep,name=sort,proto3" json:"sort,omitempty"`
	GroupBy        []string               `protobuf:"bytes,4,rep,name=group_by,json=groupBy,proto3" json:"group_by,omitempty"` // grouped if group_by or reducers is non-empty
	Reducers       []*Reducer             `protobuf:"bytes,5,rep,name=reducers,proto3" json:"reducers,omitempty"`
	GroupSort      []*GroupSort           `protobuf:"bytes,6,rep,name=group_sort,json=groupSort,proto3" json:"group_sort,omitempty"`
	Offset         uint64                 `protobuf:"varint,7,opt,name=offset,proto3" json:"offset,omitempty"`
	Limit          *uint64                `protobuf:"varint,8,opt,name=limit,proto3,oneof" json:"limit,omitempty"` // absent means no limit
	Projection     *Projection            `protobuf:"bytes,9,opt,name=projection,proto3" json:"projection,omitempty"`
	ReadPreference ReadPreference         `protobuf:"varint,10,opt,name=read_preference,json=readPreference,proto3,enum=rations.v1.ReadPreference" json:"read_preference,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *QueryRequest) Reset() {
	*x = QueryRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[34]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueryRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueryRequest) ProtoMessage() {}

func (x *QueryRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[34]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use QueryRequest.ProtoReflect.Descriptor instead.
func (*QueryRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{34}
}

func (x *QueryRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *QueryRequest) GetFilter() *Filter {
	if x != nil {
		return x.Filter
	}
	return nil
}

func (x *QueryRequest) GetSort() []*SortField {
	if x != nil {
		return x.Sort
	}
	return nil
}

func (x *QueryRequest) GetGroupBy() []string {
	if x != nil {
		return x.GroupBy
	}
	return nil
}

func (x *QueryRequest) GetReducers() []*Reducer {
	if x != nil {
		return x.Reducers
	}
	return nil
}

func (x *QueryRequest) GetGroupSort() []*GroupSort {
	if x != nil {
		return x.GroupSort
	}
	return nil
}

func (x *QueryRequest) GetOffset() uint64 {
	if x != nil {
		return x.Offset
	}
	return 0
}

func (x *QueryRequest) GetLimit() uint64 {
	if x != nil && x.Limit != nil {
		return *x.Limit
	}
	return 0
}

func (x *QueryRequest) GetProjection() *Projection {
	if x != nil {
		return x.Projection
	}
	return nil
}

func (x *QueryRequest) GetReadPreference() ReadPreference {
	if x != nil {
		return x.ReadPreference
	}
	return ReadPreference_READ_PREFERENCE_UNSPECIFIED
}

type Row struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Fields        []*Field               `protobuf:"bytes,2,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Row) Reset() {
	*x = Row{}
	mi := &file_rations_v1_rations_proto_msgTypes[35]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Row) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Row) ProtoMessage() {}

func (x *Row) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[35]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Row.ProtoReflect.Descriptor instead.
func (*Row) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{35}
}

func (x *Row) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *Row) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

// One reducer result.
type Aggregate struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Kind:
	//
	//	*Aggregate_Count
	//	*Aggregate_Number
	//	*Aggregate_NoInput
	Kind          isAggregate_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Aggregate) Reset() {
	*x = Aggregate{}
	mi := &file_rations_v1_rations_proto_msgTypes[36]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Aggregate) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Aggregate) ProtoMessage() {}

func (x *Aggregate) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[36]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Aggregate.ProtoReflect.Descriptor instead.
func (*Aggregate) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{36}
}

func (x *Aggregate) GetKind() isAggregate_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *Aggregate) GetCount() uint64 {
	if x != nil {
		if x, ok := x.Kind.(*Aggregate_Count); ok {
			return x.Count
		}
	}
	return 0
}

func (x *Aggregate) GetNumber() float64 {
	if x != nil {
		if x, ok := x.Kind.(*Aggregate_Number); ok {
			return x.Number
		}
	}
	return 0
}

func (x *Aggregate) GetNoInput() bool {
	if x != nil {
		if x, ok := x.Kind.(*Aggregate_NoInput); ok {
			return x.NoInput
		}
	}
	return false
}

type isAggregate_Kind interface {
	isAggregate_Kind()
}

type Aggregate_Count struct {
	Count uint64 `protobuf:"varint,1,opt,name=count,proto3,oneof"`
}

type Aggregate_Number struct {
	Number float64 `protobuf:"fixed64,2,opt,name=number,proto3,oneof"`
}

type Aggregate_NoInput struct {
	NoInput bool `protobuf:"varint,3,opt,name=no_input,json=noInput,proto3,oneof"` // the reducer had no input
}

func (*Aggregate_Count) isAggregate_Kind() {}

func (*Aggregate_Number) isAggregate_Kind() {}

func (*Aggregate_NoInput) isAggregate_Kind() {}

// One group-by value; `present` is false for the missing group.
type GroupValue struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Present       bool                   `protobuf:"varint,1,opt,name=present,proto3" json:"present,omitempty"`
	Value         []byte                 `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GroupValue) Reset() {
	*x = GroupValue{}
	mi := &file_rations_v1_rations_proto_msgTypes[37]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GroupValue) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GroupValue) ProtoMessage() {}

func (x *GroupValue) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[37]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GroupValue.ProtoReflect.Descriptor instead.
func (*GroupValue) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{37}
}

func (x *GroupValue) GetPresent() bool {
	if x != nil {
		return x.Present
	}
	return false
}

func (x *GroupValue) GetValue() []byte {
	if x != nil {
		return x.Value
	}
	return nil
}

type Group struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Values        []*GroupValue          `protobuf:"bytes,1,rep,name=values,proto3" json:"values,omitempty"`
	Reduced       []*Aggregate           `protobuf:"bytes,2,rep,name=reduced,proto3" json:"reduced,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Group) Reset() {
	*x = Group{}
	mi := &file_rations_v1_rations_proto_msgTypes[38]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Group) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Group) ProtoMessage() {}

func (x *Group) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[38]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Group.ProtoReflect.Descriptor instead.
func (*Group) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{38}
}

func (x *Group) GetValues() []*GroupValue {
	if x != nil {
		return x.Values
	}
	return nil
}

func (x *Group) GetReduced() []*Aggregate {
	if x != nil {
		return x.Reduced
	}
	return nil
}

type QueryResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Matches before paging; for a grouped query, the number of groups before paging.
	Total         uint64                 `protobuf:"varint,1,opt,name=total,proto3" json:"total,omitempty"`
	Rows          []*Row                 `protobuf:"bytes,2,rep,name=rows,proto3" json:"rows,omitempty"`
	Groups        []*Group               `protobuf:"bytes,3,rep,name=groups,proto3" json:"groups,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,4,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *QueryResponse) Reset() {
	*x = QueryResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[39]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *QueryResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*QueryResponse) ProtoMessage() {}

func (x *QueryResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[39]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use QueryResponse.ProtoReflect.Descriptor instead.
func (*QueryResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{39}
}

func (x *QueryResponse) GetTotal() uint64 {
	if x != nil {
		return x.Total
	}
	return 0
}

func (x *QueryResponse) GetRows() []*Row {
	if x != nil {
		return x.Rows
	}
	return nil
}

func (x *QueryResponse) GetGroups() []*Group {
	if x != nil {
		return x.Groups
	}
	return nil
}

func (x *QueryResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type CountRequest struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Collection     string                 `protobuf:"bytes,1,opt,name=collection,proto3" json:"collection,omitempty"`
	Filter         *Filter                `protobuf:"bytes,2,opt,name=filter,proto3" json:"filter,omitempty"`
	ReadPreference ReadPreference         `protobuf:"varint,3,opt,name=read_preference,json=readPreference,proto3,enum=rations.v1.ReadPreference" json:"read_preference,omitempty"`
	unknownFields  protoimpl.UnknownFields
	sizeCache      protoimpl.SizeCache
}

func (x *CountRequest) Reset() {
	*x = CountRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[40]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CountRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CountRequest) ProtoMessage() {}

func (x *CountRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[40]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CountRequest.ProtoReflect.Descriptor instead.
func (*CountRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{40}
}

func (x *CountRequest) GetCollection() string {
	if x != nil {
		return x.Collection
	}
	return ""
}

func (x *CountRequest) GetFilter() *Filter {
	if x != nil {
		return x.Filter
	}
	return nil
}

func (x *CountRequest) GetReadPreference() ReadPreference {
	if x != nil {
		return x.ReadPreference
	}
	return ReadPreference_READ_PREFERENCE_UNSPECIFIED
}

type CountResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Count         uint64                 `protobuf:"varint,1,opt,name=count,proto3" json:"count,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CountResponse) Reset() {
	*x = CountResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[41]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CountResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CountResponse) ProtoMessage() {}

func (x *CountResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[41]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CountResponse.ProtoReflect.Descriptor instead.
func (*CountResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{41}
}

func (x *CountResponse) GetCount() uint64 {
	if x != nil {
		return x.Count
	}
	return 0
}

func (x *CountResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type CreateCollectionRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Schema        []*FieldDef            `protobuf:"bytes,2,rep,name=schema,proto3" json:"schema,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CreateCollectionRequest) Reset() {
	*x = CreateCollectionRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[42]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CreateCollectionRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CreateCollectionRequest) ProtoMessage() {}

func (x *CreateCollectionRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[42]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CreateCollectionRequest.ProtoReflect.Descriptor instead.
func (*CreateCollectionRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{42}
}

func (x *CreateCollectionRequest) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *CreateCollectionRequest) GetSchema() []*FieldDef {
	if x != nil {
		return x.Schema
	}
	return nil
}

type CreateCollectionResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// False if the collection already existed with the same schema.
	Created       bool                   `protobuf:"varint,1,opt,name=created,proto3" json:"created,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CreateCollectionResponse) Reset() {
	*x = CreateCollectionResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[43]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CreateCollectionResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CreateCollectionResponse) ProtoMessage() {}

func (x *CreateCollectionResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[43]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CreateCollectionResponse.ProtoReflect.Descriptor instead.
func (*CreateCollectionResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{43}
}

func (x *CreateCollectionResponse) GetCreated() bool {
	if x != nil {
		return x.Created
	}
	return false
}

func (x *CreateCollectionResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type DropCollectionRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DropCollectionRequest) Reset() {
	*x = DropCollectionRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[44]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DropCollectionRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DropCollectionRequest) ProtoMessage() {}

func (x *DropCollectionRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[44]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DropCollectionRequest.ProtoReflect.Descriptor instead.
func (*DropCollectionRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{44}
}

func (x *DropCollectionRequest) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

type DropCollectionResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Dropped       bool                   `protobuf:"varint,1,opt,name=dropped,proto3" json:"dropped,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DropCollectionResponse) Reset() {
	*x = DropCollectionResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[45]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DropCollectionResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DropCollectionResponse) ProtoMessage() {}

func (x *DropCollectionResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[45]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DropCollectionResponse.ProtoReflect.Descriptor instead.
func (*DropCollectionResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{45}
}

func (x *DropCollectionResponse) GetDropped() bool {
	if x != nil {
		return x.Dropped
	}
	return false
}

func (x *DropCollectionResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type ListCollectionsRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListCollectionsRequest) Reset() {
	*x = ListCollectionsRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[46]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListCollectionsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListCollectionsRequest) ProtoMessage() {}

func (x *ListCollectionsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[46]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListCollectionsRequest.ProtoReflect.Descriptor instead.
func (*ListCollectionsRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{46}
}

type ListCollectionsResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Names         []string               `protobuf:"bytes,1,rep,name=names,proto3" json:"names,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListCollectionsResponse) Reset() {
	*x = ListCollectionsResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[47]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListCollectionsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListCollectionsResponse) ProtoMessage() {}

func (x *ListCollectionsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[47]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListCollectionsResponse.ProtoReflect.Descriptor instead.
func (*ListCollectionsResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{47}
}

func (x *ListCollectionsResponse) GetNames() []string {
	if x != nil {
		return x.Names
	}
	return nil
}

func (x *ListCollectionsResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type ClusterStatusRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Answer only if this node is the master of its partition (FAILED_PRECONDITION on a
	// replica), so the status has the master's view of its replicas. Used when one pod
	// collects the status of every partition.
	MasterOnly    bool `protobuf:"varint,1,opt,name=master_only,json=masterOnly,proto3" json:"master_only,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ClusterStatusRequest) Reset() {
	*x = ClusterStatusRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[48]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ClusterStatusRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ClusterStatusRequest) ProtoMessage() {}

func (x *ClusterStatusRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[48]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ClusterStatusRequest.ProtoReflect.Descriptor instead.
func (*ClusterStatusRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{48}
}

func (x *ClusterStatusRequest) GetMasterOnly() bool {
	if x != nil {
		return x.MasterOnly
	}
	return false
}

type SuggestAddRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Dict  string                 `protobuf:"bytes,1,opt,name=dict,proto3" json:"dict,omitempty"`
	Text  string                 `protobuf:"bytes,2,opt,name=text,proto3" json:"text,omitempty"`
	Score float64                `protobuf:"fixed64,3,opt,name=score,proto3" json:"score,omitempty"`
	// Add `score` to the string's score instead of replacing it.
	Incr          bool   `protobuf:"varint,4,opt,name=incr,proto3" json:"incr,omitempty"`
	Payload       []byte `protobuf:"bytes,5,opt,name=payload,proto3,oneof" json:"payload,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuggestAddRequest) Reset() {
	*x = SuggestAddRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[49]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuggestAddRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuggestAddRequest) ProtoMessage() {}

func (x *SuggestAddRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[49]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuggestAddRequest.ProtoReflect.Descriptor instead.
func (*SuggestAddRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{49}
}

func (x *SuggestAddRequest) GetDict() string {
	if x != nil {
		return x.Dict
	}
	return ""
}

func (x *SuggestAddRequest) GetText() string {
	if x != nil {
		return x.Text
	}
	return ""
}

func (x *SuggestAddRequest) GetScore() float64 {
	if x != nil {
		return x.Score
	}
	return 0
}

func (x *SuggestAddRequest) GetIncr() bool {
	if x != nil {
		return x.Incr
	}
	return false
}

func (x *SuggestAddRequest) GetPayload() []byte {
	if x != nil {
		return x.Payload
	}
	return nil
}

type SuggestAddResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Size          uint64                 `protobuf:"varint,1,opt,name=size,proto3" json:"size,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuggestAddResponse) Reset() {
	*x = SuggestAddResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[50]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuggestAddResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuggestAddResponse) ProtoMessage() {}

func (x *SuggestAddResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[50]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuggestAddResponse.ProtoReflect.Descriptor instead.
func (*SuggestAddResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{50}
}

func (x *SuggestAddResponse) GetSize() uint64 {
	if x != nil {
		return x.Size
	}
	return 0
}

type SuggestGetRequest struct {
	state  protoimpl.MessageState `protogen:"open.v1"`
	Dict   string                 `protobuf:"bytes,1,opt,name=dict,proto3" json:"dict,omitempty"`
	Prefix string                 `protobuf:"bytes,2,opt,name=prefix,proto3" json:"prefix,omitempty"`
	// Also strings within one edit of the prefix.
	Fuzzy bool `protobuf:"varint,3,opt,name=fuzzy,proto3" json:"fuzzy,omitempty"`
	// At most this many; absent means 5.
	Max          *uint32 `protobuf:"varint,4,opt,name=max,proto3,oneof" json:"max,omitempty"`
	WithScores   bool    `protobuf:"varint,5,opt,name=with_scores,json=withScores,proto3" json:"with_scores,omitempty"`
	WithPayloads bool    `protobuf:"varint,6,opt,name=with_payloads,json=withPayloads,proto3" json:"with_payloads,omitempty"`
	// Drop the strings that score far below the best.
	Trim          bool `protobuf:"varint,7,opt,name=trim,proto3" json:"trim,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuggestGetRequest) Reset() {
	*x = SuggestGetRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[51]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuggestGetRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuggestGetRequest) ProtoMessage() {}

func (x *SuggestGetRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[51]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuggestGetRequest.ProtoReflect.Descriptor instead.
func (*SuggestGetRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{51}
}

func (x *SuggestGetRequest) GetDict() string {
	if x != nil {
		return x.Dict
	}
	return ""
}

func (x *SuggestGetRequest) GetPrefix() string {
	if x != nil {
		return x.Prefix
	}
	return ""
}

func (x *SuggestGetRequest) GetFuzzy() bool {
	if x != nil {
		return x.Fuzzy
	}
	return false
}

func (x *SuggestGetRequest) GetMax() uint32 {
	if x != nil && x.Max != nil {
		return *x.Max
	}
	return 0
}

func (x *SuggestGetRequest) GetWithScores() bool {
	if x != nil {
		return x.WithScores
	}
	return false
}

func (x *SuggestGetRequest) GetWithPayloads() bool {
	if x != nil {
		return x.WithPayloads
	}
	return false
}

func (x *SuggestGetRequest) GetTrim() bool {
	if x != nil {
		return x.Trim
	}
	return false
}

type Suggestion struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Text  string                 `protobuf:"bytes,1,opt,name=text,proto3" json:"text,omitempty"`
	// Set with `with_scores`.
	Score *float64 `protobuf:"fixed64,2,opt,name=score,proto3,oneof" json:"score,omitempty"`
	// Set with `with_payloads`, for a string that has one.
	Payload       []byte `protobuf:"bytes,3,opt,name=payload,proto3,oneof" json:"payload,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Suggestion) Reset() {
	*x = Suggestion{}
	mi := &file_rations_v1_rations_proto_msgTypes[52]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Suggestion) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Suggestion) ProtoMessage() {}

func (x *Suggestion) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[52]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Suggestion.ProtoReflect.Descriptor instead.
func (*Suggestion) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{52}
}

func (x *Suggestion) GetText() string {
	if x != nil {
		return x.Text
	}
	return ""
}

func (x *Suggestion) GetScore() float64 {
	if x != nil && x.Score != nil {
		return *x.Score
	}
	return 0
}

func (x *Suggestion) GetPayload() []byte {
	if x != nil {
		return x.Payload
	}
	return nil
}

type SuggestGetResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Suggestions   []*Suggestion          `protobuf:"bytes,1,rep,name=suggestions,proto3" json:"suggestions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuggestGetResponse) Reset() {
	*x = SuggestGetResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[53]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuggestGetResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuggestGetResponse) ProtoMessage() {}

func (x *SuggestGetResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[53]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuggestGetResponse.ProtoReflect.Descriptor instead.
func (*SuggestGetResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{53}
}

func (x *SuggestGetResponse) GetSuggestions() []*Suggestion {
	if x != nil {
		return x.Suggestions
	}
	return nil
}

type SuggestDeleteRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Dict          string                 `protobuf:"bytes,1,opt,name=dict,proto3" json:"dict,omitempty"`
	Text          string                 `protobuf:"bytes,2,opt,name=text,proto3" json:"text,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuggestDeleteRequest) Reset() {
	*x = SuggestDeleteRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[54]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuggestDeleteRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuggestDeleteRequest) ProtoMessage() {}

func (x *SuggestDeleteRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[54]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuggestDeleteRequest.ProtoReflect.Descriptor instead.
func (*SuggestDeleteRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{54}
}

func (x *SuggestDeleteRequest) GetDict() string {
	if x != nil {
		return x.Dict
	}
	return ""
}

func (x *SuggestDeleteRequest) GetText() string {
	if x != nil {
		return x.Text
	}
	return ""
}

type SuggestDeleteResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Deleted       bool                   `protobuf:"varint,1,opt,name=deleted,proto3" json:"deleted,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuggestDeleteResponse) Reset() {
	*x = SuggestDeleteResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[55]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuggestDeleteResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuggestDeleteResponse) ProtoMessage() {}

func (x *SuggestDeleteResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[55]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuggestDeleteResponse.ProtoReflect.Descriptor instead.
func (*SuggestDeleteResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{55}
}

func (x *SuggestDeleteResponse) GetDeleted() bool {
	if x != nil {
		return x.Deleted
	}
	return false
}

type SuggestLenRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Dict          string                 `protobuf:"bytes,1,opt,name=dict,proto3" json:"dict,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuggestLenRequest) Reset() {
	*x = SuggestLenRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[56]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuggestLenRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuggestLenRequest) ProtoMessage() {}

func (x *SuggestLenRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[56]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuggestLenRequest.ProtoReflect.Descriptor instead.
func (*SuggestLenRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{56}
}

func (x *SuggestLenRequest) GetDict() string {
	if x != nil {
		return x.Dict
	}
	return ""
}

type SuggestLenResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Len           uint64                 `protobuf:"varint,1,opt,name=len,proto3" json:"len,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SuggestLenResponse) Reset() {
	*x = SuggestLenResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[57]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SuggestLenResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SuggestLenResponse) ProtoMessage() {}

func (x *SuggestLenResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[57]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SuggestLenResponse.ProtoReflect.Descriptor instead.
func (*SuggestLenResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{57}
}

func (x *SuggestLenResponse) GetLen() uint64 {
	if x != nil {
		return x.Len
	}
	return 0
}

// Loads document fields into the rows: the ones named, or every field with `all`.
type AggregateLoad struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Fields        []*ReturnField         `protobuf:"bytes,1,rep,name=fields,proto3" json:"fields,omitempty"`
	All           bool                   `protobuf:"varint,2,opt,name=all,proto3" json:"all,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateLoad) Reset() {
	*x = AggregateLoad{}
	mi := &file_rations_v1_rations_proto_msgTypes[58]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateLoad) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateLoad) ProtoMessage() {}

func (x *AggregateLoad) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[58]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateLoad.ProtoReflect.Descriptor instead.
func (*AggregateLoad) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{58}
}

func (x *AggregateLoad) GetFields() []*ReturnField {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *AggregateLoad) GetAll() bool {
	if x != nil {
		return x.All
	}
	return false
}

// A reducer of a `group_by`: a function, its arguments and the name its result is shown under
// (docs/FEATURES.md section 6 lists the functions: COUNT, SUM, AVG, MIN, MAX, STDDEV, TOLIST,
// FIRST_VALUE, RANDOM_SAMPLE, COUNT_DISTINCT, COUNT_DISTINCTISH, QUANTILE). A field is written
// with an `@` in the arguments (`@price`).
type AggregateReducer struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Function      string                 `protobuf:"bytes,1,opt,name=function,proto3" json:"function,omitempty"`
	Args          []string               `protobuf:"bytes,2,rep,name=args,proto3" json:"args,omitempty"`
	Alias         string                 `protobuf:"bytes,3,opt,name=alias,proto3" json:"alias,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateReducer) Reset() {
	*x = AggregateReducer{}
	mi := &file_rations_v1_rations_proto_msgTypes[59]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateReducer) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateReducer) ProtoMessage() {}

func (x *AggregateReducer) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[59]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateReducer.ProtoReflect.Descriptor instead.
func (*AggregateReducer) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{59}
}

func (x *AggregateReducer) GetFunction() string {
	if x != nil {
		return x.Function
	}
	return ""
}

func (x *AggregateReducer) GetArgs() []string {
	if x != nil {
		return x.Args
	}
	return nil
}

func (x *AggregateReducer) GetAlias() string {
	if x != nil {
		return x.Alias
	}
	return ""
}

type AggregateGroupBy struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Field names, with or without `@`.
	Fields        []string            `protobuf:"bytes,1,rep,name=fields,proto3" json:"fields,omitempty"`
	Reducers      []*AggregateReducer `protobuf:"bytes,2,rep,name=reducers,proto3" json:"reducers,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateGroupBy) Reset() {
	*x = AggregateGroupBy{}
	mi := &file_rations_v1_rations_proto_msgTypes[60]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateGroupBy) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateGroupBy) ProtoMessage() {}

func (x *AggregateGroupBy) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[60]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateGroupBy.ProtoReflect.Descriptor instead.
func (*AggregateGroupBy) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{60}
}

func (x *AggregateGroupBy) GetFields() []string {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *AggregateGroupBy) GetReducers() []*AggregateReducer {
	if x != nil {
		return x.Reducers
	}
	return nil
}

// Sets `alias` on every row to the value of an expression.
type AggregateApply struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Expression    string                 `protobuf:"bytes,1,opt,name=expression,proto3" json:"expression,omitempty"`
	Alias         string                 `protobuf:"bytes,2,opt,name=alias,proto3" json:"alias,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateApply) Reset() {
	*x = AggregateApply{}
	mi := &file_rations_v1_rations_proto_msgTypes[61]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateApply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateApply) ProtoMessage() {}

func (x *AggregateApply) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[61]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateApply.ProtoReflect.Descriptor instead.
func (*AggregateApply) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{61}
}

func (x *AggregateApply) GetExpression() string {
	if x != nil {
		return x.Expression
	}
	return ""
}

func (x *AggregateApply) GetAlias() string {
	if x != nil {
		return x.Alias
	}
	return ""
}

type AggregateSortKey struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Field         string                 `protobuf:"bytes,1,opt,name=field,proto3" json:"field,omitempty"`
	Order         Order                  `protobuf:"varint,2,opt,name=order,proto3,enum=rations.v1.Order" json:"order,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateSortKey) Reset() {
	*x = AggregateSortKey{}
	mi := &file_rations_v1_rations_proto_msgTypes[62]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateSortKey) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateSortKey) ProtoMessage() {}

func (x *AggregateSortKey) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[62]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateSortKey.ProtoReflect.Descriptor instead.
func (*AggregateSortKey) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{62}
}

func (x *AggregateSortKey) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *AggregateSortKey) GetOrder() Order {
	if x != nil {
		return x.Order
	}
	return Order_ORDER_UNSPECIFIED
}

// Sorts the rows by the keys. With `max` only that many rows are kept.
type AggregateSort struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Keys          []*AggregateSortKey    `protobuf:"bytes,1,rep,name=keys,proto3" json:"keys,omitempty"`
	Max           *uint64                `protobuf:"varint,2,opt,name=max,proto3,oneof" json:"max,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateSort) Reset() {
	*x = AggregateSort{}
	mi := &file_rations_v1_rations_proto_msgTypes[63]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateSort) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateSort) ProtoMessage() {}

func (x *AggregateSort) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[63]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateSort.ProtoReflect.Descriptor instead.
func (*AggregateSort) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{63}
}

func (x *AggregateSort) GetKeys() []*AggregateSortKey {
	if x != nil {
		return x.Keys
	}
	return nil
}

func (x *AggregateSort) GetMax() uint64 {
	if x != nil && x.Max != nil {
		return *x.Max
	}
	return 0
}

type AggregateStep struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Kind:
	//
	//	*AggregateStep_Load
	//	*AggregateStep_GroupBy
	//	*AggregateStep_Apply
	//	*AggregateStep_Filter
	//	*AggregateStep_SortBy
	//	*AggregateStep_Limit
	Kind          isAggregateStep_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateStep) Reset() {
	*x = AggregateStep{}
	mi := &file_rations_v1_rations_proto_msgTypes[64]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateStep) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateStep) ProtoMessage() {}

func (x *AggregateStep) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[64]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateStep.ProtoReflect.Descriptor instead.
func (*AggregateStep) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{64}
}

func (x *AggregateStep) GetKind() isAggregateStep_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *AggregateStep) GetLoad() *AggregateLoad {
	if x != nil {
		if x, ok := x.Kind.(*AggregateStep_Load); ok {
			return x.Load
		}
	}
	return nil
}

func (x *AggregateStep) GetGroupBy() *AggregateGroupBy {
	if x != nil {
		if x, ok := x.Kind.(*AggregateStep_GroupBy); ok {
			return x.GroupBy
		}
	}
	return nil
}

func (x *AggregateStep) GetApply() *AggregateApply {
	if x != nil {
		if x, ok := x.Kind.(*AggregateStep_Apply); ok {
			return x.Apply
		}
	}
	return nil
}

func (x *AggregateStep) GetFilter() string {
	if x != nil {
		if x, ok := x.Kind.(*AggregateStep_Filter); ok {
			return x.Filter
		}
	}
	return ""
}

func (x *AggregateStep) GetSortBy() *AggregateSort {
	if x != nil {
		if x, ok := x.Kind.(*AggregateStep_SortBy); ok {
			return x.SortBy
		}
	}
	return nil
}

func (x *AggregateStep) GetLimit() *SearchLimit {
	if x != nil {
		if x, ok := x.Kind.(*AggregateStep_Limit); ok {
			return x.Limit
		}
	}
	return nil
}

type isAggregateStep_Kind interface {
	isAggregateStep_Kind()
}

type AggregateStep_Load struct {
	Load *AggregateLoad `protobuf:"bytes,1,opt,name=load,proto3,oneof"`
}

type AggregateStep_GroupBy struct {
	GroupBy *AggregateGroupBy `protobuf:"bytes,2,opt,name=group_by,json=groupBy,proto3,oneof"`
}

type AggregateStep_Apply struct {
	Apply *AggregateApply `protobuf:"bytes,3,opt,name=apply,proto3,oneof"`
}

type AggregateStep_Filter struct {
	Filter string `protobuf:"bytes,4,opt,name=filter,proto3,oneof"` // an expression
}

type AggregateStep_SortBy struct {
	SortBy *AggregateSort `protobuf:"bytes,5,opt,name=sort_by,json=sortBy,proto3,oneof"`
}

type AggregateStep_Limit struct {
	Limit *SearchLimit `protobuf:"bytes,6,opt,name=limit,proto3,oneof"`
}

func (*AggregateStep_Load) isAggregateStep_Kind() {}

func (*AggregateStep_GroupBy) isAggregateStep_Kind() {}

func (*AggregateStep_Apply) isAggregateStep_Kind() {}

func (*AggregateStep_Filter) isAggregateStep_Kind() {}

func (*AggregateStep_SortBy) isAggregateStep_Kind() {}

func (*AggregateStep_Limit) isAggregateStep_Kind() {}

type AggregateRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// An index name or an alias; empty with `key_prefix`.
	Index string `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	Query string `protobuf:"bytes,2,opt,name=query,proto3" json:"query,omitempty"`
	// The steps, run in this order.
	Steps    []*AggregateStep  `protobuf:"bytes,3,rep,name=steps,proto3" json:"steps,omitempty"`
	Params   map[string][]byte `protobuf:"bytes,4,rep,name=params,proto3" json:"params,omitempty" protobuf_key:"bytes,1,opt,name=key" protobuf_val:"bytes,2,opt,name=value"`
	Dialect  *uint32           `protobuf:"varint,5,opt,name=dialect,proto3,oneof" json:"dialect,omitempty"`
	Verbatim bool              `protobuf:"varint,6,opt,name=verbatim,proto3" json:"verbatim,omitempty"`
	// Each row starts with its document's score as `__score`.
	AddScores bool `protobuf:"varint,7,opt,name=add_scores,json=addScores,proto3" json:"add_scores,omitempty"`
	// The time limit of the query in milliseconds, 0 or none: no limit. It counts from the moment the
	// pod gets the call, with all waiting, and ends the work on every partition. See "Time limit of a
	// query" at the top.
	TimeoutMs *uint64 `protobuf:"varint,8,opt,name=timeout_ms,json=timeoutMs,proto3,oneof" json:"timeout_ms,omitempty"`
	// Words are looked for in these text fields only.
	InFields []string `protobuf:"bytes,9,rep,name=in_fields,json=inFields,proto3" json:"in_fields,omitempty"`
	// Instead of `index`: a call over the hashes whose key starts with this prefix, on an index that
	// the pod picks (docs/SPEC.md section 4). The empty prefix stands for all keys. Exactly one of the two
	// is given: both or neither, and a call that no index over the prefix can answer, are
	// INVALID_ARGUMENT; a prefix that is not the one prefix of any index is NOT_FOUND.
	KeyPrefix     *string `protobuf:"bytes,10,opt,name=key_prefix,json=keyPrefix,proto3,oneof" json:"key_prefix,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateRequest) Reset() {
	*x = AggregateRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[65]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateRequest) ProtoMessage() {}

func (x *AggregateRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[65]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateRequest.ProtoReflect.Descriptor instead.
func (*AggregateRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{65}
}

func (x *AggregateRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *AggregateRequest) GetQuery() string {
	if x != nil {
		return x.Query
	}
	return ""
}

func (x *AggregateRequest) GetSteps() []*AggregateStep {
	if x != nil {
		return x.Steps
	}
	return nil
}

func (x *AggregateRequest) GetParams() map[string][]byte {
	if x != nil {
		return x.Params
	}
	return nil
}

func (x *AggregateRequest) GetDialect() uint32 {
	if x != nil && x.Dialect != nil {
		return *x.Dialect
	}
	return 0
}

func (x *AggregateRequest) GetVerbatim() bool {
	if x != nil {
		return x.Verbatim
	}
	return false
}

func (x *AggregateRequest) GetAddScores() bool {
	if x != nil {
		return x.AddScores
	}
	return false
}

func (x *AggregateRequest) GetTimeoutMs() uint64 {
	if x != nil && x.TimeoutMs != nil {
		return *x.TimeoutMs
	}
	return 0
}

func (x *AggregateRequest) GetInFields() []string {
	if x != nil {
		return x.InFields
	}
	return nil
}

func (x *AggregateRequest) GetKeyPrefix() string {
	if x != nil && x.KeyPrefix != nil {
		return *x.KeyPrefix
	}
	return ""
}

type AggregateCursorRequest struct {
	state     protoimpl.MessageState `protogen:"open.v1"`
	Aggregate *AggregateRequest      `protobuf:"bytes,1,opt,name=aggregate,proto3" json:"aggregate,omitempty"`
	// Rows in a batch; absent means 1000.
	Count         *uint32 `protobuf:"varint,2,opt,name=count,proto3,oneof" json:"count,omitempty"`
	MaxIdleMs     *uint32 `protobuf:"varint,3,opt,name=max_idle_ms,json=maxIdleMs,proto3,oneof" json:"max_idle_ms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateCursorRequest) Reset() {
	*x = AggregateCursorRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[66]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateCursorRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateCursorRequest) ProtoMessage() {}

func (x *AggregateCursorRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[66]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateCursorRequest.ProtoReflect.Descriptor instead.
func (*AggregateCursorRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{66}
}

func (x *AggregateCursorRequest) GetAggregate() *AggregateRequest {
	if x != nil {
		return x.Aggregate
	}
	return nil
}

func (x *AggregateCursorRequest) GetCount() uint32 {
	if x != nil && x.Count != nil {
		return *x.Count
	}
	return 0
}

func (x *AggregateCursorRequest) GetMaxIdleMs() uint32 {
	if x != nil && x.MaxIdleMs != nil {
		return *x.MaxIdleMs
	}
	return 0
}

// A value of a row: null, text (numbers as decimal text) or a list of texts.
type AggregateValue struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Kind:
	//
	//	*AggregateValue_Null
	//	*AggregateValue_Text
	//	*AggregateValue_List
	Kind          isAggregateValue_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateValue) Reset() {
	*x = AggregateValue{}
	mi := &file_rations_v1_rations_proto_msgTypes[67]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateValue) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateValue) ProtoMessage() {}

func (x *AggregateValue) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[67]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateValue.ProtoReflect.Descriptor instead.
func (*AggregateValue) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{67}
}

func (x *AggregateValue) GetKind() isAggregateValue_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *AggregateValue) GetNull() bool {
	if x != nil {
		if x, ok := x.Kind.(*AggregateValue_Null); ok {
			return x.Null
		}
	}
	return false
}

func (x *AggregateValue) GetText() []byte {
	if x != nil {
		if x, ok := x.Kind.(*AggregateValue_Text); ok {
			return x.Text
		}
	}
	return nil
}

func (x *AggregateValue) GetList() *AggregateList {
	if x != nil {
		if x, ok := x.Kind.(*AggregateValue_List); ok {
			return x.List
		}
	}
	return nil
}

type isAggregateValue_Kind interface {
	isAggregateValue_Kind()
}

type AggregateValue_Null struct {
	Null bool `protobuf:"varint,1,opt,name=null,proto3,oneof"`
}

type AggregateValue_Text struct {
	Text []byte `protobuf:"bytes,2,opt,name=text,proto3,oneof"`
}

type AggregateValue_List struct {
	List *AggregateList `protobuf:"bytes,3,opt,name=list,proto3,oneof"`
}

func (*AggregateValue_Null) isAggregateValue_Kind() {}

func (*AggregateValue_Text) isAggregateValue_Kind() {}

func (*AggregateValue_List) isAggregateValue_Kind() {}

type AggregateList struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Items         [][]byte               `protobuf:"bytes,1,rep,name=items,proto3" json:"items,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateList) Reset() {
	*x = AggregateList{}
	mi := &file_rations_v1_rations_proto_msgTypes[68]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateList) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateList) ProtoMessage() {}

func (x *AggregateList) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[68]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateList.ProtoReflect.Descriptor instead.
func (*AggregateList) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{68}
}

func (x *AggregateList) GetItems() [][]byte {
	if x != nil {
		return x.Items
	}
	return nil
}

type AggregateField struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Value         *AggregateValue        `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateField) Reset() {
	*x = AggregateField{}
	mi := &file_rations_v1_rations_proto_msgTypes[69]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateField) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateField) ProtoMessage() {}

func (x *AggregateField) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[69]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateField.ProtoReflect.Descriptor instead.
func (*AggregateField) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{69}
}

func (x *AggregateField) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *AggregateField) GetValue() *AggregateValue {
	if x != nil {
		return x.Value
	}
	return nil
}

type AggregateRow struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Fields        []*AggregateField      `protobuf:"bytes,1,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateRow) Reset() {
	*x = AggregateRow{}
	mi := &file_rations_v1_rations_proto_msgTypes[70]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateRow) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateRow) ProtoMessage() {}

func (x *AggregateRow) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[70]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateRow.ProtoReflect.Descriptor instead.
func (*AggregateRow) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{70}
}

func (x *AggregateRow) GetFields() []*AggregateField {
	if x != nil {
		return x.Fields
	}
	return nil
}

type AggregateResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// How many groups there are, or how many documents once sorted. For documents that are not
	// sorted: how many were read until the first row, which is not a count of the documents.
	Total uint64          `protobuf:"varint,1,opt,name=total,proto3" json:"total,omitempty"`
	Rows  []*AggregateRow `protobuf:"bytes,2,rep,name=rows,proto3" json:"rows,omitempty"`
	// The name of the index that answered, also if the request named an alias.
	Index string `protobuf:"bytes,3,opt,name=index,proto3" json:"index,omitempty"`
	// Why the rows ended early: an `apply` or `filter` read a field that a document lacks, so the
	// rows stop before it. Empty when nothing did; at most one text today.
	Warnings      []string `protobuf:"bytes,4,rep,name=warnings,proto3" json:"warnings,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AggregateResponse) Reset() {
	*x = AggregateResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[71]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AggregateResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AggregateResponse) ProtoMessage() {}

func (x *AggregateResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[71]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AggregateResponse.ProtoReflect.Descriptor instead.
func (*AggregateResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{71}
}

func (x *AggregateResponse) GetTotal() uint64 {
	if x != nil {
		return x.Total
	}
	return 0
}

func (x *AggregateResponse) GetRows() []*AggregateRow {
	if x != nil {
		return x.Rows
	}
	return nil
}

func (x *AggregateResponse) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *AggregateResponse) GetWarnings() []string {
	if x != nil {
		return x.Warnings
	}
	return nil
}

type CursorBatchResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The id to read the next batch by; 0 when this is the last batch.
	Id int64 `protobuf:"varint,1,opt,name=id,proto3" json:"id,omitempty"`
	// A count of groups in the first batch and 0 after it.
	Total uint64          `protobuf:"varint,2,opt,name=total,proto3" json:"total,omitempty"`
	Rows  []*AggregateRow `protobuf:"bytes,3,rep,name=rows,proto3" json:"rows,omitempty"`
	// The name of the index that answered; the next batch is read through it.
	Index string `protobuf:"bytes,4,opt,name=index,proto3" json:"index,omitempty"`
	// As `AggregateResponse.warnings`. Only the last batch (id 0) has them, also when it has no row.
	Warnings      []string `protobuf:"bytes,5,rep,name=warnings,proto3" json:"warnings,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CursorBatchResponse) Reset() {
	*x = CursorBatchResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[72]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CursorBatchResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CursorBatchResponse) ProtoMessage() {}

func (x *CursorBatchResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[72]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CursorBatchResponse.ProtoReflect.Descriptor instead.
func (*CursorBatchResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{72}
}

func (x *CursorBatchResponse) GetId() int64 {
	if x != nil {
		return x.Id
	}
	return 0
}

func (x *CursorBatchResponse) GetTotal() uint64 {
	if x != nil {
		return x.Total
	}
	return 0
}

func (x *CursorBatchResponse) GetRows() []*AggregateRow {
	if x != nil {
		return x.Rows
	}
	return nil
}

func (x *CursorBatchResponse) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *CursorBatchResponse) GetWarnings() []string {
	if x != nil {
		return x.Warnings
	}
	return nil
}

type CursorReadRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Index string                 `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	Id    int64                  `protobuf:"varint,2,opt,name=id,proto3" json:"id,omitempty"`
	// Rows in the batch; absent means the cursor's own size.
	Count         *uint32 `protobuf:"varint,3,opt,name=count,proto3,oneof" json:"count,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CursorReadRequest) Reset() {
	*x = CursorReadRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[73]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CursorReadRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CursorReadRequest) ProtoMessage() {}

func (x *CursorReadRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[73]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CursorReadRequest.ProtoReflect.Descriptor instead.
func (*CursorReadRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{73}
}

func (x *CursorReadRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *CursorReadRequest) GetId() int64 {
	if x != nil {
		return x.Id
	}
	return 0
}

func (x *CursorReadRequest) GetCount() uint32 {
	if x != nil && x.Count != nil {
		return *x.Count
	}
	return 0
}

type CursorRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Index         string                 `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	Id            int64                  `protobuf:"varint,2,opt,name=id,proto3" json:"id,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CursorRequest) Reset() {
	*x = CursorRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[74]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CursorRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CursorRequest) ProtoMessage() {}

func (x *CursorRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[74]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CursorRequest.ProtoReflect.Descriptor instead.
func (*CursorRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{74}
}

func (x *CursorRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *CursorRequest) GetId() int64 {
	if x != nil {
		return x.Id
	}
	return 0
}

type CursorDeleteResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CursorDeleteResponse) Reset() {
	*x = CursorDeleteResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[75]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CursorDeleteResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CursorDeleteResponse) ProtoMessage() {}

func (x *CursorDeleteResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[75]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CursorDeleteResponse.ProtoReflect.Descriptor instead.
func (*CursorDeleteResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{75}
}

type CursorSweepRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Index         string                 `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CursorSweepRequest) Reset() {
	*x = CursorSweepRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[76]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CursorSweepRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CursorSweepRequest) ProtoMessage() {}

func (x *CursorSweepRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[76]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CursorSweepRequest.ProtoReflect.Descriptor instead.
func (*CursorSweepRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{76}
}

func (x *CursorSweepRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

type CursorSweepResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Freed         uint64                 `protobuf:"varint,1,opt,name=freed,proto3" json:"freed,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CursorSweepResponse) Reset() {
	*x = CursorSweepResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[77]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CursorSweepResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CursorSweepResponse) ProtoMessage() {}

func (x *CursorSweepResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[77]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CursorSweepResponse.ProtoReflect.Descriptor instead.
func (*CursorSweepResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{77}
}

func (x *CursorSweepResponse) GetFreed() uint64 {
	if x != nil {
		return x.Freed
	}
	return 0
}

// The first `offset` matches are skipped, then at most `count` are returned.
type SearchLimit struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Offset        uint64                 `protobuf:"varint,1,opt,name=offset,proto3" json:"offset,omitempty"`
	Count         uint64                 `protobuf:"varint,2,opt,name=count,proto3" json:"count,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SearchLimit) Reset() {
	*x = SearchLimit{}
	mi := &file_rations_v1_rations_proto_msgTypes[78]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SearchLimit) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SearchLimit) ProtoMessage() {}

func (x *SearchLimit) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[78]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SearchLimit.ProtoReflect.Descriptor instead.
func (*SearchLimit) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{78}
}

func (x *SearchLimit) GetOffset() uint64 {
	if x != nil {
		return x.Offset
	}
	return 0
}

func (x *SearchLimit) GetCount() uint64 {
	if x != nil {
		return x.Count
	}
	return 0
}

// One field to return: its name and, if set, the name it is shown under.
type ReturnField struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Alias         string                 `protobuf:"bytes,2,opt,name=alias,proto3" json:"alias,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReturnField) Reset() {
	*x = ReturnField{}
	mi := &file_rations_v1_rations_proto_msgTypes[79]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReturnField) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReturnField) ProtoMessage() {}

func (x *ReturnField) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[79]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReturnField.ProtoReflect.Descriptor instead.
func (*ReturnField) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{79}
}

func (x *ReturnField) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *ReturnField) GetAlias() string {
	if x != nil {
		return x.Alias
	}
	return ""
}

// Keeps the documents whose numeric field is between two bounds. No bound set means unbounded.
type NumericFilter struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Field         string                 `protobuf:"bytes,1,opt,name=field,proto3" json:"field,omitempty"`
	Min           *Bound                 `protobuf:"bytes,2,opt,name=min,proto3" json:"min,omitempty"`
	Max           *Bound                 `protobuf:"bytes,3,opt,name=max,proto3" json:"max,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *NumericFilter) Reset() {
	*x = NumericFilter{}
	mi := &file_rations_v1_rations_proto_msgTypes[80]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *NumericFilter) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*NumericFilter) ProtoMessage() {}

func (x *NumericFilter) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[80]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use NumericFilter.ProtoReflect.Descriptor instead.
func (*NumericFilter) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{80}
}

func (x *NumericFilter) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *NumericFilter) GetMin() *Bound {
	if x != nil {
		return x.Min
	}
	return nil
}

func (x *NumericFilter) GetMax() *Bound {
	if x != nil {
		return x.Max
	}
	return nil
}

// The text fields are cut down to the fragments around the query's words. `frags` is how many
// fragments, `len` how many words in one, `separator` what follows each. Without `fields`:
// every text field.
type Summarize struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Fields        []string               `protobuf:"bytes,1,rep,name=fields,proto3" json:"fields,omitempty"`
	Frags         *uint32                `protobuf:"varint,2,opt,name=frags,proto3,oneof" json:"frags,omitempty"`
	Len           *uint32                `protobuf:"varint,3,opt,name=len,proto3,oneof" json:"len,omitempty"`
	Separator     *string                `protobuf:"bytes,4,opt,name=separator,proto3,oneof" json:"separator,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Summarize) Reset() {
	*x = Summarize{}
	mi := &file_rations_v1_rations_proto_msgTypes[81]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Summarize) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Summarize) ProtoMessage() {}

func (x *Summarize) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[81]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Summarize.ProtoReflect.Descriptor instead.
func (*Summarize) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{81}
}

func (x *Summarize) GetFields() []string {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *Summarize) GetFrags() uint32 {
	if x != nil && x.Frags != nil {
		return *x.Frags
	}
	return 0
}

func (x *Summarize) GetLen() uint32 {
	if x != nil && x.Len != nil {
		return *x.Len
	}
	return 0
}

func (x *Summarize) GetSeparator() string {
	if x != nil && x.Separator != nil {
		return *x.Separator
	}
	return ""
}

// The query's words are wrapped in tags (`<b>` and `</b>` without `open` and `close`).
type Highlight struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Fields        []string               `protobuf:"bytes,1,rep,name=fields,proto3" json:"fields,omitempty"`
	Open          string                 `protobuf:"bytes,2,opt,name=open,proto3" json:"open,omitempty"`
	Close         string                 `protobuf:"bytes,3,opt,name=close,proto3" json:"close,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Highlight) Reset() {
	*x = Highlight{}
	mi := &file_rations_v1_rations_proto_msgTypes[82]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Highlight) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Highlight) ProtoMessage() {}

func (x *Highlight) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[82]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Highlight.ProtoReflect.Descriptor instead.
func (*Highlight) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{82}
}

func (x *Highlight) GetFields() []string {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *Highlight) GetOpen() string {
	if x != nil {
		return x.Open
	}
	return ""
}

func (x *Highlight) GetClose() string {
	if x != nil {
		return x.Close
	}
	return ""
}

// One of its values, or a range of its number: a condition on one field. The values are data, not
// query syntax: nothing in them needs an escape.
type FieldFilter struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// No kind is INVALID_ARGUMENT.
	//
	// Types that are valid to be assigned to Kind:
	//
	//	*FieldFilter_Tag
	//	*FieldFilter_Range
	Kind          isFieldFilter_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FieldFilter) Reset() {
	*x = FieldFilter{}
	mi := &file_rations_v1_rations_proto_msgTypes[83]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FieldFilter) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FieldFilter) ProtoMessage() {}

func (x *FieldFilter) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[83]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FieldFilter.ProtoReflect.Descriptor instead.
func (*FieldFilter) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{83}
}

func (x *FieldFilter) GetKind() isFieldFilter_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *FieldFilter) GetTag() *TagFilter {
	if x != nil {
		if x, ok := x.Kind.(*FieldFilter_Tag); ok {
			return x.Tag
		}
	}
	return nil
}

func (x *FieldFilter) GetRange() *NumericFilter {
	if x != nil {
		if x, ok := x.Kind.(*FieldFilter_Range); ok {
			return x.Range
		}
	}
	return nil
}

type isFieldFilter_Kind interface {
	isFieldFilter_Kind()
}

type FieldFilter_Tag struct {
	Tag *TagFilter `protobuf:"bytes,1,opt,name=tag,proto3,oneof"`
}

type FieldFilter_Range struct {
	// A field that is not in the index or not numeric is INVALID_ARGUMENT here, where the `filters`
	// of a search find nothing.
	Range *NumericFilter `protobuf:"bytes,2,opt,name=range,proto3,oneof"`
}

func (*FieldFilter_Tag) isFieldFilter_Kind() {}

func (*FieldFilter_Range) isFieldFilter_Kind() {}

// The field has one of the values: a tag of a tag field, or one word of a text field as it is
// written.
type TagFilter struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Field string                 `protobuf:"bytes,1,opt,name=field,proto3" json:"field,omitempty"`
	// Any one of them is enough; none is INVALID_ARGUMENT. Spaces around a tag are ignored.
	Values        []string `protobuf:"bytes,2,rep,name=values,proto3" json:"values,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TagFilter) Reset() {
	*x = TagFilter{}
	mi := &file_rations_v1_rations_proto_msgTypes[84]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TagFilter) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TagFilter) ProtoMessage() {}

func (x *TagFilter) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[84]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use TagFilter.ProtoReflect.Descriptor instead.
func (*TagFilter) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{84}
}

func (x *TagFilter) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *TagFilter) GetValues() []string {
	if x != nil {
		return x.Values
	}
	return nil
}

// Words looked for, each in any of the fields. The words are data, not query syntax.
type TextQuery struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// White space separates the words, and each field reads a word as it reads a stored value. More
	// than 4 KiB (4096 bytes) is INVALID_ARGUMENT.
	Words string `protobuf:"bytes,1,opt,name=words,proto3" json:"words,omitempty"`
	// The text fields to look in, by name or alias; empty: every text field of the index.
	Fields []string `protobuf:"bytes,2,rep,name=fields,proto3" json:"fields,omitempty"`
	// Reads the words in place of the analyzer of each field; absent: each field uses its own.
	Analyzer *AnalyzerRef `protobuf:"bytes,3,opt,name=analyzer,proto3,oneof" json:"analyzer,omitempty"`
	// The code of a language that the fields declare (`en`): only that version of each field is
	// searched, and a document without it is not found. Absent: all the versions.
	Language      *string `protobuf:"bytes,4,opt,name=language,proto3,oneof" json:"language,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TextQuery) Reset() {
	*x = TextQuery{}
	mi := &file_rations_v1_rations_proto_msgTypes[85]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TextQuery) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TextQuery) ProtoMessage() {}

func (x *TextQuery) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[85]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use TextQuery.ProtoReflect.Descriptor instead.
func (*TextQuery) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{85}
}

func (x *TextQuery) GetWords() string {
	if x != nil {
		return x.Words
	}
	return ""
}

func (x *TextQuery) GetFields() []string {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *TextQuery) GetAnalyzer() *AnalyzerRef {
	if x != nil {
		return x.Analyzer
	}
	return nil
}

func (x *TextQuery) GetLanguage() string {
	if x != nil && x.Language != nil {
		return *x.Language
	}
	return ""
}

type SearchRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// An index name or an alias; empty with `key_prefix`.
	Index string `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	// The query: `*`, `@cat:{shoes} @price:[10 20]`, `red hat`, ... (docs/FEATURES.md section 4).
	// It may be empty next to `field_filters`, `text` or `should`, and then asks for nothing itself.
	Query string `protobuf:"bytes,2,opt,name=query,proto3" json:"query,omitempty"`
	// Absent: the first 10 matches. At most 1,000,000 are skipped and returned together.
	Limit *SearchLimit `protobuf:"bytes,3,opt,name=limit,proto3,oneof" json:"limit,omitempty"`
	// One field; absent: no order guaranteed. ORDER_UNSPECIFIED sorts ascending.
	SortBy *SortField `protobuf:"bytes,4,opt,name=sort_by,json=sortBy,proto3,oneof" json:"sort_by,omitempty"`
	// Only these fields (and under these names); empty: every field.
	ReturnFields []*ReturnField `protobuf:"bytes,5,rep,name=return_fields,json=returnFields,proto3" json:"return_fields,omitempty"`
	// The keys only.
	NoContent  bool `protobuf:"varint,6,opt,name=no_content,json=noContent,proto3" json:"no_content,omitempty"`
	WithScores bool `protobuf:"varint,7,opt,name=with_scores,json=withScores,proto3" json:"with_scores,omitempty"`
	// The explanation of each score (implies `with_scores`).
	ExplainScore bool `protobuf:"varint,8,opt,name=explain_score,json=explainScore,proto3" json:"explain_score,omitempty"`
	// The value each document was sorted by.
	WithSortKeys bool `protobuf:"varint,9,opt,name=with_sort_keys,json=withSortKeys,proto3" json:"with_sort_keys,omitempty"`
	// A scorer name; absent is BM25STD, the only one.
	Scorer string `protobuf:"bytes,10,opt,name=scorer,proto3" json:"scorer,omitempty"`
	// Words are looked for in these text fields only.
	InFields []string `protobuf:"bytes,11,rep,name=in_fields,json=inFields,proto3" json:"in_fields,omitempty"`
	// Only these documents.
	InKeys  []string         `protobuf:"bytes,12,rep,name=in_keys,json=inKeys,proto3" json:"in_keys,omitempty"`
	Filters []*NumericFilter `protobuf:"bytes,13,rep,name=filters,proto3" json:"filters,omitempty"`
	// The `$name`s of the query (dialect 2 and later).
	Params   map[string][]byte `protobuf:"bytes,14,rep,name=params,proto3" json:"params,omitempty" protobuf_key:"bytes,1,opt,name=key" protobuf_val:"bytes,2,opt,name=value"`
	Dialect  *uint32           `protobuf:"varint,15,opt,name=dialect,proto3,oneof" json:"dialect,omitempty"`
	Verbatim bool              `protobuf:"varint,16,opt,name=verbatim,proto3" json:"verbatim,omitempty"`
	// How far apart the words of a plain query may be, and whether they must come in order.
	Slop      *uint32    `protobuf:"varint,17,opt,name=slop,proto3,oneof" json:"slop,omitempty"`
	InOrder   bool       `protobuf:"varint,18,opt,name=in_order,json=inOrder,proto3" json:"in_order,omitempty"`
	Summarize *Summarize `protobuf:"bytes,19,opt,name=summarize,proto3,oneof" json:"summarize,omitempty"`
	Highlight *Highlight `protobuf:"bytes,20,opt,name=highlight,proto3,oneof" json:"highlight,omitempty"`
	// The language of the stems of the query: `english` is the only one. The `language` of `text`
	// chooses the version of a field.
	Language string `protobuf:"bytes,21,opt,name=language,proto3" json:"language,omitempty"`
	// The time limit of the query in milliseconds, 0 or none: no limit. It counts from the moment the
	// pod gets the call, with all waiting, and ends the work on every partition. See "Time limit of a
	// query" at the top.
	TimeoutMs *uint64 `protobuf:"varint,22,opt,name=timeout_ms,json=timeoutMs,proto3,oneof" json:"timeout_ms,omitempty"`
	// Asks for a token with the page, to continue after it with `after`. An index without a text
	// field then lists by key when there is no `sort_by`. While the definition of the index is
	// changing and differs between partitions, a search with this or `after` is UNAVAILABLE (or
	// INVALID_ARGUMENT, if the change has already ended the token in `after`).
	WithPageToken bool `protobuf:"varint,23,opt,name=with_page_token,json=withPageToken,proto3" json:"with_page_token,omitempty"`
	// The `page_token` of the page before: returns what follows it, and the next token. Empty: from
	// the start. Any pod takes it. The index, the query and the options that choose or order the
	// documents must be those of that page; `limit` and what is returned of each document may
	// change. A damaged token, one of an unknown version, one of another search, one made before the
	// definition of the index changed and one with an offset above 0 are INVALID_ARGUMENT.
	After []byte `protobuf:"bytes,24,opt,name=after,proto3" json:"after,omitempty"`
	// Conditions that must all hold, next to `query`, `text` and `filters`.
	FieldFilters []*FieldFilter `protobuf:"bytes,25,rep,name=field_filters,json=fieldFilters,proto3" json:"field_filters,omitempty"`
	// Words that must all be found in chosen fields, next to `query` and the filters.
	Text *TextQuery `protobuf:"bytes,26,opt,name=text,proto3,oneof" json:"text,omitempty"`
	// Instead of `index`: a call over the hashes whose key starts with this prefix, on an index that
	// the pod picks (docs/SPEC.md section 3). The empty prefix stands for all keys. Exactly one of the two
	// is given: both or neither, and a call that no index over the prefix can answer, are
	// INVALID_ARGUMENT; a prefix that is not the one prefix of any index is NOT_FOUND.
	// The page after a token comes from the index of that token.
	KeyPrefix *string `protobuf:"bytes,27,opt,name=key_prefix,json=keyPrefix,proto3,oneof" json:"key_prefix,omitempty"`
	// Words that only raise the score, each on its own, as `~word` in a query: they never decide which
	// documents are found, so alone they find every one. They may have other fields, another analyzer
	// and another language than `text`; a document without that language is still found. The limit and
	// the errors are those of `text`, and an error names `should`. A server older than this field
	// ignores it without an error.
	Should        *TextQuery `protobuf:"bytes,28,opt,name=should,proto3,oneof" json:"should,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SearchRequest) Reset() {
	*x = SearchRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[86]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SearchRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SearchRequest) ProtoMessage() {}

func (x *SearchRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[86]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SearchRequest.ProtoReflect.Descriptor instead.
func (*SearchRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{86}
}

func (x *SearchRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *SearchRequest) GetQuery() string {
	if x != nil {
		return x.Query
	}
	return ""
}

func (x *SearchRequest) GetLimit() *SearchLimit {
	if x != nil {
		return x.Limit
	}
	return nil
}

func (x *SearchRequest) GetSortBy() *SortField {
	if x != nil {
		return x.SortBy
	}
	return nil
}

func (x *SearchRequest) GetReturnFields() []*ReturnField {
	if x != nil {
		return x.ReturnFields
	}
	return nil
}

func (x *SearchRequest) GetNoContent() bool {
	if x != nil {
		return x.NoContent
	}
	return false
}

func (x *SearchRequest) GetWithScores() bool {
	if x != nil {
		return x.WithScores
	}
	return false
}

func (x *SearchRequest) GetExplainScore() bool {
	if x != nil {
		return x.ExplainScore
	}
	return false
}

func (x *SearchRequest) GetWithSortKeys() bool {
	if x != nil {
		return x.WithSortKeys
	}
	return false
}

func (x *SearchRequest) GetScorer() string {
	if x != nil {
		return x.Scorer
	}
	return ""
}

func (x *SearchRequest) GetInFields() []string {
	if x != nil {
		return x.InFields
	}
	return nil
}

func (x *SearchRequest) GetInKeys() []string {
	if x != nil {
		return x.InKeys
	}
	return nil
}

func (x *SearchRequest) GetFilters() []*NumericFilter {
	if x != nil {
		return x.Filters
	}
	return nil
}

func (x *SearchRequest) GetParams() map[string][]byte {
	if x != nil {
		return x.Params
	}
	return nil
}

func (x *SearchRequest) GetDialect() uint32 {
	if x != nil && x.Dialect != nil {
		return *x.Dialect
	}
	return 0
}

func (x *SearchRequest) GetVerbatim() bool {
	if x != nil {
		return x.Verbatim
	}
	return false
}

func (x *SearchRequest) GetSlop() uint32 {
	if x != nil && x.Slop != nil {
		return *x.Slop
	}
	return 0
}

func (x *SearchRequest) GetInOrder() bool {
	if x != nil {
		return x.InOrder
	}
	return false
}

func (x *SearchRequest) GetSummarize() *Summarize {
	if x != nil {
		return x.Summarize
	}
	return nil
}

func (x *SearchRequest) GetHighlight() *Highlight {
	if x != nil {
		return x.Highlight
	}
	return nil
}

func (x *SearchRequest) GetLanguage() string {
	if x != nil {
		return x.Language
	}
	return ""
}

func (x *SearchRequest) GetTimeoutMs() uint64 {
	if x != nil && x.TimeoutMs != nil {
		return *x.TimeoutMs
	}
	return 0
}

func (x *SearchRequest) GetWithPageToken() bool {
	if x != nil {
		return x.WithPageToken
	}
	return false
}

func (x *SearchRequest) GetAfter() []byte {
	if x != nil {
		return x.After
	}
	return nil
}

func (x *SearchRequest) GetFieldFilters() []*FieldFilter {
	if x != nil {
		return x.FieldFilters
	}
	return nil
}

func (x *SearchRequest) GetText() *TextQuery {
	if x != nil {
		return x.Text
	}
	return nil
}

func (x *SearchRequest) GetKeyPrefix() string {
	if x != nil && x.KeyPrefix != nil {
		return *x.KeyPrefix
	}
	return ""
}

func (x *SearchRequest) GetShould() *TextQuery {
	if x != nil {
		return x.Should
	}
	return nil
}

// How a score came about: a text and the parts it is made of.
type ScoreExplanation struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Text          string                 `protobuf:"bytes,1,opt,name=text,proto3" json:"text,omitempty"`
	Children      []*ScoreExplanation    `protobuf:"bytes,2,rep,name=children,proto3" json:"children,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ScoreExplanation) Reset() {
	*x = ScoreExplanation{}
	mi := &file_rations_v1_rations_proto_msgTypes[87]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ScoreExplanation) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ScoreExplanation) ProtoMessage() {}

func (x *ScoreExplanation) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[87]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ScoreExplanation.ProtoReflect.Descriptor instead.
func (*ScoreExplanation) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{87}
}

func (x *ScoreExplanation) GetText() string {
	if x != nil {
		return x.Text
	}
	return ""
}

func (x *ScoreExplanation) GetChildren() []*ScoreExplanation {
	if x != nil {
		return x.Children
	}
	return nil
}

// What a document was sorted by; a message with no `kind` is a document that has no value
// for the field.
type SortKey struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Kind:
	//
	//	*SortKey_Number
	//	*SortKey_Text
	Kind          isSortKey_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SortKey) Reset() {
	*x = SortKey{}
	mi := &file_rations_v1_rations_proto_msgTypes[88]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SortKey) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SortKey) ProtoMessage() {}

func (x *SortKey) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[88]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SortKey.ProtoReflect.Descriptor instead.
func (*SortKey) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{88}
}

func (x *SortKey) GetKind() isSortKey_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *SortKey) GetNumber() float64 {
	if x != nil {
		if x, ok := x.Kind.(*SortKey_Number); ok {
			return x.Number
		}
	}
	return 0
}

func (x *SortKey) GetText() []byte {
	if x != nil {
		if x, ok := x.Kind.(*SortKey_Text); ok {
			return x.Text
		}
	}
	return nil
}

type isSortKey_Kind interface {
	isSortKey_Kind()
}

type SortKey_Number struct {
	Number float64 `protobuf:"fixed64,1,opt,name=number,proto3,oneof"`
}

type SortKey_Text struct {
	Text []byte `protobuf:"bytes,2,opt,name=text,proto3,oneof"`
}

func (*SortKey_Number) isSortKey_Kind() {}

func (*SortKey_Text) isSortKey_Kind() {}

type SearchDocument struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Key   string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	// Set with `with_scores` (1 on an index without a text field).
	Score       *float64          `protobuf:"fixed64,2,opt,name=score,proto3,oneof" json:"score,omitempty"`
	Explanation *ScoreExplanation `protobuf:"bytes,3,opt,name=explanation,proto3,oneof" json:"explanation,omitempty"`
	// Set with `with_sort_keys`.
	SortKey *SortKey `protobuf:"bytes,4,opt,name=sort_key,json=sortKey,proto3,oneof" json:"sort_key,omitempty"`
	// The fields shown, as `return_fields`, `summarize` and `highlight` made them; none with
	// `no_content`.
	Fields        []*Field `protobuf:"bytes,5,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SearchDocument) Reset() {
	*x = SearchDocument{}
	mi := &file_rations_v1_rations_proto_msgTypes[89]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SearchDocument) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SearchDocument) ProtoMessage() {}

func (x *SearchDocument) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[89]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SearchDocument.ProtoReflect.Descriptor instead.
func (*SearchDocument) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{89}
}

func (x *SearchDocument) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *SearchDocument) GetScore() float64 {
	if x != nil && x.Score != nil {
		return *x.Score
	}
	return 0
}

func (x *SearchDocument) GetExplanation() *ScoreExplanation {
	if x != nil {
		return x.Explanation
	}
	return nil
}

func (x *SearchDocument) GetSortKey() *SortKey {
	if x != nil {
		return x.SortKey
	}
	return nil
}

func (x *SearchDocument) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

type SearchResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// How many documents matched, not only those of the page.
	Total     uint64            `protobuf:"varint,1,opt,name=total,proto3" json:"total,omitempty"`
	Documents []*SearchDocument `protobuf:"bytes,2,rep,name=documents,proto3" json:"documents,omitempty"`
	// Where the page ended, for `after`, if the request asked for it. Empty: not asked for, or the
	// page is not full, so nothing follows. Opaque, but not encrypted: it holds the last key with
	// its sort value, or with its score and the statistics of the words of the query. Those make it
	// large when a pattern matches many words, and it counts towards the message size limit.
	PageToken []byte `protobuf:"bytes,3,opt,name=page_token,json=pageToken,proto3" json:"page_token,omitempty"`
	// The name of the index that answered, also if the request named an alias.
	Index         string `protobuf:"bytes,4,opt,name=index,proto3" json:"index,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SearchResponse) Reset() {
	*x = SearchResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[90]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SearchResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SearchResponse) ProtoMessage() {}

func (x *SearchResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[90]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SearchResponse.ProtoReflect.Descriptor instead.
func (*SearchResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{90}
}

func (x *SearchResponse) GetTotal() uint64 {
	if x != nil {
		return x.Total
	}
	return 0
}

func (x *SearchResponse) GetDocuments() []*SearchDocument {
	if x != nil {
		return x.Documents
	}
	return nil
}

func (x *SearchResponse) GetPageToken() []byte {
	if x != nil {
		return x.PageToken
	}
	return nil
}

func (x *SearchResponse) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

type HashKeyRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashKeyRequest) Reset() {
	*x = HashKeyRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[91]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashKeyRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashKeyRequest) ProtoMessage() {}

func (x *HashKeyRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[91]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashKeyRequest.ProtoReflect.Descriptor instead.
func (*HashKeyRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{91}
}

func (x *HashKeyRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

type HashFieldRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Field         string                 `protobuf:"bytes,2,opt,name=field,proto3" json:"field,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashFieldRequest) Reset() {
	*x = HashFieldRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[92]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashFieldRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashFieldRequest) ProtoMessage() {}

func (x *HashFieldRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[92]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashFieldRequest.ProtoReflect.Descriptor instead.
func (*HashFieldRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{92}
}

func (x *HashFieldRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashFieldRequest) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

type HashFieldValueRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Field         string                 `protobuf:"bytes,2,opt,name=field,proto3" json:"field,omitempty"`
	Value         []byte                 `protobuf:"bytes,3,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashFieldValueRequest) Reset() {
	*x = HashFieldValueRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[93]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashFieldValueRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashFieldValueRequest) ProtoMessage() {}

func (x *HashFieldValueRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[93]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashFieldValueRequest.ProtoReflect.Descriptor instead.
func (*HashFieldValueRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{93}
}

func (x *HashFieldValueRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashFieldValueRequest) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *HashFieldValueRequest) GetValue() []byte {
	if x != nil {
		return x.Value
	}
	return nil
}

type HashSetRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Fields        []*Field               `protobuf:"bytes,2,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashSetRequest) Reset() {
	*x = HashSetRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[94]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashSetRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashSetRequest) ProtoMessage() {}

func (x *HashSetRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[94]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashSetRequest.ProtoReflect.Descriptor instead.
func (*HashSetRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{94}
}

func (x *HashSetRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashSetRequest) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

type HashSetResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// How many of the fields were new.
	Added         uint64 `protobuf:"varint,1,opt,name=added,proto3" json:"added,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashSetResponse) Reset() {
	*x = HashSetResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[95]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashSetResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashSetResponse) ProtoMessage() {}

func (x *HashSetResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[95]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashSetResponse.ProtoReflect.Descriptor instead.
func (*HashSetResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{95}
}

func (x *HashSetResponse) GetAdded() uint64 {
	if x != nil {
		return x.Added
	}
	return 0
}

// A hash to write: its key and one field or more.
type HashEntry struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Fields        []*Field               `protobuf:"bytes,2,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashEntry) Reset() {
	*x = HashEntry{}
	mi := &file_rations_v1_rations_proto_msgTypes[96]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashEntry) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashEntry) ProtoMessage() {}

func (x *HashEntry) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[96]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashEntry.ProtoReflect.Descriptor instead.
func (*HashEntry) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{96}
}

func (x *HashEntry) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashEntry) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

type HashSetManyRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Entries       []*HashEntry           `protobuf:"bytes,1,rep,name=entries,proto3" json:"entries,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashSetManyRequest) Reset() {
	*x = HashSetManyRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[97]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashSetManyRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashSetManyRequest) ProtoMessage() {}

func (x *HashSetManyRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[97]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashSetManyRequest.ProtoReflect.Descriptor instead.
func (*HashSetManyRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{97}
}

func (x *HashSetManyRequest) GetEntries() []*HashEntry {
	if x != nil {
		return x.Entries
	}
	return nil
}

type HashSetManyResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// How many entries were written; a repeated key counts each time.
	Written uint64 `protobuf:"varint,1,opt,name=written,proto3" json:"written,omitempty"`
	// How many fields were new, over all the entries written.
	NewFields uint64 `protobuf:"varint,2,opt,name=new_fields,json=newFields,proto3" json:"new_fields,omitempty"`
	// The entries that were not written, in the order of the request.
	Rejected      []*RejectedHash `protobuf:"bytes,3,rep,name=rejected,proto3" json:"rejected,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashSetManyResponse) Reset() {
	*x = HashSetManyResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[98]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashSetManyResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashSetManyResponse) ProtoMessage() {}

func (x *HashSetManyResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[98]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashSetManyResponse.ProtoReflect.Descriptor instead.
func (*HashSetManyResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{98}
}

func (x *HashSetManyResponse) GetWritten() uint64 {
	if x != nil {
		return x.Written
	}
	return 0
}

func (x *HashSetManyResponse) GetNewFields() uint64 {
	if x != nil {
		return x.NewFields
	}
	return 0
}

func (x *HashSetManyResponse) GetRejected() []*RejectedHash {
	if x != nil {
		return x.Rejected
	}
	return nil
}

// An entry that was not written, and why.
type RejectedHash struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Message       string                 `protobuf:"bytes,2,opt,name=message,proto3" json:"message,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RejectedHash) Reset() {
	*x = RejectedHash{}
	mi := &file_rations_v1_rations_proto_msgTypes[99]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RejectedHash) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RejectedHash) ProtoMessage() {}

func (x *RejectedHash) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[99]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RejectedHash.ProtoReflect.Descriptor instead.
func (*RejectedHash) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{99}
}

func (x *RejectedHash) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *RejectedHash) GetMessage() string {
	if x != nil {
		return x.Message
	}
	return ""
}

type HashGetRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Field         string                 `protobuf:"bytes,2,opt,name=field,proto3" json:"field,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashGetRequest) Reset() {
	*x = HashGetRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[100]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashGetRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashGetRequest) ProtoMessage() {}

func (x *HashGetRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[100]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashGetRequest.ProtoReflect.Descriptor instead.
func (*HashGetRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{100}
}

func (x *HashGetRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashGetRequest) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

type HashGetResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Found         bool                   `protobuf:"varint,1,opt,name=found,proto3" json:"found,omitempty"`
	Value         []byte                 `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashGetResponse) Reset() {
	*x = HashGetResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[101]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashGetResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashGetResponse) ProtoMessage() {}

func (x *HashGetResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[101]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashGetResponse.ProtoReflect.Descriptor instead.
func (*HashGetResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{101}
}

func (x *HashGetResponse) GetFound() bool {
	if x != nil {
		return x.Found
	}
	return false
}

func (x *HashGetResponse) GetValue() []byte {
	if x != nil {
		return x.Value
	}
	return nil
}

type HashGetManyRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Fields        []string               `protobuf:"bytes,2,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashGetManyRequest) Reset() {
	*x = HashGetManyRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[102]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashGetManyRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashGetManyRequest) ProtoMessage() {}

func (x *HashGetManyRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[102]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashGetManyRequest.ProtoReflect.Descriptor instead.
func (*HashGetManyRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{102}
}

func (x *HashGetManyRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashGetManyRequest) GetFields() []string {
	if x != nil {
		return x.Fields
	}
	return nil
}

type OptionalValue struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Found         bool                   `protobuf:"varint,1,opt,name=found,proto3" json:"found,omitempty"`
	Value         []byte                 `protobuf:"bytes,2,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *OptionalValue) Reset() {
	*x = OptionalValue{}
	mi := &file_rations_v1_rations_proto_msgTypes[103]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *OptionalValue) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*OptionalValue) ProtoMessage() {}

func (x *OptionalValue) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[103]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use OptionalValue.ProtoReflect.Descriptor instead.
func (*OptionalValue) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{103}
}

func (x *OptionalValue) GetFound() bool {
	if x != nil {
		return x.Found
	}
	return false
}

func (x *OptionalValue) GetValue() []byte {
	if x != nil {
		return x.Value
	}
	return nil
}

type HashGetManyResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// One for each requested field, in order.
	Values        []*OptionalValue `protobuf:"bytes,1,rep,name=values,proto3" json:"values,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashGetManyResponse) Reset() {
	*x = HashGetManyResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[104]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashGetManyResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashGetManyResponse) ProtoMessage() {}

func (x *HashGetManyResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[104]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashGetManyResponse.ProtoReflect.Descriptor instead.
func (*HashGetManyResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{104}
}

func (x *HashGetManyResponse) GetValues() []*OptionalValue {
	if x != nil {
		return x.Values
	}
	return nil
}

type HashGetAllResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Fields        []*Field               `protobuf:"bytes,1,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashGetAllResponse) Reset() {
	*x = HashGetAllResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[105]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashGetAllResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashGetAllResponse) ProtoMessage() {}

func (x *HashGetAllResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[105]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashGetAllResponse.ProtoReflect.Descriptor instead.
func (*HashGetAllResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{105}
}

func (x *HashGetAllResponse) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

type HashRemoveRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Fields        []string               `protobuf:"bytes,2,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashRemoveRequest) Reset() {
	*x = HashRemoveRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[106]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashRemoveRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashRemoveRequest) ProtoMessage() {}

func (x *HashRemoveRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[106]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashRemoveRequest.ProtoReflect.Descriptor instead.
func (*HashRemoveRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{106}
}

func (x *HashRemoveRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashRemoveRequest) GetFields() []string {
	if x != nil {
		return x.Fields
	}
	return nil
}

type HashRemoveResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Removed       uint64                 `protobuf:"varint,1,opt,name=removed,proto3" json:"removed,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashRemoveResponse) Reset() {
	*x = HashRemoveResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[107]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashRemoveResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashRemoveResponse) ProtoMessage() {}

func (x *HashRemoveResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[107]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashRemoveResponse.ProtoReflect.Descriptor instead.
func (*HashRemoveResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{107}
}

func (x *HashRemoveResponse) GetRemoved() uint64 {
	if x != nil {
		return x.Removed
	}
	return 0
}

type HashSetIfAbsentResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Set           bool                   `protobuf:"varint,1,opt,name=set,proto3" json:"set,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashSetIfAbsentResponse) Reset() {
	*x = HashSetIfAbsentResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[108]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashSetIfAbsentResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashSetIfAbsentResponse) ProtoMessage() {}

func (x *HashSetIfAbsentResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[108]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashSetIfAbsentResponse.ProtoReflect.Descriptor instead.
func (*HashSetIfAbsentResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{108}
}

func (x *HashSetIfAbsentResponse) GetSet() bool {
	if x != nil {
		return x.Set
	}
	return false
}

type HashHasResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Exists        bool                   `protobuf:"varint,1,opt,name=exists,proto3" json:"exists,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashHasResponse) Reset() {
	*x = HashHasResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[109]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashHasResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashHasResponse) ProtoMessage() {}

func (x *HashHasResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[109]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashHasResponse.ProtoReflect.Descriptor instead.
func (*HashHasResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{109}
}

func (x *HashHasResponse) GetExists() bool {
	if x != nil {
		return x.Exists
	}
	return false
}

type HashLenResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Len           uint64                 `protobuf:"varint,1,opt,name=len,proto3" json:"len,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashLenResponse) Reset() {
	*x = HashLenResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[110]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashLenResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashLenResponse) ProtoMessage() {}

func (x *HashLenResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[110]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashLenResponse.ProtoReflect.Descriptor instead.
func (*HashLenResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{110}
}

func (x *HashLenResponse) GetLen() uint64 {
	if x != nil {
		return x.Len
	}
	return 0
}

type HashFieldNamesResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Names         []string               `protobuf:"bytes,1,rep,name=names,proto3" json:"names,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashFieldNamesResponse) Reset() {
	*x = HashFieldNamesResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[111]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashFieldNamesResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashFieldNamesResponse) ProtoMessage() {}

func (x *HashFieldNamesResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[111]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashFieldNamesResponse.ProtoReflect.Descriptor instead.
func (*HashFieldNamesResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{111}
}

func (x *HashFieldNamesResponse) GetNames() []string {
	if x != nil {
		return x.Names
	}
	return nil
}

type HashFieldValuesResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Values        [][]byte               `protobuf:"bytes,1,rep,name=values,proto3" json:"values,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashFieldValuesResponse) Reset() {
	*x = HashFieldValuesResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[112]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashFieldValuesResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashFieldValuesResponse) ProtoMessage() {}

func (x *HashFieldValuesResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[112]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashFieldValuesResponse.ProtoReflect.Descriptor instead.
func (*HashFieldValuesResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{112}
}

func (x *HashFieldValuesResponse) GetValues() [][]byte {
	if x != nil {
		return x.Values
	}
	return nil
}

type HashIncrementRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Field         string                 `protobuf:"bytes,2,opt,name=field,proto3" json:"field,omitempty"`
	By            int64                  `protobuf:"zigzag64,3,opt,name=by,proto3" json:"by,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashIncrementRequest) Reset() {
	*x = HashIncrementRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[113]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashIncrementRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashIncrementRequest) ProtoMessage() {}

func (x *HashIncrementRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[113]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashIncrementRequest.ProtoReflect.Descriptor instead.
func (*HashIncrementRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{113}
}

func (x *HashIncrementRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashIncrementRequest) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *HashIncrementRequest) GetBy() int64 {
	if x != nil {
		return x.By
	}
	return 0
}

type HashIncrementResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Value         int64                  `protobuf:"zigzag64,1,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashIncrementResponse) Reset() {
	*x = HashIncrementResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[114]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashIncrementResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashIncrementResponse) ProtoMessage() {}

func (x *HashIncrementResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[114]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashIncrementResponse.ProtoReflect.Descriptor instead.
func (*HashIncrementResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{114}
}

func (x *HashIncrementResponse) GetValue() int64 {
	if x != nil {
		return x.Value
	}
	return 0
}

type HashIncrementFloatRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Key           string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Field         string                 `protobuf:"bytes,2,opt,name=field,proto3" json:"field,omitempty"`
	By            float64                `protobuf:"fixed64,3,opt,name=by,proto3" json:"by,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashIncrementFloatRequest) Reset() {
	*x = HashIncrementFloatRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[115]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashIncrementFloatRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashIncrementFloatRequest) ProtoMessage() {}

func (x *HashIncrementFloatRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[115]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashIncrementFloatRequest.ProtoReflect.Descriptor instead.
func (*HashIncrementFloatRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{115}
}

func (x *HashIncrementFloatRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashIncrementFloatRequest) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

func (x *HashIncrementFloatRequest) GetBy() float64 {
	if x != nil {
		return x.By
	}
	return 0
}

type HashIncrementFloatResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Value         string                 `protobuf:"bytes,1,opt,name=value,proto3" json:"value,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashIncrementFloatResponse) Reset() {
	*x = HashIncrementFloatResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[116]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashIncrementFloatResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashIncrementFloatResponse) ProtoMessage() {}

func (x *HashIncrementFloatResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[116]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashIncrementFloatResponse.ProtoReflect.Descriptor instead.
func (*HashIncrementFloatResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{116}
}

func (x *HashIncrementFloatResponse) GetValue() string {
	if x != nil {
		return x.Value
	}
	return ""
}

type HashRandomFieldsRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Key   string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	Count *int64                 `protobuf:"zigzag64,2,opt,name=count,proto3,oneof" json:"count,omitempty"`
	// Return the values too (needs `count`).
	WithValues    bool `protobuf:"varint,3,opt,name=with_values,json=withValues,proto3" json:"with_values,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashRandomFieldsRequest) Reset() {
	*x = HashRandomFieldsRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[117]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashRandomFieldsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashRandomFieldsRequest) ProtoMessage() {}

func (x *HashRandomFieldsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[117]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashRandomFieldsRequest.ProtoReflect.Descriptor instead.
func (*HashRandomFieldsRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{117}
}

func (x *HashRandomFieldsRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashRandomFieldsRequest) GetCount() int64 {
	if x != nil && x.Count != nil {
		return *x.Count
	}
	return 0
}

func (x *HashRandomFieldsRequest) GetWithValues() bool {
	if x != nil {
		return x.WithValues
	}
	return false
}

type HashFieldsMatchingRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Key   string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	// A glob over field names; empty matches all.
	Pattern string `protobuf:"bytes,2,opt,name=pattern,proto3" json:"pattern,omitempty"`
	// Return the names only.
	NoValues      bool `protobuf:"varint,3,opt,name=no_values,json=noValues,proto3" json:"no_values,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashFieldsMatchingRequest) Reset() {
	*x = HashFieldsMatchingRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[118]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashFieldsMatchingRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashFieldsMatchingRequest) ProtoMessage() {}

func (x *HashFieldsMatchingRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[118]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashFieldsMatchingRequest.ProtoReflect.Descriptor instead.
func (*HashFieldsMatchingRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{118}
}

func (x *HashFieldsMatchingRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *HashFieldsMatchingRequest) GetPattern() string {
	if x != nil {
		return x.Pattern
	}
	return ""
}

func (x *HashFieldsMatchingRequest) GetNoValues() bool {
	if x != nil {
		return x.NoValues
	}
	return false
}

// Fields; `value` is empty where the values were not asked for.
type HashFieldsResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Fields        []*Field               `protobuf:"bytes,1,rep,name=fields,proto3" json:"fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *HashFieldsResponse) Reset() {
	*x = HashFieldsResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[119]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *HashFieldsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*HashFieldsResponse) ProtoMessage() {}

func (x *HashFieldsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[119]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use HashFieldsResponse.ProtoReflect.Descriptor instead.
func (*HashFieldsResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{119}
}

func (x *HashFieldsResponse) GetFields() []*Field {
	if x != nil {
		return x.Fields
	}
	return nil
}

type KeysRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Keys          []string               `protobuf:"bytes,1,rep,name=keys,proto3" json:"keys,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *KeysRequest) Reset() {
	*x = KeysRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[120]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *KeysRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*KeysRequest) ProtoMessage() {}

func (x *KeysRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[120]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use KeysRequest.ProtoReflect.Descriptor instead.
func (*KeysRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{120}
}

func (x *KeysRequest) GetKeys() []string {
	if x != nil {
		return x.Keys
	}
	return nil
}

type KeyCountResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Count         uint64                 `protobuf:"varint,1,opt,name=count,proto3" json:"count,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *KeyCountResponse) Reset() {
	*x = KeyCountResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[121]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *KeyCountResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*KeyCountResponse) ProtoMessage() {}

func (x *KeyCountResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[121]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use KeyCountResponse.ProtoReflect.Descriptor instead.
func (*KeyCountResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{121}
}

func (x *KeyCountResponse) GetCount() uint64 {
	if x != nil {
		return x.Count
	}
	return 0
}

type ListKeysRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Pattern       string                 `protobuf:"bytes,1,opt,name=pattern,proto3" json:"pattern,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListKeysRequest) Reset() {
	*x = ListKeysRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[122]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListKeysRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListKeysRequest) ProtoMessage() {}

func (x *ListKeysRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[122]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListKeysRequest.ProtoReflect.Descriptor instead.
func (*ListKeysRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{122}
}

func (x *ListKeysRequest) GetPattern() string {
	if x != nil {
		return x.Pattern
	}
	return ""
}

type ListKeysResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Keys          []string               `protobuf:"bytes,1,rep,name=keys,proto3" json:"keys,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListKeysResponse) Reset() {
	*x = ListKeysResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[123]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListKeysResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListKeysResponse) ProtoMessage() {}

func (x *ListKeysResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[123]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListKeysResponse.ProtoReflect.Descriptor instead.
func (*ListKeysResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{123}
}

func (x *ListKeysResponse) GetKeys() []string {
	if x != nil {
		return x.Keys
	}
	return nil
}

type ExpireKeyRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Key   string                 `protobuf:"bytes,1,opt,name=key,proto3" json:"key,omitempty"`
	// Seconds from now for ExpireKey, a Unix time in seconds for ExpireKeyAt.
	Seconds       int64 `protobuf:"zigzag64,2,opt,name=seconds,proto3" json:"seconds,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ExpireKeyRequest) Reset() {
	*x = ExpireKeyRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[124]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ExpireKeyRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ExpireKeyRequest) ProtoMessage() {}

func (x *ExpireKeyRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[124]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ExpireKeyRequest.ProtoReflect.Descriptor instead.
func (*ExpireKeyRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{124}
}

func (x *ExpireKeyRequest) GetKey() string {
	if x != nil {
		return x.Key
	}
	return ""
}

func (x *ExpireKeyRequest) GetSeconds() int64 {
	if x != nil {
		return x.Seconds
	}
	return 0
}

type AppliedResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Applied       bool                   `protobuf:"varint,1,opt,name=applied,proto3" json:"applied,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AppliedResponse) Reset() {
	*x = AppliedResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[125]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AppliedResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AppliedResponse) ProtoMessage() {}

func (x *AppliedResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[125]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AppliedResponse.ProtoReflect.Descriptor instead.
func (*AppliedResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{125}
}

func (x *AppliedResponse) GetApplied() bool {
	if x != nil {
		return x.Applied
	}
	return false
}

type KeyTtlResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Found bool                   `protobuf:"varint,1,opt,name=found,proto3" json:"found,omitempty"`
	// False if the key never expires (remaining_ms is then 0).
	HasExpiry     bool   `protobuf:"varint,2,opt,name=has_expiry,json=hasExpiry,proto3" json:"has_expiry,omitempty"`
	RemainingMs   uint64 `protobuf:"varint,3,opt,name=remaining_ms,json=remainingMs,proto3" json:"remaining_ms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *KeyTtlResponse) Reset() {
	*x = KeyTtlResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[126]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *KeyTtlResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*KeyTtlResponse) ProtoMessage() {}

func (x *KeyTtlResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[126]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use KeyTtlResponse.ProtoReflect.Descriptor instead.
func (*KeyTtlResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{126}
}

func (x *KeyTtlResponse) GetFound() bool {
	if x != nil {
		return x.Found
	}
	return false
}

func (x *KeyTtlResponse) GetHasExpiry() bool {
	if x != nil {
		return x.HasExpiry
	}
	return false
}

func (x *KeyTtlResponse) GetRemainingMs() uint64 {
	if x != nil {
		return x.RemainingMs
	}
	return 0
}

// One field of an index schema.
type IndexField struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The hash field it reads.
	Name string `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	// The name queries use; empty means the hash field's name.
	Alias    string         `protobuf:"bytes,2,opt,name=alias,proto3" json:"alias,omitempty"`
	Type     IndexFieldType `protobuf:"varint,3,opt,name=type,proto3,enum=rations.v1.IndexFieldType" json:"type,omitempty"`
	Sortable bool           `protobuf:"varint,4,opt,name=sortable,proto3" json:"sortable,omitempty"`
	// A sortable field sorts by its value as written, not lower-cased.
	Unf bool `protobuf:"varint,5,opt,name=unf,proto3" json:"unf,omitempty"`
	// Stored but not indexed.
	NoIndex bool `protobuf:"varint,6,opt,name=no_index,json=noIndex,proto3" json:"no_index,omitempty"`
	// The separator of a tag field, one byte; empty means ",".
	Separator string `protobuf:"bytes,7,opt,name=separator,proto3" json:"separator,omitempty"`
	// A tag field matches with case.
	CaseSensitive bool `protobuf:"varint,8,opt,name=case_sensitive,json=caseSensitive,proto3" json:"case_sensitive,omitempty"`
	IndexEmpty    bool `protobuf:"varint,9,opt,name=index_empty,json=indexEmpty,proto3" json:"index_empty,omitempty"`
	IndexMissing  bool `protobuf:"varint,10,opt,name=index_missing,json=indexMissing,proto3" json:"index_missing,omitempty"`
	// The words of a text field are not stemmed.
	NoStem bool `protobuf:"varint,11,opt,name=no_stem,json=noStem,proto3" json:"no_stem,omitempty"`
	// The weight of a text field in scores; absent means 1.
	Weight         *float64 `protobuf:"fixed64,12,opt,name=weight,proto3,oneof" json:"weight,omitempty"`
	WithSuffixTrie bool     `protobuf:"varint,13,opt,name=with_suffix_trie,json=withSuffixTrie,proto3" json:"with_suffix_trie,omitempty"`
	// The analyzer of a text field: a built-in one (`english`, `standard`, `keyword` or another
	// language, such as `spanish` or `chinese`) or one of the `analyzers` of the index. Absent: that of the
	// `language` of the index (`english` if it has none), or `standard` with `no_stem`; the two cannot be given
	// together. GetIndex shows it if it was given or came from a `language` other than english.
	Analyzer *string `protobuf:"bytes,14,opt,name=analyzer,proto3,oneof" json:"analyzer,omitempty"`
	// The languages of a text field, at most 64. Each is a version of the field: a text field of its
	// own that reads the hash field `name.code`. The hash field `name` is then not indexed.
	// `analyzer` and `no_stem` cannot be given with it. GetIndex leaves it empty and shows each
	// version as a field, with its `language`.
	Languages []*FieldLanguage `protobuf:"bytes,15,rep,name=languages,proto3" json:"languages,omitempty"`
	// Set by GetIndex only, on a version of a field with languages: its code. The `name` and the
	// `alias` of the version end in `.` and the code. INVALID_ARGUMENT in a request.
	Language      *string `protobuf:"bytes,16,opt,name=language,proto3,oneof" json:"language,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *IndexField) Reset() {
	*x = IndexField{}
	mi := &file_rations_v1_rations_proto_msgTypes[127]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *IndexField) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*IndexField) ProtoMessage() {}

func (x *IndexField) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[127]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use IndexField.ProtoReflect.Descriptor instead.
func (*IndexField) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{127}
}

func (x *IndexField) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *IndexField) GetAlias() string {
	if x != nil {
		return x.Alias
	}
	return ""
}

func (x *IndexField) GetType() IndexFieldType {
	if x != nil {
		return x.Type
	}
	return IndexFieldType_INDEX_FIELD_TYPE_UNSPECIFIED
}

func (x *IndexField) GetSortable() bool {
	if x != nil {
		return x.Sortable
	}
	return false
}

func (x *IndexField) GetUnf() bool {
	if x != nil {
		return x.Unf
	}
	return false
}

func (x *IndexField) GetNoIndex() bool {
	if x != nil {
		return x.NoIndex
	}
	return false
}

func (x *IndexField) GetSeparator() string {
	if x != nil {
		return x.Separator
	}
	return ""
}

func (x *IndexField) GetCaseSensitive() bool {
	if x != nil {
		return x.CaseSensitive
	}
	return false
}

func (x *IndexField) GetIndexEmpty() bool {
	if x != nil {
		return x.IndexEmpty
	}
	return false
}

func (x *IndexField) GetIndexMissing() bool {
	if x != nil {
		return x.IndexMissing
	}
	return false
}

func (x *IndexField) GetNoStem() bool {
	if x != nil {
		return x.NoStem
	}
	return false
}

func (x *IndexField) GetWeight() float64 {
	if x != nil && x.Weight != nil {
		return *x.Weight
	}
	return 0
}

func (x *IndexField) GetWithSuffixTrie() bool {
	if x != nil {
		return x.WithSuffixTrie
	}
	return false
}

func (x *IndexField) GetAnalyzer() string {
	if x != nil && x.Analyzer != nil {
		return *x.Analyzer
	}
	return ""
}

func (x *IndexField) GetLanguages() []*FieldLanguage {
	if x != nil {
		return x.Languages
	}
	return nil
}

func (x *IndexField) GetLanguage() string {
	if x != nil && x.Language != nil {
		return *x.Language
	}
	return ""
}

// A language of a text field, and the analyzer of the text in it.
type FieldLanguage struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Two or three lower-case letters, then parts of letters and digits after a `-` (`en`, `pt-br`).
	Code string `protobuf:"bytes,1,opt,name=code,proto3" json:"code,omitempty"`
	// A built-in analyzer or one of the `analyzers` of the index.
	Analyzer      string `protobuf:"bytes,2,opt,name=analyzer,proto3" json:"analyzer,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *FieldLanguage) Reset() {
	*x = FieldLanguage{}
	mi := &file_rations_v1_rations_proto_msgTypes[128]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *FieldLanguage) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*FieldLanguage) ProtoMessage() {}

func (x *FieldLanguage) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[128]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use FieldLanguage.ProtoReflect.Descriptor instead.
func (*FieldLanguage) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{128}
}

func (x *FieldLanguage) GetCode() string {
	if x != nil {
		return x.Code
	}
	return ""
}

func (x *FieldLanguage) GetAnalyzer() string {
	if x != nil {
		return x.Analyzer
	}
	return ""
}

// What cuts a text into terms, the first step of an analyzer.
type AnalyzerTokenizer struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// No kind is INVALID_ARGUMENT.
	//
	// Types that are valid to be assigned to Kind:
	//
	//	*AnalyzerTokenizer_Standard
	//	*AnalyzerTokenizer_Keyword
	//	*AnalyzerTokenizer_Ngram
	//	*AnalyzerTokenizer_EdgeNgram
	//	*AnalyzerTokenizer_RegexSplit
	//	*AnalyzerTokenizer_RegexCapture
	Kind          isAnalyzerTokenizer_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AnalyzerTokenizer) Reset() {
	*x = AnalyzerTokenizer{}
	mi := &file_rations_v1_rations_proto_msgTypes[129]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AnalyzerTokenizer) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AnalyzerTokenizer) ProtoMessage() {}

func (x *AnalyzerTokenizer) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[129]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AnalyzerTokenizer.ProtoReflect.Descriptor instead.
func (*AnalyzerTokenizer) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{129}
}

func (x *AnalyzerTokenizer) GetKind() isAnalyzerTokenizer_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *AnalyzerTokenizer) GetStandard() bool {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerTokenizer_Standard); ok {
			return x.Standard
		}
	}
	return false
}

func (x *AnalyzerTokenizer) GetKeyword() bool {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerTokenizer_Keyword); ok {
			return x.Keyword
		}
	}
	return false
}

func (x *AnalyzerTokenizer) GetNgram() *GramSizes {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerTokenizer_Ngram); ok {
			return x.Ngram
		}
	}
	return nil
}

func (x *AnalyzerTokenizer) GetEdgeNgram() *GramSizes {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerTokenizer_EdgeNgram); ok {
			return x.EdgeNgram
		}
	}
	return nil
}

func (x *AnalyzerTokenizer) GetRegexSplit() *RegexSplit {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerTokenizer_RegexSplit); ok {
			return x.RegexSplit
		}
	}
	return nil
}

func (x *AnalyzerTokenizer) GetRegexCapture() *RegexCapture {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerTokenizer_RegexCapture); ok {
			return x.RegexCapture
		}
	}
	return nil
}

type isAnalyzerTokenizer_Kind interface {
	isAnalyzerTokenizer_Kind()
}

type AnalyzerTokenizer_Standard struct {
	// Words, split at white space and punctuation; the value is ignored.
	Standard bool `protobuf:"varint,1,opt,name=standard,proto3,oneof"`
}

type AnalyzerTokenizer_Keyword struct {
	// The whole text is one term; the value is ignored.
	Keyword bool `protobuf:"varint,2,opt,name=keyword,proto3,oneof"`
}

type AnalyzerTokenizer_Ngram struct {
	// Every run of `min` to `max` characters inside each word.
	Ngram *GramSizes `protobuf:"bytes,3,opt,name=ngram,proto3,oneof"`
}

type AnalyzerTokenizer_EdgeNgram struct {
	// As `ngram`, but only the runs from the start of the word.
	EdgeNgram *GramSizes `protobuf:"bytes,4,opt,name=edge_ngram,json=edgeNgram,proto3,oneof"`
}

type AnalyzerTokenizer_RegexSplit struct {
	// The text between the matches of a pattern.
	RegexSplit *RegexSplit `protobuf:"bytes,5,opt,name=regex_split,json=regexSplit,proto3,oneof"`
}

type AnalyzerTokenizer_RegexCapture struct {
	// Each match of a group of a pattern.
	RegexCapture *RegexCapture `protobuf:"bytes,6,opt,name=regex_capture,json=regexCapture,proto3,oneof"`
}

func (*AnalyzerTokenizer_Standard) isAnalyzerTokenizer_Kind() {}

func (*AnalyzerTokenizer_Keyword) isAnalyzerTokenizer_Kind() {}

func (*AnalyzerTokenizer_Ngram) isAnalyzerTokenizer_Kind() {}

func (*AnalyzerTokenizer_EdgeNgram) isAnalyzerTokenizer_Kind() {}

func (*AnalyzerTokenizer_RegexSplit) isAnalyzerTokenizer_Kind() {}

func (*AnalyzerTokenizer_RegexCapture) isAnalyzerTokenizer_Kind() {}

// The sizes of the grams of a word, in characters: 1 <= min <= max <= 15.
type GramSizes struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Min           uint32                 `protobuf:"varint,1,opt,name=min,proto3" json:"min,omitempty"`
	Max           uint32                 `protobuf:"varint,2,opt,name=max,proto3" json:"max,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GramSizes) Reset() {
	*x = GramSizes{}
	mi := &file_rations_v1_rations_proto_msgTypes[130]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GramSizes) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GramSizes) ProtoMessage() {}

func (x *GramSizes) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[130]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GramSizes.ProtoReflect.Descriptor instead.
func (*GramSizes) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{130}
}

func (x *GramSizes) GetMin() uint32 {
	if x != nil {
		return x.Min
	}
	return 0
}

func (x *GramSizes) GetMax() uint32 {
	if x != nil {
		return x.Max
	}
	return 0
}

// A pattern has the syntax of the Rust `regex` crate and at most 1000 bytes, and may not match
// the empty string. Finding all its matches takes at worst time quadratic in the length of the text
// (`a[^b]*b|a` on many `a`), and nothing limits it: keep patterns simple where values are long.
type RegexSplit struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Its matches separate the terms.
	Pattern       string `protobuf:"bytes,1,opt,name=pattern,proto3" json:"pattern,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RegexSplit) Reset() {
	*x = RegexSplit{}
	mi := &file_rations_v1_rations_proto_msgTypes[131]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RegexSplit) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RegexSplit) ProtoMessage() {}

func (x *RegexSplit) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[131]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RegexSplit.ProtoReflect.Descriptor instead.
func (*RegexSplit) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{131}
}

func (x *RegexSplit) GetPattern() string {
	if x != nil {
		return x.Pattern
	}
	return ""
}

type RegexCapture struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// As in RegexSplit, with the same worst-case time.
	Pattern string `protobuf:"bytes,1,opt,name=pattern,proto3" json:"pattern,omitempty"`
	// The group whose text is the term; 0 is the whole match.
	Group         uint32 `protobuf:"varint,2,opt,name=group,proto3" json:"group,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *RegexCapture) Reset() {
	*x = RegexCapture{}
	mi := &file_rations_v1_rations_proto_msgTypes[132]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *RegexCapture) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*RegexCapture) ProtoMessage() {}

func (x *RegexCapture) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[132]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use RegexCapture.ProtoReflect.Descriptor instead.
func (*RegexCapture) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{132}
}

func (x *RegexCapture) GetPattern() string {
	if x != nil {
		return x.Pattern
	}
	return ""
}

func (x *RegexCapture) GetGroup() uint32 {
	if x != nil {
		return x.Group
	}
	return 0
}

// What an analyzer does with a text: it cuts it into terms and runs the filters on them.
type AnalyzerDefinition struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Needed.
	Tokenizer *AnalyzerTokenizer `protobuf:"bytes,1,opt,name=tokenizer,proto3" json:"tokenizer,omitempty"`
	// They run in this order; at most 16.
	Filters       []AnalyzerFilter `protobuf:"varint,2,rep,packed,name=filters,proto3,enum=rations.v1.AnalyzerFilter" json:"filters,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AnalyzerDefinition) Reset() {
	*x = AnalyzerDefinition{}
	mi := &file_rations_v1_rations_proto_msgTypes[133]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AnalyzerDefinition) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AnalyzerDefinition) ProtoMessage() {}

func (x *AnalyzerDefinition) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[133]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AnalyzerDefinition.ProtoReflect.Descriptor instead.
func (*AnalyzerDefinition) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{133}
}

func (x *AnalyzerDefinition) GetTokenizer() *AnalyzerTokenizer {
	if x != nil {
		return x.Tokenizer
	}
	return nil
}

func (x *AnalyzerDefinition) GetFilters() []AnalyzerFilter {
	if x != nil {
		return x.Filters
	}
	return nil
}

// A custom analyzer of an index.
type NamedAnalyzer struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The name its text fields use; not that of a built-in analyzer, and not used twice.
	Name          string              `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Definition    *AnalyzerDefinition `protobuf:"bytes,2,opt,name=definition,proto3" json:"definition,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *NamedAnalyzer) Reset() {
	*x = NamedAnalyzer{}
	mi := &file_rations_v1_rations_proto_msgTypes[134]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *NamedAnalyzer) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*NamedAnalyzer) ProtoMessage() {}

func (x *NamedAnalyzer) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[134]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use NamedAnalyzer.ProtoReflect.Descriptor instead.
func (*NamedAnalyzer) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{134}
}

func (x *NamedAnalyzer) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *NamedAnalyzer) GetDefinition() *AnalyzerDefinition {
	if x != nil {
		return x.Definition
	}
	return nil
}

// Which analyzer a call uses.
type AnalyzerRef struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// No kind is INVALID_ARGUMENT.
	//
	// Types that are valid to be assigned to Kind:
	//
	//	*AnalyzerRef_Builtin
	//	*AnalyzerRef_Index
	//	*AnalyzerRef_Inline
	Kind          isAnalyzerRef_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AnalyzerRef) Reset() {
	*x = AnalyzerRef{}
	mi := &file_rations_v1_rations_proto_msgTypes[135]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AnalyzerRef) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AnalyzerRef) ProtoMessage() {}

func (x *AnalyzerRef) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[135]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AnalyzerRef.ProtoReflect.Descriptor instead.
func (*AnalyzerRef) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{135}
}

func (x *AnalyzerRef) GetKind() isAnalyzerRef_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *AnalyzerRef) GetBuiltin() string {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerRef_Builtin); ok {
			return x.Builtin
		}
	}
	return ""
}

func (x *AnalyzerRef) GetIndex() *IndexAnalyzer {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerRef_Index); ok {
			return x.Index
		}
	}
	return nil
}

func (x *AnalyzerRef) GetInline() *AnalyzerDefinition {
	if x != nil {
		if x, ok := x.Kind.(*AnalyzerRef_Inline); ok {
			return x.Inline
		}
	}
	return nil
}

type isAnalyzerRef_Kind interface {
	isAnalyzerRef_Kind()
}

type AnalyzerRef_Builtin struct {
	// A built-in analyzer by its name: `english`, `standard`, `keyword` or another language, such
	// as `spanish` or `chinese`.
	Builtin string `protobuf:"bytes,1,opt,name=builtin,proto3,oneof"`
}

type AnalyzerRef_Index struct {
	Index *IndexAnalyzer `protobuf:"bytes,2,opt,name=index,proto3,oneof"`
}

type AnalyzerRef_Inline struct {
	// A definition given in place; no index needs to have it.
	Inline *AnalyzerDefinition `protobuf:"bytes,3,opt,name=inline,proto3,oneof"`
}

func (*AnalyzerRef_Builtin) isAnalyzerRef_Kind() {}

func (*AnalyzerRef_Index) isAnalyzerRef_Kind() {}

func (*AnalyzerRef_Inline) isAnalyzerRef_Kind() {}

// An analyzer by the name that the text fields of an index use: a custom analyzer of the index or
// a built-in one.
type IndexAnalyzer struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// An index name or an alias. An index that does not exist is NOT_FOUND.
	Index         string `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	Name          string `protobuf:"bytes,2,opt,name=name,proto3" json:"name,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *IndexAnalyzer) Reset() {
	*x = IndexAnalyzer{}
	mi := &file_rations_v1_rations_proto_msgTypes[136]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *IndexAnalyzer) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*IndexAnalyzer) ProtoMessage() {}

func (x *IndexAnalyzer) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[136]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use IndexAnalyzer.ProtoReflect.Descriptor instead.
func (*IndexAnalyzer) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{136}
}

func (x *IndexAnalyzer) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *IndexAnalyzer) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

type AnalyzeRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Needed.
	Analyzer *AnalyzerRef `protobuf:"bytes,1,opt,name=analyzer,proto3" json:"analyzer,omitempty"`
	// At most 64 KiB.
	Text          []byte `protobuf:"bytes,2,opt,name=text,proto3" json:"text,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AnalyzeRequest) Reset() {
	*x = AnalyzeRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[137]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AnalyzeRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AnalyzeRequest) ProtoMessage() {}

func (x *AnalyzeRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[137]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AnalyzeRequest.ProtoReflect.Descriptor instead.
func (*AnalyzeRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{137}
}

func (x *AnalyzeRequest) GetAnalyzer() *AnalyzerRef {
	if x != nil {
		return x.Analyzer
	}
	return nil
}

func (x *AnalyzeRequest) GetText() []byte {
	if x != nil {
		return x.Text
	}
	return nil
}

type AnalyzeResponse struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// In the order they stand in the text.
	Terms         []*AnalyzerTerm `protobuf:"bytes,1,rep,name=terms,proto3" json:"terms,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AnalyzeResponse) Reset() {
	*x = AnalyzeResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[138]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AnalyzeResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AnalyzeResponse) ProtoMessage() {}

func (x *AnalyzeResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[138]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AnalyzeResponse.ProtoReflect.Descriptor instead.
func (*AnalyzeResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{138}
}

func (x *AnalyzeResponse) GetTerms() []*AnalyzerTerm {
	if x != nil {
		return x.Terms
	}
	return nil
}

type AnalyzerTerm struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The term as an index stores it: a word, a gram, a `+stem` or the whole value.
	Text []byte `protobuf:"bytes,1,opt,name=text,proto3" json:"text,omitempty"`
	// Which of the words that are kept it comes from, counted from 0. The grams and the stem of a
	// word have the position and the range of the word.
	Position uint32 `protobuf:"varint,2,opt,name=position,proto3" json:"position,omitempty"`
	// Where its word starts in the text and where it ends (after its last byte), in bytes.
	Start         uint64 `protobuf:"varint,3,opt,name=start,proto3" json:"start,omitempty"`
	End           uint64 `protobuf:"varint,4,opt,name=end,proto3" json:"end,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AnalyzerTerm) Reset() {
	*x = AnalyzerTerm{}
	mi := &file_rations_v1_rations_proto_msgTypes[139]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AnalyzerTerm) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AnalyzerTerm) ProtoMessage() {}

func (x *AnalyzerTerm) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[139]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AnalyzerTerm.ProtoReflect.Descriptor instead.
func (*AnalyzerTerm) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{139}
}

func (x *AnalyzerTerm) GetText() []byte {
	if x != nil {
		return x.Text
	}
	return nil
}

func (x *AnalyzerTerm) GetPosition() uint32 {
	if x != nil {
		return x.Position
	}
	return 0
}

func (x *AnalyzerTerm) GetStart() uint64 {
	if x != nil {
		return x.Start
	}
	return 0
}

func (x *AnalyzerTerm) GetEnd() uint64 {
	if x != nil {
		return x.End
	}
	return 0
}

type CreateIndexRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Name  string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	// The key prefixes whose hashes it holds; empty means every hash.
	Prefixes []string `protobuf:"bytes,2,rep,name=prefixes,proto3" json:"prefixes,omitempty"`
	// A filter expression (`@price > 10`); empty means no filter.
	Filter string `protobuf:"bytes,3,opt,name=filter,proto3" json:"filter,omitempty"`
	// The default score of a document, from 0 to 1; absent means 1.
	DefaultScore *float64 `protobuf:"fixed64,4,opt,name=default_score,json=defaultScore,proto3,oneof" json:"default_score,omitempty"`
	// The language of the index: the built-in analyzer, such as `spanish`, of each text field that has no
	// `analyzer`, `no_stem` or `languages`, also of a field that is added later. Empty means english. Any case is
	// read; `standard`, `keyword` and a custom analyzer are refused. Use another language than english only when
	// every pod runs a version that knows this: an older pod cannot read the index.
	Language       string               `protobuf:"bytes,5,opt,name=language,proto3" json:"language,omitempty"`
	StorageOptions []IndexStorageOption `protobuf:"varint,6,rep,packed,name=storage_options,json=storageOptions,proto3,enum=rations.v1.IndexStorageOption" json:"storage_options,omitempty"`
	Fields         []*IndexField        `protobuf:"bytes,7,rep,name=fields,proto3" json:"fields,omitempty"`
	// The custom analyzers, which the text fields name; at most 64.
	Analyzers []*NamedAnalyzer `protobuf:"bytes,8,rep,name=analyzers,proto3" json:"analyzers,omitempty"`
	// Where several indexes can answer a call with a `key_prefix`, the one with the highest priority
	// does. It cannot be changed later.
	Priority      int32 `protobuf:"varint,9,opt,name=priority,proto3" json:"priority,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CreateIndexRequest) Reset() {
	*x = CreateIndexRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[140]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CreateIndexRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CreateIndexRequest) ProtoMessage() {}

func (x *CreateIndexRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[140]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CreateIndexRequest.ProtoReflect.Descriptor instead.
func (*CreateIndexRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{140}
}

func (x *CreateIndexRequest) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *CreateIndexRequest) GetPrefixes() []string {
	if x != nil {
		return x.Prefixes
	}
	return nil
}

func (x *CreateIndexRequest) GetFilter() string {
	if x != nil {
		return x.Filter
	}
	return ""
}

func (x *CreateIndexRequest) GetDefaultScore() float64 {
	if x != nil && x.DefaultScore != nil {
		return *x.DefaultScore
	}
	return 0
}

func (x *CreateIndexRequest) GetLanguage() string {
	if x != nil {
		return x.Language
	}
	return ""
}

func (x *CreateIndexRequest) GetStorageOptions() []IndexStorageOption {
	if x != nil {
		return x.StorageOptions
	}
	return nil
}

func (x *CreateIndexRequest) GetFields() []*IndexField {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *CreateIndexRequest) GetAnalyzers() []*NamedAnalyzer {
	if x != nil {
		return x.Analyzers
	}
	return nil
}

func (x *CreateIndexRequest) GetPriority() int32 {
	if x != nil {
		return x.Priority
	}
	return 0
}

type CreateIndexResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CreateIndexResponse) Reset() {
	*x = CreateIndexResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[141]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CreateIndexResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CreateIndexResponse) ProtoMessage() {}

func (x *CreateIndexResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[141]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CreateIndexResponse.ProtoReflect.Descriptor instead.
func (*CreateIndexResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{141}
}

type AlterIndexRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Name  string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	// The fields to add; the index is rebuilt over the hashes it holds.
	AddFields     []*IndexField `protobuf:"bytes,2,rep,name=add_fields,json=addFields,proto3" json:"add_fields,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AlterIndexRequest) Reset() {
	*x = AlterIndexRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[142]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AlterIndexRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AlterIndexRequest) ProtoMessage() {}

func (x *AlterIndexRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[142]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AlterIndexRequest.ProtoReflect.Descriptor instead.
func (*AlterIndexRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{142}
}

func (x *AlterIndexRequest) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *AlterIndexRequest) GetAddFields() []*IndexField {
	if x != nil {
		return x.AddFields
	}
	return nil
}

type AlterIndexResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AlterIndexResponse) Reset() {
	*x = AlterIndexResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[143]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AlterIndexResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AlterIndexResponse) ProtoMessage() {}

func (x *AlterIndexResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[143]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AlterIndexResponse.ProtoReflect.Descriptor instead.
func (*AlterIndexResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{143}
}

type SetSynonymGroupRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Index         string                 `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	Group         string                 `protobuf:"bytes,2,opt,name=group,proto3" json:"group,omitempty"`
	Words         []string               `protobuf:"bytes,3,rep,name=words,proto3" json:"words,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SetSynonymGroupRequest) Reset() {
	*x = SetSynonymGroupRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[144]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SetSynonymGroupRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SetSynonymGroupRequest) ProtoMessage() {}

func (x *SetSynonymGroupRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[144]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SetSynonymGroupRequest.ProtoReflect.Descriptor instead.
func (*SetSynonymGroupRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{144}
}

func (x *SetSynonymGroupRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *SetSynonymGroupRequest) GetGroup() string {
	if x != nil {
		return x.Group
	}
	return ""
}

func (x *SetSynonymGroupRequest) GetWords() []string {
	if x != nil {
		return x.Words
	}
	return nil
}

type SetSynonymGroupResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SetSynonymGroupResponse) Reset() {
	*x = SetSynonymGroupResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[145]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SetSynonymGroupResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SetSynonymGroupResponse) ProtoMessage() {}

func (x *SetSynonymGroupResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[145]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SetSynonymGroupResponse.ProtoReflect.Descriptor instead.
func (*SetSynonymGroupResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{145}
}

type DeleteSynonymGroupRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Index         string                 `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	Group         string                 `protobuf:"bytes,2,opt,name=group,proto3" json:"group,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteSynonymGroupRequest) Reset() {
	*x = DeleteSynonymGroupRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[146]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteSynonymGroupRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteSynonymGroupRequest) ProtoMessage() {}

func (x *DeleteSynonymGroupRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[146]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteSynonymGroupRequest.ProtoReflect.Descriptor instead.
func (*DeleteSynonymGroupRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{146}
}

func (x *DeleteSynonymGroupRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *DeleteSynonymGroupRequest) GetGroup() string {
	if x != nil {
		return x.Group
	}
	return ""
}

type DeleteSynonymGroupResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DeleteSynonymGroupResponse) Reset() {
	*x = DeleteSynonymGroupResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[147]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DeleteSynonymGroupResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DeleteSynonymGroupResponse) ProtoMessage() {}

func (x *DeleteSynonymGroupResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[147]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DeleteSynonymGroupResponse.ProtoReflect.Descriptor instead.
func (*DeleteSynonymGroupResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{147}
}

type SynonymGroupsRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Index         string                 `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SynonymGroupsRequest) Reset() {
	*x = SynonymGroupsRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[148]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SynonymGroupsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SynonymGroupsRequest) ProtoMessage() {}

func (x *SynonymGroupsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[148]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SynonymGroupsRequest.ProtoReflect.Descriptor instead.
func (*SynonymGroupsRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{148}
}

func (x *SynonymGroupsRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

type SynonymGroup struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Words         []string               `protobuf:"bytes,2,rep,name=words,proto3" json:"words,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SynonymGroup) Reset() {
	*x = SynonymGroup{}
	mi := &file_rations_v1_rations_proto_msgTypes[149]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SynonymGroup) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SynonymGroup) ProtoMessage() {}

func (x *SynonymGroup) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[149]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SynonymGroup.ProtoReflect.Descriptor instead.
func (*SynonymGroup) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{149}
}

func (x *SynonymGroup) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *SynonymGroup) GetWords() []string {
	if x != nil {
		return x.Words
	}
	return nil
}

type SynonymGroupsResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Groups        []*SynonymGroup        `protobuf:"bytes,1,rep,name=groups,proto3" json:"groups,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SynonymGroupsResponse) Reset() {
	*x = SynonymGroupsResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[150]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SynonymGroupsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SynonymGroupsResponse) ProtoMessage() {}

func (x *SynonymGroupsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[150]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SynonymGroupsResponse.ProtoReflect.Descriptor instead.
func (*SynonymGroupsResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{150}
}

func (x *SynonymGroupsResponse) GetGroups() []*SynonymGroup {
	if x != nil {
		return x.Groups
	}
	return nil
}

type DropIndexRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Name  string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	// Delete the hashes too.
	DeleteDocuments bool `protobuf:"varint,2,opt,name=delete_documents,json=deleteDocuments,proto3" json:"delete_documents,omitempty"`
	unknownFields   protoimpl.UnknownFields
	sizeCache       protoimpl.SizeCache
}

func (x *DropIndexRequest) Reset() {
	*x = DropIndexRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[151]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DropIndexRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DropIndexRequest) ProtoMessage() {}

func (x *DropIndexRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[151]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DropIndexRequest.ProtoReflect.Descriptor instead.
func (*DropIndexRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{151}
}

func (x *DropIndexRequest) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *DropIndexRequest) GetDeleteDocuments() bool {
	if x != nil {
		return x.DeleteDocuments
	}
	return false
}

type DropIndexResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *DropIndexResponse) Reset() {
	*x = DropIndexResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[152]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *DropIndexResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*DropIndexResponse) ProtoMessage() {}

func (x *DropIndexResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[152]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use DropIndexResponse.ProtoReflect.Descriptor instead.
func (*DropIndexResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{152}
}

type ListIndexesRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListIndexesRequest) Reset() {
	*x = ListIndexesRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[153]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListIndexesRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListIndexesRequest) ProtoMessage() {}

func (x *ListIndexesRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[153]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListIndexesRequest.ProtoReflect.Descriptor instead.
func (*ListIndexesRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{153}
}

type ListIndexesResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Names         []string               `protobuf:"bytes,1,rep,name=names,proto3" json:"names,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ListIndexesResponse) Reset() {
	*x = ListIndexesResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[154]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ListIndexesResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ListIndexesResponse) ProtoMessage() {}

func (x *ListIndexesResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[154]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ListIndexesResponse.ProtoReflect.Descriptor instead.
func (*ListIndexesResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{154}
}

func (x *ListIndexesResponse) GetNames() []string {
	if x != nil {
		return x.Names
	}
	return nil
}

type GetIndexRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Name          string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetIndexRequest) Reset() {
	*x = GetIndexRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[155]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetIndexRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetIndexRequest) ProtoMessage() {}

func (x *GetIndexRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[155]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetIndexRequest.ProtoReflect.Descriptor instead.
func (*GetIndexRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{155}
}

func (x *GetIndexRequest) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

type GetIndexResponse struct {
	state          protoimpl.MessageState `protogen:"open.v1"`
	Name           string                 `protobuf:"bytes,1,opt,name=name,proto3" json:"name,omitempty"`
	Prefixes       []string               `protobuf:"bytes,2,rep,name=prefixes,proto3" json:"prefixes,omitempty"`
	Filter         string                 `protobuf:"bytes,3,opt,name=filter,proto3" json:"filter,omitempty"`
	DefaultScore   float64                `protobuf:"fixed64,4,opt,name=default_score,json=defaultScore,proto3" json:"default_score,omitempty"`
	StorageOptions []IndexStorageOption   `protobuf:"varint,5,rep,packed,name=storage_options,json=storageOptions,proto3,enum=rations.v1.IndexStorageOption" json:"storage_options,omitempty"`
	Fields         []*IndexField          `protobuf:"bytes,6,rep,name=fields,proto3" json:"fields,omitempty"`
	// How many hashes the index holds, over every partition.
	NumDocs uint64 `protobuf:"varint,7,opt,name=num_docs,json=numDocs,proto3" json:"num_docs,omitempty"`
	// The custom analyzers, in the order they were given.
	Analyzers []*NamedAnalyzer `protobuf:"bytes,8,rep,name=analyzers,proto3" json:"analyzers,omitempty"`
	// About how many bytes of memory the index takes, estimated from a sample and summed over the
	// partitions, one copy of each (replicas are not counted). They can be too low if a few
	// values among many small ones are very large. Both are 0 when unknown: while a partition runs
	// a version that does not tell, or cannot be asked.
	//
	// The index's own copy of its records: the keys, the values and what finds them.
	DataBytes uint64 `protobuf:"varint,9,opt,name=data_bytes,json=dataBytes,proto3" json:"data_bytes,omitempty"`
	// What only searches use: record sets, words, tags and number ranges.
	IndexBytes uint64 `protobuf:"varint,10,opt,name=index_bytes,json=indexBytes,proto3" json:"index_bytes,omitempty"`
	// The priority the index was created with, 0 without one.
	Priority      int32 `protobuf:"varint,11,opt,name=priority,proto3" json:"priority,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *GetIndexResponse) Reset() {
	*x = GetIndexResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[156]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *GetIndexResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*GetIndexResponse) ProtoMessage() {}

func (x *GetIndexResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[156]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use GetIndexResponse.ProtoReflect.Descriptor instead.
func (*GetIndexResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{156}
}

func (x *GetIndexResponse) GetName() string {
	if x != nil {
		return x.Name
	}
	return ""
}

func (x *GetIndexResponse) GetPrefixes() []string {
	if x != nil {
		return x.Prefixes
	}
	return nil
}

func (x *GetIndexResponse) GetFilter() string {
	if x != nil {
		return x.Filter
	}
	return ""
}

func (x *GetIndexResponse) GetDefaultScore() float64 {
	if x != nil {
		return x.DefaultScore
	}
	return 0
}

func (x *GetIndexResponse) GetStorageOptions() []IndexStorageOption {
	if x != nil {
		return x.StorageOptions
	}
	return nil
}

func (x *GetIndexResponse) GetFields() []*IndexField {
	if x != nil {
		return x.Fields
	}
	return nil
}

func (x *GetIndexResponse) GetNumDocs() uint64 {
	if x != nil {
		return x.NumDocs
	}
	return 0
}

func (x *GetIndexResponse) GetAnalyzers() []*NamedAnalyzer {
	if x != nil {
		return x.Analyzers
	}
	return nil
}

func (x *GetIndexResponse) GetDataBytes() uint64 {
	if x != nil {
		return x.DataBytes
	}
	return 0
}

func (x *GetIndexResponse) GetIndexBytes() uint64 {
	if x != nil {
		return x.IndexBytes
	}
	return 0
}

func (x *GetIndexResponse) GetPriority() int32 {
	if x != nil {
		return x.Priority
	}
	return 0
}

type AliasRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Alias         string                 `protobuf:"bytes,1,opt,name=alias,proto3" json:"alias,omitempty"`
	Index         string                 `protobuf:"bytes,2,opt,name=index,proto3" json:"index,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AliasRequest) Reset() {
	*x = AliasRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[157]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AliasRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AliasRequest) ProtoMessage() {}

func (x *AliasRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[157]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AliasRequest.ProtoReflect.Descriptor instead.
func (*AliasRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{157}
}

func (x *AliasRequest) GetAlias() string {
	if x != nil {
		return x.Alias
	}
	return ""
}

func (x *AliasRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

type AliasResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AliasResponse) Reset() {
	*x = AliasResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[158]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AliasResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AliasResponse) ProtoMessage() {}

func (x *AliasResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[158]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AliasResponse.ProtoReflect.Descriptor instead.
func (*AliasResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{158}
}

type TagValuesRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Index         string                 `protobuf:"bytes,1,opt,name=index,proto3" json:"index,omitempty"`
	Field         string                 `protobuf:"bytes,2,opt,name=field,proto3" json:"field,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TagValuesRequest) Reset() {
	*x = TagValuesRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[159]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TagValuesRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TagValuesRequest) ProtoMessage() {}

func (x *TagValuesRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[159]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use TagValuesRequest.ProtoReflect.Descriptor instead.
func (*TagValuesRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{159}
}

func (x *TagValuesRequest) GetIndex() string {
	if x != nil {
		return x.Index
	}
	return ""
}

func (x *TagValuesRequest) GetField() string {
	if x != nil {
		return x.Field
	}
	return ""
}

type TagValuesResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Values        [][]byte               `protobuf:"bytes,1,rep,name=values,proto3" json:"values,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *TagValuesResponse) Reset() {
	*x = TagValuesResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[160]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *TagValuesResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*TagValuesResponse) ProtoMessage() {}

func (x *TagValuesResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[160]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use TagValuesResponse.ProtoReflect.Descriptor instead.
func (*TagValuesResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{160}
}

func (x *TagValuesResponse) GetValues() [][]byte {
	if x != nil {
		return x.Values
	}
	return nil
}

// Between pods only: the forwarded operation, its name and arguments as words.
type ForwardRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Args          [][]byte               `protobuf:"bytes,1,rep,name=args,proto3" json:"args,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ForwardRequest) Reset() {
	*x = ForwardRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[161]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ForwardRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ForwardRequest) ProtoMessage() {}

func (x *ForwardRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[161]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ForwardRequest.ProtoReflect.Descriptor instead.
func (*ForwardRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{161}
}

func (x *ForwardRequest) GetArgs() [][]byte {
	if x != nil {
		return x.Args
	}
	return nil
}

// Between pods only: the reply to a forwarded operation.
type ForwardReply struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Kind:
	//
	//	*ForwardReply_Simple
	//	*ForwardReply_Error
	//	*ForwardReply_Integer
	//	*ForwardReply_Bulk
	//	*ForwardReply_Null
	//	*ForwardReply_Array
	//	*ForwardReply_Map
	Kind          isForwardReply_Kind `protobuf_oneof:"kind"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ForwardReply) Reset() {
	*x = ForwardReply{}
	mi := &file_rations_v1_rations_proto_msgTypes[162]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ForwardReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ForwardReply) ProtoMessage() {}

func (x *ForwardReply) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[162]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ForwardReply.ProtoReflect.Descriptor instead.
func (*ForwardReply) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{162}
}

func (x *ForwardReply) GetKind() isForwardReply_Kind {
	if x != nil {
		return x.Kind
	}
	return nil
}

func (x *ForwardReply) GetSimple() string {
	if x != nil {
		if x, ok := x.Kind.(*ForwardReply_Simple); ok {
			return x.Simple
		}
	}
	return ""
}

func (x *ForwardReply) GetError() []byte {
	if x != nil {
		if x, ok := x.Kind.(*ForwardReply_Error); ok {
			return x.Error
		}
	}
	return nil
}

func (x *ForwardReply) GetInteger() int64 {
	if x != nil {
		if x, ok := x.Kind.(*ForwardReply_Integer); ok {
			return x.Integer
		}
	}
	return 0
}

func (x *ForwardReply) GetBulk() []byte {
	if x != nil {
		if x, ok := x.Kind.(*ForwardReply_Bulk); ok {
			return x.Bulk
		}
	}
	return nil
}

func (x *ForwardReply) GetNull() bool {
	if x != nil {
		if x, ok := x.Kind.(*ForwardReply_Null); ok {
			return x.Null
		}
	}
	return false
}

func (x *ForwardReply) GetArray() *ForwardReplies {
	if x != nil {
		if x, ok := x.Kind.(*ForwardReply_Array); ok {
			return x.Array
		}
	}
	return nil
}

func (x *ForwardReply) GetMap() *ForwardReplies {
	if x != nil {
		if x, ok := x.Kind.(*ForwardReply_Map); ok {
			return x.Map
		}
	}
	return nil
}

type isForwardReply_Kind interface {
	isForwardReply_Kind()
}

type ForwardReply_Simple struct {
	Simple string `protobuf:"bytes,1,opt,name=simple,proto3,oneof"`
}

type ForwardReply_Error struct {
	Error []byte `protobuf:"bytes,2,opt,name=error,proto3,oneof"`
}

type ForwardReply_Integer struct {
	Integer int64 `protobuf:"varint,3,opt,name=integer,proto3,oneof"`
}

type ForwardReply_Bulk struct {
	Bulk []byte `protobuf:"bytes,4,opt,name=bulk,proto3,oneof"`
}

type ForwardReply_Null struct {
	Null bool `protobuf:"varint,5,opt,name=null,proto3,oneof"`
}

type ForwardReply_Array struct {
	Array *ForwardReplies `protobuf:"bytes,6,opt,name=array,proto3,oneof"`
}

type ForwardReply_Map struct {
	// Keys and values alternating.
	Map *ForwardReplies `protobuf:"bytes,7,opt,name=map,proto3,oneof"`
}

func (*ForwardReply_Simple) isForwardReply_Kind() {}

func (*ForwardReply_Error) isForwardReply_Kind() {}

func (*ForwardReply_Integer) isForwardReply_Kind() {}

func (*ForwardReply_Bulk) isForwardReply_Kind() {}

func (*ForwardReply_Null) isForwardReply_Kind() {}

func (*ForwardReply_Array) isForwardReply_Kind() {}

func (*ForwardReply_Map) isForwardReply_Kind() {}

// Between pods only: the items of an array or a map in a `ForwardReply`.
type ForwardReplies struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Items         []*ForwardReply        `protobuf:"bytes,1,rep,name=items,proto3" json:"items,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ForwardReplies) Reset() {
	*x = ForwardReplies{}
	mi := &file_rations_v1_rations_proto_msgTypes[163]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ForwardReplies) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ForwardReplies) ProtoMessage() {}

func (x *ForwardReplies) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[163]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ForwardReplies.ProtoReflect.Descriptor instead.
func (*ForwardReplies) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{163}
}

func (x *ForwardReplies) GetItems() []*ForwardReply {
	if x != nil {
		return x.Items
	}
	return nil
}

type PartsRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Query *QueryRequest          `protobuf:"bytes,1,opt,name=query,proto3" json:"query,omitempty"`
	// Make the part of a count: only the collection, the filter and the read preference of
	// `query` are used.
	CountOnly     bool `protobuf:"varint,2,opt,name=count_only,json=countOnly,proto3" json:"count_only,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PartsRequest) Reset() {
	*x = PartsRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[164]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PartsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PartsRequest) ProtoMessage() {}

func (x *PartsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[164]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PartsRequest.ProtoReflect.Descriptor instead.
func (*PartsRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{164}
}

func (x *PartsRequest) GetQuery() *QueryRequest {
	if x != nil {
		return x.Query
	}
	return nil
}

func (x *PartsRequest) GetCountOnly() bool {
	if x != nil {
		return x.CountOnly
	}
	return false
}

type PartsResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Parts         []byte                 `protobuf:"bytes,1,opt,name=parts,proto3" json:"parts,omitempty"`
	Generations   []*PartitionGeneration `protobuf:"bytes,2,rep,name=generations,proto3" json:"generations,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *PartsResponse) Reset() {
	*x = PartsResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[165]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PartsResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PartsResponse) ProtoMessage() {}

func (x *PartsResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[165]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PartsResponse.ProtoReflect.Descriptor instead.
func (*PartsResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{165}
}

func (x *PartsResponse) GetParts() []byte {
	if x != nil {
		return x.Parts
	}
	return nil
}

func (x *PartsResponse) GetGenerations() []*PartitionGeneration {
	if x != nil {
		return x.Generations
	}
	return nil
}

type ReplicaStatus struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Node  string                 `protobuf:"bytes,1,opt,name=node,proto3" json:"node,omitempty"`
	// The last LSN the replica reported as applied.
	Lsn uint64 `protobuf:"varint,2,opt,name=lsn,proto3" json:"lsn,omitempty"`
	// For how long the master has had entries this replica has not applied; 0 if none.
	LagMs uint64 `protobuf:"varint,3,opt,name=lag_ms,json=lagMs,proto3" json:"lag_ms,omitempty"`
	// True while the replica has applied everything up to at most replica_lag_max behind
	// the master and has reported within that time. ALL writes wait for in-sync replicas.
	InSync bool `protobuf:"varint,4,opt,name=in_sync,json=inSync,proto3" json:"in_sync,omitempty"`
	// The replica's memory in bytes as it last reported it: live data, resident memory of the
	// process, and the limit. See the fields of the same names in PartitionStatus; 0 means unknown.
	MemoryUsedBytes    uint64 `protobuf:"varint,5,opt,name=memory_used_bytes,json=memoryUsedBytes,proto3" json:"memory_used_bytes,omitempty"`
	MemoryProcessBytes uint64 `protobuf:"varint,6,opt,name=memory_process_bytes,json=memoryProcessBytes,proto3" json:"memory_process_bytes,omitempty"`
	MemoryLimitBytes   uint64 `protobuf:"varint,7,opt,name=memory_limit_bytes,json=memoryLimitBytes,proto3" json:"memory_limit_bytes,omitempty"`
	// The replica's local snapshots as it last reported them. See the fields of the same names in
	// PartitionStatus.
	LastSnapshotUnixMs uint64 `protobuf:"varint,8,opt,name=last_snapshot_unix_ms,json=lastSnapshotUnixMs,proto3" json:"last_snapshot_unix_ms,omitempty"`
	LastSnapshotError  string `protobuf:"bytes,9,opt,name=last_snapshot_error,json=lastSnapshotError,proto3" json:"last_snapshot_error,omitempty"`
	unknownFields      protoimpl.UnknownFields
	sizeCache          protoimpl.SizeCache
}

func (x *ReplicaStatus) Reset() {
	*x = ReplicaStatus{}
	mi := &file_rations_v1_rations_proto_msgTypes[166]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReplicaStatus) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReplicaStatus) ProtoMessage() {}

func (x *ReplicaStatus) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[166]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReplicaStatus.ProtoReflect.Descriptor instead.
func (*ReplicaStatus) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{166}
}

func (x *ReplicaStatus) GetNode() string {
	if x != nil {
		return x.Node
	}
	return ""
}

func (x *ReplicaStatus) GetLsn() uint64 {
	if x != nil {
		return x.Lsn
	}
	return 0
}

func (x *ReplicaStatus) GetLagMs() uint64 {
	if x != nil {
		return x.LagMs
	}
	return 0
}

func (x *ReplicaStatus) GetInSync() bool {
	if x != nil {
		return x.InSync
	}
	return false
}

func (x *ReplicaStatus) GetMemoryUsedBytes() uint64 {
	if x != nil {
		return x.MemoryUsedBytes
	}
	return 0
}

func (x *ReplicaStatus) GetMemoryProcessBytes() uint64 {
	if x != nil {
		return x.MemoryProcessBytes
	}
	return 0
}

func (x *ReplicaStatus) GetMemoryLimitBytes() uint64 {
	if x != nil {
		return x.MemoryLimitBytes
	}
	return 0
}

func (x *ReplicaStatus) GetLastSnapshotUnixMs() uint64 {
	if x != nil {
		return x.LastSnapshotUnixMs
	}
	return 0
}

func (x *ReplicaStatus) GetLastSnapshotError() string {
	if x != nil {
		return x.LastSnapshotError
	}
	return ""
}

type PartitionStatus struct {
	state      protoimpl.MessageState `protogen:"open.v1"`
	Partition  uint32                 `protobuf:"varint,1,opt,name=partition,proto3" json:"partition,omitempty"`
	Generation uint64                 `protobuf:"varint,2,opt,name=generation,proto3" json:"generation,omitempty"`
	Master     string                 `protobuf:"bytes,3,opt,name=master,proto3" json:"master,omitempty"`
	Replicas   []*ReplicaStatus       `protobuf:"bytes,4,rep,name=replicas,proto3" json:"replicas,omitempty"`
	MasterLsn  uint64                 `protobuf:"varint,5,opt,name=master_lsn,json=masterLsn,proto3" json:"master_lsn,omitempty"`
	// Last LSN uploaded to S3: everything up to it is in the store. 0 if nothing yet or no sink.
	LastUploadedLsn uint64 `protobuf:"varint,6,opt,name=last_uploaded_lsn,json=lastUploadedLsn,proto3" json:"last_uploaded_lsn,omitempty"`
	// Why and when the generation last changed; empty/0 for a fresh node.
	LastChangeReason string `protobuf:"bytes,7,opt,name=last_change_reason,json=lastChangeReason,proto3" json:"last_change_reason,omitempty"`
	LastChangeUnixMs uint64 `protobuf:"varint,8,opt,name=last_change_unix_ms,json=lastChangeUnixMs,proto3" json:"last_change_unix_ms,omitempty"`
	// How many uploads to S3 failed since this master started, and the latest
	// error; empty if none. Uploads are retried, and never block writes.
	UploadErrors    uint64 `protobuf:"varint,9,opt,name=upload_errors,json=uploadErrors,proto3" json:"upload_errors,omitempty"`
	LastUploadError string `protobuf:"bytes,10,opt,name=last_upload_error,json=lastUploadError,proto3" json:"last_upload_error,omitempty"`
	// For a change with reason "restore": the last LSN of the history in S3 that was
	// recovered. 0 for any other change.
	LastChangeLsn uint64 `protobuf:"varint,11,opt,name=last_change_lsn,json=lastChangeLsn,proto3" json:"last_change_lsn,omitempty"`
	// True while the master loads the partition from S3: it takes no requests yet and the
	// health service reports NOT_SERVING.
	Restoring bool `protobuf:"varint,12,opt,name=restoring,proto3" json:"restoring,omitempty"`
	// What the latest restore skipped or missed (a corrupt snapshot, a gap in the log), or
	// why it is failing; empty if there is nothing to report.
	RestoreNote string `protobuf:"bytes,13,opt,name=restore_note,json=restoreNote,proto3" json:"restore_note,omitempty"`
	// Local election view: the last held lease expired and this replica is ineligible.
	WaitingForEligibleReplica bool `protobuf:"varint,14,opt,name=waiting_for_eligible_replica,json=waitingForEligibleReplica,proto3" json:"waiting_for_eligible_replica,omitempty"`
	// The master's memory. 0 means unknown, as in a replica's local view, which has the
	// replica's own numbers in `replicas`.
	//
	// Bytes the master has allocated and not freed: falls when records are deleted.
	MemoryUsedBytes uint64 `protobuf:"varint,15,opt,name=memory_used_bytes,json=memoryUsedBytes,proto3" json:"memory_used_bytes,omitempty"`
	// Resident memory of the master's process, which the system counts against the limit. It can
	// stay high after records are deleted.
	MemoryProcessBytes uint64 `protobuf:"varint,16,opt,name=memory_process_bytes,json=memoryProcessBytes,proto3" json:"memory_process_bytes,omitempty"`
	// The most memory the master's process may use: --memory-limit-bytes, or else the memory
	// limit of its container.
	MemoryLimitBytes uint64 `protobuf:"varint,17,opt,name=memory_limit_bytes,json=memoryLimitBytes,proto3" json:"memory_limit_bytes,omitempty"`
	// True while the master is nearly full and refuses calls that add data (see the top of this
	// file). False in a replica's local view, which does not know.
	WritesRefused bool `protobuf:"varint,18,opt,name=writes_refused,json=writesRefused,proto3" json:"writes_refused,omitempty"`
	// The part of memory_used_bytes that the write log takes. It does not count towards
	// --memory-guard-percent, and does not fall when records are deleted.
	MemoryLogBytes uint64 `protobuf:"varint,19,opt,name=memory_log_bytes,json=memoryLogBytes,proto3" json:"memory_log_bytes,omitempty"`
	// Set while this partition is being split, as its master sees it; not set in a replica's local
	// view.
	Split *SplitStatus `protobuf:"bytes,20,opt,name=split,proto3" json:"split,omitempty"`
	// The data (memory_used_bytes less memory_log_bytes) above which the master refuses new data
	// (--memory-guard-percent). 0 if it has no guard or its memory limit is unknown, and in a
	// replica's local view.
	//
	// A pod of a version that does not know this field and the next two leaves them out. So 0 slots
	// with 0 guard bytes may mean an older version, not a partition that waits for slots. If only the
	// partition's master is older, the pod that was asked still fills in `slots`: then slots above 0
	// with 0 guard bytes and `cleaning` false may mean that the master does not know the two.
	MemoryGuardBytes uint64 `protobuf:"varint,21,opt,name=memory_guard_bytes,json=memoryGuardBytes,proto3" json:"memory_guard_bytes,omitempty"`
	// How many of the 5040 slots the partition holds, by the slot table of the pod that was asked, so
	// those of all partitions add up to 5040. 0 while a new partition waits for its split; 5040 on a
	// server without a slot table.
	Slots uint32 `protobuf:"varint,22,opt,name=slots,proto3" json:"slots,omitempty"`
	// True while the master still deletes records of slots that the partition handed over, or has
	// unused memory to free: its memory in use is about to fall. Also true while the master cannot
	// read the slot table that the pod that was asked has, so it does not know what it handed over.
	// False in a replica's local view.
	Cleaning bool `protobuf:"varint,23,opt,name=cleaning,proto3" json:"cleaning,omitempty"`
	// The master's local snapshots (--snapshot-dir), not those in S3. 0 and empty in a replica's
	// local view, which has the replica's own in `replicas`.
	//
	// When the newest one was written; after a restart that of the snapshot that was loaded, until
	// the next one. 0: there is none, the pod has no snapshot directory, or its version does not
	// know this field.
	LastSnapshotUnixMs uint64 `protobuf:"varint,24,opt,name=last_snapshot_unix_ms,json=lastSnapshotUnixMs,proto3" json:"last_snapshot_unix_ms,omitempty"`
	// Why the newest try to write one failed, at most 256 bytes; empty if it did not. The time above
	// is then that of an older one.
	LastSnapshotError string `protobuf:"bytes,25,opt,name=last_snapshot_error,json=lastSnapshotError,proto3" json:"last_snapshot_error,omitempty"`
	// The part of memory_used_bytes that is freed already, but that the threads of the master keep for
	// their next allocations. It counts towards --memory-guard-percent, is not the log's, and falls by
	// itself some time after records are deleted. 0 may mean unknown.
	MemoryCachedBytes uint64 `protobuf:"varint,26,opt,name=memory_cached_bytes,json=memoryCachedBytes,proto3" json:"memory_cached_bytes,omitempty"`
	unknownFields     protoimpl.UnknownFields
	sizeCache         protoimpl.SizeCache
}

func (x *PartitionStatus) Reset() {
	*x = PartitionStatus{}
	mi := &file_rations_v1_rations_proto_msgTypes[167]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *PartitionStatus) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*PartitionStatus) ProtoMessage() {}

func (x *PartitionStatus) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[167]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use PartitionStatus.ProtoReflect.Descriptor instead.
func (*PartitionStatus) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{167}
}

func (x *PartitionStatus) GetPartition() uint32 {
	if x != nil {
		return x.Partition
	}
	return 0
}

func (x *PartitionStatus) GetGeneration() uint64 {
	if x != nil {
		return x.Generation
	}
	return 0
}

func (x *PartitionStatus) GetMaster() string {
	if x != nil {
		return x.Master
	}
	return ""
}

func (x *PartitionStatus) GetReplicas() []*ReplicaStatus {
	if x != nil {
		return x.Replicas
	}
	return nil
}

func (x *PartitionStatus) GetMasterLsn() uint64 {
	if x != nil {
		return x.MasterLsn
	}
	return 0
}

func (x *PartitionStatus) GetLastUploadedLsn() uint64 {
	if x != nil {
		return x.LastUploadedLsn
	}
	return 0
}

func (x *PartitionStatus) GetLastChangeReason() string {
	if x != nil {
		return x.LastChangeReason
	}
	return ""
}

func (x *PartitionStatus) GetLastChangeUnixMs() uint64 {
	if x != nil {
		return x.LastChangeUnixMs
	}
	return 0
}

func (x *PartitionStatus) GetUploadErrors() uint64 {
	if x != nil {
		return x.UploadErrors
	}
	return 0
}

func (x *PartitionStatus) GetLastUploadError() string {
	if x != nil {
		return x.LastUploadError
	}
	return ""
}

func (x *PartitionStatus) GetLastChangeLsn() uint64 {
	if x != nil {
		return x.LastChangeLsn
	}
	return 0
}

func (x *PartitionStatus) GetRestoring() bool {
	if x != nil {
		return x.Restoring
	}
	return false
}

func (x *PartitionStatus) GetRestoreNote() string {
	if x != nil {
		return x.RestoreNote
	}
	return ""
}

func (x *PartitionStatus) GetWaitingForEligibleReplica() bool {
	if x != nil {
		return x.WaitingForEligibleReplica
	}
	return false
}

func (x *PartitionStatus) GetMemoryUsedBytes() uint64 {
	if x != nil {
		return x.MemoryUsedBytes
	}
	return 0
}

func (x *PartitionStatus) GetMemoryProcessBytes() uint64 {
	if x != nil {
		return x.MemoryProcessBytes
	}
	return 0
}

func (x *PartitionStatus) GetMemoryLimitBytes() uint64 {
	if x != nil {
		return x.MemoryLimitBytes
	}
	return 0
}

func (x *PartitionStatus) GetWritesRefused() bool {
	if x != nil {
		return x.WritesRefused
	}
	return false
}

func (x *PartitionStatus) GetMemoryLogBytes() uint64 {
	if x != nil {
		return x.MemoryLogBytes
	}
	return 0
}

func (x *PartitionStatus) GetSplit() *SplitStatus {
	if x != nil {
		return x.Split
	}
	return nil
}

func (x *PartitionStatus) GetMemoryGuardBytes() uint64 {
	if x != nil {
		return x.MemoryGuardBytes
	}
	return 0
}

func (x *PartitionStatus) GetSlots() uint32 {
	if x != nil {
		return x.Slots
	}
	return 0
}

func (x *PartitionStatus) GetCleaning() bool {
	if x != nil {
		return x.Cleaning
	}
	return false
}

func (x *PartitionStatus) GetLastSnapshotUnixMs() uint64 {
	if x != nil {
		return x.LastSnapshotUnixMs
	}
	return 0
}

func (x *PartitionStatus) GetLastSnapshotError() string {
	if x != nil {
		return x.LastSnapshotError
	}
	return ""
}

func (x *PartitionStatus) GetMemoryCachedBytes() uint64 {
	if x != nil {
		return x.MemoryCachedBytes
	}
	return 0
}

// A part of the slots of a partition on its way to another one.
type SplitStatus struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Step  SplitStatus_Step       `protobuf:"varint,1,opt,name=step,proto3,enum=rations.v1.SplitStatus_Step" json:"step,omitempty"`
	// The partition that gets the slots.
	To uint32 `protobuf:"varint,2,opt,name=to,proto3" json:"to,omitempty"`
	// While COPYING or SWITCHING: the LSN of this partition's log up to which the new one has a copy;
	// 0 until the full sync is loaded. The copy is complete at master_lsn, once it is loaded.
	CopiedLsn     uint64 `protobuf:"varint,3,opt,name=copied_lsn,json=copiedLsn,proto3" json:"copied_lsn,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SplitStatus) Reset() {
	*x = SplitStatus{}
	mi := &file_rations_v1_rations_proto_msgTypes[168]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SplitStatus) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SplitStatus) ProtoMessage() {}

func (x *SplitStatus) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[168]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SplitStatus.ProtoReflect.Descriptor instead.
func (*SplitStatus) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{168}
}

func (x *SplitStatus) GetStep() SplitStatus_Step {
	if x != nil {
		return x.Step
	}
	return SplitStatus_STEP_UNSPECIFIED
}

func (x *SplitStatus) GetTo() uint32 {
	if x != nil {
		return x.To
	}
	return 0
}

func (x *SplitStatus) GetCopiedLsn() uint64 {
	if x != nil {
		return x.CopiedLsn
	}
	return 0
}

type ClusterStatusResponse struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Partitions    []*PartitionStatus     `protobuf:"bytes,1,rep,name=partitions,proto3" json:"partitions,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ClusterStatusResponse) Reset() {
	*x = ClusterStatusResponse{}
	mi := &file_rations_v1_rations_proto_msgTypes[169]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ClusterStatusResponse) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ClusterStatusResponse) ProtoMessage() {}

func (x *ClusterStatusResponse) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[169]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ClusterStatusResponse.ProtoReflect.Descriptor instead.
func (*ClusterStatusResponse) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{169}
}

func (x *ClusterStatusResponse) GetPartitions() []*PartitionStatus {
	if x != nil {
		return x.Partitions
	}
	return nil
}

type SplitCheckRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The version of the caller's slot table. A pod with an older one reads the table first.
	TableVersion  uint64 `protobuf:"varint,1,opt,name=table_version,json=tableVersion,proto3" json:"table_version,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SplitCheckRequest) Reset() {
	*x = SplitCheckRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[170]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SplitCheckRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SplitCheckRequest) ProtoMessage() {}

func (x *SplitCheckRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[170]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SplitCheckRequest.ProtoReflect.Descriptor instead.
func (*SplitCheckRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{170}
}

func (x *SplitCheckRequest) GetTableVersion() uint64 {
	if x != nil {
		return x.TableVersion
	}
	return 0
}

type SplitCheckReply struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Whether the pod is ready: a master that is not restoring, or a replica in sync.
	Ready bool `protobuf:"varint,1,opt,name=ready,proto3" json:"ready,omitempty"`
	// Whether it leads its partition and knows which slots that holds.
	Leads bool `protobuf:"varint,2,opt,name=leads,proto3" json:"leads,omitempty"`
	// Whether it still has records of slots that its partition gave away.
	Cleaning bool `protobuf:"varint,3,opt,name=cleaning,proto3" json:"cleaning,omitempty"`
	// The bytes it has allocated and not freed, without the write log and without what its threads
	// keep of the memory that they freed; 0 if unknown.
	DataBytes uint64 `protobuf:"varint,4,opt,name=data_bytes,json=dataBytes,proto3" json:"data_bytes,omitempty"`
	// The data above which its memory guard refuses new data; 0 if it has none or the memory
	// limit is unknown.
	GuardBytes uint64 `protobuf:"varint,5,opt,name=guard_bytes,json=guardBytes,proto3" json:"guard_bytes,omitempty"`
	// Whether its version saves the slot table in the S3 store, and as a master keeps the records it
	// handed over until that is done. A version that does not leaves this false: the store gets no first
	// table, and with S3 no split begins, while there is such a pod.
	SavesTable    bool `protobuf:"varint,6,opt,name=saves_table,json=savesTable,proto3" json:"saves_table,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SplitCheckReply) Reset() {
	*x = SplitCheckReply{}
	mi := &file_rations_v1_rations_proto_msgTypes[171]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SplitCheckReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SplitCheckReply) ProtoMessage() {}

func (x *SplitCheckReply) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[171]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SplitCheckReply.ProtoReflect.Descriptor instead.
func (*SplitCheckReply) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{171}
}

func (x *SplitCheckReply) GetReady() bool {
	if x != nil {
		return x.Ready
	}
	return false
}

func (x *SplitCheckReply) GetLeads() bool {
	if x != nil {
		return x.Leads
	}
	return false
}

func (x *SplitCheckReply) GetCleaning() bool {
	if x != nil {
		return x.Cleaning
	}
	return false
}

func (x *SplitCheckReply) GetDataBytes() uint64 {
	if x != nil {
		return x.DataBytes
	}
	return 0
}

func (x *SplitCheckReply) GetGuardBytes() uint64 {
	if x != nil {
		return x.GuardBytes
	}
	return 0
}

func (x *SplitCheckReply) GetSavesTable() bool {
	if x != nil {
		return x.SavesTable
	}
	return false
}

type CopyStepRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Step  CopyStepRequest_Step   `protobuf:"varint,1,opt,name=step,proto3,enum=rations.v1.CopyStepRequest_Step" json:"step,omitempty"`
	// The slots, and the history they are copied from: the caller's term and epoch.
	Slots []uint32 `protobuf:"varint,2,rep,packed,name=slots,proto3" json:"slots,omitempty"`
	Term  uint64   `protobuf:"varint,3,opt,name=term,proto3" json:"term,omitempty"`
	Epoch uint64   `protobuf:"varint,4,opt,name=epoch,proto3" json:"epoch,omitempty"`
	Lsn   uint64   `protobuf:"varint,5,opt,name=lsn,proto3" json:"lsn,omitempty"`
	// Names an END, so that a late RESUME does not undo another one.
	Id uint64 `protobuf:"varint,6,opt,name=id,proto3" json:"id,omitempty"`
	// How long an END may take.
	WaitMs        uint64 `protobuf:"varint,7,opt,name=wait_ms,json=waitMs,proto3" json:"wait_ms,omitempty"`
	TableVersion  uint64 `protobuf:"varint,8,opt,name=table_version,json=tableVersion,proto3" json:"table_version,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CopyStepRequest) Reset() {
	*x = CopyStepRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[172]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CopyStepRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CopyStepRequest) ProtoMessage() {}

func (x *CopyStepRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[172]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CopyStepRequest.ProtoReflect.Descriptor instead.
func (*CopyStepRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{172}
}

func (x *CopyStepRequest) GetStep() CopyStepRequest_Step {
	if x != nil {
		return x.Step
	}
	return CopyStepRequest_ASK
}

func (x *CopyStepRequest) GetSlots() []uint32 {
	if x != nil {
		return x.Slots
	}
	return nil
}

func (x *CopyStepRequest) GetTerm() uint64 {
	if x != nil {
		return x.Term
	}
	return 0
}

func (x *CopyStepRequest) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *CopyStepRequest) GetLsn() uint64 {
	if x != nil {
		return x.Lsn
	}
	return 0
}

func (x *CopyStepRequest) GetId() uint64 {
	if x != nil {
		return x.Id
	}
	return 0
}

func (x *CopyStepRequest) GetWaitMs() uint64 {
	if x != nil {
		return x.WaitMs
	}
	return 0
}

func (x *CopyStepRequest) GetTableVersion() uint64 {
	if x != nil {
		return x.TableVersion
	}
	return 0
}

type CopyStepReply struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The LSN of the caller's log up to which the copy has everything; 0 if there is no copy of these
	// slots from this history yet, or if there is one and that log is empty (see `loaded`).
	CopiedLsn uint64 `protobuf:"varint,1,opt,name=copied_lsn,json=copiedLsn,proto3" json:"copied_lsn,omitempty"`
	// The id of the END that stopped the copy; 0 if none did.
	Ended uint64 `protobuf:"varint,2,opt,name=ended,proto3" json:"ended,omitempty"`
	// Whether the pod uploads to S3 and the store has the copy: all of it after an END, else nearly.
	InStore bool `protobuf:"varint,3,opt,name=in_store,json=inStore,proto3" json:"in_store,omitempty"`
	// Whether the copy has loaded its full sync, so that `copied_lsn` 0 means a complete copy of an
	// empty log. A version that does not know this field leaves it false: then only a `copied_lsn`
	// above 0 says that the full sync is loaded.
	Loaded        bool `protobuf:"varint,4,opt,name=loaded,proto3" json:"loaded,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *CopyStepReply) Reset() {
	*x = CopyStepReply{}
	mi := &file_rations_v1_rations_proto_msgTypes[173]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CopyStepReply) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CopyStepReply) ProtoMessage() {}

func (x *CopyStepReply) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[173]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CopyStepReply.ProtoReflect.Descriptor instead.
func (*CopyStepReply) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{173}
}

func (x *CopyStepReply) GetCopiedLsn() uint64 {
	if x != nil {
		return x.CopiedLsn
	}
	return 0
}

func (x *CopyStepReply) GetEnded() uint64 {
	if x != nil {
		return x.Ended
	}
	return 0
}

func (x *CopyStepReply) GetInStore() bool {
	if x != nil {
		return x.InStore
	}
	return false
}

func (x *CopyStepReply) GetLoaded() bool {
	if x != nil {
		return x.Loaded
	}
	return false
}

type CopySlotsRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The slots to copy, each below 5040; at least one.
	Slots []uint32 `protobuf:"varint,1,rep,packed,name=slots,proto3" json:"slots,omitempty"`
	// As in ReplicationRequest: the copy takes Entries between the pieces of the snapshot, here only
	// those of its slots. Entries.next_lsn is set there too, but the copy is complete only after the tail.
	EntriesBetweenShards bool `protobuf:"varint,2,opt,name=entries_between_shards,json=entriesBetweenShards,proto3" json:"entries_between_shards,omitempty"`
	unknownFields        protoimpl.UnknownFields
	sizeCache            protoimpl.SizeCache
}

func (x *CopySlotsRequest) Reset() {
	*x = CopySlotsRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[174]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *CopySlotsRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*CopySlotsRequest) ProtoMessage() {}

func (x *CopySlotsRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[174]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use CopySlotsRequest.ProtoReflect.Descriptor instead.
func (*CopySlotsRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{174}
}

func (x *CopySlotsRequest) GetSlots() []uint32 {
	if x != nil {
		return x.Slots
	}
	return nil
}

func (x *CopySlotsRequest) GetEntriesBetweenShards() bool {
	if x != nil {
		return x.EntriesBetweenShards
	}
	return false
}

type AppliedReport struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The replica's node name.
	Node string `protobuf:"bytes,1,opt,name=node,proto3" json:"node,omitempty"`
	// The last LSN the replica has applied (0: nothing yet).
	AppliedLsn uint64 `protobuf:"varint,2,opt,name=applied_lsn,json=appliedLsn,proto3" json:"applied_lsn,omitempty"`
	// A random id of the replica process, so replicas that share a node name are counted
	// separately. Constant while the process runs, also across reconnects.
	Instance uint64 `protobuf:"varint,3,opt,name=instance,proto3" json:"instance,omitempty"`
	// The term of the master the replica follows. A master of another term
	// answers FAILED_PRECONDITION.
	Term uint64 `protobuf:"varint,4,opt,name=term,proto3" json:"term,omitempty"`
	// The replica's memory in bytes, for ReplicaStatus. 0 means unknown.
	MemoryUsedBytes    uint64 `protobuf:"varint,5,opt,name=memory_used_bytes,json=memoryUsedBytes,proto3" json:"memory_used_bytes,omitempty"`
	MemoryProcessBytes uint64 `protobuf:"varint,6,opt,name=memory_process_bytes,json=memoryProcessBytes,proto3" json:"memory_process_bytes,omitempty"`
	MemoryLimitBytes   uint64 `protobuf:"varint,7,opt,name=memory_limit_bytes,json=memoryLimitBytes,proto3" json:"memory_limit_bytes,omitempty"`
	// The replica's local snapshots, for ReplicaStatus.
	LastSnapshotUnixMs uint64 `protobuf:"varint,8,opt,name=last_snapshot_unix_ms,json=lastSnapshotUnixMs,proto3" json:"last_snapshot_unix_ms,omitempty"`
	LastSnapshotError  string `protobuf:"bytes,9,opt,name=last_snapshot_error,json=lastSnapshotError,proto3" json:"last_snapshot_error,omitempty"`
	// Counts the reports of the replica process, from 1 and across reconnects. The master ignores a
	// report that arrives after a newer one. 0: a replica of an older version, which does not count.
	Number        uint64 `protobuf:"varint,10,opt,name=number,proto3" json:"number,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AppliedReport) Reset() {
	*x = AppliedReport{}
	mi := &file_rations_v1_rations_proto_msgTypes[175]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AppliedReport) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AppliedReport) ProtoMessage() {}

func (x *AppliedReport) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[175]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AppliedReport.ProtoReflect.Descriptor instead.
func (*AppliedReport) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{175}
}

func (x *AppliedReport) GetNode() string {
	if x != nil {
		return x.Node
	}
	return ""
}

func (x *AppliedReport) GetAppliedLsn() uint64 {
	if x != nil {
		return x.AppliedLsn
	}
	return 0
}

func (x *AppliedReport) GetInstance() uint64 {
	if x != nil {
		return x.Instance
	}
	return 0
}

func (x *AppliedReport) GetTerm() uint64 {
	if x != nil {
		return x.Term
	}
	return 0
}

func (x *AppliedReport) GetMemoryUsedBytes() uint64 {
	if x != nil {
		return x.MemoryUsedBytes
	}
	return 0
}

func (x *AppliedReport) GetMemoryProcessBytes() uint64 {
	if x != nil {
		return x.MemoryProcessBytes
	}
	return 0
}

func (x *AppliedReport) GetMemoryLimitBytes() uint64 {
	if x != nil {
		return x.MemoryLimitBytes
	}
	return 0
}

func (x *AppliedReport) GetLastSnapshotUnixMs() uint64 {
	if x != nil {
		return x.LastSnapshotUnixMs
	}
	return 0
}

func (x *AppliedReport) GetLastSnapshotError() string {
	if x != nil {
		return x.LastSnapshotError
	}
	return ""
}

func (x *AppliedReport) GetNumber() uint64 {
	if x != nil {
		return x.Number
	}
	return 0
}

type AppliedAck struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The master's verdict: true while this replica is in sync. Only a replica that was in sync
	// at its last contact may campaign for the lease.
	InSync bool `protobuf:"varint,1,opt,name=in_sync,json=inSync,proto3" json:"in_sync,omitempty"`
	// The master's term.
	Term uint64 `protobuf:"varint,2,opt,name=term,proto3" json:"term,omitempty"`
	// Names the master's last lease renewal (opaque; compare it only for equality), if this
	// replica stays in sync until the master's write window of that renewal ends even when it
	// never reports again. Such a replica may take the lease over only if this is the last
	// renewal the lease showed, however old the verdict is. Empty: it may not take the lease
	// over; while the lease is live the verdict still shows it as ready for replica_lag_max.
	LeaseRenewal  string `protobuf:"bytes,3,opt,name=lease_renewal,json=leaseRenewal,proto3" json:"lease_renewal,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *AppliedAck) Reset() {
	*x = AppliedAck{}
	mi := &file_rations_v1_rations_proto_msgTypes[176]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *AppliedAck) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*AppliedAck) ProtoMessage() {}

func (x *AppliedAck) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[176]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use AppliedAck.ProtoReflect.Descriptor instead.
func (*AppliedAck) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{176}
}

func (x *AppliedAck) GetInSync() bool {
	if x != nil {
		return x.InSync
	}
	return false
}

func (x *AppliedAck) GetTerm() uint64 {
	if x != nil {
		return x.Term
	}
	return 0
}

func (x *AppliedAck) GetLeaseRenewal() string {
	if x != nil {
		return x.LeaseRenewal
	}
	return ""
}

type ReplicationRequest struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// The first LSN the replica needs (its last applied LSN + 1; 1 for an empty replica).
	FromLsn uint64 `protobuf:"varint,1,opt,name=from_lsn,json=fromLsn,proto3" json:"from_lsn,omitempty"`
	// Ask for a full sync even if the entries are buffered (a replica whose state is
	// doubtful).
	FullSync bool `protobuf:"varint,2,opt,name=full_sync,json=fullSync,proto3" json:"full_sync,omitempty"`
	// The term of the master the replica wants to follow. A
	// master of another term answers FAILED_PRECONDITION. 0 for nodes without elections.
	Term uint64 `protobuf:"varint,3,opt,name=term,proto3" json:"term,omitempty"`
	// The term the replica's data comes from (the master it last followed or, on a
	// master, its own term). If it differs from the master's term the replica may hold
	// entries the new master never had, so the master sends a full sync.
	DataTerm uint64 `protobuf:"varint,4,opt,name=data_term,json=dataTerm,proto3" json:"data_term,omitempty"`
	// The history id (epoch) of the data the replica holds: the epoch of the master it last
	// followed. If it differs from the master's epoch the master sends a full sync, because
	// the same LSNs may then mean other entries (a master that restarted with another history).
	// 0 for a replica that holds nothing yet.
	Epoch uint64 `protobuf:"varint,5,opt,name=epoch,proto3" json:"epoch,omitempty"`
	// The replica takes Entries between the pieces of a snapshot. The master then sends the entries
	// up to the LSN of each shard before that shard, after a piece that ends the shard before; the
	// tail holds only those after the last shard. Without it (a replica of an older version) every
	// entry since the start of the snapshot is in the tail, as an older master sends them anyway.
	EntriesBetweenShards bool `protobuf:"varint,6,opt,name=entries_between_shards,json=entriesBetweenShards,proto3" json:"entries_between_shards,omitempty"`
	// The newest LSN that the replica's data reflects, if the only reason for full_sync is that it
	// started from a snapshot written under writes, which reflects entries past from_lsn, and its data
	// is of another term. The master may then send the entries from from_lsn on in spite of full_sync:
	// if epoch is its own, data_term is the term it took over from, and it took over every entry before
	// from_lsn and up to this LSN. 0 in every other case. A master of an older version ignores it and
	// sends a full sync.
	SnapshotReflectsLsn uint64 `protobuf:"varint,7,opt,name=snapshot_reflects_lsn,json=snapshotReflectsLsn,proto3" json:"snapshot_reflects_lsn,omitempty"`
	unknownFields       protoimpl.UnknownFields
	sizeCache           protoimpl.SizeCache
}

func (x *ReplicationRequest) Reset() {
	*x = ReplicationRequest{}
	mi := &file_rations_v1_rations_proto_msgTypes[177]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReplicationRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReplicationRequest) ProtoMessage() {}

func (x *ReplicationRequest) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[177]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReplicationRequest.ProtoReflect.Descriptor instead.
func (*ReplicationRequest) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{177}
}

func (x *ReplicationRequest) GetFromLsn() uint64 {
	if x != nil {
		return x.FromLsn
	}
	return 0
}

func (x *ReplicationRequest) GetFullSync() bool {
	if x != nil {
		return x.FullSync
	}
	return false
}

func (x *ReplicationRequest) GetTerm() uint64 {
	if x != nil {
		return x.Term
	}
	return 0
}

func (x *ReplicationRequest) GetDataTerm() uint64 {
	if x != nil {
		return x.DataTerm
	}
	return 0
}

func (x *ReplicationRequest) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *ReplicationRequest) GetEntriesBetweenShards() bool {
	if x != nil {
		return x.EntriesBetweenShards
	}
	return false
}

func (x *ReplicationRequest) GetSnapshotReflectsLsn() uint64 {
	if x != nil {
		return x.SnapshotReflectsLsn
	}
	return 0
}

type ReplicationMessage struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// Types that are valid to be assigned to Message:
	//
	//	*ReplicationMessage_SnapshotChunk
	//	*ReplicationMessage_SnapshotEnd
	//	*ReplicationMessage_Entries
	Message isReplicationMessage_Message `protobuf_oneof:"message"`
	// The term of the master that sent this message; a replica ignores a stream whose term
	// is not the one it asked for.
	Term uint64 `protobuf:"varint,4,opt,name=term,proto3" json:"term,omitempty"`
	// The history id of the master that sent this message; a replica stores it with the data
	// it applies, and offers it on its next request.
	Epoch uint64 `protobuf:"varint,5,opt,name=epoch,proto3" json:"epoch,omitempty"`
	// The version of the slot table the master uses; 0 without one. A replica with an older table
	// reads the newer one before it applies this message.
	TableVersion uint64 `protobuf:"varint,6,opt,name=table_version,json=tableVersion,proto3" json:"table_version,omitempty"`
	// The master's clock in milliseconds since the Unix epoch, read some time before: every change
	// made before that time is in this message or an earlier one of the stream. A replica removes only
	// records that are due at this time. 1 until the first reading; 0 from a master of an older
	// version, whose replica goes by its own clock. A message without content tells the time, and
	// nothing else unless it names a renewal.
	ClockMs uint64 `protobuf:"varint,7,opt,name=clock_ms,json=clockMs,proto3" json:"clock_ms,omitempty"`
	// Names a lease renewal of the master, like `AppliedAck.lease_renewal`, so that the replica reports
	// at once and soon has a verdict that names it. It is no verdict itself. Told once for each
	// renewal, only in a message without content; empty in every other one, from a master without a
	// lease or of an older version, and to a copy of slots.
	LeaseRenewal  string `protobuf:"bytes,8,opt,name=lease_renewal,json=leaseRenewal,proto3" json:"lease_renewal,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *ReplicationMessage) Reset() {
	*x = ReplicationMessage{}
	mi := &file_rations_v1_rations_proto_msgTypes[178]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *ReplicationMessage) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*ReplicationMessage) ProtoMessage() {}

func (x *ReplicationMessage) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[178]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use ReplicationMessage.ProtoReflect.Descriptor instead.
func (*ReplicationMessage) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{178}
}

func (x *ReplicationMessage) GetMessage() isReplicationMessage_Message {
	if x != nil {
		return x.Message
	}
	return nil
}

func (x *ReplicationMessage) GetSnapshotChunk() *SnapshotChunk {
	if x != nil {
		if x, ok := x.Message.(*ReplicationMessage_SnapshotChunk); ok {
			return x.SnapshotChunk
		}
	}
	return nil
}

func (x *ReplicationMessage) GetSnapshotEnd() *SnapshotEnd {
	if x != nil {
		if x, ok := x.Message.(*ReplicationMessage_SnapshotEnd); ok {
			return x.SnapshotEnd
		}
	}
	return nil
}

func (x *ReplicationMessage) GetEntries() *Entries {
	if x != nil {
		if x, ok := x.Message.(*ReplicationMessage_Entries); ok {
			return x.Entries
		}
	}
	return nil
}

func (x *ReplicationMessage) GetTerm() uint64 {
	if x != nil {
		return x.Term
	}
	return 0
}

func (x *ReplicationMessage) GetEpoch() uint64 {
	if x != nil {
		return x.Epoch
	}
	return 0
}

func (x *ReplicationMessage) GetTableVersion() uint64 {
	if x != nil {
		return x.TableVersion
	}
	return 0
}

func (x *ReplicationMessage) GetClockMs() uint64 {
	if x != nil {
		return x.ClockMs
	}
	return 0
}

func (x *ReplicationMessage) GetLeaseRenewal() string {
	if x != nil {
		return x.LeaseRenewal
	}
	return ""
}

type isReplicationMessage_Message interface {
	isReplicationMessage_Message()
}

type ReplicationMessage_SnapshotChunk struct {
	SnapshotChunk *SnapshotChunk `protobuf:"bytes,1,opt,name=snapshot_chunk,json=snapshotChunk,proto3,oneof"`
}

type ReplicationMessage_SnapshotEnd struct {
	SnapshotEnd *SnapshotEnd `protobuf:"bytes,2,opt,name=snapshot_end,json=snapshotEnd,proto3,oneof"`
}

type ReplicationMessage_Entries struct {
	Entries *Entries `protobuf:"bytes,3,opt,name=entries,proto3,oneof"`
}

func (*ReplicationMessage_SnapshotChunk) isReplicationMessage_Message() {}

func (*ReplicationMessage_SnapshotEnd) isReplicationMessage_Message() {}

func (*ReplicationMessage_Entries) isReplicationMessage_Message() {}

// A piece of the snapshot, at most 1 MiB.
type SnapshotChunk struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	Data  []byte                 `protobuf:"bytes,1,opt,name=data,proto3" json:"data,omitempty"`
	// The master's data is marked as a copy of slots that may lag: a replica keeps the records that
	// are due while it loads the snapshot. The mark itself may come after them.
	Copy          bool `protobuf:"varint,2,opt,name=copy,proto3" json:"copy,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SnapshotChunk) Reset() {
	*x = SnapshotChunk{}
	mi := &file_rations_v1_rations_proto_msgTypes[179]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SnapshotChunk) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SnapshotChunk) ProtoMessage() {}

func (x *SnapshotChunk) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[179]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SnapshotChunk.ProtoReflect.Descriptor instead.
func (*SnapshotChunk) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{179}
}

func (x *SnapshotChunk) GetData() []byte {
	if x != nil {
		return x.Data
	}
	return nil
}

func (x *SnapshotChunk) GetCopy() bool {
	if x != nil {
		return x.Copy
	}
	return false
}

type SnapshotEnd struct {
	state protoimpl.MessageState `protogen:"open.v1"`
	// How many log entries follow in Entries messages before the live stream; those that came
	// between the pieces do not count. In a CopySlots
	// stream some of them are left out: there the tail ends where Entries.next_lsn says so.
	TailEntries uint64 `protobuf:"varint,1,opt,name=tail_entries,json=tailEntries,proto3" json:"tail_entries,omitempty"`
	// The LSN of the next entry after the snapshot and its tail.
	NextLsn       uint64 `protobuf:"varint,2,opt,name=next_lsn,json=nextLsn,proto3" json:"next_lsn,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *SnapshotEnd) Reset() {
	*x = SnapshotEnd{}
	mi := &file_rations_v1_rations_proto_msgTypes[180]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *SnapshotEnd) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*SnapshotEnd) ProtoMessage() {}

func (x *SnapshotEnd) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[180]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use SnapshotEnd.ProtoReflect.Descriptor instead.
func (*SnapshotEnd) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{180}
}

func (x *SnapshotEnd) GetTailEntries() uint64 {
	if x != nil {
		return x.TailEntries
	}
	return 0
}

func (x *SnapshotEnd) GetNextLsn() uint64 {
	if x != nil {
		return x.NextLsn
	}
	return 0
}

// Log entries in the library's encoded form (rations::log::LogEntry::encode).
type Entries struct {
	state   protoimpl.MessageState `protogen:"open.v1"`
	Entries [][]byte               `protobuf:"bytes,1,rep,name=entries,proto3" json:"entries,omitempty"`
	// Set in a CopySlots stream only: the LSN after the last entry this message covers. The
	// entries up to it that are not here are of other slots.
	NextLsn       uint64 `protobuf:"varint,2,opt,name=next_lsn,json=nextLsn,proto3" json:"next_lsn,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *Entries) Reset() {
	*x = Entries{}
	mi := &file_rations_v1_rations_proto_msgTypes[181]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *Entries) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*Entries) ProtoMessage() {}

func (x *Entries) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[181]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use Entries.ProtoReflect.Descriptor instead.
func (*Entries) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{181}
}

func (x *Entries) GetEntries() [][]byte {
	if x != nil {
		return x.Entries
	}
	return nil
}

func (x *Entries) GetNextLsn() uint64 {
	if x != nil {
		return x.NextLsn
	}
	return 0
}

type IsolationTarget struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Node          string                 `protobuf:"bytes,1,opt,name=node,proto3" json:"node,omitempty"`
	Term          uint64                 `protobuf:"varint,2,opt,name=term,proto3" json:"term,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *IsolationTarget) Reset() {
	*x = IsolationTarget{}
	mi := &file_rations_v1_rations_proto_msgTypes[182]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *IsolationTarget) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*IsolationTarget) ProtoMessage() {}

func (x *IsolationTarget) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[182]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use IsolationTarget.ProtoReflect.Descriptor instead.
func (*IsolationTarget) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{182}
}

func (x *IsolationTarget) GetNode() string {
	if x != nil {
		return x.Node
	}
	return ""
}

func (x *IsolationTarget) GetTerm() uint64 {
	if x != nil {
		return x.Term
	}
	return 0
}

type IsolationResult struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

func (x *IsolationResult) Reset() {
	*x = IsolationResult{}
	mi := &file_rations_v1_rations_proto_msgTypes[183]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

func (x *IsolationResult) String() string {
	return protoimpl.X.MessageStringOf(x)
}

func (*IsolationResult) ProtoMessage() {}

func (x *IsolationResult) ProtoReflect() protoreflect.Message {
	mi := &file_rations_v1_rations_proto_msgTypes[183]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Deprecated: Use IsolationResult.ProtoReflect.Descriptor instead.
func (*IsolationResult) Descriptor() ([]byte, []int) {
	return file_rations_v1_rations_proto_rawDescGZIP(), []int{183}
}

var File_rations_v1_rations_proto protoreflect.FileDescriptor

const file_rations_v1_rations_proto_rawDesc = "" +
	"\n" +
	"\x18rations/v1/rations.proto\x12\n" +
	"rations.v1\"S\n" +
	"\x13PartitionGeneration\x12\x1c\n" +
	"\tpartition\x18\x01 \x01(\rR\tpartition\x12\x1e\n" +
	"\n" +
	"generation\x18\x02 \x01(\x04R\n" +
	"generation\"1\n" +
	"\x05Field\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x05value\x18\x02 \x01(\fR\x05value\"I\n" +
	"\bFieldDef\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12)\n" +
	"\x04type\x18\x02 \x01(\x0e2\x15.rations.v1.FieldTypeR\x04type\"\xb9\x01\n" +
	"\rInsertRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12)\n" +
	"\x06fields\x18\x03 \x03(\v2\x11.rations.v1.FieldR\x06fields\x12\x1a\n" +
	"\x06ttl_ms\x18\x04 \x01(\x04H\x00R\x05ttlMs\x88\x01\x01\x12$\n" +
	"\x04acks\x18\x05 \x01(\x0e2\x10.rations.v1.AcksR\x04acksB\t\n" +
	"\a_ttl_ms\"\x95\x01\n" +
	"\x10SetFieldsRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12)\n" +
	"\x06fields\x18\x03 \x03(\v2\x11.rations.v1.FieldR\x06fields\x12$\n" +
	"\x04acks\x18\x04 \x01(\x0e2\x10.rations.v1.AcksR\x04acks\"\x83\x01\n" +
	"\x13RemoveFieldsRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12\x14\n" +
	"\x05names\x18\x03 \x03(\tR\x05names\x12$\n" +
	"\x04acks\x18\x04 \x01(\x0e2\x10.rations.v1.AcksR\x04acks\"d\n" +
	"\n" +
	"KeyRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12$\n" +
	"\x04acks\x18\x03 \x01(\x0e2\x10.rations.v1.AcksR\x04acks\"\x83\x01\n" +
	"\n" +
	"GetRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12C\n" +
	"\x0fread_preference\x18\x03 \x01(\x0e2\x1a.rations.v1.ReadPreferenceR\x0ereadPreference\"\x86\x01\n" +
	"\rExistsRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12C\n" +
	"\x0fread_preference\x18\x03 \x01(\x0e2\x1a.rations.v1.ReadPreferenceR\x0ereadPreference\"\x83\x01\n" +
	"\n" +
	"TtlRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12C\n" +
	"\x0fread_preference\x18\x03 \x01(\x0e2\x1a.rations.v1.ReadPreferenceR\x0ereadPreference\"~\n" +
	"\rExpireRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12\x15\n" +
	"\x06ttl_ms\x18\x03 \x01(\x04R\x05ttlMs\x12$\n" +
	"\x04acks\x18\x04 \x01(\x0e2\x10.rations.v1.AcksR\x04acks\"R\n" +
	"\rWriteResponse\x12A\n" +
	"\vgenerations\x18\x01 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"s\n" +
	"\x14RemoveFieldsResponse\x12\x18\n" +
	"\aremoved\x18\x01 \x01(\x04R\aremoved\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"m\n" +
	"\x0eDeleteResponse\x12\x18\n" +
	"\adeleted\x18\x01 \x01(\bR\adeleted\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"\x91\x01\n" +
	"\vGetResponse\x12\x14\n" +
	"\x05found\x18\x01 \x01(\bR\x05found\x12)\n" +
	"\x06fields\x18\x02 \x03(\v2\x11.rations.v1.FieldR\x06fields\x12A\n" +
	"\vgenerations\x18\x03 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"k\n" +
	"\x0eExistsResponse\x12\x16\n" +
	"\x06exists\x18\x01 \x01(\bR\x06exists\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"i\n" +
	"\x0eExpireResponse\x12\x14\n" +
	"\x05found\x18\x01 \x01(\bR\x05found\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"s\n" +
	"\x0fPersistResponse\x12\x1d\n" +
	"\n" +
	"had_expiry\x18\x01 \x01(\bR\thadExpiry\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"\xa8\x01\n" +
	"\vTtlResponse\x12\x14\n" +
	"\x05found\x18\x01 \x01(\bR\x05found\x12\x1d\n" +
	"\n" +
	"has_expiry\x18\x02 \x01(\bR\thasExpiry\x12!\n" +
	"\fremaining_ms\x18\x03 \x01(\x04R\vremainingMs\x12A\n" +
	"\vgenerations\x18\x04 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"q\n" +
	"\vBatchRecord\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12)\n" +
	"\x06fields\x18\x02 \x03(\v2\x11.rations.v1.FieldR\x06fields\x12\x1a\n" +
	"\x06ttl_ms\x18\x03 \x01(\x04H\x00R\x05ttlMs\x88\x01\x01B\t\n" +
	"\a_ttl_ms\"\x8c\x01\n" +
	"\x11WriteBatchRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x121\n" +
	"\arecords\x18\x02 \x03(\v2\x17.rations.v1.BatchRecordR\arecords\x12$\n" +
	"\x04acks\x18\x03 \x01(\x0e2\x10.rations.v1.AcksR\x04acks\"f\n" +
	"\x0eRejectedRecord\x12\x14\n" +
	"\x05index\x18\x01 \x01(\x04R\x05index\x12\x10\n" +
	"\x03key\x18\x02 \x01(\tR\x03key\x12\x12\n" +
	"\x04code\x18\x03 \x01(\x05R\x04code\x12\x18\n" +
	"\amessage\x18\x04 \x01(\tR\amessage\"\xa9\x01\n" +
	"\x12WriteBatchResponse\x12\x18\n" +
	"\awritten\x18\x01 \x01(\x04R\awritten\x126\n" +
	"\brejected\x18\x02 \x03(\v2\x1a.rations.v1.RejectedRecordR\brejected\x12A\n" +
	"\vgenerations\x18\x03 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"\xff\x02\n" +
	"\x06Filter\x12&\n" +
	"\x02eq\x18\x01 \x01(\v2\x14.rations.v1.EqFilterH\x00R\x02eq\x12-\n" +
	"\x06one_of\x18\x02 \x01(\v2\x14.rations.v1.InFilterH\x00R\x05oneOf\x12/\n" +
	"\x05range\x18\x03 \x01(\v2\x17.rations.v1.RangeFilterH\x00R\x05range\x12\x18\n" +
	"\x06exists\x18\x04 \x01(\tH\x00R\x06exists\x12\x1a\n" +
	"\amissing\x18\x05 \x01(\tH\x00R\amissing\x12/\n" +
	"\x06all_of\x18\x06 \x01(\v2\x16.rations.v1.FilterListH\x00R\x05allOf\x12/\n" +
	"\x06any_of\x18\a \x01(\v2\x16.rations.v1.FilterListH\x00R\x05anyOf\x12.\n" +
	"\anegated\x18\b \x01(\v2\x12.rations.v1.FilterH\x00R\anegated\x12\x1d\n" +
	"\tmatch_all\x18\t \x01(\bH\x00R\bmatchAllB\x06\n" +
	"\x04kind\"6\n" +
	"\bEqFilter\x12\x14\n" +
	"\x05field\x18\x01 \x01(\tR\x05field\x12\x14\n" +
	"\x05value\x18\x02 \x01(\fR\x05value\"8\n" +
	"\bInFilter\x12\x14\n" +
	"\x05field\x18\x01 \x01(\tR\x05field\x12\x16\n" +
	"\x06values\x18\x02 \x03(\fR\x06values\":\n" +
	"\n" +
	"FilterList\x12,\n" +
	"\afilters\x18\x01 \x03(\v2\x12.rations.v1.FilterR\afilters\"O\n" +
	"\x05Bound\x12\x1e\n" +
	"\tinclusive\x18\x01 \x01(\x01H\x00R\tinclusive\x12\x1e\n" +
	"\texclusive\x18\x02 \x01(\x01H\x00R\texclusiveB\x06\n" +
	"\x04kind\"m\n" +
	"\vRangeFilter\x12\x14\n" +
	"\x05field\x18\x01 \x01(\tR\x05field\x12#\n" +
	"\x03min\x18\x02 \x01(\v2\x11.rations.v1.BoundR\x03min\x12#\n" +
	"\x03max\x18\x03 \x01(\v2\x11.rations.v1.BoundR\x03max\"J\n" +
	"\tSortField\x12\x14\n" +
	"\x05field\x18\x01 \x01(\tR\x05field\x12'\n" +
	"\x05order\x18\x02 \x01(\x0e2\x11.rations.v1.OrderR\x05order\"o\n" +
	"\tGroupSort\x12\x16\n" +
	"\x05field\x18\x01 \x01(\tH\x00R\x05field\x12\x1a\n" +
	"\areducer\x18\x02 \x01(\rH\x00R\areducer\x12'\n" +
	"\x05order\x18\x03 \x01(\x0e2\x11.rations.v1.OrderR\x05orderB\x05\n" +
	"\x03key\"\xb3\x01\n" +
	"\aReducer\x12,\n" +
	"\x04kind\x18\x01 \x01(\x0e2\x18.rations.v1.Reducer.KindR\x04kind\x12\x14\n" +
	"\x05field\x18\x02 \x01(\tR\x05field\"d\n" +
	"\x04Kind\x12\x14\n" +
	"\x10KIND_UNSPECIFIED\x10\x00\x12\x0e\n" +
	"\n" +
	"KIND_COUNT\x10\x01\x12\f\n" +
	"\bKIND_SUM\x10\x02\x12\f\n" +
	"\bKIND_MIN\x10\x03\x12\f\n" +
	"\bKIND_MAX\x10\x04\x12\f\n" +
	"\bKIND_AVG\x10\x05\"\xa6\x01\n" +
	"\n" +
	"Projection\x12\x1f\n" +
	"\n" +
	"all_fields\x18\x01 \x01(\bH\x00R\tallFields\x12/\n" +
	"\x06fields\x18\x02 \x01(\v2\x15.rations.v1.FieldListH\x00R\x06fields\x12\x1d\n" +
	"\tkeys_only\x18\x03 \x01(\bH\x00R\bkeysOnly\x12\x1f\n" +
	"\n" +
	"count_only\x18\x04 \x01(\bH\x00R\tcountOnlyB\x06\n" +
	"\x04kind\"!\n" +
	"\tFieldList\x12\x14\n" +
	"\x05names\x18\x01 \x03(\tR\x05names\"\xc1\x03\n" +
	"\fQueryRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12*\n" +
	"\x06filter\x18\x02 \x01(\v2\x12.rations.v1.FilterR\x06filter\x12)\n" +
	"\x04sort\x18\x03 \x03(\v2\x15.rations.v1.SortFieldR\x04sort\x12\x19\n" +
	"\bgroup_by\x18\x04 \x03(\tR\agroupBy\x12/\n" +
	"\breducers\x18\x05 \x03(\v2\x13.rations.v1.ReducerR\breducers\x124\n" +
	"\n" +
	"group_sort\x18\x06 \x03(\v2\x15.rations.v1.GroupSortR\tgroupSort\x12\x16\n" +
	"\x06offset\x18\a \x01(\x04R\x06offset\x12\x19\n" +
	"\x05limit\x18\b \x01(\x04H\x00R\x05limit\x88\x01\x01\x126\n" +
	"\n" +
	"projection\x18\t \x01(\v2\x16.rations.v1.ProjectionR\n" +
	"projection\x12C\n" +
	"\x0fread_preference\x18\n" +
	" \x01(\x0e2\x1a.rations.v1.ReadPreferenceR\x0ereadPreferenceB\b\n" +
	"\x06_limit\"B\n" +
	"\x03Row\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12)\n" +
	"\x06fields\x18\x02 \x03(\v2\x11.rations.v1.FieldR\x06fields\"b\n" +
	"\tAggregate\x12\x16\n" +
	"\x05count\x18\x01 \x01(\x04H\x00R\x05count\x12\x18\n" +
	"\x06number\x18\x02 \x01(\x01H\x00R\x06number\x12\x1b\n" +
	"\bno_input\x18\x03 \x01(\bH\x00R\anoInputB\x06\n" +
	"\x04kind\"<\n" +
	"\n" +
	"GroupValue\x12\x18\n" +
	"\apresent\x18\x01 \x01(\bR\apresent\x12\x14\n" +
	"\x05value\x18\x02 \x01(\fR\x05value\"h\n" +
	"\x05Group\x12.\n" +
	"\x06values\x18\x01 \x03(\v2\x16.rations.v1.GroupValueR\x06values\x12/\n" +
	"\areduced\x18\x02 \x03(\v2\x15.rations.v1.AggregateR\areduced\"\xb8\x01\n" +
	"\rQueryResponse\x12\x14\n" +
	"\x05total\x18\x01 \x01(\x04R\x05total\x12#\n" +
	"\x04rows\x18\x02 \x03(\v2\x0f.rations.v1.RowR\x04rows\x12)\n" +
	"\x06groups\x18\x03 \x03(\v2\x11.rations.v1.GroupR\x06groups\x12A\n" +
	"\vgenerations\x18\x04 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"\x9f\x01\n" +
	"\fCountRequest\x12\x1e\n" +
	"\n" +
	"collection\x18\x01 \x01(\tR\n" +
	"collection\x12*\n" +
	"\x06filter\x18\x02 \x01(\v2\x12.rations.v1.FilterR\x06filter\x12C\n" +
	"\x0fread_preference\x18\x03 \x01(\x0e2\x1a.rations.v1.ReadPreferenceR\x0ereadPreference\"h\n" +
	"\rCountResponse\x12\x14\n" +
	"\x05count\x18\x01 \x01(\x04R\x05count\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"[\n" +
	"\x17CreateCollectionRequest\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12,\n" +
	"\x06schema\x18\x02 \x03(\v2\x14.rations.v1.FieldDefR\x06schema\"w\n" +
	"\x18CreateCollectionResponse\x12\x18\n" +
	"\acreated\x18\x01 \x01(\bR\acreated\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"+\n" +
	"\x15DropCollectionRequest\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\"u\n" +
	"\x16DropCollectionResponse\x12\x18\n" +
	"\adropped\x18\x01 \x01(\bR\adropped\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"\x18\n" +
	"\x16ListCollectionsRequest\"r\n" +
	"\x17ListCollectionsResponse\x12\x14\n" +
	"\x05names\x18\x01 \x03(\tR\x05names\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"7\n" +
	"\x14ClusterStatusRequest\x12\x1f\n" +
	"\vmaster_only\x18\x01 \x01(\bR\n" +
	"masterOnly\"\x90\x01\n" +
	"\x11SuggestAddRequest\x12\x12\n" +
	"\x04dict\x18\x01 \x01(\tR\x04dict\x12\x12\n" +
	"\x04text\x18\x02 \x01(\tR\x04text\x12\x14\n" +
	"\x05score\x18\x03 \x01(\x01R\x05score\x12\x12\n" +
	"\x04incr\x18\x04 \x01(\bR\x04incr\x12\x1d\n" +
	"\apayload\x18\x05 \x01(\fH\x00R\apayload\x88\x01\x01B\n" +
	"\n" +
	"\b_payload\"(\n" +
	"\x12SuggestAddResponse\x12\x12\n" +
	"\x04size\x18\x01 \x01(\x04R\x04size\"\xce\x01\n" +
	"\x11SuggestGetRequest\x12\x12\n" +
	"\x04dict\x18\x01 \x01(\tR\x04dict\x12\x16\n" +
	"\x06prefix\x18\x02 \x01(\tR\x06prefix\x12\x14\n" +
	"\x05fuzzy\x18\x03 \x01(\bR\x05fuzzy\x12\x15\n" +
	"\x03max\x18\x04 \x01(\rH\x00R\x03max\x88\x01\x01\x12\x1f\n" +
	"\vwith_scores\x18\x05 \x01(\bR\n" +
	"withScores\x12#\n" +
	"\rwith_payloads\x18\x06 \x01(\bR\fwithPayloads\x12\x12\n" +
	"\x04trim\x18\a \x01(\bR\x04trimB\x06\n" +
	"\x04_max\"p\n" +
	"\n" +
	"Suggestion\x12\x12\n" +
	"\x04text\x18\x01 \x01(\tR\x04text\x12\x19\n" +
	"\x05score\x18\x02 \x01(\x01H\x00R\x05score\x88\x01\x01\x12\x1d\n" +
	"\apayload\x18\x03 \x01(\fH\x01R\apayload\x88\x01\x01B\b\n" +
	"\x06_scoreB\n" +
	"\n" +
	"\b_payload\"N\n" +
	"\x12SuggestGetResponse\x128\n" +
	"\vsuggestions\x18\x01 \x03(\v2\x16.rations.v1.SuggestionR\vsuggestions\">\n" +
	"\x14SuggestDeleteRequest\x12\x12\n" +
	"\x04dict\x18\x01 \x01(\tR\x04dict\x12\x12\n" +
	"\x04text\x18\x02 \x01(\tR\x04text\"1\n" +
	"\x15SuggestDeleteResponse\x12\x18\n" +
	"\adeleted\x18\x01 \x01(\bR\adeleted\"'\n" +
	"\x11SuggestLenRequest\x12\x12\n" +
	"\x04dict\x18\x01 \x01(\tR\x04dict\"&\n" +
	"\x12SuggestLenResponse\x12\x10\n" +
	"\x03len\x18\x01 \x01(\x04R\x03len\"R\n" +
	"\rAggregateLoad\x12/\n" +
	"\x06fields\x18\x01 \x03(\v2\x17.rations.v1.ReturnFieldR\x06fields\x12\x10\n" +
	"\x03all\x18\x02 \x01(\bR\x03all\"X\n" +
	"\x10AggregateReducer\x12\x1a\n" +
	"\bfunction\x18\x01 \x01(\tR\bfunction\x12\x12\n" +
	"\x04args\x18\x02 \x03(\tR\x04args\x12\x14\n" +
	"\x05alias\x18\x03 \x01(\tR\x05alias\"d\n" +
	"\x10AggregateGroupBy\x12\x16\n" +
	"\x06fields\x18\x01 \x03(\tR\x06fields\x128\n" +
	"\breducers\x18\x02 \x03(\v2\x1c.rations.v1.AggregateReducerR\breducers\"F\n" +
	"\x0eAggregateApply\x12\x1e\n" +
	"\n" +
	"expression\x18\x01 \x01(\tR\n" +
	"expression\x12\x14\n" +
	"\x05alias\x18\x02 \x01(\tR\x05alias\"Q\n" +
	"\x10AggregateSortKey\x12\x14\n" +
	"\x05field\x18\x01 \x01(\tR\x05field\x12'\n" +
	"\x05order\x18\x02 \x01(\x0e2\x11.rations.v1.OrderR\x05order\"`\n" +
	"\rAggregateSort\x120\n" +
	"\x04keys\x18\x01 \x03(\v2\x1c.rations.v1.AggregateSortKeyR\x04keys\x12\x15\n" +
	"\x03max\x18\x02 \x01(\x04H\x00R\x03max\x88\x01\x01B\x06\n" +
	"\x04_max\"\xb8\x02\n" +
	"\rAggregateStep\x12/\n" +
	"\x04load\x18\x01 \x01(\v2\x19.rations.v1.AggregateLoadH\x00R\x04load\x129\n" +
	"\bgroup_by\x18\x02 \x01(\v2\x1c.rations.v1.AggregateGroupByH\x00R\agroupBy\x122\n" +
	"\x05apply\x18\x03 \x01(\v2\x1a.rations.v1.AggregateApplyH\x00R\x05apply\x12\x18\n" +
	"\x06filter\x18\x04 \x01(\tH\x00R\x06filter\x124\n" +
	"\asort_by\x18\x05 \x01(\v2\x19.rations.v1.AggregateSortH\x00R\x06sortBy\x12/\n" +
	"\x05limit\x18\x06 \x01(\v2\x17.rations.v1.SearchLimitH\x00R\x05limitB\x06\n" +
	"\x04kind\"\xd5\x03\n" +
	"\x10AggregateRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\x12\x14\n" +
	"\x05query\x18\x02 \x01(\tR\x05query\x12/\n" +
	"\x05steps\x18\x03 \x03(\v2\x19.rations.v1.AggregateStepR\x05steps\x12@\n" +
	"\x06params\x18\x04 \x03(\v2(.rations.v1.AggregateRequest.ParamsEntryR\x06params\x12\x1d\n" +
	"\adialect\x18\x05 \x01(\rH\x00R\adialect\x88\x01\x01\x12\x1a\n" +
	"\bverbatim\x18\x06 \x01(\bR\bverbatim\x12\x1d\n" +
	"\n" +
	"add_scores\x18\a \x01(\bR\taddScores\x12\"\n" +
	"\n" +
	"timeout_ms\x18\b \x01(\x04H\x01R\ttimeoutMs\x88\x01\x01\x12\x1b\n" +
	"\tin_fields\x18\t \x03(\tR\binFields\x12\"\n" +
	"\n" +
	"key_prefix\x18\n" +
	" \x01(\tH\x02R\tkeyPrefix\x88\x01\x01\x1a9\n" +
	"\vParamsEntry\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05value\x18\x02 \x01(\fR\x05value:\x028\x01B\n" +
	"\n" +
	"\b_dialectB\r\n" +
	"\v_timeout_msB\r\n" +
	"\v_key_prefix\"\xae\x01\n" +
	"\x16AggregateCursorRequest\x12:\n" +
	"\taggregate\x18\x01 \x01(\v2\x1c.rations.v1.AggregateRequestR\taggregate\x12\x19\n" +
	"\x05count\x18\x02 \x01(\rH\x00R\x05count\x88\x01\x01\x12#\n" +
	"\vmax_idle_ms\x18\x03 \x01(\rH\x01R\tmaxIdleMs\x88\x01\x01B\b\n" +
	"\x06_countB\x0e\n" +
	"\f_max_idle_ms\"u\n" +
	"\x0eAggregateValue\x12\x14\n" +
	"\x04null\x18\x01 \x01(\bH\x00R\x04null\x12\x14\n" +
	"\x04text\x18\x02 \x01(\fH\x00R\x04text\x12/\n" +
	"\x04list\x18\x03 \x01(\v2\x19.rations.v1.AggregateListH\x00R\x04listB\x06\n" +
	"\x04kind\"%\n" +
	"\rAggregateList\x12\x14\n" +
	"\x05items\x18\x01 \x03(\fR\x05items\"V\n" +
	"\x0eAggregateField\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x120\n" +
	"\x05value\x18\x02 \x01(\v2\x1a.rations.v1.AggregateValueR\x05value\"B\n" +
	"\fAggregateRow\x122\n" +
	"\x06fields\x18\x01 \x03(\v2\x1a.rations.v1.AggregateFieldR\x06fields\"\x89\x01\n" +
	"\x11AggregateResponse\x12\x14\n" +
	"\x05total\x18\x01 \x01(\x04R\x05total\x12,\n" +
	"\x04rows\x18\x02 \x03(\v2\x18.rations.v1.AggregateRowR\x04rows\x12\x14\n" +
	"\x05index\x18\x03 \x01(\tR\x05index\x12\x1a\n" +
	"\bwarnings\x18\x04 \x03(\tR\bwarnings\"\x9b\x01\n" +
	"\x13CursorBatchResponse\x12\x0e\n" +
	"\x02id\x18\x01 \x01(\x03R\x02id\x12\x14\n" +
	"\x05total\x18\x02 \x01(\x04R\x05total\x12,\n" +
	"\x04rows\x18\x03 \x03(\v2\x18.rations.v1.AggregateRowR\x04rows\x12\x14\n" +
	"\x05index\x18\x04 \x01(\tR\x05index\x12\x1a\n" +
	"\bwarnings\x18\x05 \x03(\tR\bwarnings\"^\n" +
	"\x11CursorReadRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\x12\x0e\n" +
	"\x02id\x18\x02 \x01(\x03R\x02id\x12\x19\n" +
	"\x05count\x18\x03 \x01(\rH\x00R\x05count\x88\x01\x01B\b\n" +
	"\x06_count\"5\n" +
	"\rCursorRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\x12\x0e\n" +
	"\x02id\x18\x02 \x01(\x03R\x02id\"\x16\n" +
	"\x14CursorDeleteResponse\"*\n" +
	"\x12CursorSweepRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\"+\n" +
	"\x13CursorSweepResponse\x12\x14\n" +
	"\x05freed\x18\x01 \x01(\x04R\x05freed\";\n" +
	"\vSearchLimit\x12\x16\n" +
	"\x06offset\x18\x01 \x01(\x04R\x06offset\x12\x14\n" +
	"\x05count\x18\x02 \x01(\x04R\x05count\"7\n" +
	"\vReturnField\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x05alias\x18\x02 \x01(\tR\x05alias\"o\n" +
	"\rNumericFilter\x12\x14\n" +
	"\x05field\x18\x01 \x01(\tR\x05field\x12#\n" +
	"\x03min\x18\x02 \x01(\v2\x11.rations.v1.BoundR\x03min\x12#\n" +
	"\x03max\x18\x03 \x01(\v2\x11.rations.v1.BoundR\x03max\"\x98\x01\n" +
	"\tSummarize\x12\x16\n" +
	"\x06fields\x18\x01 \x03(\tR\x06fields\x12\x19\n" +
	"\x05frags\x18\x02 \x01(\rH\x00R\x05frags\x88\x01\x01\x12\x15\n" +
	"\x03len\x18\x03 \x01(\rH\x01R\x03len\x88\x01\x01\x12!\n" +
	"\tseparator\x18\x04 \x01(\tH\x02R\tseparator\x88\x01\x01B\b\n" +
	"\x06_fragsB\x06\n" +
	"\x04_lenB\f\n" +
	"\n" +
	"_separator\"M\n" +
	"\tHighlight\x12\x16\n" +
	"\x06fields\x18\x01 \x03(\tR\x06fields\x12\x12\n" +
	"\x04open\x18\x02 \x01(\tR\x04open\x12\x14\n" +
	"\x05close\x18\x03 \x01(\tR\x05close\"s\n" +
	"\vFieldFilter\x12)\n" +
	"\x03tag\x18\x01 \x01(\v2\x15.rations.v1.TagFilterH\x00R\x03tag\x121\n" +
	"\x05range\x18\x02 \x01(\v2\x19.rations.v1.NumericFilterH\x00R\x05rangeB\x06\n" +
	"\x04kind\"9\n" +
	"\tTagFilter\x12\x14\n" +
	"\x05field\x18\x01 \x01(\tR\x05field\x12\x16\n" +
	"\x06values\x18\x02 \x03(\tR\x06values\"\xae\x01\n" +
	"\tTextQuery\x12\x14\n" +
	"\x05words\x18\x01 \x01(\tR\x05words\x12\x16\n" +
	"\x06fields\x18\x02 \x03(\tR\x06fields\x128\n" +
	"\banalyzer\x18\x03 \x01(\v2\x17.rations.v1.AnalyzerRefH\x00R\banalyzer\x88\x01\x01\x12\x1f\n" +
	"\blanguage\x18\x04 \x01(\tH\x01R\blanguage\x88\x01\x01B\v\n" +
	"\t_analyzerB\v\n" +
	"\t_language\"\x8a\n" +
	"\n" +
	"\rSearchRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\x12\x14\n" +
	"\x05query\x18\x02 \x01(\tR\x05query\x122\n" +
	"\x05limit\x18\x03 \x01(\v2\x17.rations.v1.SearchLimitH\x00R\x05limit\x88\x01\x01\x123\n" +
	"\asort_by\x18\x04 \x01(\v2\x15.rations.v1.SortFieldH\x01R\x06sortBy\x88\x01\x01\x12<\n" +
	"\rreturn_fields\x18\x05 \x03(\v2\x17.rations.v1.ReturnFieldR\freturnFields\x12\x1d\n" +
	"\n" +
	"no_content\x18\x06 \x01(\bR\tnoContent\x12\x1f\n" +
	"\vwith_scores\x18\a \x01(\bR\n" +
	"withScores\x12#\n" +
	"\rexplain_score\x18\b \x01(\bR\fexplainScore\x12$\n" +
	"\x0ewith_sort_keys\x18\t \x01(\bR\fwithSortKeys\x12\x16\n" +
	"\x06scorer\x18\n" +
	" \x01(\tR\x06scorer\x12\x1b\n" +
	"\tin_fields\x18\v \x03(\tR\binFields\x12\x17\n" +
	"\ain_keys\x18\f \x03(\tR\x06inKeys\x123\n" +
	"\afilters\x18\r \x03(\v2\x19.rations.v1.NumericFilterR\afilters\x12=\n" +
	"\x06params\x18\x0e \x03(\v2%.rations.v1.SearchRequest.ParamsEntryR\x06params\x12\x1d\n" +
	"\adialect\x18\x0f \x01(\rH\x02R\adialect\x88\x01\x01\x12\x1a\n" +
	"\bverbatim\x18\x10 \x01(\bR\bverbatim\x12\x17\n" +
	"\x04slop\x18\x11 \x01(\rH\x03R\x04slop\x88\x01\x01\x12\x19\n" +
	"\bin_order\x18\x12 \x01(\bR\ainOrder\x128\n" +
	"\tsummarize\x18\x13 \x01(\v2\x15.rations.v1.SummarizeH\x04R\tsummarize\x88\x01\x01\x128\n" +
	"\thighlight\x18\x14 \x01(\v2\x15.rations.v1.HighlightH\x05R\thighlight\x88\x01\x01\x12\x1a\n" +
	"\blanguage\x18\x15 \x01(\tR\blanguage\x12\"\n" +
	"\n" +
	"timeout_ms\x18\x16 \x01(\x04H\x06R\ttimeoutMs\x88\x01\x01\x12&\n" +
	"\x0fwith_page_token\x18\x17 \x01(\bR\rwithPageToken\x12\x14\n" +
	"\x05after\x18\x18 \x01(\fR\x05after\x12<\n" +
	"\rfield_filters\x18\x19 \x03(\v2\x17.rations.v1.FieldFilterR\ffieldFilters\x12.\n" +
	"\x04text\x18\x1a \x01(\v2\x15.rations.v1.TextQueryH\aR\x04text\x88\x01\x01\x12\"\n" +
	"\n" +
	"key_prefix\x18\x1b \x01(\tH\bR\tkeyPrefix\x88\x01\x01\x122\n" +
	"\x06should\x18\x1c \x01(\v2\x15.rations.v1.TextQueryH\tR\x06should\x88\x01\x01\x1a9\n" +
	"\vParamsEntry\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05value\x18\x02 \x01(\fR\x05value:\x028\x01B\b\n" +
	"\x06_limitB\n" +
	"\n" +
	"\b_sort_byB\n" +
	"\n" +
	"\b_dialectB\a\n" +
	"\x05_slopB\f\n" +
	"\n" +
	"_summarizeB\f\n" +
	"\n" +
	"_highlightB\r\n" +
	"\v_timeout_msB\a\n" +
	"\x05_textB\r\n" +
	"\v_key_prefixB\t\n" +
	"\a_should\"`\n" +
	"\x10ScoreExplanation\x12\x12\n" +
	"\x04text\x18\x01 \x01(\tR\x04text\x128\n" +
	"\bchildren\x18\x02 \x03(\v2\x1c.rations.v1.ScoreExplanationR\bchildren\"A\n" +
	"\aSortKey\x12\x18\n" +
	"\x06number\x18\x01 \x01(\x01H\x00R\x06number\x12\x14\n" +
	"\x04text\x18\x02 \x01(\fH\x00R\x04textB\x06\n" +
	"\x04kind\"\x89\x02\n" +
	"\x0eSearchDocument\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x19\n" +
	"\x05score\x18\x02 \x01(\x01H\x00R\x05score\x88\x01\x01\x12C\n" +
	"\vexplanation\x18\x03 \x01(\v2\x1c.rations.v1.ScoreExplanationH\x01R\vexplanation\x88\x01\x01\x123\n" +
	"\bsort_key\x18\x04 \x01(\v2\x13.rations.v1.SortKeyH\x02R\asortKey\x88\x01\x01\x12)\n" +
	"\x06fields\x18\x05 \x03(\v2\x11.rations.v1.FieldR\x06fieldsB\b\n" +
	"\x06_scoreB\x0e\n" +
	"\f_explanationB\v\n" +
	"\t_sort_key\"\x95\x01\n" +
	"\x0eSearchResponse\x12\x14\n" +
	"\x05total\x18\x01 \x01(\x04R\x05total\x128\n" +
	"\tdocuments\x18\x02 \x03(\v2\x1a.rations.v1.SearchDocumentR\tdocuments\x12\x1d\n" +
	"\n" +
	"page_token\x18\x03 \x01(\fR\tpageToken\x12\x14\n" +
	"\x05index\x18\x04 \x01(\tR\x05index\"\"\n" +
	"\x0eHashKeyRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\":\n" +
	"\x10HashFieldRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05field\x18\x02 \x01(\tR\x05field\"U\n" +
	"\x15HashFieldValueRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05field\x18\x02 \x01(\tR\x05field\x12\x14\n" +
	"\x05value\x18\x03 \x01(\fR\x05value\"M\n" +
	"\x0eHashSetRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12)\n" +
	"\x06fields\x18\x02 \x03(\v2\x11.rations.v1.FieldR\x06fields\"'\n" +
	"\x0fHashSetResponse\x12\x14\n" +
	"\x05added\x18\x01 \x01(\x04R\x05added\"H\n" +
	"\tHashEntry\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12)\n" +
	"\x06fields\x18\x02 \x03(\v2\x11.rations.v1.FieldR\x06fields\"E\n" +
	"\x12HashSetManyRequest\x12/\n" +
	"\aentries\x18\x01 \x03(\v2\x15.rations.v1.HashEntryR\aentries\"\x84\x01\n" +
	"\x13HashSetManyResponse\x12\x18\n" +
	"\awritten\x18\x01 \x01(\x04R\awritten\x12\x1d\n" +
	"\n" +
	"new_fields\x18\x02 \x01(\x04R\tnewFields\x124\n" +
	"\brejected\x18\x03 \x03(\v2\x18.rations.v1.RejectedHashR\brejected\":\n" +
	"\fRejectedHash\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x18\n" +
	"\amessage\x18\x02 \x01(\tR\amessage\"8\n" +
	"\x0eHashGetRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05field\x18\x02 \x01(\tR\x05field\"=\n" +
	"\x0fHashGetResponse\x12\x14\n" +
	"\x05found\x18\x01 \x01(\bR\x05found\x12\x14\n" +
	"\x05value\x18\x02 \x01(\fR\x05value\">\n" +
	"\x12HashGetManyRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x16\n" +
	"\x06fields\x18\x02 \x03(\tR\x06fields\";\n" +
	"\rOptionalValue\x12\x14\n" +
	"\x05found\x18\x01 \x01(\bR\x05found\x12\x14\n" +
	"\x05value\x18\x02 \x01(\fR\x05value\"H\n" +
	"\x13HashGetManyResponse\x121\n" +
	"\x06values\x18\x01 \x03(\v2\x19.rations.v1.OptionalValueR\x06values\"?\n" +
	"\x12HashGetAllResponse\x12)\n" +
	"\x06fields\x18\x01 \x03(\v2\x11.rations.v1.FieldR\x06fields\"=\n" +
	"\x11HashRemoveRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x16\n" +
	"\x06fields\x18\x02 \x03(\tR\x06fields\".\n" +
	"\x12HashRemoveResponse\x12\x18\n" +
	"\aremoved\x18\x01 \x01(\x04R\aremoved\"+\n" +
	"\x17HashSetIfAbsentResponse\x12\x10\n" +
	"\x03set\x18\x01 \x01(\bR\x03set\")\n" +
	"\x0fHashHasResponse\x12\x16\n" +
	"\x06exists\x18\x01 \x01(\bR\x06exists\"#\n" +
	"\x0fHashLenResponse\x12\x10\n" +
	"\x03len\x18\x01 \x01(\x04R\x03len\".\n" +
	"\x16HashFieldNamesResponse\x12\x14\n" +
	"\x05names\x18\x01 \x03(\tR\x05names\"1\n" +
	"\x17HashFieldValuesResponse\x12\x16\n" +
	"\x06values\x18\x01 \x03(\fR\x06values\"N\n" +
	"\x14HashIncrementRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05field\x18\x02 \x01(\tR\x05field\x12\x0e\n" +
	"\x02by\x18\x03 \x01(\x12R\x02by\"-\n" +
	"\x15HashIncrementResponse\x12\x14\n" +
	"\x05value\x18\x01 \x01(\x12R\x05value\"S\n" +
	"\x19HashIncrementFloatRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x14\n" +
	"\x05field\x18\x02 \x01(\tR\x05field\x12\x0e\n" +
	"\x02by\x18\x03 \x01(\x01R\x02by\"2\n" +
	"\x1aHashIncrementFloatResponse\x12\x14\n" +
	"\x05value\x18\x01 \x01(\tR\x05value\"q\n" +
	"\x17HashRandomFieldsRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x19\n" +
	"\x05count\x18\x02 \x01(\x12H\x00R\x05count\x88\x01\x01\x12\x1f\n" +
	"\vwith_values\x18\x03 \x01(\bR\n" +
	"withValuesB\b\n" +
	"\x06_count\"d\n" +
	"\x19HashFieldsMatchingRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x18\n" +
	"\apattern\x18\x02 \x01(\tR\apattern\x12\x1b\n" +
	"\tno_values\x18\x03 \x01(\bR\bnoValues\"?\n" +
	"\x12HashFieldsResponse\x12)\n" +
	"\x06fields\x18\x01 \x03(\v2\x11.rations.v1.FieldR\x06fields\"!\n" +
	"\vKeysRequest\x12\x12\n" +
	"\x04keys\x18\x01 \x03(\tR\x04keys\"(\n" +
	"\x10KeyCountResponse\x12\x14\n" +
	"\x05count\x18\x01 \x01(\x04R\x05count\"+\n" +
	"\x0fListKeysRequest\x12\x18\n" +
	"\apattern\x18\x01 \x01(\tR\apattern\"&\n" +
	"\x10ListKeysResponse\x12\x12\n" +
	"\x04keys\x18\x01 \x03(\tR\x04keys\">\n" +
	"\x10ExpireKeyRequest\x12\x10\n" +
	"\x03key\x18\x01 \x01(\tR\x03key\x12\x18\n" +
	"\aseconds\x18\x02 \x01(\x12R\aseconds\"+\n" +
	"\x0fAppliedResponse\x12\x18\n" +
	"\aapplied\x18\x01 \x01(\bR\aapplied\"h\n" +
	"\x0eKeyTtlResponse\x12\x14\n" +
	"\x05found\x18\x01 \x01(\bR\x05found\x12\x1d\n" +
	"\n" +
	"has_expiry\x18\x02 \x01(\bR\thasExpiry\x12!\n" +
	"\fremaining_ms\x18\x03 \x01(\x04R\vremainingMs\"\xba\x04\n" +
	"\n" +
	"IndexField\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x05alias\x18\x02 \x01(\tR\x05alias\x12.\n" +
	"\x04type\x18\x03 \x01(\x0e2\x1a.rations.v1.IndexFieldTypeR\x04type\x12\x1a\n" +
	"\bsortable\x18\x04 \x01(\bR\bsortable\x12\x10\n" +
	"\x03unf\x18\x05 \x01(\bR\x03unf\x12\x19\n" +
	"\bno_index\x18\x06 \x01(\bR\anoIndex\x12\x1c\n" +
	"\tseparator\x18\a \x01(\tR\tseparator\x12%\n" +
	"\x0ecase_sensitive\x18\b \x01(\bR\rcaseSensitive\x12\x1f\n" +
	"\vindex_empty\x18\t \x01(\bR\n" +
	"indexEmpty\x12#\n" +
	"\rindex_missing\x18\n" +
	" \x01(\bR\findexMissing\x12\x17\n" +
	"\ano_stem\x18\v \x01(\bR\x06noStem\x12\x1b\n" +
	"\x06weight\x18\f \x01(\x01H\x00R\x06weight\x88\x01\x01\x12(\n" +
	"\x10with_suffix_trie\x18\r \x01(\bR\x0ewithSuffixTrie\x12\x1f\n" +
	"\banalyzer\x18\x0e \x01(\tH\x01R\banalyzer\x88\x01\x01\x127\n" +
	"\tlanguages\x18\x0f \x03(\v2\x19.rations.v1.FieldLanguageR\tlanguages\x12\x1f\n" +
	"\blanguage\x18\x10 \x01(\tH\x02R\blanguage\x88\x01\x01B\t\n" +
	"\a_weightB\v\n" +
	"\t_analyzerB\v\n" +
	"\t_language\"?\n" +
	"\rFieldLanguage\x12\x12\n" +
	"\x04code\x18\x01 \x01(\tR\x04code\x12\x1a\n" +
	"\banalyzer\x18\x02 \x01(\tR\banalyzer\"\xb8\x02\n" +
	"\x11AnalyzerTokenizer\x12\x1c\n" +
	"\bstandard\x18\x01 \x01(\bH\x00R\bstandard\x12\x1a\n" +
	"\akeyword\x18\x02 \x01(\bH\x00R\akeyword\x12-\n" +
	"\x05ngram\x18\x03 \x01(\v2\x15.rations.v1.GramSizesH\x00R\x05ngram\x126\n" +
	"\n" +
	"edge_ngram\x18\x04 \x01(\v2\x15.rations.v1.GramSizesH\x00R\tedgeNgram\x129\n" +
	"\vregex_split\x18\x05 \x01(\v2\x16.rations.v1.RegexSplitH\x00R\n" +
	"regexSplit\x12?\n" +
	"\rregex_capture\x18\x06 \x01(\v2\x18.rations.v1.RegexCaptureH\x00R\fregexCaptureB\x06\n" +
	"\x04kind\"/\n" +
	"\tGramSizes\x12\x10\n" +
	"\x03min\x18\x01 \x01(\rR\x03min\x12\x10\n" +
	"\x03max\x18\x02 \x01(\rR\x03max\"&\n" +
	"\n" +
	"RegexSplit\x12\x18\n" +
	"\apattern\x18\x01 \x01(\tR\apattern\">\n" +
	"\fRegexCapture\x12\x18\n" +
	"\apattern\x18\x01 \x01(\tR\apattern\x12\x14\n" +
	"\x05group\x18\x02 \x01(\rR\x05group\"\x87\x01\n" +
	"\x12AnalyzerDefinition\x12;\n" +
	"\ttokenizer\x18\x01 \x01(\v2\x1d.rations.v1.AnalyzerTokenizerR\ttokenizer\x124\n" +
	"\afilters\x18\x02 \x03(\x0e2\x1a.rations.v1.AnalyzerFilterR\afilters\"c\n" +
	"\rNamedAnalyzer\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12>\n" +
	"\n" +
	"definition\x18\x02 \x01(\v2\x1e.rations.v1.AnalyzerDefinitionR\n" +
	"definition\"\x9e\x01\n" +
	"\vAnalyzerRef\x12\x1a\n" +
	"\abuiltin\x18\x01 \x01(\tH\x00R\abuiltin\x121\n" +
	"\x05index\x18\x02 \x01(\v2\x19.rations.v1.IndexAnalyzerH\x00R\x05index\x128\n" +
	"\x06inline\x18\x03 \x01(\v2\x1e.rations.v1.AnalyzerDefinitionH\x00R\x06inlineB\x06\n" +
	"\x04kind\"9\n" +
	"\rIndexAnalyzer\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\x12\x12\n" +
	"\x04name\x18\x02 \x01(\tR\x04name\"Y\n" +
	"\x0eAnalyzeRequest\x123\n" +
	"\banalyzer\x18\x01 \x01(\v2\x17.rations.v1.AnalyzerRefR\banalyzer\x12\x12\n" +
	"\x04text\x18\x02 \x01(\fR\x04text\"A\n" +
	"\x0fAnalyzeResponse\x12.\n" +
	"\x05terms\x18\x01 \x03(\v2\x18.rations.v1.AnalyzerTermR\x05terms\"f\n" +
	"\fAnalyzerTerm\x12\x12\n" +
	"\x04text\x18\x01 \x01(\fR\x04text\x12\x1a\n" +
	"\bposition\x18\x02 \x01(\rR\bposition\x12\x14\n" +
	"\x05start\x18\x03 \x01(\x04R\x05start\x12\x10\n" +
	"\x03end\x18\x04 \x01(\x04R\x03end\"\x82\x03\n" +
	"\x12CreateIndexRequest\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x1a\n" +
	"\bprefixes\x18\x02 \x03(\tR\bprefixes\x12\x16\n" +
	"\x06filter\x18\x03 \x01(\tR\x06filter\x12(\n" +
	"\rdefault_score\x18\x04 \x01(\x01H\x00R\fdefaultScore\x88\x01\x01\x12\x1a\n" +
	"\blanguage\x18\x05 \x01(\tR\blanguage\x12G\n" +
	"\x0fstorage_options\x18\x06 \x03(\x0e2\x1e.rations.v1.IndexStorageOptionR\x0estorageOptions\x12.\n" +
	"\x06fields\x18\a \x03(\v2\x16.rations.v1.IndexFieldR\x06fields\x127\n" +
	"\tanalyzers\x18\b \x03(\v2\x19.rations.v1.NamedAnalyzerR\tanalyzers\x12\x1a\n" +
	"\bpriority\x18\t \x01(\x05R\bpriorityB\x10\n" +
	"\x0e_default_score\"\x15\n" +
	"\x13CreateIndexResponse\"^\n" +
	"\x11AlterIndexRequest\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x125\n" +
	"\n" +
	"add_fields\x18\x02 \x03(\v2\x16.rations.v1.IndexFieldR\taddFields\"\x14\n" +
	"\x12AlterIndexResponse\"Z\n" +
	"\x16SetSynonymGroupRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\x12\x14\n" +
	"\x05group\x18\x02 \x01(\tR\x05group\x12\x14\n" +
	"\x05words\x18\x03 \x03(\tR\x05words\"\x19\n" +
	"\x17SetSynonymGroupResponse\"G\n" +
	"\x19DeleteSynonymGroupRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\x12\x14\n" +
	"\x05group\x18\x02 \x01(\tR\x05group\"\x1c\n" +
	"\x1aDeleteSynonymGroupResponse\",\n" +
	"\x14SynonymGroupsRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\"8\n" +
	"\fSynonymGroup\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x14\n" +
	"\x05words\x18\x02 \x03(\tR\x05words\"I\n" +
	"\x15SynonymGroupsResponse\x120\n" +
	"\x06groups\x18\x01 \x03(\v2\x18.rations.v1.SynonymGroupR\x06groups\"Q\n" +
	"\x10DropIndexRequest\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12)\n" +
	"\x10delete_documents\x18\x02 \x01(\bR\x0fdeleteDocuments\"\x13\n" +
	"\x11DropIndexResponse\"\x14\n" +
	"\x12ListIndexesRequest\"+\n" +
	"\x13ListIndexesResponse\x12\x14\n" +
	"\x05names\x18\x01 \x03(\tR\x05names\"%\n" +
	"\x0fGetIndexRequest\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\"\xa8\x03\n" +
	"\x10GetIndexResponse\x12\x12\n" +
	"\x04name\x18\x01 \x01(\tR\x04name\x12\x1a\n" +
	"\bprefixes\x18\x02 \x03(\tR\bprefixes\x12\x16\n" +
	"\x06filter\x18\x03 \x01(\tR\x06filter\x12#\n" +
	"\rdefault_score\x18\x04 \x01(\x01R\fdefaultScore\x12G\n" +
	"\x0fstorage_options\x18\x05 \x03(\x0e2\x1e.rations.v1.IndexStorageOptionR\x0estorageOptions\x12.\n" +
	"\x06fields\x18\x06 \x03(\v2\x16.rations.v1.IndexFieldR\x06fields\x12\x19\n" +
	"\bnum_docs\x18\a \x01(\x04R\anumDocs\x127\n" +
	"\tanalyzers\x18\b \x03(\v2\x19.rations.v1.NamedAnalyzerR\tanalyzers\x12\x1d\n" +
	"\n" +
	"data_bytes\x18\t \x01(\x04R\tdataBytes\x12\x1f\n" +
	"\vindex_bytes\x18\n" +
	" \x01(\x04R\n" +
	"indexBytes\x12\x1a\n" +
	"\bpriority\x18\v \x01(\x05R\bpriority\":\n" +
	"\fAliasRequest\x12\x14\n" +
	"\x05alias\x18\x01 \x01(\tR\x05alias\x12\x14\n" +
	"\x05index\x18\x02 \x01(\tR\x05index\"\x0f\n" +
	"\rAliasResponse\">\n" +
	"\x10TagValuesRequest\x12\x14\n" +
	"\x05index\x18\x01 \x01(\tR\x05index\x12\x14\n" +
	"\x05field\x18\x02 \x01(\tR\x05field\"+\n" +
	"\x11TagValuesResponse\x12\x16\n" +
	"\x06values\x18\x01 \x03(\fR\x06values\"$\n" +
	"\x0eForwardRequest\x12\x12\n" +
	"\x04args\x18\x01 \x03(\fR\x04args\"\xf4\x01\n" +
	"\fForwardReply\x12\x18\n" +
	"\x06simple\x18\x01 \x01(\tH\x00R\x06simple\x12\x16\n" +
	"\x05error\x18\x02 \x01(\fH\x00R\x05error\x12\x1a\n" +
	"\ainteger\x18\x03 \x01(\x03H\x00R\ainteger\x12\x14\n" +
	"\x04bulk\x18\x04 \x01(\fH\x00R\x04bulk\x12\x14\n" +
	"\x04null\x18\x05 \x01(\bH\x00R\x04null\x122\n" +
	"\x05array\x18\x06 \x01(\v2\x1a.rations.v1.ForwardRepliesH\x00R\x05array\x12.\n" +
	"\x03map\x18\a \x01(\v2\x1a.rations.v1.ForwardRepliesH\x00R\x03mapB\x06\n" +
	"\x04kind\"@\n" +
	"\x0eForwardReplies\x12.\n" +
	"\x05items\x18\x01 \x03(\v2\x18.rations.v1.ForwardReplyR\x05items\"]\n" +
	"\fPartsRequest\x12.\n" +
	"\x05query\x18\x01 \x01(\v2\x18.rations.v1.QueryRequestR\x05query\x12\x1d\n" +
	"\n" +
	"count_only\x18\x02 \x01(\bR\tcountOnly\"h\n" +
	"\rPartsResponse\x12\x14\n" +
	"\x05parts\x18\x01 \x01(\fR\x05parts\x12A\n" +
	"\vgenerations\x18\x02 \x03(\v2\x1f.rations.v1.PartitionGenerationR\vgenerations\"\xd4\x02\n" +
	"\rReplicaStatus\x12\x12\n" +
	"\x04node\x18\x01 \x01(\tR\x04node\x12\x10\n" +
	"\x03lsn\x18\x02 \x01(\x04R\x03lsn\x12\x15\n" +
	"\x06lag_ms\x18\x03 \x01(\x04R\x05lagMs\x12\x17\n" +
	"\ain_sync\x18\x04 \x01(\bR\x06inSync\x12*\n" +
	"\x11memory_used_bytes\x18\x05 \x01(\x04R\x0fmemoryUsedBytes\x120\n" +
	"\x14memory_process_bytes\x18\x06 \x01(\x04R\x12memoryProcessBytes\x12,\n" +
	"\x12memory_limit_bytes\x18\a \x01(\x04R\x10memoryLimitBytes\x121\n" +
	"\x15last_snapshot_unix_ms\x18\b \x01(\x04R\x12lastSnapshotUnixMs\x12.\n" +
	"\x13last_snapshot_error\x18\t \x01(\tR\x11lastSnapshotError\"\xc0\b\n" +
	"\x0fPartitionStatus\x12\x1c\n" +
	"\tpartition\x18\x01 \x01(\rR\tpartition\x12\x1e\n" +
	"\n" +
	"generation\x18\x02 \x01(\x04R\n" +
	"generation\x12\x16\n" +
	"\x06master\x18\x03 \x01(\tR\x06master\x125\n" +
	"\breplicas\x18\x04 \x03(\v2\x19.rations.v1.ReplicaStatusR\breplicas\x12\x1d\n" +
	"\n" +
	"master_lsn\x18\x05 \x01(\x04R\tmasterLsn\x12*\n" +
	"\x11last_uploaded_lsn\x18\x06 \x01(\x04R\x0flastUploadedLsn\x12,\n" +
	"\x12last_change_reason\x18\a \x01(\tR\x10lastChangeReason\x12-\n" +
	"\x13last_change_unix_ms\x18\b \x01(\x04R\x10lastChangeUnixMs\x12#\n" +
	"\rupload_errors\x18\t \x01(\x04R\fuploadErrors\x12*\n" +
	"\x11last_upload_error\x18\n" +
	" \x01(\tR\x0flastUploadError\x12&\n" +
	"\x0flast_change_lsn\x18\v \x01(\x04R\rlastChangeLsn\x12\x1c\n" +
	"\trestoring\x18\f \x01(\bR\trestoring\x12!\n" +
	"\frestore_note\x18\r \x01(\tR\vrestoreNote\x12?\n" +
	"\x1cwaiting_for_eligible_replica\x18\x0e \x01(\bR\x19waitingForEligibleReplica\x12*\n" +
	"\x11memory_used_bytes\x18\x0f \x01(\x04R\x0fmemoryUsedBytes\x120\n" +
	"\x14memory_process_bytes\x18\x10 \x01(\x04R\x12memoryProcessBytes\x12,\n" +
	"\x12memory_limit_bytes\x18\x11 \x01(\x04R\x10memoryLimitBytes\x12%\n" +
	"\x0ewrites_refused\x18\x12 \x01(\bR\rwritesRefused\x12(\n" +
	"\x10memory_log_bytes\x18\x13 \x01(\x04R\x0ememoryLogBytes\x12-\n" +
	"\x05split\x18\x14 \x01(\v2\x17.rations.v1.SplitStatusR\x05split\x12,\n" +
	"\x12memory_guard_bytes\x18\x15 \x01(\x04R\x10memoryGuardBytes\x12\x14\n" +
	"\x05slots\x18\x16 \x01(\rR\x05slots\x12\x1a\n" +
	"\bcleaning\x18\x17 \x01(\bR\bcleaning\x121\n" +
	"\x15last_snapshot_unix_ms\x18\x18 \x01(\x04R\x12lastSnapshotUnixMs\x12.\n" +
	"\x13last_snapshot_error\x18\x19 \x01(\tR\x11lastSnapshotError\x12.\n" +
	"\x13memory_cached_bytes\x18\x1a \x01(\x04R\x11memoryCachedBytes\"\xb6\x01\n" +
	"\vSplitStatus\x120\n" +
	"\x04step\x18\x01 \x01(\x0e2\x1c.rations.v1.SplitStatus.StepR\x04step\x12\x0e\n" +
	"\x02to\x18\x02 \x01(\rR\x02to\x12\x1d\n" +
	"\n" +
	"copied_lsn\x18\x03 \x01(\x04R\tcopiedLsn\"F\n" +
	"\x04Step\x12\x14\n" +
	"\x10STEP_UNSPECIFIED\x10\x00\x12\v\n" +
	"\aCOPYING\x10\x01\x12\r\n" +
	"\tSWITCHING\x10\x02\x12\f\n" +
	"\bCLEANING\x10\x03\"T\n" +
	"\x15ClusterStatusResponse\x12;\n" +
	"\n" +
	"partitions\x18\x01 \x03(\v2\x1b.rations.v1.PartitionStatusR\n" +
	"partitions\"8\n" +
	"\x11SplitCheckRequest\x12#\n" +
	"\rtable_version\x18\x01 \x01(\x04R\ftableVersion\"\xba\x01\n" +
	"\x0fSplitCheckReply\x12\x14\n" +
	"\x05ready\x18\x01 \x01(\bR\x05ready\x12\x14\n" +
	"\x05leads\x18\x02 \x01(\bR\x05leads\x12\x1a\n" +
	"\bcleaning\x18\x03 \x01(\bR\bcleaning\x12\x1d\n" +
	"\n" +
	"data_bytes\x18\x04 \x01(\x04R\tdataBytes\x12\x1f\n" +
	"\vguard_bytes\x18\x05 \x01(\x04R\n" +
	"guardBytes\x12\x1f\n" +
	"\vsaves_table\x18\x06 \x01(\bR\n" +
	"savesTable\"\x98\x02\n" +
	"\x0fCopyStepRequest\x124\n" +
	"\x04step\x18\x01 \x01(\x0e2 .rations.v1.CopyStepRequest.StepR\x04step\x12\x14\n" +
	"\x05slots\x18\x02 \x03(\rR\x05slots\x12\x12\n" +
	"\x04term\x18\x03 \x01(\x04R\x04term\x12\x14\n" +
	"\x05epoch\x18\x04 \x01(\x04R\x05epoch\x12\x10\n" +
	"\x03lsn\x18\x05 \x01(\x04R\x03lsn\x12\x0e\n" +
	"\x02id\x18\x06 \x01(\x04R\x02id\x12\x17\n" +
	"\await_ms\x18\a \x01(\x04R\x06waitMs\x12#\n" +
	"\rtable_version\x18\b \x01(\x04R\ftableVersion\"/\n" +
	"\x04Step\x12\a\n" +
	"\x03ASK\x10\x00\x12\a\n" +
	"\x03END\x10\x01\x12\n" +
	"\n" +
	"\x06RESUME\x10\x02\x12\t\n" +
	"\x05MOVED\x10\x03\"w\n" +
	"\rCopyStepReply\x12\x1d\n" +
	"\n" +
	"copied_lsn\x18\x01 \x01(\x04R\tcopiedLsn\x12\x14\n" +
	"\x05ended\x18\x02 \x01(\x04R\x05ended\x12\x19\n" +
	"\bin_store\x18\x03 \x01(\bR\ainStore\x12\x16\n" +
	"\x06loaded\x18\x04 \x01(\bR\x06loaded\"^\n" +
	"\x10CopySlotsRequest\x12\x14\n" +
	"\x05slots\x18\x01 \x03(\rR\x05slots\x124\n" +
	"\x16entries_between_shards\x18\x02 \x01(\bR\x14entriesBetweenShards\"\xfb\x02\n" +
	"\rAppliedReport\x12\x12\n" +
	"\x04node\x18\x01 \x01(\tR\x04node\x12\x1f\n" +
	"\vapplied_lsn\x18\x02 \x01(\x04R\n" +
	"appliedLsn\x12\x1a\n" +
	"\binstance\x18\x03 \x01(\x04R\binstance\x12\x12\n" +
	"\x04term\x18\x04 \x01(\x04R\x04term\x12*\n" +
	"\x11memory_used_bytes\x18\x05 \x01(\x04R\x0fmemoryUsedBytes\x120\n" +
	"\x14memory_process_bytes\x18\x06 \x01(\x04R\x12memoryProcessBytes\x12,\n" +
	"\x12memory_limit_bytes\x18\a \x01(\x04R\x10memoryLimitBytes\x121\n" +
	"\x15last_snapshot_unix_ms\x18\b \x01(\x04R\x12lastSnapshotUnixMs\x12.\n" +
	"\x13last_snapshot_error\x18\t \x01(\tR\x11lastSnapshotError\x12\x16\n" +
	"\x06number\x18\n" +
	" \x01(\x04R\x06number\"^\n" +
	"\n" +
	"AppliedAck\x12\x17\n" +
	"\ain_sync\x18\x01 \x01(\bR\x06inSync\x12\x12\n" +
	"\x04term\x18\x02 \x01(\x04R\x04term\x12#\n" +
	"\rlease_renewal\x18\x03 \x01(\tR\fleaseRenewal\"\xfd\x01\n" +
	"\x12ReplicationRequest\x12\x19\n" +
	"\bfrom_lsn\x18\x01 \x01(\x04R\afromLsn\x12\x1b\n" +
	"\tfull_sync\x18\x02 \x01(\bR\bfullSync\x12\x12\n" +
	"\x04term\x18\x03 \x01(\x04R\x04term\x12\x1b\n" +
	"\tdata_term\x18\x04 \x01(\x04R\bdataTerm\x12\x14\n" +
	"\x05epoch\x18\x05 \x01(\x04R\x05epoch\x124\n" +
	"\x16entries_between_shards\x18\x06 \x01(\bR\x14entriesBetweenShards\x122\n" +
	"\x15snapshot_reflects_lsn\x18\a \x01(\x04R\x13snapshotReflectsLsn\"\xe1\x02\n" +
	"\x12ReplicationMessage\x12B\n" +
	"\x0esnapshot_chunk\x18\x01 \x01(\v2\x19.rations.v1.SnapshotChunkH\x00R\rsnapshotChunk\x12<\n" +
	"\fsnapshot_end\x18\x02 \x01(\v2\x17.rations.v1.SnapshotEndH\x00R\vsnapshotEnd\x12/\n" +
	"\aentries\x18\x03 \x01(\v2\x13.rations.v1.EntriesH\x00R\aentries\x12\x12\n" +
	"\x04term\x18\x04 \x01(\x04R\x04term\x12\x14\n" +
	"\x05epoch\x18\x05 \x01(\x04R\x05epoch\x12#\n" +
	"\rtable_version\x18\x06 \x01(\x04R\ftableVersion\x12\x19\n" +
	"\bclock_ms\x18\a \x01(\x04R\aclockMs\x12#\n" +
	"\rlease_renewal\x18\b \x01(\tR\fleaseRenewalB\t\n" +
	"\amessage\"7\n" +
	"\rSnapshotChunk\x12\x12\n" +
	"\x04data\x18\x01 \x01(\fR\x04data\x12\x12\n" +
	"\x04copy\x18\x02 \x01(\bR\x04copy\"K\n" +
	"\vSnapshotEnd\x12!\n" +
	"\ftail_entries\x18\x01 \x01(\x04R\vtailEntries\x12\x19\n" +
	"\bnext_lsn\x18\x02 \x01(\x04R\anextLsn\">\n" +
	"\aEntries\x12\x18\n" +
	"\aentries\x18\x01 \x03(\fR\aentries\x12\x19\n" +
	"\bnext_lsn\x18\x02 \x01(\x04R\anextLsn\"9\n" +
	"\x0fIsolationTarget\x12\x12\n" +
	"\x04node\x18\x01 \x01(\tR\x04node\x12\x12\n" +
	"\x04term\x18\x02 \x01(\x04R\x04term\"\x11\n" +
	"\x0fIsolationResult*J\n" +
	"\x04Acks\x12\x14\n" +
	"\x10ACKS_UNSPECIFIED\x10\x00\x12\r\n" +
	"\tACKS_NONE\x10\x01\x12\x0f\n" +
	"\vACKS_LEADER\x10\x02\x12\f\n" +
	"\bACKS_ALL\x10\x03*m\n" +
	"\x0eReadPreference\x12\x1f\n" +
	"\x1bREAD_PREFERENCE_UNSPECIFIED\x10\x00\x12\x1a\n" +
	"\x16READ_PREFERENCE_MASTER\x10\x01\x12\x1e\n" +
	"\x1aREAD_PREFERENCE_REPLICA_OK\x10\x02*h\n" +
	"\tFieldType\x12\x1a\n" +
	"\x16FIELD_TYPE_UNSPECIFIED\x10\x00\x12\x13\n" +
	"\x0fFIELD_TYPE_TEXT\x10\x01\x12\x16\n" +
	"\x12FIELD_TYPE_NUMERIC\x10\x02\x12\x12\n" +
	"\x0eFIELD_TYPE_TAG\x10\x03*=\n" +
	"\x05Order\x12\x15\n" +
	"\x11ORDER_UNSPECIFIED\x10\x00\x12\r\n" +
	"\tORDER_ASC\x10\x01\x12\x0e\n" +
	"\n" +
	"ORDER_DESC\x10\x02*\x85\x01\n" +
	"\x0eIndexFieldType\x12 \n" +
	"\x1cINDEX_FIELD_TYPE_UNSPECIFIED\x10\x00\x12\x19\n" +
	"\x15INDEX_FIELD_TYPE_TEXT\x10\x01\x12\x18\n" +
	"\x14INDEX_FIELD_TYPE_TAG\x10\x02\x12\x1c\n" +
	"\x18INDEX_FIELD_TYPE_NUMERIC\x10\x03*\xbb\x01\n" +
	"\x0eAnalyzerFilter\x12\x1f\n" +
	"\x1bANALYZER_FILTER_UNSPECIFIED\x10\x00\x12\x1d\n" +
	"\x19ANALYZER_FILTER_LOWERCASE\x10\x01\x12%\n" +
	"!ANALYZER_FILTER_ENGLISH_STOPWORDS\x10\x02\x12 \n" +
	"\x1cANALYZER_FILTER_ENGLISH_STEM\x10\x03\x12 \n" +
	"\x1cANALYZER_FILTER_FOLD_ACCENTS\x10\x04*\xf0\x01\n" +
	"\x12IndexStorageOption\x12$\n" +
	" INDEX_STORAGE_OPTION_UNSPECIFIED\x10\x00\x12(\n" +
	"$INDEX_STORAGE_OPTION_MAX_TEXT_FIELDS\x10\x01\x12#\n" +
	"\x1fINDEX_STORAGE_OPTION_NO_OFFSETS\x10\x02\x12\x1e\n" +
	"\x1aINDEX_STORAGE_OPTION_NO_HL\x10\x03\x12\"\n" +
	"\x1eINDEX_STORAGE_OPTION_NO_FIELDS\x10\x04\x12!\n" +
	"\x1dINDEX_STORAGE_OPTION_NO_FREQS\x10\x052\xdb\x06\n" +
	"\x04Data\x12>\n" +
	"\x06Insert\x12\x19.rations.v1.InsertRequest\x1a\x19.rations.v1.WriteResponse\x12?\n" +
	"\aReplace\x12\x19.rations.v1.InsertRequest\x1a\x19.rations.v1.WriteResponse\x12D\n" +
	"\tSetFields\x12\x1c.rations.v1.SetFieldsRequest\x1a\x19.rations.v1.WriteResponse\x12Q\n" +
	"\fRemoveFields\x12\x1f.rations.v1.RemoveFieldsRequest\x1a .rations.v1.RemoveFieldsResponse\x12<\n" +
	"\x06Delete\x12\x16.rations.v1.KeyRequest\x1a\x1a.rations.v1.DeleteResponse\x126\n" +
	"\x03Get\x12\x16.rations.v1.GetRequest\x1a\x17.rations.v1.GetResponse\x12?\n" +
	"\x06Exists\x12\x19.rations.v1.ExistsRequest\x1a\x1a.rations.v1.ExistsResponse\x12?\n" +
	"\x06Expire\x12\x19.rations.v1.ExpireRequest\x1a\x1a.rations.v1.ExpireResponse\x12>\n" +
	"\aPersist\x12\x16.rations.v1.KeyRequest\x1a\x1b.rations.v1.PersistResponse\x126\n" +
	"\x03Ttl\x12\x16.rations.v1.TtlRequest\x1a\x17.rations.v1.TtlResponse\x12M\n" +
	"\n" +
	"WriteBatch\x12\x1d.rations.v1.WriteBatchRequest\x1a\x1e.rations.v1.WriteBatchResponse(\x01\x12<\n" +
	"\x05Query\x12\x18.rations.v1.QueryRequest\x1a\x19.rations.v1.QueryResponse\x12<\n" +
	"\x05Count\x12\x18.rations.v1.CountRequest\x1a\x19.rations.v1.CountResponse2\xf1\x02\n" +
	"\x05Admin\x12]\n" +
	"\x10CreateCollection\x12#.rations.v1.CreateCollectionRequest\x1a$.rations.v1.CreateCollectionResponse\x12W\n" +
	"\x0eDropCollection\x12!.rations.v1.DropCollectionRequest\x1a\".rations.v1.DropCollectionResponse\x12Z\n" +
	"\x0fListCollections\x12\".rations.v1.ListCollectionsRequest\x1a#.rations.v1.ListCollectionsResponse\x12T\n" +
	"\rClusterStatus\x12 .rations.v1.ClusterStatusRequest\x1a!.rations.v1.ClusterStatusResponse2\xf1\x1b\n" +
	"\aRations\x12N\n" +
	"\vCreateIndex\x12\x1e.rations.v1.CreateIndexRequest\x1a\x1f.rations.v1.CreateIndexResponse\x12K\n" +
	"\n" +
	"AlterIndex\x12\x1d.rations.v1.AlterIndexRequest\x1a\x1e.rations.v1.AlterIndexResponse\x12Z\n" +
	"\x0fSetSynonymGroup\x12\".rations.v1.SetSynonymGroupRequest\x1a#.rations.v1.SetSynonymGroupResponse\x12c\n" +
	"\x12DeleteSynonymGroup\x12%.rations.v1.DeleteSynonymGroupRequest\x1a&.rations.v1.DeleteSynonymGroupResponse\x12T\n" +
	"\rSynonymGroups\x12 .rations.v1.SynonymGroupsRequest\x1a!.rations.v1.SynonymGroupsResponse\x12H\n" +
	"\tDropIndex\x12\x1c.rations.v1.DropIndexRequest\x1a\x1d.rations.v1.DropIndexResponse\x12N\n" +
	"\vListIndexes\x12\x1e.rations.v1.ListIndexesRequest\x1a\x1f.rations.v1.ListIndexesResponse\x12E\n" +
	"\bGetIndex\x12\x1b.rations.v1.GetIndexRequest\x1a\x1c.rations.v1.GetIndexResponse\x12?\n" +
	"\bAddAlias\x12\x18.rations.v1.AliasRequest\x1a\x19.rations.v1.AliasResponse\x12B\n" +
	"\vUpdateAlias\x12\x18.rations.v1.AliasRequest\x1a\x19.rations.v1.AliasResponse\x12B\n" +
	"\vDeleteAlias\x12\x18.rations.v1.AliasRequest\x1a\x19.rations.v1.AliasResponse\x12H\n" +
	"\tTagValues\x12\x1c.rations.v1.TagValuesRequest\x1a\x1d.rations.v1.TagValuesResponse\x12B\n" +
	"\aAnalyze\x12\x1a.rations.v1.AnalyzeRequest\x1a\x1b.rations.v1.AnalyzeResponse\x12B\n" +
	"\aHashSet\x12\x1a.rations.v1.HashSetRequest\x1a\x1b.rations.v1.HashSetResponse\x12N\n" +
	"\vHashSetMany\x12\x1e.rations.v1.HashSetManyRequest\x1a\x1f.rations.v1.HashSetManyResponse\x12B\n" +
	"\aHashGet\x12\x1a.rations.v1.HashGetRequest\x1a\x1b.rations.v1.HashGetResponse\x12N\n" +
	"\vHashGetMany\x12\x1e.rations.v1.HashGetManyRequest\x1a\x1f.rations.v1.HashGetManyResponse\x12H\n" +
	"\n" +
	"HashGetAll\x12\x1a.rations.v1.HashKeyRequest\x1a\x1e.rations.v1.HashGetAllResponse\x12K\n" +
	"\n" +
	"HashRemove\x12\x1d.rations.v1.HashRemoveRequest\x1a\x1e.rations.v1.HashRemoveResponse\x12Y\n" +
	"\x0fHashSetIfAbsent\x12!.rations.v1.HashFieldValueRequest\x1a#.rations.v1.HashSetIfAbsentResponse\x12D\n" +
	"\aHashHas\x12\x1c.rations.v1.HashFieldRequest\x1a\x1b.rations.v1.HashHasResponse\x12B\n" +
	"\aHashLen\x12\x1a.rations.v1.HashKeyRequest\x1a\x1b.rations.v1.HashLenResponse\x12P\n" +
	"\x0eHashFieldNames\x12\x1a.rations.v1.HashKeyRequest\x1a\".rations.v1.HashFieldNamesResponse\x12R\n" +
	"\x0fHashFieldValues\x12\x1a.rations.v1.HashKeyRequest\x1a#.rations.v1.HashFieldValuesResponse\x12I\n" +
	"\fHashFieldLen\x12\x1c.rations.v1.HashFieldRequest\x1a\x1b.rations.v1.HashLenResponse\x12T\n" +
	"\rHashIncrement\x12 .rations.v1.HashIncrementRequest\x1a!.rations.v1.HashIncrementResponse\x12c\n" +
	"\x12HashIncrementFloat\x12%.rations.v1.HashIncrementFloatRequest\x1a&.rations.v1.HashIncrementFloatResponse\x12W\n" +
	"\x10HashRandomFields\x12#.rations.v1.HashRandomFieldsRequest\x1a\x1e.rations.v1.HashFieldsResponse\x12[\n" +
	"\x12HashFieldsMatching\x12%.rations.v1.HashFieldsMatchingRequest\x1a\x1e.rations.v1.HashFieldsResponse\x12C\n" +
	"\n" +
	"DeleteKeys\x12\x17.rations.v1.KeysRequest\x1a\x1c.rations.v1.KeyCountResponse\x12B\n" +
	"\tKeyExists\x12\x17.rations.v1.KeysRequest\x1a\x1c.rations.v1.KeyCountResponse\x12E\n" +
	"\bListKeys\x12\x1b.rations.v1.ListKeysRequest\x1a\x1c.rations.v1.ListKeysResponse\x12F\n" +
	"\tExpireKey\x12\x1c.rations.v1.ExpireKeyRequest\x1a\x1b.rations.v1.AppliedResponse\x12H\n" +
	"\vExpireKeyAt\x12\x1c.rations.v1.ExpireKeyRequest\x1a\x1b.rations.v1.AppliedResponse\x12@\n" +
	"\x06KeyTtl\x12\x1a.rations.v1.HashKeyRequest\x1a\x1a.rations.v1.KeyTtlResponse\x12E\n" +
	"\n" +
	"PersistKey\x12\x1a.rations.v1.HashKeyRequest\x1a\x1b.rations.v1.AppliedResponse\x12?\n" +
	"\x06Search\x12\x19.rations.v1.SearchRequest\x1a\x1a.rations.v1.SearchResponse\x12H\n" +
	"\tAggregate\x12\x1c.rations.v1.AggregateRequest\x1a\x1d.rations.v1.AggregateResponse\x12V\n" +
	"\x0fAggregateCursor\x12\".rations.v1.AggregateCursorRequest\x1a\x1f.rations.v1.CursorBatchResponse\x12L\n" +
	"\n" +
	"CursorRead\x12\x1d.rations.v1.CursorReadRequest\x1a\x1f.rations.v1.CursorBatchResponse\x12K\n" +
	"\fCursorDelete\x12\x19.rations.v1.CursorRequest\x1a .rations.v1.CursorDeleteResponse\x12N\n" +
	"\vCursorSweep\x12\x1e.rations.v1.CursorSweepRequest\x1a\x1f.rations.v1.CursorSweepResponse\x12K\n" +
	"\n" +
	"SuggestAdd\x12\x1d.rations.v1.SuggestAddRequest\x1a\x1e.rations.v1.SuggestAddResponse\x12K\n" +
	"\n" +
	"SuggestGet\x12\x1d.rations.v1.SuggestGetRequest\x1a\x1e.rations.v1.SuggestGetResponse\x12T\n" +
	"\rSuggestDelete\x12 .rations.v1.SuggestDeleteRequest\x1a!.rations.v1.SuggestDeleteResponse\x12K\n" +
	"\n" +
	"SuggestLen\x12\x1d.rations.v1.SuggestLenRequest\x1a\x1e.rations.v1.SuggestLenResponse2\x8e\x01\n" +
	"\bInternal\x12A\n" +
	"\n" +
	"QueryParts\x12\x18.rations.v1.PartsRequest\x1a\x19.rations.v1.PartsResponse\x12?\n" +
	"\aForward\x12\x1a.rations.v1.ForwardRequest\x1a\x18.rations.v1.ForwardReply2\xf8\x02\n" +
	"\vReplication\x12J\n" +
	"\x06Stream\x12\x1e.rations.v1.ReplicationRequest\x1a\x1e.rations.v1.ReplicationMessage0\x01\x12B\n" +
	"\rReportApplied\x12\x19.rations.v1.AppliedReport\x1a\x16.rations.v1.AppliedAck\x12K\n" +
	"\tCopySlots\x12\x1c.rations.v1.CopySlotsRequest\x1a\x1e.rations.v1.ReplicationMessage0\x01\x12B\n" +
	"\bCopyStep\x12\x1b.rations.v1.CopyStepRequest\x1a\x19.rations.v1.CopyStepReply\x12H\n" +
	"\n" +
	"SplitCheck\x12\x1d.rations.v1.SplitCheckRequest\x1a\x1b.rations.v1.SplitCheckReply2\xac\x01\n" +
	"\x13PlaygroundIsolation\x12J\n" +
	"\x0ePrepareReplica\x12\x1b.rations.v1.IsolationTarget\x1a\x1b.rations.v1.IsolationResult\x12I\n" +
	"\rIsolateMaster\x12\x1b.rations.v1.IsolationTarget\x1a\x1b.rations.v1.IsolationResultB-Z+github.com/zinde-ai/rations/go/client/pb;pbb\x06proto3"

var (
	file_rations_v1_rations_proto_rawDescOnce sync.Once
	file_rations_v1_rations_proto_rawDescData []byte
)

func file_rations_v1_rations_proto_rawDescGZIP() []byte {
	file_rations_v1_rations_proto_rawDescOnce.Do(func() {
		file_rations_v1_rations_proto_rawDescData = protoimpl.X.CompressGZIP(unsafe.Slice(unsafe.StringData(file_rations_v1_rations_proto_rawDesc), len(file_rations_v1_rations_proto_rawDesc)))
	})
	return file_rations_v1_rations_proto_rawDescData
}

var file_rations_v1_rations_proto_enumTypes = make([]protoimpl.EnumInfo, 10)
var file_rations_v1_rations_proto_msgTypes = make([]protoimpl.MessageInfo, 186)
var file_rations_v1_rations_proto_goTypes = []any{
	(Acks)(0),                          // 0: rations.v1.Acks
	(ReadPreference)(0),                // 1: rations.v1.ReadPreference
	(FieldType)(0),                     // 2: rations.v1.FieldType
	(Order)(0),                         // 3: rations.v1.Order
	(IndexFieldType)(0),                // 4: rations.v1.IndexFieldType
	(AnalyzerFilter)(0),                // 5: rations.v1.AnalyzerFilter
	(IndexStorageOption)(0),            // 6: rations.v1.IndexStorageOption
	(Reducer_Kind)(0),                  // 7: rations.v1.Reducer.Kind
	(SplitStatus_Step)(0),              // 8: rations.v1.SplitStatus.Step
	(CopyStepRequest_Step)(0),          // 9: rations.v1.CopyStepRequest.Step
	(*PartitionGeneration)(nil),        // 10: rations.v1.PartitionGeneration
	(*Field)(nil),                      // 11: rations.v1.Field
	(*FieldDef)(nil),                   // 12: rations.v1.FieldDef
	(*InsertRequest)(nil),              // 13: rations.v1.InsertRequest
	(*SetFieldsRequest)(nil),           // 14: rations.v1.SetFieldsRequest
	(*RemoveFieldsRequest)(nil),        // 15: rations.v1.RemoveFieldsRequest
	(*KeyRequest)(nil),                 // 16: rations.v1.KeyRequest
	(*GetRequest)(nil),                 // 17: rations.v1.GetRequest
	(*ExistsRequest)(nil),              // 18: rations.v1.ExistsRequest
	(*TtlRequest)(nil),                 // 19: rations.v1.TtlRequest
	(*ExpireRequest)(nil),              // 20: rations.v1.ExpireRequest
	(*WriteResponse)(nil),              // 21: rations.v1.WriteResponse
	(*RemoveFieldsResponse)(nil),       // 22: rations.v1.RemoveFieldsResponse
	(*DeleteResponse)(nil),             // 23: rations.v1.DeleteResponse
	(*GetResponse)(nil),                // 24: rations.v1.GetResponse
	(*ExistsResponse)(nil),             // 25: rations.v1.ExistsResponse
	(*ExpireResponse)(nil),             // 26: rations.v1.ExpireResponse
	(*PersistResponse)(nil),            // 27: rations.v1.PersistResponse
	(*TtlResponse)(nil),                // 28: rations.v1.TtlResponse
	(*BatchRecord)(nil),                // 29: rations.v1.BatchRecord
	(*WriteBatchRequest)(nil),          // 30: rations.v1.WriteBatchRequest
	(*RejectedRecord)(nil),             // 31: rations.v1.RejectedRecord
	(*WriteBatchResponse)(nil),         // 32: rations.v1.WriteBatchResponse
	(*Filter)(nil),                     // 33: rations.v1.Filter
	(*EqFilter)(nil),                   // 34: rations.v1.EqFilter
	(*InFilter)(nil),                   // 35: rations.v1.InFilter
	(*FilterList)(nil),                 // 36: rations.v1.FilterList
	(*Bound)(nil),                      // 37: rations.v1.Bound
	(*RangeFilter)(nil),                // 38: rations.v1.RangeFilter
	(*SortField)(nil),                  // 39: rations.v1.SortField
	(*GroupSort)(nil),                  // 40: rations.v1.GroupSort
	(*Reducer)(nil),                    // 41: rations.v1.Reducer
	(*Projection)(nil),                 // 42: rations.v1.Projection
	(*FieldList)(nil),                  // 43: rations.v1.FieldList
	(*QueryRequest)(nil),               // 44: rations.v1.QueryRequest
	(*Row)(nil),                        // 45: rations.v1.Row
	(*Aggregate)(nil),                  // 46: rations.v1.Aggregate
	(*GroupValue)(nil),                 // 47: rations.v1.GroupValue
	(*Group)(nil),                      // 48: rations.v1.Group
	(*QueryResponse)(nil),              // 49: rations.v1.QueryResponse
	(*CountRequest)(nil),               // 50: rations.v1.CountRequest
	(*CountResponse)(nil),              // 51: rations.v1.CountResponse
	(*CreateCollectionRequest)(nil),    // 52: rations.v1.CreateCollectionRequest
	(*CreateCollectionResponse)(nil),   // 53: rations.v1.CreateCollectionResponse
	(*DropCollectionRequest)(nil),      // 54: rations.v1.DropCollectionRequest
	(*DropCollectionResponse)(nil),     // 55: rations.v1.DropCollectionResponse
	(*ListCollectionsRequest)(nil),     // 56: rations.v1.ListCollectionsRequest
	(*ListCollectionsResponse)(nil),    // 57: rations.v1.ListCollectionsResponse
	(*ClusterStatusRequest)(nil),       // 58: rations.v1.ClusterStatusRequest
	(*SuggestAddRequest)(nil),          // 59: rations.v1.SuggestAddRequest
	(*SuggestAddResponse)(nil),         // 60: rations.v1.SuggestAddResponse
	(*SuggestGetRequest)(nil),          // 61: rations.v1.SuggestGetRequest
	(*Suggestion)(nil),                 // 62: rations.v1.Suggestion
	(*SuggestGetResponse)(nil),         // 63: rations.v1.SuggestGetResponse
	(*SuggestDeleteRequest)(nil),       // 64: rations.v1.SuggestDeleteRequest
	(*SuggestDeleteResponse)(nil),      // 65: rations.v1.SuggestDeleteResponse
	(*SuggestLenRequest)(nil),          // 66: rations.v1.SuggestLenRequest
	(*SuggestLenResponse)(nil),         // 67: rations.v1.SuggestLenResponse
	(*AggregateLoad)(nil),              // 68: rations.v1.AggregateLoad
	(*AggregateReducer)(nil),           // 69: rations.v1.AggregateReducer
	(*AggregateGroupBy)(nil),           // 70: rations.v1.AggregateGroupBy
	(*AggregateApply)(nil),             // 71: rations.v1.AggregateApply
	(*AggregateSortKey)(nil),           // 72: rations.v1.AggregateSortKey
	(*AggregateSort)(nil),              // 73: rations.v1.AggregateSort
	(*AggregateStep)(nil),              // 74: rations.v1.AggregateStep
	(*AggregateRequest)(nil),           // 75: rations.v1.AggregateRequest
	(*AggregateCursorRequest)(nil),     // 76: rations.v1.AggregateCursorRequest
	(*AggregateValue)(nil),             // 77: rations.v1.AggregateValue
	(*AggregateList)(nil),              // 78: rations.v1.AggregateList
	(*AggregateField)(nil),             // 79: rations.v1.AggregateField
	(*AggregateRow)(nil),               // 80: rations.v1.AggregateRow
	(*AggregateResponse)(nil),          // 81: rations.v1.AggregateResponse
	(*CursorBatchResponse)(nil),        // 82: rations.v1.CursorBatchResponse
	(*CursorReadRequest)(nil),          // 83: rations.v1.CursorReadRequest
	(*CursorRequest)(nil),              // 84: rations.v1.CursorRequest
	(*CursorDeleteResponse)(nil),       // 85: rations.v1.CursorDeleteResponse
	(*CursorSweepRequest)(nil),         // 86: rations.v1.CursorSweepRequest
	(*CursorSweepResponse)(nil),        // 87: rations.v1.CursorSweepResponse
	(*SearchLimit)(nil),                // 88: rations.v1.SearchLimit
	(*ReturnField)(nil),                // 89: rations.v1.ReturnField
	(*NumericFilter)(nil),              // 90: rations.v1.NumericFilter
	(*Summarize)(nil),                  // 91: rations.v1.Summarize
	(*Highlight)(nil),                  // 92: rations.v1.Highlight
	(*FieldFilter)(nil),                // 93: rations.v1.FieldFilter
	(*TagFilter)(nil),                  // 94: rations.v1.TagFilter
	(*TextQuery)(nil),                  // 95: rations.v1.TextQuery
	(*SearchRequest)(nil),              // 96: rations.v1.SearchRequest
	(*ScoreExplanation)(nil),           // 97: rations.v1.ScoreExplanation
	(*SortKey)(nil),                    // 98: rations.v1.SortKey
	(*SearchDocument)(nil),             // 99: rations.v1.SearchDocument
	(*SearchResponse)(nil),             // 100: rations.v1.SearchResponse
	(*HashKeyRequest)(nil),             // 101: rations.v1.HashKeyRequest
	(*HashFieldRequest)(nil),           // 102: rations.v1.HashFieldRequest
	(*HashFieldValueRequest)(nil),      // 103: rations.v1.HashFieldValueRequest
	(*HashSetRequest)(nil),             // 104: rations.v1.HashSetRequest
	(*HashSetResponse)(nil),            // 105: rations.v1.HashSetResponse
	(*HashEntry)(nil),                  // 106: rations.v1.HashEntry
	(*HashSetManyRequest)(nil),         // 107: rations.v1.HashSetManyRequest
	(*HashSetManyResponse)(nil),        // 108: rations.v1.HashSetManyResponse
	(*RejectedHash)(nil),               // 109: rations.v1.RejectedHash
	(*HashGetRequest)(nil),             // 110: rations.v1.HashGetRequest
	(*HashGetResponse)(nil),            // 111: rations.v1.HashGetResponse
	(*HashGetManyRequest)(nil),         // 112: rations.v1.HashGetManyRequest
	(*OptionalValue)(nil),              // 113: rations.v1.OptionalValue
	(*HashGetManyResponse)(nil),        // 114: rations.v1.HashGetManyResponse
	(*HashGetAllResponse)(nil),         // 115: rations.v1.HashGetAllResponse
	(*HashRemoveRequest)(nil),          // 116: rations.v1.HashRemoveRequest
	(*HashRemoveResponse)(nil),         // 117: rations.v1.HashRemoveResponse
	(*HashSetIfAbsentResponse)(nil),    // 118: rations.v1.HashSetIfAbsentResponse
	(*HashHasResponse)(nil),            // 119: rations.v1.HashHasResponse
	(*HashLenResponse)(nil),            // 120: rations.v1.HashLenResponse
	(*HashFieldNamesResponse)(nil),     // 121: rations.v1.HashFieldNamesResponse
	(*HashFieldValuesResponse)(nil),    // 122: rations.v1.HashFieldValuesResponse
	(*HashIncrementRequest)(nil),       // 123: rations.v1.HashIncrementRequest
	(*HashIncrementResponse)(nil),      // 124: rations.v1.HashIncrementResponse
	(*HashIncrementFloatRequest)(nil),  // 125: rations.v1.HashIncrementFloatRequest
	(*HashIncrementFloatResponse)(nil), // 126: rations.v1.HashIncrementFloatResponse
	(*HashRandomFieldsRequest)(nil),    // 127: rations.v1.HashRandomFieldsRequest
	(*HashFieldsMatchingRequest)(nil),  // 128: rations.v1.HashFieldsMatchingRequest
	(*HashFieldsResponse)(nil),         // 129: rations.v1.HashFieldsResponse
	(*KeysRequest)(nil),                // 130: rations.v1.KeysRequest
	(*KeyCountResponse)(nil),           // 131: rations.v1.KeyCountResponse
	(*ListKeysRequest)(nil),            // 132: rations.v1.ListKeysRequest
	(*ListKeysResponse)(nil),           // 133: rations.v1.ListKeysResponse
	(*ExpireKeyRequest)(nil),           // 134: rations.v1.ExpireKeyRequest
	(*AppliedResponse)(nil),            // 135: rations.v1.AppliedResponse
	(*KeyTtlResponse)(nil),             // 136: rations.v1.KeyTtlResponse
	(*IndexField)(nil),                 // 137: rations.v1.IndexField
	(*FieldLanguage)(nil),              // 138: rations.v1.FieldLanguage
	(*AnalyzerTokenizer)(nil),          // 139: rations.v1.AnalyzerTokenizer
	(*GramSizes)(nil),                  // 140: rations.v1.GramSizes
	(*RegexSplit)(nil),                 // 141: rations.v1.RegexSplit
	(*RegexCapture)(nil),               // 142: rations.v1.RegexCapture
	(*AnalyzerDefinition)(nil),         // 143: rations.v1.AnalyzerDefinition
	(*NamedAnalyzer)(nil),              // 144: rations.v1.NamedAnalyzer
	(*AnalyzerRef)(nil),                // 145: rations.v1.AnalyzerRef
	(*IndexAnalyzer)(nil),              // 146: rations.v1.IndexAnalyzer
	(*AnalyzeRequest)(nil),             // 147: rations.v1.AnalyzeRequest
	(*AnalyzeResponse)(nil),            // 148: rations.v1.AnalyzeResponse
	(*AnalyzerTerm)(nil),               // 149: rations.v1.AnalyzerTerm
	(*CreateIndexRequest)(nil),         // 150: rations.v1.CreateIndexRequest
	(*CreateIndexResponse)(nil),        // 151: rations.v1.CreateIndexResponse
	(*AlterIndexRequest)(nil),          // 152: rations.v1.AlterIndexRequest
	(*AlterIndexResponse)(nil),         // 153: rations.v1.AlterIndexResponse
	(*SetSynonymGroupRequest)(nil),     // 154: rations.v1.SetSynonymGroupRequest
	(*SetSynonymGroupResponse)(nil),    // 155: rations.v1.SetSynonymGroupResponse
	(*DeleteSynonymGroupRequest)(nil),  // 156: rations.v1.DeleteSynonymGroupRequest
	(*DeleteSynonymGroupResponse)(nil), // 157: rations.v1.DeleteSynonymGroupResponse
	(*SynonymGroupsRequest)(nil),       // 158: rations.v1.SynonymGroupsRequest
	(*SynonymGroup)(nil),               // 159: rations.v1.SynonymGroup
	(*SynonymGroupsResponse)(nil),      // 160: rations.v1.SynonymGroupsResponse
	(*DropIndexRequest)(nil),           // 161: rations.v1.DropIndexRequest
	(*DropIndexResponse)(nil),          // 162: rations.v1.DropIndexResponse
	(*ListIndexesRequest)(nil),         // 163: rations.v1.ListIndexesRequest
	(*ListIndexesResponse)(nil),        // 164: rations.v1.ListIndexesResponse
	(*GetIndexRequest)(nil),            // 165: rations.v1.GetIndexRequest
	(*GetIndexResponse)(nil),           // 166: rations.v1.GetIndexResponse
	(*AliasRequest)(nil),               // 167: rations.v1.AliasRequest
	(*AliasResponse)(nil),              // 168: rations.v1.AliasResponse
	(*TagValuesRequest)(nil),           // 169: rations.v1.TagValuesRequest
	(*TagValuesResponse)(nil),          // 170: rations.v1.TagValuesResponse
	(*ForwardRequest)(nil),             // 171: rations.v1.ForwardRequest
	(*ForwardReply)(nil),               // 172: rations.v1.ForwardReply
	(*ForwardReplies)(nil),             // 173: rations.v1.ForwardReplies
	(*PartsRequest)(nil),               // 174: rations.v1.PartsRequest
	(*PartsResponse)(nil),              // 175: rations.v1.PartsResponse
	(*ReplicaStatus)(nil),              // 176: rations.v1.ReplicaStatus
	(*PartitionStatus)(nil),            // 177: rations.v1.PartitionStatus
	(*SplitStatus)(nil),                // 178: rations.v1.SplitStatus
	(*ClusterStatusResponse)(nil),      // 179: rations.v1.ClusterStatusResponse
	(*SplitCheckRequest)(nil),          // 180: rations.v1.SplitCheckRequest
	(*SplitCheckReply)(nil),            // 181: rations.v1.SplitCheckReply
	(*CopyStepRequest)(nil),            // 182: rations.v1.CopyStepRequest
	(*CopyStepReply)(nil),              // 183: rations.v1.CopyStepReply
	(*CopySlotsRequest)(nil),           // 184: rations.v1.CopySlotsRequest
	(*AppliedReport)(nil),              // 185: rations.v1.AppliedReport
	(*AppliedAck)(nil),                 // 186: rations.v1.AppliedAck
	(*ReplicationRequest)(nil),         // 187: rations.v1.ReplicationRequest
	(*ReplicationMessage)(nil),         // 188: rations.v1.ReplicationMessage
	(*SnapshotChunk)(nil),              // 189: rations.v1.SnapshotChunk
	(*SnapshotEnd)(nil),                // 190: rations.v1.SnapshotEnd
	(*Entries)(nil),                    // 191: rations.v1.Entries
	(*IsolationTarget)(nil),            // 192: rations.v1.IsolationTarget
	(*IsolationResult)(nil),            // 193: rations.v1.IsolationResult
	nil,                                // 194: rations.v1.AggregateRequest.ParamsEntry
	nil,                                // 195: rations.v1.SearchRequest.ParamsEntry
}
var file_rations_v1_rations_proto_depIdxs = []int32{
	2,   // 0: rations.v1.FieldDef.type:type_name -> rations.v1.FieldType
	11,  // 1: rations.v1.InsertRequest.fields:type_name -> rations.v1.Field
	0,   // 2: rations.v1.InsertRequest.acks:type_name -> rations.v1.Acks
	11,  // 3: rations.v1.SetFieldsRequest.fields:type_name -> rations.v1.Field
	0,   // 4: rations.v1.SetFieldsRequest.acks:type_name -> rations.v1.Acks
	0,   // 5: rations.v1.RemoveFieldsRequest.acks:type_name -> rations.v1.Acks
	0,   // 6: rations.v1.KeyRequest.acks:type_name -> rations.v1.Acks
	1,   // 7: rations.v1.GetRequest.read_preference:type_name -> rations.v1.ReadPreference
	1,   // 8: rations.v1.ExistsRequest.read_preference:type_name -> rations.v1.ReadPreference
	1,   // 9: rations.v1.TtlRequest.read_preference:type_name -> rations.v1.ReadPreference
	0,   // 10: rations.v1.ExpireRequest.acks:type_name -> rations.v1.Acks
	10,  // 11: rations.v1.WriteResponse.generations:type_name -> rations.v1.PartitionGeneration
	10,  // 12: rations.v1.RemoveFieldsResponse.generations:type_name -> rations.v1.PartitionGeneration
	10,  // 13: rations.v1.DeleteResponse.generations:type_name -> rations.v1.PartitionGeneration
	11,  // 14: rations.v1.GetResponse.fields:type_name -> rations.v1.Field
	10,  // 15: rations.v1.GetResponse.generations:type_name -> rations.v1.PartitionGeneration
	10,  // 16: rations.v1.ExistsResponse.generations:type_name -> rations.v1.PartitionGeneration
	10,  // 17: rations.v1.ExpireResponse.generations:type_name -> rations.v1.PartitionGeneration
	10,  // 18: rations.v1.PersistResponse.generations:type_name -> rations.v1.PartitionGeneration
	10,  // 19: rations.v1.TtlResponse.generations:type_name -> rations.v1.PartitionGeneration
	11,  // 20: rations.v1.BatchRecord.fields:type_name -> rations.v1.Field
	29,  // 21: rations.v1.WriteBatchRequest.records:type_name -> rations.v1.BatchRecord
	0,   // 22: rations.v1.WriteBatchRequest.acks:type_name -> rations.v1.Acks
	31,  // 23: rations.v1.WriteBatchResponse.rejected:type_name -> rations.v1.RejectedRecord
	10,  // 24: rations.v1.WriteBatchResponse.generations:type_name -> rations.v1.PartitionGeneration
	34,  // 25: rations.v1.Filter.eq:type_name -> rations.v1.EqFilter
	35,  // 26: rations.v1.Filter.one_of:type_name -> rations.v1.InFilter
	38,  // 27: rations.v1.Filter.range:type_name -> rations.v1.RangeFilter
	36,  // 28: rations.v1.Filter.all_of:type_name -> rations.v1.FilterList
	36,  // 29: rations.v1.Filter.any_of:type_name -> rations.v1.FilterList
	33,  // 30: rations.v1.Filter.negated:type_name -> rations.v1.Filter
	33,  // 31: rations.v1.FilterList.filters:type_name -> rations.v1.Filter
	37,  // 32: rations.v1.RangeFilter.min:type_name -> rations.v1.Bound
	37,  // 33: rations.v1.RangeFilter.max:type_name -> rations.v1.Bound
	3,   // 34: rations.v1.SortField.order:type_name -> rations.v1.Order
	3,   // 35: rations.v1.GroupSort.order:type_name -> rations.v1.Order
	7,   // 36: rations.v1.Reducer.kind:type_name -> rations.v1.Reducer.Kind
	43,  // 37: rations.v1.Projection.fields:type_name -> rations.v1.FieldList
	33,  // 38: rations.v1.QueryRequest.filter:type_name -> rations.v1.Filter
	39,  // 39: rations.v1.QueryRequest.sort:type_name -> rations.v1.SortField
	41,  // 40: rations.v1.QueryRequest.reducers:type_name -> rations.v1.Reducer
	40,  // 41: rations.v1.QueryRequest.group_sort:type_name -> rations.v1.GroupSort
	42,  // 42: rations.v1.QueryRequest.projection:type_name -> rations.v1.Projection
	1,   // 43: rations.v1.QueryRequest.read_preference:type_name -> rations.v1.ReadPreference
	11,  // 44: rations.v1.Row.fields:type_name -> rations.v1.Field
	47,  // 45: rations.v1.Group.values:type_name -> rations.v1.GroupValue
	46,  // 46: rations.v1.Group.reduced:type_name -> rations.v1.Aggregate
	45,  // 47: rations.v1.QueryResponse.rows:type_name -> rations.v1.Row
	48,  // 48: rations.v1.QueryResponse.groups:type_name -> rations.v1.Group
	10,  // 49: rations.v1.QueryResponse.generations:type_name -> rations.v1.PartitionGeneration
	33,  // 50: rations.v1.CountRequest.filter:type_name -> rations.v1.Filter
	1,   // 51: rations.v1.CountRequest.read_preference:type_name -> rations.v1.ReadPreference
	10,  // 52: rations.v1.CountResponse.generations:type_name -> rations.v1.PartitionGeneration
	12,  // 53: rations.v1.CreateCollectionRequest.schema:type_name -> rations.v1.FieldDef
	10,  // 54: rations.v1.CreateCollectionResponse.generations:type_name -> rations.v1.PartitionGeneration
	10,  // 55: rations.v1.DropCollectionResponse.generations:type_name -> rations.v1.PartitionGeneration
	10,  // 56: rations.v1.ListCollectionsResponse.generations:type_name -> rations.v1.PartitionGeneration
	62,  // 57: rations.v1.SuggestGetResponse.suggestions:type_name -> rations.v1.Suggestion
	89,  // 58: rations.v1.AggregateLoad.fields:type_name -> rations.v1.ReturnField
	69,  // 59: rations.v1.AggregateGroupBy.reducers:type_name -> rations.v1.AggregateReducer
	3,   // 60: rations.v1.AggregateSortKey.order:type_name -> rations.v1.Order
	72,  // 61: rations.v1.AggregateSort.keys:type_name -> rations.v1.AggregateSortKey
	68,  // 62: rations.v1.AggregateStep.load:type_name -> rations.v1.AggregateLoad
	70,  // 63: rations.v1.AggregateStep.group_by:type_name -> rations.v1.AggregateGroupBy
	71,  // 64: rations.v1.AggregateStep.apply:type_name -> rations.v1.AggregateApply
	73,  // 65: rations.v1.AggregateStep.sort_by:type_name -> rations.v1.AggregateSort
	88,  // 66: rations.v1.AggregateStep.limit:type_name -> rations.v1.SearchLimit
	74,  // 67: rations.v1.AggregateRequest.steps:type_name -> rations.v1.AggregateStep
	194, // 68: rations.v1.AggregateRequest.params:type_name -> rations.v1.AggregateRequest.ParamsEntry
	75,  // 69: rations.v1.AggregateCursorRequest.aggregate:type_name -> rations.v1.AggregateRequest
	78,  // 70: rations.v1.AggregateValue.list:type_name -> rations.v1.AggregateList
	77,  // 71: rations.v1.AggregateField.value:type_name -> rations.v1.AggregateValue
	79,  // 72: rations.v1.AggregateRow.fields:type_name -> rations.v1.AggregateField
	80,  // 73: rations.v1.AggregateResponse.rows:type_name -> rations.v1.AggregateRow
	80,  // 74: rations.v1.CursorBatchResponse.rows:type_name -> rations.v1.AggregateRow
	37,  // 75: rations.v1.NumericFilter.min:type_name -> rations.v1.Bound
	37,  // 76: rations.v1.NumericFilter.max:type_name -> rations.v1.Bound
	94,  // 77: rations.v1.FieldFilter.tag:type_name -> rations.v1.TagFilter
	90,  // 78: rations.v1.FieldFilter.range:type_name -> rations.v1.NumericFilter
	145, // 79: rations.v1.TextQuery.analyzer:type_name -> rations.v1.AnalyzerRef
	88,  // 80: rations.v1.SearchRequest.limit:type_name -> rations.v1.SearchLimit
	39,  // 81: rations.v1.SearchRequest.sort_by:type_name -> rations.v1.SortField
	89,  // 82: rations.v1.SearchRequest.return_fields:type_name -> rations.v1.ReturnField
	90,  // 83: rations.v1.SearchRequest.filters:type_name -> rations.v1.NumericFilter
	195, // 84: rations.v1.SearchRequest.params:type_name -> rations.v1.SearchRequest.ParamsEntry
	91,  // 85: rations.v1.SearchRequest.summarize:type_name -> rations.v1.Summarize
	92,  // 86: rations.v1.SearchRequest.highlight:type_name -> rations.v1.Highlight
	93,  // 87: rations.v1.SearchRequest.field_filters:type_name -> rations.v1.FieldFilter
	95,  // 88: rations.v1.SearchRequest.text:type_name -> rations.v1.TextQuery
	95,  // 89: rations.v1.SearchRequest.should:type_name -> rations.v1.TextQuery
	97,  // 90: rations.v1.ScoreExplanation.children:type_name -> rations.v1.ScoreExplanation
	97,  // 91: rations.v1.SearchDocument.explanation:type_name -> rations.v1.ScoreExplanation
	98,  // 92: rations.v1.SearchDocument.sort_key:type_name -> rations.v1.SortKey
	11,  // 93: rations.v1.SearchDocument.fields:type_name -> rations.v1.Field
	99,  // 94: rations.v1.SearchResponse.documents:type_name -> rations.v1.SearchDocument
	11,  // 95: rations.v1.HashSetRequest.fields:type_name -> rations.v1.Field
	11,  // 96: rations.v1.HashEntry.fields:type_name -> rations.v1.Field
	106, // 97: rations.v1.HashSetManyRequest.entries:type_name -> rations.v1.HashEntry
	109, // 98: rations.v1.HashSetManyResponse.rejected:type_name -> rations.v1.RejectedHash
	113, // 99: rations.v1.HashGetManyResponse.values:type_name -> rations.v1.OptionalValue
	11,  // 100: rations.v1.HashGetAllResponse.fields:type_name -> rations.v1.Field
	11,  // 101: rations.v1.HashFieldsResponse.fields:type_name -> rations.v1.Field
	4,   // 102: rations.v1.IndexField.type:type_name -> rations.v1.IndexFieldType
	138, // 103: rations.v1.IndexField.languages:type_name -> rations.v1.FieldLanguage
	140, // 104: rations.v1.AnalyzerTokenizer.ngram:type_name -> rations.v1.GramSizes
	140, // 105: rations.v1.AnalyzerTokenizer.edge_ngram:type_name -> rations.v1.GramSizes
	141, // 106: rations.v1.AnalyzerTokenizer.regex_split:type_name -> rations.v1.RegexSplit
	142, // 107: rations.v1.AnalyzerTokenizer.regex_capture:type_name -> rations.v1.RegexCapture
	139, // 108: rations.v1.AnalyzerDefinition.tokenizer:type_name -> rations.v1.AnalyzerTokenizer
	5,   // 109: rations.v1.AnalyzerDefinition.filters:type_name -> rations.v1.AnalyzerFilter
	143, // 110: rations.v1.NamedAnalyzer.definition:type_name -> rations.v1.AnalyzerDefinition
	146, // 111: rations.v1.AnalyzerRef.index:type_name -> rations.v1.IndexAnalyzer
	143, // 112: rations.v1.AnalyzerRef.inline:type_name -> rations.v1.AnalyzerDefinition
	145, // 113: rations.v1.AnalyzeRequest.analyzer:type_name -> rations.v1.AnalyzerRef
	149, // 114: rations.v1.AnalyzeResponse.terms:type_name -> rations.v1.AnalyzerTerm
	6,   // 115: rations.v1.CreateIndexRequest.storage_options:type_name -> rations.v1.IndexStorageOption
	137, // 116: rations.v1.CreateIndexRequest.fields:type_name -> rations.v1.IndexField
	144, // 117: rations.v1.CreateIndexRequest.analyzers:type_name -> rations.v1.NamedAnalyzer
	137, // 118: rations.v1.AlterIndexRequest.add_fields:type_name -> rations.v1.IndexField
	159, // 119: rations.v1.SynonymGroupsResponse.groups:type_name -> rations.v1.SynonymGroup
	6,   // 120: rations.v1.GetIndexResponse.storage_options:type_name -> rations.v1.IndexStorageOption
	137, // 121: rations.v1.GetIndexResponse.fields:type_name -> rations.v1.IndexField
	144, // 122: rations.v1.GetIndexResponse.analyzers:type_name -> rations.v1.NamedAnalyzer
	173, // 123: rations.v1.ForwardReply.array:type_name -> rations.v1.ForwardReplies
	173, // 124: rations.v1.ForwardReply.map:type_name -> rations.v1.ForwardReplies
	172, // 125: rations.v1.ForwardReplies.items:type_name -> rations.v1.ForwardReply
	44,  // 126: rations.v1.PartsRequest.query:type_name -> rations.v1.QueryRequest
	10,  // 127: rations.v1.PartsResponse.generations:type_name -> rations.v1.PartitionGeneration
	176, // 128: rations.v1.PartitionStatus.replicas:type_name -> rations.v1.ReplicaStatus
	178, // 129: rations.v1.PartitionStatus.split:type_name -> rations.v1.SplitStatus
	8,   // 130: rations.v1.SplitStatus.step:type_name -> rations.v1.SplitStatus.Step
	177, // 131: rations.v1.ClusterStatusResponse.partitions:type_name -> rations.v1.PartitionStatus
	9,   // 132: rations.v1.CopyStepRequest.step:type_name -> rations.v1.CopyStepRequest.Step
	189, // 133: rations.v1.ReplicationMessage.snapshot_chunk:type_name -> rations.v1.SnapshotChunk
	190, // 134: rations.v1.ReplicationMessage.snapshot_end:type_name -> rations.v1.SnapshotEnd
	191, // 135: rations.v1.ReplicationMessage.entries:type_name -> rations.v1.Entries
	13,  // 136: rations.v1.Data.Insert:input_type -> rations.v1.InsertRequest
	13,  // 137: rations.v1.Data.Replace:input_type -> rations.v1.InsertRequest
	14,  // 138: rations.v1.Data.SetFields:input_type -> rations.v1.SetFieldsRequest
	15,  // 139: rations.v1.Data.RemoveFields:input_type -> rations.v1.RemoveFieldsRequest
	16,  // 140: rations.v1.Data.Delete:input_type -> rations.v1.KeyRequest
	17,  // 141: rations.v1.Data.Get:input_type -> rations.v1.GetRequest
	18,  // 142: rations.v1.Data.Exists:input_type -> rations.v1.ExistsRequest
	20,  // 143: rations.v1.Data.Expire:input_type -> rations.v1.ExpireRequest
	16,  // 144: rations.v1.Data.Persist:input_type -> rations.v1.KeyRequest
	19,  // 145: rations.v1.Data.Ttl:input_type -> rations.v1.TtlRequest
	30,  // 146: rations.v1.Data.WriteBatch:input_type -> rations.v1.WriteBatchRequest
	44,  // 147: rations.v1.Data.Query:input_type -> rations.v1.QueryRequest
	50,  // 148: rations.v1.Data.Count:input_type -> rations.v1.CountRequest
	52,  // 149: rations.v1.Admin.CreateCollection:input_type -> rations.v1.CreateCollectionRequest
	54,  // 150: rations.v1.Admin.DropCollection:input_type -> rations.v1.DropCollectionRequest
	56,  // 151: rations.v1.Admin.ListCollections:input_type -> rations.v1.ListCollectionsRequest
	58,  // 152: rations.v1.Admin.ClusterStatus:input_type -> rations.v1.ClusterStatusRequest
	150, // 153: rations.v1.Rations.CreateIndex:input_type -> rations.v1.CreateIndexRequest
	152, // 154: rations.v1.Rations.AlterIndex:input_type -> rations.v1.AlterIndexRequest
	154, // 155: rations.v1.Rations.SetSynonymGroup:input_type -> rations.v1.SetSynonymGroupRequest
	156, // 156: rations.v1.Rations.DeleteSynonymGroup:input_type -> rations.v1.DeleteSynonymGroupRequest
	158, // 157: rations.v1.Rations.SynonymGroups:input_type -> rations.v1.SynonymGroupsRequest
	161, // 158: rations.v1.Rations.DropIndex:input_type -> rations.v1.DropIndexRequest
	163, // 159: rations.v1.Rations.ListIndexes:input_type -> rations.v1.ListIndexesRequest
	165, // 160: rations.v1.Rations.GetIndex:input_type -> rations.v1.GetIndexRequest
	167, // 161: rations.v1.Rations.AddAlias:input_type -> rations.v1.AliasRequest
	167, // 162: rations.v1.Rations.UpdateAlias:input_type -> rations.v1.AliasRequest
	167, // 163: rations.v1.Rations.DeleteAlias:input_type -> rations.v1.AliasRequest
	169, // 164: rations.v1.Rations.TagValues:input_type -> rations.v1.TagValuesRequest
	147, // 165: rations.v1.Rations.Analyze:input_type -> rations.v1.AnalyzeRequest
	104, // 166: rations.v1.Rations.HashSet:input_type -> rations.v1.HashSetRequest
	107, // 167: rations.v1.Rations.HashSetMany:input_type -> rations.v1.HashSetManyRequest
	110, // 168: rations.v1.Rations.HashGet:input_type -> rations.v1.HashGetRequest
	112, // 169: rations.v1.Rations.HashGetMany:input_type -> rations.v1.HashGetManyRequest
	101, // 170: rations.v1.Rations.HashGetAll:input_type -> rations.v1.HashKeyRequest
	116, // 171: rations.v1.Rations.HashRemove:input_type -> rations.v1.HashRemoveRequest
	103, // 172: rations.v1.Rations.HashSetIfAbsent:input_type -> rations.v1.HashFieldValueRequest
	102, // 173: rations.v1.Rations.HashHas:input_type -> rations.v1.HashFieldRequest
	101, // 174: rations.v1.Rations.HashLen:input_type -> rations.v1.HashKeyRequest
	101, // 175: rations.v1.Rations.HashFieldNames:input_type -> rations.v1.HashKeyRequest
	101, // 176: rations.v1.Rations.HashFieldValues:input_type -> rations.v1.HashKeyRequest
	102, // 177: rations.v1.Rations.HashFieldLen:input_type -> rations.v1.HashFieldRequest
	123, // 178: rations.v1.Rations.HashIncrement:input_type -> rations.v1.HashIncrementRequest
	125, // 179: rations.v1.Rations.HashIncrementFloat:input_type -> rations.v1.HashIncrementFloatRequest
	127, // 180: rations.v1.Rations.HashRandomFields:input_type -> rations.v1.HashRandomFieldsRequest
	128, // 181: rations.v1.Rations.HashFieldsMatching:input_type -> rations.v1.HashFieldsMatchingRequest
	130, // 182: rations.v1.Rations.DeleteKeys:input_type -> rations.v1.KeysRequest
	130, // 183: rations.v1.Rations.KeyExists:input_type -> rations.v1.KeysRequest
	132, // 184: rations.v1.Rations.ListKeys:input_type -> rations.v1.ListKeysRequest
	134, // 185: rations.v1.Rations.ExpireKey:input_type -> rations.v1.ExpireKeyRequest
	134, // 186: rations.v1.Rations.ExpireKeyAt:input_type -> rations.v1.ExpireKeyRequest
	101, // 187: rations.v1.Rations.KeyTtl:input_type -> rations.v1.HashKeyRequest
	101, // 188: rations.v1.Rations.PersistKey:input_type -> rations.v1.HashKeyRequest
	96,  // 189: rations.v1.Rations.Search:input_type -> rations.v1.SearchRequest
	75,  // 190: rations.v1.Rations.Aggregate:input_type -> rations.v1.AggregateRequest
	76,  // 191: rations.v1.Rations.AggregateCursor:input_type -> rations.v1.AggregateCursorRequest
	83,  // 192: rations.v1.Rations.CursorRead:input_type -> rations.v1.CursorReadRequest
	84,  // 193: rations.v1.Rations.CursorDelete:input_type -> rations.v1.CursorRequest
	86,  // 194: rations.v1.Rations.CursorSweep:input_type -> rations.v1.CursorSweepRequest
	59,  // 195: rations.v1.Rations.SuggestAdd:input_type -> rations.v1.SuggestAddRequest
	61,  // 196: rations.v1.Rations.SuggestGet:input_type -> rations.v1.SuggestGetRequest
	64,  // 197: rations.v1.Rations.SuggestDelete:input_type -> rations.v1.SuggestDeleteRequest
	66,  // 198: rations.v1.Rations.SuggestLen:input_type -> rations.v1.SuggestLenRequest
	174, // 199: rations.v1.Internal.QueryParts:input_type -> rations.v1.PartsRequest
	171, // 200: rations.v1.Internal.Forward:input_type -> rations.v1.ForwardRequest
	187, // 201: rations.v1.Replication.Stream:input_type -> rations.v1.ReplicationRequest
	185, // 202: rations.v1.Replication.ReportApplied:input_type -> rations.v1.AppliedReport
	184, // 203: rations.v1.Replication.CopySlots:input_type -> rations.v1.CopySlotsRequest
	182, // 204: rations.v1.Replication.CopyStep:input_type -> rations.v1.CopyStepRequest
	180, // 205: rations.v1.Replication.SplitCheck:input_type -> rations.v1.SplitCheckRequest
	192, // 206: rations.v1.PlaygroundIsolation.PrepareReplica:input_type -> rations.v1.IsolationTarget
	192, // 207: rations.v1.PlaygroundIsolation.IsolateMaster:input_type -> rations.v1.IsolationTarget
	21,  // 208: rations.v1.Data.Insert:output_type -> rations.v1.WriteResponse
	21,  // 209: rations.v1.Data.Replace:output_type -> rations.v1.WriteResponse
	21,  // 210: rations.v1.Data.SetFields:output_type -> rations.v1.WriteResponse
	22,  // 211: rations.v1.Data.RemoveFields:output_type -> rations.v1.RemoveFieldsResponse
	23,  // 212: rations.v1.Data.Delete:output_type -> rations.v1.DeleteResponse
	24,  // 213: rations.v1.Data.Get:output_type -> rations.v1.GetResponse
	25,  // 214: rations.v1.Data.Exists:output_type -> rations.v1.ExistsResponse
	26,  // 215: rations.v1.Data.Expire:output_type -> rations.v1.ExpireResponse
	27,  // 216: rations.v1.Data.Persist:output_type -> rations.v1.PersistResponse
	28,  // 217: rations.v1.Data.Ttl:output_type -> rations.v1.TtlResponse
	32,  // 218: rations.v1.Data.WriteBatch:output_type -> rations.v1.WriteBatchResponse
	49,  // 219: rations.v1.Data.Query:output_type -> rations.v1.QueryResponse
	51,  // 220: rations.v1.Data.Count:output_type -> rations.v1.CountResponse
	53,  // 221: rations.v1.Admin.CreateCollection:output_type -> rations.v1.CreateCollectionResponse
	55,  // 222: rations.v1.Admin.DropCollection:output_type -> rations.v1.DropCollectionResponse
	57,  // 223: rations.v1.Admin.ListCollections:output_type -> rations.v1.ListCollectionsResponse
	179, // 224: rations.v1.Admin.ClusterStatus:output_type -> rations.v1.ClusterStatusResponse
	151, // 225: rations.v1.Rations.CreateIndex:output_type -> rations.v1.CreateIndexResponse
	153, // 226: rations.v1.Rations.AlterIndex:output_type -> rations.v1.AlterIndexResponse
	155, // 227: rations.v1.Rations.SetSynonymGroup:output_type -> rations.v1.SetSynonymGroupResponse
	157, // 228: rations.v1.Rations.DeleteSynonymGroup:output_type -> rations.v1.DeleteSynonymGroupResponse
	160, // 229: rations.v1.Rations.SynonymGroups:output_type -> rations.v1.SynonymGroupsResponse
	162, // 230: rations.v1.Rations.DropIndex:output_type -> rations.v1.DropIndexResponse
	164, // 231: rations.v1.Rations.ListIndexes:output_type -> rations.v1.ListIndexesResponse
	166, // 232: rations.v1.Rations.GetIndex:output_type -> rations.v1.GetIndexResponse
	168, // 233: rations.v1.Rations.AddAlias:output_type -> rations.v1.AliasResponse
	168, // 234: rations.v1.Rations.UpdateAlias:output_type -> rations.v1.AliasResponse
	168, // 235: rations.v1.Rations.DeleteAlias:output_type -> rations.v1.AliasResponse
	170, // 236: rations.v1.Rations.TagValues:output_type -> rations.v1.TagValuesResponse
	148, // 237: rations.v1.Rations.Analyze:output_type -> rations.v1.AnalyzeResponse
	105, // 238: rations.v1.Rations.HashSet:output_type -> rations.v1.HashSetResponse
	108, // 239: rations.v1.Rations.HashSetMany:output_type -> rations.v1.HashSetManyResponse
	111, // 240: rations.v1.Rations.HashGet:output_type -> rations.v1.HashGetResponse
	114, // 241: rations.v1.Rations.HashGetMany:output_type -> rations.v1.HashGetManyResponse
	115, // 242: rations.v1.Rations.HashGetAll:output_type -> rations.v1.HashGetAllResponse
	117, // 243: rations.v1.Rations.HashRemove:output_type -> rations.v1.HashRemoveResponse
	118, // 244: rations.v1.Rations.HashSetIfAbsent:output_type -> rations.v1.HashSetIfAbsentResponse
	119, // 245: rations.v1.Rations.HashHas:output_type -> rations.v1.HashHasResponse
	120, // 246: rations.v1.Rations.HashLen:output_type -> rations.v1.HashLenResponse
	121, // 247: rations.v1.Rations.HashFieldNames:output_type -> rations.v1.HashFieldNamesResponse
	122, // 248: rations.v1.Rations.HashFieldValues:output_type -> rations.v1.HashFieldValuesResponse
	120, // 249: rations.v1.Rations.HashFieldLen:output_type -> rations.v1.HashLenResponse
	124, // 250: rations.v1.Rations.HashIncrement:output_type -> rations.v1.HashIncrementResponse
	126, // 251: rations.v1.Rations.HashIncrementFloat:output_type -> rations.v1.HashIncrementFloatResponse
	129, // 252: rations.v1.Rations.HashRandomFields:output_type -> rations.v1.HashFieldsResponse
	129, // 253: rations.v1.Rations.HashFieldsMatching:output_type -> rations.v1.HashFieldsResponse
	131, // 254: rations.v1.Rations.DeleteKeys:output_type -> rations.v1.KeyCountResponse
	131, // 255: rations.v1.Rations.KeyExists:output_type -> rations.v1.KeyCountResponse
	133, // 256: rations.v1.Rations.ListKeys:output_type -> rations.v1.ListKeysResponse
	135, // 257: rations.v1.Rations.ExpireKey:output_type -> rations.v1.AppliedResponse
	135, // 258: rations.v1.Rations.ExpireKeyAt:output_type -> rations.v1.AppliedResponse
	136, // 259: rations.v1.Rations.KeyTtl:output_type -> rations.v1.KeyTtlResponse
	135, // 260: rations.v1.Rations.PersistKey:output_type -> rations.v1.AppliedResponse
	100, // 261: rations.v1.Rations.Search:output_type -> rations.v1.SearchResponse
	81,  // 262: rations.v1.Rations.Aggregate:output_type -> rations.v1.AggregateResponse
	82,  // 263: rations.v1.Rations.AggregateCursor:output_type -> rations.v1.CursorBatchResponse
	82,  // 264: rations.v1.Rations.CursorRead:output_type -> rations.v1.CursorBatchResponse
	85,  // 265: rations.v1.Rations.CursorDelete:output_type -> rations.v1.CursorDeleteResponse
	87,  // 266: rations.v1.Rations.CursorSweep:output_type -> rations.v1.CursorSweepResponse
	60,  // 267: rations.v1.Rations.SuggestAdd:output_type -> rations.v1.SuggestAddResponse
	63,  // 268: rations.v1.Rations.SuggestGet:output_type -> rations.v1.SuggestGetResponse
	65,  // 269: rations.v1.Rations.SuggestDelete:output_type -> rations.v1.SuggestDeleteResponse
	67,  // 270: rations.v1.Rations.SuggestLen:output_type -> rations.v1.SuggestLenResponse
	175, // 271: rations.v1.Internal.QueryParts:output_type -> rations.v1.PartsResponse
	172, // 272: rations.v1.Internal.Forward:output_type -> rations.v1.ForwardReply
	188, // 273: rations.v1.Replication.Stream:output_type -> rations.v1.ReplicationMessage
	186, // 274: rations.v1.Replication.ReportApplied:output_type -> rations.v1.AppliedAck
	188, // 275: rations.v1.Replication.CopySlots:output_type -> rations.v1.ReplicationMessage
	183, // 276: rations.v1.Replication.CopyStep:output_type -> rations.v1.CopyStepReply
	181, // 277: rations.v1.Replication.SplitCheck:output_type -> rations.v1.SplitCheckReply
	193, // 278: rations.v1.PlaygroundIsolation.PrepareReplica:output_type -> rations.v1.IsolationResult
	193, // 279: rations.v1.PlaygroundIsolation.IsolateMaster:output_type -> rations.v1.IsolationResult
	208, // [208:280] is the sub-list for method output_type
	136, // [136:208] is the sub-list for method input_type
	136, // [136:136] is the sub-list for extension type_name
	136, // [136:136] is the sub-list for extension extendee
	0,   // [0:136] is the sub-list for field type_name
}

func init() { file_rations_v1_rations_proto_init() }
func file_rations_v1_rations_proto_init() {
	if File_rations_v1_rations_proto != nil {
		return
	}
	file_rations_v1_rations_proto_msgTypes[3].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[19].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[23].OneofWrappers = []any{
		(*Filter_Eq)(nil),
		(*Filter_OneOf)(nil),
		(*Filter_Range)(nil),
		(*Filter_Exists)(nil),
		(*Filter_Missing)(nil),
		(*Filter_AllOf)(nil),
		(*Filter_AnyOf)(nil),
		(*Filter_Negated)(nil),
		(*Filter_MatchAll)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[27].OneofWrappers = []any{
		(*Bound_Inclusive)(nil),
		(*Bound_Exclusive)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[30].OneofWrappers = []any{
		(*GroupSort_Field)(nil),
		(*GroupSort_Reducer)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[32].OneofWrappers = []any{
		(*Projection_AllFields)(nil),
		(*Projection_Fields)(nil),
		(*Projection_KeysOnly)(nil),
		(*Projection_CountOnly)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[34].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[36].OneofWrappers = []any{
		(*Aggregate_Count)(nil),
		(*Aggregate_Number)(nil),
		(*Aggregate_NoInput)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[49].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[51].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[52].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[63].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[64].OneofWrappers = []any{
		(*AggregateStep_Load)(nil),
		(*AggregateStep_GroupBy)(nil),
		(*AggregateStep_Apply)(nil),
		(*AggregateStep_Filter)(nil),
		(*AggregateStep_SortBy)(nil),
		(*AggregateStep_Limit)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[65].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[66].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[67].OneofWrappers = []any{
		(*AggregateValue_Null)(nil),
		(*AggregateValue_Text)(nil),
		(*AggregateValue_List)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[73].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[81].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[83].OneofWrappers = []any{
		(*FieldFilter_Tag)(nil),
		(*FieldFilter_Range)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[85].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[86].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[88].OneofWrappers = []any{
		(*SortKey_Number)(nil),
		(*SortKey_Text)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[89].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[117].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[127].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[129].OneofWrappers = []any{
		(*AnalyzerTokenizer_Standard)(nil),
		(*AnalyzerTokenizer_Keyword)(nil),
		(*AnalyzerTokenizer_Ngram)(nil),
		(*AnalyzerTokenizer_EdgeNgram)(nil),
		(*AnalyzerTokenizer_RegexSplit)(nil),
		(*AnalyzerTokenizer_RegexCapture)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[135].OneofWrappers = []any{
		(*AnalyzerRef_Builtin)(nil),
		(*AnalyzerRef_Index)(nil),
		(*AnalyzerRef_Inline)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[140].OneofWrappers = []any{}
	file_rations_v1_rations_proto_msgTypes[162].OneofWrappers = []any{
		(*ForwardReply_Simple)(nil),
		(*ForwardReply_Error)(nil),
		(*ForwardReply_Integer)(nil),
		(*ForwardReply_Bulk)(nil),
		(*ForwardReply_Null)(nil),
		(*ForwardReply_Array)(nil),
		(*ForwardReply_Map)(nil),
	}
	file_rations_v1_rations_proto_msgTypes[178].OneofWrappers = []any{
		(*ReplicationMessage_SnapshotChunk)(nil),
		(*ReplicationMessage_SnapshotEnd)(nil),
		(*ReplicationMessage_Entries)(nil),
	}
	type x struct{}
	out := protoimpl.TypeBuilder{
		File: protoimpl.DescBuilder{
			GoPackagePath: reflect.TypeOf(x{}).PkgPath(),
			RawDescriptor: unsafe.Slice(unsafe.StringData(file_rations_v1_rations_proto_rawDesc), len(file_rations_v1_rations_proto_rawDesc)),
			NumEnums:      10,
			NumMessages:   186,
			NumExtensions: 0,
			NumServices:   6,
		},
		GoTypes:           file_rations_v1_rations_proto_goTypes,
		DependencyIndexes: file_rations_v1_rations_proto_depIdxs,
		EnumInfos:         file_rations_v1_rations_proto_enumTypes,
		MessageInfos:      file_rations_v1_rations_proto_msgTypes,
	}.Build()
	File_rations_v1_rations_proto = out.File
	file_rations_v1_rations_proto_goTypes = nil
	file_rations_v1_rations_proto_depIdxs = nil
}
