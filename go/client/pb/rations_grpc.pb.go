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

// Code generated by protoc-gen-go-grpc. DO NOT EDIT.
// versions:
// - protoc-gen-go-grpc v1.6.2
// - protoc             v7.36.2
// source: rations/v1/rations.proto

package pb

import (
	context "context"
	grpc "google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"
)

// This is a compile-time assertion to ensure that this generated file
// is compatible with the grpc package it is being compiled against.
// Requires gRPC-Go v1.64.0 or later.
const _ = grpc.SupportPackageIsVersion9

const (
	Data_Insert_FullMethodName       = "/rations.v1.Data/Insert"
	Data_Replace_FullMethodName      = "/rations.v1.Data/Replace"
	Data_SetFields_FullMethodName    = "/rations.v1.Data/SetFields"
	Data_RemoveFields_FullMethodName = "/rations.v1.Data/RemoveFields"
	Data_Delete_FullMethodName       = "/rations.v1.Data/Delete"
	Data_Get_FullMethodName          = "/rations.v1.Data/Get"
	Data_Exists_FullMethodName       = "/rations.v1.Data/Exists"
	Data_Expire_FullMethodName       = "/rations.v1.Data/Expire"
	Data_Persist_FullMethodName      = "/rations.v1.Data/Persist"
	Data_Ttl_FullMethodName          = "/rations.v1.Data/Ttl"
	Data_WriteBatch_FullMethodName   = "/rations.v1.Data/WriteBatch"
	Data_Query_FullMethodName        = "/rations.v1.Data/Query"
	Data_Count_FullMethodName        = "/rations.v1.Data/Count"
)

// DataClient is the client API for Data service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type DataClient interface {
	// Stores a record, replacing any existing one under the key.
	Insert(ctx context.Context, in *InsertRequest, opts ...grpc.CallOption) (*WriteResponse, error)
	// Same as Insert (the library has one replacing write); kept for the collection API.
	Replace(ctx context.Context, in *InsertRequest, opts ...grpc.CallOption) (*WriteResponse, error)
	// Merges the fields into the record, creating it if missing.
	SetFields(ctx context.Context, in *SetFieldsRequest, opts ...grpc.CallOption) (*WriteResponse, error)
	RemoveFields(ctx context.Context, in *RemoveFieldsRequest, opts ...grpc.CallOption) (*RemoveFieldsResponse, error)
	Delete(ctx context.Context, in *KeyRequest, opts ...grpc.CallOption) (*DeleteResponse, error)
	Get(ctx context.Context, in *GetRequest, opts ...grpc.CallOption) (*GetResponse, error)
	Exists(ctx context.Context, in *ExistsRequest, opts ...grpc.CallOption) (*ExistsResponse, error)
	Expire(ctx context.Context, in *ExpireRequest, opts ...grpc.CallOption) (*ExpireResponse, error)
	Persist(ctx context.Context, in *KeyRequest, opts ...grpc.CallOption) (*PersistResponse, error)
	Ttl(ctx context.Context, in *TtlRequest, opts ...grpc.CallOption) (*TtlResponse, error)
	// Client streaming. Each message holds records for one collection. Atomic per record,
	// not as a whole: after an error some records may be applied. Records the library
	// rejects (for example a bad number) are listed in the response, the rest are stored.
	WriteBatch(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[WriteBatchRequest, WriteBatchResponse], error)
	// Unless grouped, a reply above the server's size limit fails with RESOURCE_EXHAUSTED.
	Query(ctx context.Context, in *QueryRequest, opts ...grpc.CallOption) (*QueryResponse, error)
	Count(ctx context.Context, in *CountRequest, opts ...grpc.CallOption) (*CountResponse, error)
}

type dataClient struct {
	cc grpc.ClientConnInterface
}

func NewDataClient(cc grpc.ClientConnInterface) DataClient {
	return &dataClient{cc}
}

func (c *dataClient) Insert(ctx context.Context, in *InsertRequest, opts ...grpc.CallOption) (*WriteResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(WriteResponse)
	err := c.cc.Invoke(ctx, Data_Insert_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) Replace(ctx context.Context, in *InsertRequest, opts ...grpc.CallOption) (*WriteResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(WriteResponse)
	err := c.cc.Invoke(ctx, Data_Replace_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) SetFields(ctx context.Context, in *SetFieldsRequest, opts ...grpc.CallOption) (*WriteResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(WriteResponse)
	err := c.cc.Invoke(ctx, Data_SetFields_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) RemoveFields(ctx context.Context, in *RemoveFieldsRequest, opts ...grpc.CallOption) (*RemoveFieldsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(RemoveFieldsResponse)
	err := c.cc.Invoke(ctx, Data_RemoveFields_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) Delete(ctx context.Context, in *KeyRequest, opts ...grpc.CallOption) (*DeleteResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DeleteResponse)
	err := c.cc.Invoke(ctx, Data_Delete_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) Get(ctx context.Context, in *GetRequest, opts ...grpc.CallOption) (*GetResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(GetResponse)
	err := c.cc.Invoke(ctx, Data_Get_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) Exists(ctx context.Context, in *ExistsRequest, opts ...grpc.CallOption) (*ExistsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ExistsResponse)
	err := c.cc.Invoke(ctx, Data_Exists_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) Expire(ctx context.Context, in *ExpireRequest, opts ...grpc.CallOption) (*ExpireResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ExpireResponse)
	err := c.cc.Invoke(ctx, Data_Expire_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) Persist(ctx context.Context, in *KeyRequest, opts ...grpc.CallOption) (*PersistResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(PersistResponse)
	err := c.cc.Invoke(ctx, Data_Persist_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) Ttl(ctx context.Context, in *TtlRequest, opts ...grpc.CallOption) (*TtlResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(TtlResponse)
	err := c.cc.Invoke(ctx, Data_Ttl_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) WriteBatch(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[WriteBatchRequest, WriteBatchResponse], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Data_ServiceDesc.Streams[0], Data_WriteBatch_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[WriteBatchRequest, WriteBatchResponse]{ClientStream: stream}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Data_WriteBatchClient = grpc.ClientStreamingClient[WriteBatchRequest, WriteBatchResponse]

func (c *dataClient) Query(ctx context.Context, in *QueryRequest, opts ...grpc.CallOption) (*QueryResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(QueryResponse)
	err := c.cc.Invoke(ctx, Data_Query_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *dataClient) Count(ctx context.Context, in *CountRequest, opts ...grpc.CallOption) (*CountResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CountResponse)
	err := c.cc.Invoke(ctx, Data_Count_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DataServer is the server API for Data service.
// All implementations must embed UnimplementedDataServer
// for forward compatibility.
type DataServer interface {
	// Stores a record, replacing any existing one under the key.
	Insert(context.Context, *InsertRequest) (*WriteResponse, error)
	// Same as Insert (the library has one replacing write); kept for the collection API.
	Replace(context.Context, *InsertRequest) (*WriteResponse, error)
	// Merges the fields into the record, creating it if missing.
	SetFields(context.Context, *SetFieldsRequest) (*WriteResponse, error)
	RemoveFields(context.Context, *RemoveFieldsRequest) (*RemoveFieldsResponse, error)
	Delete(context.Context, *KeyRequest) (*DeleteResponse, error)
	Get(context.Context, *GetRequest) (*GetResponse, error)
	Exists(context.Context, *ExistsRequest) (*ExistsResponse, error)
	Expire(context.Context, *ExpireRequest) (*ExpireResponse, error)
	Persist(context.Context, *KeyRequest) (*PersistResponse, error)
	Ttl(context.Context, *TtlRequest) (*TtlResponse, error)
	// Client streaming. Each message holds records for one collection. Atomic per record,
	// not as a whole: after an error some records may be applied. Records the library
	// rejects (for example a bad number) are listed in the response, the rest are stored.
	WriteBatch(grpc.ClientStreamingServer[WriteBatchRequest, WriteBatchResponse]) error
	// Unless grouped, a reply above the server's size limit fails with RESOURCE_EXHAUSTED.
	Query(context.Context, *QueryRequest) (*QueryResponse, error)
	Count(context.Context, *CountRequest) (*CountResponse, error)
	mustEmbedUnimplementedDataServer()
}

// UnimplementedDataServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedDataServer struct{}

func (UnimplementedDataServer) Insert(context.Context, *InsertRequest) (*WriteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Insert not implemented")
}
func (UnimplementedDataServer) Replace(context.Context, *InsertRequest) (*WriteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Replace not implemented")
}
func (UnimplementedDataServer) SetFields(context.Context, *SetFieldsRequest) (*WriteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SetFields not implemented")
}
func (UnimplementedDataServer) RemoveFields(context.Context, *RemoveFieldsRequest) (*RemoveFieldsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method RemoveFields not implemented")
}
func (UnimplementedDataServer) Delete(context.Context, *KeyRequest) (*DeleteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Delete not implemented")
}
func (UnimplementedDataServer) Get(context.Context, *GetRequest) (*GetResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Get not implemented")
}
func (UnimplementedDataServer) Exists(context.Context, *ExistsRequest) (*ExistsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Exists not implemented")
}
func (UnimplementedDataServer) Expire(context.Context, *ExpireRequest) (*ExpireResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Expire not implemented")
}
func (UnimplementedDataServer) Persist(context.Context, *KeyRequest) (*PersistResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Persist not implemented")
}
func (UnimplementedDataServer) Ttl(context.Context, *TtlRequest) (*TtlResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Ttl not implemented")
}
func (UnimplementedDataServer) WriteBatch(grpc.ClientStreamingServer[WriteBatchRequest, WriteBatchResponse]) error {
	return status.Error(codes.Unimplemented, "method WriteBatch not implemented")
}
func (UnimplementedDataServer) Query(context.Context, *QueryRequest) (*QueryResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Query not implemented")
}
func (UnimplementedDataServer) Count(context.Context, *CountRequest) (*CountResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Count not implemented")
}
func (UnimplementedDataServer) mustEmbedUnimplementedDataServer() {}
func (UnimplementedDataServer) testEmbeddedByValue()              {}

// UnsafeDataServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to DataServer will
// result in compilation errors.
type UnsafeDataServer interface {
	mustEmbedUnimplementedDataServer()
}

func RegisterDataServer(s grpc.ServiceRegistrar, srv DataServer) {
	// If the following call panics, it indicates UnimplementedDataServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Data_ServiceDesc, srv)
}

func _Data_Insert_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(InsertRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Insert(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Insert_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Insert(ctx, req.(*InsertRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_Replace_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(InsertRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Replace(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Replace_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Replace(ctx, req.(*InsertRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_SetFields_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SetFieldsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).SetFields(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_SetFields_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).SetFields(ctx, req.(*SetFieldsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_RemoveFields_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(RemoveFieldsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).RemoveFields(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_RemoveFields_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).RemoveFields(ctx, req.(*RemoveFieldsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_Delete_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(KeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Delete(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Delete_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Delete(ctx, req.(*KeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_Get_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Get(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Get_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Get(ctx, req.(*GetRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_Exists_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ExistsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Exists(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Exists_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Exists(ctx, req.(*ExistsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_Expire_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ExpireRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Expire(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Expire_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Expire(ctx, req.(*ExpireRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_Persist_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(KeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Persist(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Persist_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Persist(ctx, req.(*KeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_Ttl_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(TtlRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Ttl(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Ttl_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Ttl(ctx, req.(*TtlRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_WriteBatch_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(DataServer).WriteBatch(&grpc.GenericServerStream[WriteBatchRequest, WriteBatchResponse]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Data_WriteBatchServer = grpc.ClientStreamingServer[WriteBatchRequest, WriteBatchResponse]

func _Data_Query_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(QueryRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Query(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Query_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Query(ctx, req.(*QueryRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Data_Count_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CountRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(DataServer).Count(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Data_Count_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(DataServer).Count(ctx, req.(*CountRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Data_ServiceDesc is the grpc.ServiceDesc for Data service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Data_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "rations.v1.Data",
	HandlerType: (*DataServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Insert",
			Handler:    _Data_Insert_Handler,
		},
		{
			MethodName: "Replace",
			Handler:    _Data_Replace_Handler,
		},
		{
			MethodName: "SetFields",
			Handler:    _Data_SetFields_Handler,
		},
		{
			MethodName: "RemoveFields",
			Handler:    _Data_RemoveFields_Handler,
		},
		{
			MethodName: "Delete",
			Handler:    _Data_Delete_Handler,
		},
		{
			MethodName: "Get",
			Handler:    _Data_Get_Handler,
		},
		{
			MethodName: "Exists",
			Handler:    _Data_Exists_Handler,
		},
		{
			MethodName: "Expire",
			Handler:    _Data_Expire_Handler,
		},
		{
			MethodName: "Persist",
			Handler:    _Data_Persist_Handler,
		},
		{
			MethodName: "Ttl",
			Handler:    _Data_Ttl_Handler,
		},
		{
			MethodName: "Query",
			Handler:    _Data_Query_Handler,
		},
		{
			MethodName: "Count",
			Handler:    _Data_Count_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "WriteBatch",
			Handler:       _Data_WriteBatch_Handler,
			ClientStreams: true,
		},
	},
	Metadata: "rations/v1/rations.proto",
}

const (
	Admin_CreateCollection_FullMethodName = "/rations.v1.Admin/CreateCollection"
	Admin_DropCollection_FullMethodName   = "/rations.v1.Admin/DropCollection"
	Admin_ListCollections_FullMethodName  = "/rations.v1.Admin/ListCollections"
	Admin_ClusterStatus_FullMethodName    = "/rations.v1.Admin/ClusterStatus"
)

// AdminClient is the client API for Admin service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type AdminClient interface {
	// Idempotent: the same name and schema succeeds again.
	CreateCollection(ctx context.Context, in *CreateCollectionRequest, opts ...grpc.CallOption) (*CreateCollectionResponse, error)
	// Idempotent: an unknown name succeeds with dropped = false.
	DropCollection(ctx context.Context, in *DropCollectionRequest, opts ...grpc.CallOption) (*DropCollectionResponse, error)
	ListCollections(ctx context.Context, in *ListCollectionsRequest, opts ...grpc.CallOption) (*ListCollectionsResponse, error)
	ClusterStatus(ctx context.Context, in *ClusterStatusRequest, opts ...grpc.CallOption) (*ClusterStatusResponse, error)
}

type adminClient struct {
	cc grpc.ClientConnInterface
}

func NewAdminClient(cc grpc.ClientConnInterface) AdminClient {
	return &adminClient{cc}
}

func (c *adminClient) CreateCollection(ctx context.Context, in *CreateCollectionRequest, opts ...grpc.CallOption) (*CreateCollectionResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CreateCollectionResponse)
	err := c.cc.Invoke(ctx, Admin_CreateCollection_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *adminClient) DropCollection(ctx context.Context, in *DropCollectionRequest, opts ...grpc.CallOption) (*DropCollectionResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DropCollectionResponse)
	err := c.cc.Invoke(ctx, Admin_DropCollection_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *adminClient) ListCollections(ctx context.Context, in *ListCollectionsRequest, opts ...grpc.CallOption) (*ListCollectionsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListCollectionsResponse)
	err := c.cc.Invoke(ctx, Admin_ListCollections_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *adminClient) ClusterStatus(ctx context.Context, in *ClusterStatusRequest, opts ...grpc.CallOption) (*ClusterStatusResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ClusterStatusResponse)
	err := c.cc.Invoke(ctx, Admin_ClusterStatus_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// AdminServer is the server API for Admin service.
// All implementations must embed UnimplementedAdminServer
// for forward compatibility.
type AdminServer interface {
	// Idempotent: the same name and schema succeeds again.
	CreateCollection(context.Context, *CreateCollectionRequest) (*CreateCollectionResponse, error)
	// Idempotent: an unknown name succeeds with dropped = false.
	DropCollection(context.Context, *DropCollectionRequest) (*DropCollectionResponse, error)
	ListCollections(context.Context, *ListCollectionsRequest) (*ListCollectionsResponse, error)
	ClusterStatus(context.Context, *ClusterStatusRequest) (*ClusterStatusResponse, error)
	mustEmbedUnimplementedAdminServer()
}

// UnimplementedAdminServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedAdminServer struct{}

func (UnimplementedAdminServer) CreateCollection(context.Context, *CreateCollectionRequest) (*CreateCollectionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method CreateCollection not implemented")
}
func (UnimplementedAdminServer) DropCollection(context.Context, *DropCollectionRequest) (*DropCollectionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DropCollection not implemented")
}
func (UnimplementedAdminServer) ListCollections(context.Context, *ListCollectionsRequest) (*ListCollectionsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ListCollections not implemented")
}
func (UnimplementedAdminServer) ClusterStatus(context.Context, *ClusterStatusRequest) (*ClusterStatusResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ClusterStatus not implemented")
}
func (UnimplementedAdminServer) mustEmbedUnimplementedAdminServer() {}
func (UnimplementedAdminServer) testEmbeddedByValue()               {}

// UnsafeAdminServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to AdminServer will
// result in compilation errors.
type UnsafeAdminServer interface {
	mustEmbedUnimplementedAdminServer()
}

func RegisterAdminServer(s grpc.ServiceRegistrar, srv AdminServer) {
	// If the following call panics, it indicates UnimplementedAdminServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Admin_ServiceDesc, srv)
}

func _Admin_CreateCollection_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateCollectionRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(AdminServer).CreateCollection(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Admin_CreateCollection_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(AdminServer).CreateCollection(ctx, req.(*CreateCollectionRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Admin_DropCollection_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DropCollectionRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(AdminServer).DropCollection(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Admin_DropCollection_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(AdminServer).DropCollection(ctx, req.(*DropCollectionRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Admin_ListCollections_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListCollectionsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(AdminServer).ListCollections(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Admin_ListCollections_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(AdminServer).ListCollections(ctx, req.(*ListCollectionsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Admin_ClusterStatus_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ClusterStatusRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(AdminServer).ClusterStatus(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Admin_ClusterStatus_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(AdminServer).ClusterStatus(ctx, req.(*ClusterStatusRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Admin_ServiceDesc is the grpc.ServiceDesc for Admin service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Admin_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "rations.v1.Admin",
	HandlerType: (*AdminServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "CreateCollection",
			Handler:    _Admin_CreateCollection_Handler,
		},
		{
			MethodName: "DropCollection",
			Handler:    _Admin_DropCollection_Handler,
		},
		{
			MethodName: "ListCollections",
			Handler:    _Admin_ListCollections_Handler,
		},
		{
			MethodName: "ClusterStatus",
			Handler:    _Admin_ClusterStatus_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "rations/v1/rations.proto",
}

const (
	Rations_CreateIndex_FullMethodName        = "/rations.v1.Rations/CreateIndex"
	Rations_AlterIndex_FullMethodName         = "/rations.v1.Rations/AlterIndex"
	Rations_SetSynonymGroup_FullMethodName    = "/rations.v1.Rations/SetSynonymGroup"
	Rations_DeleteSynonymGroup_FullMethodName = "/rations.v1.Rations/DeleteSynonymGroup"
	Rations_SynonymGroups_FullMethodName      = "/rations.v1.Rations/SynonymGroups"
	Rations_DropIndex_FullMethodName          = "/rations.v1.Rations/DropIndex"
	Rations_ListIndexes_FullMethodName        = "/rations.v1.Rations/ListIndexes"
	Rations_GetIndex_FullMethodName           = "/rations.v1.Rations/GetIndex"
	Rations_AddAlias_FullMethodName           = "/rations.v1.Rations/AddAlias"
	Rations_UpdateAlias_FullMethodName        = "/rations.v1.Rations/UpdateAlias"
	Rations_DeleteAlias_FullMethodName        = "/rations.v1.Rations/DeleteAlias"
	Rations_TagValues_FullMethodName          = "/rations.v1.Rations/TagValues"
	Rations_Analyze_FullMethodName            = "/rations.v1.Rations/Analyze"
	Rations_HashSet_FullMethodName            = "/rations.v1.Rations/HashSet"
	Rations_HashSetMany_FullMethodName        = "/rations.v1.Rations/HashSetMany"
	Rations_HashGet_FullMethodName            = "/rations.v1.Rations/HashGet"
	Rations_HashGetMany_FullMethodName        = "/rations.v1.Rations/HashGetMany"
	Rations_HashGetAll_FullMethodName         = "/rations.v1.Rations/HashGetAll"
	Rations_HashRemove_FullMethodName         = "/rations.v1.Rations/HashRemove"
	Rations_HashSetIfAbsent_FullMethodName    = "/rations.v1.Rations/HashSetIfAbsent"
	Rations_HashHas_FullMethodName            = "/rations.v1.Rations/HashHas"
	Rations_HashLen_FullMethodName            = "/rations.v1.Rations/HashLen"
	Rations_HashFieldNames_FullMethodName     = "/rations.v1.Rations/HashFieldNames"
	Rations_HashFieldValues_FullMethodName    = "/rations.v1.Rations/HashFieldValues"
	Rations_HashFieldLen_FullMethodName       = "/rations.v1.Rations/HashFieldLen"
	Rations_HashIncrement_FullMethodName      = "/rations.v1.Rations/HashIncrement"
	Rations_HashIncrementFloat_FullMethodName = "/rations.v1.Rations/HashIncrementFloat"
	Rations_HashRandomFields_FullMethodName   = "/rations.v1.Rations/HashRandomFields"
	Rations_HashFieldsMatching_FullMethodName = "/rations.v1.Rations/HashFieldsMatching"
	Rations_DeleteKeys_FullMethodName         = "/rations.v1.Rations/DeleteKeys"
	Rations_KeyExists_FullMethodName          = "/rations.v1.Rations/KeyExists"
	Rations_ListKeys_FullMethodName           = "/rations.v1.Rations/ListKeys"
	Rations_ExpireKey_FullMethodName          = "/rations.v1.Rations/ExpireKey"
	Rations_ExpireKeyAt_FullMethodName        = "/rations.v1.Rations/ExpireKeyAt"
	Rations_KeyTtl_FullMethodName             = "/rations.v1.Rations/KeyTtl"
	Rations_PersistKey_FullMethodName         = "/rations.v1.Rations/PersistKey"
	Rations_Search_FullMethodName             = "/rations.v1.Rations/Search"
	Rations_Aggregate_FullMethodName          = "/rations.v1.Rations/Aggregate"
	Rations_AggregateCursor_FullMethodName    = "/rations.v1.Rations/AggregateCursor"
	Rations_CursorRead_FullMethodName         = "/rations.v1.Rations/CursorRead"
	Rations_CursorDelete_FullMethodName       = "/rations.v1.Rations/CursorDelete"
	Rations_CursorSweep_FullMethodName        = "/rations.v1.Rations/CursorSweep"
	Rations_SuggestAdd_FullMethodName         = "/rations.v1.Rations/SuggestAdd"
	Rations_SuggestGet_FullMethodName         = "/rations.v1.Rations/SuggestGet"
	Rations_SuggestDelete_FullMethodName      = "/rations.v1.Rations/SuggestDelete"
	Rations_SuggestLen_FullMethodName         = "/rations.v1.Rations/SuggestLen"
)

// RationsClient is the client API for Rations service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type RationsClient interface {
	// Creates an index over the hashes under its prefixes. If a partition fails, the index is dropped
	// again on the ones that made it, as far as they can be reached; one whose acks timed out keeps it.
	CreateIndex(ctx context.Context, in *CreateIndexRequest, opts ...grpc.CallOption) (*CreateIndexResponse, error)
	// Adds fields to an index. After a failure some partitions may have the fields and others not:
	// the same call, sent again, adds them to the others and leaves those that have exactly these
	// fields. INVALID_ARGUMENT, with nothing changed, if every partition has them, or if one has a
	// field of the same name with other options. NOT_FOUND if a partition does not have the index.
	// Finish a half-done change before sending another AlterIndex.
	AlterIndex(ctx context.Context, in *AlterIndexRequest, opts ...grpc.CallOption) (*AlterIndexResponse, error)
	// SetSynonymGroup sets a whole group of words of an index, in place of the words it had. A
	// search or an aggregation for one of them then finds the others too. INVALID_ARGUMENT, with
	// nothing changed, without words, with a word that is empty or has white space, with more than
	// 100 words or for a 1,001st group. NOT_FOUND if there is no index of that name (no alias).
	// Sent again it gives the same result and completes a change that failed half way.
	SetSynonymGroup(ctx context.Context, in *SetSynonymGroupRequest, opts ...grpc.CallOption) (*SetSynonymGroupResponse, error)
	// DeleteSynonymGroup deletes a group. INVALID_ARGUMENT if no partition has it, NOT_FOUND if
	// there is no index of that name. Sent again it completes a delete that failed half way.
	DeleteSynonymGroup(ctx context.Context, in *DeleteSynonymGroupRequest, opts ...grpc.CallOption) (*DeleteSynonymGroupResponse, error)
	// SynonymGroups lists the groups of an index (by name or alias), in the order of their names.
	SynonymGroups(ctx context.Context, in *SynonymGroupsRequest, opts ...grpc.CallOption) (*SynonymGroupsResponse, error)
	// Drops an index; its hashes stay unless `delete_documents` is set. Every partition is asked for
	// the index first: with one that cannot be reached the call is UNAVAILABLE and drops nothing. A
	// partition can still fail after that; the same call, sent again, drops the index where it is
	// left. NOT_FOUND if no partition has an index of this name.
	DropIndex(ctx context.Context, in *DropIndexRequest, opts ...grpc.CallOption) (*DropIndexResponse, error)
	// The names of the indexes, sorted.
	ListIndexes(ctx context.Context, in *ListIndexesRequest, opts ...grpc.CallOption) (*ListIndexesResponse, error)
	// An index's definition and its number of documents.
	GetIndex(ctx context.Context, in *GetIndexRequest, opts ...grpc.CallOption) (*GetIndexResponse, error)
	// Adds an alias, another name for an index. Fails if the alias exists, also on some partitions
	// only, after a call that failed.
	AddAlias(ctx context.Context, in *AliasRequest, opts ...grpc.CallOption) (*AliasResponse, error)
	// Adds an alias or moves it to another index.
	UpdateAlias(ctx context.Context, in *AliasRequest, opts ...grpc.CallOption) (*AliasResponse, error)
	// Deletes an alias. The `index` of the request is not used.
	DeleteAlias(ctx context.Context, in *AliasRequest, opts ...grpc.CallOption) (*AliasResponse, error)
	// The distinct values of a tag field, sorted.
	TagValues(ctx context.Context, in *TagValuesRequest, opts ...grpc.CallOption) (*TagValuesResponse, error)
	// The terms an analyzer makes of a text; nothing is stored. Any pod answers. A text of more than
	// 64 KiB (65536 bytes) is INVALID_ARGUMENT, and so is one whose terms do not fit in an answer of
	// 4 MiB (an `ngram` tokenizer makes many terms of a long word): analyze it in parts.
	Analyze(ctx context.Context, in *AnalyzeRequest, opts ...grpc.CallOption) (*AnalyzeResponse, error)
	// Sets fields; the response counts the new ones.
	HashSet(ctx context.Context, in *HashSetRequest, opts ...grpc.CallOption) (*HashSetResponse, error)
	// Sets the fields of many hashes, of any partitions, as a HashSet for each entry in order: the
	// last value of a repeated key wins. An entry that HashSet would refuse is left out and listed
	// in `rejected`, and the others are written. The call is not atomic. If a partition cannot be
	// reached the whole call fails with UNAVAILABLE, and what was written by then stays; the same
	// call can be sent again, as it sets the same values. In the same way a partition that is nearly
	// full fails the whole call with RESOURCE_EXHAUSTED, and what the other partitions wrote stays,
	// as does what the full one wrote before it was full. The limit is the message size of 4 MiB:
	// a larger request fails with OUT_OF_RANGE and nothing in it is stored.
	// Each refused entry comes back with a message, so the response to tens of thousands of them
	// is larger than 4 MiB: raise the receive limit of a client you generate yourself.
	HashSetMany(ctx context.Context, in *HashSetManyRequest, opts ...grpc.CallOption) (*HashSetManyResponse, error)
	HashGet(ctx context.Context, in *HashGetRequest, opts ...grpc.CallOption) (*HashGetResponse, error)
	HashGetMany(ctx context.Context, in *HashGetManyRequest, opts ...grpc.CallOption) (*HashGetManyResponse, error)
	// Every field and value. For an indexed hash the order is unspecified.
	HashGetAll(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*HashGetAllResponse, error)
	// Deleting the last field deletes the hash.
	HashRemove(ctx context.Context, in *HashRemoveRequest, opts ...grpc.CallOption) (*HashRemoveResponse, error)
	// Sets the field only if it is not there yet.
	HashSetIfAbsent(ctx context.Context, in *HashFieldValueRequest, opts ...grpc.CallOption) (*HashSetIfAbsentResponse, error)
	HashHas(ctx context.Context, in *HashFieldRequest, opts ...grpc.CallOption) (*HashHasResponse, error)
	HashLen(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*HashLenResponse, error)
	HashFieldNames(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*HashFieldNamesResponse, error)
	HashFieldValues(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*HashFieldValuesResponse, error)
	// The length of a field's value in bytes; 0 if it is missing.
	HashFieldLen(ctx context.Context, in *HashFieldRequest, opts ...grpc.CallOption) (*HashLenResponse, error)
	// Adds to an integer field (a missing one counts as 0).
	HashIncrement(ctx context.Context, in *HashIncrementRequest, opts ...grpc.CallOption) (*HashIncrementResponse, error)
	// Adds to a float field; the result is the shortest decimal text that
	// reads back as the same number, without an exponent.
	HashIncrementFloat(ctx context.Context, in *HashIncrementFloatRequest, opts ...grpc.CallOption) (*HashIncrementFloatResponse, error)
	// Random fields. Without `count` one field (or none); a positive count gives distinct
	// fields, a negative one may repeat them.
	HashRandomFields(ctx context.Context, in *HashRandomFieldsRequest, opts ...grpc.CallOption) (*HashFieldsResponse, error)
	// The fields whose name matches a glob; always the whole matching set (no cursor).
	HashFieldsMatching(ctx context.Context, in *HashFieldsMatchingRequest, opts ...grpc.CallOption) (*HashFieldsResponse, error)
	// Deletes hashes (and suggestion dictionaries); counts those that existed.
	DeleteKeys(ctx context.Context, in *KeysRequest, opts ...grpc.CallOption) (*KeyCountResponse, error)
	// Counts the keys that exist.
	KeyExists(ctx context.Context, in *KeysRequest, opts ...grpc.CallOption) (*KeyCountResponse, error)
	// The keys of every partition matching the glob, sorted. A listing above the server's size
	// limit fails with RESOURCE_EXHAUSTED: use a narrower pattern.
	ListKeys(ctx context.Context, in *ListKeysRequest, opts ...grpc.CallOption) (*ListKeysResponse, error)
	// The key expires after `seconds`; 0 or less deletes it. `applied` is false if
	// the key does not exist.
	ExpireKey(ctx context.Context, in *ExpireKeyRequest, opts ...grpc.CallOption) (*AppliedResponse, error)
	// The key expires at a Unix time in seconds.
	ExpireKeyAt(ctx context.Context, in *ExpireKeyRequest, opts ...grpc.CallOption) (*AppliedResponse, error)
	// What is left of a key's time to live.
	KeyTtl(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*KeyTtlResponse, error)
	// Removes the expiry of a key; `applied` is true only if there was one.
	PersistKey(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*AppliedResponse, error)
	// Searches an index (or an alias) with a query string and typed options. Any
	// pod answers; it gathers the matches of every partition. A reply above the server's size
	// limit fails with RESOURCE_EXHAUSTED: read it in pages or return fewer fields.
	Search(ctx context.Context, in *SearchRequest, opts ...grpc.CallOption) (*SearchResponse, error)
	// Runs a pipeline over the matches of a query and returns all the rows.
	Aggregate(ctx context.Context, in *AggregateRequest, opts ...grpc.CallOption) (*AggregateResponse, error)
	// As Aggregate, but returns the first batch of rows and a cursor to read the rest
	// by. The pod that answered keeps the rest in memory; the cursor id names that
	// pod, so any pod answers CursorRead and CursorDelete for it. A cursor idle for longer than
	// `max_idle_ms` (at most and by default 300000) is freed, an index has at most 128 open
	// cursors, and a cursor of a dropped index is gone. A cursor lost with its pod is NOT_FOUND.
	AggregateCursor(ctx context.Context, in *AggregateCursorRequest, opts ...grpc.CallOption) (*CursorBatchResponse, error)
	// The next batch of a cursor; the batch with `id` 0 is the last and the cursor is gone.
	CursorRead(ctx context.Context, in *CursorReadRequest, opts ...grpc.CallOption) (*CursorBatchResponse, error)
	CursorDelete(ctx context.Context, in *CursorRequest, opts ...grpc.CallOption) (*CursorDeleteResponse, error)
	// Frees the cursors of this pod that are idle for too long; how many it freed.
	CursorSweep(ctx context.Context, in *CursorSweepRequest, opts ...grpc.CallOption) (*CursorSweepResponse, error)
	// Adds a string (or changes its score); the dictionary's size after it. A string that is
	// empty or longer than 255 characters is ignored.
	SuggestAdd(ctx context.Context, in *SuggestAddRequest, opts ...grpc.CallOption) (*SuggestAddResponse, error)
	// The strings that start with a prefix (2 to 100 characters), best score first.
	SuggestGet(ctx context.Context, in *SuggestGetRequest, opts ...grpc.CallOption) (*SuggestGetResponse, error)
	SuggestDelete(ctx context.Context, in *SuggestDeleteRequest, opts ...grpc.CallOption) (*SuggestDeleteResponse, error)
	SuggestLen(ctx context.Context, in *SuggestLenRequest, opts ...grpc.CallOption) (*SuggestLenResponse, error)
}

type rationsClient struct {
	cc grpc.ClientConnInterface
}

func NewRationsClient(cc grpc.ClientConnInterface) RationsClient {
	return &rationsClient{cc}
}

func (c *rationsClient) CreateIndex(ctx context.Context, in *CreateIndexRequest, opts ...grpc.CallOption) (*CreateIndexResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CreateIndexResponse)
	err := c.cc.Invoke(ctx, Rations_CreateIndex_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) AlterIndex(ctx context.Context, in *AlterIndexRequest, opts ...grpc.CallOption) (*AlterIndexResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AlterIndexResponse)
	err := c.cc.Invoke(ctx, Rations_AlterIndex_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) SetSynonymGroup(ctx context.Context, in *SetSynonymGroupRequest, opts ...grpc.CallOption) (*SetSynonymGroupResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SetSynonymGroupResponse)
	err := c.cc.Invoke(ctx, Rations_SetSynonymGroup_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) DeleteSynonymGroup(ctx context.Context, in *DeleteSynonymGroupRequest, opts ...grpc.CallOption) (*DeleteSynonymGroupResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DeleteSynonymGroupResponse)
	err := c.cc.Invoke(ctx, Rations_DeleteSynonymGroup_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) SynonymGroups(ctx context.Context, in *SynonymGroupsRequest, opts ...grpc.CallOption) (*SynonymGroupsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SynonymGroupsResponse)
	err := c.cc.Invoke(ctx, Rations_SynonymGroups_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) DropIndex(ctx context.Context, in *DropIndexRequest, opts ...grpc.CallOption) (*DropIndexResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(DropIndexResponse)
	err := c.cc.Invoke(ctx, Rations_DropIndex_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) ListIndexes(ctx context.Context, in *ListIndexesRequest, opts ...grpc.CallOption) (*ListIndexesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListIndexesResponse)
	err := c.cc.Invoke(ctx, Rations_ListIndexes_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) GetIndex(ctx context.Context, in *GetIndexRequest, opts ...grpc.CallOption) (*GetIndexResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(GetIndexResponse)
	err := c.cc.Invoke(ctx, Rations_GetIndex_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) AddAlias(ctx context.Context, in *AliasRequest, opts ...grpc.CallOption) (*AliasResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AliasResponse)
	err := c.cc.Invoke(ctx, Rations_AddAlias_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) UpdateAlias(ctx context.Context, in *AliasRequest, opts ...grpc.CallOption) (*AliasResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AliasResponse)
	err := c.cc.Invoke(ctx, Rations_UpdateAlias_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) DeleteAlias(ctx context.Context, in *AliasRequest, opts ...grpc.CallOption) (*AliasResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AliasResponse)
	err := c.cc.Invoke(ctx, Rations_DeleteAlias_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) TagValues(ctx context.Context, in *TagValuesRequest, opts ...grpc.CallOption) (*TagValuesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(TagValuesResponse)
	err := c.cc.Invoke(ctx, Rations_TagValues_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) Analyze(ctx context.Context, in *AnalyzeRequest, opts ...grpc.CallOption) (*AnalyzeResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AnalyzeResponse)
	err := c.cc.Invoke(ctx, Rations_Analyze_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashSet(ctx context.Context, in *HashSetRequest, opts ...grpc.CallOption) (*HashSetResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashSetResponse)
	err := c.cc.Invoke(ctx, Rations_HashSet_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashSetMany(ctx context.Context, in *HashSetManyRequest, opts ...grpc.CallOption) (*HashSetManyResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashSetManyResponse)
	err := c.cc.Invoke(ctx, Rations_HashSetMany_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashGet(ctx context.Context, in *HashGetRequest, opts ...grpc.CallOption) (*HashGetResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashGetResponse)
	err := c.cc.Invoke(ctx, Rations_HashGet_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashGetMany(ctx context.Context, in *HashGetManyRequest, opts ...grpc.CallOption) (*HashGetManyResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashGetManyResponse)
	err := c.cc.Invoke(ctx, Rations_HashGetMany_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashGetAll(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*HashGetAllResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashGetAllResponse)
	err := c.cc.Invoke(ctx, Rations_HashGetAll_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashRemove(ctx context.Context, in *HashRemoveRequest, opts ...grpc.CallOption) (*HashRemoveResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashRemoveResponse)
	err := c.cc.Invoke(ctx, Rations_HashRemove_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashSetIfAbsent(ctx context.Context, in *HashFieldValueRequest, opts ...grpc.CallOption) (*HashSetIfAbsentResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashSetIfAbsentResponse)
	err := c.cc.Invoke(ctx, Rations_HashSetIfAbsent_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashHas(ctx context.Context, in *HashFieldRequest, opts ...grpc.CallOption) (*HashHasResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashHasResponse)
	err := c.cc.Invoke(ctx, Rations_HashHas_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashLen(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*HashLenResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashLenResponse)
	err := c.cc.Invoke(ctx, Rations_HashLen_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashFieldNames(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*HashFieldNamesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashFieldNamesResponse)
	err := c.cc.Invoke(ctx, Rations_HashFieldNames_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashFieldValues(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*HashFieldValuesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashFieldValuesResponse)
	err := c.cc.Invoke(ctx, Rations_HashFieldValues_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashFieldLen(ctx context.Context, in *HashFieldRequest, opts ...grpc.CallOption) (*HashLenResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashLenResponse)
	err := c.cc.Invoke(ctx, Rations_HashFieldLen_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashIncrement(ctx context.Context, in *HashIncrementRequest, opts ...grpc.CallOption) (*HashIncrementResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashIncrementResponse)
	err := c.cc.Invoke(ctx, Rations_HashIncrement_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashIncrementFloat(ctx context.Context, in *HashIncrementFloatRequest, opts ...grpc.CallOption) (*HashIncrementFloatResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashIncrementFloatResponse)
	err := c.cc.Invoke(ctx, Rations_HashIncrementFloat_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashRandomFields(ctx context.Context, in *HashRandomFieldsRequest, opts ...grpc.CallOption) (*HashFieldsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashFieldsResponse)
	err := c.cc.Invoke(ctx, Rations_HashRandomFields_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) HashFieldsMatching(ctx context.Context, in *HashFieldsMatchingRequest, opts ...grpc.CallOption) (*HashFieldsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(HashFieldsResponse)
	err := c.cc.Invoke(ctx, Rations_HashFieldsMatching_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) DeleteKeys(ctx context.Context, in *KeysRequest, opts ...grpc.CallOption) (*KeyCountResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(KeyCountResponse)
	err := c.cc.Invoke(ctx, Rations_DeleteKeys_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) KeyExists(ctx context.Context, in *KeysRequest, opts ...grpc.CallOption) (*KeyCountResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(KeyCountResponse)
	err := c.cc.Invoke(ctx, Rations_KeyExists_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) ListKeys(ctx context.Context, in *ListKeysRequest, opts ...grpc.CallOption) (*ListKeysResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListKeysResponse)
	err := c.cc.Invoke(ctx, Rations_ListKeys_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) ExpireKey(ctx context.Context, in *ExpireKeyRequest, opts ...grpc.CallOption) (*AppliedResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AppliedResponse)
	err := c.cc.Invoke(ctx, Rations_ExpireKey_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) ExpireKeyAt(ctx context.Context, in *ExpireKeyRequest, opts ...grpc.CallOption) (*AppliedResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AppliedResponse)
	err := c.cc.Invoke(ctx, Rations_ExpireKeyAt_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) KeyTtl(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*KeyTtlResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(KeyTtlResponse)
	err := c.cc.Invoke(ctx, Rations_KeyTtl_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) PersistKey(ctx context.Context, in *HashKeyRequest, opts ...grpc.CallOption) (*AppliedResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AppliedResponse)
	err := c.cc.Invoke(ctx, Rations_PersistKey_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) Search(ctx context.Context, in *SearchRequest, opts ...grpc.CallOption) (*SearchResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SearchResponse)
	err := c.cc.Invoke(ctx, Rations_Search_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) Aggregate(ctx context.Context, in *AggregateRequest, opts ...grpc.CallOption) (*AggregateResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AggregateResponse)
	err := c.cc.Invoke(ctx, Rations_Aggregate_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) AggregateCursor(ctx context.Context, in *AggregateCursorRequest, opts ...grpc.CallOption) (*CursorBatchResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CursorBatchResponse)
	err := c.cc.Invoke(ctx, Rations_AggregateCursor_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) CursorRead(ctx context.Context, in *CursorReadRequest, opts ...grpc.CallOption) (*CursorBatchResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CursorBatchResponse)
	err := c.cc.Invoke(ctx, Rations_CursorRead_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) CursorDelete(ctx context.Context, in *CursorRequest, opts ...grpc.CallOption) (*CursorDeleteResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CursorDeleteResponse)
	err := c.cc.Invoke(ctx, Rations_CursorDelete_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) CursorSweep(ctx context.Context, in *CursorSweepRequest, opts ...grpc.CallOption) (*CursorSweepResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CursorSweepResponse)
	err := c.cc.Invoke(ctx, Rations_CursorSweep_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) SuggestAdd(ctx context.Context, in *SuggestAddRequest, opts ...grpc.CallOption) (*SuggestAddResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SuggestAddResponse)
	err := c.cc.Invoke(ctx, Rations_SuggestAdd_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) SuggestGet(ctx context.Context, in *SuggestGetRequest, opts ...grpc.CallOption) (*SuggestGetResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SuggestGetResponse)
	err := c.cc.Invoke(ctx, Rations_SuggestGet_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) SuggestDelete(ctx context.Context, in *SuggestDeleteRequest, opts ...grpc.CallOption) (*SuggestDeleteResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SuggestDeleteResponse)
	err := c.cc.Invoke(ctx, Rations_SuggestDelete_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *rationsClient) SuggestLen(ctx context.Context, in *SuggestLenRequest, opts ...grpc.CallOption) (*SuggestLenResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SuggestLenResponse)
	err := c.cc.Invoke(ctx, Rations_SuggestLen_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// RationsServer is the server API for Rations service.
// All implementations must embed UnimplementedRationsServer
// for forward compatibility.
type RationsServer interface {
	// Creates an index over the hashes under its prefixes. If a partition fails, the index is dropped
	// again on the ones that made it, as far as they can be reached; one whose acks timed out keeps it.
	CreateIndex(context.Context, *CreateIndexRequest) (*CreateIndexResponse, error)
	// Adds fields to an index. After a failure some partitions may have the fields and others not:
	// the same call, sent again, adds them to the others and leaves those that have exactly these
	// fields. INVALID_ARGUMENT, with nothing changed, if every partition has them, or if one has a
	// field of the same name with other options. NOT_FOUND if a partition does not have the index.
	// Finish a half-done change before sending another AlterIndex.
	AlterIndex(context.Context, *AlterIndexRequest) (*AlterIndexResponse, error)
	// SetSynonymGroup sets a whole group of words of an index, in place of the words it had. A
	// search or an aggregation for one of them then finds the others too. INVALID_ARGUMENT, with
	// nothing changed, without words, with a word that is empty or has white space, with more than
	// 100 words or for a 1,001st group. NOT_FOUND if there is no index of that name (no alias).
	// Sent again it gives the same result and completes a change that failed half way.
	SetSynonymGroup(context.Context, *SetSynonymGroupRequest) (*SetSynonymGroupResponse, error)
	// DeleteSynonymGroup deletes a group. INVALID_ARGUMENT if no partition has it, NOT_FOUND if
	// there is no index of that name. Sent again it completes a delete that failed half way.
	DeleteSynonymGroup(context.Context, *DeleteSynonymGroupRequest) (*DeleteSynonymGroupResponse, error)
	// SynonymGroups lists the groups of an index (by name or alias), in the order of their names.
	SynonymGroups(context.Context, *SynonymGroupsRequest) (*SynonymGroupsResponse, error)
	// Drops an index; its hashes stay unless `delete_documents` is set. Every partition is asked for
	// the index first: with one that cannot be reached the call is UNAVAILABLE and drops nothing. A
	// partition can still fail after that; the same call, sent again, drops the index where it is
	// left. NOT_FOUND if no partition has an index of this name.
	DropIndex(context.Context, *DropIndexRequest) (*DropIndexResponse, error)
	// The names of the indexes, sorted.
	ListIndexes(context.Context, *ListIndexesRequest) (*ListIndexesResponse, error)
	// An index's definition and its number of documents.
	GetIndex(context.Context, *GetIndexRequest) (*GetIndexResponse, error)
	// Adds an alias, another name for an index. Fails if the alias exists, also on some partitions
	// only, after a call that failed.
	AddAlias(context.Context, *AliasRequest) (*AliasResponse, error)
	// Adds an alias or moves it to another index.
	UpdateAlias(context.Context, *AliasRequest) (*AliasResponse, error)
	// Deletes an alias. The `index` of the request is not used.
	DeleteAlias(context.Context, *AliasRequest) (*AliasResponse, error)
	// The distinct values of a tag field, sorted.
	TagValues(context.Context, *TagValuesRequest) (*TagValuesResponse, error)
	// The terms an analyzer makes of a text; nothing is stored. Any pod answers. A text of more than
	// 64 KiB (65536 bytes) is INVALID_ARGUMENT, and so is one whose terms do not fit in an answer of
	// 4 MiB (an `ngram` tokenizer makes many terms of a long word): analyze it in parts.
	Analyze(context.Context, *AnalyzeRequest) (*AnalyzeResponse, error)
	// Sets fields; the response counts the new ones.
	HashSet(context.Context, *HashSetRequest) (*HashSetResponse, error)
	// Sets the fields of many hashes, of any partitions, as a HashSet for each entry in order: the
	// last value of a repeated key wins. An entry that HashSet would refuse is left out and listed
	// in `rejected`, and the others are written. The call is not atomic. If a partition cannot be
	// reached the whole call fails with UNAVAILABLE, and what was written by then stays; the same
	// call can be sent again, as it sets the same values. In the same way a partition that is nearly
	// full fails the whole call with RESOURCE_EXHAUSTED, and what the other partitions wrote stays,
	// as does what the full one wrote before it was full. The limit is the message size of 4 MiB:
	// a larger request fails with OUT_OF_RANGE and nothing in it is stored.
	// Each refused entry comes back with a message, so the response to tens of thousands of them
	// is larger than 4 MiB: raise the receive limit of a client you generate yourself.
	HashSetMany(context.Context, *HashSetManyRequest) (*HashSetManyResponse, error)
	HashGet(context.Context, *HashGetRequest) (*HashGetResponse, error)
	HashGetMany(context.Context, *HashGetManyRequest) (*HashGetManyResponse, error)
	// Every field and value. For an indexed hash the order is unspecified.
	HashGetAll(context.Context, *HashKeyRequest) (*HashGetAllResponse, error)
	// Deleting the last field deletes the hash.
	HashRemove(context.Context, *HashRemoveRequest) (*HashRemoveResponse, error)
	// Sets the field only if it is not there yet.
	HashSetIfAbsent(context.Context, *HashFieldValueRequest) (*HashSetIfAbsentResponse, error)
	HashHas(context.Context, *HashFieldRequest) (*HashHasResponse, error)
	HashLen(context.Context, *HashKeyRequest) (*HashLenResponse, error)
	HashFieldNames(context.Context, *HashKeyRequest) (*HashFieldNamesResponse, error)
	HashFieldValues(context.Context, *HashKeyRequest) (*HashFieldValuesResponse, error)
	// The length of a field's value in bytes; 0 if it is missing.
	HashFieldLen(context.Context, *HashFieldRequest) (*HashLenResponse, error)
	// Adds to an integer field (a missing one counts as 0).
	HashIncrement(context.Context, *HashIncrementRequest) (*HashIncrementResponse, error)
	// Adds to a float field; the result is the shortest decimal text that
	// reads back as the same number, without an exponent.
	HashIncrementFloat(context.Context, *HashIncrementFloatRequest) (*HashIncrementFloatResponse, error)
	// Random fields. Without `count` one field (or none); a positive count gives distinct
	// fields, a negative one may repeat them.
	HashRandomFields(context.Context, *HashRandomFieldsRequest) (*HashFieldsResponse, error)
	// The fields whose name matches a glob; always the whole matching set (no cursor).
	HashFieldsMatching(context.Context, *HashFieldsMatchingRequest) (*HashFieldsResponse, error)
	// Deletes hashes (and suggestion dictionaries); counts those that existed.
	DeleteKeys(context.Context, *KeysRequest) (*KeyCountResponse, error)
	// Counts the keys that exist.
	KeyExists(context.Context, *KeysRequest) (*KeyCountResponse, error)
	// The keys of every partition matching the glob, sorted. A listing above the server's size
	// limit fails with RESOURCE_EXHAUSTED: use a narrower pattern.
	ListKeys(context.Context, *ListKeysRequest) (*ListKeysResponse, error)
	// The key expires after `seconds`; 0 or less deletes it. `applied` is false if
	// the key does not exist.
	ExpireKey(context.Context, *ExpireKeyRequest) (*AppliedResponse, error)
	// The key expires at a Unix time in seconds.
	ExpireKeyAt(context.Context, *ExpireKeyRequest) (*AppliedResponse, error)
	// What is left of a key's time to live.
	KeyTtl(context.Context, *HashKeyRequest) (*KeyTtlResponse, error)
	// Removes the expiry of a key; `applied` is true only if there was one.
	PersistKey(context.Context, *HashKeyRequest) (*AppliedResponse, error)
	// Searches an index (or an alias) with a query string and typed options. Any
	// pod answers; it gathers the matches of every partition. A reply above the server's size
	// limit fails with RESOURCE_EXHAUSTED: read it in pages or return fewer fields.
	Search(context.Context, *SearchRequest) (*SearchResponse, error)
	// Runs a pipeline over the matches of a query and returns all the rows.
	Aggregate(context.Context, *AggregateRequest) (*AggregateResponse, error)
	// As Aggregate, but returns the first batch of rows and a cursor to read the rest
	// by. The pod that answered keeps the rest in memory; the cursor id names that
	// pod, so any pod answers CursorRead and CursorDelete for it. A cursor idle for longer than
	// `max_idle_ms` (at most and by default 300000) is freed, an index has at most 128 open
	// cursors, and a cursor of a dropped index is gone. A cursor lost with its pod is NOT_FOUND.
	AggregateCursor(context.Context, *AggregateCursorRequest) (*CursorBatchResponse, error)
	// The next batch of a cursor; the batch with `id` 0 is the last and the cursor is gone.
	CursorRead(context.Context, *CursorReadRequest) (*CursorBatchResponse, error)
	CursorDelete(context.Context, *CursorRequest) (*CursorDeleteResponse, error)
	// Frees the cursors of this pod that are idle for too long; how many it freed.
	CursorSweep(context.Context, *CursorSweepRequest) (*CursorSweepResponse, error)
	// Adds a string (or changes its score); the dictionary's size after it. A string that is
	// empty or longer than 255 characters is ignored.
	SuggestAdd(context.Context, *SuggestAddRequest) (*SuggestAddResponse, error)
	// The strings that start with a prefix (2 to 100 characters), best score first.
	SuggestGet(context.Context, *SuggestGetRequest) (*SuggestGetResponse, error)
	SuggestDelete(context.Context, *SuggestDeleteRequest) (*SuggestDeleteResponse, error)
	SuggestLen(context.Context, *SuggestLenRequest) (*SuggestLenResponse, error)
	mustEmbedUnimplementedRationsServer()
}

// UnimplementedRationsServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedRationsServer struct{}

func (UnimplementedRationsServer) CreateIndex(context.Context, *CreateIndexRequest) (*CreateIndexResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method CreateIndex not implemented")
}
func (UnimplementedRationsServer) AlterIndex(context.Context, *AlterIndexRequest) (*AlterIndexResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method AlterIndex not implemented")
}
func (UnimplementedRationsServer) SetSynonymGroup(context.Context, *SetSynonymGroupRequest) (*SetSynonymGroupResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SetSynonymGroup not implemented")
}
func (UnimplementedRationsServer) DeleteSynonymGroup(context.Context, *DeleteSynonymGroupRequest) (*DeleteSynonymGroupResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DeleteSynonymGroup not implemented")
}
func (UnimplementedRationsServer) SynonymGroups(context.Context, *SynonymGroupsRequest) (*SynonymGroupsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SynonymGroups not implemented")
}
func (UnimplementedRationsServer) DropIndex(context.Context, *DropIndexRequest) (*DropIndexResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DropIndex not implemented")
}
func (UnimplementedRationsServer) ListIndexes(context.Context, *ListIndexesRequest) (*ListIndexesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ListIndexes not implemented")
}
func (UnimplementedRationsServer) GetIndex(context.Context, *GetIndexRequest) (*GetIndexResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method GetIndex not implemented")
}
func (UnimplementedRationsServer) AddAlias(context.Context, *AliasRequest) (*AliasResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method AddAlias not implemented")
}
func (UnimplementedRationsServer) UpdateAlias(context.Context, *AliasRequest) (*AliasResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method UpdateAlias not implemented")
}
func (UnimplementedRationsServer) DeleteAlias(context.Context, *AliasRequest) (*AliasResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DeleteAlias not implemented")
}
func (UnimplementedRationsServer) TagValues(context.Context, *TagValuesRequest) (*TagValuesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method TagValues not implemented")
}
func (UnimplementedRationsServer) Analyze(context.Context, *AnalyzeRequest) (*AnalyzeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Analyze not implemented")
}
func (UnimplementedRationsServer) HashSet(context.Context, *HashSetRequest) (*HashSetResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashSet not implemented")
}
func (UnimplementedRationsServer) HashSetMany(context.Context, *HashSetManyRequest) (*HashSetManyResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashSetMany not implemented")
}
func (UnimplementedRationsServer) HashGet(context.Context, *HashGetRequest) (*HashGetResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashGet not implemented")
}
func (UnimplementedRationsServer) HashGetMany(context.Context, *HashGetManyRequest) (*HashGetManyResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashGetMany not implemented")
}
func (UnimplementedRationsServer) HashGetAll(context.Context, *HashKeyRequest) (*HashGetAllResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashGetAll not implemented")
}
func (UnimplementedRationsServer) HashRemove(context.Context, *HashRemoveRequest) (*HashRemoveResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashRemove not implemented")
}
func (UnimplementedRationsServer) HashSetIfAbsent(context.Context, *HashFieldValueRequest) (*HashSetIfAbsentResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashSetIfAbsent not implemented")
}
func (UnimplementedRationsServer) HashHas(context.Context, *HashFieldRequest) (*HashHasResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashHas not implemented")
}
func (UnimplementedRationsServer) HashLen(context.Context, *HashKeyRequest) (*HashLenResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashLen not implemented")
}
func (UnimplementedRationsServer) HashFieldNames(context.Context, *HashKeyRequest) (*HashFieldNamesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashFieldNames not implemented")
}
func (UnimplementedRationsServer) HashFieldValues(context.Context, *HashKeyRequest) (*HashFieldValuesResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashFieldValues not implemented")
}
func (UnimplementedRationsServer) HashFieldLen(context.Context, *HashFieldRequest) (*HashLenResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashFieldLen not implemented")
}
func (UnimplementedRationsServer) HashIncrement(context.Context, *HashIncrementRequest) (*HashIncrementResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashIncrement not implemented")
}
func (UnimplementedRationsServer) HashIncrementFloat(context.Context, *HashIncrementFloatRequest) (*HashIncrementFloatResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashIncrementFloat not implemented")
}
func (UnimplementedRationsServer) HashRandomFields(context.Context, *HashRandomFieldsRequest) (*HashFieldsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashRandomFields not implemented")
}
func (UnimplementedRationsServer) HashFieldsMatching(context.Context, *HashFieldsMatchingRequest) (*HashFieldsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method HashFieldsMatching not implemented")
}
func (UnimplementedRationsServer) DeleteKeys(context.Context, *KeysRequest) (*KeyCountResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method DeleteKeys not implemented")
}
func (UnimplementedRationsServer) KeyExists(context.Context, *KeysRequest) (*KeyCountResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method KeyExists not implemented")
}
func (UnimplementedRationsServer) ListKeys(context.Context, *ListKeysRequest) (*ListKeysResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ListKeys not implemented")
}
func (UnimplementedRationsServer) ExpireKey(context.Context, *ExpireKeyRequest) (*AppliedResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ExpireKey not implemented")
}
func (UnimplementedRationsServer) ExpireKeyAt(context.Context, *ExpireKeyRequest) (*AppliedResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method ExpireKeyAt not implemented")
}
func (UnimplementedRationsServer) KeyTtl(context.Context, *HashKeyRequest) (*KeyTtlResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method KeyTtl not implemented")
}
func (UnimplementedRationsServer) PersistKey(context.Context, *HashKeyRequest) (*AppliedResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method PersistKey not implemented")
}
func (UnimplementedRationsServer) Search(context.Context, *SearchRequest) (*SearchResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Search not implemented")
}
func (UnimplementedRationsServer) Aggregate(context.Context, *AggregateRequest) (*AggregateResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method Aggregate not implemented")
}
func (UnimplementedRationsServer) AggregateCursor(context.Context, *AggregateCursorRequest) (*CursorBatchResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method AggregateCursor not implemented")
}
func (UnimplementedRationsServer) CursorRead(context.Context, *CursorReadRequest) (*CursorBatchResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method CursorRead not implemented")
}
func (UnimplementedRationsServer) CursorDelete(context.Context, *CursorRequest) (*CursorDeleteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method CursorDelete not implemented")
}
func (UnimplementedRationsServer) CursorSweep(context.Context, *CursorSweepRequest) (*CursorSweepResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method CursorSweep not implemented")
}
func (UnimplementedRationsServer) SuggestAdd(context.Context, *SuggestAddRequest) (*SuggestAddResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SuggestAdd not implemented")
}
func (UnimplementedRationsServer) SuggestGet(context.Context, *SuggestGetRequest) (*SuggestGetResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SuggestGet not implemented")
}
func (UnimplementedRationsServer) SuggestDelete(context.Context, *SuggestDeleteRequest) (*SuggestDeleteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SuggestDelete not implemented")
}
func (UnimplementedRationsServer) SuggestLen(context.Context, *SuggestLenRequest) (*SuggestLenResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method SuggestLen not implemented")
}
func (UnimplementedRationsServer) mustEmbedUnimplementedRationsServer() {}
func (UnimplementedRationsServer) testEmbeddedByValue()                 {}

// UnsafeRationsServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to RationsServer will
// result in compilation errors.
type UnsafeRationsServer interface {
	mustEmbedUnimplementedRationsServer()
}

func RegisterRationsServer(s grpc.ServiceRegistrar, srv RationsServer) {
	// If the following call panics, it indicates UnimplementedRationsServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Rations_ServiceDesc, srv)
}

func _Rations_CreateIndex_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateIndexRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).CreateIndex(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_CreateIndex_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).CreateIndex(ctx, req.(*CreateIndexRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_AlterIndex_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AlterIndexRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).AlterIndex(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_AlterIndex_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).AlterIndex(ctx, req.(*AlterIndexRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_SetSynonymGroup_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SetSynonymGroupRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).SetSynonymGroup(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_SetSynonymGroup_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).SetSynonymGroup(ctx, req.(*SetSynonymGroupRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_DeleteSynonymGroup_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteSynonymGroupRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).DeleteSynonymGroup(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_DeleteSynonymGroup_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).DeleteSynonymGroup(ctx, req.(*DeleteSynonymGroupRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_SynonymGroups_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SynonymGroupsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).SynonymGroups(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_SynonymGroups_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).SynonymGroups(ctx, req.(*SynonymGroupsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_DropIndex_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DropIndexRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).DropIndex(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_DropIndex_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).DropIndex(ctx, req.(*DropIndexRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_ListIndexes_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListIndexesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).ListIndexes(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_ListIndexes_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).ListIndexes(ctx, req.(*ListIndexesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_GetIndex_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetIndexRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).GetIndex(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_GetIndex_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).GetIndex(ctx, req.(*GetIndexRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_AddAlias_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AliasRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).AddAlias(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_AddAlias_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).AddAlias(ctx, req.(*AliasRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_UpdateAlias_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AliasRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).UpdateAlias(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_UpdateAlias_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).UpdateAlias(ctx, req.(*AliasRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_DeleteAlias_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AliasRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).DeleteAlias(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_DeleteAlias_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).DeleteAlias(ctx, req.(*AliasRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_TagValues_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(TagValuesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).TagValues(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_TagValues_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).TagValues(ctx, req.(*TagValuesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_Analyze_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AnalyzeRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).Analyze(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_Analyze_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).Analyze(ctx, req.(*AnalyzeRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashSetRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashSet(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashSet_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashSet(ctx, req.(*HashSetRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashSetMany_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashSetManyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashSetMany(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashSetMany_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashSetMany(ctx, req.(*HashSetManyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashGet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashGetRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashGet(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashGet_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashGet(ctx, req.(*HashGetRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashGetMany_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashGetManyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashGetMany(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashGetMany_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashGetMany(ctx, req.(*HashGetManyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashGetAll_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashGetAll(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashGetAll_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashGetAll(ctx, req.(*HashKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashRemove_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashRemoveRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashRemove(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashRemove_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashRemove(ctx, req.(*HashRemoveRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashSetIfAbsent_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashFieldValueRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashSetIfAbsent(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashSetIfAbsent_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashSetIfAbsent(ctx, req.(*HashFieldValueRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashHas_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashFieldRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashHas(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashHas_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashHas(ctx, req.(*HashFieldRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashLen_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashLen(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashLen_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashLen(ctx, req.(*HashKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashFieldNames_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashFieldNames(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashFieldNames_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashFieldNames(ctx, req.(*HashKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashFieldValues_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashFieldValues(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashFieldValues_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashFieldValues(ctx, req.(*HashKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashFieldLen_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashFieldRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashFieldLen(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashFieldLen_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashFieldLen(ctx, req.(*HashFieldRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashIncrement_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashIncrementRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashIncrement(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashIncrement_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashIncrement(ctx, req.(*HashIncrementRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashIncrementFloat_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashIncrementFloatRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashIncrementFloat(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashIncrementFloat_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashIncrementFloat(ctx, req.(*HashIncrementFloatRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashRandomFields_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashRandomFieldsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashRandomFields(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashRandomFields_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashRandomFields(ctx, req.(*HashRandomFieldsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_HashFieldsMatching_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashFieldsMatchingRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).HashFieldsMatching(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_HashFieldsMatching_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).HashFieldsMatching(ctx, req.(*HashFieldsMatchingRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_DeleteKeys_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(KeysRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).DeleteKeys(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_DeleteKeys_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).DeleteKeys(ctx, req.(*KeysRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_KeyExists_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(KeysRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).KeyExists(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_KeyExists_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).KeyExists(ctx, req.(*KeysRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_ListKeys_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListKeysRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).ListKeys(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_ListKeys_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).ListKeys(ctx, req.(*ListKeysRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_ExpireKey_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ExpireKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).ExpireKey(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_ExpireKey_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).ExpireKey(ctx, req.(*ExpireKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_ExpireKeyAt_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ExpireKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).ExpireKeyAt(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_ExpireKeyAt_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).ExpireKeyAt(ctx, req.(*ExpireKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_KeyTtl_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).KeyTtl(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_KeyTtl_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).KeyTtl(ctx, req.(*HashKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_PersistKey_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HashKeyRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).PersistKey(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_PersistKey_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).PersistKey(ctx, req.(*HashKeyRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_Search_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SearchRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).Search(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_Search_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).Search(ctx, req.(*SearchRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_Aggregate_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AggregateRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).Aggregate(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_Aggregate_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).Aggregate(ctx, req.(*AggregateRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_AggregateCursor_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AggregateCursorRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).AggregateCursor(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_AggregateCursor_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).AggregateCursor(ctx, req.(*AggregateCursorRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_CursorRead_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CursorReadRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).CursorRead(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_CursorRead_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).CursorRead(ctx, req.(*CursorReadRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_CursorDelete_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CursorRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).CursorDelete(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_CursorDelete_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).CursorDelete(ctx, req.(*CursorRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_CursorSweep_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CursorSweepRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).CursorSweep(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_CursorSweep_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).CursorSweep(ctx, req.(*CursorSweepRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_SuggestAdd_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SuggestAddRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).SuggestAdd(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_SuggestAdd_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).SuggestAdd(ctx, req.(*SuggestAddRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_SuggestGet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SuggestGetRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).SuggestGet(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_SuggestGet_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).SuggestGet(ctx, req.(*SuggestGetRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_SuggestDelete_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SuggestDeleteRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).SuggestDelete(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_SuggestDelete_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).SuggestDelete(ctx, req.(*SuggestDeleteRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Rations_SuggestLen_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SuggestLenRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RationsServer).SuggestLen(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Rations_SuggestLen_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RationsServer).SuggestLen(ctx, req.(*SuggestLenRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Rations_ServiceDesc is the grpc.ServiceDesc for Rations service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Rations_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "rations.v1.Rations",
	HandlerType: (*RationsServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "CreateIndex",
			Handler:    _Rations_CreateIndex_Handler,
		},
		{
			MethodName: "AlterIndex",
			Handler:    _Rations_AlterIndex_Handler,
		},
		{
			MethodName: "SetSynonymGroup",
			Handler:    _Rations_SetSynonymGroup_Handler,
		},
		{
			MethodName: "DeleteSynonymGroup",
			Handler:    _Rations_DeleteSynonymGroup_Handler,
		},
		{
			MethodName: "SynonymGroups",
			Handler:    _Rations_SynonymGroups_Handler,
		},
		{
			MethodName: "DropIndex",
			Handler:    _Rations_DropIndex_Handler,
		},
		{
			MethodName: "ListIndexes",
			Handler:    _Rations_ListIndexes_Handler,
		},
		{
			MethodName: "GetIndex",
			Handler:    _Rations_GetIndex_Handler,
		},
		{
			MethodName: "AddAlias",
			Handler:    _Rations_AddAlias_Handler,
		},
		{
			MethodName: "UpdateAlias",
			Handler:    _Rations_UpdateAlias_Handler,
		},
		{
			MethodName: "DeleteAlias",
			Handler:    _Rations_DeleteAlias_Handler,
		},
		{
			MethodName: "TagValues",
			Handler:    _Rations_TagValues_Handler,
		},
		{
			MethodName: "Analyze",
			Handler:    _Rations_Analyze_Handler,
		},
		{
			MethodName: "HashSet",
			Handler:    _Rations_HashSet_Handler,
		},
		{
			MethodName: "HashSetMany",
			Handler:    _Rations_HashSetMany_Handler,
		},
		{
			MethodName: "HashGet",
			Handler:    _Rations_HashGet_Handler,
		},
		{
			MethodName: "HashGetMany",
			Handler:    _Rations_HashGetMany_Handler,
		},
		{
			MethodName: "HashGetAll",
			Handler:    _Rations_HashGetAll_Handler,
		},
		{
			MethodName: "HashRemove",
			Handler:    _Rations_HashRemove_Handler,
		},
		{
			MethodName: "HashSetIfAbsent",
			Handler:    _Rations_HashSetIfAbsent_Handler,
		},
		{
			MethodName: "HashHas",
			Handler:    _Rations_HashHas_Handler,
		},
		{
			MethodName: "HashLen",
			Handler:    _Rations_HashLen_Handler,
		},
		{
			MethodName: "HashFieldNames",
			Handler:    _Rations_HashFieldNames_Handler,
		},
		{
			MethodName: "HashFieldValues",
			Handler:    _Rations_HashFieldValues_Handler,
		},
		{
			MethodName: "HashFieldLen",
			Handler:    _Rations_HashFieldLen_Handler,
		},
		{
			MethodName: "HashIncrement",
			Handler:    _Rations_HashIncrement_Handler,
		},
		{
			MethodName: "HashIncrementFloat",
			Handler:    _Rations_HashIncrementFloat_Handler,
		},
		{
			MethodName: "HashRandomFields",
			Handler:    _Rations_HashRandomFields_Handler,
		},
		{
			MethodName: "HashFieldsMatching",
			Handler:    _Rations_HashFieldsMatching_Handler,
		},
		{
			MethodName: "DeleteKeys",
			Handler:    _Rations_DeleteKeys_Handler,
		},
		{
			MethodName: "KeyExists",
			Handler:    _Rations_KeyExists_Handler,
		},
		{
			MethodName: "ListKeys",
			Handler:    _Rations_ListKeys_Handler,
		},
		{
			MethodName: "ExpireKey",
			Handler:    _Rations_ExpireKey_Handler,
		},
		{
			MethodName: "ExpireKeyAt",
			Handler:    _Rations_ExpireKeyAt_Handler,
		},
		{
			MethodName: "KeyTtl",
			Handler:    _Rations_KeyTtl_Handler,
		},
		{
			MethodName: "PersistKey",
			Handler:    _Rations_PersistKey_Handler,
		},
		{
			MethodName: "Search",
			Handler:    _Rations_Search_Handler,
		},
		{
			MethodName: "Aggregate",
			Handler:    _Rations_Aggregate_Handler,
		},
		{
			MethodName: "AggregateCursor",
			Handler:    _Rations_AggregateCursor_Handler,
		},
		{
			MethodName: "CursorRead",
			Handler:    _Rations_CursorRead_Handler,
		},
		{
			MethodName: "CursorDelete",
			Handler:    _Rations_CursorDelete_Handler,
		},
		{
			MethodName: "CursorSweep",
			Handler:    _Rations_CursorSweep_Handler,
		},
		{
			MethodName: "SuggestAdd",
			Handler:    _Rations_SuggestAdd_Handler,
		},
		{
			MethodName: "SuggestGet",
			Handler:    _Rations_SuggestGet_Handler,
		},
		{
			MethodName: "SuggestDelete",
			Handler:    _Rations_SuggestDelete_Handler,
		},
		{
			MethodName: "SuggestLen",
			Handler:    _Rations_SuggestLen_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "rations/v1/rations.proto",
}

const (
	Internal_QueryParts_FullMethodName = "/rations.v1.Internal/QueryParts"
	Internal_Forward_FullMethodName    = "/rations.v1.Internal/Forward"
)

// InternalClient is the client API for Internal service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type InternalClient interface {
	// The mergeable part of a query over this partition's records (library QueryParts,
	// encoded), to be merged with the parts of the other partitions.
	QueryParts(ctx context.Context, in *PartsRequest, opts ...grpc.CallOption) (*PartsResponse, error)
	// For pods only: a key operation, an index change or a cursor read that the pod a client
	// talks to forwards to the pod that owns it. The words of the message are a private encoding
	// between pods, not an API: they change without notice.
	Forward(ctx context.Context, in *ForwardRequest, opts ...grpc.CallOption) (*ForwardReply, error)
}

type internalClient struct {
	cc grpc.ClientConnInterface
}

func NewInternalClient(cc grpc.ClientConnInterface) InternalClient {
	return &internalClient{cc}
}

func (c *internalClient) QueryParts(ctx context.Context, in *PartsRequest, opts ...grpc.CallOption) (*PartsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(PartsResponse)
	err := c.cc.Invoke(ctx, Internal_QueryParts_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *internalClient) Forward(ctx context.Context, in *ForwardRequest, opts ...grpc.CallOption) (*ForwardReply, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ForwardReply)
	err := c.cc.Invoke(ctx, Internal_Forward_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// InternalServer is the server API for Internal service.
// All implementations must embed UnimplementedInternalServer
// for forward compatibility.
type InternalServer interface {
	// The mergeable part of a query over this partition's records (library QueryParts,
	// encoded), to be merged with the parts of the other partitions.
	QueryParts(context.Context, *PartsRequest) (*PartsResponse, error)
	// For pods only: a key operation, an index change or a cursor read that the pod a client
	// talks to forwards to the pod that owns it. The words of the message are a private encoding
	// between pods, not an API: they change without notice.
	Forward(context.Context, *ForwardRequest) (*ForwardReply, error)
	mustEmbedUnimplementedInternalServer()
}

// UnimplementedInternalServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedInternalServer struct{}

func (UnimplementedInternalServer) QueryParts(context.Context, *PartsRequest) (*PartsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "method QueryParts not implemented")
}
func (UnimplementedInternalServer) Forward(context.Context, *ForwardRequest) (*ForwardReply, error) {
	return nil, status.Error(codes.Unimplemented, "method Forward not implemented")
}
func (UnimplementedInternalServer) mustEmbedUnimplementedInternalServer() {}
func (UnimplementedInternalServer) testEmbeddedByValue()                  {}

// UnsafeInternalServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to InternalServer will
// result in compilation errors.
type UnsafeInternalServer interface {
	mustEmbedUnimplementedInternalServer()
}

func RegisterInternalServer(s grpc.ServiceRegistrar, srv InternalServer) {
	// If the following call panics, it indicates UnimplementedInternalServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Internal_ServiceDesc, srv)
}

func _Internal_QueryParts_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(PartsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(InternalServer).QueryParts(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Internal_QueryParts_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(InternalServer).QueryParts(ctx, req.(*PartsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Internal_Forward_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ForwardRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(InternalServer).Forward(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Internal_Forward_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(InternalServer).Forward(ctx, req.(*ForwardRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Internal_ServiceDesc is the grpc.ServiceDesc for Internal service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Internal_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "rations.v1.Internal",
	HandlerType: (*InternalServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "QueryParts",
			Handler:    _Internal_QueryParts_Handler,
		},
		{
			MethodName: "Forward",
			Handler:    _Internal_Forward_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "rations/v1/rations.proto",
}

const (
	Replication_Stream_FullMethodName        = "/rations.v1.Replication/Stream"
	Replication_ReportApplied_FullMethodName = "/rations.v1.Replication/ReportApplied"
	Replication_CopySlots_FullMethodName     = "/rations.v1.Replication/CopySlots"
	Replication_CopyStep_FullMethodName      = "/rations.v1.Replication/CopyStep"
	Replication_SplitCheck_FullMethodName    = "/rations.v1.Replication/SplitCheck"
)

// ReplicationClient is the client API for Replication service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type ReplicationClient interface {
	Stream(ctx context.Context, in *ReplicationRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ReplicationMessage], error)
	// A replica tells its master how far it has applied. Sent after every batch
	// it applies and at least every 100 ms. The master uses it for the in-sync set and to
	// release ALL writes. Only a master serves it; a replica answers FAILED_PRECONDITION.
	ReportApplied(ctx context.Context, in *AppliedReport, opts ...grpc.CallOption) (*AppliedAck, error)
	// Streams the records of some slots to the master of another partition: a full sync, then
	// the log, as Stream does, but both hold only what belongs to those slots, and every
	// collection, index definition and alias. The caller is no replica: it reports nothing, no
	// write waits for it, and it starts again from nothing when the stream ends. Only a master
	// serves it; a replica answers FAILED_PRECONDITION.
	CopySlots(ctx context.Context, in *CopySlotsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ReplicationMessage], error)
	// The master that a copy of slots comes from asks the master that makes the copy how far it is,
	// or to end it, so that the slots can change owner. A replica answers FAILED_PRECONDITION; ABORTED
	// means that there is no such copy, or that it did not get that far in time.
	CopyStep(ctx context.Context, in *CopyStepRequest, opts ...grpc.CallOption) (*CopyStepReply, error)
	// Asked of every pod before a split begins. That a pod answers says that its version knows
	// splits: one that does not answers UNIMPLEMENTED, and no split begins while there is one.
	SplitCheck(ctx context.Context, in *SplitCheckRequest, opts ...grpc.CallOption) (*SplitCheckReply, error)
}

type replicationClient struct {
	cc grpc.ClientConnInterface
}

func NewReplicationClient(cc grpc.ClientConnInterface) ReplicationClient {
	return &replicationClient{cc}
}

func (c *replicationClient) Stream(ctx context.Context, in *ReplicationRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ReplicationMessage], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Replication_ServiceDesc.Streams[0], Replication_Stream_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[ReplicationRequest, ReplicationMessage]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Replication_StreamClient = grpc.ServerStreamingClient[ReplicationMessage]

func (c *replicationClient) ReportApplied(ctx context.Context, in *AppliedReport, opts ...grpc.CallOption) (*AppliedAck, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AppliedAck)
	err := c.cc.Invoke(ctx, Replication_ReportApplied_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *replicationClient) CopySlots(ctx context.Context, in *CopySlotsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[ReplicationMessage], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Replication_ServiceDesc.Streams[1], Replication_CopySlots_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[CopySlotsRequest, ReplicationMessage]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Replication_CopySlotsClient = grpc.ServerStreamingClient[ReplicationMessage]

func (c *replicationClient) CopyStep(ctx context.Context, in *CopyStepRequest, opts ...grpc.CallOption) (*CopyStepReply, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CopyStepReply)
	err := c.cc.Invoke(ctx, Replication_CopyStep_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *replicationClient) SplitCheck(ctx context.Context, in *SplitCheckRequest, opts ...grpc.CallOption) (*SplitCheckReply, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SplitCheckReply)
	err := c.cc.Invoke(ctx, Replication_SplitCheck_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ReplicationServer is the server API for Replication service.
// All implementations must embed UnimplementedReplicationServer
// for forward compatibility.
type ReplicationServer interface {
	Stream(*ReplicationRequest, grpc.ServerStreamingServer[ReplicationMessage]) error
	// A replica tells its master how far it has applied. Sent after every batch
	// it applies and at least every 100 ms. The master uses it for the in-sync set and to
	// release ALL writes. Only a master serves it; a replica answers FAILED_PRECONDITION.
	ReportApplied(context.Context, *AppliedReport) (*AppliedAck, error)
	// Streams the records of some slots to the master of another partition: a full sync, then
	// the log, as Stream does, but both hold only what belongs to those slots, and every
	// collection, index definition and alias. The caller is no replica: it reports nothing, no
	// write waits for it, and it starts again from nothing when the stream ends. Only a master
	// serves it; a replica answers FAILED_PRECONDITION.
	CopySlots(*CopySlotsRequest, grpc.ServerStreamingServer[ReplicationMessage]) error
	// The master that a copy of slots comes from asks the master that makes the copy how far it is,
	// or to end it, so that the slots can change owner. A replica answers FAILED_PRECONDITION; ABORTED
	// means that there is no such copy, or that it did not get that far in time.
	CopyStep(context.Context, *CopyStepRequest) (*CopyStepReply, error)
	// Asked of every pod before a split begins. That a pod answers says that its version knows
	// splits: one that does not answers UNIMPLEMENTED, and no split begins while there is one.
	SplitCheck(context.Context, *SplitCheckRequest) (*SplitCheckReply, error)
	mustEmbedUnimplementedReplicationServer()
}

// UnimplementedReplicationServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedReplicationServer struct{}

func (UnimplementedReplicationServer) Stream(*ReplicationRequest, grpc.ServerStreamingServer[ReplicationMessage]) error {
	return status.Error(codes.Unimplemented, "method Stream not implemented")
}
func (UnimplementedReplicationServer) ReportApplied(context.Context, *AppliedReport) (*AppliedAck, error) {
	return nil, status.Error(codes.Unimplemented, "method ReportApplied not implemented")
}
func (UnimplementedReplicationServer) CopySlots(*CopySlotsRequest, grpc.ServerStreamingServer[ReplicationMessage]) error {
	return status.Error(codes.Unimplemented, "method CopySlots not implemented")
}
func (UnimplementedReplicationServer) CopyStep(context.Context, *CopyStepRequest) (*CopyStepReply, error) {
	return nil, status.Error(codes.Unimplemented, "method CopyStep not implemented")
}
func (UnimplementedReplicationServer) SplitCheck(context.Context, *SplitCheckRequest) (*SplitCheckReply, error) {
	return nil, status.Error(codes.Unimplemented, "method SplitCheck not implemented")
}
func (UnimplementedReplicationServer) mustEmbedUnimplementedReplicationServer() {}
func (UnimplementedReplicationServer) testEmbeddedByValue()                     {}

// UnsafeReplicationServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to ReplicationServer will
// result in compilation errors.
type UnsafeReplicationServer interface {
	mustEmbedUnimplementedReplicationServer()
}

func RegisterReplicationServer(s grpc.ServiceRegistrar, srv ReplicationServer) {
	// If the following call panics, it indicates UnimplementedReplicationServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Replication_ServiceDesc, srv)
}

func _Replication_Stream_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(ReplicationRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(ReplicationServer).Stream(m, &grpc.GenericServerStream[ReplicationRequest, ReplicationMessage]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Replication_StreamServer = grpc.ServerStreamingServer[ReplicationMessage]

func _Replication_ReportApplied_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AppliedReport)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ReplicationServer).ReportApplied(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Replication_ReportApplied_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ReplicationServer).ReportApplied(ctx, req.(*AppliedReport))
	}
	return interceptor(ctx, in, info, handler)
}

func _Replication_CopySlots_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(CopySlotsRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(ReplicationServer).CopySlots(m, &grpc.GenericServerStream[CopySlotsRequest, ReplicationMessage]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Replication_CopySlotsServer = grpc.ServerStreamingServer[ReplicationMessage]

func _Replication_CopyStep_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CopyStepRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ReplicationServer).CopyStep(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Replication_CopyStep_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ReplicationServer).CopyStep(ctx, req.(*CopyStepRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Replication_SplitCheck_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SplitCheckRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ReplicationServer).SplitCheck(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Replication_SplitCheck_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ReplicationServer).SplitCheck(ctx, req.(*SplitCheckRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Replication_ServiceDesc is the grpc.ServiceDesc for Replication service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Replication_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "rations.v1.Replication",
	HandlerType: (*ReplicationServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "ReportApplied",
			Handler:    _Replication_ReportApplied_Handler,
		},
		{
			MethodName: "CopyStep",
			Handler:    _Replication_CopyStep_Handler,
		},
		{
			MethodName: "SplitCheck",
			Handler:    _Replication_SplitCheck_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Stream",
			Handler:       _Replication_Stream_Handler,
			ServerStreams: true,
		},
		{
			StreamName:    "CopySlots",
			Handler:       _Replication_CopySlots_Handler,
			ServerStreams: true,
		},
	},
	Metadata: "rations/v1/rations.proto",
}

const (
	PlaygroundIsolation_PrepareReplica_FullMethodName = "/rations.v1.PlaygroundIsolation/PrepareReplica"
	PlaygroundIsolation_IsolateMaster_FullMethodName  = "/rations.v1.PlaygroundIsolation/IsolateMaster"
)

// PlaygroundIsolationClient is the client API for PlaygroundIsolation service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
//
// Registered only by the local playground deployment. Requests address one pod and term.
type PlaygroundIsolationClient interface {
	PrepareReplica(ctx context.Context, in *IsolationTarget, opts ...grpc.CallOption) (*IsolationResult, error)
	IsolateMaster(ctx context.Context, in *IsolationTarget, opts ...grpc.CallOption) (*IsolationResult, error)
}

type playgroundIsolationClient struct {
	cc grpc.ClientConnInterface
}

func NewPlaygroundIsolationClient(cc grpc.ClientConnInterface) PlaygroundIsolationClient {
	return &playgroundIsolationClient{cc}
}

func (c *playgroundIsolationClient) PrepareReplica(ctx context.Context, in *IsolationTarget, opts ...grpc.CallOption) (*IsolationResult, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(IsolationResult)
	err := c.cc.Invoke(ctx, PlaygroundIsolation_PrepareReplica_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *playgroundIsolationClient) IsolateMaster(ctx context.Context, in *IsolationTarget, opts ...grpc.CallOption) (*IsolationResult, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(IsolationResult)
	err := c.cc.Invoke(ctx, PlaygroundIsolation_IsolateMaster_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// PlaygroundIsolationServer is the server API for PlaygroundIsolation service.
// All implementations must embed UnimplementedPlaygroundIsolationServer
// for forward compatibility.
//
// Registered only by the local playground deployment. Requests address one pod and term.
type PlaygroundIsolationServer interface {
	PrepareReplica(context.Context, *IsolationTarget) (*IsolationResult, error)
	IsolateMaster(context.Context, *IsolationTarget) (*IsolationResult, error)
	mustEmbedUnimplementedPlaygroundIsolationServer()
}

// UnimplementedPlaygroundIsolationServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedPlaygroundIsolationServer struct{}

func (UnimplementedPlaygroundIsolationServer) PrepareReplica(context.Context, *IsolationTarget) (*IsolationResult, error) {
	return nil, status.Error(codes.Unimplemented, "method PrepareReplica not implemented")
}
func (UnimplementedPlaygroundIsolationServer) IsolateMaster(context.Context, *IsolationTarget) (*IsolationResult, error) {
	return nil, status.Error(codes.Unimplemented, "method IsolateMaster not implemented")
}
func (UnimplementedPlaygroundIsolationServer) mustEmbedUnimplementedPlaygroundIsolationServer() {}
func (UnimplementedPlaygroundIsolationServer) testEmbeddedByValue()                             {}

// UnsafePlaygroundIsolationServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to PlaygroundIsolationServer will
// result in compilation errors.
type UnsafePlaygroundIsolationServer interface {
	mustEmbedUnimplementedPlaygroundIsolationServer()
}

func RegisterPlaygroundIsolationServer(s grpc.ServiceRegistrar, srv PlaygroundIsolationServer) {
	// If the following call panics, it indicates UnimplementedPlaygroundIsolationServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&PlaygroundIsolation_ServiceDesc, srv)
}

func _PlaygroundIsolation_PrepareReplica_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(IsolationTarget)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(PlaygroundIsolationServer).PrepareReplica(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: PlaygroundIsolation_PrepareReplica_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(PlaygroundIsolationServer).PrepareReplica(ctx, req.(*IsolationTarget))
	}
	return interceptor(ctx, in, info, handler)
}

func _PlaygroundIsolation_IsolateMaster_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(IsolationTarget)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(PlaygroundIsolationServer).IsolateMaster(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: PlaygroundIsolation_IsolateMaster_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(PlaygroundIsolationServer).IsolateMaster(ctx, req.(*IsolationTarget))
	}
	return interceptor(ctx, in, info, handler)
}

// PlaygroundIsolation_ServiceDesc is the grpc.ServiceDesc for PlaygroundIsolation service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var PlaygroundIsolation_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "rations.v1.PlaygroundIsolation",
	HandlerType: (*PlaygroundIsolationServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "PrepareReplica",
			Handler:    _PlaygroundIsolation_PrepareReplica_Handler,
		},
		{
			MethodName: "IsolateMaster",
			Handler:    _PlaygroundIsolation_IsolateMaster_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "rations/v1/rations.proto",
}
