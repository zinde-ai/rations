package client

import (
	"context"
	"fmt"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/zinde-ai/rations/go/client/pb"
)

// Field is a hash field: a name and its value.
type Field struct {
	Name  string
	Value []byte
}

func fieldsProto(fields []Field) []*pb.Field {
	out := make([]*pb.Field, 0, len(fields))
	for _, f := range fields {
		out = append(out, &pb.Field{Name: f.Name, Value: f.Value})
	}
	return out
}

func fieldsOf(fields []*pb.Field) []Field {
	out := make([]Field, 0, len(fields))
	for _, f := range fields {
		out = append(out, Field{Name: f.GetName(), Value: f.GetValue()})
	}
	return out
}

// HashSet sets fields of the hash under key and returns how many of them were new. A hash
// under a prefix of an index is searchable as soon as the call returns.
func (c *Client) HashSet(ctx context.Context, key string, fields ...Field) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashSet(ctx, &pb.HashSetRequest{Key: key, Fields: fieldsProto(fields)})
	if err != nil {
		return 0, err
	}
	return int64(reply.GetAdded()), nil
}

// HashEntry is a hash to write with [Client.HashSetMany]: its key and the fields to set.
type HashEntry struct {
	Key    string
	Fields []Field
}

// HashSetManyReport is the outcome of [Client.HashSetMany].
type HashSetManyReport struct {
	// Written is how many entries were written. A key repeated in the call counts each time.
	Written int64
	// NewFields is how many fields were new, over all the entries written. A call that was tried
	// again after a failure does not count the fields its first try had set.
	NewFields int64
	// Rejected are the entries that were not written, in input order. Only when a key is repeated
	// can its place among entries that are not valid UTF-8 be that of an earlier entry with the key.
	Rejected []RejectedHash
}

// RejectedHash is an entry that was not written: its key and the reason.
type RejectedHash struct {
	Key    string
	Reason string
}

// manyBytes is the most bytes of hashes in one request of HashSetMany, well under the server's
// limit of 4 MiB for a message.
const manyBytes = 3 << 20

// size is the size of the entry in a request, or a little more: a part of a message takes its
// bytes, its length (up to 5 bytes) and a tag.
func (e HashEntry) size() int {
	const part = 6
	n := len(e.Key) + 2*part
	for _, f := range e.Fields {
		n += len(f.Name) + len(f.Value) + 3*part
	}
	return n
}

// requestLen is how many of the first entries go into one request of at most limit bytes: at
// least one.
func requestLen(entries []HashEntry, limit int) int {
	size := 0
	for i, e := range entries {
		size += e.size()
		if i > 0 && size > limit {
			return i
		}
	}
	return len(entries)
}

// HashSetMany sets the fields of many hashes with one request to the server instead of one for
// each hash. The result is that of [Client.HashSet] for each entry in order, so the last value of a
// repeated key wins, and the hashes are searchable when it returns.
//
// An entry that HashSet would refuse (for example a value that is not a number for a numeric
// field of an index, or a key that is not valid UTF-8) is left out and listed in the report's
// Rejected; the others are written.
//
// More than about 3 MiB is sent in several requests, one after another; the client's timeout is for
// each of them, a deadline of ctx for all. The call is not atomic: when it fails, some of the
// entries may have been written. The report then counts the requests that were done before the one
// that failed, and the error says how many entries they had. The call can be made again, as it sets
// the same values. A single entry of more than 4 MiB fails with OUT_OF_RANGE.
func (c *Client) HashSetMany(ctx context.Context, entries []HashEntry) (HashSetManyReport, error) {
	var report HashSetManyReport
	for done := 0; done < len(entries); {
		part := entries[done:]
		part = part[:requestLen(part, manyBytes)]
		if err := c.hashSetPart(ctx, part, &report); err != nil {
			if done > 0 {
				s := status.Convert(err)
				err = status.Errorf(s.Code(), "%s (the first %d of %d entries are done, %d of them written)",
					s.Message(), done, len(entries), report.Written)
			}
			return report, err
		}
		done += len(part)
	}
	return report, nil
}

// notText says why the entry cannot be sent: its key or a field name is not valid UTF-8, which a
// message does not carry. It is empty for an entry that can.
func (e HashEntry) notText() string {
	if !utf8.ValidString(e.Key) {
		return "the key is not valid UTF-8"
	}
	for _, f := range e.Fields {
		if !utf8.ValidString(f.Name) {
			return fmt.Sprintf("the field name %q is not valid UTF-8", f.Name)
		}
	}
	return ""
}

// hashSetPart sends one request of HashSetMany and adds its outcome to the report.
func (c *Client) hashSetPart(ctx context.Context, entries []HashEntry, report *HashSetManyReport) error {
	request := &pb.HashSetManyRequest{Entries: make([]*pb.HashEntry, 0, len(entries))}
	for _, e := range entries {
		if e.notText() == "" {
			request.Entries = append(request.Entries, &pb.HashEntry{Key: e.Key, Fields: fieldsProto(e.Fields)})
		}
	}
	var reply *pb.HashSetManyResponse
	if len(request.Entries) > 0 {
		ctx, cancel := c.context(ctx)
		defer cancel()
		var err error
		// gRPC sends a request that no pod took to another one only if it kept it, by default at most 256 KiB.
		reply, err = c.rpc.HashSetMany(ctx, request, grpc.MaxRetryRPCBufferSize(manyBytes+1<<20))
		if err != nil {
			return err
		}
	}
	report.Written += int64(reply.GetWritten())
	report.NewFields += int64(reply.GetNewFields())
	refused := reply.GetRejected()
	if len(request.Entries) == len(entries) {
		for _, r := range refused {
			report.Rejected = append(report.Rejected, RejectedHash{Key: r.GetKey(), Reason: r.GetMessage()})
		}
		return nil
	}
	// Some entries were not sent: list them among those the server refused, in input order.
	for _, e := range entries {
		if reason := e.notText(); reason != "" {
			report.Rejected = append(report.Rejected, RejectedHash{Key: e.Key, Reason: reason})
		} else if len(refused) > 0 && refused[0].GetKey() == e.Key {
			report.Rejected = append(report.Rejected, RejectedHash{Key: e.Key, Reason: refused[0].GetMessage()})
			refused = refused[1:]
		}
	}
	return nil
}

// HashGet reads a field; ok is false when the key or the field is missing.
func (c *Client) HashGet(ctx context.Context, key, field string) (value []byte, ok bool, err error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashGet(ctx, &pb.HashGetRequest{Key: key, Field: field})
	if err != nil {
		return nil, false, err
	}
	return reply.GetValue(), reply.GetFound(), nil
}

// HashGetMany reads one value for each field, in order; nil for a field that is missing.
func (c *Client) HashGetMany(ctx context.Context, key string, fields ...string) ([][]byte, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashGetMany(ctx, &pb.HashGetManyRequest{Key: key, Fields: fields})
	if err != nil {
		return nil, err
	}
	values := make([][]byte, 0, len(reply.GetValues()))
	for _, v := range reply.GetValues() {
		if v.GetFound() {
			value := v.GetValue()
			if value == nil {
				value = []byte{}
			}
			values = append(values, value)
		} else {
			values = append(values, nil)
		}
	}
	return values, nil
}

// HashGetAll reads every field and value. For an indexed hash the order is unspecified.
func (c *Client) HashGetAll(ctx context.Context, key string) ([]Field, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashGetAll(ctx, &pb.HashKeyRequest{Key: key})
	if err != nil {
		return nil, err
	}
	return fieldsOf(reply.GetFields()), nil
}

// HashRemove removes fields and returns how many fields were removed. Deleting the last field deletes the
// hash.
func (c *Client) HashRemove(ctx context.Context, key string, fields ...string) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashRemove(ctx, &pb.HashRemoveRequest{Key: key, Fields: fields})
	if err != nil {
		return 0, err
	}
	return int64(reply.GetRemoved()), nil
}

// HashSetIfAbsent sets a field only if it is missing, and says whether it did.
func (c *Client) HashSetIfAbsent(ctx context.Context, key, field string, value []byte) (bool, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashSetIfAbsent(ctx, &pb.HashFieldValueRequest{Key: key, Field: field, Value: value})
	if err != nil {
		return false, err
	}
	return reply.GetSet(), nil
}

// HashHas says whether the field exists.
func (c *Client) HashHas(ctx context.Context, key, field string) (bool, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashHas(ctx, &pb.HashFieldRequest{Key: key, Field: field})
	if err != nil {
		return false, err
	}
	return reply.GetExists(), nil
}

// HashLen is the number of fields of the hash.
func (c *Client) HashLen(ctx context.Context, key string) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashLen(ctx, &pb.HashKeyRequest{Key: key})
	if err != nil {
		return 0, err
	}
	return int64(reply.GetLen()), nil
}

// HashFieldNames returns the names of the fields.
func (c *Client) HashFieldNames(ctx context.Context, key string) ([]string, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashFieldNames(ctx, &pb.HashKeyRequest{Key: key})
	if err != nil {
		return nil, err
	}
	return reply.GetNames(), nil
}

// HashFieldValues returns the values of the fields.
func (c *Client) HashFieldValues(ctx context.Context, key string) ([][]byte, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashFieldValues(ctx, &pb.HashKeyRequest{Key: key})
	if err != nil {
		return nil, err
	}
	return reply.GetValues(), nil
}

// HashFieldLen returns the length of a field's value in bytes, 0 if it is missing.
func (c *Client) HashFieldLen(ctx context.Context, key, field string) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashFieldLen(ctx, &pb.HashFieldRequest{Key: key, Field: field})
	if err != nil {
		return 0, err
	}
	return int64(reply.GetLen()), nil
}

// HashIncrement adds to the integer in a field (a missing field counts as 0) and
// returns the new value.
func (c *Client) HashIncrement(ctx context.Context, key, field string, by int64) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashIncrement(ctx, &pb.HashIncrementRequest{Key: key, Field: field, By: by})
	if err != nil {
		return 0, err
	}
	return reply.GetValue(), nil
}

// HashIncrementFloat adds to the number in a field and returns the new value as
// the shortest decimal text that reads back as the result, without an exponent.
func (c *Client) HashIncrementFloat(ctx context.Context, key, field string, by float64) (string, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashIncrementFloat(ctx, &pb.HashIncrementFloatRequest{Key: key, Field: field, By: by})
	if err != nil {
		return "", err
	}
	return reply.GetValue(), nil
}

// HashRandomFields returns random fields: without count one random field, with it
// that many (a negative count may repeat fields). Fields come with their values.
func (c *Client) HashRandomFields(ctx context.Context, key string, count *int64) ([]Field, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashRandomFields(ctx, &pb.HashRandomFieldsRequest{Key: key, Count: count, WithValues: count != nil})
	if err != nil {
		return nil, err
	}
	return fieldsOf(reply.GetFields()), nil
}

// HashFieldsMatching returns the fields of the whole hash whose name matches the glob pattern (empty
// matches all), with their values.
func (c *Client) HashFieldsMatching(ctx context.Context, key, pattern string) ([]Field, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.HashFieldsMatching(ctx, &pb.HashFieldsMatchingRequest{Key: key, Pattern: pattern})
	if err != nil {
		return nil, err
	}
	return fieldsOf(reply.GetFields()), nil
}

// Delete deletes the keys and returns how many existed.
func (c *Client) Delete(ctx context.Context, keys ...string) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.DeleteKeys(ctx, &pb.KeysRequest{Keys: keys})
	if err != nil {
		return 0, err
	}
	return int64(reply.GetCount()), nil
}

// Exists says how many of the keys exist (a key given twice counts twice).
func (c *Client) Exists(ctx context.Context, keys ...string) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.KeyExists(ctx, &pb.KeysRequest{Keys: keys})
	if err != nil {
		return 0, err
	}
	return int64(reply.GetCount()), nil
}

// ListKeys returns the keys that match the glob pattern.
func (c *Client) ListKeys(ctx context.Context, pattern string) ([]string, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.ListKeys(ctx, &pb.ListKeysRequest{Pattern: pattern})
	if err != nil {
		return nil, err
	}
	return reply.GetKeys(), nil
}

// Expire makes the key expire after ttl, rounded up to whole seconds (zero deletes it).
// It says whether the key existed.
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	seconds := int64((ttl + time.Second - 1) / time.Second)
	reply, err := c.rpc.ExpireKey(ctx, &pb.ExpireKeyRequest{Key: key, Seconds: seconds})
	if err != nil {
		return false, err
	}
	return reply.GetApplied(), nil
}

// ExpireAt sets the key to expire at a time, in whole seconds. It says whether the key
// existed.
func (c *Client) ExpireAt(ctx context.Context, key string, at time.Time) (bool, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.ExpireKeyAt(ctx, &pb.ExpireKeyRequest{Key: key, Seconds: at.Unix()})
	if err != nil {
		return false, err
	}
	return reply.GetApplied(), nil
}

// TTL returns what is left of the key's life. ok is false when the key does not exist or
// never expires.
func (c *Client) TTL(ctx context.Context, key string) (left time.Duration, ok bool, err error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.KeyTtl(ctx, &pb.HashKeyRequest{Key: key})
	if err != nil {
		return 0, false, err
	}
	if !reply.GetFound() || !reply.GetHasExpiry() {
		return 0, false, nil
	}
	return time.Duration(reply.GetRemainingMs()) * time.Millisecond, true, nil
}

// Persist removes the key's expiry and says whether there was one.
func (c *Client) Persist(ctx context.Context, key string) (bool, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.PersistKey(ctx, &pb.HashKeyRequest{Key: key})
	if err != nil {
		return false, err
	}
	return reply.GetApplied(), nil
}
