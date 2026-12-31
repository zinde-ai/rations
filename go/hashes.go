package rations

import (
	"fmt"
	"time"
	"unicode/utf8"
)

// Field is a hash field: a name and its value.
type Field struct {
	Name  string
	Value []byte
}

func keyRequest(key string) *request {
	w := &request{}
	w.str(key)
	return w
}

func fieldRequest(key, field string) *request {
	w := keyRequest(key)
	w.str(field)
	return w
}

func fieldsRequest(key string, fields []string) *request {
	w := keyRequest(key)
	w.count(len(fields))
	for _, f := range fields {
		w.str(f)
	}
	return w
}

// HashSet sets fields of the hash under key and returns how many of them were new. A hash under
// a prefix of an index is searchable as soon as the call returns.
func (e *Engine) HashSet(key string, fields ...Field) (int64, error) {
	w := keyRequest(key)
	w.fields(fields)
	return e.runInteger(opHashSet, w)
}

// HashEntry is a hash to write with [Engine.HashSetMany]: its key and the fields to set.
type HashEntry struct {
	Key    string
	Fields []Field
}

// HashSetManyReport is the outcome of [Engine.HashSetMany].
type HashSetManyReport struct {
	// Written is how many entries were written. A key repeated in the call counts each time.
	Written int64
	// NewFields is how many fields were new, over all the entries written.
	NewFields int64
	// Rejected are the entries that were not written, in input order.
	Rejected []RejectedHash
}

// RejectedHash is an entry that was not written: its key and the reason.
type RejectedHash struct {
	Key    string
	Reason string
}

// notText says why the entry cannot be written: its key or a field name is not valid UTF-8. It is
// empty for an entry that can.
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

// HashSetMany sets the fields of many hashes in one call. The result is that of [Engine.HashSet]
// for each entry in order, so the last value of a repeated key wins, and the hashes are searchable
// when it returns.
//
// An entry that HashSet would refuse (for example a value that is not a number for a numeric field
// of an index, or a key that is not valid UTF-8) is left out and listed in the report's Rejected;
// the others are written. The call is not atomic: a search that runs at the same time can see some
// of the hashes and not yet the others.
func (e *Engine) HashSetMany(entries []HashEntry) (HashSetManyReport, error) {
	var report HashSetManyReport
	for {
		// The entries up to the next one that is not text go in one call, so the refused ones come
		// back in input order.
		n := 0
		for n < len(entries) && entries[n].notText() == "" {
			n++
		}
		if err := e.hashSetRun(entries[:n], &report); err != nil {
			return report, err
		}
		if n == len(entries) {
			return report, nil
		}
		bad := entries[n]
		report.Rejected = append(report.Rejected, RejectedHash{Key: bad.Key, Reason: bad.notText()})
		entries = entries[n+1:]
	}
}

// hashSetRun writes entries that are valid UTF-8 with one call and adds the outcome to the report.
func (e *Engine) hashSetRun(entries []HashEntry, report *HashSetManyReport) error {
	w := &request{}
	w.count(len(entries))
	for _, entry := range entries {
		w.str(entry.Key)
		w.fields(entry.Fields)
	}
	reply, err := e.run(opHashSetMany, w)
	if err != nil {
		return err
	}
	part, err := decodeReport(reply)
	report.Written += part.Written
	report.NewFields += part.NewFields
	report.Rejected = append(report.Rejected, part.Rejected...)
	return err
}

// HashGet returns a field of a hash; ok is false when the key or the field is missing.
func (e *Engine) HashGet(key, field string) (value []byte, ok bool, err error) {
	reply, err := e.run(opHashGet, fieldRequest(key, field))
	if err != nil {
		return nil, false, err
	}
	return decodeBytes(reply)
}

// HashGetMany returns one value for each field, in order; nil for a field that is missing.
func (e *Engine) HashGetMany(key string, fields ...string) ([][]byte, error) {
	reply, err := e.run(opHashGetMany, fieldsRequest(key, fields))
	if err != nil {
		return nil, err
	}
	return decodeNullable(reply)
}

// HashGetAll returns every field and value of a hash. For an indexed hash the order is
// unspecified.
func (e *Engine) HashGetAll(key string) ([]Field, error) {
	reply, err := e.run(opHashGetAll, keyRequest(key))
	if err != nil {
		return nil, err
	}
	return decodePairs(reply)
}

// HashRemove removes fields from a hash and returns how many were there. Removing the last field
// deletes the hash.
func (e *Engine) HashRemove(key string, fields ...string) (int64, error) {
	return e.runInteger(opHashRemove, fieldsRequest(key, fields))
}

// HashSetIfAbsent sets a field only if it is missing, and says whether it did.
func (e *Engine) HashSetIfAbsent(key, field string, value []byte) (bool, error) {
	w := fieldRequest(key, field)
	w.bytes(value)
	return e.runFlag(opHashSetIfAbsent, w)
}

// HashHas reports whether a field exists.
func (e *Engine) HashHas(key, field string) (bool, error) {
	return e.runFlag(opHashHas, fieldRequest(key, field))
}

// HashLen returns the number of fields of a hash, 0 when it is missing.
func (e *Engine) HashLen(key string) (int64, error) {
	return e.runInteger(opHashLen, keyRequest(key))
}

// HashFieldNames returns the names of the fields.
func (e *Engine) HashFieldNames(key string) ([]string, error) {
	return e.runList(opHashFieldNames, keyRequest(key))
}

// HashFieldValues returns the values of the fields.
func (e *Engine) HashFieldValues(key string) ([][]byte, error) {
	reply, err := e.run(opHashFieldValues, keyRequest(key))
	if err != nil {
		return nil, err
	}
	return decodeByteList(reply)
}

// HashFieldLen returns the length of a field's value in bytes, 0 if it is missing.
func (e *Engine) HashFieldLen(key, field string) (int64, error) {
	return e.runInteger(opHashFieldLen, fieldRequest(key, field))
}

// HashIncrement adds to the integer in a field (a missing field counts as 0) and returns the new
// value.
func (e *Engine) HashIncrement(key, field string, by int64) (int64, error) {
	w := fieldRequest(key, field)
	w.i64(by)
	return e.runInteger(opHashIncrement, w)
}

// HashIncrementFloat adds to the number in a field and returns the new value as the shortest
// decimal text that reads back as the result.
func (e *Engine) HashIncrementFloat(key, field string, by float64) (string, error) {
	w := fieldRequest(key, field)
	w.f64(by)
	reply, err := e.run(opHashIncrementFlt, w)
	if err != nil {
		return "", err
	}
	v, _, err := decodeBytes(reply)
	return string(v), err
}

// HashRandomFields returns random fields with their values: without count one field, with it
// that many (a negative count may repeat fields).
func (e *Engine) HashRandomFields(key string, count *int64) ([]Field, error) {
	w := keyRequest(key)
	w.flag(count != nil)
	if count != nil {
		w.i64(*count)
	}
	reply, err := e.run(opHashRandomFields, w)
	if err != nil {
		return nil, err
	}
	return decodePairs(reply)
}

// HashFieldsMatching returns the fields whose name matches the glob pattern (empty matches all),
// with their values.
func (e *Engine) HashFieldsMatching(key, pattern string) ([]Field, error) {
	w := keyRequest(key)
	w.flag(pattern != "")
	if pattern != "" {
		w.str(pattern)
	}
	reply, err := e.run(opHashFieldsMatch, w)
	if err != nil {
		return nil, err
	}
	return decodePairs(reply)
}

// Delete deletes the keys and returns how many existed.
func (e *Engine) Delete(keys ...string) (int64, error) {
	var deleted int64
	for _, key := range keys {
		n, err := e.runInteger(opDelete, keyRequest(key))
		if err != nil {
			return deleted, err
		}
		deleted += n
	}
	return deleted, nil
}

// Exists returns how many of the keys exist (a key given twice counts twice).
func (e *Engine) Exists(keys ...string) (int64, error) {
	var found int64
	for _, key := range keys {
		n, err := e.runInteger(opExists, keyRequest(key))
		if err != nil {
			return found, err
		}
		found += n
	}
	return found, nil
}

// ListKeys returns all the keys that match the glob pattern, sorted, in one call: keys cannot be
// listed in pages. To read hashes page after page, use Search with WithPageToken.
func (e *Engine) ListKeys(pattern string) ([]string, error) {
	return e.runList(opListKeys, keyRequest(pattern))
}

// Expire sets the key to expire after ttl (zero or less deletes it at once). It says whether the
// key existed.
func (e *Engine) Expire(key string, ttl time.Duration) (bool, error) {
	w := keyRequest(key)
	w.duration(ttl)
	return e.runFlag(opExpire, w)
}

// ExpireAt sets the key to expire at a time (one before the Unix epoch counts as the epoch). It
// says whether the key existed.
func (e *Engine) ExpireAt(key string, at time.Time) (bool, error) {
	w := keyRequest(key)
	if at.Unix() < 0 {
		w.duration(0)
	} else {
		w.u64(uint64(at.Unix()))
		w.u32(uint32(at.Nanosecond()))
	}
	return e.runFlag(opExpireAt, w)
}

// TTL returns what is left of the key's life. ok is false when the key does not exist or never
// expires.
func (e *Engine) TTL(key string) (left time.Duration, ok bool, err error) {
	reply, err := e.run(opTTL, keyRequest(key))
	if err != nil {
		return 0, false, err
	}
	if len(reply) == 1 && reply[0] == tagNil {
		return 0, false, nil
	}
	nanos, err := decodeInteger(reply)
	if err != nil {
		return 0, false, err
	}
	return time.Duration(nanos), true, nil
}

// Persist removes the key's expiry and says whether there was one.
func (e *Engine) Persist(key string) (bool, error) {
	return e.runFlag(opPersist, keyRequest(key))
}
