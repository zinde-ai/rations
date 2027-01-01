package client

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Code is the gRPC status code of a failed call; codes.OK for a nil error and codes.Unknown for
// an error that is not a gRPC status.
func Code(err error) codes.Code { return status.Code(err) }

// Message is Rations's text of a failed call, as the server worded it.
func Message(err error) string {
	if s, ok := status.FromError(err); ok {
		return s.Message()
	}
	if err == nil {
		return ""
	}
	return err.Error()
}

// IsNotFound says the index, field, alias or cursor does not exist.
func IsNotFound(err error) bool { return hasCode(err, codes.NotFound) }

// IsAlreadyExists says the index or alias exists already.
func IsAlreadyExists(err error) bool { return hasCode(err, codes.AlreadyExists) }

// IsInvalidArgument says the request was refused as wrong: a syntax error, a bad argument.
func IsInvalidArgument(err error) bool { return hasCode(err, codes.InvalidArgument) }

// IsUnavailable says the call may be tried again later: no pod could be reached, or the
// partition is failing over.
func IsUnavailable(err error) bool { return hasCode(err, codes.Unavailable) }

// IsQueryTimeout says the server ended the search or the aggregation because its Timeout passed. It is
// false for every other DEADLINE_EXCEEDED: the time of the call passed (WithTimeout, or the deadline of its
// context), or a pod did not answer in time.
func IsQueryTimeout(err error) bool {
	var timeout *queryTimeoutError
	return errors.As(err, &timeout)
}

// queryTimeoutError is the server's error for a passed Timeout of a query, with its status.
type queryTimeoutError struct{ err error }

func (e *queryTimeoutError) Error() string { return e.err.Error() }
func (e *queryTimeoutError) Unwrap() error { return e.err }

// GRPCStatus keeps the code and the text of the server.
func (e *queryTimeoutError) GRPCStatus() *status.Status { return status.Convert(e.err) }

// invalidError is a request the client refused before sending it: INVALID_ARGUMENT.
type invalidError struct{ err error }

func (e *invalidError) Error() string { return e.err.Error() }
func (e *invalidError) Unwrap() error { return e.err }

// GRPCStatus makes status.Code and status.FromError read it as INVALID_ARGUMENT.
func (e *invalidError) GRPCStatus() *status.Status {
	return status.New(codes.InvalidArgument, e.err.Error())
}

func hasCode(err error, code codes.Code) bool {
	if err == nil || errors.Is(err, ErrClosed) {
		return false
	}
	return status.Code(err) == code
}
