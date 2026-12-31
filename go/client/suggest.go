package client

import (
	"context"

	"google.golang.org/grpc"

	"github.com/zinde-ai/rations/go/client/pb"
)

// SuggestAdd adds a string to a suggestion dictionary and returns its size. With
// incr the score is added to the string's score; payload is kept with the string when not nil.
// Without incr the call is retried after UNAVAILABLE, like HashSet; with incr it is not once
// a pod may have started it, as a lost reply would add the score twice.
func (c *Client) SuggestAdd(ctx context.Context, dict, text string, score float64, incr bool, payload []byte) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	var opts []grpc.CallOption
	if incr {
		// gRPC tries a call again only if it kept the request: with no room it never sends it twice.
		opts = append(opts, grpc.MaxRetryRPCBufferSize(0))
	}
	reply, err := c.rpc.SuggestAdd(ctx, &pb.SuggestAddRequest{Dict: dict, Text: text, Score: score, Incr: incr, Payload: payload}, opts...)
	if err != nil {
		return 0, err
	}
	return int64(reply.GetSize()), nil
}

// SuggestGetOptions are the options of SuggestGet; the zero value (or nil) asks for the best 5.
type SuggestGetOptions struct {
	// Fuzzy also finds strings within one edit of the prefix.
	Fuzzy bool
	// Max is the most strings returned; 0 means 5.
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

// SuggestGet returns the strings of a dictionary that start with prefix, best first. opts
// may be nil.
func (c *Client) SuggestGet(ctx context.Context, dict, prefix string, opts *SuggestGetOptions) ([]Suggestion, error) {
	request := &pb.SuggestGetRequest{Dict: dict, Prefix: prefix}
	if opts != nil {
		request.Fuzzy = opts.Fuzzy
		request.Max = optionalUint32(opts.Max)
		request.WithScores = opts.WithScores
		request.WithPayloads = opts.WithPayloads
		request.Trim = opts.Trim
	}
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.SuggestGet(ctx, request)
	if err != nil {
		return nil, err
	}
	out := make([]Suggestion, 0, len(reply.GetSuggestions()))
	for _, s := range reply.GetSuggestions() {
		sug := Suggestion{Text: s.GetText(), Payload: s.GetPayload()}
		if s.Score != nil {
			sug.HasScore, sug.Score = true, s.GetScore()
		}
		out = append(out, sug)
	}
	return out, nil
}

// SuggestDelete says whether the string was there.
func (c *Client) SuggestDelete(ctx context.Context, dict, text string) (bool, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.SuggestDelete(ctx, &pb.SuggestDeleteRequest{Dict: dict, Text: text})
	if err != nil {
		return false, err
	}
	return reply.GetDeleted(), nil
}

// SuggestLen is the number of strings of a dictionary.
func (c *Client) SuggestLen(ctx context.Context, dict string) (int64, error) {
	ctx, cancel := c.context(ctx)
	defer cancel()
	reply, err := c.rpc.SuggestLen(ctx, &pb.SuggestLenRequest{Dict: dict})
	if err != nil {
		return 0, err
	}
	return int64(reply.GetLen()), nil
}
