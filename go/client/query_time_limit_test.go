package client

import (
	"testing"
	"time"
)

func TestTimeLimitEncoding(t *testing.T) {
	for _, tc := range []struct {
		name         string
		duration     time.Duration
		present      bool
		milliseconds uint64
	}{
		{name: "negative", duration: -time.Second},
		{name: "zero"},
		{name: "smallest positive", duration: time.Nanosecond, present: true, milliseconds: 1},
		{name: "just below one millisecond", duration: time.Millisecond - time.Nanosecond, present: true, milliseconds: 1},
		{name: "exact millisecond", duration: time.Millisecond, present: true, milliseconds: 1},
		{name: "truncate fractional millisecond", duration: 2500 * time.Microsecond, present: true, milliseconds: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			search, err := (&SearchOptions{Timeout: tc.duration}).request("*")
			if err != nil {
				t.Fatal(err)
			}
			aggregate := &AggregateOptions{Timeout: tc.duration}
			for name, timeout := range map[string]*uint64{
				"search":              search.TimeoutMs,
				"aggregate":           aggregate.request("timed", "*").TimeoutMs,
				"aggregate by prefix": aggregate.prefixRequest("item:", "*").TimeoutMs,
			} {
				if !tc.present {
					if timeout != nil {
						t.Errorf("%s set a timeout of %d ms", name, *timeout)
					}
				} else if timeout == nil {
					t.Errorf("%s omitted the timeout", name)
				} else if *timeout != tc.milliseconds {
					t.Errorf("%s sent %d ms, want %d ms", name, *timeout, tc.milliseconds)
				}
			}
		})
	}
}
