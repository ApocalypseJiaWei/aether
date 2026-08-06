// Package esl — Event types for FreeSWITCH ESL.
package esl

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/ApocalypseJiaWei/aether/transport"
)

// Event wraps a transport.RawResponse as a user-facing ESL event.
//
// It is the unified event type used throughout the esl package.
// For backward compatibility with code that used RawEvent, Event is a drop-in
// replacement.
type Event struct {
	*transport.RawResponse
}

// Name returns the Event-Name header value (case-insensitive).
func (e *Event) Name() string { return e.HeaderCI("Event-Name") }

// Get returns a header value by key (case-insensitive matching).
func (e *Event) Get(key string) string { return e.HeaderCI(key) }

// GetInt returns a header value parsed as int, or an error.
func (e *Event) GetInt(key string) (int, error) {
	s := e.HeaderCI(key)
	if s == "" {
		return 0, fmt.Errorf("header %q not found", key)
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("header %q: %w", key, err)
	}
	return n, nil
}

// Body returns the raw body string.
// Named BodyString to avoid conflicting with the embedded RawResponse.Body field.
func (e *Event) BodyString() string { return e.RawResponse.Body }

// Sequence returns Event-Sequence as int, or 0 if missing.
func (e *Event) Sequence() int {
	n, _ := e.GetInt("Event-Sequence")
	return n
}

// MarshalJSON serializes the event to JSON.
func (e *Event) MarshalJSON() ([]byte, error) {
	m := make(map[string]any, len(e.Headers)+1)
	for k, v := range e.Headers {
		m[k] = v
	}
	if e.RawResponse.Body != "" {
		m["body"] = e.RawResponse.Body
	}
	return json.Marshal(m)
}

// PrettyPrint formats the event for human reading.
func (e *Event) PrettyPrint() {
	fmt.Printf("Event: %s\n", e.Name())
	for k, v := range e.Headers {
		if k != "Event-Name" {
			fmt.Printf("  %s: %s\n", k, v)
		}
	}
	if e.RawResponse.Body != "" {
		fmt.Printf("  [Body]: %s\n", e.RawResponse.Body)
	}
}

// RawEvent is a deprecated alias for Event. Use Event directly.
//
// Deprecated: use Event instead. Kept for backward compatibility.
type RawEvent = Event
