package esl

import "errors"

// Sentinel errors returned by the esl package.
var (
	// ErrPoolClosed is returned when operating on a closed Pool.
	ErrPoolClosed = errors.New("esl: pool closed")

	// ErrPoolFull is returned when every healthy connection is at
	// MaxCallsPerConn and AcquireTimeout is exceeded.
	ErrPoolFull = errors.New("esl: pool full")

	// ErrUnavailable is returned when AcquireTimeout elapses while no
	// connection to FreeSWITCH is healthy at all. It is retryable: the pool
	// keeps reconnecting in the background.
	ErrUnavailable = errors.New("esl: FreeSWITCH unavailable (no healthy connection)")

	// ErrAllNodesDraining means every healthy node carrying the route has been
	// drained (rolling upgrade or maintenance). The switches are up; this is a
	// deliberate state, not a fault — retry after undraining.
	ErrAllNodesDraining = errors.New("esl: all nodes for this route are draining")

	// ErrVersionUnavailable is returned when every node carrying the route runs
	// an older FreeSWITCH than the call requires (WithMinFSVersion). During a
	// rolling upgrade this means "the upgraded nodes are not ready yet" — the
	// call is not silently moved to an old node.
	ErrVersionUnavailable = errors.New("esl: no node with the required FreeSWITCH version carries this route")

	// ErrRouteUnavailable is returned when no ready node declares the route a
	// call requires. It never falls back to a node without that route: sending
	// a call out through the wrong trunk is worse than failing.
	ErrRouteUnavailable = errors.New("esl: no ready node has the requested route")

	// ErrCallUncertain means the originate command was written but no reply
	// arrived: FreeSWITCH may or may not have started the call. Do NOT retry
	// originate blindly — check the switch first, or a double dial is possible.
	ErrCallUncertain = errors.New("esl: originate outcome unknown (command may have reached FreeSWITCH)")

	// ErrCallClosed is returned when operating on a closed Call.
	ErrCallClosed = errors.New("esl: call closed")

	// ErrConnClosed is returned when the underlying connection is closed.
	ErrConnClosed = errors.New("esl: connection closed")

	// ErrNoAnswer is returned when a call was not answered within the timeout.
	ErrNoAnswer = errors.New("esl: no answer")
)

// OriginateError is returned when originate fails.
type OriginateError struct {
	UUID   string
	Reason string
}

func (e *OriginateError) Error() string {
	if e.UUID != "" {
		return "esl: originate " + e.UUID + " failed: " + e.Reason
	}
	return "esl: originate failed: " + e.Reason
}

// HangupInfo contains details about a call hangup.
type HangupInfo struct {
	Cause    string // Hangup-Cause header
	Q850     string // variable_proto_specific_hangup_cause
	SipTerm  string // variable_sip_hangup_disposition
	Duration int    // variable_duration seconds
	BillSec  int    // variable_billsec seconds
}

// FromEvent populates HangupInfo from a CHANNEL_HANGUP_COMPLETE event.
func (h *HangupInfo) FromEvent(ev *Event) {
	h.Cause = ev.Get("Hangup-Cause")
	h.Q850 = ev.Get("variable_proto_specific_hangup_cause")
	h.SipTerm = ev.Get("variable_sip_hangup_disposition")
	h.Duration, _ = ev.GetInt("variable_duration")
	h.BillSec, _ = ev.GetInt("variable_billsec")
}
